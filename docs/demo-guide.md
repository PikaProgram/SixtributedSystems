# Live Demo Runbook — M2 (kind cluster)

For the in-class demonstration. 45 minutes, stable-happy-paths first, chaos last.
Namespace: `$NS = sistem-informasi-kebencanaan-bnpb`. Cluster: kind `smoke`
(2 nodes: smoke-control-plane + smoke-worker). The 2-VM k3s variant only
changes pre-flight A — every scene works unchanged.

Companion docs: `docs/demo-script.md` (P8.3 video script), `docs/game-day.md`
(P5.6 playbook), `docs/report-m2.md` (evidence table, criteria 1–7).

## Pre-flight (do at least 15 min before, once)

### A. Cluster health gates

```bash
export KUBECONFIG=$HOME/.kube/config
NS=sistem-informasi-kebencanaan-bnpb
alias k=/tmp/kubectl   # or your kubectl path
export AUDIT_TOKEN=smoke-audit-token

k get nodes                                  # 2 nodes, Ready
k get pods -n $NS --no-headers | wc -l       # 27
k get pods -n $NS --no-headers | grep -v Running   # must print nothing
k get pods -n $NS -l app=store-unit          # 6 store pods (3 shards x primary+standby)
k get lease -n $NS aggregator-leader -o jsonpath='{.spec.holderIdentity}'; echo
```

Expected: 27/27 Running, one leader lease, 6 store pods. If anything is not
Running: `k rollout restart deploy/<name> -n $NS` for the offender, or
`helm upgrade sixtributed infra/helm/sixtributed -n $NS` to re-apply.

### B. Token checks (all three must return 200/JSON before the demo)

```bash
k port-forward -n $NS svc/auth-service 18090:8091 >/dev/null 2>&1 & P1=$!
k port-forward -n $NS svc/aggregator   18092:8090 >/dev/null 2>&1 & P2=$!
sleep 2

# 1. client token (media role)
curl -sS -X POST localhost:18090/token -H 'Content-Type: application/json' \
  -d '{"client_id":"media","client_secret":"media-secret"}' | jq -r .access_token

# 2. audit API reachable
curl -sS -H "Authorization: Bearer $AUDIT_TOKEN" \
  'localhost:18092/internal/audit/events?limit=1' | jq '.partial'

# 3. satellite feed token valid (see C) — ingestor must not be looping 401
k logs -n $NS deploy/feed-ingestor --since=60s | grep -c 401   # expect 0
kill $P1 $P2
```

### C. Satellite token (one-time)

If `grep -c 401` above is non-zero, the placeholder token is still installed:

```bash
SATELLITE_TOKEN=wZfZkAkido6H5tHhMAF_OMUTyrGcU3X5zLeGxXbHcTE
k create secret generic feed-ingestor-secret \
  --from-literal=SATELLITE_TOKEN=$SATELLITE_TOKEN -n $NS --dry-run=client -o yaml \
| k apply -f -
k rollout restart deploy/feed-ingestor -n $NS
```

Verified 2026-11-19: after patch, ingestor connects to
`https://satellite.naufarrel.dev` (base URL baked in via `SATELLITE_URL`,
default in `services/feed-ingestor/main.go:98`) and WILDFIRE count climbs ~1/10 s.

## Scene 1 — Architecture walkthrough (5 min)

**Say:** one diagram walk, then match the diagram to running pods.

```bash
k get pods -n $NS -o wide          # node column, 27 pods
k get pods -n $NS --show-labels | grep store-unit   # shard-N + replica labels
k get pods -n $NS -l app=aggregator -o wide   # 3 replicas, one holds the lease
```

**Point at:** the 6 store pods (3 shards × 2 replicas), the lease holder
("this is the only pod running the shard controller"), redpanda as the event
backbone.

## Scene 2 — Core request paths with time_total (5 min)

```bash
k port-forward -n $NS svc/auth-service 18090:8091 >/dev/null 2>&1 & P1=$!
k port-forward -n $NS svc/client-api   18091:8080 >/dev/null 2>&1 & P2=$!
k port-forward -n $NS svc/aggregator   18092:8090 >/dev/null 2>&1 & P3=$!
sleep 2

MEDIA_TOKEN=$(curl -sS -X POST localhost:18090/token -H 'Content-Type: application/json' \
  -d '{"client_id":"media","client_secret":"media-secret"}' | jq -r .access_token)

# Cakupan 3: latency per endpoint
curl -w '\ntime_total: %{time_total}s\n' -H "Authorization: Bearer $MEDIA_TOKEN" \
  'localhost:18091/api/hazards?limit=5'
curl -w '\ntime_total: %{time_total}s\n' -H "Authorization: Bearer $AUDIT_TOKEN" \
  'localhost:18092/internal/audit/events?limit=5'
curl -w '\ntime_total: %{time_total}s\n' -H "Authorization: Bearer $AUDIT_TOKEN" \
  'localhost:18092/internal/audit/checksum?source=BMKG'
kill $P1 $P2 $P3
```

**Say:** every response carries `time_total`; BMKG mock delays ~100 ms,
PVMBG 500–3000 ms, audit reads are scatter-gather over 6 units.

## Scene 3 — Live ingest + exactly-once (5 min)

**Say:** the feed is a live SSE stream from the real satellite endpoint; the
ingestor dedups by key and the checksum proves it.

```bash
# live SSE (public stream, 2 lines is enough to show)
curl -N --max-time 5 -H "Authorization: Bearer $SATELLITE_TOKEN" \
  https://satellite.naufarrel.dev/v1/stream | head -2

k port-forward -n $NS svc/aggregator 18092:8090 >/dev/null 2>&1 & P=$!
sleep 2
C1=$(curl -sS -H "Authorization: Bearer $AUDIT_TOKEN" \
  'localhost:18092/internal/audit/checksum?source=WILDFIRE')
echo "$C1" | jq '{count, partial}'
sleep 15
curl -sS -H "Authorization: Bearer $AUDIT_TOKEN" \
  'localhost:18092/internal/audit/checksum?source=WILDFIRE' \
  | jq --argjson c "$(echo "$C1" | jq .count)" '{before: $c, after: .count, partial}'
kill $P
```

**Say:** count grows (live ingest), checksum is stable per row set,
`partial:false` — all 6 store units answered.

## Scene 4 — Failover drill (12 min, the centerpiece)

This is criterion 4 evidence, verified end-to-end 2026-11-19. Run it in a
single terminal, narrating each step.

### 4a. Normal failover (primary dies, standby promotes)

```bash
k port-forward -n $NS svc/aggregator 18092:8090 >/dev/null 2>&1 & P=$!
sleep 2
k port-forward -n $NS pod/store-standby-0-0 29201:8100 >/dev/null 2>&1 & PS=$!
sleep 2
echo "before: $(curl -s localhost:29201/health)"     # role: standby

k scale statefulset store-primary-0 -n $NS --replicas=0   # kill the primary
sleep 12
echo "after:  $(curl -s localhost:29201/health)"     # role: primary (auto-promoted)
kill $PS
# reads stay complete: the promoted standby holds the synced copy
curl -s -H "Authorization: Bearer $AUDIT_TOKEN" \
  'localhost:18092/internal/audit/events?limit=1' | jq '{partial, unavailable_units}'
```

**Say:** sync replication (R=2/2) means the standby already has every acked
row; the store's auto-promotion guard promotes it in ≤7 s; writes route there
via the ring's candidate order (primary first, then standby).

### 4b. Split-brain resolution (the primary comes back)

```bash
k scale statefulset store-primary-0 -n $NS --replicas=1
k wait --for=condition=Ready pod/store-primary-0-0 -n $NS --timeout=120s
sleep 15   # one shard-controller tick (10 s interval)

# controller demoted the returning unit — check leader logs:
k logs -n $NS deploy/aggregator --since=2m | grep shard_role_flip
# expect: {"unit":"store-primary-0-0","role":"standby","reason":"split-brain: ..."}
```

**Say:** two primaries briefly coexist; writes stay safe by idempotent upsert
in that window; the controller keeps the freshest unit (max ingested_at) and
demotes the other, which then re-syncs as standby.

### 4c. Whole-shard loss → honest partial reads (the contract)

```bash
k scale statefulset store-primary-0 store-standby-0 -n $NS --replicas=0
sleep 8
# 200 with a marker, never 500:
curl -s -H "Authorization: Bearer $AUDIT_TOKEN" \
  'localhost:18092/internal/audit/events?limit=1' \
  | tee /tmp/audit-partial.json | jq '{partial, unavailable_units}'
curl -s -H "Authorization: Bearer $AUDIT_TOKEN" \
  'localhost:18092/internal/audit/checksum?source=BMKG' \
  | tee /tmp/checksum-partial.json | jq '{count, partial, unavailable_units}'
# restore and show the marker clears
k scale statefulset store-primary-0 store-standby-0 -n $NS --replicas=1
sleep 30
curl -s -H "Authorization: Bearer $AUDIT_TOKEN" \
  'localhost:18092/internal/audit/checksum?source=BMKG' | jq '{count, partial}'
kill $P
```

**Say (when partial appears):** "the data for this shard is missing, so we
mark it rather than show a wrong number silently" — Lampiran A's exact
requirement. **Timing note:** right after `--replicas=0` the pods keep
serving during their grace period and `partial:false` is the honest answer;
wait ~8 s for them to stop serving. If the window is missed, redo the two
`scales` — the drill is idempotent.

## Scene 5 — Surge test (5 min)

```bash
export SATELLITE_TOKEN=wZfZkAkido6H5tHhMAF_OMUTyrGcU3X5zLeGxXbHcTE
AGGREGATOR_URL=http://localhost:18092 ./scripts/surge-test.sh
```

(A port-forward on 18092 must be up — reopen Scene 2's P3 if needed.)
**Say:** the assistant triggers a speed bump on the feed; we show backlog
drain and catch-up time, bounded by `CAUGHT_UP_DEADLINE`.

If the assistant doesn't trigger the surge on cue: `TRIGGER=manual
./scripts/surge-test.sh` prints instructions and waits for Enter.

## Scene 6 — Sensor pantai resilience (4 min)

The sensor runs in `practice` profile (seed 42, speed 60) with token auth
(`pantai-token` secret). Slow/failing sensor responses are forced by
`scripts/scenarios.sh`'s fallback (patch sensor-pantai resources) — see
`docs/game-day.md` for the measurement loop.

```bash
k get pods -n $NS | grep sensor-pantai
k logs -n $NS deploy/sensor-pantai --tail=5
k logs -n $NS deploy/coastal-gateway --since=30s | grep -iv request_complete | tail -5
```

**Say:** capture → store → notifier path survives slow sensor responses; the
99.5% ≤5 s target and counters are defined in game-day.md.

## Scene 7 — DLQ replay (4 min)

```bash
AGGREGATOR_URL=http://localhost:18092 ./scripts/replay.sh --all
curl -s -H "Authorization: Bearer $AUDIT_TOKEN" \
  'localhost:18092/internal/admin/replay/stats' | jq .
```

**Say:** parked/retrying messages survive a schema fix and are replayed —
no message is silently dropped (Problem 3.4).

## If it breaks — per-scene contingencies

| Symptom | Fix |
| --- | --- |
| Any pod not Running | `k rollout restart deploy/<name> -n $NS` |
| Whole release sick | `helm upgrade sixtributed infra/helm/sixtributed -n $NS` |
| feed-ingestor 401 loop | Re-run pre-flight C (token patch + restart) |
| audit returns 401 | `export AUDIT_TOKEN=smoke-audit-token` |
| auth 401 on /api/hazards | Get a fresh token (Scene 2 step 1); JWTs expire |
| partial:true in Scene 2/3 (should be false) | A store unit is down: `k get pods -l app=store-unit` → restart the dead one |
| store pod stuck Pending | Node resource pressure on smoke-worker: free the terminating pods (`k delete pod <p> --force --grace-period=0`) |
| shard_role_flip storm in aggregator logs | Two primaries: wait one 10 s tick; if unresolved, `k rollout restart deploy/aggregator -n $NS` (leader re-election) |
| port-forward died mid-scene | Re-run that scene's port-forward line; all forwards are disposable |
| Surge never triggered | `TRIGGER=manual ./scripts/surge-test.sh` and narrate the manual path |
| kind cluster itself down | Rebuild: `/tmp/kind create cluster --name smoke --config /tmp/kind-config.yaml` + `KIND_CLUSTER=smoke ./scripts/build-and-load-images.sh` + `helm install sixtributed infra/helm/sixtributed -n $NS --create-namespace` (~8 min) |

## Not covered here

- Video recording structure and per-member code walkthrough: `docs/demo-script.md`.
- Game-day reliability math (99.5 % / ≤5 s window): `docs/game-day.md`.
- 2-VM k3s specifics (vagrant up, values-prod secrets, node pinning):
  `scripts/create-vms.sh` + `infra/helm/values-prod.yaml` — scenes are identical.
