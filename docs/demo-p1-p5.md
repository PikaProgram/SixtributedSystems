# Demo Guide — Scenarios P1–P5 (live run, per Demo Milestone 2 spec)

Run these **during the video recording**, one scenario at a time, narrating
what happens under the hood (service-to-service communication, state changes,
event/message handling, and how the system responds).

Cluster: kind `smoke` (2 nodes), context `kind-smoke`.
Namespace: `$NS = sistem-informasi-kebencanaan-bnpb`.
`kubectl` = `/home/liro/.local/bin/kubectl`.

Demo credentials:
- `SATELLITE_TOKEN=IkU8YgSRc2n1kQSfRqP5ZIMZc2sMFVnBY0CS_IsPTi0`
- `PANTAI_AUTH_TOKEN=27-SixtributedSeventems.635P2LwJoCcaERTRsSir8-7GHFA9rPqBSHP1ghmBpLQ`
- `AUDIT_TOKEN=smoke-audit-token` (verified working on the live cluster)

Tester Agent (spec digest `a8ca530d...`, NOT info.txt's):
```bash
kubectl apply -f manifest.yaml
kubectl rollout status ds/tester-agent -n tester-agent
kubectl get pods -n tester-agent -o wide        # 1 pod per node incl. control-plane
kubectl exec -n tester-agent daemonset/tester-agent -- /app list
# available: kill-store, wipe-node, clock-skew, partition, kill-leader, schema
```

Common port-forwards (open once, reuse across scenarios):
```bash
kubectl port-forward -n $NS svc/auth-service 18090:8091 >/dev/null 2>&1 &
kubectl port-forward -n $NS svc/client-api 18091:8080 >/dev/null 2>&1 &
kubectl port-forward -n $NS svc/aggregator 18092:8090 >/dev/null 2>&1 &
sleep 3
MEDIA_TOKEN=$(curl -sS -X POST localhost:18090/token \
  -H 'Content-Type: application/json' \
  -d '{"client_id":"media","client_secret":"media-secret"}' | jq -r .access_token)
```

Show the tester-agent log next to your terminal for every scenario:
```bash
kubectl logs -n tester-agent -l app=tester-agent -f   # side panel
```

---

## P1 — Node failure / store recovery

**Spec step 6.** Show shard/replica spread, kill a store unit, wipe node data,
show requests still answered (complete or partially marked), compare count +
checksum against Audit API.

### Before
```bash
kubectl get pods -n $NS -l app=store-unit -o wide
# note: 3 shards × primary+standby, primaries/standbys on different nodes
```

### Trigger
```bash
kubectl exec -n tester-agent daemonset/tester-agent -- /app run practice kill-store
# for data-loss variant:
kubectl exec -n tester-agent daemonset/tester-agent -- /app run practice wipe-node
```

### During (narrate)
- The store pod on the affected shard goes down; its standby on the other node
  already holds every acked row (sync replication R=2/2).
- Writes route to the standby via the ring's candidate order (primary first,
  then standby) — no dropped events while a peer survives.
- Reads return `partial: false` while a replica serves; if both copies of a
  shard are gone, Audit API returns `200` with `partial: true` +
  `unavailable_units` (never 500) — honest marking per Lampiran A.

### After (show on screen)
```bash
kubectl get pods -n $NS -l app=store-unit -o wide   # pod rescheduled / back
curl -s -H "Authorization: Bearer $AUDIT_TOKEN" \
  'localhost:18092/internal/audit/events?limit=1' | jq '{partial, unavailable_units}'
curl -s -H "Authorization: Bearer $AUDIT_TOKEN" \
  'localhost:18092/internal/audit/checksum?source=BMKG' | jq '{count, partial}'
# count should match pre-failure; partial should clear once units return
```

**Video capture:** pod wide output before/after, `partial`/`unavailable_units`,
checksum equality before vs after.

---

## P2 — Aggregator failover & clock skew

**Spec step 7.** Kill the leader aggregator; lease moves to a standby; ingestion
resumes; no duplicate stored results (idempotent `hazard_id` upsert). Then
inject clock skew and show the system keeps ingesting.

### Kill leader (failover)
```bash
LEADER=$(kubectl get lease -n $NS aggregator-leader -o jsonpath='{.spec.holderIdentity}')
echo "leader before: $LEADER"
kubectl delete pod $LEADER -n $NS
sleep 8
kubectl get lease -n $NS aggregator-leader -o jsonpath='{.spec.holderIdentity}'; echo
# expect a different aggregator pod holding the lease
curl -s -H "Authorization: Bearer $AUDIT_TOKEN" \
  'localhost:18092/internal/audit/events?limit=1' | jq '{partial, count: (.items|length)}'
# reads still complete during/after failover
```

### Via Tester Agent
```bash
kubectl exec -n tester-agent daemonset/tester-agent -- /app run practice kill-leader
kubectl exec -n tester-agent daemonset/tester-agent -- /app run practice clock-skew
```

### Narrate
- Leader election via the `aggregator-leader` Kubernetes lease; only the leader
  polls BMKG/PVMBG and persists, so the standby takes over cleanly within the
  lease timeout.
- `hazard_id` deterministic upsert means a restarted/re-fetched event is stored
  once — no two instances persist the same result.
- Clock skew on a node does not stop ingestion; note any ordering effects in
  `aggregator /status` (`bmkg.last_error`, `pvmbg.last_error`).

---

## P3 — Schema change & DLQ replay

**Spec step 8.** Enable a PVMBG schema change to park messages, show the parked
messages and their reason, then replay them and show the queue draining to zero.

### Enable schema change (parks messages)
```bash
kubectl port-forward -n $NS svc/pvmbg-mock 18082:8082 >/dev/null 2>&1 & PV=$!
sleep 2
curl -X POST http://localhost:18082/admin/schema-version \
  -H "Authorization: Bearer $PVMBG_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"enabled":true}'
# PVMBG_TOKEN = example-pvmbg-token (from .env / M1 creds)
kill $PV 2>/dev/null
```

### Show parked / unprocessed messages
```bash
curl -s -H "Authorization: Bearer $AUDIT_TOKEN" \
  'localhost:18092/internal/audit/unprocessed' | jq .
# note count, reason (schema-incompatible), and parked payload
kubectl logs -n $NS deploy/aggregator --since=5m | grep -i "park\|schema\|dlq\|replay" | tail -20
```

### Replay
```bash
./scripts/replay.sh --all          # or --source PVMBG / --ids <id1,id2>
curl -s -H "Authorization: Bearer $AUDIT_TOKEN" \
  'localhost:18092/internal/admin/replay/stats' | jq .
# parked count goes to zero; no message silently dropped
```

**Video capture:** parked count before replay, the `unprocessed` reason field,
replay stats output draining to zero.

---

## P4 — Satellite feed (live ingest, surge, catch-up)

**Spec step 9.** Start the exam session once at recording start, show live SSE
ingest, then a surge and catch-up bounded by `CAUGHT_UP_DEADLINE` (≤60 s).

### Start session (once, at record start)
```bash
curl -X POST -H "Authorization: Bearer IkU8YgSRc2n1kQSfRqP5ZIMZc2sMFVnBY0CS_IsPTi0" \
  https://satellite.naufarrel.dev/v1/exam/start
```

### Live stream (2 lines is enough to show it's real)
```bash
curl -N --max-time 8 -H "Authorization: Bearer IkU8YgSRc2n1kQSfRqP5ZIMZc2sMFVnBY0CS_IsPTi0" \
  https://satellite.naufarrel.dev/v1/stream | head -2
```

### Ingest verification via Audit API (WILDFIRE = satellite source)
```bash
kubectl port-forward -n $NS svc/aggregator 18092:8090 >/dev/null 2>&1 & P=$!
sleep 2
C1=$(curl -sS -H "Authorization: Bearer $AUDIT_TOKEN" \
  'localhost:18092/internal/audit/checksum?source=WILDFIRE')
echo "$C1" | jq '{count, partial}'
sleep 15
curl -sS -H "Authorization: Bearer $AUDIT_TOKEN" \
  'localhost:18092/internal/audit/checksum?source=WILDFIRE' \
  | jq --argjson c "$(echo "$C1" | jq .count)" '{before: $c, after: .count, partial}'
kill $P
# count grows; partial: false — all 6 store units answered; dedup stable
```

### Surge + catch-up
```bash
export SATELLITE_TOKEN=IkU8YgSRc2n1kQSfRqP5ZIMZc2sMFVnBY0CS_IsPTi0
export AUDIT_TOKEN=smoke-audit-token
export AGGREGATOR_URL=http://localhost:18092
./scripts/surge-test.sh
# prints time_to_caught_up_seconds= — must be ≤60 (criterion 4)
# Grafana: fire_builder_lag_seconds spikes then falls back to baseline
```

**Video capture:** stream lines, WILDFIRE count before/after, `time_to_caught_up_seconds`,
Grafana lag panel spike-and-recover.

---

## P5 — Coastal sensor resilience (P5.5 / P5.6)

**Spec step 10.** Show a critical coastal observation reaching the notifier
recipient within ≤5 s, then inject sensor failure (`partition`) and show the
circuit-breaker degrades gracefully without a request storm; already-accepted
events survive restart; sensor recovers and resumes.

### Baseline health
```bash
kubectl get pods -n $NS | grep sensor-pantai
kubectl logs -n $NS deploy/sensor-pantai --tail=5
curl http://<alamat-sensor>/healthz   # expect {"status":"ok"}
```

### Inject failure
```bash
kubectl exec -n tester-agent daemonset/tester-agent -- /app run practice partition
```

### Show graceful degradation
```bash
kubectl get pods -n $NS | grep sensor-pantai
kubectl logs -n $NS deploy/sensor-pantai --tail=5
kubectl logs -n $NS deploy/coastal-gateway --since=30s | grep -iv request_complete | tail -5
```

### Circuit-breaker stats
```bash
source scripts/scenarios.sh
coastal_stats
# expect breaker open, stale_serving: true, violations rising, no request storm
# (coastal-gateway stops hammering the dead sensor)
```

### Recovery
Wait for the sensor pod to return, then:
```bash
coastal_stats
# breaker half-open → closed, stale_serving: false
curl -s -H "Authorization: Bearer $AUDIT_TOKEN" \
  'localhost:18092/internal/audit/events?limit=1' | jq '{partial, count: (.items|length)}'
```

### Narrate
- capture → store → notifier path survives slow/failing sensor responses;
- breaker opens after 3 consecutive failures and stops polling ("stop knocking
  on a door that never opens"); stale-but-valid observations keep serving;
- after restore, breaker half-opens → closes; 99.5% ≤5 s target over any
  10-minute window (see `docs/game-day.md` for the counter math).

**Video capture:** sensor/gateway logs during partition, `coastal_stats` JSON,
recovery to closed breaker, notifier delivery within 5 s.

---

## Recording checklist (one line per scenario)

| # | Scenario | Show | Capture |
|---|---|---|---|
| P1 | kill-store / wipe-node | shard spread → failure → recovery | pod wide, `partial`, checksum before/after |
| P2 | kill-leader + clock-skew | lease holder change, no dup writes | lease output, `/status`, audit count |
| P3 | schema | parked reason → replay → zero | `/internal/audit/unprocessed`, replay stats |
| P4 | satellite | live stream → WILDFIRE count → catch-up ≤60s | stream lines, audit count, `time_to_caught_up_seconds` |
| P5 | partition | breaker open → stale serving → closed | coastal-gateway logs, `coastal_stats` |

Leave the tester-agent log tail visible in a side panel for the whole P1–P5
run — every disturbance is recorded there (spec requirement: tester-agent logs
must appear in the video).
