# Live Demo Runbook — M2 (per Demo Milestone 2 spec)

Setiap langkah di bawah ini berisi perintah siap salin (copy-paste) untuk
mereka — dari meluncurkan aplikasi sampai menguji semua masalah P1–P5.
Ikuti urutan: Bagian 1 (arsitektur), Bagian 2 (menjalankan aplikasi), Bagian 3
(P1–P5 live run).

## Fakta cepat

| Item | Nilai |
|---|---|
| Cluster | kind `smoke`, 2 node (`smoke-control-plane`, `smoke-worker`), k3s v1.31.2 |
| kubectl | `/home/liro/.local/bin/kubectl` v1.37.3, context `kind-smoke` |
| Namespace | `NS=sistem-informasi-kebencanaan-bnpb` |
| Helm release | `sixtributed` |
| `AUDIT_TOKEN` | `smoke-audit-token` (terverifikasi di cluster live) |
| Feed Satelit token | `IkU8YgSRc2n1kQSfRqP5ZIMZc2sMFVnBY0CS_IsPTi0` |
| Kunci Sensor Pantai | `27-SixtributedSeventems.635P2LwJoCcaERTRsSir8-7GHFA9rPqBSHP1ghmBpLQ` |
| Tester Agent key (secret) | `27-SixtributedSeventems.0k3Ad7y3cbnMCxeirNVuN7PDydsqpABo8zo2BQBsHP8` |
| Tester Agent digest (SPEC — pakai ini) | `sustuna/tester-agent@sha256:a8ca530d908419dfc6871cc01b5747655aededfda791bd76f6d80894bed6f00d` |
| Sensor image | `sustuna/sensor-pantai@sha256:51fbd90d3891ad6e9f5768ad330ffb65205644cb29e50da65c7538f2e0b4397d` |
| Dataset P1 | `demo/seismic_events.jsonl.gz` — 25.001 event, checksum `8600358903602dad850c6a5bd96b670336ad0d4ffd9a69932dea25c58b344f0f` |

Setup lingkungan (sekali di awal sesi):

```bash
export NS=sistem-informasi-kebencanaan-bnpb
export AUDIT_TOKEN=smoke-audit-token
export SATELLITE_TOKEN=IkU8YgSRc2n1kQSfRqP5ZIMZc2sMFVnBY0CS_IsPTi0
export PANTAI_KEY='27-SixtributedSeventems.635P2LwJoCcaERTRsSir8-7GHFA9rPqBSHP1ghmBpLQ'
export PVMBG_TOKEN=example-pvmbg-token
export KUBECTL=/home/liro/.local/bin/kubectl   # atau `kubectl` bila sudah di PATH
```

---

# Bagian 1 — Penjelasan Arsitektur & Decision Making

Paparkan `docs/architecture.drawio`, jelaskan perubahan M1→M2 (RabbitMQ →
Redpanda, store tunggal → sharded store 3 replika, polling → SSE satellite
feed, deployment Docker Compose → Kubernetes) dan alasan tech stack.

Tunjukkan diagram cocok dengan pod yang berjalan:

```bash
kubectl get nodes -o wide
kubectl get pods -n $NS -o wide
kubectl get pods -n $NS --show-labels | grep store-unit
kubectl get pods -n $NS -l app=aggregator -o wide
kubectl get lease -n $NS aggregator-leader -o jsonpath='{.spec.holderIdentity}'; echo
kubectl get statefulset -n $NS
```

Arahkan pada: 6 store pod (3 shard × primary+standby, label `shard=` dan
`replica=`), 1 lease holder dari 3 replica aggregator, `redpanda-0` sebagai
event backbone, tiap pod membawa label `role`.

---

# Bagian 2 — Panduan Menjalankan Aplikasi (dari nol)

## 2.1 Build & load semua image ke cluster

```bash
cd ~/dev/personal/school/assignments/AAT/SixtributedSystems
KIND_CLUSTER=smoke ./scripts/build-and-load-images.sh
```

> Untuk cluster k3s 2-VM: `./scripts/build-and-load-images.sh` (default
> `K3S_NODES="vagrant@192.168.56.10 vagrant@192.168.56.11"`), atau
> `./scripts/create-vms.sh` dulu bila VM belum ada.

## 2.2 Konfigurasi environment

```bash
cp .env.example .env        # nilai contoh sudah cukup untuk demo lokal
# khusus M2, sinkronkan secret berikut ke infra/helm/values-prod.yaml:
#   SATELLITE_TOKEN, PANTAI_AUTH_TOKEN, AUDIT_TOKEN, JWT_SIGNING_KEY, dst.
```

## 2.3 Deploy (satu perintah)

```bash
kubectl create namespace $NS --dry-run=client -o yaml | kubectl apply -f -
# kind smoke (2 node): pinning shard + sebaran aggregator via values-kind.yaml
helm upgrade --install sixtributed ./infra/helm/sixtributed \
  -n $NS --create-namespace -f infra/helm/values-kind.yaml
```

> `infra/helm/values-kind.yaml` menyetel `store.nodes: [smoke-control-plane,
> smoke-worker]` dan nodeAffinity aggregator (pantulan `values-prod.yaml` untuk
> nama node kind). Klaster k3s: pakai `-f infra/helm/values-prod.yaml`.
> Jalankan `./scripts/bootstrap-cluster.sh` hanya bila klaster k3s belum ada
> (idempotent; parameter `NODE_A_IP`, `NODE_B_IP`, `SSH_USER`).

## 2.4 Pasang Sensor Pantai (P5) — profil exam + kunci

```bash
# 1. Secret 'pantai-key' berisi berkas 'key' (satu baris kunci)
printf '%s' "$PANTAI_KEY" > /tmp/pantai-key
kubectl create secret generic pantai-key -n $NS \
  --from-file=key=/tmp/pantai-key \
  --dry-run=client -o yaml | kubectl apply -f -
rm -f /tmp/pantai-key

# 2. Set profil exam (sesuai email asisten)
kubectl set env deploy/sensor-pantai -n $NS PANTAI_PROFILE=exam PANTAI_SEED=42

# 3. Pasang volume key di /var/run/pantai (uncomment blok di manifest, lalu apply)
#    Blok yang diaktifkan di infra/manifests/sensor-pantai.yaml:
#      volumeMounts: - {name: key, mountPath: /var/run/pantai, readOnly: true}
#      volumes:      - name: key
#                      secret: {secretName: pantai-key}
kubectl apply -f infra/manifests/sensor-pantai.yaml
kubectl rollout status deploy/sensor-pantai -n $NS
```

Cek kesehatan sensor (jawaban benar: `{"status":"ok"}`):

```bash
kubectl port-forward -n $NS deploy/sensor-pantai 18080:8080 >/dev/null 2>&1 & SP=$!
sleep 2
curl -s http://localhost:18080/healthz; echo
kill $SP 2>/dev/null
```

## 2.5 Verifikasi status semua service

```bash
kubectl get nodes                                   # 2 nodes, Ready
kubectl get pods -n $NS --no-headers | wc -l        # 26
kubectl get pods -n $NS --no-headers | grep -v Running   # harus kosong
kubectl get pods -n $NS -l app=store-unit           # 6 store pods
kubectl get lease -n $NS aggregator-leader -o jsonpath='{.spec.holderIdentity}'; echo
```

Jika ada pod bermasalah:

```bash
kubectl rollout restart deploy/<nama> -n $NS
helm upgrade sixtributed ./infra/helm/sixtributed -n $NS   # re-apply release
```

## 2.6 Token & health check (semua harus 200/JSON)

```bash
kubectl port-forward -n $NS svc/auth-service 18090:8091 >/dev/null 2>&1 & P1=$!
kubectl port-forward -n $NS svc/aggregator   18092:8090 >/dev/null 2>&1 & P2=$!
sleep 3

# 1. client token (media role)
MEDIA_TOKEN=$(curl -sS -X POST localhost:18090/token \
  -H 'Content-Type: application/json' \
  -d '{"client_id":"media","client_secret":"media-secret"}' | jq -r .access_token)
echo "token len: ${#MEDIA_TOKEN}"

# 2. audit API reachable
curl -sS -H "Authorization: Bearer $AUDIT_TOKEN" \
  'localhost:18092/internal/audit/events?limit=1' | jq '{partial, count: (.items|length)}'

# 3. satellite feed token valid — ingestor tidak looping 401 (harus 0)
kubectl logs -n $NS deploy/feed-ingestor --since=60s | grep -c 401

kill $P1 $P2 2>/dev/null
```

Bila langkah 3 non-zero, pasang ulang token satelit:

```bash
kubectl create secret generic feed-ingestor-secret \
  --from-literal=SATELLITE_TOKEN=$SATELLITE_TOKEN -n $NS \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl rollout restart deploy/feed-ingestor -n $NS
```

## 2.7 Core request paths dengan `time_total`

```bash
kubectl port-forward -n $NS svc/auth-service 18090:8091 >/dev/null 2>&1 & P1=$!
kubectl port-forward -n $NS svc/client-api   18091:8080 >/dev/null 2>&1 & P2=$!
kubectl port-forward -n $NS svc/aggregator   18092:8090 >/dev/null 2>&1 & P3=$!
sleep 3

MEDIA_TOKEN=$(curl -sS -X POST localhost:18090/token \
  -H 'Content-Type: application/json' \
  -d '{"client_id":"media","client_secret":"media-secret"}' | jq -r .access_token)

curl -w '\ntime_total: %{time_total}s\n' -H "Authorization: Bearer $MEDIA_TOKEN" \
  'localhost:18091/api/hazards?limit=5'
curl -w '\ntime_total: %{time_total}s\n' -H "Authorization: Bearer $AUDIT_TOKEN" \
  'localhost:18092/internal/audit/events?limit=5'
curl -w '\ntime_total: %{time_total}s\n' -H "Authorization: Bearer $AUDIT_TOKEN" \
  'localhost:18092/internal/audit/checksum?source=BMKG'

kill $P1 $P2 $P3 2>/dev/null
```

Narasikan: BMKG mock delay ~100 ms, PVMBG 500–3000 ms, audit read =
scatter-gather ke 6 store unit.

---

# Bagian 3 — Demonstrasi & Analisis Skenario Pengujian (P1–P5)

Jalankan live run; jelaskan interaksi antar-service, perubahan state/data,
penanganan event/message, dan respons sistem — bukan hanya hasil akhir.

Buka log Tester Agent di panel samping (wajib tampil di video):

```bash
kubectl logs -n tester-agent -l app=tester-agent -f
```

## Langkah 1 — Verifikasi digest Tester Agent

```bash
# digest harus cocok dengan SPEC (bukan info.txt):
# sustuna/tester-agent@sha256:a8ca530d908419dfc6871cc01b5747655aededfda791bd76f6d80894bed6f00d
grep -o 'sustuna/tester-agent@sha256:[a-f0-9]*' manifest.yaml
```

## Langkah 2 — Pasang Tester Agent

```bash
# Secret di namespace tester-agent, berkas bernama 'key' (dari info.txt)
kubectl create namespace tester-agent --dry-run=client -o yaml | kubectl apply -f -
printf '%s' '27-SixtributedSeventems.0k3Ad7y3cbnMCxeirNVuN7PDydsqpABo8zo2BQBsHP8' > /tmp/ta-key
kubectl create secret generic tester-agent-key -n tester-agent \
  --from-file=key=/tmp/ta-key --dry-run=client -o yaml | kubectl apply -f -
rm -f /tmp/ta-key

kubectl apply -f manifest.yaml
kubectl rollout status ds/tester-agent -n tester-agent
kubectl get pods -n tester-agent -o wide
```

Pastikan 1 pod tester-agent `Running` di **setiap** node termasuk
control-plane. Tangkap layar output ini.

## Langkah 3 — Cek daftar skenario latihan

```bash
kubectl exec -n tester-agent daemonset/tester-agent -- /app list
```

Tersedia: `kill-store`, `wipe-node`, `clock-skew`, `partition`, `kill-leader`,
`schema`. (Untuk rekaman ujian: `/app run exam p1` … `p5`; latihan kapan saja
dengan `/app run practice <nama>`.)

## Langkah 4 — Siapkan Feed Satelit (P4)

Sekali saja, **saat mulai merekam** (panggilan kedua tidak membuat sesi baru):

```bash
curl -X POST -H "Authorization: Bearer $SATELLITE_TOKEN" \
  https://satellite.naufarrel.dev/v1/exam/start
```

Aliran berjalan dari offset 0, kecepatan 60x:

```bash
curl -N --max-time 8 -H "Authorization: Bearer $SATELLITE_TOKEN" \
  https://satellite.naufarrel.dev/v1/stream | head -2
```

## Langkah 5 — Siapkan Sensor Pantai (P5)

Sudah dipasang di Bagian 2.4 (profil `exam`, seed 42, secret `pantai-key` →
`/var/run/pantai`). Verifikasi:

```bash
kubectl port-forward -n $NS deploy/sensor-pantai 18080:8080 >/dev/null 2>&1 & SP=$!
sleep 2
curl -s http://localhost:18080/healthz; echo   # {"status":"ok"}
kill $SP 2>/dev/null
```

---

## Langkah 6 — Demo P1 (kehilangan node penyimpanan)

**1. Tampilkan sebaran shard & replica per node:**

```bash
kubectl get pods -n $NS -l app=store-unit -o wide
kubectl get pods -n $NS -l app=store-unit \
  -o custom-columns='POD:.metadata.name,NODE:.spec.nodeName,SHARD:.metadata.labels.shard,REPLICA:.metadata.labels.replica'
```

> kind-smoke kini 2-node sesuai spek demo: `store.nodes` aktif
> (`values-kind.yaml`) sehingga primary dan standby tiap shard berada di node
> berbeda (shard-0/2 primary di control-plane, shard-1 primary di worker) —
> inilah prasyarat P1. Bandingkan dengan `values-prod.yaml` (`node-a`/`node-b`)
> untuk varian k3s. Node control-plane sudah di-untaint agar schedulable
> (setara server k3s).

**2. Jalankan skenario latihan:**

```bash
kubectl exec -n tester-agent daemonset/tester-agent -- /app run practice kill-store
# untuk uji hilangnya data (wipe):
kubectl exec -n tester-agent daemonset/tester-agent -- /app run practice wipe-node
```

**3. Tampilkan pemulihan — setiap permintaan tetap dijawab (lengkap atau
penanda sebagian):**

```bash
kubectl get pods -n $NS -l app=store-unit -o wide    # lihat pod mati/reschedule
curl -s -H "Authorization: Bearer $AUDIT_TOKEN" \
  'localhost:18092/internal/audit/events?limit=1' | jq '{partial, unavailable_units}'
# partial:false = replica standby masih melayani
# partial:true  = seluruh shard hilang → ditandai, bukan 500
```

**4. Bandingkan jumlah & checksum dengan Audit API:**

```bash
curl -s -H "Authorization: Bearer $AUDIT_TOKEN" \
  'localhost:18092/internal/audit/checksum?source=BMKG' | jq '{count, partial, checksum}'
# catat count+checksum SEBELUM dan SESUDAH kill-store → harus identik
# setelah unit kembali: partial kembali false, count sama
```

Narasikan: sync replication R=2/2 → standby punya semua baris yang sudah
di-ack; auto-promotion ≤7 s; `hazard_id` upsert idempoten.

---

## Langkah 7 — Demo P2 (aggregator dan jam)

```bash
# catat leader sebelumnya
kubectl get lease -n $NS aggregator-leader -o jsonpath='{.spec.holderIdentity}'; echo

kubectl exec -n tester-agent daemonset/tester-agent -- /app run practice kill-leader
kubectl exec -n tester-agent daemonset/tester-agent -- /app run practice clock-skew
```

Tampilkan failover dan tidak ada dua instance menyimpan hasil sama:

```bash
sleep 8
# leader berpindah ke replica lain:
kubectl get lease -n $NS aggregator-leader -o jsonpath='{.spec.holderIdentity}'; echo
kubectl get pods -n $NS -l app=aggregator -o wide

# ingest tetap jalan & tidak ada duplikat:
curl -s -H "Authorization: Bearer $AUDIT_TOKEN" \
  'localhost:18092/internal/audit/events?limit=3' | jq '[.items[].hazard_id] | unique | length'
kubectl logs -n $NS deploy/aggregator --since=3m | grep -i 'leader\|lease\|fence' | tail -10
```

Narasikan: hanya leader yang polling & menulis; lease Kubernetes gagal-over ke
standby; upsert deterministik `hazard_id` mencegah dua instance menyimpan
hasil sama.

---

## Langkah 8 — Demo P3 (skema dan DLQ)

```bash
kubectl exec -n tester-agent daemonset/tester-agent -- /app run practice schema
```

Tampilkan pesan yang gagal diproses, alasannya, dan pemrosesan ulang:

```bash
# pesan terparkir + alasan:
curl -s -H "Authorization: Bearer $AUDIT_TOKEN" \
  'localhost:18092/internal/audit/unprocessed' | jq .

# alasan dari log aggregator (schema-incompatible → parked):
kubectl logs -n $NS deploy/aggregator --since=5m | \
  grep -iE 'park|schema|dlq|unprocessed' | tail -20
```

Setelah skenario memperbaiki skema, pesan di-replay:

```bash
kubectl port-forward -n $NS svc/aggregator 18092:8090 >/dev/null 2>&1 & P=$!
sleep 2
curl -s -X POST -H "Authorization: Bearer $AUDIT_TOKEN" \
  'localhost:18092/internal/admin/replay' | jq .
curl -s -H "Authorization: Bearer $AUDIT_TOKEN" \
  'localhost:18092/internal/admin/replay/stats' | jq .
kill $P 2>/dev/null
# parked count harus turun ke 0 — tidak ada pesan dibuang diam-diam
```

Alternatif manual: `AUDIT_TOKEN=$AUDIT_TOKEN ./scripts/replay.sh --all`.

---

## Langkah 9 — Demo P4 (feed satelit)

Tampilkan aliran Feed Satelit masuk, lalu jumlah kebakaran (WILDFIRE) yang
diperbarui:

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
kill $P 2>/dev/null
```

Narasikan: SSE dari `satellite.naufarrel.dev` → feed-ingestor dedup by key →
Redpanda `detections.raw` → fire-builder → store; `count` tumbuh (live ingest),
`partial:false` = semua 6 unit menjawab.

Opsional — surge/catch-up (harus ≤60 s):

```bash
export SATELLITE_TOKEN AUDIT_TOKEN
export AGGREGATOR_URL=http://localhost:18092
./scripts/surge-test.sh        # cetak time_to_caught_up_seconds= (<=60)
```

---

## Langkah 10 — Demo P5 (sensor pantai)

Tampilkan kejadian kritis sampai penerima notifikasi + latensinya. Uji
gangguan jaringan dengan `partition`:

```bash
kubectl exec -n tester-agent daemonset/tester-agent -- /app run practice partition
```

Sambil partition berjalan, tampilkan respons sistem:

```bash
kubectl get pods -n $NS | grep sensor-pantai
kubectl logs -n $NS deploy/sensor-pantai --tail=5
kubectl logs -n $NS deploy/coastal-gateway --since=30s | grep -iv request_complete | tail -5

# state circuit-breaker & stale serving (port-forward; image tidak punya wget):
kubectl port-forward -n $NS svc/coastal-gateway 18110:8110 >/dev/null 2>&1 & CG=$!
sleep 2
curl -s http://localhost:18110/internal/coastal/stats | jq .
# expect: breaker "open"/"half-open", stale_serving true selama gangguan
kill $CG 2>/dev/null
```

Setelah partition selesai, jalankan ulang — breaker kembali `closed`, sensor
`{"status":"ok"}`:

```bash
kubectl port-forward -n $NS deploy/sensor-pantai 18080:8080 >/dev/null 2>&1 & SP=$!
sleep 2; curl -s http://localhost:18080/healthz; echo; kill $SP 2>/dev/null
```

Narasikan: capture → store → notifier bertahan saat sensor gagal; breaker buka
setelah 3 kegagalan beruntun ("berhenti mengetuk pintu yang tidak pernah
dibuka"), observasi stale tetap disajikan; target 99.5% ≤5 s (lihat
`docs/game-day.md`).

---

## Langkah 11 — Tampilkan log Tester Agent (wajib)

```bash
kubectl logs -n tester-agent -l app=tester-agent -f
```

Setiap gangguan tercatat di sini — biarkan panel ini terlihat selama P1–P5.

---

## Kontingensi per skenario

| Gejala | Perbaikan |
|---|---|
| Pod tidak Running | `kubectl rollout restart deploy/<nama> -n $NS` |
| Seluruh release rusak | `helm upgrade sixtributed ./infra/helm/sixtributed -n $NS` |
| feed-ingestor loop 401 | Pasang ulang secret `SATELLITE_TOKEN` + restart deploy |
| audit 401 | `export AUDIT_TOKEN=smoke-audit-token` |
| auth 401 pada `/api/hazards` | Ambil token baru (JWT kedaluwarsa) |
| `partial:true` saat P1 (harus false) | Store unit mati: `kubectl get pods -l app=store-unit` → restart yang mati |
| port-forward mati tengah skenario | Jalankan ulang baris port-forward tersebut |
| tester-agent tidak ada pod | `kubectl rollout status ds/tester-agent -n tester-agent` |

## Pengumpulan video

POST ke `https://satellite.naufarrel.dev/v1/video` dengan body
`{"url": "https://..."}`. Tenggat: **Rabu, 3 Desember 2026, 23.59 WIB**.
Wajib YouTube, **TANPA shortener**, public/unlisted.
Judul: `Demo IF4031 - <No Kelompok> - <Nama Kelompok> - 2026`.
Sertakan deskripsi ringkasan isi video.
