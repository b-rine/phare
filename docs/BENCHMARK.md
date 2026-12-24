# Pose ingest benchmark

August 2026, Phare commit `3de1616`. Go 1.23, pgx 5.7, PostgreSQL 16 on both sides.
The load generator, both servers and both databases shared a 12-core desktop PC
under WSL. CPU and disk models were not recorded.

Each configuration ran five times. Each run measured 20 s after a 3 s warmup.
The tables show mean ± standard deviation across runs, including for each
latency percentile. All 70 runs finished with zero errors.

## Clients per server, 50 poses per batch

| Target | Conc. | batches/s | records/s | p50 ms | p95 ms | p99 ms |
| ------------------ | ----- | ---------------- | --------------- | ------------ | -------------- | -------------- |
| Phare | 1 | 34.6 ± 5.0 | 1 729 ± 252 | 25.2 ± 1.8 | 49.0 ± 14.4 | 72.1 ± 22.2 |
| Balise (1 worker) | 1 | 13.4 ± 1.7 | 672 ± 87 | 63.2 ± 2.6 | 113.5 ± 47.1 | 205.7 ± 176.6 |
| Balise (4 workers) | 1 | 18.2 ± 0.8 | 911 ± 42 | 49.7 ± 0.9 | 78.7 ± 12.3 | 129.8 ± 33.2 |
| Phare | 8 | 131.0 ± 17.1 | 6 552 ± 857 | 49.5 ± 0.5 | 118.7 ± 57.0 | 196.5 ± 153.8 |
| Balise (1 worker) | 8 | 49.5 ± 4.6 | 2 477 ± 230 | 152.3 ± 17.5 | 250.6 ± 35.0 | 317.3 ± 47.8 |
| Balise (4 workers) | 8 | 91.3 ± 7.6 | 4 564 ± 382 | 81.3 ± 5.9 | 135.1 ± 27.6 | 215.4 ± 88.6 |
| Phare | 32 | 162.6 ± 28.4 | 8 128 ± 1 419 | 162.2 ± 21.0 | 370.4 ± 127.5 | 1231.1 ± 727.2 |
| Balise (1 worker) | 32 | 45.0 ± 7.1 | 2 248 ± 355 | 663.8 ± 87.2 | 1325.8 ± 422.7 | 1852.6 ± 987.9 |
| Balise (4 workers) | 32 | 169.6 ± 17.0 | 8 478 ± 852 | 161.2 ± 26.8 | 358.8 ± 52.0 | 609.5 ± 135.6 |

Phare handled roughly 1.4× as many batches per second as four-worker Balise
at 8 clients. At 32 clients their throughput was similar. Phare's p99 latency
was higher and varied more between runs.

## Poses per batch, 8 clients

| Target | Batch size | batches/s | records/s | p50 ms | p99 ms |
| ------------------ | ---------- | -------------- | ------------------ | ------------ | -------------- |
| Phare | 1 | 146.1 ± 5.9 | 146 ± 6 | 48.9 ± 0.2 | 162.4 ± 43.1 |
| Balise (4 workers) | 1 | 143.2 ± 6.4 | 143 ± 6 | 47.8 ± 3.3 | 142.8 ± 24.1 |
| Phare | 500 | 42.1 ± 7.3 | 21 067 ± 3 628 | 157.2 ± 29.9 | 1128.4 ± 702.9 |
| Balise (4 workers) | 500 | 17.5 ± 1.1 | 8 771 ± 560 | 422.8 ± 27.2 | 976.1 ± 316.5 |

With one pose per request, both services paid for a round trip and a
transaction. Their throughput was similar. At 500 poses per request Phare
wrote 2.4× as many records per second. The difference likely mostly comes
from the insert path. Phare uses pgx `CopyFrom` and Balise uses SQLAlchemy
`add_all`. The experiment does not isolate the cost of either library.

## Go parallelism, 32 clients and 50 poses per batch

| Target | Conc. | batches/s | records/s |
| --------------------- | ----- | ------------ | ------------- |
| Phare, all 12 cores | 32 | 162.6 ± 28.4 | 8 128 ± 1 419 |
| Phare, `GOMAXPROCS=1` | 32 | 180.8 ± 30.8 | 9 038 ± 1 539 |

The spread exceeds the difference between the means. On this machine at
32 clients, the results suggest Phare spent much of its time waiting on
PostgreSQL. `GOMAXPROCS=1` limits concurrent Go execution, not CPU affinity.

## What changed after five runs

The first comparison used one run per configuration. Phare's throughput
at 32 clients varied by 17 % across repeats. The code stayed the same.

| Single-run result | Repeated result |
| --- | --- |
| Phare led by ~1.5× at 32 clients (217.7 vs 148.7 batches/s for four-worker Balise) | Withdrawn. 162.6 ± 28.4 vs 169.6 ± 17.0 is a tie. |
| Balise led at batch size 1 (146.6 vs 144.1) | The order reversed within the noise. Phare 146.1 ± 5.9 vs Balise 143.2 ± 6.4. |
| Phare led by 1.5× at batch size 500 | The lead grew to 2.4× (21 067 ± 3 628 vs 8 771 ± 560 records/s). |
| `GOMAXPROCS=1` cost ~2 % | No measurable cost. The difference fits within one standard deviation either way. |

## Limits

- Ratios depend heavily on commit latency. Each batch needs a transaction.
- Balise routes inserts to TimescaleDB chunks. Phare writes to plain tables.
  The cost of chunk routing was not measured separately.
- The client competed with the servers and databases for CPU.
- Phare used a 16-connection pool. Balise used SQLAlchemy's default async pool.
  Each Uvicorn worker runs its own application instance.
- Only four-worker Balise ran the batch-size sweep. These results compare
  whole systems. They cannot isolate the effect of language choice.
- Five runs give little precision for small differences. Treat gaps under
  about 20 % as unproven.

## Approximate reproduction

The Balise commit was not recorded. Use Phare at `3de1616` and a sibling
`../balise` checkout with migrations through `0004`. Install Go, Docker
Compose, uv and Python 3.12. Run the blocks in one Bash shell from Phare.
Keep other workloads off the machine, including tests.

Use a fresh project. The reset erases both scratch databases. The following
function defines separate PostgreSQL 16 instances on loopback.

```bash
bench_db() {
  docker compose -p phare-bench -f - "$@" <<'YAML'
services:
  phare:
    image: postgres:16
    environment: {POSTGRES_USER: phare, POSTGRES_PASSWORD: phare, POSTGRES_DB: phare}
    ports: ["127.0.0.1:35438:5432"]
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U phare"]
  balise:
    image: timescale/timescaledb:latest-pg16
    environment: {POSTGRES_USER: balise, POSTGRES_PASSWORD: balise, POSTGRES_DB: balise}
    ports: ["127.0.0.1:35432:5432"]
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U balise"]
YAML
}
bench_db up -d --wait
bench_db exec -T balise psql -U balise -c 'CREATE DATABASE phare_bench'
go build -o phare ./cmd/phare
go build -o bin-loadgen ./scripts/loadgen
export DATABASE_URL=postgres://phare:phare@127.0.0.1:35438/phare
export API_KEY=phare-dev-key ADDR=127.0.0.1:8090
./phare &
phare_pid=$!
```

Stamping `0003` skips creation of the Grafana role. The benchmark needs
only the API. Keep the blob folders on the same filesystem.

```bash
balise_db=postgresql+asyncpg://balise:balise@127.0.0.1:35432/phare_bench
(
  set -e
  cd ../balise
  uv sync --locked
  export DATABASE_URL="$balise_db"
  .venv/bin/python -m alembic upgrade 0002
  .venv/bin/python -m alembic stamp 0003
  .venv/bin/python -m alembic upgrade 0004
)
mkdir -p /tmp/pb/spool /tmp/pb/blobs
start_balise() {
  (
    cd ../balise || exit 1
    export DATABASE_URL="$balise_db" API_KEY=bench BLOB_BACKEND=local
    export BLOB_SPOOL_ROOT=/tmp/pb/spool BLOB_LOCAL_ROOT=/tmp/pb/blobs
    exec .venv/bin/uvicorn app.main:app --host 127.0.0.1 --port 8091 --workers "$1"
  ) &
  balise_pid=$!
}
start_balise 1
```

Wait for both servers to start. Reset once before the sweep so leftover
rows and autovacuum work do not distort insert times.

```bash
reset_db() {
  bench_db exec -T "$1" psql -U "$1" -d "$2" -v ON_ERROR_STOP=1 \
    -c 'TRUNCATE poses, imu_samples, frame_meta, ttc_estimates, fpga_metrics, ingest_batches, runs RESTART IDENTITY CASCADE' \
    -c 'VACUUM FULL ANALYZE'
}
reset_db phare phare
reset_db balise phare_bench
mkdir -p bench-results
measure() {
  local label="$1-c$4-b$5" n
  for n in 1 2 3 4 5; do
    ./bin-loadgen -target "http://127.0.0.1:$2" -api-key "$3" \
      -stream poses -concurrency "$4" -batch-size "$5" -warmup 3s -duration 20s \
      -label "$label" > "bench-results/$label-$n.json" || return 1
  done
}
for c in 1 8 32; do
  measure phare 8090 phare-dev-key "$c" 50
  measure balise1 8091 bench "$c" 50
done
kill "$balise_pid"
wait "$balise_pid"
start_balise 4
```

Wait for all four workers, then continue sequentially.

```bash
for c in 1 8 32; do measure balise4 8091 bench "$c" 50; done
for size in 1 500; do
  measure phare 8090 phare-dev-key 8 "$size"
  measure balise4 8091 bench 8 "$size"
done
kill "$phare_pid"
wait "$phare_pid"
GOMAXPROCS=1 ./phare &
phare_pid=$!
```

Once Phare is listening again, run the last configuration. Remove only the
scratch project created above. Group the JSON files by label and compute
the mean and standard deviation of each metric across the five files.

```bash
measure phare-single 8090 phare-dev-key 32 50
kill "$phare_pid" "$balise_pid"
wait "$phare_pid" "$balise_pid"
bench_db down -v
```
