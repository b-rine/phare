# Phare

Phare is a second implementation of Balise's telemetry ingest API, written in Go on plain PostgreSQL.

With only one implementation, nothing separated the contract from Balise's own habits.
Phare shares no code with Balise and uses a different language, HTTP stack and database driver, with no ORM.
Planning a second implementation exposed two gaps in the contract document:

- It left out `GET /runs/{id}/{stream}`, which Mirage's live tests need to count stored rows.
- It described the new run's ID as `run_id`, but Mirage reads it from `id`.

## Related projects

```mermaid
flowchart LR
    scenario["Scenario YAML<br/>path, sensors, faults"] --> mirage["<b>Mirage</b><br/>sends, retries, duplicates;<br/>tests count stored rows"]
    mirage -->|"same HTTP contract"| balise["<b>Balise</b><br/>Python, FastAPI"]
    mirage -->|"same HTTP contract"| phare["<b>Phare</b><br/>Go, net/http"]
    balise --> tsdb[("TimescaleDB")]
    phare --> pg[("PostgreSQL")]
```

Each run targets one backend; only the URL and API key change.

| Repo | What it is |
|---|---|
| [balise](https://github.com/b-rine/balise) | Telemetry ingest and query API in Python, on TimescaleDB. Start here. |
| [mirage](https://github.com/b-rine/mirage) | Generates synthetic runs with faults, and holds the [ingest contract](https://github.com/b-rine/mirage/blob/main/docs/INGEST_CONTRACT.md). |
| **phare** | A second implementation of the contract in Go, on plain PostgreSQL. |

## Batch retries

Keep the same `batch_id` UUID on retry. Phare claims each batch in the transaction that writes its records.

```sql
INSERT INTO ingest_batches (run_id, stream, batch_id) VALUES ($1, $2, $3)
ON CONFLICT (run_id, stream, batch_id) DO NOTHING
RETURNING batch_id
```

A new key returns a row and Phare writes the records. A conflict skips the write. Both return 202.
A replay with different valid records drops the new data. See [Design](docs/DESIGN.md) for validation and rollback.

## Differences from Balise

| Feature | Phare | Balise |
|---|---|---|
| Storage | PostgreSQL tables, pgx COPY | TimescaleDB hypertables, SQLAlchemy |
| Queries | Raw streams | Raw streams, downsampling, run lists and summaries |
| New frame batches | Checks reference syntax | Also checks that blobs exist |
| JSON body limit | 64 MiB by default | No application cap |
| Raw read without `limit` | Up to 50,000 rows | Uncapped |
| `mark_ended` | JSON boolean | Also accepts values such as `"true"` |

## Quick start

Install Go 1.27, Docker Compose, curl 7.82 or later, and jq. From the repo root, start PostgreSQL and Phare.

```bash
docker compose up -d --wait db
go run ./cmd/phare
```

In another terminal, replay one pose. Expect `accepted`, then `duplicate`, and one stored row.

```bash
base=http://127.0.0.1:8090
key='X-API-Key: phare-dev-key'
run=$(curl -fsS -H "$key" --json '{"platform":"demo","source_type":"sim"}' "$base/runs" | jq -er .id)
batch='{"batch_id":"3f0f0a5e-2b31-4e6a-9a0f-9a0f3f0f0a5e",
  "records":[{"seq":0,"t":0,"x":0,"y":0,"z":0,"qw":1,"qx":0,"qy":0,"qz":0}]}'
for attempt in 1 2; do
  curl -fsS -H "$key" --json "$batch" "$base/runs/$run/poses" | jq .status
done
curl -fsS -H "$key" "$base/runs/$run/poses" | jq .
```

## Results

Three live Mirage tests (duplicate resend, retry after a simulated client-side drop, late delivery) pass unchanged against Phare and Balise. They send poses and IMU and read back poses only.
On 2026-12-24 Mirage `0331657` tested Balise `a860eed` (TimescaleDB on PostgreSQL 16) and Phare `97ee6a7` (PostgreSQL 19).

The [August 2026 benchmark](docs/BENCHMARK.md) used PostgreSQL 16 and 50 poses per batch.
Rates are batches/s, shown as mean ± standard deviation over five runs.

| Clients | Phare | Balise (4 workers) |
|---|---|---|
| 1 | 34.6 ± 5.0 | 18.2 ± 0.8 |
| 8 | 131.0 ± 17.1 | 91.3 ± 7.6 |
| 32 | 162.6 ± 28.4 | 169.6 ± 17.0 |

The two tie at 32 clients. Phare's p99 latency there was about twice Balise's
(1231.1 ± 727.2 ms against 609.5 ± 135.6 ms), with too much spread over five runs to be sure.
At 8 clients they tie with one pose per batch, and Phare writes 2.4× as many records with 500.

The insert paths and storage engines differ, so this does not compare Go with Python.
The ratios also depend heavily on how fast the disk commits.

## Configuration

| Variable | Default | Purpose |
|---|---|---|
| `DATABASE_URL` | `postgres://phare:phare@localhost:5438/phare` | Server database |
| `PHARE_TEST_DATABASE_URL` | `postgres://phare:phare@localhost:5438/phare` | Test database |
| `API_KEY` | `phare-dev-key` | `X-API-Key` except on `/health` |
| `ADDR` | `127.0.0.1:8090` | HTTP listen address |
| `DB_MAX_CONNS` | `16` | Pool size limit |
| `MAX_BODY_BYTES` | `67108864` | Body size limit in bytes |

The default API key is public. Set your own before you listen on another address.

## Testing

The tests write to the database, so use a disposable one. Without a database the integration tests skip; use `-v` to check.

```bash
go test -count=1 -race -v ./...
golangci-lint run ./...
```

See [Soak testing](docs/SOAK.md) for fault injection. [MIT license](LICENSE).
