# Phare

Independent Go implementation of Balise's idempotent-batch telemetry ingest contract, verified by Mirage

## Overview

Phare implements the same ingest contract as [`balise`](https://github.com/b-rine/balise). [`mirage`](https://github.com/b-rine/mirage) exercises that contract against both services.

Full design rationale and the pre-implementation review: [`docs/PLAN.md`](./docs/PLAN.md).

### Why this exists

Balise's ingest API was designed generically, and Mirage was written to speak "the generic ingest contract" rather than to speak Balise. But a contract with one implementation is an untested claim. Every assumption Balise happened to make is indistinguishable from a requirement, because nothing has ever had to disagree with it.

Phare is the disagreement. It is written in a different language, on a different HTTP stack, with a different database driver, no ORM, and plain PostgreSQL instead of TimescaleDB — and then Mirage's existing conformance suite is pointed at it, **unchanged**. What survives that is contract. What doesn't was a Balise implementation detail wearing a contract's clothes.

Two things came out of it, both real:

- **`GET /runs/{id}/{stream}` was missing from the contract document.** Mirage's live conformance tests prove the idempotency guarantee by reading a stream back and counting rows. A backend implementing only the three documented write routes cannot pass Mirage's own suite, however correct its ingest is.
- **The run id comes back as `id`, not `run_id`.** The document's `→ run_id` arrow described the value and read like the field name. Mirage's client does `resp.json()["id"]`.

The [plan](./docs/PLAN.md) records the read-back documentation fix in Mirage and spells out the response shapes, including the successful response for duplicate batches.

**What it is not.** Not a fork of Balise, not a replacement for it, and not a general telemetry backend. It implements the ingest path and the read-back its conformance suite needs — nothing else. See [Scope](#scope).

### Where it fits

| Project                                      | Relationship                                                                                                                                                    |
| -------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [`balise`](https://github.com/b-rine/balise) | The reference implementation. Phare matches its ingest semantics field for field; the differences are listed below and are all deliberate.                      |
| [`mirage`](https://github.com/b-rine/mirage) | The conformance authority. Its suite is what decides whether Phare implements the contract, and it runs against both backends with only the target URL changed. |

### The two decisions that matter

**Idempotent batched writes.** Every ingest batch carries a client-generated `batch_id` (a UUID), assigned once and never regenerated on retry. A small `ingest_batches` ledger table decides acceptance:

```sql
INSERT INTO ingest_batches (run_id, stream, batch_id)
VALUES ($1, $2, $3)
ON CONFLICT (run_id, stream, batch_id) DO NOTHING
RETURNING batch_id
```

A returned row means the batch is new and its records get inserted in the same transaction. No returned row means it was already processed, so nothing is written and the response is still a success — `202 {"status": "duplicate"}` instead of `202 {"status": "accepted"}`. That is what makes it safe for a capture device to buffer a batch through a network drop and blindly resend it.

The claim _is_ the decision, not a `SELECT` followed by an `INSERT`, which would race. Under READ COMMITTED, a second claimant of the same key blocks on the winner's uncommitted row and then sees zero rows — so no application-level retry or advisory lock is involved. `internal/api/ledger_test.go` fires 24 concurrent writers at one `batch_id` and asserts exactly one `accepted`, 23 `duplicate`, and exactly one batch worth of rows.

A rejected batch leaves no ledger row either. Every record is validated before the transaction opens, and any in-transaction failure rolls the claim back with the records — so a client that fixes its payload and resends under the same `batch_id` is accepted rather than being told "duplicate" and silently losing the batch.

**Timestamp policy.** `t` is a monotonic offset in seconds from the start of the run, never wall-clock. `runs.started_at` holds the one wall-clock timestamp; anything needing absolute time computes `started_at + t`. **A negative `t` is legal** — a record can predate the instant `started_at` was stamped — and so is an out-of-order `t`. What is _not_ legal is a non-finite one: `NaN`, `±Infinity` and out-of-range literals like `1e999` are rejected with `422` everywhere they can appear, including nested inside `config_json`, `cov_json` and `bbox_json`, because a stored non-finite value serialises to a bare `NaN` token that is not valid JSON. For the same round-trip reason, text fields reject the NUL character and integers are bounded to the width of the column they fill.

### Scope

**In scope:** the ingest path above, the idempotency ledger, the validation rules, and the raw read-back Mirage's conformance suite needs.

**Deliberately out of scope**, and why:

- **Query and downsampling API.** No `bucket_seconds`/`agg`, no cross-run `GET /ttc` filter, no `GET /runs` listing, no `GET /runs/{id}/summary`. None of it is part of the ingest contract, and Balise already has it.
- **Blob storage.** No `PUT/GET/HEAD /blobs/{ref}`. Consequently `POST /runs/{id}/frames` validates that `blob_ref` matches `^sha256:[0-9a-f]{64}$` but **does not check that the blob exists**, where Balise returns `422 {"detail":{"missing_blob_refs":[...]}}`. This is the one real behavioural difference on the ingest path. Implementing the check faithfully without a blob store would mean every frame batch fails, which is strictly worse than not implementing it. Mirage generates no frames, so nothing in the conformance suite touches this.
- **TimescaleDB.** Balise's stream tables are hypertables partitioned on `received_at`. That is a _storage_ policy for chunking and retention, not part of the contract — nothing observable through the API depends on it — so Phare uses plain `postgres:16` tables. It is also a benchmark confound, disclosed below.
- **Web UI, Grafana, ingest client library.**

One more known difference: a `422` body here is `{"detail": "<message>"}`, a string. Balise's is `{"detail": [{type, loc, msg, input}, ...]}` — Pydantic's internal error representation. The status codes are identical, and the status code is the contract; the body of a 4xx is not. Mirage reads neither.

## Tech stack

Phare uses Go and its standard-library `net/http` server, PostgreSQL 16, and pgx v5 for connection pooling and bulk inserts. Docker Compose runs the local database.

## Getting started

Prerequisites include Go 1.27 or later and Docker with Compose. The examples in [Usage](#usage) also use `curl` and `jq`.

### Running locally

From the repository root, start PostgreSQL and build the service.

```bash
docker compose up -d --wait db
go build -o phare ./cmd/phare
```

Start Phare with a key of your choice.

```bash
API_KEY='<your-key>' ./phare
```

Compose publishes PostgreSQL on host port 5438, and Phare listens on port 8090 by default. Phare applies its embedded schema at startup, so there is no separate migration command.

```bash
curl http://localhost:8090/health
```

The health endpoint returns `{"status":"ok"}` without authentication.

## Usage

Use the same key you set when starting Phare.

```bash
API_KEY='<your-key>'

  # open a run
RUN=$(curl -s -X POST http://localhost:8090/runs \
  -H "X-API-Key: $API_KEY" -H "Content-Type: application/json" \
  -d '{"platform":"jetson-orin-nano","source_type":"real"}' | jq -r .id)

  # write a batch — reuse batch_id verbatim on every retry
curl -X POST http://localhost:8090/runs/$RUN/poses \
  -H "X-API-Key: $API_KEY" -H "Content-Type: application/json" \
  -d '{
        "batch_id": "3f0f0a5e-2b31-4e6a-9a0f-9a0f3f0f0a5e",
        "records": [
          {"seq": 0, "t": 0.00, "x": 0.0, "y": 0.0, "z": 0.0, "qw": 1, "qx": 0, "qy": 0, "qz": 0},
          {"seq": 1, "t": 0.05, "x": 0.1, "y": 0.0, "z": 0.0, "qw": 1, "qx": 0, "qy": 0, "qz": 0}
        ]
      }'                                    # 202 {"status":"accepted"}; replaying it → "duplicate"

  # read it back, and close the run
curl -H "X-API-Key: $API_KEY" "http://localhost:8090/runs/$RUN/poses?t_start=0&t_end=30"
curl -X PATCH "http://localhost:8090/runs/$RUN" \
  -H "X-API-Key: $API_KEY" -H "Content-Type: application/json" \
  -d '{"mark_ended": true, "ground_truth_end_pose_json": {"x": 12.0, "y": 0.5, "z": 0.0}}'
```

### API surface

```
GET   /health                              # no API key required

POST  /runs                                # 201, returns the full run record; the id is `id`
PATCH /runs/{id}                           # 200; mark_ended, ground_truth_end_pose_json

POST  /runs/{id}/poses                     # 202 {"status":"accepted"|"duplicate"}
POST  /runs/{id}/imu
POST  /runs/{id}/frames
POST  /runs/{id}/ttc
POST  /runs/{id}/fpga_metrics

GET   /runs/{id}/{stream}?t_start=&t_end=&limit=    # read-back, ordered by ascending t
```

`PATCH` distinguishes absent from null: omitting `ground_truth_end_pose_json` leaves it unchanged, an explicit `null` clears it, and an object replaces it.

The read-back is ordered by ascending `t` and then by `id`. `t` is a client clock, so ties are ordinary, and without the tiebreaker a `limit` would return an arbitrary subset that two identical requests could disagree on. A request that names no `limit` gets 50 000 — the same ceiling an explicit `limit` may ask for, so the rule is "never more than this, whether or not you ask" — see [Hardening](#hardening).

## Configuration

| Variable                  | Purpose                                                                           |
| ------------------------- | --------------------------------------------------------------------------------- |
| `DATABASE_URL`            | PostgreSQL connection string.                                                     |
| `API_KEY`                 | Key required in the `X-API-Key` header on all registered routes except `/health`. |
| `ADDR`                    | HTTP listen address.                                                              |
| `DB_MAX_CONNS`            | Maximum pgx pool size.                                                            |
| `MAX_BODY_BYTES`          | Maximum request body size. See [Hardening](#hardening).                           |
| `PHARE_TEST_DATABASE_URL` | PostgreSQL connection string for the integration tests.                           |

### Hardening

Phare was audited against its own documentation after it was written: [`docs/GAP_AUDIT.md`](./docs/GAP_AUDIT.md) records seventeen findings and their fixes, the one finding an independent review demolished, and what that review caught which the audit had missed.

Three of those fixes are **deliberate divergences from the reference implementation**, made where the contract is silent and the silence is a denial-of-service surface rather than a specification:

| Behaviour                 | Phare                                                                | Balise                                                       | Why                                                                                                                                                                                             |
| ------------------------- | -------------------------------------------------------------------- | ------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Request body limit        | `413` above the configured request body limit                        | none on the JSON path (its 32 MiB limit is for blob uploads) | An unbounded read buffers an attacker-chosen body per connection. The default is the size Phare already silently truncated at, so nothing that worked before fails now — and it is configurable |
| Read-back with no `limit` | capped at 50 000 rows, the same ceiling an explicit `limit` may name | unbounded                                                    | An unlimited read materialises the whole run twice: as row maps, then as the marshalled response                                                                                                |
| Server timeouts           | explicit read, write and idle timeouts                               | uvicorn defaults                                             | Without a `ReadTimeout`, a client that completes its headers and then dribbles the body pins a goroutine and a socket indefinitely                                                              |

Everything else the audit changed moved Phare **towards** the reference rather than away from it: a non-JSON `Content-Type` is now a `422` as FastAPI makes it, a run id outside int32 is a `404` at any width as Python's unbounded `int` makes it, and a body that is not valid UTF-8 is refused instead of being silently rewritten.

## Testing

```bash
docker compose up -d --wait db
go test -race ./...
golangci-lint run ./...   # v2.15.0, as pinned in CI
```

The integration tests use PostgreSQL. They cover the ledger under 24-way concurrency (same `batch_id` and distinct `batch_id`s), the "rejected batch leaves no claim" property, the full validation matrix per stream, `PATCH`'s absent/null/present semantics, and that routing precedes authentication so an unknown path is a 404 rather than a 401. The hardening tests cover the audit’s request-handling, ordering, rollback, and schema-bootstrap cases.

Two of those deserve calling out, because they are the ones a passing suite would otherwise never reach. `TestFailureAfterTheClaimRollsTheClaimBack` installs a Postgres trigger that raises on insert, so the transaction fails _after_ the ledger claim rather than before it, and asserts that the claim is gone and the same `batch_id` is still accepted on retry after the failed transaction. `TestReadBackOrderIsDeterministicUnderTiedT` writes 200 records that share one `t` and requires twelve identical `limit=25` requests to return the same rows.

### Soak

Use a running Phare instance and a disposable test database. Supply the server key with `-api-key` and, if needed, the database connection string with `-db`.

`scripts/soak` drives a running server over real HTTP with concurrent mixed traffic — fresh batches, deliberate duplicate resends, the same batch fired from four goroutines at once, adversarial rejects, run creation and `mark_ended` patches — and re-checks the database invariants in **one REPEATABLE READ snapshot per pass**, so a batch that is committing is either wholly visible or wholly invisible and "half a batch" is a real defect rather than a torn read.

```bash
go run ./scripts/soak -api-key '<your-key>' -duration 3m -workers 24 -runs 8
```

Six invariants are checked every three seconds by default: every stream row and ledger entry references an existing run; every ledger claim is backed by exactly the batch the client sent, never fewer rows and never more; no record exists under a `batch_id` the ledger has not claimed; per-`(run, stream)` row counts equal the sum of the claimed batches' sizes; no `NaN` or `±Infinity` is ever stored; and the checked text columns contain none of the control characters the soak checker scans for. Any 5xx is itself a violation.

A check that has never been seen to fail is not evidence of anything, so `-inject` corrupts the database directly, behind the server's back, and `-inject-after` does it _mid-soak_ — which is the part that matters, because the expected-state model lives in the soak process and a batch corrupted after another process has exited is simply unknown to it. The run verifies that the named fault triggers its expected check and fails if that check does not fire.

```bash
go run ./scripts/soak -api-key '<your-key>' -duration 20s -inject partial-batch -inject-after 8s
```

| Fault                                                          | Caught by                  |
| -------------------------------------------------------------- | -------------------------- |
| `partial-batch` — delete one record of a committed batch       | `ledger_matches_records`   |
| `duplicate-records` — re-insert a batch's rows                 | `ledger_matches_records`   |
| `orphan-ledger` — a claim with no records                      | `ledger_matches_records`   |
| `unclaimed-records` — a row under a `batch_id` nothing claimed | `no_unclaimed_records`     |
| `nan-row` — set `poses.x` to `NaN` on one row                  | `no_non_finite`            |
| `control-char-text` — append `chr(1)` to a text column         | `no_control_chars_in_text` |
| `orphan-run` — drop the FK, insert a row under a missing run   | `every_rows_run_exists`    |

`orphan-ledger` is the one that improved the checks rather than confirming them: it was not caught at first, because the size comparison only covered batches the soak had itself declared. A ledger claim with **zero** records is a violation whether or not this process knows the batch — `records` is never empty and the snapshot is atomic — and the check says so now.

Postgres cannot store `U+0000` in `text` or `jsonb` at all, so a scan for one would be unfalsifiable; the storage-side check is for the neighbouring C0 control characters the NUL rule implies, and the API-level NUL rejection is covered by the test suite instead.

### Conformance

The conformance suite runs against a live Phare instance. From the root of a [Mirage](https://github.com/b-rine/mirage) checkout with its virtual environment set up, run:

```bash
MIRAGE_TEST_BALISE_URL=http://127.0.0.1:8090 \
MIRAGE_TEST_BALISE_API_KEY='<your-key>' \
.venv/bin/pytest -q
```

The live cases check for duplicate-free batch replays, complete delivery through a network drop and exactly-once delivery for late batches. The [gap audit](./docs/GAP_AUDIT.md) records a passing run against the pre-audit implementation and identifies compatibility gaps the suite did not exercise.

The Mirage CLI also exercises retries, duplicate resends and network faults against Phare over HTTP.

```bash
.venv/bin/mirage run scenarios/network-flaky-loop.yaml \
  --target http://127.0.0.1:8090 --api-key '<your-key>'
```

### Benchmark

The following results are from the benchmark recorded in commit `3de1616`.

One load generator (`scripts/loadgen`), one machine, both servers and both
databases on that same machine, PostgreSQL 16 on both sides. 20 s measured after
a 3 s warmup, `poses` stream throughout.

**Every configuration is five runs, reported as mean ± standard deviation.** The
first version of this table was a single run per configuration, and re-running it
properly changed one of its conclusions — see
[What changed when this was re-run](#what-changed-when-this-was-re-run). Both
databases are reset before the sweep, because measuring an insert path against a
table with a million rows of test data in it measures autovacuum as much as it
measures the server.

**Read the caveats before the numbers** — several of these comparisons are not
apples to apples, and the interesting result is in the batch-size sweep, not the
headline.

#### Concurrency sweep, batch size 50

| Target             | Conc. | batches/s        | records/s       | p50 ms       | p95 ms         | p99 ms         |
| ------------------ | ----- | ---------------- | --------------- | ------------ | -------------- | -------------- |
| **Phare**          | 1     | **34.6 ± 5.0**   | **1 729 ± 252** | 25.2 ± 1.8   | 49.0 ± 14.4    | 72.1 ± 22.2    |
| Balise (1 worker)  | 1     | 13.4 ± 1.7       | 672 ± 87        | 63.2 ± 2.6   | 113.5 ± 47.1   | 205.7 ± 176.6  |
| Balise (4 workers) | 1     | 18.2 ± 0.8       | 911 ± 42        | 49.7 ± 0.9   | 78.7 ± 12.3    | 129.8 ± 33.2   |
| **Phare**          | 8     | **131.0 ± 17.1** | **6 552 ± 857** | 49.5 ± 0.5   | 118.7 ± 57.0   | 196.5 ± 153.8  |
| Balise (1 worker)  | 8     | 49.5 ± 4.6       | 2 477 ± 230     | 152.3 ± 17.5 | 250.6 ± 35.0   | 317.3 ± 47.8   |
| Balise (4 workers) | 8     | 91.3 ± 7.6       | 4 564 ± 382     | 81.3 ± 5.9   | 135.1 ± 27.6   | 215.4 ± 88.6   |
| Phare              | 32    | 162.6 ± 28.4     | 8 128 ± 1 419   | 162.2 ± 21.0 | 370.4 ± 127.5  | 1231.1 ± 727.2 |
| Balise (1 worker)  | 32    | 45.0 ± 7.1       | 2 248 ± 355     | 663.8 ± 87.2 | 1325.8 ± 422.7 | 1852.6 ± 987.9 |
| Balise (4 workers) | 32    | 169.6 ± 17.0     | 8 478 ± 852     | 161.2 ± 26.8 | 358.8 ± 52.0   | 609.5 ± 135.6  |

Zero errors in all 70 runs.

**At concurrency 32 the two are tied.** 162.6 ± 28.4 against 169.6 ± 17.0 is a
difference of about a quarter of one standard deviation. Phare's lead is real at
concurrency 1 and 8 — roughly 1.4× over four-worker Balise at 8 — and it is gone
by 32, where both stacks are limited by the same Postgres.

#### Batch-size sweep, concurrency 8 — the honest part

| Target             | Batch size | batches/s      | records/s          | p50 ms       | p99 ms         |
| ------------------ | ---------- | -------------- | ------------------ | ------------ | -------------- |
| Phare              | 1          | 146.1 ± 5.9    | 146 ± 6            | 48.9 ± 0.2   | 162.4 ± 43.1   |
| Balise (4 workers) | 1          | 143.2 ± 6.4    | 143 ± 6            | 47.8 ± 3.3   | 142.8 ± 24.1   |
| **Phare**          | 500        | **42.1 ± 7.3** | **21 067 ± 3 628** | 157.2 ± 29.9 | 1128.4 ± 702.9 |
| Balise (4 workers) | 500        | 17.5 ± 1.1     | 8 771 ± 560        | 422.8 ± 27.2 | 976.1 ± 316.5  |

**At batch size 1 there is no difference.** 146.1 ± 5.9 versus 143.2 ± 6.4 — the
error bars overlap almost completely. With one record per request there is
nothing to batch: the cost is one HTTP round trip plus one transaction, and both
stacks pay it identically.

Phare's advantage is entirely in the per-record insert path (`COPY` via pgx
versus SQLAlchemy's per-row INSERTs), and it grows with batch size: a **2.4×**
records/s advantage at batch 500, against parity at batch 1. That is a _design_
difference — no ORM — far more than a language one.

#### Is it just "Go uses every core"?

No. Pinning the Phare server to a single core costs it nothing measurable:

| Target                | Conc. | batches/s    | records/s     |
| --------------------- | ----- | ------------ | ------------- |
| Phare, all 12 cores   | 32    | 162.6 ± 28.4 | 8 128 ± 1 419 |
| Phare, `GOMAXPROCS=1` | 32    | 180.8 ± 30.8 | 9 038 ± 1 539 |

The single-core figure is nominally _higher_, which is not a real effect either —
both are one standard deviation wide and they overlap. The point stands and is
now better supported than it was: the server is not CPU-bound, it is waiting on
Postgres. So the gap over Balise is not a core-count artefact — but by the same
token it is not evidence of Go being a faster language.

#### What changed when this was re-run

The original table was one run per configuration. Repeating it five times per
configuration changed one conclusion and strengthened another:

| Claim in the single-run table                                         | Status after n=5                                                                                                                                   |
| --------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------- |
| Phare 217.7 vs 4-worker Balise 148.7 at concurrency 32 — a ~1.5× lead | **Withdrawn.** 162.6 ± 28.4 vs 169.6 ± 17.0: a tie. The original figures were one draw each from distributions this wide                           |
| Balise marginally ahead at batch size 1 (146.6 vs 144.1)              | **Confirmed as noise**, which is what the text already said. It now measures 146.1 ± 5.9 vs 143.2 ± 6.4 — the sign flipped, the conclusion did not |
| Phare 1.5× ahead at batch size 500                                    | **Strengthened** to 2.4× (21 067 ± 3 628 vs 8 771 ± 560 records/s)                                                                                 |
| `GOMAXPROCS=1` costs ~2 %                                             | **Confirmed**, and better supported: the difference is inside one standard deviation in _either_ direction                                         |

The lesson is in the standard deviations. Phare at concurrency 32 varies by 17 %
run to run; the original single-run number happened to land high and the
comparison happened to land in its favour. Nothing about the code changed between
the two tables.

#### Caveats

- **The storage layers differ, and this is the largest unquantified confound.**
  Balise's stream tables are TimescaleDB hypertables (chunk routing on every
  insert); Phare's are plain Postgres tables. Some of the gap is that, not the
  application. Making this apples-to-apples would mean adding TimescaleDB to
  Phare purely to be slower, which is not a thing worth building.
- **The insert paths differ by design.** pgx `CopyFrom` versus SQLAlchemy ORM
  `add_all`. This is the intended comparison — "no ORM" is a stated design
  choice — but it is a library choice, not a language verdict.
- **The client shares the box** with both servers and both databases, so it
  competes for CPU and every absolute number is lower than a two-box setup would
  give. Ratios are more trustworthy than absolutes.
- **Pool sizes are not matched**: Phare uses a 16-connection pgx pool; Balise
  uses SQLAlchemy's default async pool. Both were left at their own defaults
  rather than tuned, in either direction.
- **Balise is measured at both 1 and 4 uvicorn workers.** One worker is its
  documented posture; four is a fairer fight, and it is the four-worker numbers
  that appear in the batch-size sweep.
- **Five runs is enough to see that a difference is inside the noise, and not
  enough to resolve a small one.** Treat any gap under about 20 % as unproven.

#### Reproducing

Follow [Running locally](#running-locally) to start Phare and use a separate scratch database for Balise. The [benchmark plan](./docs/PLAN.md#benchmark-method) describes the two-server setup, with Balise listening on port 8091. For comparable runs, start with clean scratch databases and run the load generators in sequence.

From the Phare repository root, build the load generator and run each configuration five times. The example uses concurrency 8 and a batch size of 50.

```bash
go build -o bin-loadgen ./scripts/loadgen
for n in 1 2 3 4 5; do
  ./bin-loadgen -target http://127.0.0.1:8090 -api-key '<your-phare-key>' \
    -concurrency 8 -batch-size 50 -warmup 3s -duration 20s -label phare-c8 > phare-c8-$n.json
  ./bin-loadgen -target http://127.0.0.1:8091 -api-key '<your-balise-key>' \
    -concurrency 8 -batch-size 50 -warmup 3s -duration 20s -label balise-c8 > balise-c8-$n.json
done
```

Stop both servers and remove the scratch database after the sweep. Keep other workloads off the benchmark machine.

## License

This project is licensed under the MIT License. See [LICENSE](LICENSE) for details.
