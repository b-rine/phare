# Phare — implementation plan

## What this is

Phare is a **second, independent implementation** of the generic idempotent-batch
ingest contract documented in
[`MIRAGE_OVERVIEW.md` § "The Generic Ingest Contract"](../../mirage/MIRAGE_OVERVIEW.md)
— written in Go, on plain PostgreSQL, with no ORM. It is *not* a port of Balise:
no Balise code is copied, and the only shared artefacts are the contract document
and Mirage's contract-level conformance suite.

The deliverable is not "a Go telemetry server". It is **evidence that the contract
is implementation-agnostic**: the same Mirage conformance suite, unchanged, must
pass against Balise (Python/FastAPI/SQLAlchemy/TimescaleDB) and against Phare
(Go/net-http/pgx/plain Postgres). Anything Mirage relies on that the contract
document does not state is a documentation bug, and gets recorded and fixed in
Mirage's document.

## Scope

**In scope — the ingest path.**

```
GET    /health                          # no auth
POST   /runs                            # 201, returns the run record
PATCH  /runs/{run_id}                   # 200, mark_ended / ground_truth_end_pose_json
POST   /runs/{run_id}/poses             # 202 {"status":"accepted"|"duplicate"}
POST   /runs/{run_id}/imu
POST   /runs/{run_id}/frames
POST   /runs/{run_id}/ttc
POST   /runs/{run_id}/fpga_metrics
GET    /runs/{run_id}/{stream}?t_start=&t_end=&limit=    # conformance read-back only
```

**Out of scope** (documented in the README, not silently dropped):

- Query API beyond the raw read-back above — no `bucket_seconds`/`agg`
  downsampling, no cross-run `GET /ttc` filter, no `GET /runs` listing, no
  `GET /runs/{id}/summary`.
- Blob storage (`PUT/GET/HEAD /blobs/{ref}`) and therefore the *referential*
  half of frame ingest — see "Deliberate deviations" below.
- Web UI, Grafana, TimescaleDB hypertables, ingest client library.

### Why the read-back GET is in scope at all

The contract document lists only `POST /runs`, `PATCH /runs/{id}` and
`POST /runs/{id}/{stream}`. But Mirage's live conformance tests
(`tests/test_integration.py`) all read their data back with
`GET /runs/{id}/{stream}` and assert on row counts and `t` uniqueness — that is
how they prove a duplicate batch inserted nothing. **A backend that implements
only the documented contract cannot pass Mirage's own conformance suite.** That is
a contract-document gap, recorded in the README and fixed in Mirage's document
(separate commit in that repo). Phare implements the minimum read-back the suite
needs and nothing more.

## Stack

| Concern | Choice | Why |
| --- | --- | --- |
| Language | Go 1.23 | Second implementation in a different language is the point. |
| HTTP | stdlib `net/http` `ServeMux` | Go 1.22+ patterns (`POST /runs/{run_id}/poses`) cover the whole surface; no router dependency. |
| Postgres driver | `pgx/v5` (`pgxpool`) | No ORM, by requirement. Native `CopyFrom` for batch inserts. |
| UUID | `github.com/google/uuid` | Parsing/validation only. |
| Migrations | embedded `schema.sql`, applied idempotently at boot | One file, `CREATE TABLE IF NOT EXISTS`; a second implementation of a stable schema does not need a migration history. |
| Database | `postgres:16` via `docker-compose.yml`, **host port 5438** | Plain Postgres: TimescaleDB hypertables are Balise's *storage* policy, not part of the contract. |

Module path: `github.com/b-rine/phare`.

## Schema

Deliberately the same logical shape as Balise's `0001_initial_schema`, minus the
hypertable conversion and the `blobs` table.

```sql
runs(
  id            serial primary key,
  started_at    timestamptz not null default now(),
  ended_at      timestamptz,
  platform      text not null,
  source_type   text not null,
  config_json   jsonb,
  git_commit    text,
  ground_truth_end_pose_json jsonb
)

ingest_batches(
  batch_id    uuid not null,
  run_id      integer not null references runs(id),
  stream      text not null,
  received_at timestamptz not null default now(),
  primary key (run_id, stream, batch_id)
)
```

Five stream tables, each with the common columns
`id bigint generated always as identity`, `run_id integer references runs(id)`,
`t double precision not null`, `received_at timestamptz not null default now()`,
`batch_id uuid not null`, `seq integer not null`, plus:

| Table | Extra columns |
| --- | --- |
| `poses` | `x,y,z,qw,qx,qy,qz double precision not null`, `cov_json jsonb` |
| `imu_samples` | `ax,ay,az,gx,gy,gz double precision not null` |
| `frame_meta` | `frame_path text`, `blob_ref text not null`, `width,height integer not null`, `exposure_ms double precision` |
| `ttc_estimates` | `object_id text not null`, `ttc_seconds double precision not null`, `bbox_json jsonb` |
| `fpga_metrics` | `stage text not null`, `latency_us, throughput_mbps double precision not null` |

Each stream table: `primary key (id)` and `index (run_id, t)`.

**Difference from Balise, and why it is safe.** Balise's stream primary keys are
`(id, received_at)` composites — TimescaleDB requires the partitioning column in
every unique constraint. Phare has no hypertables, so `id` alone is the primary
key. Nothing in the contract observes the primary key, and `id` is globally
unique in both.

`runs.id` is `integer` (not `bigint`) on purpose: it is what makes the
"run id wider than int32 is a 404, not a 500" rule below meaningful, and it
matches the reference implementation's column width. That rule holds for *any*
width, including ids too wide for int64 — Python's `int` has no width, so the
reference cannot distinguish them and neither may Phare.

`ApplySchema` takes a `pg_advisory_lock` around the DDL. `CREATE ... IF NOT
EXISTS` is not a concurrent-migration lock, and the schema is applied on every
boot.

## The ledger transaction

One transaction per batch POST, all-or-nothing:

```
BEGIN
  -- 1. the run must exist
  SELECT 1 FROM runs WHERE id = $1
     -> no row: ROLLBACK, 404 {"detail":"run not found"}

  -- 2. the idempotency gate
  INSERT INTO ingest_batches (run_id, stream, batch_id)
  VALUES ($1, $2, $3)
  ON CONFLICT (run_id, stream, batch_id) DO NOTHING
  RETURNING batch_id
     -> no row returned: COMMIT (nothing written), 202 {"status":"duplicate"}

  -- 3. insert every record of the batch (pgx CopyFrom)
COMMIT                                    -> 202 {"status":"accepted"}
```

Properties this buys, and which the tests must prove:

- **Exactly-once under concurrency.** Two concurrent POSTs of the same
  `(run_id, stream, batch_id)`: the primary key serialises them. The loser's
  `ON CONFLICT DO NOTHING` blocks on the winner's uncommitted row, then returns
  zero rows once the winner commits — so it inserts no records. Under
  READ COMMITTED (the default, and what Phare uses) that is the documented
  behaviour, no retry loop needed.
- **All-or-nothing.** Every record is fully validated before `BEGIN`, so the
  common rejection path never opens a transaction at all. That is *not* the same
  as "nothing inside the transaction can fail" — `CopyFrom` can still fail on a
  foreign-key violation (the run was deleted mid-request), a type or JSON
  encoding error, or a lost connection. Every one of those paths must
  `ROLLBACK`, which discards the ledger claim along with the records, so the
  same `batch_id` is still accepted on a later retry. A deferred `defer
  tx.Rollback(ctx)` after a successful `Commit` is a no-op, which is what makes
  that safe to write unconditionally.
- **The ledger row is the decision.** Not a `SELECT ... THEN INSERT`, which would
  race.
- **Step 1 is a check, not a lock.** It does not pin the run against concurrent
  deletion — the foreign-key reference taken by the ledger `INSERT` is what
  acquires the `KEY SHARE` lock on the run row. Step 1 exists only to turn an
  unknown run into a clean `404` instead of an FK error, and the FK is the thing
  that actually guarantees no orphan records.

Response body is identical for both outcomes apart from the `status` string, and
both are `202` — a duplicate is a *success*, because that is what makes blind
client retry safe.

## Validation table

Matched against Balise's current behaviour (`app/schemas.py`, `app/params.py`),
read from the code rather than the docs. Every rejection below is a `422` with
body `{"detail": ...}` unless stated otherwise.

| Rule | Applies to | Status |
| --- | --- | --- |
| Missing/invalid `X-API-Key` | everything except `GET /health` | 401 |
| Malformed JSON body | all POST/PATCH | 422 |
| Body is not a JSON object | all POST/PATCH | 422 |
| Non-finite float — `NaN`, `Infinity`, `-Infinity`, and out-of-range literals like `1e999` | every float field: `t`, all measurements, `exposure_ms`, and *inside* `config_json` / `cov_json` / `bbox_json` / `ground_truth_end_pose_json` | 422 |
| NUL character (`U+0000`) in a text value | `platform`, `git_commit`, `object_id`, `stage`, `frame_path`, and every string **key or value** nested anywhere inside a JSON object column | 422 |
| Integer outside `int32` | `seq`, `width`, `height` | 422 |
| `limit` outside `1..50000` | read-back `GET` query param | 422 |
| Integer outside `int32` | `run_id` **path parameter** | **404** — a wider id names no run, and that must be indistinguishable from any other absent run |
| Non-integer `run_id` path parameter | all `/runs/{run_id}/...` | 422 |
| `records` absent, `null`, or `[]` | all five batch endpoints | 422 |
| `batch_id` absent or not a UUID | all five batch endpoints | 422 |
| Required field absent (`seq`, `t`, measurements, `platform`, `source_type`, frame `blob_ref`/`width`/`height`) | as listed | 422 |
| `source_type` not in `{"real","sim"}` | `POST /runs` | 422 |
| `blob_ref` not matching `^sha256:[0-9a-f]{64}$` | `POST /runs/{id}/frames` | 422 |
| `config_json` / `cov_json` / `bbox_json` present but not a JSON object | as listed | 422 |
| `ground_truth_end_pose_json` present, non-null, and not `{x,y,z}` finite floats | `PATCH /runs/{id}` | 422 |
| Unknown run id | every `/runs/{id}/...` route | 404 |
| Wrong HTTP method on a known path | all routes | 405, **before** the API-key check |
| Unknown path | — | 404, **before** the API-key check |
| `Content-Type` present and not `application/json` or a `+json` suffix | all POST/PATCH | 422 — the reference never hands such a body to its JSON parser |
| Request body not valid UTF-8, or carrying an unpaired `\uD800`–`\uDFFF` escape | all POST/PATCH | 422 — `encoding/json` would silently substitute U+FFFD and store a value nobody sent |
| Request body larger than `MAX_BODY_BYTES` (default 64 MiB) | all POST/PATCH | **413** — a Phare hardening choice, not contract; the reference has no JSON body limit |
| `limit` omitted on the read-back `GET` | read-back `GET` | defaults to 50 000, the same ceiling an explicit `limit` may name — a Phare hardening choice, not contract |

### Null, absent, and required

Pydantic distinguishes three states that a naive Go struct collapses into one,
and getting this wrong silently turns an invalid request into a zero-valued
record. Stated once, here:

- **Required scalars reject an explicit `null`** exactly as they reject absence
  — `{"seq": null, ...}` is a 422, not `seq = 0`. Required: `platform`,
  `source_type`, `batch_id`, `records`, `seq`, `t`, every pose/imu/ttc/fpga
  measurement, and frames' `blob_ref`, `width`, `height`.
- **Nullable optionals accept `null` and mean "not set"**: `config_json`,
  `git_commit`, `ground_truth_end_pose_json`, `cov_json`, `bbox_json`,
  `frame_path`, `exposure_ms`. Mirage's client *always* sends
  `"config_json": null, "git_commit": null` on `POST /runs`
  (`mirage/client.py`), so accepting an explicit null here is load-bearing, not
  theoretical.
- **Only `PATCH /runs/{id}` needs absent-vs-null to differ** (see below).
  Everywhere else the two produce the same 422, so a `*T` pointer suffices;
  the PATCH handler decodes into `map[string]json.RawMessage` to see presence.

### PATCH /runs/{id} semantics, spelled out

Balise applies `payload.model_dump(exclude_unset=True, exclude={"mark_ended"})`,
which means:

| Request | Effect |
| --- | --- |
| `ground_truth_end_pose_json` absent | column left **unchanged** |
| `ground_truth_end_pose_json: null` | column **cleared** to NULL |
| `ground_truth_end_pose_json: {x,y,z}` | column **replaced** |
| `ground_truth_end_pose_json` present but not an object / missing a coordinate / non-finite coordinate | 422 |
| `ground_truth_end_pose_json` with **extra keys** alongside `x,y,z` | **accepted**, extra keys dropped (Pydantic ignores unknown fields) |
| `mark_ended` absent or `false` | `ended_at` untouched |
| `mark_ended: true` | `ended_at = now()` **server-side**, every time (re-patching moves it) |
| `mark_ended: null` | 422 — it is a non-nullable `bool` with a default, not an optional |
| unknown run id, or a run id outside int32 | 404 |

Success is `200` with the same full run object `POST /runs` returns.

### Response shapes, pinned

`POST /runs` → `201`, `PATCH /runs/{id}` → `200`, both with the full run record:

```json
{"id": 1, "started_at": "...", "ended_at": null, "platform": "...",
 "source_type": "...", "config_json": null, "git_commit": null,
 "ground_truth_end_pose_json": null}
```

`id` is the key Mirage's client reads (`resp.json()["id"]`, `mirage/client.py`)
— *not* `run_id`, despite what the contract document's arrow suggests. Null
fields are present and null, never omitted.

Batch POSTs → `202 {"status": "accepted"}` or `202 {"status": "duplicate"}`.

Read-back `GET /runs/{id}/{stream}` → `200`, a JSON array **ordered by ascending
`t`, then by `id`** — `t` is a client clock, so ties are ordinary, and without a
tiebreaker a `limit` returns an arbitrary subset that two identical requests can
disagree on — each row carrying `id`, `run_id`, `t`, that stream's measurement fields,
and its nullable JSON column — matching Balise's `PoseOut`/`ImuOut`/… exactly.
`seq`, `batch_id` and `received_at` are stored but deliberately **not** exposed,
because Balise does not expose them either.

**Explicitly legal, and tested as such:**

- **Negative `t`.** A record may legitimately predate the instant `started_at`
  was stamped. Rejecting it would be wrong.
- `seq = 2^31 - 1`, `t = 0`, `t` values arriving out of chronological order,
  and the same `seq` appearing in different batches.
- Unknown/extra fields in a record or body — ignored, not rejected (matches
  Pydantic's default and keeps the contract forward-compatible).

**A JSON *string* is accepted where an integer is wanted** (`"5"` → `5`), because
`encoding/json` allows a string into a `json.Number` target whenever its contents
are a valid JSON number — and because Pydantic does the same. See the correction
in the review section below.

**How Go gets the non-finite rules for free, and where it does not.**
`encoding/json` refuses the bare `NaN`/`Infinity` tokens as invalid JSON and
returns a range error for `1e999`, so both surface as decode failures → 422 with
no extra code. What is *not* free: NUL characters (valid JSON, valid Go string)
and int32 bounds. Those get explicit checks. JSON object columns are decoded to
`any` and walked once, rejecting non-finite floats and NUL in every key and
value, before being re-marshalled for storage.

## Independent review of this plan

An independent Codex pass reviewed this document against Balise's actual code and
Mirage's client before any code was written. Everything above already reflects
what was accepted. What was **rejected, and why**, so the record is honest:

1. **"Frames must claim the ledger, then 422 on missing blobs, exactly as Balise
   does."** Rejected. Phare has no blob store, so there is no table for that
   check to consult; implementing it faithfully would mean every frame batch
   fails with `missing_blob_refs`, which is strictly worse than not implementing
   it. The deviation stays, documented below and in the README, and Phare
   validates the `blob_ref` *shape* instead. Reviewer is right that this is an
   observable difference — it is a scope decision, not an oversight.
2. **"Reproduce FastAPI's validation error body — `{"detail": [{type, loc, msg,
   input}, ...]}`."** Rejected. That structure is Pydantic's internal error
   representation leaking into the response; mimicking it in Go would be
   cargo-culting a serialisation accident, and nothing in the contract or in
   Mirage reads it. Phare returns `{"detail": "<message>"}` — a string — with the
   *same status codes*. The status code is the contract; the body of a 4xx is
   not. Recorded as a known difference in the README.
3. **"The read-back rows should expose `seq`, `batch_id` and `received_at`."**
   Rejected as factually wrong: Balise's `PoseOut`/`ImuOut`/… expose `id`,
   `run_id`, `t`, the measurements and the JSON column, and nothing else
   (`app/schemas.py`). Phare matches Balise, not the review.
4. **"Decide whether to reproduce Pydantic's lax string→int coercion."**
   Accepted in full. Phare accepts an integral JSON float where an integer is
   wanted (`1.0` → `1`, `1.5` → 422) **and** a numeric string (`"5"` → `5`),
   both matching Pydantic.

   **Correction (see [`GAP_AUDIT.md` F4](./GAP_AUDIT.md#f4)).** This item
   originally said the opposite — that a numeric string was rejected, on the
   grounds that "mimicking a coercion nobody uses would be copying a quirk
   rather than a contract". That reasoning was wrong about the facts. Balise's
   `Int32` is `Annotated[int, Field(...)]` (`app/params.py`), and Pydantic v2
   under FastAPI's default lax mode coerces `"5"` to `5`; constructing
   `PoseRecord(seq="5")` against Balise's own models returns `5`. Rejecting the
   string would therefore have been the divergence. The implementation was
   always compatible; only this paragraph was wrong, and it is the plan that has
   been corrected rather than the code.

## Deliberate deviations from the reference implementation

Both are recorded in the README, not just here.

1. **`frames` does not verify that `blob_ref` names an uploaded blob.** Balise
   422s with `{"missing_blob_refs": [...]}` when it doesn't. Phare has no blob
   store, so it validates the *shape* of `blob_ref` (`^sha256:[0-9a-f]{64}$`)
   and stores it. This is a scope decision, not a semantic disagreement: the
   check is meaningless without the storage it refers to, and blob storage is
   out of scope. Mirage's Phase A generates no frames, so nothing in the
   conformance suite touches this.
2. **No TimescaleDB.** Hypertables are a storage policy for retention and
   chunking. Nothing in the contract is observable through them.

## Layout

```
cmd/phare/main.go            config from env, pool, schema apply, http.Server + graceful shutdown
internal/api/router.go       ServeMux wiring, auth middleware, /health
internal/api/runs.go         POST /runs, PATCH /runs/{id}
internal/api/streams.go      the five batch endpoints + the read-back GET, table-driven
internal/api/errors.go       {"detail": ...} responses, one place
internal/validate/           finite/NUL/int32/uuid/blob_ref primitives + JSON-object walker
internal/store/store.go      pgxpool wrapper: CreateRun, UpdateRun, RunExists, ClaimBatch, Insert*
internal/store/schema.sql    embedded, applied at boot
scripts/loadgen/main.go      benchmark client (also runs against Balise)
```

## Test plan

Integration tests run against the real Postgres on 5438 (`docker compose up -d --wait db`),
each test creating its own run so they do not interfere. `PHARE_TEST_DATABASE_URL`
gates them; absent, they skip.

1. **Ledger, concurrent duplicates.** N goroutines POST the *same* `batch_id`
   with the same records simultaneously. Assert: exactly one `"accepted"`,
   N-1 `"duplicate"`, and `count(*) = len(records)` in the stream table.
2. **Ledger, concurrent distinct batches.** N goroutines, N distinct
   `batch_id`s. Assert: N `"accepted"`, `N * len(records)` rows, N ledger rows.
3. **Sequential duplicate.** Same batch twice: `accepted` then `duplicate`, row
   count unchanged, and the second response body is byte-identical apart from
   `status`.
4. **All-or-nothing.** A batch whose Nth record is invalid inserts zero rows
   *and* leaves no ledger row — so a corrected resend with the same `batch_id`
   is still accepted.
5. **Validation matrix.** Table-driven over the whole table above, per stream.
6. **Auth.** Every route 401s without the key; `/health` 200s without it.
7. `go test -race ./...` is the gate, not `go test`.
8. **Adversarial matrix and hardening.** Everything in
   [`GAP_AUDIT.md`](./GAP_AUDIT.md): the 500-hunt across every route, the
   resource limits, the read-back's total order, and the post-claim rollback
   path. `internal/api/hardening_test.go`.
9. **Soak.** `scripts/soak` drives the real server over real HTTP with mixed
   concurrent traffic and re-checks the database invariants in one
   REPEATABLE READ snapshot per pass. Seven injected faults prove each check can
   fail; `-inject list` enumerates them.

## Conformance method

With Phare running on `:8090` against its own Postgres:

```bash
cd /home/brian/projects/mirage
MIRAGE_TEST_BALISE_URL=http://127.0.0.1:8090 \
MIRAGE_TEST_BALISE_API_KEY=<key> \
.venv/bin/pytest -q
```

All three env-gated live tests must pass alongside the rest of Mirage's suite —
they are the ones that assert a duplicate batch produced no extra rows and that a
network-drop scenario delivered complete data. Then one full CLI run, which
exercises retries, duplicate resends, out-of-order and late delivery against a
real socket:

```bash
.venv/bin/mirage run scenarios/network-flaky-loop.yaml \
  --target http://127.0.0.1:8090 --api-key <key>
```

## Benchmark method

One load generator (`scripts/loadgen`), one machine, one Postgres major version
(16), run against both implementations back to back.

- **Balise** on `:8091`, against a scratch database on its own Postgres
  (`postgres:16` under the TimescaleDB image), `uvicorn` single worker.
- **Phare** on `:8090`, against its own `postgres:16` on 5438.
- Same batch size, same record shape, same concurrency sweep, same duration.
- Reported: batches/s, records/s, p50/p99/max latency, error count.

Honesty rules, stated in the README next to the numbers:

- Client, both servers and both databases share one box, so the client competes
  with the server for CPU; absolute numbers are lower than a two-box setup.
- Connection-pool sizes and worker counts are not identical between the two
  stacks and are reported explicitly rather than tuned to favour either.
- Balise runs one `uvicorn` worker (its own default posture), Go serves on all
  cores — that is a real architectural difference, not a rigged comparison, and
  it is labelled as such.
- Every number that comes out gets printed, including any where Go loses.

## Order of work

1. `docs/PLAN.md` + independent Codex review of it. *(this document)*
2. `go.mod`, `docker-compose.yml`, schema, store, `/health`, auth.
3. `POST /runs`, `PATCH /runs/{id}` + tests.
4. Poses batch endpoint + the ledger + concurrency tests (get it right once).
5. The other four streams + the read-back GET.
6. Validation matrix tests.
7. Mirage conformance run; fix findings; patch Mirage's contract doc.
8. Load generator; benchmark both; write up.
9. README, LICENSE, CI, GitHub.
