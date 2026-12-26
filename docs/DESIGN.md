# Phare ingest design

## One transaction per batch

A client assigns a UUID to a batch and keeps it across retries. The key is
`(run_id, stream, batch_id)`. The same UUID can appear in another stream or run.

1. Phare validates the envelope and every record before opening a transaction.
2. It checks that the run exists, then tries to insert the key in
   `ingest_batches`. The [ledger query](../README.md#batch-retries) returns
   a row only when the insert succeeds.
3. With a new key, pgx copies all records into the stream table with
   `CopyFrom`. Phare commits the claim and records together and returns
   `202 {"status":"accepted"}`.
4. On conflict, Phare skips the copy, commits and returns
   `202 {"status":"duplicate"}`.

The primary key serializes concurrent claims. A second insert waits for the
first transaction. If the first commits, the second sees a duplicate. If the
first rolls back, the second can claim the key.

A failed copy rolls back the claim too. A validation error leaves no new
claim, so a client can correct a rejected batch and retry. If the response
gets lost, resend the original batch. Phare never compares payloads.
A different valid payload under a committed key is discarded as a duplicate.
A malformed replay still fails validation.

## Requests

Routing precedes authentication. Unknown paths return 404 and unsupported
methods on known paths return 405. Except for `GET /health`, registered
routes require `X-API-Key`. A missing or wrong key returns 401.

POST and PATCH take a single UTF-8 JSON object. If supplied, the media type
must be `application/json` or end in `+json`. Phare rejects invalid UTF-8
and unpaired surrogate escapes to avoid storing replacement characters.
Bodies over `MAX_BODY_BYTES` return 413.

Field names are case-sensitive. Phare ignores unknown fields and uses the
last value of each repeated key. Metadata objects keep arbitrary keys,
so `A` and `a` can coexist.

Validation errors return 422 with a string in `detail`. A missing run or
an integer run ID outside the signed 32-bit range returns 404.
A non-integer path such as `/runs/abc/poses` returns 422.

### Runs and records

`POST /runs` requires a text `platform` and a `source_type` of `real` or
`sim`. Optional fields are `config_json` and `git_commit`. Success returns
201 and the run object, including `id` and the server's `started_at`.

`POST /runs/{id}/{stream}` requires a UUID `batch_id` and a nonempty
`records` array. Every record needs `seq` and `t` plus the fields below.

| Stream | Required | Optional |
|---|---|---|
| `poses` | `x`, `y`, `z`, `qw`, `qx`, `qy`, `qz` | `cov_json` |
| `imu` | `ax`, `ay`, `az`, `gx`, `gy`, `gz` | — |
| `frames` | `blob_ref`, `width`, `height` | `frame_path`, `exposure_ms` |
| `ttc` | `object_id`, `ttc_seconds` | `bbox_json` |
| `fpga_metrics` | `stage`, `latency_us`, `throughput_mbps` | — |

- Required fields reject both omission and `null`. On creation, either
  leaves optional fields unset.
- `seq`, `width` and `height` must fit a signed 32-bit integer.
  Phare checks the exact decimal value. `1.0` and `10e-1` pass, while
  `1.0000000000000001` and `1e-400` fail.
- `t` counts seconds from run start. Negative, tied and out-of-order times
  are valid. Times and measurements must be finite.
- `object_id`, `stage`, `frame_path` and `git_commit` are text.
  Text fields reject NUL. A blob reference must match `^sha256:[0-9a-f]{64}$`.
- `config_json`, `cov_json` and `bbox_json` must be objects when set.
  Phare checks nested numbers for finiteness and keys and strings for NUL.
  It encodes the validated object for storage so duplicate keys cannot
  send an unchecked earlier value to PostgreSQL.

### Updating a run

`PATCH /runs/{id}` returns 200 with the updated run. An empty object
leaves both fields unchanged. A `null` body returns 422.

| Field | Omitted | Explicit `null` | Value |
|---|---|---|---|
| `ground_truth_end_pose_json` | Keep | Clear | Replace with finite `x`, `y`, `z`. Drop extra keys. |
| `mark_ended` | Keep `ended_at` | 422 | `false` keeps it. Each `true` sets it to database time again. |

A missing or invalid coordinate returns 422. Ending a run does not block
later batches. The ingest transaction checks only that the run exists.

## Storage and reads

At startup a PostgreSQL advisory lock serializes application of the
[embedded schema](../internal/store/schema.sql). Each stream table has a
bigint identity primary key `id`, a foreign key to `runs` and an index on
`(run_id, t)`. Balise partitions hypertables by `received_at`, so its
stream primary keys include both `id` and `received_at`.

`GET /runs/{id}/{stream}` returns raw rows in ascending `t` order.
The row `id` breaks ties so a limit selects a stable subset. The optional
`t_start` and `t_end` bounds are inclusive. Rows include `id`, `run_id`,
`t` and stream fields. They omit `seq`, `batch_id` and `received_at`.

## Differences from Balise

- Phare accepts only JSON booleans for `mark_ended`. Balise also coerces
  values such as the string `"true"`. Balise's model validation errors
  normally carry a list in `detail`.
- Phare has no blob store. Balise checks new frame batches against its
  `blobs` table and returns 422 for missing references.
- Phare serves raw streams only. Balise also provides downsampling, run
  lists, summaries, cross-run TTC queries and a browser UI.
- Phare limits reads to 1 through 50,000 rows and defaults to 50,000.
  Balise leaves raw reads uncapped when the client omits `limit`.
- Phare defaults to 64 MiB per body. Balise has no equivalent JSON cap.
  Phare sets a 10-second header timeout and 2-minute read, write and idle
  timeouts. Balise uses Uvicorn defaults.

## Defects that shaped the design

Testing and review of the first version turned these up.
[Regression tests](../internal/api/hardening_test.go) cover each one.

- Phare validated a decoded copy of a JSON object but stored the original bytes.
  Where the two disagreed, PostgreSQL rejected the write and the client got a 500.
  Phare now stores what it validated.
- Reads sorted by `t` alone. With tied times and a `limit`, two identical requests
  could return different rows. Sorting by `(t, id)` fixed it.
- `CREATE TABLE IF NOT EXISTS` does not make concurrent startup safe. Processes
  starting together could race, so schema setup now takes an advisory lock.
- Oversized bodies were cut short and reported as malformed JSON. They now return 413.

Another test forces an insert to fail after the ledger claim and checks that the
claim rolls back with it. Otherwise a retry would be told `duplicate` and lose the data.
