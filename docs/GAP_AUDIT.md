# Phare — gap audit

An adversarial audit of the implementation against the claims in
[`README.md`](../README.md) and [`docs/PLAN.md`](./PLAN.md), plus the resource
and concurrency classes a contract document does not cover.

Method: every finding below was **reproduced against a running server** before it
was written down. The bulk comes from a 460-case adversarial sweep over every
route, plus targeted probes for resource handling and five concurrency
scenarios. The document was then handed to an independent Codex review — given
only this file and the three repositories, not the reasoning that produced it —
whose challenges are recorded in [Independent review](#independent-review),
including the one finding it demolished.

"Audited, nothing found" is recorded explicitly with its evidence rather than by
omission — see [Audited and clean](#audited-and-clean).

Every fix carries a test that fails before it and passes after
(`internal/api/hardening_test.go`).

---

## Summary

| # | Finding | Class | Disposition |
| --- | --- | --- | --- |
| [F1](#f1) | Five request shapes return **500** — a jsonb column whose raw bytes disagree with its decoded value | 500 | Fixed |
| [F2](#f2) | `run_id` outside **int64** returns 422 where the contract and Balise return 404 | Contract | Fixed |
| [F3](#f3) | Every handler-issued 404/405 body is overwritten by the error middleware | Implementation | Fixed |
| [F4](#f4) | ~~Numeric strings are accepted for integer fields~~ | — | **Rejected — the plan was wrong, the code is right** |
| [F5](#f5) | `PATCH` accepts a JSON `null` body as a 200 no-op | Doc vs code | Fixed |
| [F6](#f6) | No request body limit: 64 MiB is buffered, oversize is a misleading 422 and a broken pipe | Resource | Fixed (413, configurable) |
| [F7](#f7) | No `ReadTimeout`/`WriteTimeout`/`IdleTimeout`: a half-sent body pins a goroutine forever | Hardening | Fixed |
| [F8](#f8) | Invalid UTF-8, and separately an unpaired surrogate escape, are silently rewritten to U+FFFD | Data | Fixed |
| [F9](#f9) | A client disconnect is logged at `ERROR` as a server fault | Ops | Fixed |
| [F10](#f10) | No request logging | Ops | Fixed |
| [F11](#f11) | `Content-Type` is never examined; the reference rejects a non-JSON media type | Contract | Fixed |
| [F12](#f12) | Read-back orders by `t` alone, so `limit` returns an arbitrary subset | Correctness | Fixed |
| [F13](#f13) | A read-back with no `limit` materialises an entire run twice in memory | Resource | Fixed (default cap) |
| [F14](#f14) | Concurrent schema bootstrap was unproven; `IF NOT EXISTS` is not a migration lock | Correctness | Fixed (advisory lock) + test |
| [F15](#f15) | The error middleware hid `Flusher`/`Hijacker` from everything below it | Latent | Fixed |
| [F16](#f16) | `integer()`'s float path compares against `MaxInt64`, which `float64` cannot represent | Latent | Fixed |
| [F17](#f17) | Nothing tested a failure *after* the ledger claim — the path a lost commit takes | Test gap | Test added |

---

<a id="f1"></a>
## F1 — a jsonb column whose raw bytes disagree with its decoded value is a 500

**Claim under test.** README: non-finite values and NUL "are rejected with `422`
everywhere they can appear, including nested inside `config_json`, `cov_json` and
`bbox_json`". `PLAN.md`: JSON object columns are walked "before being
re-marshalled for storage."

**What the code did.** `validate.JSONObject` decoded a *copy* into `any`, walked
the copy — and then returned the **original raw bytes** for storage. It never
re-marshalled, despite the plan saying it did. Anywhere the decoded view and the
raw bytes disagree, the walk validated something other than what was stored, and
Postgres rejected the write inside the transaction.

| Trigger | Why the walk missed it |
| --- | --- |
| **Duplicate keys** — `{"a":"\u0000","a":"ok"}` | Go's decoder keeps the *last* value; the walk never saw the first one's NUL, but the raw bytes still carried it |
| **Invalid UTF-8** — a raw `0xff` byte in a string | The decoder substitutes U+FFFD when producing the Go string; the raw bytes keep `0xff`, which `jsonb` refuses |
| **Lone surrogate** — `"\ud800"` | The decoder substitutes U+FFFD; `jsonb` refuses an unpaired surrogate escape |

**Reproduction** (server on `:8090`, run 34):

```
!!!  500  poses: cov_json dupkey nul FIRST   {"detail":"internal error"}
!!!  500  poses: cov_json invalid utf8       {"detail":"internal error"}
!!!  500  poses: cov_json lone surrogate     {"detail":"internal error"}
!!!  500  runs: config_json invalid utf8     {"detail":"internal error"}
!!!  500  runs: config_json dupkey nul FIRST {"detail":"internal error"}
```

A sixth case was not a 500 but is the same defect: `{"a":1e999,"a":1}` returned
**202** and stored `1e999` — a non-finite literal the README says is rejected
everywhere.

**Fix.** Store the re-marshalled, validated value. Nothing is lost: the "no round
trip" note on `RawJSON` is about the *read* path, and `jsonb` reorders keys and
renormalises numbers on storage regardless, so preserving the caller's bytes was
never observable.

A duplicate key is **not** rejected — every JSON parser, and `jsonb` itself,
keeps the last value. What must not happen is the losing value reaching storage,
which is what echoing raw bytes did.
`TestDuplicateJSONKeysStoreOnlyTheSurvivingValue` pins that.

<a id="f2"></a>
## F2 — `run_id` outside int64 is a 422 where the contract says 404

**Claim under test.** `PLAN.md`: "Integer outside `int32` | `run_id` **path
parameter** | **404** — a wider id names no run, and that must be
indistinguishable from any other absent run."

**What the code did.** `validate.ParseInt32Path` parsed with
`strconv.ParseInt(s, 10, 64)` and treated any parse failure as "not an integer",
so an integer too wide for **int64** was reported as malformed.

```
404  path run_id '2147483648'                 {"detail":"Not Found"}
404  path run_id '9223372036854775807'        {"detail":"Not Found"}
422  path run_id '9223372036854775808'        {"detail":"run_id must be an integer"}
422  path run_id '-9223372036854775809'       {"detail":"run_id must be an integer"}
422  path run_id '99999999999999999999999999' {"detail":"run_id must be an integer"}
```

Two values that are both "an integer outside int32" got different statuses, and
the boundary was an implementation detail of Go's parser.

**This is a real divergence, not only a doc gap.** Balise's `run_id` is a plain
Python `int` — arbitrary precision — so `9223372036854775808` parses and reaches
`_run_id_path` (`balise/app/params.py:15`), which raises 404 for anything outside
int32. Balise answers 404 for all five.

**Fix.** `strconv.ErrRange` now means "an integer that names no run" → 404. Only
a genuinely non-integer path parameter is a 422.

<a id="f3"></a>
## F3 — the error middleware overwrote every handler-issued 404 and 405 body

**Claim under test.** `PLAN.md`: "no row: ROLLBACK, `404 {"detail":"run not
found"}`", a string that appears in three handlers.

**What the code did.** `jsonErrors` wrapped the mux in an `errorBodyWriter` whose
`WriteHeader` intercepted *any* 404 or 405 and discarded whatever the handler
wrote, so `writeDetail(w, 404, "run not found")` reached the client as
`{"detail":"Not Found"}`.

```
404  nonexistent run        {"detail":"Not Found"}
404  nonexistent run GET    {"detail":"Not Found"}
404  nonexistent run PATCH  {"detail":"Not Found"}
```

**Fix.** The discriminator is the `Content-Type` already on the response:
`http.Error`, which `ServeMux` uses for both its 404 and its 405, sets
`text/plain` before `WriteHeader` runs; every Phare handler sets
`application/json`. A `ResponseWriter` has no other way to tell them apart, and
the review was right that a status-based heuristic cannot work.

<a id="f4"></a>
## F4 — REJECTED: numeric strings for integer fields

**The audit originally claimed** that accepting `{"seq": "5"}` contradicted
`PLAN.md`'s review item 4 ("does **not** accept a numeric *string* … mimicking a
coercion nobody uses would be copying a quirk rather than a contract") and should
be fixed in the code.

**The independent review rejected this, and it was right.** Balise's `Int32` is
`Annotated[int, Field(...)]` (`balise/app/params.py:11`), used for `seq`, `width`
and `height` (`balise/app/schemas.py`). Pydantic v2 in FastAPI's default lax mode
coerces a numeric string to an int. Verified directly against Balise's own venv
and models:

```
$ .venv/bin/python -c "from app.schemas import PoseRecord; print(PoseRecord(seq='5', ...).seq)"
5
```

So **Balise accepts `"5"` and Phare accepts `"5"`.** The code is correct and
compatible; the *plan* documented an intent that was never implemented and would
have been a divergence if it had been.

**Disposition: no code change. `docs/PLAN.md` is corrected instead.** This is the
clearest illustration of why the audit needed an outside pass: the finding was
derived from Phare's own prose, and Phare's own prose was the thing that was
wrong.

<a id="f5"></a>
## F5 — `PATCH /runs/{id}` accepted a JSON `null` body

**Claim under test.** `PLAN.md`: "Body is not a JSON object | all POST/PATCH |
422".

**What the code did.** `updateRun` decoded into `map[string]json.RawMessage`, and
`encoding/json` treats `null` into a map as a no-op — nil map, no error — so the
request became an empty patch returning 200 with the unchanged run. The batch
endpoints and `POST /runs` reached 422 for a `null` body only by accident, when a
required field turned out to be missing.

**Fix.** `readBody` requires the top-level value to be a JSON object, so the rule
holds where the plan says it does, on every route.

<a id="f6"></a>
## F6 — no request body limit

**What the code did.** `io.ReadAll(io.LimitReader(r.Body, 64<<20))`.
`io.LimitReader` **truncates silently** — it never signals that a limit was hit.
So up to 64 MiB was buffered per concurrent request, a body over the limit was
reported as **malformed JSON** rather than too large, and because the server
stopped reading, the client's write failed before it could read the response:

```
sent bytes: 75890688 of 95497345   err: BrokenPipeError(32, 'Broken pipe')
response:   HTTP/1.1 422 Unprocessable Entity
            {"detail":"request body is not valid JSON: unexpected E...
```

A `Transfer-Encoding: chunked` body behaved the same: 72 MiB swallowed before the
connection broke.

**Fix, and a correction from the review.** The audit originally proposed a
**10 MiB** ceiling. The review called that invented policy — a new
incompatibility that would reject requests Balise accepts, dressed up as a defect
fix. That is correct. What shipped instead:

- `http.MaxBytesReader` with a real **413** and an accurate message;
- the limit **unchanged at 64 MiB by default**, so no request that worked before
  fails now;
- configurable through `MAX_BODY_BYTES`, documented in the README.

The mechanism was the defect. The number was a preference, and it is now the
operator's.

Note the review's caveat, which holds: `MaxBytesReader` still does not guarantee
that a client streaming far past the limit sees the 413 rather than a reset
connection. The status is correct on the wire; delivery to a client that is still
writing is not something a server can force.

<a id="f7"></a>
## F7 — no read, write or idle timeouts

Only `ReadHeaderTimeout: 10s` was set, which covers the header phase and nothing
else. Complete headers followed by a body dribbled one byte every 500 ms:

```
slowloris: held an open half-sent request for 25.1s without the server closing it
  still open: TimeoutError
```

The connection and its goroutine would have stayed alive indefinitely.

**Fix.** Explicit `ReadTimeout`, `WriteTimeout`, `IdleTimeout` (2 minutes each —
generous, because a legitimate multi-megabyte batch over a slow uplink is a real
client) and `MaxHeaderBytes`. Reclassified per the review as **hardening, not a
contract gap**: nothing in the contract says anything about timeouts.

<a id="f8"></a>
## F8 — silent U+FFFD substitution, from two different causes

These are two separate defects that the audit originally merged, and the review
was right to insist on splitting them, because one check does not fix both.

**F8a — raw invalid UTF-8 in the body.** `encoding/json` replaces invalid bytes
with U+FFFD when decoding into a Go `string`, so a *different* value was stored
than the one sent:

```
201  runs: platform invalid utf8     {"platform":"��", ...}
202  ttc: object_id invalid utf8     {"status":"accepted"}
202  fpga: stage invalid utf8        {"status":"accepted"}
202  frames: frame_path invalid utf8 {"status":"accepted"}
```

Balise rejects these: Python decodes the request body as UTF-8 before parsing
JSON. Fixed with `utf8.Valid(raw)` at the boundary.

**F8b — an escaped unpaired surrogate.** `"\ud800"` is *valid UTF-8 on the
wire* — it is an ASCII escape sequence — so the UTF-8 check cannot see it, and
the decoder substitutes U+FFFD for it too. Fixed with
`validate.NoLoneSurrogates`, an explicit scan of the raw body for a
`\uD800`–`\uDBFF` escape not followed by a low surrogate, or a low surrogate on
its own.

<a id="f9"></a>
## F9 — a client disconnect was logged at ERROR

Cutting twelve requests mid-transaction produced twelve
`level=ERROR msg="request failed" error="context canceled"` lines. The database
state was correct; only the log was wrong. A caller hanging up is not a server
fault, and at ERROR it drowns the ones that are. Now logged at INFO.

<a id="f10"></a>
## F10 — no request logging

The `slog` logger was used only for fatal startup errors and the 500 branch.
Nothing recorded that a request happened, its status, or its duration. Added as
one middleware. It logs **no headers**: the API key travels in one.

<a id="f11"></a>
## F11 — `Content-Type` is never examined

**This entry began as a false "audited and clean" claim.** The audit's table said
wrong and absent `Content-Type` produced a 422; the probe output it cited
actually shows `202`. The observation had confounded *payload validity* with
*media type*. The review caught it.

`readBody` never read the header. `Content-Type: text/plain` carrying valid JSON
was parsed and accepted.

The reference implementation does not do this. FastAPI only calls
`request.json()` when the media type's main type is `application` and its subtype
is `json` or ends in `+json`
(`fastapi/routing.py:436-449`); otherwise the raw bytes are handed to Pydantic,
which is a 422. An **absent** Content-Type is parsed as JSON.

**Fix.** `checkContentType` mirrors that exactly: absent is fine,
`application/json` and any `+json` suffix are fine, anything else is a 422.

<a id="f12"></a>
## F12 — the read-back was not totally ordered

`ORDER BY t` with no tiebreaker. `t` is a client clock, so ties are ordinary —
and with a `LIMIT` the server returns whichever rows the plan happened to reach
first. Two identical requests can return **disjoint** sets:

```
-- 4000 rows, all t = 0
SET enable_seqscan=on;   SELECT id ... ORDER BY t LIMIT 5;  -->  2,3,4,5,1
SET enable_seqscan=off;  SELECT id ... ORDER BY t LIMIT 5;  -->  4000,3999,3998,3997,3996

-- with the tiebreaker, both plans agree
                         ... ORDER BY t, id LIMIT 5;        -->  1,2,3,4,5
```

Mirage's live tests count rows rather than compare pages, which is why 129
passing tests never noticed. Balise's raw read path has the same defect; that is
a reason to report it there, not to copy it.

**Fix.** `ORDER BY t, id`.

<a id="f13"></a>
## F13 — an unlimited read-back materialises the whole run twice

`GET /runs/{id}/{stream}` with no `limit` built a `[]map[string]any` of every row
in the run and then marshalled the lot into a second full-size buffer. One
authenticated request against a large run is an out-of-memory condition.

**Fix.** When the caller names no limit they get `DefaultReadLimit`, which is
deliberately the *same* 50 000 an explicit `limit` may ask for — one ceiling, not
a second lower threshold to remember. Nothing that named a limit changes.

10 000 was the first choice and was wrong: Phare's own README scenario writes
36 001 IMU rows, so the default would have silently truncated the project's
headline example. This is a **Phare hardening
choice, not contract** — Balise applies no default — and it is recorded as such
in the README.

<a id="f14"></a>
## F14 — concurrent schema bootstrap was unproven

`ApplySchema` runs on every boot. `CREATE TABLE IF NOT EXISTS` and
`CREATE INDEX IF NOT EXISTS` are not a concurrent-migration lock: two processes
booting against the same fresh database can both pass the existence check and
then collide in the catalogue. The audit had not tested it at all.

**Fix.** A `pg_advisory_lock` around the DDL, plus
`TestConcurrentSchemaBootstrapIsSafe`, which fires 16 simultaneous
`ApplySchema` calls and requires every one to return cleanly.

<a id="f15"></a>
## F15 — the error middleware hid optional `ResponseWriter` interfaces

`errorBodyWriter` embedded `http.ResponseWriter` and therefore silently removed
`Flusher`, `Hijacker` and deadline support from everything below it. Nothing in
Phare needs them today, which is exactly why it would have been discovered by
whatever needed them first.

**Fix.** `Unwrap() http.ResponseWriter` on both wrappers, so
`http.ResponseController` reaches the real writer.

<a id="f16"></a>
## F16 — `integer()` compared against a bound `float64` cannot represent

The float path guarded with `f > math.MaxInt64`. `float64(math.MaxInt64)` rounds
*up* to 2^63, so `f == 2^63` passes the guard and the subsequent `int64(f)`
conversion is implementation-defined in Go. Downstream int32 range checking
happened to catch every reachable input, so this was latent rather than
exploitable.

**Fix.** Compare against `2^63` as a float, which is exact.

<a id="f17"></a>
## F17 — nothing tested a failure *after* the ledger claim

`TestRejectedBatchLeavesNoLedgerClaim` covers rejection *before* the transaction
opens, which is the easy half. The property that actually matters —
`PLAN.md`'s "every one of those paths must ROLLBACK, which discards the ledger
claim along with the records" — had no test, because there was no way to make
`CopyFrom` fail on demand.

This is the ambiguous-acknowledgement class the review named: a commit that
lands but whose acknowledgement is lost leaves the client to retry, and the
retry must either be a clean `duplicate` (data intact) or a clean `accepted`
(claim rolled back) — never a silent loss.

**Test added.** `TestFailureAfterTheClaimRollsTheClaimBack` installs a Postgres
trigger that raises on insert for one run, asserts the 500, asserts **zero**
ledger rows and **zero** records, then drops the trigger and asserts the same
`batch_id` is accepted and stores its full batch.

---

## Independent review

An independent Codex pass reviewed this document against Balise's code and
Mirage's suite, given the document and the repositories but not the reasoning
behind it. What it changed:

| Challenge | Response |
| --- | --- |
| **"F4 is wrong. Balise's Pydantic ints are lax; `"5"` → 5 is accepted there, so the code is accidentally compatible and the plan is what is wrong."** | **Accepted, and verified independently** by importing Balise's own models and constructing `PoseRecord(seq="5")`, which returns `5`. F4 withdrawn; `PLAN.md` corrected instead. |
| "10 MiB is invented policy, not a defect fix — it would reject requests Balise accepts." | **Accepted.** The limit stays at 64 MiB and becomes configurable; only the *mechanism* (silent truncation, no 413) was the defect. |
| "F6/F7/F9/F10 are optional hardening, not contract gaps — do not present them as conformance defects." | **Accepted**, reclassified. They are still implemented, because unbounded reads and pinned goroutines are real, but the table now says what they are. |
| "The 'Content-Type validated' clean claim is not believable — `readBody` never reads the header." | **Accepted, and worse than stated**: it is also a divergence, since FastAPI 422s a non-JSON media type. Promoted to [F11](#f11) and fixed. |
| "F8 conflates two cases; `utf8.Valid` does not address escaped lone surrogates." | **Accepted**, split into F8a and F8b with separate checks. |
| "F3's fix cannot be another status-based heuristic — a ResponseWriter cannot tell a ServeMux 404 from a handler 404." | **Accepted**; the fix discriminates on `Content-Type`, which `http.Error` sets before `WriteHeader` runs. |
| "Missed: read-back is not totally ordered." | **Accepted** → [F12](#f12), with a reproduction showing two plans returning disjoint sets. |
| "Missed: an unlimited read-back can OOM the server." | **Accepted** → [F13](#f13). |
| "Missed: concurrent schema bootstrap is unproven; `IF NOT EXISTS` is not a lock." | **Accepted** → [F14](#f14), advisory lock plus a 16-way test. |
| "Missed: the middleware hides `Flusher`/`Hijacker`." | **Accepted** → [F15](#f15). |
| "Missed: `integer()`'s float path rides a `float64` rounding boundary." | **Accepted** → [F16](#f16). |
| "Missed: ambiguous commit acknowledgement deserves a fault-injection test." | **Accepted** → [F17](#f17). |
| "F2's severity is inflated — it is an int32-vs-int64 boundary on absurd path strings." | **Partly accepted.** The severity column is gone; it is still a real divergence from Balise on a documented rule, and the fix is three lines. |
| "UUID normalisation (braces / `urn:` / undashed all accepted) is correct — do not 'fix' it." | **Accepted.** Different spellings of one UUID *must* be one idempotency key. Recorded under [Deliberately not changed](#deliberately-not-changed). |
| "The auth length leak via `ConstantTimeCompare`'s early return is theoretical; fine to leave." | **Accepted**, unchanged. |
| "`ReadStream` concatenating `spec.Table`/`spec.Columns` is static today but fragile." | **Accepted as hygiene.** Identifiers are now quoted with `pgx.Identifier.Sanitize()` so a refactor cannot make it injectable. |
| "'129 passed' is evidence about Mirage's coverage, not about every compatibility claim." | **Accepted** — F4, F11 and F12 are all invisible to the suite. Noted in the clean table. |

<a id="audited-and-clean"></a>
## Audited and clean

Probed and found correct. Recorded explicitly because "no finding" and "not
looked at" are otherwise indistinguishable — with the review's caveats about how
far each probe actually reaches.

| Area | Probe | Result |
| --- | --- | --- |
| **Malformed / structural bodies** | malformed JSON, empty body, `null`/`[]`/number/string bodies, trailing content, unknown fields, per stream | 422 everywhere except F5's PATCH-`null` |
| **Non-finite floats** | `NaN`, `Infinity`, `-Infinity`, `1e999`, `-1e999` in `t` and every measurement on all five streams, plus `exposure_ms` | 422, 40/40. `1e308` correctly accepted |
| **Explicit nulls for required fields** | every required scalar on all five streams, plus `platform`, `source_type`, `batch_id`, `records` | 422, 34/34; no field silently zero-valued |
| **int32 bounds** | `2^31`, `-2^31-1`, `2^63`, `-2^63-1`, `1e999`, `1.5` in `seq`, `width`, `height` | 422 everywhere. The float-boundary latent bug behind them is [F16](#f16) |
| **NUL bytes** | `platform`, `git_commit`, `object_id`, `stage`, `frame_path`, and nested keys/values/arrays in all three JSON columns | 422 everywhere. The duplicate-key hole was [F1](#f1) |
| **`blob_ref` near-misses** | uppercase hex, 63 and 65 hex chars, `sha1:`, `SHA256:`, missing colon, empty, non-hex `g`, trailing/leading space, embedded NUL, `null`, number | 422, 14/14 |
| **Read-back query params** | `t_start`/`t_end` = `NaN`/`Infinity`/`1e999`/`abc`, `limit` = 0/-1/50001/`2^63`/`abc`/`1.5`/24-digit | 422, 13/13; valid ranges 200 |
| **Routing before auth** | unknown path, unknown stream, wrong method on `/runs` and `/health`, no key | 404/404/405/405/401 — no route leaks a 401 for an unknown path. *Caveat: status probing only; encoded-path normalisation, trailing-slash redirects and HEAD/OPTIONS were not swept* |
| **Empty records, duplicate seq, huge valid seq** | `records: []`, the same record twice in one batch, `seq = 2^31-1` | 422 / 202 / 202, as documented |
| **Ledger under concurrency (existing test)** | `TestConcurrentDuplicateBatchInsertsExactlyOnce` | Asserts **real DB state**: `h.count("poses", runID)` and `h.ledgerCount(...)` alongside the 1-accepted/23-duplicate split. The README's claim is accurate |
| **Concurrent run creation** | 40 simultaneous `POST /runs` | 40 × 201, 40 distinct ids |
| **PATCH `mark_ended` racing batch POSTs** | 24 concurrent batch POSTs against 8 concurrent `mark_ended` PATCHes on one run | 24 × 202, 8 × 200. A batch sent *after* the run ended is still accepted — which **matches Balise**, whose five ingest routers never read `ended_at` (`balise/app/routers/`). No post-end rule exists, and none was invented |
| **pgx pool exhaustion** | 60 concurrent 200-record batch POSTs against a **2-connection** pool | 60 × 202. Requests **queue**; nothing 500s. 1.78 s wall, 1.67 s worst request. *Caveat: this does not cover acquisition cancellation, an outage while queued, or waiter growth* |
| **Context cancellation mid-transaction** | 12 large batches (80 000 records) with the socket hard-closed at staggered offsets | Zero rows, zero claims, zero orphan claims; `pg_stat_activity` shows **0** connections `idle in transaction`. *Caveat: HTTP-side cancellation only; the DB-side failure path is now covered by [F17](#f17)'s trigger test* |
| **Graceful shutdown draining** | SIGTERM 0.5 s into a 400 000-record batch POST | The in-flight request **completed** with `202` and all 400 000 rows plus its ledger row committed; new connections refused immediately. *Caveat: happy path; a request outliving the shutdown deadline was not tested* |
| **README: test counts** | `go test -v` | 15 top-level tests, 55 subtests, exactly as claimed (before this audit's additions) |
| **README: conformance** | Mirage's suite against pre-audit HEAD | `129 passed in 5.25s`, as claimed. *This is evidence about Mirage's coverage, not about compatibility in general — F4, F11 and F12 were all invisible to it* |
| **README: "Where it fits"** | — | Already present with both sibling links |

<a id="deliberately-not-changed"></a>
### Deliberately not changed

- **Post-end batches are accepted.** Balise has no such check; inventing one
  would be a divergence, not a hardening.
- **`+1` is accepted as a run id** (`strconv.ParseInt` accepts a leading `+`, as
  does Python's `int`). Leading zeros likewise name the run they denote.
- **`uuid.Parse` accepts braced, `urn:uuid:` and undashed spellings**, all
  normalised by `String()` before they reach the ledger. Different spellings of
  one UUID must be one idempotency key; "fixing" this would break idempotency.
- **`ConstantTimeCompare` returns early on a length mismatch**, leaking the key
  length. Theoretical, and not worth the code.
- **Unknown fields are ignored**, in records and in bodies. Documented and
  intentional.
- **A 4xx body is `{"detail": "<string>"}`**, not Pydantic's error list. Already
  a recorded deviation; the status code is the contract.
