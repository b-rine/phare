# Soak testing

Use a disposable database. Fault injection edits stored data directly.
`orphan-run` drops the foreign key from `poses.run_id` to `runs.id`.
Restarting Phare will leave that constraint missing.

## Start a separate instance

From the repository root, use a fresh Compose project. The port override
keeps PostgreSQL on loopback. Leave Phare running in this terminal.

```bash
docker compose -p phare-soak -f docker-compose.yml -f - up -d --wait db <<'YAML'
services:
  db:
    ports: !override ["127.0.0.1:25438:5432"]
YAML
DATABASE_URL=postgres://phare:phare@127.0.0.1:25438/phare \
  ADDR=127.0.0.1:18090 API_KEY=soak-local go run ./cmd/phare
```

In a second terminal, point the driver at that server and the same database.

```bash
soak_db=postgres://phare:phare@127.0.0.1:25438/phare
go run ./scripts/soak -target http://127.0.0.1:18090 -db "$soak_db" \
  -api-key soak-local -duration 3m -workers 24 -runs 8
```

Workers send new batches, race duplicate requests, try invalid inputs,
create runs and mark runs ended. A 5xx response fails the soak.

Every 3 seconds by default, the driver checks one read-only
`REPEATABLE READ` snapshot. A commit becomes visible as a whole.
The driver checks again after traffic stops.

- Every stream row and ledger entry refers to a run.
- Every claim has records. For batches this process generated, the count
  must match the submitted batch size.
- Every record belongs to a claimed batch.
- Row counts per run and stream agree with the claimed batch totals.
- Checked floating-point columns contain no NaN or infinities.
- Checked text columns contain none of the control characters scanned by
  the driver. PostgreSQL already refuses NUL in text.

## Test a check

Use `-inject-after` so the process that generated the batches still knows
their sizes. With only `-inject`, the driver changes existing data and exits.

```bash
go run ./scripts/soak -target http://127.0.0.1:18090 -db "$soak_db" \
  -api-key soak-local -duration 20s -inject partial-batch -inject-after 8s
```

Expect `PROOF OK`. The command fails if the expected check misses the
fault or a different check reports it first.

| Fault | Change | Expected check |
|---|---|---|
| `partial-batch` | Delete one pose | `ledger_matches_records` |
| `duplicate-records` | Insert a second copy of a pose batch | `ledger_matches_records` |
| `orphan-ledger` | Insert a claim with no records | `ledger_matches_records` |
| `unclaimed-records` | Insert a pose without a claim | `no_unclaimed_records` |
| `nan-row` | Set one `poses.x` to NaN | `no_non_finite` |
| `control-char-text` | Append `chr(1)` to a TTC object ID | `no_control_chars_in_text` |
| `orphan-run` | Drop the foreign key and insert a pose for a missing run | `every_rows_run_exists` |

## Recover after injection

Stop Phare with Ctrl-C. Delete only the disposable project created above,
including its data volume. Repeat the startup steps before the next fault.
Phare creates the tables and foreign keys in the empty database.

```bash
docker compose -p phare-soak down -v
```
