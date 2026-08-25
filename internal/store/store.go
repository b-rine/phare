// Package store is the whole database layer: raw SQL over pgx, no ORM.
package store

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed schema.sql
var schemaSQL string

var ErrRunNotFound = errors.New("run not found")

type Store struct{ Pool *pgxpool.Pool }

func Open(ctx context.Context, dsn string, maxConns int32) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	if maxConns > 0 {
		cfg.MaxConns = maxConns
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return &Store{Pool: pool}, nil
}

func (s *Store) Close() { s.Pool.Close() }

// ApplySchema is idempotent, so it is safe to run on every boot. A second
// implementation of a schema that already has a migration history elsewhere
// does not need one of its own.
func (s *Store) ApplySchema(ctx context.Context) error {
	conn, err := s.Pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()

	// CREATE ... IF NOT EXISTS is not a concurrent-migration lock: two processes
	// booting against the same fresh database can both pass the existence check
	// and then collide in the catalogue. A session advisory lock serialises the
	// DDL so any number of simultaneous first boots is safe.
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, schemaLockKey); err != nil {
		return err
	}
	defer func() {
		_, _ = conn.Exec(context.WithoutCancel(ctx), `SELECT pg_advisory_unlock($1)`, schemaLockKey)
	}()

	_, err = conn.Exec(ctx, schemaSQL)
	return err
}

// schemaLockKey is an arbitrary constant; it only has to be stable and not
// collide with another application's advisory locks on the same database.
const schemaLockKey int64 = 0x7048415245534348

type Run struct {
	ID                     int32      `json:"id"`
	StartedAt              time.Time  `json:"started_at"`
	EndedAt                *time.Time `json:"ended_at"`
	Platform               string     `json:"platform"`
	SourceType             string     `json:"source_type"`
	ConfigJSON             *RawJSON   `json:"config_json"`
	GitCommit              *string    `json:"git_commit"`
	GroundTruthEndPoseJSON *RawJSON   `json:"ground_truth_end_pose_json"`
}

// RawJSON passes jsonb through to the response without a decode/encode round
// trip that would reorder keys or renormalise numbers.
type RawJSON string

func (r RawJSON) MarshalJSON() ([]byte, error) {
	if len(r) == 0 {
		return []byte("null"), nil
	}
	return []byte(r), nil
}

func scanRun(row pgx.Row) (*Run, error) {
	var run Run
	var cfg, gt *string
	err := row.Scan(&run.ID, &run.StartedAt, &run.EndedAt, &run.Platform,
		&run.SourceType, &cfg, &run.GitCommit, &gt)
	if err != nil {
		return nil, err
	}
	if cfg != nil {
		run.ConfigJSON = (*RawJSON)(cfg)
	}
	if gt != nil {
		run.GroundTruthEndPoseJSON = (*RawJSON)(gt)
	}
	return &run, nil
}

const runColumns = `id, started_at, ended_at, platform, source_type, config_json::text, git_commit, ground_truth_end_pose_json::text`

func (s *Store) CreateRun(ctx context.Context, platform, sourceType string, configJSON []byte, gitCommit *string) (*Run, error) {
	return scanRun(s.Pool.QueryRow(ctx,
		`INSERT INTO runs (platform, source_type, config_json, git_commit)
		 VALUES ($1, $2, $3, $4) RETURNING `+runColumns,
		platform, sourceType, configJSON, gitCommit))
}

// RunUpdate mirrors PATCH's three-state semantics: a nil pointer means the
// caller did not mention the field, so the column is left alone.
type RunUpdate struct {
	MarkEnded          bool
	SetGroundTruth     bool
	GroundTruthEndPose []byte
}

func (s *Store) UpdateRun(ctx context.Context, id int32, u RunUpdate) (*Run, error) {
	run, err := scanRun(s.Pool.QueryRow(ctx,
		`UPDATE runs SET
		     ended_at = CASE WHEN $2 THEN now() ELSE ended_at END,
		     ground_truth_end_pose_json =
		         CASE WHEN $3 THEN $4::jsonb ELSE ground_truth_end_pose_json END
		 WHERE id = $1 RETURNING `+runColumns,
		id, u.MarkEnded, u.SetGroundTruth, u.GroundTruthEndPose))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrRunNotFound
	}
	return run, err
}

// StreamSpec describes one stream's table and how a validated record turns into
// a row. The five endpoints are otherwise identical, so they share one handler.
type StreamSpec struct {
	Name        string // the URL segment and the ledger's `stream` value
	Table       string
	Columns     []string        // extra columns after the common id/run_id/t/batch_id/seq
	JSONColumns map[string]bool // of Columns, the ones that are jsonb
}

// IngestBatch runs the whole ledger transaction: claim, then insert, then
// commit — all or nothing.
//
// The claim is the decision. `ON CONFLICT DO NOTHING RETURNING` returns a row
// only for a batch nobody has claimed; a concurrent claimant of the same key
// blocks on the winner's uncommitted row and then sees zero rows, so it writes
// nothing. That is why no application-level retry or advisory lock is needed.
func (s *Store) IngestBatch(ctx context.Context, spec StreamSpec, runID int32, batchID string, rows [][]any) (accepted bool, err error) {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	// A rollback after a successful commit is a no-op, so this is safe
	// unconditionally and guarantees no path leaks a claim — and its error is
	// therefore never interesting.
	defer func() { _ = tx.Rollback(ctx) }()

	var exists int
	err = tx.QueryRow(ctx, `SELECT 1 FROM runs WHERE id = $1`, runID).Scan(&exists)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, ErrRunNotFound
	}
	if err != nil {
		return false, err
	}

	var claimed string
	err = tx.QueryRow(ctx,
		`INSERT INTO ingest_batches (run_id, stream, batch_id) VALUES ($1, $2, $3)
		 ON CONFLICT (run_id, stream, batch_id) DO NOTHING
		 RETURNING batch_id`,
		runID, spec.Name, batchID).Scan(&claimed)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, tx.Commit(ctx)
	}
	if err != nil {
		return false, err
	}

	cols := append([]string{"run_id", "t", "batch_id", "seq"}, spec.Columns...)
	if _, err := tx.CopyFrom(ctx, pgx.Identifier{spec.Table}, cols, pgx.CopyFromRows(rows)); err != nil {
		return false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return false, err
	}
	return true, nil
}

// ReadStream is the conformance read-back: Mirage's live tests prove a
// duplicate batch inserted nothing by counting rows through this. Ordered by
// ascending t, matching the reference implementation.
func (s *Store) ReadStream(ctx context.Context, spec StreamSpec, runID int32, tStart, tEnd *float64, limit int32) ([]map[string]any, error) {
	var exists int
	err := s.Pool.QueryRow(ctx, `SELECT 1 FROM runs WHERE id = $1`, runID).Scan(&exists)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrRunNotFound
	}
	if err != nil {
		return nil, err
	}

	cols := append([]string{"id", "run_id", "t"}, spec.Columns...)
	// jsonb is read as text so the bytes reach the response untouched; letting
	// the driver decode it to a map would reorder keys and renormalise numbers.
	selected := make([]string, len(cols))
	for i, c := range cols {
		quoted := pgx.Identifier{c}.Sanitize()
		if spec.JSONColumns[c] {
			selected[i] = quoted + "::text"
			continue
		}
		selected[i] = quoted
	}
	sql := fmt.Sprintf(`SELECT %s FROM %s WHERE run_id = $1`, join(selected), pgx.Identifier{spec.Table}.Sanitize())
	args := []any{runID}
	if tStart != nil {
		args = append(args, *tStart)
		sql += fmt.Sprintf(" AND t >= $%d", len(args))
	}
	if tEnd != nil {
		args = append(args, *tEnd)
		sql += fmt.Sprintf(" AND t <= $%d", len(args))
	}
	// `t` alone is not a total order — ties are common, since t is a client
	// clock — so ORDER BY t with a LIMIT would return an arbitrary subset and two
	// identical requests could disagree. `id` breaks every tie.
	sql += " ORDER BY t, id"
	args = append(args, limit)
	sql += fmt.Sprintf(" LIMIT $%d", len(args))

	rows, err := s.Pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []map[string]any{}
	for rows.Next() {
		vals, err := rows.Values()
		if err != nil {
			return nil, err
		}
		rec := make(map[string]any, len(cols))
		for i, c := range cols {
			if spec.JSONColumns[c] {
				if text, ok := vals[i].(string); ok {
					rec[c] = RawJSON(text)
					continue
				}
				rec[c] = nil
				continue
			}
			rec[c] = vals[i]
		}
		out = append(out, rec)
	}
	return out, rows.Err()
}

func join(cols []string) string {
	s := ""
	for i, c := range cols {
		if i > 0 {
			s += ", "
		}
		s += c
	}
	return s
}
