// Command soak drives a running Phare over real HTTP with concurrent mixed
// traffic and continuously re-checks the database invariants the ingest
// contract promises. It exits non-zero on the first violation.
//
// The point is not throughput. It is that the ledger's exactly-once guarantee
// survives contention: every check below reads one REPEATABLE READ snapshot, so
// a batch that is mid-commit is either wholly visible or wholly invisible, and
// "half a batch" is a real defect rather than a torn read.
//
//	go run ./scripts/soak -duration 3m
//
// -inject runs a named SQL corruption against the live data instead of a soak,
// which is how the checks are proven capable of failing. See -inject list.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type config struct {
	target    string
	apiKey    string
	dsn       string
	duration  time.Duration
	workers   int
	runs      int
	checkTick time.Duration
	inject    string
	injectAt  time.Duration
	seed      int64
}

func main() {
	var cfg config
	flag.StringVar(&cfg.target, "target", "http://127.0.0.1:8090", "base URL of a running Phare")
	flag.StringVar(&cfg.apiKey, "api-key", "phare-dev-key", "X-API-Key value")
	flag.StringVar(&cfg.dsn, "db", "postgres://phare:phare@localhost:5438/phare", "Postgres the server writes to")
	flag.DurationVar(&cfg.duration, "duration", 2*time.Minute, "how long to soak")
	flag.IntVar(&cfg.workers, "workers", 16, "concurrent HTTP workers")
	flag.IntVar(&cfg.runs, "runs", 6, "runs the workers share")
	flag.DurationVar(&cfg.checkTick, "check-interval", 3*time.Second, "invariant check period")
	flag.StringVar(&cfg.inject, "inject", "", "inject a named fault instead of soaking (\"list\" to enumerate)")
	flag.DurationVar(&cfg.injectAt, "inject-after", 0, "with -inject, soak instead and inject the fault this far in")
	flag.Int64Var(&cfg.seed, "seed", 1, "PRNG seed")
	flag.Parse()

	err := run(cfg)
	// With -inject-after the run is a proof that a check fires, so a violation is
	// the success condition and its absence is the failure.
	if cfg.inject != "" && cfg.injectAt > 0 {
		if err == nil {
			fmt.Fprintf(os.Stderr, "\nPROOF FAILED: fault %q was injected and no check caught it\n", cfg.inject)
			os.Exit(1)
		}
		want := "check " + faults[cfg.inject].catches
		if !strings.Contains(err.Error(), want) {
			fmt.Fprintf(os.Stderr, "\nPROOF FAILED: fault %q was caught, but by the wrong check\n  wanted %s\n  got    %v\n",
				cfg.inject, want, err)
			os.Exit(1)
		}
		fmt.Printf("\nPROOF OK: fault %q was caught by %s\n  %v\n", cfg.inject, want, err)
		return
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "\nSOAK FAILED: %v\n", err)
		os.Exit(1)
	}
}

func run(cfg config) error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pool, err := pgxpool.New(ctx, cfg.dsn)
	if err != nil {
		return err
	}
	defer pool.Close()

	if cfg.inject != "" && cfg.injectAt == 0 {
		return injectFault(ctx, pool, cfg.inject)
	}

	c := newClient(cfg)
	reg := newRegistry()

	runIDs := make([]int32, 0, cfg.runs)
	for i := 0; i < cfg.runs; i++ {
		id, err := c.createRun(ctx)
		if err != nil {
			return fmt.Errorf("seed run: %w", err)
		}
		runIDs = append(runIDs, id)
	}
	fmt.Printf("soak: target=%s workers=%d runs=%v duration=%s\n", cfg.target, cfg.workers, runIDs, cfg.duration)

	// Injecting mid-soak rather than between runs is what makes the proof mean
	// anything: the expected-state registry lives in this process, so a batch
	// corrupted after another process exited is simply unknown to the checks.
	if cfg.inject != "" {
		time.AfterFunc(cfg.injectAt, func() {
			if err := injectFault(ctx, pool, cfg.inject); err != nil {
				fmt.Fprintf(os.Stderr, "inject: %v\n", err)
			}
		})
	}

	deadline := time.Now().Add(cfg.duration)
	var wg sync.WaitGroup
	for w := 0; w < cfg.workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			worker(ctx, c, reg, runIDs, deadline, rand.New(rand.NewSource(cfg.seed+int64(w)*7919)))
		}(w)
	}

	// The checker runs on its own lifetime: cancelling the workers must not
	// abort a check in flight and get reported as a violation.
	violations := make(chan error, 1)
	stopChecks := make(chan struct{})
	var checkWG sync.WaitGroup
	checkWG.Add(1)
	go func() {
		defer checkWG.Done()
		ticker := time.NewTicker(cfg.checkTick)
		defer ticker.Stop()
		passes := 0
		for {
			select {
			case <-stopChecks:
				return
			case <-ticker.C:
				passes++
				if err := checkAll(context.Background(), pool, reg); err != nil {
					violations <- fmt.Errorf("pass %d: %w", passes, err)
					cancel()
					return
				}
				fmt.Printf("  check pass %d clean (%s remaining)\n", passes, time.Until(deadline).Round(time.Second))
			}
		}
	}()

	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case err := <-violations:
		cancel()
		<-done
		close(stopChecks)
		checkWG.Wait()
		return err
	}
	close(stopChecks)
	checkWG.Wait()
	cancel()

	select {
	case err := <-violations:
		return err
	default:
	}

	// One final pass with no traffic in flight: the strictest snapshot there is.
	if err := checkAll(context.Background(), pool, reg); err != nil {
		return fmt.Errorf("final pass: %w", err)
	}

	c.report()
	fmt.Println("soak: all invariants held")
	if n := c.serverErrors.Load(); n != 0 {
		return fmt.Errorf("%d responses were 5xx", n)
	}
	return nil
}

// --- traffic -----------------------------------------------------------------

var streams = []struct {
	name   string
	record func(rng *rand.Rand, seq int, t float64) map[string]any
}{
	{"poses", func(rng *rand.Rand, seq int, t float64) map[string]any {
		return map[string]any{"seq": seq, "t": t, "x": rng.NormFloat64(), "y": rng.NormFloat64(),
			"z": rng.NormFloat64(), "qw": 1.0, "qx": 0.0, "qy": 0.0, "qz": 0.0}
	}},
	{"imu", func(rng *rand.Rand, seq int, t float64) map[string]any {
		return map[string]any{"seq": seq, "t": t, "ax": rng.NormFloat64(), "ay": rng.NormFloat64(),
			"az": 9.81, "gx": 0.0, "gy": 0.0, "gz": 0.0}
	}},
	{"ttc", func(rng *rand.Rand, seq int, t float64) map[string]any {
		return map[string]any{"seq": seq, "t": t, "object_id": fmt.Sprintf("obj-%d", seq%7),
			"ttc_seconds": rng.Float64() * 10, "bbox_json": map[string]any{"x": 1, "y": 2}}
	}},
	{"fpga_metrics", func(rng *rand.Rand, seq int, t float64) map[string]any {
		return map[string]any{"seq": seq, "t": t, "stage": "detect",
			"latency_us": rng.Float64() * 900, "throughput_mbps": rng.Float64() * 40}
	}},
}

// Every one of these must be a 4xx. A 5xx from any of them is a violation, and
// none of them may leave a ledger claim behind.
var rejects = []func() (string, string){
	func() (string, string) { return "poses", `{"batch_id":"` + uuid.NewString() + `","records":[]}` },
	func() (string, string) { return "poses", `{"batch_id":"not-a-uuid","records":[{"seq":0,"t":0}]}` },
	func() (string, string) {
		return "poses", `{"batch_id":"` + uuid.NewString() + `","records":[{"seq":0,"t":NaN,"x":0,"y":0,"z":0,"qw":1,"qx":0,"qy":0,"qz":0}]}`
	},
	func() (string, string) {
		return "poses", `{"batch_id":"` + uuid.NewString() + `","records":[{"seq":2147483648,"t":0,"x":0,"y":0,"z":0,"qw":1,"qx":0,"qy":0,"qz":0}]}`
	},
	func() (string, string) {
		return "ttc", `{"batch_id":"` + uuid.NewString() + `","records":[{"seq":0,"t":0,"object_id":"a\u0000b","ttc_seconds":1}]}`
	},
	func() (string, string) {
		return "poses", `{"batch_id":"` + uuid.NewString() + `","records":[{"seq":0,"t":0,"x":1e999,"y":0,"z":0,"qw":1,"qx":0,"qy":0,"qz":0}]}`
	},
	func() (string, string) { return "poses", `{"batch_id":` },
	func() (string, string) {
		return "poses", `{"batch_id":"` + uuid.NewString() + `","records":[{"seq":0,"t":0,"x":0,"y":0,"z":0,"qw":1,"qx":0,"qy":0,"qz":0,"cov_json":{"a":"\u0000"}}]}`
	},
}

func worker(ctx context.Context, c *client, reg *registry, runIDs []int32, deadline time.Time, rng *rand.Rand) {
	seq := 0
	for time.Now().Before(deadline) && ctx.Err() == nil {
		runID := runIDs[rng.Intn(len(runIDs))]
		switch n := rng.Intn(100); {
		case n < 55: // a fresh batch
			s := streams[rng.Intn(len(streams))]
			size := 1 + rng.Intn(60)
			batchID := uuid.NewString()
			body := makeBatch(rng, s.record, batchID, size, seq)
			seq += size
			reg.declare(batchID, runID, s.name, size)
			c.postBatch(ctx, reg, runID, s.name, batchID, body)

		case n < 80: // resend something already sent — must be a duplicate no-op
			b, ok := reg.pickSent(rng)
			if !ok {
				continue
			}
			c.postBatch(ctx, reg, b.runID, b.stream, b.batchID, b.body)

		case n < 88: // the same batch fired concurrently from several goroutines
			s := streams[rng.Intn(len(streams))]
			size := 1 + rng.Intn(20)
			batchID := uuid.NewString()
			body := makeBatch(rng, s.record, batchID, size, seq)
			seq += size
			reg.declare(batchID, runID, s.name, size)
			var wg sync.WaitGroup
			for i := 0; i < 4; i++ {
				wg.Add(1)
				go func() { defer wg.Done(); c.postBatch(ctx, reg, runID, s.name, batchID, body) }()
			}
			wg.Wait()

		case n < 96: // adversarial input: must be 4xx and must leave no trace
			stream, body := rejects[rng.Intn(len(rejects))]()
			c.postReject(ctx, runID, stream, body)

		case n < 99: // end a run, then keep writing to it (Balise permits this)
			c.patchRun(ctx, runID, `{"mark_ended":true}`)

		default: // a brand new run, immediately retired
			if id, err := c.createRun(ctx); err == nil {
				c.patchRun(ctx, id, `{"mark_ended":true,"ground_truth_end_pose_json":{"x":1,"y":2,"z":3}}`)
			}
		}
	}
}

func makeBatch(rng *rand.Rand, mk func(*rand.Rand, int, float64) map[string]any, batchID string, size, seq int) []byte {
	records := make([]map[string]any, size)
	for i := range records {
		records[i] = mk(rng, seq+i, float64(seq+i)*0.01)
	}
	body, _ := json.Marshal(map[string]any{"batch_id": batchID, "records": records})
	return body
}

// --- registry ----------------------------------------------------------------

type batch struct {
	batchID string
	runID   int32
	stream  string
	size    int
	body    []byte
}

// registry is the expected-state model the checks compare the database against.
// A batch is declared BEFORE its request goes out, so anything the database can
// possibly show has an entry here — otherwise a row would look unclaimed purely
// because the checker won the race.
type registry struct {
	mu   sync.RWMutex
	byID map[string]*batch
	sent []*batch
}

func newRegistry() *registry { return &registry{byID: map[string]*batch{}} }

func (r *registry) declare(batchID string, runID int32, stream string, size int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.byID[batchID] = &batch{batchID: batchID, runID: runID, stream: stream, size: size}
}

func (r *registry) recordBody(batchID string, body []byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	b, ok := r.byID[batchID]
	if !ok || b.body != nil {
		return
	}
	b.body = body
	r.sent = append(r.sent, b)
}

func (r *registry) pickSent(rng *rand.Rand) (*batch, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.sent) == 0 {
		return nil, false
	}
	return r.sent[rng.Intn(len(r.sent))], true
}

func (r *registry) expected(batchID string) (*batch, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	b, ok := r.byID[batchID]
	return b, ok
}

// --- HTTP client -------------------------------------------------------------

type client struct {
	cfg          config
	http         *http.Client
	accepted     atomic.Int64
	duplicate    atomic.Int64
	rejected     atomic.Int64
	patched      atomic.Int64
	created      atomic.Int64
	serverErrors atomic.Int64
	transport    atomic.Int64
}

func newClient(cfg config) *client {
	return &client{cfg: cfg, http: &http.Client{
		Timeout:   60 * time.Second,
		Transport: &http.Transport{MaxIdleConnsPerHost: 128, MaxConnsPerHost: 128},
	}}
}

func (c *client) do(ctx context.Context, method, path string, body []byte) (int, []byte, error) {
	var rdr io.Reader
	if body != nil {
		rdr = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.cfg.target+path, rdr)
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-API-Key", c.cfg.apiKey)
	resp, err := c.http.Do(req)
	if err != nil {
		c.transport.Add(1)
		return 0, nil, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode >= 500 {
		c.serverErrors.Add(1)
		fmt.Fprintf(os.Stderr, "VIOLATION: %s %s -> %d %s\n", method, path, resp.StatusCode, raw)
	}
	return resp.StatusCode, raw, nil
}

func (c *client) createRun(ctx context.Context) (int32, error) {
	code, raw, err := c.do(ctx, "POST", "/runs", []byte(`{"platform":"soak","source_type":"sim"}`))
	if err != nil {
		return 0, err
	}
	if code != http.StatusCreated {
		return 0, fmt.Errorf("create run: %d %s", code, raw)
	}
	var out struct {
		ID int32 `json:"id"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return 0, err
	}
	c.created.Add(1)
	return out.ID, nil
}

func (c *client) postBatch(ctx context.Context, reg *registry, runID int32, stream, batchID string, body []byte) {
	code, raw, err := c.do(ctx, "POST", fmt.Sprintf("/runs/%d/%s", runID, stream), body)
	if err != nil {
		return
	}
	switch {
	case code == http.StatusAccepted && bytes.Contains(raw, []byte(`"accepted"`)):
		c.accepted.Add(1)
	case code == http.StatusAccepted:
		c.duplicate.Add(1)
	default:
		fmt.Fprintf(os.Stderr, "unexpected batch status %d %s\n", code, raw)
		return
	}
	reg.recordBody(batchID, body)
}

func (c *client) postReject(ctx context.Context, runID int32, stream, body string) {
	code, raw, err := c.do(ctx, "POST", fmt.Sprintf("/runs/%d/%s", runID, stream), []byte(body))
	if err != nil {
		return
	}
	if code < 400 || code >= 500 {
		fmt.Fprintf(os.Stderr, "VIOLATION: adversarial input was not a 4xx: %d %s\n", code, raw)
		c.serverErrors.Add(1)
		return
	}
	c.rejected.Add(1)
}

func (c *client) patchRun(ctx context.Context, runID int32, body string) {
	if code, raw, err := c.do(ctx, "PATCH", fmt.Sprintf("/runs/%d", runID), []byte(body)); err == nil {
		if code != http.StatusOK {
			fmt.Fprintf(os.Stderr, "unexpected patch status %d %s\n", code, raw)
			return
		}
		c.patched.Add(1)
	}
}

func (c *client) report() {
	fmt.Printf("soak: accepted=%d duplicate=%d rejected-4xx=%d runs-created=%d patches=%d 5xx=%d transport-errors=%d\n",
		c.accepted.Load(), c.duplicate.Load(), c.rejected.Load(),
		c.created.Load(), c.patched.Load(), c.serverErrors.Load(), c.transport.Load())
}

// --- invariants --------------------------------------------------------------

var streamTables = map[string]string{
	"poses":        "poses",
	"imu":          "imu_samples",
	"frames":       "frame_meta",
	"ttc":          "ttc_estimates",
	"fpga_metrics": "fpga_metrics",
}

// floatColumns is every double precision column per table. A NaN or Infinity in
// any of them means validation let a non-finite value through to storage.
var floatColumns = map[string][]string{
	"poses":         {"t", "x", "y", "z", "qw", "qx", "qy", "qz"},
	"imu_samples":   {"t", "ax", "ay", "az", "gx", "gy", "gz"},
	"frame_meta":    {"t", "exposure_ms"},
	"ttc_estimates": {"t", "ttc_seconds"},
	"fpga_metrics":  {"t", "latency_us", "throughput_mbps"},
}

// textColumns is every caller-supplied text column. Postgres cannot store U+0000
// in `text` or `jsonb` at all — the write errors instead — so a scan for one
// would be unfalsifiable. What a scan can catch is the class the NUL rule exists
// to prevent: an unprintable C0 control character surviving validation into
// storage.
var textColumns = map[string][]string{
	"runs":          {"platform", "source_type", "git_commit"},
	"frame_meta":    {"frame_path", "blob_ref"},
	"ttc_estimates": {"object_id"},
	"fpga_metrics":  {"stage"},
}

// checkAll runs every invariant inside ONE read-only REPEATABLE READ snapshot,
// so a batch that is committing while the checks run is either entirely visible
// or entirely invisible. Half a batch is therefore a real defect and never a
// torn read.
func checkAll(ctx context.Context, pool *pgxpool.Pool, reg *registry) error {
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx) //nolint:errcheck // read-only snapshot; the rollback result is not interesting

	// Referential integrity first: a row pointing at a missing run is also
	// unaccounted for by every later check, so reporting the accounting failure
	// would name a symptom rather than the cause.
	checks := []func(context.Context, pgx.Tx, *registry) error{
		checkEveryRowsRunExists,
		checkLedgerMatchesRecords,
		checkNoUnclaimedRecords,
		checkPerRunStreamTotals,
		checkNoNonFinite,
		checkNoControlCharsInText,
	}
	for _, check := range checks {
		if err := check(ctx, tx, reg); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

// ledger_matches_records: every ledger claim is backed by exactly the batch the
// client sent — never fewer rows (a partial commit) and never more (a duplicate
// insert).
func checkLedgerMatchesRecords(ctx context.Context, tx pgx.Tx, reg *registry) error {
	for stream, table := range streamTables {
		rows, err := tx.Query(ctx, fmt.Sprintf(`
			SELECT ib.batch_id::text, ib.run_id, coalesce(r.n, 0)
			  FROM ingest_batches ib
			  LEFT JOIN (SELECT run_id, batch_id, count(*) AS n FROM %s GROUP BY run_id, batch_id) r
			    ON r.run_id = ib.run_id AND r.batch_id = ib.batch_id
			 WHERE ib.stream = $1`, table), stream)
		if err != nil {
			return err
		}
		var bad []string
		for rows.Next() {
			var batchID string
			var runID int32
			var n int
			if err := rows.Scan(&batchID, &runID, &n); err != nil {
				rows.Close()
				return err
			}
			if n == 0 {
				bad = append(bad, fmt.Sprintf("run %d %s batch %s: ledger claims a batch with no records at all",
					runID, stream, batchID))
				continue
			}
			exp, ok := reg.expected(batchID)
			if !ok {
				continue // not this soak's batch (left over from another session)
			}
			if n != exp.size {
				bad = append(bad, fmt.Sprintf("run %d %s batch %s: ledger claims a batch of %d, found %d records",
					runID, stream, batchID, exp.size, n))
			}
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		if len(bad) > 0 {
			sort.Strings(bad)
			return fmt.Errorf("check ledger_matches_records: %d violation(s):\n  %s", len(bad), joinLines(bad))
		}
	}
	return nil
}

// no_unclaimed_records: a record may only exist under a batch_id the ledger has
// a claim for. Rows without one mean an insert escaped the ledger transaction.
func checkNoUnclaimedRecords(ctx context.Context, tx pgx.Tx, _ *registry) error {
	for stream, table := range streamTables {
		var n int
		var sample *string
		err := tx.QueryRow(ctx, fmt.Sprintf(`
			SELECT count(*), min(s.batch_id::text) FROM (
			  SELECT DISTINCT run_id, batch_id FROM %s
			) s
			WHERE NOT EXISTS (
			  SELECT 1 FROM ingest_batches ib
			   WHERE ib.run_id = s.run_id AND ib.batch_id = s.batch_id AND ib.stream = $1)`, table), stream).
			Scan(&n, &sample)
		if err != nil {
			return err
		}
		if n > 0 {
			return fmt.Errorf("check no_unclaimed_records: %s has %d batch_id(s) with no ledger claim (e.g. %s)",
				table, n, deref(sample))
		}
	}
	return nil
}

// per_run_stream_totals: count(records) for a (run, stream) equals the sum of
// the sizes of exactly the batches the ledger has claimed for it.
func checkPerRunStreamTotals(ctx context.Context, tx pgx.Tx, reg *registry) error {
	for stream, table := range streamTables {
		claimed := map[int32]int{}
		rows, err := tx.Query(ctx, `SELECT run_id, batch_id::text FROM ingest_batches WHERE stream = $1`, stream)
		if err != nil {
			return err
		}
		for rows.Next() {
			var runID int32
			var batchID string
			if err := rows.Scan(&runID, &batchID); err != nil {
				rows.Close()
				return err
			}
			exp, ok := reg.expected(batchID)
			if !ok {
				continue
			}
			claimed[runID] += exp.size
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}

		for runID, want := range claimed {
			var got int
			if err := tx.QueryRow(ctx,
				fmt.Sprintf(`SELECT count(*) FROM %s WHERE run_id = $1`, table), runID).Scan(&got); err != nil {
				return err
			}
			if got != want {
				return fmt.Errorf("check per_run_stream_totals: run %d %s holds %d records, ledger accounts for %d",
					runID, stream, got, want)
			}
		}
	}
	return nil
}

// no_non_finite: NaN and ±Infinity are rejected at the API, so none may ever be
// stored. Compared with = 'NaN'::float8 because NaN is not equal to itself under
// the usual operators but IS distinguishable this way in Postgres.
func checkNoNonFinite(ctx context.Context, tx pgx.Tx, _ *registry) error {
	for table, cols := range floatColumns {
		for _, col := range cols {
			var n int
			err := tx.QueryRow(ctx, fmt.Sprintf(
				`SELECT count(*) FROM %s WHERE %s = 'NaN'::float8 OR %s = 'Infinity'::float8 OR %s = '-Infinity'::float8`,
				table, col, col, col)).Scan(&n)
			if err != nil {
				return err
			}
			if n > 0 {
				return fmt.Errorf("check no_non_finite: %s.%s holds %d non-finite value(s)", table, col, n)
			}
		}
	}
	return nil
}

// no_control_chars_in_text: the ingest contract rejects NUL in every text field.
// Postgres refuses to store U+0000 outright, so the storage-side evidence of
// that rule holding is the absence of the neighbouring C0 controls it also
// implies. NULL columns are excluded by the regex operator itself.
func checkNoControlCharsInText(ctx context.Context, tx pgx.Tx, _ *registry) error {
	for table, cols := range textColumns {
		for _, col := range cols {
			var n int
			err := tx.QueryRow(ctx, fmt.Sprintf(
				`SELECT count(*) FROM %s WHERE %s ~ '[\x01-\x08\x0b\x0c\x0e-\x1f\x7f]'`, table, col)).Scan(&n)
			if err != nil {
				return err
			}
			if n > 0 {
				return fmt.Errorf("check no_control_chars_in_text: %s.%s holds %d control character(s)", table, col, n)
			}
		}
	}
	return nil
}

// every_rows_run_exists: the foreign key should make this impossible; asserting
// it anyway is what turns a dropped constraint into a caught regression.
func checkEveryRowsRunExists(ctx context.Context, tx pgx.Tx, _ *registry) error {
	for _, table := range append(values(streamTables), "ingest_batches") {
		var n int
		err := tx.QueryRow(ctx, fmt.Sprintf(
			`SELECT count(*) FROM %s x WHERE NOT EXISTS (SELECT 1 FROM runs r WHERE r.id = x.run_id)`, table)).Scan(&n)
		if err != nil {
			return err
		}
		if n > 0 {
			return fmt.Errorf("check every_rows_run_exists: %s has %d row(s) whose run does not exist", table, n)
		}
	}
	return nil
}

// --- fault injection ---------------------------------------------------------

// Each fault corrupts the database directly, behind the server's back, so that
// the check named beside it is observed to fail. A check that has never been
// seen to fail is not evidence of anything.
var faults = map[string]struct {
	catches string
	apply   func(context.Context, *pgxpool.Pool) (string, error)
}{
	"partial-batch": {"ledger_matches_records", func(ctx context.Context, p *pgxpool.Pool) (string, error) {
		var id int64
		var batchID string
		err := p.QueryRow(ctx, `DELETE FROM poses WHERE id = (
			SELECT max(id) FROM poses WHERE batch_id = (SELECT batch_id FROM poses ORDER BY id DESC LIMIT 1))
			RETURNING id, batch_id::text`).Scan(&id, &batchID)
		return fmt.Sprintf("deleted pose row %d from batch %s", id, batchID), err
	}},
	"duplicate-records": {"ledger_matches_records", func(ctx context.Context, p *pgxpool.Pool) (string, error) {
		tag, err := p.Exec(ctx, `INSERT INTO poses (run_id, t, batch_id, seq, x, y, z, qw, qx, qy, qz)
			SELECT run_id, t, batch_id, seq, x, y, z, qw, qx, qy, qz FROM poses
			 WHERE batch_id = (SELECT batch_id FROM poses ORDER BY id DESC LIMIT 1)`)
		return fmt.Sprintf("re-inserted %d pose row(s) of one batch", tag.RowsAffected()), err
	}},
	"nan-row": {"no_non_finite", func(ctx context.Context, p *pgxpool.Pool) (string, error) {
		var id int64
		err := p.QueryRow(ctx, `UPDATE poses SET x = 'NaN'::float8
			WHERE id = (SELECT max(id) FROM poses) RETURNING id`).Scan(&id)
		return fmt.Sprintf("set poses.x = NaN on row %d", id), err
	}},
	"orphan-ledger": {"ledger_matches_records", func(ctx context.Context, p *pgxpool.Pool) (string, error) {
		var runID int32
		if err := p.QueryRow(ctx, `SELECT max(run_id) FROM ingest_batches WHERE stream='poses'`).Scan(&runID); err != nil {
			return "", err
		}
		id := uuid.NewString()
		_, err := p.Exec(ctx, `INSERT INTO ingest_batches (run_id, stream, batch_id) VALUES ($1, 'poses', $2)`, runID, id)
		return fmt.Sprintf("inserted a claim for run %d batch %s with no records", runID, id), err
	}},
	"unclaimed-records": {"no_unclaimed_records", func(ctx context.Context, p *pgxpool.Pool) (string, error) {
		var runID int32
		if err := p.QueryRow(ctx, `SELECT max(run_id) FROM poses`).Scan(&runID); err != nil {
			return "", err
		}
		id := uuid.NewString()
		_, err := p.Exec(ctx, `INSERT INTO poses (run_id, t, batch_id, seq, x, y, z, qw, qx, qy, qz)
			VALUES ($1, 0, $2, 0, 0, 0, 0, 1, 0, 0, 0)`, runID, id)
		return fmt.Sprintf("inserted a pose row under unclaimed batch %s", id), err
	}},
	"control-char-text": {"no_control_chars_in_text", func(ctx context.Context, p *pgxpool.Pool) (string, error) {
		var id int64
		err := p.QueryRow(ctx, `UPDATE ttc_estimates SET object_id = object_id || chr(1)
			WHERE id = (SELECT max(id) FROM ttc_estimates) RETURNING id`).Scan(&id)
		return fmt.Sprintf("appended a control character to ttc_estimates.object_id on row %d", id), err
	}},
	"orphan-run": {"every_rows_run_exists", func(ctx context.Context, p *pgxpool.Pool) (string, error) {
		if _, err := p.Exec(ctx, `ALTER TABLE poses DROP CONSTRAINT poses_run_id_fkey`); err != nil {
			return "", err
		}
		var id int64
		err := p.QueryRow(ctx, `INSERT INTO poses (run_id, t, batch_id, seq, x, y, z, qw, qx, qy, qz)
			SELECT 2147483000, t, batch_id, seq, x, y, z, qw, qx, qy, qz FROM poses
			 ORDER BY id DESC LIMIT 1 RETURNING id`).Scan(&id)
		return fmt.Sprintf("dropped the FK and inserted pose row %d under a missing run "+
			"(restore with: ALTER TABLE poses ADD CONSTRAINT poses_run_id_fkey "+
			"FOREIGN KEY (run_id) REFERENCES runs(id))", id), err
	}},
}

func injectFault(ctx context.Context, pool *pgxpool.Pool, name string) error {
	if name == "list" {
		names := make([]string, 0, len(faults))
		for n := range faults {
			names = append(names, n)
		}
		sort.Strings(names)
		for _, n := range names {
			fmt.Printf("  %-18s caught by %s\n", n, faults[n].catches)
		}
		return nil
	}
	f, ok := faults[name]
	if !ok {
		return fmt.Errorf("unknown fault %q (try -inject list)", name)
	}
	what, err := f.apply(ctx, pool)
	if err != nil {
		return fmt.Errorf("inject %s: %w", name, err)
	}
	fmt.Printf("injected %q: %s\n(expected to be caught by check %s)\n", name, what, f.catches)
	return nil
}

// --- helpers -----------------------------------------------------------------

func joinLines(s []string) string {
	out := ""
	for i, v := range s {
		if i > 0 {
			out += "\n  "
		}
		out += v
	}
	return out
}

func values(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for _, v := range m {
		out = append(out, v)
	}
	sort.Strings(out)
	return out
}

func deref(s *string) string {
	if s == nil {
		return "?"
	}
	return *s
}
