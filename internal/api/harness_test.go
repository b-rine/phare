package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/b-rine/phare/internal/api"
	"github.com/b-rine/phare/internal/store"
)

const testAPIKey = "test-key"

type harness struct {
	t            *testing.T
	server       *httptest.Server
	store        *store.Store
	maxBody      int
	defaultLimit int
}

// newHarness starts a real HTTP server against the real Postgres. There is no
// in-memory substitute worth having here: the ledger's guarantee is a Postgres
// unique-index guarantee, and a fake would only prove the fake.
func newHarness(t *testing.T) *harness {
	t.Helper()
	dsn := os.Getenv("PHARE_TEST_DATABASE_URL")
	if dsn == "" {
		dsn = "postgres://phare:phare@localhost:5438/phare"
	}

	ctx := context.Background()
	st, err := store.Open(ctx, dsn, 32)
	if err != nil {
		t.Skipf("no test database at %s (%v); run: docker compose up -d --wait db", dsn, err)
	}
	if err := st.ApplySchema(ctx); err != nil {
		t.Fatalf("apply schema: %v", err)
	}

	srv := httptest.NewServer((&api.Server{
		Store:  st,
		APIKey: testAPIKey,
		Log:    slog.New(slog.NewTextHandler(io.Discard, nil)),
	}).Handler())

	h := &harness{t: t, server: srv, store: st,
		maxBody: api.DefaultMaxBodyBytes, defaultLimit: api.DefaultReadLimit}
	t.Cleanup(func() {
		srv.Close()
		st.Close()
	})
	return h
}

func (h *harness) do(method, path string, body any, withKey bool) (int, []byte) {
	h.t.Helper()
	var reader io.Reader
	switch b := body.(type) {
	case nil:
	case string:
		reader = bytes.NewBufferString(b)
	default:
		raw, err := json.Marshal(b)
		if err != nil {
			h.t.Fatalf("marshal body: %v", err)
		}
		reader = bytes.NewReader(raw)
	}

	req, err := http.NewRequest(method, h.server.URL+path, reader)
	if err != nil {
		h.t.Fatalf("build request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if withKey {
		req.Header.Set("X-API-Key", testAPIKey)
	}

	resp, err := h.server.Client().Do(req)
	if err != nil {
		h.t.Fatalf("request %s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, raw
}

func (h *harness) req(method, path string, body any) (int, []byte) {
	h.t.Helper()
	return h.do(method, path, body, true)
}

func (h *harness) createRun() int32 {
	h.t.Helper()
	status, raw := h.req("POST", "/runs", map[string]any{
		"platform": "test-platform", "source_type": "sim",
	})
	if status != http.StatusCreated {
		h.t.Fatalf("create run: %d %s", status, raw)
	}
	var out struct {
		ID int32 `json:"id"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		h.t.Fatalf("decode run: %v", err)
	}
	return out.ID
}

func (h *harness) count(table string, runID int32) int {
	h.t.Helper()
	var n int
	err := h.store.Pool.QueryRow(context.Background(),
		"SELECT count(*) FROM "+table+" WHERE run_id = $1", runID).Scan(&n)
	if err != nil {
		h.t.Fatalf("count %s: %v", table, err)
	}
	return n
}

func (h *harness) ledgerCount(runID int32, stream string) int {
	h.t.Helper()
	var n int
	err := h.store.Pool.QueryRow(context.Background(),
		"SELECT count(*) FROM ingest_batches WHERE run_id = $1 AND stream = $2",
		runID, stream).Scan(&n)
	if err != nil {
		h.t.Fatalf("count ledger: %v", err)
	}
	return n
}

func poseRecords(n int) []map[string]any {
	records := make([]map[string]any, n)
	for i := range records {
		records[i] = map[string]any{
			"seq": i, "t": float64(i) * 0.05,
			"x": 1.0, "y": 2.0, "z": 3.0, "qw": 1.0, "qx": 0.0, "qy": 0.0, "qz": 0.0,
		}
	}
	return records
}

func status(raw []byte) string {
	var out struct {
		Status string `json:"status"`
	}
	json.Unmarshal(raw, &out)
	return out.Status
}

// maxBody and defaultLimit mirror the server's own constants so a test asserts
// against the shipped policy rather than a copy of it that can drift.
var _ = api.DefaultReadLimit

func (h *harness) readIDs(runID int32, stream, query string) []int64 {
	h.t.Helper()
	code, raw := h.req("GET", fmt.Sprintf("/runs/%d/%s%s", runID, stream, query), nil)
	if code != http.StatusOK {
		h.t.Fatalf("read %s: %d %s", stream, code, raw)
	}
	var rows []struct {
		ID int64 `json:"id"`
	}
	if err := json.Unmarshal(raw, &rows); err != nil {
		h.t.Fatalf("decode read-back: %v (%s)", err, raw)
	}
	out := make([]int64, len(rows))
	for i, r := range rows {
		out[i] = r.ID
	}
	return out
}
