package api_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
)

// These cover the defects the gap audit found (docs/GAP_AUDIT.md). Each one
// failed before its fix and passes after.

// F1. validate.JSONObject validated a decoded copy but stored the caller's raw
// bytes. Anywhere the two disagree, Postgres rejects the write mid-transaction
// and the request is a 500 rather than a 422 or a clean insert.
func TestJSONObjectColumnsAreNormalisedNotEchoed(t *testing.T) {
	h := newHarness(t)
	runID := h.createRun()

	cases := []struct {
		name string
		body string
		path string
		want int
	}{
		{
			name: "lone surrogate escape jsonb cannot store",
			path: fmt.Sprintf("/runs/%d/poses", runID),
			body: `{"batch_id":"` + uuid.NewString() + `","records":[{"seq":0,"t":0,"x":0,"y":0,"z":0,` +
				`"qw":1,"qx":0,"qy":0,"qz":0,"cov_json":{"a":"\ud800"}}]}`,
			want: http.StatusUnprocessableEntity,
		},
		{
			name: "lone surrogate escape in config_json",
			path: "/runs",
			body: `{"platform":"p","source_type":"sim","config_json":{"a":"\ud800"}}`,
			want: http.StatusUnprocessableEntity,
		},
		{
			name: "well-formed bbox_json still stores",
			path: fmt.Sprintf("/runs/%d/ttc", runID),
			body: `{"batch_id":"` + uuid.NewString() + `","records":[{"seq":0,"t":0,` +
				`"object_id":"o","ttc_seconds":1,"bbox_json":{"x":1,"y":2}}]}`,
			want: http.StatusAccepted,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			code, raw := h.req("POST", tc.path, tc.body)
			if code != tc.want {
				t.Errorf("got %d %s, want %d", code, raw, tc.want)
			}
		})
	}
}

// A duplicate key is not rejected — every JSON parser, and jsonb itself, keeps
// the last value. What must not happen is the *losing* value reaching storage,
// which is exactly what echoing the caller's raw bytes did.
func TestDuplicateJSONKeysStoreOnlyTheSurvivingValue(t *testing.T) {
	h := newHarness(t)

	code, raw := h.req("POST", "/runs",
		`{"platform":"p","source_type":"sim","config_json":{"a":"\u0000","a":"ok"}}`)
	if code != http.StatusCreated {
		t.Fatalf("got %d %s, want 201", code, raw)
	}
	if !bytes.Contains(raw, []byte(`"config_json":{"a":"ok"}`)) {
		t.Errorf("stored config_json is %s, want only the surviving value", raw)
	}

	runID := h.createRun()
	code, raw = h.req("POST", fmt.Sprintf("/runs/%d/poses", runID),
		`{"batch_id":"`+uuid.NewString()+`","records":[{"seq":0,"t":0,"x":0,"y":0,"z":0,`+
			`"qw":1,"qx":0,"qy":0,"qz":0,"cov_json":{"a":1e999,"a":1}}]}`)
	if code != http.StatusAccepted {
		t.Fatalf("got %d %s, want 202", code, raw)
	}
	code, raw = h.req("GET", fmt.Sprintf("/runs/%d/poses", runID), nil)
	if code != http.StatusOK {
		t.Fatalf("read back: %d %s", code, raw)
	}
	if bytes.Contains(raw, []byte("1e999")) || bytes.Contains(raw, []byte("e+999")) {
		t.Errorf("the non-finite losing value reached storage: %s", raw)
	}
	if !bytes.Contains(raw, []byte(`"cov_json":{"a":1}`)) {
		t.Errorf("stored cov_json is %s, want {\"a\":1}", raw)
	}
}

// A raw invalid UTF-8 byte in a string reaches a jsonb column verbatim (a 500)
// and a text column silently rewritten to U+FFFD (a stored value the client
// never sent). Both are refused at the boundary now.
func TestInvalidUTF8BodyIsRejected(t *testing.T) {
	h := newHarness(t)
	runID := h.createRun()
	hex := strings.Repeat("ab", 32)

	cases := []struct {
		name, path string
		body       []byte
	}{
		{"platform", "/runs", []byte("{\"platform\":\"\xff\xfe\",\"source_type\":\"sim\"}")},
		{"git_commit", "/runs", []byte("{\"platform\":\"p\",\"source_type\":\"sim\",\"git_commit\":\"\xff\"}")},
		{"config_json", "/runs", []byte("{\"platform\":\"p\",\"source_type\":\"sim\",\"config_json\":{\"a\":\"\xff\"}}")},
		{"cov_json", fmt.Sprintf("/runs/%d/poses", runID), []byte(`{"batch_id":"` + uuid.NewString() +
			"\",\"records\":[{\"seq\":0,\"t\":0,\"x\":0,\"y\":0,\"z\":0,\"qw\":1,\"qx\":0,\"qy\":0,\"qz\":0,\"cov_json\":{\"a\":\"\xff\"}}]}")},
		{"object_id", fmt.Sprintf("/runs/%d/ttc", runID), []byte(`{"batch_id":"` + uuid.NewString() +
			"\",\"records\":[{\"seq\":0,\"t\":0,\"object_id\":\"\xff\",\"ttc_seconds\":1}]}")},
		{"frame_path", fmt.Sprintf("/runs/%d/frames", runID), []byte(`{"batch_id":"` + uuid.NewString() +
			"\",\"records\":[{\"seq\":0,\"t\":0,\"frame_path\":\"\xff\",\"blob_ref\":\"sha256:" + hex + "\",\"width\":1,\"height\":1}]}")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			code, raw := h.req("POST", tc.path, string(tc.body))
			if code != http.StatusUnprocessableEntity {
				t.Errorf("got %d %s, want 422", code, raw)
			}
		})
	}
}

// F2. `runs.id` is an `integer`, so any id outside int32 names no run. The
// reference implementation answers 404 for every one of these, whatever the
// width, because a Python int has no width. Phare's int64 parse boundary must
// not become an observable contract edge.
func TestRunIDOutsideInt32IsAlways404(t *testing.T) {
	h := newHarness(t)
	for _, id := range []string{
		"2147483648", "-2147483649",
		"9223372036854775807", "9223372036854775808", "-9223372036854775809",
		"99999999999999999999999999", "18446744073709551616",
	} {
		t.Run(id, func(t *testing.T) {
			for _, probe := range []struct{ method, path string }{
				{"GET", "/runs/" + id + "/poses"},
				{"PATCH", "/runs/" + id},
				{"POST", "/runs/" + id + "/poses"},
			} {
				body := `{"batch_id":"` + uuid.NewString() + `","records":[{"seq":0,"t":0,"x":0,"y":0,"z":0,"qw":1,"qx":0,"qy":0,"qz":0}]}`
				if probe.method == "PATCH" {
					body = `{"mark_ended":false}`
				}
				code, raw := h.req(probe.method, probe.path, body)
				if code != http.StatusNotFound {
					t.Errorf("%s %s: got %d %s, want 404", probe.method, probe.path, code, raw)
				}
			}
		})
	}
	// A path parameter that is not an integer at all is still a malformed
	// request, not an absent row.
	for _, id := range []string{"abc", "1.5", "0x10", "1e3", ""} {
		code, _ := h.req("GET", "/runs/"+id+"/poses", nil)
		if code == http.StatusNotFound && id != "" {
			t.Errorf("run_id %q should be a 422, got 404", id)
		}
	}
}

// F3. The middleware that turns net/http's text/plain 404 and 405 bodies into
// JSON was intercepting every 404 and 405, including the ones handlers write
// themselves — so the documented "run not found" body was unreachable.
func TestHandlerWritten404KeepsItsOwnBody(t *testing.T) {
	h := newHarness(t)
	const missing = 2147483000

	for _, probe := range []struct{ method, path, body string }{
		{"GET", fmt.Sprintf("/runs/%d/poses", missing), ""},
		{"PATCH", fmt.Sprintf("/runs/%d", missing), `{"mark_ended":true}`},
		{"POST", fmt.Sprintf("/runs/%d/poses", missing),
			`{"batch_id":"` + uuid.NewString() + `","records":[{"seq":0,"t":0,"x":0,"y":0,"z":0,"qw":1,"qx":0,"qy":0,"qz":0}]}`},
	} {
		code, raw := h.req(probe.method, probe.path, probe.body)
		if code != http.StatusNotFound {
			t.Fatalf("%s %s: got %d", probe.method, probe.path, code)
		}
		if !bytes.Contains(raw, []byte("run not found")) {
			t.Errorf("%s %s: body %s, want the handler's own \"run not found\"", probe.method, probe.path, raw)
		}
	}

	// net/http's own text/plain bodies are still replaced with JSON.
	code, raw := h.req("GET", "/nope", "")
	if code != http.StatusNotFound || !bytes.Contains(raw, []byte(`"detail"`)) {
		t.Errorf("unknown path: %d %s, want a JSON 404", code, raw)
	}
	code, raw = h.req("DELETE", "/runs", "")
	if code != http.StatusMethodNotAllowed || !bytes.Contains(raw, []byte(`"detail"`)) {
		t.Errorf("wrong method: %d %s, want a JSON 405", code, raw)
	}
}

// F5. "Body is not a JSON object" is a 422 everywhere, and PATCH is the one
// route where a JSON null used to slip through as an empty, successful patch.
func TestNonObjectBodyIsAlways422(t *testing.T) {
	h := newHarness(t)
	runID := h.createRun()

	for _, probe := range []struct{ method, path string }{
		{"POST", "/runs"},
		{"PATCH", fmt.Sprintf("/runs/%d", runID)},
		{"POST", fmt.Sprintf("/runs/%d/poses", runID)},
	} {
		for _, body := range []string{"null", "[]", `"x"`, "42", "true", ""} {
			code, raw := h.req(probe.method, probe.path, body)
			if code != http.StatusUnprocessableEntity {
				t.Errorf("%s %s with body %q: got %d %s, want 422", probe.method, probe.path, body, code, raw)
			}
		}
	}
}

// The reference implementation hands a body with a non-JSON media type to
// Pydantic as raw bytes, which is a 422. Phare parsed it regardless.
func TestNonJSONContentTypeIsRejected(t *testing.T) {
	h := newHarness(t)
	runID := h.createRun()
	batch := `{"batch_id":"` + uuid.NewString() + `","records":[{"seq":0,"t":0,"x":0,"y":0,"z":0,"qw":1,"qx":0,"qy":0,"qz":0}]}`

	for _, ct := range []string{"text/plain", "application/x-www-form-urlencoded", "application/octet-stream", "text/json"} {
		code, raw := h.doCT("POST", fmt.Sprintf("/runs/%d/poses", runID), batch, ct)
		if code != http.StatusUnprocessableEntity {
			t.Errorf("content-type %q: got %d %s, want 422", ct, code, raw)
		}
	}
	// A JSON media type, with or without parameters or a suffix, is fine — and
	// so is no Content-Type at all, which is what the reference does.
	for _, ct := range []string{"application/json", "application/json; charset=utf-8", "application/merge-patch+json", ""} {
		body := `{"batch_id":"` + uuid.NewString() + `","records":[{"seq":0,"t":0,"x":0,"y":0,"z":0,"qw":1,"qx":0,"qy":0,"qz":0}]}`
		code, raw := h.doCT("POST", fmt.Sprintf("/runs/%d/poses", runID), body, ct)
		if code != http.StatusAccepted {
			t.Errorf("content-type %q: got %d %s, want 202", ct, code, raw)
		}
	}
}

// F6. An oversized body used to be truncated silently by io.LimitReader and
// then reported as malformed JSON. It is a 413 now, and the limit is stated.
func TestOversizedBodyIs413(t *testing.T) {
	h := newHarness(t)
	runID := h.createRun()

	var buf bytes.Buffer
	buf.WriteString(`{"batch_id":"` + uuid.NewString() + `","records":[`)
	for i := 0; buf.Len() < h.maxBody+4096; i++ {
		if i > 0 {
			buf.WriteByte(',')
		}
		fmt.Fprintf(&buf, `{"seq":%d,"t":%d,"x":0,"y":0,"z":0,"qw":1,"qx":0,"qy":0,"qz":0}`, i, i)
	}
	buf.WriteString(`]}`)

	code, raw := h.req("POST", fmt.Sprintf("/runs/%d/poses", runID), buf.String())
	if code != http.StatusRequestEntityTooLarge {
		t.Errorf("got %d %s, want 413", code, raw)
	}
	if got := h.ledgerCount(runID, "poses"); got != 0 {
		t.Errorf("an oversized body left %d ledger rows", got)
	}
}

// P1. Read-back ordered by `t` alone returns an arbitrary subset when `t` ties
// and a limit is applied, so two identical requests can disagree. The order has
// to be total.
func TestReadBackOrderIsDeterministicUnderTiedT(t *testing.T) {
	h := newHarness(t)
	runID := h.createRun()

	// 200 records that all share t = 0, delivered in several batches so the
	// physical row order is not the insertion order of any one of them.
	for b := 0; b < 5; b++ {
		records := make([]map[string]any, 40)
		for i := range records {
			records[i] = map[string]any{"seq": b*40 + i, "t": 0.0,
				"x": float64(b*40 + i), "y": 0.0, "z": 0.0, "qw": 1.0, "qx": 0.0, "qy": 0.0, "qz": 0.0}
		}
		if code, raw := h.req("POST", fmt.Sprintf("/runs/%d/poses", runID),
			map[string]any{"batch_id": uuid.NewString(), "records": records}); code != http.StatusAccepted {
			t.Fatalf("seed batch: %d %s", code, raw)
		}
	}

	first := h.readIDs(runID, "poses", "?limit=25")
	if len(first) != 25 {
		t.Fatalf("expected 25 rows, got %d", len(first))
	}
	for i := 0; i < 12; i++ {
		again := h.readIDs(runID, "poses", "?limit=25")
		if len(again) != len(first) {
			t.Fatalf("row count changed between identical requests: %d then %d", len(first), len(again))
		}
		for j := range first {
			if first[j] != again[j] {
				t.Fatalf("limit=25 returned a different subset on repeat %d at position %d: %v vs %v",
					i, j, first[j], again[j])
			}
		}
	}
	// And the total order must be non-decreasing in the tiebreaker.
	all := h.readIDs(runID, "poses", "")
	for i := 1; i < len(all); i++ {
		if all[i] <= all[i-1] {
			t.Fatalf("read-back is not totally ordered at %d: %v then %v", i, all[i-1], all[i])
		}
	}
}

// P1. A read-back with no `limit` used to materialise every row of the run in
// memory twice — once as maps, once as the marshalled response.
func TestReadBackAppliesADefaultLimit(t *testing.T) {
	h := newHarness(t)
	runID := h.createRun()

	total := h.defaultLimit + 500
	records := make([]map[string]any, total)
	for i := range records {
		records[i] = map[string]any{"seq": i, "t": float64(i) * 0.001,
			"x": 0.0, "y": 0.0, "z": 0.0, "qw": 1.0, "qx": 0.0, "qy": 0.0, "qz": 0.0}
	}
	if code, raw := h.req("POST", fmt.Sprintf("/runs/%d/poses", runID),
		map[string]any{"batch_id": uuid.NewString(), "records": records}); code != http.StatusAccepted {
		t.Fatalf("seed: %d %s", code, raw)
	}

	if got := len(h.readIDs(runID, "poses", "")); got != h.defaultLimit {
		t.Errorf("no-limit read-back returned %d rows, want the default cap of %d", got, h.defaultLimit)
	}
	if got := len(h.readIDs(runID, "poses", "?limit=1000")); got != 1000 {
		t.Errorf("explicit limit=1000 returned %d rows", got)
	}
}

// P2. The post-claim half of the transaction has to roll the claim back too, or
// a client that retries after a server-side failure is told "duplicate" and
// silently loses the batch. A trigger that raises makes the failure happen
// exactly where the tests cannot otherwise reach: after the ledger INSERT.
func TestFailureAfterTheClaimRollsTheClaimBack(t *testing.T) {
	h := newHarness(t)
	runID := h.createRun()
	batchID := uuid.NewString()
	ctx := context.Background()

	_, err := h.store.Pool.Exec(ctx, `
		CREATE OR REPLACE FUNCTION phare_test_boom() RETURNS trigger AS $$
		BEGIN
			IF NEW.run_id = `+fmt.Sprint(runID)+` THEN RAISE EXCEPTION 'injected failure'; END IF;
			RETURN NEW;
		END $$ LANGUAGE plpgsql`)
	if err != nil {
		t.Fatalf("create trigger fn: %v", err)
	}
	if _, err := h.store.Pool.Exec(ctx,
		`CREATE TRIGGER phare_test_boom BEFORE INSERT ON poses FOR EACH ROW EXECUTE FUNCTION phare_test_boom()`); err != nil {
		t.Fatalf("create trigger: %v", err)
	}
	dropped := false
	drop := func() {
		if dropped {
			return
		}
		dropped = true
		h.store.Pool.Exec(ctx, `DROP TRIGGER IF EXISTS phare_test_boom ON poses`)
		h.store.Pool.Exec(ctx, `DROP FUNCTION IF EXISTS phare_test_boom()`)
	}
	t.Cleanup(drop)

	body := map[string]any{"batch_id": batchID, "records": poseRecords(4)}
	code, _ := h.req("POST", fmt.Sprintf("/runs/%d/poses", runID), body)
	if code != http.StatusInternalServerError {
		t.Fatalf("expected the injected failure to surface as 500, got %d", code)
	}
	if got := h.ledgerCount(runID, "poses"); got != 0 {
		t.Fatalf("a failed insert left %d ledger claim(s) behind", got)
	}
	if got := h.count("poses", runID); got != 0 {
		t.Fatalf("a failed insert left %d record(s) behind", got)
	}

	drop()
	_, raw := h.req("POST", fmt.Sprintf("/runs/%d/poses", runID), body)
	if status(raw) != "accepted" {
		t.Errorf("retry after a server-side failure should be accepted, got %s", raw)
	}
	if got := h.count("poses", runID); got != 4 {
		t.Errorf("retry stored %d rows, want 4", got)
	}
}

// P1. ApplySchema runs on every boot. Several processes starting against one
// fresh database must not deadlock or race each other's DDL.
func TestConcurrentSchemaBootstrapIsSafe(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()

	const boots = 16
	errs := make([]error, boots)
	var start sync.WaitGroup
	var done sync.WaitGroup
	start.Add(1)
	for i := 0; i < boots; i++ {
		done.Add(1)
		go func(i int) {
			defer done.Done()
			start.Wait()
			errs[i] = h.store.ApplySchema(ctx)
		}(i)
	}
	start.Done()
	done.Wait()

	for i, err := range errs {
		if err != nil {
			t.Errorf("concurrent boot %d: %v", i, err)
		}
	}
}

// --- harness helpers used only here -----------------------------------------

func (h *harness) doCT(method, path, body, contentType string) (int, []byte) {
	h.t.Helper()
	req, err := http.NewRequest(method, h.server.URL+path, strings.NewReader(body))
	if err != nil {
		h.t.Fatalf("build request: %v", err)
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	req.Header.Set("X-API-Key", testAPIKey)
	resp, err := h.server.Client().Do(req)
	if err != nil {
		h.t.Fatalf("request: %v", err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, raw
}
