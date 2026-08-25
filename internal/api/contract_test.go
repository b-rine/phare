package api_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/google/uuid"
)

// nulJSON is a NUL as it actually arrives: JSON can encode one even though
// Postgres text and jsonb cannot store it.
const nulJSON = `"a\u0000b"`

func batch(records string) string {
	return fmt.Sprintf(`{"batch_id":%q,"records":[%s]}`, uuid.NewString(), records)
}

func TestHealthNeedsNoAPIKey(t *testing.T) {
	h := newHarness(t)
	code, raw := h.do("GET", "/health", nil, false)
	if code != http.StatusOK || !strings.Contains(string(raw), `"ok"`) {
		t.Fatalf("health: %d %s", code, raw)
	}
}

func TestEveryOtherRouteRequiresTheAPIKey(t *testing.T) {
	h := newHarness(t)
	runID := h.createRun()
	for _, tc := range []struct{ method, path string }{
		{"POST", "/runs"},
		{"PATCH", fmt.Sprintf("/runs/%d", runID)},
		{"POST", fmt.Sprintf("/runs/%d/poses", runID)},
		{"POST", fmt.Sprintf("/runs/%d/imu", runID)},
		{"POST", fmt.Sprintf("/runs/%d/frames", runID)},
		{"POST", fmt.Sprintf("/runs/%d/ttc", runID)},
		{"POST", fmt.Sprintf("/runs/%d/fpga_metrics", runID)},
		{"GET", fmt.Sprintf("/runs/%d/poses", runID)},
	} {
		if code, _ := h.do(tc.method, tc.path, "{}", false); code != http.StatusUnauthorized {
			t.Errorf("%s %s without a key: got %d, want 401", tc.method, tc.path, code)
		}
	}
}

// Routing happens before authentication, so an unknown path and a wrong method
// answer for themselves rather than hiding behind a 401.
func TestRoutingPrecedesAuthentication(t *testing.T) {
	h := newHarness(t)
	runID := h.createRun()
	if code, _ := h.do("GET", "/no-such-route", nil, false); code != http.StatusNotFound {
		t.Errorf("unknown path without a key: got %d, want 404", code)
	}
	if code, _ := h.do("DELETE", fmt.Sprintf("/runs/%d/poses", runID), nil, false); code != http.StatusMethodNotAllowed {
		t.Errorf("wrong method without a key: got %d, want 405", code)
	}
}

func TestCreateRunReturnsTheWholeRecord(t *testing.T) {
	h := newHarness(t)
	code, raw := h.req("POST", "/runs", map[string]any{
		"platform": "jetson-orin", "source_type": "sim",
		"config_json": map[string]any{"scenario": "loop"}, "git_commit": "abc123",
	})
	if code != http.StatusCreated {
		t.Fatalf("create: %d %s", code, raw)
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("decode: %v", err)
	}
	// `id` is the key Mirage's client reads; every field is present, nulls included.
	for _, field := range []string{"id", "started_at", "ended_at", "platform", "source_type",
		"config_json", "git_commit", "ground_truth_end_pose_json"} {
		if _, ok := out[field]; !ok {
			t.Errorf("missing field %q in %s", field, raw)
		}
	}
	if out["ended_at"] != nil {
		t.Errorf("a new run must not be ended: %s", raw)
	}
}

// Mirage's client always sends these two as explicit nulls.
func TestCreateRunAcceptsExplicitNullOptionals(t *testing.T) {
	h := newHarness(t)
	code, raw := h.req("POST", "/runs",
		`{"platform":"jetson-orin","source_type":"sim","config_json":null,"git_commit":null}`)
	if code != http.StatusCreated {
		t.Fatalf("explicit nulls rejected: %d %s", code, raw)
	}
}

func TestPatchRunSemantics(t *testing.T) {
	h := newHarness(t)
	runID := h.createRun()
	path := fmt.Sprintf("/runs/%d", runID)

	get := func(raw []byte) map[string]any {
		var out map[string]any
		json.Unmarshal(raw, &out)
		return out
	}

	// mark_ended: false leaves ended_at alone.
	_, raw := h.req("PATCH", path, `{"mark_ended":false}`)
	if get(raw)["ended_at"] != nil {
		t.Errorf("mark_ended:false ended the run: %s", raw)
	}

	// A supplied pose is stored; extra keys alongside x/y/z are dropped, not rejected.
	code, raw := h.req("PATCH", path, `{"ground_truth_end_pose_json":{"x":1,"y":2,"z":3,"extra":9}}`)
	if code != http.StatusOK {
		t.Fatalf("set ground truth: %d %s", code, raw)
	}
	pose, _ := get(raw)["ground_truth_end_pose_json"].(map[string]any)
	if pose["x"] != 1.0 || pose["y"] != 2.0 || pose["z"] != 3.0 {
		t.Errorf("ground truth not stored: %s", raw)
	}
	if _, present := pose["extra"]; present {
		t.Errorf("extra key should have been dropped: %s", raw)
	}

	// Omitting the field leaves the column untouched.
	_, raw = h.req("PATCH", path, `{"mark_ended":true}`)
	if get(raw)["ground_truth_end_pose_json"] == nil {
		t.Errorf("omitting ground truth cleared it: %s", raw)
	}
	if get(raw)["ended_at"] == nil {
		t.Errorf("mark_ended:true did not set ended_at: %s", raw)
	}

	// An explicit null clears it.
	_, raw = h.req("PATCH", path, `{"ground_truth_end_pose_json":null}`)
	if get(raw)["ground_truth_end_pose_json"] != nil {
		t.Errorf("explicit null did not clear ground truth: %s", raw)
	}
}

func TestValidationMatrix(t *testing.T) {
	h := newHarness(t)
	runID := h.createRun()
	poses := fmt.Sprintf("/runs/%d/poses", runID)
	pose := `{"seq":0,"t":0,"x":0,"y":0,"z":0,"qw":1,"qx":0,"qy":0,"qz":0`

	cases := []struct {
		name         string
		method, path string
		body         string
		want         int
	}{
		// Non-finite floats, in every shape they arrive in.
		{"bare NaN", "POST", poses, batch(`{"seq":0,"t":NaN,"x":0,"y":0,"z":0,"qw":1,"qx":0,"qy":0,"qz":0}`), 422},
		{"bare Infinity", "POST", poses, batch(`{"seq":0,"t":Infinity,"x":0,"y":0,"z":0,"qw":1,"qx":0,"qy":0,"qz":0}`), 422},
		{"bare -Infinity", "POST", poses, batch(`{"seq":0,"t":-Infinity,"x":0,"y":0,"z":0,"qw":1,"qx":0,"qy":0,"qz":0}`), 422},
		{"1e999 t", "POST", poses, batch(`{"seq":0,"t":1e999,"x":0,"y":0,"z":0,"qw":1,"qx":0,"qy":0,"qz":0}`), 422},
		{"1e999 measurement", "POST", poses, batch(pose + `,"x":1e999}`), 422},
		{"1e999 inside cov_json", "POST", poses, batch(pose + `,"cov_json":{"k":1e999}}`), 422},

		// NUL, in text fields and nested inside JSON columns.
		{"NUL in cov_json value", "POST", poses, batch(pose + `,"cov_json":{"k":` + nulJSON + `}}`), 422},
		{"NUL in cov_json key", "POST", poses, batch(pose + `,"cov_json":{` + nulJSON + `:1}}`), 422},
		{"NUL nested in cov_json", "POST", poses, batch(pose + `,"cov_json":{"n":[{"k":` + nulJSON + `}]}}`), 422},
		{"NUL in platform", "POST", "/runs", `{"platform":` + nulJSON + `,"source_type":"sim"}`, 422},
		{"NUL in git_commit", "POST", "/runs", `{"platform":"p","source_type":"sim","git_commit":` + nulJSON + `}`, 422},
		{"NUL in config_json", "POST", "/runs", `{"platform":"p","source_type":"sim","config_json":{"k":` + nulJSON + `}}`, 422},

		// Integers bounded to their columns.
		{"seq at int32 max is legal", "POST", poses, batch(`{"seq":2147483647,"t":0,"x":0,"y":0,"z":0,"qw":1,"qx":0,"qy":0,"qz":0}`), 202},
		{"seq above int32", "POST", poses, batch(`{"seq":2147483648,"t":0,"x":0,"y":0,"z":0,"qw":1,"qx":0,"qy":0,"qz":0}`), 422},
		{"seq below int32", "POST", poses, batch(`{"seq":-2147483649,"t":0,"x":0,"y":0,"z":0,"qw":1,"qx":0,"qy":0,"qz":0}`), 422},
		{"fractional seq", "POST", poses, batch(`{"seq":1.5,"t":0,"x":0,"y":0,"z":0,"qw":1,"qx":0,"qy":0,"qz":0}`), 422},

		// Batch envelope.
		{"empty records", "POST", poses, `{"batch_id":"` + uuid.NewString() + `","records":[]}`, 422},
		{"missing records", "POST", poses, `{"batch_id":"` + uuid.NewString() + `"}`, 422},
		{"null records", "POST", poses, `{"batch_id":"` + uuid.NewString() + `","records":null}`, 422},
		{"missing batch_id", "POST", poses, `{"records":[` + pose + `}]}`, 422},
		{"non-uuid batch_id", "POST", poses, `{"batch_id":"not-a-uuid","records":[` + pose + `}]}`, 422},
		{"malformed JSON", "POST", poses, `{"batch_id":`, 422},
		{"body is an array", "POST", poses, `[1,2]`, 422},
		{"trailing content", "POST", "/runs", `{"platform":"p","source_type":"sim"} junk`, 422},

		// Required vs nullable.
		{"null seq", "POST", poses, batch(`{"seq":null,"t":0,"x":0,"y":0,"z":0,"qw":1,"qx":0,"qy":0,"qz":0}`), 422},
		{"missing measurement", "POST", poses, batch(`{"seq":0,"t":0,"x":0,"y":0,"z":0}`), 422},
		{"missing platform", "POST", "/runs", `{"source_type":"sim"}`, 422},
		{"null platform", "POST", "/runs", `{"platform":null,"source_type":"sim"}`, 422},
		{"bad source_type", "POST", "/runs", `{"platform":"p","source_type":"other"}`, 422},
		{"config_json is an array", "POST", "/runs", `{"platform":"p","source_type":"sim","config_json":[1]}`, 422},

		// Frames.
		{"bad blob_ref", "POST", fmt.Sprintf("/runs/%d/frames", runID),
			batch(`{"seq":0,"t":0,"blob_ref":"sha256:zz","width":1,"height":1}`), 422},
		{"uppercase blob_ref hex", "POST", fmt.Sprintf("/runs/%d/frames", runID),
			batch(`{"seq":0,"t":0,"blob_ref":"sha256:` + strings.Repeat("A", 64) + `","width":1,"height":1}`), 422},
		{"valid blob_ref", "POST", fmt.Sprintf("/runs/%d/frames", runID),
			batch(`{"seq":0,"t":0,"blob_ref":"sha256:` + strings.Repeat("a", 64) + `","width":1,"height":1}`), 202},
		{"width above int32", "POST", fmt.Sprintf("/runs/%d/frames", runID),
			batch(`{"seq":0,"t":0,"blob_ref":"sha256:` + strings.Repeat("b", 64) + `","width":2147483648,"height":1}`), 422},

		// Negative and out-of-order t are legal.
		{"negative t", "POST", poses, batch(`{"seq":0,"t":-12.5,"x":0,"y":0,"z":0,"qw":1,"qx":0,"qy":0,"qz":0}`), 202},

		// Unknown and unnameable runs.
		{"unknown run ingest", "POST", "/runs/2147483000/poses", batch(pose + `}`), 404},
		{"unknown run read", "GET", "/runs/2147483000/poses", nil2(), 404},
		{"unknown run patch", "PATCH", "/runs/2147483000", `{"mark_ended":true}`, 404},
		{"run id above int32 ingest", "POST", "/runs/2147483648/poses", batch(pose + `}`), 404},
		{"run id above int32 read", "GET", "/runs/2147483648/poses", nil2(), 404},
		{"run id above int32 patch", "PATCH", "/runs/2147483648", `{"mark_ended":true}`, 404},
		{"non-numeric run id", "GET", "/runs/abc/poses", nil2(), 422},

		// PATCH body.
		{"mark_ended null", "PATCH", fmt.Sprintf("/runs/%d", runID), `{"mark_ended":null}`, 422},
		{"mark_ended not a bool", "PATCH", fmt.Sprintf("/runs/%d", runID), `{"mark_ended":"yes"}`, 422},
		{"ground truth missing z", "PATCH", fmt.Sprintf("/runs/%d", runID),
			`{"ground_truth_end_pose_json":{"x":1,"y":2}}`, 422},
		{"ground truth non-finite", "PATCH", fmt.Sprintf("/runs/%d", runID),
			`{"ground_truth_end_pose_json":{"x":1e999,"y":2,"z":3}}`, 422},

		// Read-back query params.
		{"limit 0", "GET", poses + "?limit=0", nil2(), 422},
		{"limit above cap", "GET", poses + "?limit=50001", nil2(), 422},
		{"limit at cap", "GET", poses + "?limit=50000", nil2(), 200},
		{"non-finite t_start", "GET", poses + "?t_start=inf", nil2(), 422},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			code, raw := h.req(tc.method, tc.path, tc.body)
			if code != tc.want {
				t.Errorf("got %d, want %d: %s", code, tc.want, raw)
			}
		})
	}
}

// nil2 keeps the table's body column typed as string while meaning "no body".
func nil2() string { return "" }

func TestReadBackShapeAndOrdering(t *testing.T) {
	h := newHarness(t)
	runID := h.createRun()

	// Deliberately out of chronological order on the wire.
	records := `{"seq":0,"t":2.0,"x":2,"y":0,"z":0,"qw":1,"qx":0,"qy":0,"qz":0},` +
		`{"seq":1,"t":-1.0,"x":-1,"y":0,"z":0,"qw":1,"qx":0,"qy":0,"qz":0},` +
		`{"seq":2,"t":1.0,"x":1,"y":0,"z":0,"qw":1,"qx":0,"qy":0,"qz":0,"cov_json":{"k":[1,2]}}`
	if code, raw := h.req("POST", fmt.Sprintf("/runs/%d/poses", runID), batch(records)); code != 202 {
		t.Fatalf("ingest: %d %s", code, raw)
	}

	code, raw := h.req("GET", fmt.Sprintf("/runs/%d/poses", runID), nil2())
	if code != http.StatusOK {
		t.Fatalf("read back: %d %s", code, raw)
	}
	var rows []map[string]any
	if err := json.Unmarshal(raw, &rows); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(rows) != 3 {
		t.Fatalf("got %d rows, want 3: %s", len(rows), raw)
	}
	for i, want := range []float64{-1.0, 1.0, 2.0} {
		if rows[i]["t"] != want {
			t.Errorf("row %d: t = %v, want %v (rows must be ordered by t)", i, rows[i]["t"], want)
		}
	}
	// The read-back exposes what the reference implementation exposes, no more.
	for _, absent := range []string{"seq", "batch_id", "received_at"} {
		if _, present := rows[0][absent]; present {
			t.Errorf("read-back should not expose %q", absent)
		}
	}
	if _, present := rows[0]["cov_json"]; !present {
		t.Errorf("read-back should expose cov_json: %s", raw)
	}

	code, raw = h.req("GET", fmt.Sprintf("/runs/%d/poses?t_start=0&t_end=1.5", runID), nil2())
	if code != http.StatusOK {
		t.Fatalf("range read: %d %s", code, raw)
	}
	json.Unmarshal(raw, &rows)
	if len(rows) != 1 || rows[0]["t"] != 1.0 {
		t.Errorf("range filter wrong: %s", raw)
	}
}

func TestEveryStreamAcceptsItsRecords(t *testing.T) {
	h := newHarness(t)
	runID := h.createRun()
	for _, tc := range []struct{ stream, record string }{
		{"poses", `{"seq":0,"t":0,"x":0,"y":0,"z":0,"qw":1,"qx":0,"qy":0,"qz":0}`},
		{"imu", `{"seq":0,"t":0,"ax":0,"ay":0,"az":9.8,"gx":0,"gy":0,"gz":0}`},
		{"frames", `{"seq":0,"t":0,"blob_ref":"sha256:` + strings.Repeat("c", 64) + `","width":640,"height":480,"exposure_ms":5}`},
		{"ttc", `{"seq":0,"t":0,"object_id":"lead-vehicle","ttc_seconds":1.8,"bbox_json":{"x":1}}`},
		{"fpga_metrics", `{"seq":0,"t":0,"stage":"rectify","latency_us":820,"throughput_mbps":310}`},
	} {
		t.Run(tc.stream, func(t *testing.T) {
			code, raw := h.req("POST", fmt.Sprintf("/runs/%d/%s", runID, tc.stream), batch(tc.record))
			if code != http.StatusAccepted || status(raw) != "accepted" {
				t.Fatalf("ingest: %d %s", code, raw)
			}
			code, raw = h.req("GET", fmt.Sprintf("/runs/%d/%s", runID, tc.stream), nil2())
			if code != http.StatusOK {
				t.Fatalf("read back: %d %s", code, raw)
			}
			var rows []map[string]any
			json.Unmarshal(raw, &rows)
			if len(rows) != 1 {
				t.Errorf("got %d rows, want 1: %s", len(rows), raw)
			}
		})
	}
}
