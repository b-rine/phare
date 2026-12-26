package api

import (
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
)

func readJSON(body string, dst any) error {
	r := httptest.NewRequest("POST", "/runs", strings.NewReader(body))
	return (&Server{}).readBody(httptest.NewRecorder(), r, dst)
}

func TestBodyEndsAfterOneObject(t *testing.T) {
	for _, suffix := range []string{"}", " ]", " {}", " null", " junk"} {
		if err := readJSON("{}"+suffix, &runCreateBody{}); err == nil {
			t.Errorf("accepted trailing %q", suffix)
		}
	}
	if err := readJSON("{} \r\n\t", &runCreateBody{}); err != nil {
		t.Fatal(err)
	}
}

func TestExactBodyKeys(t *testing.T) {
	var run runCreateBody
	err := readJSON(`{"platform":1,"platform":"p","Platform":"other","SOURCE_TYPE":"sim","config_json":{"A":1,"a":2}}`, &run)
	if err != nil {
		t.Fatal(err)
	}
	if run.Platform == nil || *run.Platform != "p" || run.SourceType != nil || string(run.ConfigJSON) != `{"A":1,"a":2}` {
		t.Errorf("unexpected run fields: %+v", run)
	}
}

func TestExactBatchKeys(t *testing.T) {
	var batch batchBody
	err := readJSON(`{"BATCH_ID":"id","records":false,"records":[{}],"Records":[]}`, &batch)
	if err != nil {
		t.Fatal(err)
	}
	if batch.BatchID != nil || batch.Records == nil || len(*batch.Records) != 1 {
		t.Errorf("unexpected batch fields: %+v", batch)
	}
}

func TestExactRecordKeys(t *testing.T) {
	rec := json.RawMessage(`{"seq":false,"seq":2,"SEQ":3,"t":1,"object_id":"o","ttc_seconds":1e999,"ttc_seconds":4,"TTC_SECONDS":5,"BBOX_JSON":false}`)
	_, seq, extra, err := decodeTtc(rec)
	if err != nil {
		t.Fatal(err)
	}
	if seq != 2 || extra[1] != 4.0 || extra[2] != nil {
		t.Errorf("got seq %d, extra %v", seq, extra)
	}
}

func TestExactGroundTruthKeys(t *testing.T) {
	if _, err := groundTruthPose(json.RawMessage(`{"X":1,"y":2,"z":3}`)); err == nil {
		t.Error("accepted X for x")
	}
	var patch map[string]json.RawMessage
	err := readJSON(`{"ground_truth_end_pose_json":null,"ground_truth_end_pose_json":{"x":false,"x":1,"X":4,"y":2,"z":3}}`, &patch)
	if err != nil {
		t.Fatal(err)
	}
	pose, err := groundTruthPose(patch["ground_truth_end_pose_json"])
	if err != nil || string(pose) != `{"x":1,"y":2,"z":3}` {
		t.Errorf("got pose %s, error %v", pose, err)
	}
}

func TestRecordDuplicatesAndNulls(t *testing.T) {
	for _, fields := range []string{
		`"seq":false,"seq":2`,
		`"seq":2,"ſeq":3`,
		`"seq":2,"\u0053eq":3`,
		`"seq":false,"\u0073eq":2`,
	} {
		rec := json.RawMessage(`{` + fields + `,"t":1,"object_id":"o","ttc_seconds":4,"bbox_json":{"x":1},"bbox_json":null}`)
		_, seq, extra, err := decodeTtc(rec)
		if err != nil || seq != 2 || extra[2] != nil {
			t.Errorf("%s: got seq %d, extra %v, error %v", fields, seq, extra, err)
		}
	}
	rec := json.RawMessage(`{"seq":2,"seq":null,"t":1,"object_id":"o","ttc_seconds":4}`)
	if _, _, _, err := decodeTtc(rec); err == nil {
		t.Error("accepted null seq")
	}
}

func TestNeedsExactKeys(t *testing.T) {
	for _, rec := range []string{
		`{"t":1E-6}`,
		`{"stage":"FFT","object_id":"Car-1"}`,
		`{"stage":"Ω\",\"SEQ\":1\\","extra":[{"T":"}"}],"t":1}`,
	} {
		if needsExactKeys([]byte(rec)) {
			t.Errorf("unnecessary fallback for %s", rec)
		}
		withVariant := rec[:len(rec)-1] + `, "SEQ" : 3}`
		if !needsExactKeys([]byte(withVariant)) {
			t.Errorf("missed case variant in %s", withVariant)
		}
	}
}

func TestIgnoredEnvelopeFields(t *testing.T) {
	var patch map[string]json.RawMessage
	err := readJSON(`{"ignored":[{"mark_ended":false}],"Mark_ended":false,"mark_ended":1,"mark\u005fended" : true }`, &patch)
	if err != nil || len(patch) != 1 || string(patch["mark_ended"]) != "true" {
		t.Fatalf("got patch %s, error %v", patch, err)
	}
}
