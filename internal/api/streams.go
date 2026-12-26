package api

import (
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"strconv"

	"github.com/google/uuid"

	"github.com/b-rine/phare/internal/store"
	"github.com/b-rine/phare/internal/validate"
)

// maxReadLimit is the largest limit a caller may ask for, and also what they
// get when they ask for none. See DefaultReadLimit.
const maxReadLimit = DefaultReadLimit

// Stream binds a stream's storage shape to its record decoder. The five batch
// endpoints differ only in these two things.
type Stream struct {
	store.StreamSpec
	// decode validates one record and returns its column values in
	// StreamSpec.Columns order. The common run_id/t/batch_id/seq are handled
	// by the shared handler.
	decode func(rec json.RawMessage) (t float64, seq int32, extra []any, err error)
}

var Streams = buildStreams()

func buildStreams() []Stream {
	return []Stream{
		{
			StreamSpec: store.StreamSpec{
				Name: "poses", Table: "poses",
				Columns:     []string{"x", "y", "z", "qw", "qx", "qy", "qz", "cov_json"},
				JSONColumns: map[string]bool{"cov_json": true},
			},
			decode: decodePose,
		},
		{
			StreamSpec: store.StreamSpec{
				Name: "imu", Table: "imu_samples",
				Columns: []string{"ax", "ay", "az", "gx", "gy", "gz"},
			},
			decode: decodeImu,
		},
		{
			StreamSpec: store.StreamSpec{
				Name: "frames", Table: "frame_meta",
				Columns: []string{"frame_path", "blob_ref", "width", "height", "exposure_ms"},
			},
			decode: decodeFrame,
		},
		{
			StreamSpec: store.StreamSpec{
				Name: "ttc", Table: "ttc_estimates",
				Columns:     []string{"object_id", "ttc_seconds", "bbox_json"},
				JSONColumns: map[string]bool{"bbox_json": true},
			},
			decode: decodeTtc,
		},
		{
			StreamSpec: store.StreamSpec{
				Name: "fpga_metrics", Table: "fpga_metrics",
				Columns: []string{"stage", "latency_us", "throughput_mbps"},
			},
			decode: decodeFpgaMetric,
		},
	}
}

type batchBody struct {
	BatchID *string            `json:"batch_id"`
	Records *[]json.RawMessage `json:"records"`
}

func (s *Server) ingest(w http.ResponseWriter, r *http.Request, stream Stream) {
	runID, ok := s.runIDFromPath(w, r)
	if !ok {
		return
	}

	var body batchBody
	if err := s.readBody(w, r, &body); err != nil {
		s.fail(w, r, err)
		return
	}
	if body.BatchID == nil {
		s.fail(w, r, &validate.Error{Msg: "batch_id is required"})
		return
	}
	id, err := uuid.Parse(*body.BatchID)
	if err != nil || uuid.Validate(*body.BatchID) != nil {
		s.fail(w, r, &validate.Error{Msg: "batch_id must be a UUID"})
		return
	}
	if body.Records == nil {
		s.fail(w, r, &validate.Error{Msg: "records is required"})
		return
	}
	if len(*body.Records) == 0 {
		s.fail(w, r, &validate.Error{Msg: "records must not be empty"})
		return
	}

	// Every record is validated before the transaction opens, so a rejected
	// batch never claims a ledger row and the same batch_id stays usable.
	batchID := id.String()
	rows := make([][]any, 0, len(*body.Records))
	for i, rec := range *body.Records {
		t, seq, extra, err := stream.decode(rec)
		if err != nil {
			var verr *validate.Error
			if errors.As(err, &verr) {
				verr.Msg = "records[" + strconv.Itoa(i) + "]: " + verr.Msg
			}
			s.fail(w, r, err)
			return
		}
		rows = append(rows, append([]any{runID, t, batchID, seq}, extra...))
	}

	accepted, err := s.Store.IngestBatch(r.Context(), stream.StreamSpec, runID, batchID, rows)
	if errors.Is(err, store.ErrRunNotFound) {
		writeDetail(w, http.StatusNotFound, "run not found")
		return
	}
	if err != nil {
		s.fail(w, r, err)
		return
	}

	status := "duplicate"
	if accepted {
		status = "accepted"
	}
	writeJSON(w, http.StatusAccepted, map[string]string{"status": status})
}

func (s *Server) readStream(w http.ResponseWriter, r *http.Request, stream Stream) {
	runID, ok := s.runIDFromPath(w, r)
	if !ok {
		return
	}

	q := r.URL.Query()
	tStart, err := floatParam(q, "t_start")
	if err != nil {
		s.fail(w, r, err)
		return
	}
	tEnd, err := floatParam(q, "t_end")
	if err != nil {
		s.fail(w, r, err)
		return
	}
	limit, err := limitParam(q)
	if err != nil {
		s.fail(w, r, err)
		return
	}

	rows, err := s.Store.ReadStream(r.Context(), stream.StreamSpec, runID, tStart, tEnd, limit)
	if errors.Is(err, store.ErrRunNotFound) {
		writeDetail(w, http.StatusNotFound, "run not found")
		return
	}
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, rows)
}

func floatParam(q map[string][]string, name string) (*float64, error) {
	vals, ok := q[name]
	if !ok || len(vals) == 0 || vals[0] == "" {
		return nil, nil
	}
	v, err := strconv.ParseFloat(vals[0], 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return nil, &validate.Error{Msg: name + " must be a finite number"}
	}
	return &v, nil
}

// limitParam applies DefaultReadLimit when the caller names no limit. An
// unbounded read-back materialises the whole run twice — as row maps and again
// as the marshalled response — so one authenticated GET could exhaust the
// server. See docs/DESIGN.md for the read limits.
func limitParam(q map[string][]string) (int32, error) {
	vals, ok := q["limit"]
	if !ok || len(vals) == 0 || vals[0] == "" {
		return DefaultReadLimit, nil
	}
	v, err := strconv.ParseInt(vals[0], 10, 64)
	if err != nil || v < 1 || v > maxReadLimit {
		return 0, &validate.Error{Msg: "limit must be between 1 and " + strconv.Itoa(maxReadLimit)}
	}
	return int32(v), nil
}

// --- per-stream record decoders ---

type commonFields struct {
	Seq *json.Number `json:"seq"`
	T   *float64     `json:"t"`
}

func (c commonFields) values() (float64, int32, error) {
	seq, err := validate.Int32("seq", c.Seq)
	if err != nil {
		return 0, 0, err
	}
	// A negative t is legal: a record may predate the instant started_at was
	// stamped. Only non-finite values are rejected.
	t, err := validate.Float("t", c.T)
	if err != nil {
		return 0, 0, err
	}
	return t, seq, nil
}

// Record tags are lowercase ASCII, so only these bytes can hide a case variant.
func needsExactKeys(rec json.RawMessage) bool {
	for key := range objectFields(rec) {
		for _, c := range key {
			if c >= 'A' && c <= 'Z' || c == '\\' || c >= 0x80 {
				return true
			}
		}
	}
	return false
}

func decodeRecord[T any](rec json.RawMessage, dst *T) error {
	if !needsExactKeys(rec) {
		if err := json.Unmarshal(rec, dst); err == nil {
			return nil
		}
		// A later duplicate may replace the invalid value.
		var zero T
		*dst = zero
	}
	if err := decodeObject(rec, dst); err != nil {
		return &validate.Error{Msg: err.Error()}
	}
	return nil
}

func decodePose(rec json.RawMessage) (float64, int32, []any, error) {
	var r struct {
		commonFields
		X       *float64        `json:"x"`
		Y       *float64        `json:"y"`
		Z       *float64        `json:"z"`
		QW      *float64        `json:"qw"`
		QX      *float64        `json:"qx"`
		QY      *float64        `json:"qy"`
		QZ      *float64        `json:"qz"`
		CovJSON json.RawMessage `json:"cov_json"`
	}
	if err := decodeRecord(rec, &r); err != nil {
		return 0, 0, nil, err
	}
	t, seq, err := r.values()
	if err != nil {
		return 0, 0, nil, err
	}
	extra := make([]any, 0, 8)
	for _, f := range []struct {
		name string
		v    *float64
	}{{"x", r.X}, {"y", r.Y}, {"z", r.Z}, {"qw", r.QW}, {"qx", r.QX}, {"qy", r.QY}, {"qz", r.QZ}} {
		v, err := validate.Float(f.name, f.v)
		if err != nil {
			return 0, 0, nil, err
		}
		extra = append(extra, v)
	}
	cov, err := validate.JSONObject("cov_json", r.CovJSON)
	if err != nil {
		return 0, 0, nil, err
	}
	return t, seq, append(extra, nullableBytes(cov)), nil
}

func decodeImu(rec json.RawMessage) (float64, int32, []any, error) {
	var r struct {
		commonFields
		AX *float64 `json:"ax"`
		AY *float64 `json:"ay"`
		AZ *float64 `json:"az"`
		GX *float64 `json:"gx"`
		GY *float64 `json:"gy"`
		GZ *float64 `json:"gz"`
	}
	if err := decodeRecord(rec, &r); err != nil {
		return 0, 0, nil, err
	}
	t, seq, err := r.values()
	if err != nil {
		return 0, 0, nil, err
	}
	extra := make([]any, 0, 6)
	for _, f := range []struct {
		name string
		v    *float64
	}{{"ax", r.AX}, {"ay", r.AY}, {"az", r.AZ}, {"gx", r.GX}, {"gy", r.GY}, {"gz", r.GZ}} {
		v, err := validate.Float(f.name, f.v)
		if err != nil {
			return 0, 0, nil, err
		}
		extra = append(extra, v)
	}
	return t, seq, extra, nil
}

func decodeFrame(rec json.RawMessage) (float64, int32, []any, error) {
	var r struct {
		commonFields
		FramePath  *string      `json:"frame_path"`
		BlobRef    *string      `json:"blob_ref"`
		Width      *json.Number `json:"width"`
		Height     *json.Number `json:"height"`
		ExposureMs *float64     `json:"exposure_ms"`
	}
	if err := decodeRecord(rec, &r); err != nil {
		return 0, 0, nil, err
	}
	t, seq, err := r.values()
	if err != nil {
		return 0, 0, nil, err
	}
	if r.FramePath != nil {
		if err := validate.Text("frame_path", *r.FramePath); err != nil {
			return 0, 0, nil, err
		}
	}
	if r.BlobRef == nil {
		return 0, 0, nil, &validate.Error{Msg: "blob_ref is required"}
	}
	if err := validate.BlobRef(*r.BlobRef); err != nil {
		return 0, 0, nil, err
	}
	width, err := validate.Int32("width", r.Width)
	if err != nil {
		return 0, 0, nil, err
	}
	height, err := validate.Int32("height", r.Height)
	if err != nil {
		return 0, 0, nil, err
	}
	exposure, err := validate.OptionalFloat("exposure_ms", r.ExposureMs)
	if err != nil {
		return 0, 0, nil, err
	}
	return t, seq, []any{r.FramePath, *r.BlobRef, width, height, exposure}, nil
}

func decodeTtc(rec json.RawMessage) (float64, int32, []any, error) {
	var r struct {
		commonFields
		ObjectID   *string         `json:"object_id"`
		TtcSeconds *float64        `json:"ttc_seconds"`
		BboxJSON   json.RawMessage `json:"bbox_json"`
	}
	if err := decodeRecord(rec, &r); err != nil {
		return 0, 0, nil, err
	}
	t, seq, err := r.values()
	if err != nil {
		return 0, 0, nil, err
	}
	if r.ObjectID == nil {
		return 0, 0, nil, &validate.Error{Msg: "object_id is required"}
	}
	if err := validate.Text("object_id", *r.ObjectID); err != nil {
		return 0, 0, nil, err
	}
	ttc, err := validate.Float("ttc_seconds", r.TtcSeconds)
	if err != nil {
		return 0, 0, nil, err
	}
	bbox, err := validate.JSONObject("bbox_json", r.BboxJSON)
	if err != nil {
		return 0, 0, nil, err
	}
	return t, seq, []any{*r.ObjectID, ttc, nullableBytes(bbox)}, nil
}

func decodeFpgaMetric(rec json.RawMessage) (float64, int32, []any, error) {
	var r struct {
		commonFields
		Stage          *string  `json:"stage"`
		LatencyUs      *float64 `json:"latency_us"`
		ThroughputMbps *float64 `json:"throughput_mbps"`
	}
	if err := decodeRecord(rec, &r); err != nil {
		return 0, 0, nil, err
	}
	t, seq, err := r.values()
	if err != nil {
		return 0, 0, nil, err
	}
	if r.Stage == nil {
		return 0, 0, nil, &validate.Error{Msg: "stage is required"}
	}
	if err := validate.Text("stage", *r.Stage); err != nil {
		return 0, 0, nil, err
	}
	latency, err := validate.Float("latency_us", r.LatencyUs)
	if err != nil {
		return 0, 0, nil, err
	}
	throughput, err := validate.Float("throughput_mbps", r.ThroughputMbps)
	if err != nil {
		return 0, 0, nil, err
	}
	return t, seq, []any{*r.Stage, latency, throughput}, nil
}

// nullableBytes keeps an absent JSON column as a real SQL NULL: a typed nil
// []byte would be encoded as an empty jsonb value, not NULL.
func nullableBytes(b []byte) any {
	if b == nil {
		return nil
	}
	return b
}
