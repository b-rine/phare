// Package api is the HTTP surface of the ingest contract.
package api

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"log/slog"
	"mime"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/b-rine/phare/internal/store"
	"github.com/b-rine/phare/internal/validate"
)

const (
	// DefaultMaxBodyBytes bounds a single request body. The reference
	// implementation has no JSON body limit at all, so this is a Phare hardening
	// choice rather than contract: an unbounded read is a denial-of-service
	// surface, and 64 MiB is far above anything the contract's clients send.
	// Configurable through MAX_BODY_BYTES.
	DefaultMaxBodyBytes = 64 << 20

	// DefaultReadLimit caps a read-back that names no `limit`. Without it a
	// single authenticated GET materialises an entire run twice — once as row
	// maps, once as the marshalled response.
	//
	// It is deliberately the same number as the largest `limit` a caller may ask
	// for, so the rule is simply "never more than this, whether or not you ask"
	// rather than a second, lower threshold to remember. A run long enough to
	// exceed it — 250 s of IMU at 200 Hz — has to page with t_start/t_end.
	DefaultReadLimit = 50000
)

// errBodyTooLarge is the one error the API answers with 413 rather than 422.
var errBodyTooLarge = errors.New("request body too large")

type Server struct {
	Store  *store.Store
	APIKey string
	Log    *slog.Logger

	// MaxBodyBytes overrides DefaultMaxBodyBytes when non-zero.
	MaxBodyBytes int64
}

func (s *Server) maxBody() int64 {
	if s.MaxBodyBytes > 0 {
		return s.MaxBodyBytes
	}
	return DefaultMaxBodyBytes
}

// Handler wires every route. Auth is applied per-route rather than as a
// blanket wrapper so that routing happens first: an unknown path is a 404 and a
// wrong method is a 405 without the API key, exactly as the reference
// implementation behaves, and neither leaks through as a 401.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})

	mux.Handle("POST /runs", s.auth(http.HandlerFunc(s.createRun)))
	mux.Handle("PATCH /runs/{run_id}", s.auth(http.HandlerFunc(s.updateRun)))

	for _, spec := range Streams {
		mux.Handle("POST /runs/{run_id}/"+spec.Name, s.auth(http.HandlerFunc(
			func(w http.ResponseWriter, r *http.Request) { s.ingest(w, r, spec) })))
		mux.Handle("GET /runs/{run_id}/"+spec.Name, s.auth(http.HandlerFunc(
			func(w http.ResponseWriter, r *http.Request) { s.readStream(w, r, spec) })))
	}

	return s.logRequests(jsonErrors(mux))
}

// jsonErrors rewrites the plain-text bodies net/http writes for an unmatched
// path (404) and an unmatched method (405) into the same {"detail": ...} shape
// every other error uses. The statuses are already correct; only the bodies are
// not, and a JSON API answering in text/plain is a surprise worth removing.
func jsonErrors(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		next.ServeHTTP(&errorBodyWriter{ResponseWriter: w}, r)
	})
}

type errorBodyWriter struct {
	http.ResponseWriter
	rewriting bool
}

// Unwrap lets http.ResponseController reach the real writer, so wrapping does
// not silently disable Flush, Hijack or SetWriteDeadline for anything below.
func (w *errorBodyWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// WriteHeader replaces net/http's own text/plain 404 and 405 bodies and leaves
// a handler's alone. The discriminator is the Content-Type the caller already
// set: `http.Error`, which is what ServeMux uses for both, sets text/plain
// before this runs, and every Phare handler sets application/json. A
// ResponseWriter has no other way to tell the two apart.
func (w *errorBodyWriter) WriteHeader(status int) {
	notOurs := w.Header().Get("Content-Type") != "application/json"
	if notOurs && (status == http.StatusNotFound || status == http.StatusMethodNotAllowed) {
		w.rewriting = true
		w.Header().Set("Content-Type", "application/json")
		body, _ := json.Marshal(map[string]string{"detail": http.StatusText(status)})
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.ResponseWriter.WriteHeader(status)
		_, _ = w.ResponseWriter.Write(body)
		return
	}
	w.ResponseWriter.WriteHeader(status)
}

func (w *errorBodyWriter) Write(b []byte) (int, error) {
	if w.rewriting {
		return len(b), nil
	}
	return w.ResponseWriter.Write(b)
}

// logRequests records one line per request. It deliberately logs no headers:
// the API key travels in one.
func (s *Server) logRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		s.Log.Info("request",
			"method", r.Method,
			"path", r.URL.Path,
			"status", rec.status,
			"bytes", rec.written,
			"duration_ms", float64(time.Since(start).Microseconds())/1000)
	})
}

type statusWriter struct {
	http.ResponseWriter
	status  int
	written int
	wrote   bool
}

func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *statusWriter) WriteHeader(status int) {
	if !w.wrote {
		w.status, w.wrote = status, true
	}
	w.ResponseWriter.WriteHeader(status)
}

func (w *statusWriter) Write(b []byte) (int, error) {
	w.wrote = true
	n, err := w.ResponseWriter.Write(b)
	w.written += n
	return n, err
}

func (s *Server) auth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get("X-API-Key")
		if subtle.ConstantTimeCompare([]byte(key), []byte(s.APIKey)) != 1 {
			writeDetail(w, http.StatusUnauthorized, "missing or invalid API key")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	payload, err := json.Marshal(body)
	if err != nil {
		http.Error(w, `{"detail":"internal error"}`, http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(payload)
}

func writeDetail(w http.ResponseWriter, status int, detail string) {
	writeJSON(w, status, map[string]string{"detail": detail})
}

// fail renders a validation failure as 422, an oversized body as 413, and
// anything else as 500. Store errors that mean "no such run" are turned into
// 404 by the caller.
func (s *Server) fail(w http.ResponseWriter, r *http.Request, err error) {
	var verr *validate.Error
	if errors.As(err, &verr) {
		writeDetail(w, http.StatusUnprocessableEntity, verr.Msg)
		return
	}
	if errors.Is(err, errBodyTooLarge) {
		writeDetail(w, http.StatusRequestEntityTooLarge, err.Error())
		return
	}
	if errors.Is(err, store.ErrRunNotFound) {
		writeDetail(w, http.StatusNotFound, "run not found")
		return
	}
	// A caller that hung up is not a server fault; at ERROR it would drown the
	// ones that are.
	if errors.Is(err, context.Canceled) || errors.Is(r.Context().Err(), context.Canceled) {
		s.Log.Info("request abandoned by client", "path", r.URL.Path)
		writeDetail(w, http.StatusInternalServerError, "internal error")
		return
	}
	s.Log.Error("request failed", "error", err, "path", r.URL.Path)
	writeDetail(w, http.StatusInternalServerError, "internal error")
}

// readBody decodes a request body that must be a JSON object.
//
// Four things are checked before the decode, each closing a hole the decode
// itself does not:
//
//   - the body is bounded, and exceeding the bound is a 413 rather than a
//     silently truncated body reported as malformed JSON;
//   - a declared media type must be JSON, because the reference implementation
//     hands a body with any other type to its validator as raw bytes and 422s;
//   - the body is valid UTF-8 and carries no unpaired surrogate escape, because
//     encoding/json substitutes U+FFFD for either rather than failing, which
//     stores a value the caller never sent and makes a jsonb column a 500;
//   - the top-level value is an object, since `null` decodes into a map without
//     error and would otherwise be an empty, successful PATCH.
//
// Every remaining decode failure is a 422: encoding/json already refuses the
// bare NaN/Infinity tokens and rejects out-of-range literals like 1e999, so that
// one branch covers the whole non-finite rule at the wire boundary.
func (s *Server) readBody(w http.ResponseWriter, r *http.Request, dst any) error {
	if err := checkContentType(r.Header.Get("Content-Type")); err != nil {
		return err
	}

	limited := http.MaxBytesReader(w, r.Body, s.maxBody())
	raw, err := io.ReadAll(limited)
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			return errBodyTooLarge
		}
		return &validate.Error{Msg: "request body could not be read"}
	}

	if !utf8.Valid(raw) {
		return &validate.Error{Msg: "request body is not valid UTF-8"}
	}
	if err := validate.NoLoneSurrogates(raw); err != nil {
		return err
	}
	if bytes.IndexByte(bytes.TrimLeft(raw, " \t\r\n"), '{') != 0 {
		return &validate.Error{Msg: "request body must be a JSON object"}
	}

	if !json.Valid(raw) {
		dec := json.NewDecoder(bytes.NewReader(raw))
		if err := dec.Decode(new(json.RawMessage)); err != nil {
			return &validate.Error{Msg: "request body is not valid JSON: " + err.Error()}
		}
		return &validate.Error{Msg: "request body has trailing content after the JSON value"}
	}

	patch, isPatch := dst.(*map[string]json.RawMessage)
	var known []jsonField
	if isPatch {
		known = []jsonField{{name: "mark_ended"}, {name: "ground_truth_end_pose_json"}}
	} else {
		known = jsonFields(reflect.TypeOf(dst).Elem())
	}
	fields := make(map[string]json.RawMessage)
	for key, value := range objectFields(bytes.TrimSpace(raw)) {
		key = bytes.TrimSpace(key)
		name := key[1 : len(key)-1]
		if bytes.IndexByte(name, '\\') >= 0 {
			var decoded string
			if err := json.Unmarshal(key, &decoded); err != nil {
				return &validate.Error{Msg: err.Error()}
			}
			name = []byte(decoded)
		}
		for _, field := range known {
			if string(name) == field.name {
				fields[field.name] = bytes.TrimSpace(value)
				break
			}
		}
	}
	if isPatch {
		*patch = fields
		return nil
	}
	if err := decodeFields(fields, dst); err != nil {
		return &validate.Error{Msg: "request body is not valid JSON: " + err.Error()}
	}
	return nil
}

// Input has already been validated by encoding/json.
func objectFields(raw []byte) iter.Seq2[[]byte, []byte] {
	return func(yield func([]byte, []byte) bool) {
		depth, start, colon := 0, 1, 0
		for i := 0; i < len(raw); i++ {
			switch raw[i] {
			case '"':
				for i++; i < len(raw) && raw[i] != '"'; i++ {
					if raw[i] == '\\' {
						i++
					}
				}
			case '{', '[':
				depth++
			case ':':
				if depth == 1 {
					colon = i
				}
			case '}', ']', ',':
				if depth == 1 && colon >= start {
					if !yield(raw[start:colon], raw[colon+1:i]) {
						return
					}
					start = i + 1
				}
				if raw[i] != ',' {
					depth--
				}
			}
		}
	}
}

func decodeObject(raw json.RawMessage, dst any) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return err
	}
	return decodeFields(fields, dst)
}

type jsonField struct {
	name  string
	index []int
}

// Walking a struct type for every record dominates decoding a large batch.
var jsonFieldCache sync.Map // reflect.Type -> []jsonField

func jsonFields(t reflect.Type) []jsonField {
	if cached, ok := jsonFieldCache.Load(t); ok {
		return cached.([]jsonField)
	}
	var fields []jsonField
	for _, field := range reflect.VisibleFields(t) {
		if !field.Anonymous {
			fields = append(fields, jsonField{field.Tag.Get("json"), field.Index})
		}
	}
	jsonFieldCache.Store(t, fields)
	return fields
}

// Resolve duplicates before type checking. Direct struct decoding also
// accepts case variants, so look up each JSON tag in the raw map instead.
func decodeFields(fields map[string]json.RawMessage, dst any) error {
	v := reflect.ValueOf(dst).Elem()
	for _, field := range jsonFields(v.Type()) {
		if raw, ok := fields[field.name]; ok {
			if err := json.Unmarshal(raw, v.FieldByIndex(field.index).Addr().Interface()); err != nil {
				return fmt.Errorf("%s: %w", field.name, err)
			}
		}
	}
	return nil
}

// checkContentType mirrors what the reference implementation does: an absent
// Content-Type is parsed as JSON, and any declared type that is not
// application/json (or a +json suffix) never reaches the JSON parser at all,
// which its validator reports as a 422.
func checkContentType(value string) error {
	if value == "" {
		return nil
	}
	mediaType, _, err := mime.ParseMediaType(value)
	if err != nil {
		return &validate.Error{Msg: "Content-Type is malformed"}
	}
	if mediaType == "application/json" || strings.HasSuffix(mediaType, "+json") {
		return nil
	}
	return &validate.Error{Msg: `Content-Type must be application/json`}
}

// runIDFromPath applies the reference implementation's rule: a run id too wide
// for its `integer` column names no run, so it is a 404 rather than a 422 —
// indistinguishable from any other absent run.
func (s *Server) runIDFromPath(w http.ResponseWriter, r *http.Request) (int32, bool) {
	id, representable, err := validate.ParseInt32Path(r.PathValue("run_id"))
	if err != nil {
		s.fail(w, r, err)
		return 0, false
	}
	if !representable {
		writeDetail(w, http.StatusNotFound, "run not found")
		return 0, false
	}
	return id, true
}
