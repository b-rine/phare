// Package api is the HTTP surface of the ingest contract.
package api

import (
	"bytes"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"

	"github.com/b-rine/phare/internal/store"
	"github.com/b-rine/phare/internal/validate"
)

const maxBodyBytes = 64 << 20

type Server struct {
	Store  *store.Store
	APIKey string
	Log    *slog.Logger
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
		spec := spec
		mux.Handle("POST /runs/{run_id}/"+spec.Name, s.auth(http.HandlerFunc(
			func(w http.ResponseWriter, r *http.Request) { s.ingest(w, r, spec) })))
		mux.Handle("GET /runs/{run_id}/"+spec.Name, s.auth(http.HandlerFunc(
			func(w http.ResponseWriter, r *http.Request) { s.readStream(w, r, spec) })))
	}

	return jsonErrors(mux)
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

func (w *errorBodyWriter) WriteHeader(status int) {
	if status == http.StatusNotFound || status == http.StatusMethodNotAllowed {
		w.rewriting = true
		w.Header().Set("Content-Type", "application/json")
		w.ResponseWriter.WriteHeader(status)
		body, _ := json.Marshal(map[string]string{"detail": http.StatusText(status)})
		w.ResponseWriter.Write(body)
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
	w.Write(payload)
}

func writeDetail(w http.ResponseWriter, status int, detail string) {
	writeJSON(w, status, map[string]string{"detail": detail})
}

// fail renders a validation failure as 422 and anything else as 500. Store
// errors that mean "no such run" are turned into 404 by the caller.
func (s *Server) fail(w http.ResponseWriter, err error) {
	var verr *validate.Error
	if errors.As(err, &verr) {
		writeDetail(w, http.StatusUnprocessableEntity, verr.Msg)
		return
	}
	if errors.Is(err, store.ErrRunNotFound) {
		writeDetail(w, http.StatusNotFound, "run not found")
		return
	}
	s.Log.Error("request failed", "error", err)
	writeDetail(w, http.StatusInternalServerError, "internal error")
}

// readBody decodes a request body that must be a JSON object. Every decode
// failure is a 422: encoding/json already refuses the bare NaN/Infinity tokens
// and rejects out-of-range literals like 1e999, so this one branch covers the
// whole non-finite rule at the wire boundary.
func readBody(r *http.Request, dst any) error {
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxBodyBytes))
	if err != nil {
		return &validate.Error{Msg: "request body could not be read"}
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(dst); err != nil {
		return &validate.Error{Msg: "request body is not valid JSON: " + err.Error()}
	}
	if dec.More() {
		return &validate.Error{Msg: "request body has trailing content after the JSON value"}
	}
	return nil
}

// runIDFromPath applies the reference implementation's rule: a run id too wide
// for its `integer` column names no run, so it is a 404 rather than a 422 —
// indistinguishable from any other absent run.
func (s *Server) runIDFromPath(w http.ResponseWriter, r *http.Request) (int32, bool) {
	id, representable, err := validate.ParseInt32Path(r.PathValue("run_id"))
	if err != nil {
		s.fail(w, err)
		return 0, false
	}
	if !representable {
		writeDetail(w, http.StatusNotFound, "run not found")
		return 0, false
	}
	return id, true
}
