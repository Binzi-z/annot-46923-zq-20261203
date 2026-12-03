// Package httpx exposes the ticket Store over a JSON HTTP API.
//
// Endpoints (all under /api/v1 unless noted):
//
//	POST   /tickets           create a work order
//	GET    /tickets           list a page (?status=&page_size=&cursor=)
//	GET    /tickets/{id}      fetch one current work order
//	PATCH  /tickets/{id}      partially update (status change bumps UpdatedAt)
//	DELETE /tickets/{id}      remove a work order
//	POST   /admin/compact     run one compaction of the version window
//	GET    /admin/stats       store version/watermark/counts
//	GET    /healthz          liveness probe
//
// Errors use the envelope {"error":{"code":"...","message":"..."}} with
// stable codes: INVALID_INPUT(400), INVALID_CURSOR(400), NOT_FOUND(404),
// ALREADY_EXISTS(409), CURSOR_EXPIRED(410), STORE_CLOSED(503),
// INTERNAL(500).
package httpx

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"strconv"
	"time"

	"example.com/service-pilot/s04/internal/ticket"
)

// maxBodyBytes bounds request bodies (tickets are small).
const maxBodyBytes = 1 << 20 // 1 MiB

// Server wraps a ticket.Store with an http.Handler.
type Server struct {
	store ticket.Store
	mux   *http.ServeMux
}

// New builds the HTTP server around store.
func New(store ticket.Store) *Server {
	s := &Server{store: store, mux: http.NewServeMux()}
	s.routes()
	return s
}

// Handler returns the routed handler (wrap with middleware as needed).
func (s *Server) Handler() http.Handler { return s.mux }

func (s *Server) routes() {
	s.mux.HandleFunc("GET /healthz", s.handleHealth)
	s.mux.HandleFunc("POST /api/v1/tickets", s.handleCreate)
	s.mux.HandleFunc("GET /api/v1/tickets", s.handleList)
	s.mux.HandleFunc("GET /api/v1/tickets/{id}", s.handleGet)
	s.mux.HandleFunc("PATCH /api/v1/tickets/{id}", s.handleUpdate)
	s.mux.HandleFunc("DELETE /api/v1/tickets/{id}", s.handleDelete)
	s.mux.HandleFunc("POST /api/v1/admin/compact", s.handleCompact)
	s.mux.HandleFunc("GET /api/v1/admin/stats", s.handleStats)
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
}

func (s *Server) handleCreate(w http.ResponseWriter, r *http.Request) {
	var in ticket.CreateInput
	if err := decodeBody(w, r, &in); err != nil {
		writeError(w, err)
		return
	}
	t, err := s.store.Create(r.Context(), in)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, t)
}

func (s *Server) handleList(w http.ResponseWriter, r *http.Request) {
	q := ticket.Query{
		Status: r.URL.Query().Get("status"),
		Cursor: r.URL.Query().Get("cursor"),
	}
	if ps := r.URL.Query().Get("page_size"); ps != "" {
		n, err := strconv.Atoi(ps)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, errorBody("INVALID_INPUT", "page_size must be an integer"))
			return
		}
		q.PageSize = n
	}
	page, err := s.store.List(r.Context(), q)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, page)
}

func (s *Server) handleGet(w http.ResponseWriter, r *http.Request) {
	t, err := s.store.Get(r.Context(), r.PathValue("id"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, t)
}

func (s *Server) handleUpdate(w http.ResponseWriter, r *http.Request) {
	var in ticket.UpdateInput
	if err := decodeBody(w, r, &in); err != nil {
		writeError(w, err)
		return
	}
	t, err := s.store.Update(r.Context(), r.PathValue("id"), in)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, t)
}

func (s *Server) handleDelete(w http.ResponseWriter, r *http.Request) {
	v, err := s.store.Delete(r.Context(), r.PathValue("id"))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"id":      r.PathValue("id"),
		"deleted": true,
		"version": v,
	})
}

func (s *Server) handleCompact(w http.ResponseWriter, r *http.Request) {
	info, err := s.store.Compact(r.Context())
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, info)
}

func (s *Server) handleStats(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.store.Stats())
}

func decodeBody(w http.ResponseWriter, r *http.Request, dst any) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	dec := json.NewDecoder(r.Body)
	if err := dec.Decode(dst); err != nil {
		return &httpInputError{msg: "invalid JSON body: " + err.Error()}
	}
	return nil
}

type httpInputError struct{ msg string }

func (e *httpInputError) Error() string { return ticket.ErrInvalidInput.Error() + ": " + e.msg }
func (e *httpInputError) Unwrap() error { return ticket.ErrInvalidInput }

func errorBody(code, message string) map[string]any {
	return map[string]any{"error": map[string]string{"code": code, "message": message}}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}

func writeError(w http.ResponseWriter, err error) {
	var status int
	var code string
	switch {
	case errors.Is(err, ticket.ErrCursorExpired):
		status, code = http.StatusGone, "CURSOR_EXPIRED"
	case errors.Is(err, ticket.ErrCursorInvalid):
		status, code = http.StatusBadRequest, "INVALID_CURSOR"
	case errors.Is(err, ticket.ErrNotFound):
		status, code = http.StatusNotFound, "NOT_FOUND"
	case errors.Is(err, ticket.ErrAlreadyExists):
		status, code = http.StatusConflict, "ALREADY_EXISTS"
	case errors.Is(err, ticket.ErrInvalidInput):
		status, code = http.StatusBadRequest, "INVALID_INPUT"
	case errors.Is(err, ticket.ErrClosed):
		status, code = http.StatusServiceUnavailable, "STORE_CLOSED"
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		status, code = http.StatusRequestTimeout, "REQUEST_TIMEOUT"
	default:
		status, code = http.StatusInternalServerError, "INTERNAL"
		log.Printf("httpx: unclassified error: %v", err)
	}
	writeJSON(w, status, errorBody(code, err.Error()))
}

// StatusRecorder captures the response status for the logging middleware.
type StatusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *StatusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

// LogMiddleware logs one line per request with method, path, status and
// duration.
func LogMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &StatusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		log.Printf("%s %s -> %d (%s)", r.Method, r.URL.RequestURI(), rec.status, time.Since(start).Round(time.Millisecond))
	})
}
