package httpx_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"example.com/service-pilot/s04/internal/engine"
	"example.com/service-pilot/s04/internal/httpx"
)

// httpEnv drives the routed handler in-process via httptest.Recorder, so the
// tests need no loopback socket (and stay runnable in sandboxed CI). A real
// TCP smoke of cmd/server is run separately via scripts/smoke-http.ps1.
type httpEnv struct {
	t     *testing.T
	store *engine.Store
	h     http.Handler
}

func startHTTP(t *testing.T, retain int) *httpEnv {
	t.Helper()
	dir := t.TempDir()
	st, err := engine.Open(engine.Config{DataDir: dir, RetainVersions: retain})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return &httpEnv{t: t, store: st, h: httpx.New(st).Handler()}
}

func (e *httpEnv) do(method, target string, body any) (int, map[string]any, []byte) {
	e.t.Helper()
	var rdr io.Reader
	if body != nil {
		raw, _ := json.Marshal(body)
		rdr = bytes.NewReader(raw)
	}
	req := httptest.NewRequest(method, target, rdr)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	e.h.ServeHTTP(rec, req)
	raw := rec.Body.Bytes()
	var parsed map[string]any
	_ = json.Unmarshal(raw, &parsed)
	return rec.Code, parsed, raw
}

func ticketBody(id, status string, ts int64) map[string]any {
	return map[string]any{
		"id": id, "kind": "return", "status": status, "customer": "客户-" + id,
		"reason": "HTTP 测试", "amount_cent": 1999,
		"updated_at_unix_milli": ts, "created_at_unix_milli": ts,
	}
}

func TestHTTPCRUDAndCursorFlow(t *testing.T) {
	e := startHTTP(t, 64)
	base := time.Date(2025, 11, 1, 12, 0, 0, 0, time.UTC).UnixMilli()

	// Create three tickets; J-1/J-2 share a timestamp -> id tiebreak.
	for _, b := range []map[string]any{
		ticketBody("J-1", "open", base),
		ticketBody("J-2", "open", base),
		ticketBody("J-3", "open", base-3_600_000),
	} {
		status, parsed, raw := e.do(http.MethodPost, "/api/v1/tickets", b)
		if status != http.StatusCreated {
			t.Fatalf("create %v -> %d %s", b["id"], status, raw)
		}
		if parsed["id"] != b["id"] {
			t.Fatalf("create response id = %v", parsed["id"])
		}
	}

	// Duplicate id -> 409.
	if status, _, raw := e.do(http.MethodPost, "/api/v1/tickets", ticketBody("J-1", "open", base)); status != http.StatusConflict {
		t.Fatalf("duplicate create status = %d, body=%s", status, raw)
	}

	// First page: status filter + page_size=1.
	status, page, raw := e.do(http.MethodGet, "/api/v1/tickets?status=open&page_size=1", nil)
	if status != http.StatusOK {
		t.Fatalf("list status=%d body=%s", status, raw)
	}
	items := page["items"].([]any)
	if len(items) != 1 || items[0].(map[string]any)["id"] != "J-1" {
		t.Fatalf("first page items = %v", page["items"])
	}
	cursor := page["next_cursor"].(string)
	if cursor == "" {
		t.Fatal("expected next_cursor")
	}
	scan := page["scan"].(map[string]any)
	if scan["entries_examined"].(float64) > 3 {
		t.Fatalf("first page scan too high: %v", scan)
	}

	// Same cursor twice -> identical response bodies.
	s1, p1, raw1 := e.do(http.MethodGet, "/api/v1/tickets?cursor="+cursor, nil)
	s2, _, raw2 := e.do(http.MethodGet, "/api/v1/tickets?cursor="+cursor, nil)
	if s1 != 200 || s2 != 200 {
		t.Fatalf("cursor calls status=%d/%d", s1, s2)
	}
	if string(raw1) != string(raw2) {
		t.Fatalf("same cursor returned different bodies:\n%s\n%s", raw1, raw2)
	}
	if p1["items"].([]any)[0].(map[string]any)["id"] != "J-2" {
		t.Fatalf("cursor page should be J-2, got %v", p1["items"])
	}

	// PATCH J-3 -> closed (cross-status); UpdatedAt must be re-stamped.
	status, upd, raw := e.do(http.MethodPatch, "/api/v1/tickets/J-3", map[string]any{"status": "closed"})
	if status != http.StatusOK || upd["status"] != "closed" {
		t.Fatalf("patch J-3 status=%d body=%s", status, raw)
	}
	if _, ok := upd["updated_at_unix_milli"].(float64); !ok {
		t.Fatalf("patched ticket should carry updated_at: %v", upd)
	}

	// GET single + 404 mapping.
	status, got, raw := e.do(http.MethodGet, "/api/v1/tickets/J-3", nil)
	if status != 200 || got["status"] != "closed" {
		t.Fatalf("get J-3 status=%d body=%s", status, raw)
	}
	if status, errBody, _ := e.do(http.MethodGet, "/api/v1/tickets/NOPE", nil); status != http.StatusNotFound {
		t.Fatalf("missing get status = %d, want 404", status)
	} else if errBody["error"].(map[string]any)["code"] != "NOT_FOUND" {
		t.Fatalf("error code = %v", errBody["error"])
	}

	// DELETE J-2.
	status, del, raw := e.do(http.MethodDelete, "/api/v1/tickets/J-2", nil)
	if status != 200 || del["deleted"] != true {
		t.Fatalf("delete J-2 status=%d body=%s", status, raw)
	}
	if status, errBody, _ := e.do(http.MethodGet, "/api/v1/tickets/J-2", nil); status != 404 {
		t.Fatalf("deleted get status = %d want 404", status)
	} else if errBody["error"].(map[string]any)["code"] != "NOT_FOUND" {
		t.Fatalf("error code = %v", errBody["error"])
	}

	// Invalid page_size / cursor.
	if status, _, _ := e.do(http.MethodGet, "/api/v1/tickets?page_size=abc", nil); status != 400 {
		t.Fatalf("bad page_size status = %d want 400", status)
	}
	if status, errBody, _ := e.do(http.MethodGet, "/api/v1/tickets?cursor=@@@", nil); status != 400 {
		t.Fatalf("bad cursor status = %d want 400", status)
	} else if errBody["error"].(map[string]any)["code"] != "INVALID_CURSOR" {
		t.Fatalf("bad cursor code = %v", errBody["error"])
	}

	// Health + stats + compact endpoints.
	if status, health, raw := e.do(http.MethodGet, "/healthz", nil); status != 200 || health["status"] != "ok" {
		t.Fatalf("health status=%d body=%s", status, raw)
	}
	if status, stats, raw := e.do(http.MethodGet, "/api/v1/admin/stats", nil); status != 200 {
		t.Fatalf("stats status=%d %s", status, raw)
	} else if stats["live_tickets"].(float64) != 2 { // J-1, J-3 (J-2 deleted)
		t.Fatalf("live_tickets = %v, want 2", stats["live_tickets"])
	}
	if status, cinfo, raw := e.do(http.MethodPost, "/api/v1/admin/compact", nil); status != 200 {
		t.Fatalf("compact status=%d %s", status, raw)
	} else {
		t.Logf("compact info: %v", cinfo)
	}
}

func TestHTTPCursorExpiredAfterCompaction(t *testing.T) {
	e := startHTTP(t, 3) // tiny window: 3 committed versions
	ctx := context.Background()
	base := int64(1_760_000_000_000)
	for i := 1; i <= 3; i++ {
		if st, _, raw := e.do(http.MethodPost, "/api/v1/tickets", ticketBody(fmt.Sprintf("E-%d", i), "open", base+int64(i)*1000)); st != 201 {
			t.Fatalf("seed %d: %d %s", i, st, raw)
		}
	}
	// First page pins V=3.
	_, page, raw := e.do(http.MethodGet, "/api/v1/tickets?status=open&page_size=1", nil)
	if page == nil {
		t.Fatalf("first page failed: %s", raw)
	}
	oldCursor := page["next_cursor"].(string)

	// Add 6 more commits to push the window past V=3.
	for i := 4; i <= 9; i++ {
		if st, _, raw := e.do(http.MethodPost, "/api/v1/tickets", ticketBody(fmt.Sprintf("E-%d", i), "open", base+int64(i)*1000)); st != 201 {
			t.Fatalf("traffic %d: %d %s", i, st, raw)
		}
	}
	// Compact through the admin endpoint (K=3 at C=9 -> watermark v7).
	if st, _, raw := e.do(http.MethodPost, "/api/v1/admin/compact", nil); st != 200 {
		t.Fatalf("admin compact status=%d body=%s", st, raw)
	}
	if _, err := e.store.Compact(ctx); err != nil { // idempotent second pass
		t.Fatal(err)
	}
	status, errBody, raw := e.do(http.MethodGet, "/api/v1/tickets?cursor="+oldCursor, nil)
	if status != http.StatusGone {
		t.Fatalf("expired cursor status = %d, want 410; body=%s", status, raw)
	}
	if code := errBody["error"].(map[string]any)["code"]; code != "CURSOR_EXPIRED" {
		t.Fatalf("expired code = %v, want CURSOR_EXPIRED", code)
	}
}

// TestHTTPStateSurvivesReopen exercises persistence through the handler with
// two store generations over the same workspace directory.
func TestHTTPStateSurvivesReopen(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "nested", "state")
	st, err := engine.Open(engine.Config{DataDir: dir, RetainVersions: 10})
	if err != nil {
		t.Fatal(err)
	}
	h1 := httpx.New(st).Handler()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/tickets", bytes.NewReader([]byte(mustJSON(t, ticketBody("P-1", "open", 1760000000000)))))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h1.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create status %d body=%s", rec.Code, rec.Body.String())
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	st2, err := engine.Open(engine.Config{DataDir: dir, RetainVersions: 10})
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()
	h2 := httpx.New(st2).Handler()
	req2 := httptest.NewRequest(http.MethodGet, "/api/v1/tickets/P-1", nil)
	rec2 := httptest.NewRecorder()
	h2.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("after reopen get status %d body=%s", rec2.Code, rec2.Body.String())
	}
	var got map[string]any
	if err := json.Unmarshal(rec2.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got["id"] != "P-1" || got["status"] != "open" {
		t.Fatalf("reopened ticket = %+v", got)
	}
}

func mustJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}
