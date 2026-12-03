package engine_test

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"testing"

	"example.com/service-pilot/s04/internal/engine"
	"example.com/service-pilot/s04/internal/ticket"
)

type manualClock struct{ ms int64 }

func (c *manualClock) Now() int64      { return c.ms }
func (c *manualClock) Advance(d int64) { c.ms += d }

func newTestStore(t *testing.T, retain int) (*engine.Store, *manualClock) {
	t.Helper()
	clk := &manualClock{ms: 1_760_000_000_000}
	st, err := engine.Open(engine.Config{
		DataDir:        t.TempDir(),
		RetainVersions: retain,
		Now:            clk.Now,
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st, clk
}

func createTicket(t *testing.T, st *engine.Store, id, status string, ts int64, customer string) ticket.Ticket {
	t.Helper()
	got, err := st.Create(context.Background(), ticket.CreateInput{
		ID: id, Kind: ticket.KindReturn, Status: status, Customer: customer,
		UpdatedAt: ts, CreatedAt: ts,
	})
	if err != nil {
		t.Fatalf("create %s: %v", id, err)
	}
	return got
}

func drainIDs(t *testing.T, st *engine.Store, startCursor string, status string, pageSize int) []string {
	t.Helper()
	ctx := context.Background()
	var ids []string
	cur := startCursor
	for {
		p, err := st.List(ctx, ticket.Query{Status: status, PageSize: pageSize, Cursor: cur})
		if err != nil {
			t.Fatalf("drain list cursor=%q: %v", cur, err)
		}
		for _, it := range p.Items {
			ids = append(ids, it.ID)
		}
		if p.NextCursor == "" {
			return ids
		}
		cur = p.NextCursor
	}
}

// TestOrderingTieBreakAndCursorChain reproduces the sample's ordering rule:
// updated_at DESC, id ASC (J-1 before J-2 on equal timestamps).
func TestOrderingTieBreakAndCursorChain(t *testing.T) {
	st, _ := newTestStore(t, 64)
	base := int64(1_761_984_000_000) // 2025-11-01T12:00:00Z
	createTicket(t, st, "J-1", "open", base, "c1")
	createTicket(t, st, "J-2", "open", base, "c2")
	createTicket(t, st, "J-3", "open", base-3_600_000, "c3") // 11:00

	p1, err := st.List(context.Background(), ticket.Query{Status: "open", PageSize: 1})
	if err != nil {
		t.Fatal(err)
	}
	if got := ids(p1.Items); !equal(got, []string{"J-1"}) {
		t.Fatalf("page1 = %v, want [J-1]", got)
	}
	if p1.Scan.EntriesExamined > 2 {
		t.Fatalf("first page scanned %d records, want ~page-sized", p1.Scan.EntriesExamined)
	}

	// The cursor from page 1 is reusable and deterministic.
	a, err := st.List(context.Background(), ticket.Query{Cursor: p1.NextCursor})
	if err != nil {
		t.Fatal(err)
	}
	b, err := st.List(context.Background(), ticket.Query{Cursor: p1.NextCursor})
	if err != nil {
		t.Fatal(err)
	}
	if !pagesEqual(a, b) {
		t.Fatal("same cursor twice produced different pages")
	}
	if got := ids(a.Items); !equal(got, []string{"J-2"}) {
		t.Fatalf("cursor page = %v, want [J-2]", got)
	}

	rest := drainIDs(t, st, p1.NextCursor, "open", 1)
	if want := []string{"J-2", "J-3"}; !equal(rest, want) {
		t.Fatalf("chain = %v, want %v", rest, want)
	}
}

// TestSnapshotIsolationUnderAllMutations proves an old cursor chain is
// unaffected by updates (incl. time bumps and cross-status moves), deletes
// and inserts that happen after the snapshot.
func TestSnapshotIsolationUnderAllMutations(t *testing.T) {
	st, clk := newTestStore(t, 64)
	base := int64(1_760_000_000_000)
	for i := 1; i <= 6; i++ {
		createTicket(t, st, fmt.Sprintf("T-%d", i), "open", base+int64(i)*1000, fmt.Sprintf("c%d", i))
	}
	// First page (ps=2) pins V=6; capture the whole chain cursor set via the
	// first next-cursor and drain it AFTER the storm.
	first, err := st.List(context.Background(), ticket.Query{Status: "open", PageSize: 2})
	if err != nil {
		t.Fatal(err)
	}
	if got := ids(first.Items); !equal(got, []string{"T-6", "T-5"}) {
		t.Fatalf("first page = %v", got)
	}
	oldChainStart := first.NextCursor // returns T-4,T-3,... at V=6

	// Storm: modify times/status, delete, add new tickets.
	clk.Advance(10_000)
	closed := "closed"
	if _, err := st.Update(context.Background(), "T-6", ticket.UpdateInput{Status: &closed}); err != nil { // cross-status
		t.Fatal(err)
	}
	clk.Advance(10_000)
	if _, err := st.Update(context.Background(), "T-5", ticket.UpdateInput{Customer: strPtr("changed")}); err != nil { // time bump, same status
		t.Fatal(err)
	}
	if _, err := st.Delete(context.Background(), "T-4"); err != nil {
		t.Fatal(err)
	}
	for i := 7; i <= 12; i++ {
		createTicket(t, st, fmt.Sprintf("T-%d", i), "open", clk.Now()+int64(i), "new")
	}

	// Old chain at V=6 must still yield exactly the frozen remainder.
	got := drainIDs(t, st, oldChainStart, "open", 2)
	if want := []string{"T-4", "T-3", "T-2", "T-1"}; !equal(got, want) {
		t.Fatalf("frozen chain after storm = %v, want %v", got, want)
	}
	// And the deleted T-4 row must still be readable through the old cursor.
	p, err := st.List(context.Background(), ticket.Query{Cursor: oldChainStart})
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Items) != 2 || p.Items[0].ID != "T-4" {
		t.Fatalf("old snapshot should still show T-4 first, got %+v", p.Items)
	}

	// A fresh list reflects the live world: T-6 moved to closed, T-4 gone,
	// new T-7..T-12 present.
	fresh, err := st.List(context.Background(), ticket.Query{Status: "open", PageSize: 50})
	if err != nil {
		t.Fatal(err)
	}
	freshIDs := ids(fresh.Items)
	if contains(freshIDs, "T-6") || contains(freshIDs, "T-4") {
		t.Fatalf("fresh open list must exclude moved/deleted rows: %v", freshIDs)
	}
	for _, id := range []string{"T-1", "T-2", "T-3", "T-5", "T-7", "T-8", "T-9", "T-10", "T-11", "T-12"} {
		if !contains(freshIDs, id) {
			t.Fatalf("fresh open list missing %s: %v", id, freshIDs)
		}
	}
	closedPage, err := st.List(context.Background(), ticket.Query{Status: "closed", PageSize: 50})
	if err != nil {
		t.Fatal(err)
	}
	if !equal(ids(closedPage.Items), []string{"T-6"}) {
		t.Fatalf("closed scope = %v, want [T-6]", ids(closedPage.Items))
	}
}

// TestDeleteReuseAcrossCompaction is the headline safety scenario: an old
// cursor inside the window must keep reading the ORIGINAL row after
// delete + same-id recreate + compaction + restart; once the watermark passes
// its version the cursor gets the explicit expiry error.
func TestDeleteReuseAcrossCompaction(t *testing.T) {
	st, _ := newTestStore(t, 8)
	base := int64(1_760_000_000_000)
	createTicket(t, st, "REUSE", "pending", base+1000, "OLD-ROW") // v1
	createTicket(t, st, "B", "pending", base+2000, "B")           // v2
	createTicket(t, st, "C", "pending", base+3000, "C")           // v3

	p1, err := st.List(context.Background(), ticket.Query{Status: "pending", PageSize: 2})
	if err != nil {
		t.Fatal(err)
	}
	if !equal(ids(p1.Items), []string{"C", "B"}) {
		t.Fatalf("p1 = %v", ids(p1.Items))
	}
	oldCursor := p1.NextCursor // pinned V=3, boundary B

	// Sanity: cursor at V=3 reads the old REUSE row.
	p2, err := st.List(context.Background(), ticket.Query{Cursor: oldCursor})
	if err != nil {
		t.Fatal(err)
	}
	if len(p2.Items) != 1 || p2.Items[0].ID != "REUSE" || p2.Items[0].Customer != "OLD-ROW" {
		t.Fatalf("pre-change old page wrong: %+v", p2.Items)
	}

	// v4 delete, v5 recreate same id with entirely new data.
	if _, err := st.Delete(context.Background(), "REUSE"); err != nil {
		t.Fatal(err)
	}
	createTicket(t, st, "REUSE", "pending", base+9000, "NEW-ROW") // v5

	// v6..v10 background traffic -> C=10.
	for i := 1; i <= 5; i++ {
		createTicket(t, st, fmt.Sprintf("D-%d", i), "pending", base+int64(4000+i*1000), fmt.Sprintf("d%d", i))
	}

	// Compact with K=8: W = 10-8+1 = 3, so V=3 is still the oldest retained.
	info, err := st.Compact(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if info.Watermark != 3 {
		t.Fatalf("watermark = %d, want 3", info.Watermark)
	}

	// Old cursor still valid after compaction and must read OLD row, not NEW.
	p3, err := st.List(context.Background(), ticket.Query{Cursor: oldCursor})
	if err != nil {
		t.Fatalf("old cursor after compaction: %v", err)
	}
	if len(p3.Items) != 1 || p3.Items[0].Customer != "OLD-ROW" {
		t.Fatalf("post-compaction old snapshot leaked new data: %+v", p3.Items)
	}

	// Normal restart from the compacted files.
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st, err = engine.Open(engine.Config{DataDir: st.Dir(), RetainVersions: 8, Now: func() int64 { return base }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	p4, err := st.List(context.Background(), ticket.Query{Cursor: oldCursor})
	if err != nil {
		t.Fatalf("old cursor after restart: %v", err)
	}
	if len(p4.Items) != 1 || p4.Items[0].Customer != "OLD-ROW" {
		t.Fatalf("post-restart old snapshot wrong: %+v", p4.Items)
	}

	// Push C to 16 and compact again -> W=9 > V=3: explicit expiry.
	for i := 1; i <= 6; i++ {
		createTicket(t, st, fmt.Sprintf("E-%d", i), "pending", base+int64(20000+i*1000), fmt.Sprintf("e%d", i))
	}
	info2, err := st.Compact(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if info2.Watermark != 9 {
		t.Fatalf("second watermark = %d, want 9", info2.Watermark)
	}
	_, err = st.List(context.Background(), ticket.Query{Cursor: oldCursor})
	if !errors.Is(err, ticket.ErrCursorExpired) {
		t.Fatalf("expected ErrCursorExpired, got %v", err)
	}
	// A fresh cursor in the new window works.
	fresh, err := st.List(context.Background(), ticket.Query{Status: "pending", PageSize: 5})
	if err != nil {
		t.Fatalf("fresh list after expiry: %v", err)
	}
	if len(fresh.Items) == 0 {
		t.Fatal("fresh list unexpectedly empty")
	}
}

// TestRestartWithoutCompactionKeepsCursors proves WAL-only restart preserves
// every cursor within the history.
func TestRestartWithoutCompactionKeepsCursors(t *testing.T) {
	dir := t.TempDir()
	clk := &manualClock{ms: 1_760_000_000_000}
	st, err := engine.Open(engine.Config{DataDir: dir, RetainVersions: 100, Now: clk.Now})
	if err != nil {
		t.Fatal(err)
	}
	base := clk.Now()
	for i := 1; i <= 10; i++ {
		createTicket(t, st, fmt.Sprintf("R-%02d", i), "open", base+int64(i)*1000, "")
	}
	p, err := st.List(context.Background(), ticket.Query{Status: "open", PageSize: 3})
	if err != nil {
		t.Fatal(err)
	}
	cursor := p.NextCursor
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st2, err := engine.Open(engine.Config{DataDir: dir, RetainVersions: 100, Now: clk.Now})
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()
	got := drainIDs(t, st2, cursor, "open", 3)
	if want := []string{"R-07", "R-06", "R-05", "R-04", "R-03", "R-02", "R-01"}; !equal(got, want) {
		t.Fatalf("post-restart chain = %v, want %v", got, want)
	}
}

// TestScanWorkIsBoundedAtSmallScale seeds 2000 tickets and asserts every page
// of a full chain examines only page-sized records, while a rare-status
// filter seeks its own tiny scope.
func TestScanWorkIsBoundedAtSmallScale(t *testing.T) {
	st, _ := newTestStore(t, 100000)
	const n = 2000
	base := int64(1_760_000_000_000)
	for i := 1; i <= n; i++ {
		id := fmt.Sprintf("T-%06d", i)
		status := "open"
		if i == 500 || i == 1000 || i == 1500 {
			id = map[int]string{500: "RARE-01", 1000: "RARE-02", 1500: "RARE-03"}[i]
			status = ticket.StatusManualReview
		}
		createTicket(t, st, id, status, base+int64(i)*1000, "")
	}

	const ps = 20
	// Unfiltered first page.
	first, err := st.List(context.Background(), ticket.Query{PageSize: ps})
	if err != nil {
		t.Fatal(err)
	}
	if first.Scan.EntriesExamined > int64(ps+1) {
		t.Fatalf("first unfiltered page scanned %d", first.Scan.EntriesExamined)
	}
	if got := first.Items[0].ID; got != "T-002000" {
		t.Fatalf("newest first = %s, want T-002000", got)
	}

	// Rare status: the scope has exactly 3 entries.
	rare, err := st.List(context.Background(), ticket.Query{Status: ticket.StatusManualReview, PageSize: ps})
	if err != nil {
		t.Fatal(err)
	}
	if len(rare.Items) != 3 {
		t.Fatalf("rare page items = %d, want 3", len(rare.Items))
	}
	if rare.Scan.EntriesExamined != 3 {
		t.Fatalf("rare status scanned %d records, want exactly 3 (status index seek)", rare.Scan.EntriesExamined)
	}
	rareIDsGot := []string{rare.Items[0].ID, rare.Items[1].ID, rare.Items[2].ID}
	sort.Strings(rareIDsGot)
	if !equal(rareIDsGot, []string{"RARE-01", "RARE-02", "RARE-03"}) {
		t.Fatalf("rare ids = %v", rareIDsGot)
	}

	// Full long chain: per-page scan bound and complete ordered coverage.
	var all []string
	var maxScan int64
	cur := ""
	page := 0
	for {
		p, err := st.List(context.Background(), ticket.Query{PageSize: ps, Cursor: cur})
		if err != nil {
			t.Fatalf("chain page %d: %v", page, err)
		}
		page++
		if p.Scan.EntriesExamined > int64(ps+2) {
			t.Fatalf("page %d scanned %d > %d", page, p.Scan.EntriesExamined, ps+2)
		}
		if p.Scan.EntriesExamined > maxScan {
			maxScan = p.Scan.EntriesExamined
		}
		for _, it := range p.Items {
			all = append(all, it.ID)
		}
		if p.NextCursor == "" {
			break
		}
		cur = p.NextCursor
	}
	if len(all) != n { // one ticket per loop iteration: 1997 T-* + 3 RARE-*
		t.Fatalf("chain covered %d ids, want %d", len(all), n)
	}
	// Expected descending order over the all scope: timestamps track the
	// seed index; rare tickets reuse indices 500/1000/1500 with the same
	// timestamp formula, so build the expected order from the same rule.
	wantOrder := make([]string, 0, n+3)
	for i := n; i >= 1; i-- {
		switch i {
		case 500:
			wantOrder = append(wantOrder, "RARE-01")
		case 1000:
			wantOrder = append(wantOrder, "RARE-02")
		case 1500:
			wantOrder = append(wantOrder, "RARE-03")
		default:
			wantOrder = append(wantOrder, fmt.Sprintf("T-%06d", i))
		}
	}
	if !equal(all, wantOrder) {
		for i := 0; i < len(all) && i < len(wantOrder); i++ {
			if all[i] != wantOrder[i] {
				t.Fatalf("chain order mismatch at %d: got %s want %s (maxScan=%d)", i, all[i], wantOrder[i], maxScan)
				break
			}
		}
	}
	t.Logf("small-scale chain: %d pages, max per-page scan=%d", page, maxScan)
}

// TestConcurrentWritesAndReads exercises the mutex/RLock paths under
// concurrent agents; run with -race in CI when a C toolchain is available.
func TestConcurrentWritesAndReads(t *testing.T) {
	st, _ := newTestStore(t, 100000)
	ctx := context.Background()
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 25; i++ {
				id := fmt.Sprintf("G%d-%03d", g, i)
				if _, err := st.Create(ctx, ticket.CreateInput{ID: id, Status: "open", UpdatedAt: 1_760_000_000_000 + int64(g*1000+i)}); err != nil {
					t.Errorf("concurrent create %s: %v", id, err)
					return
				}
				if i%3 == 0 {
					st2 := "closed"
					if _, err := st.Update(ctx, id, ticket.UpdateInput{Status: &st2}); err != nil {
						t.Errorf("concurrent update %s: %v", id, err)
						return
					}
				}
				if _, err := st.List(ctx, ticket.Query{PageSize: 10}); err != nil {
					t.Errorf("concurrent list: %v", err)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	stats := st.Stats()
	if stats.LiveTickets != 200 {
		t.Fatalf("live tickets = %d, want 200", stats.LiveTickets)
	}
}

func ids(items []ticket.Ticket) []string {
	out := make([]string, len(items))
	for i, it := range items {
		out[i] = it.ID
	}
	return out
}

func equal(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func contains(xs []string, x string) bool {
	for _, v := range xs {
		if v == x {
			return true
		}
	}
	return false
}

func strPtr(s string) *string { return &s }

func pagesEqual(a, b ticket.Page) bool {
	if !equal(ids(a.Items), ids(b.Items)) {
		return false
	}
	if a.NextCursor != b.NextCursor || a.HasMore != b.HasMore || a.SnapshotVersion != b.SnapshotVersion {
		return false
	}
	for i := range a.Items {
		if a.Items[i] != b.Items[i] {
			return false
		}
	}
	return true
}
