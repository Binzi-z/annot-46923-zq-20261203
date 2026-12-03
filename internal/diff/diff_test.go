// Package diff_test runs a deterministic randomized differential campaign
// between the real versioned engine and the small-scale full-copy reference
// model. It interleaves the exact scenario family from the task: many tickets
// at the same moment, typical updates (time bumps and cross-status moves),
// deletes, same-id rebuilds, browsed cursor chains captured at various
// versions, process restarts and compaction across retention boundaries.
// Every page of every surviving cursor chain is compared item-by-item.
package diff_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"testing"

	"example.com/service-pilot/s04/internal/engine"
	"example.com/service-pilot/s04/internal/refmodel"
	"example.com/service-pilot/s04/internal/ticket"
)

const diffRetain = 6

var diffStatuses = []string{
	ticket.StatusOpen,
	ticket.StatusInProgress,
	ticket.StatusPending,
	ticket.StatusReturned,
	ticket.StatusExchanged,
	ticket.StatusClosed,
	ticket.StatusManualReview,
}

type diffClock struct{ ms int64 }

func (c *diffClock) Now() int64 { return c.ms }
func (c *diffClock) tick(r *rand.Rand) {
	c.ms += int64(1+r.Intn(40)) * 1000 // distinct, deterministic millis
}

type captured struct {
	label  string
	token  string
	status string
	ps     int
}

type world struct {
	t        *testing.T
	ctx      context.Context
	dir      string
	clk      *diffClock
	eng      *engine.Store
	ref      *refmodel.Store
	rng      *rand.Rand
	seq      int
	live     map[string]bool
	deleted  []string
	captured []captured
	expired  int
}

func newWorld(t *testing.T, seed int64) *world {
	t.Helper()
	dir := t.TempDir()
	clk := &diffClock{ms: 1_760_000_000_000}
	w := &world{
		t:    t,
		ctx:  context.Background(),
		dir:  dir,
		clk:  clk,
		ref:  refmodel.New(clk.Now, nil),
		rng:  rand.New(rand.NewSource(seed)),
		live: map[string]bool{},
	}
	eng, err := engine.Open(engine.Config{DataDir: dir, RetainVersions: diffRetain, Now: clk.Now})
	if err != nil {
		t.Fatalf("open engine: %v", err)
	}
	w.eng = eng
	// Close through w.eng so stores replaced by restart() are still closed
	// (matters on Windows, where open handles block TempDir removal).
	t.Cleanup(func() { _ = w.eng.Close() })
	return w
}

func (w *world) restart() {
	w.t.Helper()
	if err := w.eng.Close(); err != nil {
		w.t.Fatalf("close for restart: %v", err)
	}
	eng, err := engine.Open(engine.Config{DataDir: w.dir, RetainVersions: diffRetain, Now: w.clk.Now})
	if err != nil {
		w.t.Fatalf("reopen after restart: %v", err)
	}
	w.eng = eng
}

func (w *world) compact() {
	w.t.Helper()
	info, err := w.eng.Compact(w.ctx)
	if err != nil {
		w.t.Fatalf("compact: %v", err)
	}
	w.t.Logf("compact watermark=v%d snapshot=%d retained=%d (engine version v%d)",
		info.Watermark, info.SnapshotTickets, info.RetainedCommits, w.eng.Stats().Version)
}

func (w *world) newID(prefix string) string {
	w.seq++
	return fmt.Sprintf("%s-%04d", prefix, w.seq)
}

// pairedCreate applies the same input to both stores and checks parity.
func (w *world) pairedCreate(in ticket.CreateInput) ticket.Ticket {
	w.t.Helper()
	et, err := w.eng.Create(w.ctx, in)
	if err != nil {
		w.t.Fatalf("engine create %s: %v", in.ID, err)
	}
	rt, err := w.ref.Create(w.ctx, in)
	if err != nil {
		w.t.Fatalf("ref create %s: %v", in.ID, err)
	}
	if et != rt {
		w.t.Fatalf("create parity mismatch %s:\n engine=%+v\n ref=%+v", in.ID, et, rt)
	}
	w.live[in.ID] = true
	return et
}

func (w *world) randomCreate() {
	w.clk.tick(w.rng)
	id := w.newID("W")
	ts := w.clk.Now()
	status := diffStatuses[w.rng.Intn(len(diffStatuses))]
	w.pairedCreate(ticket.CreateInput{
		ID: id, Kind: ticket.KindReturn, Status: status,
		Customer: fmt.Sprintf("客户%d", w.seq), Reason: "差分随机单",
		AmountCent: int64(w.rng.Intn(50000)),
		CreatedAt:  ts, UpdatedAt: ts,
	})
}

func (w *world) recreateDeleted() {
	if len(w.deleted) == 0 {
		w.randomCreate()
		return
	}
	// Pick a deleted id (prefer the most recently deleted to exercise reuse).
	idx := w.rng.Intn(len(w.deleted))
	id := w.deleted[idx]
	w.deleted = append(w.deleted[:idx], w.deleted[idx+1:]...)
	w.clk.tick(w.rng)
	ts := w.clk.Now()
	status := diffStatuses[w.rng.Intn(len(diffStatuses))]
	w.pairedCreate(ticket.CreateInput{
		ID: id, Kind: ticket.KindExchange, Status: status,
		Customer: "重建-" + id, Reason: "删除后同 ID 重建",
		AmountCent: 12345, CreatedAt: ts, UpdatedAt: ts,
	})
}

func (w *world) randomUpdate() {
	if len(w.live) == 0 {
		w.randomCreate()
		return
	}
	liveIDs := make([]string, 0, len(w.live))
	for k := range w.live {
		liveIDs = append(liveIDs, k)
	}
	id := liveIDs[w.rng.Intn(len(liveIDs))]

	w.clk.tick(w.rng) // both stores stamp the same fixed clock value
	upd := ticket.UpdateInput{}
	switch w.rng.Intn(4) {
	case 0, 1: // cross-status move (most common "other agent" action)
		st := diffStatuses[w.rng.Intn(len(diffStatuses))]
		upd.Status = &st
	case 2:
		c := fmt.Sprintf("改客户-%d", w.seq)
		upd.Customer = &c
	case 3:
		amt := int64(w.rng.Intn(99999))
		upd.AmountCent = &amt
	}
	et, err := w.eng.Update(w.ctx, id, upd)
	if err != nil {
		w.t.Fatalf("engine update %s: %v", id, err)
	}
	rt, err := w.ref.Update(w.ctx, id, upd)
	if err != nil {
		w.t.Fatalf("ref update %s: %v", id, err)
	}
	if et != rt {
		w.t.Fatalf("update parity mismatch %s:\n engine=%+v\n ref=%+v", id, et, rt)
	}
}

func (w *world) randomDelete() {
	if len(w.live) == 0 {
		w.randomCreate()
		return
	}
	liveIDs := make([]string, 0, len(w.live))
	for k := range w.live {
		liveIDs = append(liveIDs, k)
	}
	id := liveIDs[w.rng.Intn(len(liveIDs))]
	v1, err := w.eng.Delete(w.ctx, id)
	if err != nil {
		w.t.Fatalf("engine delete %s: %v", id, err)
	}
	v2, err := w.ref.Delete(w.ctx, id)
	if err != nil || v1 != v2 {
		w.t.Fatalf("ref delete %s: v=%d/%d err=%v", id, v1, v2, err)
	}
	delete(w.live, id)
	w.deleted = append(w.deleted, id)
}

// browse opens a fresh first page, checks parity immediately and captures a
// cursor (sometimes the first next-cursor, sometimes one page deeper).
func (w *world) browse(label string) {
	status := ""
	if w.rng.Intn(2) == 0 {
		status = diffStatuses[w.rng.Intn(len(diffStatuses))]
	}
	ps := 1 + w.rng.Intn(5)
	q := ticket.Query{Status: status, PageSize: ps}
	ep, err := w.eng.List(w.ctx, q)
	if err != nil {
		w.t.Fatalf("browse engine %s: %v", label, err)
	}
	rp, err := w.ref.List(w.ctx, q)
	if err != nil {
		w.t.Fatalf("browse ref %s: %v", label, err)
	}
	if !pagesMatch(w.t, label+" first", ep, rp) {
		w.t.FailNow()
	}
	token := ep.NextCursor
	if token == "" {
		return // empty/full single page: nothing to chain
	}
	// Sometimes advance one page and capture the deeper cursor.
	if w.rng.Intn(2) == 0 {
		deep, err := w.eng.List(w.ctx, ticket.Query{Cursor: token})
		if err != nil {
			w.t.Fatalf("browse deep %s: %v", label, err)
		}
		rd, err := w.ref.List(w.ctx, ticket.Query{Cursor: token})
		if err != nil {
			w.t.Fatalf("browse deep ref %s: %v", label, err)
		}
		if !pagesMatch(w.t, label+" deep", deep, rd) {
			w.t.FailNow()
		}
		if deep.NextCursor != "" {
			token = deep.NextCursor
		}
	}
	w.captured = append(w.captured, captured{label: label, token: token, status: status, ps: ps})
}

// recheckCaptured replays every captured cursor chain against both stores.
// Expired engine cursors must be classified; the oracle still answers them.
func (w *world) recheckCaptured(phase string) {
	w.t.Helper()
	for i, c := range w.captured {
		cur := c.token
		pageNo := 0
		for {
			pageNo++
			ep, err := w.eng.List(w.ctx, ticket.Query{Cursor: cur})
			if err != nil {
				if errors.Is(err, ticket.ErrCursorExpired) {
					w.expired++
					// Oracle keeps full history: it must still serve the page.
					rp, rerr := w.ref.List(w.ctx, ticket.Query{Cursor: cur})
					if rerr != nil {
						w.t.Errorf("[%s] captured#%d %s: ref should still serve expired-via-engine cursor: %v", phase, i, c.label, rerr)
					} else if len(rp.Items) == 0 && !rp.HasMore {
						// A boundary cursor can legitimately sit at chain end;
						// the first captured token is always a real boundary
						// with at least one following row at capture time.
					}
					break
				}
				w.t.Fatalf("[%s] captured#%d %s unexpected engine error: %v", phase, i, c.label, err)
			}
			rp, rerr := w.ref.List(w.ctx, ticket.Query{Cursor: cur})
			if rerr != nil {
				w.t.Fatalf("[%s] captured#%d %s ref error: %v", phase, i, c.label, rerr)
			}
			if !pagesMatch(w.t, fmt.Sprintf("[%s] captured#%d %s page%d", phase, i, c.label, pageNo), ep, rp) {
				w.t.FailNow()
			}
			if ep.NextCursor == "" {
				break
			}
			cur = ep.NextCursor
			if pageNo > 200 {
				w.t.Fatalf("captured chain did not terminate: %s", c.label)
			}
		}
	}
}

// compareFreshChains pages complete fresh snapshots for several filters and
// compares engine vs reference at the same current version.
func (w *world) compareFreshChains(phase string) {
	w.t.Helper()
	filters := append([]string{""}, diffStatuses...)
	for _, status := range filters {
		ps := 3
		cur := ""
		pageNo := 0
		for {
			pageNo++
			q := ticket.Query{Status: status, PageSize: ps}
			if cur != "" {
				q.Cursor = cur
			}
			ep, err := w.eng.List(w.ctx, q)
			if err != nil {
				w.t.Fatalf("[%s] fresh chain status=%q page%d engine: %v", phase, status, pageNo, err)
			}
			rp, err := w.ref.List(w.ctx, q)
			if err != nil {
				w.t.Fatalf("[%s] fresh chain status=%q page%d ref: %v", phase, status, pageNo, err)
			}
			if !pagesMatch(w.t, fmt.Sprintf("[%s] fresh status=%q page%d", phase, status, pageNo), ep, rp) {
				w.t.FailNow()
			}
			if ep.NextCursor == "" {
				break
			}
			cur = ep.NextCursor
			if pageNo > 500 {
				w.t.Fatal("fresh chain too long")
			}
		}
	}
}

func pagesMatch(t *testing.T, label string, a, b ticket.Page) bool {
	t.Helper()
	if a.SnapshotVersion != b.SnapshotVersion {
		t.Errorf("%s: snapshot version engine=%d ref=%d", label, a.SnapshotVersion, b.SnapshotVersion)
		return false
	}
	if a.NextCursor != b.NextCursor {
		t.Errorf("%s: cursor mismatch\n engine=%s\n ref  =%s", label, a.NextCursor, b.NextCursor)
		return false
	}
	if a.HasMore != b.HasMore || a.PageSize != b.PageSize || a.Status != b.Status {
		t.Errorf("%s: page meta mismatch eng=%+v ref=%+v", label, a, b)
		return false
	}
	if len(a.Items) != len(b.Items) {
		t.Errorf("%s: item count engine=%d ref=%d", label, len(a.Items), len(b.Items))
		return false
	}
	for i := range a.Items {
		if a.Items[i] != b.Items[i] {
			t.Errorf("%s: item[%d] mismatch\n engine=%+v\n ref  =%+v", label, i, a.Items[i], b.Items[i])
			return false
		}
	}
	return true
}

// TestDifferentialRandomCampaign is the main broad parity test.
func TestDifferentialRandomCampaign(t *testing.T) {
	w := newWorld(t, 20261204)

	// Deterministic same-moment seed: shared timestamps exercise the id
	// tiebreak and many rows per status.
	seedTS := int64(1_761_984_000_000)
	for i := 1; i <= 12; i++ {
		status := diffStatuses[i%len(diffStatuses)]
		w.pairedCreate(ticket.CreateInput{
			ID: fmt.Sprintf("SAME-%02d", i), Kind: ticket.KindReturn, Status: status,
			Customer: "同时刻", UpdatedAt: seedTS, CreatedAt: seedTS,
		})
	}
	w.browse("seed-all")
	w.browse("seed-open")

	const steps = 180
	for step := 1; step <= steps; step++ {
		switch w.rng.Intn(10) {
		case 0, 1, 2, 3:
			w.randomCreate()
		case 4:
			w.recreateDeleted()
		case 5, 6:
			w.randomUpdate()
		case 7:
			w.randomDelete()
		case 8, 9:
			w.browse(fmt.Sprintf("step-%d", step))
		}

		if step%20 == 0 {
			w.compact()
			w.recheckCaptured(fmt.Sprintf("after-compact-%d", step))
		}
		if step == 60 || step == 130 {
			w.restart()
			w.recheckCaptured(fmt.Sprintf("after-restart-%d", step))
		}
	}

	// Final verification: fresh full chains at the same current version for
	// every filter, plus every captured cursor after a final compaction +
	// restart.
	w.compact()
	w.restart()
	w.compareFreshChains("final")
	w.recheckCaptured("final")

	st := w.eng.Stats()
	t.Logf("campaign done: steps=%d live=%d engineVersion=v%d oldest=v%d captured=%d expired-classified=%d",
		steps, st.LiveTickets, st.Version, st.OldestVersion, len(w.captured), w.expired)
	if w.expired == 0 {
		t.Log("note: no captured cursor crossed the retention boundary (random schedule)")
	}
}

// TestDifferentialScriptedReuseRestartCompaction is a small deterministic
// companion that guarantees the delete-rebuild-restart-compact sequence is
// compared with the oracle even if the random campaign schedule shifts.
func TestDifferentialScriptedReuseRestartCompaction(t *testing.T) {
	w := newWorld(t, 7)
	ts := int64(1_760_000_000_000)
	w.pairedCreate(ticket.CreateInput{ID: "K-1", Status: "open", Customer: "old1", UpdatedAt: ts, CreatedAt: ts})
	w.pairedCreate(ticket.CreateInput{ID: "K-2", Status: "open", Customer: "old2", UpdatedAt: ts + 1000, CreatedAt: ts + 1000})
	w.pairedCreate(ticket.CreateInput{ID: "K-3", Status: "closed", Customer: "old3", UpdatedAt: ts + 2000, CreatedAt: ts + 2000})

	first, err := w.eng.List(w.ctx, ticket.Query{Status: "open", PageSize: 1})
	if err != nil {
		t.Fatal(err)
	}
	rf, err := w.ref.List(w.ctx, ticket.Query{Status: "open", PageSize: 1})
	if err != nil {
		t.Fatal(err)
	}
	if !pagesMatch(t, "scripted first", first, rf) {
		t.FailNow()
	}
	oldCursor := first.NextCursor // V=2? seed versions: K-1 v1, K-2 v2, K-3 v3; open filter page1 ps1 -> [K-2] (ts+1000) cursor boundary K-2 at V=3

	// remove K-2, recreate same id with new identity.
	if _, err := w.eng.Delete(w.ctx, "K-2"); err != nil {
		t.Fatal(err)
	}
	if _, err := w.ref.Delete(w.ctx, "K-2"); err != nil {
		t.Fatal(err)
	}
	delete(w.live, "K-2")
	w.deleted = append(w.deleted, "K-2")
	w.clk.ms += 9_000_000
	rebuildTS := w.clk.Now()
	w.pairedCreate(ticket.CreateInput{
		ID: "K-2", Status: "open", Customer: "K2-NEW", Kind: ticket.KindExchange,
		UpdatedAt: rebuildTS, CreatedAt: rebuildTS,
	})

	w.restart()
	w.recheckCaptured("scripted-after-restart")

	// Force enough traffic + compaction to expire the V=3 cursor (K=6).
	for i := 0; i < 12; i++ {
		w.randomCreate()
	}
	w.compact()
	w.restart()

	// The old cursor must now be expired on the engine but the oracle still
	// returns the frozen V=3 page ([K-1] after boundary K-2? Actually the
	// cursor boundary is K-2 itself, so the next page at V=3 is... the
	// boundary token from page1 (items=[K-2], boundary K-2) returns rows AFTER
	// K-2 in open order at V=3: K-1 (ts base) -> [K-1] with customer old1).
	_, err = w.eng.List(w.ctx, ticket.Query{Cursor: oldCursor})
	if !errors.Is(err, ticket.ErrCursorExpired) {
		t.Fatalf("expected expired, got %v", err)
	}
	rp, err := w.ref.List(w.ctx, ticket.Query{Cursor: oldCursor})
	if err != nil {
		t.Fatalf("ref should serve frozen cursor: %v", err)
	}
	if len(rp.Items) != 1 || rp.Items[0].ID != "K-1" || rp.Items[0].Customer != "old1" {
		t.Fatalf("oracle frozen page wrong: %+v", rp.Items)
	}

	// A cursor captured at the final current version must parity-match.
	w.browse("scripted-final")
	w.recheckCaptured("scripted-final")
	w.compareFreshChains("scripted-final")
}
