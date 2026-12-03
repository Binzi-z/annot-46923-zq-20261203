// Package refmodel is the small-scale full-copy reference oracle used by the
// differential tests. After every committed operation it keeps a complete
// deep copy of the ticket map at that logical version. Listing at a cursor's
// pinned version therefore answers from the exact full table as it existed
// then — the straightforward, obviously-correct semantics the versioned engine
// must match page by page.
//
// It is deliberately O(table) per page and only used on small inputs; the
// 100k scale evidence exercises the real engine's bounded scans instead.
package refmodel

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"example.com/service-pilot/s04/internal/ticket"
)

// Store is the full-copy reference implementation of ticket.Store.
type Store struct {
	mu    sync.Mutex
	now   func() int64
	newID func() string
	seq   int64 // fallback id sequence

	version int64
	live    map[string]ticket.Ticket
	// snaps[v] is the complete live map after committing version v.
	snaps map[int64]map[string]ticket.Ticket
}

var _ ticket.Store = (*Store)(nil)

// New creates a reference store. now and newID may be nil (real clock /
// generated ids); tests inject shared deterministic clocks/generators so the
// engine and the oracle stamp identical values.
func New(now func() int64, newID func() string) *Store {
	if now == nil {
		now = func() int64 { return 0 } // tests always inject; zero is only used if caller omits timestamps
	}
	r := &Store{
		now:   now,
		newID: newID,
		live:  make(map[string]ticket.Ticket),
		snaps: make(map[int64]map[string]ticket.Ticket),
	}
	r.snaps[0] = cloneMap(r.live)
	return r
}

func cloneMap(in map[string]ticket.Ticket) map[string]ticket.Ticket {
	out := make(map[string]ticket.Ticket, len(in))
	for k, v := range in {
		out[k] = v // Ticket contains only scalar/string fields
	}
	return out
}

func (r *Store) snapshot(v int64) (map[string]ticket.Ticket, bool) {
	snap, ok := r.snaps[v]
	return snap, ok
}

// SnapshotAt exposes the full copied view at version v for assertions.
func (r *Store) SnapshotAt(v int64) map[string]ticket.Ticket {
	r.mu.Lock()
	defer r.mu.Unlock()
	return cloneMap(r.snaps[v])
}

func (r *Store) commitLocked() {
	r.version++
	r.snaps[r.version] = cloneMap(r.live)
}

// Create implements ticket.Store.
func (r *Store) Create(_ context.Context, in ticket.CreateInput) (ticket.Ticket, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	id := strings.TrimSpace(in.ID)
	if id == "" {
		if r.newID != nil {
			id = r.newID()
		} else {
			n := atomic.AddInt64(&r.seq, 1)
			id = fmt.Sprintf("REF-%06d", n)
		}
	}
	if _, exists := r.live[id]; exists {
		return ticket.Ticket{}, fmt.Errorf("%w: id %q", ticket.ErrAlreadyExists, id)
	}
	now := r.now()
	t := ticket.Ticket{
		ID:         id,
		Kind:       in.Kind,
		Status:     in.Status,
		Customer:   in.Customer,
		Reason:     in.Reason,
		AmountCent: in.AmountCent,
		CreatedAt:  in.CreatedAt,
		UpdatedAt:  in.UpdatedAt,
	}
	if t.Kind == "" {
		t.Kind = ticket.KindReturn
	}
	if t.CreatedAt <= 0 {
		t.CreatedAt = now
	}
	if t.UpdatedAt <= 0 {
		t.UpdatedAt = now
	}
	r.live[id] = t
	r.commitLocked()
	return t, nil
}

// Get implements ticket.Store.
func (r *Store) Get(_ context.Context, id string) (ticket.Ticket, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	t, ok := r.live[id]
	if !ok {
		return ticket.Ticket{}, fmt.Errorf("%w: %q", ticket.ErrNotFound, id)
	}
	return t, nil
}

// Update implements ticket.Store.
func (r *Store) Update(_ context.Context, id string, in ticket.UpdateInput) (ticket.Ticket, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	old, ok := r.live[id]
	if !ok {
		return ticket.Ticket{}, fmt.Errorf("%w: %q", ticket.ErrNotFound, id)
	}
	t := old
	if in.Kind != nil {
		t.Kind = *in.Kind
	}
	if in.Status != nil {
		t.Status = *in.Status
	}
	if in.Customer != nil {
		t.Customer = *in.Customer
	}
	if in.Reason != nil {
		t.Reason = *in.Reason
	}
	if in.AmountCent != nil {
		t.AmountCent = *in.AmountCent
	}
	t.UpdatedAt = r.now()
	r.live[id] = t
	r.commitLocked()
	return t, nil
}

// Delete implements ticket.Store.
func (r *Store) Delete(_ context.Context, id string) (int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.live[id]; !ok {
		return 0, fmt.Errorf("%w: %q", ticket.ErrNotFound, id)
	}
	delete(r.live, id)
	r.commitLocked()
	return r.version, nil
}

// List implements ticket.Store with the same cursor codec and keyset
// semantics as the engine, but scans the complete pinned full-copy snapshot.
func (r *Store) List(_ context.Context, q ticket.Query) (ticket.Page, error) {
	pageSize, err := ticket.NormalizePageSize(q.PageSize)
	if err != nil {
		return ticket.Page{}, err
	}
	var c ticket.Cursor
	hasCursor := strings.TrimSpace(q.Cursor) != ""
	if hasCursor {
		c, err = ticket.DecodeCursor(q.Cursor)
		if err != nil {
			return ticket.Page{}, err
		}
		pageSize = c.PageSize
	} else {
		c = ticket.Cursor{Status: strings.TrimSpace(q.Status), PageSize: pageSize, Sort: ticket.SortKey}
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if !hasCursor {
		c.Version = r.version
	}
	snap, ok := r.snaps[c.Version]
	if !ok {
		return ticket.Page{}, fmt.Errorf("%w: reference has no snapshot v%d", ticket.ErrCursorInvalid, c.Version)
	}

	rows := make([]ticket.Ticket, 0, len(snap))
	for _, t := range snap {
		if c.Status != "" && t.Status != c.Status {
			continue
		}
		rows = append(rows, t)
	}
	sort.Slice(rows, func(i, j int) bool {
		return ticket.CompareOrder(rows[i].UpdatedAt, rows[i].ID, rows[j].UpdatedAt, rows[j].ID) < 0
	})

	// Keyset continuation after the boundary tuple.
	if c.HasBoundary {
		filtered := rows[:0:0]
		for _, t := range rows {
			if ticket.CompareOrder(t.UpdatedAt, t.ID, c.BoundaryUpdatedAt, c.BoundaryID) > 0 {
				filtered = append(filtered, t)
			}
		}
		rows = filtered
	}

	examined := int64(len(snap)) // the oracle walks the whole copied table
	hasMore := len(rows) > pageSize
	items := rows
	if hasMore {
		items = rows[:pageSize]
	}
	if items == nil {
		items = []ticket.Ticket{}
	}
	page := ticket.Page{
		Items:           items,
		HasMore:         hasMore,
		SnapshotVersion: c.Version,
		PageSize:        pageSize,
		Status:          c.Status,
		Sort:            ticket.SortKey,
		Scan: ticket.ScanStats{
			EntriesExamined: examined,
			IndexScope:      scopeLabel(c.Status),
			SnapshotVersion: c.Version,
			Returned:        len(items),
		},
	}
	if hasMore {
		last := items[len(items)-1]
		c.HasBoundary = true
		c.BoundaryUpdatedAt = last.UpdatedAt
		c.BoundaryID = last.ID
		next, err := ticket.EncodeCursor(c)
		if err != nil {
			return ticket.Page{}, err
		}
		page.NextCursor = next
	}
	return page, nil
}

// Stats implements ticket.Store.
func (r *Store) Stats() ticket.Stats {
	r.mu.Lock()
	defer r.mu.Unlock()
	return ticket.Stats{Version: r.version, OldestVersion: 1, RetainVersions: -1, LiveTickets: int64(len(r.live))}
}

// Compact is a no-op for the oracle (it retains every version).
func (r *Store) Compact(context.Context) (ticket.CompactInfo, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return ticket.CompactInfo{Watermark: 1, SnapshotTickets: len(r.live)}, nil
}

// Close implements ticket.Store.
func (r *Store) Close() error { return nil }

func scopeLabel(scope string) string {
	if scope == "" {
		return "all"
	}
	return "status:" + scope
}
