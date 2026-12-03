// Package engine implements the local-file, versioned, snapshot-isolated
// ticket store.
//
// # Architecture overview
//
// Every successful Create/Update/Delete commits exactly one new logical
// version. The commit is appended as a framed JSON record to commits.log
// (the write-ahead history) and applied to in-memory versioned ordered
// indexes.
//
// For every status scope (plus the "" unfiltered scope) the index is a
// skip list of physical, version-stamped entries. Each ticket state has an
// interval [Birth, Death) of snapshot versions during which that exact state
// is the ticket's position in the ordering. A list at snapshot V seeks to the
// cursor boundary in the relevant scope and walks forward, counting every
// physical record examined. The page therefore costs O(log n + examined)
// where examined is page-sized plus only the version-group/boundary records
// crossed — never a full-table copy.
//
// Compaction keeps the last RetainVersions logical versions: it materializes
// the complete view at watermark W = C-K+1 into snapshot.dat, rewrites
// commits.log to the frames with version > W and rebuilds the indexes from
// those two files. Cursors pinned at V < W are rejected with
// ticket.ErrCursorExpired. Because the snapshot is a real W-view (and the
// retained log carries delete/recreate intervals), deleting an id and later
// recreating it can never make an old snapshot read the new row.
package engine

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"example.com/service-pilot/s04/internal/ticket"
)

// formatName is written into snapshot/meta files for forward compatibility.
const formatName = "ticketpager-store-v1"

// Config configures a Store opened with Open.
type Config struct {
	// DataDir is the workspace-local directory holding meta.json,
	// commits.log and snapshot.dat.
	DataDir string
	// RetainVersions is the retention window measured in committed logical
	// versions. A cursor is valid while its pinned version is >= the current
	// compaction watermark W = C-RetainVersions+1.
	RetainVersions int
	// Now returns the current Unix-milli clock. Tests inject a deterministic
	// clock; nil uses time.Now.
	Now func() int64
	// NewID generates ids for Create requests that omit id. Tests inject a
	// deterministic generator; nil uses a time+counter generator.
	NewID func() string
	// AutoCompact enables hysteresis-triggered compaction on the commit path
	// (every RetainVersions commits after the previous compaction). Explicit
	// Compact calls are always available.
	AutoCompact bool
}

// Store is the concrete ticket.Store implementation.
type Store struct {
	cfg Config
	dir string

	mu sync.RWMutex

	version int64 // last committed logical version
	oldest  int64 // oldest version guaranteed servable from current files

	live   map[string]ticket.Ticket // current row per id
	scopes map[string]*skipList     // scope key -> ordered versioned index
	open   map[string]*indexEntry   // scope+"\x00"+id -> open interval entry

	commitsPath string
	logFile     *os.File

	closed         bool
	lastCompactErr error
}

var _ ticket.Store = (*Store)(nil)

var defaultIDSequence int64

func defaultNewID() string {
	n := atomic.AddInt64(&defaultIDSequence, 1)
	return fmt.Sprintf("T-%d-%06d", time.Now().UnixMilli(), n)
}

func seedForScope(scope string) int64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(scope))
	return int64(h.Sum64())
}

func openKey(scope, id string) string { return scope + "\x00" + id }

func withDefaults(cfg Config) Config {
	if cfg.DataDir == "" {
		cfg.DataDir = "local-state"
	}
	if cfg.RetainVersions <= 0 {
		cfg.RetainVersions = 64
	}
	if cfg.Now == nil {
		cfg.Now = func() int64 { return time.Now().UnixMilli() }
	}
	if cfg.NewID == nil {
		cfg.NewID = defaultNewID
	}
	return cfg
}

// Open opens (or creates) the store in cfg.DataDir and rebuilds all indexes
// from snapshot.dat + commits.log.
func Open(cfg Config) (*Store, error) {
	cfg = withDefaults(cfg)
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, fmt.Errorf("create data dir %q: %w", cfg.DataDir, err)
	}
	s := &Store{
		cfg:    cfg,
		dir:    cfg.DataDir,
		live:   make(map[string]ticket.Ticket),
		scopes: make(map[string]*skipList),
		open:   make(map[string]*indexEntry),
	}
	s.scopes[""] = newSkipList(seedForScope(""))
	s.commitsPath = filepath.Join(cfg.DataDir, commitsFileName)

	if err := s.loadFromDisk(); err != nil {
		return nil, err
	}

	lf, err := os.OpenFile(s.commitsPath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open commit log: %w", err)
	}
	s.logFile = lf

	// Meta is advisory: version/watermark are derivable from the snapshot and
	// WAL, but writing it makes ops inspection and future upgrades easy.
	_ = writeMetaAtomic(s.dir, s.metaData())
	return s, nil
}

func (s *Store) loadFromDisk() error {
	snapPath := filepath.Join(s.dir, snapshotFileName)
	if _, err := os.Stat(snapPath); err == nil {
		snap, err := readSnapshot(snapPath)
		if err != nil {
			return err
		}
		if snap.Format != formatName {
			return fmt.Errorf("unsupported snapshot format %q", snap.Format)
		}
		s.oldest = snap.Watermark
		s.version = snap.Watermark
		for i := range snap.Tickets {
			s.applyBase(snap.Tickets[i], snap.Watermark)
		}
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("read snapshot: %w", err)
	}

	frames, err := readFrames(s.commitsPath)
	if err != nil {
		return err
	}
	for _, fr := range frames {
		if err := s.applyFrame(fr); err != nil {
			return fmt.Errorf("replay version %d (%s): %w", fr.Version, fr.Op, err)
		}
		if fr.Version > s.version {
			s.version = fr.Version
		}
	}
	if s.version > 0 && s.oldest == 0 {
		s.oldest = 1 // no snapshot: the full WAL covers versions 1..version
	}
	return nil
}

// applyBase installs a ticket from a compaction snapshot at watermark W.
// Base entries are stamped Birth=W: their intervals cover every retained
// snapshot V >= W until the first replayed delta supersedes them.
func (s *Store) applyBase(t ticket.Ticket, w int64) {
	s.live[t.ID] = t
	s.insertEntries(t, w)
}

// applyFrame applies one committed record to the in-memory indexes. It is
// used both for the live commit path and for WAL replay/rebuild.
func (s *Store) applyFrame(fr walFrame) error {
	switch fr.Op {
	case opUpsert:
		if fr.Ticket == nil {
			return errors.New("upsert frame is missing ticket payload")
		}
		t := *fr.Ticket
		if old, ok := s.live[t.ID]; ok {
			s.closeEntries(old.ID, old.Status, fr.Version)
			if old.Status != t.Status {
				delete(s.open, openKey(old.Status, old.ID))
			}
		}
		s.live[t.ID] = t
		s.insertEntries(t, fr.Version)
	case opDelete:
		if fr.ID == "" {
			return errors.New("delete frame is missing id")
		}
		if old, ok := s.live[fr.ID]; ok {
			s.closeEntries(old.ID, old.Status, fr.Version)
			delete(s.open, openKey("", fr.ID))
			if old.Status != "" {
				delete(s.open, openKey(old.Status, fr.ID))
			}
			delete(s.live, fr.ID)
		} else {
			// Defensive: a delete for an id with no current row still closes
			// any open interval (e.g. rebuild edge cases).
			s.closeEntriesByID(fr.ID, fr.Version)
		}
	default:
		return fmt.Errorf("unknown commit op %q", fr.Op)
	}
	return nil
}

// closeEntries marks the open all-scope and status-scope intervals of a
// ticket as ended at version v.
func (s *Store) closeEntries(id, status string, v int64) {
	if e := s.open[openKey("", id)]; e != nil && e.Death == 0 {
		e.Death = v
	}
	if status != "" {
		if e := s.open[openKey(status, id)]; e != nil && e.Death == 0 {
			e.Death = v
		}
	}
}

func (s *Store) closeEntriesByID(id string, v int64) {
	for k, e := range s.open {
		if strings.HasSuffix(k, "\x00"+id) && e.Death == 0 {
			e.Death = v
		}
	}
}

// insertEntries adds version-stamped records to the unfiltered scope and the
// ticket's current status scope and registers them as the open intervals.
func (s *Store) insertEntries(t ticket.Ticket, v int64) {
	for _, scope := range []string{"", t.Status} {
		sl := s.scopes[scope]
		if sl == nil {
			sl = newSkipList(seedForScope(scope))
			s.scopes[scope] = sl
		}
		e := &indexEntry{
			Scope:  scope,
			Ord:    makeOrd(t.UpdatedAt, t.ID, v),
			Rank:   ticket.Rank(t.UpdatedAt),
			ID:     t.ID,
			Birth:  v,
			Ticket: t,
		}
		sl.insert(e.Ord, e)
		s.open[openKey(scope, t.ID)] = e
	}
}

// commitLocked appends a frame to the WAL and applies it to memory. The
// caller must hold s.mu (write lock).
func (s *Store) commitLocked(fr walFrame) error {
	if s.logFile == nil {
		return ticket.ErrClosed
	}
	frame, err := encodeFrameJSON(fr)
	if err != nil {
		return err
	}
	if _, err := s.logFile.Write(frame); err != nil {
		return fmt.Errorf("append commit log: %w", err)
	}
	if err := s.applyFrame(fr); err != nil {
		return err
	}
	s.version = fr.Version
	if s.oldest == 0 {
		s.oldest = 1
	}
	if s.cfg.AutoCompact {
		if s.version-s.oldest >= int64(s.cfg.RetainVersions)*2 {
			if _, err := s.compactLocked(); err != nil {
				s.lastCompactErr = err
			}
		}
	}
	return nil
}

// Create inserts a new work order. An explicit in.ID is honored (and must not
// already exist); an empty id is generated.
func (s *Store) Create(ctx context.Context, in ticket.CreateInput) (ticket.Ticket, error) {
	if err := ctx.Err(); err != nil {
		return ticket.Ticket{}, err
	}
	in.Status = strings.TrimSpace(in.Status)
	in.Kind = strings.TrimSpace(in.Kind)
	in.ID = strings.TrimSpace(in.ID)
	if in.ID != "" {
		if err := ticket.ValidateID(in.ID); err != nil {
			return ticket.Ticket{}, fmt.Errorf("%w: %v", ticket.ErrInvalidInput, err)
		}
	}
	if in.Status == "" {
		return ticket.Ticket{}, fmt.Errorf("%w: status is required", ticket.ErrInvalidInput)
	}
	if err := ticket.ValidateStatusName(in.Status); err != nil {
		return ticket.Ticket{}, fmt.Errorf("%w: %v", ticket.ErrInvalidInput, err)
	}
	if in.Kind == "" {
		in.Kind = ticket.KindReturn
	}
	if in.Kind != ticket.KindReturn && in.Kind != ticket.KindExchange {
		return ticket.Ticket{}, fmt.Errorf("%w: kind must be %q or %q", ticket.ErrInvalidInput, ticket.KindReturn, ticket.KindExchange)
	}
	if in.AmountCent < 0 {
		return ticket.Ticket{}, fmt.Errorf("%w: amount_cent must be non-negative", ticket.ErrInvalidInput)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ticket.Ticket{}, ticket.ErrClosed
	}
	if in.ID == "" {
		in.ID = s.cfg.NewID()
		if err := ticket.ValidateID(in.ID); err != nil {
			return ticket.Ticket{}, fmt.Errorf("%w: generated id invalid: %v", ticket.ErrInvalidInput, err)
		}
	}
	if _, exists := s.live[in.ID]; exists {
		return ticket.Ticket{}, fmt.Errorf("%w: id %q", ticket.ErrAlreadyExists, in.ID)
	}

	now := s.cfg.Now()
	createdAt := in.CreatedAt
	if createdAt <= 0 {
		createdAt = now
	}
	updatedAt := in.UpdatedAt
	if updatedAt <= 0 {
		updatedAt = now
	}
	t := ticket.Ticket{
		ID:         in.ID,
		Kind:       in.Kind,
		Status:     in.Status,
		Customer:   in.Customer,
		Reason:     in.Reason,
		AmountCent: in.AmountCent,
		CreatedAt:  createdAt,
		UpdatedAt:  updatedAt,
	}
	if err := t.Validate(); err != nil {
		return ticket.Ticket{}, fmt.Errorf("%w: %v", ticket.ErrInvalidInput, err)
	}

	fr := walFrame{Version: s.version + 1, Op: opUpsert, Ticket: &t}
	if err := s.commitLocked(fr); err != nil {
		return ticket.Ticket{}, err
	}
	return t, nil
}

// Get returns the current row for id.
func (s *Store) Get(ctx context.Context, id string) (ticket.Ticket, error) {
	if err := ctx.Err(); err != nil {
		return ticket.Ticket{}, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return ticket.Ticket{}, ticket.ErrClosed
	}
	t, ok := s.live[id]
	if !ok {
		return ticket.Ticket{}, fmt.Errorf("%w: %q", ticket.ErrNotFound, id)
	}
	return t, nil
}

// Update applies a partial update and bumps UpdatedAt to the clock.
func (s *Store) Update(ctx context.Context, id string, in ticket.UpdateInput) (ticket.Ticket, error) {
	if err := ctx.Err(); err != nil {
		return ticket.Ticket{}, err
	}
	if err := ticket.ValidateID(id); err != nil {
		return ticket.Ticket{}, fmt.Errorf("%w: %v", ticket.ErrInvalidInput, err)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ticket.Ticket{}, ticket.ErrClosed
	}
	old, ok := s.live[id]
	if !ok {
		return ticket.Ticket{}, fmt.Errorf("%w: %q", ticket.ErrNotFound, id)
	}
	t := old
	if in.Kind != nil {
		k := strings.TrimSpace(*in.Kind)
		if k != ticket.KindReturn && k != ticket.KindExchange {
			return ticket.Ticket{}, fmt.Errorf("%w: kind must be %q or %q", ticket.ErrInvalidInput, ticket.KindReturn, ticket.KindExchange)
		}
		t.Kind = k
	}
	if in.Status != nil {
		st := strings.TrimSpace(*in.Status)
		if st == "" {
			return ticket.Ticket{}, fmt.Errorf("%w: status must not be empty", ticket.ErrInvalidInput)
		}
		if err := ticket.ValidateStatusName(st); err != nil {
			return ticket.Ticket{}, fmt.Errorf("%w: %v", ticket.ErrInvalidInput, err)
		}
		t.Status = st
	}
	if in.Customer != nil {
		t.Customer = *in.Customer
	}
	if in.Reason != nil {
		t.Reason = *in.Reason
	}
	if in.AmountCent != nil {
		if *in.AmountCent < 0 {
			return ticket.Ticket{}, fmt.Errorf("%w: amount_cent must be non-negative", ticket.ErrInvalidInput)
		}
		t.AmountCent = *in.AmountCent
	}
	t.UpdatedAt = s.cfg.Now()
	if err := t.Validate(); err != nil {
		return ticket.Ticket{}, fmt.Errorf("%w: %v", ticket.ErrInvalidInput, err)
	}

	fr := walFrame{Version: s.version + 1, Op: opUpsert, Ticket: &t}
	if err := s.commitLocked(fr); err != nil {
		return ticket.Ticket{}, err
	}
	return t, nil
}

// Delete removes the current row and records a delete version. Deleting an
// unknown id returns ticket.ErrNotFound.
func (s *Store) Delete(ctx context.Context, id string) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if err := ticket.ValidateID(id); err != nil {
		return 0, fmt.Errorf("%w: %v", ticket.ErrInvalidInput, err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0, ticket.ErrClosed
	}
	if _, ok := s.live[id]; !ok {
		return 0, fmt.Errorf("%w: %q", ticket.ErrNotFound, id)
	}
	v := s.version + 1
	fr := walFrame{Version: v, Op: opDelete, ID: id}
	if err := s.commitLocked(fr); err != nil {
		return 0, err
	}
	return v, nil
}

// List serves one page at the snapshot pinned by q.Cursor (or a fresh
// snapshot at the current version for the first page).
func (s *Store) List(ctx context.Context, q ticket.Query) (ticket.Page, error) {
	if err := ctx.Err(); err != nil {
		return ticket.Page{}, err
	}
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
		pageSize = c.PageSize // the chain's page size is fixed by its first page
	} else {
		status := strings.TrimSpace(q.Status)
		if err := ticket.ValidateStatusName(status); err != nil {
			return ticket.Page{}, fmt.Errorf("%w: %v", ticket.ErrInvalidInput, err)
		}
		c = ticket.Cursor{Status: status, PageSize: pageSize, Sort: ticket.SortKey}
	}

	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return ticket.Page{}, ticket.ErrClosed
	}
	if !hasCursor {
		c.Version = s.version
	}
	if c.Version <= 0 {
		return ticket.Page{}, fmt.Errorf("%w: snapshot version missing", ticket.ErrCursorInvalid)
	}
	if c.Version < s.oldest {
		return ticket.Page{}, fmt.Errorf("%w: cursor snapshot v%d was reclaimed; oldest retained v%d (window=%d committed versions)",
			ticket.ErrCursorExpired, c.Version, s.oldest, s.cfg.RetainVersions)
	}
	if c.Version > s.version {
		return ticket.Page{}, fmt.Errorf("%w: cursor snapshot v%d is ahead of current v%d", ticket.ErrCursorInvalid, c.Version, s.version)
	}

	scope := c.Status
	sl := s.scopes[scope]
	if sl == nil {
		sl = newSkipList(seedForScope(scope))
		s.scopes[scope] = sl
	}

	var boundary *ticket.Cursor
	if c.HasBoundary {
		boundary = &c
	}
	rows, examined := s.scanLocked(sl, c.Version, boundary, pageSize)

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
			IndexScope:      scopeLabel(scope),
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

// scanLocked walks the scope index from the cursor boundary and collects up
// to limit+1 visible rows (the extra row lets the caller know whether more
// pages exist without a second request). Every physical node visited is
// counted in examined. Caller holds at least an RLock.
func (s *Store) scanLocked(sl *skipList, snapV int64, boundary *ticket.Cursor, limit int) ([]ticket.Ticket, int64) {
	var examined int64
	var node *skipNode

	if boundary == nil || !boundary.HasBoundary {
		node = sl.first()
	} else {
		// Floor key with birth version 0 lands at the first physical record
		// of the boundary logical tuple group.
		seekKey := makeOrd(boundary.BoundaryUpdatedAt, boundary.BoundaryID, 0)
		node = sl.seekGE(seekKey)
		// Skip the whole boundary tuple group (its row was already returned
		// by the previous page), counting each physical record crossed.
		for node != nil && logicalCmpBoundary(node.entry, boundary.BoundaryUpdatedAt, boundary.BoundaryID) <= 0 {
			examined++
			node = node.next[0]
		}
	}

	rows := make([]ticket.Ticket, 0, limit+1)
	want := limit + 1
	for node != nil {
		examined++
		e := node.entry
		if e.Birth <= snapV && (e.Death == 0 || snapV < e.Death) {
			rows = append(rows, e.Ticket)
			if len(rows) >= want {
				break
			}
		}
		node = node.next[0]
	}
	return rows, examined
}

// materializeViewLocked returns every ticket visible at version v by scanning
// the unfiltered scope. Used by compaction to write the watermark snapshot.
func (s *Store) materializeViewLocked(v int64) []ticket.Ticket {
	sl := s.scopes[""]
	out := make([]ticket.Ticket, 0, len(s.live))
	for node := sl.first(); node != nil; node = node.next[0] {
		e := node.entry
		if e.Birth <= v && (e.Death == 0 || v < e.Death) {
			out = append(out, e.Ticket)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// Compact reclaims history outside the RetainVersions window. It is safe to
// call concurrently with reads? No — it takes the write lock; reads wait.
func (s *Store) Compact(ctx context.Context) (ticket.CompactInfo, error) {
	if err := ctx.Err(); err != nil {
		return ticket.CompactInfo{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ticket.CompactInfo{}, ticket.ErrClosed
	}
	return s.compactLocked()
}

// compactLocked performs the compaction. Caller holds the write lock.
func (s *Store) compactLocked() (ticket.CompactInfo, error) {
	before := s.oldest
	c := s.version
	k := int64(s.cfg.RetainVersions)
	w := c - k + 1
	if w < 1 {
		w = 1
	}
	if w <= before {
		return ticket.CompactInfo{
			Watermark:         before,
			ReclaimedVersions: 0,
			SnapshotTickets:   len(s.live),
		}, nil
	}

	// 1. Materialize the complete view at the oldest retained version W.
	tickets := s.materializeViewLocked(w)

	// 2. Keep only WAL frames strictly newer than W; the W-view is in the
	//    snapshot.
	frames, err := readFrames(s.commitsPath)
	if err != nil {
		return ticket.CompactInfo{}, fmt.Errorf("compact: read log: %w", err)
	}
	retained := make([]walFrame, 0, len(frames))
	for _, f := range frames {
		if f.Version > w {
			retained = append(retained, f)
		}
	}

	// 3. Write the new snapshot atomically.
	if err := writeSnapshotAtomic(s.dir, snapshotData{
		Format:    formatName,
		Watermark: w,
		Tickets:   tickets,
	}); err != nil {
		return ticket.CompactInfo{}, fmt.Errorf("compact: write snapshot: %w", err)
	}

	// 4. Replace commits.log atomically (temp file + rename; the append
	//    handle must be closed first, especially on Windows).
	tmpLog := s.commitsPath + ".tmp"
	if err := rewriteCommits(tmpLog, retained); err != nil {
		return ticket.CompactInfo{}, fmt.Errorf("compact: rewrite log: %w", err)
	}
	if s.logFile != nil {
		_ = s.logFile.Sync()
		if err := s.logFile.Close(); err != nil {
			return ticket.CompactInfo{}, fmt.Errorf("compact: close log: %w", err)
		}
		s.logFile = nil
	}
	if err := os.Rename(tmpLog, s.commitsPath); err != nil {
		return ticket.CompactInfo{}, fmt.Errorf("compact: replace log: %w", err)
	}
	lf, err := os.OpenFile(s.commitsPath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return ticket.CompactInfo{}, fmt.Errorf("compact: reopen log: %w", err)
	}
	s.logFile = lf

	// 5. Rebuild all in-memory indexes solely from snapshot + retained log,
	//    proving the compacted files are self-sufficient.
	s.live = make(map[string]ticket.Ticket)
	s.scopes = make(map[string]*skipList)
	s.open = make(map[string]*indexEntry)
	s.scopes[""] = newSkipList(seedForScope(""))
	for i := range tickets {
		s.applyBase(tickets[i], w)
	}
	for _, f := range retained {
		if err := s.applyFrame(f); err != nil {
			return ticket.CompactInfo{}, fmt.Errorf("compact: rebuild replay v%d: %w", f.Version, err)
		}
	}
	s.version = c
	s.oldest = w

	if err := writeMetaAtomic(s.dir, s.metaData()); err != nil {
		// Advisory only.
		_ = err
	}

	return ticket.CompactInfo{
		Watermark:         w,
		ReclaimedVersions: w - before,
		SnapshotTickets:   len(tickets),
		RetainedCommits:   len(retained),
	}, nil
}

func (s *Store) metaData() metaData {
	return metaData{
		Format:         formatName,
		Version:        s.version,
		OldestVersion:  s.oldest,
		RetainVersions: s.cfg.RetainVersions,
		Snapshot:       snapshotFileName,
	}
}

// Dir returns the store's local data directory.
func (s *Store) Dir() string { return s.dir }

// Stats returns current store statistics.
func (s *Store) Stats() ticket.Stats {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var entries int64
	for _, sl := range s.scopes {
		entries += sl.countEntries()
	}
	return ticket.Stats{
		Version:        s.version,
		OldestVersion:  s.oldest,
		RetainVersions: s.cfg.RetainVersions,
		LiveTickets:    int64(len(s.live)),
		IndexEntries:   entries,
		DataDir:        s.dir,
	}
}

// LastCompactError returns the most recent background auto-compaction error,
// if any (used by ops/observability).
func (s *Store) LastCompactError() error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.lastCompactErr
}

// Close flushes and closes the commit log. It is safe to call once.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	var closeErr error
	if s.logFile != nil {
		if err := s.logFile.Sync(); err != nil && closeErr == nil {
			closeErr = err
		}
		if err := s.logFile.Close(); err != nil && closeErr == nil {
			closeErr = err
		}
		s.logFile = nil
	}
	if err := writeMetaAtomic(s.dir, s.metaData()); err != nil && closeErr == nil {
		closeErr = err
	}
	return closeErr
}

func scopeLabel(scope string) string {
	if scope == "" {
		return "all"
	}
	return "status:" + scope
}
