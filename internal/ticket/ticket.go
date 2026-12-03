// Package ticket defines the return/exchange work-order domain model, the
// opaque version-pinned cursor codec and the Store contract implemented by
// the local-file versioned engine.
//
// Pagination semantics (see docs/API.md):
//
//   - The first list request (empty cursor) opens a logical snapshot at the
//     currently committed logical version and fixes status filter, page size
//     and sort order for the whole cursor chain.
//   - Every cursor is self-contained: it carries the snapshot version, the
//     filter/page-size/sort and the keyset boundary (last returned row).
//   - A cursor is a reusable boundary marker: calling List with the same
//     cursor twice returns the same page.
//   - A cursor whose snapshot version has been reclaimed by compaction is
//     rejected with ErrCursorExpired.
package ticket

import (
	"context"
	"errors"
	"strings"
)

// Status values are free-form strings. The task's own sample input uses
// "open" and "closed"; the constants below name the conventional lifecycle
// used by the bundled tests and the 100k-ticket observation run.
const (
	StatusOpen         = "open"
	StatusPending      = "pending"
	StatusInProgress   = "in_progress"
	StatusApproved     = "approved"
	StatusReturned     = "returned"
	StatusExchanged    = "exchanged"
	StatusClosed       = "closed"
	StatusCancelled    = "cancelled"
	StatusManualReview = "manual_review" // rare status used by scan-count evidence
)

// Ticket kinds.
const (
	KindReturn   = "return"
	KindExchange = "exchange"
)

// Pagination limits.
const (
	DefaultPageSize = 20
	MaxPageSize     = 100
	MinPageSize     = 1
	MaxIDLength     = 128
	MaxStatusLength = 64
)

// SortKey is the single supported ordering: updated_at descending, ticket id
// ascending. It is embedded in every cursor so a chain can never change order.
const SortKey = "updated_at_desc:id_asc"

// Sentinel errors. Callers should use errors.Is to classify them.
var (
	ErrNotFound      = errors.New("ticket: work order not found")
	ErrAlreadyExists = errors.New("ticket: work order id already exists")
	ErrCursorInvalid = errors.New("ticket: invalid or malformed cursor")
	ErrCursorExpired = errors.New("ticket: cursor snapshot version is outside the retained window")
	ErrInvalidInput  = errors.New("ticket: invalid request input")
	ErrClosed        = errors.New("ticket: store is closed")
)

// Ticket is a return/exchange work order. Timestamps are Unix milliseconds.
type Ticket struct {
	ID         string `json:"id"`
	Kind       string `json:"kind"`
	Status     string `json:"status"`
	Customer   string `json:"customer"`
	Reason     string `json:"reason"`
	AmountCent int64  `json:"amount_cent"`
	CreatedAt  int64  `json:"created_at_unix_milli"`
	UpdatedAt  int64  `json:"updated_at_unix_milli"`
}

// CreateInput is the accepted payload for Create. ID may be empty to let the
// store generate one. UpdatedAt/CreatedAt are normally stamped by the store
// clock; tests and the local sample replay may supply deterministic values.
type CreateInput struct {
	ID         string `json:"id,omitempty"`
	Kind       string `json:"kind,omitempty"`
	Status     string `json:"status"`
	Customer   string `json:"customer,omitempty"`
	Reason     string `json:"reason,omitempty"`
	AmountCent int64  `json:"amount_cent,omitempty"`
	CreatedAt  int64  `json:"created_at_unix_milli,omitempty"`
	UpdatedAt  int64  `json:"updated_at_unix_milli,omitempty"`
}

// UpdateInput is a partial update. Nil fields are left unchanged. Every
// successful update bumps UpdatedAt to the store clock.
type UpdateInput struct {
	Kind       *string `json:"kind,omitempty"`
	Status     *string `json:"status,omitempty"`
	Customer   *string `json:"customer,omitempty"`
	Reason     *string `json:"reason,omitempty"`
	AmountCent *int64  `json:"amount_cent,omitempty"`
}

// Query is a list request. Cursor empty means "first page": a fresh snapshot
// is established from Status/PageSize. When Cursor is set, the cursor's own
// filter/page-size/sort win and Status/PageSize are ignored.
type Query struct {
	Status   string `json:"status,omitempty"`
	PageSize int    `json:"page_size,omitempty"`
	Cursor   string `json:"cursor,omitempty"`
}

// ScanStats reports how much index work a list request performed. It is the
// evidence used to prove small pages seek instead of scanning the table.
type ScanStats struct {
	// EntriesExamined counts physical versioned index records visited while
	// locating the boundary and collecting the page (including records that
	// are not visible at the pinned snapshot).
	EntriesExamined int64 `json:"entries_examined"`
	// IndexScope is the ordered index scope used ("" renders as "all").
	IndexScope string `json:"index_scope"`
	// SnapshotVersion is the logical version the page was read at.
	SnapshotVersion int64 `json:"snapshot_version"`
	// Returned is the number of tickets in Items.
	Returned int `json:"returned"`
}

// Page is one page of results.
type Page struct {
	Items           []Ticket  `json:"items"`
	NextCursor      string    `json:"next_cursor,omitempty"`
	HasMore         bool      `json:"has_more"`
	SnapshotVersion int64     `json:"snapshot_version"`
	PageSize        int       `json:"page_size"`
	Status          string    `json:"status"`
	Sort            string    `json:"sort"`
	Scan            ScanStats `json:"scan"`
}

// Stats is a point-in-time view of the store.
type Stats struct {
	Version        int64  `json:"version"`
	OldestVersion  int64  `json:"oldest_version"`
	RetainVersions int    `json:"retain_versions"`
	LiveTickets    int64  `json:"live_tickets"`
	IndexEntries   int64  `json:"index_entries"`
	DataDir        string `json:"data_dir"`
}

// CompactInfo describes a compaction run.
type CompactInfo struct {
	Watermark         int64 `json:"watermark"`
	ReclaimedVersions int64 `json:"reclaimed_versions"`
	SnapshotTickets   int   `json:"snapshot_tickets"`
	RetainedCommits   int   `json:"retained_commits"`
}

// Store is the contract implemented by the engine and the full-copy reference
// oracle used by the differential tests.
type Store interface {
	Create(ctx context.Context, in CreateInput) (Ticket, error)
	Get(ctx context.Context, id string) (Ticket, error)
	Update(ctx context.Context, id string, in UpdateInput) (Ticket, error)
	Delete(ctx context.Context, id string) (int64, error)
	List(ctx context.Context, q Query) (Page, error)
	Stats() Stats
	Compact(ctx context.Context) (CompactInfo, error)
	Close() error
}

// ValidateID checks a caller-supplied ticket id.
func ValidateID(id string) error {
	if id == "" {
		return invalid("id must not be empty")
	}
	if len(id) > MaxIDLength {
		return invalid("id too long (max 128 bytes)")
	}
	if strings.TrimSpace(id) != id {
		return invalid("id must not start or end with whitespace")
	}
	for _, r := range id {
		if r < 0x20 || r == 0x7f {
			return invalid("id must not contain control characters")
		}
	}
	return nil
}

// ValidateStatusName checks a status filter or value. An empty status means
// "all statuses" for filters; stored tickets always have a non-empty status.
func ValidateStatusName(status string) error {
	if status == "" {
		return nil
	}
	if len(status) > MaxStatusLength {
		return invalid("status too long (max 64 bytes)")
	}
	if strings.TrimSpace(status) != status {
		return invalid("status must not start or end with whitespace")
	}
	for _, r := range status {
		if r < 0x20 || r == 0x7f {
			return invalid("status must not contain control characters")
		}
	}
	return nil
}

// NormalizePageSize applies defaults and bounds to a requested page size.
func NormalizePageSize(n int) (int, error) {
	if n == 0 {
		return DefaultPageSize, nil
	}
	if n < MinPageSize || n > MaxPageSize {
		return 0, invalid("page_size must be between 1 and 100")
	}
	return n, nil
}

// Validate checks a ticket before it is committed.
func (t Ticket) Validate() error {
	if err := ValidateID(t.ID); err != nil {
		return err
	}
	if err := ValidateStatusName(t.Status); err != nil || t.Status == "" {
		if t.Status == "" {
			return invalid("status must not be empty")
		}
		return err
	}
	if t.Kind != "" && t.Kind != KindReturn && t.Kind != KindExchange {
		return invalid("kind must be 'return' or 'exchange'")
	}
	if t.AmountCent < 0 {
		return invalid("amount_cent must be non-negative")
	}
	if t.UpdatedAt <= 0 {
		return invalid("updated_at_unix_milli must be positive")
	}
	return nil
}

func invalid(msg string) error {
	return &InputError{Msg: msg}
}

// InputError marks a client-side validation failure (maps to HTTP 400).
type InputError struct{ Msg string }

func (e *InputError) Error() string { return ErrInvalidInput.Error() + ": " + e.Msg }
func (e *InputError) Unwrap() error { return ErrInvalidInput }

// CompareOrder reports list ordering for two (updatedAt, id) tuples:
// updated_at DESC, then id ASC. It returns -1 if (tsA, idA) is listed before
// (tsB, idB), 0 only when both tuples are identical.
func CompareOrder(tsA int64, idA string, tsB int64, idB string) int {
	if tsA != tsB {
		if tsA > tsB {
			return -1 // newer timestamp comes first
		}
		return 1
	}
	return strings.Compare(idA, idB)
}

// Rank maps an updated-at millisecond timestamp to an unsigned prefix whose
// ascending byte order is exactly the list's time order (newest first).
func Rank(updatedAtMilli int64) uint64 { return ^uint64(updatedAtMilli) }
