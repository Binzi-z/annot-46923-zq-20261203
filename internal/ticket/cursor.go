package ticket

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
)

// cursorSchemaVersion is bumped if the token layout changes.
const cursorSchemaVersion = 1

// Cursor is the self-contained continuation token returned by List.
//
// The token is opaque to clients (base64url JSON) but deliberately carries
// everything needed to reproduce a page after a process restart: the pinned
// logical snapshot version, the fixed filter/page-size/sort and the keyset
// boundary of the last returned row. There is no server-side cursor table,
// so restart cannot lose a cursor as long as its snapshot version is still
// inside the retained version window.
type Cursor struct {
	Schema   int    `json:"s"`
	Version  int64  `json:"v"`  // pinned committed logical version
	Status   string `json:"st"` // status scope; "" means unfiltered
	PageSize int    `json:"ps"`
	Sort     string `json:"sort"`

	HasBoundary       bool   `json:"hb"`
	BoundaryUpdatedAt int64  `json:"bts,omitempty"`
	BoundaryID        string `json:"bid,omitempty"`
}

// EncodeCursor serializes a cursor into an opaque URL-safe token.
func EncodeCursor(c Cursor) (string, error) {
	c.Schema = cursorSchemaVersion
	if c.Sort == "" {
		c.Sort = SortKey
	}
	if c.PageSize == 0 {
		c.PageSize = DefaultPageSize
	}
	if err := c.Validate(); err != nil {
		return "", err
	}
	raw, err := json.Marshal(c)
	if err != nil {
		return "", fmt.Errorf("encode cursor: %w", err)
	}
	return base64.RawURLEncoding.EncodeToString(raw), nil
}

// DecodeCursor parses and validates a cursor token. Version-window expiry is
// the store's decision (it knows the oldest retained version); structural
// problems are reported as ErrCursorInvalid.
func DecodeCursor(token string) (Cursor, error) {
	var c Cursor
	if token == "" {
		return c, fmt.Errorf("%w: empty token", ErrCursorInvalid)
	}
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		// Be lenient with standard-padding tokens produced by other tooling.
		if raw2, err2 := base64.URLEncoding.DecodeString(token); err2 == nil {
			raw = raw2
		} else {
			return c, fmt.Errorf("%w: bad base64: %v", ErrCursorInvalid, err)
		}
	}
	if err := json.Unmarshal(raw, &c); err != nil {
		return c, fmt.Errorf("%w: bad json: %v", ErrCursorInvalid, err)
	}
	if err := c.Validate(); err != nil {
		return c, err
	}
	return c, nil
}

// Validate checks the internal consistency of a decoded or constructed cursor.
func (c Cursor) Validate() error {
	if c.Schema != cursorSchemaVersion {
		return fmt.Errorf("%w: unsupported schema %d", ErrCursorInvalid, c.Schema)
	}
	if c.Version <= 0 {
		return fmt.Errorf("%w: snapshot version must be positive", ErrCursorInvalid)
	}
	if c.PageSize < MinPageSize || c.PageSize > MaxPageSize {
		return fmt.Errorf("%w: page_size %d out of range", ErrCursorInvalid, c.PageSize)
	}
	if c.Sort != SortKey {
		return fmt.Errorf("%w: unsupported sort %q", ErrCursorInvalid, c.Sort)
	}
	if err := ValidateStatusName(c.Status); err != nil {
		return fmt.Errorf("%w: %v", ErrCursorInvalid, err)
	}
	if c.HasBoundary {
		if c.BoundaryID == "" || c.BoundaryUpdatedAt <= 0 {
			return fmt.Errorf("%w: boundary requires id and updated_at", ErrCursorInvalid)
		}
		if err := ValidateID(c.BoundaryID); err != nil {
			return fmt.Errorf("%w: %v", ErrCursorInvalid, err)
		}
	}
	return nil
}
