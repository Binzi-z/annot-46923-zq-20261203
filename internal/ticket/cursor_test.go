package ticket

import (
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"
)

func TestCursorRoundTrip(t *testing.T) {
	c := Cursor{
		Schema:            cursorSchemaVersion,
		Version:           42,
		Status:            "open",
		PageSize:          7,
		Sort:              SortKey,
		HasBoundary:       true,
		BoundaryUpdatedAt: 1761984000000,
		BoundaryID:        "J-1",
	}
	tok, err := EncodeCursor(c)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	if strings.ContainsAny(tok, "+/=") {
		t.Fatalf("cursor should be raw base64url without padding, got %q", tok)
	}
	got, err := DecodeCursor(tok)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if got != c {
		t.Fatalf("round trip mismatch:\n got=%+v\nwant=%+v", got, c)
	}
}

// rawToken encodes c exactly as given (no normalization), simulating a
// hand-crafted or corrupted token arriving at DecodeCursor.
func rawToken(t *testing.T, c Cursor) string {
	t.Helper()
	raw, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	return base64.RawURLEncoding.EncodeToString(raw)
}

func TestDecodeCursorRejectsTampering(t *testing.T) {
	valid, err := EncodeCursor(Cursor{Version: 1, PageSize: 20, Sort: SortKey})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeCursor(""); err == nil {
		t.Fatal("empty cursor must fail")
	}
	if _, err := DecodeCursor("not-base64!!!"); err == nil {
		t.Fatal("garbage cursor must fail")
	}
	// Flip tail characters; the payload signature-free codec still validates
	// structure and must reject the resulting malformed/odd payload.
	tampered := valid[:len(valid)-2] + "AA"
	if _, err := DecodeCursor(tampered); err == nil {
		t.Fatal("tampered cursor must fail validation")
	}
	// Semantically invalid payloads, encoded without EncodeCursor's defaults.
	bad := []Cursor{
		{Schema: cursorSchemaVersion, Version: 0, PageSize: 20, Sort: SortKey},
		{Schema: cursorSchemaVersion, Version: 1, PageSize: 0, Sort: SortKey},
		{Schema: cursorSchemaVersion, Version: 1, PageSize: 999, Sort: SortKey},
		{Schema: cursorSchemaVersion, Version: 1, PageSize: 20, Sort: "something_else"},
		{Schema: cursorSchemaVersion, Version: 1, PageSize: 20, Sort: SortKey, HasBoundary: true},
		{Schema: 999, Version: 1, PageSize: 20, Sort: SortKey},
		{Schema: cursorSchemaVersion, Version: 1, PageSize: 20, Sort: SortKey, Status: "bad\nstatus"},
	}
	for i, c := range bad {
		tok := rawToken(t, c)
		if _, err := DecodeCursor(tok); err == nil {
			t.Fatalf("bad cursor #%d was accepted: %+v", i, c)
		}
	}
}

func TestCompareOrder(t *testing.T) {
	// newer timestamp first
	if CompareOrder(200, "A", 100, "B") != -1 {
		t.Fatal("newer updated_at must sort first")
	}
	if CompareOrder(100, "A", 200, "B") != 1 {
		t.Fatal("older updated_at must sort later")
	}
	// same timestamp: id ascending
	if CompareOrder(100, "B", 100, "A") != 1 {
		t.Fatal("same timestamp: larger id must sort later")
	}
	if CompareOrder(100, "A", 100, "A") != 0 {
		t.Fatal("identical tuple must compare equal")
	}
	// Rank prefix preserves the time order.
	if Rank(200) >= Rank(100) {
		t.Fatal("Rank(ts) must decrease as ts grows so byte order == display order")
	}
}

func TestPageSizeNormalization(t *testing.T) {
	if n, err := NormalizePageSize(0); err != nil || n != DefaultPageSize {
		t.Fatalf("default page size = %d, %v", n, err)
	}
	if _, err := NormalizePageSize(MaxPageSize + 1); err == nil {
		t.Fatal("oversized page must error")
	}
	if _, err := NormalizePageSize(-1); err == nil {
		t.Fatal("negative page must error")
	}
}
