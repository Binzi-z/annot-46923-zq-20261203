// Package replay executes the local task inputs (task/sample.json and
// task/replay-cases.json) as an end-to-end scenario against the real engine
// and the full-copy reference oracle, page by page.
//
// It is shared by `go test ./internal/replay` (the rerunnable acceptance
// test) and `cmd/replay` (a CLI that emits a transcript under
// observations/).
package replay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"time"

	"example.com/service-pilot/s04/internal/engine"
	"example.com/service-pilot/s04/internal/refmodel"
	"example.com/service-pilot/s04/internal/ticket"
)

// SampleInput mirrors task/sample.json.
type SampleInput struct {
	Initial  []SampleTicket `json:"initial"`
	PageSize int            `json:"pageSize"`
	Changes  []SampleChange `json:"changes"`
	Status   string         `json:"status"`
}

// SampleTicket is one initial ticket from sample.json.
type SampleTicket struct {
	ID        string `json:"id"`
	UpdatedAt string `json:"updatedAt"` // RFC3339
	Status    string `json:"status"`
}

// SampleChange is one scripted change from sample.json.
type SampleChange struct {
	Operation string `json:"operation"`
	ID        string `json:"id"`
	Status    string `json:"status,omitempty"`
}

// Cases mirrors task/replay-cases.json.
type Cases struct {
	HistoryWindowVersions int      `json:"historyWindowVersions"`
	Expected              string   `json:"expected"`
	Operations            []string `json:"operations"`
}

// Options controls a replay run.
type Options struct {
	DataDir        string
	WindowVersions int // 0 -> Cases.HistoryWindowVersions
	// TrafficTickets extra committed tickets injected after resume to push the
	// first cursor past the retention boundary. Defaults to window*2+4.
	TrafficTickets int
}

// Step is one recorded scenario phase.
type Step struct {
	Name   string   `json:"name"`
	OK     bool     `json:"ok"`
	Detail string   `json:"detail"`
	IDs    []string `json:"ids,omitempty"`
	Scan   int64    `json:"scan_entries_examined,omitempty"`
}

// Report is the machine- and human-readable replay outcome.
type Report struct {
	OK             bool     `json:"ok"`
	DataDir        string   `json:"data_dir"`
	WindowVersions int      `json:"window_versions"`
	Steps          []Step   `json:"steps"`
	Checks         []string `json:"checks"`
	Failures       []string `json:"failures"`

	FirstPageIDs     []string            `json:"first_page_ids"`
	ResumeChainIDs   []string            `json:"resume_chain_ids"`
	ResumeScanMax    int64               `json:"resume_scan_max"`
	CurrentOpenIDs   []string            `json:"current_open_ids"`
	WindowChainIDs   []string            `json:"window_chain_ids"`
	ExpiredCursorErr string              `json:"expired_cursor_error"`
	CompactInfo      *ticket.CompactInfo `json:"compact_info,omitempty"`
	StatsAfter       *ticket.Stats       `json:"stats_after,omitempty"`
}

// fakeClock is a manually advanced clock. Engine and reference are driven by
// the same clock instance and the scenario advances it explicitly around
// paired mutations, so both oracle and implementation stamp identical
// timestamps (a self-incrementing Now would give the two stores different
// values across their separate Update calls).
type fakeClock struct{ ms int64 }

func (c *fakeClock) Now() int64          { return c.ms }
func (c *fakeClock) Advance(delta int64) { c.ms += delta }

// LoadSample reads and parses task/sample.json.
func LoadSample(path string) (*SampleInput, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var s SampleInput
	if err := json.Unmarshal(raw, &s); err != nil {
		return nil, err
	}
	if s.PageSize <= 0 {
		s.PageSize = 20
	}
	return &s, nil
}

// LoadCases reads and parses task/replay-cases.json.
func LoadCases(path string) (*Cases, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var c Cases
	if err := json.Unmarshal(raw, &c); err != nil {
		return nil, err
	}
	if c.HistoryWindowVersions <= 0 {
		c.HistoryWindowVersions = 6
	}
	return &c, nil
}

// RepoRoot returns the module root by walking up from this source file.
func RepoRoot() string {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		return "."
	}
	return filepath.Clean(filepath.Join(filepath.Dir(file), "..", ".."))
}

// Run executes the full replay scenario.
func Run(ctx context.Context, sample *SampleInput, cases *Cases, opts Options) (*Report, error) {
	window := opts.WindowVersions
	if window <= 0 {
		window = cases.HistoryWindowVersions
	}
	if window <= 0 {
		window = 6
	}
	traffic := opts.TrafficTickets
	if traffic <= 0 {
		traffic = window*2 + 4
	}
	if opts.DataDir == "" {
		opts.DataDir = filepath.Join("local-state", "replay")
	}
	// Fresh, deterministic local state for every run.
	if err := os.RemoveAll(opts.DataDir); err != nil {
		return nil, fmt.Errorf("reset data dir: %w", err)
	}
	if err := os.MkdirAll(opts.DataDir, 0o755); err != nil {
		return nil, err
	}

	rep := &Report{OK: true, DataDir: opts.DataDir, WindowVersions: window}
	addCheck := func(ok bool, msg string) {
		rep.Checks = append(rep.Checks, msg)
		if !ok {
			rep.OK = false
			rep.Failures = append(rep.Failures, msg)
		}
	}
	addStep := func(name string, ok bool, detail string, ids []string, scan int64) {
		rep.Steps = append(rep.Steps, Step{Name: name, OK: ok, Detail: detail, IDs: ids, Scan: scan})
		if !ok {
			rep.OK = false
			rep.Failures = append(rep.Failures, name+": "+detail)
		}
	}

	clock := &fakeClock{ms: parseMaxSampleTime(sample) + 60_000}
	eng, err := engine.Open(engine.Config{
		DataDir:        opts.DataDir,
		RetainVersions: window,
		Now:            clock.Now,
	})
	if err != nil {
		return rep, fmt.Errorf("open engine: %w", err)
	}
	defer func() { _ = eng.Close() }()
	ref := refmodel.New(clock.Now, nil)

	// Shared helpers -------------------------------------------------------
	mustEqualPage := func(label string, ep, rp ticket.Page) bool {
		if !reflect.DeepEqual(idsOf(ep.Items), idsOf(rp.Items)) {
			addCheck(false, fmt.Sprintf("%s: item ids differ engine=%v ref=%v", label, idsOf(ep.Items), idsOf(rp.Items)))
			return false
		}
		if ep.SnapshotVersion != rp.SnapshotVersion {
			addCheck(false, fmt.Sprintf("%s: snapshot version engine=%d ref=%d", label, ep.SnapshotVersion, rp.SnapshotVersion))
			return false
		}
		if ep.NextCursor != rp.NextCursor {
			// Cursors encode boundary + version + params; they must match.
			addCheck(false, fmt.Sprintf("%s: next cursor differs\n engine=%s\n ref  =%s", label, ep.NextCursor, rp.NextCursor))
			return false
		}
		if ep.HasMore != rp.HasMore {
			addCheck(false, fmt.Sprintf("%s: has_more engine=%v ref=%v", label, ep.HasMore, rp.HasMore))
			return false
		}
		return true
	}

	drainWithRef := func(label string, startCursor string, status string, pageSize int) ([]string, int64, error) {
		ids := []string{}
		var maxScan int64
		cur := startCursor
		pageNo := 0
		for {
			pageNo++
			ep, err := eng.List(ctx, ticket.Query{Status: status, PageSize: pageSize, Cursor: cur})
			if err != nil {
				return ids, maxScan, err
			}
			rp, err := ref.List(ctx, ticket.Query{Status: status, PageSize: pageSize, Cursor: cur})
			if err != nil {
				return ids, maxScan, err
			}
			mustEqualPage(fmt.Sprintf("%s page %d", label, pageNo), ep, rp)
			ids = append(ids, idsOf(ep.Items)...)
			if ep.Scan.EntriesExamined > maxScan {
				maxScan = ep.Scan.EntriesExamined
			}
			if ep.NextCursor == "" {
				break
			}
			cur = ep.NextCursor
			if pageNo > 100000 {
				return ids, maxScan, fmt.Errorf("cursor chain did not terminate")
			}
		}
		return ids, maxScan, nil
	}

	// Phase 1: seed the sample's initial tickets with their exact timestamps.
	for _, st := range sample.Initial {
		ts, perr := time.Parse(time.RFC3339, st.UpdatedAt)
		if perr != nil {
			return rep, fmt.Errorf("parse %s updatedAt: %w", st.ID, perr)
		}
		in := ticket.CreateInput{
			ID:        st.ID,
			Kind:      ticket.KindReturn,
			Status:    st.Status,
			Customer:  "初始客户-" + st.ID,
			Reason:    "sample 初始工单",
			UpdatedAt: ts.UnixMilli(),
			CreatedAt: ts.UnixMilli(),
		}
		et, err := eng.Create(ctx, in)
		if err != nil {
			return rep, fmt.Errorf("seed engine %s: %w", st.ID, err)
		}
		rt, err := ref.Create(ctx, in)
		if err != nil {
			return rep, fmt.Errorf("seed ref %s: %w", st.ID, err)
		}
		if !reflect.DeepEqual(et, rt) {
			addCheck(false, "seed ticket parity mismatch for "+st.ID)
		}
	}

	// Phase 2: first_page establishes the snapshot at the current version.
	first, err := eng.List(ctx, ticket.Query{Status: sample.Status, PageSize: sample.PageSize})
	if err != nil {
		return rep, fmt.Errorf("first page: %w", err)
	}
	refFirst, err := ref.List(ctx, ticket.Query{Status: sample.Status, PageSize: sample.PageSize})
	if err != nil {
		return rep, fmt.Errorf("ref first page: %w", err)
	}
	mustEqualPage("first_page", first, refFirst)
	rep.FirstPageIDs = idsOf(first.Items)
	firstCursor := first.NextCursor
	expectedFirst := []string{"J-1"} // J-1/J-2 share 12:00 ts, id asc tiebreak -> J-1 first at pageSize 1
	addStep("first_page", reflect.DeepEqual(rep.FirstPageIDs, expectedFirst),
		fmt.Sprintf("status=%q pageSize=%d snapshot=v%d first=%v cursor=%q", sample.Status, sample.PageSize, first.SnapshotVersion, rep.FirstPageIDs, truncate(firstCursor, 48)),
		rep.FirstPageIDs, first.Scan.EntriesExamined)
	addCheck(first.SnapshotVersion == int64(len(sample.Initial)), "first page pinned to seed version")

	// Reuse the first cursor twice: identical page both times.
	reuse1, err := eng.List(ctx, ticket.Query{Cursor: firstCursor})
	if err != nil {
		return rep, fmt.Errorf("reuse cursor #1: %w", err)
	}
	reuse2, err := eng.List(ctx, ticket.Query{Cursor: firstCursor})
	if err != nil {
		return rep, fmt.Errorf("reuse cursor #2: %w", err)
	}
	addCheck(reflect.DeepEqual(reuse1, reuse2), "same cursor used twice returns identical page")
	if !reflect.DeepEqual(idsOf(reuse1.Items), []string{"J-2"}) {
		addCheck(false, fmt.Sprintf("cursor reuse expected [J-2] at frozen v%d, got %v", first.SnapshotVersion, idsOf(reuse1.Items)))
	}

	// Phase 3: scripted changes from sample.json: remove J-2, update J-3.
	var removedID, updatedID, updatedStatus string
	for _, ch := range sample.Changes {
		switch ch.Operation {
		case "remove":
			removedID = ch.ID
			v, derr := eng.Delete(ctx, ch.ID)
			if derr != nil {
				return rep, fmt.Errorf("remove %s: %w", ch.ID, derr)
			}
			rv, rerr := ref.Delete(ctx, ch.ID)
			if rerr != nil || rv != v {
				return rep, fmt.Errorf("ref remove parity %s: v=%d/%d err=%v", ch.ID, v, rv, rerr)
			}
		case "update":
			updatedID = ch.ID
			updatedStatus = ch.Status
			clock.Advance(5000) // paired engine/ref updates must stamp the same time
			st := ch.Status
			et, uerr := eng.Update(ctx, ch.ID, ticket.UpdateInput{Status: &st})
			if uerr != nil {
				return rep, fmt.Errorf("update %s: %w", ch.ID, uerr)
			}
			rt, rerr := ref.Update(ctx, ch.ID, ticket.UpdateInput{Status: &st})
			if rerr != nil || et.Status != rt.Status || et.UpdatedAt != rt.UpdatedAt {
				addCheck(false, fmt.Sprintf("update parity mismatch %s engine=%+v ref=%+v", ch.ID, et, rt))
			}
			addCheck(et.UpdatedAt > parseMaxSampleTime(sample), "update bumps UpdatedAt past the seeded timestamps")
		default:
			addCheck(false, "unknown sample change operation "+ch.Operation)
		}
	}
	addStep("remove", removedID != "", fmt.Sprintf("removed %s (committed as a new logical version)", removedID), []string{removedID}, 0)
	if updatedID != "" {
		addStep("sample_update", true, fmt.Sprintf("updated %s -> status %q (UpdatedAt bumped; cross-status move)", updatedID, updatedStatus), []string{updatedID}, 0)
	}

	// Phase 4: recreate_same_id — J-2 comes back with new data at a new
	// timestamp. This is the id-reuse hazard for old snapshots.
	recreateTS := clock.Now()
	recreated := ticket.CreateInput{
		ID:        removedID,
		Kind:      ticket.KindExchange,
		Status:    sample.Status,
		Customer:  "重建客户-J2-NEW",
		Reason:    "删除后同 ID 重建",
		UpdatedAt: recreateTS,
		CreatedAt: recreateTS,
	}
	et, err := eng.Create(ctx, recreated)
	if err != nil {
		return rep, fmt.Errorf("recreate %s: %w", removedID, err)
	}
	rt, err := ref.Create(ctx, recreated)
	if err != nil {
		return rep, fmt.Errorf("ref recreate: %w", err)
	}
	addCheck(et.Customer == "重建客户-J2-NEW" && reflect.DeepEqual(et, rt), "same-id recreate committed identically in engine and ref")
	addStep("recreate_same_id", true,
		fmt.Sprintf("recreated %s at v%d with new customer/timestamp (old row must remain visible to v%d cursors)", removedID, eng.Stats().Version, first.SnapshotVersion),
		[]string{removedID}, 0)

	// Phase 5: normal restart — close and reopen the same workspace files.
	if err := eng.Close(); err != nil {
		return rep, fmt.Errorf("close before restart: %w", err)
	}
	eng, err = engine.Open(engine.Config{DataDir: opts.DataDir, RetainVersions: window, Now: clock.Now})
	if err != nil {
		return rep, fmt.Errorf("reopen after restart: %w", err)
	}
	stAfterRestart := eng.Stats()
	addCheck(stAfterRestart.Version == ref.Stats().Version,
		fmt.Sprintf("restart recovered version v%d (ref v%d)", stAfterRestart.Version, ref.Stats().Version))
	addStep("restart", stAfterRestart.Version == ref.Stats().Version,
		fmt.Sprintf("reopened %s: version=v%d oldest=v%d live=%d index_entries=%d", opts.DataDir, stAfterRestart.Version, stAfterRestart.OldestVersion, stAfterRestart.LiveTickets, stAfterRestart.IndexEntries),
		nil, 0)

	// Phase 6: resume_cursor — the pre-change first-page cursor chain must
	// still read the frozen V=3 view (original J-2, J-3 still open).
	resumeIDs, resumeMaxScan, err := drainWithRef("resume_cursor", firstCursor, sample.Status, sample.PageSize)
	if err != nil {
		rep.Failures = append(rep.Failures, "resume_cursor: "+err.Error())
		rep.OK = false
	}
	rep.ResumeChainIDs = resumeIDs
	rep.ResumeScanMax = resumeMaxScan
	wantResume := []string{"J-2", "J-3"}
	addCheck(reflect.DeepEqual(resumeIDs, wantResume),
		fmt.Sprintf("frozen chain after remove/update/recreate/restart = %v, want %v (J-2 must be the ORIGINAL row)", resumeIDs, wantResume))
	// Explicitly verify the resumed J-2 payload is the old row, not the rebuild.
	resumePage2, err := eng.List(ctx, ticket.Query{Cursor: firstCursor})
	if err == nil && len(resumePage2.Items) == 1 {
		addCheck(resumePage2.Items[0].Customer == "初始客户-J-2",
			fmt.Sprintf("old snapshot reads original J-2 customer=%q (rebuilt row is %q)", resumePage2.Items[0].Customer, "重建客户-J2-NEW"))
	}
	addStep("resume_cursor", rep.OK || len(rep.Failures) == 0,
		fmt.Sprintf("old cursor chain at v%d returned %v; max page scan=%d", first.SnapshotVersion, resumeIDs, resumeMaxScan),
		resumeIDs, resumeMaxScan)

	// Current (non-pinned) open list must reflect the live post-change state:
	// rebuilt J-2 is newest, then J-1; J-3 moved to closed.
	curPage, err := eng.List(ctx, ticket.Query{Status: sample.Status, PageSize: 50})
	if err != nil {
		return rep, fmt.Errorf("current list: %w", err)
	}
	rep.CurrentOpenIDs = idsOf(curPage.Items)
	addCheck(rep.CurrentOpenIDs[0] == "J-2" && containsID(rep.CurrentOpenIDs, "J-1") && !containsID(rep.CurrentOpenIDs, "J-3"),
		fmt.Sprintf("current open view after changes = %v (expect rebuilt J-2 first, J-1 present, J-3 gone to %s)", rep.CurrentOpenIDs, updatedStatus))

	// Simulate ongoing queue traffic from other agents: new tickets and a
	// cross-status move, enough committed versions to push the v3 cursor out
	// of the window configured by replay-cases.json.
	for i := 1; i <= traffic; i++ {
		status := []string{ticket.StatusOpen, ticket.StatusInProgress, ticket.StatusPending, ticket.StatusClosed}[i%4]
		id := fmt.Sprintf("TRAFFIC-%03d", i)
		clock.Advance(1000)
		ts := clock.Now()
		in := ticket.CreateInput{
			ID: id, Kind: ticket.KindReturn, Status: status,
			Customer: fmt.Sprintf("流量客户%d", i), Reason: "其他客服/新单流量",
			UpdatedAt: ts, CreatedAt: ts,
		}
		if _, err := eng.Create(ctx, in); err != nil {
			return rep, fmt.Errorf("traffic create %s: %w", id, err)
		}
		if _, err := ref.Create(ctx, in); err != nil {
			return rep, fmt.Errorf("ref traffic create %s: %w", id, err)
		}
	}
	// Cross-status move of J-1 while old cursors exist.
	clock.Advance(5000)
	moveStatus := ticket.StatusInProgress
	if _, err := eng.Update(ctx, "J-1", ticket.UpdateInput{Status: &moveStatus}); err != nil {
		return rep, fmt.Errorf("cross-status move J-1: %w", err)
	}
	if _, err := ref.Update(ctx, "J-1", ticket.UpdateInput{Status: &moveStatus}); err != nil {
		return rep, fmt.Errorf("ref cross-status move: %w", err)
	}

	// A cursor opened at the latest version just before compaction is pinned
	// inside the retained window; it must survive the upcoming reclaim.
	windowFirst, err := eng.List(ctx, ticket.Query{Status: sample.Status, PageSize: 3})
	if err != nil {
		return rep, fmt.Errorf("window first page: %w", err)
	}
	windowCursor := windowFirst.NextCursor // chain boundary at V=current
	windowSnapV := windowFirst.SnapshotVersion

	// Phase 7: compact across the retention boundary (window = cases value).
	cinfo, err := eng.Compact(ctx)
	if err != nil {
		return rep, fmt.Errorf("compact: %w", err)
	}
	rep.CompactInfo = &cinfo
	stats := eng.Stats()
	rep.StatsAfter = &stats
	addCheck(cinfo.Watermark > first.SnapshotVersion,
		fmt.Sprintf("compaction watermark v%d advanced past old cursor v%d (window=%d)", cinfo.Watermark, first.SnapshotVersion, window))
	addStep("compact", true,
		fmt.Sprintf("watermark=v%d snapshot_tickets=%d retained_commits=%d reclaimed=%d; stats oldest=v%d version=v%d",
			cinfo.Watermark, cinfo.SnapshotTickets, cinfo.RetainedCommits, cinfo.ReclaimedVersions, stats.OldestVersion, stats.Version),
		nil, 0)

	// Restart once more after compaction: compacted files must be self-sufficient.
	if err := eng.Close(); err != nil {
		return rep, fmt.Errorf("close after compact: %w", err)
	}
	eng, err = engine.Open(engine.Config{DataDir: opts.DataDir, RetainVersions: window, Now: clock.Now})
	if err != nil {
		return rep, fmt.Errorf("reopen after compact: %w", err)
	}

	// The cursor created just before the burst (pinned inside the new window)
	// must still page correctly after compaction + restart, matching the ref.
	winIDs, winScanMax, werr := drainWithRef("window_cursor_after_compact_restart", windowCursor, sample.Status, 3)
	if werr != nil {
		addCheck(false, "in-window cursor chain after compaction/restart: "+werr.Error())
	}
	rep.WindowChainIDs = winIDs
	addCheck(len(winIDs) > 0, fmt.Sprintf("in-window cursor v%d chain survived compaction+restart (%d ids, max scan %d)", windowSnapV, len(winIDs), winScanMax))

	// Phase 8: resume_expired_cursor — the original v3 cursor is now outside
	// the window and must fail with a distinct, classifiable error.
	_, errExp := eng.List(ctx, ticket.Query{Cursor: firstCursor})
	if errExp == nil {
		addCheck(false, fmt.Sprintf("expected expired cursor error for v%d after compaction, got page", first.SnapshotVersion))
		rep.ExpiredCursorErr = ""
	} else {
		rep.ExpiredCursorErr = errExp.Error()
		expired := errors.Is(errExp, ticket.ErrCursorExpired)
		addCheck(expired, "old cursor returns explicit CURSOR_EXPIRED error: "+errExp.Error())
		// The reference still answers the same frozen page from its full copies.
		rp, rerr := ref.List(ctx, ticket.Query{Cursor: firstCursor})
		addCheck(rerr == nil && reflect.DeepEqual(idsOf(rp.Items), []string{"J-2"}),
			fmt.Sprintf("reference oracle still serves v%d (J-2) while engine reports expiry", first.SnapshotVersion))
	}
	addStep("resume_expired_cursor", errors.Is(errExp, ticket.ErrCursorExpired),
		"expired cursor rejected with explicit error: "+rep.ExpiredCursorErr, nil, 0)

	rep.OK = len(rep.Failures) == 0
	return rep, nil
}

func parseMaxSampleTime(s *SampleInput) int64 {
	var max int64
	for _, t := range s.Initial {
		if ts, err := time.Parse(time.RFC3339, t.UpdatedAt); err == nil {
			if m := ts.UnixMilli(); m > max {
				max = m
			}
		}
	}
	return max
}

func idsOf(items []ticket.Ticket) []string {
	out := make([]string, 0, len(items))
	for _, t := range items {
		out = append(out, t.ID)
	}
	return out
}

func containsID(ids []string, id string) bool {
	for _, x := range ids {
		if x == id {
			return true
		}
	}
	return false
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}

// WriteTranscript writes the report as indented JSON.
func WriteTranscript(path string, rep *Report) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, raw, 0o644)
}
