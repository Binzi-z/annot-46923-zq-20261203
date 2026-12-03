package replay_test

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"

	"example.com/service-pilot/s04/internal/replay"
)

// TestTaskReplay runs the exact local inputs task/sample.json and
// task/replay-cases.json through the seven-phase sequence and checks every
// page against the full-copy reference model. It is the rerunnable acceptance
// test for the task's replay specification.
func TestTaskReplay(t *testing.T) {
	root := replay.RepoRoot()
	sample, err := replay.LoadSample(filepath.Join(root, "task", "sample.json"))
	if err != nil {
		t.Fatalf("load sample: %v", err)
	}
	cases, err := replay.LoadCases(filepath.Join(root, "task", "replay-cases.json"))
	if err != nil {
		t.Fatalf("load cases: %v", err)
	}
	if cases.HistoryWindowVersions != 6 {
		t.Fatalf("expected historyWindowVersions=6 from task input, got %d", cases.HistoryWindowVersions)
	}

	rep, err := replay.Run(context.Background(), sample, cases, replay.Options{
		DataDir:        filepath.Join(t.TempDir(), "state"),
		WindowVersions: cases.HistoryWindowVersions,
	})
	if err != nil {
		t.Fatalf("replay run error: %v", err)
	}

	raw, _ := json.MarshalIndent(rep, "", "  ")
	t.Logf("replay report:\n%s", raw)

	if !rep.OK {
		for _, f := range rep.Failures {
			t.Errorf("CHECK FAILED: %s", f)
		}
		t.Fatalf("replay scenario had %d failed checks", len(rep.Failures))
	}

	// Explicit headline assertions from the task's replay-cases.json.
	if len(rep.FirstPageIDs) != 1 || rep.FirstPageIDs[0] != "J-1" {
		t.Fatalf("first page = %v, want [J-1]", rep.FirstPageIDs)
	}
	wantResume := []string{"J-2", "J-3"}
	if len(rep.ResumeChainIDs) != len(wantResume) {
		t.Fatalf("resume chain = %v, want %v", rep.ResumeChainIDs, wantResume)
	}
	for i := range wantResume {
		if rep.ResumeChainIDs[i] != wantResume[i] {
			t.Fatalf("resume chain = %v, want %v", rep.ResumeChainIDs, wantResume)
		}
	}
	if rep.ExpiredCursorErr == "" {
		t.Fatal("expected an explicit expired-cursor error after compaction")
	}
	if rep.CompactInfo == nil || rep.CompactInfo.Watermark <= 3 {
		t.Fatalf("compaction watermark = %+v, want > pinned v3", rep.CompactInfo)
	}
}
