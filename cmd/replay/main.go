// Command replay runs the local task inputs (task/sample.json and
// task/replay-cases.json) through the seven-phase replay scenario and writes
// a transcript. It exits non-zero if any parity/check fails.
//
//	go run ./cmd/replay -task-dir task -data local-state/replay \
//	    -out observations/replay-transcript.json
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"

	"example.com/service-pilot/s04/internal/replay"
)

func main() {
	taskDir := flag.String("task-dir", "task", "directory containing sample.json and replay-cases.json")
	dataDir := flag.String("data", filepath.Join("local-state", "replay"), "local state directory for the replay run")
	out := flag.String("out", filepath.Join("observations", "replay-transcript.json"), "transcript JSON output path (empty = stdout only)")
	window := flag.Int("window", 0, "override historyWindowVersions from replay-cases.json (0 = use file)")
	traffic := flag.Int("traffic", 0, "extra traffic tickets before compaction (0 = window*2+4)")
	flag.Parse()

	sample, err := replay.LoadSample(filepath.Join(*taskDir, "sample.json"))
	if err != nil {
		fmt.Fprintf(os.Stderr, "load sample: %v\n", err)
		os.Exit(2)
	}
	cases, err := replay.LoadCases(filepath.Join(*taskDir, "replay-cases.json"))
	if err != nil {
		fmt.Fprintf(os.Stderr, "load cases: %v\n", err)
		os.Exit(2)
	}

	rep, err := replay.Run(context.Background(), sample, cases, replay.Options{
		DataDir:        *dataDir,
		WindowVersions: *window,
		TrafficTickets: *traffic,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "replay failed: %v\n", err)
		if rep != nil {
			_ = replay.WriteTranscript(*out, rep)
		}
		os.Exit(1)
	}

	if *out != "" {
		if err := replay.WriteTranscript(*out, rep); err != nil {
			fmt.Fprintf(os.Stderr, "write transcript: %v\n", err)
			os.Exit(2)
		}
	}
	raw, _ := json.MarshalIndent(rep, "", "  ")
	fmt.Println(string(raw))

	fmt.Printf("\n=== replay %s: %d steps, %d checks, %d failures ===\n",
		statusWord(rep.OK), len(rep.Steps), len(rep.Checks), len(rep.Failures))
	for _, s := range rep.Steps {
		mark := "PASS"
		if !s.OK {
			mark = "FAIL"
		}
		fmt.Printf("  [%s] %-24s %s\n", mark, s.Name, s.Detail)
	}
	if !rep.OK {
		for _, f := range rep.Failures {
			fmt.Fprintf(os.Stderr, "FAIL: %s\n", f)
		}
		os.Exit(1)
	}
}

func statusWord(ok bool) string {
	if ok {
		return "OK"
	}
	return "FAILED"
}
