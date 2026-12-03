package engine

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"example.com/service-pilot/s04/internal/ticket"
)

// on-disk framing for the append-only commit log and the compacted snapshot.
//
// commits.log:  sequence of frames, each [uint32 BE payloadLen][JSON walFrame].
// snapshot.dat: one frame [uint32 BE payloadLen][JSON snapshotData].
//
// The commit log is the write-ahead history of logical versions. Compaction
// replaces it with the retained suffix (versions > watermark) plus a snapshot
// materialized at the watermark.

const (
	opUpsert = "upsert"
	opDelete = "delete"

	metaFileName     = "meta.json"
	commitsFileName  = "commits.log"
	snapshotFileName = "snapshot.dat"
)

// walFrame is one committed logical version. The service applies exactly one
// mutating operation per version, which makes "number of committed logical
// versions" a precise retention unit.
type walFrame struct {
	Version int64          `json:"v"`
	Op      string         `json:"op"`
	Ticket  *ticket.Ticket `json:"ticket,omitempty"`
	ID      string         `json:"id,omitempty"`
}

type snapshotData struct {
	Format    string          `json:"format"`
	Watermark int64           `json:"watermark"`
	Tickets   []ticket.Ticket `json:"tickets"`
}

type metaData struct {
	Format         string `json:"format"`
	Version        int64  `json:"version"`
	OldestVersion  int64  `json:"oldest_version"`
	RetainVersions int    `json:"retain_versions"`
	Snapshot       string `json:"snapshot,omitempty"`
}

func encodeFrameJSON(v any) ([]byte, error) {
	payload, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	frame := make([]byte, 4+len(payload))
	binary.BigEndian.PutUint32(frame[0:4], uint32(len(payload)))
	copy(frame[4:], payload)
	return frame, nil
}

// appendFrame writes one framed record to w.
func appendFrame(w io.Writer, v any) error {
	frame, err := encodeFrameJSON(v)
	if err != nil {
		return err
	}
	_, err = w.Write(frame)
	return err
}

// readFrames decodes every frame in a file. Truncated/torn trailing frames
// are reported as errors so a corrupt log is never silently served.
func readFrames(path string) ([]walFrame, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var frames []walFrame
	off := 0
	for off < len(data) {
		if len(data)-off < 4 {
			return nil, fmt.Errorf("%s: truncated length prefix at offset %d", path, off)
		}
		n := int(binary.BigEndian.Uint32(data[off : off+4]))
		off += 4
		if n == 0 || off+n > len(data) {
			return nil, fmt.Errorf("%s: bad frame length %d at offset %d", path, n, off-4)
		}
		var f walFrame
		if err := json.Unmarshal(data[off:off+n], &f); err != nil {
			return nil, fmt.Errorf("%s: frame json: %w", path, err)
		}
		frames = append(frames, f)
		off += n
	}
	return frames, nil
}

func readSnapshot(path string) (*snapshotData, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if len(data) < 4 {
		return nil, fmt.Errorf("snapshot %s too short", path)
	}
	n := int(binary.BigEndian.Uint32(data[0:4]))
	if 4+n > len(data) {
		return nil, fmt.Errorf("snapshot %s: truncated payload", path)
	}
	var snap snapshotData
	if err := json.Unmarshal(data[4:4+n], &snap); err != nil {
		return nil, fmt.Errorf("snapshot %s json: %w", path, err)
	}
	return &snap, nil
}

// writeSnapshotAtomic writes snapshot.dat via a temp file + rename so a
// compaction crash never leaves a half snapshot behind.
func writeSnapshotAtomic(dir string, snap snapshotData) error {
	payload, err := json.Marshal(snap)
	if err != nil {
		return err
	}
	tmp := filepath.Join(dir, snapshotFileName+".tmp")
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	frame := make([]byte, 4+len(payload))
	binary.BigEndian.PutUint32(frame[0:4], uint32(len(payload)))
	copy(frame[4:], payload)
	if _, err := f.Write(frame); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, filepath.Join(dir, snapshotFileName))
}

func writeMetaAtomic(dir string, m metaData) error {
	payload, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	tmp := filepath.Join(dir, metaFileName+".tmp")
	if err := os.WriteFile(tmp, payload, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, filepath.Join(dir, metaFileName))
}

// rewriteCommits replaces commits.log with the given frames. The caller must
// have closed any existing append handle. On Windows the file is reopened by
// the caller afterwards.
func rewriteCommits(path string, frames []walFrame) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	var buf bytes.Buffer
	for _, fr := range frames {
		if err := appendFrame(&buf, fr); err != nil {
			_ = f.Close()
			return err
		}
	}
	if _, err := f.Write(buf.Bytes()); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}
