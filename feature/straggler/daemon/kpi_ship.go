package daemon

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

const (
	kpiWatchInterval = 200 * time.Millisecond
	kpiReadChunk     = 4 << 20 // at most 4 MiB of new lines per tick
	kpiErrLogEvery   = 30 * time.Second
)

// kpiShipSample is one NPU sample read from the local KPI JSONL. CPU-only JSONL
// lines are filtered out before this struct is built.
type kpiShipSample struct {
	Ts       int64                          `json:"ts"`
	Vals     map[string]map[string]float64  `json:"vals,omitempty"`
	PythonGC map[string]kpiPythonGCSnapshot `json:"python_gc,omitempty"`
}

// kpiTailer follows the newest straggler_kpi_*.jsonl file by inode+size+offset.
// It only consumes complete (newline-terminated) lines; a trailing partial line is
// left for the next tick.
type kpiTailer struct {
	dir     string
	path    string
	info    os.FileInfo
	offset  int64
	started bool
}

// readNew returns NPU samples from the newly appended complete lines. The first
// call after a daemon start anchors at EOF (no historical backfill); after a file
// rotation it starts at offset 0 so the new file is consumed from its beginning.
func (t *kpiTailer) readNew() ([]kpiShipSample, error) {
	path, err := latestKPIFileByModTime(t.dir)
	if err != nil {
		return nil, err
	}
	info, err := os.Stat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	if !t.started {
		t.started = true
		t.path = path
		t.info = info
		t.offset = info.Size()
		return nil, nil
	}
	if t.path != path || t.info == nil || !os.SameFile(t.info, info) {
		// New day / rename / delete+recreate: consume the new file from the start.
		t.path = path
		t.info = info
		t.offset = 0
	}
	if info.Size() < t.offset {
		// Truncated in place.
		t.offset = 0
	}
	if info.Size() == t.offset {
		t.info = info
		return nil, nil
	}

	samples, newOffset, err := readKPILines(path, t.offset, info.Size())
	if err != nil {
		return nil, err
	}
	t.offset = newOffset
	t.info = info
	return samples, nil
}

// latestKPIFileByModTime returns the newest straggler_kpi_*.jsonl by mtime. mtime
// (not just the date suffix) avoids switching away from a file that is still
// being appended during the midnight rollover.
func latestKPIFileByModTime(dir string) (string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return "", fmt.Errorf("read kpi dir: %w", err)
	}
	type candidate struct {
		path string
		mod  time.Time
		name string
	}
	var candidates []candidate
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasPrefix(name, "straggler_kpi_") || !strings.HasSuffix(name, ".jsonl") {
			continue
		}
		path := filepath.Join(dir, name)
		info, err := os.Stat(path) // follow symlinks, matching os.Stat in readNew
		if err != nil || info.IsDir() {
			continue
		}
		candidates = append(candidates, candidate{
			path: path,
			mod:  info.ModTime(),
			name: name,
		})
	}
	if len(candidates) == 0 {
		return "", fmt.Errorf("no straggler_kpi_*.jsonl in %s", dir)
	}
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].mod.Equal(candidates[j].mod) {
			return candidates[i].name < candidates[j].name
		}
		return candidates[i].mod.Before(candidates[j].mod)
	})
	return candidates[len(candidates)-1].path, nil
}

// readKPILines reads [offset, size), consumes only newline-terminated lines, and
// returns NPU samples (lines with a non-empty vals) plus the new offset. It never
// advances past the last newline, so a partially written line is retried later.
func readKPILines(path string, offset, size int64) ([]kpiShipSample, int64, error) {
	if size <= offset {
		return nil, offset, nil
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, offset, err
	}
	defer f.Close()
	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		return nil, offset, err
	}

	end := size
	if end-offset > kpiReadChunk {
		end = offset + kpiReadChunk
	}
	buf := make([]byte, end-offset)
	n, err := io.ReadFull(f, buf)
	if err != nil && err != io.ErrUnexpectedEOF && err != io.EOF {
		return nil, offset, err
	}
	buf = buf[:n]
	lastNL := bytes.LastIndexByte(buf, '\n')
	if lastNL < 0 {
		return nil, offset, nil
	}
	complete := buf[:lastNL]
	lines := bytes.Split(complete, []byte{'\n'})
	samples := make([]kpiShipSample, 0, len(lines))
	for _, line := range lines {
		line = bytes.TrimSpace(line)
		if len(line) == 0 {
			continue
		}
		var sample kpiShipSample
		if err := json.Unmarshal(line, &sample); err != nil {
			continue
		}
		if len(sample.Vals) == 0 && len(sample.PythonGC) == 0 {
			continue // CPU-only line
		}
		samples = append(samples, sample)
	}
	return samples, offset + int64(lastNL) + 1, nil
}
