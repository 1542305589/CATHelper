package daemon

import (
	"os"
	"path/filepath"
	"testing"
)

func noopLogf(string, ...any) {}

func TestResetProfilerRootClearsStaleFiles(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "stale.db"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	d := New(Config{ProfilerDir: root}, nil)
	if err := d.resetProfilerRoot(); err != nil {
		t.Fatalf("resetProfilerRoot: %v", err)
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("profiler root still has entries: %v", entries)
	}
}
