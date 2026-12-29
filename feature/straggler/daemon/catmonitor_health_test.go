package daemon

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func writeHealthSnapshotFile(t *testing.T, path string, ts time.Time, direct bool) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	score := map[string]any{
		"score": 92, "grade": "Excellent", "server_type": "accelerated",
		"components": map[string]any{
			"cpu": map[string]any{"score": 24, "max": 25, "deductions": []map[string]any{{"rule": "usage>80%", "penalty": 2.5}}},
		},
		"missing_components": []map[string]any{{"component": "chassis", "reason": "无硬件或被过滤"}},
		"timestamp":          ts.Format(time.RFC3339Nano),
	}
	var payload any = score
	if !direct {
		payload = map[string]any{
			"timestamp":           ts.Format(time.RFC3339Nano),
			"refresh_interval_ms": 5000,
			"health":              score,
			"collectors":          []map[string]any{{"name": "cpu", "component": "cpu", "enabled": true, "status": "ok"}},
		}
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestDaemonHealthUsesFreshSnapshot(t *testing.T) {
	dir := t.TempDir()
	writeHealthSnapshotFile(t, filepath.Join(dir, "snapshot.json"), time.Now(), false)
	d := New(Config{CatmonitorSnapshot: dir}, nil)
	res := d.GetHealth(context.Background(), false)
	if !res.Available || res.Source != "snapshot" || res.Stale || res.Score != 92 || res.Grade != "Excellent" {
		t.Fatalf("fresh snapshot result = %+v", res)
	}
	if res.Components["cpu"].Score != 24 || len(res.Components["cpu"].Deductions) != 1 {
		t.Fatalf("components = %+v", res.Components)
	}
	if len(res.MissingComponents) != 1 || res.MissingComponents[0].Component != "chassis" {
		t.Fatalf("missing = %+v", res.MissingComponents)
	}
}

func TestDaemonHealthStaleSnapshotRetainsDataWhenBinaryMissing(t *testing.T) {
	dir := t.TempDir()
	writeHealthSnapshotFile(t, filepath.Join(dir, "snapshot.json"), time.Now().Add(-10*time.Minute), false)
	d := New(Config{CatmonitorSnapshot: filepath.Join(dir, "snapshot.json")}, nil)
	res := d.GetHealth(context.Background(), false)
	if !res.Available || !res.Stale || res.Score != 92 || res.Grade != "Excellent" {
		t.Fatalf("stale snapshot result = %+v", res)
	}
	if res.Error == "" {
		t.Fatal("stale fallback failure should expose error")
	}
}

func TestDaemonHealthAcceptsDirectHealthScoreJSON(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "health.json")
	writeHealthSnapshotFile(t, path, time.Now(), true)
	d := New(Config{CatmonitorSnapshot: path}, nil)
	res := d.GetHealth(context.Background(), false)
	if !res.Available || res.Source != "snapshot" || res.Score != 92 {
		t.Fatalf("direct health score result = %+v", res)
	}
}
