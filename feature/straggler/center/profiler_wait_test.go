package center

import (
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestWaitProfilerTargetRoundPersistsFailureProgress(t *testing.T) {
	dir := t.TempDir()
	c := New(Config{DataDir: dir, Port: 1})
	t.Cleanup(func() {
		if c.kpi != nil {
			_ = c.kpi.Close()
		}
	})
	b := &Business{Name: "biz", progress: newProgressLog()}
	c.mu.Lock()
	c.biz["biz"] = b
	c.mu.Unlock()
	rawDir := c.profilerRawDir("biz", "r1")
	if err := os.MkdirAll(rawDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(rawDir, "partial.db"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	ts := started.Format("20060102-150405")
	b.progress.begin(1, started)
	round := &ProfilerRound{
		Business: "biz", Token: "r1",
		Targets: map[string]*ProfilerTargetState{
			profilerTargetKey("51.62.10.86:15424", "qwen4-35b-a3b-tp4"): {
				NodeAddr: "51.62.10.86:15424", Container: "qwen4-35b-a3b-tp4",
				Status: "failed", Stage: "collect", Reason: "dyno_trigger_failed", Error: "dyno failed",
			},
		},
	}
	c.waitProfilerTargetRound(b, round, started, 0, 1, false)

	rr := serveCenter(c, http.MethodGet, "/center/business/biz/progress?ts="+ts, "", nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("progress status = %d, body = %s", rr.Code, rr.Body.String())
	}
	var snap progressSnapshot
	if err := json.Unmarshal(rr.Body.Bytes(), &snap); err != nil {
		t.Fatal(err)
	}
	if len(snap.Lines) == 0 {
		t.Fatal("selected failed profiler round has no persisted progress lines")
	}
	found := false
	for _, line := range snap.Lines {
		if strings.Contains(line.Text, "dyno_trigger_failed") && strings.Contains(line.Text, "dyno failed") {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("progress lines missing failure detail: %+v", snap.Lines)
	}
	if _, err := os.Stat(rawDir); !os.IsNotExist(err) {
		t.Fatalf("failed round raw upload dir was not removed: %v", err)
	}
}

func TestWaitProfilerTargetRoundReschedulesNextTrigger(t *testing.T) {
	for _, tc := range []struct {
		name       string
		reschedule bool
	}{
		{name: "manual_or_kpi", reschedule: true},
		{name: "no_reschedule", reschedule: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := New(Config{DataDir: t.TempDir(), Port: 1})
			t.Cleanup(func() {
				if c.kpi != nil {
					_ = c.kpi.Close()
				}
			})
			started := time.Now()
			oldNext := started.Add(2 * time.Hour)
			b := &Business{Name: "biz", IntervalSec: 600, NextTrigger: oldNext, progress: newProgressLog()}
			c.mu.Lock()
			c.biz["biz"] = b
			c.mu.Unlock()
			b.progress.begin(1, started)
			round := &ProfilerRound{
				Business: "biz", Token: "r1",
				Targets: map[string]*ProfilerTargetState{
					profilerTargetKey("10.0.0.1:15424", "worker-a"): {
						NodeAddr: "10.0.0.1:15424", Container: "worker-a",
						Status: "failed", Stage: "collect", Reason: "test_failed", Error: "boom",
					},
				},
			}
			c.waitProfilerTargetRound(b, round, started, 0, 1, tc.reschedule)
			if tc.reschedule {
				want := started.Add(600 * time.Second)
				if d := b.NextTrigger.Sub(want); d < -2*time.Second || d > 2*time.Second {
					t.Fatalf("NextTrigger = %s, want %s", b.NextTrigger, want)
				}
			} else if !b.NextTrigger.Equal(oldNext) {
				t.Fatalf("NextTrigger = %s, want unchanged %s", b.NextTrigger, oldNext)
			}
		})
	}
}

func TestCleanupStaleProfilerRawDirsKeepsResults(t *testing.T) {
	dir := t.TempDir()
	staleRaw := filepath.Join(dir, "biz", "1700000000000000000", "raw", "rank0.db")
	if err := os.MkdirAll(filepath.Dir(staleRaw), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(staleRaw, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	resultDir := filepath.Join(dir, "biz", "20261228-150405")
	if err := os.MkdirAll(resultDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(resultDir, "cycle.json"), []byte(`{}`), 0o644); err != nil {
		t.Fatal(err)
	}

	c := New(Config{DataDir: dir, Port: 1})
	t.Cleanup(func() {
		if c.kpi != nil {
			_ = c.kpi.Close()
		}
	})
	if _, err := os.Stat(filepath.Dir(filepath.Dir(staleRaw))); !os.IsNotExist(err) {
		t.Fatalf("stale raw round dir was not removed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(resultDir, "cycle.json")); err != nil {
		t.Fatalf("result dir was removed: %v", err)
	}
}

func TestProfilerTargetFailureLabelIncludesDetails(t *testing.T) {
	st := &ProfilerTargetState{
		NodeAddr: "51.62.10.86:15424", Container: "qwen4-35b-a3b-tp4",
		Status: "failed", Stage: "collect", Reason: "dyno_trigger_failed", Error: "dyno commandStatus=not_effective",
	}
	got := profilerTargetFailureLabel(st)
	for _, want := range []string{
		"51.62.10.86:15424/qwen4-35b-a3b-tp4",
		"status=failed",
		"stage=collect",
		"reason=dyno_trigger_failed",
		"error=dyno commandStatus=not_effective",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("failure label %q missing %q", got, want)
		}
	}
}
