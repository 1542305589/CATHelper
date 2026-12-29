package daemon

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/healthcheck"
)

const (
	catmonitorHealthTimeout    = 60 * time.Second
	catmonitorHealthBinaryTTL  = 60 * time.Second
	catmonitorSnapshotMinAge   = 30 * time.Second
	catmonitorSnapshotMaxAge   = 180 * time.Second
	catmonitorSnapshotFallback = 60 * time.Second
)

type daemonHealthState struct {
	mu        sync.Mutex
	result    healthcheck.Result
	fetchedAt time.Time
	inflight  chan struct{}
}

func (d *Daemon) catmonitorSnapshotPath() string {
	p := strings.TrimSpace(d.cfg.CatmonitorSnapshot)
	if p == "" {
		return ""
	}
	if strings.EqualFold(filepath.Ext(p), ".json") {
		return p
	}
	if info, err := os.Stat(p); err == nil && !info.IsDir() {
		return p
	}
	return filepath.Join(p, "snapshot.json")
}

type catmonitorSnapshotEnvelope struct {
	Timestamp         time.Time                   `json:"timestamp"`
	RefreshIntervalMS int64                       `json:"refresh_interval_ms"`
	Health            *healthcheck.Score          `json:"health"`
	Collectors        []healthcheck.CollectorInfo `json:"collectors"`
}

// readCatmonitorSnapshot parses either CATMonitor's global snapshot.json
// (health nested under "health") or the direct HealthScore JSON emitted by
// `catmonitor health -o json`. fresh=false with Available=true means a stale
// but parseable snapshot that can still be shown if binary fallback fails.
func readCatmonitorSnapshot(path string) (fresh bool, res healthcheck.Result) {
	res = healthcheck.Result{SnapshotPath: path}
	raw, err := os.ReadFile(path)
	if err != nil {
		res.Error = fmt.Sprintf("read snapshot: %v", err)
		return false, res
	}
	var env catmonitorSnapshotEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		res.Error = fmt.Sprintf("parse snapshot: %v", err)
		return false, res
	}
	var hs healthcheck.Score
	if env.Health != nil {
		hs = *env.Health
	} else {
		if err := json.Unmarshal(raw, &hs); err != nil {
			res.Error = fmt.Sprintf("parse health score: %v", err)
			return false, res
		}
	}
	if !hs.Valid() {
		res.Error = "snapshot has no health score"
		return false, res
	}
	res.Available = true
	res.Source = "snapshot"
	res.Collectors = env.Collectors
	res.ApplyScore(hs)
	if res.Timestamp.IsZero() {
		res.Timestamp = env.Timestamp
	}
	now := time.Now()
	if res.Timestamp.IsZero() {
		res.Stale = true
		res.Error = "snapshot timestamp missing"
		res.FetchedAt = now
		return false, res
	}
	age := now.Sub(res.Timestamp)
	if age < 0 {
		age = 0
	}
	res.AgeSec = math.Round(age.Seconds()*10) / 10
	maxAge := catmonitorSnapshotFallback
	if env.RefreshIntervalMS > 0 {
		maxAge = time.Duration(env.RefreshIntervalMS) * 3 * time.Millisecond
		if maxAge < catmonitorSnapshotMinAge {
			maxAge = catmonitorSnapshotMinAge
		}
		if maxAge > catmonitorSnapshotMaxAge {
			maxAge = catmonitorSnapshotMaxAge
		}
	}
	if age > maxAge {
		res.Stale = true
		res.Error = fmt.Sprintf("snapshot stale (age %.1fs > %.1fs)", age.Seconds(), maxAge.Seconds())
		res.FetchedAt = now
		return false, res
	}
	res.FetchedAt = now
	return true, res
}

func (d *Daemon) runCatmonitorHealth(ctx context.Context) healthcheck.Result {
	bin := strings.TrimSpace(d.cfg.CatmonitorBin)
	if bin == "" {
		return healthcheck.Result{Error: "catmonitor binary not configured (--catmonitor-bin)"}
	}
	cctx, cancel := context.WithTimeout(ctx, catmonitorHealthTimeout)
	defer cancel()
	args := []string{"health", "-o", "json"}
	if cfgPath := strings.TrimSpace(d.cfg.CatmonitorConfig); cfgPath != "" {
		args = append(args, "--config", cfgPath)
	}
	cmd := exec.CommandContext(cctx, bin, args...)
	if wd := strings.TrimSpace(d.cfg.CatmonitorWorkdir); wd != "" {
		cmd.Dir = wd
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		detail := strings.TrimSpace(stderr.String())
		if detail == "" {
			detail = strings.TrimSpace(stdout.String())
		}
		if detail != "" {
			return healthcheck.Result{Source: "binary", Error: fmt.Sprintf("catmonitor health failed: %v (%s)", err, detail)}
		}
		return healthcheck.Result{Source: "binary", Error: fmt.Sprintf("catmonitor health failed: %v", err)}
	}
	raw := bytes.TrimSpace(stdout.Bytes())
	var hs healthcheck.Score
	if err := json.Unmarshal(raw, &hs); err != nil {
		if start := bytes.IndexByte(raw, '{'); start >= 0 {
			if end := bytes.LastIndexByte(raw, '}'); end > start {
				_ = json.Unmarshal(raw[start:end+1], &hs)
			}
		}
		if !hs.Valid() {
			return healthcheck.Result{Source: "binary", Error: fmt.Sprintf("parse catmonitor health output: %v", err)}
		}
	}
	if !hs.Valid() {
		return healthcheck.Result{Source: "binary", Error: "catmonitor health output has no health score"}
	}
	now := time.Now()
	res := healthcheck.Result{
		Available: true,
		Source:    "binary",
		FetchedAt: now,
	}
	res.ApplyScore(hs)
	if res.Timestamp.IsZero() {
		res.Timestamp = now
	}
	res.AgeSec = 0
	return res
}

func (d *Daemon) storeHealthResult(res healthcheck.Result) {
	d.health.mu.Lock()
	d.health.result = res
	d.health.fetchedAt = time.Now()
	d.health.mu.Unlock()
}

func (d *Daemon) finishHealthFetch(ch chan struct{}, res healthcheck.Result) {
	d.health.mu.Lock()
	d.health.result = res
	d.health.fetchedAt = time.Now()
	if d.health.inflight == ch {
		d.health.inflight = nil
	}
	close(ch)
	d.health.mu.Unlock()
}

// GetHealth returns the node's health check result. A fresh CATMonitor snapshot
// wins; a missing/invalid/stale snapshot falls back to executing the configured
// catmonitor binary once (cached with single-flight to avoid repeated runs).
func (d *Daemon) GetHealth(ctx context.Context, force bool) healthcheck.Result {
	path := d.catmonitorSnapshotPath()
	if !force && path != "" {
		if fresh, snap := readCatmonitorSnapshot(path); fresh {
			d.storeHealthResult(snap)
			return snap
		}
	}

	d.health.mu.Lock()
	if !force && !d.health.fetchedAt.IsZero() &&
		d.health.result.Source == "binary" &&
		time.Since(d.health.fetchedAt) < catmonitorHealthBinaryTTL {
		res := d.health.result
		d.health.mu.Unlock()
		return res
	}
	if ch := d.health.inflight; ch != nil {
		d.health.mu.Unlock()
		select {
		case <-ch:
			return d.GetHealth(ctx, false)
		case <-ctx.Done():
			return healthcheck.Result{Error: ctx.Err().Error()}
		}
	}
	ch := make(chan struct{})
	d.health.inflight = ch
	d.health.mu.Unlock()

	var stale healthcheck.Result
	hasStale := false
	snapshotErr := ""
	if path != "" {
		fresh, snap := readCatmonitorSnapshot(path)
		if fresh {
			d.finishHealthFetch(ch, snap)
			return snap
		}
		if snap.Available || snap.Grade != "" || len(snap.Components) > 0 {
			stale = snap
			hasStale = true
		}
		snapshotErr = snap.Error
	}
	binRes := d.runCatmonitorHealth(ctx)
	final := binRes
	if !binRes.Available {
		if hasStale {
			stale.Available = true
			stale.Stale = true
			stale.Source = "snapshot"
			if stale.Error != "" {
				stale.Error = stale.Error + "; " + binRes.Error
			} else {
				stale.Error = binRes.Error
			}
			final = stale
		} else {
			if snapshotErr != "" && binRes.Error != "" {
				final.Error = snapshotErr + "; " + binRes.Error
			} else if snapshotErr != "" {
				final.Error = snapshotErr
			}
			final.SnapshotPath = path
		}
	}
	if final.FetchedAt.IsZero() {
		final.FetchedAt = time.Now()
	}
	d.finishHealthFetch(ch, final)
	return final
}

func (d *Daemon) handleDaemonHealth(w http.ResponseWriter, r *http.Request) {
	force := r.URL.Query().Get("refresh") == "1" || r.URL.Query().Get("force") == "1"
	writeJSON(w, d.GetHealth(r.Context(), force))
}
