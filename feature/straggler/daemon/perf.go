package daemon

import (
	"encoding/json"
	"net/http"

	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/perf"
)

// handlePerfInfo returns this node's performance test environment.
func (d *Daemon) handlePerfInfo(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	info := perf.DetectEnv(ctx, d.cfg.SnapshotDir)
	if info.Health == nil || !info.Health.Available {
		if h := d.GetHealth(ctx, false); h.Available {
			info.Health = perf.HealthInfoFromResult(h, d.cfg.SnapshotDir)
		} else if info.Health == nil {
			info.Health = &perf.HealthInfo{
				Available:   false,
				SnapshotDir: d.cfg.SnapshotDir,
				Error:       h.Error,
			}
		} else if info.Health.Error == "" {
			info.Health.Error = h.Error
		}
	}
	writeJSON(w, info)
}

// handlePerfTest executes the requested performance tests on this node.
func (d *Daemon) handlePerfTest(w http.ResponseWriter, r *http.Request) {
	if !d.requireManagedKey(w, r) {
		return
	}
	var cfg perf.NodeConfig
	if err := json.NewDecoder(r.Body).Decode(&cfg); err != nil {
		http.Error(w, "invalid perf test body", http.StatusBadRequest)
		return
	}
	cfg.SnapshotDir = d.cfg.SnapshotDir
	res := perf.RunNodeTests(r.Context(), cfg)
	writeJSON(w, res)
}
