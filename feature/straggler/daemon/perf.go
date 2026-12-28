package daemon

import (
	"encoding/json"
	"net/http"

	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/perf"
)

// handlePerfInfo returns this node's performance test environment.
func (d *Daemon) handlePerfInfo(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, perf.DetectEnv(r.Context(), d.cfg.SnapshotDir))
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
