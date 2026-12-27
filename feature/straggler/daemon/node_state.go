package daemon

import (
	"encoding/json"
	"os"
	"path/filepath"
	"time"
)

// nodeMatchState is the persistent host-daemon match identity. It lets a host
// daemon remain managed by the same center across process restarts.
type nodeMatchState struct {
	CenterAddr string `json:"center_addr,omitempty"`
	MatchKey   string `json:"match_key,omitempty"`
	Business   string `json:"business,omitempty"`
	DaemonID   string `json:"daemon_id,omitempty"`
}

func (d *Daemon) nodeStatePath() string {
	if d.cfg.StateDir == "" {
		return ""
	}
	return filepath.Join(d.cfg.StateDir, "node_state.json")
}

func (d *Daemon) loadNodeState() {
	path := d.nodeStatePath()
	if path == "" {
		return
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return
	}
	var st nodeMatchState
	if json.Unmarshal(raw, &st) != nil || st.CenterAddr == "" || st.MatchKey == "" {
		return
	}
	d.mu.Lock()
	d.centerAddr = st.CenterAddr
	d.matchKey = st.MatchKey
	d.business = st.Business
	d.daemonID = st.DaemonID
	d.state = "managed"
	d.nextRun = time.Time{}
	d.mu.Unlock()
}

func (d *Daemon) saveNodeStateLocked() {
	path := d.nodeStatePath()
	if path == "" {
		return
	}
	if err := os.MkdirAll(d.cfg.StateDir, 0o755); err != nil {
		return
	}
	if d.state != "managed" || d.centerAddr == "" || d.matchKey == "" {
		_ = os.Remove(path)
		return
	}
	raw, err := json.MarshalIndent(nodeMatchState{
		CenterAddr: d.centerAddr,
		MatchKey:   d.matchKey,
		Business:   d.business,
		DaemonID:   d.daemonID,
	}, "", "  ")
	if err != nil {
		return
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err == nil {
		_ = os.Rename(tmp, path)
	}
}
