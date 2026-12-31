package center

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"sort"
	"strings"

	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/perf"
)

const offlinePerfName = "__offline__"

// offlinePerfDaemonsLocked resolves the selected node addresses to matched
// host daemons. Empty selection falls back to all matched/healthy nodes.
func (c *Center) offlinePerfDaemonsLocked(selected []string) []*Daemon {
	c.ensureNodesLocked()
	seen := map[string]bool{}
	out := make([]*Daemon, 0, len(selected))
	add := func(d *Daemon) {
		if d == nil || seen[d.Addr()] {
			return
		}
		if d.matchState != "healthy" && !d.healthy {
			return
		}
		seen[d.Addr()] = true
		out = append(out, d)
	}
	if len(selected) > 0 {
		for _, addr := range selected {
			add(c.nodes[strings.TrimSpace(addr)])
		}
	} else {
		addrs := make([]string, 0, len(c.nodes))
		for addr := range c.nodes {
			addrs = append(addrs, addr)
		}
		sort.Strings(addrs)
		for _, addr := range addrs {
			add(c.nodes[addr])
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Addr() < out[j].Addr() })
	return out
}

func (c *Center) handleOfflinePerfRun(w http.ResponseWriter, r *http.Request) {
	raw, err := io.ReadAll(io.LimitReader(r.Body, 4<<20))
	if err != nil {
		http.Error(w, "read request body: "+err.Error(), http.StatusBadRequest)
		return
	}
	var req perf.RunRequest
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &req); err != nil {
			http.Error(w, "invalid json body", http.StatusBadRequest)
			return
		}
	}
	c.mu.Lock()
	daemons := c.offlinePerfDaemonsLocked(req.Nodes)
	c.mu.Unlock()
	if len(daemons) == 0 {
		http.Error(w, "no selected matched nodes", http.StatusConflict)
		return
	}
	r.Body = io.NopCloser(bytes.NewReader(raw))
	c.runPerfRequest(w, r, offlinePerfName, daemons)
}

func (c *Center) handleOfflinePerfStop(w http.ResponseWriter, r *http.Request) {
	c.perfStop(w, offlinePerfName)
}

func (c *Center) handleOfflinePerfStatus(w http.ResponseWriter, r *http.Request) {
	perfRunMu.Lock()
	var st perfRunState
	if cur := perfRuns[offlinePerfName]; cur != nil {
		st = clonePerfRunState(cur)
	}
	perfRunMu.Unlock()
	writeJSON(w, st)
}

func (c *Center) handleOfflinePerfResults(w http.ResponseWriter, r *http.Request) {
	round, err := c.loadPerfRound(offlinePerfName, r.URL.Query().Get("id"))
	if err != nil {
		http.Error(w, "no perf result yet", http.StatusNotFound)
		return
	}
	writeJSON(w, round)
}

func (c *Center) handleOfflinePerfHistory(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, map[string]any{"ids": c.perfRoundIDs(offlinePerfName)})
}

func (c *Center) handleOfflinePerfReport(w http.ResponseWriter, r *http.Request) {
	round, err := c.loadPerfRound(offlinePerfName, r.URL.Query().Get("id"))
	if err != nil {
		http.Error(w, "no perf report yet", http.StatusNotFound)
		return
	}
	if r.URL.Query().Get("format") == "text" {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = w.Write([]byte(round.ReportText))
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write([]byte(round.ReportHTML))
}

func (c *Center) handleOfflinePerfDetect(w http.ResponseWriter, r *http.Request) {
	round, err := c.loadPerfRound(offlinePerfName, r.URL.Query().Get("id"))
	if err != nil {
		http.Error(w, "no perf result yet", http.StatusNotFound)
		return
	}
	writeJSON(w, perf.DetectRound(round, perf.DetectionOptions{}))
}
