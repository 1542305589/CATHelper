package center

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/protocol"
)

const nodeMatchBusiness = "__node__"

func (c *Center) ensureNodesLocked() {
	if c.nodes == nil {
		c.nodes = make(map[string]*Daemon)
	}
}

func nodeAddr(ip string, port int) string {
	return fmt.Sprintf("%s:%d", strings.TrimSpace(ip), port)
}

func (c *Center) nodeStatusViewsLocked() []daemonStatus {
	c.ensureNodesLocked()
	out := make([]daemonStatus, 0, len(c.nodes))
	for _, d := range c.nodes {
		out = append(out, daemonStatus{
			IP: d.IP, Port: d.Port, State: daemonState(d), CollectWait: d.collectWait,
			Iterations: d.reportedIterations, ReportEtaMs: c.daemonReportEtaLocked(d),
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].IP != out[j].IP {
			return out[i].IP < out[j].IP
		}
		return out[i].Port < out[j].Port
	})
	return out
}

func (c *Center) handleListNodes(w http.ResponseWriter, r *http.Request) {
	c.mu.Lock()
	nodes := c.nodeStatusViewsLocked()
	c.mu.Unlock()
	writeJSON(w, map[string]any{"nodes": nodes})
}

func (c *Center) handleAddNode(w http.ResponseWriter, r *http.Request) {
	var req struct {
		IP   string `json:"ip"`
		Port int    `json:"port"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || strings.TrimSpace(req.IP) == "" || req.Port <= 0 {
		http.Error(w, `invalid body: {"ip","port"}`, http.StatusBadRequest)
		return
	}
	req.IP = strings.TrimSpace(req.IP)
	c.mu.Lock()
	c.ensureNodesLocked()
	if _, exists := c.nodes[nodeAddr(req.IP, req.Port)]; exists {
		c.mu.Unlock()
		http.Error(w, "node already exists", http.StatusConflict)
		return
	}
	d := &Daemon{IP: req.IP, Port: req.Port}
	c.nodes[d.Addr()] = d
	c.save()
	view := c.nodeStatusViewsLocked()
	c.mu.Unlock()
	go c.tryMatchNode(d)
	for _, n := range view {
		if n.IP == d.IP && n.Port == d.Port {
			writeJSON(w, map[string]any{"status": "added", "node": n})
			return
		}
	}
	writeJSON(w, map[string]any{"status": "added"})
}

func (c *Center) handleRemoveNode(w http.ResponseWriter, r *http.Request) {
	ip := strings.TrimSpace(r.URL.Query().Get("ip"))
	port, _ := strconv.Atoi(r.URL.Query().Get("port"))
	addr := nodeAddr(ip, port)
	c.mu.Lock()
	c.ensureNodesLocked()
	d := c.nodes[addr]
	if d == nil {
		c.mu.Unlock()
		http.Error(w, "node not found", http.StatusNotFound)
		return
	}
	for _, b := range c.biz {
		for _, target := range b.Targets {
			if target.NodeAddr == addr {
				c.mu.Unlock()
				http.Error(w, fmt.Sprintf("node %s is used by business %s", addr, b.Name), http.StatusConflict)
				return
			}
		}
	}
	c.unmatchDaemonLocked(d)
	delete(c.nodes, addr)
	c.save()
	c.mu.Unlock()
	writeJSON(w, map[string]string{"status": "removed"})
}

func (c *Center) handleMatchNode(w http.ResponseWriter, r *http.Request) {
	var req struct {
		IP   string `json:"ip"`
		Port int    `json:"port"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || strings.TrimSpace(req.IP) == "" || req.Port <= 0 {
		http.Error(w, `invalid body: {"ip","port"}`, http.StatusBadRequest)
		return
	}
	addr := nodeAddr(req.IP, req.Port)
	c.mu.Lock()
	c.ensureNodesLocked()
	d := c.nodes[addr]
	c.mu.Unlock()
	if d == nil {
		http.Error(w, "node not found", http.StatusNotFound)
		return
	}
	c.tryMatchNode(d)
	c.mu.Lock()
	state := daemonState(d)
	c.mu.Unlock()
	if state != "healthy" {
		if state == "incompatible" {
			http.Error(w, protocol.IncompatibleMessage(), http.StatusBadGateway)
			return
		}
		http.Error(w, "node match failed", http.StatusBadGateway)
		return
	}
	writeJSON(w, map[string]string{"status": "matched"})
}

func (c *Center) handleUnmatchNode(w http.ResponseWriter, r *http.Request) {
	var req struct {
		IP   string `json:"ip"`
		Port int    `json:"port"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || strings.TrimSpace(req.IP) == "" || req.Port <= 0 {
		http.Error(w, `invalid body: {"ip","port"}`, http.StatusBadRequest)
		return
	}
	addr := nodeAddr(req.IP, req.Port)
	c.mu.Lock()
	c.ensureNodesLocked()
	d := c.nodes[addr]
	if d == nil {
		c.mu.Unlock()
		http.Error(w, "node not found", http.StatusNotFound)
		return
	}
	c.unmatchDaemonLocked(d)
	c.save()
	c.mu.Unlock()
	writeJSON(w, map[string]string{"status": "unmatched"})
}

func (c *Center) targetContainersForNode(nodeAddr string) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	seen := make(map[string]bool)
	for _, b := range c.biz {
		for _, t := range b.Targets {
			if t.NodeAddr == nodeAddr && t.Container != "" {
				seen[t.Container] = true
			}
		}
	}
	out := make([]string, 0, len(seen))
	for name := range seen {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// syncNodeContainers tells a node daemon which containers are bound by center
// businesses; the daemon merges this set with its locally added containers.
func (c *Center) syncNodeContainers(d *Daemon) {
	if d == nil {
		return
	}
	containers := c.targetContainersForNode(d.Addr())
	if _, err := doJSON(http.MethodPost, d.BaseURL()+"/daemon/containers/sync", map[string]any{"containers": containers}, d.Key); err != nil {
		c.logf("node %s sync containers: %v", d.Addr(), err)
	}
}

// verifyDaemonProtocol performs a read-only handshake before any mutation: the
// daemon must answer with this exact protocol header and JSON version/role.
func verifyDaemonProtocol(d *Daemon) error {
	st, err := daemonMatchStatus(d, "")
	if err != nil {
		return err
	}
	if st == nil || !protocol.ValidVersion(st.ProtocolVersion) || st.Role != protocol.DaemonRole {
		return protocol.ErrIncompatible
	}
	return nil
}

func (c *Center) tryMatchNode(d *Daemon) {
	if err := verifyDaemonProtocol(d); err != nil {
		c.mu.Lock()
		c.ensureNodesLocked()
		if c.nodes[d.Addr()] == d {
			if errors.Is(err, protocol.ErrIncompatible) {
				d.matchState = "incompatible"
				d.healthy = false
				d.Key = ""
			}
			c.save()
		}
		c.mu.Unlock()
		c.logf("node %s protocol check: %v", d.Addr(), err)
		return
	}
	c.mu.Lock()
	c.ensureNodesLocked()
	if c.nodes[d.Addr()] != d {
		c.mu.Unlock()
		return
	}
	key := randomKey()
	d.Key = key
	c.save()
	c.mu.Unlock()

	body := map[string]any{
		"center_addr":      c.selfURL(),
		"key":              key,
		"business":         nodeMatchBusiness,
		"daemon":           d.Addr(),
		"protocol_version": protocol.Version,
	}
	resp, err := doJSON(http.MethodPost, d.BaseURL()+"/daemon/match", body, "")

	c.mu.Lock()
	c.ensureNodesLocked()
	if c.nodes[d.Addr()] != d || d.Key != key {
		c.mu.Unlock()
		return
	}
	if err != nil {
		d.Key = ""
		if errors.Is(err, protocol.ErrIncompatible) {
			d.matchState = "incompatible"
			d.healthy = false
		}
		c.save()
		c.mu.Unlock()
		c.logf("node %s match: %v", d.Addr(), err)
		return
	}
	if pv, _ := resp["protocol_version"].(float64); !protocol.ValidVersion(int(pv)) || resp["role"] != protocol.DaemonRole {
		d.Key = ""
		d.matchState = "incompatible"
		d.healthy = false
		c.save()
		c.mu.Unlock()
		c.logf("node %s match: %s", d.Addr(), protocol.IncompatibleMessage())
		return
	}
	cw, _ := resp["collect_wait"].(float64)
	d.collectWait = int64(cw)
	if capable, ok := resp["round_token_supported"].(bool); ok {
		d.tokenCapable = capable
	}
	if eta, ok := resp["report_eta_ms"].(float64); ok && eta > 0 {
		d.reportEtaMs = int64(eta)
		d.reportEtaAt = time.Now()
	}
	if raw, ok := resp["containers"]; ok {
		if data, err := json.Marshal(raw); err == nil {
			var caps []containerCapabilities
			if json.Unmarshal(data, &caps) == nil {
				d.containerCaps = containerCapabilitiesMap(caps)
			}
		}
	}
	d.matchState = "healthy"
	d.healthy = true
	d.failCount = 0
	c.mu.Unlock()
	go c.syncNodeContainers(d)
}

func (c *Center) applyNodeProbeLocked(p daemonProbe) bool {
	d := p.d
	c.ensureNodesLocked()
	if c.nodes[d.Addr()] != d || p.key != d.Key {
		return false
	}
	if !p.healthOK {
		d.failCount++
		if d.failCount >= probeFailLimit {
			d.healthy = false
			d.matchState = ""
		}
		return false
	}
	if !p.protocolOK {
		d.failCount = 0
		d.healthy = false
		d.matchState = "incompatible"
		return false
	}
	d.failCount = 0
	d.healthy = true
	if p.key == "" {
		d.matchState = "unmatched"
		return false
	}
	if p.stErr != nil {
		if errors.Is(p.stErr, protocol.ErrIncompatible) {
			d.matchState = "incompatible"
			d.healthy = false
			return false
		}
		d.matchState = ""
		return false
	}
	if p.st == nil || !protocol.ValidVersion(p.st.ProtocolVersion) || p.st.Role != protocol.DaemonRole {
		d.matchState = "incompatible"
		d.healthy = false
		return false
	}
	switch {
	case p.st.Matched:
		d.matchState = "healthy"
		d.containerCaps = containerCapabilitiesMap(p.st.Containers)
		if p.st.CollectWait > 0 {
			d.collectWait = p.st.CollectWait
		}
		if p.st.Iterations > 0 {
			d.reportedIterations = p.st.Iterations
		}
		if p.st.ReportEtaMs > 0 {
			d.reportEtaMs = p.st.ReportEtaMs
			d.reportEtaAt = time.Now()
		}
		d.tokenCapable = p.st.RoundTokenSupported
	case p.st.Other:
		d.matchState = "other"
		return samePort(p.st.Center, c.cfg.Port)
	default:
		d.matchState = "unmatched"
		return d.Key != "" && p.st != nil && p.st.State == "running"
	}
	return false
}
