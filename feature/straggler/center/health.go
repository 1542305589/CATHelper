package center

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/healthcheck"
	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/protocol"
)

const (
	healthRefreshInterval = 30 * time.Second
	healthFetchTimeout    = 70 * time.Second
)

type nodeHealthView struct {
	NodeAddr   string             `json:"node_addr"`
	Containers []string           `json:"containers,omitempty"`
	NodeState  string             `json:"node_state"`
	Health     healthcheck.Result `json:"health"`
	Error      string             `json:"error,omitempty"`
}

func (c *Center) healthLoop(ctx context.Context) {
	c.refreshAllNodeHealth(ctx)
	ticker := time.NewTicker(healthRefreshInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.refreshAllNodeHealth(ctx)
		}
	}
}

func (c *Center) refreshAllNodeHealth(ctx context.Context) {
	c.mu.Lock()
	nodes := make([]*Daemon, 0, len(c.nodes))
	for _, d := range c.nodes {
		if d != nil {
			nodes = append(nodes, d)
		}
	}
	c.mu.Unlock()
	var wg sync.WaitGroup
	for _, d := range nodes {
		wg.Add(1)
		go func(d *Daemon) {
			defer wg.Done()
			c.refreshNodeHealth(ctx, d, false)
		}(d)
	}
	wg.Wait()
}

func (c *Center) fetchNodeHealth(ctx context.Context, d *Daemon, force bool) healthcheck.Result {
	target := d.BaseURL() + "/daemon/health"
	if force {
		target += "?refresh=1"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return healthcheck.Result{Error: err.Error(), FetchedAt: time.Now()}
	}
	if d.Key != "" {
		req.Header.Set("X-Match-Key", d.Key)
	}
	protocol.Set(req.Header)
	client := &http.Client{Timeout: healthFetchTimeout}
	resp, err := client.Do(req)
	if err != nil {
		return healthcheck.Result{Error: err.Error(), FetchedAt: time.Now()}
	}
	defer resp.Body.Close()
	if !protocol.Check(resp.Header) {
		return healthcheck.Result{Error: protocol.IncompatibleMessage(), FetchedAt: time.Now()}
	}
	if resp.StatusCode >= 300 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return healthcheck.Result{Error: fmt.Sprintf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw))), FetchedAt: time.Now()}
	}
	var res healthcheck.Result
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(&res); err != nil {
		return healthcheck.Result{Error: "decode health result: " + err.Error(), FetchedAt: time.Now()}
	}
	if res.FetchedAt.IsZero() {
		res.FetchedAt = time.Now()
	}
	return res
}

func (c *Center) refreshNodeHealth(ctx context.Context, d *Daemon, force bool) healthcheck.Result {
	if ctx == nil {
		ctx = context.Background()
	}
	fetchCtx, cancel := context.WithTimeout(ctx, healthFetchTimeout)
	defer cancel()
	res := c.fetchNodeHealth(fetchCtx, d, force)
	c.mu.Lock()
	if c.nodes[d.Addr()] == d {
		d.healthResult = res
		d.healthFetchedAt = time.Now()
	}
	c.mu.Unlock()
	return res
}

func (c *Center) handleAllNodeHealth(w http.ResponseWriter, r *http.Request) {
	force := r.URL.Query().Get("refresh") == "1" || r.URL.Query().Get("force") == "1"
	c.mu.Lock()
	c.ensureNodesLocked()
	nodes := make([]*Daemon, 0, len(c.nodes))
	for _, d := range c.nodes {
		if d != nil && daemonState(d) == "healthy" {
			nodes = append(nodes, d)
		}
	}
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].Addr() < nodes[j].Addr() })
	c.mu.Unlock()

	out := make([]nodeHealthView, 0, len(nodes))
	var refresh []*Daemon
	for _, d := range nodes {
		view := nodeHealthView{NodeAddr: d.Addr(), NodeState: daemonState(d)}
		c.mu.Lock()
		fetched := d.healthFetchedAt
		res := d.healthResult
		c.mu.Unlock()
		if fetched.IsZero() {
			view.Health = healthcheck.Result{Available: false, Error: "health check not collected yet"}
			view.Error = view.Health.Error
		} else {
			view.Health = res
			if !res.Available || res.Error != "" {
				view.Error = res.Error
			}
		}
		if force || fetched.IsZero() || time.Since(fetched) > healthRefreshInterval {
			refresh = append(refresh, d)
		}
		out = append(out, view)
	}
	for _, d := range refresh {
		go c.refreshNodeHealth(context.Background(), d, force)
	}
	writeJSON(w, map[string]any{"nodes": out})
}

func (c *Center) handleBusinessHealth(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	force := r.URL.Query().Get("refresh") == "1" || r.URL.Query().Get("force") == "1"
	c.mu.Lock()
	b := c.biz[name]
	if b == nil {
		c.mu.Unlock()
		http.Error(w, "business not found", http.StatusNotFound)
		return
	}
	type targetNode struct {
		addr       string
		containers []string
	}
	nodes := make([]targetNode, 0)
	byAddr := map[string]int{}
	if len(b.Targets) > 0 {
		for _, t := range b.Targets {
			idx, ok := byAddr[t.NodeAddr]
			if !ok {
				idx = len(nodes)
				byAddr[t.NodeAddr] = idx
				nodes = append(nodes, targetNode{addr: t.NodeAddr})
			}
			if t.Container != "" {
				nodes[idx].containers = append(nodes[idx].containers, t.Container)
			}
		}
	} else {
		for _, d := range b.Daemons {
			if d == nil {
				continue
			}
			addr := d.Addr()
			if _, ok := byAddr[addr]; ok {
				continue
			}
			byAddr[addr] = len(nodes)
			nodes = append(nodes, targetNode{addr: addr})
		}
	}
	out := make([]nodeHealthView, 0, len(nodes))
	var refreshNodes []*Daemon
	for _, n := range nodes {
		view := nodeHealthView{NodeAddr: n.addr, Containers: n.containers, NodeState: "disconnected"}
		d := c.nodes[n.addr]
		if d == nil {
			// Legacy embedded daemon lookup.
			for _, ld := range b.Daemons {
				if ld != nil && ld.Addr() == n.addr {
					d = ld
					break
				}
			}
		}
		if d == nil {
			view.Error = "node not found in center registry"
			view.Health = healthcheck.Result{Available: false, Error: view.Error}
		} else {
			view.NodeState = daemonState(d)
			if d.healthFetchedAt.IsZero() {
				view.Health = healthcheck.Result{Available: false, Error: "health check not collected yet"}
			} else {
				view.Health = d.healthResult
			}
			if force || d.healthFetchedAt.IsZero() || time.Since(d.healthFetchedAt) > healthRefreshInterval {
				refreshNodes = append(refreshNodes, d)
			}
		}
		out = append(out, view)
	}
	c.mu.Unlock()

	for _, d := range refreshNodes {
		go c.refreshNodeHealth(context.Background(), d, force)
	}
	writeJSON(w, map[string]any{"business": name, "nodes": out})
}
