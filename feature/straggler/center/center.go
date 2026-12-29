package center

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/config"
)

// Center is the center-node service: business CRUD + persistence, plus (in
// later stages) daemon matching, health probing, and merged detection.
type Center struct {
	cfg            Config
	mu             sync.Mutex
	detectMu       sync.Mutex           // serializes detection (process-wide config globals)
	biz            map[string]*Business // name → business (persisted)
	nodes          map[string]*Daemon   // node addr "ip:port" → persistent node daemon
	profilerRounds map[string]*ProfilerRound
	metrics        *metricsStore // vllm TTFT/TPOT time series (in-memory)
	kpi            *kpiStore     // KPI time series + card allowlists (SQLite)
	kpiDet         *kpiDetector  // KPI time/space detector (10s loop)
	logf           func(format string, args ...any)
}

// New creates a Center, loading persisted state from cfg.DataDir.
func New(cfg Config) *Center {
	if cfg.Port <= 0 {
		cfg.Port = 8080
	}
	if cfg.DataDir == "" {
		cfg.DataDir = "center_data"
	}
	if cfg.Interval <= 0 {
		cfg.Interval = 10 * time.Minute
	}
	if cfg.KPIDetectInterval <= 0 {
		cfg.KPIDetectInterval = 10 * time.Second
	}
	c := &Center{
		cfg:            cfg,
		biz:            make(map[string]*Business),
		nodes:          make(map[string]*Daemon),
		profilerRounds: make(map[string]*ProfilerRound),
		metrics:        newMetricsStore(),
		logf:           func(format string, args ...any) { fmt.Fprintf(os.Stderr, "[CENTER] "+format+"\n", args...) },
	}
	// Ensure the data dir exists at startup (created lazily if absent), so a
	// fresh --center-data-dir is ready before the first CRUD / result write.
	_ = os.MkdirAll(c.cfg.DataDir, 0o755)
	c.cleanupStaleProfilerRawDirs()
	if ks, err := newKPIStore(filepath.Join(c.cfg.DataDir, "kpi.db"), c.logf); err != nil {
		c.logf("KPI store disabled: %v", err)
	} else {
		c.kpi = ks
		c.kpiDet = newKPIDetector(ks, c.metrics, c.logf)
		c.metrics.store = ks
		c.metrics.logf = c.logf
	}
	c.load()
	return c
}

// Run starts the HTTP server and the heartbeat/schedule loops until ctx is done.
func (c *Center) Run(ctx context.Context) error {
	defer func() {
		if c.kpi != nil {
			_ = c.kpi.Close()
		}
	}()
	srv := c.httpServer()
	ln, err := net.Listen("tcp", fmt.Sprintf(":%d", c.cfg.Port))
	if err != nil {
		return fmt.Errorf("HTTP listen :%d: %w", c.cfg.Port, err)
	}
	c.logf("center HTTP server listening on :%d (data=%s)", c.cfg.Port, c.cfg.DataDir)
	srvErr := make(chan error, 1)
	go func() {
		if err := srv.Serve(ln); err != nil && err != http.ErrServerClosed {
			srvErr <- err
		}
	}()

	go c.heartbeatLoop()
	go c.healthLoop(ctx)
	go c.scheduleLoop()
	go c.metricsLoop()
	go c.kpiDetectLoop(ctx)
	go c.kpiRetentionLoop(ctx)

	select {
	case <-ctx.Done():
		_ = srv.Close()
		return nil
	case err := <-srvErr:
		return err
	}
}

// ---------------------------------------------------------------------------
// Persistence
// ---------------------------------------------------------------------------

func (c *Center) statePath() string {
	return filepath.Join(c.cfg.DataDir, "businesses.json")
}

func (c *Center) load() {
	raw, err := os.ReadFile(c.statePath())
	if err != nil {
		return
	}
	var st persistedState
	if json.Unmarshal(raw, &st) != nil {
		return
	}
	for _, n := range st.Nodes {
		if n == nil || strings.TrimSpace(n.IP) == "" || n.Port <= 0 {
			continue
		}
		n.IP = strings.TrimSpace(n.IP)
		c.nodes[n.Addr()] = n
	}
	for _, b := range st.Businesses {
		if b.Name != "" {
			if b.KPIDetectIntervalSec <= 0 {
				defaultDetect := c.cfg.KPIDetectInterval
				if defaultDetect < 5*time.Second {
					defaultDetect = defaultKPIDetectInterval
				}
				b.KPIDetectIntervalSec = int64(defaultDetect.Seconds())
			}
			// Single-level detection: the deprecated report interval always mirrors
			// the single detection interval for compatibility.
			b.KPIReportIntervalSec = b.KPIDetectIntervalSec
			if b.Iterations <= 0 {
				b.Iterations = defaultBusinessIterations
			}
			b.KPINSigma = b.KPINSigma.Normalized()
			b.KPIAnomalyPersistCount = b.NormalizedKPIAnomalyPersistCount()
			b.KPIReferenceAdmitRatio = b.NormalizedKPIReferenceAdmitRatio()
			if b.Thresholds == (config.Thresholds{}) {
				b.Thresholds = c.cfg.Thresholds
			} else {
				b.Thresholds = b.Thresholds.Normalized()
			}
			b.progress = newProgressLog()
			minInterval := int64(c.reportTimeoutLocked(b, c.healthyBusinessDaemonsLocked(b)) + businessPostProcessSec)
			if b.IntervalSec > 0 && b.IntervalSec < minInterval {
				c.logf("business %s: interval_sec %d below current minimum %d; keeping (grandfather)", b.Name, b.IntervalSec, minInterval)
			}
			c.biz[b.Name] = b
		}
	}
}

func (c *Center) save() {
	_ = os.MkdirAll(c.cfg.DataDir, 0o755)
	nodes := make([]*Daemon, 0, len(c.nodes))
	for _, n := range c.nodes {
		nodes = append(nodes, n)
	}
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].Addr() < nodes[j].Addr() })
	st := persistedState{Businesses: c.listLocked(), Nodes: nodes}
	data, err := json.MarshalIndent(st, "", "  ")
	if err != nil {
		return
	}
	_ = os.WriteFile(c.statePath(), data, 0o644)
}

// ---------------------------------------------------------------------------
// CRUD (callers must hold c.mu for the *Locked variants)
// ---------------------------------------------------------------------------

func (c *Center) listLocked() []*Business {
	out := make([]*Business, 0, len(c.biz))
	for _, b := range c.biz {
		out = append(out, b)
	}
	return out
}

// Business returns a copy-free view of one business (nil if absent).
func (c *Center) Business(name string) *Business {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.biz[name]
}

func (c *Center) daemonIndex(b *Business, ip string, port int) int {
	for i, d := range b.Daemons {
		if d.IP == ip && d.Port == port {
			return i
		}
	}
	return -1
}

// daemonConflictLocked returns another business that already owns the daemon
// address ip:port. A daemon can be matched to at most one business at a time.
func (c *Center) daemonConflictLocked(businessName, ip string, port int) *Business {
	ip = strings.TrimSpace(ip)
	for _, b := range c.biz {
		if b == nil || b.Name == businessName {
			continue
		}
		for _, d := range b.Daemons {
			if d == nil {
				continue
			}
			if strings.TrimSpace(d.IP) == ip && d.Port == port {
				return b
			}
		}
	}
	return nil
}

// OK reports the center's own health (mirrors a daemon's /healthz shape).
func (c *Center) OK() bool { return true }
