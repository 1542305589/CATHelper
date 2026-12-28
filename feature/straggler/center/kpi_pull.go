package center

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/protocol"
)

const (
	kpiAggregatePullTimeout = 10 * time.Second
	kpiMetadataPullTimeout  = 3 * time.Second
)

// kpiAggregateResponse mirrors the daemon's /daemon/kpi/aggregate response.
type kpiAggregateResponse struct {
	ProtocolVersion int                           `json:"protocol_version"`
	Role            string                        `json:"role,omitempty"`
	Node            string                        `json:"node,omitempty"`
	WindowSec       int64                         `json:"window_sec"`
	WindowStart     int64                         `json:"window_start"`
	WindowEnd       int64                         `json:"window_end"`
	SampleCount     int                           `json:"sample_count"`
	MetricNames     []string                      `json:"metric_names,omitempty"`
	Processes       []kpiProcessInfo              `json:"processes,omitempty"`
	Vals            map[string]map[string]float64 `json:"vals"`
}

type kpiPullTarget struct {
	addr      string
	baseURL   string
	key       string
	container string
	kpiDir    string
}

func kpiPullDaemonID(addr, container string) string {
	if container == "" {
		return addr
	}
	return addr + "#" + container
}

func kpiPullNodeLabel(node, addr, container string) string {
	label := kpiNodeLabel(node, addr)
	if container == "" {
		return label
	}
	return label + "[" + container + "]"
}

type kpiPullResult struct {
	target kpiPullTarget
	resp   kpiAggregateResponse
	err    error
}

// runKPIDetection pulls window aggregates concurrently from all matched daemons
// of one business, stores only those aggregate values for this detection cycle,
// and then runs the center-side space/active/persistence detection on them.
func (c *Center) runKPIDetection(due kpiDueBusiness) (kpiCycleResult, error) {
	var res kpiCycleResult
	if c.kpi == nil || c.kpiDet == nil {
		return res, fmt.Errorf("kpi store disabled")
	}
	nowUnix := c.kpiDet.currentTime().Unix()
	windowSec := int64(due.interval.Seconds())
	if windowSec < 5 {
		due.interval = defaultKPIDetectInterval
		windowSec = int64(due.interval.Seconds())
	}
	cycleEnd := nowUnix - nowUnix%windowSec

	c.mu.Lock()
	targets := make([]kpiPullTarget, 0)
	if b := c.biz[due.name]; b != nil {
		if len(b.Targets) > 0 && len(b.Daemons) == 0 {
			for _, t := range b.Targets {
				if d := c.nodes[t.NodeAddr]; d != nil {
					targets = append(targets, kpiPullTarget{
						addr: t.NodeAddr, baseURL: d.BaseURL(), key: d.Key,
						container: t.Container, kpiDir: t.KPIDir,
					})
				}
			}
		} else {
			for _, d := range b.Daemons {
				targets = append(targets, kpiPullTarget{
					addr:    d.Addr(),
					baseURL: d.BaseURL(),
					key:     d.Key,
				})
			}
		}
	}
	c.mu.Unlock()

	results := make([]kpiPullResult, len(targets))
	var wg sync.WaitGroup
	for i := range targets {
		wg.Add(1)
		go func(i int, target kpiPullTarget) {
			defer wg.Done()
			results[i].target = target
			if target.key == "" {
				results[i].err = fmt.Errorf("daemon is not matched")
				return
			}
			results[i].resp, results[i].err = pullDaemonKPIAggregateTargetWithTimeout(
				target.baseURL, target.key, windowSec, target.container, target.kpiDir, kpiAggregatePullTimeout)
		}(i, targets[i])
	}
	wg.Wait()

	for _, result := range results {
		addr := result.target.addr
		daemonID := kpiPullDaemonID(addr, result.target.container)
		if result.err != nil {
			c.logf("KPI pull: business=%s daemon=%s: %v", due.name, daemonID, result.err)
			c.resetMissingKPIDaemon(due.name, daemonID)
			continue
		}
		node := kpiPullNodeLabel(result.resp.Node, addr, result.target.container)
		if len(result.resp.Vals) == 0 {
			c.resetMissingKPIDaemon(due.name, daemonID)
			c.kpiDet.resetNodeStreaks(kpiNodeKey(due.name, node))
			continue
		}
		// Compare a daemon's window only with its own previous window_end, never
		// with center wall-clock time: nodes may have a fixed clock offset. A
		// non-advancing window means no new raw samples, so treat it as a missing
		// cycle and reset consecutive-anomaly state instead of counting stale data.
		if result.resp.WindowEnd > 0 {
			prevEnd, err := c.kpi.LatestAggregateWindowEnd(due.name, daemonID)
			if err == nil && result.resp.WindowEnd <= prevEnd {
				c.logf("KPI pull: business=%s daemon=%s stale window_end=%d (previous=%d)", due.name, daemonID, result.resp.WindowEnd, prevEnd)
				c.resetMissingKPIDaemon(due.name, daemonID)
				c.kpiDet.resetNodeStreaks(kpiNodeKey(due.name, node))
				continue
			}
		}
		rows, err := c.kpi.InsertAggregated(kpiAggregateSample{
			Business:    due.name,
			Daemon:      daemonID,
			Node:        node,
			Ts:          cycleEnd,
			WindowSec:   windowSec,
			WindowStart: result.resp.WindowStart,
			WindowEnd:   result.resp.WindowEnd,
			SampleCount: result.resp.SampleCount,
			MetricNames: result.resp.MetricNames,
			Vals:        result.resp.Vals,
		})
		if err != nil {
			c.logf("KPI pull: store aggregate business=%s daemon=%s: %v", due.name, daemonID, err)
			c.resetMissingKPIDaemon(due.name, daemonID)
			continue
		}
		if processes := processesFromAggregateResponse(node, result.resp); len(processes) > 0 {
			if err := c.kpi.ReplaceNodeProcesses(due.name, node, processes); err != nil {
				c.logf("KPI pull: store processes business=%s daemon=%s: %v", due.name, daemonID, err)
			}
		}
		if rows == 0 || len(result.resp.Vals) == 0 {
			c.resetMissingKPIDaemon(due.name, daemonID)
			if c.kpiDet != nil {
				c.kpiDet.resetNodeStreaks(kpiNodeKey(due.name, node))
			}
		}
	}

	return c.kpiDet.runForBusinessAggregated(due.name, due.interval, cycleEnd, due.bandLow, due.bandHigh, due.kmeansK, due.ns, due.refAdmitRatio, due.persistCount)
}

// resetMissingKPIDaemon clears consecutive-anomaly state for a daemon that did
// not return a usable aggregate this cycle. Prior node labels are looked up from
// stored rows because a failed request cannot report the daemon's hostname.
func (c *Center) resetMissingKPIDaemon(business, daemon string) {
	if c.kpiDet == nil {
		return
	}
	seen := make(map[string]bool)
	if c.kpi != nil {
		if nodes, err := c.kpi.DaemonNodes(business, daemon); err == nil {
			for _, node := range nodes {
				if node == "" || seen[node] {
					continue
				}
				seen[node] = true
				c.kpiDet.resetNodeStreaks(kpiNodeKey(business, node))
			}
		}
	}
	fallback := kpiNodeLabel("", daemon)
	if fallback != "" && !seen[fallback] {
		c.kpiDet.resetNodeStreaks(kpiNodeKey(business, fallback))
	}
}

// refreshKPIMetadata pulls lightweight live metadata from matched daemons when
// the center has no stored KPI data yet (typically before the first detection
// cycle). With passive pull, no rows exist until a detection tick; without this
// the filter modal would show "no latest KPI data" and no metric options even
// though daemons already have raw KPI data. It records metric names and the
// device inventory without inserting a fake detection cycle.
func (c *Center) refreshKPIMetadata(business string) {
	if c.kpi == nil {
		return
	}
	c.mu.Lock()
	b := c.biz[business]
	targets := make([]kpiPullTarget, 0)
	intervalSec := int64(defaultKPIDetectInterval.Seconds())
	if b != nil {
		intervalSec = int64(kpiBusinessInterval(b, c.cfg.KPIDetectInterval).Seconds())
		if len(b.Targets) > 0 && len(b.Daemons) == 0 {
			for _, t := range b.Targets {
				if d := c.nodes[t.NodeAddr]; d != nil {
					targets = append(targets, kpiPullTarget{
						addr: t.NodeAddr, baseURL: d.BaseURL(), key: d.Key,
						container: t.Container, kpiDir: t.KPIDir,
					})
				}
			}
		} else {
			for _, d := range b.Daemons {
				targets = append(targets, kpiPullTarget{
					addr:    d.Addr(),
					baseURL: d.BaseURL(),
					key:     d.Key,
				})
			}
		}
	}
	c.mu.Unlock()
	if b == nil || len(targets) == 0 {
		return
	}
	if intervalSec < 5 {
		intervalSec = int64(defaultKPIDetectInterval.Seconds())
	}

	results := make([]kpiPullResult, len(targets))
	var wg sync.WaitGroup
	for i := range targets {
		wg.Add(1)
		go func(i int, target kpiPullTarget) {
			defer wg.Done()
			results[i].target = target
			if target.key == "" {
				results[i].err = fmt.Errorf("daemon is not matched")
				return
			}
			results[i].resp, results[i].err = pullDaemonKPIAggregateTargetWithTimeout(
				target.baseURL, target.key, intervalSec, target.container, target.kpiDir, kpiMetadataPullTimeout)
		}(i, targets[i])
	}
	wg.Wait()

	devicesByNode := make(map[string]map[int]bool)
	processesByNode := make(map[string]map[int]kpiProcessInfo)
	metricSet := make(map[string]bool)
	for _, result := range results {
		if result.err != nil {
			continue
		}
		node := kpiPullNodeLabel(result.resp.Node, result.target.addr, result.target.container)
		devices := devicesByNode[node]
		if devices == nil {
			devices = make(map[int]bool)
			devicesByNode[node] = devices
		}
		procs := processesByNode[node]
		if procs == nil {
			procs = make(map[int]kpiProcessInfo)
			processesByNode[node] = procs
		}
		for _, process := range processesFromAggregateResponse(node, result.resp) {
			if existing, ok := procs[process.PID]; !ok || process.Comm != "" || existing.Comm == "" {
				procs[process.PID] = process
			}
		}
		for deviceKey, metrics := range result.resp.Vals {
			for metric := range metrics {
				if metric != "" {
					metricSet[metric] = true
				}
			}
			if isPythonGCProcessMetrics(metrics) {
				continue
			}
			if device, err := strconv.Atoi(deviceKey); err == nil && device >= 0 {
				devices[device] = true
			}
		}
		for _, metric := range result.resp.MetricNames {
			if metric != "" {
				metricSet[metric] = true
			}
		}
	}
	if len(metricSet) > 0 {
		names := make([]string, 0, len(metricSet))
		for name := range metricSet {
			names = append(names, name)
		}
		sort.Strings(names)
		if err := c.kpi.InsertMetricNames(business, names); err != nil {
			c.logf("KPI metadata: store metric names business=%s: %v", business, err)
		}
	}
	for node, set := range devicesByNode {
		if len(set) == 0 {
			continue
		}
		devices := make([]int, 0, len(set))
		for device := range set {
			devices = append(devices, device)
		}
		sort.Ints(devices)
		if err := c.kpi.ReplaceNodeDevices(business, node, devices); err != nil {
			c.logf("KPI metadata: store devices business=%s node=%s: %v", business, node, err)
		}
	}
	for node, set := range processesByNode {
		if len(set) == 0 {
			continue
		}
		processes := make([]kpiProcessInfo, 0, len(set))
		for _, process := range set {
			processes = append(processes, process)
		}
		sort.Slice(processes, func(i, j int) bool { return processes[i].PID < processes[j].PID })
		if err := c.kpi.ReplaceNodeProcesses(business, node, processes); err != nil {
			c.logf("KPI metadata: store processes business=%s node=%s: %v", business, node, err)
		}
	}
}

func processesFromAggregateResponse(node string, resp kpiAggregateResponse) []kpiProcessInfo {
	byPID := make(map[int]kpiProcessInfo)
	for _, process := range resp.Processes {
		if process.PID <= 0 {
			continue
		}
		process.Node = node
		byPID[process.PID] = process
	}
	for deviceKey, metrics := range resp.Vals {
		if !isPythonGCProcessMetrics(metrics) {
			continue
		}
		pid, err := strconv.Atoi(deviceKey)
		if err != nil || pid < 0 {
			continue
		}
		if existing, ok := byPID[pid]; !ok {
			byPID[pid] = kpiProcessInfo{Node: node, PID: pid}
		} else if existing.Comm == "" {
			existing.Node = node
			byPID[pid] = existing
		}
	}
	out := make([]kpiProcessInfo, 0, len(byPID))
	for _, process := range byPID {
		out = append(out, process)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].PID < out[j].PID })
	return out
}

func pullDaemonKPIAggregate(baseURL, key string, windowSec int64) (kpiAggregateResponse, error) {
	return pullDaemonKPIAggregateWithTimeout(baseURL, key, windowSec, kpiAggregatePullTimeout)
}

func pullDaemonKPIAggregateWithTimeout(baseURL, key string, windowSec int64, timeout time.Duration) (kpiAggregateResponse, error) {
	return pullDaemonKPIAggregateTargetWithTimeout(baseURL, key, windowSec, "", "", timeout)
}

func pullDaemonKPIAggregateTargetWithTimeout(baseURL, key string, windowSec int64, container, kpiDir string, timeout time.Duration) (kpiAggregateResponse, error) {
	var resp kpiAggregateResponse
	body, err := json.Marshal(struct {
		WindowSec int64  `json:"window_sec"`
		Container string `json:"container,omitempty"`
		KPIDir    string `json:"kpi_dir,omitempty"`
	}{WindowSec: windowSec, Container: container, KPIDir: kpiDir})
	if err != nil {
		return resp, err
	}
	target := strings.TrimRight(baseURL, "/") + "/daemon/kpi/aggregate"
	req, err := http.NewRequest(http.MethodPost, target, bytes.NewReader(body))
	if err != nil {
		return resp, fmt.Errorf("build aggregate request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Match-Key", key)
	protocol.Set(req.Header)
	client := &http.Client{Timeout: timeout}
	httpResp, err := client.Do(req)
	if err != nil {
		return resp, err
	}
	defer httpResp.Body.Close()
	if !protocol.Check(httpResp.Header) {
		return resp, protocol.ErrIncompatible
	}
	if httpResp.StatusCode < 200 || httpResp.StatusCode >= 300 {
		msg, _ := io.ReadAll(io.LimitReader(httpResp.Body, 512))
		return resp, fmt.Errorf("daemon returned %d: %s", httpResp.StatusCode, strings.TrimSpace(string(msg)))
	}
	raw, err := io.ReadAll(io.LimitReader(httpResp.Body, maxKPIReportBytes+1))
	if err != nil {
		return resp, fmt.Errorf("read aggregate response: %w", err)
	}
	if len(raw) > maxKPIReportBytes {
		return resp, fmt.Errorf("aggregate response too large")
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return resp, fmt.Errorf("decode aggregate response: %w", err)
	}
	if resp.Vals == nil {
		resp.Vals = map[string]map[string]float64{}
	}
	return resp, nil
}
