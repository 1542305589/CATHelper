package center

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

const kpiAggregatePullTimeout = 10 * time.Second

// kpiAggregateResponse mirrors the daemon's /daemon/kpi/aggregate response.
type kpiAggregateResponse struct {
	Node        string                        `json:"node,omitempty"`
	WindowSec   int64                         `json:"window_sec"`
	WindowStart int64                         `json:"window_start"`
	WindowEnd   int64                         `json:"window_end"`
	SampleCount int                           `json:"sample_count"`
	MetricNames []string                      `json:"metric_names,omitempty"`
	Vals        map[string]map[string]float64 `json:"vals"`
}

type kpiPullTarget struct {
	addr    string
	baseURL string
	key     string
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
		for _, d := range b.Daemons {
			targets = append(targets, kpiPullTarget{
				addr:    d.Addr(),
				baseURL: d.BaseURL(),
				key:     d.Key,
			})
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
			results[i].resp, results[i].err = pullDaemonKPIAggregate(target.baseURL, target.key, windowSec)
		}(i, targets[i])
	}
	wg.Wait()

	for _, result := range results {
		addr := result.target.addr
		if result.err != nil {
			c.logf("KPI pull: business=%s daemon=%s: %v", due.name, addr, result.err)
			c.resetMissingKPIDaemon(due.name, addr)
			continue
		}
		node := kpiNodeLabel(result.resp.Node, addr)
		if len(result.resp.Vals) == 0 {
			c.resetMissingKPIDaemon(due.name, addr)
			c.kpiDet.resetNodeStreaks(kpiNodeKey(due.name, node))
			continue
		}
		// Compare a daemon's window only with its own previous window_end, never
		// with center wall-clock time: nodes may have a fixed clock offset. A
		// non-advancing window means no new raw samples, so treat it as a missing
		// cycle and reset consecutive-anomaly state instead of counting stale data.
		if result.resp.WindowEnd > 0 {
			prevEnd, err := c.kpi.LatestAggregateWindowEnd(due.name, addr)
			if err == nil && result.resp.WindowEnd <= prevEnd {
				c.logf("KPI pull: business=%s daemon=%s stale window_end=%d (previous=%d)", due.name, addr, result.resp.WindowEnd, prevEnd)
				c.resetMissingKPIDaemon(due.name, addr)
				c.kpiDet.resetNodeStreaks(kpiNodeKey(due.name, node))
				continue
			}
		}
		rows, err := c.kpi.InsertAggregated(kpiAggregateSample{
			Business:    due.name,
			Daemon:      addr,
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
			c.logf("KPI pull: store aggregate business=%s daemon=%s: %v", due.name, addr, err)
			c.resetMissingKPIDaemon(due.name, addr)
			continue
		}
		if rows == 0 || len(result.resp.Vals) == 0 {
			c.resetMissingKPIDaemon(due.name, addr)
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

func pullDaemonKPIAggregate(baseURL, key string, windowSec int64) (kpiAggregateResponse, error) {
	var resp kpiAggregateResponse
	body, err := json.Marshal(struct {
		WindowSec int64 `json:"window_sec"`
	}{WindowSec: windowSec})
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
	client := &http.Client{Timeout: kpiAggregatePullTimeout}
	httpResp, err := client.Do(req)
	if err != nil {
		return resp, err
	}
	defer httpResp.Body.Close()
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
