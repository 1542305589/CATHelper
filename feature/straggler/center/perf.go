package center

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/perf"
	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/protocol"
)

//go:embed perf.html
var perfHTML []byte

type perfRunState struct {
	Running    bool               `json:"running"`
	RunID      string             `json:"run_id,omitempty"`
	StartedAt  time.Time          `json:"started_at,omitempty"`
	FinishedAt time.Time          `json:"finished_at,omitempty"`
	Tests      []string           `json:"tests,omitempty"`
	Stopped    bool               `json:"stopped,omitempty"`
	Progress   *perfRunProgress   `json:"progress,omitempty"`
	cancel     context.CancelFunc `json:"-"`
}

var (
	perfRunMu sync.Mutex
	perfRuns  = map[string]*perfRunState{}
)

type perfDaemonInfo struct {
	daemon *Daemon
	info   perf.NodeInfo
	err    error
}

func (c *Center) perfHTTPClient(timeout time.Duration) *http.Client {
	if timeout <= 0 {
		timeout = 180 * time.Second
	}
	return &http.Client{Timeout: timeout}
}

func (c *Center) perfDaemonInfo(ctx context.Context, d *Daemon) perfDaemonInfo {
	out := perfDaemonInfo{daemon: d}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, d.BaseURL()+"/daemon/perf_info", nil)
	if err != nil {
		out.err = err
		return out
	}
	if d.Key != "" {
		req.Header.Set("X-Match-Key", d.Key)
	}
	protocol.Set(req.Header)
	resp, err := c.perfHTTPClient(10 * time.Second).Do(req)
	if err != nil {
		out.err = err
		return out
	}
	defer resp.Body.Close()
	if !protocol.Check(resp.Header) {
		out.err = protocol.ErrIncompatible
		return out
	}
	if resp.StatusCode >= 300 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		out.err = fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
		return out
	}
	if err := json.NewDecoder(resp.Body).Decode(&out.info); err != nil {
		out.err = err
	}
	return out
}

func (c *Center) perfDaemonRun(ctx context.Context, d *Daemon, cfg perf.NodeConfig, timeout time.Duration) perf.NodeResult {
	body, _ := json.Marshal(cfg)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, d.BaseURL()+"/daemon/perf_test", bytes.NewReader(body))
	if err != nil {
		return perf.NodeResult{Node: d.Addr(), Error: err.Error()}
	}
	req.Header.Set("Content-Type", "application/json")
	if d.Key != "" {
		req.Header.Set("X-Match-Key", d.Key)
	}
	protocol.Set(req.Header)
	resp, err := c.perfHTTPClient(timeout).Do(req)
	if err != nil {
		return perf.NodeResult{Node: d.Addr(), Device: cfg.Device, PeerDevice: cfg.PeerDevice, Error: err.Error()}
	}
	defer resp.Body.Close()
	if !protocol.Check(resp.Header) {
		return perf.NodeResult{Node: d.Addr(), Device: cfg.Device, PeerDevice: cfg.PeerDevice, Error: protocol.IncompatibleMessage()}
	}
	if resp.StatusCode >= 300 {
		raw, _ := io.ReadAll(resp.Body)
		return perf.NodeResult{Node: d.Addr(), Device: cfg.Device, PeerDevice: cfg.PeerDevice,
			Error: fmt.Sprintf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))}
	}
	var nr perf.NodeResult
	if err := json.NewDecoder(resp.Body).Decode(&nr); err != nil {
		return perf.NodeResult{Node: d.Addr(), Error: err.Error()}
	}
	if nr.Node == "" {
		nr.Node = d.Addr()
	}
	return nr
}

func (c *Center) perfDataDir(business string) string {
	return filepath.Join(c.cfg.DataDir, "perf", business)
}

// perfHealthyDaemonsLocked resolves the business's target nodes (or legacy
// embedded daemons) and keeps only healthy matched nodes. Perf tests run on the
// host daemon because hccn_tool / NPU device access live on the host. Caller holds c.mu.
func (c *Center) perfHealthyDaemonsLocked(b *Business) []*Daemon {
	all := c.businessDaemonsLocked(b)
	out := make([]*Daemon, 0, len(all))
	for _, d := range all {
		if d != nil && (d.matchState == "healthy" || d.healthy) {
			out = append(out, d)
		}
	}
	return out
}

func perfTimeoutSec(v int) int {
	if v <= 0 {
		return 1200
	}
	return v
}

func perfContains(list []string, id string) bool {
	for _, s := range list {
		if s == id {
			return true
		}
	}
	return false
}

type rocePair struct {
	srcDev int
	dstDev int
}

func isA3Node(info perf.NodeInfo) bool {
	// Same A2/A3 detection as CATMonitor PR #10:
	// chips_per_card = max(chip_id) + 1 from NPU metric labels
	// (A2 = 1, A3 dual-chip = 2).
	if info.ChipsPerCard > 0 {
		return info.ChipsPerCard == 2
	}
	if info.Health != nil && info.Health.ChipsPerCard > 0 {
		return info.Health.ChipsPerCard == 2
	}
	return info.ChipCount == 2
}

func roceDevices(info perf.NodeInfo) []int {
	devs := make([]int, 0, len(info.RoceIPs))
	for d, ip := range info.RoceIPs {
		if ip != "" {
			devs = append(devs, d)
		}
	}
	sort.Ints(devs)
	if len(devs) == 0 && info.RoceIP != "" {
		devs = append(devs, info.RoceDev)
	}
	return devs
}

// rocePairBatches groups ordered pairs into matchings so that within one batch
// every source device and every destination device is used at most once. For equal
// 8x8 device sets this produces 8 batches of 8 concurrent pairs.
func rocePairBatches(srcDevs, dstDevs []int) [][]rocePair {
	if len(srcDevs) == 0 || len(dstDevs) == 0 {
		return nil
	}
	if len(srcDevs) == len(dstDevs) {
		n := len(srcDevs)
		out := make([][]rocePair, 0, n)
		for r := 0; r < n; r++ {
			batch := make([]rocePair, 0, n)
			for i := 0; i < n; i++ {
				batch = append(batch, rocePair{srcDev: srcDevs[i], dstDev: dstDevs[(i+r)%n]})
			}
			out = append(out, batch)
		}
		return out
	}
	out := make([][]rocePair, 0, len(srcDevs)*len(dstDevs))
	for _, s := range srcDevs {
		for _, d := range dstDevs {
			out = append(out, []rocePair{{srcDev: s, dstDev: d}})
		}
	}
	return out
}

func (c *Center) handlePerfConsole(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(perfHTML)
}

// handlePerfRun triggers the requested tests across all healthy daemons.
func (c *Center) handlePerfRun(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	c.mu.Lock()
	b := c.biz[name]
	if b == nil {
		c.mu.Unlock()
		http.Error(w, "business not found", http.StatusNotFound)
		return
	}
	daemons := c.perfHealthyDaemonsLocked(b)
	c.mu.Unlock()
	if len(daemons) == 0 {
		http.Error(w, "no healthy daemons", http.StatusConflict)
		return
	}
	c.runPerfRequest(w, r, name, daemons)
}

func (c *Center) runPerfRequest(w http.ResponseWriter, r *http.Request, name string, daemons []*Daemon) {
	var req perf.RunRequest
	if r.Body != nil {
		_ = json.NewDecoder(r.Body).Decode(&req)
	}
	tests := req.Tests
	if len(tests) == 0 {
		tests = perf.DefaultTests()
	}
	// Filter unknown IDs early (unknown tests are reported by daemons).
	valid := make([]string, 0, len(tests))
	for _, id := range tests {
		if _, ok := perf.TestByID(id); ok {
			valid = append(valid, id)
		}
	}
	if len(valid) == 0 {
		http.Error(w, "no valid tests selected", http.StatusBadRequest)
		return
	}
	if len(daemons) < 2 && perfContains(valid, "roce") {
		// RoCE needs a node pair; skip roce below instead of failing the whole run.
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3600*time.Second)
	defer cancel()
	perfRunMu.Lock()
	if st := perfRuns[name]; st != nil && st.Running {
		perfRunMu.Unlock()
		http.Error(w, "perf test already running", http.StatusConflict)
		return
	}
	nodeAddrs := make([]string, len(daemons))
	for i, d := range daemons {
		nodeAddrs[i] = d.Addr()
	}
	progress := newPerfRunProgress(valid, nodeAddrs)
	runID := time.Now().Format("20060102-150405.000")
	perfRuns[name] = &perfRunState{Running: true, RunID: runID, StartedAt: time.Now(), Tests: valid, Progress: progress, cancel: cancel}
	perfRunMu.Unlock()
	setProgress := func(fn func(*perfRunProgress)) {
		perfRunMu.Lock()
		if st := perfRuns[name]; st != nil && st.RunID == runID && st.Progress != nil {
			fn(st.Progress)
		}
		perfRunMu.Unlock()
	}
	defer func() {
		perfRunMu.Lock()
		if st := perfRuns[name]; st != nil && st.RunID == runID {
			st.Running = false
			st.FinishedAt = time.Now()
			st.cancel = nil
		}
		perfRunMu.Unlock()
	}()
	start := time.Now()

	// Collect node environment info concurrently.
	infos := make([]perfDaemonInfo, len(daemons))
	var infoWG sync.WaitGroup
	for i, d := range daemons {
		infoWG.Add(1)
		go func(i int, d *Daemon) {
			defer infoWG.Done()
			infos[i] = c.perfDaemonInfo(ctx, d)
		}(i, d)
	}
	infoWG.Wait()
	if ctx.Err() != nil {
		writePerfCanceled(w, ctx)
		return
	}

	// Split tests: per-node tests run once through operator/runtime methods;
	// roce and cross-node HCCS use node pairs.
	computeTests := make([]string, 0, len(valid))
	runRoce := false
	wantHCCS := false
	for _, id := range valid {
		switch id {
		case "roce":
			runRoce = true
		case "hccs_cross":
			wantHCCS = true
		default:
			computeTests = append(computeTests, id)
		}
	}

	results := make([][]perf.TestResult, len(daemons))

	// Offline perf precheck: independent from the business health UI. It reads
	// the CATMonitor snapshot evaluated by the daemon and skips unsafe tests.
	healthSkip := func(i int, testID string) (bool, string) {
		if i < 0 || i >= len(infos) || infos[i].err != nil {
			return false, ""
		}
		h := infos[i].info.Health
		if h == nil || !h.Available {
			return false, ""
		}
		reason := func() string {
			if len(h.Reasons) > 0 {
				cleaned := make([]string, 0, len(h.Reasons))
				seen := map[string]bool{}
				for _, r := range h.Reasons {
					r = strings.TrimSpace(r)
					for strings.HasPrefix(strings.ToLower(r), "health:") {
						r = strings.TrimSpace(r[len("health:"):])
					}
					if r == "" || seen[r] {
						continue
					}
					seen[r] = true
					cleaned = append(cleaned, r)
				}
				if len(cleaned) > 0 {
					return "health: " + strings.Join(cleaned, "; ")
				}
			}
			return "health: node skipped"
		}
		if h.SkipAll {
			return true, reason()
		}
		if perfContains(h.SkipTests, testID) {
			return true, "health: skip " + testID + ": " + strings.TrimPrefix(reason(), "health: ")
		}
		return false, ""
	}
	makeSkippedResult := func(testID, reason string) perf.TestResult {
		def, _ := perf.TestByID(testID)
		name := def.Name
		if name == "" {
			name = testID
		}
		return perf.TestResult{
			ID: testID, Name: name, Category: def.Category,
			Component: def.Component, DataSource: def.DataSource,
			Status: "skipped", Device: -1, PeerDevice: -1, Error: reason,
		}
	}

	runBatch := func(tests []string, onNodeDone func(i int, nodeResults []perf.TestResult)) [][]perf.TestResult {
		batch := make([][]perf.TestResult, len(daemons))
		var wg sync.WaitGroup
		for i, d := range daemons {
			wg.Add(1)
			go func(i int, d *Daemon) {
				defer wg.Done()
				skipReasons := map[string]string{}
				nodeTests := make([]string, 0, len(tests))
				for _, tid := range tests {
					if skip, reason := healthSkip(i, tid); skip {
						skipReasons[tid] = reason
					} else {
						nodeTests = append(nodeTests, tid)
					}
				}
				if len(nodeTests) == 0 {
					for _, tid := range tests {
						batch[i] = append(batch[i], makeSkippedResult(tid, skipReasons[tid]))
					}
					if onNodeDone != nil {
						done := make([]perf.TestResult, len(batch[i]))
						copy(done, batch[i])
						onNodeDone(i, done)
					}
					return
				}
				cfg := perf.NodeConfig{
					Tests: nodeTests, Device: -1, PeerDevice: -1, RoceDev: -1,
					MatMulSize: req.MatMulSize, MatMulDType: req.MatMulDType,
					SinElements: req.SinElements, SinDType: req.SinDType,
					MemcpyFallbackMB: req.MemcpyFallbackMB, IoSizeBytes: req.IoSizeBytes,
					TimeoutSec: perfTimeoutSec(req.TimeoutSec),
				}
				if req.Device != nil {
					cfg.Device = *req.Device
				}
				if req.PeerDevice != nil {
					cfg.PeerDevice = *req.PeerDevice
				}
				if req.RoceDev != nil {
					cfg.RoceDev = *req.RoceDev
				}
				nr := c.perfDaemonRun(ctx, d, cfg, time.Duration(perfTimeoutSec(req.TimeoutSec)+60)*time.Second)
				batch[i] = nr.Tests
				if nr.Error != "" {
					batch[i] = append(batch[i], perf.TestResult{ID: "node", Name: "节点测试", Status: "error", Device: -1, PeerDevice: -1, Error: nr.Error})
				}
				for _, tid := range tests {
					if reason, ok := skipReasons[tid]; ok {
						batch[i] = append(batch[i], makeSkippedResult(tid, reason))
					}
				}
				if onNodeDone != nil {
					done := make([]perf.TestResult, len(batch[i]))
					copy(done, batch[i])
					onNodeDone(i, done)
				}
			}(i, d)
		}
		wg.Wait()
		return batch
	}

	appendBatch := func(batch [][]perf.TestResult) {
		for i := range daemons {
			results[i] = append(results[i], batch[i]...)
		}
	}

	// Per-node tests run one test at a time across all nodes. The center waits
	// for every node to finish the current test before starting the next one,
	// which gives real synchronized progress and keeps nodes on the same step.
	for _, tid := range computeTests {
		if ctx.Err() != nil {
			writePerfCanceled(w, ctx)
			return
		}
		testID := tid
		setProgress(func(p *perfRunProgress) { p.startTest(testID) })
		for i, d := range daemons {
			if skip, reason := healthSkip(i, testID); skip {
				node := d.Addr()
				reasonCopy := reason
				setProgress(func(p *perfRunProgress) { p.markNode(testID, node, "skipped", reasonCopy) })
			}
		}
		batch := runBatch([]string{testID}, func(i int, nodeResults []perf.TestResult) {
			node := daemons[i].Addr()
			setProgress(func(p *perfRunProgress) { p.finishNode(testID, node, nodeResults) })
		})
		appendBatch(batch)
		setProgress(func(p *perfRunProgress) { p.finishTest(testID) })
		if ctx.Err() != nil {
			writePerfCanceled(w, ctx)
			return
		}
	}

	// Cross-node HCCS (A3 super pod): center dispatches rank0/rank1 to both daemons.
	hccsBefore := make([]int, len(daemons))
	if wantHCCS {
		setProgress(func(p *perfRunProgress) { p.startTest("hccs_cross") })
		for i := range daemons {
			hccsBefore[i] = len(results[i])
		}
	}
	if wantHCCS {
		hccsSkip := map[int]string{}
		serverIdx, clientIdx := -1, -1
		for i, pi := range infos {
			if skip, reason := healthSkip(i, "hccs_cross"); skip {
				hccsSkip[i] = reason
				node := daemons[i].Addr()
				reasonCopy := reason
				setProgress(func(p *perfRunProgress) { p.markNode("hccs_cross", node, "skipped", reasonCopy) })
				continue
			}
			if pi.err != nil || !isA3Node(pi.info) {
				continue
			}
			if serverIdx < 0 {
				serverIdx = i
			} else if clientIdx < 0 {
				clientIdx = i
			}
		}
		if serverIdx >= 0 && clientIdx >= 0 {
			srcDev, dstDev := 0, 0
			if req.HCCSSrcDev != nil {
				srcDev = *req.HCCSSrcDev
			}
			if req.HCCSDstDev != nil {
				dstDev = *req.HCCSDstDev
			}
			nextHCCSPort := func() int {
				return 22000 + int(time.Now().UnixNano()/1e6%20000)
			}
			runHCCS := func(serverNodeIdx, clientNodeIdx, sDev, dDev, port int) (map[int][]perf.TestResult, string) {
				srvCfg := perf.NodeConfig{
					Tests: []string{"hccs_cross"}, Device: -1, PeerDevice: -1, RoceDev: -1,
					HCCSLocalIP: daemons[serverNodeIdx].IP,
					HCCSPeerIP:  daemons[clientNodeIdx].IP,
					HCCSRole:    "server", HCCSPort: port, HCCSRtDev: sDev,
					HCCSSrcDev: sDev, HCCSDstDev: dDev,
					HCCSSize: req.HCCSSize, HCCSExecTimes: req.HCCSExecTimes,
					TimeoutSec: perfTimeoutSec(req.TimeoutSec),
				}
				cliCfg := srvCfg
				cliCfg.HCCSLocalIP = daemons[clientNodeIdx].IP
				cliCfg.HCCSPeerIP = daemons[serverNodeIdx].IP
				cliCfg.HCCSRole = "client"
				cliCfg.HCCSRtDev = dDev
				srvCh := make(chan perf.NodeResult, 1)
				cliCh := make(chan perf.NodeResult, 1)
				timeout := time.Duration(perfTimeoutSec(req.TimeoutSec)+60) * time.Second
				go func() {
					srvCh <- c.perfDaemonRun(ctx, daemons[serverNodeIdx], srvCfg, timeout)
				}()
				time.Sleep(500 * time.Millisecond)
				go func() {
					cliCh <- c.perfDaemonRun(ctx, daemons[clientNodeIdx], cliCfg, timeout)
				}()
				srvRes := <-srvCh
				cliRes := <-cliCh

				detailNumber := func(d map[string]any, key string) float64 {
					if d == nil {
						return 0
					}
					switch v := d[key].(type) {
					case float64:
						return v
					case int:
						return float64(v)
					case int64:
						return float64(v)
					}
					return 0
				}
				findOK := func(nr perf.NodeResult, role string) (perf.TestResult, string) {
					if nr.Error != "" {
						return perf.TestResult{}, nr.Error
					}
					for _, t := range nr.Tests {
						if t.ID == "hccs_cross" && t.Status == "ok" {
							return t, ""
						}
					}
					for _, t := range nr.Tests {
						if t.ID == "hccs_cross" && t.Error != "" {
							return perf.TestResult{}, t.Error
						}
					}
					return perf.TestResult{}, role + " result missing"
				}
				srvTest, srvErr := findOK(srvRes, "server")
				cliTest, cliErr := findOK(cliRes, "client")
				if srvErr != "" || cliErr != "" {
					msg := srvErr
					if msg == "" {
						msg = cliErr
					}
					return nil, msg
				}
				uAB := detailNumber(cliTest.Detail, "uni_gbps")
				biAB := detailNumber(srvTest.Detail, "bidir_gbps")
				uBA := detailNumber(srvTest.Detail, "uni_gbps")
				biBA := detailNumber(cliTest.Detail, "bidir_gbps")
				if uAB <= 0 || biAB <= 0 || uBA <= 0 || biBA <= 0 {
					return nil, "runtime IPC returned incomplete values"
				}
				round3 := func(v float64) float64 { return math.Round(v*1000) / 1000 }
				makeResult := func(srcRank, dstRank, sDev, dDev, peerNodeIdx int, u, bi float64) perf.TestResult {
					d := map[string]any{
						"method": "runtime_ipc_pull", "tool": "rtIpc+aclrtMemcpyAsync",
						"local_ip":   daemons[serverNodeIdx].IP,
						"peer_ip":    daemons[clientNodeIdx].IP,
						"src_device": sDev, "dst_device": dDev,
						"size_bytes":    req.HCCSSize,
						"execute_times": req.HCCSExecTimes,
						"server":        srvTest.Detail, "client": cliTest.Detail,
						"src_rank": srcRank, "dst_rank": dstRank,
						"unidirectional_gbps": round3(u),
						"bidirectional_gbps":  round3(bi),
					}
					return perf.TestResult{
						ID: "hccs_cross", Name: "HCCS 跨机", Category: "网络类",
						Component:  "HCCS 带宽（跨机）",
						DataSource: "rtIpc+aclrtMemcpyAsync（event）",
						Status:     "ok", Metric: "GB/s", Unit: "GB/s",
						Value: round3(u), BandwidthGBps: round3(u),
						BidirectionalGBps: round3(bi),
						Device:            sDev, PeerDevice: dDev,
						PeerNode: daemons[peerNodeIdx].Addr(),
						Detail:   d,
					}
				}
				byNode := map[int][]perf.TestResult{}
				byNode[serverNodeIdx] = append(byNode[serverNodeIdx],
					makeResult(0, 1, sDev, dDev, clientNodeIdx, uAB, biAB))
				byNode[clientNodeIdx] = append(byNode[clientNodeIdx],
					makeResult(1, 0, dDev, sDev, serverNodeIdx, uBA, biBA))
				return byNode, ""
			}
			byNode, errMsg := runHCCS(serverIdx, clientIdx, srcDev, dstDev, nextHCCSPort())
			if errMsg != "" {
				if byNode2, errMsg2 := runHCCS(serverIdx, clientIdx, srcDev, dstDev, nextHCCSPort()); errMsg2 == "" {
					byNode, errMsg = byNode2, ""
				}
			}
			if errMsg != "" {
				results[serverIdx] = append(results[serverIdx], perf.TestResult{
					ID: "hccs_cross", Name: "HCCS 跨机", Category: "网络类",
					Component: "HCCS 带宽（跨机）", DataSource: "rtIpc+aclrtMemcpyAsync",
					Status: "error", Device: -1, PeerDevice: -1, Error: errMsg,
				})
			} else {
				for i, tests := range byNode {
					results[i] = append(results[i], tests...)
				}
			}
			for i, reason := range hccsSkip {
				results[i] = append(results[i], makeSkippedResult("hccs_cross", reason))
			}
		} else {
			for i := range daemons {
				if reason, ok := hccsSkip[i]; ok {
					results[i] = append(results[i], makeSkippedResult("hccs_cross", reason))
					continue
				}
				results[i] = append(results[i], perf.TestResult{
					ID: "hccs_cross", Name: "HCCS 跨机", Category: "网络类",
					Component: "HCCS 带宽（跨机）", DataSource: "rtIpc+aclrtMemcpyAsync",
					Status: "skipped", Device: -1, PeerDevice: -1,
					Error: "需要至少两个可用 A3 节点，跳过 HCCS 跨机",
				})
			}
		}
	}
	if wantHCCS {
		for i, d := range daemons {
			nodeResults := append([]perf.TestResult(nil), results[i][hccsBefore[i]:]...)
			node := d.Addr()
			setProgress(func(p *perfRunProgress) { p.finishNode("hccs_cross", node, nodeResults) })
		}
		setProgress(func(p *perfRunProgress) { p.finishTest("hccs_cross") })
	}
	if ctx.Err() != nil {
		writePerfCanceled(w, ctx)
		return
	}

	if runRoce {
		setProgress(func(p *perfRunProgress) { p.startTest("roce") })
	}
	roceBefore := make([]int, len(daemons))
	if runRoce {
		for i := range daemons {
			roceBefore[i] = len(results[i])
		}
	}
	if runRoce {
		// Choose two distinct healthy nodes with hccn_tool + RoCE IPs.
		roceSkip := map[int]string{}
		serverIdx, clientIdx := -1, -1
		for i, pi := range infos {
			if skip, reason := healthSkip(i, "roce"); skip {
				roceSkip[i] = reason
				node := daemons[i].Addr()
				reasonCopy := reason
				setProgress(func(p *perfRunProgress) { p.markNode("roce", node, "skipped", reasonCopy) })
				continue
			}
			if pi.err != nil || !pi.info.Tools["hccn_tool"] || len(roceDevices(pi.info)) == 0 {
				continue
			}
			if serverIdx < 0 {
				serverIdx = i
			} else if clientIdx < 0 {
				clientIdx = i
			}
		}
		if serverIdx >= 0 && clientIdx >= 0 {
			roceDur := req.RoceDuration
			if roceDur <= 0 {
				roceDur = 5
			}
			roceSize := req.RoceSize
			if roceSize <= 0 {
				roceSize = 1048576
			}
			basePort := req.RocePort
			if basePort <= 0 {
				basePort = 18515
			}
			portCursor := basePort

			nextPort := func() int {
				port := portCursor
				portCursor++
				if port > 65535 {
					port = basePort + (port-basePort)%1000
				}
				return port
			}

			runBatch := func(serverNodeIdx, clientNodeIdx int, batch []rocePair) []perf.TestResult {
				serverInfo := infos[serverNodeIdx].info
				srvJobs := make([]perf.RoceJob, 0, len(batch))
				cliJobs := make([]perf.RoceJob, 0, len(batch))
				for _, p := range batch {
					port := nextPort()
					srvJobs = append(srvJobs, perf.RoceJob{
						Role: "server", Dev: p.dstDev, Port: port,
						Size: roceSize, Duration: roceDur,
					})
					cliJobs = append(cliJobs, perf.RoceJob{
						Role: "client", Dev: p.srcDev, PeerIP: serverInfo.RoceIPs[p.dstDev],
						Port: port, Size: roceSize, Duration: roceDur,
					})
				}
				srvCfg := perf.NodeConfig{
					Tests: []string{"roce"}, Device: -1, PeerDevice: -1, RoceDev: -1,
					RocePort: basePort, RoceSize: roceSize, RoceDuration: roceDur,
					RoceRole: "server", RoceJobs: srvJobs,
					TimeoutSec: perfTimeoutSec(req.TimeoutSec),
				}
				cliCfg := srvCfg
				cliCfg.RoceRole = "client"
				cliCfg.RoceJobs = cliJobs
				srvCh := make(chan perf.NodeResult, 1)
				cliCh := make(chan perf.NodeResult, 1)
				go func() {
					srvCh <- c.perfDaemonRun(ctx, daemons[serverNodeIdx], srvCfg,
						time.Duration(roceDur+40)*time.Second)
				}()
				time.Sleep(4 * time.Second)
				go func() {
					cliCh <- c.perfDaemonRun(ctx, daemons[clientNodeIdx], cliCfg,
						time.Duration(roceDur+40)*time.Second)
				}()
				_ = <-srvCh
				cliRes := <-cliCh
				byDev := map[int]perf.TestResult{}
				for _, t := range cliRes.Tests {
					if t.ID == "roce" {
						byDev[t.Device] = t
					}
				}
				out := make([]perf.TestResult, 0, len(batch))
				for _, p := range batch {
					t, ok := byDev[p.srcDev]
					if !ok {
						t = perf.TestResult{
							ID: "roce", Name: "hccn_tool roce_test", Category: "网络类",
							Component: "RoCE 带宽", DataSource: "hccn_tool",
							Status: "error", Device: p.srcDev,
							Error: "roce client result missing",
						}
						if cliRes.Error != "" {
							t.Error = cliRes.Error
						}
					}
					t.PeerNode = daemons[serverNodeIdx].Addr()
					t.PeerDevice = p.dstDev
					out = append(out, t)
				}
				return out
			}

			runDirection := func(serverNodeIdx, clientNodeIdx int) []perf.TestResult {
				serverInfo := infos[serverNodeIdx].info
				clientInfo := infos[clientNodeIdx].info
				serverDevs := roceDevices(serverInfo)
				clientDevs := roceDevices(clientInfo)
				batches := rocePairBatches(clientDevs, serverDevs)
				out := make([]perf.TestResult, 0, len(clientDevs)*len(serverDevs))
				for _, batch := range batches {
					res := runBatch(serverNodeIdx, clientNodeIdx, batch)
					failedPairs := make([]rocePair, 0)
					failedIdx := make([]int, 0)
					for i, p := range batch {
						if i >= len(res) || res[i].Status != "ok" {
							failedPairs = append(failedPairs, p)
							failedIdx = append(failedIdx, i)
						}
					}
					if len(failedPairs) > 0 && ctx.Err() == nil {
						retry := runBatch(serverNodeIdx, clientNodeIdx, failedPairs)
						for j, idx := range failedIdx {
							if j < len(retry) {
								res[idx] = retry[j]
							}
						}
					}
					out = append(out, res...)
				}
				return out
			}

			// node serverIdx -> node clientIdx: server on clientIdx, client on serverIdx.
			results[serverIdx] = append(results[serverIdx], runDirection(clientIdx, serverIdx)...)
			// node clientIdx -> node serverIdx: server on serverIdx, client on clientIdx.
			results[clientIdx] = append(results[clientIdx], runDirection(serverIdx, clientIdx)...)
			for i, reason := range roceSkip {
				results[i] = append(results[i], makeSkippedResult("roce", reason))
			}
		} else {
			for i := range daemons {
				if reason, ok := roceSkip[i]; ok {
					results[i] = append(results[i], makeSkippedResult("roce", reason))
					continue
				}
				results[i] = append(results[i], perf.TestResult{
					ID: "roce", Name: "hccn_tool roce_test", Category: "网络类",
					Component: "RoCE 带宽", DataSource: "hccn_tool", Status: "error", Device: -1, PeerDevice: -1,
					Error: "需要至少两个可用 hccn_tool/RoCE IP 的节点",
				})
			}
		}
	}
	if runRoce {
		for i, d := range daemons {
			nodeResults := append([]perf.TestResult(nil), results[i][roceBefore[i]:]...)
			node := d.Addr()
			setProgress(func(p *perfRunProgress) { p.finishNode("roce", node, nodeResults) })
		}
		setProgress(func(p *perfRunProgress) { p.finishTest("roce") })
	}

	// A stopped/canceled run must not produce or overwrite a report.
	if ctx.Err() != nil {
		writePerfCanceled(w, ctx)
		return
	}

	// Build node results.
	round := &perf.Round{
		ID:         runID,
		Business:   name,
		StartedAt:  start,
		FinishedAt: time.Now(),
	}
	round.DurationMs = round.FinishedAt.Sub(round.StartedAt).Milliseconds()
	for i, d := range daemons {
		nr := perf.NodeResult{
			Node:       d.Addr(),
			Hostname:   infos[i].info.Hostname,
			Device:     infos[i].info.Device,
			PeerDevice: infos[i].info.PeerDevice,
			Devices:    infos[i].info.Devices,
			StartedAt:  start,
			FinishedAt: round.FinishedAt,
			DurationMs: round.DurationMs,
			Tests:      results[i],
		}
		if infos[i].err != nil {
			nr.Error = infos[i].err.Error()
		}
		if len(results[i]) > 0 {
			allSkipped := true
			reasons := make([]string, 0)
			for _, t := range results[i] {
				if t.Status != "skipped" {
					allSkipped = false
				}
				if t.Status == "skipped" && t.Error != "" {
					dup := false
					for _, r := range reasons {
						if r == t.Error {
							dup = true
							break
						}
					}
					if !dup {
						reasons = append(reasons, t.Error)
					}
				}
			}
			if allSkipped && len(reasons) > 0 {
				nr.SkipReason = strings.Join(reasons, "；")
			}
		}
		round.Nodes = append(round.Nodes, nr)
	}
	round.Summary = perf.Summarize(round)
	round.ReportText = perf.GenerateText(round)
	round.ReportHTML = perf.GenerateHTML(round)

	if err := c.savePerfRound(round); err != nil {
		c.logf("perf round save failed: %v", err)
		http.Error(w, "save perf result failed: "+err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, round)
}

func writePerfCanceled(w http.ResponseWriter, ctx context.Context) {
	if ctx.Err() == context.Canceled {
		http.Error(w, "perf test stopped", http.StatusConflict)
		return
	}
	http.Error(w, "perf test timed out: "+ctx.Err().Error(), http.StatusGatewayTimeout)
}

// handlePerfStop cancels the in-flight perf run for a business. The canceled
// run exits without saving a new result/report, so the previous report stays.
func (c *Center) handlePerfStop(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	c.mu.Lock()
	b := c.biz[name]
	c.mu.Unlock()
	if b == nil {
		http.Error(w, "business not found", http.StatusNotFound)
		return
	}
	c.perfStop(w, name)
}

func (c *Center) perfStop(w http.ResponseWriter, name string) {
	perfRunMu.Lock()
	st := perfRuns[name]
	if st == nil || !st.Running || st.cancel == nil {
		perfRunMu.Unlock()
		writeJSON(w, map[string]string{"status": "idle"})
		return
	}
	st.Stopped = true
	cancel := st.cancel
	perfRunMu.Unlock()
	cancel()
	writeJSON(w, map[string]string{"status": "stopping"})
}

func (c *Center) savePerfRound(round *perf.Round) error {
	dir := filepath.Join(c.perfDataDir(round.Business), round.ID)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(round, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, "result.json"), data, 0o644); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, "report.html"), []byte(round.ReportHTML), 0o644); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, "report.txt"), []byte(round.ReportText), 0o644); err != nil {
		return err
	}
	return nil
}

func (c *Center) perfRoundIDs(business string) []string {
	root := c.perfDataDir(business)
	entries, err := os.ReadDir(root)
	if err != nil {
		return nil
	}
	ids := make([]string, 0, len(entries))
	for _, e := range entries {
		if e.IsDir() {
			ids = append(ids, e.Name())
		}
	}
	sort.Sort(sort.Reverse(sort.StringSlice(ids)))
	return ids
}

func (c *Center) loadPerfRound(business, id string) (*perf.Round, error) {
	root := c.perfDataDir(business)
	if id == "" || id == "latest" {
		ids := c.perfRoundIDs(business)
		if len(ids) == 0 {
			return nil, os.ErrNotExist
		}
		id = ids[0]
	}
	raw, err := os.ReadFile(filepath.Join(root, id, "result.json"))
	if err != nil {
		return nil, err
	}
	var round perf.Round
	if err := json.Unmarshal(raw, &round); err != nil {
		return nil, err
	}
	// Rebuild derived fields so historical rounds also pick up the current
	// report layout, operator names, and heatmap rendering.
	round.Summary = perf.Summarize(&round)
	round.ReportText = perf.GenerateText(&round)
	round.ReportHTML = perf.GenerateHTML(&round)
	return &round, nil
}

func (c *Center) handlePerfStatus(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	c.mu.Lock()
	_, ok := c.biz[name]
	c.mu.Unlock()
	if !ok {
		http.Error(w, "business not found", http.StatusNotFound)
		return
	}
	perfRunMu.Lock()
	var st perfRunState
	if cur := perfRuns[name]; cur != nil {
		st = clonePerfRunState(cur)
	}
	perfRunMu.Unlock()
	writeJSON(w, st)
}

// handlePerfResults serves the latest (or ?id=) perf round JSON.
func (c *Center) handlePerfResults(w http.ResponseWriter, r *http.Request) {
	round, err := c.loadPerfRound(r.PathValue("name"), r.URL.Query().Get("id"))
	if err != nil {
		http.Error(w, "no perf result yet", http.StatusNotFound)
		return
	}
	writeJSON(w, round)
}

// handlePerfHistory lists perf round IDs.
func (c *Center) handlePerfHistory(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, map[string]any{"ids": c.perfRoundIDs(r.PathValue("name"))})
}

// handlePerfReport serves the HTML (default) or text (?format=text) report.
func (c *Center) handlePerfReport(w http.ResponseWriter, r *http.Request) {
	round, err := c.loadPerfRound(r.PathValue("name"), r.URL.Query().Get("id"))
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

// handlePerfInfo returns each healthy daemon's perf environment.
func (c *Center) handlePerfInfo(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	c.mu.Lock()
	b := c.biz[name]
	var daemons []*Daemon
	if b != nil {
		daemons = c.perfHealthyDaemonsLocked(b)
	}
	c.mu.Unlock()
	if b == nil {
		http.Error(w, "business not found", http.StatusNotFound)
		return
	}
	ctx := r.Context()
	infos := make([]perfDaemonInfo, len(daemons))
	var wg sync.WaitGroup
	for i, d := range daemons {
		wg.Add(1)
		go func(i int, d *Daemon) {
			defer wg.Done()
			infos[i] = c.perfDaemonInfo(ctx, d)
		}(i, d)
	}
	wg.Wait()
	out := make([]map[string]any, 0, len(infos))
	for _, pi := range infos {
		item := map[string]any{"daemon": pi.daemon.Addr(), "info": pi.info}
		if pi.err != nil {
			item["error"] = pi.err.Error()
		}
		out = append(out, item)
	}
	writeJSON(w, map[string]any{"business": name, "nodes": out})
}

// perfBusinessURL is a small helper for links in error messages.
func perfBusinessURL(name string) string {
	return "/center/business/" + url.PathEscape(name) + "/perf"
}
