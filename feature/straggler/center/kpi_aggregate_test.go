package center

import (
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/protocol"
)

func encodeTestAggregate(w http.ResponseWriter, resp kpiAggregateResponse) {
	protocol.Set(w.Header())
	resp.ProtocolVersion = protocol.Version
	resp.Role = protocol.DaemonRole
	_ = json.NewEncoder(w).Encode(resp)
}

func daemonFromTestServer(t *testing.T, srv *httptest.Server, key string) *Daemon {
	t.Helper()
	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	host, portStr, err := net.SplitHostPort(u.Host)
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		t.Fatal(err)
	}
	return &Daemon{IP: host, Port: port, Key: key, matchState: "healthy", healthy: true}
}

func TestKPIStoreInsertAggregatedFeedsQueries(t *testing.T) {
	s := testKPIStore(t)
	if _, err := s.InsertAggregated(kpiAggregateSample{
		Business: "biz", Daemon: "d1", Node: "node-a", Ts: 100, WindowSec: 10,
		WindowStart: 90, WindowEnd: 100, SampleCount: 5,
		Vals: map[string]map[string]float64{
			"0": {"temp": 40, "power": 100},
			"1": {"temp": 50, "power": 110},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.InsertAggregated(kpiAggregateSample{
		Business: "biz", Daemon: "d1", Node: "node-a", Ts: 110, WindowSec: 10,
		WindowStart: 100, WindowEnd: 110, SampleCount: 5,
		Vals: map[string]map[string]float64{
			"0": {"temp": 42, "power": 102},
			"1": {"temp": 52, "power": 112},
		},
	}); err != nil {
		t.Fatal(err)
	}
	latest, err := s.Latest("biz", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(latest) != 2 || latest[0].Ts != 110 || latest[1].Ts != 110 {
		t.Fatalf("latest = %+v, want 2 aggregated rows at ts 110", latest)
	}
	history, err := s.History("biz", 100, 110, "", nil, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(history) != 4 || history[0].Ts != 100 || history[len(history)-1].Ts != 110 {
		t.Fatalf("history = %+v, want 4 rows from 100..110", history)
	}
	names, err := s.MetricNames("biz")
	if err != nil {
		t.Fatal(err)
	}
	if len(names) != 2 || names[0] != "power" || names[1] != "temp" {
		t.Fatalf("metric names = %v, want [power temp]", names)
	}
	rows, err := s.SeriesMetrics("biz", 90, 110, 10, []string{"temp"})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 4 {
		t.Fatalf("series rows = %+v, want 2 devices x 2 cycle points", rows)
	}
	cycle, err := s.AggregatedCycle("biz", 110)
	if err != nil {
		t.Fatal(err)
	}
	if len(cycle["node-a"]) != 2 {
		t.Fatalf("aggregated cycle = %+v, want 2 devices for node-a", cycle)
	}
	var rawRows int
	if err := s.db.QueryRow(`SELECT COUNT(*) FROM kpi_samples WHERE business='biz'`).Scan(&rawRows); err != nil {
		t.Fatal(err)
	}
	if rawRows != 0 {
		t.Fatalf("raw sample rows = %d, want 0", rawRows)
	}
}

func TestCenterPullsDaemonAggregatesAndDetects(t *testing.T) {
	var mu sync.Mutex
	var gotPath, gotKey string
	var gotBody map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotPath = r.URL.Path
		gotKey = r.Header.Get("X-Match-Key")
		_ = json.NewDecoder(r.Body).Decode(&gotBody)
		mu.Unlock()
		encodeTestAggregate(w, kpiAggregateResponse{
			Node: "node-a", WindowSec: 10, WindowStart: 990, WindowEnd: 1000, SampleCount: 2,
			MetricNames: []string{"power", "aicore_util", "aicore_freq", "roce_out_of_order"},
			Vals: map[string]map[string]float64{
				"0": {"power": 1000, "aicore_util": 50, "aicore_freq": 1800},
				"1": {"power": 100, "aicore_util": 50, "aicore_freq": 1800},
				"2": {"power": 100, "aicore_util": 50, "aicore_freq": 1800},
			},
		})
	}))
	defer srv.Close()
	c := New(Config{DataDir: t.TempDir(), Port: 1})
	defer func() { _ = c.kpi.Close() }()
	d := daemonFromTestServer(t, srv, "k1")
	b := &Business{Name: "biz", KPIDetectIntervalSec: 10, Daemons: []*Daemon{d}}
	c.biz["biz"] = b
	base := int64(1_700_000_040)
	c.kpiDet.now = func() time.Time { return time.Unix(base, 0) }
	setKPITestLoadState(c, "biz", base, "active")

	res, err := c.runKPIDetection(kpiDueBusiness{
		name: "biz", interval: 10 * time.Second,
		bandLow: DefaultKPIBandLow, bandHigh: DefaultKPIBandHigh,
		persistCount: 5, refAdmitRatio: 0,
	})
	if err != nil {
		t.Fatalf("runKPIDetection: %v", err)
	}
	if !res.Detected || res.LoadState != "active" {
		t.Fatalf("result = %+v, want detected active", res)
	}
	mu.Lock()
	path, key, body := gotPath, gotKey, gotBody
	mu.Unlock()
	if path != "/daemon/kpi/aggregate" || key != "k1" {
		t.Fatalf("pull request path/key = %q/%q", path, key)
	}
	if body["window_sec"] != float64(10) {
		t.Fatalf("pull request body = %v, want window_sec 10", body)
	}
	var rawRows, aggRows int
	_ = c.kpi.db.QueryRow(`SELECT COUNT(*) FROM kpi_samples WHERE business='biz'`).Scan(&rawRows)
	_ = c.kpi.db.QueryRow(`SELECT COUNT(*) FROM kpi_aggregated_samples WHERE business='biz' AND ts=?`, base).Scan(&aggRows)
	if rawRows != 0 || aggRows != 3 {
		t.Fatalf("stored rows raw=%d aggregated=%d, want 0/3", rawRows, aggRows)
	}
	names, err := c.kpi.MetricNames("biz")
	if err != nil {
		t.Fatal(err)
	}
	hasOmittedMetric := false
	for _, name := range names {
		if name == "roce_out_of_order" {
			hasOmittedMetric = true
		}
	}
	if !hasOmittedMetric {
		t.Fatalf("metric options = %v, want omitted single-sample counter name from metric_names", names)
	}
	rows, err := c.kpi.DebugDetails("biz", base)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 9 {
		t.Fatalf("debug rows = %d, want 9", len(rows))
	}
	for _, row := range rows {
		if row.Device == 0 && row.Metric == "power" && row.Status != "anomaly" {
			t.Fatalf("device 0 power row = %+v, want anomaly", row)
		}
	}
}

func TestCenterPullMissingDaemonResetsStreak(t *testing.T) {
	good := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		encodeTestAggregate(w, kpiAggregateResponse{
			Node: "node-a", WindowSec: 10, WindowStart: 990, WindowEnd: 1000, SampleCount: 1,
			Vals: map[string]map[string]float64{
				"0": {"power": 100}, "1": {"power": 100}, "2": {"power": 100},
			},
		})
	}))
	defer good.Close()
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		protocol.Set(w.Header())
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	defer bad.Close()
	c := New(Config{DataDir: t.TempDir(), Port: 1})
	defer func() { _ = c.kpi.Close() }()
	dg := daemonFromTestServer(t, good, "kg")
	db := daemonFromTestServer(t, bad, "kb")
	c.biz["biz"] = &Business{Name: "biz", KPIDetectIntervalSec: 10, Daemons: []*Daemon{dg, db}}
	base := int64(1_700_000_040)
	c.kpiDet.now = func() time.Time { return time.Unix(base, 0) }
	setKPITestLoadState(c, "biz", base, "active")
	badNode := kpiNodeLabel("node-b", db.Addr())
	// Simulate a previous cycle's node label and anomaly streak for the bad daemon.
	if _, err := c.kpi.InsertAggregated(kpiAggregateSample{
		Business: "biz", Daemon: db.Addr(), Node: badNode, Ts: base - 10,
		WindowSec: 10, Vals: map[string]map[string]float64{"0": {"power": 1}},
	}); err != nil {
		t.Fatal(err)
	}
	c.kpiDet.mu.Lock()
	c.kpiDet.streaks[kpiNodeKey("biz", badNode)] = map[string]*kpiKeyStreak{"0|power": {Streak: 4}}
	c.kpiDet.mu.Unlock()

	if _, err := c.runKPIDetection(kpiDueBusiness{
		name: "biz", interval: 10 * time.Second,
		bandLow: DefaultKPIBandLow, bandHigh: DefaultKPIBandHigh,
		persistCount: 5, refAdmitRatio: 0,
	}); err != nil {
		t.Fatal(err)
	}
	c.kpiDet.mu.Lock()
	_, still := c.kpiDet.streaks[kpiNodeKey("biz", badNode)]
	c.kpiDet.mu.Unlock()
	if still {
		t.Fatalf("streak for failed daemon node %q was not cleared", badNode)
	}
}

func TestKPIDevicesAndFilterRefreshFromDaemonsWhenStoreEmpty(t *testing.T) {
	newMock := func() (*httptest.Server, *map[string]any) {
		var mu sync.Mutex
		var body map[string]any
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/daemon/kpi/aggregate" {
				http.NotFound(w, r)
				return
			}
			if r.Header.Get("X-Match-Key") != "meta-key" {
				http.Error(w, "bad key", http.StatusForbidden)
				return
			}
			mu.Lock()
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Unlock()
			encodeTestAggregate(w, kpiAggregateResponse{
				Node: "node-a", WindowSec: 10, WindowStart: 990, WindowEnd: 1000, SampleCount: 4,
				MetricNames: []string{"power", "aicore_util", "temp", "python_gc_gen0_1m_collections"},
				Processes: []kpiProcessInfo{
					{PID: 11804, Comm: "VLLM::Worker_DP0_TP1_EP1"},
					{PID: 9999, Comm: "python"},
				},
				Vals: map[string]map[string]float64{
					"0":     {"power": 100, "aicore_util": 50, "temp": 40},
					"1":     {"power": 110, "aicore_util": 50, "temp": 41},
					"11804": {"python_gc_gen0_1m_collections": 0.5, "rss": 100},
					"9999":  {"python_gc_gen0_1m_collections": 0.1, "rss": 50},
				},
			})
		}))
		return srv, &body
	}
	newCenter := func(srv *httptest.Server) (*Center, *Business) {
		c := New(Config{DataDir: t.TempDir(), Port: 1})
		t.Cleanup(func() { _ = c.kpi.Close() })
		d := daemonFromTestServer(t, srv, "meta-key")
		b := &Business{Name: "biz", KPIDetectIntervalSec: 10, Daemons: []*Daemon{d}}
		c.biz["biz"] = b
		return c, b
	}

	// Devices endpoint has no stored rows yet: it must pull once from daemon.
	srv, body := newMock()
	c, _ := newCenter(srv)
	rr := serveCenter(c, http.MethodGet, "/center/business/biz/kpi/devices", "", nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("devices status = %d, body = %s", rr.Code, rr.Body.String())
	}
	var devResp struct {
		Nodes     []kpiFilter      `json:"nodes"`
		Processes []kpiProcessInfo `json:"processes"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &devResp); err != nil {
		t.Fatal(err)
	}
	if len(devResp.Nodes) != 1 || len(devResp.Nodes[0].Devices) != 2 {
		t.Fatalf("nodes = %+v, want refreshed node with only NPU devices 0,1", devResp.Nodes)
	}
	if devResp.Nodes[0].Devices[0] != 0 || devResp.Nodes[0].Devices[1] != 1 {
		t.Fatalf("devices = %v, want sorted [0 1] without process PIDs", devResp.Nodes[0].Devices)
	}
	if len(devResp.Processes) != 1 || devResp.Processes[0].PID != 11804 || devResp.Processes[0].Comm != "VLLM::Worker_DP0_TP1_EP1" {
		t.Fatalf("processes = %+v, want only vLLM bottom worker pid 11804 with comm", devResp.Processes)
	}
	if (*body)["window_sec"] != float64(10) {
		t.Fatalf("metadata pull body = %v, want window_sec 10", *body)
	}
	nodeLabel := devResp.Nodes[0].Node
	rr = serveCenter(c, http.MethodPost, "/center/business/biz/kpi/filter", `{"node":"`+nodeLabel+`","pids":[11804]}`, nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("save process filter status = %d, body = %s", rr.Code, rr.Body.String())
	}
	rr = serveCenter(c, http.MethodGet, "/center/business/biz/kpi/filter", "", nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("get filter after saving process filter status = %d, body = %s", rr.Code, rr.Body.String())
	}
	var processFilterResp struct {
		ProcessFilters []kpiProcessFilter `json:"process_filters"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &processFilterResp); err != nil {
		t.Fatal(err)
	}
	if len(processFilterResp.ProcessFilters) != 1 || processFilterResp.ProcessFilters[0].Node != nodeLabel ||
		len(processFilterResp.ProcessFilters[0].PIDs) != 1 || processFilterResp.ProcessFilters[0].PIDs[0] != 11804 {
		t.Fatalf("process_filters = %+v, want saved pid 11804 under node %q", processFilterResp.ProcessFilters, nodeLabel)
	}
	// Devices pulled metadata should also populate the persistent metric index
	// so saving a metric filter works before the first detection cycle.
	rr = serveCenter(c, http.MethodPost, "/center/business/biz/kpi/filter", `{"metrics":["temp"]}`, nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("save metric filter after devices refresh status = %d, body = %s", rr.Code, rr.Body.String())
	}
	srv.Close()

	// Filter endpoint itself must refresh when metric options are still empty.
	srv2, _ := newMock()
	c2, _ := newCenter(srv2)
	rr = serveCenter(c2, http.MethodGet, "/center/business/biz/kpi/filter", "", nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("filter status = %d, body = %s", rr.Code, rr.Body.String())
	}
	var filterResp struct {
		Filters       []kpiFilter `json:"filters"`
		Metrics       []string    `json:"metrics"`
		MetricOptions []string    `json:"metric_options"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &filterResp); err != nil {
		t.Fatal(err)
	}
	foundTemp := false
	for _, name := range filterResp.MetricOptions {
		if name == "temp" {
			foundTemp = true
		}
	}
	if !foundTemp {
		t.Fatalf("metric_options = %v, want temp from live daemon metadata", filterResp.MetricOptions)
	}
	if len(filterResp.Metrics) == 0 {
		t.Fatalf("default metrics = %v, want intersection with refreshed uploaded metrics", filterResp.Metrics)
	}
	rr = serveCenter(c2, http.MethodPost, "/center/business/biz/kpi/filter", `{"metrics":["temp"]}`, nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("save metric filter after filter refresh status = %d, body = %s", rr.Code, rr.Body.String())
	}
}

func TestKPIFilterRefreshUpdatesOptionsWhenStoreAlreadyHasOldMetrics(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		encodeTestAggregate(w, kpiAggregateResponse{
			Node: "node-a", WindowSec: 10, WindowStart: 990, WindowEnd: 1000, SampleCount: 1,
			MetricNames: []string{"power", "python_gc_gen0_1m_collections", "rss"},
			Processes:   []kpiProcessInfo{{PID: 11804, Comm: "VLLM::Worker_DP0_TP1_EP1"}},
			Vals: map[string]map[string]float64{
				"0":     {"power": 100},
				"11804": {"python_gc_gen0_1m_collections": 0.5, "rss": 100},
			},
		})
	}))
	defer srv.Close()
	c := New(Config{DataDir: t.TempDir(), Port: 1})
	defer func() { _ = c.kpi.Close() }()
	d := daemonFromTestServer(t, srv, "k1")
	c.biz["biz"] = &Business{Name: "biz", KPIDetectIntervalSec: 10, Daemons: []*Daemon{d}}
	// Simulate a business whose stored metric index predates Python GC data.
	if err := c.kpi.InsertMetricNames("biz", []string{"power"}); err != nil {
		t.Fatal(err)
	}
	rr := serveCenter(c, http.MethodGet, "/center/business/biz/kpi/filter", "", nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("filter status = %d, body = %s", rr.Code, rr.Body.String())
	}
	var resp struct {
		MetricOptions []string         `json:"metric_options"`
		Processes     []kpiProcessInfo `json:"processes"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	haveGC := false
	for _, name := range resp.MetricOptions {
		if name == "python_gc_gen0_1m_collections" {
			haveGC = true
		}
	}
	if !haveGC {
		t.Fatalf("metric_options = %v, want refreshed Python GC metric even when old metrics existed", resp.MetricOptions)
	}
	if len(resp.Processes) != 1 || resp.Processes[0].PID != 11804 {
		t.Fatalf("processes = %+v, want vLLM process 11804", resp.Processes)
	}
}

func TestCenterPullStaleDaemonWindowSkipsAndResetsStreak(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		encodeTestAggregate(w, kpiAggregateResponse{
			Node: "node-a", WindowSec: 10, WindowStart: 990, WindowEnd: 1000, SampleCount: 1,
			Vals: map[string]map[string]float64{
				"0": {"power": 1000}, "1": {"power": 100}, "2": {"power": 100},
			},
		})
	}))
	defer srv.Close()
	c := New(Config{DataDir: t.TempDir(), Port: 1})
	defer func() { _ = c.kpi.Close() }()
	d := daemonFromTestServer(t, srv, "k1")
	c.biz["biz"] = &Business{Name: "biz", KPIDetectIntervalSec: 10, Daemons: []*Daemon{d}}
	base := int64(1_700_000_040)
	c.kpiDet.now = func() time.Time { return time.Unix(base, 0) }
	setKPITestLoadState(c, "biz", base, "active")
	node := kpiNodeLabel("node-a", d.Addr())
	if _, err := c.kpi.InsertAggregated(kpiAggregateSample{
		Business: "biz", Daemon: d.Addr(), Node: node, Ts: base - 10,
		WindowSec: 10, WindowStart: 990, WindowEnd: 1000, SampleCount: 1,
		Vals: map[string]map[string]float64{"0": {"power": 100}},
	}); err != nil {
		t.Fatal(err)
	}
	c.kpiDet.mu.Lock()
	c.kpiDet.streaks[kpiNodeKey("biz", node)] = map[string]*kpiKeyStreak{"0|power": {Streak: 4}}
	c.kpiDet.mu.Unlock()

	res, err := c.runKPIDetection(kpiDueBusiness{
		name: "biz", interval: 10 * time.Second,
		bandLow: DefaultKPIBandLow, bandHigh: DefaultKPIBandHigh,
		persistCount: 5, refAdmitRatio: 0,
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.Detected {
		t.Fatalf("stale daemon window should not run detection: %+v", res)
	}
	var rowsAtBase int
	_ = c.kpi.db.QueryRow(`SELECT COUNT(*) FROM kpi_aggregated_samples WHERE business='biz' AND ts=?`, base).Scan(&rowsAtBase)
	if rowsAtBase != 0 {
		t.Fatalf("stale window inserted %d rows at new cycle", rowsAtBase)
	}
	c.kpiDet.mu.Lock()
	_, still := c.kpiDet.streaks[kpiNodeKey("biz", node)]
	c.kpiDet.mu.Unlock()
	if still {
		t.Fatalf("stale daemon window did not clear streak for %q", node)
	}
}

func TestKPIDetectorPythonGCUncollectedIsDirectCounterAnomaly(t *testing.T) {
	c := New(Config{DataDir: t.TempDir(), Port: 1})
	defer func() { _ = c.kpi.Close() }()
	c.biz["biz"] = &Business{Name: "biz"}
	if err := c.kpi.SetMetricFilter("biz", []string{"python_gc_gen0_uncollected"}); err != nil {
		t.Fatal(err)
	}
	base := int64(1_700_000_040)
	c.kpiDet.now = func() time.Time { return time.Unix(base, 0) }
	setKPITestLoadState(c, "biz", base, "active")
	if _, err := c.kpi.InsertAggregated(kpiAggregateSample{
		Business: "biz", Daemon: "d1", Node: "node-a", Ts: base, WindowSec: 10,
		WindowStart: base - 10, WindowEnd: base, SampleCount: 2,
		Vals: map[string]map[string]float64{
			"11804": {"python_gc_gen0_uncollected": 2},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.kpiDet.runForBusinessAggregated("biz", 10*time.Second, base,
		DefaultKPIBandLow, DefaultKPIBandHigh, 0, DefaultKPINSigma(), 0); err != nil {
		t.Fatal(err)
	}
	rows, err := c.kpi.DebugDetails("biz", base)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 {
		t.Fatalf("debug rows = %d, want 1 python_gc process row", len(rows))
	}
	row := rows[0]
	if row.Device != 11804 || row.Metric != "python_gc_gen0_uncollected" || row.Status != "anomaly" || row.Value != 2 {
		t.Fatalf("row = %+v, want direct counter anomaly on process key 11804", row)
	}
}

func TestKPIDetectorAllZeroGCMetricIsNormalNotSkipped(t *testing.T) {
	c := New(Config{DataDir: t.TempDir(), Port: 1})
	defer func() { _ = c.kpi.Close() }()
	c.biz["biz"] = &Business{Name: "biz"}
	if err := c.kpi.SetMetricFilter("biz", []string{"python_gc_gen0_1m_collections"}); err != nil {
		t.Fatal(err)
	}
	if err := c.kpi.ReplaceNodeProcesses("biz", "node-a", []kpiProcessInfo{
		{PID: 1001, Comm: "VLLM::Worker_DP0"},
		{PID: 1002, Comm: "VLLM::Worker_DP1"},
		{PID: 1004, Comm: "VLLM::Worker_DP2"},
	}); err != nil {
		t.Fatal(err)
	}
	base := int64(1_700_000_040)
	c.kpiDet.now = func() time.Time { return time.Unix(base, 0) }
	setKPITestLoadState(c, "biz", base, "active")
	if _, err := c.kpi.InsertAggregated(kpiAggregateSample{
		Business: "biz", Daemon: "d1", Node: "node-a", Ts: base, WindowSec: 10,
		WindowStart: base - 10, WindowEnd: base, SampleCount: 2,
		Vals: map[string]map[string]float64{
			"1001": {"python_gc_gen0_1m_collections": 0},
			"1002": {"python_gc_gen0_1m_collections": 0},
			"1004": {"python_gc_gen0_1m_collections": 0},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.kpiDet.runForBusinessAggregated("biz", 10*time.Second, base,
		DefaultKPIBandLow, DefaultKPIBandHigh, 0, DefaultKPINSigma(), 0); err != nil {
		t.Fatal(err)
	}
	rows, err := c.kpi.DebugDetails("biz", base)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 3 {
		t.Fatalf("debug rows = %d, want 3", len(rows))
	}
	for _, row := range rows {
		if row.Status != "ok" || row.Value != 0 {
			t.Fatalf("all-zero GC row = %+v, want normal ok value 0 instead of skipped", row)
		}
	}
}

func TestKPIDetectorProcessSelectionAndVLLMScope(t *testing.T) {
	c := New(Config{DataDir: t.TempDir(), Port: 1})
	defer func() { _ = c.kpi.Close() }()
	c.biz["biz"] = &Business{Name: "biz"}
	if err := c.kpi.SetMetricFilter("biz", []string{"power", "rss", "python_gc_gen0_uncollected"}); err != nil {
		t.Fatal(err)
	}
	if err := c.kpi.ReplaceNodeProcesses("biz", "node-a", []kpiProcessInfo{
		{PID: 1001, Comm: "VLLM::Worker_DP0_TP1_EP1"},
		{PID: 1002, Comm: "VLLM::Worker_DP1_TP1_EP1"},
		{PID: 1003, Comm: "python"},
		{PID: 1004, Comm: "VLLM::Worker_DP2_TP1_EP1"},
	}); err != nil {
		t.Fatal(err)
	}
	base := int64(1_700_000_040)
	runCycle := func(ts int64) []kpiDebugRow {
		t.Helper()
		c.kpiDet.now = func() time.Time { return time.Unix(ts, 0) }
		setKPITestLoadState(c, "biz", ts, "active")
		if _, err := c.kpi.InsertAggregated(kpiAggregateSample{
			Business: "biz", Daemon: "d1", Node: "node-a", Ts: ts, WindowSec: 10,
			WindowStart: ts - 10, WindowEnd: ts, SampleCount: 2,
			Vals: map[string]map[string]float64{
				"0":    {"power": 100},
				"1":    {"power": 100},
				"2":    {"power": 1000},
				"1001": {"rss": 100, "python_gc_gen0_uncollected": 2},
				"1002": {"rss": 100, "python_gc_gen0_uncollected": 0},
				"1004": {"rss": 1000, "python_gc_gen0_uncollected": 0},
				"1003": {"rss": 999, "python_gc_gen0_uncollected": 5},
			},
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := c.kpiDet.runForBusinessAggregated("biz", 10*time.Second, ts,
			DefaultKPIBandLow, DefaultKPIBandHigh, 0, DefaultKPINSigma(), 0); err != nil {
			t.Fatal(err)
		}
		rows, err := c.kpi.DebugDetails("biz", ts)
		if err != nil {
			t.Fatal(err)
		}
		return rows
	}
	rowMap := func(rows []kpiDebugRow) map[string]kpiDebugRow {
		out := make(map[string]kpiDebugRow, len(rows))
		for _, row := range rows {
			out[row.Metric+"|"+strconv.Itoa(row.Device)] = row
		}
		return out
	}

	rows := runCycle(base)
	got := rowMap(rows)
	if len(rows) != 9 {
		t.Fatalf("debug rows = %d, want 9 (3 NPU power + 3 selected vllm rss/uncollected), rows=%+v", len(rows), rows)
	}
	if _, ok := got["power|1001"]; ok {
		t.Fatalf("power should not be evaluated on process scope: %+v", rows)
	}
	if _, ok := got["rss|0"]; ok {
		t.Fatalf("rss should not be evaluated on NPU device scope: %+v", rows)
	}
	if _, ok := got["rss|1003"]; ok {
		t.Fatalf("non-vLLM process 1003 should be excluded by default: %+v", rows)
	}
	if got["python_gc_gen0_uncollected|1001"].Status != "anomaly" || got["python_gc_gen0_uncollected|1001"].Value != 2 {
		t.Fatalf("pid 1001 uncollected row = %+v, want direct counter anomaly value 2", got["python_gc_gen0_uncollected|1001"])
	}
	if got["python_gc_gen0_uncollected|1002"].Status != "ok" {
		t.Fatalf("pid 1002 uncollected row = %+v, want ok", got["python_gc_gen0_uncollected|1002"])
	}
	if got["rss|1004"].Status != "anomaly" {
		t.Fatalf("pid 1004 rss row = %+v, want KMeans/band anomaly", got["rss|1004"])
	}

	// Device filter must apply only to NPU cards; selected process metrics remain.
	if err := c.kpi.SetFilter("biz", "node-a", []int{0}, false); err != nil {
		t.Fatal(err)
	}
	rows = runCycle(base + 10)
	if len(rows) != 7 { // 1 NPU power + 3 rss + 3 uncollected
		t.Fatalf("debug rows with device filter = %d, want 7, rows=%+v", len(rows), rows)
	}
	for _, row := range rows {
		if row.Metric == "power" && row.Device != 0 {
			t.Fatalf("device filter leaked NPU device %d: %+v", row.Device, row)
		}
		if (row.Metric == "rss" || row.Metric == "python_gc_gen0_uncollected") && row.Device < 1000 {
			t.Fatalf("device filter wrongly excluded process row: %+v", row)
		}
	}

	// Explicit process selection limits GC metric rows to chosen PIDs.
	if err := c.kpi.SetFilter("biz", "node-a", nil, false); err != nil {
		t.Fatal(err)
	}
	if err := c.kpi.SetProcessFilter("biz", "node-a", []int{1002}, false); err != nil {
		t.Fatal(err)
	}
	rows = runCycle(base + 20)
	if len(rows) != 5 { // 3 NPU power + pid 1002 rss + uncollected
		t.Fatalf("debug rows with process filter = %d, want 5, rows=%+v", len(rows), rows)
	}
	for _, row := range rows {
		if (row.Metric == "rss" || row.Metric == "python_gc_gen0_uncollected") && row.Device != 1002 {
			t.Fatalf("process filter leaked process %d: %+v", row.Device, row)
		}
	}
}

func TestKPIDetectorAggregatedMissingCounterResetsStreak(t *testing.T) {
	c := New(Config{DataDir: t.TempDir(), Port: 1})
	defer func() { _ = c.kpi.Close() }()
	c.biz["biz"] = &Business{Name: "biz"}
	if err := c.kpi.SetMetricFilter("biz", []string{"roce_tx_err_pkt"}); err != nil {
		t.Fatal(err)
	}
	base := int64(1_700_000_040)
	run := func(ts int64, vals map[string]map[string]float64) {
		t.Helper()
		c.kpiDet.now = func() time.Time { return time.Unix(ts, 0) }
		setKPITestLoadState(c, "biz", ts, "active")
		if _, err := c.kpi.InsertAggregated(kpiAggregateSample{
			Business: "biz", Daemon: "d1", Node: "node-a", Ts: ts, WindowSec: 10,
			WindowStart: ts - 10, WindowEnd: ts, SampleCount: 2, Vals: vals,
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := c.kpiDet.runForBusinessAggregated("biz", 10*time.Second, ts,
			DefaultKPIBandLow, DefaultKPIBandHigh, 0, DefaultKPINSigma(), 0); err != nil {
			t.Fatal(err)
		}
	}
	anomaly := map[string]map[string]float64{
		"0": {"roce_tx_err_pkt": 5},
		"1": {"roce_tx_err_pkt": 0},
		"2": {"roce_tx_err_pkt": 0},
	}
	missingCounter := map[string]map[string]float64{
		"0": {"power": 100},
		"1": {"power": 100},
		"2": {"power": 100},
	}
	run(base-10, anomaly)
	run(base, missingCounter)
	rows, err := c.kpi.DebugDetails("biz", base)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 3 {
		t.Fatalf("debug rows = %d, want 3 device rows for missing counter", len(rows))
	}
	for _, row := range rows {
		if row.Status != "missing" {
			t.Fatalf("missing counter row = %+v, want status missing (never 0)", row)
		}
	}
	run(base+10, anomaly)
	var anomalies int
	if err := c.kpi.db.QueryRow(`SELECT COUNT(*) FROM kpi_anomaly WHERE business='biz' AND device=0`).Scan(&anomalies); err != nil {
		t.Fatal(err)
	}
	if anomalies != 0 {
		t.Fatalf("anomaly rows = %d, want 0 because missing counter cleared the streak", anomalies)
	}
}

func TestTryMatchSendsKPIIntervalSec(t *testing.T) {
	var mu sync.Mutex
	var body map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		protocol.Set(w.Header())
		if r.URL.Path != "/daemon/match" {
			http.NotFound(w, r)
			return
		}
		mu.Lock()
		_ = json.NewDecoder(r.Body).Decode(&body)
		mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{"collect_wait": 1, "round_token_supported": true, "protocol_version": protocol.Version, "role": protocol.DaemonRole})
	}))
	defer srv.Close()
	c := New(Config{DataDir: t.TempDir(), Port: 1})
	defer func() { _ = c.kpi.Close() }()
	d := daemonFromTestServer(t, srv, "")
	b := &Business{Name: "biz", IntervalSec: 600, KPIDetectIntervalSec: 60, Daemons: []*Daemon{d}}
	c.biz["biz"] = b
	c.tryMatch(b, d)
	mu.Lock()
	got := body
	mu.Unlock()
	if got["kpi_interval_sec"] != float64(60) {
		t.Fatalf("match payload = %v, want kpi_interval_sec 60", got)
	}
}
