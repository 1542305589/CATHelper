package center

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/protocol"
)

func newKPITestCenter(t *testing.T) *Center {
	t.Helper()
	c := New(Config{DataDir: t.TempDir(), Port: 1})
	t.Cleanup(func() {
		if c.kpi != nil {
			_ = c.kpi.Close()
		}
	})
	c.biz["biz"] = &Business{
		Name: "biz",
		Daemons: []*Daemon{{
			IP:   "1.2.3.4",
			Port: 8080,
			Key:  "secret",
		}},
	}
	return c
}

func serveCenter(c *Center, method, target, body string, headers map[string]string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, target, strings.NewReader(body))
	protocol.Set(req.Header)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rr := httptest.NewRecorder()
	c.httpServer().Handler.ServeHTTP(rr, req)
	return rr
}

func TestKPIIngestAndQuery(t *testing.T) {
	c := newKPITestCenter(t)
	body := `{"node":"node-a","samples":[{"ts":100,"vals":{"0":{"temp":49,"power":170},"1":{"temp":50,"power":171}}},{"ts":101,"vals":{"0":{"temp":51,"power":172},"1":{"temp":52,"power":173}}}]}`
	rr := serveCenter(c, http.MethodPost, "/center/kpi/biz/1.2.3.4:8080", body, map[string]string{"X-Match-Key": "secret"})
	if rr.Code != http.StatusOK {
		t.Fatalf("ingest status = %d, body = %s", rr.Code, rr.Body.String())
	}

	latest, err := c.kpi.Latest("biz", "", nil)
	if err != nil {
		t.Fatalf("latest: %v", err)
	}
	if len(latest) != 2 {
		t.Fatalf("latest rows = %d, want 2: %+v", len(latest), latest)
	}
	for _, row := range latest {
		if row.Ts != 101 {
			t.Errorf("latest device %d ts = %d, want 101", row.Device, row.Ts)
		}
		if row.Node != "node-a(1.2.3.4:8080)" || row.Daemon != "1.2.3.4:8080" {
			t.Errorf("latest row identity = %+v", row)
		}
	}

	history, err := c.kpi.History("biz", 100, 101, "", nil, 10)
	if err != nil {
		t.Fatalf("history: %v", err)
	}
	if len(history) != 4 {
		t.Fatalf("history rows = %d, want 4", len(history))
	}
}

func TestKPISeriesUsesSelectedMetrics(t *testing.T) {
	c := newKPITestCenter(t)
	if _, err := c.kpi.Insert("biz", "d1", "node-a", []kpiSample{{
		Ts: 1000,
		Vals: map[string]map[string]float64{
			"0": {"temp": 40, "custom_metric": 7, "power": 100},
		},
	}}); err != nil {
		t.Fatal(err)
	}
	if err := c.kpi.SetMetricFilter("biz", []string{"temp", "custom_metric"}); err != nil {
		t.Fatal(err)
	}
	rr := serveCenter(c, http.MethodGet, "/center/business/biz/console/kpi/series?ts=1000&hours=1&step=1", "", nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("series status = %d, body = %s", rr.Code, rr.Body.String())
	}
	var resp struct {
		Metrics []string `json:"metrics"`
		Series  []struct {
			Node   string `json:"node"`
			Device int    `json:"device"`
			Points []struct {
				Ts     int64              `json:"ts"`
				Values map[string]float64 `json:"values"`
			} `json:"points"`
		} `json:"series"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if len(resp.Metrics) != 2 || resp.Metrics[0] != "temp" || resp.Metrics[1] != "custom_metric" {
		t.Fatalf("series metrics = %v, want selected [temp custom_metric]", resp.Metrics)
	}
	if len(resp.Series) != 1 || len(resp.Series[0].Points) != 1 {
		t.Fatalf("series = %+v, want one point", resp.Series)
	}
	values := resp.Series[0].Points[0].Values
	if values["temp"] != 40 || values["custom_metric"] != 7 || len(values) != 2 {
		t.Fatalf("series values = %v, want only selected metrics", values)
	}
}

func TestKPIMetricFilterAPI(t *testing.T) {
	c := newKPITestCenter(t)
	if _, err := c.kpi.Insert("biz", "d1", "node-a", []kpiSample{{
		Ts: 100,
		Vals: map[string]map[string]float64{
			"0": {
				"temp": 40, "power": 100, "aicore_util": 50, "aicore_freq": 1800,
				"roce_tx_err_pkt": 1, "custom_metric": 7,
			},
		},
	}}); err != nil {
		t.Fatal(err)
	}
	rr := serveCenter(c, http.MethodGet, "/center/business/biz/kpi/filter", "", nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("get filter status = %d, body = %s", rr.Code, rr.Body.String())
	}
	var resp struct {
		Filters       []kpiFilter `json:"filters"`
		Metrics       []string    `json:"metrics"`
		MetricOptions []string    `json:"metric_options"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if len(resp.MetricOptions) != 6 {
		t.Fatalf("metric_options = %v, want 6 uploaded metrics", resp.MetricOptions)
	}
	if len(resp.Metrics) != 3 {
		t.Fatalf("default metrics = %v, want current 3 default metrics", resp.Metrics)
	}
	rr = serveCenter(c, http.MethodPost, "/center/business/biz/kpi/filter", `{"metrics":["temp","roce_tx_err_pkt","custom_metric"]}`, nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("set metric filter status = %d, body = %s", rr.Code, rr.Body.String())
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if len(resp.Metrics) != 3 {
		t.Fatalf("selected metrics = %v, want 3", resp.Metrics)
	}
	rr = serveCenter(c, http.MethodPost, "/center/business/biz/kpi/filter", `{"metrics":[]}`, nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("clear metric filter status = %d, body = %s", rr.Code, rr.Body.String())
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if len(resp.Metrics) != 0 {
		t.Fatalf("cleared metrics = %v, want empty", resp.Metrics)
	}
	rr = serveCenter(c, http.MethodPost, "/center/business/biz/kpi/filter", `{"metrics":["not_uploaded_metric"]}`, nil)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("invalid metric filter status = %d, want 400", rr.Code)
	}
}

func TestKPIFilterAPI(t *testing.T) {
	c := newKPITestCenter(t)
	body := `{"node":"node-a","samples":[{"ts":100,"vals":{"0":{"temp":49},"1":{"temp":50},"2":{"temp":51}}}]}`
	if rr := serveCenter(c, http.MethodPost, "/center/kpi/biz/1.2.3.4:8080", body, map[string]string{"X-Match-Key": "secret"}); rr.Code != http.StatusOK {
		t.Fatalf("ingest status = %d, body = %s", rr.Code, rr.Body.String())
	}

	rr := serveCenter(c, http.MethodPost, "/center/business/biz/kpi/filter", `{"node":"node-a(1.2.3.4:8080)","devices":[1]}`, nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("set filter status = %d, body = %s", rr.Code, rr.Body.String())
	}
	latest, err := c.kpi.Latest("biz", "", nil)
	if err != nil {
		t.Fatalf("latest: %v", err)
	}
	if len(latest) != 1 || latest[0].Device != 1 {
		t.Fatalf("filtered latest = %+v, want only device 1", latest)
	}

	rr = serveCenter(c, http.MethodGet, "/center/business/biz/kpi/filter", "", nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("get filter status = %d, body = %s", rr.Code, rr.Body.String())
	}
	var filters struct {
		Filters []kpiFilter `json:"filters"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &filters); err != nil {
		t.Fatal(err)
	}
	if len(filters.Filters) != 1 || filters.Filters[0].Node != "node-a(1.2.3.4:8080)" || filters.Filters[0].Devices[0] != 1 {
		t.Errorf("filters = %+v", filters.Filters)
	}
}

func TestKPIIngestAuth(t *testing.T) {
	c := newKPITestCenter(t)
	body := `{"node":"node-a","samples":[{"ts":100,"vals":{"0":{"temp":49}}}]}`
	rr := serveCenter(c, http.MethodPost, "/center/kpi/biz/1.2.3.4:8080", body, map[string]string{"X-Match-Key": "wrong"})
	if rr.Code != http.StatusForbidden {
		t.Errorf("wrong key status = %d, want 403", rr.Code)
	}
	rr = serveCenter(c, http.MethodPost, "/center/kpi/missing/1.2.3.4:8080", body, map[string]string{"X-Match-Key": "secret"})
	if rr.Code != http.StatusForbidden {
		t.Errorf("missing business status = %d, want 403", rr.Code)
	}
}

func TestKPIDevicesEndpointIgnoresFilter(t *testing.T) {
	c := newKPITestCenter(t)
	body := `{"node":"node-a","samples":[{"ts":100,"vals":{"0":{"temp":49},"1":{"temp":50},"2":{"temp":51}}}]}`
	if rr := serveCenter(c, http.MethodPost, "/center/kpi/biz/1.2.3.4:8080", body, map[string]string{"X-Match-Key": "secret"}); rr.Code != http.StatusOK {
		t.Fatalf("ingest status = %d, body = %s", rr.Code, rr.Body.String())
	}
	if rr := serveCenter(c, http.MethodPost, "/center/business/biz/kpi/filter", `{"node":"node-a(1.2.3.4:8080)","devices":[1]}`, nil); rr.Code != http.StatusOK {
		t.Fatalf("set filter status = %d, body = %s", rr.Code, rr.Body.String())
	}
	rr := serveCenter(c, http.MethodGet, "/center/business/biz/kpi/devices", "", nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("devices status = %d, body = %s", rr.Code, rr.Body.String())
	}
	var resp struct {
		Nodes []kpiFilter `json:"nodes"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if len(resp.Nodes) != 1 || len(resp.Nodes[0].Devices) != 3 {
		t.Fatalf("nodes = %+v, want node-a(1.2.3.4:8080) with all 3 devices", resp.Nodes)
	}
}

func TestKPINodeLabel(t *testing.T) {
	cases := []struct {
		node, daemon, want string
	}{
		{"master", "51.62.10.87:15424", "master(51.62.10.87:15424)"},
		{"", "51.62.10.87:15424", "51.62.10.87:15424"},
		{"master(51.62.10.87:15424)", "51.62.10.87:15424", "master(51.62.10.87:15424)"},
		{"node-a", "", "node-a"},
	}
	for _, tc := range cases {
		if got := kpiNodeLabel(tc.node, tc.daemon); got != tc.want {
			t.Errorf("kpiNodeLabel(%q, %q) = %q, want %q", tc.node, tc.daemon, got, tc.want)
		}
	}
}

func TestKPIDuplicateHostnameStaysDistinct(t *testing.T) {
	c := newKPITestCenter(t)
	c.biz["biz"].Daemons = append(c.biz["biz"].Daemons, &Daemon{
		IP: "5.6.7.8", Port: 9090, Key: "secret2",
	})
	body := `{"node":"master","samples":[{"ts":100,"vals":{"0":{"temp":49}}}]}`
	if rr := serveCenter(c, http.MethodPost, "/center/kpi/biz/1.2.3.4:8080", body, map[string]string{"X-Match-Key": "secret"}); rr.Code != http.StatusOK {
		t.Fatalf("daemon1 ingest status = %d, body = %s", rr.Code, rr.Body.String())
	}
	if rr := serveCenter(c, http.MethodPost, "/center/kpi/biz/5.6.7.8:9090", body, map[string]string{"X-Match-Key": "secret2"}); rr.Code != http.StatusOK {
		t.Fatalf("daemon2 ingest status = %d, body = %s", rr.Code, rr.Body.String())
	}
	rows, err := c.kpi.Latest("biz", "", nil)
	if err != nil {
		t.Fatalf("latest: %v", err)
	}
	nodes := map[string]bool{}
	for _, row := range rows {
		nodes[row.Node] = true
	}
	if !nodes["master(1.2.3.4:8080)"] || !nodes["master(5.6.7.8:9090)"] {
		t.Errorf("duplicate hostname nodes = %v, want daemon-annotated labels", nodes)
	}
}

func TestKPIFilterAllAPI(t *testing.T) {
	c := newKPITestCenter(t)
	body := `{"node":"node-a","samples":[{"ts":100,"vals":{"0":{"temp":49},"1":{"temp":50},"2":{"temp":51}}}]}`
	if rr := serveCenter(c, http.MethodPost, "/center/kpi/biz/1.2.3.4:8080", body, map[string]string{"X-Match-Key": "secret"}); rr.Code != http.StatusOK {
		t.Fatalf("ingest status = %d, body = %s", rr.Code, rr.Body.String())
	}
	node := "node-a(1.2.3.4:8080)"
	if rr := serveCenter(c, http.MethodPost, "/center/business/biz/kpi/filter", `{"node":"`+node+`","devices":[],"filter_all":true}`, nil); rr.Code != http.StatusOK {
		t.Fatalf("filter-all status = %d, body = %s", rr.Code, rr.Body.String())
	}
	latest, err := c.kpi.Latest("biz", "", nil)
	if err != nil {
		t.Fatalf("latest: %v", err)
	}
	if len(latest) != 0 {
		t.Errorf("filter-all latest rows = %d, want 0", len(latest))
	}
	rr := serveCenter(c, http.MethodGet, "/center/business/biz/kpi/devices", "", nil)
	var devices struct {
		Nodes []kpiFilter `json:"nodes"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &devices); err != nil {
		t.Fatal(err)
	}
	if len(devices.Nodes) != 1 || len(devices.Nodes[0].Devices) != 3 {
		t.Errorf("devices endpoint must ignore filter-all, got %+v", devices.Nodes)
	}
	rr = serveCenter(c, http.MethodGet, "/center/business/biz/kpi/filter", "", nil)
	var filters struct {
		Filters []kpiFilter `json:"filters"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &filters); err != nil {
		t.Fatal(err)
	}
	if len(filters.Filters) != 1 || !filters.Filters[0].FilterAll {
		t.Errorf("filters = %+v, want filter_all", filters.Filters)
	}
}

func TestKPIConsoleEndpoint(t *testing.T) {
	c := newKPITestCenter(t)
	if err := c.kpi.InsertDetectRun(kpiDetectRun{
		Business: "biz", Node: "node-a(1.2.3.4:8080)", Ts: 100, Devices: 8, Anomalies: 2, Flagged: 2,
	}); err != nil {
		t.Fatal(err)
	}
	if err := c.kpi.InsertDetectRun(kpiDetectRun{
		Business: "biz", Node: "node-a(1.2.3.4:8080)", Ts: 200, Devices: 8, Anomalies: 1, Flagged: 1,
	}); err != nil {
		t.Fatal(err)
	}
	if err := c.kpi.InsertAnomalies([]kpiAnomaly{{
		Business: "biz", Node: "node-a(1.2.3.4:8080)", Device: 0, Ts: 100, Metric: "power", Kind: "space",
	}}); err != nil {
		t.Fatal(err)
	}
	rr := serveCenter(c, http.MethodGet, "/center/business/biz/console/kpi?limit=10&from=1&to=1000", "", nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("console kpi status = %d, body = %s", rr.Code, rr.Body.String())
	}
	var resp struct {
		Runs []kpiDetectRun `json:"runs"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if len(resp.Runs) != 1 || resp.Runs[0].Ts != 100 || resp.Runs[0].Devices != 8 || resp.Runs[0].Anomalies != 1 || resp.Runs[0].Flagged != 1 {
		t.Fatalf("default reported runs = %+v, want only ts=100 with reported anomalies=1", resp.Runs)
	}

	rr = serveCenter(c, http.MethodGet, "/center/business/biz/console/kpi?limit=10&from=1&to=1000&debug=1", "", nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("console debug kpi status = %d, body = %s", rr.Code, rr.Body.String())
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if len(resp.Runs) != 2 || resp.Runs[0].Ts != 200 || resp.Runs[1].Anomalies != 2 {
		t.Fatalf("debug runs = %+v, want all raw runs (ts=200/100, raw anomalies=2 at 100)", resp.Runs)
	}
}

func TestKPIConsoleEndpointDebugReturnsAllRowsAndLoadState(t *testing.T) {
	c := newKPITestCenter(t)
	if err := c.kpi.InsertDetectRun(kpiDetectRun{
		Business: "biz", Node: "node-a", Ts: 100, Devices: 1, Anomalies: 0,
	}); err != nil {
		t.Fatal(err)
	}
	if err := c.kpi.InsertAnomalies([]kpiAnomaly{{
		Business: "biz", Node: "node-a", Device: 0, Ts: 100, Metric: "aicore_util", Kind: "space", Value: 50,
	}}); err != nil {
		t.Fatal(err)
	}
	if err := c.kpi.InsertDebugDetails("biz", "node-a", 100, []kpiDebugRow{
		{Ts: 100, Node: "node-a", Device: 0, Metric: "power", Kind: "space", Value: 100, Status: "ok", LoadState: "active"},
		{Ts: 100, Node: "node-a", Device: 0, Metric: "aicore_util", Kind: "space", Value: 50, Status: "anomaly", LoadState: "not_active"},
	}); err != nil {
		t.Fatal(err)
	}
	rr := serveCenter(c, http.MethodGet, "/center/business/biz/console/kpi?ts=100", "", nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("console kpi status = %d, body = %s", rr.Code, rr.Body.String())
	}
	var resp struct {
		Anomalies []kpiAnomaly  `json:"anomalies"`
		Debug     []kpiDebugRow `json:"debug"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if len(resp.Anomalies) != 1 || resp.Anomalies[0].Metric != "aicore_util" {
		t.Fatalf("default detail anomalies = %+v, want one persistent report anomaly", resp.Anomalies)
	}
	if len(resp.Debug) != 0 {
		t.Fatalf("non-debug response debug rows = %d, want 0", len(resp.Debug))
	}

	rr = serveCenter(c, http.MethodGet, "/center/business/biz/console/kpi?ts=100&debug=1", "", nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("console debug status = %d, body = %s", rr.Code, rr.Body.String())
	}
	var dbgResp struct {
		Debug []kpiDebugRow `json:"debug"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &dbgResp); err != nil {
		t.Fatal(err)
	}
	byMetric := map[string]kpiDebugRow{}
	for _, row := range dbgResp.Debug {
		byMetric[row.Metric] = row
	}
	if len(dbgResp.Debug) != 2 || byMetric["power"].LoadState != "active" || byMetric["aicore_util"].LoadState != "not_active" {
		t.Fatalf("debug rows = %+v, want 2 rows with active/not_active load_state", dbgResp.Debug)
	}
}

func TestKPIConsoleDebugEndpoint(t *testing.T) {
	c := newKPITestCenter(t)
	if err := c.kpi.InsertDetectRun(kpiDetectRun{
		Business: "biz", Node: "node-a", Ts: 100, Devices: 4, Anomalies: 1,
	}); err != nil {
		t.Fatal(err)
	}
	if err := c.kpi.InsertDebugDetails("biz", "node-a", 100, []kpiDebugRow{{
		Ts: 100, Node: "node-a", Device: 0, Metric: "power", Kind: "space",
		Value: 100, Center: 100, Ratio: 1, BaselineCount: 1, BandLow: 0.7, BandHigh: 1.3, Status: "ok",
	}}); err != nil {
		t.Fatal(err)
	}
	rr := serveCenter(c, http.MethodGet, "/center/business/biz/console/kpi?ts=100&debug=1", "", nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("console debug status = %d, body=%s", rr.Code, rr.Body.String())
	}
	var resp struct {
		Debug []kpiDebugRow `json:"debug"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if len(resp.Debug) != 1 || resp.Debug[0].Status != "ok" || resp.Debug[0].Value != 100 {
		t.Fatalf("debug rows = %+v", resp.Debug)
	}
}

func TestBusinessKPIIntervalAPI(t *testing.T) {
	c := newKPITestCenter(t)
	rr := serveCenter(c, http.MethodPost, "/center/business/biz/kpi_interval", `{"interval_sec":5}`, nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("set kpi interval status = %d, body = %s", rr.Code, rr.Body.String())
	}
	if c.biz["biz"].KPIDetectIntervalSec != 5 {
		t.Errorf("business kpi interval = %d, want 5", c.biz["biz"].KPIDetectIntervalSec)
	}
	// Legacy payloads that still carry report_interval_sec must keep working;
	// the report period is ignored now that detection is single-level.
	rr = serveCenter(c, http.MethodPost, "/center/business/biz/kpi_interval", `{"interval_sec":10,"report_interval_sec":30}`, nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("set kpi interval with legacy report field status = %d, body = %s", rr.Code, rr.Body.String())
	}
	if c.biz["biz"].KPIDetectIntervalSec != 10 {
		t.Errorf("business kpi interval = %d, want 10", c.biz["biz"].KPIDetectIntervalSec)
	}
	rr = serveCenter(c, http.MethodPost, "/center/business/biz/kpi_interval", `{"interval_sec":1}`, nil)
	if rr.Code != http.StatusBadRequest {
		t.Errorf("invalid interval status = %d, want 400", rr.Code)
	}
}

func TestAddBusinessKPIIntervalAPI(t *testing.T) {
	c := newKPITestCenter(t)
	c.mu.Lock()
	c.nodes["1.2.3.4:8080"] = &Daemon{IP: "1.2.3.4", Port: 8080}
	c.mu.Unlock()
	rr := serveCenter(c, http.MethodPost, "/center/business",
		`{"name":"b2","interval_sec":600,"kpi_interval_sec":60,"kpi_report_interval_sec":300,"targets":[{"node_addr":"1.2.3.4:8080","container":"worker-a"}]}`, nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("add business status = %d, body = %s", rr.Code, rr.Body.String())
	}
	b := c.biz["b2"]
	if b == nil || b.KPIDetectIntervalSec != 60 {
		t.Fatalf("added business kpi interval = %+v, want 60", b)
	}
	rr = serveCenter(c, http.MethodPost, "/center/business",
		`{"name":"b3","interval_sec":600,"kpi_interval_sec":1,"targets":[{"node_addr":"1.2.3.4:8080","container":"worker-b"}]}`, nil)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("invalid add business KPI interval status = %d, want 400 (body=%s)", rr.Code, rr.Body.String())
	}
	rr = serveCenter(c, http.MethodPost, "/center/business",
		`{"name":"b4","interval_sec":600,"kpi_interval_sec":60}`, nil)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("target-less add business status = %d, want 400 (body=%s)", rr.Code, rr.Body.String())
	}
}

func TestBusinessKPIBandAPI(t *testing.T) {
	c := newKPITestCenter(t)
	rr := serveCenter(c, http.MethodPost, "/center/business/biz/kpi_band", `{"low":0.8,"high":1.2,"k":2}`, nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("kpi_band status = %d, body=%s", rr.Code, rr.Body.String())
	}
	b := c.biz["biz"]
	if b.KPIBandLow != 0.8 || b.KPIBandHigh != 1.2 || b.KPIKMeansK != 2 {
		t.Fatalf("band/k = %v/%v/%d, want 0.8/1.2/2", b.KPIBandLow, b.KPIBandHigh, b.KPIKMeansK)
	}
	rr = serveCenter(c, http.MethodPost, "/center/business/biz/kpi_band", `{"low":0.8,"high":1.2,"k":1}`, nil)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("invalid k status = %d, want 400", rr.Code)
	}
	rr = serveCenter(c, http.MethodPost, "/center/business/biz/kpi_band", `{"low":1.2,"high":1.1}`, nil)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("invalid band status = %d, want 400", rr.Code)
	}
	rr = serveCenter(c, http.MethodPost, "/center/business/biz/kpi_band", `{"low":0.8,"high":1.2,"k":2,"persist_count":3}`, nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("persist count status = %d, body = %s", rr.Code, rr.Body.String())
	}
	if got := c.biz["biz"].NormalizedKPIAnomalyPersistCount(); got != 3 {
		t.Fatalf("persist count = %d, want 3", got)
	}
	rr = serveCenter(c, http.MethodPost, "/center/business/biz/kpi_band", `{"low":0.8,"high":1.2,"k":2,"persist_count":0}`, nil)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("invalid persist count status = %d, want 400", rr.Code)
	}
	rr = serveCenter(c, http.MethodPost, "/center/business/biz/kpi_band", `{"low":0.8,"high":1.2,"k":2,"persist_count":1001}`, nil)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("too large persist count status = %d, want 400", rr.Code)
	}
	if got := c.biz["biz"].NormalizedKPIAnomalyPersistCount(); got != 3 {
		t.Fatalf("persist count after rejected updates = %d, want 3", got)
	}
}

func TestBusinessKPINSigmaAPI(t *testing.T) {
	c := newKPITestCenter(t)
	body := `{"power_time":5,"power_space":6,"util_time":4.5,"util_space":4.5,"freq_time":3.5,"freq_space":3.5}`
	rr := serveCenter(c, http.MethodPost, "/center/business/biz/kpi_nsigma", body, nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("set nsigma status = %d, body = %s", rr.Code, rr.Body.String())
	}
	if c.biz["biz"].KPINSigma.PowerTime != 5 || c.biz["biz"].KPINSigma.FreqSpace != 3.5 {
		t.Errorf("nsigma = %+v", c.biz["biz"].KPINSigma)
	}
	rr = serveCenter(c, http.MethodPost, "/center/business/biz/kpi_nsigma", `{"power_time":21}`, nil)
	if rr.Code != http.StatusBadRequest {
		t.Errorf("invalid nsigma status = %d, want 400", rr.Code)
	}
}

func TestBusinessMetricsRangeAPI(t *testing.T) {
	c := newKPITestCenter(t)
	if err := c.kpi.InsertVLLMMetrics("biz", map[string]metricPoint{
		"0": {Ts: 100, TTFT: 0.3, TPOT: 0.012, Reqs: 10, Running: 1},
		"1": {Ts: 100, TTFT: 0.4, TPOT: 0.020, Reqs: 5, Waiting: 1},
	}); err != nil {
		t.Fatal(err)
	}
	if err := c.kpi.InsertVLLMMetrics("biz", map[string]metricPoint{
		"0": {Ts: 101, TTFT: 0.35, TPOT: 0.015, Reqs: 12, Running: 2},
	}); err != nil {
		t.Fatal(err)
	}

	rr := serveCenter(c, http.MethodGet, "/center/business/biz/metrics?from=100&to=101", "", nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rr.Code, rr.Body.String())
	}
	var resp struct {
		Business string                   `json:"business"`
		From     int64                    `json:"from"`
		To       int64                    `json:"to"`
		Source   string                   `json:"source"`
		Engines  map[string][]metricPoint `json:"engines"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if resp.Business != "biz" || resp.From != 100 || resp.To != 101 || resp.Source != "sqlite" {
		t.Errorf("response = %+v", resp)
	}
	if len(resp.Engines["0"]) != 2 {
		t.Fatalf("engines = %+v, want two points", resp.Engines)
	}
	if got := resp.Engines["0"][1]; got.Ts != 101 || got.TTFT != 0.35 {
		t.Errorf("engines[0][1] = %+v, want ts 101 ttft 0.35", got)
	}

	rr = serveCenter(c, http.MethodGet, "/center/business/biz/metrics?from=100&to=100", "", nil)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("equal range status = %d, want 400", rr.Code)
	}
	rr = serveCenter(c, http.MethodGet, "/center/business/biz/metrics?from=100", "", nil)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("one-sided range status = %d, want 400", rr.Code)
	}
	rr = serveCenter(c, http.MethodGet, "/center/business/biz/metrics?from=100&to=1000000", "", nil)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("oversized range status = %d, want 400", rr.Code)
	}
}

func TestBusinessMetricsNoRangeUsesMemory(t *testing.T) {
	c := newKPITestCenter(t)
	c.metrics.record("biz", "http://x/metrics", map[string]metricCum{
		"0": {ttftSum: 10, ttftCount: 10, tpotSum: 5, tpotCount: 100},
	}, 1000)
	c.metrics.record("biz", "http://x/metrics", map[string]metricCum{
		"0": {ttftSum: 13, ttftCount: 20, tpotSum: 6.2, tpotCount: 200},
	}, 1020)

	rr := serveCenter(c, http.MethodGet, "/center/business/biz/metrics", "", nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rr.Code, rr.Body.String())
	}
	var resp struct {
		Engines map[string][]metricPoint `json:"engines"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if len(resp.Engines["0"]) != 1 {
		t.Fatalf("memory engines = %+v, want one point", resp.Engines)
	}
}
