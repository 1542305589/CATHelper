package center

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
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
		Business: "biz", Node: "node-a(1.2.3.4:8080)", Ts: 100, Devices: 8, Anomalies: 1, Flagged: 1,
	}); err != nil {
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
	if len(resp.Runs) != 1 || resp.Runs[0].Devices != 8 {
		t.Fatalf("runs = %+v", resp.Runs)
	}
}

func TestKPIConsoleEndpointReturnsL2DetailAnomalies(t *testing.T) {
	c := newKPITestCenter(t)
	if err := c.kpi.InsertDetectRun(kpiDetectRun{
		Business: "biz", Node: "node-a", Ts: 100, Devices: 1, Anomalies: 0,
	}); err != nil {
		t.Fatal(err)
	}
	if err := c.kpi.InsertDebugDetails("biz", "node-a", 100, []kpiDebugRow{
		{Ts: 90, Node: "node-a", Device: 0, Metric: "power", Kind: "space", Value: 100, Status: "ok"},
		{Ts: 91, Node: "node-a", Device: 0, Metric: "power", Kind: "space", Value: 1000, Center: 100, Ratio: 10, Status: "anomaly"},
	}); err != nil {
		t.Fatal(err)
	}
	rr := serveCenter(c, http.MethodGet, "/center/business/biz/console/kpi?ts=100", "", nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("console kpi status = %d, body = %s", rr.Code, rr.Body.String())
	}
	var resp struct {
		Anomalies   []kpiAnomaly  `json:"anomalies"`
		L2Anomalies []kpiDebugRow `json:"l2_anomalies"`
		Debug       []kpiDebugRow `json:"debug"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if len(resp.Anomalies) != 0 {
		t.Fatalf("final L1 anomalies = %d, want 0", len(resp.Anomalies))
	}
	if len(resp.L2Anomalies) != 1 || resp.L2Anomalies[0].Ts != 91 || resp.L2Anomalies[0].Status != "anomaly" {
		t.Fatalf("L2 anomalies = %+v, want one anomaly at L2 ts=91", resp.L2Anomalies)
	}
	if len(resp.Debug) != 0 {
		t.Fatalf("debug rows without debug=1 = %d, want 0", len(resp.Debug))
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
	if len(dbgResp.Debug) != 2 {
		t.Fatalf("debug rows = %d, want 2", len(dbgResp.Debug))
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
	if c.biz["biz"].KPIDetectIntervalSec != 5 || c.biz["biz"].KPIReportIntervalSec != 5 {
		t.Errorf("business kpi intervals = %d/%d, want 5/5 (legacy single interval)", c.biz["biz"].KPIDetectIntervalSec, c.biz["biz"].KPIReportIntervalSec)
	}
	rr = serveCenter(c, http.MethodPost, "/center/business/biz/kpi_interval", `{"interval_sec":10,"report_interval_sec":30}`, nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("set two-level kpi intervals status = %d, body = %s", rr.Code, rr.Body.String())
	}
	if c.biz["biz"].KPIDetectIntervalSec != 10 || c.biz["biz"].KPIReportIntervalSec != 30 {
		t.Errorf("business kpi intervals = %d/%d, want 10/30", c.biz["biz"].KPIDetectIntervalSec, c.biz["biz"].KPIReportIntervalSec)
	}
	rr = serveCenter(c, http.MethodPost, "/center/business/biz/kpi_interval", `{"interval_sec":10,"report_interval_sec":25}`, nil)
	if rr.Code != http.StatusBadRequest {
		t.Errorf("non-divisible intervals status = %d, want 400", rr.Code)
	}
	if c.biz["biz"].KPIDetectIntervalSec != 10 || c.biz["biz"].KPIReportIntervalSec != 30 {
		t.Errorf("rejected update changed intervals to %d/%d", c.biz["biz"].KPIDetectIntervalSec, c.biz["biz"].KPIReportIntervalSec)
	}
	rr = serveCenter(c, http.MethodPost, "/center/business/biz/kpi_interval", `{"interval_sec":1}`, nil)
	if rr.Code != http.StatusBadRequest {
		t.Errorf("invalid interval status = %d, want 400", rr.Code)
	}
}

func TestAddBusinessTwoLevelKPIIntervalsAPI(t *testing.T) {
	c := newKPITestCenter(t)
	rr := serveCenter(c, http.MethodPost, "/center/business",
		`{"name":"b2","interval_sec":600,"kpi_interval_sec":60,"kpi_report_interval_sec":300}`, nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("add business status = %d, body = %s", rr.Code, rr.Body.String())
	}
	b := c.biz["b2"]
	if b == nil || b.KPIDetectIntervalSec != 60 || b.KPIReportIntervalSec != 300 {
		t.Fatalf("added business intervals = %+v, want detect=60 report=300", b)
	}
	rr = serveCenter(c, http.MethodPost, "/center/business",
		`{"name":"b3","interval_sec":600,"kpi_interval_sec":60,"kpi_report_interval_sec":90}`, nil)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("non-divisible add business status = %d, want 400 (body=%s)", rr.Code, rr.Body.String())
	}
	rr = serveCenter(c, http.MethodPost, "/center/business",
		`{"name":"b4","interval_sec":600,"kpi_interval_sec":60}`, nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("legacy add business status = %d, body = %s", rr.Code, rr.Body.String())
	}
	if b := c.biz["b4"]; b == nil || b.KPIDetectIntervalSec != 60 || b.KPIReportIntervalSec != 60 {
		t.Fatalf("legacy added business intervals = %+v, want detect=60 report=60", b)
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
