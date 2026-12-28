package daemon

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/protocol"
)

func writeKPIJSONL(t *testing.T, dir string, lines ...string) {
	t.Helper()
	path := filepath.Join(dir, "straggler_kpi_2026-12-24.jsonl")
	if err := os.WriteFile(path, []byte(strings.Join(lines, "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
}

func serveDaemon(d *Daemon, method, target, body string, headers map[string]string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, target, strings.NewReader(body))
	protocol.Set(req.Header)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rr := httptest.NewRecorder()
	d.httpServer().Handler.ServeHTTP(rr, req)
	return rr
}

func TestKPIAggregateEndpointUsesLocalLatestWindowAndRules(t *testing.T) {
	dir := t.TempDir()
	writeKPIJSONL(t, dir,
		`{"ts":989,"vals":{"0":{"power":9999,"rx_pfc_pkt":1}}}`,
		`{"ts":990,"vals":{"0":{"power":10,"temp":300,"rx_pfc_pkt":100,"roce_tx_err_pkt":7},"1":{"power":100,"aicore_util":50}}}`,
		`{"ts":995,"vals":{"0":{"power":20,"temp":300,"rx_pfc_pkt":120,"roce_tx_err_pkt":8},"1":{"power":100,"aicore_util":50}}}`,
		`{"ts":998,"vals":{"0":{"power":30,"temp":300,"rx_pfc_pkt":130},"1":{"power":100}}}`,
		`{"ts":1000,"vals":{"0":{"power":40,"temp":300,"rx_pfc_pkt":150,"roce_out_of_order":5},"1":{"power":100,"aicore_util":50,"roce_new_pkt_rty":9}}}`,
	)
	d := New(Config{KpiDir: dir}, nil)
	rr := serveDaemon(d, http.MethodPost, "/daemon/kpi/aggregate", `{"window_sec":10}`, nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("aggregate status = %d, body = %s", rr.Code, rr.Body.String())
	}
	var resp kpiAggregateResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode aggregate: %v", err)
	}
	if resp.WindowEnd != 1000 || resp.WindowStart != 990 || resp.SampleCount != 4 {
		t.Fatalf("window metadata = %+v, want [990,1000] with 4 samples", resp)
	}
	if got := resp.Vals["0"]["power"]; got != 25 {
		t.Fatalf("device 0 power = %v, want midmean 25 over [990,1000]", got)
	}
	foundOmittedCounter := false
	for _, name := range resp.MetricNames {
		if name == "roce_out_of_order" {
			foundOmittedCounter = true
		}
	}
	if !foundOmittedCounter {
		t.Fatalf("metric_names = %v, want omitted single-sample counter name retained", resp.MetricNames)
	}
	if got := resp.Vals["0"]["rx_pfc_pkt"]; got != 50 {
		t.Fatalf("device 0 rx_pfc_pkt = %v, want delta 50", got)
	}
	if got := resp.Vals["0"]["roce_tx_err_pkt"]; got != 1 {
		t.Fatalf("device 0 roce_tx_err_pkt = %v, want delta 1", got)
	}
	if _, ok := resp.Vals["0"]["roce_out_of_order"]; ok {
		t.Fatalf("single-sample counter roce_out_of_order should be omitted, got %v", resp.Vals["0"])
	}
	if _, ok := resp.Vals["1"]["roce_new_pkt_rty"]; ok {
		t.Fatalf("single-sample counter roce_new_pkt_rty should be omitted, got %v", resp.Vals["1"])
	}
	if got := resp.Vals["1"]["power"]; got != 100 {
		t.Fatalf("device 1 power = %v, want 100", got)
	}

	// A shorter window must be driven by local samples (latest=1000), not a
	// center-supplied absolute wall clock.
	rr = serveDaemon(d, http.MethodPost, "/daemon/kpi/aggregate", `{"window_sec":5}`, nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("short aggregate status = %d, body = %s", rr.Code, rr.Body.String())
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if resp.WindowStart != 995 || resp.WindowEnd != 1000 || resp.SampleCount != 3 {
		t.Fatalf("short window metadata = %+v, want [995,1000] with 3 samples", resp)
	}
	if got := resp.Vals["0"]["rx_pfc_pkt"]; got != 30 {
		t.Fatalf("short-window rx_pfc_pkt = %v, want 30", got)
	}
}

func TestKPIAggregatePythonGCMetrics(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "straggler_kpi_2026-12-24.jsonl")
	type row struct {
		ts          int64
		collections [3]float64
		uncollect   [3]float64
		durations   [3][]float64
		rss         float64
		pss         float64
		dirty       float64
	}
	rows := []row{
		{ts: 700, collections: [3]float64{0, 0, 0}, uncollect: [3]float64{0, 0, 0}, durations: [3][]float64{{}, {}, {}}, rss: 9999, pss: 1, dirty: 1},
		{ts: 1000, collections: [3]float64{0, 0, 0}, uncollect: [3]float64{0, 0, 0}, durations: [3][]float64{{}, {1.0}, {2.5, 3.5}}, rss: 9999, pss: 1, dirty: 1},
		{ts: 1060, collections: [3]float64{10, 1, 0}, uncollect: [3]float64{1, 0, 0}, durations: [3][]float64{{9.0}, {4.0}, {}}, rss: 9999, pss: 2, dirty: 2},
		{ts: 1120, collections: [3]float64{20, 2, 0}, uncollect: [3]float64{2, 0, 0}, durations: [3][]float64{{}, {}, {}}, rss: 9999, pss: 3, dirty: 3},
		{ts: 1180, collections: [3]float64{30, 3, 0}, uncollect: [3]float64{3, 0, 0}, durations: [3][]float64{{}, {}, {}}, rss: 9999, pss: 4, dirty: 4},
		{ts: 1240, collections: [3]float64{50, 5, 0}, uncollect: [3]float64{5, 1, 0}, durations: [3][]float64{{0.01}, {1.0}, {}}, rss: 100, pss: 100, dirty: 100},
		{ts: 1250, collections: [3]float64{54, 5, 0}, uncollect: [3]float64{6, 2, 1}, durations: [3][]float64{{0.5}, {}, {}}, rss: 100, pss: 100, dirty: 100},
		{ts: 1260, collections: [3]float64{58, 6, 0}, uncollect: [3]float64{6, 2, 1}, durations: [3][]float64{{}, {2.0}, {}}, rss: 100, pss: 100, dirty: 100},
		{ts: 1270, collections: [3]float64{62, 6, 0}, uncollect: [3]float64{7, 3, 2}, durations: [3][]float64{{}, {}, {}}, rss: 100, pss: 100, dirty: 100},
		{ts: 1280, collections: [3]float64{66, 7, 0}, uncollect: [3]float64{7, 3, 2}, durations: [3][]float64{{}, {}, {}}, rss: 100, pss: 100, dirty: 100},
		{ts: 1300, collections: [3]float64{70, 8, 0}, uncollect: [3]float64{8, 4, 2}, durations: [3][]float64{{0.2, 0.05}, {5.5, 0.5}, {}}, rss: 1000, pss: 2222, dirty: 3333},
	}
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range rows {
		line := map[string]any{
			"ts": r.ts,
			"vals": map[string]any{
				"0": map[string]float64{"power": 100},
				"1": map[string]float64{"power": 100},
			},
			"python_gc": map[string]any{
				"11804": map[string]any{
					"pid": 11804, "ts": float64(r.ts), "comm": "VLLM::Worker_DP0_TP1_EP1",
					"rss_bytes":           r.rss,
					"pss_bytes":           r.pss,
					"private_dirty_bytes": r.dirty,
					"gc_stats": []map[string]any{
						{"collections": r.collections[0], "collected": 0, "uncollectable": r.uncollect[0]},
						{"collections": r.collections[1], "collected": 0, "uncollectable": r.uncollect[1]},
						{"collections": r.collections[2], "collected": 0, "uncollectable": r.uncollect[2]},
					},
					"durations": [][]float64{r.durations[0], r.durations[1], r.durations[2]},
				},
			},
		}
		raw, err := json.Marshal(line)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write(append(raw, '\n')); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	d := New(Config{KpiDir: dir}, nil)
	rr := serveDaemon(d, http.MethodPost, "/daemon/kpi/aggregate", `{"window_sec":60}`, nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("aggregate status = %d, body = %s", rr.Code, rr.Body.String())
	}
	var resp kpiAggregateResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	gc := resp.Vals["11804"]
	if gc == nil {
		t.Fatalf("vals missing python_gc pid entry: %+v", resp.Vals)
	}
	if got := gc["python_gc_gen0_1m_collections"]; got != 20 {
		t.Fatalf("gen0 1m collections = %v, want delta 20", got)
	}
	if got := gc["python_gc_gen0_1m_max_dur"]; got != 0.5 {
		t.Fatalf("gen0 1m max_dur = %v, want 0.5", got)
	}
	if got := gc["python_gc_gen0_uncollected"]; got != 3 {
		t.Fatalf("gen0 uncollected delta = %v, want 3", got)
	}
	if got := gc["python_gc_gen1_10m_collections"]; got != 8 {
		t.Fatalf("gen1 10m collections = %v, want delta 8", got)
	}
	if got := gc["python_gc_gen1_10m_max_dur"]; got != 5.5 {
		t.Fatalf("gen1 10m max_dur = %v, want 5.5", got)
	}
	if got := gc["python_gc_gen1_uncollected"]; got != 3 {
		t.Fatalf("gen1 uncollected delta = %v, want 3", got)
	}
	if got := gc["python_gc_gen2_last_dur"]; got != 3.5 {
		t.Fatalf("gen2 last_dur = %v, want retained 3.5", got)
	}
	if got := gc["python_gc_gen2_uncollected"]; got != 2 {
		t.Fatalf("gen2 uncollected delta = %v, want 2", got)
	}
	if got := gc["rss"]; got != 100 {
		t.Fatalf("rss = %v, want midmean 100 over detection window", got)
	}
	if got := gc["pss"]; got != 2222 {
		t.Fatalf("pss = %v, want latest 2222", got)
	}
	if got := gc["private_dirty"]; got != 3333 {
		t.Fatalf("private_dirty = %v, want latest 3333", got)
	}
	if resp.SampleCount != 6 {
		t.Fatalf("sample_count = %d, want 6 samples in 60s detection window", resp.SampleCount)
	}
	if len(resp.Processes) != 1 || resp.Processes[0].PID != 11804 || resp.Processes[0].Comm != "VLLM::Worker_DP0_TP1_EP1" {
		t.Fatalf("processes metadata = %+v, want pid 11804 with comm", resp.Processes)
	}
	wantNames := map[string]bool{
		"python_gc_gen0_1m_collections": true, "python_gc_gen0_1m_max_dur": true,
		"python_gc_gen0_uncollected": true, "python_gc_gen1_10m_collections": true,
		"python_gc_gen1_10m_max_dur": true, "python_gc_gen1_uncollected": true,
		"python_gc_gen2_last_dur": true, "python_gc_gen2_uncollected": true,
		"rss": true, "pss": true, "private_dirty": true,
	}
	for _, name := range resp.MetricNames {
		delete(wantNames, name)
	}
	if len(wantNames) != 0 {
		t.Fatalf("metric_names missing python_gc metrics: %v", wantNames)
	}
}

func TestKPIAggregatePythonGCInsufficientFixedWindowOmitsCollectionsAndMaxDur(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "straggler_kpi_2026-12-24.jsonl")
	makeLine := func(ts int64, collections, uncollect float64, durations [3][]float64, rss, pss, dirty float64) string {
		line := map[string]any{
			"ts":   ts,
			"vals": map[string]any{"0": map[string]float64{"power": 100}},
			"python_gc": map[string]any{
				"2001": map[string]any{
					"pid": 2001, "ts": float64(ts), "comm": "worker",
					"rss_bytes": rss, "pss_bytes": pss, "private_dirty_bytes": dirty,
					"gc_stats": []map[string]any{
						{"collections": collections, "collected": 0, "uncollectable": uncollect},
						{"collections": collections, "collected": 0, "uncollectable": uncollect},
						{"collections": 0, "collected": 0, "uncollectable": 0},
					},
					"durations": [][]float64{durations[0], durations[1], durations[2]},
				},
			},
		}
		raw, err := json.Marshal(line)
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	}
	writeKPIJSONL(t, dir, makeLine(1000, 1, 1, [3][]float64{{0.1}, {1.0}, {}}, 100, 10, 20), makeLine(1030, 2, 2, [3][]float64{{0.2}, {2.0}, {}}, 200, 30, 40))
	d := New(Config{KpiDir: dir}, nil)
	rr := serveDaemon(d, http.MethodPost, "/daemon/kpi/aggregate", `{"window_sec":30}`, nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("aggregate status = %d, body = %s", rr.Code, rr.Body.String())
	}
	var resp kpiAggregateResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	gc := resp.Vals["2001"]
	if gc == nil {
		t.Fatalf("vals missing python_gc entry: %+v", resp.Vals)
	}
	for _, name := range []string{
		"python_gc_gen0_1m_collections", "python_gc_gen0_1m_max_dur",
		"python_gc_gen1_10m_collections", "python_gc_gen1_10m_max_dur",
	} {
		if _, ok := gc[name]; ok {
			t.Fatalf("%s should be omitted when fixed window history is insufficient: %+v", name, gc)
		}
	}
	if got := gc["python_gc_gen0_uncollected"]; got != 1 {
		t.Fatalf("gen0 uncollected = %v, want 1", got)
	}
	if got := gc["rss"]; got != 150 {
		t.Fatalf("rss = %v, want midmean 150", got)
	}
	if got := gc["pss"]; got != 30 || gc["private_dirty"] != 40 {
		t.Fatalf("pss/private_dirty = %v/%v, want 30/40", gc["pss"], gc["private_dirty"])
	}
	_ = path
}

func TestKPIAggregatePythonGCUncollectedOmittedWithSingleSample(t *testing.T) {
	dir := t.TempDir()
	writeKPIJSONL(t, dir,
		`{"ts":1000,"vals":{"0":{"power":100}},"python_gc":{"3001":{"pid":3001,"rss_bytes":10,"pss_bytes":20,"private_dirty_bytes":30,"gc_stats":[{"collections":1,"collected":0,"uncollectable":5},{"collections":0,"collected":0,"uncollectable":1},{"collections":0,"collected":0,"uncollectable":0}],"durations":[[],[],[]]}}}`,
	)
	d := New(Config{KpiDir: dir}, nil)
	rr := serveDaemon(d, http.MethodPost, "/daemon/kpi/aggregate", `{"window_sec":10}`, nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("aggregate status = %d, body = %s", rr.Code, rr.Body.String())
	}
	var resp kpiAggregateResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	gc := resp.Vals["3001"]
	for _, name := range []string{
		"python_gc_gen0_uncollected", "python_gc_gen1_uncollected", "python_gc_gen2_uncollected",
	} {
		if _, ok := gc[name]; ok {
			t.Fatalf("%s should be omitted with a single detection-window sample: %+v", name, gc)
		}
	}
}

func TestKPIAggregatePythonGCGen2LastDurPersistsAcrossLongGap(t *testing.T) {
	dir := t.TempDir()
	writeKPIJSONL(t, dir,
		`{"ts":1000,"vals":{"0":{"power":100}},"python_gc":{"4001":{"pid":4001,"rss_bytes":10,"pss_bytes":20,"private_dirty_bytes":30,"gc_stats":[{"collections":0,"collected":0,"uncollectable":0},{"collections":0,"collected":0,"uncollectable":0},{"collections":0,"collected":0,"uncollectable":0}],"durations":[[],[],[2.5,7.5]]}}}`,
		`{"ts":100000,"vals":{"0":{"power":100}},"python_gc":{"4001":{"pid":4001,"rss_bytes":10,"pss_bytes":20,"private_dirty_bytes":30,"gc_stats":[{"collections":0,"collected":0,"uncollectable":0},{"collections":0,"collected":0,"uncollectable":0},{"collections":0,"collected":0,"uncollectable":0}],"durations":[[],[],[]]}}}`,
	)
	d := New(Config{KpiDir: dir}, nil)
	rr := serveDaemon(d, http.MethodPost, "/daemon/kpi/aggregate", `{"window_sec":10}`, nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("aggregate status = %d, body = %s", rr.Code, rr.Body.String())
	}
	var resp kpiAggregateResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	gc := resp.Vals["4001"]
	if gc == nil {
		t.Fatalf("vals missing pid entry: %+v", resp.Vals)
	}
	if got := gc["python_gc_gen2_last_dur"]; got != 7.5 {
		t.Fatalf("gen2 last_dur across long gap = %v, want persistent 7.5", got)
	}
}

func TestKPIAggregatePythonGCGen1UsesTenMinuteCollectionsWindow(t *testing.T) {
	dir := t.TempDir()
	makeLine := func(ts int64, gen1Collections float64) string {
		line := map[string]any{
			"ts":   ts,
			"vals": map[string]any{"0": map[string]float64{"power": 100}},
			"python_gc": map[string]any{
				"6001": map[string]any{
					"pid": 6001, "rss_bytes": 10, "pss_bytes": 20, "private_dirty_bytes": 30,
					"gc_stats": []map[string]any{
						{"collections": 1, "collected": 0, "uncollectable": 0},
						{"collections": gen1Collections, "collected": 0, "uncollectable": 0},
						{"collections": 0, "collected": 0, "uncollectable": 0},
					},
					"durations": [][]float64{{}, {}, {}},
				},
			},
		}
		raw, err := json.Marshal(line)
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	}
	writeKPIJSONL(t, dir, makeLine(700, 5), makeLine(1000, 8), makeLine(1300, 12))
	d := New(Config{KpiDir: dir}, nil)
	rr := serveDaemon(d, http.MethodPost, "/daemon/kpi/aggregate", `{"window_sec":60}`, nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("aggregate status = %d, body = %s", rr.Code, rr.Body.String())
	}
	var resp kpiAggregateResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if got := resp.Vals["6001"]["python_gc_gen1_10m_collections"]; got != 7 {
		t.Fatalf("gen1 10m collections = %v, want delta 7 from ts=700 baseline (5 -> 12)", got)
	}
}

func TestKPIAggregatePythonGCMaxDurIsZeroWhenWindowCoveredButNoEvents(t *testing.T) {
	dir := t.TempDir()
	writeKPIJSONL(t, dir,
		`{"ts":1000,"vals":{"0":{"power":100}},"python_gc":{"5001":{"pid":5001,"rss_bytes":10,"pss_bytes":20,"private_dirty_bytes":30,"gc_stats":[{"collections":1,"collected":0,"uncollectable":0},{"collections":0,"collected":0,"uncollectable":0},{"collections":0,"collected":0,"uncollectable":0}],"durations":[[],[],[]]}}}`,
		`{"ts":1060,"vals":{"0":{"power":100}},"python_gc":{"5001":{"pid":5001,"rss_bytes":10,"pss_bytes":20,"private_dirty_bytes":30,"gc_stats":[{"collections":1,"collected":0,"uncollectable":0},{"collections":0,"collected":0,"uncollectable":0},{"collections":0,"collected":0,"uncollectable":0}],"durations":[[],[],[]]}}}`,
	)
	d := New(Config{KpiDir: dir}, nil)
	rr := serveDaemon(d, http.MethodPost, "/daemon/kpi/aggregate", `{"window_sec":60}`, nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("aggregate status = %d, body = %s", rr.Code, rr.Body.String())
	}
	var resp kpiAggregateResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	gc := resp.Vals["5001"]
	got, ok := gc["python_gc_gen0_1m_max_dur"]
	if !ok || got != 0 {
		t.Fatalf("gen0 max_dur = %v (present=%v), want present 0 when 1m window is covered but no GC events", got, ok)
	}
	if _, ok := gc["python_gc_gen1_10m_max_dur"]; ok {
		t.Fatalf("gen1 max_dur should still be omitted when 10m history is insufficient: %+v", gc)
	}
}

func TestDaemonMatchStoresKPIIntervalAndProtectsAggregate(t *testing.T) {
	dir := t.TempDir()
	writeKPIJSONL(t, dir,
		`{"ts":950,"vals":{"0":{"power":1}}}`,
		`{"ts":1000,"vals":{"0":{"power":3}}}`,
	)
	d := New(Config{KpiDir: dir}, nil)
	rr := serveDaemon(d, http.MethodPost, "/daemon/match",
		`{"center_addr":"http://127.0.0.1:1","key":"secret","business":"biz","daemon":"1.2.3.4:8080","kpi_interval_sec":60}`,
		nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("match status = %d, body = %s", rr.Code, rr.Body.String())
	}
	// Missing window_sec falls back to the interval delivered with match.
	rr = serveDaemon(d, http.MethodPost, "/daemon/kpi/aggregate", `{}`, map[string]string{"X-Match-Key": "secret"})
	if rr.Code != http.StatusOK {
		t.Fatalf("aggregate status = %d, body = %s", rr.Code, rr.Body.String())
	}
	var resp kpiAggregateResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if resp.WindowSec != 60 || resp.WindowStart != 940 || resp.WindowEnd != 1000 || resp.SampleCount != 2 {
		t.Fatalf("response = %+v, want stored 60s window [940,1000]", resp)
	}
	rr = serveDaemon(d, http.MethodPost, "/daemon/kpi/aggregate", `{"window_sec":10}`, map[string]string{"X-Match-Key": "wrong"})
	if rr.Code != http.StatusForbidden {
		t.Fatalf("wrong-key aggregate status = %d, want 403", rr.Code)
	}
}
