package daemon

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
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
