package center

import (
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeLatestCycle(t *testing.T, dataDir, ts, result, report, opMetric string) {
	t.Helper()
	dir := filepath.Join(dataDir, "biz", ts)
	if err := os.MkdirAll(filepath.Join(dir, "analysis_result"), 0o755); err != nil {
		t.Fatal(err)
	}
	files := map[string]string{
		"straggler_output.json":                result,
		"op_metric.json":                       opMetric,
		"analysis_result/detection_report.log": report,
		"cycle.json":                           `{"started_at":"` + ts + `","summary":{}}`,
	}
	for name, body := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func TestBusinessLatestEndpoints(t *testing.T) {
	c := newKPITestCenter(t)
	writeLatestCycle(t, c.cfg.DataDir, "20261209-100000", "old-result", "old-report", `{"old":true}`)
	writeLatestCycle(t, c.cfg.DataDir, "20261210-100000", "new-result", "new-report", `{"new":true}`)

	check := func(path, want string) {
		t.Helper()
		rr := serveCenter(c, http.MethodGet, path, "", nil)
		if rr.Code != http.StatusOK {
			t.Fatalf("GET %s = %d, body=%s", path, rr.Code, rr.Body.String())
		}
		if !strings.Contains(rr.Body.String(), want) {
			t.Fatalf("GET %s = %q, want %q", path, rr.Body.String(), want)
		}
	}

	// Existing no-ts form already resolves to the latest cycle.
	check("/center/business/biz/result", "new-result")

	// Daemon-style explicit latest aliases.
	check("/center/business/biz/results/latest", "new-result")
	check("/center/business/biz/report/latest", "new-report")
	check("/center/business/biz/op_metric/latest", `{"new":true}`)

	rr := serveCenter(c, http.MethodGet, "/center/business/biz/latest", "", nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("latest metadata = %d, body=%s", rr.Code, rr.Body.String())
	}
	var meta struct {
		Ts          string         `json:"ts"`
		Cycle       map[string]any `json:"cycle"`
		ResultURL   string         `json:"result_url"`
		ReportURL   string         `json:"report_url"`
		OpMetricURL string         `json:"op_metric_url"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &meta); err != nil {
		t.Fatalf("decode latest: %v body=%s", err, rr.Body.String())
	}
	if meta.Ts != "20261210-100000" || meta.Cycle == nil {
		t.Fatalf("latest ts/cycle = %q/%v", meta.Ts, meta.Cycle)
	}
	if meta.ResultURL != "/center/business/biz/results/latest" ||
		meta.ReportURL != "/center/business/biz/report/latest" ||
		meta.OpMetricURL != "/center/business/biz/op_metric/latest" {
		t.Fatalf("latest urls = %+v", meta)
	}
}
