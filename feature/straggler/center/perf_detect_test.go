package center

import (
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/perf"
)

func TestPerfDetectEndpoint(t *testing.T) {
	c := New(Config{DataDir: t.TempDir(), Port: 1})
	t.Cleanup(func() {
		if c.kpi != nil {
			_ = c.kpi.Close()
		}
	})
	c.biz["biz"] = &Business{Name: "biz"}

	round := perf.Round{
		ID: "r1", Business: "biz",
		Nodes: []perf.NodeResult{{
			Node: "10.0.0.1:15424",
			Tests: []perf.TestResult{
				{ID: "matmul", Status: "ok", Device: 0, Value: 100, Unit: "TFLOPS"},
				{ID: "matmul", Status: "ok", Device: 1, Value: 100, Unit: "TFLOPS"},
				{ID: "matmul", Status: "ok", Device: 2, Value: 100, Unit: "TFLOPS"},
				{ID: "matmul", Status: "ok", Device: 3, Value: 100, Unit: "TFLOPS"},
				{ID: "matmul", Status: "ok", Device: 4, Value: 60, Unit: "TFLOPS"},
			},
		}},
	}
	dir := filepath.Join(c.perfDataDir("biz"), "r1")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(round)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "result.json"), raw, 0o644); err != nil {
		t.Fatal(err)
	}

	rr := serveCenter(c, http.MethodGet, "/center/business/biz/perf/detect?id=r1", "", nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("detect status = %d body = %s", rr.Code, rr.Body.String())
	}
	var res perf.DetectResult
	if err := json.Unmarshal(rr.Body.Bytes(), &res); err != nil {
		t.Fatal(err)
	}
	if res.Direction != "low" || res.TotalMetrics != 1 || res.CombinedAnomalies != 1 || len(res.Metrics) != 1 {
		t.Fatalf("detect result = %+v", res)
	}
	if res.Metrics[0].ID != "matmul" || res.Metrics[0].CombinedAnomalies != 1 {
		t.Fatalf("detect metric = %+v", res.Metrics[0])
	}
}
