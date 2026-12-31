package center

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/perf"
	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/protocol"
)

func TestOfflinePerfSelectsNodesAndStoresHistory(t *testing.T) {
	var hitA, hitB int32
	newDaemon := func(name string, hits *int32) (*httptest.Server, *Daemon) {
		mux := http.NewServeMux()
		mux.HandleFunc("/daemon/perf_info", func(w http.ResponseWriter, r *http.Request) {
			protocol.Set(w.Header())
			_ = json.NewEncoder(w).Encode(perf.NodeInfo{Hostname: name, Devices: []int{0}, Device: 0})
		})
		mux.HandleFunc("/daemon/perf_test", func(w http.ResponseWriter, r *http.Request) {
			protocol.Set(w.Header())
			atomic.AddInt32(hits, 1)
			var cfg perf.NodeConfig
			_ = json.NewDecoder(r.Body).Decode(&cfg)
			tid := "matmul"
			if len(cfg.Tests) > 0 {
				tid = cfg.Tests[0]
			}
			_ = json.NewEncoder(w).Encode(perf.NodeResult{
				Node:  name,
				Tests: []perf.TestResult{{ID: tid, Status: "ok", Value: 100, Unit: "TFLOPS"}},
			})
		})
		ts := httptest.NewServer(mux)
		u, _ := url.Parse(ts.URL)
		port, _ := strconv.Atoi(u.Port())
		return ts, &Daemon{IP: u.Hostname(), Port: port, matchState: "healthy", healthy: true}
	}
	tsA, dA := newDaemon("node-a", &hitA)
	tsB, dB := newDaemon("node-b", &hitB)
	defer tsA.Close()
	defer tsB.Close()

	c := New(Config{DataDir: t.TempDir(), Port: 1})
	t.Cleanup(func() {
		if c.kpi != nil {
			_ = c.kpi.Close()
		}
		perfRunMu.Lock()
		delete(perfRuns, offlinePerfName)
		perfRunMu.Unlock()
	})
	c.nodes = map[string]*Daemon{dA.Addr(): dA, dB.Addr(): dB}

	body, _ := json.Marshal(map[string]any{"tests": []string{"matmul"}, "nodes": []string{dA.Addr()}})
	rr := serveCenter(c, http.MethodPost, "/center/offline/perf/run", string(body), nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("offline run status = %d body = %s", rr.Code, rr.Body.String())
	}
	if atomic.LoadInt32(&hitA) != 1 || atomic.LoadInt32(&hitB) != 0 {
		t.Fatalf("node hits A=%d B=%d, want only selected A", hitA, hitB)
	}
	hist := serveCenter(c, http.MethodGet, "/center/offline/perf/history", "", nil)
	if hist.Code != http.StatusOK {
		t.Fatalf("history status = %d", hist.Code)
	}
	var h struct {
		IDs []string `json:"ids"`
	}
	if err := json.Unmarshal(hist.Body.Bytes(), &h); err != nil || len(h.IDs) != 1 {
		t.Fatalf("history = %s err=%v", hist.Body.String(), err)
	}
	det := serveCenter(c, http.MethodGet, "/center/offline/perf/detect?id="+url.QueryEscape(h.IDs[0]), "", nil)
	if det.Code != http.StatusOK {
		t.Fatalf("detect status = %d body = %s", det.Code, det.Body.String())
	}
}
