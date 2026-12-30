package center

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/perf"
	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/protocol"
)

func TestPerfRunProgressTransitions(t *testing.T) {
	p := newPerfRunProgress([]string{"matmul", "sin", "h2d"}, []string{"n1", "n2"})
	if p.Total != 3 || p.Completed != 0 || len(p.Tests) != 3 {
		t.Fatalf("initial progress = %+v", p)
	}
	p.startTest("matmul")
	if p.Current != "matmul" || p.findTest("matmul").Status != "running" {
		t.Fatalf("startTest progress = %+v", p)
	}
	p.finishNode("matmul", "n1", []perf.TestResult{{ID: "matmul", Status: "ok", Value: 1}})
	p.finishNode("matmul", "n2", []perf.TestResult{{ID: "matmul", Status: "ok", Value: 1}})
	p.finishTest("matmul")
	tm := p.findTest("matmul")
	if tm.Status != "done" || p.Completed != 1 || p.Current != "" {
		t.Fatalf("after matmul = %+v test=%+v", p, tm)
	}
	if tm.Nodes[0].Status != "done" || tm.Nodes[1].Status != "done" {
		t.Fatalf("matmul nodes = %+v", tm.Nodes)
	}

	p.startTest("sin")
	p.markNode("sin", "n1", "skipped", "health: skip")
	p.markNode("sin", "n2", "skipped", "health: skip")
	p.finishTest("sin")
	ts := p.findTest("sin")
	if ts.Status != "skipped" || p.Completed != 2 {
		t.Fatalf("after sin = %+v test=%+v", p, ts)
	}

	p.startTest("h2d")
	p.finishNode("h2d", "n1", []perf.TestResult{{ID: "h2d", Status: "ok", Value: 1}})
	p.finishNode("h2d", "n2", []perf.TestResult{{ID: "h2d", Status: "error", Error: "boom"}})
	p.finishTest("h2d")
	th := p.findTest("h2d")
	if th.Status != "done" || p.Completed != 3 {
		t.Fatalf("after h2d = %+v test=%+v", p, th)
	}
	if th.Nodes[1].Status != "error" || th.Nodes[1].Error != "boom" {
		t.Fatalf("h2d nodes = %+v", th.Nodes)
	}
}

func TestPerfHCCSOnA2IsSkipped(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		protocol.Set(w.Header())
		if r.URL.Path == "/daemon/perf_info" {
			_ = json.NewEncoder(w).Encode(perf.NodeInfo{
				Hostname: "a2-node", Devices: []int{0}, Device: 0, ChipsPerCard: 1,
			})
			return
		}
		http.Error(w, "unexpected request", http.StatusInternalServerError)
	}))
	defer ts.Close()
	u, _ := url.Parse(ts.URL)
	port, _ := strconv.Atoi(u.Port())
	d := &Daemon{IP: u.Hostname(), Port: port, matchState: "healthy", healthy: true}

	bizName := "perf-hccs-a2-" + t.Name()
	c := New(Config{DataDir: t.TempDir(), Port: 1})
	t.Cleanup(func() {
		if c.kpi != nil {
			_ = c.kpi.Close()
		}
		perfRunMu.Lock()
		delete(perfRuns, bizName)
		perfRunMu.Unlock()
	})
	c.biz[bizName] = &Business{Name: bizName, Daemons: []*Daemon{d}}

	rr := serveCenter(c, http.MethodPost, "/center/business/"+bizName+"/perf/run", `{"tests":["hccs_cross"]}`, nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("run status = %d body = %s", rr.Code, rr.Body.String())
	}
	var round perf.Round
	if err := json.Unmarshal(rr.Body.Bytes(), &round); err != nil {
		t.Fatal(err)
	}
	if len(round.Nodes) != 1 || len(round.Nodes[0].Tests) != 1 {
		t.Fatalf("round nodes/tests = %+v", round.Nodes)
	}
	if st := round.Nodes[0].Tests[0].Status; st != "skipped" {
		t.Fatalf("A2 HCCS status = %q, want skipped", st)
	}
	perfRunMu.Lock()
	progress := clonePerfRunState(perfRuns[bizName]).Progress
	perfRunMu.Unlock()
	if progress == nil || len(progress.Tests) != 1 || progress.Tests[0].Status != "skipped" {
		t.Fatalf("progress = %+v", progress)
	}
}

func TestPerfRunSchedulesTestsSequentiallyAcrossNodes(t *testing.T) {
	type eventLog struct {
		mu     sync.Mutex
		events []string
		badReq []string
	}
	elog := &eventLog{}
	appendEvent := func(s string) {
		elog.mu.Lock()
		elog.events = append(elog.events, s)
		elog.mu.Unlock()
	}

	newFakeDaemon := func(name string, delay map[string]time.Duration) (*httptest.Server, *Daemon) {
		handler := http.NewServeMux()
		handler.HandleFunc("/daemon/perf_info", func(w http.ResponseWriter, r *http.Request) {
			protocol.Set(w.Header())
			_ = json.NewEncoder(w).Encode(perf.NodeInfo{
				Hostname: name,
				Devices:  []int{0},
				Device:   0,
			})
		})
		handler.HandleFunc("/daemon/perf_test", func(w http.ResponseWriter, r *http.Request) {
			protocol.Set(w.Header())
			var cfg perf.NodeConfig
			if err := json.NewDecoder(r.Body).Decode(&cfg); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if len(cfg.Tests) != 1 {
				elog.mu.Lock()
				elog.badReq = append(elog.badReq, name+":"+strings.Join(cfg.Tests, ","))
				elog.mu.Unlock()
			}
			tid := ""
			if len(cfg.Tests) > 0 {
				tid = cfg.Tests[0]
			}
			appendEvent("start:" + name + ":" + tid)
			d := delay[tid]
			if d <= 0 {
				d = 10 * time.Millisecond
			}
			time.Sleep(d)
			appendEvent("end:" + name + ":" + tid)
			_ = json.NewEncoder(w).Encode(perf.NodeResult{
				Node: name,
				Tests: []perf.TestResult{{
					ID: tid, Status: "ok", Value: 1, Unit: "x",
				}},
			})
		})
		ts := httptest.NewServer(handler)
		u, _ := url.Parse(ts.URL)
		port, _ := strconv.Atoi(u.Port())
		return ts, &Daemon{IP: u.Hostname(), Port: port, matchState: "healthy", healthy: true}
	}

	tsA, dA := newFakeDaemon("node-a", map[string]time.Duration{"sin": 60 * time.Millisecond})
	tsB, dB := newFakeDaemon("node-b", map[string]time.Duration{"matmul": 90 * time.Millisecond})
	defer tsA.Close()
	defer tsB.Close()

	bizName := "perf-progress-test-" + t.Name()
	c := New(Config{DataDir: t.TempDir(), Port: 1})
	t.Cleanup(func() {
		if c.kpi != nil {
			_ = c.kpi.Close()
		}
		perfRunMu.Lock()
		delete(perfRuns, bizName)
		perfRunMu.Unlock()
	})
	c.biz[bizName] = &Business{Name: bizName, Daemons: []*Daemon{dA, dB}}

	rr := serveCenter(c, http.MethodPost, "/center/business/"+bizName+"/perf/run", `{"tests":["matmul","sin"]}`, nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("run status = %d body = %s", rr.Code, rr.Body.String())
	}

	elog.mu.Lock()
	events := append([]string(nil), elog.events...)
	bad := append([]string(nil), elog.badReq...)
	elog.mu.Unlock()
	if len(bad) > 0 {
		t.Fatalf("daemon received multi-test batches instead of one test: %v", bad)
	}
	idx := func(ev string) int {
		for i, e := range events {
			if e == ev {
				return i
			}
		}
		return -1
	}
	endA := idx("end:node-a:matmul")
	endB := idx("end:node-b:matmul")
	startSinA := idx("start:node-a:sin")
	startSinB := idx("start:node-b:sin")
	if endA < 0 || endB < 0 || startSinA < 0 || startSinB < 0 {
		t.Fatalf("missing events: %v", events)
	}
	if startSinA < endA || startSinA < endB || startSinB < endA || startSinB < endB {
		t.Fatalf("sin started before all nodes finished matmul: %v", events)
	}

	perfRunMu.Lock()
	st := clonePerfRunState(perfRuns[bizName])
	perfRunMu.Unlock()
	if st.Progress == nil || st.Progress.Total != 2 || st.Progress.Completed != 2 {
		t.Fatalf("final progress = %+v", st.Progress)
	}
	for _, p := range st.Progress.Tests {
		if p.Status != "done" {
			t.Fatalf("final test progress = %+v", p)
		}
		for _, n := range p.Nodes {
			if n.Status != "done" {
				t.Fatalf("final node progress = %+v", p)
			}
		}
	}
}
