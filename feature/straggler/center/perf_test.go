package center

import (
	"context"
	"net/http"
	"testing"
)

func TestPerfStopCancelsRunningRun(t *testing.T) {
	c := New(Config{DataDir: t.TempDir(), Port: 1})
	t.Cleanup(func() {
		if c.kpi != nil {
			_ = c.kpi.Close()
		}
		perfRunMu.Lock()
		delete(perfRuns, "biz")
		perfRunMu.Unlock()
	})
	c.biz["biz"] = &Business{Name: "biz"}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	perfRunMu.Lock()
	perfRuns["biz"] = &perfRunState{Running: true, RunID: "r1", cancel: cancel}
	perfRunMu.Unlock()

	rr := serveCenter(c, http.MethodPost, "/center/business/biz/perf/stop", `{}`, nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("stop status = %d, body = %s", rr.Code, rr.Body.String())
	}
	if ctx.Err() != context.Canceled {
		t.Fatalf("stop did not cancel run context: %v", ctx.Err())
	}
	perfRunMu.Lock()
	stopped := perfRuns["biz"].Stopped
	perfRunMu.Unlock()
	if !stopped {
		t.Fatal("run state not marked stopped")
	}
}

func TestPerfHealthyDaemonsResolvesBusinessTargets(t *testing.T) {
	node := &Daemon{IP: "10.0.0.1", Port: 15424, matchState: "healthy", healthy: true}
	offline := &Daemon{IP: "10.0.0.2", Port: 15424, matchState: "unmatched"}
	c := &Center{
		biz: map[string]*Business{
			"biz": {Name: "biz", Targets: []BusinessTarget{
				{NodeAddr: node.Addr(), Container: "worker-a"},
				{NodeAddr: node.Addr(), Container: "worker-b"},
				{NodeAddr: offline.Addr(), Container: "worker-c"},
			}},
		},
		nodes: map[string]*Daemon{
			node.Addr():    node,
			offline.Addr(): offline,
		},
	}
	got := c.perfHealthyDaemonsLocked(c.biz["biz"])
	if len(got) != 1 || got[0] != node {
		t.Fatalf("perf healthy daemons = %+v, want only healthy target node %s", got, node.Addr())
	}
}
