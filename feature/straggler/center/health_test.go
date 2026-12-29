package center

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/healthcheck"
)

func TestBusinessHealthDedupesNodeTargets(t *testing.T) {
	c := New(Config{DataDir: t.TempDir(), Port: 1})
	t.Cleanup(func() {
		if c.kpi != nil {
			_ = c.kpi.Close()
		}
	})
	addr := "10.0.0.1:15424"
	node := &Daemon{
		IP: "10.0.0.1", Port: 15424, matchState: "healthy", healthy: true,
		healthResult: healthcheck.Result{
			Available: true, Source: "snapshot", Score: 92, Grade: "Excellent", ServerType: "accelerated",
			Timestamp: time.Now(),
			Components: map[string]healthcheck.ComponentScore{
				"cpu": {Score: 24, Max: 25, Deductions: []healthcheck.Deduction{{Rule: "usage>80%", Penalty: 2.5}}},
			},
		},
		healthFetchedAt: time.Now(),
	}
	c.nodes[addr] = node
	c.biz["biz"] = &Business{Name: "biz", Targets: []BusinessTarget{
		{NodeAddr: addr, Container: "worker-a"},
		{NodeAddr: addr, Container: "worker-b"},
	}}

	rr := serveCenter(c, http.MethodGet, "/center/business/biz/health", "", nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("health status = %d, body = %s", rr.Code, rr.Body.String())
	}
	var resp struct {
		Nodes []nodeHealthView `json:"nodes"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if len(resp.Nodes) != 1 {
		t.Fatalf("nodes = %+v, want one deduped node", resp.Nodes)
	}
	n := resp.Nodes[0]
	if n.NodeAddr != addr || len(n.Containers) != 2 || n.Health.Score != 92 || n.Health.Grade != "Excellent" {
		t.Fatalf("node health = %+v", n)
	}
}
