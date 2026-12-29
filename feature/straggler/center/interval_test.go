package center

import (
	"net/http"
	"testing"
	"time"

	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/protocol"
)

func TestBusinessIntervalMinimum(t *testing.T) {
	c := newKPITestCenter(t)
	b := c.biz["biz"]
	b.Daemons[0].matchState = "healthy"
	b.Daemons[0].reportEtaMs = 156_000
	b.Daemons[0].reportEtaAt = time.Now()

	// eta 156s -> timeout 216s -> minimum interval 336s.
	rr := serveCenter(c, http.MethodPost, "/center/business/biz/interval", `{"interval_sec":300}`, nil)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("short interval status = %d, want 400 (body=%s)", rr.Code, rr.Body.String())
	}
	rr = serveCenter(c, http.MethodPost, "/center/business/biz/interval", `{"interval_sec":400}`, nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("valid interval status = %d, want 200 (body=%s)", rr.Code, rr.Body.String())
	}
	if b.IntervalSec != 400 {
		t.Fatalf("business interval = %d, want 400", b.IntervalSec)
	}
}

func TestBusinessStatusIntervalWarning(t *testing.T) {
	c := newKPITestCenter(t)
	b := c.biz["biz"]
	b.IntervalSec = 600
	d := b.Daemons[0]
	d.matchState = "healthy"
	d.reportEtaMs = 500_000
	d.reportEtaAt = time.Now()

	view := c.businessStatusOfLocked(b)
	// eta 500s -> timeout 560s -> minimum 680s; 600 is below.
	if view.ReportTimeoutSec != 560 {
		t.Fatalf("report_timeout_sec = %d, want 560", view.ReportTimeoutSec)
	}
	if view.MinIntervalSec != 680 {
		t.Fatalf("min_interval_sec = %d, want 680", view.MinIntervalSec)
	}
	if view.IntervalWarning == "" {
		t.Fatal("expected an interval warning for 600 < 680")
	}
}

func TestTargetBusinessReadyAndStatusUseNodeRegistry(t *testing.T) {
	c := New(Config{DataDir: t.TempDir(), Port: 1})
	t.Cleanup(func() {
		if c.kpi != nil {
			_ = c.kpi.Close()
		}
	})
	addr := "51.62.10.87:15424"
	node := &Daemon{
		IP: "51.62.10.87", Port: 15424, Key: "node-key",
		matchState: "healthy", healthy: true,
		reportEtaMs: 156_000, reportEtaAt: time.Now(),
		containerCaps: map[string]containerCapabilities{
			"straggler_test": {Container: "straggler_test", ContainerStatus: "running", Checked: true, Ready: true, DynologPort: 19001},
		},
	}
	b := &Business{
		Name: "biz", IntervalSec: 400,
		Targets:  []BusinessTarget{{NodeAddr: addr, Container: "straggler_test"}},
		progress: newProgressLog(),
	}
	c.mu.Lock()
	c.nodes[addr] = node
	c.biz["biz"] = b
	ready := c.businessReadyLocked(b)
	view := c.businessStatusOfLocked(b)
	c.mu.Unlock()

	if !ready {
		t.Fatal("target business should be ready when its node is healthy")
	}
	if len(view.Daemons) != 1 || view.Daemons[0].State != "healthy" {
		t.Fatalf("target business daemon status = %+v, want one healthy node", view.Daemons)
	}
	if len(view.Targets) != 1 || view.Targets[0].NodeAddr != addr {
		t.Fatalf("target business targets = %+v", view.Targets)
	}
	if view.ReportTimeoutSec != 216 || view.MinIntervalSec != 336 {
		t.Fatalf("target report timeout = %d / min interval = %d, want 216 / 336", view.ReportTimeoutSec, view.MinIntervalSec)
	}

	rr := serveCenter(c, http.MethodPost, "/center/business/biz/interval", `{"interval_sec":300}`, nil)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("short target interval status = %d, want 400 (body=%s)", rr.Code, rr.Body.String())
	}
	rr = serveCenter(c, http.MethodPost, "/center/business/biz/interval", `{"interval_sec":400}`, nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("valid target interval status = %d, want 200 (body=%s)", rr.Code, rr.Body.String())
	}

	c.mu.Lock()
	node.matchState = "unmatched"
	node.healthy = false
	ready = c.businessReadyLocked(b)
	c.mu.Unlock()
	if ready {
		t.Fatal("target business should freeze when its node is not healthy")
	}
}

func TestNodeProbeStoresContainerReadiness(t *testing.T) {
	c := New(Config{DataDir: t.TempDir(), Port: 1})
	t.Cleanup(func() {
		if c.kpi != nil {
			_ = c.kpi.Close()
		}
	})
	d := &Daemon{IP: "10.0.0.1", Port: 15424, Key: "k"}
	c.nodes[d.Addr()] = d
	p := daemonProbe{
		d: d, key: "k", healthOK: true, protocolOK: true,
		st: &matchStatusResp{
			ProtocolVersion: protocol.Version, Role: protocol.DaemonRole, Matched: true,
			Containers: []containerCapabilities{{Container: "worker-a", ContainerStatus: "running", Checked: true, Ready: true, DynologPort: 19001}},
		},
	}
	c.applyNodeProbeLocked(p)
	if d.matchState != "healthy" {
		t.Fatalf("node state = %q, want healthy", d.matchState)
	}
	cc, ok := d.containerCaps["worker-a"]
	if !ok || !cc.Ready || !cc.Checked || cc.DynologPort != 19001 {
		t.Fatalf("container caps = %+v", d.containerCaps)
	}
}

func TestTargetBusinessRequiresReadyContainer(t *testing.T) {
	c := New(Config{DataDir: t.TempDir(), Port: 1})
	t.Cleanup(func() {
		if c.kpi != nil {
			_ = c.kpi.Close()
		}
	})
	addr := "51.62.10.87:15424"
	node := &Daemon{
		IP: "51.62.10.87", Port: 15424, matchState: "healthy", healthy: true,
		containerCaps: map[string]containerCapabilities{
			"worker-a": {Container: "worker-a", ContainerStatus: "exited", Checked: true, Ready: false, Error: "dynolog failed"},
		},
	}
	b := &Business{
		Name: "biz", IntervalSec: 400,
		Targets:  []BusinessTarget{{NodeAddr: addr, Container: "worker-a"}},
		progress: newProgressLog(),
	}
	c.mu.Lock()
	c.nodes[addr] = node
	c.biz["biz"] = b
	ready := c.businessReadyLocked(b)
	c.mu.Unlock()
	if ready {
		t.Fatal("target business must freeze until its container environment and dynolog are ready")
	}

	c.mu.Lock()
	node.containerCaps["worker-a"] = containerCapabilities{Container: "worker-a", ContainerStatus: "running", Checked: true, Ready: true, DynologPort: 19001}
	ready = c.businessReadyLocked(b)
	c.mu.Unlock()
	if !ready {
		t.Fatal("target business should be ready once the container environment and dynolog are ready")
	}
}

func TestAddBusinessMinimumInterval(t *testing.T) {
	c := newKPITestCenter(t)
	c.mu.Lock()
	c.nodes["1.2.3.4:8080"] = &Daemon{IP: "1.2.3.4", Port: 8080}
	c.mu.Unlock()
	rr := serveCenter(c, http.MethodPost, "/center/business",
		`{"name":"b2","interval_sec":300,"kpi_interval_sec":60,"targets":[{"node_addr":"1.2.3.4:8080","container":"worker-a"}]}`, nil)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("short new-business interval status = %d, want 400 (body=%s)", rr.Code, rr.Body.String())
	}
	rr = serveCenter(c, http.MethodPost, "/center/business",
		`{"name":"b3","interval_sec":600,"kpi_interval_sec":60,"targets":[{"node_addr":"1.2.3.4:8080","container":"worker-a"}]}`, nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("valid new-business interval status = %d, want 200 (body=%s)", rr.Code, rr.Body.String())
	}
	rr = serveCenter(c, http.MethodPost, "/center/business",
		`{"name":"b4","interval_sec":600,"kpi_interval_sec":60}`, nil)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("target-less business status = %d, want 400 (body=%s)", rr.Code, rr.Body.String())
	}
}
