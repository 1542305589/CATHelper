package center

import (
	"net/http"
	"strconv"
	"testing"
	"time"
)

func TestNodeRegistryAddMatchPersistAndBusinessTargets(t *testing.T) {
	dir := t.TempDir()
	c := New(Config{DataDir: dir, Port: 1})
	t.Cleanup(func() { _ = c.kpi.Close() })
	f := newFakeControlDaemon(t)
	host, port := f.addr(t)
	addr := nodeAddr(host, port)

	body := `{"ip":"` + host + `","port":` + strconv.Itoa(port) + `}`
	rr := serveCenter(c, http.MethodPost, "/center/nodes", body, nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("add node status = %d, body = %s", rr.Code, rr.Body.String())
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		c.mu.Lock()
		d := c.nodes[addr]
		state := ""
		if d != nil {
			state = d.matchState
		}
		c.mu.Unlock()
		if state == "healthy" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	c.mu.Lock()
	d := c.nodes[addr]
	if d == nil || d.matchState != "healthy" || d.Key == "" {
		c.mu.Unlock()
		t.Fatalf("node %s not matched healthy: %+v", addr, d)
	}
	key := d.Key
	c.mu.Unlock()
	_, _, matchBody := f.snapshot()
	if matchBody["business"] != nodeMatchBusiness {
		t.Fatalf("node match business = %v, want %s", matchBody["business"], nodeMatchBusiness)
	}

	rr = serveCenter(c, http.MethodPost, "/center/nodes", body, nil)
	if rr.Code != http.StatusConflict {
		t.Fatalf("duplicate node status = %d, want 409", rr.Code)
	}
	rr = serveCenter(c, http.MethodGet, "/center/nodes", "", nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("list nodes status = %d, body = %s", rr.Code, rr.Body.String())
	}

	bizBody := `{"name":"biz","interval_sec":600,"kpi_interval_sec":60,"targets":[{"node_addr":"` + addr + `","container":"worker-a","kpi_dir":"/data/kpi"}]}`
	rr = serveCenter(c, http.MethodPost, "/center/business", bizBody, nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("add target business status = %d, body = %s", rr.Code, rr.Body.String())
	}
	if got := c.biz["biz"]; got == nil || len(got.Targets) != 1 || got.Targets[0].Container != "worker-a" || got.Targets[0].KPIDir != "/data/kpi" {
		t.Fatalf("business targets = %+v", got)
	}

	rr = serveCenter(c, http.MethodPost, "/center/business", `{"name":"bad","interval_sec":600,"targets":[{"node_addr":"9.9.9.9:1","container":"c"}]}`, nil)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("unknown node target status = %d, want 400", rr.Code)
	}
	rr = serveCenter(c, http.MethodPost, "/center/business", `{"name":"mixed","interval_sec":600,"daemons":[{"ip":"1.2.3.4","port":8080}],"targets":[{"node_addr":"`+addr+`","container":"c"}]}`, nil)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("mixed daemon/target business status = %d, want 400", rr.Code)
	}
	rr = serveCenter(c, http.MethodDelete, "/center/nodes?ip="+host+"&port="+strconv.Itoa(port), "", nil)
	if rr.Code != http.StatusConflict {
		t.Fatalf("delete referenced node status = %d, want 409", rr.Code)
	}

	// Persistence: node registry survives restart.
	c2 := New(Config{DataDir: dir, Port: 1})
	t.Cleanup(func() { _ = c2.kpi.Close() })
	c2.mu.Lock()
	d2 := c2.nodes[addr]
	c2.mu.Unlock()
	if d2 == nil || d2.Key != key {
		t.Fatalf("persisted node = %+v, want key %q", d2, key)
	}
}
