package center

import (
	"net/http"
	"net/url"
	"testing"
)

func TestBusinessTargetAddAndRemove(t *testing.T) {
	c := New(Config{DataDir: t.TempDir(), Port: 1})
	t.Cleanup(func() {
		if c.kpi != nil {
			_ = c.kpi.Close()
		}
	})
	addr := "51.62.10.87:15424"
	c.mu.Lock()
	c.nodes[addr] = &Daemon{IP: "51.62.10.87", Port: 15424, matchState: "unmatched"}
	c.mu.Unlock()

	rr := serveCenter(c, http.MethodPost, "/center/business", `{"name":"biz","interval_sec":600,"kpi_interval_sec":60,"targets":[{"node_addr":"`+addr+`","container":"worker-a"}]}`, nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("add business status = %d, body = %s", rr.Code, rr.Body.String())
	}

	rr = serveCenter(c, http.MethodPost, "/center/business/biz/target", `{"node_addr":"`+addr+`","container":"worker-b"}`, nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("add target status = %d, body = %s", rr.Code, rr.Body.String())
	}
	c.mu.Lock()
	if len(c.biz["biz"].Targets) != 2 {
		c.mu.Unlock()
		t.Fatalf("targets after add = %+v, want 2", c.biz["biz"].Targets)
	}
	c.mu.Unlock()

	rr = serveCenter(c, http.MethodPost, "/center/business/biz/target", `{"node_addr":"`+addr+`","container":"worker-b"}`, nil)
	if rr.Code != http.StatusConflict {
		t.Fatalf("duplicate target status = %d, want 409", rr.Code)
	}
	rr = serveCenter(c, http.MethodPost, "/center/business/biz/target", `{"node_addr":"10.9.9.9:1","container":"worker-c"}`, nil)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("unknown node target status = %d, want 400", rr.Code)
	}

	rr = serveCenter(c, http.MethodDelete, "/center/business/biz/target?node_addr="+url.QueryEscape(addr)+"&container=worker-a", "", nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("remove target status = %d, body = %s", rr.Code, rr.Body.String())
	}
	c.mu.Lock()
	targets := append([]BusinessTarget(nil), c.biz["biz"].Targets...)
	c.mu.Unlock()
	if len(targets) != 1 || targets[0].Container != "worker-b" {
		t.Fatalf("targets after remove = %+v, want only worker-b", targets)
	}
	rr = serveCenter(c, http.MethodDelete, "/center/business/biz/target?node_addr="+url.QueryEscape(addr)+"&container=worker-a", "", nil)
	if rr.Code != http.StatusNotFound {
		t.Fatalf("remove missing target status = %d, want 404", rr.Code)
	}
}
