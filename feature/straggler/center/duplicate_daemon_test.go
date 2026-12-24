package center

import (
	"net/http"
	"testing"
)

func TestDuplicateDaemonAcrossBusinessesRejected(t *testing.T) {
	c := New(Config{DataDir: t.TempDir(), Port: 1})
	defer func() { _ = c.kpi.Close() }()
	c.biz["biz1"] = &Business{
		Name: "biz1",
		Daemons: []*Daemon{{
			IP: "1.2.3.4", Port: 8080,
		}},
	}
	c.biz["biz2"] = &Business{Name: "biz2"}

	rr := serveCenter(c, http.MethodPost, "/center/business", `{"name":"biz3","interval_sec":600,"daemons":[{"ip":"1.2.3.4","port":8080}]}`, nil)
	if rr.Code != http.StatusConflict {
		t.Fatalf("add business with daemon owned by biz1 status = %d, want 409, body=%s", rr.Code, rr.Body.String())
	}
	if c.biz["biz3"] != nil {
		t.Fatalf("biz3 should not be created when daemon conflicts")
	}

	rr = serveCenter(c, http.MethodPost, "/center/business/biz2/daemon", `{"ip":"1.2.3.4","port":8080}`, nil)
	if rr.Code != http.StatusConflict {
		t.Fatalf("add daemon owned by biz1 status = %d, want 409, body=%s", rr.Code, rr.Body.String())
	}
	if len(c.biz["biz2"].Daemons) != 0 {
		t.Fatalf("biz2 daemons = %+v, want none", c.biz["biz2"].Daemons)
	}

	// Duplicate entries within the same add-business request are also rejected.
	rr = serveCenter(c, http.MethodPost, "/center/business", `{"name":"biz4","interval_sec":600,"daemons":[{"ip":"5.6.7.8","port":8080},{"ip":"5.6.7.8","port":8080}]}`, nil)
	if rr.Code != http.StatusConflict {
		t.Fatalf("add business with duplicate daemons status = %d, want 409, body=%s", rr.Code, rr.Body.String())
	}
}

func TestMatchDaemonRejectsCrossBusinessOwnership(t *testing.T) {
	c := New(Config{DataDir: t.TempDir(), Port: 1})
	defer func() { _ = c.kpi.Close() }()
	c.biz["biz1"] = &Business{Name: "biz1", Daemons: []*Daemon{{IP: "1.2.3.4", Port: 8080}}}
	c.biz["biz2"] = &Business{Name: "biz2", Daemons: []*Daemon{{IP: "1.2.3.4", Port: 8080}}}
	if err := c.matchDaemonLocked(c.biz["biz2"], c.biz["biz2"].Daemons[0]); err == nil {
		t.Fatal("matchDaemonLocked should reject a daemon already owned by another business")
	}
}
