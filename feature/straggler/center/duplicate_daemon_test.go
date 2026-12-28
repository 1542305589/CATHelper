package center

import (
	"net/http"
	"testing"
)

func TestLegacyDaemonBusinessAPIRemoved(t *testing.T) {
	c := New(Config{DataDir: t.TempDir(), Port: 1})
	defer func() { _ = c.kpi.Close() }()
	c.biz["biz2"] = &Business{Name: "biz2"}

	rr := serveCenter(c, http.MethodPost, "/center/business", `{"name":"biz3","interval_sec":600,"daemons":[{"ip":"1.2.3.4","port":8080}]}`, nil)
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("legacy add business status = %d, want 400, body=%s", rr.Code, rr.Body.String())
	}
	if c.biz["biz3"] != nil {
		t.Fatalf("biz3 should not be created in legacy daemon mode")
	}

	for _, tc := range []struct {
		method string
		path   string
		body   string
	}{
		{http.MethodPost, "/center/business/biz2/daemon", `{"ip":"1.2.3.4","port":8080}`},
		{http.MethodDelete, "/center/business/biz2/daemon?ip=1.2.3.4&port=8080", ""},
		{http.MethodPost, "/center/business/biz2/daemon/match", `{"ip":"1.2.3.4","port":8080}`},
		{http.MethodPost, "/center/business/biz2/daemon/unmatch", `{"ip":"1.2.3.4","port":8080}`},
	} {
		rr = serveCenter(c, tc.method, tc.path, tc.body, nil)
		if rr.Code != http.StatusNotFound {
			t.Fatalf("legacy endpoint %s %s status = %d, want 404", tc.method, tc.path, rr.Code)
		}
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
