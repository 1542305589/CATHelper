package center

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/protocol"
)

func TestCenterRejectsOldDaemonProtocol(t *testing.T) {
	var matchCalls int32
	oldDaemon := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Simulate a pre-versioning daemon: no protocol response header/fields.
		switch r.URL.Path {
		case "/healthz":
			_, _ = w.Write([]byte("ok"))
		case "/daemon/match_status":
			_, _ = w.Write([]byte(`{"state":"running","matched":false}`))
		case "/daemon/match":
			atomic.AddInt32(&matchCalls, 1)
			_, _ = w.Write([]byte(`{"status":"matched","collect_wait":60}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer oldDaemon.Close()
	hostPort := strings.TrimPrefix(oldDaemon.URL, "http://")
	idx := strings.LastIndex(hostPort, ":")
	if idx <= 0 {
		t.Fatalf("bad test server URL %q", oldDaemon.URL)
	}
	host := hostPort[:idx]
	port, _ := strconv.Atoi(hostPort[idx+1:])

	c := New(Config{DataDir: t.TempDir(), Port: 1})
	t.Cleanup(func() {
		if c.kpi != nil {
			_ = c.kpi.Close()
		}
	})
	rr := serveCenter(c, http.MethodPost, "/center/nodes", `{"ip":"`+host+`","port":`+strconv.Itoa(port)+`}`, nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("add node status = %d, body = %s", rr.Code, rr.Body.String())
	}
	addr := nodeAddr(host, port)
	deadline := time.Now().Add(2 * time.Second)
	state := ""
	for time.Now().Before(deadline) {
		c.mu.Lock()
		if d := c.nodes[addr]; d != nil {
			state = daemonState(d)
		}
		c.mu.Unlock()
		if state == "incompatible" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if state != "incompatible" {
		t.Fatalf("old daemon state = %q, want incompatible", state)
	}
	if atomic.LoadInt32(&matchCalls) != 0 {
		t.Fatal("center sent /daemon/match to an incompatible old daemon")
	}

	rr = serveCenter(c, http.MethodGet, "/center/nodes", "", nil)
	if rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), `"state":"incompatible"`) {
		t.Fatalf("nodes view = %d %s, want incompatible state", rr.Code, rr.Body.String())
	}
}

func TestCenterDaemonEndpointsRequireProtocolHeader(t *testing.T) {
	c := New(Config{DataDir: t.TempDir(), Port: 1})
	t.Cleanup(func() {
		if c.kpi != nil {
			_ = c.kpi.Close()
		}
	})
	req := httptest.NewRequest(http.MethodPost, "/center/kpi/biz/1.2.3.4:8080", strings.NewReader(`{}`))
	req.Header.Set("X-Match-Key", "secret")
	rec := httptest.NewRecorder()
	c.httpServer().Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusUpgradeRequired {
		t.Fatalf("old daemon ingest status = %d, want 426", rec.Code)
	}

	rr := serveCenter(c, http.MethodGet, "/center/healthz", "", nil)
	if rr.Code != http.StatusOK || !protocol.Check(rr.Header()) {
		t.Fatalf("center healthz protocol header = %q, want %s", rr.Header().Get(protocol.Header), protocol.Value)
	}
}
