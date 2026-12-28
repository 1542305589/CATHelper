package daemon

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/protocol"
)

func TestDaemonProtocolHandshakeAndOldCenterRejected(t *testing.T) {
	d := New(Config{StateDir: t.TempDir()}, nil)

	rr := serveDaemon(d, http.MethodGet, "/healthz", "", nil)
	if rr.Code != http.StatusOK || !protocol.Check(rr.Header()) {
		t.Fatalf("healthz status=%d protocol=%q, want 200 with protocol %s", rr.Code, rr.Header().Get(protocol.Header), protocol.Value)
	}

	// An old center does not send the protocol header and must be rejected.
	req := httptest.NewRequest(http.MethodGet, "/daemon/match_status", nil)
	rec := httptest.NewRecorder()
	d.httpServer().Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusUpgradeRequired {
		t.Fatalf("old center match_status status = %d, want 426 (body=%s)", rec.Code, rec.Body.String())
	}

	// A new center sees the version/role in both the header and JSON.
	rr = serveDaemon(d, http.MethodGet, "/daemon/match_status", "", nil)
	if rr.Code != http.StatusOK || !protocol.Check(rr.Header()) {
		t.Fatalf("match_status status=%d header=%q", rr.Code, rr.Header().Get(protocol.Header))
	}
	var st map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &st); err != nil {
		t.Fatal(err)
	}
	if int(st["protocol_version"].(float64)) != protocol.Version || st["role"] != protocol.DaemonRole {
		t.Fatalf("match_status = %v, want protocol_version=%d role=%s", st, protocol.Version, protocol.DaemonRole)
	}

	matchBody := `{"center_addr":"http://127.0.0.1:18080","key":"k","business":"__node__","daemon":"node:15424"}`
	req = httptest.NewRequest(http.MethodPost, "/daemon/match", strings.NewReader(matchBody))
	rec = httptest.NewRecorder()
	d.httpServer().Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusUpgradeRequired {
		t.Fatalf("old center match status = %d, want 426", rec.Code)
	}
	if d.IsManaged() {
		t.Fatal("daemon must not match an old center")
	}
}

func TestCenterAliveRequiresProtocol(t *testing.T) {
	oldCenter := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("ok"))
	}))
	defer oldCenter.Close()
	if centerAlive(oldCenter.URL) {
		t.Fatal("centerAlive accepted a center without protocol header")
	}

	newCenter := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		protocol.Set(w.Header())
		_, _ = w.Write([]byte("ok"))
	}))
	defer newCenter.Close()
	if !centerAlive(newCenter.URL) {
		t.Fatal("centerAlive rejected a protocol-compatible center")
	}
}
