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

	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/protocol"
)

func TestProvisionedBusinessCreateAndLog(t *testing.T) {
	var mu sync.Mutex
	provisioned := []map[string]any{}
	mux := http.NewServeMux()
	mux.HandleFunc("/daemon/host_containers", func(w http.ResponseWriter, r *http.Request) {
		protocol.Set(w.Header())
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok": true,
			"containers": []map[string]any{
				{"name": "worker-a", "image": "ubuntu:22.04", "status": "Up", "state": "running"},
				{"name": "other", "image": "busybox", "status": "Exited", "state": "exited"},
			},
		})
	})
	mux.HandleFunc("/daemon/host_images", func(w http.ResponseWriter, r *http.Request) {
		protocol.Set(w.Header())
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok": true,
			"images": []map[string]any{
				{"repository": "ubuntu", "tag": "22.04", "image": "ubuntu:22.04", "id": "abc", "size": "77MB"},
				{"repository": "swr.example.com/team/app", "tag": "latest", "image": "swr.example.com/team/app:latest", "id": "def", "size": "1.2GB"},
			},
		})
	})
	mux.HandleFunc("/daemon/container/provision", func(w http.ResponseWriter, r *http.Request) {
		protocol.Set(w.Header())
		var req map[string]any
		_ = json.NewDecoder(r.Body).Decode(&req)
		mu.Lock()
		provisioned = append(provisioned, req)
		mu.Unlock()
		if req["container"] == "fail" {
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "stage": "install", "error": "install failed"})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok": true, "container": req["container"], "dynolog_port": 19001,
			"script_path": "/tmp/straggler-start.sh", "log_path": req["log_path"],
		})
	})
	mux.HandleFunc("/daemon/container/log", func(w http.ResponseWriter, r *http.Request) {
		protocol.Set(w.Header())
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "content": "log line 1\n"})
	})
	mux.HandleFunc("/daemon/containers/sync", func(w http.ResponseWriter, r *http.Request) {
		protocol.Set(w.Header())
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok"})
	})
	ts := httptest.NewServer(mux)
	defer ts.Close()
	u, _ := url.Parse(ts.URL)
	port, _ := strconv.Atoi(u.Port())
	d := &Daemon{IP: u.Hostname(), Port: port, Key: "secret", matchState: "healthy", healthy: true}

	c := New(Config{DataDir: t.TempDir(), Port: 1})
	t.Cleanup(func() {
		if c.kpi != nil {
			_ = c.kpi.Close()
		}
	})
	c.nodes = map[string]*Daemon{d.Addr(): d}

	body := `{"name":"biz-new","interval_sec":600,"kpi_interval_sec":60,"provision":true,"targets":[{"node_addr":"` + d.Addr() + `","container":"worker-a","container_mode":"existing","start_command":"echo hi","log_path":"/tmp/worker-a.log"}]}`
	rr := serveCenter(c, http.MethodPost, "/center/business", body, nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("create status = %d body = %s", rr.Code, rr.Body.String())
	}
	b := c.biz["biz-new"]
	if b == nil || len(b.Targets) != 1 {
		t.Fatalf("business = %+v", b)
	}
	target := b.Targets[0]
	if target.StartCommand != "echo hi" || target.LogPath != "/tmp/worker-a.log" || target.ContainerMode != "existing" {
		t.Fatalf("target fields = %+v", target)
	}
	mu.Lock()
	gotProvision := len(provisioned)
	mu.Unlock()
	if gotProvision != 1 {
		t.Fatalf("provision calls = %d, want 1", gotProvision)
	}

	list := serveCenter(c, http.MethodGet, "/center/nodes/containers?node_addr="+url.QueryEscape(d.Addr())+"&q=work", "", nil)
	if list.Code != http.StatusOK || !strings.Contains(list.Body.String(), "worker-a") || strings.Contains(list.Body.String(), "other") {
		t.Fatalf("containers list = %d %s", list.Code, list.Body.String())
	}
	imgResp := serveCenter(c, http.MethodGet, "/center/nodes/images?node_addr="+url.QueryEscape(d.Addr())+"&q=team", "", nil)
	if imgResp.Code != http.StatusOK || !strings.Contains(imgResp.Body.String(), "swr.example.com/team/app:latest") || strings.Contains(imgResp.Body.String(), "ubuntu:22.04") {
		t.Fatalf("images list = %d %s", imgResp.Code, imgResp.Body.String())
	}
	logResp := serveCenter(c, http.MethodGet, "/center/business/biz-new/log?node_addr="+url.QueryEscape(d.Addr())+"&container=worker-a", "", nil)
	if logResp.Code != http.StatusOK || !strings.Contains(logResp.Body.String(), "log line 1") {
		t.Fatalf("log response = %d %s", logResp.Code, logResp.Body.String())
	}

	failBody := `{"name":"biz-fail","interval_sec":600,"kpi_interval_sec":60,"provision":true,"targets":[{"node_addr":"` + d.Addr() + `","container":"fail","container_mode":"new","image":"ubuntu:22.04","start_command":"echo hi","log_path":"/tmp/fail.log"}]}`
	rr = serveCenter(c, http.MethodPost, "/center/business", failBody, nil)
	if rr.Code != http.StatusBadGateway {
		t.Fatalf("failed provision status = %d body = %s", rr.Code, rr.Body.String())
	}
	if c.biz["biz-fail"] != nil {
		t.Fatal("failed business should not be created")
	}
	if !strings.Contains(rr.Body.String(), "install failed") || !strings.Contains(rr.Body.String(), `"stage":"install"`) {
		t.Fatalf("failed provision body = %s", rr.Body.String())
	}
}
