package center

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/protocol"
)

func makeTestProfilerBundle(t *testing.T, manifest ProfilerBundleManifest, dbName string, dbData []byte) []byte {
	t.Helper()
	sum := sha256.Sum256(dbData)
	manifest.Files = []string{dbName}
	manifest.Checksums = map[string]string{dbName: hex.EncodeToString(sum[:])}
	manifest.TotalBytes = int64(len(dbData))
	if manifest.CreatedAt == 0 {
		manifest.CreatedAt = time.Now().Unix()
	}
	manifestRaw, _ := json.Marshal(manifest)
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	for _, entry := range []struct {
		name string
		data []byte
	}{{"manifest.json", manifestRaw}, {dbName, dbData}} {
		_ = tw.WriteHeader(&tar.Header{Name: entry.name, Mode: 0o644, Size: int64(len(entry.data))})
		_, _ = tw.Write(entry.data)
	}
	_ = tw.Close()
	_ = gz.Close()
	return buf.Bytes()
}

func TestProfilerUploadAuthExtractAndReportRound(t *testing.T) {
	c := New(Config{DataDir: t.TempDir(), Port: 1})
	defer func() { _ = c.kpi.Close() }()
	nodeAddr := "10.0.0.1:15424"
	c.nodes[nodeAddr] = &Daemon{IP: "10.0.0.1", Port: 15424, Key: "node-key"}
	c.biz["biz"] = &Business{Name: "biz", Targets: []BusinessTarget{{NodeAddr: nodeAddr, Container: "worker-a"}}}

	manifest := ProfilerBundleManifest{Business: "biz", Node: nodeAddr, Container: "worker-a", RoundToken: "r1"}
	bundle := makeTestProfilerBundle(t, manifest, "rank0/ascend_pytorch_profiler_0.db", []byte("dbdata"))
	path := "/center/profiler/upload/biz/" + nodeAddr + "/worker-a/r1"

	rr := serveCenter(c, http.MethodPost, path, string(bundle), map[string]string{"X-Match-Key": "wrong"})
	if rr.Code != http.StatusForbidden {
		t.Fatalf("wrong key upload status = %d, want 403", rr.Code)
	}
	rr = serveCenter(c, http.MethodPost, path, string(bundle), map[string]string{"X-Match-Key": "node-key"})
	if rr.Code != http.StatusOK {
		t.Fatalf("upload status = %d, body = %s", rr.Code, rr.Body.String())
	}
	dbPath := filepath.Join(c.profilerRawDir("biz", "r1"), sanitizeCenterPath(nodeAddr), "worker-a", "rank0", "ascend_pytorch_profiler_0.db")
	if raw, err := os.ReadFile(dbPath); err != nil || string(raw) != "dbdata" {
		t.Fatalf("extracted db = %q, %v", raw, err)
	}

	// Checksum tampering is rejected.
	badManifest := manifest
	badManifest.Checksums = map[string]string{"rank0/ascend_pytorch_profiler_0.db": "bad"}
	badBundle := makeTestProfilerBundle(t, badManifest, "rank0/ascend_pytorch_profiler_0.db", []byte("dbdata"))
	rr = serveCenter(c, http.MethodPost, "/center/profiler/upload/biz/"+nodeAddr+"/worker-a/r2", string(badBundle), map[string]string{"X-Match-Key": "node-key"})
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("bad checksum upload status = %d, want 400", rr.Code)
	}

	reportBody := `{"status":"ok","files":1,"bytes":` + jsonInt(len(bundle)) + `}`
	rr = serveCenter(c, http.MethodPost, "/center/profiler/report/biz/"+nodeAddr+"/worker-a/r1", reportBody, map[string]string{"X-Match-Key": "node-key"})
	if rr.Code != http.StatusOK {
		t.Fatalf("report status = %d, body = %s", rr.Code, rr.Body.String())
	}
	c.mu.Lock()
	round := c.profilerRounds[profilerRoundKey("biz", "r1")]
	var st *ProfilerTargetState
	if round != nil {
		st = round.Targets[profilerTargetKey(nodeAddr, "worker-a")]
	}
	c.mu.Unlock()
	if st == nil || !st.Uploaded || st.Status != "ok" || st.Files != 1 {
		t.Fatalf("round target state = %+v", st)
	}
}

func jsonInt(n int) string {
	raw, _ := json.Marshal(n)
	return string(raw)
}

func TestTriggerTargetDaemonCarriesBusinessContainerAndKey(t *testing.T) {
	var mu = make(chan struct{}, 1)
	var got map[string]any
	var gotKey string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		protocol.Set(w.Header())
		if r.URL.Path != "/daemon/trigger" {
			http.NotFound(w, r)
			return
		}
		gotKey = r.Header.Get("X-Match-Key")
		_ = json.NewDecoder(r.Body).Decode(&got)
		mu <- struct{}{}
		writeJSON(w, map[string]string{"status": "triggered"})
	}))
	defer srv.Close()
	c := New(Config{DataDir: t.TempDir(), Port: 1})
	defer func() { _ = c.kpi.Close() }()
	d := &Daemon{Key: "node-key"}
	// triggerTargetDaemon uses BaseURL from IP/Port; point it at httptest.
	u := strings.Split(strings.TrimPrefix(srv.URL, "http://"), ":")
	d.IP = u[0]
	d.Port, _ = strconv.Atoi(u[1])
	c.triggerTargetDaemon("biz", d, BusinessTarget{NodeAddr: d.Addr(), Container: "worker-a"}, "round-1", 3, 360)
	select {
	case <-mu:
	case <-time.After(time.Second):
		t.Fatal("daemon did not receive trigger")
	}
	if gotKey != "node-key" || got["business"] != "biz" || got["container"] != "worker-a" || got["round_token"] != "round-1" {
		t.Fatalf("trigger body/key = %v / %q", got, gotKey)
	}
}
