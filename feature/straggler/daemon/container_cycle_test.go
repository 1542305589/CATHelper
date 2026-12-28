package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

type fakeCycleRuntime struct {
	mu       sync.Mutex
	execs    []string
	copyTo   []string
	block    chan struct{}
	started  chan string
	cycleDir string
}

func (f *fakeCycleRuntime) Exec(_ context.Context, container string, args ...string) ([]byte, error) {
	joined := strings.Join(args, " ")
	f.mu.Lock()
	f.execs = append(f.execs, container+": "+joined)
	f.mu.Unlock()
	switch {
	case len(args) >= 2 && (args[0] == "python3" || args[0] == "python") && strings.Contains(joined, "sys.version_info"):
		return []byte("3.10\n"), nil
	case len(args) >= 2 && (args[0] == "python3" || args[0] == "python") && strings.Contains(joined, "import msmonitor"):
		return nil, nil
	case args[0] == "dyno" || args[0] == "dynolog":
		if strings.Contains(joined, "nputrace") {
			if f.block != nil {
				if f.started != nil {
					select {
					case f.started <- container:
					default:
					}
				}
				<-f.block
			}
			return []byte(`response = {"commandStatus":"effective","processesMatched":[123]}`), nil
		}
		return []byte("help"), nil
	case args[0] == "sh":
		return nil, nil
	case len(args) >= 2 && (args[0] == "python3" || args[0] == "python") && strings.Contains(joined, "analyse"):
		return nil, nil
	default:
		return nil, errors.New("unexpected exec: " + joined)
	}
}

func (f *fakeCycleRuntime) InspectState(context.Context, string) (string, error) {
	return "running", nil
}

func (f *fakeCycleRuntime) CopyFrom(_ context.Context, _ string, _, dst string) error {
	if err := os.MkdirAll(dst, 0o755); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dst, "ascend_pytorch_profiler_0.db"), []byte("dbdata"), 0o644)
}

func (f *fakeCycleRuntime) CopyTo(_ context.Context, src, _, dst string) error {
	f.mu.Lock()
	f.copyTo = append(f.copyTo, src+" -> "+dst)
	f.mu.Unlock()
	return nil
}

func (f *fakeCycleRuntime) StartDetached(_ context.Context, _ string, args ...string) error {
	f.mu.Lock()
	f.execs = append(f.execs, "start: "+strings.Join(args, " "))
	f.mu.Unlock()
	return nil
}

func newFakeProfilerCenter(t *testing.T) (*httptest.Server, *struct {
	mu       sync.Mutex
	uploads  int
	reports  int
	lastPath string
	lastKey  string
	lastBody int
}) {
	t.Helper()
	got := &struct {
		mu       sync.Mutex
		uploads  int
		reports  int
		lastPath string
		lastKey  string
		lastBody int
	}{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got.mu.Lock()
		defer got.mu.Unlock()
		got.lastKey = r.Header.Get("X-Match-Key")
		got.lastPath = r.URL.Path
		if strings.HasPrefix(r.URL.Path, "/center/profiler/upload/") {
			body := make([]byte, 0)
			buf := make([]byte, 4096)
			for {
				n, err := r.Body.Read(buf)
				if n > 0 {
					body = append(body, buf[:n]...)
				}
				if err != nil {
					break
				}
			}
			got.uploads++
			got.lastBody = len(body)
			w.WriteHeader(http.StatusOK)
			return
		}
		if strings.HasPrefix(r.URL.Path, "/center/profiler/report/") {
			var st containerProfilerStatus
			_ = json.NewDecoder(r.Body).Decode(&st)
			got.reports++
			w.WriteHeader(http.StatusOK)
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(srv.Close)
	return srv, got
}

func newCycleDaemon(t *testing.T, rt ContainerRuntime, centerURL string) *Daemon {
	t.Helper()
	d := New(Config{ProfilerDir: t.TempDir(), InstallCacheDir: t.TempDir(), CollectWait: time.Millisecond}, nil)
	d.containerMgr = NewContainerManager(rt, t.TempDir(), nil)
	d.mu.Lock()
	d.centerAddr = centerURL
	d.matchKey = "secret"
	d.daemonID = "node-a:15424"
	d.state = "managed"
	d.mu.Unlock()
	return d
}

func TestBuildDBBundleIncludesManifestAndChecksums(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "sub", "ascend_pytorch_profiler_0.db")
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dbPath, []byte("dbdata"), 0o644); err != nil {
		t.Fatal(err)
	}
	bundle, manifest, err := buildDBBundle(dir, []string{dbPath}, ProfilerBundleManifest{
		Business: "biz", Node: "node-a", Container: "worker-a", RoundToken: "r1",
	})
	if err != nil {
		t.Fatalf("buildDBBundle: %v", err)
	}
	defer os.Remove(bundle)
	if len(manifest.Files) != 1 || manifest.Files[0] != "sub/ascend_pytorch_profiler_0.db" || manifest.TotalBytes != 6 {
		t.Fatalf("manifest = %+v", manifest)
	}
	if manifest.Checksums["sub/ascend_pytorch_profiler_0.db"] == "" {
		t.Fatalf("checksum missing: %+v", manifest.Checksums)
	}
}

func TestRunContainerCycleCollectsAndUploadsDBBundle(t *testing.T) {
	rt := &fakeCycleRuntime{}
	srv, got := newFakeProfilerCenter(t)
	d := newCycleDaemon(t, rt, srv.URL)
	d.runContainerCycle(ContainerCycleRequest{
		Business: "biz", Container: "worker-a", RoundToken: "r1", Iterations: 3,
	})
	got.mu.Lock()
	defer got.mu.Unlock()
	if got.uploads != 1 || got.reports != 1 || got.lastBody == 0 || got.lastKey != "secret" {
		t.Fatalf("center got uploads=%d reports=%d body=%d key=%q", got.uploads, got.reports, got.lastBody, got.lastKey)
	}
	joined := strings.Join(rt.execs, "\n")
	for _, want := range []string{"nputrace", "analyse(profiler_path=", "rm -rf /tmp/straggler_profiler/biz/worker-a/r1"} {
		if !strings.Contains(joined, want) {
			t.Fatalf("exec commands missing %q:\n%s", want, joined)
		}
	}
}

func TestContainerTriggersRunConcurrentlyPerContainer(t *testing.T) {
	block := make(chan struct{})
	started := make(chan string, 4)
	rt := &fakeCycleRuntime{block: block, started: started}
	srv, got := newFakeProfilerCenter(t)
	d := newCycleDaemon(t, rt, srv.URL)
	if status, err := d.triggerContainerCycle(ContainerCycleRequest{Business: "biz", Container: "c1", RoundToken: "r1", Iterations: 1}); err != nil || status != "triggered" {
		t.Fatalf("trigger c1 = %q, %v", status, err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("c1 did not start")
	}
	if _, err := d.triggerContainerCycle(ContainerCycleRequest{Business: "biz", Container: "c1", RoundToken: "r2", Iterations: 1}); err == nil {
		t.Fatal("same container should reject concurrent trigger")
	}
	if status, err := d.triggerContainerCycle(ContainerCycleRequest{Business: "biz", Container: "c2", RoundToken: "r3", Iterations: 1}); err != nil || status != "triggered" {
		t.Fatalf("trigger c2 = %q, %v", status, err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("c2 did not start concurrently")
	}
	close(block)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		got.mu.Lock()
		n := got.reports
		got.mu.Unlock()
		if n >= 2 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("both concurrent container cycles did not report")
}
