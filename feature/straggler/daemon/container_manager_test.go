package daemon

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

const testDynologPort = 19001

type fakeContainerRuntime struct {
	dynoInstalled      bool
	dynologInstalled   bool
	msmonitorInstalled bool
	installFail        bool
	dynologRunning     bool
	startStaysDown     bool
	containerState     string
	psOutput           string
	execs              []string
	copiedTo           []string
	started            []string
}

func (f *fakeContainerRuntime) Exec(_ context.Context, _ string, args ...string) ([]byte, error) {
	joined := strings.Join(args, " ")
	f.execs = append(f.execs, joined)
	switch {
	case len(args) >= 2 && (args[0] == "python3" || args[0] == "python") && strings.Contains(joined, "sys.version_info"):
		return []byte("3.10\n"), nil
	case len(args) >= 2 && (args[0] == "python3" || args[0] == "python") && strings.Contains(joined, "getsockname"):
		return []byte(strconv.Itoa(testDynologPort) + "\n"), nil
	case len(args) >= 2 && (args[0] == "python3" || args[0] == "python") && strings.Contains(joined, "import msmonitor"):
		if f.msmonitorInstalled {
			return nil, nil
		}
		return nil, errors.New("msmonitor missing")
	case len(args) >= 2 && args[0] == "dyno":
		if f.dynoInstalled {
			return []byte("dyno help"), nil
		}
		return nil, errors.New("dyno missing")
	case len(args) >= 2 && args[0] == "dynolog":
		// dynolog --help exits 1 even when installed; probes must use command -v.
		return []byte("dynolog: Warning: SetUsageMessage() never called"), errors.New("exit status 1")
	case args[0] == "sh" && strings.Contains(joined, "command -v dyno"):
		if f.dynoInstalled {
			return nil, nil
		}
		return nil, errors.New("dyno missing")
	case args[0] == "sh" && strings.Contains(joined, "command -v dynolog"):
		if f.dynologInstalled {
			return nil, nil
		}
		return nil, errors.New("dynolog missing")
	case args[0] == "sh" && strings.Contains(joined, "dpkg"):
		if f.installFail {
			return nil, errors.New("dpkg failed")
		}
		f.dynoInstalled = true
		f.dynologInstalled = true
		return nil, nil
	case args[0] == "sh" && strings.Contains(joined, "kill "):
		f.dynologRunning = false
		return nil, nil
	case args[0] == "sh" && strings.Contains(joined, "pgrep"):
		if f.dynologRunning {
			return nil, nil
		}
		return nil, errors.New("not running")
	case args[0] == "sh" && strings.Contains(joined, "ps -ef"):
		if f.dynologRunning {
			return []byte("root 123 1 0 00:00 ? 00:00:00 /usr/local/bin/dynolog --enable-ipc-monitor --certs-dir NO_CERTS -port " + strconv.Itoa(testDynologPort) + "\n"), nil
		}
		return []byte(f.psOutput), nil
	case args[0] == "sh" && strings.Contains(joined, "tail -n"):
		return []byte("dynolog failed to start"), nil
	case (args[0] == "python3" || args[0] == "python") && strings.Contains(joined, "pip"):
		if f.installFail {
			return nil, errors.New("pip failed")
		}
		f.msmonitorInstalled = true
		return nil, nil
	case args[0] == "sh" && strings.Contains(joined, "mkdir"):
		return nil, nil
	default:
		return nil, errors.New("unexpected exec: " + joined)
	}
}

func (f *fakeContainerRuntime) InspectState(context.Context, string) (string, error) {
	if f.containerState != "" {
		return f.containerState, nil
	}
	return "running", nil
}

func (f *fakeContainerRuntime) CopyFrom(context.Context, string, string, string) error { return nil }
func (f *fakeContainerRuntime) CopyTo(_ context.Context, src, _, dst string) error {
	f.copiedTo = append(f.copiedTo, src+" -> "+dst)
	return nil
}
func (f *fakeContainerRuntime) StartDetached(_ context.Context, _ string, args ...string) error {
	joined := strings.Join(args, " ")
	f.started = append(f.started, joined)
	if strings.Contains(joined, "dynolog") && !f.startStaysDown {
		f.dynologRunning = true
	}
	return nil
}

func TestContainerManagerAlreadyInstalled(t *testing.T) {
	rt := &fakeContainerRuntime{dynoInstalled: true, dynologInstalled: true, msmonitorInstalled: true}
	m := NewContainerManager(rt, t.TempDir(), nil)
	caps, err := m.EnsureContainer(context.Background(), "worker-a")
	if err != nil {
		t.Fatalf("EnsureContainer: %v", err)
	}
	if !caps.Ready || !caps.DynoOK || !caps.DynologOK || !caps.MsmonitorOK {
		t.Fatalf("caps = %+v, want ready", caps)
	}
	if len(rt.copiedTo) != 0 {
		t.Fatalf("copied files = %v, want none", rt.copiedTo)
	}
}

func TestContainerManagerInstallsMissingFromHostCache(t *testing.T) {
	cache := t.TempDir()
	for _, name := range []string{
		"dynolog_0.3.2_1_aarch64.deb",
		"mindstudio_monitor-26.2.0-cp310-cp310-linux_aarch64.whl",
	} {
		if err := os.WriteFile(filepath.Join(cache, name), []byte("pkg"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	rt := &fakeContainerRuntime{}
	m := NewContainerManager(rt, cache, nil)
	caps, err := m.EnsureContainer(context.Background(), "worker-a")
	if err != nil {
		t.Fatalf("EnsureContainer: %v", err)
	}
	if !caps.Ready {
		t.Fatalf("caps = %+v, want ready", caps)
	}
	if len(rt.copiedTo) != 2 {
		t.Fatalf("copied files = %v, want dynolog deb + wheel", rt.copiedTo)
	}
	joined := strings.Join(rt.execs, "\n")
	if !strings.Contains(joined, "dpkg -i --force-overwrite --force-depends") || !strings.Contains(joined, "pip install /tmp/straggler-install/") {
		t.Fatalf("install commands missing:\n%s", joined)
	}
}

func TestContainerManagerInstallFailureIsReported(t *testing.T) {
	cache := t.TempDir()
	_ = os.WriteFile(filepath.Join(cache, "dynolog_0.3.2_1_aarch64.deb"), []byte("pkg"), 0o644)
	_ = os.WriteFile(filepath.Join(cache, "mindstudio_monitor-26.2.0-cp310-cp310-linux_aarch64.whl"), []byte("pkg"), 0o644)
	rt := &fakeContainerRuntime{installFail: true}
	m := NewContainerManager(rt, cache, nil)
	if _, err := m.EnsureContainer(context.Background(), "worker-a"); err == nil {
		t.Fatal("EnsureContainer should fail when install fails")
	}
}

func TestDockerExecArgsInheritProxyEnv(t *testing.T) {
	t.Setenv("http_proxy", "http://127.0.0.1:7890")
	t.Setenv("https_proxy", "http://127.0.0.1:7890")
	t.Setenv("no_proxy", "127.0.0.1,51.62.10.0/24")
	args := dockerExecArgs("worker-a", "python3", "-m", "pip", "install", "/tmp/x.whl")
	joined := strings.Join(args, " ")
	for _, want := range []string{
		"exec",
		"-e http_proxy=http://127.0.0.1:7890",
		"-e https_proxy=http://127.0.0.1:7890",
		"-e no_proxy=127.0.0.1,51.62.10.0/24",
		"worker-a python3 -m pip install /tmp/x.whl",
	} {
		if !strings.Contains(joined, want) {
			t.Fatalf("docker exec args missing %q: %v", want, args)
		}
	}
}

func TestContainerManagerStoppedContainerSkipsEnvProbe(t *testing.T) {
	rt := &fakeContainerRuntime{containerState: "exited", dynoInstalled: true, dynologInstalled: true, msmonitorInstalled: true}
	m := NewContainerManager(rt, t.TempDir(), nil)
	caps, err := m.EnsureContainer(context.Background(), "worker-a")
	if err == nil {
		t.Fatal("stopped container should not be probed/installed")
	}
	if caps.ContainerStatus != "exited" || len(rt.execs) != 0 {
		t.Fatalf("caps=%+v execs=%v, want exited state and no docker exec", caps, rt.execs)
	}
}

func TestContainerControlEndpointsDoNotRequireMatchKey(t *testing.T) {
	d := New(Config{StateDir: t.TempDir()}, nil)
	d.mu.Lock()
	d.state = "managed"
	d.centerAddr = "http://center:18080"
	d.matchKey = "secret"
	d.daemonID = "node:15424"
	d.mu.Unlock()
	rr := serveDaemon(d, http.MethodPost, "/daemon/containers/sync", `{"containers":[]}`, nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("sync without key status = %d, body = %s", rr.Code, rr.Body.String())
	}
	rr = serveDaemon(d, http.MethodPost, "/daemon/container/install", `{}`, nil)
	if rr.Code == http.StatusForbidden {
		t.Fatalf("install without key should not be forbidden, body = %s", rr.Body.String())
	}

	// An already-open old console page may call local controls without the
	// protocol header; local container controls must still work.
	req := httptest.NewRequest(http.MethodPost, "/daemon/containers/sync", strings.NewReader(`{"containers":[]}`))
	rec := httptest.NewRecorder()
	d.httpServer().Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("local sync without protocol header status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
}

func TestContainerManagerEnsureDynologDoesNotSelfMatchShell(t *testing.T) {
	rt := &fakeContainerRuntime{
		dynoInstalled: true, dynologInstalled: true,
		psOutput: "root 1 1 0 00:00 ? 00:00:00 sh -c pgrep -f 'dynolog --enable-ipc-monitor --certs-dir NO_CERTS'\n",
	}
	m := NewContainerManager(rt, t.TempDir(), nil)
	port, err := m.EnsureDynolog(context.Background(), "worker-a")
	if err != nil {
		t.Fatalf("EnsureDynolog: %v", err)
	}
	if port != testDynologPort || len(rt.started) != 1 {
		t.Fatalf("self-matching ps line must not skip dynolog start: port=%d started=%v", port, rt.started)
	}
}

func TestContainerManagerEnsureDynologReportsEarlyExitLog(t *testing.T) {
	rt := &fakeContainerRuntime{dynoInstalled: true, dynologInstalled: true, startStaysDown: true}
	m := NewContainerManager(rt, t.TempDir(), nil)
	port, err := m.EnsureDynolog(context.Background(), "worker-a")
	if err == nil {
		t.Fatalf("EnsureDynolog should fail when process exits immediately, port=%d", port)
	}
	if port != 0 || !strings.Contains(err.Error(), "dynolog failed to stay running") || !strings.Contains(err.Error(), "dynolog failed to start") {
		t.Fatalf("port=%d err=%v, want 0 and diagnostic log", port, err)
	}
}

func TestContainerManagerRestartDynolog(t *testing.T) {
	rt := &fakeContainerRuntime{dynoInstalled: true, dynologInstalled: true, dynologRunning: true}
	m := NewContainerManager(rt, t.TempDir(), nil)
	port, err := m.RestartDynolog(context.Background(), "worker-a")
	if err != nil {
		t.Fatalf("RestartDynolog: %v", err)
	}
	if port != testDynologPort || len(rt.started) != 1 {
		t.Fatalf("restart port=%d started=%v, want %d and one new dynolog", port, rt.started, testDynologPort)
	}
}

func TestContainerManagerEnsureDynologStartsWhenMissing(t *testing.T) {
	rt := &fakeContainerRuntime{dynoInstalled: true, dynologInstalled: true}
	m := NewContainerManager(rt, t.TempDir(), nil)
	port, err := m.EnsureDynolog(context.Background(), "worker-a")
	if err != nil {
		t.Fatalf("EnsureDynolog: %v", err)
	}
	if port != testDynologPort || len(rt.started) != 1 || !strings.Contains(rt.started[0], "dynolog --enable-ipc-monitor") || !strings.Contains(rt.started[0], "-port "+strconv.Itoa(testDynologPort)) {
		t.Fatalf("port=%d started=%v, want dynamic free port %d", port, rt.started, testDynologPort)
	}
	rt.dynologRunning = true
	rt.started = nil
	port, err = m.EnsureDynolog(context.Background(), "worker-a")
	if err != nil || port != testDynologPort || len(rt.started) != 0 {
		t.Fatalf("existing dynolog: port=%d started=%v err=%v", port, rt.started, err)
	}
}
