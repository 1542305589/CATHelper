package daemon

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	dynologDebVersion   = "0.3.2_1"
	dynologDebURL       = "https://ascend-package.obs.cn-north-4.myhuaweicloud.com/msmonitor/daily/2026040207/deb/aarch64/dynolog_0.3.2_1.aarch64.deb"
	msmonitorWheelVer   = "26.2.0"
	containerInstallDir = "/tmp/straggler-install"
	containerDynologLog = "/tmp/straggler-dynolog.log"
	defaultDynologPort  = 1778
)

var dynologPortPattern = regexp.MustCompile(`(?:^|\s)(?:-port|--port)[= ](\d+)`)

// ContainerRuntime abstracts docker exec/cp so tests can use an in-memory fake.
type ContainerRuntime interface {
	Exec(ctx context.Context, container string, args ...string) ([]byte, error)
	InspectState(ctx context.Context, container string) (string, error)
	CopyFrom(ctx context.Context, container, src, dst string) error
	CopyTo(ctx context.Context, src, container, dst string) error
	StartDetached(ctx context.Context, container string, args ...string) error
}

// DockerRuntime is the production ContainerRuntime using the docker CLI.
type DockerRuntime struct {
	Bin string
}

func (r DockerRuntime) dockerBin() string {
	if r.Bin != "" {
		return r.Bin
	}
	return "docker"
}

var containerProxyEnvKeys = []string{
	"http_proxy", "https_proxy", "no_proxy", "all_proxy",
	"HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY", "ALL_PROXY",
}

func dockerProxyEnvArgs() []string {
	args := make([]string, 0, len(containerProxyEnvKeys)*2)
	for _, key := range containerProxyEnvKeys {
		if val, ok := os.LookupEnv(key); ok && val != "" {
			args = append(args, "-e", key+"="+val)
		}
	}
	return args
}

func dockerExecArgs(container string, command ...string) []string {
	args := []string{"exec"}
	args = append(args, dockerProxyEnvArgs()...)
	args = append(args, container)
	args = append(args, command...)
	return args
}

func (r DockerRuntime) Exec(ctx context.Context, container string, args ...string) ([]byte, error) {
	cmdArgs := dockerExecArgs(container, args...)
	out, err := exec.CommandContext(ctx, r.dockerBin(), cmdArgs...).CombinedOutput()
	if err != nil {
		return out, fmt.Errorf("docker exec %s %s: %w (%s)", container, strings.Join(args, " "), err, strings.TrimSpace(string(out)))
	}
	return out, nil
}

// InspectState returns the container's Docker lifecycle state (running, exited,
// created, paused, ...). Docker exec cannot inspect a stopped container, so
// callers check this before probing/installing the in-container environment.
func (r DockerRuntime) InspectState(ctx context.Context, container string) (string, error) {
	out, err := exec.CommandContext(ctx, r.dockerBin(), "inspect", "--format", "{{.State.Status}}", container).CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("docker inspect %s: %w (%s)", container, err, strings.TrimSpace(string(out)))
	}
	return strings.ToLower(strings.TrimSpace(string(out))), nil
}

func (r DockerRuntime) CopyFrom(ctx context.Context, container, src, dst string) error {
	out, err := exec.CommandContext(ctx, r.dockerBin(), "cp", container+":"+src, dst).CombinedOutput()
	if err != nil {
		return fmt.Errorf("docker cp %s:%s %s: %w (%s)", container, src, dst, err, strings.TrimSpace(string(out)))
	}
	return nil
}

func (r DockerRuntime) CopyTo(ctx context.Context, src, container, dst string) error {
	out, err := exec.CommandContext(ctx, r.dockerBin(), "cp", src, container+":"+dst).CombinedOutput()
	if err != nil {
		return fmt.Errorf("docker cp %s %s:%s: %w (%s)", src, container, dst, err, strings.TrimSpace(string(out)))
	}
	return nil
}

func (r DockerRuntime) StartDetached(ctx context.Context, container string, args ...string) error {
	cmdArgs := []string{"exec", "-d"}
	cmdArgs = append(cmdArgs, dockerProxyEnvArgs()...)
	cmdArgs = append(cmdArgs, container)
	cmdArgs = append(cmdArgs, args...)
	out, err := exec.CommandContext(ctx, r.dockerBin(), cmdArgs...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("docker exec -d %s %s: %w (%s)", container, strings.Join(args, " "), err, strings.TrimSpace(string(out)))
	}
	return nil
}

type ContainerCapabilities struct {
	Container       string `json:"container"`
	ContainerStatus string `json:"container_status,omitempty"` // docker state: running/exited/created/not_found
	PythonVersion   string `json:"python_version,omitempty"`
	DynoOK          bool   `json:"dyno_ok"`
	DynologOK       bool   `json:"dynolog_ok"`
	MsmonitorOK     bool   `json:"msmonitor_ok"`
	Ready           bool   `json:"ready"`
	Checked         bool   `json:"checked"`
	Error           string `json:"error,omitempty"`
	DynologPort     int    `json:"dynolog_port,omitempty"`
}

// CheckContainer only probes container tooling without installing anything.
func (m *ContainerManager) CheckContainer(ctx context.Context, container string) (ContainerCapabilities, error) {
	caps, err := m.probe(ctx, container)
	caps.Checked = true
	if err != nil {
		caps.Error = err.Error()
	}
	return caps, err
}

// ContainerManager installs/probes container tooling and starts dynolog inside
// a workload container. Package artifacts are cached on the host and copied in
// with docker cp so containers do not need direct internet access.
type ContainerManager struct {
	runtime     ContainerRuntime
	cacheDir    string
	logf        func(format string, args ...any)
	httpClient  *http.Client
	dynologPort int
}

func NewContainerManager(runtime ContainerRuntime, cacheDir string, logf func(format string, args ...any)) *ContainerManager {
	if cacheDir == "" {
		cacheDir = "daemon_install_cache"
	}
	if logf == nil {
		logf = func(string, ...any) {}
	}
	return &ContainerManager{
		runtime:    runtime,
		cacheDir:   cacheDir,
		logf:       logf,
		httpClient: &http.Client{Timeout: 60 * time.Second},
	}
}

func (m *ContainerManager) pythonCommand(ctx context.Context, container string) (string, string, error) {
	for _, bin := range []string{"python3", "python"} {
		out, err := m.runtime.Exec(ctx, container, bin, "-c", "import sys; print('%d.%d' % sys.version_info[:2])")
		if err == nil {
			ver := strings.TrimSpace(string(out))
			if ver != "" {
				return bin, ver, nil
			}
		}
	}
	return "", "", fmt.Errorf("python not found in container %s", container)
}

func (m *ContainerManager) probe(ctx context.Context, container string) (ContainerCapabilities, error) {
	caps := ContainerCapabilities{Container: container}
	state, err := m.runtime.InspectState(ctx, container)
	if err != nil {
		caps.ContainerStatus = "not_found"
		return caps, fmt.Errorf("inspect container %s: %w", container, err)
	}
	caps.ContainerStatus = state
	if state != "running" {
		return caps, fmt.Errorf("container %s is not running (state=%s)", container, state)
	}
	_, err = m.runtime.Exec(ctx, container, "sh", "-c", "command -v dyno >/dev/null 2>&1")
	caps.DynoOK = err == nil
	_, err = m.runtime.Exec(ctx, container, "sh", "-c", "command -v dynolog >/dev/null 2>&1")
	caps.DynologOK = err == nil
	pythonBin, pyVer, err := m.pythonCommand(ctx, container)
	if err != nil {
		return caps, err
	}
	caps.PythonVersion = pyVer
	_, err = m.runtime.Exec(ctx, container, pythonBin, "-c", "import msmonitor")
	caps.MsmonitorOK = err == nil
	caps.Ready = caps.DynoOK && caps.DynologOK && caps.MsmonitorOK
	return caps, nil
}

func pythonCPTag(ver string) (string, error) {
	switch strings.TrimSpace(ver) {
	case "3.9":
		return "cp39", nil
	case "3.10":
		return "cp310", nil
	case "3.11":
		return "cp311", nil
	case "3.12":
		return "cp312", nil
	default:
		return "", fmt.Errorf("unsupported python version %q (need 3.9-3.12)", ver)
	}
}

func (m *ContainerManager) ensureCachedFile(name, url string) (string, error) {
	path := filepath.Join(m.cacheDir, name)
	if info, err := os.Stat(path); err == nil && !info.IsDir() && info.Size() > 0 {
		return path, nil
	}
	if err := os.MkdirAll(m.cacheDir, 0o755); err != nil {
		return "", err
	}
	resp, err := m.httpClient.Get(url)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("download %s: HTTP %d", url, resp.StatusCode)
	}
	tmp := path + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return "", err
	}
	_, copyErr := io.Copy(f, resp.Body)
	closeErr := f.Close()
	if copyErr != nil {
		_ = os.Remove(tmp)
		return "", copyErr
	}
	if closeErr != nil {
		_ = os.Remove(tmp)
		return "", closeErr
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return "", err
	}
	return path, nil
}

func (m *ContainerManager) installDynolog(ctx context.Context, container, debPath string) error {
	if _, err := m.runtime.Exec(ctx, container, "sh", "-c", "mkdir -p "+containerInstallDir); err != nil {
		return fmt.Errorf("prepare install dir: %w", err)
	}
	remote := containerInstallDir + "/dynolog.deb"
	if err := m.runtime.CopyTo(ctx, debPath, container, remote); err != nil {
		return fmt.Errorf("copy dynolog package: %w", err)
	}
	script := fmt.Sprintf(`if command -v dpkg >/dev/null 2>&1; then dpkg -i --force-overwrite --force-depends %[1]s; elif command -v alien >/dev/null 2>&1 && command -v rpm >/dev/null 2>&1; then alien -i %[1]s; else echo "no dpkg/alien+rpm" >&2; exit 127; fi`, remote)
	if _, err := m.runtime.Exec(ctx, container, "sh", "-c", script); err != nil {
		return fmt.Errorf("install dynolog package: %w", err)
	}
	return nil
}

func (m *ContainerManager) installMsmonitor(ctx context.Context, container, pythonBin, wheelPath string) error {
	if _, err := m.runtime.Exec(ctx, container, "sh", "-c", "mkdir -p "+containerInstallDir); err != nil {
		return fmt.Errorf("prepare install dir: %w", err)
	}
	remote := containerInstallDir + "/" + filepath.Base(wheelPath)
	if err := m.runtime.CopyTo(ctx, wheelPath, container, remote); err != nil {
		return fmt.Errorf("copy msmonitor wheel: %w", err)
	}
	if _, err := m.runtime.Exec(ctx, container, pythonBin, "-m", "pip", "install", remote); err != nil {
		return fmt.Errorf("install msmonitor wheel: %w", err)
	}
	return nil
}

// EnsureContainer probes a container and installs missing dyno/dynolog/msmonitor
// packages using host-cached artifacts copied in via docker cp.
func (m *ContainerManager) EnsureContainer(ctx context.Context, container string) (ContainerCapabilities, error) {
	if strings.TrimSpace(container) == "" {
		return ContainerCapabilities{}, fmt.Errorf("container is required")
	}
	caps, err := m.probe(ctx, container)
	if err != nil {
		return caps, err
	}
	if caps.Ready {
		return caps, nil
	}
	if !caps.DynoOK || !caps.DynologOK {
		debName := "dynolog_" + dynologDebVersion + "_aarch64.deb"
		debPath, err := m.ensureCachedFile(debName, dynologDebURL)
		if err != nil {
			return caps, fmt.Errorf("ensure dynolog package: %w", err)
		}
		if err := m.installDynolog(ctx, container, debPath); err != nil {
			return caps, err
		}
	}
	if !caps.MsmonitorOK {
		cp, err := pythonCPTag(caps.PythonVersion)
		if err != nil {
			return caps, err
		}
		wheelName := fmt.Sprintf("mindstudio_monitor-%s-%s-%s-linux_aarch64.whl", msmonitorWheelVer, cp, cp)
		wheelURL := fmt.Sprintf("https://mindstudio-pkg.obs.cn-north-4.myhuaweicloud.com/tag/%s/B025/aarch64/%s", msmonitorWheelVer, wheelName)
		wheelPath, err := m.ensureCachedFile(wheelName, wheelURL)
		if err != nil {
			return caps, fmt.Errorf("ensure msmonitor wheel: %w", err)
		}
		pythonBin, _, err := m.pythonCommand(ctx, container)
		if err != nil {
			return caps, err
		}
		if err := m.installMsmonitor(ctx, container, pythonBin, wheelPath); err != nil {
			return caps, err
		}
	}
	caps, err = m.probe(ctx, container)
	if err != nil {
		return caps, err
	}
	if !caps.Ready {
		return caps, fmt.Errorf("container %s install incomplete: dyno=%v dynolog=%v msmonitor=%v", container, caps.DynoOK, caps.DynologOK, caps.MsmonitorOK)
	}
	return caps, nil
}

// stopDynolog terminates dynolog processes inside the container by PID from
// `ps -efww` (no pgrep -f self-match) and waits until they disappear.
func (m *ContainerManager) stopDynolog(ctx context.Context, container string) error {
	out, err := m.runtime.Exec(ctx, container, "sh", "-c", "ps -efww 2>/dev/null || ps -ef 2>/dev/null || true")
	if err == nil {
		for _, line := range strings.Split(string(out), "\n") {
			if strings.Contains(line, "<defunct>") {
				continue
			}
			fields := strings.Fields(line)
			if len(fields) < 8 || filepath.Base(fields[7]) != "dynolog" {
				continue
			}
			pid := fields[1]
			if _, err := strconv.Atoi(pid); err != nil {
				continue
			}
			_, _ = m.runtime.Exec(ctx, container, "sh", "-c", "kill "+pid+" 2>/dev/null || true")
		}
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		if running, _ := m.findDynologProcess(ctx, container); !running {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("dynolog did not stop in container %s", container)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// RestartDynolog stops any running container-local dynolog and starts a fresh
// instance on a newly allocated free port.
func (m *ContainerManager) RestartDynolog(ctx context.Context, container string) (int, error) {
	if err := m.stopDynolog(ctx, container); err != nil {
		return 0, err
	}
	return m.EnsureDynolog(ctx, container)
}

// findDynologProcess reports whether a real dynolog process is running in the
// container and returns its -port when visible. It deliberately parses `ps -ef`
// instead of running `pgrep -f '<pattern>'`: the pattern text itself appears in
// the `sh -c ...` command line, so pgrep -f would match its own parent shell and
// falsely report dynolog as running.
func (m *ContainerManager) findDynologProcess(ctx context.Context, container string) (running bool, port int) {
	out, err := m.runtime.Exec(ctx, container, "sh", "-c", "ps -efww 2>/dev/null || ps -ef 2>/dev/null || true")
	if err == nil {
		for _, line := range strings.Split(string(out), "\n") {
			if strings.Contains(line, "<defunct>") {
				continue
			}
			fields := strings.Fields(line)
			// Standard `ps -ef` columns: UID PID PPID C STIME TTY TIME CMD...
			// Only accept dynolog as the executable token (field 8), never as
			// an argument inside a shell command line.
			if len(fields) < 8 || filepath.Base(fields[7]) != "dynolog" {
				continue
			}
			if match := dynologPortPattern.FindStringSubmatch(line); len(match) == 2 {
				if p, err := strconv.Atoi(match[1]); err == nil {
					port = p
				}
			}
			return true, port
		}
	}
	// Fallback for containers without ps: match the exact process name, which
	// cannot self-match the `sh -c` wrapper.
	if _, err := m.runtime.Exec(ctx, container, "sh", "-c", "pgrep -x dynolog >/dev/null 2>&1"); err == nil {
		return true, 0
	}
	return false, 0
}

func (m *ContainerManager) configuredDynologPort() int {
	if m.dynologPort > 0 {
		return m.dynologPort
	}
	return 0
}

// allocateContainerDynologPort asks the kernel inside the container network
// namespace for a free TCP port. The container may use host networking or a
// private bridge, so allocation must happen inside the container; the same
// port is then passed to dynolog -port and returned for dyno --port.
func (m *ContainerManager) allocateContainerDynologPort(ctx context.Context, container string) int {
	pythonBin, _, err := m.pythonCommand(ctx, container)
	if err != nil {
		m.logf("container %s dynolog free-port lookup: %v; falling back to %d", container, err, defaultDynologPort)
		return defaultDynologPort
	}
	const script = `import socket; s=socket.socket(socket.AF_INET, socket.SOCK_STREAM); s.bind(("0.0.0.0", 0)); print(s.getsockname()[1]); s.close()`
	out, err := m.runtime.Exec(ctx, container, pythonBin, "-c", script)
	if err != nil {
		m.logf("container %s dynolog free-port lookup: %v; falling back to %d", container, err, defaultDynologPort)
		return defaultDynologPort
	}
	port, err := strconv.Atoi(strings.TrimSpace(string(out)))
	if err != nil || port <= 0 || port > 65535 {
		m.logf("container %s dynolog free-port lookup returned %q; falling back to %d", container, strings.TrimSpace(string(out)), defaultDynologPort)
		return defaultDynologPort
	}
	return port
}

// EnsureDynolog starts the container-local dynolog collector if it is not
// already running, verifies the process stays alive, and only then returns the
// IPC port used by dyno inside the container.
func (m *ContainerManager) EnsureDynolog(ctx context.Context, container string) (int, error) {
	state, err := m.runtime.InspectState(ctx, container)
	if err != nil {
		return 0, fmt.Errorf("inspect container %s: %w", container, err)
	}
	if state != "running" {
		return 0, fmt.Errorf("container %s is not running (state=%s)", container, state)
	}
	if running, actualPort := m.findDynologProcess(ctx, container); running {
		if actualPort <= 0 {
			actualPort = m.configuredDynologPort()
			if actualPort <= 0 {
				actualPort = defaultDynologPort
			}
		}
		return actualPort, nil
	}
	if _, err := m.runtime.Exec(ctx, container, "sh", "-c", "command -v dynolog >/dev/null 2>&1"); err != nil {
		return 0, fmt.Errorf("dynolog not installed in container %s: %w", container, err)
	}
	port := m.configuredDynologPort()
	if port <= 0 {
		port = m.allocateContainerDynologPort(ctx, container)
	}
	script := fmt.Sprintf("exec dynolog --enable-ipc-monitor --certs-dir NO_CERTS -port %d >%s 2>&1", port, containerDynologLog)
	if err := m.runtime.StartDetached(ctx, container, "sh", "-c", script); err != nil {
		return 0, err
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		if running, actualPort := m.findDynologProcess(ctx, container); running {
			if actualPort <= 0 {
				actualPort = port
			}
			return actualPort, nil
		}
		if time.Now().After(deadline) {
			out, _ := m.runtime.Exec(ctx, container, "sh", "-c", "tail -n 30 "+containerDynologLog+" 2>/dev/null || true")
			detail := strings.TrimSpace(string(out))
			if detail == "" {
				detail = "process exited immediately (no log output)"
			}
			return 0, fmt.Errorf("dynolog failed to stay running in container %s: %s", container, detail)
		}
		time.Sleep(100 * time.Millisecond)
	}
}
