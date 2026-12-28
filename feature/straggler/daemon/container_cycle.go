package daemon

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/protocol"
)

// ContainerCycleRequest is a center trigger for one business container.
type ContainerCycleRequest struct {
	Business         string `json:"business"`
	Container        string `json:"container"`
	RoundToken       string `json:"round_token"`
	Iterations       int    `json:"iterations"`
	QueueIfBusy      bool   `json:"queue_if_busy"`
	ReportTimeoutSec int    `json:"report_timeout_sec"`
}

// ProfilerBundleManifest describes one container's uploaded .db bundle.
type ProfilerBundleManifest struct {
	Business   string            `json:"business"`
	Node       string            `json:"node"`
	Container  string            `json:"container"`
	RoundToken string            `json:"round_token"`
	CreatedAt  int64             `json:"created_at"`
	Files      []string          `json:"files"`
	Checksums  map[string]string `json:"checksums"`
	TotalBytes int64             `json:"total_bytes"`
}

type containerJob struct {
	inFlight bool
	current  *ContainerCycleRequest
	pending  *ContainerCycleRequest
}

type containerProfilerStatus struct {
	Business   string   `json:"business"`
	Node       string   `json:"node"`
	Container  string   `json:"container"`
	RoundToken string   `json:"round_token"`
	Status     string   `json:"status"`
	Reason     string   `json:"reason,omitempty"`
	Stage      string   `json:"stage,omitempty"`
	Files      int      `json:"files,omitempty"`
	Bytes      int64    `json:"bytes,omitempty"`
	Error      string   `json:"error,omitempty"`
	DurationMs int64    `json:"duration_ms,omitempty"`
	FileNames  []string `json:"file_names,omitempty"`
}

func sanitizePathToken(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return "unknown"
	}
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	out := b.String()
	if out == "" || out == "." || out == ".." {
		return "unknown"
	}
	return out
}

func containerProfilerDir(business, container, round string) string {
	return "/tmp/straggler_profiler/" + sanitizePathToken(business) + "/" + sanitizePathToken(container) + "/" + sanitizePathToken(round)
}

func containerDynoArgs(iterations int, profilerDir string, port int) []string {
	args := []string{"--certs-dir", "NO_CERTS"}
	if port > 0 {
		args = append(args, "--port", strconv.Itoa(port))
	}
	args = append(args,
		"nputrace",
		"--start-step", "-1",
		"--iterations", strconv.Itoa(iterations),
		"--activities", "NPU,CPU",
		"--profiler-level", "Level0",
		"--msprof-tx",
		"--export-type", "Db",
		"--log-file", profilerDir,
	)
	return args
}

func containerAnalyseCode(profilerDir string) string {
	return fmt.Sprintf("from torch_npu.profiler.profiler import analyse; analyse(profiler_path=%q, export_type=['db'])", profilerDir)
}

func (d *Daemon) triggerContainerCycle(req ContainerCycleRequest) (string, error) {
	if strings.TrimSpace(req.Business) == "" || strings.TrimSpace(req.Container) == "" {
		return "", fmt.Errorf("business and container are required")
	}
	if err := d.validateIterations(req.Iterations); err != nil {
		return "", err
	}
	key := req.Business + "|" + req.Container
	d.containersMu.Lock()
	if d.containerJobs == nil {
		d.containerJobs = make(map[string]*containerJob)
	}
	job := d.containerJobs[key]
	if job == nil {
		job = &containerJob{}
		d.containerJobs[key] = job
	}
	if job.inFlight {
		if req.QueueIfBusy {
			pending := req
			job.pending = &pending
			d.containersMu.Unlock()
			return "queued", nil
		}
		d.containersMu.Unlock()
		return "busy", fmt.Errorf("container cycle already in flight")
	}
	job.inFlight = true
	job.current = &req
	d.containersMu.Unlock()
	go d.runContainerJob(key, req)
	return "triggered", nil
}

func (d *Daemon) runContainerJob(key string, req ContainerCycleRequest) {
	d.runContainerCycle(req)
	d.containersMu.Lock()
	job := d.containerJobs[key]
	if job != nil {
		job.current = nil
		if job.pending != nil {
			next := *job.pending
			job.pending = nil
			job.current = &next
			d.containersMu.Unlock()
			go d.runContainerJob(key, next)
			return
		}
		job.inFlight = false
	}
	d.containersMu.Unlock()
}

func (d *Daemon) runContainerCycle(req ContainerCycleRequest) {
	started := time.Now()
	status := containerProfilerStatus{
		Business: req.Business, Container: req.Container, RoundToken: req.RoundToken,
		Status: "ok",
	}
	fail := func(stage, reason string, err error) {
		status.Status = "failed"
		status.Stage = stage
		status.Reason = reason
		if err != nil {
			status.Error = err.Error()
		}
		status.DurationMs = time.Since(started).Milliseconds()
		d.postContainerStatus(status)
	}
	d.mu.Lock()
	centerAddr, key, nodeID := d.centerAddr, d.matchKey, d.daemonID
	d.mu.Unlock()
	status.Node = nodeID
	if centerAddr == "" || key == "" || nodeID == "" {
		fail("collect", "daemon_not_matched", fmt.Errorf("daemon has no center match state"))
		return
	}
	ctx := context.Background()
	if d.containerMgr == nil {
		d.containerMgr = NewContainerManager(DockerRuntime{}, d.cfg.InstallCacheDir, d.logf)
	}
	if _, err := d.containerMgr.EnsureContainer(ctx, req.Container); err != nil {
		fail("install", "container_install_failed", err)
		return
	}
	port, err := d.containerMgr.EnsureDynolog(ctx, req.Container)
	if err != nil {
		fail("install", "dynolog_start_failed", err)
		return
	}
	hostBase := d.cfg.ProfilerDir
	if hostBase == "" {
		hostBase = os.TempDir()
	}
	if err := os.MkdirAll(hostBase, 0o755); err != nil {
		fail("collect", "host_temp_failed", err)
		return
	}
	hostDir, err := os.MkdirTemp(hostBase, "container-profiler-")
	if err != nil {
		fail("collect", "host_temp_failed", err)
		return
	}
	defer os.RemoveAll(hostDir)
	cDir := containerProfilerDir(req.Business, req.Container, req.RoundToken)
	defer func() {
		_, _ = d.containerMgr.runtime.Exec(ctx, req.Container, "sh", "-c", "rm -rf "+cDir)
	}()
	if _, err := d.containerMgr.runtime.Exec(ctx, req.Container, "sh", "-c", "rm -rf "+cDir+" && mkdir -p "+cDir); err != nil {
		fail("collect", "container_dir_failed", err)
		return
	}
	out, err := d.containerMgr.runtime.Exec(ctx, req.Container, append([]string{"dyno"}, containerDynoArgs(req.Iterations, cDir, port)...)...)
	if err != nil {
		fail("collect", "dyno_trigger_failed", fmt.Errorf("%w (%s)", err, strings.TrimSpace(string(out))))
		return
	}
	resp, err := parseDynoResponse(string(out))
	if err != nil {
		fail("collect", "dyno_response_failed", err)
		return
	}
	if resp.CommandStatus != "effective" || len(resp.ProcessesMatched) == 0 {
		fail("collect", "dyno_ineffective", fmt.Errorf("commandStatus=%s processesMatched=%v", resp.CommandStatus, resp.ProcessesMatched))
		return
	}
	if d.cfg.CollectWait > 0 {
		time.Sleep(d.cfg.CollectWait)
	}
	pythonBin, _, err := d.containerMgr.pythonCommand(ctx, req.Container)
	if err != nil {
		fail("analyse", "python_not_found", err)
		return
	}
	if out, err := d.containerMgr.runtime.Exec(ctx, req.Container, pythonBin, "-c", containerAnalyseCode(cDir)); err != nil {
		fail("analyse", "analyse_failed", fmt.Errorf("%w (%s)", err, strings.TrimSpace(string(out))))
		return
	}
	if err := d.containerMgr.runtime.CopyFrom(ctx, req.Container, strings.TrimSuffix(cDir, "/")+"/.", hostDir); err != nil {
		fail("copy", "docker_cp_failed", err)
		return
	}
	dbFiles := findDBs(hostDir)
	if len(dbFiles) == 0 {
		fail("analyse", "no_db_after_analyse", fmt.Errorf("no ascend_pytorch_profiler_*.db found in %s", hostDir))
		return
	}
	manifest := ProfilerBundleManifest{
		Business: req.Business, Node: nodeID, Container: req.Container,
		RoundToken: req.RoundToken, CreatedAt: time.Now().Unix(),
	}
	bundlePath, manifest, err := buildDBBundle(hostDir, dbFiles, manifest)
	if err != nil {
		fail("package", "bundle_failed", err)
		return
	}
	defer os.Remove(bundlePath)
	info, _ := os.Stat(bundlePath)
	if info != nil {
		status.Bytes = info.Size()
	}
	status.Files = len(manifest.Files)
	status.FileNames = append([]string(nil), manifest.Files...)
	if err := uploadProfilerBundle(ctx, centerAddr, key, req.Business, nodeID, req.Container, req.RoundToken, bundlePath); err != nil {
		fail("upload", "upload_failed", err)
		return
	}
	status.DurationMs = time.Since(started).Milliseconds()
	d.postContainerStatus(status)
}

func buildDBBundle(hostDir string, dbFiles []string, manifest ProfilerBundleManifest) (string, ProfilerBundleManifest, error) {
	files := make([]string, 0, len(dbFiles))
	checksums := make(map[string]string, len(dbFiles))
	var total int64
	for _, path := range dbFiles {
		rel, err := filepath.Rel(hostDir, path)
		if err != nil || strings.HasPrefix(rel, "..") || filepath.IsAbs(rel) {
			return "", manifest, fmt.Errorf("invalid db path %s", path)
		}
		rel = filepath.ToSlash(rel)
		raw, err := os.ReadFile(path)
		if err != nil {
			return "", manifest, err
		}
		sum := sha256.Sum256(raw)
		files = append(files, rel)
		checksums[rel] = hex.EncodeToString(sum[:])
		total += int64(len(raw))
	}
	manifest.Files = files
	manifest.Checksums = checksums
	manifest.TotalBytes = total
	manifestRaw, err := json.Marshal(manifest)
	if err != nil {
		return "", manifest, err
	}
	bundle, err := os.CreateTemp("", "straggler-profiler-*.tar.gz")
	if err != nil {
		return "", manifest, err
	}
	bundlePath := bundle.Name()
	gz := gzip.NewWriter(bundle)
	tw := tar.NewWriter(gz)
	writeFile := func(name string, raw []byte) error {
		hdr := &tar.Header{Name: name, Mode: 0o644, Size: int64(len(raw)), ModTime: time.Now()}
		if err := tw.WriteHeader(hdr); err != nil {
			return err
		}
		_, err := tw.Write(raw)
		return err
	}
	if err := writeFile("manifest.json", manifestRaw); err != nil {
		_ = bundle.Close()
		_ = os.Remove(bundlePath)
		return "", manifest, err
	}
	for _, path := range dbFiles {
		rel, _ := filepath.Rel(hostDir, path)
		rel = filepath.ToSlash(rel)
		raw, err := os.ReadFile(path)
		if err != nil {
			_ = bundle.Close()
			_ = os.Remove(bundlePath)
			return "", manifest, err
		}
		if err := writeFile(rel, raw); err != nil {
			_ = bundle.Close()
			_ = os.Remove(bundlePath)
			return "", manifest, err
		}
	}
	if err := tw.Close(); err != nil {
		_ = bundle.Close()
		_ = os.Remove(bundlePath)
		return "", manifest, err
	}
	if err := gz.Close(); err != nil {
		_ = bundle.Close()
		_ = os.Remove(bundlePath)
		return "", manifest, err
	}
	if err := bundle.Close(); err != nil {
		_ = os.Remove(bundlePath)
		return "", manifest, err
	}
	return bundlePath, manifest, nil
}

func uploadProfilerBundle(ctx context.Context, centerAddr, key, business, node, container, round, bundlePath string) error {
	f, err := os.Open(bundlePath)
	if err != nil {
		return err
	}
	defer f.Close()
	target := strings.TrimRight(centerAddr, "/") + "/center/profiler/upload/" +
		url.PathEscape(business) + "/" + url.PathEscape(node) + "/" +
		url.PathEscape(container) + "/" + url.PathEscape(round)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, f)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/gzip")
	req.Header.Set("X-Match-Key", key)
	protocol.Set(req.Header)
	client := &http.Client{Timeout: 5 * time.Minute}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if !protocol.Check(resp.Header) {
		return fmt.Errorf("%s", protocol.IncompatibleMessage())
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("center upload returned %d: %s", resp.StatusCode, strings.TrimSpace(string(msg)))
	}
	return nil
}

func (d *Daemon) postContainerStatus(status containerProfilerStatus) {
	d.mu.Lock()
	centerAddr, key := d.centerAddr, d.matchKey
	d.mu.Unlock()
	if centerAddr == "" || key == "" || status.Business == "" || status.Container == "" || status.RoundToken == "" {
		return
	}
	raw, err := json.Marshal(status)
	if err != nil {
		return
	}
	target := strings.TrimRight(centerAddr, "/") + "/center/profiler/report/" +
		url.PathEscape(status.Business) + "/" + url.PathEscape(status.Node) + "/" +
		url.PathEscape(status.Container) + "/" + url.PathEscape(status.RoundToken)
	req, err := http.NewRequest(http.MethodPost, target, strings.NewReader(string(raw)))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Match-Key", key)
	protocol.Set(req.Header)
	client := &http.Client{Timeout: 15 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return
	}
	_ = resp.Body.Close()
}
