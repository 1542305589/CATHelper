package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

var validContainerNamePattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]*$`)

func execCommandCombined(ctx context.Context, name string, args ...string) ([]byte, error) {
	return exec.CommandContext(ctx, name, args...).CombinedOutput()
}

// HostContainer describes one container on the host for the add-business wizard.
type HostContainer struct {
	Name   string `json:"name"`
	Image  string `json:"image"`
	Status string `json:"status"`
	State  string `json:"state"`
}

// HostContainerRuntime is implemented by runtimes that can list/create/start host containers.
type HostContainerRuntime interface {
	ListContainers(ctx context.Context) ([]HostContainer, error)
	CreateContainer(ctx context.Context, name, image string, args []string) error
	StartContainer(ctx context.Context, container string) error
}

func containerStateFromStatus(status string) string {
	s := strings.ToLower(strings.TrimSpace(status))
	switch {
	case strings.HasPrefix(s, "up"):
		return "running"
	case strings.HasPrefix(s, "exited"):
		return "exited"
	case strings.HasPrefix(s, "created"):
		return "created"
	case strings.HasPrefix(s, "paused"):
		return "paused"
	case strings.HasPrefix(s, "restarting"):
		return "restarting"
	case strings.HasPrefix(s, "dead"):
		return "dead"
	default:
		return s
	}
}

func parseDockerPSOutput(out []byte) []HostContainer {
	containers := make([]HostContainer, 0)
	for _, line := range strings.Split(string(out), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		parts := strings.Split(line, "\t")
		hc := HostContainer{}
		if len(parts) > 0 {
			hc.Name = strings.TrimSpace(parts[0])
		}
		if len(parts) > 1 {
			hc.Image = strings.TrimSpace(parts[1])
		}
		if len(parts) > 2 {
			hc.Status = strings.TrimSpace(parts[2])
		}
		hc.State = containerStateFromStatus(hc.Status)
		if hc.Name != "" {
			containers = append(containers, hc)
		}
	}
	sort.Slice(containers, func(i, j int) bool { return containers[i].Name < containers[j].Name })
	return containers
}

func (r DockerRuntime) ListContainers(ctx context.Context) ([]HostContainer, error) {
	// Docker ps does not expose .State on all supported Docker versions; derive
	// state from the supported .Status field instead.
	format := "{{.Names}}\t{{.Image}}\t{{.Status}}"
	out, err := execCommandCombined(ctx, r.dockerBin(), "ps", "-a", "--format", format)
	if err != nil {
		return nil, fmt.Errorf("docker ps: %w (%s)", err, strings.TrimSpace(string(out)))
	}
	return parseDockerPSOutput(out), nil
}

func (r DockerRuntime) CreateContainer(ctx context.Context, name, image string, args []string) error {
	cmdArgs := []string{"run", "-d", "--name", name}
	cmdArgs = append(cmdArgs, args...)
	cmdArgs = append(cmdArgs, image, "sleep", "infinity")
	out, err := execCommandCombined(ctx, r.dockerBin(), cmdArgs...)
	if err != nil {
		return fmt.Errorf("docker run %s: %w (%s)", name, err, strings.TrimSpace(string(out)))
	}
	return nil
}

func (m *ContainerManager) ListHostContainers(ctx context.Context) ([]HostContainer, error) {
	hr, ok := m.runtime.(HostContainerRuntime)
	if !ok {
		return nil, fmt.Errorf("container runtime does not support host container listing")
	}
	return hr.ListContainers(ctx)
}

func (m *ContainerManager) CreateHostContainer(ctx context.Context, name, image string, args []string) error {
	hr, ok := m.runtime.(HostContainerRuntime)
	if !ok {
		return fmt.Errorf("container runtime does not support host container creation")
	}
	return hr.CreateContainer(ctx, name, image, args)
}

func (m *ContainerManager) StartHostContainer(ctx context.Context, container string) error {
	hr, ok := m.runtime.(HostContainerRuntime)
	if !ok {
		return fmt.Errorf("container runtime does not support host container start")
	}
	return hr.StartContainer(ctx, container)
}

// HostImage describes one image on the host for the add-business wizard.
type HostImage struct {
	Repository string `json:"repository,omitempty"`
	Tag        string `json:"tag,omitempty"`
	Image      string `json:"image"`
	ID         string `json:"id,omitempty"`
	Size       string `json:"size,omitempty"`
}

// HostImageRuntime is implemented by runtimes that can list host images.
type HostImageRuntime interface {
	ListImages(ctx context.Context) ([]HostImage, error)
}

func parseDockerImagesOutput(out []byte) []HostImage {
	images := make([]HostImage, 0)
	for _, line := range strings.Split(string(out), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		parts := strings.Split(line, "\t")
		repo := ""
		tag := ""
		id := ""
		size := ""
		if len(parts) > 0 {
			repo = strings.TrimSpace(parts[0])
		}
		if len(parts) > 1 {
			tag = strings.TrimSpace(parts[1])
		}
		if len(parts) > 2 {
			id = strings.TrimSpace(parts[2])
		}
		if len(parts) > 3 {
			size = strings.TrimSpace(parts[3])
		}
		if repo == "" || repo == "<none>" || tag == "" || tag == "<none>" {
			continue
		}
		images = append(images, HostImage{
			Repository: repo, Tag: tag, Image: repo + ":" + tag, ID: id, Size: size,
		})
	}
	sort.Slice(images, func(i, j int) bool { return images[i].Image < images[j].Image })
	return images
}

func (r DockerRuntime) ListImages(ctx context.Context) ([]HostImage, error) {
	format := "{{.Repository}}\t{{.Tag}}\t{{.ID}}\t{{.Size}}"
	out, err := execCommandCombined(ctx, r.dockerBin(), "images", "--format", format)
	if err != nil {
		return nil, fmt.Errorf("docker images: %w (%s)", err, strings.TrimSpace(string(out)))
	}
	return parseDockerImagesOutput(out), nil
}

func (m *ContainerManager) ListHostImages(ctx context.Context) ([]HostImage, error) {
	hr, ok := m.runtime.(HostImageRuntime)
	if !ok {
		return nil, fmt.Errorf("container runtime does not support host image listing")
	}
	return hr.ListImages(ctx)
}

func (r DockerRuntime) StartContainer(ctx context.Context, container string) error {
	state, err := r.InspectState(ctx, container)
	if err != nil {
		return err
	}
	action := "start"
	if strings.EqualFold(strings.TrimSpace(state), "paused") {
		action = "unpause"
	}
	out, err := execCommandCombined(ctx, r.dockerBin(), action, container)
	if err != nil {
		return fmt.Errorf("docker %s %s: %w (%s)", action, container, err, strings.TrimSpace(string(out)))
	}
	return nil
}

func shellSingleQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// ProvisionContainerRequest is sent by the center when creating a business
// container: optionally create the container, always manage/install/start
// dynolog, then write and run the business startup script with a log file.
type ProvisionContainerRequest struct {
	Container    string   `json:"container"`
	Mode         string   `json:"mode,omitempty"` // existing | new
	Image        string   `json:"image,omitempty"`
	CreateArgs   []string `json:"create_args,omitempty"`
	StartCommand string   `json:"start_command,omitempty"`
	LogPath      string   `json:"log_path,omitempty"`
}

type ProvisionContainerResult struct {
	OK           bool                  `json:"ok"`
	Container    string                `json:"container"`
	Mode         string                `json:"mode,omitempty"`
	Stage        string                `json:"stage,omitempty"`
	Error        string                `json:"error,omitempty"`
	Capabilities ContainerCapabilities `json:"capabilities,omitempty"`
	DynologPort  int                   `json:"dynolog_port,omitempty"`
	ScriptPath   string                `json:"script_path,omitempty"`
	LogPath      string                `json:"log_path,omitempty"`
}

func (d *Daemon) provisionContainer(ctx context.Context, req ProvisionContainerRequest) ProvisionContainerResult {
	req.Container = strings.TrimSpace(req.Container)
	req.Mode = strings.ToLower(strings.TrimSpace(req.Mode))
	if req.Mode == "" {
		req.Mode = "existing"
	}
	res := ProvisionContainerResult{Container: req.Container, Mode: req.Mode, LogPath: strings.TrimSpace(req.LogPath)}
	fail := func(stage string, err error) ProvisionContainerResult {
		res.OK = false
		res.Stage = stage
		if err != nil {
			res.Error = err.Error()
		}
		return res
	}
	if !validContainerNamePattern.MatchString(req.Container) {
		return fail("validate", fmt.Errorf("invalid container name %q", req.Container))
	}
	if req.Mode != "existing" && req.Mode != "new" {
		return fail("validate", fmt.Errorf("mode must be existing or new"))
	}
	if d.containerMgr == nil {
		d.containerMgr = NewContainerManager(DockerRuntime{}, d.cfg.InstallCacheDir, d.logf)
	}
	if req.Mode == "new" {
		req.Image = strings.TrimSpace(req.Image)
		if req.Image == "" {
			return fail("validate", fmt.Errorf("image is required for new container"))
		}
		if err := d.containerMgr.CreateHostContainer(ctx, req.Container, req.Image, req.CreateArgs); err != nil {
			return fail("create", err)
		}
	}
	d.markManagedContainer(req.Container)
	if req.Mode == "existing" {
		state, err := d.containerMgr.runtime.InspectState(ctx, req.Container)
		if err != nil {
			return fail("start", fmt.Errorf("inspect container %s: %w", req.Container, err))
		}
		state = strings.ToLower(strings.TrimSpace(state))
		if state != "running" {
			if err := d.containerMgr.StartHostContainer(ctx, req.Container); err != nil {
				caps := ContainerCapabilities{Container: req.Container, ContainerStatus: state, Checked: true, Ready: false, Error: err.Error()}
				d.containersMu.Lock()
				d.containers[req.Container] = caps
				d.containersMu.Unlock()
				res.Capabilities = caps
				return fail("start", err)
			}
		}
	}
	caps, err := d.containerMgr.EnsureContainer(ctx, req.Container)
	if err != nil {
		caps.Container = req.Container
		caps.Checked = true
		caps.Ready = false
		caps.Error = err.Error()
		d.containersMu.Lock()
		d.containers[req.Container] = caps
		d.containersMu.Unlock()
		res.Capabilities = caps
		return fail("install", err)
	}
	port, err := d.containerMgr.EnsureDynolog(ctx, req.Container)
	if err != nil {
		caps.Container = req.Container
		caps.DynologPort = port
		caps.Checked = true
		caps.Ready = false
		caps.Error = err.Error()
		d.containersMu.Lock()
		d.containers[req.Container] = caps
		d.containersMu.Unlock()
		res.Capabilities = caps
		res.DynologPort = port
		return fail("dynolog", err)
	}
	caps.Container = req.Container
	caps.DynologPort = port
	caps.Checked = true
	caps.Ready = caps.DynoOK && caps.DynologOK && caps.MsmonitorOK && port > 0
	caps.Error = ""
	d.containersMu.Lock()
	d.containers[req.Container] = caps
	d.containersMu.Unlock()
	res.Capabilities = caps
	res.DynologPort = port

	startCmd := strings.TrimSpace(req.StartCommand)
	logPath := strings.TrimSpace(req.LogPath)
	if startCmd == "" {
		return fail("validate", fmt.Errorf("start_command is required"))
	}
	if logPath == "" || !strings.HasPrefix(logPath, "/") || strings.ContainsAny(logPath, "\n\r\x00") {
		return fail("validate", fmt.Errorf("log_path must be an absolute container path"))
	}
	scriptPath := "/tmp/straggler-start-" + sanitizePathToken(req.Container) + ".sh"
	tmp, err := os.CreateTemp("", "straggler-start-*.sh")
	if err != nil {
		return fail("script", err)
	}
	tmpPath := tmp.Name()
	defer os.Remove(tmpPath)
	if _, err := tmp.WriteString("#!/bin/bash\n" + startCmd + "\n"); err != nil {
		_ = tmp.Close()
		return fail("script", err)
	}
	if err := tmp.Close(); err != nil {
		return fail("script", err)
	}
	if err := d.containerMgr.runtime.CopyTo(ctx, tmpPath, req.Container, scriptPath); err != nil {
		return fail("script", err)
	}
	prep := fmt.Sprintf("mkdir -p %s && chmod +x %s", shellSingleQuote(filepath.Dir(logPath)), shellSingleQuote(scriptPath))
	if _, err := d.containerMgr.runtime.Exec(ctx, req.Container, "sh", "-c", prep); err != nil {
		return fail("script", err)
	}
	// Use a login shell so container environment hooks such as
	// /etc/profile.d/ascend.sh are sourced before the business command runs.
	run := fmt.Sprintf("nohup bash -lc %s > %s 2>&1 < /dev/null &", shellSingleQuote(scriptPath), shellSingleQuote(logPath))
	if err := d.containerMgr.runtime.StartDetached(ctx, req.Container, "sh", "-c", run); err != nil {
		return fail("start", err)
	}
	res.OK = true
	res.ScriptPath = scriptPath
	res.LogPath = logPath
	return res
}

func (d *Daemon) readContainerLog(ctx context.Context, container, logPath string, lines int) (string, error) {
	container = strings.TrimSpace(container)
	logPath = strings.TrimSpace(logPath)
	if !validContainerNamePattern.MatchString(container) {
		return "", fmt.Errorf("invalid container name %q", container)
	}
	if logPath == "" || !strings.HasPrefix(logPath, "/") || strings.ContainsAny(logPath, "\n\r\x00") {
		return "", fmt.Errorf("log_path must be an absolute container path")
	}
	if lines <= 0 {
		lines = 200
	}
	if lines > 2000 {
		lines = 2000
	}
	if d.containerMgr == nil {
		d.containerMgr = NewContainerManager(DockerRuntime{}, d.cfg.InstallCacheDir, d.logf)
	}
	out, err := d.containerMgr.runtime.Exec(ctx, container, "sh", "-c", fmt.Sprintf("tail -n %d %s 2>&1", lines, shellSingleQuote(logPath)))
	if err != nil {
		return string(out), err
	}
	return string(out), nil
}

func (d *Daemon) handleDaemonHostContainers(w http.ResponseWriter, r *http.Request) {
	if !d.requireManagedKey(w, r) {
		return
	}
	if d.containerMgr == nil {
		d.containerMgr = NewContainerManager(DockerRuntime{}, d.cfg.InstallCacheDir, d.logf)
	}
	list, err := d.containerMgr.ListHostContainers(r.Context())
	if err != nil {
		writeJSON(w, map[string]any{"ok": false, "error": err.Error(), "containers": []HostContainer{}})
		return
	}
	writeJSON(w, map[string]any{"ok": true, "containers": list})
}

func (d *Daemon) handleDaemonHostImages(w http.ResponseWriter, r *http.Request) {
	if !d.requireManagedKey(w, r) {
		return
	}
	if d.containerMgr == nil {
		d.containerMgr = NewContainerManager(DockerRuntime{}, d.cfg.InstallCacheDir, d.logf)
	}
	list, err := d.containerMgr.ListHostImages(r.Context())
	if err != nil {
		writeJSON(w, map[string]any{"ok": false, "error": err.Error(), "images": []HostImage{}})
		return
	}
	writeJSON(w, map[string]any{"ok": true, "images": list})
}

func (d *Daemon) handleDaemonContainerProvision(w http.ResponseWriter, r *http.Request) {
	if !d.requireManagedKey(w, r) {
		return
	}
	var req ProvisionContainerRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, `invalid body: {"container","mode","image","create_args","start_command","log_path"}`, http.StatusBadRequest)
		return
	}
	res := d.provisionContainer(r.Context(), req)
	writeJSON(w, res)
}

func (d *Daemon) handleDaemonContainerLog(w http.ResponseWriter, r *http.Request) {
	if !d.requireManagedKey(w, r) {
		return
	}
	var req struct {
		Container string `json:"container"`
		Path      string `json:"path"`
		Lines     int    `json:"lines"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, `invalid body: {"container","path","lines"}`, http.StatusBadRequest)
		return
	}
	content, err := d.readContainerLog(r.Context(), req.Container, req.Path, req.Lines)
	if err != nil {
		writeJSON(w, map[string]any{"ok": false, "error": err.Error(), "content": content})
		return
	}
	writeJSON(w, map[string]any{"ok": true, "content": content})
}
