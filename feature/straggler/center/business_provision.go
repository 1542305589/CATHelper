package center

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/protocol"
)

type hostContainer struct {
	Name   string `json:"name"`
	Image  string `json:"image"`
	Status string `json:"status"`
	State  string `json:"state"`
}

type hostImage struct {
	Repository string `json:"repository,omitempty"`
	Tag        string `json:"tag,omitempty"`
	Image      string `json:"image"`
	ID         string `json:"id,omitempty"`
	Size       string `json:"size,omitempty"`
}

type targetProvisionResult struct {
	OK          bool   `json:"ok"`
	NodeAddr    string `json:"node_addr"`
	Container   string `json:"container"`
	Mode        string `json:"mode,omitempty"`
	Stage       string `json:"stage,omitempty"`
	Error       string `json:"error,omitempty"`
	DynologPort int    `json:"dynolog_port,omitempty"`
	ScriptPath  string `json:"script_path,omitempty"`
	LogPath     string `json:"log_path,omitempty"`
}

func centerDaemonJSON(ctx context.Context, d *Daemon, method, path string, body any, out any, timeout time.Duration) error {
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	var rdr io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return err
		}
		rdr = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, d.BaseURL()+path, rdr)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if d.Key != "" {
		req.Header.Set("X-Match-Key", d.Key)
	}
	protocol.Set(req.Header)
	client := &http.Client{Timeout: timeout}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if !protocol.Check(resp.Header) {
		return fmt.Errorf("%s", protocol.IncompatibleMessage())
	}
	if resp.StatusCode >= 300 {
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	if out != nil && len(raw) > 0 {
		if err := json.Unmarshal(raw, out); err != nil {
			return fmt.Errorf("decode daemon response: %w", err)
		}
	}
	return nil
}

func (c *Center) handleNodeContainers(w http.ResponseWriter, r *http.Request) {
	nodeAddr := strings.TrimSpace(r.URL.Query().Get("node_addr"))
	if nodeAddr == "" {
		ip := strings.TrimSpace(r.URL.Query().Get("ip"))
		port, _ := strconv.Atoi(r.URL.Query().Get("port"))
		nodeAddr = nodeAddrFromParts(ip, port)
	}
	c.mu.Lock()
	d := c.nodes[nodeAddr]
	c.mu.Unlock()
	if d == nil {
		http.Error(w, "node not found", http.StatusNotFound)
		return
	}
	var resp struct {
		OK         bool            `json:"ok"`
		Error      string          `json:"error"`
		Containers []hostContainer `json:"containers"`
	}
	if err := centerDaemonJSON(r.Context(), d, http.MethodGet, "/daemon/host_containers", nil, &resp, 30*time.Second); err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	if !resp.OK {
		http.Error(w, resp.Error, http.StatusBadGateway)
		return
	}
	q := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("q")))
	out := make([]hostContainer, 0, len(resp.Containers))
	for _, hc := range resp.Containers {
		if q != "" && !strings.Contains(strings.ToLower(hc.Name), q) && !strings.Contains(strings.ToLower(hc.Image), q) {
			continue
		}
		out = append(out, hc)
	}
	writeJSON(w, map[string]any{"containers": out})
}

func (c *Center) handleNodeImages(w http.ResponseWriter, r *http.Request) {
	nodeAddr := strings.TrimSpace(r.URL.Query().Get("node_addr"))
	if nodeAddr == "" {
		ip := strings.TrimSpace(r.URL.Query().Get("ip"))
		port, _ := strconv.Atoi(r.URL.Query().Get("port"))
		nodeAddr = nodeAddrFromParts(ip, port)
	}
	c.mu.Lock()
	d := c.nodes[nodeAddr]
	c.mu.Unlock()
	if d == nil {
		http.Error(w, "node not found", http.StatusNotFound)
		return
	}
	var resp struct {
		OK     bool        `json:"ok"`
		Error  string      `json:"error"`
		Images []hostImage `json:"images"`
	}
	if err := centerDaemonJSON(r.Context(), d, http.MethodGet, "/daemon/host_images", nil, &resp, 30*time.Second); err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	if !resp.OK {
		http.Error(w, resp.Error, http.StatusBadGateway)
		return
	}
	q := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("q")))
	out := make([]hostImage, 0, len(resp.Images))
	for _, img := range resp.Images {
		if q != "" && !strings.Contains(strings.ToLower(img.Image), q) &&
			!strings.Contains(strings.ToLower(img.Repository), q) &&
			!strings.Contains(strings.ToLower(img.Tag), q) {
			continue
		}
		out = append(out, img)
	}
	writeJSON(w, map[string]any{"images": out})
}

func nodeAddrFromParts(ip string, port int) string {
	ip = strings.TrimSpace(ip)
	if ip == "" || port <= 0 {
		return ""
	}
	return fmt.Sprintf("%s:%d", ip, port)
}

func (c *Center) provisionBusinessTargets(ctx context.Context, targets []BusinessTarget) []targetProvisionResult {
	results := make([]targetProvisionResult, 0, len(targets))
	for _, t := range targets {
		res := targetProvisionResult{
			NodeAddr: t.NodeAddr, Container: t.Container, Mode: t.ContainerMode,
			LogPath: t.LogPath,
		}
		c.mu.Lock()
		d := c.nodes[t.NodeAddr]
		c.mu.Unlock()
		if d == nil {
			res.Stage = "node"
			res.Error = "target node not found"
			results = append(results, res)
			continue
		}
		if d.matchState != "healthy" && !d.healthy {
			res.Stage = "node"
			res.Error = "target node is not matched/healthy"
			results = append(results, res)
			continue
		}
		reqBody := map[string]any{
			"container":     t.Container,
			"mode":          t.ContainerMode,
			"image":         t.Image,
			"create_args":   t.CreateArgs,
			"start_command": t.StartCommand,
			"log_path":      t.LogPath,
		}
		var daemonRes struct {
			OK          bool   `json:"ok"`
			Stage       string `json:"stage"`
			Error       string `json:"error"`
			DynologPort int    `json:"dynolog_port"`
			ScriptPath  string `json:"script_path"`
			LogPath     string `json:"log_path"`
		}
		if err := centerDaemonJSON(ctx, d, http.MethodPost, "/daemon/container/provision", reqBody, &daemonRes, 10*time.Minute); err != nil {
			res.Stage = "request"
			res.Error = err.Error()
			results = append(results, res)
			continue
		}
		res.OK = daemonRes.OK
		res.Stage = daemonRes.Stage
		res.Error = daemonRes.Error
		res.DynologPort = daemonRes.DynologPort
		res.ScriptPath = daemonRes.ScriptPath
		if daemonRes.LogPath != "" {
			res.LogPath = daemonRes.LogPath
		}
		results = append(results, res)
	}
	return results
}

func (c *Center) handleBusinessContainerLog(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	nodeAddr := strings.TrimSpace(r.URL.Query().Get("node_addr"))
	container := strings.TrimSpace(r.URL.Query().Get("container"))
	lines, _ := strconv.Atoi(r.URL.Query().Get("lines"))
	if nodeAddr == "" || container == "" {
		http.Error(w, "node_addr and container are required", http.StatusBadRequest)
		return
	}
	c.mu.Lock()
	b := c.biz[name]
	var target *BusinessTarget
	if b != nil {
		for i := range b.Targets {
			if b.Targets[i].NodeAddr == nodeAddr && b.Targets[i].Container == container {
				t := b.Targets[i]
				target = &t
				break
			}
		}
	}
	d := c.nodes[nodeAddr]
	c.mu.Unlock()
	if b == nil {
		http.Error(w, "business not found", http.StatusNotFound)
		return
	}
	if target == nil {
		http.Error(w, "target not found", http.StatusNotFound)
		return
	}
	if d == nil {
		http.Error(w, "node not found", http.StatusNotFound)
		return
	}
	logPath := strings.TrimSpace(target.LogPath)
	if logPath == "" {
		logPath = "/tmp/straggler-" + container + ".log"
	}
	var resp struct {
		OK      bool   `json:"ok"`
		Error   string `json:"error"`
		Content string `json:"content"`
	}
	body := map[string]any{"container": container, "path": logPath, "lines": lines}
	if err := centerDaemonJSON(r.Context(), d, http.MethodPost, "/daemon/container/log", body, &resp, 30*time.Second); err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	if !resp.OK {
		http.Error(w, resp.Error, http.StatusBadGateway)
		return
	}
	writeJSON(w, map[string]any{
		"business": name, "node_addr": nodeAddr, "container": container,
		"path": logPath, "content": resp.Content,
	})
}
