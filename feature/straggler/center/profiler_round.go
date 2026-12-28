package center

import (
	"archive/tar"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const maxProfilerBundleBytes = int64(4) << 30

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

type ProfilerTargetState struct {
	NodeAddr  string    `json:"node_addr"`
	Container string    `json:"container"`
	Status    string    `json:"status"`
	Reason    string    `json:"reason,omitempty"`
	Stage     string    `json:"stage,omitempty"`
	Error     string    `json:"error,omitempty"`
	Uploaded  bool      `json:"uploaded"`
	Files     int       `json:"files,omitempty"`
	Bytes     int64     `json:"bytes,omitempty"`
	UpdatedAt time.Time `json:"updated_at"`
}

type ProfilerRound struct {
	Business  string
	Token     string
	StartedAt time.Time
	Targets   map[string]*ProfilerTargetState
}

func profilerTargetKey(node, container string) string { return node + "|" + container }

func profilerRoundKey(business, token string) string { return business + "|" + token }

func (c *Center) profilerRawDir(business, token string) string {
	return filepath.Join(c.cfg.DataDir, business, token, "raw")
}

// cleanupStaleProfilerRawDirs removes raw profiler upload directories left by
// a previous center process (crash or restart during an in-flight round).
// Round token directories are all digits; result directories use
// YYYYMMDD-HHMMSS timestamps and are never touched.
func (c *Center) cleanupStaleProfilerRawDirs() {
	bizDirs, err := os.ReadDir(c.cfg.DataDir)
	if err != nil {
		return
	}
	for _, biz := range bizDirs {
		if !biz.IsDir() {
			continue
		}
		bizPath := filepath.Join(c.cfg.DataDir, biz.Name())
		roundDirs, err := os.ReadDir(bizPath)
		if err != nil {
			continue
		}
		for _, rd := range roundDirs {
			if !rd.IsDir() || !allDigits(rd.Name()) {
				continue
			}
			roundPath := filepath.Join(bizPath, rd.Name())
			if _, err := os.Stat(filepath.Join(roundPath, "raw")); err != nil {
				continue
			}
			if err := os.RemoveAll(roundPath); err != nil {
				c.logf("cleanup stale profiler raw dir %s: %v", roundPath, err)
			}
		}
	}
}

func allDigits(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

func (c *Center) ensureProfilerRoundLocked(business, token string, targets []BusinessTarget, startedAt time.Time) *ProfilerRound {
	if c.profilerRounds == nil {
		c.profilerRounds = make(map[string]*ProfilerRound)
	}
	key := profilerRoundKey(business, token)
	r := c.profilerRounds[key]
	if r == nil {
		r = &ProfilerRound{Business: business, Token: token, StartedAt: startedAt, Targets: make(map[string]*ProfilerTargetState)}
		c.profilerRounds[key] = r
	}
	for _, t := range targets {
		k := profilerTargetKey(t.NodeAddr, t.Container)
		if r.Targets[k] == nil {
			r.Targets[k] = &ProfilerTargetState{NodeAddr: t.NodeAddr, Container: t.Container, Status: "pending"}
		}
	}
	return r
}

// profilerTargetAuth validates node-key auth and that (business,node,container)
// is a declared business target.
func (c *Center) profilerTargetAuth(business, node, container, key string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	b := c.biz[business]
	if b == nil {
		return false
	}
	found := false
	for _, t := range b.Targets {
		if t.NodeAddr == node && t.Container == container {
			found = true
			break
		}
	}
	if !found {
		return false
	}
	d := c.nodes[node]
	return d != nil && d.Key != "" && d.Key == key
}

func safeBundlePath(name string) (string, error) {
	name = filepath.ToSlash(strings.TrimSpace(name))
	if name == "" || strings.HasPrefix(name, "/") || strings.Contains(name, "..") {
		return "", fmt.Errorf("unsafe bundle path %q", name)
	}
	clean := filepath.ToSlash(filepath.Clean(name))
	if clean == "." || strings.HasPrefix(clean, "../") || clean == ".." {
		return "", fmt.Errorf("unsafe bundle path %q", name)
	}
	return clean, nil
}

func extractProfilerBundle(bundlePath, targetDir string) (ProfilerBundleManifest, error) {
	var manifest ProfilerBundleManifest
	f, err := os.Open(bundlePath)
	if err != nil {
		return manifest, err
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		return manifest, fmt.Errorf("open gzip: %w", err)
	}
	defer gz.Close()
	tr := tar.NewReader(gz)
	tmpDir := targetDir + ".tmp-" + strconv.FormatInt(time.Now().UnixNano(), 10)
	if err := os.MkdirAll(tmpDir, 0o755); err != nil {
		return manifest, err
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.RemoveAll(tmpDir)
		}
	}()
	manifestSeen := false
	seenFiles := make(map[string]bool)
	dbCount := 0
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return manifest, fmt.Errorf("read tar: %w", err)
		}
		if hdr.Typeflag != tar.TypeReg && hdr.Typeflag != tar.TypeRegA {
			continue
		}
		name, err := safeBundlePath(hdr.Name)
		if err != nil {
			return manifest, err
		}
		if name == "manifest.json" {
			raw, err := io.ReadAll(io.LimitReader(tr, 1<<20))
			if err != nil {
				return manifest, err
			}
			if err := json.Unmarshal(raw, &manifest); err != nil {
				return manifest, fmt.Errorf("decode manifest: %w", err)
			}
			manifestSeen = true
			continue
		}
		if !manifestSeen {
			return manifest, fmt.Errorf("bundle manifest.json must be first")
		}
		if !manifestFileListed(manifest, name) {
			return manifest, fmt.Errorf("file %q not listed in manifest", name)
		}
		dst := filepath.Join(tmpDir, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			return manifest, err
		}
		out, err := os.Create(dst)
		if err != nil {
			return manifest, err
		}
		h := sha256.New()
		n, copyErr := io.Copy(io.MultiWriter(out, h), tr)
		closeErr := out.Close()
		if copyErr != nil {
			return manifest, copyErr
		}
		if closeErr != nil {
			return manifest, closeErr
		}
		if want := manifest.Checksums[name]; want == "" || want != hex.EncodeToString(h.Sum(nil)) {
			return manifest, fmt.Errorf("checksum mismatch for %q", name)
		}
		if n > 0 {
			manifest.TotalBytes += 0
		}
		seenFiles[name] = true
		if strings.HasSuffix(strings.ToLower(name), ".db") {
			dbCount++
		}
	}
	if !manifestSeen {
		return manifest, fmt.Errorf("bundle manifest.json missing")
	}
	if dbCount == 0 {
		return manifest, fmt.Errorf("bundle has no .db files")
	}
	for _, name := range manifest.Files {
		if !seenFiles[name] {
			return manifest, fmt.Errorf("bundle missing manifest file %q", name)
		}
	}
	_ = os.RemoveAll(targetDir)
	if err := os.MkdirAll(filepath.Dir(targetDir), 0o755); err != nil {
		return manifest, err
	}
	if err := os.Rename(tmpDir, targetDir); err != nil {
		return manifest, err
	}
	cleanup = false
	return manifest, nil
}

func manifestFileListed(m ProfilerBundleManifest, name string) bool {
	for _, f := range m.Files {
		if f == name {
			return true
		}
	}
	return false
}

func (c *Center) handleProfilerUpload(w http.ResponseWriter, r *http.Request) {
	business := r.PathValue("business")
	node := r.PathValue("node")
	container := r.PathValue("container")
	roundToken := r.PathValue("round")
	if !c.profilerTargetAuth(business, node, container, r.Header.Get("X-Match-Key")) {
		http.Error(w, "daemon not authorized for business target", http.StatusForbidden)
		return
	}
	rawDir := c.profilerRawDir(business, roundToken)
	targetDir := filepath.Join(rawDir, sanitizeCenterPath(node), sanitizeCenterPath(container))
	if err := os.MkdirAll(filepath.Dir(targetDir), 0o755); err != nil {
		http.Error(w, "prepare upload dir: "+err.Error(), http.StatusInternalServerError)
		return
	}
	tmpFile, err := os.CreateTemp(filepath.Dir(targetDir), "upload-*.tar.gz")
	if err != nil {
		http.Error(w, "create upload temp: "+err.Error(), http.StatusInternalServerError)
		return
	}
	tmpPath := tmpFile.Name()
	defer os.Remove(tmpPath)
	written, err := io.Copy(tmpFile, io.LimitReader(r.Body, maxProfilerBundleBytes+1))
	closeErr := tmpFile.Close()
	if err != nil {
		http.Error(w, "read upload: "+err.Error(), http.StatusBadRequest)
		return
	}
	if closeErr != nil {
		http.Error(w, "save upload: "+closeErr.Error(), http.StatusInternalServerError)
		return
	}
	if written > maxProfilerBundleBytes {
		http.Error(w, "profiler bundle too large", http.StatusRequestEntityTooLarge)
		return
	}
	manifest, err := extractProfilerBundle(tmpPath, targetDir)
	if err != nil {
		http.Error(w, "invalid profiler bundle: "+err.Error(), http.StatusBadRequest)
		return
	}
	if manifest.Business != business || manifest.Node != node || manifest.Container != container || manifest.RoundToken != roundToken {
		http.Error(w, "manifest identity mismatch", http.StatusBadRequest)
		return
	}
	c.mu.Lock()
	b := c.biz[business]
	var targets []BusinessTarget
	if b != nil {
		targets = append(targets, b.Targets...)
	}
	round := c.ensureProfilerRoundLocked(business, roundToken, targets, time.Now())
	state := round.Targets[profilerTargetKey(node, container)]
	if state == nil {
		state = &ProfilerTargetState{NodeAddr: node, Container: container}
		round.Targets[profilerTargetKey(node, container)] = state
	}
	state.Uploaded = true
	state.Files = len(manifest.Files)
	state.Bytes = written
	state.UpdatedAt = time.Now()
	c.mu.Unlock()
	writeJSON(w, map[string]any{"status": "ok", "files": len(manifest.Files), "bytes": written})
}

func (c *Center) handleProfilerReport(w http.ResponseWriter, r *http.Request) {
	business := r.PathValue("business")
	node := r.PathValue("node")
	container := r.PathValue("container")
	roundToken := r.PathValue("round")
	if !c.profilerTargetAuth(business, node, container, r.Header.Get("X-Match-Key")) {
		http.Error(w, "daemon not authorized for business target", http.StatusForbidden)
		return
	}
	var report struct {
		Status string `json:"status"`
		Reason string `json:"reason"`
		Stage  string `json:"stage"`
		Error  string `json:"error"`
		Files  int    `json:"files"`
		Bytes  int64  `json:"bytes"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&report); err != nil {
		http.Error(w, "invalid profiler report", http.StatusBadRequest)
		return
	}
	if report.Status == "" {
		http.Error(w, "status is required", http.StatusBadRequest)
		return
	}
	c.mu.Lock()
	b := c.biz[business]
	var targets []BusinessTarget
	if b != nil {
		targets = append(targets, b.Targets...)
	}
	round := c.ensureProfilerRoundLocked(business, roundToken, targets, time.Now())
	state := round.Targets[profilerTargetKey(node, container)]
	if state == nil {
		state = &ProfilerTargetState{NodeAddr: node, Container: container}
		round.Targets[profilerTargetKey(node, container)] = state
	}
	state.Status = report.Status
	state.Reason = report.Reason
	state.Stage = report.Stage
	state.Error = report.Error
	if report.Files > 0 {
		state.Files = report.Files
	}
	if report.Bytes > 0 {
		state.Bytes = report.Bytes
	}
	state.UpdatedAt = time.Now()
	c.mu.Unlock()
	writeJSON(w, map[string]string{"status": "ok"})
}

func sanitizeCenterPath(s string) string {
	s = strings.TrimSpace(s)
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	if b.Len() == 0 || b.String() == "." || b.String() == ".." {
		return "unknown"
	}
	return b.String()
}

func (c *Center) triggerTargetBusinessMode(b *Business, reschedule bool, reason string, triggerAt time.Time) bool {
	c.mu.Lock()
	if b.triggering {
		b.pendingRound = true
		b.pendingReason = mergeTriggerReason(b.pendingReason, reason)
		b.queueIfBusyNext = true
		if b.NextTrigger.IsZero() || b.NextTrigger.After(time.Now()) {
			b.NextTrigger = time.Now()
		}
		c.save()
		c.mu.Unlock()
		return true
	}
	b.triggering = true
	b.lastTriggerReason = reason
	token := strconv.FormatInt(triggerAt.UnixNano(), 10)
	b.pendingToken = token
	iterations := businessIterations(b)
	targets := append([]BusinessTarget(nil), b.Targets...)
	round := c.ensureProfilerRoundLocked(b.Name, token, targets, triggerAt)
	type nodeJob struct {
		target BusinessTarget
		node   *Daemon
	}
	var jobs []nodeJob
	var nodes []*Daemon
	for _, t := range targets {
		if d := c.nodes[t.NodeAddr]; d != nil {
			jobs = append(jobs, nodeJob{target: t, node: d})
			nodes = append(nodes, d)
		}
	}
	timeoutSec := c.reportTimeoutLocked(b, nodes)
	if b.progress == nil {
		b.progress = newProgressLog()
	}
	prog := b.progress
	prog.begin(b.CyclesTotal+b.CyclesFailed+1, triggerAt)
	c.mu.Unlock()

	targetLabels := make([]string, 0, len(targets))
	for _, t := range targets {
		targetLabels = append(targetLabels, t.NodeAddr+"/"+t.Container)
	}
	prog.step("业务 %s 检测开始（%d 个目标容器，原因=%s）", b.Name, len(targets), reason)
	prog.step("触发目标容器: %s", strings.Join(targetLabels, ", "))
	prog.step("等待目标容器采集并上传 .db（超时 %ds）", timeoutSec)
	for _, job := range jobs {
		go c.triggerTargetDaemon(b.Name, job.node, job.target, token, iterations, timeoutSec)
	}
	go c.waitProfilerTargetRound(b, round, triggerAt, timeoutSec, iterations, reschedule)
	return false
}

func (c *Center) businessProgress(name string) *progressLog {
	c.mu.Lock()
	defer c.mu.Unlock()
	if b := c.biz[name]; b != nil {
		return b.progress
	}
	return nil
}

func (c *Center) triggerTargetDaemon(business string, d *Daemon, target BusinessTarget, token string, iterations, timeoutSec int) {
	label := target.NodeAddr + "/" + target.Container
	prog := c.businessProgress(business)
	if d == nil || d.Key == "" {
		if prog != nil {
			prog.step("触发失败: %s (daemon not matched)", label)
		}
		c.markProfilerTargetFailed(business, token, target, "trigger_failed", "daemon_not_matched", fmt.Errorf("daemon not matched"))
		return
	}
	body := map[string]any{
		"business":           business,
		"container":          target.Container,
		"round_token":        token,
		"iterations":         iterations,
		"queue_if_busy":      false,
		"report_timeout_sec": timeoutSec,
	}
	if prog != nil {
		prog.step("发送采集请求: %s", label)
	}
	if _, err := doJSON(http.MethodPost, d.BaseURL()+"/daemon/trigger", body, d.Key); err != nil {
		if prog != nil {
			prog.step("触发失败: %s: %v", label, err)
		}
		c.markProfilerTargetFailed(business, token, target, "trigger_failed", "http_failed", err)
		return
	}
	if prog != nil {
		prog.step("已接收采集请求: %s", label)
	}
}

func (c *Center) markProfilerTargetFailed(business, token string, target BusinessTarget, status, stage string, cause error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	round := c.profilerRounds[profilerRoundKey(business, token)]
	if round == nil {
		return
	}
	key := profilerTargetKey(target.NodeAddr, target.Container)
	st := round.Targets[key]
	if st == nil {
		st = &ProfilerTargetState{NodeAddr: target.NodeAddr, Container: target.Container}
		round.Targets[key] = st
	}
	st.Status = status
	st.Reason = stage
	if cause != nil {
		st.Error = cause.Error()
	}
	st.UpdatedAt = time.Now()
}

func profilerTargetTerminal(st *ProfilerTargetState) bool {
	if st == nil {
		return false
	}
	switch st.Status {
	case "failed", "busy", "paused", "trigger_failed":
		return true
	case "ok":
		return st.Uploaded
	}
	return false
}
