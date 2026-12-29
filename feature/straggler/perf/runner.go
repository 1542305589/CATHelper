package perf

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
)

//go:embed perf_node.py
var perfNodePy []byte

//go:embed d2d_hbm_read_aiv.cpp
var d2dHbmReadAivCpp []byte

//go:embed d2d_hbm_read_aic.cpp
var d2dHbmReadAicCpp []byte

// DetectEnv inspects the local node tools, NPU topology, and CATMonitor health.
func DetectEnv(ctx context.Context, snapshotDir string) NodeInfo {
	host, _ := os.Hostname()
	info := NodeInfo{
		Hostname:   host,
		Tools:      map[string]bool{},
		RoceIPs:    map[int]string{},
		Device:     -1,
		PeerDevice: -1,
		RoceDev:    -1,
	}
	for _, name := range []string{"python3", "hccn_tool", "npu-smi", "mpirun"} {
		info.Tools[name] = toolAvailable(name)
	}
	npuCount := 0
	if info.Tools["npu-smi"] {
		out := runOutput(ctx, 5*time.Second, "npu-smi", "info")
		info.FreeDevices, info.ChipCount, npuCount = parseNpuSmiFree(out)
		listOut := runOutput(ctx, 5*time.Second, "npu-smi", "info", "-l")
		if m := totalNpuRe.FindStringSubmatch(listOut); len(m) == 2 {
			npuCount, _ = strconv.Atoi(m[1])
		}
		if cc := parseChipCount(listOut); cc > 0 {
			info.ChipCount = cc
		}
		if info.ChipCount == 0 {
			for _, npu := range info.FreeDevices {
				common := runOutput(ctx, 5*time.Second, "npu-smi", "info", "-t", "common", "-i", strconv.Itoa(npu))
				if cc := parseChipCount(common); cc > 0 {
					info.ChipCount = cc
					break
				}
			}
		}
		if info.ChipCount == 0 {
			info.ChipCount = 1
		}
		if npuCount <= 0 {
			npuCount = 8
		}
		info.DeviceCount = npuCount * info.ChipCount
	}
	// Visible logical devices: ASCEND_RT_VISIBLE_DEVICES overrides physical ids.
	// Default scope is ALL logical devices on the node (free and occupied).
	if vis := parseVisibleDevices(os.Getenv("ASCEND_RT_VISIBLE_DEVICES")); len(vis) > 0 {
		info.Devices = make([]int, len(vis))
		for i := range vis {
			info.Devices[i] = i
		}
		info.DeviceCount = len(vis)
	} else {
		for d := 0; d < info.DeviceCount; d++ {
			info.Devices = append(info.Devices, d)
		}
	}
	if len(info.Devices) > 0 {
		info.Device = info.Devices[0]
		info.PeerDevice = peerFor(info.Device, info.Devices, info.ChipCount)
		info.RoceDev = info.Device
	}
	if info.Device < 0 {
		info.Device = 0
		info.PeerDevice = 1
		info.RoceDev = 0
	}
	if info.Tools["hccn_tool"] {
		maxDev := info.DeviceCount
		if maxDev <= 0 {
			maxDev = 8
		}
		for d := 0; d < maxDev; d++ {
			ip := hccnIP(ctx, d)
			if ip != "" {
				info.RoceIPs[d] = ip
			}
		}
		if ip, ok := info.RoceIPs[info.RoceDev]; ok {
			info.RoceIP = ip
		} else if ip, ok := info.RoceIPs[info.Device]; ok {
			info.RoceDev = info.Device
			info.RoceIP = ip
		}
	}
	info.Health = EvaluateHealth(snapshotDir)
	if info.Health != nil && info.Health.ChipsPerCard > 0 {
		info.ChipsPerCard = info.Health.ChipsPerCard
		info.Platform = info.Health.Platform
	} else if info.Tools["npu-smi"] && info.ChipCount > 0 {
		// Fallback when the CATMonitor snapshot is unavailable: npu-smi's
		// per-card Chip Count is the same stride used by PR #10.
		info.ChipsPerCard = info.ChipCount
		if info.ChipCount == 1 {
			info.Platform = "A2"
		} else if info.ChipCount == 2 {
			info.Platform = "A3"
		}
	}
	return info
}

func toolAvailable(name string) bool {
	if _, err := exec.LookPath(name); err == nil {
		return true
	}
	fallbacks := map[string][]string{
		"mpirun": {"/usr/local/mpich-4.1.3/bin/mpirun"},
	}
	for _, p := range fallbacks[name] {
		if st, err := os.Stat(p); err == nil && !st.IsDir() {
			return true
		}
	}
	return false
}

func parseVisibleDevices(s string) []int {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil
	}
	out := []int{}
	for _, p := range strings.Split(s, ",") {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		if n, err := strconv.Atoi(p); err == nil {
			out = append(out, n)
		}
	}
	return out
}

// peerFor returns the default cross-device peer for dev.
func peerFor(dev int, devices []int, chipCount int) int {
	if chipCount == 2 {
		sibling := dev ^ 1
		for _, d := range devices {
			if d == sibling {
				return sibling
			}
		}
	}
	for i, d := range devices {
		if d == dev && len(devices) > 1 {
			return devices[(i+1)%len(devices)]
		}
	}
	return dev
}

func runOutput(ctx context.Context, timeout time.Duration, name string, args ...string) string {
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	cmd := exec.CommandContext(cctx, name, args...)
	var buf bytes.Buffer
	cmd.Stdout = &buf
	cmd.Stderr = &buf
	_ = cmd.Run()
	return buf.String()
}

var freeNpuRe = regexp.MustCompile(`No running processes found in NPU\s+(\d+)`)
var chipCountRe = regexp.MustCompile(`Chip Count\s*:\s*(\d+)`)
var totalNpuRe = regexp.MustCompile(`Total Count\s*:\s*(\d+)`)

func parseNpuSmiFree(out string) (free []int, chipCount int, deviceCount int) {
	seen := map[int]bool{}
	for _, m := range freeNpuRe.FindAllStringSubmatch(out, -1) {
		if n, err := strconv.Atoi(m[1]); err == nil && !seen[n] {
			seen[n] = true
			free = append(free, n)
		}
	}
	if m := chipCountRe.FindStringSubmatch(out); len(m) == 2 {
		chipCount, _ = strconv.Atoi(m[1])
	}
	if m := totalNpuRe.FindStringSubmatch(out); len(m) == 2 {
		if n, err := strconv.Atoi(m[1]); err == nil {
			deviceCount = n
		}
	}
	return
}

func parseChipCount(out string) int {
	if m := chipCountRe.FindStringSubmatch(out); len(m) == 2 {
		n, _ := strconv.Atoi(m[1])
		return n
	}
	return 0
}

var ipaddrRe = regexp.MustCompile(`ipaddr:([0-9a-fA-F:.]+)`)

func hccnIP(ctx context.Context, dev int) string {
	out := runOutput(ctx, 5*time.Second, "hccn_tool", "-i", strconv.Itoa(dev), "-ip", "-g")
	if m := ipaddrRe.FindStringSubmatch(out); len(m) == 2 {
		return m[1]
	}
	return ""
}

// RunNodeTests executes the requested tests on this node.
func RunNodeTests(ctx context.Context, cfg NodeConfig) NodeResult {
	start := time.Now()
	cfg = cfg.Normalized()
	host, _ := os.Hostname()
	out := NodeResult{
		Hostname:  host,
		Node:      host,
		StartedAt: start,
	}
	info := DetectEnv(ctx, cfg.SnapshotDir)
	if cfg.Device >= 0 {
		cfg.Devices = []int{cfg.Device}
		if cfg.PeerDevice < 0 {
			cfg.PeerDevice = peerFor(cfg.Device, info.Devices, info.ChipCount)
		}
	} else if len(cfg.Devices) == 0 {
		cfg.Devices = info.Devices
	}
	if len(cfg.Devices) == 0 {
		cfg.Devices = []int{0}
	}
	if cfg.ChipCount == 0 {
		cfg.ChipCount = info.ChipCount
	}
	if cfg.DeviceCount == 0 {
		cfg.DeviceCount = info.DeviceCount
	}
	if cfg.RoceDev < 0 {
		cfg.RoceDev = info.RoceDev
	}
	if cfg.PeerMap == nil {
		cfg.PeerMap = map[int]int{}
	}
	for _, d := range cfg.Devices {
		if _, ok := cfg.PeerMap[d]; ok {
			continue
		}
		if cfg.PeerDevice >= 0 && len(cfg.Devices) == 1 {
			cfg.PeerMap[d] = cfg.PeerDevice
		} else {
			cfg.PeerMap[d] = peerFor(d, cfg.Devices, cfg.ChipCount)
		}
	}
	out.Devices = cfg.Devices
	out.Device = cfg.Devices[0]
	if p := cfg.PeerMap[out.Device]; p != out.Device {
		out.PeerDevice = p
	} else {
		out.PeerDevice = -1
	}
	cfg.Device = out.Device
	cfg.PeerDevice = out.PeerDevice
	if !cfg.RoceRoleOK() {
		cfg.RoceRole = ""
	}
	preSkipped := make([]TestResult, 0)
	if len(cfg.Tests) > 0 && info.Platform != "A3" {
		filtered := make([]string, 0, len(cfg.Tests))
		for _, tid := range cfg.Tests {
			if tid == "hccs_cross" {
				def, _ := TestByID(tid)
				name := def.Name
				if name == "" {
					name = tid
				}
				platform := info.Platform
				if platform == "" {
					platform = "unknown"
				}
				preSkipped = append(preSkipped, TestResult{
					ID: tid, Name: name, Category: def.Category,
					Component: def.Component, DataSource: def.DataSource,
					Status: "skipped", Device: -1, PeerDevice: -1,
					Error: "health: hccs_cross only supported on A3 (platform=" + platform + ")",
				})
				continue
			}
			filtered = append(filtered, tid)
		}
		cfg.Tests = filtered
		if len(cfg.Tests) == 0 {
			out.Tests = preSkipped
			out.FinishedAt = time.Now()
			out.DurationMs = time.Since(start).Milliseconds()
			return out
		}
	}
	dir, err := os.MkdirTemp("", "cathelper_perf_*")
	if err != nil {
		out.Error = err.Error()
		out.FinishedAt = time.Now()
		out.DurationMs = time.Since(start).Milliseconds()
		return out
	}
	defer os.RemoveAll(dir)
	scriptPath := filepath.Join(dir, "perf_node.py")
	cfgPath := filepath.Join(dir, "config.json")
	outPath := filepath.Join(dir, "result.json")
	if err := os.WriteFile(scriptPath, perfNodePy, 0o755); err != nil {
		out.Error = err.Error()
		out.FinishedAt = time.Now()
		out.DurationMs = time.Since(start).Milliseconds()
		return out
	}
	if err := os.WriteFile(filepath.Join(dir, "d2d_hbm_read_aiv.cpp"), d2dHbmReadAivCpp, 0o644); err != nil {
		out.Error = err.Error()
		out.FinishedAt = time.Now()
		out.DurationMs = time.Since(start).Milliseconds()
		return out
	}
	if err := os.WriteFile(filepath.Join(dir, "d2d_hbm_read_aic.cpp"), d2dHbmReadAicCpp, 0o644); err != nil {
		out.Error = err.Error()
		out.FinishedAt = time.Now()
		out.DurationMs = time.Since(start).Milliseconds()
		return out
	}
	payload := map[string]any{
		"config":  cfg,
		"tests":   cfg.Tests,
		"catalog": Catalog,
	}
	raw, _ := json.MarshalIndent(payload, "", "  ")
	if err := os.WriteFile(cfgPath, raw, 0o644); err != nil {
		out.Error = err.Error()
		out.FinishedAt = time.Now()
		out.DurationMs = time.Since(start).Milliseconds()
		return out
	}
	timeout := time.Duration(cfg.TimeoutSec) * time.Second
	if timeout <= 0 {
		timeout = 1200 * time.Second
	}
	if cfg.RoceRole != "" && cfg.RoceDuration > 0 {
		// leave room for server + client pair and command startup
		timeout = time.Duration(cfg.RoceDuration+25) * time.Second
	}
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	cmd := exec.CommandContext(cctx, "python3", scriptPath, "--config", cfgPath, "--out", outPath)
	// Put python3 and its child test processes in one process group (Unix) so
	// cancelling this node's request also terminates in-flight test commands.
	setupCommandCancel(cmd)
	cmd.WaitDelay = 2 * time.Second
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	runErr := cmd.Run()
	out.FinishedAt = time.Now()
	out.DurationMs = time.Since(start).Milliseconds()
	resultBytes, readErr := os.ReadFile(outPath)
	if readErr != nil || len(resultBytes) == 0 {
		resultBytes = stdout.Bytes()
	}
	if runErr != nil && len(resultBytes) == 0 {
		out.Error = fmt.Sprintf("perf_node.py failed: %v: %s", runErr, strings.TrimSpace(stderr.String()))
		return out
	}
	var parsed struct {
		Results []TestResult `json:"results"`
	}
	if err := json.Unmarshal(resultBytes, &parsed); err != nil {
		out.Error = fmt.Sprintf("parse perf_node.py output: %v; stderr=%s",
			err, strings.TrimSpace(stderr.String()))
		return out
	}
	// Fill catalog metadata if the Python side omitted it.
	for i := range parsed.Results {
		if def, ok := TestByID(parsed.Results[i].ID); ok {
			if parsed.Results[i].Name == "" {
				parsed.Results[i].Name = def.Name
			}
			if parsed.Results[i].Category == "" {
				parsed.Results[i].Category = def.Category
			}
			if parsed.Results[i].Component == "" {
				parsed.Results[i].Component = def.Component
			}
			if parsed.Results[i].DataSource == "" {
				parsed.Results[i].DataSource = def.DataSource
			}
		}
	}
	out.Tests = append(preSkipped, parsed.Results...)
	return out
}

// RoceRoleOK reports whether the RoCE role is one of server/client.
func (c NodeConfig) RoceRoleOK() bool {
	return c.RoceRole == "server" || c.RoceRole == "client"
}
