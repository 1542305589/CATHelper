package perf

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/healthcheck"
)

const defaultSnapshotDir = "/modeldata/cm-snapshot"

// HealthDeduction is one CATMonitor health deduction item.
type HealthDeduction struct {
	Component string  `json:"component"`
	Rule      string  `json:"rule"`
	Penalty   float64 `json:"penalty,omitempty"`
}

// HealthInfo is the node health gate derived from CATMonitor snapshots.
// SkipAll=true means the node must be skipped for every perf test; SkipTests
// lists individual tests to skip (e.g. d2d_same when HBM is nearly full).
type HealthInfo struct {
	Available    bool              `json:"available"`
	SnapshotDir  string            `json:"snapshot_dir,omitempty"`
	Timestamp    string            `json:"timestamp,omitempty"`
	AgeSec       float64           `json:"age_sec,omitempty"`
	Stale        bool              `json:"stale,omitempty"`
	Score        int               `json:"score,omitempty"`
	Grade        string            `json:"grade,omitempty"`
	ServerType   string            `json:"server_type,omitempty"`
	ChipsPerCard int               `json:"chips_per_card,omitempty"`
	Platform     string            `json:"platform,omitempty"`
	Collectors   map[string]string `json:"collectors,omitempty"`
	Deductions   []HealthDeduction `json:"deductions,omitempty"`
	SkipAll      bool              `json:"skip_all,omitempty"`
	SkipTests    []string          `json:"skip_tests,omitempty"`
	Reasons      []string          `json:"reasons,omitempty"`
	Error        string            `json:"error,omitempty"`
}

type cmDeduction struct {
	Rule    string  `json:"rule"`
	Penalty float64 `json:"penalty"`
}

type cmComponentHealth struct {
	Score      int           `json:"score"`
	Max        int           `json:"max"`
	Deductions []cmDeduction `json:"deductions"`
}

type cmCollector struct {
	Name      string `json:"name"`
	Component string `json:"component"`
	Status    string `json:"status"`
	Enabled   bool   `json:"enabled"`
}

type cmGlobalSnapshot struct {
	SessionID       string    `json:"session_id"`
	Timestamp       time.Time `json:"timestamp"`
	RefreshInterval int       `json:"refresh_interval_ms"`
	Health          struct {
		Score      int                          `json:"score"`
		Grade      string                       `json:"grade"`
		ServerType string                       `json:"server_type"`
		Components map[string]cmComponentHealth `json:"components"`
	} `json:"health"`
	Collectors []cmCollector `json:"collectors"`
}

type cmMetric struct {
	Component string            `json:"component"`
	Name      string            `json:"name"`
	Value     float64           `json:"value"`
	Unit      string            `json:"unit"`
	Labels    map[string]string `json:"labels"`
}

type cmComponentSnapshot struct {
	Component string     `json:"component"`
	Timestamp time.Time  `json:"timestamp"`
	Metrics   []cmMetric `json:"metrics"`
}

var healthIOComputeTests = []string{"matmul", "sin", "h2d", "d2h", "d2d_same", "d2d_cross", "hccs_cross"}
var healthRoceTests = []string{"roce"}

func addHealthReason(info *HealthInfo, all bool, tests []string, reason string) {
	if all {
		info.SkipAll = true
	}
	if len(tests) > 0 {
		for _, t := range tests {
			if !healthContains(info.SkipTests, t) {
				info.SkipTests = append(info.SkipTests, t)
			}
		}
	}
	if reason != "" && !healthContains(info.Reasons, reason) {
		info.Reasons = append(info.Reasons, reason)
	}
}

func healthContains(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

func normalizeHealthTests(info *HealthInfo) {
	if len(info.SkipTests) == 0 {
		return
	}
	out := make([]string, 0, len(info.SkipTests))
	seen := map[string]bool{}
	for _, def := range Catalog {
		if healthContains(info.SkipTests, def.ID) && !seen[def.ID] {
			out = append(out, def.ID)
			seen[def.ID] = true
		}
	}
	for _, t := range info.SkipTests {
		if !seen[t] {
			out = append(out, t)
			seen[t] = true
		}
	}
	info.SkipTests = out
}

func readJSONFile(path string, v any) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, v)
}

// EvaluateHealth reads a CATMonitor snapshot directory and derives the perf-test
// node gate. Missing snapshot files are reported as Available=false (fail-open);
// a present but stale snapshot is treated as unsafe (SkipAll=true).
func EvaluateHealth(snapshotDir string) *HealthInfo {
	dir := strings.TrimSpace(snapshotDir)
	if dir == "" {
		dir = defaultSnapshotDir
	}
	info := &HealthInfo{
		Available:   false,
		SnapshotDir: dir,
		Collectors:  map[string]string{},
	}
	snapPath := filepath.Join(dir, "snapshot.json")
	var snap cmGlobalSnapshot
	if err := readJSONFile(snapPath, &snap); err != nil {
		info.Error = fmt.Sprintf("read %s: %v", snapPath, err)
		return info
	}
	info.Available = true
	info.Score = snap.Health.Score
	info.Grade = snap.Health.Grade
	info.ServerType = snap.Health.ServerType
	info.Timestamp = snap.Timestamp.Format(time.RFC3339)

	maxAge := 60 * time.Second
	if snap.RefreshInterval > 0 {
		maxAge = time.Duration(snap.RefreshInterval) * 3 * time.Millisecond
		if maxAge < 30*time.Second {
			maxAge = 30 * time.Second
		}
		if maxAge > 180*time.Second {
			maxAge = 180 * time.Second
		}
	}
	if snap.Timestamp.IsZero() {
		info.Stale = true
		addHealthReason(info, true, nil, "health: snapshot timestamp missing")
	} else {
		age := time.Since(snap.Timestamp)
		if age < 0 {
			age = 0
		}
		info.AgeSec = math.Round(age.Seconds()*10) / 10
		if age > maxAge {
			info.Stale = true
			addHealthReason(info, true, nil,
				fmt.Sprintf("health: snapshot stale (age %.1fs > %.1fs)", age.Seconds(), maxAge.Seconds()))
		}
	}

	for _, c := range snap.Collectors {
		if !c.Enabled {
			continue
		}
		name := strings.ToLower(strings.TrimSpace(c.Name))
		if name == "" {
			name = strings.ToLower(strings.TrimSpace(c.Component))
		}
		status := strings.ToLower(strings.TrimSpace(c.Status))
		info.Collectors[name] = status
		switch name {
		case "npu", "cpu", "memory", "disk":
			if status == "error" || status == "empty" {
				addHealthReason(info, true, nil,
					fmt.Sprintf("health: collector %s status=%s", name, status))
			}
		case "network":
			if status == "error" || status == "empty" {
				addHealthReason(info, false, healthRoceTests,
					fmt.Sprintf("health: collector network status=%s", status))
			}
		}
	}

	comps := make([]string, 0, len(snap.Health.Components))
	for comp := range snap.Health.Components {
		comps = append(comps, comp)
	}
	sort.Strings(comps)
	for _, comp := range comps {
		cs := snap.Health.Components[comp]
		for _, d := range cs.Deductions {
			info.Deductions = append(info.Deductions, HealthDeduction{
				Component: comp, Rule: d.Rule, Penalty: d.Penalty,
			})
			applyHealthDeduction(info, comp, d.Rule)
		}
	}

	evaluateNPUSnapshot(info, filepath.Join(dir, "snapshot_npu.json"))
	evaluateNetworkSnapshot(info, filepath.Join(dir, "snapshot_network.json"))
	evaluateDiskSnapshot(info, filepath.Join(dir, "snapshot_disk.json"))
	normalizeHealthTests(info)
	return info
}

// HealthInfoFromResult converts a one-shot `catmonitor health -o json` result
// (or the daemon health result) into the same precheck gate used for snapshots.
// The one-shot command does not write snapshot files; its components/deductions
// are the usable health information.
func HealthInfoFromResult(res healthcheck.Result, snapshotDir string) *HealthInfo {
	info := &HealthInfo{
		Available:   res.Available,
		SnapshotDir: snapshotDir,
		Score:       res.Score,
		Grade:       res.Grade,
		ServerType:  res.ServerType,
		Stale:       res.Stale,
		AgeSec:      res.AgeSec,
		Collectors:  map[string]string{},
		Error:       res.Error,
	}
	if !res.Timestamp.IsZero() {
		info.Timestamp = res.Timestamp.Format(time.RFC3339)
	} else if !res.FetchedAt.IsZero() {
		info.Timestamp = res.FetchedAt.Format(time.RFC3339)
	}
	if !res.Available {
		return info
	}
	if res.Stale {
		addHealthReason(info, true, nil, "health: snapshot stale")
	}
	for _, c := range res.Collectors {
		if !c.Enabled {
			continue
		}
		name := strings.ToLower(strings.TrimSpace(c.Name))
		if name == "" {
			name = strings.ToLower(strings.TrimSpace(c.Component))
		}
		status := strings.ToLower(strings.TrimSpace(c.Status))
		if name != "" {
			info.Collectors[name] = status
		}
		switch name {
		case "npu", "cpu", "memory", "disk":
			if status == "error" || status == "empty" {
				addHealthReason(info, true, nil,
					fmt.Sprintf("health: collector %s status=%s", name, status))
			}
		case "network":
			if status == "error" || status == "empty" {
				addHealthReason(info, false, healthRoceTests,
					fmt.Sprintf("health: collector network status=%s", status))
			}
		}
	}
	comps := make([]string, 0, len(res.Components))
	for comp := range res.Components {
		comps = append(comps, comp)
	}
	sort.Strings(comps)
	for _, comp := range comps {
		cs := res.Components[comp]
		for _, d := range cs.Deductions {
			info.Deductions = append(info.Deductions, HealthDeduction{
				Component: comp, Rule: d.Rule, Penalty: d.Penalty,
			})
			applyHealthDeduction(info, comp, d.Rule)
		}
	}
	normalizeHealthTests(info)
	return info
}

func applyHealthDeduction(info *HealthInfo, comp, rule string) {
	reason := fmt.Sprintf("health: %s %s", comp, rule)
	switch comp {
	case "npu":
		switch rule {
		case "card_drop", "health_alarm", "health_warning", "error_code",
			"hbm_double_ecc", "ddr_double_ecc", "temp>90C":
			addHealthReason(info, true, nil, reason)
		case "temp>80C", "util>95%", "mem>95%", "hbm_single_ecc", "ddr_single_ecc":
			addHealthReason(info, false, healthIOComputeTests, reason)
		}
	case "cpu":
		switch rule {
		case "cpu_uce_error", "temp>85C":
			addHealthReason(info, true, nil, reason)
		case "cpu_ce_error", "temp>75C", "usage>90%", "usage>80%", "load>cores*2":
			addHealthReason(info, false, healthIOComputeTests, reason)
		}
	case "memory":
		switch rule {
		case "uce_error":
			addHealthReason(info, true, nil, reason)
		case "ce_error", "usage>90%", "usage>80%", "swap>50%",
			"saturation>80%", "fragmentation>80%":
			addHealthReason(info, false, healthIOComputeTests, reason)
		}
	case "disk":
		switch rule {
		case "smart_failed":
			addHealthReason(info, true, nil, reason)
		case "io_wait>20%":
			addHealthReason(info, false, healthIOComputeTests, reason)
		case "space>90%", "space>80%":
			// Disk mount points are evaluated from snapshot_disk.json; the
			// global rule does not say which mount triggered it.
		}
	case "network":
		switch rule {
		case "error_count>100":
			addHealthReason(info, true, nil, reason)
		case "error_count>10", "time_wait>2000", "estab>5000", "estab>3000":
			addHealthReason(info, false, healthRoceTests, reason)
		}
	case "chassis":
		switch rule {
		case "inlet_temp>40", "outlet_temp>60":
			addHealthReason(info, true, nil, reason)
		case "inlet_temp>35", "outlet_temp>50":
			addHealthReason(info, false, healthIOComputeTests, reason)
		}
	}
}

func evaluateNPUSnapshot(info *HealthInfo, path string) {
	var snap cmComponentSnapshot
	if err := readJSONFile(path, &snap); err != nil {
		return
	}
	type hbmUse struct {
		total float64
		used  float64
		hasT  bool
		hasU  bool
	}
	hbm := map[string]*hbmUse{}
	maxChipID := -1
	for _, m := range snap.Metrics {
		label := ""
		if m.Labels != nil {
			label = strings.TrimSpace(m.Labels["npu_id"] + "/" + m.Labels["chip_id"])
			if cid, err := strconv.Atoi(strings.TrimSpace(m.Labels["chip_id"])); err == nil && cid > maxChipID {
				maxChipID = cid
			}
		}
		devReason := func(rule string) string {
			if label != "" && label != "/" {
				return fmt.Sprintf("health: npu dev %s %s", label, rule)
			}
			return "health: npu " + rule
		}
		switch m.Name {
		case "driver_health":
			if m.Value != 0 {
				addHealthReason(info, true, nil, devReason(fmt.Sprintf("driver_health=%v", m.Value)))
			}
		case "card_drop":
			if m.Value > 0 {
				addHealthReason(info, true, nil, devReason("card_drop"))
			}
		case "health_status":
			if m.Value >= 2 {
				addHealthReason(info, true, nil, devReason(fmt.Sprintf("health_status=%v", m.Value)))
			}
		case "error_code":
			codes := ""
			if m.Labels != nil {
				codes = strings.TrimSpace(m.Labels["error_codes"])
			}
			if m.Value > 0 || codes != "" {
				addHealthReason(info, true, nil, devReason("error_code"))
			}
		case "hbm_double_ecc", "ddr_double_ecc":
			if m.Value > 0 {
				addHealthReason(info, true, nil, devReason(m.Name))
			}
		case "hbm_single_ecc", "ddr_single_ecc":
			if m.Value > 0 {
				addHealthReason(info, false, healthIOComputeTests, devReason(m.Name))
			}
		case "temperature", "hbm_temp", "cluster_temp", "peri_temp",
			"aicore0_temp", "aicore1_temp", "soc_max_temp", "fp_max_temp",
			"ndie_temp", "hbm_max_temp":
			if m.Value > 90 {
				addHealthReason(info, true, nil, devReason(fmt.Sprintf("temp=%vC", m.Value)))
			} else if m.Value > 80 {
				addHealthReason(info, false, healthIOComputeTests,
					devReason(fmt.Sprintf("temp=%vC", m.Value)))
			}
		case "utilization", "npu_util":
			if m.Value > 95 {
				addHealthReason(info, false, healthIOComputeTests,
					devReason(fmt.Sprintf("util=%v%%", m.Value)))
			}
		case "memory_usage":
			if m.Value > 95 {
				addHealthReason(info, false, healthIOComputeTests,
					devReason(fmt.Sprintf("mem=%v%%", m.Value)))
			}
		case "roce_link_status":
			if m.Value <= 0 {
				addHealthReason(info, false, healthRoceTests, devReason("roce_link_status=down"))
			}
		case "roce_link_health":
			link := ""
			if m.Labels != nil {
				link = strings.ToUpper(strings.TrimSpace(m.Labels["roce_link"]))
			}
			if link != "" && link != "UP" {
				addHealthReason(info, false, healthRoceTests, devReason("roce_link="+link))
			}
		case "roce_speed_status":
			speed := ""
			if m.Labels != nil {
				speed = strings.TrimSpace(m.Labels["roce_speed"])
			}
			low := strings.ToLower(speed)
			if speed != "" && (strings.Contains(low, "unknown") || strings.HasPrefix(speed, "0 ")) {
				addHealthReason(info, false, healthRoceTests, devReason("roce_speed="+speed))
			}
		case "hbm_total_memory":
			u := hbm[label]
			if u == nil {
				u = &hbmUse{}
				hbm[label] = u
			}
			u.total = m.Value
			u.hasT = true
		case "hbm_used_memory":
			u := hbm[label]
			if u == nil {
				u = &hbmUse{}
				hbm[label] = u
			}
			u.used = m.Value
			u.hasU = true
		}
	}
	keys := make([]string, 0, len(hbm))
	for k := range hbm {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		u := hbm[k]
		if u == nil || !u.hasT || !u.hasU || u.total <= 0 {
			continue
		}
		freeMB := u.total - u.used
		// Low-HBM D2D custom kernel uses ~252MB (A3) / ~230MB (A2)
		// plus a small helper buffer; leave a 1GB margin.
		if freeMB < 1024 {
			addHealthReason(info, false, []string{"d2d_same"},
				fmt.Sprintf("health: npu dev %s free HBM %.0f MB < 1 GB", k, freeMB))
		}
	}
	if maxChipID >= 0 {
		info.ChipsPerCard = maxChipID + 1
		info.Platform = healthPlatform(info.ChipsPerCard)
	}
}

func healthPlatform(chipsPerCard int) string {
	switch chipsPerCard {
	case 1:
		return "A2"
	case 2:
		return "A3"
	default:
		if chipsPerCard > 0 {
			return fmt.Sprintf("unknown(chips=%d)", chipsPerCard)
		}
		return ""
	}
}

func evaluateNetworkSnapshot(info *HealthInfo, path string) {
	var snap cmComponentSnapshot
	if err := readJSONFile(path, &snap); err != nil {
		return
	}
	worstErr := 0.0
	worstIface, worstType := "", ""
	for _, m := range snap.Metrics {
		if m.Labels == nil {
			continue
		}
		switch m.Name {
		case "error_count":
			if m.Value > worstErr {
				worstErr = m.Value
				worstIface = m.Labels["interface"]
				worstType = m.Labels["type"]
			}
		case "connection_count":
			state := strings.ToUpper(strings.TrimSpace(m.Labels["state"]))
			if state == "TIME_WAIT" && m.Value > 2000 {
				addHealthReason(info, false, healthRoceTests,
					fmt.Sprintf("health: network TIME_WAIT=%v > 2000", m.Value))
			}
			if state == "ESTABLISHED" && m.Value > 3000 {
				addHealthReason(info, false, healthRoceTests,
					fmt.Sprintf("health: network ESTABLISHED=%v > 3000", m.Value))
			}
		}
	}
	if worstErr > 100 {
		addHealthReason(info, true, nil,
			fmt.Sprintf("health: network error_count=%v (%s/%s) > 100", worstErr, worstIface, worstType))
	} else if worstErr > 10 {
		addHealthReason(info, false, healthRoceTests,
			fmt.Sprintf("health: network error_count=%v (%s/%s) > 10", worstErr, worstIface, worstType))
	}
}

func evaluateDiskSnapshot(info *HealthInfo, path string) {
	var snap cmComponentSnapshot
	if err := readJSONFile(path, &snap); err != nil {
		return
	}
	for _, m := range snap.Metrics {
		if m.Name != "space_usage" || m.Labels == nil {
			continue
		}
		mount := strings.TrimSpace(m.Labels["mount_point"])
		if mount != "/" && mount != "/tmp" && mount != "/var/tmp" && !strings.HasPrefix(mount, "/tmp/") {
			continue
		}
		if m.Value > 90 {
			addHealthReason(info, true, nil,
				fmt.Sprintf("health: disk %s space=%.1f%% > 90%%", mount, m.Value))
		}
	}
}

// math is used above for AgeSec rounding.
var _ = math.Round
