package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/protocol"
)

const (
	kpiAggregateMaxWindowSec = int64(86400)
	kpiLocalCacheMaxAgeSec   = int64(7200)
	kpiGCShortWindowSec      = int64(60)
	kpiGCLongWindowSec       = int64(600)
)

const (
	kpiMetricPythonGCGen0Collections = "python_gc_gen0_1m_collections"
	kpiMetricPythonGCGen0MaxDur      = "python_gc_gen0_1m_max_dur"
	kpiMetricPythonGCGen0Uncollect   = "python_gc_gen0_uncollected"
	kpiMetricPythonGCGen1Collections = "python_gc_gen1_10m_collections"
	kpiMetricPythonGCGen1MaxDur      = "python_gc_gen1_10m_max_dur"
	kpiMetricPythonGCGen1Uncollect   = "python_gc_gen1_uncollected"
	kpiMetricPythonGCGen2LastDur     = "python_gc_gen2_last_dur"
	kpiMetricPythonGCGen2Uncollect   = "python_gc_gen2_uncollected"
	kpiMetricRSS                     = "rss"
	kpiMetricPSS                     = "pss"
	kpiMetricPrivateDirty            = "private_dirty"
)

var kpiPythonGCMetricNames = []string{
	kpiMetricPythonGCGen0Collections,
	kpiMetricPythonGCGen0MaxDur,
	kpiMetricPythonGCGen0Uncollect,
	kpiMetricPythonGCGen1Collections,
	kpiMetricPythonGCGen1MaxDur,
	kpiMetricPythonGCGen1Uncollect,
	kpiMetricPythonGCGen2LastDur,
	kpiMetricPythonGCGen2Uncollect,
	kpiMetricRSS,
	kpiMetricPSS,
	kpiMetricPrivateDirty,
}

// kpiPythonGCStat and kpiPythonGCSnapshot mirror the raw <pid>.json snapshots
// embedded in straggler_kpi_*.jsonl under the top-level python_gc map.
// kpiProcessInfo is the process identity metadata for python_gc snapshots,
// used by the center's process-selection UI/filter.
type kpiProcessInfo struct {
	PID  int    `json:"pid"`
	Comm string `json:"comm,omitempty"`
}

type kpiPythonGCStat struct {
	Collections   float64 `json:"collections"`
	Collected     float64 `json:"collected"`
	Uncollectable float64 `json:"uncollectable"`
}

type kpiPythonGCSnapshot struct {
	PID               int               `json:"pid"`
	Ts                float64           `json:"ts"`
	Comm              string            `json:"comm,omitempty"`
	MonitorUp         int               `json:"monitor_up,omitempty"`
	RSSBytes          *float64          `json:"rss_bytes,omitempty"`
	PSSBytes          *float64          `json:"pss_bytes,omitempty"`
	PrivateDirtyBytes *float64          `json:"private_dirty_bytes,omitempty"`
	GCStats           []kpiPythonGCStat `json:"gc_stats,omitempty"`
	Durations         [][]float64       `json:"durations,omitempty"`
}

// kpiAggregateRequest asks a daemon to aggregate its locally retained raw KPI
// JSONL over the most recent window_sec ending at its own latest sample. The
// center deliberately does not send an absolute window_end: nodes may have a
// fixed clock offset from the center, and their local raw data is authoritative.
type kpiAggregateRequest struct {
	WindowSec int64    `json:"window_sec"`
	Container string   `json:"container,omitempty"`
	KPIDir    string   `json:"kpi_dir,omitempty"`
	Metrics   []string `json:"metrics,omitempty"`
}

// kpiAggregateResponse is the daemon → center aggregate result. WindowStart and
// WindowEnd are daemon-local sample timestamps for diagnostics; Vals follows the
// existing JSONL shape (device string → metric → aggregated value).
type kpiAggregateResponse struct {
	ProtocolVersion int                           `json:"protocol_version"`
	Role            string                        `json:"role,omitempty"`
	Node            string                        `json:"node,omitempty"`
	WindowSec       int64                         `json:"window_sec"`
	WindowStart     int64                         `json:"window_start"`
	WindowEnd       int64                         `json:"window_end"`
	SampleCount     int                           `json:"sample_count"`
	MetricNames     []string                      `json:"metric_names,omitempty"`
	Processes       []kpiProcessInfo              `json:"processes,omitempty"`
	Vals            map[string]map[string]float64 `json:"vals"`
}

var kpiCounterMetricNames = map[string]bool{
	"rx_pfc_pkt":        true,
	"roce_tx_err_pkt":   true,
	"roce_out_of_order": true,
	"roce_new_pkt_rty":  true,
}

func isKPICounterMetric(name string) bool { return kpiCounterMetricNames[name] }

// SetKPIInterval records the KPI aggregation window delivered with /daemon/match.
func (d *Daemon) SetKPIInterval(sec int64) {
	if sec <= 0 {
		return
	}
	d.mu.Lock()
	d.centerKPIInterval = time.Duration(sec) * time.Second
	d.mu.Unlock()
}

func (d *Daemon) handleDaemonKPIAggregate(w http.ResponseWriter, r *http.Request) {
	if !d.requireManagedKey(w, r) {
		return
	}
	var req kpiAggregateRequest
	if r.Body != nil {
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil && err != io.EOF {
			http.Error(w, `invalid body: {"window_sec": 60}`, http.StatusBadRequest)
			return
		}
	}
	windowSec := req.WindowSec
	if windowSec <= 0 {
		d.mu.Lock()
		windowSec = int64(d.centerKPIInterval.Seconds())
		d.mu.Unlock()
	}
	if windowSec <= 0 {
		http.Error(w, "window_sec is required", http.StatusBadRequest)
		return
	}
	if windowSec > kpiAggregateMaxWindowSec {
		http.Error(w, fmt.Sprintf("window_sec must be <= %d", kpiAggregateMaxWindowSec), http.StatusBadRequest)
		return
	}
	if req.WindowSec > 0 {
		// The request carries the authoritative current detection period so a
		// changed center interval takes effect without another /daemon/match.
		d.SetKPIInterval(req.WindowSec)
	}
	dir := strings.TrimSpace(req.KPIDir)
	if dir == "" {
		dir = d.cfg.KpiDir
	}
	samples, err := d.kpiSamplesForWindowDir(dir, windowSec)
	if err != nil {
		http.Error(w, "load local KPI samples: "+err.Error(), http.StatusInternalServerError)
		return
	}
	d.recordPythonGCGen2(samples)
	resp := aggregateKPISamplesWithGen2(samples, windowSec, req.Metrics, d.pythonGCGen2Fallback())
	resp.ProtocolVersion = protocol.Version
	resp.Role = protocol.DaemonRole
	resp.Node, _ = os.Hostname()
	writeJSON(w, resp)
}

// kpiCacheLoop tails raw KPI JSONL locally and retains a recent in-memory window
// so frequent aggregate requests do not rescan the whole day's file. The local
// JSONL remains the source of truth: the aggregate handler falls back to files
// when the cache does not cover the requested window (e.g. just after restart).
func (d *Daemon) kpiCacheLoop(ctx context.Context) {
	if d.cfg.KpiDir == "" {
		return
	}
	tailer := &kpiTailer{dir: d.cfg.KpiDir}
	ticker := time.NewTicker(kpiWatchInterval)
	defer ticker.Stop()
	var lastErr string
	var lastErrAt time.Time
	logErr := func(err error) {
		msg := err.Error()
		if msg == lastErr && time.Since(lastErrAt) < kpiErrLogEvery {
			return
		}
		lastErr, lastErrAt = msg, time.Now()
		d.logf("KPI local cache: %s", msg)
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		samples, err := tailer.readNew()
		if err != nil {
			logErr(err)
			continue
		}
		if len(samples) == 0 {
			continue
		}
		d.recordPythonGCGen2(samples)
		d.appendKPICache(samples)
	}
}

func (d *Daemon) appendKPICache(samples []kpiShipSample) {
	var maxTs int64
	for _, sample := range samples {
		if sample.Ts > maxTs {
			maxTs = sample.Ts
		}
	}
	if maxTs <= 0 {
		return
	}
	cutoff := maxTs - kpiLocalCacheMaxAgeSec
	d.kpiSamplesMu.Lock()
	defer d.kpiSamplesMu.Unlock()
	for _, sample := range d.kpiSamples {
		if sample.Ts > maxTs {
			maxTs = sample.Ts
		}
	}
	cutoff = maxTs - kpiLocalCacheMaxAgeSec
	kept := d.kpiSamples[:0]
	for _, sample := range d.kpiSamples {
		if sample.Ts >= cutoff {
			kept = append(kept, sample)
		}
	}
	d.kpiSamples = kept
	for _, sample := range samples {
		if sample.Ts >= cutoff {
			d.kpiSamples = append(d.kpiSamples, sample)
		}
	}
}

func (d *Daemon) kpiSamplesForWindow(windowSec int64) ([]kpiShipSample, error) {
	return d.kpiSamplesForWindowDir(d.cfg.KpiDir, windowSec)
}

func (d *Daemon) kpiSamplesForWindowDir(dir string, windowSec int64) ([]kpiShipSample, error) {
	// GC collections/max-duration metrics use fixed 1m/10m windows independent of the
	// center's detection interval, so always load enough history for them.
	neededLookback := windowSec
	if neededLookback < kpiGCLongWindowSec {
		neededLookback = kpiGCLongWindowSec
	}
	// Prefer the recent in-memory cache only for the daemon's configured default
	// KPI directory; per-target custom directories fall back to reading files.
	var cached []kpiShipSample
	if dir != "" && dir == d.cfg.KpiDir {
		d.kpiSamplesMu.Lock()
		cached = append([]kpiShipSample(nil), d.kpiSamples...)
		d.kpiSamplesMu.Unlock()
	}
	if len(cached) > 0 {
		var minTs, maxTs int64
		for i, sample := range cached {
			if i == 0 || sample.Ts < minTs {
				minTs = sample.Ts
			}
			if i == 0 || sample.Ts > maxTs {
				maxTs = sample.Ts
			}
		}
		if minTs <= maxTs-neededLookback {
			return cached, nil
		}
	}
	if dir == "" {
		return cached, nil
	}
	// Fallback file scans cover a generous history (up to the local cache age)
	// so gen2's rare last-duration and the fixed 10m GC window remain available
	// immediately after a daemon restart.
	readLookback := neededLookback
	if readLookback < kpiLocalCacheMaxAgeSec {
		readLookback = kpiLocalCacheMaxAgeSec
	}
	samples, gen2Points, scanErr := readLocalKPISamplesWithGen2(dir, readLookback)
	if len(gen2Points) > 0 {
		d.recordPythonGCGen2Points(gen2Points)
	}
	if scanErr != nil {
		if len(cached) > 0 {
			return cached, nil
		}
		// An empty/missing directory simply means the daemon has no KPI data
		// yet; surface an empty aggregate rather than failing the pull.
		if os.IsNotExist(scanErr) {
			return nil, nil
		}
		return nil, scanErr
	}
	if len(samples) == 0 {
		return cached, nil
	}
	return samples, nil
}

type localKPIFile struct {
	path string
	name string
	mod  time.Time
}

func listLocalKPIFiles(dir string) ([]localKPIFile, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("read kpi dir: %w", err)
	}
	files := make([]localKPIFile, 0)
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || len(name) < len("straggler_kpi_.jsonl") ||
			name[:len("straggler_kpi_")] != "straggler_kpi_" ||
			name[len(name)-len(".jsonl"):] != ".jsonl" {
			continue
		}
		path := filepath.Join(dir, name)
		info, err := os.Stat(path)
		if err != nil || info.IsDir() {
			continue
		}
		files = append(files, localKPIFile{path: path, name: name, mod: info.ModTime()})
	}
	sort.Slice(files, func(i, j int) bool {
		if files[i].mod.Equal(files[j].mod) {
			return files[i].name > files[j].name
		}
		return files[i].mod.After(files[j].mod)
	})
	return files, nil
}

func readAllKPISamples(path string) ([]kpiShipSample, error) {
	var out []kpiShipSample
	var offset int64
	for {
		info, err := os.Stat(path)
		if err != nil {
			if os.IsNotExist(err) {
				return out, nil
			}
			return out, err
		}
		if info.Size() <= offset {
			return out, nil
		}
		samples, next, err := readKPILines(path, offset, info.Size())
		if err != nil {
			return out, err
		}
		out = append(out, samples...)
		if next <= offset {
			return out, nil
		}
		offset = next
	}
}

type kpiGen2Point struct {
	ts  int64
	dur float64
}

func (d *Daemon) recordPythonGCGen2(samples []kpiShipSample) {
	if len(samples) == 0 {
		return
	}
	d.kpiGen2Mu.Lock()
	defer d.kpiGen2Mu.Unlock()
	if d.kpiGen2Last == nil {
		d.kpiGen2Last = make(map[string]kpiGen2Point)
	}
	for _, sample := range samples {
		if sample.Ts <= 0 || len(sample.PythonGC) == 0 {
			continue
		}
		for pidKey, snapshot := range sample.PythonGC {
			key := pythonGCPIDKey(pidKey, snapshot)
			if key == "" || len(snapshot.Durations) <= 2 || len(snapshot.Durations[2]) == 0 {
				continue
			}
			if cur, ok := d.kpiGen2Last[key]; !ok || sample.Ts >= cur.ts {
				d.kpiGen2Last[key] = kpiGen2Point{
					ts:  sample.Ts,
					dur: snapshot.Durations[2][len(snapshot.Durations[2])-1],
				}
			}
		}
	}
}

func (d *Daemon) recordPythonGCGen2Points(points map[string]kpiGen2Point) {
	if len(points) == 0 {
		return
	}
	d.kpiGen2Mu.Lock()
	defer d.kpiGen2Mu.Unlock()
	if d.kpiGen2Last == nil {
		d.kpiGen2Last = make(map[string]kpiGen2Point)
	}
	for key, point := range points {
		if cur, ok := d.kpiGen2Last[key]; !ok || point.ts >= cur.ts {
			d.kpiGen2Last[key] = point
		}
	}
}

func (d *Daemon) pythonGCGen2Fallback() map[string]float64 {
	d.kpiGen2Mu.Lock()
	defer d.kpiGen2Mu.Unlock()
	if len(d.kpiGen2Last) == 0 {
		return nil
	}
	out := make(map[string]float64, len(d.kpiGen2Last))
	for key, point := range d.kpiGen2Last {
		out[key] = point.dur
	}
	return out
}

// readLocalKPISamples reads newest files first until it has covered the local
// window ending at the newest sample timestamp. It is the cold-start fallback.
func readLocalKPISamples(dir string, windowSec int64) ([]kpiShipSample, error) {
	samples, _, err := readLocalKPISamplesWithGen2(dir, windowSec)
	return samples, err
}

func readLocalKPISamplesWithGen2(dir string, windowSec int64) ([]kpiShipSample, map[string]kpiGen2Point, error) {
	files, err := listLocalKPIFiles(dir)
	if err != nil {
		return nil, nil, err
	}
	if len(files) == 0 {
		return nil, nil, nil
	}
	var collected []kpiShipSample
	gen2 := make(map[string]kpiGen2Point)
	var latest int64
	for _, file := range files {
		samples, err := readAllKPISamples(file.path)
		if err != nil {
			return nil, nil, err
		}
		if len(samples) == 0 {
			continue
		}
		var minTs int64
		for i, sample := range samples {
			if i == 0 || sample.Ts < minTs {
				minTs = sample.Ts
			}
			if sample.Ts > latest {
				latest = sample.Ts
			}
			if sample.Ts <= 0 || len(sample.PythonGC) == 0 {
				continue
			}
			for pidKey, snapshot := range sample.PythonGC {
				key := pythonGCPIDKey(pidKey, snapshot)
				if key == "" || len(snapshot.Durations) <= 2 || len(snapshot.Durations[2]) == 0 {
					continue
				}
				if cur, ok := gen2[key]; !ok || sample.Ts >= cur.ts {
					gen2[key] = kpiGen2Point{
						ts:  sample.Ts,
						dur: snapshot.Durations[2][len(snapshot.Durations[2])-1],
					}
				}
			}
		}
		collected = append(collected, samples...)
		if latest > 0 && minTs <= latest-windowSec {
			break
		}
	}
	if latest <= 0 {
		return collected, gen2, nil
	}
	cutoff := latest - windowSec
	out := make([]kpiShipSample, 0, len(collected))
	for _, sample := range collected {
		if sample.Ts >= cutoff && sample.Ts <= latest {
			out = append(out, sample)
		}
	}
	return out, gen2, nil
}

func aggregateKPISamples(samples []kpiShipSample, windowSec int64, metricFilter []string) kpiAggregateResponse {
	return aggregateKPISamplesWithGen2(samples, windowSec, metricFilter, nil)
}

func aggregateKPISamplesWithGen2(samples []kpiShipSample, windowSec int64, metricFilter []string, gen2Fallback map[string]float64) kpiAggregateResponse {
	resp := kpiAggregateResponse{WindowSec: windowSec, Vals: map[string]map[string]float64{}}
	if len(samples) == 0 || windowSec <= 0 {
		return resp
	}
	ordered := append([]kpiShipSample(nil), samples...)
	sort.SliceStable(ordered, func(i, j int) bool { return ordered[i].Ts < ordered[j].Ts })
	latest := ordered[len(ordered)-1].Ts
	if latest <= 0 {
		return resp
	}
	for _, sample := range ordered {
		if sample.Ts > latest {
			latest = sample.Ts
		}
	}
	start := latest - windowSec
	resp.WindowStart = start
	resp.WindowEnd = latest

	metricSet := make(map[string]bool, len(metricFilter))
	for _, name := range metricFilter {
		if name != "" {
			metricSet[name] = true
		}
	}
	grouped := make(map[string]map[string][]float64)
	seenMetrics := make(map[string]bool)
	inWindow := 0
	for _, sample := range ordered {
		if sample.Ts < start || sample.Ts > latest || (len(sample.Vals) == 0 && len(sample.PythonGC) == 0) {
			continue
		}
		inWindow++
		for device, metrics := range sample.Vals {
			byMetric := grouped[device]
			if byMetric == nil {
				byMetric = make(map[string][]float64)
				grouped[device] = byMetric
			}
			for metric, value := range metrics {
				if metric == "" {
					continue
				}
				seenMetrics[metric] = true
				if len(metricSet) > 0 && !metricSet[metric] {
					continue
				}
				byMetric[metric] = append(byMetric[metric], value)
			}
		}
	}
	resp.SampleCount = inWindow
	for device, metrics := range grouped {
		values := make(map[string]float64, len(metrics))
		for metric, list := range metrics {
			if isKPICounterMetric(metric) {
				if len(list) < 2 {
					// Single-sample counters have no meaningful increment; omit the
					// field so the center treats it as missing rather than zero.
					continue
				}
				values[metric] = kpiCounterDelta(list)
			} else {
				if len(list) == 0 {
					continue
				}
				values[metric] = kpiMidmean(list)
			}
		}
		if len(values) > 0 {
			resp.Vals[device] = values
		}
	}
	gcVals, hasGC := aggregatePythonGCMetrics(ordered, latest, windowSec, metricSet, gen2Fallback)
	if hasGC {
		for _, name := range kpiPythonGCMetricNames {
			seenMetrics[name] = true
		}
	}
	for pid, metrics := range gcVals {
		dst := resp.Vals[pid]
		if dst == nil {
			dst = make(map[string]float64, len(metrics))
			resp.Vals[pid] = dst
		}
		for name, value := range metrics {
			dst[name] = value
		}
	}
	resp.MetricNames = make([]string, 0, len(seenMetrics))
	for metric := range seenMetrics {
		resp.MetricNames = append(resp.MetricNames, metric)
	}
	sort.Strings(resp.MetricNames)
	resp.Processes = aggregatePythonGCProcesses(ordered, latest)
	return resp
}

func aggregatePythonGCProcesses(samples []kpiShipSample, latest int64) []kpiProcessInfo {
	type entry struct {
		pid  int
		comm string
		ts   int64
	}
	byKey := make(map[string]entry)
	for _, sample := range samples {
		if sample.Ts <= 0 || sample.Ts > latest || len(sample.PythonGC) == 0 {
			continue
		}
		for pidKey, snapshot := range sample.PythonGC {
			key := pythonGCPIDKey(pidKey, snapshot)
			if key == "" {
				continue
			}
			pid := snapshot.PID
			if pid <= 0 {
				if parsed, err := strconv.Atoi(key); err == nil && parsed > 0 {
					pid = parsed
				}
			}
			if pid <= 0 {
				continue
			}
			cur, ok := byKey[key]
			if !ok || sample.Ts >= cur.ts {
				comm := snapshot.Comm
				if comm == "" && ok {
					comm = cur.comm
				}
				byKey[key] = entry{pid: pid, comm: comm, ts: sample.Ts}
			}
		}
	}
	out := make([]kpiProcessInfo, 0, len(byKey))
	for _, entry := range byKey {
		out = append(out, kpiProcessInfo{PID: entry.pid, Comm: entry.comm})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].PID < out[j].PID })
	return out
}

type kpiPythonGCPoint struct {
	ts       int64
	snapshot kpiPythonGCSnapshot
}

// aggregatePythonGCMetrics turns per-PID python_gc snapshots into KPI metric
// values. Each PID is returned as its own vals key (parallel to NPU device
// keys) so the center's existing per-key history/filter/detection pipeline can
// consume it unchanged. Unlike ordinary KPI metrics, these values are never
// midmean-aggregated as a group: each metric follows its own rule below.
func pythonGCPIDKey(pidKey string, snapshot kpiPythonGCSnapshot) string {
	if pidKey != "" {
		return pidKey
	}
	if snapshot.PID > 0 {
		return fmt.Sprintf("%d", snapshot.PID)
	}
	return ""
}

func aggregatePythonGCMetrics(samples []kpiShipSample, latest, detectionWindowSec int64, metricSet map[string]bool, gen2Fallback map[string]float64) (map[string]map[string]float64, bool) {
	byPID := make(map[string][]kpiPythonGCPoint)
	for _, sample := range samples {
		if sample.Ts <= 0 || sample.Ts > latest || len(sample.PythonGC) == 0 {
			continue
		}
		for pidKey, snapshot := range sample.PythonGC {
			key := pythonGCPIDKey(pidKey, snapshot)
			if key == "" {
				continue
			}
			byPID[key] = append(byPID[key], kpiPythonGCPoint{ts: sample.Ts, snapshot: snapshot})
		}
	}
	out := make(map[string]map[string]float64, len(byPID))
	for pid, points := range byPID {
		sort.SliceStable(points, func(i, j int) bool { return points[i].ts < points[j].ts })
		values := make(map[string]float64)
		put := func(name string, value float64) {
			if len(metricSet) > 0 && !metricSet[name] {
				return
			}
			values[name] = value
		}
		if value, ok := pythonGCCollectionDelta(points, 0, kpiGCShortWindowSec, latest); ok {
			put(kpiMetricPythonGCGen0Collections, value)
		}
		if value, ok := pythonGCMaxDuration(points, 0, kpiGCShortWindowSec, latest); ok {
			put(kpiMetricPythonGCGen0MaxDur, value)
		}
		if value, ok := pythonGCUncollectableDelta(points, 0, latest-detectionWindowSec, latest); ok {
			put(kpiMetricPythonGCGen0Uncollect, value)
		}
		if value, ok := pythonGCCollectionDelta(points, 1, kpiGCLongWindowSec, latest); ok {
			put(kpiMetricPythonGCGen1Collections, value)
		}
		if value, ok := pythonGCMaxDuration(points, 1, kpiGCLongWindowSec, latest); ok {
			put(kpiMetricPythonGCGen1MaxDur, value)
		}
		if value, ok := pythonGCUncollectableDelta(points, 1, latest-detectionWindowSec, latest); ok {
			put(kpiMetricPythonGCGen1Uncollect, value)
		}
		if value, ok := pythonGCLastDuration(points, 2, latest); ok {
			put(kpiMetricPythonGCGen2LastDur, value)
		} else if value, ok := gen2Fallback[pid]; ok {
			put(kpiMetricPythonGCGen2LastDur, value)
		}
		if value, ok := pythonGCUncollectableDelta(points, 2, latest-detectionWindowSec, latest); ok {
			put(kpiMetricPythonGCGen2Uncollect, value)
		}
		if value, ok := pythonGCRSS(points, latest-detectionWindowSec, latest); ok {
			put(kpiMetricRSS, value)
		}
		if value, ok := pythonGCLatestMemory(points, latest, func(s kpiPythonGCSnapshot) *float64 { return s.PSSBytes }); ok {
			put(kpiMetricPSS, value)
		}
		if value, ok := pythonGCLatestMemory(points, latest, func(s kpiPythonGCSnapshot) *float64 { return s.PrivateDirtyBytes }); ok {
			put(kpiMetricPrivateDirty, value)
		}
		if len(values) > 0 {
			out[pid] = values
		}
	}
	return out, len(byPID) > 0
}

func pythonGCWindowCovered(points []kpiPythonGCPoint, windowSec, latest int64) bool {
	if len(points) == 0 || windowSec <= 0 {
		return false
	}
	start := latest - windowSec
	for _, point := range points {
		if point.ts <= start {
			return true
		}
	}
	return false
}

func pythonGCCollectionDelta(points []kpiPythonGCPoint, gen int, windowSec, latest int64) (float64, bool) {
	if !pythonGCWindowCovered(points, windowSec, latest) {
		return 0, false
	}
	start := latest - windowSec
	baseIdx, endIdx := -1, -1
	for i := range points {
		if points[i].ts <= start {
			baseIdx = i
		}
		if points[i].ts <= latest {
			endIdx = i
		}
	}
	if baseIdx < 0 || endIdx < 0 || points[endIdx].ts <= points[baseIdx].ts {
		return 0, false
	}
	baseStats := points[baseIdx].snapshot.GCStats
	endStats := points[endIdx].snapshot.GCStats
	if len(baseStats) <= gen || len(endStats) <= gen {
		return 0, false
	}
	delta := endStats[gen].Collections - baseStats[gen].Collections
	if delta < 0 {
		// Same PID reused after a restart/invalid reset: report no observed
		// increase rather than a nonsensical negative collection count.
		delta = 0
	}
	return delta, true
}

func pythonGCMaxDuration(points []kpiPythonGCPoint, gen int, windowSec, latest int64) (float64, bool) {
	if !pythonGCWindowCovered(points, windowSec, latest) {
		return 0, false
	}
	start := latest - windowSec
	found := false
	maxDur := 0.0
	for _, point := range points {
		if point.ts < start || point.ts > latest {
			continue
		}
		if len(point.snapshot.Durations) <= gen {
			continue
		}
		for _, duration := range point.snapshot.Durations[gen] {
			if !found || duration > maxDur {
				maxDur = duration
				found = true
			}
		}
	}
	// Once the full fixed window is covered, no GC events in it is a valid
	// zero-duration observation; only insufficient history omits the field.
	return maxDur, true
}

func pythonGCUncollectableDelta(points []kpiPythonGCPoint, gen int, start, latest int64) (float64, bool) {
	values := make([]float64, 0, len(points))
	for _, point := range points {
		if point.ts < start || point.ts > latest {
			continue
		}
		if len(point.snapshot.GCStats) <= gen {
			continue
		}
		values = append(values, point.snapshot.GCStats[gen].Uncollectable)
	}
	if len(values) < 2 {
		return 0, false
	}
	return kpiCounterDelta(values), true
}

func pythonGCLastDuration(points []kpiPythonGCPoint, gen int, latest int64) (float64, bool) {
	found := false
	last := 0.0
	for _, point := range points {
		if point.ts > latest {
			continue
		}
		if len(point.snapshot.Durations) <= gen || len(point.snapshot.Durations[gen]) == 0 {
			continue
		}
		last = point.snapshot.Durations[gen][len(point.snapshot.Durations[gen])-1]
		found = true
	}
	return last, found
}

func pythonGCRSS(points []kpiPythonGCPoint, start, latest int64) (float64, bool) {
	values := make([]float64, 0, len(points))
	for _, point := range points {
		if point.ts < start || point.ts > latest || point.snapshot.RSSBytes == nil {
			continue
		}
		values = append(values, *point.snapshot.RSSBytes)
	}
	if len(values) == 0 {
		return 0, false
	}
	return kpiMidmean(values), true
}

func pythonGCLatestMemory(points []kpiPythonGCPoint, latest int64, get func(kpiPythonGCSnapshot) *float64) (float64, bool) {
	for i := len(points) - 1; i >= 0; i-- {
		point := points[i]
		if point.ts > latest {
			continue
		}
		if value := get(point.snapshot); value != nil {
			return *value, true
		}
	}
	return 0, false
}

func kpiCounterDelta(vals []float64) float64 {
	if len(vals) < 2 {
		return 0
	}
	first, last := vals[0], vals[len(vals)-1]
	delta := last - first
	if delta < 0 {
		delta += math.MaxUint64
		if delta < 0 {
			return 0
		}
	}
	return delta
}

func kpiMidmean(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}
	sorted := append([]float64(nil), values...)
	sort.Float64s(sorted)
	if len(sorted) < 4 {
		sum := 0.0
		for _, value := range sorted {
			sum += value
		}
		return sum / float64(len(sorted))
	}
	trim := len(sorted) / 4
	keep := sorted[trim : len(sorted)-trim]
	if len(keep) < 2 {
		return sorted[len(sorted)/2]
	}
	sum := 0.0
	for _, value := range keep {
		sum += value
	}
	return sum / float64(len(keep))
}
