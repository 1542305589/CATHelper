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
	"time"
)

const (
	kpiAggregateMaxWindowSec = int64(86400)
	kpiLocalCacheMaxAgeSec   = int64(7200)
)

// kpiAggregateRequest asks a daemon to aggregate its locally retained raw KPI
// JSONL over the most recent window_sec ending at its own latest sample. The
// center deliberately does not send an absolute window_end: nodes may have a
// fixed clock offset from the center, and their local raw data is authoritative.
type kpiAggregateRequest struct {
	WindowSec int64    `json:"window_sec"`
	Metrics   []string `json:"metrics,omitempty"`
}

// kpiAggregateResponse is the daemon → center aggregate result. WindowStart and
// WindowEnd are daemon-local sample timestamps for diagnostics; Vals follows the
// existing JSONL shape (device string → metric → aggregated value).
type kpiAggregateResponse struct {
	Node        string                        `json:"node,omitempty"`
	WindowSec   int64                         `json:"window_sec"`
	WindowStart int64                         `json:"window_start"`
	WindowEnd   int64                         `json:"window_end"`
	SampleCount int                           `json:"sample_count"`
	MetricNames []string                      `json:"metric_names,omitempty"`
	Vals        map[string]map[string]float64 `json:"vals"`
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
	samples, err := d.kpiSamplesForWindow(windowSec)
	if err != nil {
		http.Error(w, "load local KPI samples: "+err.Error(), http.StatusInternalServerError)
		return
	}
	resp := aggregateKPISamples(samples, windowSec, req.Metrics)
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
	// Prefer the recent in-memory cache when it fully covers the requested
	// local window; otherwise read the raw JSONL files from disk.
	d.kpiSamplesMu.Lock()
	cached := append([]kpiShipSample(nil), d.kpiSamples...)
	d.kpiSamplesMu.Unlock()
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
		if minTs <= maxTs-windowSec {
			return cached, nil
		}
	}
	if d.cfg.KpiDir == "" {
		return cached, nil
	}
	samples, err := readLocalKPISamples(d.cfg.KpiDir, windowSec)
	if err != nil {
		if len(cached) > 0 {
			return cached, nil
		}
		// An empty/missing directory simply means the daemon has no KPI data
		// yet; surface an empty aggregate rather than failing the pull.
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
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

// readLocalKPISamples reads newest files first until it has covered the local
// window ending at the newest sample timestamp. It is the cold-start fallback.
func readLocalKPISamples(dir string, windowSec int64) ([]kpiShipSample, error) {
	files, err := listLocalKPIFiles(dir)
	if err != nil {
		return nil, err
	}
	if len(files) == 0 {
		return nil, nil
	}
	var collected []kpiShipSample
	var latest int64
	for _, file := range files {
		samples, err := readAllKPISamples(file.path)
		if err != nil {
			return nil, err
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
		}
		collected = append(collected, samples...)
		if latest > 0 && minTs <= latest-windowSec {
			break
		}
	}
	if latest <= 0 {
		return collected, nil
	}
	cutoff := latest - windowSec
	out := make([]kpiShipSample, 0, len(collected))
	for _, sample := range collected {
		if sample.Ts >= cutoff && sample.Ts <= latest {
			out = append(out, sample)
		}
	}
	return out, nil
}

func aggregateKPISamples(samples []kpiShipSample, windowSec int64, metricFilter []string) kpiAggregateResponse {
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
		if sample.Ts < start || sample.Ts > latest || len(sample.Vals) == 0 {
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
	resp.MetricNames = make([]string, 0, len(seenMetrics))
	for metric := range seenMetrics {
		resp.MetricNames = append(resp.MetricNames, metric)
	}
	sort.Strings(resp.MetricNames)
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
	return resp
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
