package center

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	defaultKPIDetectInterval = 10 * time.Second
	kpiDetectTick            = time.Second
	kpiAggregationWindowSec  = 30
	kpiReferenceLimit        = 50000
	kpiMinReferencePoints    = 100
	kpiSpaceMinDevices       = 3
	kpiActiveRunningMin      = 1.0
	kpiEnableTimeDimension   = false
	kpiSampleRetention       = 48 * time.Hour
	kpiAnomalyRetention      = 30 * 24 * time.Hour
	vllmMetricsRetention     = 7 * 24 * time.Hour
	kpiAnomalyPersistCount   = defaultKPIAnomalyPersistCount // legacy alias; actual threshold is per-business
)

// kpiMetricSpec defines one detected metric. absolute=true means |z| > n is
// anomalous; absolute=false means only z < -n (low-side) is anomalous.
// timeN is retained for the (disabled) time dimension; space detection uses the
// multi-baseline band below instead of these z-score fields.
type kpiMetricSpec struct {
	name        string
	timeN       float64
	spaceN      float64
	madFloor    float64
	madFloorPct float64
	absolute    bool
	counter     bool // cumulative counter: aggregate as last-first delta over the window
}

var kpiMetricSpecs = []kpiMetricSpec{
	{name: "temp", timeN: 4, spaceN: 4, madFloor: 1, absolute: true},
	{name: "power", timeN: 4, spaceN: 4, madFloor: 5, absolute: true},
	{name: "aicore_freq", timeN: 3, spaceN: 3, madFloor: 5, madFloorPct: 0.0675, absolute: false},
	{name: "aicore_util", timeN: 4, spaceN: 4, madFloor: 5, absolute: true},
	{name: "hbm_bandwidth_util", timeN: 4, spaceN: 4, madFloor: 1, absolute: true},
	{name: "hbm_util", timeN: 4, spaceN: 4, madFloor: 1, absolute: true},
	{name: "tx_bandwidth", timeN: 4, spaceN: 4, madFloor: 1, absolute: true},
	{name: "rx_pfc_pkt", timeN: 4, spaceN: 4, madFloor: 1, absolute: true, counter: true},
	{name: "roce_tx_err_pkt", timeN: 4, spaceN: 4, madFloor: 1, absolute: true, counter: true},
	{name: "roce_out_of_order", timeN: 4, spaceN: 4, madFloor: 1, absolute: true, counter: true},
	{name: "roce_new_pkt_rty", timeN: 4, spaceN: 4, madFloor: 1, absolute: true, counter: true},
	{name: "python_gc_gen0_1m_collections", timeN: 4, spaceN: 4, madFloor: 1, absolute: true},
	{name: "python_gc_gen0_1m_max_dur", timeN: 4, spaceN: 4, madFloor: 1, absolute: true},
	{name: "python_gc_gen0_uncollected", timeN: 4, spaceN: 4, madFloor: 1, absolute: true, counter: true},
	{name: "python_gc_gen1_10m_collections", timeN: 4, spaceN: 4, madFloor: 1, absolute: true},
	{name: "python_gc_gen1_10m_max_dur", timeN: 4, spaceN: 4, madFloor: 1, absolute: true},
	{name: "python_gc_gen1_uncollected", timeN: 4, spaceN: 4, madFloor: 1, absolute: true, counter: true},
	{name: "python_gc_gen2_last_dur", timeN: 4, spaceN: 4, madFloor: 1, absolute: true},
	{name: "python_gc_gen2_uncollected", timeN: 4, spaceN: 4, madFloor: 1, absolute: true, counter: true},
	{name: "rss", timeN: 4, spaceN: 4, madFloor: 1, absolute: true},
	{name: "pss", timeN: 4, spaceN: 4, madFloor: 1, absolute: true},
	{name: "private_dirty", timeN: 4, spaceN: 4, madFloor: 1, absolute: true},
}

// defaultKPIMetricNames keeps the legacy three compute metrics enabled until
// the user saves an explicit metric filter selection.
var defaultKPIMetricNames = []string{"power", "aicore_util", "aicore_freq"}

func kpiMetricSpecByName(name string) (kpiMetricSpec, bool) {
	for _, spec := range kpiMetricSpecs {
		if spec.name == name {
			return spec, true
		}
	}
	return kpiMetricSpec{}, false
}

func defaultKPIMetrics() []string {
	return append([]string(nil), defaultKPIMetricNames...)
}

func allKPIMetricNames() []string {
	out := make([]string, 0, len(kpiMetricSpecs))
	for _, spec := range kpiMetricSpecs {
		out = append(out, spec.name)
	}
	return out
}

var kpiCounterMetricNames = map[string]bool{
	"rx_pfc_pkt":                 true,
	"roce_tx_err_pkt":            true,
	"roce_out_of_order":          true,
	"roce_new_pkt_rty":           true,
	"python_gc_gen0_uncollected": true,
	"python_gc_gen1_uncollected": true,
	"python_gc_gen2_uncollected": true,
}

func isKPICounterMetric(name string) bool { return kpiCounterMetricNames[name] }

func kpiMetricSpecForMetric(name string) kpiMetricSpec {
	if spec, ok := kpiMetricSpecByName(name); ok {
		return spec
	}
	return kpiMetricSpec{
		name: name, timeN: 4, spaceN: 4, madFloor: 1, absolute: true,
		counter: isKPICounterMetric(name),
	}
}

// normalizeKPIMetricSelection trims/dedupes metric names while preserving the
// caller's order. Unknown names are handled by validateKPIMetricSelection.
func normalizeKPIMetricSelection(in []string) []string {
	seen := make(map[string]bool, len(in))
	out := make([]string, 0, len(in))
	for _, name := range in {
		name = strings.TrimSpace(name)
		if name == "" || seen[name] {
			continue
		}
		seen[name] = true
		out = append(out, name)
	}
	return out
}

func validateKPIMetricSelection(in []string, allowed []string) error {
	valid := make(map[string]bool, len(allowed))
	for _, name := range allowed {
		valid[name] = true
	}
	for _, name := range in {
		name = strings.TrimSpace(name)
		if !valid[name] {
			return fmt.Errorf("unknown KPI metric %q", name)
		}
	}
	return nil
}

type kpiStats struct {
	median float64
	mad    float64
}

// kpiDetector owns the in-memory reference-invalid guard and consecutive
// anomaly state. The production path detects daemon-pulled aggregate rows in
// kpi_aggregated_samples; runForBusiness remains for the legacy raw-sample path.
type kpiDetector struct {
	store   *kpiStore
	metrics *metricsStore
	logf    func(format string, args ...any)

	mu           sync.Mutex
	lastDetected map[string]int64                    // business|node -> last detection ts
	streaks      map[string]map[string]*kpiKeyStreak // business|node -> device|metric -> consecutive state
	now          func() time.Time                    // injectable clock for tests
}

// kpiKeyStreak is the consecutive anomaly state for one (node, device, metric).
type kpiKeyStreak struct {
	Streak    int
	Triggered bool // profiler already triggered in this consecutive-anomaly episode
}

func newKPIDetector(store *kpiStore, metrics *metricsStore, logf func(format string, args ...any)) *kpiDetector {
	return &kpiDetector{
		store:        store,
		metrics:      metrics,
		logf:         logf,
		lastDetected: make(map[string]int64),
		streaks:      make(map[string]map[string]*kpiKeyStreak),
		now:          time.Now,
	}
}

func (d *kpiDetector) currentTime() time.Time {
	if d.now != nil {
		return d.now()
	}
	return time.Now()
}

func (d *kpiDetector) resetNodeStreaks(nodeKey string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.streaks, nodeKey)
}

func (d *kpiDetector) resetState(business string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for nodeKey := range d.streaks {
		if len(nodeKey) > len(business) && nodeKey[:len(business)+1] == business+"|" {
			delete(d.streaks, nodeKey)
		}
	}
}

func (d *kpiDetector) dropBusiness(business string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for key := range d.lastDetected {
		if len(key) > len(business) && key[:len(business)+1] == business+"|" {
			delete(d.lastDetected, key)
		}
	}
	for nodeKey := range d.streaks {
		if len(nodeKey) > len(business) && nodeKey[:len(business)+1] == business+"|" {
			delete(d.streaks, nodeKey)
		}
	}
}

// kpiCycleResult is one single-level KPI detection cycle's outcome.
type kpiCycleResult struct {
	Detected        bool
	TriggerProfiler bool // a key reached the consecutive-anomaly threshold this cycle
	LoadState       string
}

type kpiDueBusiness struct {
	name          string
	interval      time.Duration
	bandLow       float64
	bandHigh      float64
	kmeansK       int
	persistCount  int
	ns            KPINSigma
	refAdmitRatio float64
}

func (c *Center) kpiRetentionLoop(ctx context.Context) {
	if c.kpi == nil {
		return
	}
	ticker := time.NewTicker(time.Hour)
	defer ticker.Stop()
	for {
		if n, err := c.kpi.PruneVLLMMetrics(vllmMetricsRetention); err != nil {
			c.logf("vLLM metrics retention: %v", err)
		} else if n > 0 {
			c.logf("vLLM metrics retention: deleted %d rows (>=7d)", n)
		}
		if n, err := c.kpi.PruneKPI(kpiSampleRetention, kpiAnomalyRetention); err != nil {
			c.logf("KPI retention: %v", err)
		} else if n > 0 {
			c.logf("KPI retention: deleted %d rows (samples>=48h, anomalies>=30d; runs kept)", n)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (c *Center) kpiDetectLoop(ctx context.Context) {
	if c.kpiDet == nil {
		return
	}
	ticker := time.NewTicker(kpiDetectTick)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			for _, due := range c.dueKPIBusinesses(now) {
				go func(due kpiDueBusiness) {
					defer c.finishKPIDetection(due.name, due.interval)
					res, err := c.runKPIDetection(due)
					if err != nil {
						c.logf("KPI detection: business=%s: %v", due.name, err)
						return
					}
					if res.TriggerProfiler {
						c.triggerKPIProfiler(due.name)
					}
				}(due)
			}
		}
	}
}

func (c *Center) dueKPIBusinesses(now time.Time) []kpiDueBusiness {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]kpiDueBusiness, 0, len(c.biz))
	changed := false
	for name, b := range c.biz {
		interval := kpiBusinessInterval(b, c.cfg.KPIDetectInterval)
		if b.NextKPIDetect.IsZero() {
			b.NextKPIDetect = nextKPIBoundary(now, interval)
			changed = true
		}
		if now.Before(b.NextKPIDetect) || b.kpiDetecting {
			continue
		}
		b.kpiDetecting = true
		low, high := b.NormalizedKPIBand()
		out = append(out, kpiDueBusiness{name: name, interval: interval, bandLow: low, bandHigh: high, kmeansK: b.NormalizedKPIKMeansK(), persistCount: b.NormalizedKPIAnomalyPersistCount(), ns: b.KPINSigma.Normalized(), refAdmitRatio: b.NormalizedKPIReferenceAdmitRatio()})
	}
	if changed {
		c.save()
	}
	return out
}

func (c *Center) finishKPIDetection(name string, interval time.Duration) {
	c.mu.Lock()
	if b := c.biz[name]; b != nil {
		b.kpiDetecting = false
		b.NextKPIDetect = nextKPIBoundary(time.Now(), interval)
		c.save()
	}
	c.mu.Unlock()
}

// nextKPIBoundary returns the next wall-clock multiple of interval, so KPI
// detections stay on whole-second period boundaries.
func nextKPIBoundary(now time.Time, interval time.Duration) time.Time {
	sec := int64(interval / time.Second)
	if sec <= 0 {
		return now.Add(interval)
	}
	return time.Unix((now.Unix()/sec+1)*sec, 0)
}

// kpiBusinessInterval returns the business's single KPI detection interval.
func kpiBusinessInterval(b *Business, def time.Duration) time.Duration {
	if b != nil && b.KPIDetectIntervalSec >= 5 {
		return time.Duration(b.KPIDetectIntervalSec) * time.Second
	}
	if def >= 5 {
		return def
	}
	return defaultKPIDetectInterval
}

func (d *kpiDetector) runForBusiness(business string, interval time.Duration, bandLow, bandHigh float64, kmeansK int, ns KPINSigma, refAdmitRatio float64, persistCounts ...int) (kpiCycleResult, error) {
	persistCount := defaultKPIAnomalyPersistCount
	if len(persistCounts) > 0 && persistCounts[0] >= minKPIAnomalyPersistCount && persistCounts[0] <= maxKPIAnomalyPersistCount {
		persistCount = persistCounts[0]
	}
	var res kpiCycleResult
	nowUnix := d.currentTime().Unix()
	windowSec := int64(interval.Seconds())
	if windowSec < 5 {
		interval = defaultKPIDetectInterval
		windowSec = int64(interval.Seconds())
	}
	// Single-level cycles use a normalized wall-clock cycle boundary for
	// history/debug timestamps so all rows in one cycle share the same time.
	cycleEnd := nowUnix - nowUnix%windowSec

	load := loadSnapshot{}
	if d.metrics != nil {
		load = d.metrics.LoadSnapshot(business, nowUnix)
	}
	nodes, err := d.store.NodesDevices(business)
	if err != nil {
		return res, err
	}
	filters, err := d.store.Filters(business)
	if err != nil {
		return res, err
	}
	byNode := make(map[string]kpiFilter, len(filters))
	for _, f := range filters {
		byNode[f.Node] = f
	}
	selectedMetricNames, err := d.store.MetricFilter(business)
	if err != nil {
		return res, err
	}
	uploadedMetricNames, err := d.store.MetricNames(business)
	if err != nil {
		return res, err
	}
	uploadedMetricSet := make(map[string]bool, len(uploadedMetricNames))
	for _, name := range uploadedMetricNames {
		uploadedMetricSet[name] = true
	}
	selectedSpecs := make([]kpiMetricSpec, 0, len(selectedMetricNames))
	seenSpecs := make(map[string]bool, len(selectedMetricNames))
	for _, name := range selectedMetricNames {
		name = strings.TrimSpace(name)
		if name == "" || seenSpecs[name] || !uploadedMetricSet[name] {
			continue
		}
		seenSpecs[name] = true
		selectedSpecs = append(selectedSpecs, kpiMetricSpecForMetric(name))
	}

	for node, devices := range nodes {
		nodeKey := kpiNodeKey(business, node)
		latest, err := d.store.LatestSampleTs(business, node)
		if err != nil {
			d.logf("KPI detection: latest ts %s/%s: %v", business, node, err)
			d.resetNodeStreaks(nodeKey)
			continue
		}
		if latest == 0 || latest <= d.lastRun(business, node) {
			d.resetNodeStreaks(nodeKey)
			continue
		}
		d.setLastRun(business, node, latest)
		since := latest - windowSec
		filter := byNode[node]
		if filter.FilterAll {
			d.resetNodeStreaks(nodeKey)
			continue
		}
		allowed := filterDevices(devices, filter.Devices)
		if len(allowed) == 0 {
			d.resetNodeStreaks(nodeKey)
			continue
		}
		samples, err := d.store.RecentSamples(business, node, since)
		if err != nil {
			d.logf("KPI detection: recent samples %s/%s: %v", business, node, err)
			d.resetNodeStreaks(nodeKey)
			continue
		}
		current := aggregateCurrent(samples, allowed)
		if len(current) == 0 {
			d.resetNodeStreaks(nodeKey)
			continue
		}
		activeLoad := loadSnapshot{}
		if d.metrics != nil {
			// Strict active gate: every DP engine must have running >= 1
			// throughout the same backward detection window as the KPI samples.
			activeLoad = d.metrics.WindowSnapshot(business, since, latest)
		}
		nodeLoadState := classifyLoad(activeLoad)
		res.Detected = true
		res.LoadState = mergeLoadState(res.LoadState, nodeLoadState)

		// Space dimension only: per metric, cluster the current round's device
		// values into baselines and flag values outside the 0.7-1.3 band. No
		// cross-time comparison is performed.
		referenceInvalid := false
		refSince := since - int64(kpiSampleRetention.Seconds())
		if refCount, err := d.store.ReferenceCount(business, node, refSince, since, windowSec); err != nil {
			d.logf("KPI detection: reference count %s/%s: %v", business, node, err)
		} else if refCount < kpiMinReferencePoints {
			referenceInvalid = true
		}
		var debugRows []kpiDebugRow
		for _, spec := range selectedSpecs {
			if spec.counter {
				// Cumulative counters use no clustering/band algorithm: any
				// positive increment inside the detection window is an anomaly.
				for device, metrics := range current {
					row := kpiDebugRow{
						Ts: cycleEnd, Node: node, Device: device, Metric: spec.name, Kind: "space",
						BandLow: bandLow, BandHigh: bandHigh, LoadState: nodeLoadState,
					}
					value, has := metrics[spec.name]
					if !has {
						row.Status = "missing"
						debugRows = append(debugRows, row)
						continue
					}
					row.Value = value
					if value > 0 {
						row.Status = "anomaly"
					} else {
						row.Status = "ok"
					}
					debugRows = append(debugRows, row)
				}
				continue
			}
			values := make(map[int]float64)
			for device, metrics := range current {
				if value, ok := metrics[spec.name]; ok {
					values[device] = value
				}
			}
			baselines, bandAnomalies, clusters := DetectMajorBandDetailed(values, bandLow, bandHigh, kmeansK)
			anomalyByDevice := make(map[int]bool, len(bandAnomalies))
			for _, a := range bandAnomalies {
				anomalyByDevice[a.Device] = true
			}
			for device, metrics := range current {
				row := kpiDebugRow{
					Ts: cycleEnd, Node: node, Device: device, Metric: spec.name, Kind: "space",
					BandLow: bandLow, BandHigh: bandHigh, LoadState: nodeLoadState,
					Clusters: clusters,
				}
				value, has := metrics[spec.name]
				if !has {
					row.Status = "missing"
					debugRows = append(debugRows, row)
					continue
				}
				row.Value = value
				if len(values) < kpiSpaceMinDevices || len(baselines) == 0 {
					row.Status = "skipped"
					debugRows = append(debugRows, row)
					continue
				}
				row.Center, row.Ratio = nearestKPIBaseline(value, baselines)
				row.BaselineCount = len(baselines)
				row.Status = "ok"
				if anomalyByDevice[device] {
					row.Status = "anomaly"
				}
				debugRows = append(debugRows, row)
			}
		}
		sortKPIDebugRows(debugRows)
		if err := d.store.InsertDebugDetails(business, node, cycleEnd, debugRows); err != nil {
			d.logf("KPI debug detail %s/%s: %v", business, node, err)
		}

		// Consecutive anomaly persistence is per (node, device, metric): only
		// active cycles count; normal/inactive/unknown/missing resets the streak.
		// Once the streak reaches 5, keep writing the anomaly on every further
		// anomalous cycle until recovery.
		anomalies := make([]kpiAnomaly, 0)
		triggerProfiler := false
		if nodeLoadState == "active" {
			d.mu.Lock()
			nodeStreaks := d.streaks[nodeKey]
			if nodeStreaks == nil {
				nodeStreaks = make(map[string]*kpiKeyStreak)
				d.streaks[nodeKey] = nodeStreaks
			}
			seen := make(map[string]bool, len(debugRows))
			for i := range debugRows {
				row := &debugRows[i]
				key := kpiDebugKey(row.Device, row.Metric)
				seen[key] = true
				if row.Status != "anomaly" {
					delete(nodeStreaks, key)
					continue
				}
				st := nodeStreaks[key]
				if st == nil {
					st = &kpiKeyStreak{}
					nodeStreaks[key] = st
				}
				st.Streak++
				if st.Streak >= persistCount {
					if st.Streak == persistCount && !st.Triggered {
						st.Triggered = true
						triggerProfiler = true
					}
					anomalies = append(anomalies, kpiAnomaly{
						Business: business, Node: node, Device: row.Device, Ts: cycleEnd,
						Metric: row.Metric, Kind: row.Kind, Value: row.Value,
						Median: row.Center, Center: row.Center, Ratio: row.Ratio,
						BaselineCount: row.BaselineCount, Clusters: row.Clusters,
					})
				}
			}
			for key := range nodeStreaks {
				if !seen[key] {
					delete(nodeStreaks, key)
				}
			}
			d.mu.Unlock()
		} else {
			d.resetNodeStreaks(nodeKey)
		}
		if triggerProfiler {
			res.TriggerProfiler = true
		}

		if len(anomalies) > 0 && refAdmitRatio > 0 {
			admit := make(map[string]bool)
			for i := range anomalies {
				a := &anomalies[i]
				key := a.Node + "|" + strconv.Itoa(a.Device) + "|" + strconv.FormatInt(a.Ts, 10)
				ok, seen := admit[key]
				if !seen {
					ok = rand.Float64() < refAdmitRatio
					admit[key] = ok
				}
				a.ReferenceAdmitted = ok
			}
		}
		if err := d.store.InsertAnomalies(anomalies); err != nil {
			d.logf("KPI detection: store anomalies %s/%s: %v", business, node, err)
			anomalies = nil
		}
		flagged := make(map[int]bool)
		for _, a := range anomalies {
			flagged[a.Device] = true
		}
		rawAnomalies := 0
		rawFlagged := make(map[int]bool)
		for _, row := range debugRows {
			if row.Status == "anomaly" {
				rawAnomalies++
				rawFlagged[row.Device] = true
			}
		}
		if err := d.store.InsertDetectRun(kpiDetectRun{
			Business: business, Node: node, Ts: cycleEnd, Devices: len(current),
			Anomalies: rawAnomalies, Flagged: len(rawFlagged),
			ReferenceInvalid: referenceInvalid,
			LoadState:        nodeLoadState, Reqs5m: load.Reqs5m, RunningP90: load.RunningP90,
			LoadRatio: load.LoadRatio, MetricsFresh: load.Fresh,
		}); err != nil {
			d.logf("KPI detection: store run %s/%s: %v", business, node, err)
		}
		if len(anomalies) > 0 {
			d.logf("KPI detection: %s/%s anomalies=%d devices=%d (ts=%d)", business, node, len(anomalies), len(flagged), cycleEnd)
		}
	}
	if res.LoadState == "" {
		res.LoadState = "unknown"
	}
	return res, nil
}

func kpiDebugKey(device int, metric string) string {
	return strconv.Itoa(device) + "|" + metric
}

// sortKPIDebugRows orders detail rows by cycle time, then node, device and
// metric so all devices/metrics of one detection cycle are grouped together.
func sortKPIDebugRows(rows []kpiDebugRow) {
	sort.SliceStable(rows, func(i, j int) bool {
		if rows[i].Ts != rows[j].Ts {
			return rows[i].Ts < rows[j].Ts
		}
		if rows[i].Node != rows[j].Node {
			return rows[i].Node < rows[j].Node
		}
		if rows[i].Device != rows[j].Device {
			return rows[i].Device < rows[j].Device
		}
		return rows[i].Metric < rows[j].Metric
	})
}

// mergeLoadState combines per-node activity states for the business-level
// decision: any active node makes the business active; otherwise any unknown
// keeps it unknown; only all-not_active yields not_active.
func mergeLoadState(cur, next string) string {
	switch {
	case cur == "":
		return next
	case cur == "active" || next == "active":
		return "active"
	case cur == "unknown" || next == "unknown":
		return "unknown"
	default:
		return "not_active"
	}
}

func (d *kpiDetector) lastRun(business, node string) int64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.lastDetected[kpiNodeKey(business, node)]
}

func (d *kpiDetector) setLastRun(business, node string, ts int64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.lastDetected[kpiNodeKey(business, node)] = ts
}

func kpiNodeKey(business, node string) string { return business + "|" + node }

func filterDevices(devices, allow []int) []int {
	if len(allow) == 0 {
		return devices
	}
	allowed := make(map[int]bool, len(allow))
	for _, device := range allow {
		allowed[device] = true
	}
	out := make([]int, 0, len(devices))
	for _, device := range devices {
		if allowed[device] {
			out = append(out, device)
		}
	}
	return out
}

func aggregateCurrent(samples []kpiStoredSample, allow []int) map[int]map[string]float64 {
	allowed := make(map[int]bool, len(allow))
	for _, device := range allow {
		allowed[device] = true
	}
	grouped := make(map[int]map[string][]float64)
	for _, sample := range samples {
		if len(allowed) > 0 && !allowed[sample.Device] {
			continue
		}
		if grouped[sample.Device] == nil {
			grouped[sample.Device] = make(map[string][]float64)
		}
		for metric, value := range sample.Metrics {
			if metric == "" {
				continue
			}
			grouped[sample.Device][metric] = append(grouped[sample.Device][metric], value)
		}
	}
	out := make(map[int]map[string]float64, len(grouped))
	for device, metrics := range grouped {
		values := make(map[string]float64, len(metrics))
		for metric, list := range metrics {
			if isKPICounterMetric(metric) {
				values[metric] = kpiCounterDelta(list)
			} else {
				values[metric] = midmean(list)
			}
		}
		if len(values) > 0 {
			out[device] = values
		}
	}
	return out
}

// kpiCounterDelta computes the increment of a cumulative counter over the
// detection window, handling 64-bit counter wrap.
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

// aggregateReference groups raw reference samples into the same window buckets as
// the current point, so time-dimension median/MAD compares like with like.
func aggregateReference(ref []kpiRefPoint, windowSec int64) []kpiRefPoint {
	if windowSec <= 0 {
		windowSec = int64(defaultKPIDetectInterval.Seconds())
	}
	type bucket struct {
		ts     int64
		values map[string][]float64
	}
	buckets := make(map[int64]*bucket)
	for _, point := range ref {
		bucketTS := (point.Ts / windowSec) * windowSec
		b := buckets[bucketTS]
		if b == nil {
			b = &bucket{ts: bucketTS, values: make(map[string][]float64)}
			buckets[bucketTS] = b
		}
		for metric, value := range point.Metrics {
			if metric != "" {
				b.values[metric] = append(b.values[metric], value)
			}
		}
	}
	out := make([]kpiRefPoint, 0, len(buckets))
	for _, b := range buckets {
		metrics := make(map[string]float64)
		for metric, values := range b.values {
			if isKPICounterMetric(metric) {
				metrics[metric] = kpiCounterDelta(values)
			} else {
				metrics[metric] = midmean(values)
			}
		}
		if len(metrics) > 0 {
			out = append(out, kpiRefPoint{Ts: b.ts, Metrics: metrics})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Ts < out[j].Ts })
	return out
}

func computeMetricStats(ref []kpiRefPoint) map[string]kpiStats {
	out := make(map[string]kpiStats)
	names := make(map[string]bool)
	for _, point := range ref {
		for name := range point.Metrics {
			names[name] = true
		}
	}
	for name := range names {
		spec := kpiMetricSpecForMetric(name)
		values := make([]float64, 0, len(ref))
		for _, point := range ref {
			if value, ok := point.Metrics[name]; ok {
				values = append(values, value)
			}
		}
		if len(values) == 0 {
			continue
		}
		median, mad := medianMAD(values)
		mad = effectiveMAD(mad, spec.madFloor)
		out[name] = kpiStats{median: median, mad: mad}
	}
	return out
}

func isKPIAnomaly(z, n float64, absolute bool) bool {
	if absolute {
		return math.Abs(z) > n
	}
	return z < -n
}

func medianMAD(values []float64) (medianValue, mad float64) {
	if len(values) == 0 {
		return 0, 0
	}
	medianValue = median(values)
	deviations := make([]float64, len(values))
	for i, value := range values {
		deviations[i] = math.Abs(value - medianValue)
	}
	return medianValue, median(deviations)
}

func effectiveMAD(mad, madFloor float64) float64 {
	if madFloor > 0 && mad < madFloor {
		return madFloor
	}
	return mad
}

func modifiedZ(value, medianValue, mad, madFloor float64) float64 {
	if madFloor <= 0 {
		madFloor = math.Max(math.Abs(medianValue)*1e-6, 1e-9)
	}
	if mad < madFloor {
		mad = madFloor
	}
	return 0.6745 * (value - medianValue) / mad
}

func median(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}
	sorted := append([]float64(nil), values...)
	sort.Float64s(sorted)
	n := len(sorted)
	if n%2 == 1 {
		return sorted[n/2]
	}
	return (sorted[n/2-1] + sorted[n/2]) / 2
}

func midmean(values []float64) float64 {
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

func allEqual(values []float64) bool {
	if len(values) < 2 {
		return true
	}
	first := values[0]
	for _, value := range values[1:] {
		if value != first {
			return false
		}
	}
	return true
}

func valuesToSlice(values map[int]float64) []float64 {
	out := make([]float64, 0, len(values))
	for _, value := range values {
		out = append(out, value)
	}
	return out
}

// triggerKPIProfiler triggers a KPI-initiated profiler round once per episode
// when a (node, device, metric) reaches the consecutive anomaly threshold.
func (c *Center) triggerKPIProfiler(business string) {
	c.mu.Lock()
	b := c.biz[business]
	if b == nil {
		c.mu.Unlock()
		return
	}
	if b.Paused || time.Now().Before(b.kpiProfilerCooldownUntil) {
		c.mu.Unlock()
		return
	}
	c.mu.Unlock()
	c.logf("business %s: consecutive KPI anomalies reached threshold; triggering profiler (cooldown 10m)", business)
	go c.triggerBusinessFromKPI(b)
}
