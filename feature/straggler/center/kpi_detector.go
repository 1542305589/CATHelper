package center

import (
	"context"
	"math"
	"math/rand"
	"sort"
	"strconv"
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
	kpiActiveUtilMedianPct   = 25.0
	kpiEnableTimeDimension   = false
	kpiSampleRetention       = 48 * time.Hour
	kpiAnomalyRetention      = 30 * 24 * time.Hour
	vllmMetricsRetention     = 7 * 24 * time.Hour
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
}

var kpiMetricSpecs = []kpiMetricSpec{
	{name: "power", timeN: 4, spaceN: 4, madFloor: 5, absolute: true},
	{name: "aicore_util", timeN: 4, spaceN: 4, madFloor: 5, absolute: true},
	{name: "aicore_freq", timeN: 3, spaceN: 3, madFloor: 5, madFloorPct: 0.0675, absolute: false},
}

type kpiStats struct {
	median float64
	mad    float64
}

// kpiDetector owns the in-memory reference-invalid guard. Reference data itself is
// always queried from kpi_samples; there is no separate baseline database.
type kpiDetector struct {
	store   *kpiStore
	metrics *metricsStore
	logf    func(format string, args ...any)

	mu           sync.Mutex
	lastDetected map[string]int64        // business|node -> last detection ts
	windows      map[string]*kpiL1Window // business -> in-progress L1 accumulation window
	now          func() time.Time        // injectable clock for tests
}

// kpiL1Window accumulates L2 sub-runs until one L1 reporting window completes.
// L2 runs are still executed every kpi_interval_sec, but only after all
// kpi_report_interval_sec/kpi_interval_sec sub-runs does the detector emit L1
// records/anomalies.
type kpiL1Window struct {
	Start   int64
	Target  int
	SubRuns int
	Nodes   map[string]*kpiL1Node
}

type kpiL1Node struct {
	AnomalyCount         map[string]int // device|metric -> number of active+L2-anomalous sub-runs
	LastDebug            []kpiDebugRow  // latest sub-run's per-device/metric debug rows
	AllDebug             []kpiDebugRow  // every L2 sub-run's debug rows, kept for L1 debug detail
	LastDevices          int
	LastReferenceInvalid bool
	SubRuns              int    // number of L2 sub-runs in which this node was actually evaluated
	AggLoadState         string // strict load state across all L2 sub-runs (active only if every sub-run active)
}

func newKPIDetector(store *kpiStore, metrics *metricsStore, logf func(format string, args ...any)) *kpiDetector {
	return &kpiDetector{
		store:        store,
		metrics:      metrics,
		logf:         logf,
		lastDetected: make(map[string]int64),
		windows:      make(map[string]*kpiL1Window),
		now:          time.Now,
	}
}

func (d *kpiDetector) currentTime() time.Time {
	if d.now != nil {
		return d.now()
	}
	return time.Now()
}

func (d *kpiDetector) resetWindow(business string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.windows, business)
}

func (d *kpiDetector) dropBusiness(business string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.windows, business)
	for key := range d.lastDetected {
		if len(key) > len(business) && key[:len(business)+1] == business+"|" {
			delete(d.lastDetected, key)
		}
	}
}

// kpiCycleResult is one business detection cycle's outcome. Reported is true
// only when an L1 reporting window completed (so L2 sub-runs do not advance the
// anomaly streak or write KPI records).
type kpiCycleResult struct {
	Detected    bool
	Reported    bool
	RealAnomaly bool
	LoadState   string
}

type kpiDueBusiness struct {
	name           string
	interval       time.Duration
	reportInterval time.Duration
	bandLow        float64
	bandHigh       float64
	kmeansK        int
	ns             KPINSigma
	refAdmitRatio  float64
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
					res, err := c.kpiDet.runForBusiness(due.name, due.interval, due.reportInterval, due.bandLow, due.bandHigh, due.kmeansK, due.ns, due.refAdmitRatio)
					if err != nil {
						c.logf("KPI detection: business=%s: %v", due.name, err)
						return
					}
					if !res.Reported {
						return
					}
					c.recordKPIAnomaly(due.name, res.RealAnomaly, res.LoadState)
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
		interval, reportInterval := kpiBusinessIntervals(b, c.cfg.KPIDetectInterval)
		if b.NextKPIDetect.IsZero() {
			b.NextKPIDetect = nextKPIBoundary(now, interval)
			changed = true
		}
		if now.Before(b.NextKPIDetect) || b.kpiDetecting {
			continue
		}
		b.kpiDetecting = true
		low, high := b.NormalizedKPIBand()
		out = append(out, kpiDueBusiness{name: name, interval: interval, reportInterval: reportInterval, bandLow: low, bandHigh: high, kmeansK: b.NormalizedKPIKMeansK(), ns: b.KPINSigma.Normalized(), refAdmitRatio: b.NormalizedKPIReferenceAdmitRatio()})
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

// nextKPIBoundary returns the next wall-clock multiple of interval, so L2
// detections (and therefore L1 buckets) stay on whole-second period boundaries.
func nextKPIBoundary(now time.Time, interval time.Duration) time.Time {
	sec := int64(interval / time.Second)
	if sec <= 0 {
		return now.Add(interval)
	}
	return time.Unix((now.Unix()/sec+1)*sec, 0)
}

// kpiBusinessIntervals returns (L2 detect, L1 report). Legacy/zero report
// intervals fall back to L1=L2, preserving the old single-level cadence.
func kpiBusinessIntervals(b *Business, def time.Duration) (detect, report time.Duration) {
	detect = def
	if detect < 5*time.Second {
		detect = defaultKPIDetectInterval
	}
	if b != nil && b.KPIDetectIntervalSec >= 5 {
		detect = time.Duration(b.KPIDetectIntervalSec) * time.Second
	}
	report = detect
	if b != nil && b.KPIReportIntervalSec >= 5 {
		report = time.Duration(b.KPIReportIntervalSec) * time.Second
	}
	if report < detect || report%detect != 0 {
		report = detect
	}
	return detect, report
}

// kpiBusinessInterval returns only the L2 detect interval (kept for callers
// that predate the two-level cadence).
func kpiBusinessInterval(b *Business, def time.Duration) time.Duration {
	detect, _ := kpiBusinessIntervals(b, def)
	return detect
}

func (d *kpiDetector) runForBusiness(business string, interval, reportInterval time.Duration, bandLow, bandHigh float64, kmeansK int, ns KPINSigma, refAdmitRatio float64) (kpiCycleResult, error) {
	var res kpiCycleResult
	nowUnix := d.currentTime().Unix()
	detectSec := int64(interval.Seconds())
	if detectSec < 5 {
		interval = defaultKPIDetectInterval
		detectSec = int64(interval.Seconds())
	}
	reportSec := int64(reportInterval.Seconds())
	if reportSec < detectSec || reportSec%detectSec != 0 {
		reportSec = detectSec
	}
	targetRuns := int(reportSec / detectSec)
	if targetRuns < 1 {
		targetRuns = 1
	}
	// L1 windows are aligned to wall-clock buckets; the record timestamp is the
	// window end (the L1 reporting time). An incomplete bucket is discarded when
	// the next bucket starts, so missing L2 sub-runs can never be reported as
	// anomalies. After a completed window, fast successive runs continue with
	// the next logical L1 window instead of being dropped if the wall-clock
	// bucket has not advanced yet.
	bucketStart := nowUnix - nowUnix%reportSec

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

	var l1End int64
	d.mu.Lock()
	win := d.windows[business]
	if win == nil || win.Target != targetRuns {
		win = &kpiL1Window{Start: bucketStart, Target: targetRuns, Nodes: make(map[string]*kpiL1Node)}
		d.windows[business] = win
	} else if win.SubRuns >= win.Target {
		nextStart := win.Start + reportSec
		if bucketStart > nextStart {
			nextStart = bucketStart
		}
		win = &kpiL1Window{Start: nextStart, Target: targetRuns, Nodes: make(map[string]*kpiL1Node)}
		d.windows[business] = win
	} else if bucketStart > win.Start {
		// Wall clock entered a newer L1 bucket while the previous window was
		// incomplete; discard that partial window and align to the new bucket.
		win = &kpiL1Window{Start: bucketStart, Target: targetRuns, Nodes: make(map[string]*kpiL1Node)}
		d.windows[business] = win
	}
	win.SubRuns++
	windowSubRuns := win.SubRuns
	finalize := windowSubRuns == win.Target
	l1End = win.Start + reportSec
	l2End := win.Start + int64(windowSubRuns)*detectSec
	d.mu.Unlock()

	for node, devices := range nodes {
		latest, err := d.store.LatestSampleTs(business, node)
		if err != nil {
			d.logf("KPI detection: latest ts %s/%s: %v", business, node, err)
			continue
		}
		if latest == 0 || latest <= d.lastRun(business, node) {
			continue
		}
		d.setLastRun(business, node, latest)
		windowSec := detectSec
		since := latest - windowSec
		filter := byNode[node]
		if filter.FilterAll {
			continue
		}
		allowed := filterDevices(devices, filter.Devices)
		if len(allowed) == 0 {
			continue
		}
		samples, err := d.store.RecentSamples(business, node, since)
		if err != nil {
			d.logf("KPI detection: recent samples %s/%s: %v", business, node, err)
			continue
		}
		current := aggregateCurrent(samples, allowed)
		if len(current) == 0 {
			continue
		}
		utilValues := make([]float64, 0, len(current))
		for _, metrics := range current {
			if value, ok := metrics["aicore_util"]; ok {
				utilValues = append(utilValues, value)
			}
		}
		activeLoad := loadSnapshot{}
		if d.metrics != nil {
			// Strict L2 active gate: every known DP engine must have
			// running >= 1 across all /metrics samples inside the same
			// backward L2 window used for the KPI samples ([latest-L2, latest]).
			activeLoad = d.metrics.WindowSnapshot(business, since, latest)
		}
		nodeLoadState := classifyLoad(activeLoad, median(utilValues))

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
		for _, spec := range kpiMetricSpecs {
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
					Ts: l2End, Node: node, Device: device, Metric: spec.name, Kind: "space",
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

		// Accumulate this L2 result into the L1 window; nothing is written to
		// kpi_anomaly/kpi_debug_detail/kpi_detect_run until L1 completes.
		// Only active L2 sub-runs can contribute to the L1 anomaly count: a
		// device/metric must be anomalous in every L2 of the L1 window, and every
		// one of those L2 sub-runs must be active.
		acc := win.Nodes[node]
		if acc == nil {
			acc = &kpiL1Node{AnomalyCount: make(map[string]int)}
			win.Nodes[node] = acc
		}
		acc.SubRuns++
		acc.AggLoadState = mergeLoadStateAll(acc.AggLoadState, nodeLoadState)
		if nodeLoadState == "active" {
			for _, row := range debugRows {
				if row.Status == "anomaly" {
					acc.AnomalyCount[kpiDebugKey(row.Device, row.Metric)]++
				}
			}
		}
		acc.LastDebug = debugRows
		acc.AllDebug = append(acc.AllDebug, debugRows...)
		acc.LastDevices = len(current)
		acc.LastReferenceInvalid = referenceInvalid
	}

	if !finalize {
		return res, nil
	}
	res.Reported = true
	res.Detected = len(win.Nodes) > 0
	for node, acc := range win.Nodes {
		nodeLoadState := acc.AggLoadState
		if nodeLoadState == "" {
			nodeLoadState = "unknown"
		}
		if acc.SubRuns < windowSubRuns {
			// At least one L2 sub-run had no evaluation (missing data/filtered);
			// it cannot be considered active for the whole L1 window.
			nodeLoadState = mergeLoadStateAll(nodeLoadState, "unknown")
		}
		allSubRunsActive := nodeLoadState == "active" && acc.SubRuns == windowSubRuns

		// Final L1 anomaly rows come from the last L2 sub-run, only when every
		// sub-run was active and anomalous. Debug detail keeps every raw L2 row
		// (including per-L2 anomalies/ok/missing/skipped).
		anomalies := make([]kpiAnomaly, 0)
		for i := range acc.LastDebug {
			row := &acc.LastDebug[i]
			if row.Status != "anomaly" {
				continue
			}
			key := kpiDebugKey(row.Device, row.Metric)
			if !allSubRunsActive || acc.AnomalyCount[key] != windowSubRuns {
				continue
			}
			anomalies = append(anomalies, kpiAnomaly{
				Business: business, Node: node, Device: row.Device, Ts: l1End,
				Metric: row.Metric, Kind: row.Kind, Value: row.Value,
				Median: row.Center, Center: row.Center, Ratio: row.Ratio,
				BaselineCount: row.BaselineCount, Clusters: row.Clusters,
			})
		}
		finalDebug := append([]kpiDebugRow(nil), acc.AllDebug...)
		sortKPIDebugRows(finalDebug)
		if err := d.store.InsertDebugDetails(business, node, l1End, finalDebug); err != nil {
			d.logf("KPI debug detail %s/%s: %v", business, node, err)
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
		res.LoadState = mergeLoadState(res.LoadState, nodeLoadState)
		// Only L1 windows whose every L2 sub-run was active can count toward the
		// profiler-trigger streak.
		if allSubRunsActive && len(anomalies) > 0 {
			res.RealAnomaly = true
		}
		if err := d.store.InsertDetectRun(kpiDetectRun{
			Business: business, Node: node, Ts: l1End, Devices: acc.LastDevices,
			Anomalies: len(anomalies), Flagged: len(flagged),
			ReferenceInvalid: acc.LastReferenceInvalid,
			LoadState:        nodeLoadState, Reqs5m: load.Reqs5m, RunningP90: load.RunningP90,
			LoadRatio: load.LoadRatio, MetricsFresh: load.Fresh,
		}); err != nil {
			d.logf("KPI detection: store run %s/%s: %v", business, node, err)
		}
		if len(anomalies) > 0 {
			d.logf("KPI detection: %s/%s anomalies=%d devices=%d (L1 ts=%d, sub-runs=%d)", business, node, len(anomalies), len(flagged), l1End, windowSubRuns)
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

// sortKPIDebugRows orders detail rows by L2 window end time, then node, device
// and metric so all devices/metrics of one L2 sub-run are grouped together.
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

// mergeLoadStateAll combines per-L2 load states inside one L1 window. Unlike
// mergeLoadState (across nodes, where any active node makes the business
// active), time aggregation is strict: active requires every L2 sub-run to be
// active; otherwise unknown takes precedence over not_active.
func mergeLoadStateAll(cur, next string) string {
	switch {
	case cur == "":
		return next
	case next == "":
		return cur
	case cur == "active" && next == "active":
		return "active"
	case cur == "unknown" || next == "unknown":
		return "unknown"
	default:
		return "not_active"
	}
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
		for _, spec := range kpiMetricSpecs {
			if value, ok := sample.Metrics[spec.name]; ok {
				grouped[sample.Device][spec.name] = append(grouped[sample.Device][spec.name], value)
			}
		}
	}
	out := make(map[int]map[string]float64, len(grouped))
	for device, metrics := range grouped {
		values := make(map[string]float64, len(metrics))
		for metric, list := range metrics {
			values[metric] = midmean(list)
		}
		if len(values) > 0 {
			out[device] = values
		}
	}
	return out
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
		for _, spec := range kpiMetricSpecs {
			if value, ok := point.Metrics[spec.name]; ok {
				b.values[spec.name] = append(b.values[spec.name], value)
			}
		}
	}
	out := make([]kpiRefPoint, 0, len(buckets))
	for _, b := range buckets {
		metrics := make(map[string]float64)
		for metric, values := range b.values {
			metrics[metric] = midmean(values)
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
	for _, spec := range kpiMetricSpecs {
		values := make([]float64, 0, len(ref))
		for _, point := range ref {
			if value, ok := point.Metrics[spec.name]; ok {
				values = append(values, value)
			}
		}
		if len(values) == 0 {
			continue
		}
		median, mad := medianMAD(values)
		mad = effectiveMAD(mad, spec.madFloor)
		out[spec.name] = kpiStats{median: median, mad: mad}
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

// recordKPIAnomaly updates the per-business anomaly streak and triggers a
// profiler run after three consecutive anomaly runs, with a 10-minute cooldown.
func (c *Center) recordKPIAnomaly(business string, hadAnomaly bool, loadState string) {
	c.mu.Lock()
	b := c.biz[business]
	if b == nil {
		c.mu.Unlock()
		return
	}
	if !hadAnomaly || loadState != "active" {
		b.kpiAnomalyStreak = 0
		c.mu.Unlock()
		return
	}
	b.kpiAnomalyStreak++
	if b.kpiAnomalyStreak < 3 {
		c.mu.Unlock()
		return
	}
	if b.Paused || time.Now().Before(b.kpiProfilerCooldownUntil) {
		c.mu.Unlock()
		return
	}
	b.kpiAnomalyStreak = 0
	c.mu.Unlock()
	c.logf("business %s: 3 consecutive KPI anomaly runs; triggering profiler (cooldown 10m)", business)
	go c.triggerBusinessFromKPI(b)
}
