package center

import (
	"math/rand"
	"strconv"
	"strings"
	"time"
)

// runForBusinessAggregated is the production KPI detection path. Unlike
// runForBusiness (kept for the legacy raw-sample/unit-test path), current
// values are already aggregated by each daemon and read from
// kpi_aggregated_samples for one center cycle timestamp.
func (d *kpiDetector) runForBusinessAggregated(business string, interval time.Duration, cycleEnd int64, bandLow, bandHigh float64, kmeansK int, ns KPINSigma, refAdmitRatio float64, persistCounts ...int) (kpiCycleResult, error) {
	persistCount := defaultKPIAnomalyPersistCount
	if len(persistCounts) > 0 && persistCounts[0] >= minKPIAnomalyPersistCount && persistCounts[0] <= maxKPIAnomalyPersistCount {
		persistCount = persistCounts[0]
	}
	var res kpiCycleResult
	windowSec := int64(interval.Seconds())
	if windowSec < 5 {
		interval = defaultKPIDetectInterval
		windowSec = int64(interval.Seconds())
	}
	if cycleEnd <= 0 {
		nowUnix := d.currentTime().Unix()
		cycleEnd = nowUnix - nowUnix%windowSec
	}
	load := loadSnapshot{}
	if d.metrics != nil {
		load = d.metrics.LoadSnapshot(business, d.currentTime().Unix())
	}
	nodes, err := d.store.AggregatedCycle(business, cycleEnd)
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
	processFilters, err := d.store.ProcessFilters(business)
	if err != nil {
		return res, err
	}
	procFilterByNode := make(map[string]kpiProcessFilter, len(processFilters))
	for _, f := range processFilters {
		procFilterByNode[f.Node] = f
	}
	processCatalog, err := d.store.Processes(business)
	if err != nil {
		return res, err
	}
	processComms := make(map[string]map[int]string)
	for _, process := range processCatalog {
		if processComms[process.Node] == nil {
			processComms[process.Node] = make(map[int]string)
		}
		processComms[process.Node][process.PID] = process.Comm
	}
	selectedSpecs, err := d.selectedMetricSpecs(business)
	if err != nil {
		return res, err
	}
	for node, samples := range nodes {
		nodeKey := kpiNodeKey(business, node)
		if cycleEnd <= d.lastRun(business, node) {
			d.resetNodeStreaks(nodeKey)
			continue
		}
		d.setLastRun(business, node, cycleEnd)
		filter := byNode[node]
		var npuDevices []int
		for _, sample := range samples {
			if len(sample.Metrics) == 0 || isPythonGCProcessMetrics(sample.Metrics) {
				continue
			}
			npuDevices = append(npuDevices, sample.Device)
		}
		var allowedNPU []int
		if !filter.FilterAll {
			allowedNPU = filterDevices(npuDevices, filter.Devices)
		}
		allowedNPUSet := make(map[int]bool, len(allowedNPU))
		for _, device := range allowedNPU {
			allowedNPUSet[device] = true
		}
		current := make(map[int]map[string]float64)
		for _, sample := range samples {
			if len(sample.Metrics) == 0 || isPythonGCProcessMetrics(sample.Metrics) {
				continue
			}
			if allowedNPUSet[sample.Device] {
				current[sample.Device] = sample.Metrics
			}
		}
		procFilter, hasProcFilter := procFilterByNode[node]
		comms := processComms[node]
		for _, sample := range samples {
			if len(sample.Metrics) == 0 || !isPythonGCProcessMetrics(sample.Metrics) {
				continue
			}
			if processAllowedForNode(sample.Device, procFilter, hasProcFilter, comms) {
				current[sample.Device] = sample.Metrics
			}
		}
		if len(current) == 0 {
			d.resetNodeStreaks(nodeKey)
			continue
		}
		since := cycleEnd - windowSec
		d.processAggregatedNodeCycle(business, node, cycleEnd, since, windowSec, load,
			current, selectedSpecs, bandLow, bandHigh, kmeansK, refAdmitRatio, persistCount, &res)
	}
	if res.LoadState == "" {
		res.LoadState = "unknown"
	}
	return res, nil
}

func (d *kpiDetector) selectedMetricSpecs(business string) ([]kpiMetricSpec, error) {
	selectedMetricNames, err := d.store.MetricFilter(business)
	if err != nil {
		return nil, err
	}
	uploadedMetricNames, err := d.store.MetricNames(business)
	if err != nil {
		return nil, err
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
	return selectedSpecs, nil
}

func (d *kpiDetector) processAggregatedNodeCycle(business, node string, cycleEnd, since, windowSec int64, load loadSnapshot, current map[int]map[string]float64, selectedSpecs []kpiMetricSpec, bandLow, bandHigh float64, kmeansK int, refAdmitRatio float64, persistCount int, res *kpiCycleResult) {
	nodeKey := kpiNodeKey(business, node)
	activeLoad := loadSnapshot{}
	if d.metrics != nil {
		// Strict active gate: every DP engine must have running >= 1
		// throughout the same detection window, bounded by the center's
		// aligned cycle boundary. KPI values themselves are not compared to
		// center wall-clock timestamps (daemons may have a fixed offset).
		activeLoad = d.metrics.WindowSnapshot(business, since, cycleEnd)
	}
	nodeLoadState := classifyLoad(activeLoad)
	res.Detected = true
	res.LoadState = mergeLoadState(res.LoadState, nodeLoadState)

	referenceInvalid := false
	refSince := since - int64(kpiSampleRetention.Seconds())
	if refCount, err := d.store.ReferenceCount(business, node, refSince, since, windowSec); err != nil {
		d.logf("KPI detection: reference count %s/%s: %v", business, node, err)
	} else if refCount < kpiMinReferencePoints {
		referenceInvalid = true
	}
	var debugRows []kpiDebugRow
	for _, spec := range selectedSpecs {
		specCurrent := scopedKPIValues(current, spec.name)
		if spec.counter {
			for device, metrics := range specCurrent {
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
		for device, metrics := range specCurrent {
			if value, ok := metrics[spec.name]; ok {
				values[device] = value
			}
		}
		if isPythonGCMetricName(spec.name) && allZeroKPIValues(values) {
			for device, metrics := range specCurrent {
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
				row.Center = 0
				row.Ratio = 1
				row.BaselineCount = 1
				row.Status = "ok"
				debugRows = append(debugRows, row)
			}
			continue
		}
		baselines, bandAnomalies, clusters := DetectMajorBandDetailed(values, bandLow, bandHigh, kmeansK)
		anomalyByDevice := make(map[int]bool, len(bandAnomalies))
		for _, a := range bandAnomalies {
			anomalyByDevice[a.Device] = true
		}
		for device, metrics := range specCurrent {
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
