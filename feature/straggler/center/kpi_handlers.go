package center

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"
)

const maxKPIReportBytes = 16 << 20

// handleKPIIngest is the legacy raw-KPI ingest endpoint retained for
// compatibility with old daemons/tests. New daemons do not call it; the center
// pulls window aggregates from matched daemons during KPI detection instead.
// Auth mirrors handleOpMetric: the business must exist, the daemon must belong
// to it, and X-Match-Key must match the daemon's key.
func (c *Center) handleKPIIngest(w http.ResponseWriter, r *http.Request) {
	business := r.PathValue("business")
	daemon := r.PathValue("daemon")
	key := r.Header.Get("X-Match-Key")

	if c.kpi == nil {
		http.Error(w, "kpi store disabled", http.StatusServiceUnavailable)
		return
	}
	if !c.kpiDaemonAuthorized(business, daemon, key) {
		http.Error(w, "daemon not matched to this center", http.StatusForbidden)
		return
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, maxKPIReportBytes+1))
	if err != nil {
		http.Error(w, "read body: "+err.Error(), http.StatusBadRequest)
		return
	}
	if len(body) > maxKPIReportBytes {
		http.Error(w, "kpi report too large", http.StatusRequestEntityTooLarge)
		return
	}
	var report kpiReport
	if err := json.Unmarshal(body, &report); err != nil {
		http.Error(w, "invalid kpi report: "+err.Error(), http.StatusBadRequest)
		return
	}
	if len(report.Samples) == 0 {
		http.Error(w, "kpi report has no samples", http.StatusBadRequest)
		return
	}
	if len(report.Samples) > 10000 {
		http.Error(w, "too many kpi samples", http.StatusRequestEntityTooLarge)
		return
	}
	node := kpiNodeLabel(report.Node, daemon)
	rows, err := c.kpi.Insert(business, daemon, node, report.Samples)
	if err != nil {
		c.logf("kpi ingest: business=%q daemon=%q: %v", business, daemon, err)
		http.Error(w, "store kpi: "+err.Error(), http.StatusInternalServerError)
		return
	}
	if rows == 0 {
		http.Error(w, "no valid kpi rows", http.StatusBadRequest)
		return
	}
	writeJSON(w, map[string]any{"status": "ok", "samples": len(report.Samples), "rows": rows})
}

// handleBusinessKPIDevices returns all node/device pairs from the latest KPI data,
// ignoring the allowlist, so the console can render selectable cards.
func (c *Center) handleBusinessKPIDevices(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if !c.businessExists(name) {
		http.Error(w, "business not found", http.StatusNotFound)
		return
	}
	if c.kpi == nil {
		http.Error(w, "kpi store disabled", http.StatusServiceUnavailable)
		return
	}
	nodes, err := c.kpi.Devices(name)
	if err != nil {
		http.Error(w, "query kpi devices: "+err.Error(), http.StatusInternalServerError)
		return
	}
	processes, err := c.kpi.Processes(name)
	if err != nil {
		http.Error(w, "query kpi processes: "+err.Error(), http.StatusInternalServerError)
		return
	}
	eligible := filterVLLMProcesses(processes)
	if len(nodes) == 0 || c.businessHasHealthyDaemon(name) {
		c.refreshKPIMetadata(name)
		nodes, err = c.kpi.Devices(name)
		if err != nil {
			http.Error(w, "query kpi devices: "+err.Error(), http.StatusInternalServerError)
			return
		}
		processes, err = c.kpi.Processes(name)
		if err != nil {
			http.Error(w, "query kpi processes: "+err.Error(), http.StatusInternalServerError)
			return
		}
		eligible = filterVLLMProcesses(processes)
	}
	writeJSON(w, map[string]any{"business": name, "nodes": nodes, "processes": eligible})
}

func filterVLLMProcesses(processes []kpiProcessInfo) []kpiProcessInfo {
	out := make([]kpiProcessInfo, 0, len(processes))
	for _, process := range processes {
		if isVLLMBottomProcess(process.Comm) {
			out = append(out, process)
		}
	}
	return out
}

func (c *Center) businessHasHealthyDaemon(name string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	b := c.biz[name]
	if b == nil {
		return false
	}
	for _, d := range b.Daemons {
		if d.matchState == "healthy" || d.healthy {
			return true
		}
	}
	return false
}

// handleBusinessKPIFilterGet returns the stored card allowlists and selected
// KPI metrics for a business.
func (c *Center) handleBusinessKPIFilterGet(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if !c.businessExists(name) {
		http.Error(w, "business not found", http.StatusNotFound)
		return
	}
	if c.kpi == nil {
		http.Error(w, "kpi store disabled", http.StatusServiceUnavailable)
		return
	}
	filters, err := c.kpi.Filters(name)
	if err != nil {
		http.Error(w, "query kpi filter: "+err.Error(), http.StatusInternalServerError)
		return
	}
	processFilters, err := c.kpi.ProcessFilters(name)
	if err != nil {
		http.Error(w, "query kpi process filter: "+err.Error(), http.StatusInternalServerError)
		return
	}
	options, err := c.kpi.MetricNames(name)
	if err != nil {
		http.Error(w, "query kpi metric options: "+err.Error(), http.StatusInternalServerError)
		return
	}
	if len(options) == 0 || c.businessHasHealthyDaemon(name) {
		c.refreshKPIMetadata(name)
		options, err = c.kpi.MetricNames(name)
		if err != nil {
			http.Error(w, "query kpi metric options: "+err.Error(), http.StatusInternalServerError)
			return
		}
	}
	metrics, err := c.kpi.MetricFilter(name)
	if err != nil {
		http.Error(w, "query kpi metric filter: "+err.Error(), http.StatusInternalServerError)
		return
	}
	processes, err := c.kpi.Processes(name)
	if err != nil {
		http.Error(w, "query kpi processes: "+err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, map[string]any{
		"business": name, "filters": filters,
		"process_filters": processFilters,
		"processes":       filterVLLMProcesses(processes),
		"metrics":         metrics, "metric_options": options,
	})
}

// handleBusinessKPIFilterSet replaces one node's card allowlist and/or the
// business-wide selected KPI metrics.
func (c *Center) handleBusinessKPIFilterSet(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if !c.businessExists(name) {
		http.Error(w, "business not found", http.StatusNotFound)
		return
	}
	if c.kpi == nil {
		http.Error(w, "kpi store disabled", http.StatusServiceUnavailable)
		return
	}
	var req struct {
		Node             string    `json:"node"`
		Devices          []int     `json:"devices"`
		FilterAll        bool      `json:"filter_all"`
		PIDs             *[]int    `json:"pids"`
		ProcessFilterAll bool      `json:"process_filter_all"`
		Metrics          *[]string `json:"metrics"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		http.Error(w, `invalid body: {"node","devices":[0,1,...],"pids":[123],"metrics":["power",...]}`, http.StatusBadRequest)
		return
	}
	req.Node = strings.TrimSpace(req.Node)
	isProcessFilter := req.PIDs != nil || req.ProcessFilterAll
	if req.Node == "" && req.Metrics == nil && !isProcessFilter {
		http.Error(w, "node or metrics is required", http.StatusBadRequest)
		return
	}
	if req.Metrics != nil {
		options, err := c.kpi.MetricNames(name)
		if err != nil {
			http.Error(w, "query kpi metric options: "+err.Error(), http.StatusInternalServerError)
			return
		}
		if err := validateKPIMetricSelection(*req.Metrics, options); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := c.kpi.SetMetricFilter(name, *req.Metrics); err != nil {
			http.Error(w, "store kpi metric filter: "+err.Error(), http.StatusInternalServerError)
			return
		}
		if c.kpiDet != nil {
			c.kpiDet.resetState(name)
		}
	}
	if req.Node != "" && !isProcessFilter {
		for _, device := range req.Devices {
			if device < 0 {
				http.Error(w, "devices must be non-negative", http.StatusBadRequest)
				return
			}
		}
		if err := c.kpi.SetFilter(name, req.Node, req.Devices, req.FilterAll); err != nil {
			http.Error(w, "store kpi filter: "+err.Error(), http.StatusInternalServerError)
			return
		}
	}
	if isProcessFilter {
		if req.Node == "" {
			http.Error(w, "node is required for process filter", http.StatusBadRequest)
			return
		}
		pids := []int{}
		if req.PIDs != nil {
			pids = append(pids, (*req.PIDs)...)
		}
		for _, pid := range pids {
			if pid < 0 {
				http.Error(w, "pids must be non-negative", http.StatusBadRequest)
				return
			}
		}
		if err := c.kpi.SetProcessFilter(name, req.Node, pids, req.ProcessFilterAll); err != nil {
			http.Error(w, "store kpi process filter: "+err.Error(), http.StatusInternalServerError)
			return
		}
	}
	filters, err := c.kpi.Filters(name)
	if err != nil {
		http.Error(w, "query kpi filter: "+err.Error(), http.StatusInternalServerError)
		return
	}
	processFilters, err := c.kpi.ProcessFilters(name)
	if err != nil {
		http.Error(w, "query kpi process filter: "+err.Error(), http.StatusInternalServerError)
		return
	}
	metrics, err := c.kpi.MetricFilter(name)
	if err != nil {
		http.Error(w, "query kpi metric filter: "+err.Error(), http.StatusInternalServerError)
		return
	}
	options, err := c.kpi.MetricNames(name)
	if err != nil {
		http.Error(w, "query kpi metric options: "+err.Error(), http.StatusInternalServerError)
		return
	}
	processes, err := c.kpi.Processes(name)
	if err != nil {
		http.Error(w, "query kpi processes: "+err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, map[string]any{
		"business": name, "filters": filters,
		"process_filters": processFilters,
		"processes":       filterVLLMProcesses(processes),
		"metrics":         metrics, "metric_options": options,
	})
}

// kpiNodeLabel annotates a daemon-reported hostname with its daemon identity so
// two daemons that report the same hostname remain distinct nodes, e.g.
// "master(51.62.10.87:15424)". An empty hostname falls back to the daemon.
func kpiNodeLabel(node, daemon string) string {
	node = strings.TrimSpace(node)
	daemon = strings.TrimSpace(daemon)
	if node == "" {
		return daemon
	}
	if daemon == "" {
		return node
	}
	suffix := "(" + daemon + ")"
	if strings.HasSuffix(node, suffix) {
		return node
	}
	return node + suffix
}

func (c *Center) kpiDaemonAuthorized(business, daemon, key string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	b := c.biz[business]
	if b == nil {
		return false
	}
	for _, d := range b.Daemons {
		if d.Addr() == daemon {
			return d.Key != "" && d.Key == key
		}
	}
	return false
}

func (c *Center) businessExists(name string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := c.biz[name]
	return ok
}

// handleBusinessConsoleKPI serves the business console's KPI detection tab. It is a
// console-only view of recent detection runs and anomalies, not a general KPI query API.
func (c *Center) handleBusinessConsoleKPI(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if !c.businessExists(name) {
		http.Error(w, "business not found", http.StatusNotFound)
		return
	}
	if c.kpi == nil {
		http.Error(w, "kpi store disabled", http.StatusServiceUnavailable)
		return
	}
	limit := 200
	if raw := strings.TrimSpace(r.URL.Query().Get("limit")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 && n <= 1000 {
			limit = n
		}
	}
	runsTo := time.Now().Unix()
	runsFrom := runsTo - 24*3600
	if raw := strings.TrimSpace(r.URL.Query().Get("from")); raw != "" {
		v, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || v <= 0 {
			http.Error(w, "invalid from", http.StatusBadRequest)
			return
		}
		runsFrom = v
	}
	if raw := strings.TrimSpace(r.URL.Query().Get("to")); raw != "" {
		v, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || v <= 0 {
			http.Error(w, "invalid to", http.StatusBadRequest)
			return
		}
		runsTo = v
	}
	if runsTo <= runsFrom {
		http.Error(w, "to must be greater than from", http.StatusBadRequest)
		return
	}
	debug := r.URL.Query().Get("debug") == "1" || r.URL.Query().Get("debug") == "true"
	var runs []kpiDetectRun
	var err error
	if debug {
		runs, err = c.kpi.DetectRunsRange(name, runsFrom, runsTo, 5000)
	} else {
		runs, err = c.kpi.ReportedDetectRunsRange(name, runsFrom, runsTo, 5000)
	}
	if err != nil {
		http.Error(w, "query kpi runs: "+err.Error(), http.StatusInternalServerError)
		return
	}
	var ts int64
	if raw := strings.TrimSpace(r.URL.Query().Get("ts")); raw != "" {
		v, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || v <= 0 {
			http.Error(w, "invalid ts", http.StatusBadRequest)
			return
		}
		ts = v
	}
	var debugRows []kpiDebugRow
	if debug && ts == 0 && len(runs) > 0 {
		ts = runs[0].Ts
	}
	if debug && ts > 0 {
		details, err := c.kpi.DebugDetails(name, ts)
		if err != nil {
			http.Error(w, "query kpi debug details: "+err.Error(), http.StatusInternalServerError)
			return
		}
		sortKPIDebugRows(details)
		debugRows = details
	}
	var anomalies []kpiAnomaly
	if ts > 0 {
		anomalies, err = c.kpi.AnomaliesAt(name, ts)
	} else {
		anomalies, err = c.kpi.RecentAnomalies(name, limit)
	}
	if err != nil {
		http.Error(w, "query kpi anomalies: "+err.Error(), http.StatusInternalServerError)
		return
	}
	bandLow, bandHigh := DefaultKPIBandLow, DefaultKPIBandHigh
	kmeansK := 0
	c.mu.Lock()
	if b := c.biz[name]; b != nil {
		bandLow, bandHigh = b.NormalizedKPIBand()
		kmeansK = b.NormalizedKPIKMeansK()
	}
	c.mu.Unlock()
	writeJSON(w, map[string]any{
		"business": name, "runs": runs, "anomalies": anomalies, "debug": debugRows,
		"band_low": bandLow, "band_high": bandHigh, "kpi_kmeans_k": kmeansK,
	})
}

// handleBusinessKPIInterval updates one business's single KPI detection period.
// The deprecated report_interval_sec fields are accepted but ignored.
func (c *Center) handleBusinessKPIInterval(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	var req struct {
		IntervalSec          int64 `json:"interval_sec"`
		DetectIntervalSec    int64 `json:"detect_interval_sec"`
		KPIDetectIntervalSec int64 `json:"kpi_interval_sec"`
		KPIDetectAliasSec    int64 `json:"kpi_detect_interval_sec"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		http.Error(w, `invalid body: {"interval_sec":10}`, http.StatusBadRequest)
		return
	}
	reqDetect := firstPositiveInt64(req.IntervalSec, req.DetectIntervalSec, req.KPIDetectIntervalSec, req.KPIDetectAliasSec)
	c.mu.Lock()
	b := c.biz[name]
	if b == nil {
		c.mu.Unlock()
		http.Error(w, "business not found", http.StatusNotFound)
		return
	}
	detectSec := reqDetect
	if detectSec <= 0 {
		detectSec = b.KPIDetectIntervalSec
		if detectSec <= 0 {
			detectSec = int64(c.cfg.KPIDetectInterval.Seconds())
			if detectSec < 5 {
				detectSec = int64(defaultKPIDetectInterval.Seconds())
			}
		}
	}
	if err := validateKPIIntervalSec(detectSec); err != nil {
		c.mu.Unlock()
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	b.KPIDetectIntervalSec = detectSec
	b.KPIReportIntervalSec = detectSec // deprecated mirror
	b.NextKPIDetect = nextKPIBoundary(time.Now(), time.Duration(detectSec)*time.Second)
	c.save()
	c.mu.Unlock()
	if c.kpiDet != nil {
		c.kpiDet.resetState(name)
	}
	writeJSON(w, map[string]any{
		"business":                name,
		"kpi_interval_sec":        detectSec,
		"kpi_report_interval_sec": detectSec,
	})
}

func firstPositiveInt64(values ...int64) int64 {
	for _, value := range values {
		if value > 0 {
			return value
		}
	}
	return 0
}

// handleBusinessKPIBand updates the business's KPI space major-band bounds.
func (c *Center) handleBusinessKPIBand(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	var req struct {
		Low                    float64 `json:"low"`
		High                   float64 `json:"high"`
		K                      *int    `json:"k"`
		PersistCount           *int    `json:"persist_count"`
		KPIAnomalyPersistCount *int    `json:"kpi_anomaly_persist_count"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		http.Error(w, `invalid body: {"low":0.7,"high":1.3,"k":0,"persist_count":5}`, http.StatusBadRequest)
		return
	}
	if !(req.Low > 0 && req.Low < 1 && req.High > 1 && req.High <= 10 && req.Low < req.High) {
		http.Error(w, "band must satisfy 0 < low < 1 < high <= 10", http.StatusBadRequest)
		return
	}
	if req.K != nil && *req.K != 0 && *req.K != 2 {
		http.Error(w, "k must be 0 (elbow auto) or 2", http.StatusBadRequest)
		return
	}
	persistReq := req.PersistCount
	if persistReq == nil {
		persistReq = req.KPIAnomalyPersistCount
	}
	if persistReq != nil {
		if err := validateKPIAnomalyPersistCount(*persistReq); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
	}
	c.mu.Lock()
	b := c.biz[name]
	if b == nil {
		c.mu.Unlock()
		http.Error(w, "business not found", http.StatusNotFound)
		return
	}
	b.KPIBandLow, b.KPIBandHigh = req.Low, req.High
	if req.K != nil {
		b.KPIKMeansK = *req.K
	}
	persistChanged := false
	if persistReq != nil && b.KPIAnomalyPersistCount != *persistReq {
		b.KPIAnomalyPersistCount = *persistReq
		persistChanged = true
	}
	k := b.NormalizedKPIKMeansK()
	persistCount := b.NormalizedKPIAnomalyPersistCount()
	c.save()
	c.mu.Unlock()
	if persistChanged && c.kpiDet != nil {
		c.kpiDet.resetState(name)
	}
	writeJSON(w, map[string]any{
		"business": name, "kpi_band_low": req.Low, "kpi_band_high": req.High,
		"kpi_kmeans_k": k, "kpi_anomaly_persist_count": persistCount,
	})
}

// handleBusinessKPINSigma updates one business's per-metric KPI n-sigma thresholds.
func (c *Center) handleBusinessKPINSigma(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	var req KPINSigma
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		http.Error(w, `invalid body: {"power_time","power_space","util_time","util_space","freq_time","freq_space"}`, http.StatusBadRequest)
		return
	}
	req = req.Normalized()
	for _, v := range []float64{req.PowerTime, req.PowerSpace, req.UtilTime, req.UtilSpace, req.FreqTime, req.FreqSpace} {
		if v <= 0 || v > 20 {
			http.Error(w, "n-sigma must be in (0, 20]", http.StatusBadRequest)
			return
		}
	}
	c.mu.Lock()
	b := c.biz[name]
	if b == nil {
		c.mu.Unlock()
		http.Error(w, "business not found", http.StatusNotFound)
		return
	}
	b.KPINSigma = req
	c.save()
	c.mu.Unlock()
	writeJSON(w, map[string]any{"business": name, "kpi_nsigma": req})
}

type kpiSeriesPoint struct {
	Ts     int64              `json:"ts"`
	Values map[string]float64 `json:"values,omitempty"`
	Power  *float64           `json:"power,omitempty"`
	Util   *float64           `json:"aicore_util,omitempty"`
	Freq   *float64           `json:"aicore_freq,omitempty"`
}

type kpiSeries struct {
	Node   string           `json:"node"`
	Device int              `json:"device"`
	Points []kpiSeriesPoint `json:"points"`
}

// handleBusinessKPISeries returns 1-minute downsampled KPI history for the
// console chart. It is console-only and applies the business device allowlist.
func (c *Center) handleBusinessKPISeries(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if !c.businessExists(name) {
		http.Error(w, "business not found", http.StatusNotFound)
		return
	}
	if c.kpi == nil {
		http.Error(w, "kpi store disabled", http.StatusServiceUnavailable)
		return
	}
	now := time.Now().Unix()
	end, err := parseInt64Query(r, "ts", now)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	hours, err := parseInt64Query(r, "hours", 24)
	if err != nil || hours <= 0 || hours > 168 {
		http.Error(w, "hours must be in [1, 168]", http.StatusBadRequest)
		return
	}
	step, err := parseInt64Query(r, "step", 5)
	if err != nil || step <= 0 || step > 300 {
		http.Error(w, "step must be in [1, 300]", http.StatusBadRequest)
		return
	}
	from := end - hours*3600
	selected, err := c.kpi.MetricFilter(name)
	if err != nil {
		http.Error(w, "query kpi metric filter: "+err.Error(), http.StatusInternalServerError)
		return
	}
	uploaded, err := c.kpi.MetricNames(name)
	if err != nil {
		http.Error(w, "query kpi metric options: "+err.Error(), http.StatusInternalServerError)
		return
	}
	uploadedSet := make(map[string]bool, len(uploaded))
	for _, metric := range uploaded {
		uploadedSet[metric] = true
	}
	metrics := make([]string, 0, len(selected))
	for _, metric := range selected {
		if uploadedSet[metric] {
			metrics = append(metrics, metric)
		}
	}
	rows, err := c.kpi.SeriesMetrics(name, from, end, step, metrics)
	if err != nil {
		http.Error(w, "query kpi series: "+err.Error(), http.StatusInternalServerError)
		return
	}
	filters, err := c.kpi.Filters(name)
	if err != nil {
		http.Error(w, "query kpi filter: "+err.Error(), http.StatusInternalServerError)
		return
	}
	byNode := make(map[string]kpiFilter, len(filters))
	for _, f := range filters {
		byNode[f.Node] = f
	}
	seriesMap := make(map[string]*kpiSeries)
	for _, row := range rows {
		filter := byNode[row.Node]
		if filter.FilterAll {
			continue
		}
		if len(filter.Devices) > 0 {
			allowed := false
			for _, device := range filter.Devices {
				if device == row.Device {
					allowed = true
					break
				}
			}
			if !allowed {
				continue
			}
		}
		key := row.Node + "|" + strconv.Itoa(row.Device)
		s := seriesMap[key]
		if s == nil {
			s = &kpiSeries{Node: row.Node, Device: row.Device}
			seriesMap[key] = s
		}
		pt := kpiSeriesPoint{Ts: row.Ts, Values: row.Metrics}
		if v, ok := row.Metrics["power"]; ok {
			v := v
			pt.Power = &v
		}
		if v, ok := row.Metrics["aicore_util"]; ok {
			v := v
			pt.Util = &v
		}
		if v, ok := row.Metrics["aicore_freq"]; ok {
			v := v
			pt.Freq = &v
		}
		s.Points = append(s.Points, pt)
	}
	out := make([]*kpiSeries, 0, len(seriesMap))
	for _, s := range seriesMap {
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Node != out[j].Node {
			return out[i].Node < out[j].Node
		}
		return out[i].Device < out[j].Device
	})
	writeJSON(w, map[string]any{"business": name, "from": from, "to": end, "metrics": metrics, "series": out})
}

func parseInt64Query(r *http.Request, key string, def int64) (int64, error) {
	raw := strings.TrimSpace(r.URL.Query().Get(key))
	if raw == "" {
		return def, nil
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid %s %q", key, raw)
	}
	return n, nil
}

// handleBusinessKPIReference updates the probability that an anomalous KPI point is
// still admitted into the reference window.
func (c *Center) handleBusinessKPIReference(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	var req struct {
		AdmitRatio float64 `json:"admit_ratio"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		http.Error(w, `invalid body: {"admit_ratio":0.1}`, http.StatusBadRequest)
		return
	}
	if req.AdmitRatio <= 0 || req.AdmitRatio > 1 {
		http.Error(w, "admit_ratio must be in (0, 1]", http.StatusBadRequest)
		return
	}
	c.mu.Lock()
	b := c.biz[name]
	if b == nil {
		c.mu.Unlock()
		http.Error(w, "business not found", http.StatusNotFound)
		return
	}
	b.KPIReferenceAdmitRatio = req.AdmitRatio
	c.save()
	c.mu.Unlock()
	writeJSON(w, map[string]any{"business": name, "kpi_reference_admit_ratio": req.AdmitRatio})
}
