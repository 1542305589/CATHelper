// Package center implements the center-node mode: a manager that controls
// multiple businesses (real training tasks). Each business maps to one or more
// daemons (each a slowNodeDetection --daemon); the center matches those daemons,
// triggers them on its own timer, receives their reported op_metric JSON, merges
// and re-runs detection across the whole business, and serves a web console.
package center

import (
	"fmt"
	"time"

	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/config"
	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/healthcheck"
	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/profiling/detector"
)

// Daemon is one daemon within a business. Key is persisted so a center restart
// can re-authenticate to an already-matched daemon (whose own key survives in
// memory); collectWait / health / reported op_metric remain runtime-only and
// are rebuilt on re-match.
type Daemon struct {
	IP   string `json:"ip"`
	Port int    `json:"port"`
	Key  string `json:"key,omitempty"` // per-daemon match secret, persisted across center restarts

	collectWait int64  // daemon's --collect-wait (seconds), from /daemon/match
	healthy     bool   // last healthz probe result
	failCount   int    // consecutive healthz failures
	matchState  string // "", "healthy", "unmatched", "other"

	lastOpMetric       detector.OpMetric // most recent reported op_metric (in-memory)
	lastReportAt       time.Time         // when the last report arrived
	lastRoundToken     string            // round token that came with lastOpMetric ("" = legacy daemon)
	tokenCapable       bool              // daemon echoes the round token (declared at match time)
	reportedIterations int               // daemon-reported self-run iterations (0 = unknown / old build)
	reportEtaMs        int64             // last successful report ETA (ms) from the daemon
	reportEtaAt        time.Time         // when reportEtaMs was last refreshed
	lastBusyEtaMs      int64             // busy_eta_ms from the last busy report
	lastReportStatus   string            // ok / failed / busy / paused ("" = legacy bare map)
	lastReportReason   string
	lastReportStage    string
	containerCaps      map[string]containerCapabilities // runtime readiness reported by host daemon
	healthResult       healthcheck.Result               // cached CATMonitor health check from host daemon
	healthFetchedAt    time.Time
}

// containerCapabilities mirrors the readiness fields returned by the host
// daemon for each managed container. The center uses it to decide whether a
// business target is ready to trigger profiler collection.
type containerCapabilities struct {
	Container       string `json:"container"`
	ContainerStatus string `json:"container_status,omitempty"`
	PythonVer       string `json:"python_version,omitempty"`
	DynoOK          bool   `json:"dyno_ok"`
	DynologOK       bool   `json:"dynolog_ok"`
	MsmonitorOK     bool   `json:"msmonitor_ok"`
	Ready           bool   `json:"ready"`
	Checked         bool   `json:"checked"`
	Error           string `json:"error,omitempty"`
	DynologPort     int    `json:"dynolog_port,omitempty"`
}

// Addr returns "ip:port".
func (d *Daemon) Addr() string { return fmt.Sprintf("%s:%d", d.IP, d.Port) }

// BaseURL returns "http://ip:port".
func (d *Daemon) BaseURL() string { return fmt.Sprintf("http://%s:%d", d.IP, d.Port) }

// BusinessTarget binds a business to one container on a host node daemon.
type BusinessTarget struct {
	NodeAddr      string   `json:"node_addr"`
	Container     string   `json:"container"`
	KPIDir        string   `json:"kpi_dir,omitempty"`
	ContainerMode string   `json:"container_mode,omitempty"` // existing | new
	Image         string   `json:"image,omitempty"`
	CreateArgs    []string `json:"create_args,omitempty"`
	StartCommand  string   `json:"start_command,omitempty"`
	LogPath       string   `json:"log_path,omitempty"`
}

// Business is one managed training task covering 1..N daemons (globally unique
// ranks across them). Paused / cycle counters / schedule deadlines are persisted
// so a center restart resumes the same cadence instead of re-anchoring to now.
type Business struct {
	Name                   string            `json:"name"`
	IntervalSec            int64             `json:"interval_sec"`
	Daemons                []*Daemon         `json:"daemons"`
	Targets                []BusinessTarget  `json:"targets,omitempty"`
	Paused                 bool              `json:"paused,omitempty"`
	CyclesTotal            int               `json:"cycles_total"`
	CyclesFailed           int               `json:"cycles_failed"`
	VLLMMetrics            string            `json:"vllm_metrics,omitempty"`              // vllm /metrics endpoint URL (one per business)
	Thresholds             config.Thresholds `json:"thresholds"`                          // merged-detection thresholds (zero = inherit center default)
	KPIDetectIntervalSec   int64             `json:"kpi_interval_sec,omitempty"`          // single KPI detection period; consecutive 5 anomalous+active cycles are reported
	KPIReportIntervalSec   int64             `json:"kpi_report_interval_sec,omitempty"`   // Deprecated compatibility field; ignored (kept equal to kpi_interval_sec on save)
	KPIBandLow             float64           `json:"kpi_band_low,omitempty"`              // normal-band lower bound (default 0.7)
	KPIBandHigh            float64           `json:"kpi_band_high,omitempty"`             // normal-band upper bound (default 1.3)
	KPIKMeansK             int               `json:"kpi_kmeans_k,omitempty"`              // 0 = elbow auto, 2 = explicit K=2 cluster-size rule
	KPIAnomalyPersistCount int               `json:"kpi_anomaly_persist_count,omitempty"` // consecutive active anomalies required before report/trigger (default 5)
	Iterations             int               `json:"iterations,omitempty"`                // center trigger iterations, sent with every /daemon/trigger
	LastReportTimeoutSec   int               `json:"last_report_timeout_sec,omitempty"`   // last auto report timeout (restart fallback)
	KPINSigma              KPINSigma         `json:"kpi_nsigma,omitempty"`                // per-metric KPI n-sigma thresholds
	KPIReferenceAdmitRatio float64           `json:"kpi_reference_admit_ratio,omitempty"` // anomaly points admitted into reference (0..1)

	NextTrigger              time.Time    `json:"next_trigger,omitempty"` // next scheduled profiler trigger (persisted)
	triggering               bool         // a profiler trigger round is currently in flight (in-memory, single-flight)
	pendingToken             string       // round token issued to daemons for the in-flight round (in-memory)
	pendingRound             bool         // one queued next round (timer/KPI/manual merged, in-memory)
	pendingReason            string       // merged reason for the queued round
	queueIfBusyNext          bool         // next trigger asks busy daemons to queue (202) instead of reporting busy
	lastBusyEtaMs            int64        // max busy_eta_ms from the last round (delays next trigger)
	NextKPIDetect            time.Time    `json:"next_kpi_detect,omitempty"` // next scheduled KPI detection (persisted)
	kpiDetecting             bool         // a KPI detection round is currently in flight (in-memory, single-flight)
	kpiProfilerCooldownUntil time.Time    // KPI-triggered profiler cooldown (in-memory)
	lastTriggerReason        string       // "timer" | "kpi" | "manual" (in-memory)
	progress                 *progressLog // live per-round stage log for the console (in-memory)
}

// Config holds the center's runtime configuration (--center CLI flags).
// KPINSigma holds the per-metric, per-dimension n-sigma thresholds for KPI
// detection. Zero values are replaced by DefaultKPINSigma().
type KPINSigma struct {
	PowerTime  float64 `json:"power_time"`
	PowerSpace float64 `json:"power_space"`
	UtilTime   float64 `json:"util_time"`
	UtilSpace  float64 `json:"util_space"`
	FreqTime   float64 `json:"freq_time"`
	FreqSpace  float64 `json:"freq_space"`
}

// Default KPI space major-band bounds.
const (
	DefaultKPIBandLow  = 0.7
	DefaultKPIBandHigh = 1.3
)

const (
	minKPIIntervalSec = int64(5)
	maxKPIIntervalSec = int64(86400)
)

const (
	defaultKPIAnomalyPersistCount = 5
	minKPIAnomalyPersistCount     = 1
	maxKPIAnomalyPersistCount     = 1000
)

// NormalizedKPIAnomalyPersistCount returns the business's configured
// consecutive-anomaly threshold, falling back to 5 for legacy/invalid values.
func (b *Business) NormalizedKPIAnomalyPersistCount() int {
	if b != nil && b.KPIAnomalyPersistCount >= minKPIAnomalyPersistCount && b.KPIAnomalyPersistCount <= maxKPIAnomalyPersistCount {
		return b.KPIAnomalyPersistCount
	}
	return defaultKPIAnomalyPersistCount
}

func validateKPIAnomalyPersistCount(count int) error {
	if count < minKPIAnomalyPersistCount || count > maxKPIAnomalyPersistCount {
		return fmt.Errorf("persist_count must be in [%d, %d]", minKPIAnomalyPersistCount, maxKPIAnomalyPersistCount)
	}
	return nil
}

// validateKPIIntervalSec enforces the single-level KPI detection period range.
func validateKPIIntervalSec(detectSec int64) error {
	if detectSec < minKPIIntervalSec || detectSec > maxKPIIntervalSec {
		return fmt.Errorf("kpi_interval_sec must be in [%d, %d]", minKPIIntervalSec, maxKPIIntervalSec)
	}
	return nil
}

// NormalizedKPIBand returns the business's current normal-band bounds, falling
// back to the defaults for legacy/invalid values.
func (b *Business) NormalizedKPIBand() (low, high float64) {
	low, high = b.KPIBandLow, b.KPIBandHigh
	if low <= 0 || low >= 1 {
		low = DefaultKPIBandLow
	}
	if high <= 1 || high <= low {
		high = DefaultKPIBandHigh
	}
	return low, high
}

// NormalizedKPIKMeansK returns 0 (elbow auto) or 2 (explicit K=2 rule).
func (b *Business) NormalizedKPIKMeansK() int {
	if b.KPIKMeansK == 2 {
		return 2
	}
	return 0
}

// DefaultKPIReferenceAdmitRatio is the default probability that an anomalous
// point is still admitted into the reference window.
const DefaultKPIReferenceAdmitRatio = 0.1

// defaultBusinessIterations is the dyno nputrace iteration count used for a new
// business (and for legacy businesses.json entries without the field).
const defaultBusinessIterations = 3

// minBusinessIterations bounds the runtime control API (a collection must run
// at least one iteration). There is no upper bound.
const minBusinessIterations = 1

// defaultReportTimeoutSec is the fallback collection window when no daemon has
// a fresh report ETA (360s covers .85/.88 stage A; .87 reports ~156s).
// P1 auto timeout = max(eta)+60, clamped to [120, 1800]; the persisted
// Business.LastReportTimeoutSec is used across a center restart until a probe
// refreshes the ETA.
const (
	defaultReportTimeoutSec = 360
	minReportTimeoutSec     = 120
	maxReportTimeoutSec     = 1800
	reportEtaBufferSec      = 60
	businessPostProcessSec  = 120
)

// roundMeta is the per-round collection summary written to cycle.json/history.
type roundMeta struct {
	ReportTimeoutSec int
	ReportedDaemons  int
	FailedDaemons    []string
	MissingDaemons   []string
	Partial          bool
	ReportLatencyMs  int64
	BusyEtaMs        int64
}

// NormalizedKPIReferenceAdmitRatio fills invalid values with the default.
func (b *Business) NormalizedKPIReferenceAdmitRatio() float64 {
	if b.KPIReferenceAdmitRatio <= 0 || b.KPIReferenceAdmitRatio > 1 {
		return DefaultKPIReferenceAdmitRatio
	}
	return b.KPIReferenceAdmitRatio
}

// DefaultKPINSigma returns the default per-metric KPI n-sigma thresholds.
func DefaultKPINSigma() KPINSigma {
	return KPINSigma{
		PowerTime: 4, PowerSpace: 4,
		UtilTime: 4, UtilSpace: 4,
		FreqTime: 3, FreqSpace: 3,
	}
}

// Normalized fills non-positive fields with defaults.
func (n KPINSigma) Normalized() KPINSigma {
	d := DefaultKPINSigma()
	if n.PowerTime <= 0 {
		n.PowerTime = d.PowerTime
	}
	if n.PowerSpace <= 0 {
		n.PowerSpace = d.PowerSpace
	}
	if n.UtilTime <= 0 {
		n.UtilTime = d.UtilTime
	}
	if n.UtilSpace <= 0 {
		n.UtilSpace = d.UtilSpace
	}
	if n.FreqTime <= 0 {
		n.FreqTime = d.FreqTime
	}
	if n.FreqSpace <= 0 {
		n.FreqSpace = d.FreqSpace
	}
	return n
}

// TimeN returns the time-dimension n for a metric.
func (n KPINSigma) TimeN(metric string) float64 {
	n = n.Normalized()
	switch metric {
	case "power":
		return n.PowerTime
	case "aicore_util":
		return n.UtilTime
	case "aicore_freq":
		return n.FreqTime
	}
	return 0
}

// SpaceN returns the space-dimension n for a metric.
func (n KPINSigma) SpaceN(metric string) float64 {
	n = n.Normalized()
	switch metric {
	case "power":
		return n.PowerSpace
	case "aicore_util":
		return n.UtilSpace
	case "aicore_freq":
		return n.FreqSpace
	}
	return 0
}

type Config struct {
	Port              int               // HTTP listen port
	DataDir           string            // persistence root (businesses.json + per-business results)
	Interval          time.Duration     // default profiler trigger period for new businesses
	KPIDetectInterval time.Duration     // default KPI detection period for new businesses
	Thresholds        config.Thresholds // default merged-detection thresholds for new businesses
}

// DefaultConfig returns sensible defaults.
func DefaultConfig() Config {
	return Config{
		Port:              8080,
		DataDir:           "center_data",
		Interval:          10 * time.Minute,
		KPIDetectInterval: 10 * time.Second,
		Thresholds:        config.DefaultThresholds(),
	}
}

// persistedState is what survives a restart (including match keys).
type persistedState struct {
	Businesses []*Business `json:"businesses"`
	Nodes      []*Daemon   `json:"nodes,omitempty"`
}
