package center

import (
	"math"
	"strconv"
	"testing"
	"time"
)

func TestKPIMedianMAD(t *testing.T) {
	median, mad := medianMAD([]float64{1, 2, 3, 4, 5})
	if median != 3 || mad != 1 {
		t.Fatalf("medianMAD = (%v, %v), want (3, 1)", median, mad)
	}
	if z := modifiedZ(10, 3, 1, 0.0001); math.Abs(z-4.7215) > 1e-3 {
		t.Errorf("modifiedZ = %v", z)
	}
}

func TestKPIAggregateCurrent(t *testing.T) {
	samples := []kpiStoredSample{
		{Device: 0, Ts: 100, Metrics: map[string]float64{"power": 10, "aicore_freq": 1800}},
		{Device: 0, Ts: 101, Metrics: map[string]float64{"power": 20, "aicore_freq": 1800}},
		{Device: 1, Ts: 100, Metrics: map[string]float64{"power": 30}},
	}
	current := aggregateCurrent(samples, []int{0, 1})
	if len(current) != 2 {
		t.Fatalf("current = %+v", current)
	}
	if current[0]["power"] != 15 || current[0]["aicore_freq"] != 1800 {
		t.Errorf("device 0 = %+v", current[0])
	}
	if current[1]["power"] != 30 {
		t.Errorf("device 1 = %+v", current[1])
	}
}

func TestKPIAggregateCurrentCounterDelta(t *testing.T) {
	samples := []kpiStoredSample{
		{Device: 0, Ts: 100, Metrics: map[string]float64{"roce_tx_err_pkt": 100, "temp": 40}},
		{Device: 0, Ts: 101, Metrics: map[string]float64{"roce_tx_err_pkt": 130, "temp": 50}},
		{Device: 0, Ts: 102, Metrics: map[string]float64{"roce_tx_err_pkt": 150, "temp": 60}},
	}
	current := aggregateCurrent(samples, []int{0})
	if got := current[0]["roce_tx_err_pkt"]; got != 50 {
		t.Fatalf("counter delta = %v, want 50 (last-first over window)", got)
	}
	if got := current[0]["temp"]; got != 50 {
		t.Fatalf("continuous temp = %v, want 50 (midmean)", got)
	}
	if got := kpiCounterDelta([]float64{100, 130, 150}); got != 50 {
		t.Fatalf("kpiCounterDelta = %v, want 50", got)
	}
}

func TestKPIDetectorMetricFilterSelectsMetricsAndCounterDelta(t *testing.T) {
	c := New(Config{DataDir: t.TempDir(), Port: 1})
	defer func() { _ = c.kpi.Close() }()
	c.biz["biz"] = &Business{Name: "biz"}
	if err := c.kpi.SetMetricFilter("biz", []string{"temp", "roce_tx_err_pkt"}); err != nil {
		t.Fatal(err)
	}
	base := int64(1_700_000_040)
	c.kpiDet.now = func() time.Time { return time.Unix(base, 0) }
	setKPITestLoadState(c, "biz", base, "active")
	for idx, ts := range []int64{base - 8, base - 2} {
		counter0 := 100.0
		if idx == 1 {
			counter0 = 101.0 // increment by 1 -> counter anomaly directly
		}
		if _, err := c.kpi.Insert("biz", "d1", "node-a", []kpiSample{{
			Ts: ts,
			Vals: map[string]map[string]float64{
				"0": {"temp": 40, "power": 1000, "aicore_util": 50, "roce_tx_err_pkt": counter0},
				"1": {"temp": 40, "power": 100, "aicore_util": 50, "roce_tx_err_pkt": 100},
				"2": {"temp": 40, "power": 100, "aicore_util": 50, "roce_tx_err_pkt": 100},
			},
		}}); err != nil {
			t.Fatal(err)
		}
	}
	res, err := c.kpiDet.runForBusiness("biz", 10*time.Second, DefaultKPIBandLow, DefaultKPIBandHigh, 0, DefaultKPINSigma(), 0)
	if err != nil {
		t.Fatal(err)
	}
	if !res.Detected {
		t.Fatal("detection did not run")
	}
	rows, err := c.kpi.DebugDetails("biz", base)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 6 { // 3 devices × 2 selected metrics
		t.Fatalf("debug rows = %d, want 6 (selected metrics only)", len(rows))
	}
	for _, row := range rows {
		if row.Metric != "temp" && row.Metric != "roce_tx_err_pkt" {
			t.Fatalf("unselected metric leaked into debug rows: %+v", row)
		}
		if row.Metric == "roce_tx_err_pkt" {
			switch row.Device {
			case 0:
				if row.Value != 1 {
					t.Fatalf("counter delta value = %v, want 1", row.Value)
				}
				if row.Status != "anomaly" {
					t.Fatalf("counter delta status = %q, want anomaly for any positive increment", row.Status)
				}
			default:
				if row.Value != 0 || row.Status != "ok" {
					t.Fatalf("zero-increment counter row = %+v, want ok delta 0", row)
				}
			}
		}
	}
	var rawAnomalies int
	if err := c.kpi.db.QueryRow(`SELECT anomalies FROM kpi_detect_run WHERE business='biz' AND ts = ?`, base).Scan(&rawAnomalies); err != nil {
		t.Fatal(err)
	}
	if rawAnomalies != 1 {
		t.Fatalf("history raw anomalies = %d, want 1 (counter delta anomaly)", rawAnomalies)
	}
}

func TestKPIDetectorDynamicUploadedMetric(t *testing.T) {
	c := New(Config{DataDir: t.TempDir(), Port: 1})
	defer func() { _ = c.kpi.Close() }()
	c.biz["biz"] = &Business{Name: "biz"}
	if err := c.kpi.SetMetricFilter("biz", []string{"custom_metric"}); err != nil {
		t.Fatal(err)
	}
	base := int64(1_700_000_040)
	c.kpiDet.now = func() time.Time { return time.Unix(base, 0) }
	setKPITestLoadState(c, "biz", base, "active")
	if _, err := c.kpi.Insert("biz", "d1", "node-a", []kpiSample{{
		Ts: base - 2,
		Vals: map[string]map[string]float64{
			"0": {"custom_metric": 1000, "aicore_util": 50},
			"1": {"custom_metric": 100, "aicore_util": 50},
			"2": {"custom_metric": 100, "aicore_util": 50},
		},
	}}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.kpiDet.runForBusiness("biz", 10*time.Second, DefaultKPIBandLow, DefaultKPIBandHigh, 0, DefaultKPINSigma(), 0); err != nil {
		t.Fatal(err)
	}
	rows, err := c.kpi.DebugDetails("biz", base)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 3 {
		t.Fatalf("debug rows = %d, want 3 devices for uploaded custom_metric", len(rows))
	}
	for _, row := range rows {
		if row.Metric != "custom_metric" {
			t.Fatalf("unexpected metric row: %+v", row)
		}
		if row.Device == 0 && row.Status != "anomaly" {
			t.Fatalf("custom metric anomaly row = %+v, want anomaly", row)
		}
	}
}

func TestKPIDetectorEmptyMetricFilterDetectsNothing(t *testing.T) {
	c := New(Config{DataDir: t.TempDir(), Port: 1})
	defer func() { _ = c.kpi.Close() }()
	c.biz["biz"] = &Business{Name: "biz"}
	if err := c.kpi.SetMetricFilter("biz", []string{}); err != nil {
		t.Fatal(err)
	}
	base := int64(1_700_000_040)
	c.kpiDet.now = func() time.Time { return time.Unix(base, 0) }
	setKPITestLoadState(c, "biz", base, "active")
	insertKPICycleSample(t, c, base, 0, true)
	if _, err := c.kpiDet.runForBusiness("biz", 10*time.Second, DefaultKPIBandLow, DefaultKPIBandHigh, 0, DefaultKPINSigma(), 0); err != nil {
		t.Fatal(err)
	}
	rows, err := c.kpi.DebugDetails("biz", base)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 0 {
		t.Fatalf("debug rows = %d, want 0 when no metrics selected", len(rows))
	}
	var rawAnomalies int
	if err := c.kpi.db.QueryRow(`SELECT anomalies FROM kpi_detect_run WHERE business='biz' AND ts = ?`, base).Scan(&rawAnomalies); err != nil {
		t.Fatal(err)
	}
	if rawAnomalies != 0 {
		t.Fatalf("history raw anomalies = %d, want 0 when no metrics selected", rawAnomalies)
	}
}

func setKPITestLoadState(c *Center, business string, now int64, state string) {
	c.metrics.mu.Lock()
	defer c.metrics.mu.Unlock()
	switch state {
	case "active":
		c.metrics.lastAt[business] = now
		c.metrics.series[business] = map[string]*engineMetrics{
			"e1": {points: []metricPoint{
				{Ts: now - 10, Running: 2, Reqs: 1},
				{Ts: now - 1, Running: 2, Reqs: 1},
			}},
		}
	case "not_active":
		c.metrics.lastAt[business] = now
		c.metrics.series[business] = map[string]*engineMetrics{
			"e1": {points: []metricPoint{
				{Ts: now - 10, Running: 0},
				{Ts: now - 1, Running: 0},
			}},
		}
	case "running_drops_in_window":
		// Latest value is >= 1, but an earlier sample inside the window is 0.
		c.metrics.lastAt[business] = now
		c.metrics.series[business] = map[string]*engineMetrics{
			"e1": {points: []metricPoint{
				{Ts: now - 2, Running: 0},
				{Ts: now - 1, Running: 2, Reqs: 1},
			}},
		}
	default:
		delete(c.metrics.lastAt, business)
		delete(c.metrics.series, business)
	}
}

func insertKPICycleSample(t *testing.T, c *Center, clock, i int64, anomalous bool) {
	t.Helper()
	power0 := 100.0
	if anomalous {
		power0 = 1000
	}
	sampleTs := clock - 2 + i
	if _, err := c.kpi.Insert("biz", "d1", "node-a", []kpiSample{{
		Ts: sampleTs,
		Vals: map[string]map[string]float64{
			"0": {"power": power0, "aicore_util": 50, "aicore_freq": 1800},
			"1": {"power": 100, "aicore_util": 50, "aicore_freq": 1800},
			"2": {"power": 100, "aicore_util": 50, "aicore_freq": 1800},
		},
	}}); err != nil {
		t.Fatal(err)
	}
}

func TestKPIDetectorSpaceAnomalyAfterFiveConsecutiveRuns(t *testing.T) {
	c := New(Config{DataDir: t.TempDir(), Port: 1})
	defer func() { _ = c.kpi.Close() }()
	c.biz["biz"] = &Business{Name: "biz"}
	base := int64(1_700_000_040)
	var res kpiCycleResult
	for i := int64(0); i < 5; i++ {
		clock := base + i*10
		c.kpiDet.now = func() time.Time { return time.Unix(clock, 0) }
		setKPITestLoadState(c, "biz", clock, "active")
		insertKPICycleSample(t, c, clock, i, true)
		var err error
		res, err = c.kpiDet.runForBusiness("biz", 10*time.Second, DefaultKPIBandLow, DefaultKPIBandHigh, 0, DefaultKPINSigma(), 0)
		if err != nil {
			t.Fatalf("cycle %d: %v", i, err)
		}
		if i < 4 {
			if res.TriggerProfiler {
				t.Fatalf("cycle %d triggered profiler before 5 consecutive anomalies", i)
			}
			var count int
			_ = c.kpi.db.QueryRow(`SELECT COUNT(*) FROM kpi_anomaly WHERE business='biz'`).Scan(&count)
			if count != 0 {
				t.Fatalf("cycle %d persistent anomalies = %d, want 0 before threshold", i, count)
			}
		}
		// History always records the raw single-cycle anomaly count.
		var rawRunAnomalies int
		if err := c.kpi.db.QueryRow(`SELECT anomalies FROM kpi_detect_run WHERE business='biz' AND ts = ?`, clock).Scan(&rawRunAnomalies); err != nil {
			t.Fatal(err)
		}
		if rawRunAnomalies != 1 {
			t.Fatalf("cycle %d run anomalies = %d, want raw single-cycle anomaly count 1", i, rawRunAnomalies)
		}
	}
	if !res.TriggerProfiler {
		t.Fatal("5th consecutive anomaly did not trigger profiler")
	}
	var count int
	if err := c.kpi.db.QueryRow(`SELECT COUNT(*) FROM kpi_anomaly WHERE business='biz' AND kind='space' AND device=0 AND metric='power'`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("space anomaly count = %d, want 1", count)
	}
	var center, ratio float64
	var anomalyTs int64
	if err := c.kpi.db.QueryRow(`SELECT center, ratio, ts FROM kpi_anomaly WHERE business='biz' AND kind='space' AND device=0 AND metric='power'`).Scan(&center, &ratio, &anomalyTs); err != nil {
		t.Fatal(err)
	}
	if center != 100 || ratio != 10 {
		t.Fatalf("space anomaly center/ratio = (%v, %v), want (100, 10)", center, ratio)
	}
	if anomalyTs != base+40 {
		t.Fatalf("anomaly ts = %d, want 5th cycle boundary %d", anomalyTs, base+40)
	}
	var runCount int
	if err := c.kpi.db.QueryRow(`SELECT COUNT(*) FROM kpi_detect_run WHERE business='biz'`).Scan(&runCount); err != nil {
		t.Fatal(err)
	}
	if runCount != 5 {
		t.Fatalf("detect runs = %d, want one record per detection cycle (5)", runCount)
	}
}

func TestKPIDetectorDebugDetailsIncludesNormalMissingAndLoadState(t *testing.T) {
	c := New(Config{DataDir: t.TempDir(), Port: 1})
	defer func() { _ = c.kpi.Close() }()
	c.biz["biz"] = &Business{Name: "biz"}
	now := int64(1000)
	c.kpiDet.now = func() time.Time { return time.Unix(now, 0) }
	setKPITestLoadState(c, "biz", now, "active")
	samples := []kpiSample{{
		Ts: now - 5,
		Vals: map[string]map[string]float64{
			"0": {"power": 100, "aicore_freq": 1800},
			"1": {"power": 100, "aicore_util": 50, "aicore_freq": 1800},
			"2": {"power": 100, "aicore_util": 50, "aicore_freq": 1800},
			"3": {"power": 1000, "aicore_freq": 1800},
		},
	}}
	if _, err := c.kpi.Insert("biz", "d1", "node-a", samples); err != nil {
		t.Fatal(err)
	}
	if _, err := c.kpiDet.runForBusiness("biz", defaultKPIDetectInterval, DefaultKPIBandLow, DefaultKPIBandHigh, 0, DefaultKPINSigma(), DefaultKPIReferenceAdmitRatio); err != nil {
		t.Fatalf("runForBusiness: %v", err)
	}
	var ts int64
	if err := c.kpi.db.QueryRow(`SELECT ts FROM kpi_detect_run WHERE business='biz' ORDER BY ts DESC LIMIT 1`).Scan(&ts); err != nil {
		t.Fatal(err)
	}
	if ts != now {
		t.Fatalf("detect run ts = %d, want aligned cycle boundary %d", ts, now)
	}
	rows, err := c.kpi.DebugDetails("biz", ts)
	if err != nil {
		t.Fatalf("DebugDetails: %v", err)
	}
	if len(rows) != 12 {
		t.Fatalf("debug rows = %d, want 12 (4 devices x 3 metrics per cycle)", len(rows))
	}
	byKey := map[string]kpiDebugRow{}
	for _, row := range rows {
		byKey[row.Node+"|"+strconv.Itoa(row.Device)+"|"+row.Metric] = row
		if row.Ts != now {
			t.Fatalf("debug row ts = %d, want %d", row.Ts, now)
		}
		if row.LoadState != "active" {
			t.Fatalf("debug row load_state = %q, want active", row.LoadState)
		}
	}
	if got := byKey["node-a|0|power"]; got.Status != "ok" || got.Center != 100 || got.Ratio != 1 {
		t.Fatalf("normal power row = %+v, want ok center=100 ratio=1", got)
	}
	if got := byKey["node-a|3|power"]; got.Status != "anomaly" || got.Center != 100 || got.Ratio != 10 {
		t.Fatalf("anomaly power row = %+v, want anomaly center=100 ratio=10", got)
	}
	if got := byKey["node-a|0|aicore_util"]; got.Status != "missing" {
		t.Fatalf("missing util row = %+v, want missing", got)
	}
}

// Only the space dimension is active: a device that would have been a time
// anomaly (far from its own history) is judged against its peers instead, and no
// kind='time' rows are written.
func TestKPIDetectorSpaceOnly(t *testing.T) {
	c := New(Config{DataDir: t.TempDir(), Port: 1})
	defer func() { _ = c.kpi.Close() }()
	c.biz["biz"] = &Business{Name: "biz"}
	base := int64(10000)
	c.kpiDet.now = func() time.Time { return time.Unix(base, 0) }
	setKPITestLoadState(c, "biz", base, "active")

	ref := make([]kpiSample, 0, kpiMinReferencePoints*10)
	for i := 0; i < kpiMinReferencePoints*10; i++ {
		ref = append(ref, kpiSample{
			Ts: base - 2000 + int64(i),
			Vals: map[string]map[string]float64{
				"0": {"power": 100, "aicore_freq": 1800},
			},
		})
	}
	if _, err := c.kpi.Insert("biz", "d1", "node-a", ref); err != nil {
		t.Fatal(err)
	}
	for i := int64(0); i < 5; i++ {
		clock := base + i*10
		c.kpiDet.now = func() time.Time { return time.Unix(clock, 0) }
		setKPITestLoadState(c, "biz", clock, "active")
		insertKPICycleSample(t, c, clock, i, true)
		if _, err := c.kpiDet.runForBusiness("biz", defaultKPIDetectInterval, DefaultKPIBandLow, DefaultKPIBandHigh, 0, DefaultKPINSigma(), DefaultKPIReferenceAdmitRatio); err != nil {
			t.Fatalf("cycle %d: %v", i, err)
		}
	}
	var timeCount int
	if err := c.kpi.db.QueryRow(`SELECT COUNT(*) FROM kpi_anomaly WHERE business='biz' AND kind='time'`).Scan(&timeCount); err != nil {
		t.Fatal(err)
	}
	if timeCount != 0 {
		t.Fatalf("time anomaly count = %d, want 0 (space dimension only)", timeCount)
	}
	var spaceCount int
	if err := c.kpi.db.QueryRow(`SELECT COUNT(*) FROM kpi_anomaly WHERE business='biz' AND kind='space' AND device=0 AND metric='power'`).Scan(&spaceCount); err != nil {
		t.Fatal(err)
	}
	if spaceCount != 1 {
		t.Fatalf("space anomaly count = %d, want 1 after 5 consecutive cycles", spaceCount)
	}
}

func TestKPIDetectorConsecutiveAnomalyReporting(t *testing.T) {
	c := New(Config{DataDir: t.TempDir(), Port: 1})
	defer func() { _ = c.kpi.Close() }()
	c.biz["biz"] = &Business{Name: "biz"}
	base := int64(1_700_000_040)
	for i := int64(0); i < 7; i++ {
		clock := base + i*10
		c.kpiDet.now = func() time.Time { return time.Unix(clock, 0) }
		setKPITestLoadState(c, "biz", clock, "active")
		insertKPICycleSample(t, c, clock, i, true)
		res, err := c.kpiDet.runForBusiness("biz", 10*time.Second, DefaultKPIBandLow, DefaultKPIBandHigh, 0, DefaultKPINSigma(), 0)
		if err != nil {
			t.Fatalf("cycle %d: %v", i, err)
		}
		if res.TriggerProfiler != (i == 4) {
			t.Fatalf("cycle %d TriggerProfiler = %v, want %v", i, res.TriggerProfiler, i == 4)
		}
	}
	var anomalies int
	if err := c.kpi.db.QueryRow(`SELECT COUNT(*) FROM kpi_anomaly WHERE business='biz' AND device=0 AND metric='power'`).Scan(&anomalies); err != nil {
		t.Fatal(err)
	}
	if anomalies != 3 { // cycles 5, 6, 7 each continue writing after threshold
		t.Fatalf("persistent anomaly rows = %d, want 3", anomalies)
	}
	var runAnomalies int
	if err := c.kpi.db.QueryRow(`SELECT anomalies FROM kpi_detect_run WHERE business='biz' AND ts = ?`, base+40).Scan(&runAnomalies); err != nil {
		t.Fatal(err)
	}
	if runAnomalies != 1 {
		t.Fatalf("5th cycle run anomalies = %d, want raw single-cycle count 1", runAnomalies)
	}
	if err := c.kpi.db.QueryRow(`SELECT anomalies FROM kpi_detect_run WHERE business='biz' AND ts = ?`, base+30).Scan(&runAnomalies); err != nil {
		t.Fatal(err)
	}
	if runAnomalies != 1 {
		t.Fatalf("4th cycle run anomalies = %d, want raw single-cycle count 1", runAnomalies)
	}
	rows, err := c.kpi.DebugDetails("biz", base+40)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 9 { // 3 devices × 3 metrics for this single cycle
		t.Fatalf("debug rows = %d, want 9", len(rows))
	}
	for _, row := range rows {
		if row.Ts != base+40 {
			t.Fatalf("debug row ts = %d, want %d", row.Ts, base+40)
		}
		if row.LoadState != "active" {
			t.Fatalf("debug row load_state = %q, want active", row.LoadState)
		}
	}
}

func TestKPIDetectorStreakResets(t *testing.T) {
	base := int64(1_700_000_040)
	runSequence := func(t *testing.T, specialAt int, specialState string, normalAt int, skipAt int) {
		t.Helper()
		c := New(Config{DataDir: t.TempDir(), Port: 1})
		defer func() { _ = c.kpi.Close() }()
		c.biz["biz"] = &Business{Name: "biz"}
		for i := int64(0); i < 9; i++ {
			clock := base + i*10
			c.kpiDet.now = func() time.Time { return time.Unix(clock, 0) }
			if i == int64(skipAt) {
				// No new KPI sample: node is skipped and the streak must reset.
				setKPITestLoadState(c, "biz", clock, "active")
				res, err := c.kpiDet.runForBusiness("biz", 10*time.Second, DefaultKPIBandLow, DefaultKPIBandHigh, 0, DefaultKPINSigma(), 0)
				if err != nil {
					t.Fatalf("cycle %d: %v", i, err)
				}
				if res.TriggerProfiler {
					t.Fatalf("skipped cycle %d triggered profiler", i)
				}
				continue
			}
			state := "active"
			if i == int64(specialAt) {
				state = specialState
			}
			setKPITestLoadState(c, "biz", clock, state)
			anomalous := i != int64(normalAt)
			insertKPICycleSample(t, c, clock, i, anomalous)
			res, err := c.kpiDet.runForBusiness("biz", 10*time.Second, DefaultKPIBandLow, DefaultKPIBandHigh, 0, DefaultKPINSigma(), 0)
			if err != nil {
				t.Fatalf("cycle %d: %v", i, err)
			}
			if res.TriggerProfiler {
				t.Fatalf("reset sequence cycle %d unexpectedly triggered profiler", i)
			}
			wantLoad := state
			if state == "running_drops_in_window" {
				wantLoad = "not_active"
			}
			rows, err := c.kpi.DebugDetails("biz", clock)
			if err != nil {
				t.Fatal(err)
			}
			if len(rows) != 9 {
				t.Fatalf("cycle %d debug rows = %d, want 9", i, len(rows))
			}
			for _, row := range rows {
				if row.LoadState != wantLoad {
					t.Fatalf("cycle %d debug load_state = %q, want %q", i, row.LoadState, wantLoad)
				}
			}
		}
		var anomalies int
		if err := c.kpi.db.QueryRow(`SELECT COUNT(*) FROM kpi_anomaly WHERE business='biz'`).Scan(&anomalies); err != nil {
			t.Fatal(err)
		}
		if anomalies != 0 {
			t.Fatalf("anomalies after a reset at cycle 4 plus only 4 more anomalies = %d, want 0", anomalies)
		}
	}
	t.Run("normal", func(t *testing.T) { runSequence(t, -1, "", 4, -1) })
	t.Run("skipped", func(t *testing.T) { runSequence(t, -1, "", -1, 4) })
	t.Run("not_active", func(t *testing.T) { runSequence(t, 4, "not_active", -1, -1) })
	t.Run("unknown", func(t *testing.T) { runSequence(t, 4, "unknown", -1, -1) })
	t.Run("running_drops_in_window", func(t *testing.T) { runSequence(t, 4, "running_drops_in_window", -1, -1) })
}

func TestKPIDetectorConfigurablePersistThreshold(t *testing.T) {
	c := New(Config{DataDir: t.TempDir(), Port: 1})
	defer func() { _ = c.kpi.Close() }()
	c.biz["biz"] = &Business{Name: "biz", KPIAnomalyPersistCount: 3}
	base := int64(1_700_000_040)
	for i := int64(0); i < 3; i++ {
		clock := base + i*10
		c.kpiDet.now = func() time.Time { return time.Unix(clock, 0) }
		setKPITestLoadState(c, "biz", clock, "active")
		insertKPICycleSample(t, c, clock, i, true)
		res, err := c.kpiDet.runForBusiness("biz", 10*time.Second, DefaultKPIBandLow, DefaultKPIBandHigh, 0, DefaultKPINSigma(), 0, c.biz["biz"].NormalizedKPIAnomalyPersistCount())
		if err != nil {
			t.Fatalf("cycle %d: %v", i, err)
		}
		var count int
		_ = c.kpi.db.QueryRow(`SELECT COUNT(*) FROM kpi_anomaly WHERE business='biz'`).Scan(&count)
		if i < 2 {
			if res.TriggerProfiler || count != 0 {
				t.Fatalf("cycle %d triggered=%v anomalies=%d, want no trigger/anomaly before threshold 3", i, res.TriggerProfiler, count)
			}
			continue
		}
		if !res.TriggerProfiler || count != 1 {
			t.Fatalf("3rd cycle triggered=%v anomalies=%d, want trigger and 1 anomaly", res.TriggerProfiler, count)
		}
	}
}

func TestKPIBusinessNormalizedPersistCount(t *testing.T) {
	if got := (&Business{}).NormalizedKPIAnomalyPersistCount(); got != 5 {
		t.Fatalf("default persist count = %d, want 5", got)
	}
	if got := (&Business{KPIAnomalyPersistCount: 3}).NormalizedKPIAnomalyPersistCount(); got != 3 {
		t.Fatalf("configured persist count = %d, want 3", got)
	}
	if got := (&Business{KPIAnomalyPersistCount: 0}).NormalizedKPIAnomalyPersistCount(); got != 5 {
		t.Fatalf("zero persist count = %d, want default 5", got)
	}
	if got := (&Business{KPIAnomalyPersistCount: 1001}).NormalizedKPIAnomalyPersistCount(); got != 5 {
		t.Fatalf("out-of-range persist count = %d, want default 5", got)
	}
}

func TestNextKPIBoundary(t *testing.T) {
	base := time.Unix(1_700_000_040, 0) // aligned to 10s and 30s
	if got := nextKPIBoundary(base, 30*time.Second); !got.Equal(base.Add(30 * time.Second)) {
		t.Fatalf("nextKPIBoundary at boundary = %s, want %s", got, base.Add(30*time.Second))
	}
	if got := nextKPIBoundary(base.Add(5*time.Second), 30*time.Second); !got.Equal(base.Add(30 * time.Second)) {
		t.Fatalf("nextKPIBoundary mid-bucket = %s, want %s", got, base.Add(30*time.Second))
	}
}

func TestKPIBusinessInterval(t *testing.T) {
	if got := kpiBusinessInterval(&Business{KPIDetectIntervalSec: 60}, defaultKPIDetectInterval); got != 60*time.Second {
		t.Fatalf("business KPI interval = %s, want 60s", got)
	}
	if got := kpiBusinessInterval(&Business{}, 20*time.Second); got != 20*time.Second {
		t.Fatalf("default KPI interval = %s, want 20s", got)
	}
}

func TestTriggerKPIProfiler(t *testing.T) {
	c := New(Config{DataDir: t.TempDir(), Port: 1})
	defer func() { _ = c.kpi.Close() }()
	b := &Business{Name: "biz", triggering: true}
	c.biz["biz"] = b
	c.triggerKPIProfiler("biz")
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		c.mu.Lock()
		pending := b.pendingRound
		c.mu.Unlock()
		if pending {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("KPI profiler trigger did not queue a round")
}
