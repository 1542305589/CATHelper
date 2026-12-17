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

func TestKPIDetectorSpaceAnomaly(t *testing.T) {
	c := New(Config{DataDir: t.TempDir(), Port: 1})
	defer func() { _ = c.kpi.Close() }()
	c.biz["biz"] = &Business{Name: "biz"}
	now := int64(1000)
	c.kpiDet.now = func() time.Time { return time.Unix(now, 0) }
	setKPITestLoadState(c, "biz", now, "active")
	vals := map[string]float64{"power": 100, "aicore_util": 50, "aicore_freq": 1800}
	samples := []kpiSample{
		{Ts: now - 5, Vals: map[string]map[string]float64{
			"0": vals, "1": vals, "2": vals,
			"3": {"power": 1000, "aicore_freq": 1800},
		}},
	}
	if _, err := c.kpi.Insert("biz", "d1", "node-a", samples); err != nil {
		t.Fatal(err)
	}
	if _, err := c.kpiDet.runForBusiness("biz", defaultKPIDetectInterval, defaultKPIDetectInterval, DefaultKPIBandLow, DefaultKPIBandHigh, 0, DefaultKPINSigma(), DefaultKPIReferenceAdmitRatio); err != nil {
		t.Fatalf("runForBusiness: %v", err)
	}
	var count int
	if err := c.kpi.db.QueryRow(`SELECT COUNT(*) FROM kpi_anomaly WHERE business='biz' AND kind='space' AND device=3 AND metric='power'`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("space anomaly count = %d, want 1", count)
	}
	var center, ratio float64
	if err := c.kpi.db.QueryRow(`SELECT center, ratio FROM kpi_anomaly WHERE business='biz' AND kind='space' AND device=3 AND metric='power'`).Scan(&center, &ratio); err != nil {
		t.Fatal(err)
	}
	if center != 100 || ratio != 10 {
		t.Fatalf("space anomaly center/ratio = (%v, %v), want (100, 10)", center, ratio)
	}
}

func TestKPIDetectorDebugDetailsIncludesNormalAndMissing(t *testing.T) {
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
	if _, err := c.kpiDet.runForBusiness("biz", defaultKPIDetectInterval, defaultKPIDetectInterval, DefaultKPIBandLow, DefaultKPIBandHigh, 0, DefaultKPINSigma(), DefaultKPIReferenceAdmitRatio); err != nil {
		t.Fatalf("runForBusiness: %v", err)
	}
	var ts int64
	if err := c.kpi.db.QueryRow(`SELECT ts FROM kpi_detect_run WHERE business='biz' ORDER BY ts DESC LIMIT 1`).Scan(&ts); err != nil {
		t.Fatal(err)
	}
	rows, err := c.kpi.DebugDetails("biz", ts)
	if err != nil {
		t.Fatalf("DebugDetails: %v", err)
	}
	if len(rows) != 12 {
		t.Fatalf("debug rows = %d, want 12 (4 devices x 3 metrics)", len(rows))
	}
	byKey := map[string]kpiDebugRow{}
	for _, row := range rows {
		byKey[row.Node+"|"+strconv.Itoa(row.Device)+"|"+row.Metric] = row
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
	now := int64(10000)
	c.kpiDet.now = func() time.Time { return time.Unix(now, 0) }
	setKPITestLoadState(c, "biz", now, "active")

	ref := make([]kpiSample, 0, kpiMinReferencePoints*10)
	for i := 0; i < kpiMinReferencePoints*10; i++ {
		ref = append(ref, kpiSample{
			Ts: now - 2000 + int64(i),
			Vals: map[string]map[string]float64{
				"0": {"power": 100, "aicore_freq": 1800},
			},
		})
	}
	if _, err := c.kpi.Insert("biz", "d1", "node-a", ref); err != nil {
		t.Fatal(err)
	}
	if _, err := c.kpi.Insert("biz", "d1", "node-a", []kpiSample{{
		Ts: now - 5,
		Vals: map[string]map[string]float64{
			"0": {"power": 1000, "aicore_util": 50, "aicore_freq": 1800},
			"1": {"power": 100, "aicore_util": 50, "aicore_freq": 1800},
			"2": {"power": 100, "aicore_util": 50, "aicore_freq": 1800},
		},
	}}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.kpiDet.runForBusiness("biz", defaultKPIDetectInterval, defaultKPIDetectInterval, DefaultKPIBandLow, DefaultKPIBandHigh, 0, DefaultKPINSigma(), DefaultKPIReferenceAdmitRatio); err != nil {
		t.Fatalf("runForBusiness: %v", err)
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
		t.Fatalf("space anomaly count = %d, want 1", spaceCount)
	}
}

func TestKPIDetectorTwoLevelReportsOnlyWhenAllSubRunsAnomalous(t *testing.T) {
	c := New(Config{DataDir: t.TempDir(), Port: 1})
	defer func() { _ = c.kpi.Close() }()
	c.biz["biz"] = &Business{Name: "biz"}
	base := int64(1_700_000_040) // aligned to 10s and 30s
	for i := 0; i < 3; i++ {
		clock := base + int64(i)*10
		c.kpiDet.now = func() time.Time { return time.Unix(clock, 0) }
		setKPITestLoadState(c, "biz", clock, "active")
		sampleTs := clock + 6 + int64(i) // > L2 spacing so only the current sub-run is in [latest-L2, latest]
		if _, err := c.kpi.Insert("biz", "d1", "node-a", []kpiSample{{
			Ts: sampleTs,
			Vals: map[string]map[string]float64{
				"0": {"power": 1000, "aicore_util": 50, "aicore_freq": 1800},
				"1": {"power": 100, "aicore_util": 50, "aicore_freq": 1800},
				"2": {"power": 100, "aicore_util": 50, "aicore_freq": 1800},
			},
		}}); err != nil {
			t.Fatal(err)
		}
		res, err := c.kpiDet.runForBusiness("biz", 10*time.Second, 30*time.Second, DefaultKPIBandLow, DefaultKPIBandHigh, 0, DefaultKPINSigma(), 0)
		if err != nil {
			t.Fatalf("sub-run %d: %v", i, err)
		}
		if i < 2 {
			if res.Reported {
				t.Fatalf("sub-run %d reported before L1 completed", i)
			}
			var runs, anomalies int
			_ = c.kpi.db.QueryRow(`SELECT COUNT(*) FROM kpi_detect_run WHERE business='biz'`).Scan(&runs)
			_ = c.kpi.db.QueryRow(`SELECT COUNT(*) FROM kpi_anomaly WHERE business='biz'`).Scan(&anomalies)
			if runs != 0 || anomalies != 0 {
				t.Fatalf("after sub-run %d runs=%d anomalies=%d, want 0/0", i, runs, anomalies)
			}
			continue
		}
		if !res.Reported {
			t.Fatalf("final L1 result = %+v, want reported", res)
		}
	}

	var runs, anomalies int
	if err := c.kpi.db.QueryRow(`SELECT COUNT(*) FROM kpi_detect_run WHERE business='biz'`).Scan(&runs); err != nil {
		t.Fatal(err)
	}
	if err := c.kpi.db.QueryRow(`SELECT COUNT(*) FROM kpi_anomaly WHERE business='biz' AND device=0 AND metric='power'`).Scan(&anomalies); err != nil {
		t.Fatal(err)
	}
	if runs != 1 || anomalies != 1 {
		t.Fatalf("L1 runs/anomalies = %d/%d, want 1/1", runs, anomalies)
	}
	wantTs := base + 30
	var runTs, anomalyTs int64
	if err := c.kpi.db.QueryRow(`SELECT ts FROM kpi_detect_run WHERE business='biz' ORDER BY ts DESC LIMIT 1`).Scan(&runTs); err != nil {
		t.Fatal(err)
	}
	if err := c.kpi.db.QueryRow(`SELECT ts FROM kpi_anomaly WHERE business='biz' AND device=0 AND metric='power' ORDER BY ts DESC LIMIT 1`).Scan(&anomalyTs); err != nil {
		t.Fatal(err)
	}
	if runTs != wantTs || anomalyTs != wantTs {
		t.Fatalf("L1 timestamps run/anomaly = %d/%d, want %d (L1 window end)", runTs, anomalyTs, wantTs)
	}
	rows, err := c.kpi.DebugDetails("biz", wantTs)
	if err != nil {
		t.Fatal(err)
	}
	foundAnomaly := false
	for _, row := range rows {
		if row.Device == 0 && row.Metric == "power" {
			if row.Status != "anomaly" {
				t.Fatalf("debug row = %+v, want anomaly", row)
			}
			foundAnomaly = true
		}
	}
	if !foundAnomaly {
		t.Fatalf("debug rows missing anomalous device/metric: %+v", rows)
	}
	// Every device/metric in the same L2 sub-run must use the same aligned L2
	// window end time; the last L2 time must equal the L1 record time.
	wantL2Ts := []int64{base + 10, base + 20, base + 30}
	seenByTs := make(map[int64]int)
	lastTs := int64(0)
	for i, row := range rows {
		if i > 0 && row.Ts < lastTs {
			t.Fatalf("debug rows are not sorted by L2 time: row %d ts=%d after %d", i, row.Ts, lastTs)
		}
		lastTs = row.Ts
		seenByTs[row.Ts]++
	}
	if len(seenByTs) != len(wantL2Ts) {
		t.Fatalf("debug L2 timestamps = %v, want %v", seenByTs, wantL2Ts)
	}
	for _, ts := range wantL2Ts {
		if seenByTs[ts] != 9 { // 3 devices × 3 metrics per L2 sub-run
			t.Fatalf("debug rows at L2 ts %d = %d, want 9 (all devices × metrics)", ts, seenByTs[ts])
		}
	}
	if lastTs != wantTs {
		t.Fatalf("last L2 debug ts = %d, want L1 ts %d", lastTs, wantTs)
	}
}

func TestKPIDetectorTwoLevelPartialSubRunDoesNotReport(t *testing.T) {
	c := New(Config{DataDir: t.TempDir(), Port: 1})
	defer func() { _ = c.kpi.Close() }()
	c.biz["biz"] = &Business{Name: "biz"}
	base := int64(1_700_000_040)
	for i := 0; i < 3; i++ {
		clock := base + int64(i)*10
		c.kpiDet.now = func() time.Time { return time.Unix(clock, 0) }
		setKPITestLoadState(c, "biz", clock, "active")
		device0Power := 1000.0
		if i == 1 {
			device0Power = 100
		}
		if _, err := c.kpi.Insert("biz", "d1", "node-a", []kpiSample{{
			Ts: clock + 6 + int64(i),
			Vals: map[string]map[string]float64{
				"0": {"power": device0Power, "aicore_util": 50, "aicore_freq": 1800},
				"1": {"power": 100, "aicore_util": 50, "aicore_freq": 1800},
				"2": {"power": 100, "aicore_util": 50, "aicore_freq": 1800},
			},
		}}); err != nil {
			t.Fatal(err)
		}
		res, err := c.kpiDet.runForBusiness("biz", 10*time.Second, 30*time.Second, DefaultKPIBandLow, DefaultKPIBandHigh, 0, DefaultKPINSigma(), 0)
		if err != nil {
			t.Fatalf("sub-run %d: %v", i, err)
		}
		if i == 2 && (!res.Reported || res.RealAnomaly) {
			t.Fatalf("final L1 result = %+v, want reported without real anomaly", res)
		}
	}
	var anomalies, runs int
	if err := c.kpi.db.QueryRow(`SELECT COUNT(*) FROM kpi_anomaly WHERE business='biz'`).Scan(&anomalies); err != nil {
		t.Fatal(err)
	}
	if err := c.kpi.db.QueryRow(`SELECT COUNT(*) FROM kpi_detect_run WHERE business='biz'`).Scan(&runs); err != nil {
		t.Fatal(err)
	}
	if anomalies != 0 || runs != 1 {
		t.Fatalf("L1 runs/anomalies = %d/%d, want 1/0", runs, anomalies)
	}
	rows, err := c.kpi.DebugDetails("biz", base+30)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 27 { // 3 L2 sub-runs × 3 devices × 3 metrics
		t.Fatalf("debug rows = %d, want 27", len(rows))
	}
	device0PowerAnomalies, device0PowerOK := 0, 0
	for _, row := range rows {
		if row.Device == 0 && row.Metric == "power" {
			switch row.Status {
			case "anomaly":
				device0PowerAnomalies++
			case "ok":
				device0PowerOK++
			default:
				t.Fatalf("unexpected debug status = %q", row.Status)
			}
		}
	}
	if device0PowerAnomalies != 2 || device0PowerOK != 1 {
		t.Fatalf("L2 debug statuses anomaly/ok = %d/%d, want 2/1", device0PowerAnomalies, device0PowerOK)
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
		// Latest value is >= 1, but an earlier sample inside the L2 window is 0.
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

func TestKPIDetectorTwoLevelRequiresAllL2Active(t *testing.T) {
	base := int64(1_700_000_040)
	cases := []struct {
		name          string
		states        []string
		wantAnomalies int
		wantReal      bool
		wantLoad      string
	}{
		{"all_active", []string{"active", "active", "active"}, 1, true, "active"},
		{"middle_not_active", []string{"active", "not_active", "active"}, 0, false, "not_active"},
		{"middle_unknown", []string{"active", "unknown", "active"}, 0, false, "unknown"},
		{"middle_running_drops_in_window", []string{"active", "running_drops_in_window", "active"}, 0, false, "not_active"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := New(Config{DataDir: t.TempDir(), Port: 1})
			defer func() { _ = c.kpi.Close() }()
			c.biz["biz"] = &Business{Name: "biz"}
			for i, state := range tc.states {
				clock := base + int64(i)*10
				c.kpiDet.now = func() time.Time { return time.Unix(clock, 0) }
				setKPITestLoadState(c, "biz", clock, state)
				if _, err := c.kpi.Insert("biz", "d1", "node-a", []kpiSample{{
					Ts: clock + 6 + int64(i),
					Vals: map[string]map[string]float64{
						"0": {"power": 1000, "aicore_util": 50, "aicore_freq": 1800},
						"1": {"power": 100, "aicore_util": 50, "aicore_freq": 1800},
						"2": {"power": 100, "aicore_util": 50, "aicore_freq": 1800},
					},
				}}); err != nil {
					t.Fatal(err)
				}
				res, err := c.kpiDet.runForBusiness("biz", 10*time.Second, 30*time.Second, DefaultKPIBandLow, DefaultKPIBandHigh, 0, DefaultKPINSigma(), 0)
				if err != nil {
					t.Fatalf("sub-run %d: %v", i, err)
				}
				if i < 2 && res.Reported {
					t.Fatalf("sub-run %d reported before L1 completed", i)
				}
				if i == 2 {
					if !res.Reported {
						t.Fatalf("final L1 result not reported: %+v", res)
					}
					if res.RealAnomaly != tc.wantReal {
						t.Fatalf("RealAnomaly = %v, want %v", res.RealAnomaly, tc.wantReal)
					}
					if res.LoadState != tc.wantLoad {
						t.Fatalf("LoadState = %q, want %q", res.LoadState, tc.wantLoad)
					}
				}
			}
			var anomalies int
			if err := c.kpi.db.QueryRow(`SELECT COUNT(*) FROM kpi_anomaly WHERE business='biz' AND device=0 AND metric='power'`).Scan(&anomalies); err != nil {
				t.Fatal(err)
			}
			if anomalies != tc.wantAnomalies {
				t.Fatalf("anomalies = %d, want %d", anomalies, tc.wantAnomalies)
			}
			var loadState string
			if err := c.kpi.db.QueryRow(`SELECT load_state FROM kpi_detect_run WHERE business='biz' ORDER BY ts DESC LIMIT 1`).Scan(&loadState); err != nil {
				t.Fatal(err)
			}
			if loadState != tc.wantLoad {
				t.Fatalf("stored load_state = %q, want %q", loadState, tc.wantLoad)
			}
			rows, err := c.kpi.DebugDetails("biz", base+30)
			if err != nil {
				t.Fatal(err)
			}
			if len(rows) != 27 { // 3 L2 sub-runs × 3 devices × 3 metrics
				t.Fatalf("debug rows = %d, want 27", len(rows))
			}
			stateToLoad := map[string]string{
				"active":                  "active",
				"not_active":              "not_active",
				"unknown":                 "unknown",
				"running_drops_in_window": "not_active",
			}
			wantLoadByTs := map[int64]string{
				base + 10: stateToLoad[tc.states[0]],
				base + 20: stateToLoad[tc.states[1]],
				base + 30: stateToLoad[tc.states[2]],
			}
			for _, row := range rows {
				if row.LoadState != wantLoadByTs[row.Ts] {
					t.Fatalf("debug row ts=%d load_state = %q, want %q", row.Ts, row.LoadState, wantLoadByTs[row.Ts])
				}
			}
			anomalyRows := 0
			for _, row := range rows {
				if row.Device == 0 && row.Metric == "power" {
					if row.Status != "anomaly" {
						t.Fatalf("raw L2 debug status = %q, want anomaly", row.Status)
					}
					anomalyRows++
				}
			}
			if anomalyRows != 3 {
				t.Fatalf("L2 anomaly debug rows = %d, want 3", anomalyRows)
			}
		})
	}
}

func TestKPIDetectorTwoLevelConsecutiveL1Windows(t *testing.T) {
	c := New(Config{DataDir: t.TempDir(), Port: 1})
	defer func() { _ = c.kpi.Close() }()
	c.biz["biz"] = &Business{Name: "biz"}
	base := int64(1_700_000_040)
	for i := 0; i < 6; i++ {
		// Keep the wall clock in the first bucket; logical L1 windows must still
		// advance after each L2/L1 batch completes.
		clock := base + int64(i)
		c.kpiDet.now = func() time.Time { return time.Unix(clock, 0) }
		sampleTs := base + int64(i)*11 + 5
		c.metrics.mu.Lock()
		c.metrics.lastAt["biz"] = sampleTs
		c.metrics.series["biz"] = map[string]*engineMetrics{
			"e1": {points: []metricPoint{{Ts: sampleTs, Running: 2, Reqs: 1}}},
		}
		c.metrics.mu.Unlock()
		if _, err := c.kpi.Insert("biz", "d1", "node-a", []kpiSample{{
			Ts: sampleTs,
			Vals: map[string]map[string]float64{
				"0": {"power": 1000, "aicore_util": 50, "aicore_freq": 1800},
				"1": {"power": 100, "aicore_util": 50, "aicore_freq": 1800},
				"2": {"power": 100, "aicore_util": 50, "aicore_freq": 1800},
			},
		}}); err != nil {
			t.Fatal(err)
		}
		res, err := c.kpiDet.runForBusiness("biz", 10*time.Second, 30*time.Second, DefaultKPIBandLow, DefaultKPIBandHigh, 0, DefaultKPINSigma(), 0)
		if err != nil {
			t.Fatalf("sub-run %d: %v", i, err)
		}
		wantReported := i == 2 || i == 5
		if res.Reported != wantReported {
			t.Fatalf("sub-run %d Reported = %v, want %v", i, res.Reported, wantReported)
		}
	}
	var runs, anomalies int
	if err := c.kpi.db.QueryRow(`SELECT COUNT(*) FROM kpi_detect_run WHERE business='biz'`).Scan(&runs); err != nil {
		t.Fatal(err)
	}
	if err := c.kpi.db.QueryRow(`SELECT COUNT(*) FROM kpi_anomaly WHERE business='biz' AND device=0 AND metric='power'`).Scan(&anomalies); err != nil {
		t.Fatal(err)
	}
	if runs != 2 || anomalies != 2 {
		t.Fatalf("consecutive L1 runs/anomalies = %d/%d, want 2/2", runs, anomalies)
	}
	var ts1, ts2 int64
	if err := c.kpi.db.QueryRow(`SELECT ts FROM kpi_detect_run WHERE business='biz' ORDER BY ts ASC LIMIT 1`).Scan(&ts1); err != nil {
		t.Fatal(err)
	}
	if err := c.kpi.db.QueryRow(`SELECT ts FROM kpi_detect_run WHERE business='biz' ORDER BY ts DESC LIMIT 1`).Scan(&ts2); err != nil {
		t.Fatal(err)
	}
	if ts1 != base+30 || ts2 != base+60 {
		t.Fatalf("consecutive L1 timestamps = %d/%d, want %d/%d", ts1, ts2, base+30, base+60)
	}
}

func TestKPIDetectorTwoLevelIncompleteWindowDiscarded(t *testing.T) {
	c := New(Config{DataDir: t.TempDir(), Port: 1})
	defer func() { _ = c.kpi.Close() }()
	c.biz["biz"] = &Business{Name: "biz"}
	base := int64(1_700_000_040)
	// Only two of three L2 sub-runs fit in this L1 window.
	for i := 0; i < 2; i++ {
		clock := base + int64(i)*10
		c.kpiDet.now = func() time.Time { return time.Unix(clock, 0) }
		setKPITestLoadState(c, "biz", clock, "active")
		if _, err := c.kpi.Insert("biz", "d1", "node-a", []kpiSample{{
			Ts: clock + 6 + int64(i),
			Vals: map[string]map[string]float64{
				"0": {"power": 1000, "aicore_util": 50, "aicore_freq": 1800},
				"1": {"power": 100, "aicore_util": 50, "aicore_freq": 1800},
				"2": {"power": 100, "aicore_util": 50, "aicore_freq": 1800},
			},
		}}); err != nil {
			t.Fatal(err)
		}
		if _, err := c.kpiDet.runForBusiness("biz", 10*time.Second, 30*time.Second, DefaultKPIBandLow, DefaultKPIBandHigh, 0, DefaultKPINSigma(), 0); err != nil {
			t.Fatalf("sub-run %d: %v", i, err)
		}
	}
	// Next L1 window starts; the incomplete previous window must not report.
	clock := base + 30
	c.kpiDet.now = func() time.Time { return time.Unix(clock, 0) }
	setKPITestLoadState(c, "biz", clock, "active")
	if _, err := c.kpi.Insert("biz", "d1", "node-a", []kpiSample{{
		Ts: clock + 6,
		Vals: map[string]map[string]float64{
			"0": {"power": 1000, "aicore_util": 50, "aicore_freq": 1800},
			"1": {"power": 100, "aicore_util": 50, "aicore_freq": 1800},
			"2": {"power": 100, "aicore_util": 50, "aicore_freq": 1800},
		},
	}}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.kpiDet.runForBusiness("biz", 10*time.Second, 30*time.Second, DefaultKPIBandLow, DefaultKPIBandHigh, 0, DefaultKPINSigma(), 0); err != nil {
		t.Fatal(err)
	}
	var anomalies, runs int
	if err := c.kpi.db.QueryRow(`SELECT COUNT(*) FROM kpi_anomaly WHERE business='biz'`).Scan(&anomalies); err != nil {
		t.Fatal(err)
	}
	if err := c.kpi.db.QueryRow(`SELECT COUNT(*) FROM kpi_detect_run WHERE business='biz'`).Scan(&runs); err != nil {
		t.Fatal(err)
	}
	if anomalies != 0 || runs != 0 {
		t.Fatalf("runs/anomalies = %d/%d, want 0/0 for incomplete L1 window", runs, anomalies)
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

func TestKPIBusinessIntervals(t *testing.T) {
	detect, report := kpiBusinessIntervals(&Business{KPIDetectIntervalSec: 60}, defaultKPIDetectInterval)
	if detect != 60*time.Second || report != 60*time.Second {
		t.Fatalf("legacy intervals = %s/%s, want 60s/60s", detect, report)
	}
	detect, report = kpiBusinessIntervals(&Business{KPIDetectIntervalSec: 60, KPIReportIntervalSec: 300}, defaultKPIDetectInterval)
	if detect != 60*time.Second || report != 300*time.Second {
		t.Fatalf("two-level intervals = %s/%s, want 60s/300s", detect, report)
	}
	detect, report = kpiBusinessIntervals(&Business{KPIDetectIntervalSec: 60, KPIReportIntervalSec: 90}, defaultKPIDetectInterval)
	if detect != 60*time.Second || report != 60*time.Second {
		t.Fatalf("invalid non-multiple intervals = %s/%s, want fallback 60s/60s", detect, report)
	}
}

func TestKPIRecordAnomalyStreak(t *testing.T) {
	c := New(Config{DataDir: t.TempDir(), Port: 1})
	defer func() { _ = c.kpi.Close() }()
	b := &Business{Name: "biz", triggering: true}
	c.biz["biz"] = b

	c.recordKPIAnomaly("biz", true, "active")
	c.recordKPIAnomaly("biz", true, "active")
	if b.kpiAnomalyStreak != 2 {
		t.Fatalf("streak = %d, want 2", b.kpiAnomalyStreak)
	}
	c.recordKPIAnomaly("biz", false, "active")
	if b.kpiAnomalyStreak != 0 {
		t.Fatalf("streak after normal = %d, want 0", b.kpiAnomalyStreak)
	}
	c.recordKPIAnomaly("biz", true, "active")
	c.recordKPIAnomaly("biz", true, "not_active")
	if b.kpiAnomalyStreak != 0 {
		t.Fatalf("streak after not_active load = %d, want 0", b.kpiAnomalyStreak)
	}
}
