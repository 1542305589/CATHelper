package center

import (
	"math"
	"strconv"
	"testing"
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
	vals := map[string]float64{"power": 100, "aicore_freq": 1800}
	samples := []kpiSample{
		{Ts: now - 5, Vals: map[string]map[string]float64{
			"0": vals, "1": vals, "2": vals,
			"3": {"power": 1000, "aicore_freq": 1800},
		}},
	}
	if _, err := c.kpi.Insert("biz", "d1", "node-a", samples); err != nil {
		t.Fatal(err)
	}
	if _, err := c.kpiDet.runForBusiness("biz", defaultKPIDetectInterval, DefaultKPIBandLow, DefaultKPIBandHigh, 0, DefaultKPINSigma(), DefaultKPIReferenceAdmitRatio); err != nil {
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
	samples := []kpiSample{{
		Ts: now - 5,
		Vals: map[string]map[string]float64{
			"0": {"power": 100, "aicore_freq": 1800},
			"1": {"power": 100, "aicore_freq": 1800},
			"2": {"power": 100, "aicore_freq": 1800},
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
			"0": {"power": 1000, "aicore_freq": 1800},
			"1": {"power": 100, "aicore_freq": 1800},
			"2": {"power": 100, "aicore_freq": 1800},
		},
	}}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.kpiDet.runForBusiness("biz", defaultKPIDetectInterval, DefaultKPIBandLow, DefaultKPIBandHigh, 0, DefaultKPINSigma(), DefaultKPIReferenceAdmitRatio); err != nil {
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
