package perf

import "testing"

func TestDetectRoundLowDirectionOnly(t *testing.T) {
	round := &Round{ID: "r1", Business: "biz"}
	add := func(node string, tests ...TestResult) {
		round.Nodes = append(round.Nodes, NodeResult{Node: node, Tests: tests})
	}
	// matmul: one clearly slow low outlier among normal samples.
	for i := 0; i < 5; i++ {
		add("10.0.0.1:15424", TestResult{ID: "matmul", Status: "ok", Device: i, Value: 100, Unit: "TFLOPS"})
	}
	add("10.0.0.2:15424", TestResult{ID: "matmul", Status: "ok", Device: 0, Value: 60, Unit: "TFLOPS"})
	// h2d: a high value must NOT be reported because only the low direction matters.
	for i := 0; i < 5; i++ {
		add("10.0.0.1:15424", TestResult{ID: "h2d", Status: "ok", Device: i, Value: 100, Unit: "GB/s"})
	}
	add("10.0.0.2:15424", TestResult{ID: "h2d", Status: "ok", Device: 0, Value: 140, Unit: "GB/s"})
	// sin: all normal.
	for i := 0; i < 4; i++ {
		add("10.0.0.1:15424", TestResult{ID: "sin", Status: "ok", Device: i, Value: 10, Unit: "Gelem/s"})
	}

	res := DetectRound(round, DetectionOptions{})
	if res.Direction != "low" || res.TotalMetrics != 3 || res.AnomalyMetrics != 1 || res.CombinedAnomalies != 1 {
		t.Fatalf("result = %+v", res)
	}
	byID := map[string]DetectMetric{}
	for _, m := range res.Metrics {
		byID[m.ID] = m
	}
	mm := byID["matmul"]
	if mm.CombinedAnomalies != 1 || mm.KMeansElbowCount == 0 || mm.KMeansK2Count == 0 || mm.ZScoreCount == 0 || mm.MedianRatioCount == 0 {
		t.Fatalf("matmul detection = %+v", mm)
	}
	var slow *DetectSample
	for i := range mm.Samples {
		if mm.Samples[i].Value == 60 {
			slow = &mm.Samples[i]
		}
	}
	if slow == nil {
		t.Fatalf("slow sample missing: %+v", mm.Samples)
	}
	if !slow.Anomaly || slow.Votes != 4 || !slow.FlagKMeansElbow || !slow.FlagKMeansK2 || !slow.FlagZScore || !slow.FlagMedianRatio {
		t.Fatalf("slow sample = %+v", *slow)
	}
	if slow.MedianRatio != 0.6 {
		t.Fatalf("slow median ratio = %v, want 0.6", slow.MedianRatio)
	}
	if mathAbs(slow.ZScore) < 2 {
		t.Fatalf("slow zscore = %v, want <= -2", slow.ZScore)
	}
	for _, m := range []DetectMetric{byID["h2d"], byID["sin"]} {
		if m.CombinedAnomalies != 0 || m.SingleMethodHits != 0 {
			t.Fatalf("%s should have no low anomalies: %+v", m.ID, m)
		}
		for _, s := range m.Samples {
			if s.Anomaly || s.Votes != 0 {
				t.Fatalf("%s sample unexpectedly flagged: %+v", m.ID, s)
			}
		}
	}
}

func mathAbs(v float64) float64 {
	if v < 0 {
		return -v
	}
	return v
}
