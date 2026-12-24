package center

import "testing"

func TestKPIMetricSpecsIncludePythonGCCollectionsMetrics(t *testing.T) {
	names := map[string]bool{}
	for _, name := range allKPIMetricNames() {
		names[name] = true
	}
	for _, want := range []string{
		"python_gc_gen0_1m_collections",
		"python_gc_gen1_10m_collections",
		"python_gc_gen1_10m_max_dur",
	} {
		if !names[want] {
			t.Fatalf("allKPIMetricNames missing %q: %v", want, allKPIMetricNames())
		}
	}
}
