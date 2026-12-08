package report

import (
	"strings"
	"testing"

	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/clustering"
)

func TestMetricSectionShowsRelativeAndDegradation(t *testing.T) {
	values := []float64{10, 10, 10, 10, 40, 40, 60}
	data := make(map[int]float64, len(values))
	for i, v := range values {
		data[i] = v
	}
	detected := make(map[int]bool)
	for _, r := range clustering.Detect(values, 1.3, true) {
		detected[r.Index] = true
	}

	out := metricSection("计算类算子耗时排序", data, detected, 1.3)
	if !strings.Contains(out, "相对倍数") || !strings.Contains(out, "劣化指数") {
		t.Fatalf("missing columns:\n%s", out)
	}
	lines := strings.Split(out, "\n")
	var row40, row60 string
	row40Count := 0
	for _, line := range lines {
		if strings.Contains(line, "40ns") {
			row40 = line
			row40Count++
		}
		if strings.Contains(line, "60ns") {
			row60 = line
		}
	}
	if row40Count != 2 {
		t.Fatalf("expected two 40ns rows, got %d:\n%s", row40Count, out)
	}
	if strings.Count(row40, "4.00x") != 2 {
		t.Fatalf("row should show relative and degradation 4.00x:\n%s", row40)
	}
	if !strings.HasSuffix(strings.TrimSpace(row40), "*") || strings.HasSuffix(strings.TrimSpace(row40), "***") {
		t.Fatalf("excluded 40 row should have a single star:\n%s", row40)
	}
	if !strings.HasSuffix(strings.TrimSpace(row60), "***") {
		t.Fatalf("detected 60 row should keep ***:\n%s", row60)
	}
	if !strings.Contains(out, "递归 kmeans") || !strings.Contains(out, "更劣化") {
		t.Fatalf("missing exclusion footnote:\n%s", out)
	}
}
