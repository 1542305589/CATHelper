package report

import (
	"strings"
	"testing"

	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/clustering"
	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/config"
	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/profiling/detector"
)

func TestMetricSectionActualExampleExplainsNoDetection(t *testing.T) {
	values := []float64{63200, 59700, 56990, 56700, 56040, 55850, 55570, 55340}
	data := make(map[int]float64, len(values))
	for i, v := range values {
		data[i] = v
	}
	out := metricSection("计算类算子耗时排序", data, map[int]bool{}, 1.10, [][]int{{0, 1, 2, 3, 4, 5, 6, 7}})
	var row string
	for _, line := range strings.Split(out, "\n") {
		if strings.Contains(line, "63.20us") && strings.Contains(line, "1.14x") {
			row = line
			break
		}
	}
	if row == "" {
		t.Fatalf("missing 63.20us row:\n%s", out)
	}
	if !strings.Contains(row, "1.14x") || !strings.Contains(row, "1.096x") {
		t.Fatalf("row should show relative 1.14x and cluster degradation 1.096x:\n%s", row)
	}
	if strings.HasSuffix(strings.TrimSpace(row), "*") {
		t.Fatalf("cluster degradation 1.096 < 1.10 must not be starred:\n%s", row)
	}
	if strings.Contains(out, "递归 kmeans") {
		t.Fatalf("no excluded-over-threshold card, footnote must be absent:\n%s", out)
	}
}

func TestGenerateReportDoesNotStarOutsideCalGroup(t *testing.T) {
	old := config.Current()
	th := config.DefaultThresholds()
	th.Cal = 1.1
	config.Apply(th)
	defer config.Apply(old)

	values := []float64{16460, 16790, 92520, 93400}
	stepData := map[string]map[int]float64{"ZP_Kernel": {}}
	for i, v := range values {
		stepData["ZP_Kernel"][i] = v
	}
	// Cal runs on tp only (ranks 0/1); ranks 2/3 are outside the cal group.
	parallels := map[string][][]int{"tp": {{0, 1}}}
	valid := []int{0, 1, 2, 3}
	result := detector.DelimitDetection(stepData, parallels, valid)
	out := GenerateReport(stepData, parallels, valid, result, "test")
	var row2 string
	for _, line := range strings.Split(out, "\n") {
		if strings.Contains(line, "92.52us") {
			row2 = line
			break
		}
	}
	if row2 == "" {
		t.Fatalf("missing rank 2 row:\n%s", out)
	}
	if strings.HasSuffix(strings.TrimSpace(row2), "*") {
		t.Fatalf("rank 2 outside the cal group must not be starred:\n%s", row2)
	}
	if !strings.Contains(row2, "—") || !strings.Contains(out, "未参与 cal 检测") {
		t.Fatalf("rank 2 should be marked as not evaluated:\n%s", out)
	}
}

func TestMetricSectionDoesNotStarRanksOutsideCalGroup(t *testing.T) {
	values := []float64{10, 10, 40, 40}
	data := make(map[int]float64, len(values))
	for i, v := range values {
		data[i] = v
	}
	// The detector only evaluated ranks 0 and 1; ranks 2/3 are in another
	// parallel group and must not get a global-recompute star.
	out := metricSection("计算类算子耗时排序", data, map[int]bool{}, 1.1, [][]int{{0, 1}})
	if strings.Contains(out, "递归 kmeans") {
		t.Fatalf("outside-group rows must not star:\n%s", out)
	}
	if !strings.Contains(out, "—") || !strings.Contains(out, "未参与 cal 检测") {
		t.Fatalf("outside-group rows should show no degradation and a note:\n%s", out)
	}
}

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

	out := metricSection("计算类算子耗时排序", data, detected, 1.3, [][]int{{0, 1, 2, 3, 4, 5, 6}})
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
	if strings.Count(row40, "4.00x") != 1 || strings.Count(row40, "4.667x") != 1 {
		t.Fatalf("row should show relative 4.00x and cluster degradation 4.667x:\n%s", row40)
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
