package perf

import (
	"strings"
	"testing"
	"time"
)

func samplePerfRound() *Round {
	start := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)
	round := &Round{
		ID:         "r1",
		Business:   "biz",
		StartedAt:  start,
		FinishedAt: start.Add(12300 * time.Millisecond),
		DurationMs: 12300,
		Nodes: []NodeResult{
			{
				Node: "10.0.0.1:15424", Devices: []int{0, 1},
				Tests: []TestResult{
					{ID: "matmul", Name: "MatMul", Category: "计算类", Component: "AICore", Status: "ok", Device: 0, Value: 100, Unit: "TFLOPS"},
					{ID: "matmul", Name: "MatMul", Category: "计算类", Component: "AICore", Status: "ok", Device: 1, Value: 80, Unit: "TFLOPS"},
					{ID: "sin", Name: "Sin", Category: "计算类", Component: "VectorCore", Status: "ok", Device: 0, Value: 10, Unit: "Gelem/s"},
					{ID: "sin", Name: "Sin", Category: "计算类", Component: "VectorCore", Status: "ok", Device: 1, Value: 10, Unit: "Gelem/s"},
					{ID: "h2d", Name: "H2D", Category: "IO类", Component: "H2D 带宽（PCIe 带宽）", Status: "ok", Device: 0, Value: 50, Unit: "GB/s"},
					{ID: "h2d", Name: "H2D", Category: "IO类", Component: "H2D 带宽（PCIe 带宽）", Status: "ok", Device: 1, Value: 50, Unit: "GB/s"},
					{ID: "d2h", Name: "D2H", Category: "IO类", Component: "D2H 带宽（PCIe 带宽）", Status: "ok", Device: 0, Value: 50, Unit: "GB/s"},
					{ID: "d2h", Name: "D2H", Category: "IO类", Component: "D2H 带宽（PCIe 带宽）", Status: "ok", Device: 1, Value: 50, Unit: "GB/s"},
					{ID: "d2d_same", Name: "D2D 同 Device", Category: "IO类", Component: "D2D 带宽（HBM 带宽）", Status: "ok", Device: 0, Value: 300, Unit: "GB/s"},
					{ID: "d2d_same", Name: "D2D 同 Device", Category: "IO类", Component: "D2D 带宽（HBM 带宽）", Status: "ok", Device: 1, Value: 300, Unit: "GB/s"},
					{ID: "d2d_cross", Name: "D2D 跨 Device", Category: "IO类", Component: "HCCS 带宽（机内）", Status: "ok", Device: 0, PeerDevice: 1, Value: 20, BidirectionalGBps: 40, Unit: "GB/s"},
					{ID: "d2d_cross", Name: "D2D 跨 Device", Category: "IO类", Component: "HCCS 带宽（机内）", Status: "ok", Device: 1, PeerDevice: 0, Value: 20, BidirectionalGBps: 40, Unit: "GB/s"},
					{ID: "hccs_cross", Name: "HCCS 跨机", Category: "网络类", Component: "HCCS 带宽（跨机）", Status: "ok", Device: 0, PeerNode: "10.0.0.2:15424", PeerDevice: 0, Value: 30, BidirectionalGBps: 60, Unit: "GB/s"},
				},
			},
			{
				Node: "10.0.0.2:15424", Devices: []int{0, 1},
				Tests: []TestResult{
					{ID: "matmul", Name: "MatMul", Category: "计算类", Component: "AICore", Status: "ok", Device: 0, Value: 100, Unit: "TFLOPS"},
					{ID: "matmul", Name: "MatMul", Category: "计算类", Component: "AICore", Status: "ok", Device: 1, Value: 120, Unit: "TFLOPS"},
					{ID: "sin", Name: "Sin", Category: "计算类", Component: "VectorCore", Status: "ok", Device: 0, Value: 10, Unit: "Gelem/s"},
					{ID: "sin", Name: "Sin", Category: "计算类", Component: "VectorCore", Status: "ok", Device: 1, Value: 10, Unit: "Gelem/s"},
					{ID: "h2d", Name: "H2D", Category: "IO类", Component: "H2D 带宽（PCIe 带宽）", Status: "ok", Device: 0, Value: 50, Unit: "GB/s"},
					{ID: "h2d", Name: "H2D", Category: "IO类", Component: "H2D 带宽（PCIe 带宽）", Status: "ok", Device: 1, Value: 50, Unit: "GB/s"},
					{ID: "d2h", Name: "D2H", Category: "IO类", Component: "D2H 带宽（PCIe 带宽）", Status: "ok", Device: 0, Value: 50, Unit: "GB/s"},
					{ID: "d2h", Name: "D2H", Category: "IO类", Component: "D2H 带宽（PCIe 带宽）", Status: "ok", Device: 1, Value: 50, Unit: "GB/s"},
					{ID: "d2d_same", Name: "D2D 同 Device", Category: "IO类", Component: "D2D 带宽（HBM 带宽）", Status: "ok", Device: 0, Value: 300, Unit: "GB/s"},
					{ID: "d2d_same", Name: "D2D 同 Device", Category: "IO类", Component: "D2D 带宽（HBM 带宽）", Status: "ok", Device: 1, Value: 300, Unit: "GB/s"},
					{ID: "d2d_cross", Name: "D2D 跨 Device", Category: "IO类", Component: "HCCS 带宽（机内）", Status: "ok", Device: 0, PeerDevice: 1, Value: 20, BidirectionalGBps: 40, Unit: "GB/s"},
					{ID: "d2d_cross", Name: "D2D 跨 Device", Category: "IO类", Component: "HCCS 带宽（机内）", Status: "ok", Device: 1, PeerDevice: 0, Value: 20, BidirectionalGBps: 40, Unit: "GB/s"},
					{ID: "hccs_cross", Name: "HCCS 跨机", Category: "网络类", Component: "HCCS 带宽（跨机）", Status: "ok", Device: 0, PeerNode: "10.0.0.1:15424", PeerDevice: 0, Value: 30, BidirectionalGBps: 60, Unit: "GB/s"},
				},
			},
		},
	}
	round.Summary = Summarize(round)
	return round
}

func TestGenerateHTMLNewReportLayout(t *testing.T) {
	round := samplePerfRound()
	html := GenerateHTML(round)

	for _, want := range []string{
		"<h2>基础信息</h2>",
		"<dt>开始时间</dt>", "<dt>结束时间</dt>", "<dt>耗时</dt>", "<dt>节点</dt>",
		"12.3 秒",
		"10.0.0.1, 10.0.0.2",
		"<h2>跨节点汇总</h2>",
		"<th>类别</th><th>算子名称</th><th>压测部件</th>",
		"<th>测试用例说明</th>",
		"<h2>指标热力图</h2>",
		"hm-sw slow-deep", "hm-sw slow-mid", "hm-sw slow-light", "hm-sw fast-light", "hm-sw fast-mid", "hm-sw fast-deep",
		"aclnnMatmul", "aclnnSin", "aclrtMemcpyAsync", "rtIpc+aclrtMemcpyAsync",
		"d2d_hbm_read_bw", "HCCS 带宽（机内）·单向", "HCCS 带宽（机内）·双向",
		"AICore", "VectorCore",
		"data-tip=", "源 device 0 → 对端 device 1", "值：100.000 TFLOPS",
		"hsl(28", "hsl(210", ".hm-cell{min-width:58px;height:38px;border-radius:0;",
		".hm-matrix{border:1px solid var(--border);border-radius:8px;padding:10px;background:#fff;overflow-x:auto;",
	} {
		if !strings.Contains(html, want) {
			t.Errorf("report HTML missing %q", want)
		}
	}
	for _, gone := range []string{
		"<header>", "节点/Device 明细", "测试方法说明", "轮次信息", "数据来源</th>", "慢节点</th>",
		"<th>测试</th>", "<th>部件</th>", "AIVector", "AICore（Cube）", "SIO 带宽",
		"慢节点（低于中位数 90%", "非慢节点（越快颜色越深）", "none-dot",
	} {
		if strings.Contains(html, gone) {
			t.Errorf("report HTML still contains old content %q", gone)
		}
	}
	if got := strings.Count(html, `class="hm-sw `); got != 6 {
		t.Errorf("heatmap legend swatches = %d, want 6", got)
	}
	if strings.Contains(html, "10.0.0.1:15424") {
		t.Errorf("basic info/heatmap labels should not expose :port")
	}
}

func TestSkippedHeatmapTooltipIsClean(t *testing.T) {
	raw := "health: skip matmul: health: health: npu util>95%; health: npudev 7/0 util=100%"
	tip := skippedCellTip("节点 10.0.0.1 · device 7", raw, "skipped")
	for _, want := range []string{
		"节点 10.0.0.1 · device 7",
		"已跳过 · 健康检查",
		"原因：",
		"• npu util>95%",
		"• npudev 7/0 util=100%",
	} {
		if !strings.Contains(tip, want) {
			t.Errorf("skipped tooltip missing %q:\n%s", want, tip)
		}
	}
	for _, gone := range []string{"health:", "skip matmul:"} {
		if strings.Contains(tip, gone) {
			t.Errorf("skipped tooltip still contains noisy prefix %q:\n%s", gone, tip)
		}
	}
	if strings.Count(tip, "npu util>95%") != 1 {
		t.Errorf("skipped tooltip duplicated reasons:\n%s", tip)
	}
}

func TestPairHeatmapsStackTargetNodeDevices(t *testing.T) {
	for _, testID := range []string{"hccs_cross", "roce"} {
		round := &Round{
			ID: "pair-multi", Business: "biz",
			Nodes: []NodeResult{{Node: "10.0.0.1:15424", Devices: []int{0}}},
		}
		for _, peer := range []string{"10.0.0.2:15424", "10.0.0.3:15424", "10.0.0.4:15424"} {
			for dev := 0; dev < 8; dev++ {
				round.Nodes[0].Tests = append(round.Nodes[0].Tests, TestResult{
					ID: testID, Status: "ok", Device: 0,
					PeerNode: peer, PeerDevice: dev,
					Value: float64(100 + dev), Unit: "GB/s",
				})
			}
		}
		round.Summary = Summarize(round)
		var s Summary
		for _, cur := range round.Summary {
			if cur.ID == testID {
				s = cur
				break
			}
		}
		if s.ID == "" {
			t.Fatalf("%s summary not produced", testID)
		}
		html := pairHeatmaps(round, s, heatStatsFor(round, s))
		if !strings.Contains(html, "源节点 10.0.0.1") {
			t.Errorf("%s: missing source node title", testID)
		}
		if got := strings.Count(html, `<th class="hm-col">`); got != 24 {
			t.Errorf("%s: columns = %d, want 24 stacked target-node devices", testID, got)
		}
		idx2 := strings.Index(html, `<th class="hm-group" colspan="8">10.0.0.2</th>`)
		idx3 := strings.Index(html, `<th class="hm-group" colspan="8">10.0.0.3</th>`)
		idx4 := strings.Index(html, `<th class="hm-group" colspan="8">10.0.0.4</th>`)
		if idx2 < 0 || idx3 < 0 || idx4 < 0 || idx2 >= idx3 || idx3 >= idx4 {
			t.Errorf("%s: target node groups not ordered/grouped correctly: idx2=%d idx3=%d idx4=%d", testID, idx2, idx3, idx4)
		}
		if !strings.Contains(html, "对端节点 10.0.0.4/device 7") {
			t.Errorf("%s: missing target device tooltip", testID)
		}
	}
}
