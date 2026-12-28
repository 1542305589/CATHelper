package perf

import (
	"fmt"
	"html"
	"math"
	"sort"
	"strings"
	"time"
)

const slowNodeRatio = 0.90

// Summarize computes cross-node statistics and slow nodes per test.
func Summarize(round *Round) []Summary {
	type sumItem struct {
		node    string
		nodeRaw string
		val     float64
		unit    string
		ds      string
	}
	byID := map[string][]sumItem{}
	order := make([]string, 0)
	add := func(key, label, nodeRaw string, val float64, unit, ds string) {
		if _, ok := byID[key]; !ok {
			order = append(order, key)
		}
		byID[key] = append(byID[key], sumItem{label, nodeRaw, val, unit, ds})
	}
	for _, n := range round.Nodes {
		for _, t := range n.Tests {
			label := n.Node
			if t.Device >= 0 {
				if t.ID == "d2d_cross" && t.PeerDevice >= 0 {
					label = fmt.Sprintf("%s/dev%d→%d", n.Node, t.Device, t.PeerDevice)
				} else if t.ID == "hccs_cross" && t.PeerNode != "" && t.PeerDevice >= 0 {
					label = fmt.Sprintf("%s/dev%d→%s/dev%d", n.Node, t.Device, t.PeerNode, t.PeerDevice)
				} else {
					label = fmt.Sprintf("%s/dev%d", n.Node, t.Device)
				}
			}
			if t.ID == "d2d_cross" || t.ID == "hccs_cross" {
				if t.Status == "ok" && t.Value > 0 {
					add(t.ID, label, n.Node, t.Value, t.Unit, t.DataSource)
				}
				if t.Status == "ok" && t.BidirectionalGBps > 0 {
					add(t.ID+"_bidir", label, n.Node, t.BidirectionalGBps, "GB/s", t.DataSource)
				}
				continue
			}
			if t.Status != "ok" || t.Value <= 0 {
				continue
			}
			add(t.ID, label, n.Node, t.Value, t.Unit, t.DataSource)
		}
	}
	// Keep catalog order first, then unknown IDs. The bidirectional P2P
	// summary follows its unidirectional counterpart.
	ordered := make([]string, 0, len(order))
	seen := map[string]bool{}
	for _, def := range Catalog {
		if _, ok := byID[def.ID]; ok {
			ordered = append(ordered, def.ID)
			seen[def.ID] = true
			if def.ID == "d2d_cross" || def.ID == "hccs_cross" {
				bidirID := def.ID + "_bidir"
				if _, ok := byID[bidirID]; ok {
					ordered = append(ordered, bidirID)
					seen[bidirID] = true
				}
			}
		}
	}
	for _, id := range order {
		if !seen[id] {
			ordered = append(ordered, id)
		}
	}
	out := make([]Summary, 0, len(ordered))
	for _, id := range ordered {
		items := byID[id]
		vals := make([]float64, 0, len(items))
		for _, it := range items {
			vals = append(vals, it.val)
		}
		sort.Float64s(vals)
		def, _ := TestByID(id)
		name := def.Name
		category := def.Category
		component := def.Component
		if id == "d2d_cross" {
			name = "D2D 跨 Device（单向）"
			component = "HCCS 带宽（机内）/ SIO 带宽（A3）· 单向"
		} else if id == "d2d_cross_bidir" {
			if d2, ok := TestByID("d2d_cross"); ok {
				def = d2
			}
			name = "D2D 跨 Device（双向）"
			category = "IO类"
			component = "HCCS 带宽（机内）/ SIO 带宽（A3）· 双向"
		} else if id == "hccs_cross" {
			name = "HCCS 跨机（单向）"
			component = "HCCS 带宽（跨机）· 单向"
		} else if id == "hccs_cross_bidir" {
			if d2, ok := TestByID("hccs_cross"); ok {
				def = d2
			}
			name = "HCCS 跨机（双向）"
			category = "网络类"
			component = "HCCS 带宽（跨机）· 双向"
		}
		unit := items[0].unit
		if unit == "" {
			unit = component
		}
		mean := 0.0
		for _, v := range vals {
			mean += v
		}
		mean /= float64(len(vals))
		med := medianSorted(vals)
		variance := 0.0
		for _, v := range vals {
			variance += (v - mean) * (v - mean)
		}
		if len(vals) > 1 {
			variance /= float64(len(vals) - 1)
		}
		nodeSet := map[string]bool{}
		for _, it := range items {
			nodeSet[it.nodeRaw] = true
		}
		dsSet := map[string]bool{}
		for _, it := range items {
			if it.ds != "" {
				dsSet[it.ds] = true
			}
		}
		dsList := make([]string, 0, len(dsSet))
		for d := range dsSet {
			dsList = append(dsList, d)
		}
		sort.Strings(dsList)
		dataSource := def.DataSource
		if len(dsList) > 0 {
			dataSource = strings.Join(dsList, " + ")
		}
		s := Summary{
			ID: id, Name: name, Category: category,
			Component: component, DataSource: dataSource,
			Unit: unit, Nodes: len(nodeSet), Samples: len(items), OK: len(items),
			Mean: round3(mean), Median: round3(med),
			Min: round3(vals[0]), Max: round3(vals[len(vals)-1]),
			StdDev: round3(math.Sqrt(math.Max(variance, 0))),
		}
		if med > 0 && len(vals) > 1 {
			for _, it := range items {
				ratio := it.val / med
				if ratio < slowNodeRatio {
					s.SlowNodes = append(s.SlowNodes, fmt.Sprintf("%s（%.2f×中位数，%.3f %s）", it.node, ratio, it.val, unit))
				}
			}
			s.SlowRatio = round3(slowNodeRatio)
		}
		if s.Name == "" {
			s.Name = id
		}
		out = append(out, s)
	}
	return out
}

func medianSorted(vals []float64) float64 {
	n := len(vals)
	if n == 0 {
		return 0
	}
	if n%2 == 1 {
		return vals[n/2]
	}
	return (vals[n/2-1] + vals[n/2]) / 2
}

func round3(v float64) float64 {
	return math.Round(v*1000) / 1000
}

type healthSkipInfo struct {
	node    string
	tests   []string
	reasons []string
}

func stringInList(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

func collectHealthSkips(round *Round) []healthSkipInfo {
	byNode := map[string]*healthSkipInfo{}
	for _, n := range round.Nodes {
		for _, t := range n.Tests {
			if t.Status != "skipped" || !strings.HasPrefix(t.Error, "health:") {
				continue
			}
			info := byNode[n.Node]
			if info == nil {
				info = &healthSkipInfo{node: n.Node}
				byNode[n.Node] = info
			}
			if !stringInList(info.tests, t.ID) {
				info.tests = append(info.tests, t.ID)
			}
			if !stringInList(info.reasons, t.Error) {
				info.reasons = append(info.reasons, t.Error)
			}
		}
	}
	out := make([]healthSkipInfo, 0, len(byNode))
	for _, n := range round.Nodes {
		if info := byNode[n.Node]; info != nil {
			out = append(out, *info)
			delete(byNode, n.Node)
		}
	}
	return out
}

func esc(s string) string { return html.EscapeString(s) }

// GenerateText builds the human-readable performance report.
func GenerateText(round *Round) string {
	var sb strings.Builder
	sb.WriteString(strings.Repeat("=", 80) + "\n")
	sb.WriteString("  性能测试报告\n")
	sb.WriteString(strings.Repeat("=", 80) + "\n")
	sb.WriteString(fmt.Sprintf("  业务: %s\n", round.Business))
	sb.WriteString(fmt.Sprintf("  轮次: %s\n", round.ID))
	sb.WriteString(fmt.Sprintf("  时间: %s ~ %s（耗时 %dms）\n", round.StartedAt.Format("2006-01-02 15:04:05"),
		round.FinishedAt.Format("2006-01-02 15:04:05"), round.DurationMs))
	sb.WriteString(fmt.Sprintf("  节点数: %d\n\n", len(round.Nodes)))
	healthSkips := collectHealthSkips(round)
	if len(healthSkips) > 0 {
		sb.WriteString(strings.Repeat("-", 80) + "\n")
		sb.WriteString("  健康检查跳过\n")
		sb.WriteString(strings.Repeat("-", 80) + "\n")
		for _, s := range healthSkips {
			sb.WriteString(fmt.Sprintf("\n节点 %s\n", s.node))
			sb.WriteString("  跳过测试: " + strings.Join(s.tests, ", ") + "\n")
			sb.WriteString("  原因: " + strings.Join(s.reasons, "；") + "\n")
		}
		sb.WriteString("\n")
	}
	sb.WriteString(strings.Repeat("-", 80) + "\n")
	sb.WriteString("  跨节点汇总（慢节点阈值：低于中位数 90%）\n")
	sb.WriteString(strings.Repeat("-", 80) + "\n")
	for _, s := range round.Summary {
		sb.WriteString(fmt.Sprintf("\n[%s] %s · %s\n", s.Category, s.Name, s.Component))
		sb.WriteString(fmt.Sprintf("  数据来源: %s | 节点数: %d | 有效样本数: %d | 单位: %s\n", s.DataSource, s.Nodes, s.OK, s.Unit))
		sb.WriteString(fmt.Sprintf("  均值: %.3f  中位数: %.3f  最小: %.3f  最大: %.3f  标准差: %.3f\n",
			s.Mean, s.Median, s.Min, s.Max, s.StdDev))
		if len(s.SlowNodes) > 0 {
			sb.WriteString("  慢节点: " + strings.Join(s.SlowNodes, "；") + "\n")
		} else {
			sb.WriteString("  慢节点: 无\n")
		}
	}
	sb.WriteString("\n" + strings.Repeat("-", 80) + "\n")
	sb.WriteString("  各节点明细\n")
	sb.WriteString(strings.Repeat("-", 80) + "\n")
	for _, n := range round.Nodes {
		if len(n.Devices) > 0 {
			sb.WriteString(fmt.Sprintf("\n节点 %s（devices %v）\n", n.Node, n.Devices))
		} else {
			sb.WriteString(fmt.Sprintf("\n节点 %s（device %d, peer %d）\n", n.Node, n.Device, n.PeerDevice))
		}
		if n.Error != "" {
			sb.WriteString("  错误: " + n.Error + "\n")
		}
		for _, t := range n.Tests {
			dev := ""
			if t.Device >= 0 {
				if t.ID == "hccs_cross" && t.PeerNode != "" && t.PeerDevice >= 0 {
					dev = fmt.Sprintf("%s/dev%d→%s/dev%d ", n.Node, t.Device, t.PeerNode, t.PeerDevice)
				} else if t.PeerDevice >= 0 {
					dev = fmt.Sprintf("dev%d→%d ", t.Device, t.PeerDevice)
				} else {
					dev = fmt.Sprintf("dev%d ", t.Device)
				}
			}
			dtype := ""
			if t.DType != "" {
				dtype = "[" + t.DType + "]"
			}
			if t.Status == "ok" {
				if (t.ID == "d2d_cross" || t.ID == "hccs_cross") && t.BidirectionalGBps > 0 {
					sb.WriteString(fmt.Sprintf("  - %s%-10s %-28s %8.3f %s  [%s]\n",
						dev, t.ID+"[单向]", t.Component+"（单向）", t.Value, t.Unit, t.DataSource))
					sb.WriteString(fmt.Sprintf("  - %s%-10s %-28s %8.3f %s  [%s]\n",
						dev, t.ID+"[双向]", t.Component+"（双向）", t.BidirectionalGBps, "GB/s", t.DataSource))
				} else {
					sb.WriteString(fmt.Sprintf("  - %s%-10s%s %-28s %8.3f %s  [%s]\n",
						dev, t.ID, dtype, t.Component, t.Value, t.Unit, t.DataSource))
				}
			} else {
				msg := t.Error
				if msg == "" {
					msg = t.Status
				}
				sb.WriteString(fmt.Sprintf("  - %s%-10s%s %-28s %s: %s\n", dev, t.ID, dtype, t.Component, t.Status, msg))
			}
		}
	}
	sb.WriteString("\n" + strings.Repeat("=", 80) + "\n")
	return sb.String()
}

// GenerateHTML builds the self-contained HTML analysis report.
func GenerateHTML(round *Round) string {
	var sb strings.Builder
	sb.WriteString(`<!DOCTYPE html><html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>性能测试报告</title>
<style>
:root{--bg:#f4f5f7;--card:#fff;--border:#e2e4e8;--text:#1f2328;--muted:#6b7280;--primary:#2563eb;--green:#16a34a;--amber:#d97706;--red:#dc2626}
*{box-sizing:border-box}body{margin:0;font-family:-apple-system,BlinkMacSystemFont,"Segoe UI","PingFang SC","Microsoft YaHei",sans-serif;background:var(--bg);color:var(--text)}
header{background:var(--card);border-bottom:1px solid var(--border);padding:12px 20px;display:flex;align-items:center;gap:12px}
header h1{font-size:16px;margin:0}.wrap{max-width:1280px;margin:0 auto;padding:16px 20px;display:flex;flex-direction:column;gap:16px}
.card{background:var(--card);border:1px solid var(--border);border-radius:10px}.card>h2{font-size:13px;margin:0;padding:10px 14px;border-bottom:1px solid var(--border);font-weight:600}
.body{padding:12px 14px;overflow:auto}table{width:100%;border-collapse:collapse;font-size:13px}
th,td{text-align:left;padding:7px 9px;border-bottom:1px solid var(--border);white-space:nowrap}th{color:var(--muted);font-weight:600}
.muted{color:var(--muted);font-size:12px}.ok{color:var(--green);font-weight:600}.slow{color:var(--red);font-weight:600}
.badge{display:inline-block;padding:2px 8px;border-radius:999px;font-size:12px;font-weight:600;color:#fff}
.badge.compute{background:#2563eb}.badge.network{background:#d97706}.badge.io{background:#7c3aed}
.kv{display:grid;grid-template-columns:140px 1fr;gap:6px 12px;margin:0;font-size:13px}.kv dt{color:var(--muted)}
</style></head><body><header><h1>性能测试报告</h1><span class="muted">`)
	sb.WriteString(esc(round.Business))
	sb.WriteString(`</span></header><div class="wrap">`)
	sb.WriteString(`<div class="card"><h2>轮次信息</h2><div class="body"><dl class="kv">`)
	sb.WriteString(fmt.Sprintf(`<dt>业务</dt><dd>%s</dd><dt>轮次</dt><dd>%s</dd><dt>开始时间</dt><dd>%s</dd><dt>结束时间</dt><dd>%s</dd><dt>耗时</dt><dd>%dms</dd><dt>节点数</dt><dd>%d</dd>`,
		esc(round.Business), esc(round.ID), esc(round.StartedAt.Format("2006-01-02 15:04:05")),
		esc(round.FinishedAt.Format("2006-01-02 15:04:05")), round.DurationMs, len(round.Nodes)))
	sb.WriteString(`</dl></div></div>`)
	healthSkips := collectHealthSkips(round)
	if len(healthSkips) > 0 {
		sb.WriteString(`<div class="card"><h2>健康检查跳过</h2><div class="body"><table><thead><tr><th>节点</th><th>跳过测试</th><th>原因</th></tr></thead><tbody>`)
		for _, s := range healthSkips {
			sb.WriteString(fmt.Sprintf(`<tr><td><b>%s</b></td><td>%s</td><td class="muted">%s</td></tr>`,
				esc(s.node), esc(strings.Join(s.tests, ", ")), esc(strings.Join(s.reasons, "；"))))
		}
		sb.WriteString(`</tbody></table></div></div>`)
	}
	sb.WriteString(`<div class="card"><h2>跨节点汇总</h2><div class="body"><table><thead><tr>
<th>类别</th><th>测试</th><th>部件</th><th>数据来源</th><th>节点数</th><th>有效样本数</th><th>均值</th><th>中位数</th><th>最小</th><th>最大</th><th>标准差</th><th>慢节点</th>
</tr></thead><tbody>`)
	for _, s := range round.Summary {
		slow := "无"
		if len(s.SlowNodes) > 0 {
			slow = `<span class="slow">` + esc(strings.Join(s.SlowNodes, "；")) + `</span>`
		}
		sb.WriteString(fmt.Sprintf(`<tr><td>%s</td><td><b>%s</b></td><td>%s</td><td>%s</td><td>%d</td><td>%d</td><td>%.3f</td><td>%.3f</td><td>%.3f</td><td>%.3f</td><td>%.3f</td><td>%s</td></tr>`,
			esc(s.Category), esc(s.Name), esc(s.Component), esc(s.DataSource), s.Nodes, s.OK,
			s.Mean, s.Median, s.Min, s.Max, s.StdDev, slow))
	}
	sb.WriteString(`</tbody></table></div></div>`)

	// Per-test detail sections (columns tailored per test; RoCE has Node A/B).
	type detailRow struct {
		node string
		t    TestResult
	}
	byID := map[string][]detailRow{}
	order := []string{}
	for _, n := range round.Nodes {
		for _, t := range n.Tests {
			if _, ok := byID[t.ID]; !ok {
				order = append(order, t.ID)
			}
			byID[t.ID] = append(byID[t.ID], detailRow{n.Node, t})
		}
	}
	ordered := []string{}
	seen := map[string]bool{}
	for _, def := range Catalog {
		if _, ok := byID[def.ID]; ok {
			ordered = append(ordered, def.ID)
			seen[def.ID] = true
		}
	}
	for _, id := range order {
		if !seen[id] {
			ordered = append(ordered, id)
		}
	}
	statusCell := func(t TestResult) string {
		if t.Status == "ok" {
			return `<span class="ok">ok</span>`
		}
		msg := t.Error
		if msg == "" {
			msg = t.Status
		}
		return fmt.Sprintf(`<span class="muted">%s: %s</span>`, esc(t.Status), esc(msg))
	}
	devCell := func(dev int) string {
		if dev < 0 {
			return "—"
		}
		return fmt.Sprintf("%d", dev)
	}
	nodeCell := func(node string) string {
		if node == "" {
			return "—"
		}
		return esc(node)
	}
	valCell := func(t TestResult) string {
		if t.Status != "ok" {
			return "—"
		}
		return fmt.Sprintf(`<b>%.3f</b> %s`, t.Value, esc(t.Unit))
	}
	bidirCell := func(t TestResult) string {
		if t.Status != "ok" || t.BidirectionalGBps <= 0 {
			return "—"
		}
		return fmt.Sprintf(`<b>%.3f</b> GB/s`, t.BidirectionalGBps)
	}
	dtypeCell := func(t TestResult) string {
		if t.DType == "" {
			return "—"
		}
		return esc(t.DType)
	}
	sb.WriteString(`<div class="card"><h2>节点/Device 明细</h2><div class="body">`)
	if len(ordered) == 0 {
		sb.WriteString(`<div class="muted">暂无明细</div>`)
	}
	for _, id := range ordered {
		rows := byID[id]
		def, _ := TestByID(id)
		title := def.Name
		if title == "" {
			title = id
		}
		if def.Component != "" {
			title += " · " + def.Component
		}
		sb.WriteString(fmt.Sprintf(`<h3 style="margin:14px 0 6px;font-size:13px">%s</h3><table><thead><tr>`, esc(title)))
		switch id {
		case "matmul":
			sb.WriteString(`<th>节点</th><th>device</th><th>dtype</th><th>算力（TFLOPS）</th><th>数据来源</th><th>状态</th></tr></thead><tbody>`)
			for _, r := range rows {
				t := r.t
				sb.WriteString(fmt.Sprintf(`<tr><td><b>%s</b></td><td>%s</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td></tr>`,
					esc(r.node), devCell(t.Device), dtypeCell(t), valCell(t), esc(t.DataSource), statusCell(t)))
			}
		case "sin":
			sb.WriteString(`<th>节点</th><th>device</th><th>dtype</th><th>吞吐（Gelem/s）</th><th>数据来源</th><th>状态</th></tr></thead><tbody>`)
			for _, r := range rows {
				t := r.t
				sb.WriteString(fmt.Sprintf(`<tr><td><b>%s</b></td><td>%s</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td></tr>`,
					esc(r.node), devCell(t.Device), dtypeCell(t), valCell(t), esc(t.DataSource), statusCell(t)))
			}
		case "roce":
			sb.WriteString(`<th>源节点</th><th>源device</th><th>目的节点</th><th>目的device</th><th>带宽（GB/s）</th><th>数据来源</th><th>状态</th></tr></thead><tbody>`)
			for _, r := range rows {
				t := r.t
				sb.WriteString(fmt.Sprintf(`<tr><td><b>%s</b></td><td>%s</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td></tr>`,
					esc(r.node), devCell(t.Device), nodeCell(t.PeerNode), devCell(t.PeerDevice),
					valCell(t), esc(t.DataSource), statusCell(t)))
			}
		case "d2d_cross":
			sb.WriteString(`<h4 style="margin:10px 0 4px;font-size:12px;color:#6b7280">单向带宽</h4><table><thead><tr><th>节点</th><th>源device</th><th>目的device</th><th>单向带宽（GB/s）</th><th>数据来源</th><th>状态</th></tr></thead><tbody>`)
			for _, r := range rows {
				t := r.t
				sb.WriteString(fmt.Sprintf(`<tr><td><b>%s</b></td><td>%s</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td></tr>`,
					esc(r.node), devCell(t.Device), devCell(t.PeerDevice), valCell(t), esc(t.DataSource), statusCell(t)))
			}
			sb.WriteString(`</tbody></table><h4 style="margin:12px 0 4px;font-size:12px;color:#6b7280">双向带宽</h4><table><thead><tr><th>节点</th><th>源device</th><th>目的device</th><th>双向带宽（GB/s）</th><th>数据来源</th><th>状态</th></tr></thead><tbody>`)
			for _, r := range rows {
				t := r.t
				sb.WriteString(fmt.Sprintf(`<tr><td><b>%s</b></td><td>%s</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td></tr>`,
					esc(r.node), devCell(t.Device), devCell(t.PeerDevice), bidirCell(t), esc(t.DataSource), statusCell(t)))
			}
		case "hccs_cross":
			sb.WriteString(`<h4 style="margin:10px 0 4px;font-size:12px;color:#6b7280">单向带宽</h4><table><thead><tr><th>源节点</th><th>源device</th><th>目的节点</th><th>目的device</th><th>单向带宽（GB/s）</th><th>数据来源</th><th>状态</th></tr></thead><tbody>`)
			for _, r := range rows {
				t := r.t
				sb.WriteString(fmt.Sprintf(`<tr><td><b>%s</b></td><td>%s</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td></tr>`,
					esc(r.node), devCell(t.Device), nodeCell(t.PeerNode), devCell(t.PeerDevice), valCell(t), esc(t.DataSource), statusCell(t)))
			}
			sb.WriteString(`</tbody></table><h4 style="margin:12px 0 4px;font-size:12px;color:#6b7280">双向带宽</h4><table><thead><tr><th>源节点</th><th>源device</th><th>目的节点</th><th>目的device</th><th>双向带宽（GB/s）</th><th>数据来源</th><th>状态</th></tr></thead><tbody>`)
			for _, r := range rows {
				t := r.t
				sb.WriteString(fmt.Sprintf(`<tr><td><b>%s</b></td><td>%s</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td></tr>`,
					esc(r.node), devCell(t.Device), nodeCell(t.PeerNode), devCell(t.PeerDevice), bidirCell(t), esc(t.DataSource), statusCell(t)))
			}
		case "h2d", "d2h", "d2d_same":
			sb.WriteString(`<th>节点</th><th>device</th><th>带宽（GB/s）</th><th>数据来源</th><th>状态</th></tr></thead><tbody>`)
			for _, r := range rows {
				t := r.t
				sb.WriteString(fmt.Sprintf(`<tr><td><b>%s</b></td><td>%s</td><td>%s</td><td>%s</td><td>%s</td></tr>`,
					esc(r.node), devCell(t.Device), valCell(t), esc(t.DataSource), statusCell(t)))
			}
		default:
			sb.WriteString(`<th>节点</th><th>device</th><th>peer</th><th>测试</th><th>dtype</th><th>部件</th><th>数值</th><th>数据来源</th><th>状态</th></tr></thead><tbody>`)
			for _, r := range rows {
				t := r.t
				sb.WriteString(fmt.Sprintf(`<tr><td><b>%s</b></td><td>%s</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td><td>%s</td></tr>`,
					esc(r.node), devCell(t.Device), devCell(t.PeerDevice), esc(t.Name), dtypeCell(t),
					esc(t.Component), valCell(t), esc(t.DataSource), statusCell(t)))
			}
		}
		sb.WriteString(`</tbody></table>`)
	}
	sb.WriteString(`</div></div>`)

	// Catalog reference.
	sb.WriteString(`<div class="card"><h2>测试方法说明</h2><div class="body"><table><thead><tr><th>类别</th><th>压测算子/方法</th><th>要压测的部件</th><th>数据来源</th><th>说明</th></tr></thead><tbody>`)
	for _, def := range Catalog {
		sb.WriteString(fmt.Sprintf(`<tr><td>%s</td><td><b>%s</b></td><td>%s</td><td>%s</td><td class="muted">%s</td></tr>`,
			esc(def.Category), esc(def.Name), esc(def.Component), esc(def.DataSource), esc(def.Description)))
	}
	sb.WriteString(`</tbody></table></div></div>`)
	sb.WriteString(fmt.Sprintf(`<div class="muted" style="padding:0 4px 20px">生成时间: %s</div>`,
		time.Now().Format("2006-01-02 15:04:05")))
	sb.WriteString(`</div></body></html>`)
	return sb.String()
}
