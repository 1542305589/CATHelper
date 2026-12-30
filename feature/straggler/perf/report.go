package perf

import (
	"fmt"
	"html"
	"math"
	"sort"
	"strings"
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
		baseID := strings.TrimSuffix(id, "_bidir")
		def, _ := TestByID(id)
		if def.ID == "" {
			if baseDef, ok := TestByID(baseID); ok {
				def = baseDef
			}
		}
		name := operatorName(baseID, def.Name)
		category := def.Category
		component := def.Component
		description := def.Description
		switch id {
		case "d2d_cross":
			component = "HCCS 带宽（机内）·单向"
		case "d2d_cross_bidir":
			category = "IO类"
			component = "HCCS 带宽（机内）·双向"
			description = def.Description + "（双向）"
		case "hccs_cross":
			component = "HCCS 带宽（跨机）· 单向"
		case "hccs_cross_bidir":
			category = "网络类"
			component = "HCCS 带宽（跨机）· 双向"
			description = def.Description + "（双向）"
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
			Note:   description,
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

func operatorName(id, fallback string) string {
	switch id {
	case "matmul":
		return "aclnnMatmul"
	case "sin":
		return "aclnnSin"
	case "roce":
		return "hccn_tool roce_test"
	case "hccs_cross":
		return "rtIpc+aclrtMemcpyAsync"
	case "h2d", "d2h", "d2d_cross":
		return "aclrtMemcpyAsync"
	case "d2d_same":
		return "d2d_hbm_read_bw"
	}
	if fallback != "" {
		return fallback
	}
	return id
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
		if n.SkipReason != "" {
			sb.WriteString("  跳过原因: " + n.SkipReason + "\n")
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
