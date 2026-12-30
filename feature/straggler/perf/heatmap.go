package perf

import (
	"fmt"
	"math"
	"net"
	"sort"
	"strconv"
	"strings"
)

// nodeHost strips the ":port" suffix from a daemon address while leaving bare
// IPs/hostnames intact.
func nodeHost(node string) string {
	node = strings.TrimSpace(node)
	if node == "" {
		return ""
	}
	if host, _, err := net.SplitHostPort(node); err == nil {
		return host
	}
	return node
}

type heatStats struct {
	median   float64
	maxRatio float64
	count    int
}

type heatKey struct {
	row string
	col string
}

type hmAxis struct {
	key   string
	label string
	group string
}

type heatCell struct {
	value    float64
	hasValue bool
	tip      string
}

func summaryMetricValue(t TestResult, base string, bidir bool) float64 {
	if bidir {
		return t.BidirectionalGBps
	}
	return t.Value
}

func summaryValues(round *Round, id string) []float64 {
	base := strings.TrimSuffix(id, "_bidir")
	bidir := strings.HasSuffix(id, "_bidir")
	vals := make([]float64, 0)
	for _, n := range round.Nodes {
		for _, t := range n.Tests {
			if t.ID != base || t.Status != "ok" {
				continue
			}
			v := summaryMetricValue(t, base, bidir)
			if v > 0 {
				vals = append(vals, v)
			}
		}
	}
	return vals
}

func heatStatsFor(round *Round, s Summary) heatStats {
	vals := summaryValues(round, s.ID)
	median := 0.0
	if len(vals) > 0 {
		sort.Float64s(vals)
		median = medianSorted(vals)
	}
	if median <= 0 && s.Median > 0 {
		median = s.Median
	}
	maxRatio := 1.0
	if median > 0 {
		maxRatio = 1.0
		for _, v := range vals {
			r := v / median
			if r > maxRatio {
				maxRatio = r
			}
		}
	}
	return heatStats{median: median, maxRatio: maxRatio, count: len(vals)}
}

// heatColor returns an inline style and whether the cell is a slow node.
// Slow cells are orange and get darker as they fall further below the median;
// non-slow cells are light blue and get deeper blue as they rise above it.
func heatColor(val float64, st heatStats) (string, bool) {
	ratio := 1.0
	if st.median > 0 {
		ratio = val / st.median
	}
	slow := st.count > 1 && st.median > 0 && ratio < slowNodeRatio
	var hue, sat, light float64
	if slow {
		t := (slowNodeRatio - ratio) / slowNodeRatio
		if t < 0 {
			t = 0
		}
		if t > 1 {
			t = 1
		}
		hue, sat = 28, 88
		light = 72 - 42*math.Sqrt(t)
	} else {
		hue, sat = 210, 75
		t := 0.0
		if st.maxRatio > 1.0 && ratio > 1.0 {
			t = (ratio - 1.0) / (st.maxRatio - 1.0)
		}
		if t < 0 {
			t = 0
		}
		if t > 1 {
			t = 1
		}
		light = 88 - 48*t
	}
	text := "#1f2329"
	if light < 55 {
		text = "#ffffff"
	}
	return fmt.Sprintf("background:hsl(%.0f %.0f%% %.0f%%);color:%s", hue, sat, light, text), slow
}

func fmtHeatValue(v float64) string {
	av := math.Abs(v)
	switch {
	case av >= 1000:
		return fmt.Sprintf("%.0f", v)
	case av >= 100:
		return fmt.Sprintf("%.1f", v)
	default:
		return fmt.Sprintf("%.2f", v)
	}
}

func escAttr(s string) string {
	return strings.ReplaceAll(esc(s), "\n", "&#10;")
}

func renderHeatTable(corner string, rows, cols []hmAxis, cells map[heatKey]heatCell, st heatStats) string {
	var sb strings.Builder
	sb.WriteString(`<table class="hm-table"><thead>`)
	grouped := false
	for _, c := range cols {
		if c.group != "" {
			grouped = true
			break
		}
	}
	if grouped {
		sb.WriteString(`<tr><th class="hm-corner" rowspan="2">` + esc(corner) + `</th>`)
		for i := 0; i < len(cols); {
			j := i + 1
			for j < len(cols) && cols[j].group == cols[i].group {
				j++
			}
			sb.WriteString(fmt.Sprintf(`<th class="hm-group" colspan="%d">%s</th>`, j-i, esc(cols[i].group)))
			i = j
		}
		sb.WriteString(`</tr><tr>`)
		for _, c := range cols {
			sb.WriteString(`<th class="hm-col">` + esc(c.label) + `</th>`)
		}
		sb.WriteString(`</tr>`)
	} else {
		sb.WriteString(`<tr><th class="hm-corner">`)
		sb.WriteString(esc(corner))
		sb.WriteString(`</th>`)
		for _, c := range cols {
			sb.WriteString(`<th class="hm-col">` + esc(c.label) + `</th>`)
		}
		sb.WriteString(`</tr>`)
	}
	sb.WriteString(`</thead><tbody>`)
	for _, r := range rows {
		sb.WriteString(`<tr><th class="hm-row">` + esc(r.label) + `</th>`)
		for _, c := range cols {
			cell, ok := cells[heatKey{row: r.key, col: c.key}]
			if ok && cell.hasValue {
				style, slow := heatColor(cell.value, st)
				tip := cell.tip
				if slow && st.median > 0 {
					tip += fmt.Sprintf("\n慢节点（%.2f×中位数）", cell.value/st.median)
				}
				sb.WriteString(fmt.Sprintf(`<td class="hm-td"><div class="hm-cell" style="%s" data-tip="%s">%s</div></td>`,
					style, escAttr(tip), esc(fmtHeatValue(cell.value))))
			} else {
				tip := "无数据"
				if ok && cell.tip != "" {
					tip = cell.tip
				}
				sb.WriteString(fmt.Sprintf(`<td class="hm-td"><div class="hm-cell empty" data-tip="%s">—</div></td>`, escAttr(tip)))
			}
		}
		sb.WriteString(`</tr>`)
	}
	sb.WriteString(`</tbody></table>`)
	return sb.String()
}

func heatBlockHeader(s Summary) string {
	title := s.Name
	if s.Component != "" {
		title += " · " + s.Component
	}
	meta := s.Category
	if s.Unit != "" {
		if meta != "" {
			meta += " · "
		}
		meta += "单位：" + s.Unit
	}
	return fmt.Sprintf(`<div class="hm-head"><h3>%s</h3><span class="hm-sub">%s</span></div>`,
		esc(title), esc(meta))
}

func skippedCellTip(prefix, raw, status string) string {
	if status != "skipped" {
		msg := raw
		if msg == "" {
			msg = status
		}
		return fmt.Sprintf("%s\n状态：%s", prefix, msg)
	}
	healthSkip := false
	reasons := make([]string, 0)
	if raw != "" && raw != status {
		s := strings.TrimSpace(raw)
		if strings.Contains(strings.ToLower(s), "health:") {
			healthSkip = true
		}
		strip := func(v string) string {
			v = strings.TrimSpace(v)
			for {
				lv := strings.ToLower(v)
				switch {
				case strings.HasPrefix(lv, "health:"):
					v = strings.TrimSpace(v[len("health:"):])
				case strings.HasPrefix(lv, "skip "):
					idx := strings.Index(v, ":")
					if idx < 0 {
						return v
					}
					v = strings.TrimSpace(v[idx+1:])
				default:
					return v
				}
			}
		}
		seen := map[string]bool{}
		for _, part := range strings.Split(s, ";") {
			part = strip(part)
			if part == "" || seen[part] {
				continue
			}
			seen[part] = true
			reasons = append(reasons, part)
		}
	}
	header := "已跳过"
	if healthSkip {
		header += " · 健康检查"
	}
	lines := []string{prefix, header}
	if len(reasons) > 0 {
		lines = append(lines, "原因：")
		for _, r := range reasons {
			lines = append(lines, "• "+r)
		}
	}
	return strings.Join(lines, "\n")
}

func singleHeatmap(round *Round, s Summary, st heatStats) string {
	base := strings.TrimSuffix(s.ID, "_bidir")
	rows := make([]hmAxis, 0, len(round.Nodes))
	seenRows := map[string]bool{}
	for _, n := range round.Nodes {
		key := n.Node
		if key == "" {
			continue
		}
		if seenRows[key] {
			continue
		}
		seenRows[key] = true
		rows = append(rows, hmAxis{key: key, label: nodeHost(key)})
	}
	if len(rows) == 0 {
		return ""
	}
	devSet := map[int]bool{}
	for _, n := range round.Nodes {
		for _, d := range n.Devices {
			if d >= 0 {
				devSet[d] = true
			}
		}
		if n.Device >= 0 {
			devSet[n.Device] = true
		}
		for _, t := range n.Tests {
			if t.ID == base && t.Device >= 0 {
				devSet[t.Device] = true
			}
		}
	}
	devices := make([]int, 0, len(devSet))
	for d := range devSet {
		devices = append(devices, d)
	}
	sort.Ints(devices)
	cols := make([]hmAxis, 0, len(devices))
	for _, d := range devices {
		cols = append(cols, hmAxis{key: strconv.Itoa(d), label: fmt.Sprintf("dev%d", d)})
	}
	if len(cols) == 0 {
		cols = append(cols, hmAxis{key: "-", label: "—"})
	}
	cells := map[heatKey]heatCell{}
	nodeErr := map[string]string{}
	for _, n := range round.Nodes {
		if n.Error != "" {
			nodeErr[n.Node] = n.Error
		}
		for _, t := range n.Tests {
			if t.ID != base {
				continue
			}
			if t.Device < 0 {
				if nodeErr[n.Node] == "" {
					if t.Error != "" {
						nodeErr[n.Node] = t.Error
					} else if t.Status != "" && t.Status != "ok" {
						nodeErr[n.Node] = t.Status
					}
				}
				continue
			}
			key := heatKey{row: n.Node, col: strconv.Itoa(t.Device)}
			if t.Status == "ok" && t.Value > 0 {
				tip := fmt.Sprintf("节点 %s · device %d\n值：%.3f %s",
					nodeHost(n.Node), t.Device, t.Value, s.Unit)
				cells[key] = heatCell{value: t.Value, hasValue: true, tip: tip}
			} else {
				msg := t.Error
				if msg == "" {
					msg = t.Status
				}
				prefix := fmt.Sprintf("节点 %s · device %d", nodeHost(n.Node), t.Device)
				cells[key] = heatCell{tip: skippedCellTip(prefix, msg, t.Status)}
			}
		}
	}
	for _, r := range rows {
		for _, c := range cols {
			key := heatKey{row: r.key, col: c.key}
			if _, ok := cells[key]; ok {
				continue
			}
			tip := "无数据"
			if msg := nodeErr[r.key]; msg != "" {
				tip = "状态：" + msg
			}
			cells[key] = heatCell{tip: tip}
		}
	}
	corner := "节点 \\ device"
	table := renderHeatTable(corner, rows, cols, cells, st)
	return `<section class="hm-block">` + heatBlockHeader(s) + `<div class="hm-scroll">` + table + `</div></section>`
}

func pairHeatmaps(round *Round, s Summary, st heatStats) string {
	base := strings.TrimSuffix(s.ID, "_bidir")
	bidir := strings.HasSuffix(s.ID, "_bidir")

	type nodeGroup struct {
		nodeKey string
		tests   []TestResult
	}
	groups := make([]*nodeGroup, 0)
	groupIdx := map[string]int{}
	for _, n := range round.Nodes {
		for _, t := range n.Tests {
			if t.ID != base {
				continue
			}
			i, ok := groupIdx[n.Node]
			if !ok {
				i = len(groups)
				groupIdx[n.Node] = i
				groups = append(groups, &nodeGroup{nodeKey: n.Node})
			}
			groups[i].tests = append(groups[i].tests, t)
		}
	}
	var matrices []string
	for _, g := range groups {
		devSet := map[int]bool{}
		peerKeys := map[string]bool{}
		peerDevByHost := map[string]map[int]bool{}
		cells := map[heatKey]heatCell{}
		for _, t := range g.tests {
			if t.Device < 0 {
				continue
			}
			srcDev := t.Device
			devSet[srcDev] = true
			var peerKey, peerTip string
			if base == "d2d_cross" {
				if t.PeerDevice < 0 {
					continue
				}
				peerKey = fmt.Sprintf("dev%d", t.PeerDevice)
				peerTip = fmt.Sprintf("对端 device %d", t.PeerDevice)
				peerKeys[peerKey] = true
			} else {
				if t.PeerNode == "" || t.PeerDevice < 0 {
					continue
				}
				peerHost := nodeHost(t.PeerNode)
				peerKey = fmt.Sprintf("%s/dev%d", peerHost, t.PeerDevice)
				peerTip = fmt.Sprintf("对端节点 %s/device %d", peerHost, t.PeerDevice)
				if peerDevByHost[peerHost] == nil {
					peerDevByHost[peerHost] = map[int]bool{}
				}
				peerDevByHost[peerHost][t.PeerDevice] = true
			}
			key := heatKey{row: fmt.Sprintf("dev%d", srcDev), col: peerKey}
			val := summaryMetricValue(t, base, bidir)
			if t.Status == "ok" && val > 0 {
				var tip string
				if base == "d2d_cross" {
					tip = fmt.Sprintf("节点 %s · 源 device %d → %s\n值：%.3f %s",
						nodeHost(g.nodeKey), srcDev, peerTip, val, s.Unit)
				} else {
					tip = fmt.Sprintf("源节点 %s/device %d → %s\n值：%.3f %s",
						nodeHost(g.nodeKey), srcDev, peerTip, val, s.Unit)
				}
				cells[key] = heatCell{value: val, hasValue: true, tip: tip}
			} else {
				msg := t.Error
				if msg == "" {
					msg = t.Status
				}
				var prefix string
				if base == "d2d_cross" {
					prefix = fmt.Sprintf("节点 %s · 源 device %d → %s",
						nodeHost(g.nodeKey), srcDev, peerTip)
				} else {
					prefix = fmt.Sprintf("源节点 %s/device %d → %s",
						nodeHost(g.nodeKey), srcDev, peerTip)
				}
				cells[key] = heatCell{tip: skippedCellTip(prefix, msg, t.Status)}
			}
		}
		devices := make([]int, 0, len(devSet))
		for d := range devSet {
			devices = append(devices, d)
		}
		sort.Ints(devices)
		rows := make([]hmAxis, 0, len(devices))
		for _, d := range devices {
			rows = append(rows, hmAxis{key: fmt.Sprintf("dev%d", d), label: fmt.Sprintf("dev%d", d)})
		}
		cols := make([]hmAxis, 0)
		if base == "d2d_cross" {
			for k := range peerKeys {
				cols = append(cols, hmAxis{key: k, label: k})
			}
			sort.Slice(cols, func(i, j int) bool { return cols[i].label < cols[j].label })
		} else {
			peerHosts := make([]string, 0, len(peerDevByHost))
			for host := range peerDevByHost {
				peerHosts = append(peerHosts, host)
			}
			sort.Strings(peerHosts)
			for _, host := range peerHosts {
				ds := make([]int, 0, len(peerDevByHost[host]))
				for d := range peerDevByHost[host] {
					ds = append(ds, d)
				}
				sort.Ints(ds)
				for _, d := range ds {
					cols = append(cols, hmAxis{
						key:   fmt.Sprintf("%s/dev%d", host, d),
						label: fmt.Sprintf("dev%d", d),
						group: host,
					})
				}
			}
		}
		if len(rows) == 0 || len(cols) == 0 {
			continue
		}
		for _, r := range rows {
			for _, c := range cols {
				key := heatKey{row: r.key, col: c.key}
				if _, ok := cells[key]; !ok {
					cells[key] = heatCell{tip: "无数据"}
				}
			}
		}
		table := renderHeatTable("源 \\ 对端", rows, cols, cells, st)
		title := "节点 " + nodeHost(g.nodeKey)
		if base != "d2d_cross" {
			title = "源节点 " + nodeHost(g.nodeKey)
		}
		matrices = append(matrices, `<div class="hm-matrix"><div class="hm-matrix-title">`+
			esc(title)+`</div>`+table+`</div>`)
	}
	if len(matrices) == 0 {
		return ""
	}
	return `<section class="hm-block">` + heatBlockHeader(s) +
		`<div class="hm-matrix-grid">` + strings.Join(matrices, "") + `</div></section>`
}

func generateHeatmapsHTML(round *Round) string {
	summaries := round.Summary
	if len(summaries) == 0 {
		summaries = Summarize(round)
	}
	var blocks []string
	for _, s := range summaries {
		st := heatStatsFor(round, s)
		base := strings.TrimSuffix(s.ID, "_bidir")
		switch base {
		case "d2d_cross", "hccs_cross", "roce":
			if html := pairHeatmaps(round, s, st); html != "" {
				blocks = append(blocks, html)
			}
		default:
			if html := singleHeatmap(round, s, st); html != "" {
				blocks = append(blocks, html)
			}
		}
	}
	if len(blocks) == 0 {
		return `<div class="muted">暂无热力图数据</div>`
	}
	return strings.Join(blocks, "")
}
