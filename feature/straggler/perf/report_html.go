package perf

import (
	"fmt"
	"strings"
	"time"
)

// GenerateHTML builds the self-contained 压测报告 HTML.
func GenerateHTML(round *Round) string {
	var sb strings.Builder
	sb.WriteString(`<!DOCTYPE html><html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>压测报告</title>
<style>
:root{--bg:#f4f5f7;--card:#fff;--border:#e2e4e8;--text:#1f2328;--muted:#6b7280;--primary:#2563eb;--green:#16a34a;--amber:#d97706;--red:#dc2626}
*{box-sizing:border-box}body{margin:0;font-family:-apple-system,BlinkMacSystemFont,"Segoe UI","PingFang SC","Microsoft YaHei",sans-serif;background:var(--bg);color:var(--text)}
.wrap{max-width:1280px;margin:0 auto;padding:16px 20px;display:flex;flex-direction:column;gap:16px}
.card{background:var(--card);border:1px solid var(--border);border-radius:10px}.card>h2{font-size:13px;margin:0;padding:10px 14px;border-bottom:1px solid var(--border);font-weight:600}
.body{padding:12px 14px;overflow:auto}table{width:100%;border-collapse:collapse;font-size:13px}
th,td{text-align:left;padding:7px 9px;border-bottom:1px solid var(--border);white-space:nowrap}th{color:var(--muted);font-weight:600}
.muted{color:var(--muted);font-size:12px}.ok{color:var(--green);font-weight:600}.slow{color:var(--red);font-weight:600}
.kv{display:grid;grid-template-columns:140px 1fr;gap:6px 12px;margin:0;font-size:13px}.kv dt{color:var(--muted)}.kv dd{margin:0;word-break:break-word}
.note-cell{white-space:normal!important;min-width:240px;color:var(--muted);font-size:12px}
.hm-legend{display:flex;align-items:center;gap:0;margin:0 0 14px;font-size:12px;color:var(--muted)}
.hm-legend-label{font-size:12px;color:var(--muted)}
.hm-legend-label:first-child{margin-right:8px}.hm-legend-label:last-child{margin-left:8px}
.hm-sw{display:inline-block;width:28px;height:14px;border-radius:0}
.hm-sw.slow-deep{background:hsl(28 88% 30%)}.hm-sw.slow-mid{background:hsl(28 88% 48%)}.hm-sw.slow-light{background:hsl(28 88% 68%)}
.hm-sw.fast-light{background:hsl(210 75% 88%)}.hm-sw.fast-mid{background:hsl(210 75% 64%)}.hm-sw.fast-deep{background:hsl(210 75% 40%)}
.hm-block{margin:0 0 20px}.hm-block:last-child{margin-bottom:0}
.hm-head{display:flex;flex-wrap:wrap;align-items:baseline;gap:8px;margin:0 0 8px}
.hm-head h3{margin:0;font-size:13px}.hm-sub{font-size:12px;color:var(--muted)}
.hm-scroll{overflow:visible;padding-bottom:2px}
.hm-matrix-grid{display:grid;grid-template-columns:1fr;gap:14px}
.hm-matrix{border:1px solid var(--border);border-radius:8px;padding:10px;background:#fff;overflow-x:auto;overflow-y:hidden;width:100%}
.hm-matrix-title{font-size:12px;font-weight:600;margin:0 0 6px;color:var(--text)}
.hm-table{width:auto;min-width:0;border-collapse:separate;border-spacing:3px;font-size:12px}
.hm-table th,.hm-table td{border:0;padding:0;white-space:nowrap;background:transparent}
.hm-corner,.hm-col,.hm-row{color:var(--muted);font-weight:500;font-size:11px;padding:2px 4px!important}
.hm-group{text-align:center!important;color:var(--text)!important;font-weight:600!important;font-size:11px!important;padding:2px 4px!important;border-bottom:1px solid var(--border)!important}
.hm-row{text-align:right!important}.hm-col{text-align:center!important}
.hm-td{min-width:58px}
.hm-cell{min-width:58px;height:38px;border-radius:0;display:flex;align-items:center;justify-content:center;font-weight:600;font-size:12px;cursor:default;padding:0 6px;transition:filter .12s,transform .12s}
.hm-cell:hover{filter:brightness(1.05);transform:scale(1.04);position:relative;z-index:2;box-shadow:0 2px 8px rgba(15,23,42,.18)}
.hm-cell.empty{background:#f1f3f5;color:#9ca3af;font-weight:400}
.hm-tip{position:fixed;display:none;pointer-events:none;z-index:9999;background:rgba(17,24,39,.95);color:#fff;font-size:12px;line-height:1.55;padding:7px 10px;border-radius:6px;white-space:pre-line;max-width:380px;box-shadow:0 6px 20px rgba(15,23,42,.25)}
</style></head><body><div class="wrap">`)

	nodeIPs := make([]string, 0, len(round.Nodes))
	seenNodes := map[string]bool{}
	for _, n := range round.Nodes {
		ip := nodeHost(n.Node)
		if ip == "" || seenNodes[ip] {
			continue
		}
		seenNodes[ip] = true
		if n.SkipReason != "" {
			nodeIPs = append(nodeIPs, fmt.Sprintf("%s（跳过：%s）", ip, n.SkipReason))
		} else {
			nodeIPs = append(nodeIPs, ip)
		}
	}
	durationSec := float64(round.DurationMs) / 1000.0
	if round.DurationMs == 0 && !round.StartedAt.IsZero() && !round.FinishedAt.IsZero() {
		durationSec = round.FinishedAt.Sub(round.StartedAt).Seconds()
	}
	sb.WriteString(`<div class="card"><h2>基础信息</h2><div class="body"><dl class="kv">`)
	sb.WriteString(fmt.Sprintf(`<dt>开始时间</dt><dd>%s</dd><dt>结束时间</dt><dd>%s</dd><dt>耗时</dt><dd>%.1f 秒</dd><dt>节点</dt><dd>%s</dd>`,
		esc(round.StartedAt.Format("2006-01-02 15:04:05")),
		esc(round.FinishedAt.Format("2006-01-02 15:04:05")),
		durationSec, esc(strings.Join(nodeIPs, ", "))))
	sb.WriteString(`</dl></div></div>`)

	healthSkips := collectHealthSkips(round)
	if len(healthSkips) > 0 {
		sb.WriteString(`<div class="card"><h2>离线检测运行前跳过</h2><div class="body"><table><thead><tr><th>节点</th><th>跳过测试</th><th>原因</th></tr></thead><tbody>`)
		for _, s := range healthSkips {
			sb.WriteString(fmt.Sprintf(`<tr><td><b>%s</b></td><td>%s</td><td class="muted">%s</td></tr>`,
				esc(s.node), esc(strings.Join(s.tests, ", ")), esc(strings.Join(s.reasons, "；"))))
		}
		sb.WriteString(`</tbody></table></div></div>`)
	}

	summaries := round.Summary
	if len(summaries) == 0 {
		summaries = Summarize(round)
	}
	sb.WriteString(`<div class="card"><h2>跨节点汇总</h2><div class="body"><table><thead><tr>
<th>类别</th><th>算子名称</th><th>压测部件</th><th>节点数</th><th>有效样本数</th><th>均值</th><th>中位数</th><th>最小</th><th>最大</th><th>标准差</th><th>测试用例说明</th>
</tr></thead><tbody>`)
	for _, s := range summaries {
		note := s.Note
		if note == "" {
			base := strings.TrimSuffix(s.ID, "_bidir")
			if def, ok := TestByID(base); ok {
				note = def.Description
			}
		}
		sb.WriteString(fmt.Sprintf(`<tr><td>%s</td><td><b>%s</b></td><td>%s</td><td>%d</td><td>%d</td><td>%.3f</td><td>%.3f</td><td>%.3f</td><td>%.3f</td><td>%.3f</td><td class="note-cell">%s</td></tr>`,
			esc(s.Category), esc(s.Name), esc(s.Component), s.Nodes, s.OK,
			s.Mean, s.Median, s.Min, s.Max, s.StdDev, esc(note)))
	}
	sb.WriteString(`</tbody></table></div></div>`)

	sb.WriteString(`<div class="card"><h2>指标热力图</h2><div class="body">`)
	sb.WriteString(`<div class="hm-legend"><span class="hm-legend-label">数值低</span><i class="hm-sw slow-deep"></i><i class="hm-sw slow-mid"></i><i class="hm-sw slow-light"></i><i class="hm-sw fast-light"></i><i class="hm-sw fast-mid"></i><i class="hm-sw fast-deep"></i><span class="hm-legend-label">数值高</span></div>`)
	sb.WriteString(generateHeatmapsHTML(round))
	sb.WriteString(`</div></div>`)

	sb.WriteString(fmt.Sprintf(`<div class="muted" style="padding:0 4px 20px">生成时间: %s</div>`,
		time.Now().Format("2006-01-02 15:04:05")))
	sb.WriteString(`</div><div id="hmTip" class="hm-tip"></div><script>
(function(){
  var tip = document.getElementById('hmTip');
  if (!tip) return;
  function place(e) {
    var pad = 12;
    var x = e.clientX + pad, y = e.clientY + pad;
    var r = tip.getBoundingClientRect();
    if (x + r.width > window.innerWidth - 8) x = e.clientX - r.width - pad;
    if (y + r.height > window.innerHeight - 8) y = e.clientY - r.height - pad;
    tip.style.left = Math.max(8, x) + 'px';
    tip.style.top = Math.max(8, y) + 'px';
  }
  document.addEventListener('mouseover', function(e) {
    var el = e.target.closest ? e.target.closest('.hm-cell') : null;
    if (!el) return;
    tip.textContent = el.getAttribute('data-tip') || '';
    if (!tip.textContent) return;
    tip.style.display = 'block';
    place(e);
  });
  document.addEventListener('mousemove', function(e) {
    if (tip.style.display === 'block') place(e);
  });
  document.addEventListener('mouseout', function(e) {
    var el = e.target.closest ? e.target.closest('.hm-cell') : null;
    if (el) tip.style.display = 'none';
  });
})();
</script></body></html>`)
	return sb.String()
}
