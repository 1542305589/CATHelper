package center

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/config"
	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/profiling/dataparse"
	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/profiling/detector"
	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/report"
	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/utils"
)

func findProfilerDBs(root string) []string {
	var out []string
	_ = filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil || info == nil || info.IsDir() {
			return nil
		}
		name := info.Name()
		if strings.HasPrefix(name, "ascend_pytorch_profiler_") && strings.HasSuffix(name, ".db") {
			out = append(out, path)
		}
		return nil
	})
	return out
}

func (c *Center) detectProfilerRound(b *Business, round *ProfilerRound, startedAt time.Time, iterations int) error {
	c.detectMu.Lock()
	defer c.detectMu.Unlock()

	rawDir := c.profilerRawDir(b.Name, round.Token)
	// Always delete this round's raw upload tree after detection, success or
	// failure, so failed rounds do not accumulate .db files.
	defer os.RemoveAll(rawDir)
	dbFiles := findProfilerDBs(rawDir)
	if len(dbFiles) == 0 {
		return fmt.Errorf("no .db files uploaded for round %s", round.Token)
	}
	if b.progress != nil {
		b.progress.step("开始解析 profiler .db（%d 个文件）", len(dbFiles))
	}
	dataparse.ResetFileWriteOnce()
	if err := dataparse.StartProcess(dbFiles, rawDir); err != nil {
		return fmt.Errorf("parse profiler db: %w", err)
	}
	if b.progress != nil {
		b.progress.step("profiler .db 解析完成，开始检测慢节点 ...")
	}
	if err := dataparse.BackfillSlowDomainBandwidth(rawDir); err != nil {
		c.logf("business %s round %s backfill slow-domain bandwidth: %v", b.Name, round.Token, err)
	}
	config.FilePath = rawDir
	config.Apply(b.Thresholds)
	parallels, validRanks := detector.GetCurDetectionInfo(rawDir)
	if len(validRanks) == 0 {
		return fmt.Errorf("no valid ranks in uploaded profiler data")
	}
	stepData := detector.GetCurJobLastStepData(validRanks)
	result := detector.DelimitDetection(stepData, parallels, validRanks)
	status := detector.CategoryStatus(stepData, parallels, validRanks)
	if detector.AllNoData(status) {
		return fmt.Errorf("no valid profiler data (no_data)")
	}
	nodeOut, err := utils.BuildNodeResult(result, parallels, nil, status)
	if err != nil {
		return fmt.Errorf("build node result: %w", err)
	}
	var sources []string
	c.mu.Lock()
	for _, st := range round.Targets {
		sources = append(sources, st.NodeAddr+"/"+st.Container)
	}
	c.mu.Unlock()
	reportText := report.GenerateReport(stepData, parallels, validRanks, result, strings.Join(sources, ","))
	summary := map[string]int{
		"cal":  len(result["cal"]),
		"comm": len(result["comm"]),
		"cpu":  len(result["cpu"]),
	}
	if b.progress != nil {
		b.progress.step("检测完成: 慢计算 %d / 慢通信 %d / 慢CPU %d", summary["cal"], summary["comm"], summary["cpu"])
	}
	dirRel := startedAt.Format("20060102-150405")
	if err := c.writeBusinessResult(b, dirRel, nodeOut, reportText, nil, summary, status, iterations,
		roundMeta{ReportedDaemons: len(round.Targets)}, startedAt, time.Since(startedAt).Milliseconds(), len(validRanks)); err != nil {
		return fmt.Errorf("store result: %w", err)
	}
	c.logf("business %s: profiler round %s detection done (%d ranks, %d cal anomalies)", b.Name, round.Token, len(validRanks), len(result["cal"]))
	return nil
}
