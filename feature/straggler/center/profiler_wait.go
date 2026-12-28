package center

import (
	"fmt"
	"path/filepath"
	"strings"
	"time"
)

// profilerTargetFailureLabel formats one failed target with the daemon-reported
// status/stage/reason/error so the console shows why collection failed.
func profilerTargetFailureLabel(st *ProfilerTargetState) string {
	if st == nil {
		return ""
	}
	label := st.NodeAddr + "/" + st.Container
	var parts []string
	if st.Status != "" {
		parts = append(parts, "status="+st.Status)
	}
	if st.Stage != "" {
		parts = append(parts, "stage="+st.Stage)
	}
	if st.Reason != "" {
		parts = append(parts, "reason="+st.Reason)
	}
	if st.Error != "" {
		parts = append(parts, "error="+st.Error)
	}
	if len(parts) == 0 {
		return label
	}
	return label + " (" + strings.Join(parts, ", ") + ")"
}

func (c *Center) waitProfilerTargetRound(b *Business, round *ProfilerRound, triggerAt time.Time, timeoutSec, iterations int) {
	deadline := time.Now().Add(time.Duration(timeoutSec) * time.Second)
	for {
		c.mu.Lock()
		allTerminal := len(round.Targets) > 0
		for _, st := range round.Targets {
			if !profilerTargetTerminal(st) {
				allTerminal = false
				break
			}
		}
		c.mu.Unlock()
		if allTerminal || !time.Now().Before(deadline) {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}

	var allOK bool
	var missing, failed, failedDetails []string
	c.mu.Lock()
	allOK = len(round.Targets) > 0
	for _, st := range round.Targets {
		if st.Status == "ok" && st.Uploaded {
			continue
		}
		allOK = false
		label := st.NodeAddr + "/" + st.Container
		if st.Status == "" || st.Status == "pending" || st.Status == "uploaded" {
			missing = append(missing, label)
		} else {
			failed = append(failed, label)
			failedDetails = append(failedDetails, profilerTargetFailureLabel(st))
		}
	}
	c.mu.Unlock()

	durationMs := time.Since(triggerAt).Milliseconds()
	var err error
	if allOK {
		err = c.detectProfilerRound(b, round, triggerAt, iterations)
	} else {
		reportedFailed := failed
		if len(failedDetails) > 0 {
			reportedFailed = failedDetails
		}
		err = fmt.Errorf("profiler round incomplete: failed=%v missing=%v", reportedFailed, missing)
	}

	c.mu.Lock()
	now := time.Now()
	b.triggering = false
	if err != nil {
		b.CyclesFailed++
		c.writeFailedCycle(b, triggerAt, durationMs, b.lastTriggerReason, err.Error(), iterations, roundMeta{
			ReportedDaemons: len(round.Targets) - len(missing),
			FailedDaemons:   failed,
			MissingDaemons:  missing,
			Partial:         len(failed)+len(missing) > 0,
		})
		c.logf("business %s: profiler target round failed: %v", b.Name, err)
	} else {
		b.CyclesTotal++
	}
	if b.NextTrigger.IsZero() || b.NextTrigger.Before(now) {
		b.NextTrigger = triggerAt.Add(c.businessInterval(b))
	}
	c.save()
	c.mu.Unlock()
	if b.progress != nil {
		if err != nil {
			b.progress.step("本轮失败: %v", err)
		} else {
			b.progress.step("本轮完成")
		}
		b.progress.finish()
		// Persist the completed round's stage log alongside cycle.json so
		// selecting this history row can still load its progress by ts.
		_ = b.progress.save(filepath.Join(c.cfg.DataDir, b.Name, triggerAt.Format("20060102-150405"), "progress.json"))
	}
}
