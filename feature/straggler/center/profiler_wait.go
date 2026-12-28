package center

import (
	"fmt"
	"os"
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

func (c *Center) waitProfilerTargetRound(b *Business, round *ProfilerRound, triggerAt time.Time, timeoutSec, iterations int, reschedule bool) {
	prog := b.progress
	deadline := time.Now().Add(time.Duration(timeoutSec) * time.Second)
	lastState := make(map[string]string)
	lastDone := -1
	timedOut := false
	for {
		c.mu.Lock()
		total := len(round.Targets)
		allTerminal := total > 0
		doneCount := 0
		var changes []string
		for key, st := range round.Targets {
			terminal := profilerTargetTerminal(st)
			if terminal {
				doneCount++
			} else {
				allTerminal = false
			}
			stateKey := st.Status
			if st.Uploaded {
				stateKey += "|uploaded"
			}
			if lastState[key] == stateKey {
				continue
			}
			lastState[key] = stateKey
			label := st.NodeAddr + "/" + st.Container
			switch {
			case st.Status == "ok" && st.Uploaded:
				changes = append(changes, fmt.Sprintf("目标采集完成: %s (files=%d, bytes=%d)", label, st.Files, st.Bytes))
			case st.Uploaded && (st.Status == "" || st.Status == "pending" || st.Status == "uploaded"):
				changes = append(changes, fmt.Sprintf("已上传 .db: %s (files=%d, bytes=%d)", label, st.Files, st.Bytes))
			case st.Status == "failed" || st.Status == "busy" || st.Status == "paused" || st.Status == "trigger_failed":
				changes = append(changes, fmt.Sprintf("目标采集失败: %s", profilerTargetFailureLabel(st)))
			}
		}
		c.mu.Unlock()
		if prog != nil {
			for _, msg := range changes {
				prog.step("%s", msg)
			}
			if lastDone != doneCount {
				lastDone = doneCount
				prog.step("目标完成进度: %d/%d", doneCount, total)
			}
		}
		if allTerminal {
			break
		}
		if !time.Now().Before(deadline) {
			timedOut = true
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if prog != nil && timedOut {
		prog.step("等待目标采集超时（%ds），停止等待", timeoutSec)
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
		if prog != nil {
			prog.step("全部目标采集完成，开始解析合并 .db 并检测 ...")
		}
		err = c.detectProfilerRound(b, round, triggerAt, iterations)
	} else {
		reportedFailed := failed
		if len(failedDetails) > 0 {
			reportedFailed = failedDetails
		}
		err = fmt.Errorf("profiler round incomplete: failed=%v missing=%v", reportedFailed, missing)
	}
	if err != nil {
		// Partial uploads from an incomplete/failed round must not accumulate.
		_ = os.RemoveAll(c.profilerRawDir(b.Name, round.Token))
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
	if reschedule || b.NextTrigger.IsZero() || b.NextTrigger.Before(now) {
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
