package center

import (
	"fmt"
	"time"
)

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
	var missing, failed []string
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
		}
	}
	c.mu.Unlock()

	durationMs := time.Since(triggerAt).Milliseconds()
	var err error
	if allOK {
		err = c.detectProfilerRound(b, round, triggerAt, iterations)
	} else {
		err = fmt.Errorf("profiler round incomplete: failed=%v missing=%v", failed, missing)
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
	}
}
