package center

import (
	"strings"
	"testing"
)

func TestProfilerTargetFailureLabelIncludesDetails(t *testing.T) {
	st := &ProfilerTargetState{
		NodeAddr: "51.62.10.86:15424", Container: "qwen4-35b-a3b-tp4",
		Status: "failed", Stage: "collect", Reason: "dyno_trigger_failed", Error: "dyno commandStatus=not_effective",
	}
	got := profilerTargetFailureLabel(st)
	for _, want := range []string{
		"51.62.10.86:15424/qwen4-35b-a3b-tp4",
		"status=failed",
		"stage=collect",
		"reason=dyno_trigger_failed",
		"error=dyno commandStatus=not_effective",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("failure label %q missing %q", got, want)
		}
	}
}
