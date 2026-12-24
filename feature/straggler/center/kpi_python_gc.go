package center

import "strings"

// kpiProcessInfo is one Python GC process identity exposed to the center's
// process-selection filter and stored in kpi_process_inventory.
type kpiProcessInfo struct {
	Node string `json:"node,omitempty"`
	PID  int    `json:"pid"`
	Comm string `json:"comm,omitempty"`
}

// kpiProcessFilter is one node's selected Python GC PIDs. As with kpiFilter,
// FilterAll means every process on that node is filtered out; PIDs is the
// allowlist and an empty PIDs with FilterAll=false removes the filter.
type kpiProcessFilter struct {
	Node      string `json:"node"`
	PIDs      []int  `json:"pids"`
	FilterAll bool   `json:"filter_all,omitempty"`
}

func isPythonGCMetricName(name string) bool {
	switch name {
	case "rss", "pss", "private_dirty":
		return true
	}
	return strings.HasPrefix(name, "python_gc_")
}

// obsoletePythonGCMetricNames were replaced by the collections/delta design
// (gen1 window also moved from 5m to 10m) and are removed from the dynamic
// metric-options index / saved metric filter.
var obsoletePythonGCMetricNames = []string{
	"python_gc_gen0_1m_rate",
	"python_gc_gen1_5m_rate",
	"python_gc_gen1_5m_max_dur",
}

func isObsoletePythonGCMetricName(name string) bool {
	for _, obsolete := range obsoletePythonGCMetricNames {
		if name == obsolete {
			return true
		}
	}
	return false
}

func isPythonGCProcessMetrics(metrics map[string]float64) bool {
	for name := range metrics {
		if isPythonGCMetricName(name) {
			return true
		}
	}
	return false
}

// isVLLMBottomProcess identifies the lowest-level vLLM worker processes that
// are eligible for Python GC detection by default (e.g.
// "VLLM::Worker_DP0_TP1_EP1"). Other Python processes stay reported in raw
// data but are not selected by default.
func isVLLMBottomProcess(comm string) bool {
	return strings.HasPrefix(strings.TrimSpace(comm), "VLLM::Worker")
}

func processAllowedForNode(pid int, filter kpiProcessFilter, hasFilter bool, comms map[int]string) bool {
	if hasFilter {
		if filter.FilterAll {
			return false
		}
		if len(filter.PIDs) > 0 {
			for _, selected := range filter.PIDs {
				if selected == pid {
					return true
				}
			}
			return false
		}
	}
	comm, known := comms[pid]
	if !known || strings.TrimSpace(comm) == "" {
		// No inventory metadata (legacy rows/tests): keep the process so the
		// center still detects it; known non-vLLM processes are excluded by default.
		return true
	}
	return isVLLMBottomProcess(comm)
}

func scopedKPIValues(current map[int]map[string]float64, metric string) map[int]map[string]float64 {
	wantProcess := isPythonGCMetricName(metric)
	out := make(map[int]map[string]float64)
	for device, metrics := range current {
		if isPythonGCProcessMetrics(metrics) == wantProcess {
			out[device] = metrics
		}
	}
	return out
}

func allZeroKPIValues(values map[int]float64) bool {
	if len(values) == 0 {
		return false
	}
	for _, value := range values {
		if value != 0 {
			return false
		}
	}
	return true
}
