package center

import (
	"github.com/Computing-Availability-Tools/CATHelper/feature/straggler/perf"
)

type perfProgressNode struct {
	Node   string `json:"node"`
	Status string `json:"status"` // pending / running / done / skipped / error
	Error  string `json:"error,omitempty"`
}

type perfProgressTest struct {
	ID     string             `json:"id"`
	Name   string             `json:"name"`
	Status string             `json:"status"` // pending / running / done / skipped / error
	Nodes  []perfProgressNode `json:"nodes,omitempty"`
}

type perfRunProgress struct {
	Current   string             `json:"current,omitempty"`
	Completed int                `json:"completed"`
	Total     int                `json:"total"`
	Tests     []perfProgressTest `json:"tests"`
}

func newPerfRunProgress(tests []string, nodes []string) *perfRunProgress {
	p := &perfRunProgress{
		Total: len(tests),
		Tests: make([]perfProgressTest, 0, len(tests)),
	}
	for _, id := range tests {
		def, _ := perf.TestByID(id)
		name := def.Name
		if name == "" {
			name = id
		}
		t := perfProgressTest{ID: id, Name: name, Status: "pending"}
		for _, node := range nodes {
			t.Nodes = append(t.Nodes, perfProgressNode{Node: node, Status: "pending"})
		}
		p.Tests = append(p.Tests, t)
	}
	return p
}

func (p *perfRunProgress) findTest(id string) *perfProgressTest {
	if p == nil {
		return nil
	}
	for i := range p.Tests {
		if p.Tests[i].ID == id {
			return &p.Tests[i]
		}
	}
	return nil
}

func (p *perfRunProgress) startTest(id string) {
	t := p.findTest(id)
	if t == nil {
		return
	}
	t.Status = "running"
	for i := range t.Nodes {
		t.Nodes[i].Status = "running"
		t.Nodes[i].Error = ""
	}
	p.Current = id
}

func (p *perfRunProgress) markNode(id, node, status, errMsg string) {
	t := p.findTest(id)
	if t == nil {
		return
	}
	for i := range t.Nodes {
		if t.Nodes[i].Node == node {
			t.Nodes[i].Status = status
			t.Nodes[i].Error = errMsg
			return
		}
	}
}

func progressNodeStatus(results []perf.TestResult, id string) (string, string) {
	okCount, skipCount, errCount := 0, 0, 0
	firstErr := ""
	nodeErr := ""
	for _, r := range results {
		if r.ID == "node" {
			if r.Error != "" {
				nodeErr = r.Error
			}
			continue
		}
		if r.ID != id {
			continue
		}
		switch r.Status {
		case "ok":
			okCount++
		case "skipped", "unsupported":
			skipCount++
			if firstErr == "" && r.Error != "" {
				firstErr = r.Error
			}
		default:
			errCount++
			if firstErr == "" {
				firstErr = r.Error
				if firstErr == "" {
					firstErr = r.Status
				}
			}
		}
	}
	if okCount > 0 {
		return "done", ""
	}
	if errCount > 0 {
		if firstErr == "" {
			firstErr = "测试失败"
		}
		return "error", firstErr
	}
	if skipCount > 0 {
		if firstErr == "" {
			firstErr = "未执行"
		}
		return "skipped", firstErr
	}
	if nodeErr != "" {
		return "error", nodeErr
	}
	return "skipped", "未参与"
}

func (p *perfRunProgress) finishNode(id, node string, results []perf.TestResult) {
	if p == nil {
		return
	}
	status, errMsg := progressNodeStatus(results, id)
	p.markNode(id, node, status, errMsg)
}

func (p *perfRunProgress) finishTest(id string) {
	t := p.findTest(id)
	if t == nil {
		return
	}
	done, skipped, errCount := 0, 0, 0
	for _, n := range t.Nodes {
		switch n.Status {
		case "done":
			done++
		case "skipped":
			skipped++
		case "error":
			errCount++
		}
	}
	switch {
	case done > 0:
		t.Status = "done"
	case errCount > 0:
		t.Status = "error"
	case skipped > 0:
		t.Status = "skipped"
	default:
		t.Status = "error"
	}
	if p.Current == id {
		p.Current = ""
	}
	p.recount()
}

func (p *perfRunProgress) recount() {
	if p == nil {
		return
	}
	completed := 0
	for _, t := range p.Tests {
		if t.Status != "pending" && t.Status != "running" {
			completed++
		}
	}
	p.Completed = completed
}

func clonePerfRunState(st *perfRunState) perfRunState {
	if st == nil {
		return perfRunState{}
	}
	out := *st
	if st.Progress != nil {
		cp := *st.Progress
		cp.Tests = make([]perfProgressTest, len(st.Progress.Tests))
		for i, t := range st.Progress.Tests {
			cp.Tests[i] = t
			if len(t.Nodes) > 0 {
				cp.Tests[i].Nodes = append([]perfProgressNode(nil), t.Nodes...)
			}
		}
		out.Progress = &cp
	}
	return out
}
