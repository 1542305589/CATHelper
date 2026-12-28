package center

import "testing"

func TestPerfHealthyDaemonsResolvesBusinessTargets(t *testing.T) {
	node := &Daemon{IP: "10.0.0.1", Port: 15424, matchState: "healthy", healthy: true}
	offline := &Daemon{IP: "10.0.0.2", Port: 15424, matchState: "unmatched"}
	c := &Center{
		biz: map[string]*Business{
			"biz": {Name: "biz", Targets: []BusinessTarget{
				{NodeAddr: node.Addr(), Container: "worker-a"},
				{NodeAddr: node.Addr(), Container: "worker-b"},
				{NodeAddr: offline.Addr(), Container: "worker-c"},
			}},
		},
		nodes: map[string]*Daemon{
			node.Addr():    node,
			offline.Addr(): offline,
		},
	}
	got := c.perfHealthyDaemonsLocked(c.biz["biz"])
	if len(got) != 1 || got[0] != node {
		t.Fatalf("perf healthy daemons = %+v, want only healthy target node %s", got, node.Addr())
	}
}
