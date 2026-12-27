package daemon

import "testing"

func TestNodeMatchStatePersistsAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	d1 := New(Config{StateDir: dir}, nil)
	if err := d1.Match("http://center:8080", "secret", "biz", "node-1", 0); err != nil {
		t.Fatalf("Match: %v", err)
	}
	d2 := New(Config{StateDir: dir}, nil)
	if !d2.IsManaged() || !d2.KeyMatches("secret") {
		t.Fatalf("loaded node state not managed with persisted key")
	}
	d2.Unmatch()
	d3 := New(Config{StateDir: dir}, nil)
	if d3.IsManaged() {
		t.Fatalf("node state should be removed after Unmatch")
	}
}
