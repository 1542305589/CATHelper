package daemon

import "testing"

func TestDaemonRejectsMatchToDifferentBusinessOnSameCenter(t *testing.T) {
	d := New(Config{}, nil)
	if err := d.Match("http://center:8080", "key1", "biz1", "1.2.3.4:8080", 0); err != nil {
		t.Fatalf("first Match: %v", err)
	}
	if err := d.Match("http://center:8080", "key2", "biz2", "1.2.3.4:8080", 0); err == nil {
		t.Fatal("second Match for a different business on same center should be rejected")
	}
	if !d.KeyMatches("key1") || d.KeyMatches("key2") {
		t.Fatal("rejected match must not overwrite the existing business/key")
	}
	// Same business re-key (e.g. center restart) remains allowed.
	if err := d.Match("http://center:8080", "key3", "biz1", "1.2.3.4:8080", 0); err != nil {
		t.Fatalf("same-business re-key failed: %v", err)
	}
	if !d.KeyMatches("key3") {
		t.Fatal("same-business re-key did not update the key")
	}
}
