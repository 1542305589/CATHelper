package daemon

import (
	"encoding/json"
	"net/http"
	"testing"
)

func managedNames(d *Daemon) map[string]bool {
	d.containersMu.Lock()
	defer d.containersMu.Unlock()
	out := make(map[string]bool, len(d.managedContainers))
	for name := range d.managedContainers {
		out[name] = true
	}
	return out
}

func TestManualContainersSurviveCenterSyncAndRestart(t *testing.T) {
	dir := t.TempDir()
	d := New(Config{StateDir: dir}, nil)
	d.markManagedContainer("manual-a")
	d.replaceManagedContainers([]string{"center-a"})

	names := managedNames(d)
	if !names["manual-a"] || !names["center-a"] {
		t.Fatalf("managed containers = %v, want manual-a and center-a", names)
	}

	// Removing a center target removes only the center-bound container.
	d.replaceManagedContainers([]string{"center-b"})
	names = managedNames(d)
	if !names["manual-a"] || names["center-a"] || !names["center-b"] {
		t.Fatalf("managed containers after sync = %v, want manual-a + center-b only", names)
	}

	// A container that is both local and center-bound stays when center drops it.
	d.markManagedContainer("shared")
	d.replaceManagedContainers([]string{"center-b", "shared"})
	d.replaceManagedContainers([]string{"center-b"})
	names = managedNames(d)
	if !names["shared"] {
		t.Fatalf("shared local container was removed by center sync: %v", names)
	}

	// Persistence across restart preserves both source sets.
	d2 := New(Config{StateDir: dir}, nil)
	names2 := managedNames(d2)
	if !names2["manual-a"] || !names2["shared"] || !names2["center-b"] || names2["center-a"] {
		t.Fatalf("reloaded managed containers = %v", names2)
	}
}

func TestMatchStatusIncludesContainerReadiness(t *testing.T) {
	d := New(Config{StateDir: t.TempDir()}, nil)
	d.markManagedContainer("manual-a")
	d.containersMu.Lock()
	d.containers["manual-a"] = ContainerCapabilities{
		Container: "manual-a", Checked: true, Ready: true, DynoOK: true, DynologOK: true, MsmonitorOK: true, DynologPort: 19001,
	}
	d.containersMu.Unlock()

	rr := serveDaemon(d, http.MethodGet, "/daemon/match_status", "", nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("match_status status = %d, body = %s", rr.Code, rr.Body.String())
	}
	var st struct {
		Containers []ContainerCapabilities `json:"containers"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &st); err != nil {
		t.Fatal(err)
	}
	if len(st.Containers) != 1 || st.Containers[0].Container != "manual-a" || !st.Containers[0].Ready || st.Containers[0].DynologPort != 19001 {
		t.Fatalf("match_status containers = %+v", st.Containers)
	}
}
