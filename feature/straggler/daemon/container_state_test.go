package daemon

import (
	"context"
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

func TestManagedContainersUnionAndRestart(t *testing.T) {
	dir := t.TempDir()
	d := New(Config{StateDir: dir}, nil)
	d.markManagedContainer("manual-a")
	d.mergeManagedContainers([]string{"center-a"})

	names := managedNames(d)
	if !names["manual-a"] || !names["center-a"] {
		t.Fatalf("managed containers = %v, want manual-a and center-a", names)
	}

	// Center sync only adds containers; it never removes existing ones.
	d.mergeManagedContainers([]string{"center-b"})
	names = managedNames(d)
	if !names["manual-a"] || !names["center-a"] || !names["center-b"] {
		t.Fatalf("managed containers after sync = %v, want all containers preserved", names)
	}

	d2 := New(Config{StateDir: dir}, nil)
	names2 := managedNames(d2)
	if !names2["manual-a"] || !names2["center-a"] || !names2["center-b"] {
		t.Fatalf("reloaded managed containers = %v", names2)
	}
}

func TestRefreshContainerStatesClearsStoppedEnvironment(t *testing.T) {
	d := New(Config{StateDir: t.TempDir()}, nil)
	d.containerMgr = NewContainerManager(&fakeContainerRuntime{containerState: "exited"}, t.TempDir(), nil)
	d.markManagedContainer("worker-a")
	d.containersMu.Lock()
	d.containers["worker-a"] = ContainerCapabilities{
		Container: "worker-a", Checked: true, Ready: true, DynoOK: true, DynologOK: true, MsmonitorOK: true,
		PythonVersion: "3.12", DynologPort: 19001, ContainerStatus: "running",
	}
	d.containersMu.Unlock()

	d.refreshContainerStates(context.Background())
	snap := d.containerCapabilitiesSnapshot()
	if len(snap) != 1 {
		t.Fatalf("snapshot = %+v", snap)
	}
	caps := snap[0]
	if caps.ContainerStatus != "exited" || caps.Checked || caps.Ready || caps.DynologPort != 0 || caps.PythonVersion != "" || caps.DynoOK {
		t.Fatalf("stopped container caps = %+v, want exited with cleared environment", caps)
	}
}

func TestRefreshContainerStatesClearsMissingDynologReadiness(t *testing.T) {
	d := New(Config{StateDir: t.TempDir()}, nil)
	d.containerMgr = NewContainerManager(&fakeContainerRuntime{containerState: "running", dynologRunning: false}, t.TempDir(), nil)
	d.markManagedContainer("worker-a")
	d.containersMu.Lock()
	d.containers["worker-a"] = ContainerCapabilities{
		Container: "worker-a", Checked: true, Ready: true, DynoOK: true, DynologOK: true, MsmonitorOK: true,
		PythonVersion: "3.12", DynologPort: 19001, ContainerStatus: "running",
	}
	d.containersMu.Unlock()

	d.refreshContainerStates(context.Background())
	caps := d.containerCapabilitiesSnapshot()[0]
	if caps.ContainerStatus != "running" || caps.Ready || caps.DynologPort != 0 || caps.Error == "" {
		t.Fatalf("running container without dynolog caps = %+v, want not ready with error", caps)
	}
}

func TestMatchStatusIncludesContainerReadiness(t *testing.T) {
	d := New(Config{StateDir: t.TempDir()}, nil)
	d.containerMgr = NewContainerManager(&fakeContainerRuntime{dynologRunning: true}, t.TempDir(), nil)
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
