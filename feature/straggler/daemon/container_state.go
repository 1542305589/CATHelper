package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

func (d *Daemon) managedContainersPath() string {
	if d.cfg.StateDir == "" {
		return ""
	}
	return filepath.Join(d.cfg.StateDir, "managed_containers.json")
}

func (d *Daemon) loadManagedContainers() {
	path := d.managedContainersPath()
	if path == "" {
		return
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return
	}
	var list []string
	if json.Unmarshal(raw, &list) != nil {
		// Accept the short-lived object format as a union so no container is lost.
		var legacy struct {
			Local  []string `json:"local"`
			Center []string `json:"center"`
		}
		if json.Unmarshal(raw, &legacy) != nil {
			return
		}
		list = append(legacy.Local, legacy.Center...)
	}
	d.containersMu.Lock()
	if d.managedContainers == nil {
		d.managedContainers = make(map[string]bool)
	}
	for _, name := range list {
		if name = strings.TrimSpace(name); name != "" {
			d.managedContainers[name] = true
		}
	}
	d.containersMu.Unlock()
}

func sortedContainerNames(m map[string]bool) []string {
	list := make([]string, 0, len(m))
	for name := range m {
		list = append(list, name)
	}
	sort.Strings(list)
	return list
}

func (d *Daemon) saveManagedContainersLocked() {
	path := d.managedContainersPath()
	if path == "" {
		return
	}
	if err := os.MkdirAll(d.cfg.StateDir, 0o755); err != nil {
		return
	}
	raw, err := json.MarshalIndent(sortedContainerNames(d.managedContainers), "", "  ")
	if err != nil {
		return
	}
	_ = os.WriteFile(path, raw, 0o600)
}

func (d *Daemon) addManagedContainerLocked(container string) {
	if d.managedContainers == nil {
		d.managedContainers = make(map[string]bool)
	}
	if d.containers == nil {
		d.containers = make(map[string]ContainerCapabilities)
	}
	d.managedContainers[container] = true
	if _, ok := d.containers[container]; !ok {
		d.containers[container] = ContainerCapabilities{Container: container}
	}
}

// markManagedContainer records a container explicitly added on the host
// console. All containers are equal; nothing distinguishes local from center.
func (d *Daemon) markManagedContainer(container string) {
	container = strings.TrimSpace(container)
	if container == "" {
		return
	}
	d.containersMu.Lock()
	d.addManagedContainerLocked(container)
	d.saveManagedContainersLocked()
	d.containersMu.Unlock()
}

// mergeManagedContainers adds containers reported by center business targets.
// It never removes containers already in the host-managed list.
func (d *Daemon) mergeManagedContainers(containers []string) {
	d.containersMu.Lock()
	for _, name := range containers {
		name = strings.TrimSpace(name)
		if name != "" {
			d.addManagedContainerLocked(name)
		}
	}
	d.saveManagedContainersLocked()
	d.containersMu.Unlock()
}

func (d *Daemon) probeManagedContainers(ctx context.Context) {
	d.containersMu.Lock()
	names := sortedContainerNames(d.managedContainers)
	d.containersMu.Unlock()
	for _, name := range names {
		d.ensureManagedContainer(ctx, name)
	}
}

func (d *Daemon) containerCapabilitiesSnapshot() []ContainerCapabilities {
	d.containersMu.Lock()
	defer d.containersMu.Unlock()
	names := sortedContainerNames(d.managedContainers)
	out := make([]ContainerCapabilities, 0, len(names))
	for _, name := range names {
		caps, ok := d.containers[name]
		if !ok {
			caps = ContainerCapabilities{Container: name}
		}
		if caps.Container == "" {
			caps.Container = name
		}
		out = append(out, caps)
	}
	return out
}

func (d *Daemon) refreshContainerStates(parent context.Context) {
	if d.containerMgr == nil {
		return
	}
	ctx, cancel := context.WithTimeout(parent, 5*time.Second)
	defer cancel()
	d.containersMu.Lock()
	names := sortedContainerNames(d.managedContainers)
	d.containersMu.Unlock()
	for _, name := range names {
		state, err := d.containerMgr.runtime.InspectState(ctx, name)
		if err != nil || state == "" {
			state = "not_found"
		}
		d.containersMu.Lock()
		caps, ok := d.containers[name]
		if !ok {
			caps = ContainerCapabilities{Container: name}
		}
		caps.Container = name
		caps.ContainerStatus = state
		if state != "running" {
			caps.Checked = false
			caps.Ready = false
			caps.Error = ""
			caps.PythonVersion = ""
			caps.DynoOK = false
			caps.DynologOK = false
			caps.MsmonitorOK = false
			caps.DynologPort = 0
		} else {
			// Even a running container is not ready unless its dynolog process
			// is actually alive. Do not install/start here; just reflect state.
			running, actualPort := d.containerMgr.findDynologProcess(ctx, name)
			if !running {
				caps.Ready = false
				caps.DynologPort = 0
				if caps.Checked && caps.Error == "" {
					caps.Error = "dynolog process not running"
				}
			} else {
				if actualPort > 0 {
					caps.DynologPort = actualPort
				}
				if caps.Checked && caps.DynoOK && caps.DynologOK && caps.MsmonitorOK && caps.DynologPort > 0 {
					caps.Ready = true
					if caps.Error == "dynolog process not running" {
						caps.Error = ""
					}
				}
			}
		}
		d.containers[name] = caps
		d.containersMu.Unlock()
	}
}

// ensureManagedContainer checks a managed container and, when environment
// tooling is missing, installs dyno/dynolog/msmonitor and starts dynolog.
func (d *Daemon) ensureManagedContainer(parent context.Context, container string) {
	if d.containerMgr == nil {
		return
	}
	d.containersMu.Lock()
	if d.managedContainers[container] {
		caps := d.containers[container]
		caps.Container = container
		caps.Checked = false
		caps.Error = ""
		d.containers[container] = caps
	}
	d.containersMu.Unlock()

	ctx, cancel := context.WithTimeout(parent, 10*time.Minute)
	defer cancel()
	caps, err := d.containerMgr.EnsureContainer(ctx, container)
	if err == nil {
		port, dynErr := d.containerMgr.EnsureDynolog(ctx, container)
		caps.DynologPort = port
		if dynErr != nil {
			err = dynErr
		} else if port <= 0 {
			err = fmt.Errorf("dynolog is not ready")
		}
	}
	if err != nil && caps.ContainerStatus != "" && caps.ContainerStatus != "running" {
		caps.Checked = false
		caps.Ready = false
		caps.Error = ""
		caps.PythonVersion = ""
		caps.DynoOK = false
		caps.DynologOK = false
		caps.MsmonitorOK = false
		caps.DynologPort = 0
	} else {
		caps.Checked = true
		if err != nil {
			caps.Ready = false
			caps.Error = err.Error()
		}
	}
	d.containersMu.Lock()
	if d.managedContainers[container] {
		d.containers[container] = caps
	}
	d.containersMu.Unlock()
}
