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
	names := make([]string, 0)
	if json.Unmarshal(raw, &names) != nil {
		// Accept the temporary {local,center} shape from an earlier build and
		// collapse it into one unified container list.
		var st struct {
			Local  []string `json:"local"`
			Center []string `json:"center"`
		}
		if json.Unmarshal(raw, &st) != nil {
			return
		}
		names = append(names, st.Local...)
		names = append(names, st.Center...)
	}
	d.containersMu.Lock()
	if d.managedContainers == nil {
		d.managedContainers = make(map[string]bool)
	}
	if d.containers == nil {
		d.containers = make(map[string]ContainerCapabilities)
	}
	for _, name := range names {
		name = strings.TrimSpace(name)
		if name == "" {
			continue
		}
		d.managedContainers[name] = true
		if _, ok := d.containers[name]; !ok {
			d.containers[name] = ContainerCapabilities{Container: name}
		}
	}
	d.containersMu.Unlock()
}

func (d *Daemon) saveManagedContainersLocked() {
	path := d.managedContainersPath()
	if path == "" {
		return
	}
	if err := os.MkdirAll(d.cfg.StateDir, 0o755); err != nil {
		return
	}
	list := make([]string, 0, len(d.managedContainers))
	for name := range d.managedContainers {
		list = append(list, name)
	}
	sort.Strings(list)
	raw, err := json.MarshalIndent(list, "", "  ")
	if err != nil {
		return
	}
	_ = os.WriteFile(path, raw, 0o600)
}

// markManagedContainer adds a container to the daemon's single managed list.
// Containers added manually on the host console and containers synced from
// center business targets are treated identically.
func (d *Daemon) markManagedContainer(container string) {
	container = strings.TrimSpace(container)
	if container == "" {
		return
	}
	d.containersMu.Lock()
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
	d.saveManagedContainersLocked()
	d.containersMu.Unlock()
}

// mergeManagedContainers adds containers bound by center business targets to
// the daemon's managed list. It never removes existing containers: the daemon
// owns the container list and treats all entries the same regardless of origin.
func (d *Daemon) mergeManagedContainers(containers []string) {
	d.containersMu.Lock()
	if d.managedContainers == nil {
		d.managedContainers = make(map[string]bool)
	}
	if d.containers == nil {
		d.containers = make(map[string]ContainerCapabilities)
	}
	for _, name := range containers {
		name = strings.TrimSpace(name)
		if name == "" {
			continue
		}
		d.managedContainers[name] = true
		if _, ok := d.containers[name]; !ok {
			d.containers[name] = ContainerCapabilities{Container: name}
		}
	}
	d.saveManagedContainersLocked()
	d.containersMu.Unlock()
}

func (d *Daemon) probeManagedContainers(ctx context.Context) {
	d.containersMu.Lock()
	names := make([]string, 0, len(d.managedContainers))
	for name := range d.managedContainers {
		names = append(names, name)
	}
	d.containersMu.Unlock()
	sort.Strings(names)
	for _, name := range names {
		d.ensureManagedContainer(ctx, name)
	}
}

func (d *Daemon) containerCapabilitiesSnapshot() []ContainerCapabilities {
	d.containersMu.Lock()
	defer d.containersMu.Unlock()
	names := make([]string, 0, len(d.managedContainers))
	for name := range d.managedContainers {
		names = append(names, name)
	}
	sort.Strings(names)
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
	caps.Checked = true
	if err != nil {
		caps.Ready = false
		caps.Error = err.Error()
	}
	d.containersMu.Lock()
	if d.managedContainers[container] {
		d.containers[container] = caps
	}
	d.containersMu.Unlock()
}
