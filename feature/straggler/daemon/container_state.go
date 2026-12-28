package daemon

import (
	"context"
	"encoding/json"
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
		return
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

func (d *Daemon) markManagedContainer(container string) {
	container = strings.TrimSpace(container)
	if container == "" {
		return
	}
	d.containersMu.Lock()
	if d.managedContainers == nil {
		d.managedContainers = make(map[string]bool)
	}
	d.managedContainers[container] = true
	d.saveManagedContainersLocked()
	d.containersMu.Unlock()
}

func (d *Daemon) replaceManagedContainers(containers []string) {
	d.containersMu.Lock()
	if d.managedContainers == nil {
		d.managedContainers = make(map[string]bool)
	}
	next := make(map[string]bool, len(containers))
	for _, name := range containers {
		name = strings.TrimSpace(name)
		if name == "" {
			continue
		}
		next[name] = true
		if _, ok := d.containers[name]; !ok {
			d.containers[name] = ContainerCapabilities{Container: name}
		}
	}
	for name := range d.managedContainers {
		if !next[name] {
			delete(d.containers, name)
		}
	}
	d.managedContainers = next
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

// ensureManagedContainer checks a center-bound container and, when environment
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
		}
	}
	caps.Checked = true
	if err != nil {
		caps.Error = err.Error()
	}
	d.containersMu.Lock()
	if d.managedContainers[container] {
		d.containers[container] = caps
	}
	d.containersMu.Unlock()
}
