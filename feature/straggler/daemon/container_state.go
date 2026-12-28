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

type containerStateFile struct {
	Local  []string `json:"local"`
	Center []string `json:"center"`
}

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
	var st containerStateFile
	if err := json.Unmarshal(raw, &st); err != nil || (st.Local == nil && st.Center == nil) {
		// Backward-compatible read of the old []string file: keep those
		// containers as locally managed so a center sync never deletes them.
		var old []string
		if json.Unmarshal(raw, &old) != nil {
			return
		}
		st = containerStateFile{Local: old}
	}
	d.containersMu.Lock()
	if d.managedContainers == nil {
		d.managedContainers = make(map[string]bool)
	}
	if d.localContainers == nil {
		d.localContainers = make(map[string]bool)
	}
	if d.centerContainers == nil {
		d.centerContainers = make(map[string]bool)
	}
	for _, name := range st.Local {
		if name = strings.TrimSpace(name); name != "" {
			d.localContainers[name] = true
		}
	}
	for _, name := range st.Center {
		if name = strings.TrimSpace(name); name != "" {
			d.centerContainers[name] = true
		}
	}
	d.rebuildManagedContainersLocked()
	d.containersMu.Unlock()
}

func (d *Daemon) rebuildManagedContainersLocked() {
	if d.managedContainers == nil {
		d.managedContainers = make(map[string]bool)
	}
	if d.localContainers == nil {
		d.localContainers = make(map[string]bool)
	}
	if d.centerContainers == nil {
		d.centerContainers = make(map[string]bool)
	}
	if d.containers == nil {
		d.containers = make(map[string]ContainerCapabilities)
	}
	d.managedContainers = make(map[string]bool, len(d.localContainers)+len(d.centerContainers))
	for name := range d.localContainers {
		d.managedContainers[name] = true
		if _, ok := d.containers[name]; !ok {
			d.containers[name] = ContainerCapabilities{Container: name}
		}
	}
	for name := range d.centerContainers {
		d.managedContainers[name] = true
		if _, ok := d.containers[name]; !ok {
			d.containers[name] = ContainerCapabilities{Container: name}
		}
	}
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
	st := containerStateFile{
		Local:  sortedContainerNames(d.localContainers),
		Center: sortedContainerNames(d.centerContainers),
	}
	raw, err := json.MarshalIndent(st, "", "  ")
	if err != nil {
		return
	}
	_ = os.WriteFile(path, raw, 0o600)
}

// markManagedContainer records a container explicitly added on the host
// console. It is persisted as a local container and is never removed by a
// center business sync.
func (d *Daemon) markManagedContainer(container string) {
	container = strings.TrimSpace(container)
	if container == "" {
		return
	}
	d.containersMu.Lock()
	if d.localContainers == nil {
		d.localContainers = make(map[string]bool)
	}
	if d.managedContainers == nil {
		d.managedContainers = make(map[string]bool)
	}
	d.localContainers[container] = true
	d.managedContainers[container] = true
	if _, ok := d.containers[container]; !ok {
		d.containers[container] = ContainerCapabilities{Container: container}
	}
	d.saveManagedContainersLocked()
	d.containersMu.Unlock()
}

// replaceManagedContainers updates the set of containers bound by center
// business targets. Locally added containers are preserved; center containers
// removed from all business targets are dropped unless they are also local.
func (d *Daemon) replaceManagedContainers(containers []string) {
	d.containersMu.Lock()
	if d.centerContainers == nil {
		d.centerContainers = make(map[string]bool)
	}
	if d.localContainers == nil {
		d.localContainers = make(map[string]bool)
	}
	if d.managedContainers == nil {
		d.managedContainers = make(map[string]bool)
	}
	if d.containers == nil {
		d.containers = make(map[string]ContainerCapabilities)
	}
	nextCenter := make(map[string]bool, len(containers))
	for _, name := range containers {
		name = strings.TrimSpace(name)
		if name != "" {
			nextCenter[name] = true
		}
	}
	for name := range d.centerContainers {
		if !nextCenter[name] && !d.localContainers[name] {
			delete(d.managedContainers, name)
			delete(d.containers, name)
		}
	}
	d.centerContainers = nextCenter
	d.rebuildManagedContainersLocked()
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
