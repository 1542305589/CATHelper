package daemon

import "os"

// resetProfilerRoot clears --profiler-dir before a new collection starts. dyno
// can keep writing .db files after collect_wait (a request may arrive late), so
// end-of-cycle cleanup alone cannot guarantee a clean root for the next cycle.
func (d *Daemon) resetProfilerRoot() error {
	root := d.cfg.ProfilerDir
	if root == "" {
		return nil
	}
	if err := os.RemoveAll(root); err != nil {
		return err
	}
	return os.MkdirAll(root, 0o755)
}
