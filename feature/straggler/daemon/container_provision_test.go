package daemon

import (
	"context"
	"strings"
	"testing"
)

type fakeHostRuntime struct {
	*fakeContainerRuntime
	hostContainers []HostContainer
	created        []string
	logOutput      string
}

func (f *fakeHostRuntime) Exec(ctx context.Context, container string, args ...string) ([]byte, error) {
	joined := strings.Join(args, " ")
	if len(args) >= 3 && args[0] == "sh" && args[1] == "-c" && strings.Contains(joined, "tail -n") {
		return []byte(f.logOutput), nil
	}
	if len(args) >= 3 && args[0] == "sh" && args[1] == "-c" && strings.Contains(joined, "mkdir -p") {
		return nil, nil
	}
	return f.fakeContainerRuntime.Exec(ctx, container, args...)
}

func (f *fakeHostRuntime) ListContainers(context.Context) ([]HostContainer, error) {
	return f.hostContainers, nil
}

func (f *fakeHostRuntime) CreateContainer(_ context.Context, name, image string, args []string) error {
	f.created = append(f.created, name+"|"+image+"|"+strings.Join(args, " "))
	return nil
}

func TestProvisionContainerExistingAndNew(t *testing.T) {
	base := &fakeContainerRuntime{dynoInstalled: true, dynologInstalled: true, msmonitorInstalled: true}
	rt := &fakeHostRuntime{fakeContainerRuntime: base, logOutput: "hello log"}
	d := New(Config{InstallCacheDir: t.TempDir()}, nil)
	d.containerMgr = NewContainerManager(rt, t.TempDir(), nil)

	res := d.provisionContainer(context.Background(), ProvisionContainerRequest{
		Container: "worker-a", Mode: "existing",
		StartCommand: "cd /workspace && python train.py", LogPath: "/tmp/worker-a.log",
	})
	if !res.OK || res.Error != "" || res.Stage != "" {
		t.Fatalf("provision existing = %+v", res)
	}
	if !d.managedContainers["worker-a"] {
		t.Fatal("container was not marked managed")
	}
	if len(rt.copiedTo) == 0 || !strings.Contains(rt.copiedTo[0], "/tmp/straggler-start-worker-a.sh") {
		t.Fatalf("copiedTo = %+v", rt.copiedTo)
	}
	joinedStart := strings.Join(rt.started, "\n")
	if !strings.Contains(joinedStart, "nohup sh '/tmp/straggler-start-worker-a.sh' > '/tmp/worker-a.log'") {
		t.Fatalf("started commands = %s", joinedStart)
	}

	res = d.provisionContainer(context.Background(), ProvisionContainerRequest{
		Container: "worker-new", Mode: "new", Image: "ubuntu:22.04",
		CreateArgs:   []string{"--network", "host", "--privileged"},
		StartCommand: "echo hi", LogPath: "/tmp/worker-new.log",
	})
	if !res.OK {
		t.Fatalf("provision new = %+v", res)
	}
	if len(rt.created) != 1 || !strings.Contains(rt.created[0], "worker-new|ubuntu:22.04|--network host --privileged") {
		t.Fatalf("created = %+v", rt.created)
	}

	bad := d.provisionContainer(context.Background(), ProvisionContainerRequest{
		Container: "worker-a", Mode: "existing", StartCommand: "echo hi", LogPath: "relative.log",
	})
	if bad.OK || bad.Stage != "validate" {
		t.Fatalf("bad log path result = %+v", bad)
	}
	if _, err := d.readContainerLog(context.Background(), "worker-a", "/tmp/worker-a.log", 50); err != nil {
		t.Fatalf("readContainerLog: %v", err)
	}
	out, err := d.readContainerLog(context.Background(), "worker-a", "/tmp/worker-a.log", 50)
	if err != nil || out != "hello log" {
		t.Fatalf("log output = %q err=%v", out, err)
	}
}
