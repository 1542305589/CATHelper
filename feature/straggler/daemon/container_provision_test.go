package daemon

import (
	"context"
	"strings"
	"testing"
)

type fakeHostRuntime struct {
	*fakeContainerRuntime
	hostContainers    []HostContainer
	created           []string
	startedContainers []string
	startErr          error
	logOutput         string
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
	f.containerState = "running"
	return nil
}

func (f *fakeHostRuntime) StartContainer(_ context.Context, container string) error {
	if f.startErr != nil {
		return f.startErr
	}
	f.startedContainers = append(f.startedContainers, container)
	f.containerState = "running"
	return nil
}

func TestParseDockerPSOutput(t *testing.T) {
	out := []byte("worker-b\tsw:latest\tUp 2 hours\t\n" +
		"worker-a\tubuntu:22.04\tExited (0) 5 minutes ago\t\n" +
		"paused-c\tbusybox\tUp 1 minute (Paused)\t\n")
	list := parseDockerPSOutput(out)
	if len(list) != 3 {
		t.Fatalf("containers = %+v", list)
	}
	// sorted by name: paused-c, worker-a, worker-b
	if list[0].Name != "paused-c" || list[0].State != "running" {
		t.Fatalf("paused-c = %+v", list[0])
	}
	if list[1].Name != "worker-a" || list[1].State != "exited" || list[1].Image != "ubuntu:22.04" {
		t.Fatalf("worker-a = %+v", list[1])
	}
	if list[2].Name != "worker-b" || list[2].State != "running" {
		t.Fatalf("worker-b = %+v", list[2])
	}
}

func TestParseDockerImagesOutput(t *testing.T) {
	out := []byte("ubuntu\t22.04\tabc123\t77MB\t\n" +
		"<none>\t<none>\tdeadbeef\t10MB\t\n" +
		"swr.example.com/team/app\tlatest\tdef456\t1.2GB\t\n")
	images := parseDockerImagesOutput(out)
	if len(images) != 2 {
		t.Fatalf("images = %+v", images)
	}
	if images[0].Image != "swr.example.com/team/app:latest" || images[1].Image != "ubuntu:22.04" {
		t.Fatalf("images = %+v", images)
	}
	if images[1].Size != "77MB" || images[1].ID != "abc123" {
		t.Fatalf("ubuntu image = %+v", images[1])
	}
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
	if !strings.Contains(joinedStart, "nohup bash -lc '/tmp/straggler-start-worker-a.sh' > '/tmp/worker-a.log'") {
		t.Fatalf("started commands = %s", joinedStart)
	}

	// Existing stopped container is started automatically before install.
	base.containerState = "exited"
	res = d.provisionContainer(context.Background(), ProvisionContainerRequest{
		Container: "worker-stopped", Mode: "existing",
		StartCommand: "echo hi", LogPath: "/tmp/worker-stopped.log",
	})
	if !res.OK || len(rt.startedContainers) != 1 || rt.startedContainers[0] != "worker-stopped" {
		t.Fatalf("provision stopped existing = %+v started=%v", res, rt.startedContainers)
	}
	base.containerState = "exited"
	rt.startErr = context.DeadlineExceeded
	res = d.provisionContainer(context.Background(), ProvisionContainerRequest{
		Container: "worker-start-fail", Mode: "existing",
		StartCommand: "echo hi", LogPath: "/tmp/worker-start-fail.log",
	})
	if res.OK || res.Stage != "start" {
		t.Fatalf("provision start failure = %+v", res)
	}
	rt.startErr = nil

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
