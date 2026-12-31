// Package perf implements multi-node hardware performance tests (compute,
// network and IO) and the aggregated analysis report.
package perf

import (
	"time"
)

// TestDef describes one supported performance test.
type TestDef struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Category    string `json:"category"`
	Component   string `json:"component"`
	DataSource  string `json:"data_source"`
	Description string `json:"description"`
}

// Catalog is the canonical list of tests.
var Catalog = []TestDef{
	{ID: "matmul", Name: "MatMul", Category: "计算类", Component: "AICore", DataSource: "profiler", Description: "FP16 矩阵相乘 2*M*N*K / kernel Duration"},
	{ID: "sin", Name: "Sin", Category: "计算类", Component: "VectorCore", DataSource: "profiler", Description: "FP32 向量 sin，aiv_vector_fops / Duration"},
	{ID: "roce", Name: "hccn_tool roce_test", Category: "网络类", Component: "RoCE 带宽", DataSource: "hccn_tool", Description: "hccn_tool -roce_test ib_send_bw 跨节点"},
	{ID: "hccs_cross", Name: "HCCS 跨机", Category: "网络类", Component: "HCCS 带宽（跨机）", DataSource: "rtIpc+aclrtMemcpyAsync", Description: "A3 超节点 runtime IPC pull 跨机带宽"},
	{ID: "h2d", Name: "H2D", Category: "IO类", Component: "H2D 带宽（PCIe 带宽）", DataSource: "aclrtMemcpyAsync", Description: "Host 内存 → Device HBM（NUMA affinity + event）"},
	{ID: "d2h", Name: "D2H", Category: "IO类", Component: "D2H 带宽（PCIe 带宽）", DataSource: "aclrtMemcpyAsync", Description: "Device HBM → Host 内存（NUMA affinity + event）"},
	{ID: "d2d_same", Name: "D2D 同 Device", Category: "IO类", Component: "D2D 带宽（HBM 带宽）", DataSource: "custom kernel", Description: "D2dBw AI Core kernel（低 HBM，连续 launch）"},
	{ID: "d2d_cross", Name: "D2D 跨 Device", Category: "IO类", Component: "HCCS 带宽（机内）", DataSource: "aclrtMemcpyAsync", Description: "Device HBM → 跨 Device HBM（peer access + event）"},
}

// DefaultTests returns all catalog test IDs.
func DefaultTests() []string {
	out := make([]string, 0, len(Catalog))
	for _, t := range Catalog {
		out = append(out, t.ID)
	}
	return out
}

// TestByID returns the catalog entry for id.
func TestByID(id string) (TestDef, bool) {
	for _, t := range Catalog {
		if t.ID == id {
			return t, true
		}
	}
	return TestDef{}, false
}

// RoceJob is one RoCE perftest server/client job in a node batch.
type RoceJob struct {
	Role     string `json:"role"` // server / client
	Dev      int    `json:"dev"`
	PeerIP   string `json:"peer_ip,omitempty"`
	Port     int    `json:"port"`
	Size     int    `json:"size,omitempty"`
	Duration int    `json:"duration,omitempty"`
}

// NodeConfig is the per-node execution request (center → daemon).
type NodeConfig struct {
	Tests            []string    `json:"tests,omitempty"`
	Device           int         `json:"device"`                       // -1 = all available devices
	PeerDevice       int         `json:"peer_device"`                  // -1 = auto per device
	Devices          []int       `json:"devices,omitempty"`            // explicit device list (auto when empty)
	PeerMap          map[int]int `json:"peer_map,omitempty"`           // device -> peer device
	DeviceCount      int         `json:"device_count,omitempty"`       // logical device count
	ChipCount        int         `json:"chip_count,omitempty"`         // chips per NPU (2 on A3)
	MatMulSize       int         `json:"matmul_size,omitempty"`        // default 8192
	MatMulDType      string      `json:"matmul_dtype,omitempty"`       // fp16 (default) / bf16 / fp32
	SinElements      int         `json:"sin_elements,omitempty"`       // default 64M fp32
	SinDType         string      `json:"sin_dtype,omitempty"`          // fp32 (default) / fp16 / bf16
	MemcpyFallbackMB int         `json:"memcpy_fallback_mb,omitempty"` // default 256, D2D same MEMCPY fallback
	IoSizeBytes      int         `json:"io_size_bytes,omitempty"`      // default 256MiB (H2D/D2H/D2D cross)
	RoceDev          int         `json:"roce_dev"`                     // -1 = same as Device
	RoceRole         string      `json:"roce_role,omitempty"`          // server / client
	RocePeerIP       string      `json:"roce_peer_ip,omitempty"`       // server RoCE IP for client
	RocePort         int         `json:"roce_port,omitempty"`          // default 18515
	RoceSize         int         `json:"roce_size,omitempty"`          // default 1048576
	RoceDuration     int         `json:"roce_duration,omitempty"`      // seconds, default 5
	RoceJobs         []RoceJob   `json:"roce_jobs,omitempty"`          // batch of server/client jobs
	HCCSLocalIP      string      `json:"hccs_local_ip,omitempty"`
	HCCSPeerIP       string      `json:"hccs_peer_ip,omitempty"`
	HCCSRole         string      `json:"hccs_role,omitempty"`   // server / client for center-driven HCCS
	HCCSPort         int         `json:"hccs_port,omitempty"`   // TCP control port for center-driven HCCS
	HCCSRtDev        int         `json:"hccs_rt_dev,omitempty"` // local device for this HCCS role
	HCCSSrcDev       int         `json:"hccs_src_dev,omitempty"`
	HCCSDstDev       int         `json:"hccs_dst_dev,omitempty"`
	HCCSSize         int         `json:"hccs_size,omitempty"`            // default 128MiB
	HCCSExecTimes    int         `json:"hccs_exec_times,omitempty"`      // default 5
	HCCSTimeoutSec   int         `json:"hccs_timeout_sec,omitempty"`     // default 180
	ForceFallback    []string    `json:"force_fallback_tests,omitempty"` // tests forced to operator fallback for all nodes
	D2DMethod        string      `json:"d2d_method,omitempty"`           // matrix / pair / operator
	DmiStrict        bool        `json:"_dmi_strict,omitempty"`
	SnapshotDir      string      `json:"snapshot_dir,omitempty"` // CATMonitor snapshot dir (daemon-local)
	TimeoutSec       int         `json:"timeout_sec,omitempty"`  // default 1200
}

// Normalized fills defaults.
func (c NodeConfig) Normalized() NodeConfig {
	if len(c.Tests) == 0 {
		c.Tests = DefaultTests()
	}
	if c.Device == 0 && c.PeerDevice == 0 {
		// 0 is a valid device; only -1 means auto, so keep explicit zeros.
	}
	if c.MatMulSize <= 0 {
		c.MatMulSize = 8192
	}
	if c.SinElements <= 0 {
		c.SinElements = 64 * 1024 * 1024
	}
	if c.MatMulDType == "" {
		c.MatMulDType = "fp16"
	}
	if c.SinDType == "" {
		c.SinDType = "fp32"
	}
	if c.MemcpyFallbackMB <= 0 {
		c.MemcpyFallbackMB = 256
	}
	if c.IoSizeBytes <= 0 {
		c.IoSizeBytes = 256 * 1024 * 1024
	}
	if c.RoceDev == 0 && c.Device > 0 {
		c.RoceDev = c.Device
	}
	if c.RocePort <= 0 {
		c.RocePort = 18515
	}
	if c.RoceSize <= 0 {
		c.RoceSize = 1024 * 1024
	}
	if c.RoceDuration <= 0 {
		c.RoceDuration = 5
	}
	if c.HCCSSize <= 0 {
		c.HCCSSize = 128 * 1024 * 1024
	}
	if c.HCCSExecTimes <= 0 {
		c.HCCSExecTimes = 5
	}
	if c.HCCSTimeoutSec <= 0 {
		c.HCCSTimeoutSec = 180
	}
	if c.TimeoutSec <= 0 {
		c.TimeoutSec = 1200
	}
	return c
}

// NodeInfo is returned by GET /daemon/perf_info.
type NodeInfo struct {
	Hostname     string          `json:"hostname"`
	Tools        map[string]bool `json:"tools"`
	FreeDevices  []int           `json:"free_devices,omitempty"`
	Devices      []int           `json:"devices,omitempty"`
	Device       int             `json:"device"`
	PeerDevice   int             `json:"peer_device"`
	ChipCount    int             `json:"chip_count"`
	DeviceCount  int             `json:"device_count"`
	ChipsPerCard int             `json:"chips_per_card,omitempty"`
	Platform     string          `json:"platform,omitempty"`
	RoceIPs      map[int]string  `json:"roce_ips,omitempty"`
	RoceDev      int             `json:"roce_dev"`
	RoceIP       string          `json:"roce_ip,omitempty"`
	Health       *HealthInfo     `json:"health,omitempty"`
}

// TestResult is one test outcome on one node.
type TestResult struct {
	ID                string         `json:"id"`
	Name              string         `json:"name"`
	Category          string         `json:"category"`
	Component         string         `json:"component"`
	DataSource        string         `json:"data_source"`
	DType             string         `json:"dtype,omitempty"`
	Device            int            `json:"device"`
	PeerNode          string         `json:"peer_node,omitempty"`
	PeerDevice        int            `json:"peer_device,omitempty"`
	Status            string         `json:"status"` // ok / unsupported / skipped / error
	Metric            string         `json:"metric,omitempty"`
	Unit              string         `json:"unit,omitempty"`
	Value             float64        `json:"value"`
	BandwidthGBps     float64        `json:"bandwidth_gbps,omitempty"`
	BidirectionalGBps float64        `json:"bidirectional_gbps,omitempty"`
	TFLOPS            float64        `json:"tflops,omitempty"`
	GelemS            float64        `json:"gelem_s,omitempty"`
	Detail            map[string]any `json:"detail,omitempty"`
	Error             string         `json:"error,omitempty"`
	DurationMs        int64          `json:"duration_ms,omitempty"`
}

// NodeResult is one node's full test result.
type NodeResult struct {
	Node       string       `json:"node"`
	Hostname   string       `json:"hostname"`
	Address    string       `json:"address,omitempty"`
	Device     int          `json:"device"`
	PeerDevice int          `json:"peer_device"`
	Devices    []int        `json:"devices,omitempty"`
	StartedAt  time.Time    `json:"started_at"`
	FinishedAt time.Time    `json:"finished_at"`
	DurationMs int64        `json:"duration_ms"`
	Tests      []TestResult `json:"tests"`
	Error      string       `json:"error,omitempty"`
	SkipReason string       `json:"skip_reason,omitempty"`
}

// Summary is the cross-node analysis for one test.
type Summary struct {
	ID         string   `json:"id"`
	Name       string   `json:"name"`
	Category   string   `json:"category"`
	Component  string   `json:"component"`
	DataSource string   `json:"data_source"`
	Unit       string   `json:"unit"`
	Nodes      int      `json:"nodes"`
	Samples    int      `json:"samples"`
	OK         int      `json:"ok"`
	Mean       float64  `json:"mean"`
	Median     float64  `json:"median"`
	Min        float64  `json:"min"`
	Max        float64  `json:"max"`
	StdDev     float64  `json:"stddev"`
	SlowNodes  []string `json:"slow_nodes,omitempty"`
	SlowRatio  float64  `json:"slow_ratio,omitempty"`
	Note       string   `json:"note,omitempty"`
}

// Round is one multi-node performance test round.
type Round struct {
	ID         string       `json:"id"`
	Business   string       `json:"business"`
	StartedAt  time.Time    `json:"started_at"`
	FinishedAt time.Time    `json:"finished_at"`
	DurationMs int64        `json:"duration_ms"`
	Nodes      []NodeResult `json:"nodes"`
	Summary    []Summary    `json:"summary"`
	ReportHTML string       `json:"-"`
	ReportText string       `json:"-"`
}

// RunRequest is the center's POST /center/business/{name}/perf/run body.
type RunRequest struct {
	Tests            []string `json:"tests,omitempty"`
	Nodes            []string `json:"nodes,omitempty"`       // offline center perf: selected node addresses ip:port
	Device           *int     `json:"device,omitempty"`      // nil = auto free NPU
	PeerDevice       *int     `json:"peer_device,omitempty"` // nil = auto
	MatMulSize       int      `json:"matmul_size,omitempty"`
	MatMulDType      string   `json:"matmul_dtype,omitempty"`
	SinElements      int      `json:"sin_elements,omitempty"`
	SinDType         string   `json:"sin_dtype,omitempty"`
	MemcpyFallbackMB int      `json:"memcpy_fallback_mb,omitempty"`
	IoSizeBytes      int      `json:"io_size_bytes,omitempty"`
	RoceDev          *int     `json:"roce_dev,omitempty"`
	RocePort         int      `json:"roce_port,omitempty"`
	RoceSize         int      `json:"roce_size,omitempty"`
	RoceDuration     int      `json:"roce_duration,omitempty"`
	HCCSSrcDev       *int     `json:"hccs_src_dev,omitempty"`
	HCCSDstDev       *int     `json:"hccs_dst_dev,omitempty"`
	HCCSSize         int      `json:"hccs_size,omitempty"`
	HCCSExecTimes    int      `json:"hccs_exec_times,omitempty"`
	TimeoutSec       int      `json:"timeout_sec,omitempty"`
}
