#!/usr/bin/env python3
"""Node-side performance tests for CATHelper straggler.

Runs the requested compute/network/IO tests locally and prints one JSON object:
  {"results": [TestResult, ...]}

Tests:
  matmul    MatMul (Cube) via aclnnMatmul + msprof
  sin       Sin (AIVector) via aclnnSin + msprof
  h2d/d2h   Host<->Device via aclrtMemcpyAsync + NUMA CPU affinity + aclrtEvent
  d2d_same  same-device D2D HBM via D2dBw AI Core kernel (d2d_bandwidth_test.o)
  d2d_cross cross-device D2D via aclrtMemcpyAsync peer access + ACL_EVENT_TIME_LINE
  roce      hccn_tool -roce_test ib_send_bw (server/client pair)
"""
import argparse
import concurrent.futures
import ctypes
from contextlib import contextmanager
import csv
import glob
import hashlib
import json
import math
import os
import re
import shlex
import shutil
import socket
import statistics
import struct
import subprocess
import sys
import tempfile
import threading
import time

try:
    import fcntl
except Exception:
    fcntl = None

ACL = None
ACLNN = None


def run_cmd(cmd, timeout=120, env=None):
    t0 = time.time()
    try:
        p = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                           text=True, timeout=timeout, env=env)
        return p.returncode, p.stdout, (time.time() - t0) * 1e3
    except subprocess.TimeoutExpired as e:
        out = e.stdout.decode() if isinstance(e.stdout, bytes) else (e.stdout or "")
        return 124, out, (time.time() - t0) * 1e3
    except Exception as e:
        return 127, repr(e), (time.time() - t0) * 1e3


def get_acl():
    global ACL
    if ACL is not None:
        return ACL
    lib = ctypes.CDLL("libascendcl.so")
    lib.aclrtMalloc.argtypes = [ctypes.POINTER(ctypes.c_void_p), ctypes.c_size_t, ctypes.c_int]
    lib.aclrtMalloc.restype = ctypes.c_int
    lib.aclrtMallocHost.argtypes = [ctypes.POINTER(ctypes.c_void_p), ctypes.c_size_t]
    lib.aclrtMallocHost.restype = ctypes.c_int
    lib.aclrtFree.argtypes = [ctypes.c_void_p]
    lib.aclrtFreeHost.argtypes = [ctypes.c_void_p]
    lib.aclrtCreateStream.argtypes = [ctypes.POINTER(ctypes.c_void_p)]
    lib.aclrtCreateStream.restype = ctypes.c_int
    lib.aclrtDestroyStream.argtypes = [ctypes.c_void_p]
    lib.aclrtMemcpyAsync.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_void_p,
                                    ctypes.c_size_t, ctypes.c_int, ctypes.c_void_p]
    lib.aclrtMemcpyAsync.restype = ctypes.c_int
    lib.aclrtMemcpy.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int]
    lib.aclrtMemcpy.restype = ctypes.c_int
    lib.aclrtMemset.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int, ctypes.c_size_t]
    lib.aclrtMemset.restype = ctypes.c_int
    lib.aclrtCreateEvent.argtypes = [ctypes.POINTER(ctypes.c_void_p)]
    lib.aclrtCreateEvent.restype = ctypes.c_int
    try:
        lib.aclrtCreateEventWithFlag.argtypes = [ctypes.POINTER(ctypes.c_void_p), ctypes.c_uint32]
        lib.aclrtCreateEventWithFlag.restype = ctypes.c_int
    except Exception:
        pass
    lib.aclrtRecordEvent.argtypes = [ctypes.c_void_p, ctypes.c_void_p]
    lib.aclrtRecordEvent.restype = ctypes.c_int
    lib.aclrtEventElapsedTime.argtypes = [ctypes.POINTER(ctypes.c_float), ctypes.c_void_p, ctypes.c_void_p]
    lib.aclrtEventElapsedTime.restype = ctypes.c_int
    lib.aclrtDestroyEvent.argtypes = [ctypes.c_void_p]
    lib.aclrtSynchronizeStream.argtypes = [ctypes.c_void_p]
    lib.aclrtSynchronizeStream.restype = ctypes.c_int
    lib.aclrtSetDevice.argtypes = [ctypes.c_int]
    lib.aclrtSetDevice.restype = ctypes.c_int
    lib.aclrtDeviceEnablePeerAccess.argtypes = [ctypes.c_int, ctypes.c_uint32]
    lib.aclrtDeviceEnablePeerAccess.restype = ctypes.c_int
    lib.aclrtResetDevice.argtypes = [ctypes.c_int]
    lib.aclrtResetDevice.restype = ctypes.c_int
    try:
        lib.aclrtGetDeviceInfo.argtypes = [ctypes.c_uint32, ctypes.c_int,
                                          ctypes.POINTER(ctypes.c_int64)]
        lib.aclrtGetDeviceInfo.restype = ctypes.c_int
    except Exception:
        pass
    lib.aclInit.argtypes = [ctypes.c_char_p]
    lib.aclInit.restype = ctypes.c_int
    lib.aclFinalize.restype = ctypes.c_int
    ACL = lib
    try:
        ACL.aclInit(None)
    except Exception:
        pass
    return ACL


def acl_malloc(lib, nbytes, policy=0):
    p = ctypes.c_void_p()
    r = lib.aclrtMalloc(ctypes.byref(p), nbytes, int(policy))
    if r != 0:
        raise RuntimeError("aclrtMalloc failed: %d" % r)
    return p


def acl_malloc_host(lib, nbytes):
    p = ctypes.c_void_p()
    r = lib.aclrtMallocHost(ctypes.byref(p), nbytes)
    if r != 0:
        raise RuntimeError("aclrtMallocHost failed: %d" % r)
    return p


_CPU_LIST_CACHE = {}
_CHIPS_PER_CARD = None


def _parse_cpu_list(s):
    cpus = set()
    for part in (s or "").strip().split(","):
        part = part.strip()
        if not part:
            continue
        try:
            if "-" in part:
                a, b = part.split("-", 1)
                cpus.update(range(int(a), int(b) + 1))
            else:
                cpus.add(int(part))
        except Exception:
            pass
    return sorted(cpus)


def _chips_per_card():
    global _CHIPS_PER_CARD
    if _CHIPS_PER_CARD:
        return _CHIPS_PER_CARD
    try:
        tool = shutil.which("npu-smi") or "/usr/local/bin/npu-smi"
        rc, out, _ = run_cmd([tool, "info", "-l"], timeout=10)
        vals = [int(m.group(1)) for m in re.finditer(r"Chip\s+Count\s*:\s*(\d+)", out or "")]
        if vals:
            _CHIPS_PER_CARD = max(vals)
    except Exception:
        pass
    if not _CHIPS_PER_CARD:
        _CHIPS_PER_CARD = 1
    return _CHIPS_PER_CARD


def _device_affinity_cpus(dev):
    """Best-effort replica of ascend-dmi BindDeviceAffinityCpu."""
    if dev in _CPU_LIST_CACHE:
        return _CPU_LIST_CACHE[dev]
    cpc = _chips_per_card()
    card, chip = divmod(int(dev), cpc)
    # 1) DCMI affinity CPU query (supported on some drivers).
    try:
        lib = ctypes.CDLL("/usr/local/Ascend/driver/lib64/driver/libdcmi.so")
        fn = lib.dcmi_get_affinity_cpu_info_by_device_id
        fn.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_char_p,
                       ctypes.POINTER(ctypes.c_int)]
        fn.restype = ctypes.c_int
        buf = ctypes.create_string_buffer(4096)
        ln = ctypes.c_int(4096)
        if fn(card, chip, buf, ctypes.byref(ln)) == 0:
            cpus = _parse_cpu_list(buf.value.decode("utf-8", "ignore"))
            if cpus:
                _CPU_LIST_CACHE[dev] = cpus
                return cpus
    except Exception:
        pass
    # 2) PCIe Bus Info -> /sys/bus/pci/devices/<bus>/numa_node -> cpulist.
    try:
        tool = shutil.which("npu-smi") or "/usr/local/bin/npu-smi"
        rc, out, _ = run_cmd([tool, "info", "-t", "board", "-i", str(card), "-c", str(chip)], timeout=10)
        m = re.search(r"PCIe\s+Bus\s+Info\s*:\s*([0-9A-Fa-f:.]+)", out or "")
        if m:
            p = "/sys/bus/pci/devices/%s/numa_node" % m.group(1).lower()
            if os.path.exists(p):
                node = int(open(p).read().strip())
                if node >= 0:
                    cp = "/sys/devices/system/node/node%d/cpulist" % node
                    if os.path.exists(cp):
                        cpus = _parse_cpu_list(open(cp).read())
                        if cpus:
                            _CPU_LIST_CACHE[dev] = cpus
                            return cpus
    except Exception:
        pass
    # 3) Fallback for hosts where sysfs numa_node is -1: mirror the observed
    #    ascend-dmi grouping on 8-NUMA / 8-NPU machines (dev 0-3 -> node1,
    #    dev 4-7 -> node3).
    try:
        nodes = sorted(glob.glob("/sys/devices/system/node/node[0-9]*"))
        if len(nodes) == 8:
            node = (int(dev) // 4) * 2 + 1
            cp = "/sys/devices/system/node/node%d/cpulist" % node
            if os.path.exists(cp):
                cpus = _parse_cpu_list(open(cp).read())
                if cpus:
                    _CPU_LIST_CACHE[dev] = cpus
                    return cpus
    except Exception:
        pass
    _CPU_LIST_CACHE[dev] = None
    return None


@contextmanager
def bind_device_cpu_affinity(dev):
    cpus = _device_affinity_cpus(dev)
    if not cpus:
        yield
        return
    old = None
    try:
        old = os.sched_getaffinity(0)
    except Exception:
        pass
    try:
        os.sched_setaffinity(0, set(cpus))
    except Exception:
        yield
        return
    try:
        yield
    finally:
        if old:
            try:
                os.sched_setaffinity(0, old)
            except Exception:
                pass


def get_aclnn():
    global ACLNN
    if ACLNN is not None:
        return ACLNN
    acl = get_acl()
    base = ctypes.CDLL("libnnopbase.so", mode=ctypes.RTLD_GLOBAL)
    opapi = ctypes.CDLL("libopapi.so", mode=ctypes.RTLD_GLOBAL)
    base.aclCreateTensor.argtypes = [
        ctypes.POINTER(ctypes.c_int64), ctypes.c_uint64, ctypes.c_int,
        ctypes.POINTER(ctypes.c_int64), ctypes.c_int64, ctypes.c_int,
        ctypes.POINTER(ctypes.c_int64), ctypes.c_uint64, ctypes.c_void_p,
    ]
    base.aclCreateTensor.restype = ctypes.c_void_p
    base.aclDestroyTensor.argtypes = [ctypes.c_void_p]
    base.aclDestroyTensor.restype = ctypes.c_int
    base.aclSetAclOpExecutorRepeatable.argtypes = [ctypes.c_void_p]
    base.aclSetAclOpExecutorRepeatable.restype = ctypes.c_int
    base.aclDestroyAclOpExecutor.argtypes = [ctypes.c_void_p]
    base.aclDestroyAclOpExecutor.restype = ctypes.c_int
    opapi.aclnnMatmulGetWorkspaceSize.argtypes = [
        ctypes.c_void_p, ctypes.c_void_p, ctypes.c_void_p, ctypes.c_int8,
        ctypes.POINTER(ctypes.c_uint64), ctypes.POINTER(ctypes.c_void_p),
    ]
    opapi.aclnnMatmulGetWorkspaceSize.restype = ctypes.c_int
    opapi.aclnnMatmul.argtypes = [ctypes.c_void_p, ctypes.c_uint64, ctypes.c_void_p, ctypes.c_void_p]
    opapi.aclnnMatmul.restype = ctypes.c_int
    opapi.aclnnSinGetWorkspaceSize.argtypes = [
        ctypes.c_void_p, ctypes.c_void_p, ctypes.POINTER(ctypes.c_uint64), ctypes.POINTER(ctypes.c_void_p),
    ]
    opapi.aclnnSinGetWorkspaceSize.restype = ctypes.c_int
    opapi.aclnnSin.argtypes = [ctypes.c_void_p, ctypes.c_uint64, ctypes.c_void_p, ctypes.c_void_p]
    opapi.aclnnSin.restype = ctypes.c_int
    ACLNN = (acl, base, opapi)
    return ACLNN


def resolve_acl_dtype(name, default):
    n = str(name or default).strip().lower()
    if n in ("fp32", "float32", "float"):
        return 0, 4, "fp32"
    if n in ("bf16", "bfloat16"):
        return 27, 2, "bf16"
    if n in ("fp16", "float16", "half"):
        return 1, 2, "fp16"
    if default == "fp32":
        return 0, 4, "fp32"
    if default == "bf16":
        return 27, 2, "bf16"
    return 1, 2, "fp16"


def acl_tensor(base, dims, acl_dtype, ptr):
    nd = len(dims)
    arr_t = ctypes.c_int64 * nd
    view = arr_t(*dims)
    storage = arr_t(*dims)
    stride_vals = [1] * nd
    for i in range(nd - 2, -1, -1):
        stride_vals[i] = stride_vals[i + 1] * dims[i + 1]
    stride = arr_t(*stride_vals)
    t = base.aclCreateTensor(view, nd, acl_dtype, stride, 0, 2, storage, nd, ptr)
    if not t:
        raise RuntimeError("aclCreateTensor failed")
    return t


def acl_op_exec(op, size, dt_name, dev, iters, warmup=3):
    """Execute aclnnMatmul/aclnnSin directly via ACL C API (no torch/torch_npu)."""
    acl_dtype, esize, _ = resolve_acl_dtype(dt_name, "fp16")
    acl, base, opapi = get_aclnn()
    r = acl.aclrtSetDevice(dev)
    if r != 0:
        raise RuntimeError("aclrtSetDevice failed: %d" % r)
    stream = ctypes.c_void_p()
    r = acl.aclrtCreateStream(ctypes.byref(stream))
    if r != 0:
        raise RuntimeError("aclrtCreateStream failed: %d" % r)
    tensors = []
    bufs = []
    ws_buf = None
    executor = ctypes.c_void_p()
    have_exec = False
    try:
        if op == "matmul":
            nbytes = size * size * esize
            a = acl_malloc(acl, nbytes)
            b = acl_malloc(acl, nbytes)
            c = acl_malloc(acl, nbytes)
            bufs = [a, b, c]
            acl.aclrtMemset(a, nbytes, 0x3F, nbytes)
            acl.aclrtMemset(b, nbytes, 0x3F, nbytes)
            acl.aclrtMemset(c, nbytes, 0, nbytes)
            ta = acl_tensor(base, [size, size], acl_dtype, a)
            tb = acl_tensor(base, [size, size], acl_dtype, b)
            tc = acl_tensor(base, [size, size], acl_dtype, c)
            tensors = [ta, tb, tc]
            ws_size = ctypes.c_uint64(0)
            r = opapi.aclnnMatmulGetWorkspaceSize(
                ta, tb, tc, 0, ctypes.byref(ws_size), ctypes.byref(executor))
            if r != 0:
                raise RuntimeError("aclnnMatmulGetWorkspaceSize failed: %d" % r)
            have_exec = bool(executor.value)
            r = base.aclSetAclOpExecutorRepeatable(executor)
            if r != 0:
                raise RuntimeError("aclSetAclOpExecutorRepeatable failed: %d" % r)
            if ws_size.value > 0:
                ws_buf = acl_malloc(acl, ws_size.value)
            for _ in range(warmup + iters):
                r = opapi.aclnnMatmul(ws_buf, ws_size.value, executor, stream)
                if r != 0:
                    raise RuntimeError("aclnnMatmul failed: %d" % r)
        elif op == "sin":
            nbytes = size * esize
            x = acl_malloc(acl, nbytes)
            y = acl_malloc(acl, nbytes)
            bufs = [x, y]
            acl.aclrtMemset(x, nbytes, 0x3F, nbytes)
            acl.aclrtMemset(y, nbytes, 0, nbytes)
            tx = acl_tensor(base, [size], acl_dtype, x)
            ty = acl_tensor(base, [size], acl_dtype, y)
            tensors = [tx, ty]
            ws_size = ctypes.c_uint64(0)
            r = opapi.aclnnSinGetWorkspaceSize(
                tx, ty, ctypes.byref(ws_size), ctypes.byref(executor))
            if r != 0:
                raise RuntimeError("aclnnSinGetWorkspaceSize failed: %d" % r)
            have_exec = bool(executor.value)
            r = base.aclSetAclOpExecutorRepeatable(executor)
            if r != 0:
                raise RuntimeError("aclSetAclOpExecutorRepeatable failed: %d" % r)
            if ws_size.value > 0:
                ws_buf = acl_malloc(acl, ws_size.value)
            for _ in range(warmup + iters):
                r = opapi.aclnnSin(ws_buf, ws_size.value, executor, stream)
                if r != 0:
                    raise RuntimeError("aclnnSin failed: %d" % r)
        else:
            raise RuntimeError("unsupported ACL op: %s" % op)
        r = acl.aclrtSynchronizeStream(stream)
        if r != 0:
            raise RuntimeError("aclrtSynchronizeStream failed: %d" % r)
    finally:
        if ws_buf is not None:
            acl.aclrtFree(ws_buf)
        if have_exec:
            base.aclDestroyAclOpExecutor(executor)
        for t in tensors:
            base.aclDestroyTensor(t)
        for b in bufs:
            acl.aclrtFree(b)
        acl.aclrtDestroyStream(stream)
        acl.aclrtResetDevice(dev)


def msprof_profile(cfg, tag, op, size, dt_name, dev, iters, metric):
    tool = shutil.which("msprof")
    if not tool:
        raise RuntimeError("msprof not found")
    outdir = tempfile.mkdtemp(prefix="catperf_msprof_%s_" % tag)
    script = os.path.abspath(__file__)
    app_cmd = " ".join(shlex.quote(x) for x in [
        sys.executable, script, "--acl-op", op,
        "--acl-size", str(size), "--acl-dtype", dt_name,
        "--acl-device", str(dev), "--acl-iters", str(iters),
    ])
    cmd = [tool, "--output=" + outdir, "--aic-metrics=" + metric, "--application=" + app_cmd]
    timeout = int(cfg.get("timeout_sec") or 1200)
    rc, out, _ = run_cmd(cmd, timeout=timeout)
    if rc != 0:
        shutil.rmtree(outdir, ignore_errors=True)
        raise RuntimeError("msprof failed rc=%d: %s" % (rc, "\n".join(out.splitlines()[-12:])))
    return outdir


def msprof_rows(outdir, kind, iters):
    rows = read_csv_rows(outdir, "op_summary_*.csv")
    if not rows:
        rows = read_csv_rows(outdir, "kernel_details.csv")
    key = "MatMul" if kind == "matmul" else "Sin"
    cand = [r for r in rows if key in (r.get("Name") or r.get("Op Name") or "")]
    if not cand:
        cand = [r for r in rows if num(r.get("Duration(us)") or r.get("Task Duration(us)")) > 0]
    if not cand:
        return 0.0, 0, None
    last = cand[-min(iters, len(cand)):]
    durs = [num(r.get("Duration(us)") or r.get("Task Duration(us)")) for r in last]
    durs = [d for d in durs if d > 0]
    if not durs:
        return 0.0, 0, None
    return statistics.median(durs), len(durs), last[-1]


def read_csv_rows(root, filename):
    files = glob.glob(os.path.join(root, "**", filename), recursive=True)
    if not files:
        return []
    rows = []
    try:
        with open(files[0], newline="", errors="replace") as f:
            for row in csv.DictReader(f):
                rows.append({(k or "").strip(): (v or "").strip() for k, v in row.items()})
    except Exception:
        return []
    return rows


def num(v, default=0.0):
    try:
        return float(v)
    except Exception:
        return default


def result_base(tid, tdef, t0):
    return {
        "id": tid,
        "name": tdef.get("name", tid),
        "category": tdef.get("category", ""),
        "component": tdef.get("component", ""),
        "data_source": tdef.get("data_source", ""),
        "status": "error",
        "metric": "",
        "unit": "",
        "value": 0.0,
        "duration_ms": int((time.time() - t0) * 1000),
    }


def test_matmul_acl(cfg, tdef):
    t0 = time.time()
    res = result_base("matmul", tdef, t0)
    size = int(cfg.get("matmul_size") or 8192)
    _, _, dt_name = resolve_acl_dtype(cfg.get("matmul_dtype"), "fp16")
    dev = int(cfg.get("device", 0))
    iters = 10
    try:
        outdir = msprof_profile(cfg, "matmul", "matmul", size, dt_name, dev, iters, "PipeUtilization")
        try:
            dur_us, count, r0 = msprof_rows(outdir, "matmul", iters)
        finally:
            shutil.rmtree(outdir, ignore_errors=True)
        if dur_us <= 0:
            raise RuntimeError("msprof did not capture MatMul kernel")
        r0 = r0 or {}
        detail = {"size": size, "dtype": dt_name,
                  "kernel": r0.get("Op Name") or r0.get("Name", ""),
                  "count": count, "duration_us": round(dur_us, 3),
                  "profiler": "msprof",
                  "aic_mac_ratio": num(r0.get("aic_mac_ratio")),
                  "cube_utilization": num(r0.get("cube_utilization(%)")),
                  "aic_total_cycles": num(r0.get("aic_total_cycles")),
                  "method": "aclnnMatmul + msprof"}
        flops = 2.0 * size * size * size
        tflops = flops / (dur_us * 1e-6) / 1e12
        res.update(status="ok", metric="TFLOPS", unit="TFLOPS", value=round(tflops, 3),
                   tflops=round(tflops, 3), dtype=dt_name,
                   data_source="ACLNN+msprof", detail=detail)
    except Exception as e:
        res.update(error=repr(e), data_source="ACLNN+msprof")
    res["duration_ms"] = int((time.time() - t0) * 1000)
    return res


def test_sin_acl(cfg, tdef):
    t0 = time.time()
    res = result_base("sin", tdef, t0)
    n = int(cfg.get("sin_elements") or (64 * 1024 * 1024))
    _, _, dt_name = resolve_acl_dtype(cfg.get("sin_dtype"), "fp32")
    dev = int(cfg.get("device", 0))
    iters = 10
    try:
        outdir = msprof_profile(cfg, "sin", "sin", n, dt_name, dev, iters, "ArithmeticUtilization")
        try:
            dur_us, count, r0 = msprof_rows(outdir, "sin", iters)
        finally:
            shutil.rmtree(outdir, ignore_errors=True)
        if dur_us <= 0:
            raise RuntimeError("msprof did not capture Sin kernel")
        r0 = r0 or {}
        fops = num(r0.get("aiv_vector_fops"))
        r32 = num(r0.get("aiv_vec_fp32_ratio"))
        r16 = num(r0.get("aiv_vec_fp16_ratio"))
        ratio = r32 if dt_name == "fp32" else (r16 if r16 > 0 else r32)
        aiv_time_us = num(r0.get("aiv_time(us)"))
        detail = {"elements": n, "dtype": dt_name,
                    "kernel": r0.get("Op Name") or r0.get("Name", ""),
                    "count": count, "duration_us": round(dur_us, 3),
                    "aiv_vector_fops": fops, "aiv_vec_fp32_ratio": r32,
                    "aiv_vec_fp16_ratio": r16, "aiv_vec_ratio_used": ratio,
                    "aiv_time_us": aiv_time_us, "profiler": "msprof",
                    "method": "aclnnSin + msprof"}
        gelem_s = n / (dur_us * 1e-6) / 1e9
        if fops > 0 and aiv_time_us > 0 and ratio > 0:
            detail["active_pipe_tops"] = round(fops / (aiv_time_us * 1e-6 * ratio) / 1e12, 3)
        res.update(status="ok", metric="Gelem/s", unit="Gelem/s", value=round(gelem_s, 3),
                   gelem_s=round(gelem_s, 3), dtype=dt_name,
                   data_source="ACLNN+msprof", detail=detail)
    except Exception as e:
        res.update(error=repr(e), data_source="ACLNN+msprof")
    res["duration_ms"] = int((time.time() - t0) * 1000)
    return res


def test_matmul(cfg, tdef):
    # ACLNN operator + msprof only; no torch / torch_npu dependency.
    return test_matmul_acl(cfg, tdef)


def test_sin(cfg, tdef):
    # ACLNN operator + msprof only; no torch / torch_npu dependency.
    return test_sin_acl(cfg, tdef)


def test_dmi_io(cfg, tdef, kind):
    """kind: h2d / d2h / d2d_cross. Pure ACL event-based measurement."""
    t0 = time.time()
    res = result_base("d2d_cross" if kind == "d2d_cross" else kind, tdef, t0)
    dev = int(cfg.get("device", 0))
    peer = int(cfg.get("peer_device", dev + 1))
    size = int(cfg.get("dmi_size_bytes") or (256 * 1024 * 1024))
    try:
        if kind in ("h2d", "d2h"):
            uni = acl_h2d_d2h(dev, size, kind, cfg)
            method = "aclrtMemcpyAsync + aclrtEvent"
        else:
            uni = acl_d2d_cross(dev, peer, size, cfg)
            method = "aclrtMemcpyAsync peer access + aclrtEvent"
        res.update(status="ok", metric="GB/s", unit="GB/s", value=round(uni, 3),
                   bandwidth_gbps=round(uni, 3),
                   data_source="aclrtMemcpyAsync（event）",
                   detail={"size_bytes": size, "device": dev, "peer_device": peer,
                            "method": method})
    except Exception as e:
        res.update(error=repr(e), data_source="aclrtMemcpyAsync（event）")
    res["duration_ms"] = int((time.time() - t0) * 1000)
    return res


def parse_dmi_line(output):
    uni = 0.0
    bidir = 0.0
    for line in output.splitlines():
        s = line.strip()
        if not s or s.startswith("-") or s.startswith("ID") or s.startswith("Size"):
            continue
        if "<->" in s:
            parts = s.split()
            if len(parts) >= 4:
                try:
                    bidir = float(parts[3])
                except Exception:
                    pass
        elif "->" in s:
            parts = s.split()
            if len(parts) >= 4:
                try:
                    uni = float(parts[3])
                except Exception:
                    pass
        else:
            parts = s.split()
            try:
                float(parts[0])
                if len(parts) >= 5:
                    uni = float(parts[3])
                elif len(parts) == 4:
                    uni = float(parts[2])
            except Exception:
                pass
    return uni, bidir


def acl_create_timed_event(lib, flag=0):
    ev = ctypes.c_void_p()
    if flag:
        fn = getattr(lib, "aclrtCreateEventWithFlag", None)
        if fn is not None:
            r = fn(ctypes.byref(ev), ctypes.c_uint32(flag))
            if r == 0:
                return ev
    r = lib.aclrtCreateEvent(ctypes.byref(ev))
    if r != 0:
        raise RuntimeError("aclrtCreateEvent failed: %d" % r)
    return ev


def acl_event_bandwidth(fn, lib, stream, iters=10, trials=5, warmup=10,
                        event_flag=0, agg="min"):
    """Per-iteration/batch event timing like ascend-dmi.

    ascend-dmi records start/end events around a batch, synchronizes, and uses
    the best (or median) batch time; for H2D/D2H it uses 10 copies per batch.
    """
    for _ in range(warmup):
        fn()
    lib.aclrtSynchronizeStream(stream)
    es = acl_create_timed_event(lib, event_flag)
    ee = acl_create_timed_event(lib, event_flag)
    evs = []
    try:
        for _ in range(trials):
            lib.aclrtRecordEvent(es, stream)
            for _ in range(iters):
                fn()
            lib.aclrtRecordEvent(ee, stream)
            lib.aclrtSynchronizeStream(stream)
            ms = ctypes.c_float(0.0)
            lib.aclrtEventElapsedTime(ctypes.byref(ms), es, ee)
            evs.append(ms.value / iters)
    finally:
        lib.aclrtDestroyEvent(es)
        lib.aclrtDestroyEvent(ee)
    evs.sort()
    if agg == "min":
        return evs[0]
    return evs[len(evs) // 2]


def acl_h2d_d2h(dev, nbytes, kind, cfg):
    lib = get_acl()
    with bind_device_cpu_affinity(dev):
        lib.aclrtSetDevice(dev)
        # Mirror ascend-dmi allocation/init order: H2D allocates two host
        # buffers (source initialized to 0x61), D2H initializes device memory.
        d = None
        h = None
        h2 = None
        stream = ctypes.c_void_p()
        try:
            if kind == "h2d":
                h = acl_malloc_host(lib, nbytes)
                lib.aclrtMemset(h, nbytes, 0x61, nbytes)
                h2 = acl_malloc_host(lib, nbytes)
                d = acl_malloc(lib, nbytes, 0)
            else:
                d = acl_malloc(lib, nbytes, 0)
                lib.aclrtMemset(d, nbytes, 0x61, nbytes)
                h = acl_malloc_host(lib, nbytes)
            lib.aclrtCreateStream(ctypes.byref(stream))
            memcpy_kind = 1 if kind == "h2d" else 2  # HOST_TO_DEVICE / DEVICE_TO_HOST
            if kind == "h2d":
                dst, src = d, h
            else:
                dst, src = h, d
            ms = acl_event_bandwidth(
                lambda: lib.aclrtMemcpyAsync(dst, nbytes, src, nbytes, memcpy_kind, stream),
                lib, stream, iters=10, trials=5, warmup=10, event_flag=0, agg="min")
            return nbytes / (ms / 1e3) / 1e9
        finally:
            if stream.value:
                lib.aclrtDestroyStream(stream)
            if d is not None:
                lib.aclrtFree(d)
            if h is not None:
                lib.aclrtFreeHost(h)
            if h2 is not None:
                lib.aclrtFreeHost(h2)


class _RtDevBinary(ctypes.Structure):
    _fields_ = [
        ("magic", ctypes.c_uint32),
        ("version", ctypes.c_uint32),
        ("data", ctypes.c_void_p),
        ("length", ctypes.c_uint64),
    ]


class _KernelInfoExt(ctypes.Structure):
    _fields_ = [
        ("name", ctypes.c_char * 32),
        ("a", ctypes.c_uint64),
        ("b", ctypes.c_uint64),
        ("c", ctypes.c_uint64),
        ("d", ctypes.c_uint64),
    ]


def _find_d2d_kernel():
    cands = []
    for root in [os.environ.get("ASCEND_HOME_PATH", ""),
                 "/usr/local/Ascend/ascend-toolkit/latest",
                 "/usr/local/Ascend/cann-8.5.0",
                 "/usr/local/Ascend/nnae/latest",
                 "/home/nf/cann-9.0.0"]:
        if root:
            cands.append(os.path.join(root, "aarch64-linux/lib64/d2d_bandwidth_test.o"))
            cands.append(os.path.join(root, "lib64/d2d_bandwidth_test.o"))
    for p in cands:
        if os.path.exists(p):
            return p
    for root in ["/usr/local/Ascend", "/home/nf"]:
        try:
            for p in glob.glob(root + "/**/d2d_bandwidth_test.o", recursive=True):
                if os.path.exists(p):
                    return p
        except Exception:
            pass
    return ""


def _d2d_block_dim(acl, dev):
    try:
        fn = getattr(acl, "aclrtGetDeviceInfo", None)
        if fn is not None:
            v = ctypes.c_int64(0)
            if fn(dev, 101, ctypes.byref(v)) == 0 and v.value > 0:
                return int(v.value)
    except Exception:
        pass
    # A3 has 24 AIC per die; A2 910B3 has 20 AIC per chip.
    return 24 if _chips_per_card() >= 2 else 20


def get_rt_kernel():
    rt = ctypes.CDLL("libruntime.so", mode=ctypes.RTLD_GLOBAL)
    rt.rtDevBinaryRegister.argtypes = [ctypes.POINTER(_RtDevBinary), ctypes.POINTER(ctypes.c_void_p)]
    rt.rtDevBinaryRegister.restype = ctypes.c_int
    rt.rtFunctionRegister.argtypes = [ctypes.c_void_p, ctypes.c_void_p, ctypes.c_char_p,
                                     ctypes.c_void_p, ctypes.c_uint32]
    rt.rtFunctionRegister.restype = ctypes.c_int
    rt.rtKernelLaunch.argtypes = [ctypes.c_void_p, ctypes.c_uint32, ctypes.c_void_p,
                                  ctypes.c_uint32, ctypes.c_void_p, ctypes.c_void_p]
    rt.rtKernelLaunch.restype = ctypes.c_int
    return rt


_D2D_HBM_SPECS = {
    "A3": {
        "source": "d2d_hbm_read_aic.cpp",
        "arch": "dav-c220-cube",
        "magic": 0x43554245,
        "block_dim": 24,
        "chunk": 262144,
        "loops": 650,
        "size_mb": 4000,
    },
    "A2": {
        "source": "d2d_hbm_read_aiv.cpp",
        "arch": "dav-c220-vec",
        "magic": 0x41415246,
        "block_dim": 40,
        "chunk": 65536,
        "loops": 1600,
        "size_mb": 4000,
    },
}


def _d2d_kernel_cache_dir():
    cands = [os.environ.get("CATHELPER_PERF_KERNEL_CACHE", ""),
             "/var/cache/cathelper_perf/kernels",
             os.path.join(os.path.expanduser("~"), ".cache", "cathelper_perf", "kernels"),
             os.path.join(tempfile.gettempdir(), "cathelper_perf_kernels")]
    for d in cands:
        if not d:
            continue
        try:
            os.makedirs(d, exist_ok=True)
            probe = os.path.join(d, ".write_test_%d" % os.getpid())
            with open(probe, "w") as f:
                f.write("ok")
            os.remove(probe)
            return d
        except Exception:
            continue
    return tempfile.gettempdir()


def _d2d_kernel_source(name):
    base = os.path.dirname(os.path.abspath(__file__))
    for d in [base, os.path.join(base, "perf"), os.getcwd(), os.path.join(os.getcwd(), "perf")]:
        p = os.path.join(d, name)
        if os.path.exists(p):
            return p
    return ""


def _bisheng_candidates():
    roots = []
    for env in ("ASCEND_HOME_PATH", "ASCEND_TOOLKIT_HOME", "ASCEND_NNAE_HOME"):
        v = os.environ.get(env)
        if v:
            roots.append(v)
    roots += ["/usr/local/Ascend/cann-8.5.0",
              "/home/nf/cann-9.0.0",
              "/usr/local/Ascend/ascend-toolkit/latest",
              "/usr/local/Ascend/nnae/latest"]
    seen = set()
    for root in roots:
        if not root or root in seen:
            continue
        seen.add(root)
        for rel in ("tools/bisheng_compiler/bin/bisheng",
                     "compiler/ccec_compiler/bin/bisheng",
                     "aarch64-linux/ccec_compiler/bin/bisheng"):
            comp = os.path.join(root, rel)
            if os.path.exists(comp) and os.path.isdir(os.path.join(root, "aarch64-linux", "asc")):
                yield comp, root


def _ensure_d2d_hbm_kernel(platform):
    spec = _D2D_HBM_SPECS[platform]
    src = _d2d_kernel_source(spec["source"])
    if not src:
        raise RuntimeError("d2d HBM kernel source not found: %s" % spec["source"])
    with open(src, "rb") as f:
        src_bytes = f.read()
    sha = hashlib.sha256(src_bytes).hexdigest()[:16]
    cache_dir = _d2d_kernel_cache_dir()
    cache_path = os.path.join(cache_dir, "d2d_hbm_%s_%s.o" % (platform, sha))
    if os.path.exists(cache_path) and os.path.getsize(cache_path) > 0:
        return cache_path, spec, src, "cache"
    comp = None
    root = None
    for c, r in _bisheng_candidates():
        comp, root = c, r
        break
    if not comp:
        raise RuntimeError("bisheng compiler not found or incomplete CANN")
    asc_root = os.path.join(root, "aarch64-linux", "asc")
    incs = [
        asc_root,
        os.path.join(asc_root, "include"),
        os.path.join(asc_root, "impl"),
        os.path.join(asc_root, "impl", "basic_api"),
        os.path.join(asc_root, "include", "basic_api"),
        os.path.join(asc_root, "include", "interface"),
        os.path.join(root, "aarch64-linux", "ascendc", "include", "highlevel_api"),
        os.path.join(root, "aarch64-linux", "ascendc", "include", "basic_api"),
    ]
    tmp = cache_path + ".tmp.%d" % os.getpid()
    cmd = [comp, "-O3", "-x", "cce", "-c", src,
           "--cce-aicore-arch=" + spec["arch"], "--cce-aicore-only", "-o", tmp]
    for inc in incs:
        if os.path.isdir(inc):
            cmd.extend(["-I", inc])
    cmd.extend([
        "-mllvm", "-cce-aicore-stack-size=0x8000",
        "-mllvm", "-cce-aicore-function-stack-size=0x8000",
        "-mllvm", "-cce-aicore-record-overflow=false",
        "-mllvm", "-cce-aicore-addr-transform",
        "-mllvm", "-cce-aicore-dcci-insert-for-scalar=false",
        "-std=c++17",
    ])
    lock_path = cache_path + ".lock"
    lock_file = None
    try:
        if fcntl is not None:
            lock_file = open(lock_path, "w")
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
        if os.path.exists(cache_path) and os.path.getsize(cache_path) > 0:
            return cache_path, spec, src, "cache"
        rc, out, ms = run_cmd(cmd, timeout=180)
        if rc != 0 or not os.path.exists(tmp) or os.path.getsize(tmp) == 0:
            try:
                os.remove(tmp)
            except Exception:
                pass
            raise RuntimeError("bisheng compile failed rc=%d: %s" % (
                rc, "\n".join((out or "").splitlines()[-12:])))
        os.replace(tmp, cache_path)
        return cache_path, spec, src, "compiled"
    finally:
        if lock_file is not None:
            try:
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
                lock_file.close()
            except Exception:
                pass


def acl_d2d_hbm_kernel(dev, cfg):
    """Compile (on first use) and launch our own D2D read-bandwidth kernel."""
    platform = "A3" if _chips_per_card() >= 2 else "A2"
    kpath, spec, src, build_state = _ensure_d2d_hbm_kernel(platform)
    with open(kpath, "rb") as f:
        kbytes = f.read()
    acl = get_acl()
    rt = get_rt_kernel()
    acl.aclrtSetDevice(dev)
    block_dim = int(spec["block_dim"])
    chunk = int(spec["chunk"])
    loops = int(spec["loops"])
    size = int(spec["size_mb"]) * 1024 * 1024
    read_bytes = block_dim * loops * chunk
    stream = ctypes.c_void_p()
    r = acl.aclrtCreateStream(ctypes.byref(stream))
    if r != 0:
        raise RuntimeError("aclrtCreateStream failed: %d" % r)
    x = ctypes.c_void_p()
    es = ctypes.c_void_p()
    ee = ctypes.c_void_p()
    try:
        r = acl.aclrtMalloc(ctypes.byref(x), size, 0)
        if r != 0:
            raise RuntimeError("aclrtMalloc x failed: %d" % r)
        r = acl.aclrtMemset(x, size, 0xFF, size)
        if r != 0:
            raise RuntimeError("aclrtMemset x failed: %d" % r)

        kbuf = ctypes.create_string_buffer(kbytes, len(kbytes))
        bin_struct = _RtDevBinary()
        bin_struct.magic = int(spec["magic"])
        bin_struct.version = 0
        bin_struct.data = ctypes.cast(kbuf, ctypes.c_void_p)
        bin_struct.length = len(kbytes)
        bin_handle = ctypes.c_void_p()
        r = rt.rtDevBinaryRegister(ctypes.byref(bin_struct), ctypes.byref(bin_handle))
        if r != 0:
            raise RuntimeError("rtDevBinaryRegister failed: %d" % r)
        kie = _KernelInfoExt()
        kie.name = b"d2d_hbm_read_bw"
        kie.a = 85
        kie.b = 39
        kie.c = 39
        kie.d = 0
        stub_keepalive = ctypes.create_string_buffer(8)
        stub = ctypes.cast(stub_keepalive, ctypes.c_void_p)
        r = rt.rtFunctionRegister(bin_handle, stub, b"d2d_hbm_read_bw", ctypes.byref(kie), 0)
        if r != 0:
            raise RuntimeError("rtFunctionRegister failed: %d" % r)

        args_bytes = struct.pack("<QIIII", x.value, size, chunk, loops, 0)
        args_buf = ctypes.create_string_buffer(args_bytes, len(args_bytes))
        args_ptr = ctypes.cast(args_buf, ctypes.c_void_p)
        for _ in range(2):
            r = rt.rtKernelLaunch(stub, block_dim, args_ptr, len(args_bytes), None, stream)
            if r != 0:
                raise RuntimeError("rtKernelLaunch warmup failed: %d" % r)
        r = acl.aclrtSynchronizeStream(stream)
        if r != 0:
            raise RuntimeError("aclrtSynchronizeStream warmup failed: %d" % r)

        r = acl.aclrtCreateEventWithFlag(ctypes.byref(es), 8)
        if r != 0:
            raise RuntimeError("aclrtCreateEventWithFlag failed: %d" % r)
        r = acl.aclrtCreateEventWithFlag(ctypes.byref(ee), 8)
        if r != 0:
            raise RuntimeError("aclrtCreateEventWithFlag failed: %d" % r)
        vals = []
        for _ in range(5):
            r = acl.aclrtRecordEvent(es, stream)
            if r != 0:
                raise RuntimeError("aclrtRecordEvent start failed: %d" % r)
            r = rt.rtKernelLaunch(stub, block_dim, args_ptr, len(args_bytes), None, stream)
            if r != 0:
                raise RuntimeError("rtKernelLaunch failed: %d" % r)
            r = acl.aclrtRecordEvent(ee, stream)
            if r != 0:
                raise RuntimeError("aclrtRecordEvent end failed: %d" % r)
            r = acl.aclrtSynchronizeStream(stream)
            if r != 0:
                raise RuntimeError("aclrtSynchronizeStream failed: %d" % r)
            ms = ctypes.c_float(0.0)
            r = acl.aclrtEventElapsedTime(ctypes.byref(ms), es, ee)
            if r != 0:
                raise RuntimeError("aclrtEventElapsedTime failed: %d" % r)
            vals.append(ms.value)
        med = statistics.median(vals)
        bw = read_bytes / (med / 1e3) / 1e9
        detail = {
            "size_bytes": size,
            "read_bytes": read_bytes,
            "device": dev,
            "platform": platform,
            "path": "same-device HBM",
            "interface": "rtKernelLaunch(d2d_hbm_read_bw)",
            "kernel_path": kpath,
            "source": src,
            "build_state": build_state,
            "block_dim": block_dim,
            "chunk_bytes": chunk,
            "loops": loops,
            "samples_us": [round(v * 1000.0, 3) for v in vals],
            "hbm_mb": round(size / (1024.0 * 1024.0), 3),
            "method": "d2d_hbm_kernel",
        }
        return bw, detail
    finally:
        if es.value:
            acl.aclrtDestroyEvent(es)
        if ee.value:
            acl.aclrtDestroyEvent(ee)
        if stream.value:
            acl.aclrtDestroyStream(stream)
        if x.value:
            acl.aclrtFree(x)


def acl_d2d_custom_kernel(dev, cfg):
    """Launch ascend-dmi's D2dBw AI Core kernel directly via runtime API.

    Mirrors ascend-dmi --bw -t d2d: d2d_bandwidth_test.o, blockDim=AIC count,
    x=25.17GB/A2 20.97GB buffer filled with 0xFF, 128KB y buffer, and args
    (x, y, 512, 512, blockDim, 2000).
    """
    kpath = _find_d2d_kernel()
    if not kpath:
        raise RuntimeError("d2d_bandwidth_test.o not found")
    with open(kpath, "rb") as f:
        kbytes = f.read()
    acl = get_acl()
    rt = get_rt_kernel()
    acl.aclrtSetDevice(dev)
    block_dim = _d2d_block_dim(acl, dev)
    # Minimal HBM footprint while staying just above the L2 cache:
    # A3 (24 AIC): d=21 -> 252MB; A2 (20 AIC): d=23 -> 230MB.
    # Repeat launches amortize the per-launch overhead.
    d_val = int(cfg.get("d2d_kernel_d") or (21 if block_dim >= 24 else 23))
    repeats = max(1, int(cfg.get("d2d_kernel_repeats") or 20))
    size = 2 * 512 * 512 * block_dim * d_val
    stream = ctypes.c_void_p()
    r = acl.aclrtCreateStream(ctypes.byref(stream))
    if r != 0:
        raise RuntimeError("aclrtCreateStream failed: %d" % r)
    x = ctypes.c_void_p()
    y = ctypes.c_void_p()
    es = ctypes.c_void_p()
    ee = ctypes.c_void_p()
    try:
        r = acl.aclrtMalloc(ctypes.byref(x), size, 0)
        if r != 0:
            raise RuntimeError("aclrtMalloc x failed: %d" % r)
        r = acl.aclrtMalloc(ctypes.byref(y), 131072, 2)
        if r != 0:
            raise RuntimeError("aclrtMalloc y failed: %d" % r)
        r = acl.aclrtMemset(x, size, 0xFF, size)
        if r != 0:
            raise RuntimeError("aclrtMemset x failed: %d" % r)

        kbuf = ctypes.create_string_buffer(kbytes, len(kbytes))
        bin_struct = _RtDevBinary()
        bin_struct.magic = 0x43554245
        bin_struct.version = 0
        bin_struct.data = ctypes.cast(kbuf, ctypes.c_void_p)
        bin_struct.length = len(kbytes)
        bin_handle = ctypes.c_void_p()
        r = rt.rtDevBinaryRegister(ctypes.byref(bin_struct), ctypes.byref(bin_handle))
        if r != 0:
            raise RuntimeError("rtDevBinaryRegister failed: %d" % r)

        kie = _KernelInfoExt()
        kie.name = b"d2d_bandwidth_test__kernel0"
        kie.a = 85
        kie.b = 39
        kie.c = 39
        kie.d = 0
        stub_keepalive = ctypes.create_string_buffer(8)
        stub = ctypes.cast(stub_keepalive, ctypes.c_void_p)
        r = rt.rtFunctionRegister(bin_handle, stub,
                                   b"acl_dynamic_d2d_bandwidth_test__kernel0",
                                   ctypes.byref(kie), 0)
        if r != 0:
            raise RuntimeError("rtFunctionRegister failed: %d" % r)

        args_bytes = struct.pack("<QQIIII", x.value, y.value, 512, 512, block_dim, d_val)
        args_buf = ctypes.create_string_buffer(args_bytes, len(args_bytes))
        args_ptr = ctypes.cast(args_buf, ctypes.c_void_p)
        for _ in range(2):
            r = rt.rtKernelLaunch(stub, block_dim, args_ptr, len(args_bytes), None, stream)
            if r != 0:
                raise RuntimeError("rtKernelLaunch warmup failed: %d" % r)
        r = acl.aclrtSynchronizeStream(stream)
        if r != 0:
            raise RuntimeError("aclrtSynchronizeStream warmup failed: %d" % r)

        r = acl.aclrtCreateEventWithFlag(ctypes.byref(es), 8)
        if r != 0:
            raise RuntimeError("aclrtCreateEventWithFlag failed: %d" % r)
        r = acl.aclrtCreateEventWithFlag(ctypes.byref(ee), 8)
        if r != 0:
            raise RuntimeError("aclrtCreateEventWithFlag failed: %d" % r)
        vals = []
        for _ in range(5):
            r = acl.aclrtRecordEvent(es, stream)
            if r != 0:
                raise RuntimeError("aclrtRecordEvent start failed: %d" % r)
            for _ in range(repeats):
                r = rt.rtKernelLaunch(stub, block_dim, args_ptr, len(args_bytes), None, stream)
                if r != 0:
                    raise RuntimeError("rtKernelLaunch failed: %d" % r)
            r = acl.aclrtRecordEvent(ee, stream)
            if r != 0:
                raise RuntimeError("aclrtRecordEvent end failed: %d" % r)
            r = acl.aclrtSynchronizeStream(stream)
            if r != 0:
                raise RuntimeError("aclrtSynchronizeStream failed: %d" % r)
            ms = ctypes.c_float(0.0)
            r = acl.aclrtEventElapsedTime(ctypes.byref(ms), es, ee)
            if r != 0:
                raise RuntimeError("aclrtEventElapsedTime failed: %d" % r)
            vals.append(ms.value / repeats)
        med = statistics.median(vals)
        bw = size / (med / 1e3) / 1e9
        detail = {
            "size_bytes": size,
            "device": dev,
            "path": "same-device HBM",
            "interface": "rtKernelLaunch(d2d_bandwidth_test__kernel0)",
            "kernel_path": kpath,
            "block_dim": block_dim,
            "d": d_val,
            "repeats": repeats,
            "samples_us": [round(v * 1000.0, 3) for v in vals],
            "hbm_mb": round(size / (1024.0 * 1024.0), 3),
            "method": "rtKernelLaunch",
        }
        return bw, detail
    finally:
        if es.value:
            acl.aclrtDestroyEvent(es)
        if ee.value:
            acl.aclrtDestroyEvent(ee)
        if stream.value:
            acl.aclrtDestroyStream(stream)
        if x.value:
            acl.aclrtFree(x)
        if y.value:
            acl.aclrtFree(y)


def acl_d2d_same(dev, nbytes, cfg):
    lib = get_acl()
    lib.aclrtSetDevice(dev)
    d0 = acl_malloc(lib, nbytes)
    d1 = acl_malloc(lib, nbytes)
    stream = ctypes.c_void_p()
    lib.aclrtCreateStream(ctypes.byref(stream))
    try:
        lib.aclrtMemset(d0, nbytes, 0x3F, nbytes)
        ms = acl_event_bandwidth(
            lambda: lib.aclrtMemcpyAsync(d1, nbytes, d0, nbytes, 3, stream),
            lib, stream, iters=10, trials=3, warmup=3, event_flag=0, agg="median")
        return nbytes / (ms / 1e3) / 1e9
    finally:
        lib.aclrtDestroyStream(stream)
        lib.aclrtFree(d0)
        lib.aclrtFree(d1)


def acl_d2d_cross(src_dev, dst_dev, nbytes, cfg):
    lib = get_acl()
    # Mirror ascend-dmi p2p: HIGH_BAND_WIDTH policy, ACL_EVENT_TIME_LINE,
    # destination-device context, per-iteration event timing, best sample.
    lib.aclrtSetDevice(src_dev)
    lib.aclrtDeviceEnablePeerAccess(dst_dev, 0)
    d0 = acl_malloc(lib, nbytes, 4096)
    lib.aclrtSetDevice(dst_dev)
    lib.aclrtDeviceEnablePeerAccess(src_dev, 0)
    d1 = acl_malloc(lib, nbytes, 4096)
    stream = ctypes.c_void_p()
    lib.aclrtCreateStream(ctypes.byref(stream))
    es = ee = None
    try:
        lib.aclrtSetDevice(src_dev)
        # ascend-dmi pattern: fill source with 0x61, then zero the first 80%.
        # (Data pattern affects A2/A3 P2P bandwidth; mirror it for comparability.)
        lib.aclrtMemset(d0, nbytes, 0x61, nbytes)
        lib.aclrtMemset(d0, nbytes, 0, int(nbytes * 4 // 5))
        lib.aclrtSetDevice(dst_dev)
        lib.aclrtSynchronizeStream(stream)
        for _ in range(10):
            lib.aclrtMemcpyAsync(d1, nbytes, d0, nbytes, 3, stream)
        lib.aclrtSynchronizeStream(stream)
        es = acl_create_timed_event(lib, 8)
        ee = acl_create_timed_event(lib, 8)
        vals = []
        for _ in range(5):
            lib.aclrtRecordEvent(es, stream)
            lib.aclrtMemcpyAsync(d1, nbytes, d0, nbytes, 3, stream)
            lib.aclrtRecordEvent(ee, stream)
            lib.aclrtSynchronizeStream(stream)
            ms = ctypes.c_float(0.0)
            lib.aclrtEventElapsedTime(ctypes.byref(ms), es, ee)
            vals.append(ms.value)
        ms = min(vals)
        return nbytes / (ms / 1e3) / 1e9
    finally:
        if es is not None:
            lib.aclrtDestroyEvent(es)
        if ee is not None:
            lib.aclrtDestroyEvent(ee)
        lib.aclrtDestroyStream(stream)
        lib.aclrtSetDevice(dst_dev)
        lib.aclrtFree(d1)
        lib.aclrtSetDevice(src_dev)
        lib.aclrtFree(d0)


def acl_d2d_cross_bidir(src_dev, dst_dev, nbytes, cfg, samples=5, warmup=10):
    lib = get_acl()
    # Two threads (one per direction), each with its own stream/events and
    # destination-device context, mirroring ascend-dmi's bidirectional test.
    lib.aclrtSetDevice(src_dev)
    lib.aclrtDeviceEnablePeerAccess(dst_dev, 0)
    a0 = acl_malloc(lib, nbytes, 4096)  # src -> dst source
    lib.aclrtMemset(a0, nbytes, 0x61, nbytes)
    lib.aclrtMemset(a0, nbytes, 0, nbytes)
    lib.aclrtSetDevice(dst_dev)
    lib.aclrtDeviceEnablePeerAccess(src_dev, 0)
    a1 = acl_malloc(lib, nbytes, 4096)  # src -> dst dest
    b1 = acl_malloc(lib, nbytes, 4096)  # dst -> src source
    lib.aclrtMemset(b1, nbytes, 0x61, nbytes)
    lib.aclrtMemset(b1, nbytes, 0, nbytes)
    lib.aclrtSetDevice(src_dev)
    b0 = acl_malloc(lib, nbytes, 4096)  # dst -> src dest
    lib.aclrtSetDevice(dst_dev)

    barrier = threading.Barrier(2)
    results = {}
    errors = []

    def worker(name, dev, dst, src):
        try:
            lib.aclrtSetDevice(dev)
            stream = ctypes.c_void_p()
            r = lib.aclrtCreateStream(ctypes.byref(stream))
            if r != 0:
                raise RuntimeError("aclrtCreateStream failed: %d" % r)
            es = acl_create_timed_event(lib, 8)
            ee = acl_create_timed_event(lib, 8)
            try:
                for _ in range(warmup):
                    lib.aclrtMemcpyAsync(dst, nbytes, src, nbytes, 3, stream)
                lib.aclrtSynchronizeStream(stream)
                barrier.wait(timeout=30)
                vals = []
                for _ in range(samples):
                    lib.aclrtRecordEvent(es, stream)
                    lib.aclrtMemcpyAsync(dst, nbytes, src, nbytes, 3, stream)
                    lib.aclrtRecordEvent(ee, stream)
                    lib.aclrtSynchronizeStream(stream)
                    ms = ctypes.c_float(0.0)
                    lib.aclrtEventElapsedTime(ctypes.byref(ms), es, ee)
                    vals.append(ms.value)
                results[name] = vals
            finally:
                lib.aclrtDestroyEvent(es)
                lib.aclrtDestroyEvent(ee)
                lib.aclrtDestroyStream(stream)
        except Exception as e:
            errors.append(repr(e))

    t0 = threading.Thread(target=worker, args=("a2b", dst_dev, a1, a0))
    t1 = threading.Thread(target=worker, args=("b2a", src_dev, b0, b1))
    t0.start()
    t1.start()
    t0.join()
    t1.join()
    try:
        if errors:
            raise RuntimeError("bidir worker failed: " + "; ".join(errors))
        med_a2b = statistics.median(results["a2b"])
        med_b2a = statistics.median(results["b2a"])
        worst = max(med_a2b, med_b2a)
        return 2.0 * nbytes / (worst / 1e3) / 1e9
    finally:
        lib.aclrtSetDevice(dst_dev)
        lib.aclrtFree(a1)
        lib.aclrtFree(b1)
        lib.aclrtSetDevice(src_dev)
        lib.aclrtFree(a0)
        lib.aclrtFree(b0)


def parse_dmi_matrix(output):
    """Parse ascend-dmi p2p matrix output -> (uni_dict, bidir_dict) keyed by (src,dst)."""
    uni = {}
    bidir = {}
    cur = None
    headers = None
    for line in output.splitlines():
        s = line.strip()
        if not s:
            continue
        low = s.lower()
        if "unidirectional" in low and "matrix" in low:
            cur = uni
            headers = None
            continue
        if "bidirectional" in low and "matrix" in low:
            cur = bidir
            headers = None
            continue
        if cur is None:
            continue
        if s.upper().startswith("D\\D"):
            parts = s.split()
            headers = []
            for p in parts[1:]:
                try:
                    headers.append(int(p))
                except Exception:
                    pass
            continue
        if headers is None:
            continue
        parts = s.split()
        if len(parts) < 1 + len(headers):
            continue
        try:
            row_dev = int(parts[0])
        except Exception:
            continue
        for idx, col_dev in enumerate(headers):
            if idx + 1 >= len(parts):
                continue
            v = parts[idx + 1]
            if v == "***":
                continue
            try:
                cur[(row_dev, int(col_dev))] = float(v)
            except Exception:
                pass
    return uni, bidir


def test_d2d_same(cfg, tdef):
    t0 = time.time()
    res = result_base("d2d_same", tdef, t0)
    dev = int(cfg.get("device", 0))
    nbytes = int(cfg.get("copy_size_mb") or 256) * 1024 * 1024
    force = set(cfg.get("force_fallback_tests") or [])
    d2d_hbm_err = ""
    custom_err = ""
    try:
        if "d2d_same" not in force:
            try:
                hbm_bw, hbm_detail = acl_d2d_hbm_kernel(dev, cfg)
                res.update(status="ok", metric="GB/s", unit="GB/s", value=round(hbm_bw, 3),
                           bandwidth_gbps=round(hbm_bw, 3),
                           data_source="d2d kernel（D2dBw）", detail=hbm_detail)
                res["duration_ms"] = int((time.time() - t0) * 1000)
                return res
            except Exception as e:
                d2d_hbm_err = repr(e)
            try:
                cbw, cdetail = acl_d2d_custom_kernel(dev, cfg)
                res.update(status="ok", metric="GB/s", unit="GB/s", value=round(cbw, 3),
                           bandwidth_gbps=round(cbw, 3),
                           data_source="custom kernel（D2dBw）", detail=cdetail)
                res["duration_ms"] = int((time.time() - t0) * 1000)
                return res
            except Exception as e:
                custom_err = repr(e)
        bw = acl_d2d_same(dev, nbytes, cfg)
        detail = {"size_bytes": nbytes, "device": dev, "path": "same-device HBM",
                  "interface": "aclrtMemcpyAsync", "timing": "aclrtEvent", "fallback": True,
                  "d2d_hbm_kernel_error": d2d_hbm_err,
                  "custom_kernel_error": custom_err}
        res["data_source"] = "aclrtEvent（memcpy fallback）"
        # Operator copy measures payload N/t (read N + write N); report HBM effective traffic 2N/t.
        effective = bw * 2.0
        detail["payload_gbps"] = round(bw, 3)
        detail["effective_hbm_gbps"] = round(effective, 3)
        res.update(status="ok", metric="GB/s", unit="GB/s", value=round(effective, 3),
                   bandwidth_gbps=round(effective, 3), detail=detail)
    except Exception as e:
        res.update(error=repr(e))
    res["duration_ms"] = int((time.time() - t0) * 1000)
    return res


def test_d2d_cross(cfg, tdef):
    t0 = time.time()
    nbytes = int(cfg.get("dmi_size_bytes") or (256 * 1024 * 1024))
    devices = cfg.get("devices") or []
    if not devices:
        d0 = cfg.get("device")
        devices = [int(d0)] if d0 is not None and int(d0) >= 0 else list(range(int(cfg.get("device_count") or 1)))
    devices = sorted(set(int(d) for d in devices))
    pairs = [(a, b) for a in devices for b in devices if a != b]

    def make_res(dev, peer, status, error="", value=0.0, bidir=0.0, data_source="", detail=None):
        r = result_base("d2d_cross", tdef, t0)
        r.update(status=status, metric="GB/s", unit="GB/s", value=round(value, 3),
                 bandwidth_gbps=round(value, 3), device=dev, peer_device=peer,
                 data_source=data_source, detail=detail or {})
        if bidir > 0:
            r["bidirectional_gbps"] = round(bidir, 3)
        if error:
            r["error"] = error
        r["duration_ms"] = int((time.time() - t0) * 1000)
        return r

    if not pairs:
        return [make_res(-1, -1, "skipped",
                         error="只有一个可用 Device，跳过跨 Device D2D",
                         data_source="aclrtMemcpyAsync（event）")]

    out_list = []
    for a, b in pairs:
        try:
            u = acl_d2d_cross(a, b, nbytes, cfg)
            bi = acl_d2d_cross_bidir(a, b, nbytes, cfg)
            d = {"method": "operator", "src_device": a, "dst_device": b, "size_bytes": nbytes,
                 "interface": "aclrtMemcpyAsync + ACL_EVENT_TIME_LINE",
                 "unidirectional_gbps": round(u, 3),
                 "bidirectional_gbps": round(bi, 3)}
            out_list.append(make_res(a, b, "ok", value=u, bidir=bi,
                                     data_source="aclrtMemcpyAsync（event）", detail=d))
        except Exception as e:
            out_list.append(make_res(a, b, "error", error=repr(e),
                                     data_source="aclrtMemcpyAsync（event）",
                                     detail={"method": "operator"}))
    return out_list


def test_roce_job(cfg, tdef, role, dev, peer_ip, port, size, dur):
    t0 = time.time()
    res = result_base("roce", tdef, t0)
    role = (role or "").strip().lower()
    peer_ip = (peer_ip or "").strip()
    if role not in ("server", "client"):
        res.update(status="skipped", error="roce role not configured (needs server/client)")
        return res
    if role == "client" and not peer_ip:
        res.update(status="skipped", error="roce_peer_ip missing for client")
        return res
    tool = shutil.which("hccn_tool")
    if not tool:
        res.update(status="unsupported", error="hccn_tool not found")
        return res
    cmd = [tool, "-i", str(dev), "-roce_test", "ib_send_bw",
           "-s", str(size), "-D", str(dur), "-p", str(port), "-tcp"]
    if role == "client":
        # hccn_tool's perftest_cmd_list uses the bare keyword "address" for the
        # service address (not a positional IP argument).
        cmd.extend(["address", peer_ip])
    # Clear any stale perftest left by an earlier failed/cancelled run.
    run_cmd([tool, "-i", str(dev), "-roce_test", "reset"], timeout=10)
    try:
        rc, out, ms = run_cmd(cmd, timeout=dur + 15)
    finally:
        run_cmd([tool, "-i", str(dev), "-roce_test", "reset"], timeout=10)
    bw, scale = parse_perftest_bw(out)
    detail = {"tool": "hccn_tool", "role": role, "device": dev, "port": port,
              "peer_ip": peer_ip, "size": size, "duration_sec": dur,
              "command": " ".join(cmd), "returncode": rc,
              "raw_tail": "\n".join(out.splitlines()[-20:])}
    if bw > 0:
        gbps = bw * scale / 1e9
        res.update(status="ok", metric="GB/s", unit="GB/s", value=round(gbps, 3),
                   bandwidth_gbps=round(gbps, 3), detail=detail)
    else:
        res.update(error="hccn_tool output not parsed (rc=%d)" % rc, detail=detail)
    res["device"] = dev
    res["peer_device"] = -1
    res["duration_ms"] = int((time.time() - t0) * 1000)
    return res


def test_roce(cfg, tdef):
    dev = int(cfg.get("roce_dev") if cfg.get("roce_dev") is not None else cfg.get("device", 0))
    port = int(cfg.get("roce_port") or 18515)
    size = int(cfg.get("roce_size") or 1048576)
    dur = int(cfg.get("roce_duration") or 5)
    return test_roce_job(cfg, tdef, cfg.get("roce_role"), dev,
                         cfg.get("roce_peer_ip"), port, size, dur)


def test_roce_batch(cfg, tdef):
    jobs = cfg.get("roce_jobs") or []
    if not jobs:
        return []

    def run_job(job):
        role = job.get("role") or cfg.get("roce_role")
        dev = int(job.get("dev") if job.get("dev") is not None else cfg.get("roce_dev", 0))
        port = int(job.get("port") or cfg.get("roce_port") or 18515)
        size = int(job.get("size") or cfg.get("roce_size") or 1048576)
        dur = int(job.get("duration") or cfg.get("roce_duration") or 5)
        peer_ip = job.get("peer_ip") or cfg.get("roce_peer_ip") or ""
        return test_roce_job(cfg, tdef, role, dev, peer_ip, port, size, dur)

    workers = min(len(jobs), 8)
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as ex:
        return list(ex.map(run_job, jobs))


_RT_IPC = None


def get_rt_ipc():
    global _RT_IPC
    if _RT_IPC is not None:
        return _RT_IPC
    rt = ctypes.CDLL("libruntime.so", mode=ctypes.RTLD_GLOBAL)
    rt.rtIpcSetMemoryName.argtypes = [ctypes.c_void_p, ctypes.c_uint64,
                                      ctypes.c_char_p, ctypes.c_uint32]
    rt.rtIpcSetMemoryName.restype = ctypes.c_int
    rt.rtIpcOpenMemory.argtypes = [ctypes.POINTER(ctypes.c_void_p), ctypes.c_char_p]
    rt.rtIpcOpenMemory.restype = ctypes.c_int
    rt.rtIpcCloseMemory.argtypes = [ctypes.c_void_p]
    rt.rtIpcCloseMemory.restype = ctypes.c_int
    rt.rtIpcDestroyMemoryName.argtypes = [ctypes.c_char_p]
    rt.rtIpcDestroyMemoryName.restype = ctypes.c_int
    rt.rtSetIpcMemorySuperPodPid.argtypes = [ctypes.c_char_p, ctypes.c_uint32,
                                             ctypes.POINTER(ctypes.c_int32), ctypes.c_int32]
    rt.rtSetIpcMemorySuperPodPid.restype = ctypes.c_int
    _RT_IPC = rt
    return rt


def _device_sdid(dev):
    try:
        lib = get_acl()
        fn = getattr(lib, "aclrtGetDeviceInfo", None)
        if fn is not None:
            v = ctypes.c_int64(0)
            if fn(dev, 403, ctypes.byref(v)) == 0:
                return int(v.value)
    except Exception:
        pass
    try:
        cpc = _chips_per_card()
        card, chip = divmod(int(dev), cpc)
        tool = shutil.which("npu-smi") or "/usr/local/bin/npu-smi"
        rc, out, _ = run_cmd([tool, "info", "-t", "spod-info",
                              "-i", str(card), "-c", str(chip)], timeout=10)
        m = re.search(r"SDID\s*:\s*(\d+)", out or "")
        if m:
            return int(m.group(1))
    except Exception:
        pass
    raise RuntimeError("unable to query SDID for device %d" % dev)


def _hccs_send_all(sock, data):
    sock.sendall(data)


def _hccs_recv_all(sock, n):
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise RuntimeError("peer closed connection")
        buf.extend(chunk)
    return bytes(buf)


def _hccs_barrier(sock, tag):
    _hccs_send_all(sock, bytes([tag]))
    got = _hccs_recv_all(sock, 1)
    if got != bytes([tag]):
        raise RuntimeError("IPC barrier mismatch")


def _hccs_warmup(acl, stream, dst, src, nbytes, warmup=10):
    for _ in range(warmup):
        r = acl.aclrtMemcpyAsync(dst, nbytes, src, nbytes, 3, stream)
        if r != 0:
            raise RuntimeError("aclrtMemcpyAsync warmup failed: %d" % r)
    r = acl.aclrtSynchronizeStream(stream)
    if r != 0:
        raise RuntimeError("aclrtSynchronizeStream warmup failed: %d" % r)


def _hccs_measure_pull(acl, stream, dst, src, nbytes, samples=5, warmup=0):
    if warmup > 0:
        _hccs_warmup(acl, stream, dst, src, nbytes, warmup)
    es = ctypes.c_void_p()
    ee = ctypes.c_void_p()
    r = acl.aclrtCreateEvent(ctypes.byref(es))
    if r != 0:
        raise RuntimeError("aclrtCreateEvent failed: %d" % r)
    r = acl.aclrtCreateEvent(ctypes.byref(ee))
    if r != 0:
        raise RuntimeError("aclrtCreateEvent failed: %d" % r)
    vals = []
    try:
        for _ in range(samples):
            r = acl.aclrtRecordEvent(es, stream)
            if r != 0:
                raise RuntimeError("aclrtRecordEvent failed: %d" % r)
            r = acl.aclrtMemcpyAsync(dst, nbytes, src, nbytes, 3, stream)
            if r != 0:
                raise RuntimeError("aclrtMemcpyAsync failed: %d" % r)
            r = acl.aclrtRecordEvent(ee, stream)
            if r != 0:
                raise RuntimeError("aclrtRecordEvent failed: %d" % r)
            r = acl.aclrtSynchronizeStream(stream)
            if r != 0:
                raise RuntimeError("aclrtSynchronizeStream failed: %d" % r)
            ms = ctypes.c_float(0.0)
            r = acl.aclrtEventElapsedTime(ctypes.byref(ms), es, ee)
            if r != 0:
                raise RuntimeError("aclrtEventElapsedTime failed: %d" % r)
            vals.append(ms.value)
    finally:
        acl.aclrtDestroyEvent(es)
        acl.aclrtDestroyEvent(ee)
    return vals


def hccs_rt_child(role, local_ip, peer_ip, port, dev, nbytes, samples, sdid_arg=-1):
    """Runtime-IPC cross-node HCCS child (mirrors ascend-dmi pull path)."""
    acl = get_acl()
    rt = get_rt_ipc()
    acl.aclrtSetDevice(dev)
    sdid = int(sdid_arg) if sdid_arg is not None and int(sdid_arg) >= 0 else _device_sdid(dev)

    src_buf = acl_malloc(acl, nbytes, 4096)
    acl.aclrtMemset(src_buf, nbytes, 0x61 if role == "server" else 0x62, nbytes)
    name_buf = ctypes.create_string_buffer(100)
    r = rt.rtIpcSetMemoryName(src_buf, nbytes, name_buf, 100)
    if r != 0:
        raise RuntimeError("rtIpcSetMemoryName failed: %d" % r)
    name = name_buf.value.decode()

    if role == "server":
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind((local_ip, int(port)))
        srv.listen(1)
        conn, _ = srv.accept()
        srv.close()
    else:
        conn = None
        last_err = None
        for _ in range(30):
            try:
                conn = socket.create_connection((peer_ip, int(port)), timeout=5)
                break
            except Exception as e:
                last_err = e
                time.sleep(0.5)
        if conn is None:
            raise RuntimeError("connect peer failed: %r" % last_err)
    conn.settimeout(120)

    meta = json.dumps({"name": name, "pid": os.getpid(),
                       "sdid": sdid, "dev": dev}).encode()
    _hccs_send_all(conn, struct.pack("!I", len(meta)) + meta)
    ln = struct.unpack("!I", _hccs_recv_all(conn, 4))[0]
    peer = json.loads(_hccs_recv_all(conn, ln).decode())

    peer_pid = ctypes.c_int32(int(peer["pid"]))
    r = rt.rtSetIpcMemorySuperPodPid(name_buf, int(peer["sdid"]),
                                     ctypes.byref(peer_pid), 1)
    if r != 0:
        raise RuntimeError("rtSetIpcMemorySuperPodPid failed: %d" % r)
    _hccs_barrier(conn, ord("P"))

    remote_src = ctypes.c_void_p()
    r = rt.rtIpcOpenMemory(ctypes.byref(remote_src), peer["name"].encode())
    if r != 0 or not remote_src.value:
        raise RuntimeError("rtIpcOpenMemory failed: %d" % r)
    _hccs_barrier(conn, ord("I"))

    dst_buf = acl_malloc(acl, nbytes, 4096)
    stream = ctypes.c_void_p()
    r = acl.aclrtCreateStream(ctypes.byref(stream))
    if r != 0:
        raise RuntimeError("aclrtCreateStream failed: %d" % r)
    try:
        _hccs_warmup(acl, stream, dst_buf, remote_src, nbytes, 10)
        _hccs_barrier(conn, ord("1"))
        uni_vals = None
        if role == "server":
            uni_vals = _hccs_measure_pull(acl, stream, dst_buf, remote_src,
                                          nbytes, samples=samples)
        _hccs_barrier(conn, ord("2"))
        if role == "client":
            uni_vals = _hccs_measure_pull(acl, stream, dst_buf, remote_src,
                                          nbytes, samples=samples)
        _hccs_barrier(conn, ord("3"))

        _hccs_warmup(acl, stream, dst_buf, remote_src, nbytes, 10)
        _hccs_barrier(conn, ord("4"))
        bi_vals = _hccs_measure_pull(acl, stream, dst_buf, remote_src,
                                     nbytes, samples=samples)
        _hccs_barrier(conn, ord("5"))

        uni_us = min(uni_vals)
        bi_us = statistics.median(bi_vals)
        out = {
            "role": role,
            "dev": dev,
            "sdid": sdid,
            "uni_gbps": round(nbytes / (uni_us / 1e3) / 1e9, 3),
            "bidir_gbps": round(2.0 * nbytes / (bi_us / 1e3) / 1e9, 3),
            "uni_us": round(uni_us * 1000.0, 3),
            "bidir_us": round(bi_us * 1000.0, 3),
        }
        print("HCCS_RT_JSON " + json.dumps(out), flush=True)
    finally:
        rt.rtIpcCloseMemory(remote_src)
        rt.rtIpcDestroyMemoryName(name_buf)
        acl.aclrtDestroyStream(stream)
        acl.aclrtFree(dst_buf)
        acl.aclrtFree(src_buf)
        acl.aclrtResetDevice(dev)
        acl.aclFinalize()
        conn.close()


def run_hccs_rt_fallback(local_ip, peer_ip, src_dev, dst_dev, nbytes, samples, timeout):
    script_path = os.path.abspath(__file__)
    try:
        with open(script_path, "r", encoding="utf-8") as f:
            script_text = f.read()
    except Exception as e:
        return None, "read helper script failed: %r" % e
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.bind((local_ip, 0))
        port = s.getsockname()[1]
        s.close()
    except Exception:
        port = 20000 + (os.getpid() % 10000)
    srv_common = ["--hccs-rt-local-ip", local_ip,
                  "--hccs-rt-peer-ip", peer_ip,
                  "--hccs-rt-port", str(port),
                  "--hccs-rt-size", str(nbytes),
                  "--hccs-rt-samples", str(samples)]
    srv_cmd = [sys.executable, script_path, "--hccs-rt-role", "server",
               "--hccs-rt-dev", str(src_dev)] + srv_common
    try:
        srv = subprocess.Popen(srv_cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                               text=True)
    except Exception as e:
        return None, "start local runtime IPC helper failed: %r" % e

    remote_path = "/tmp/catperf_hccs_rt_%d.py" % int(time.time() * 1000)
    cli_common = ["--hccs-rt-local-ip", peer_ip,
                  "--hccs-rt-peer-ip", local_ip,
                  "--hccs-rt-port", str(port),
                  "--hccs-rt-size", str(nbytes),
                  "--hccs-rt-samples", str(samples)]
    cli_cmd = ["python3", remote_path, "--hccs-rt-role", "client",
               "--hccs-rt-dev", str(dst_dev)] + cli_common
    py_cmd = " ".join(shlex.quote(x) for x in cli_cmd)
    remote_cmd = "cat > %s && %s; rc=$?; rm -f %s; exit $rc" % (
        shlex.quote(remote_path), py_cmd, shlex.quote(remote_path))
    target = ("root@" if hasattr(os, "geteuid") and os.geteuid() == 0 else "") + peer_ip
    ssh = shutil.which("ssh") or "/usr/bin/ssh"
    cli_out = cli_err = ""
    cli_rc = -1
    try:
        p = subprocess.run([ssh, "-o", "BatchMode=yes", "-o", "ConnectTimeout=8",
                            target, remote_cmd],
                           input=script_text, stdout=subprocess.PIPE,
                           stderr=subprocess.PIPE, text=True, timeout=timeout)
        cli_rc, cli_out, cli_err = p.returncode, p.stdout, p.stderr
    except Exception as e:
        cli_err = repr(e)
    try:
        if cli_rc != 0:
            srv.kill()
            srv_out, srv_err = srv.communicate()
        else:
            srv_out, srv_err = srv.communicate(timeout=min(timeout, 30))
    except subprocess.TimeoutExpired:
        srv.kill()
        srv_out, srv_err = srv.communicate()
        srv_err = (srv_err or "") + " timeout"
    srv_rc = srv.returncode

    def parse_out(text):
        for line in (text or "").splitlines():
            if line.startswith("HCCS_RT_JSON "):
                try:
                    return json.loads(line[len("HCCS_RT_JSON "):])
                except Exception:
                    return None
        return None

    sj = parse_out(srv_out)
    cj = parse_out(cli_out)
    if sj is None or cj is None:
        return None, ("runtime IPC fallback failed (server rc=%s client rc=%s, "
                      "srv=%s, cli=%s)") % (
            srv_rc, cli_rc,
            (srv_err or srv_out or "")[-300:],
            (cli_err or cli_out or "")[-300:])
    return (sj, cj), ""


def test_hccs_cross(cfg, tdef):
    t0 = time.time()
    local_ip = (cfg.get("hccs_local_ip") or "").strip()
    peer_ip = (cfg.get("hccs_peer_ip") or "").strip()
    src_dev = int(cfg.get("hccs_src_dev") if cfg.get("hccs_src_dev") is not None else 0)
    dst_dev = int(cfg.get("hccs_dst_dev") if cfg.get("hccs_dst_dev") is not None else 0)
    size = int(cfg.get("hccs_size") or (128 * 1024 * 1024))
    et = int(cfg.get("hccs_exec_times") or 5)
    timeout = int(cfg.get("hccs_timeout_sec") or 180)

    def fail(msg, status="error", detail=None):
        r = result_base("hccs_cross", tdef, t0)
        r.update(status=status, error=msg, device=-1, peer_device=-1,
                  data_source="rtIpc+aclrtMemcpyAsync", detail=detail or {})
        r["duration_ms"] = int((time.time() - t0) * 1000)
        return [r]

    if not local_ip or not peer_ip:
        return fail("hccs local/peer IP not configured", status="skipped")

    rt_pair, rt_err = run_hccs_rt_fallback(local_ip, peer_ip, src_dev, dst_dev,
                                           size, et, timeout)
    if not rt_pair:
        return fail("runtime IPC failed: %s" % rt_err)
    sj, cj = rt_pair
    # Launch rank0 is server; rank1 is client. Each rank pulls from the peer's
    # exported source buffer. Keep the same direction mapping as before:
    # uni(0->1) = rank1 local pull; uni(1->0) = rank0 local pull;
    # bidir(0<->1) = rank0 local; bidir(1<->0) = rank1 local.
    u_ab = float(cj.get("uni_gbps") or 0.0)
    bi_ab = float(sj.get("bidir_gbps") or 0.0)
    u_ba = float(sj.get("uni_gbps") or 0.0)
    bi_ba = float(cj.get("bidir_gbps") or 0.0)
    if u_ab <= 0 or bi_ab <= 0 or u_ba <= 0 or bi_ba <= 0:
        return fail("runtime IPC returned incomplete values")
    detail_base = {
        "method": "runtime_ipc_pull", "tool": "rtIpc+aclrtMemcpyAsync",
        "local_ip": local_ip, "peer_ip": peer_ip,
        "src_device": src_dev, "dst_device": dst_dev,
        "size_bytes": size, "execute_times": et,
        "server": sj, "client": cj,
    }
    out_list = []
    for src_rank, sdev, dst_rank, ddev, u, bi in [
        (0, src_dev, 1, dst_dev, u_ab, bi_ab),
        (1, dst_dev, 0, src_dev, u_ba, bi_ba),
    ]:
        r = result_base("hccs_cross", tdef, t0)
        d = dict(detail_base)
        d.update(src_rank=src_rank, dst_rank=dst_rank,
                 src_device=sdev, dst_device=ddev,
                 unidirectional_gbps=round(u, 3), bidirectional_gbps=round(bi, 3))
        r.update(status="ok", metric="GB/s", unit="GB/s",
                 value=round(u, 3), bandwidth_gbps=round(u, 3),
                 bidirectional_gbps=round(bi, 3),
                 device=sdev, peer_device=ddev,
                 data_source="rtIpc+aclrtMemcpyAsync（event）", detail=d)
        r["duration_ms"] = int((time.time() - t0) * 1000)
        out_list.append(r)
    return out_list


def parse_hccs_output(output):
    """Parse mpirun+ascend-dmi --sp 2 text output -> (uni, bidir) maps."""
    uni = {}
    bidir = {}
    cur = None
    src_rank = src_dev = dst_rank = dst_dev = -1
    for line in output.splitlines():
        s = line.strip()
        if "Unidirectional Peer to Peer Test" in s:
            cur = "uni"
            src_rank = src_dev = dst_rank = dst_dev = -1
            continue
        if "Bidirectional Peer to Peer Test" in s:
            cur = "bidir"
            src_rank = src_dev = dst_rank = dst_dev = -1
            continue
        m = re.search(
            r"Pod:\s*rank\s*(\d+)\s*device id:\s*(\d+)\s*(?:to|and)\s*Pod:\s*rank\s*(\d+)\s*device id:\s*(\d+)",
            s)
        if m:
            src_rank, src_dev, dst_rank, dst_dev = [int(x) for x in m.groups()]
            continue
        if cur is None or src_rank < 0:
            continue
        parts = s.split()
        if len(parts) >= 4:
            try:
                float(parts[0])
                float(parts[1])
                bw = float(parts[2])
                float(parts[3])
            except Exception:
                continue
            key = (src_rank, src_dev, dst_rank, dst_dev)
            if cur == "uni":
                uni[key] = bw
            elif cur == "bidir":
                bidir[key] = bw
    return uni, bidir


def parse_perftest_bw(output):
    """Parse perftest ib_send_bw output; return (BW average, bytes-per-unit)."""
    best = 0.0
    scale = 1e6  # hccn_tool prints BW average[MB/sec]
    for line in output.splitlines():
        s = line.strip()
        if "MiB/sec" in s:
            scale = 1048576.0
        elif "MB/sec" in s:
            scale = 1e6
        if not s or s.startswith("#") or s.startswith("-"):
            continue
        # Typical row: #bytes  #iterations  BW peak[MB/sec]  BW average[MB/sec]  MsgRate[Mpps]
        parts = s.split()
        if len(parts) >= 4:
            try:
                b = float(parts[3])
                if b > best:
                    best = b
            except Exception:
                pass
        m = re.search(r"(\d+(?:\.\d+)?)\s*(MiB/sec|MB/sec|GB/sec)", s)
        if m:
            v = float(m.group(1))
            unit = m.group(2)
            if unit == "GB/sec":
                v *= 1000.0
            if v > best:
                best = v
    return best, scale


def acl_op_child(op, size, dt_name, dev, iters):
    try:
        acl_op_exec(op, size, dt_name, dev, iters, warmup=3)
    except Exception as e:
        sys.stderr.write("ACL op failed: %r\n" % (e,))
        sys.exit(1)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default="")
    ap.add_argument("--out", default="")
    ap.add_argument("--acl-op", default="")
    ap.add_argument("--acl-size", type=int, default=0)
    ap.add_argument("--acl-dtype", default="fp16")
    ap.add_argument("--acl-device", type=int, default=0)
    ap.add_argument("--acl-iters", type=int, default=10)
    ap.add_argument("--hccs-rt-role", default="")
    ap.add_argument("--hccs-rt-local-ip", default="")
    ap.add_argument("--hccs-rt-peer-ip", default="")
    ap.add_argument("--hccs-rt-port", type=int, default=0)
    ap.add_argument("--hccs-rt-dev", type=int, default=0)
    ap.add_argument("--hccs-rt-size", type=int, default=128 * 1024 * 1024)
    ap.add_argument("--hccs-rt-samples", type=int, default=5)
    ap.add_argument("--hccs-rt-sdid", type=int, default=-1)
    args = ap.parse_args()
    if args.acl_op:
        acl_op_child(args.acl_op, args.acl_size, args.acl_dtype, args.acl_device, args.acl_iters)
        return
    if args.hccs_rt_role:
        try:
            hccs_rt_child(args.hccs_rt_role, args.hccs_rt_local_ip,
                           args.hccs_rt_peer_ip, args.hccs_rt_port,
                           args.hccs_rt_dev, args.hccs_rt_size,
                           args.hccs_rt_samples, args.hccs_rt_sdid)
        except Exception as e:
            print("HCCS_RT_ERROR " + repr(e), file=sys.stderr)
            sys.exit(1)
        return
    if not args.config:
        ap.error("--config is required")
    with open(args.config, "r", encoding="utf-8") as f:
        raw = json.load(f)
    cfg = raw.get("config", raw)
    tests = raw.get("tests") or []
    catalog = {t["id"]: t for t in raw.get("catalog", [])}
    results = []

    def run_one(tid, tdef, dev_cfg, dev, peer):
        try:
            if tid == "matmul":
                r = test_matmul(dev_cfg, tdef)
            elif tid == "sin":
                r = test_sin(dev_cfg, tdef)
            elif tid in ("h2d", "d2h", "d2d_cross"):
                r = test_dmi_io(dev_cfg, tdef, tid)
            elif tid == "d2d_same":
                r = test_d2d_same(dev_cfg, tdef)
            elif tid == "roce":
                r = test_roce(dev_cfg, tdef)
            else:
                r = result_base(tid, tdef, time.time())
                r.update(status="unsupported", error="unknown test id")
        except Exception as e:
            r = result_base(tid, tdef, time.time())
            r.update(error=repr(e))
        r["device"] = dev
        r["peer_device"] = peer if tid == "d2d_cross" else -1
        return r

    def default_peer(dev, cfg):
        pm = cfg.get("peer_map") or {}
        v = pm.get(str(dev), pm.get(dev))
        if v is not None:
            return int(v)
        devices = cfg.get("devices") or [dev]
        if int(cfg.get("chip_count") or 1) == 2:
            sib = dev ^ 1
            if sib in devices:
                return sib
        if len(devices) > 1:
            try:
                i = devices.index(dev)
                return int(devices[(i + 1) % len(devices)])
            except Exception:
                pass
        return int(cfg.get("peer_device") if cfg.get("peer_device") is not None and int(cfg.get("peer_device")) >= 0 else (dev + 1))

    devices = cfg.get("devices") or []
    if not devices:
        d0 = cfg.get("device")
        if d0 is not None and int(d0) >= 0:
            devices = [int(d0)]
        else:
            devices = list(range(int(cfg.get("device_count") or 1)))
    devices = [int(d) for d in devices]

    def cross_pairs(devs):
        devs = sorted(set(int(d) for d in devs))
        if len(devs) < 2:
            return []
        # all ordered pairs i!=j (both directions, full mesh on this node)
        return [(a, b) for a in devs for b in devs if a != b]

    def run_test_for_tid(tid, tdef, cfg_eff):
        out = []
        for dev in devices:
            dev_cfg = dict(cfg_eff)
            dev_cfg["device"] = dev
            dev_cfg["peer_device"] = -1
            r = run_one(tid, tdef, dev_cfg, dev, -1)
            out.append(r)
        return out

    for tid in tests:
        tdef = catalog.get(tid, {"id": tid, "name": tid})
        if tid == "roce":
            if cfg.get("roce_jobs"):
                results.extend(test_roce_batch(cfg, tdef))
            else:
                r = run_one(tid, tdef, cfg, int(cfg.get("roce_dev") if cfg.get("roce_dev") is not None else cfg.get("device", 0)), -1)
                results.append(r)
            continue
        if tid == "hccs_cross":
            results.extend(test_hccs_cross(cfg, tdef))
            continue
        if tid == "d2d_cross":
            results.extend(test_d2d_cross(cfg, tdef))
            continue
        results.extend(run_test_for_tid(tid, tdef, cfg))
    payload = json.dumps({"results": results}, ensure_ascii=False)
    if args.out:
        with open(args.out, "w", encoding="utf-8") as f:
            f.write(payload)
    else:
        print(payload)


if __name__ == "__main__":
    main()
