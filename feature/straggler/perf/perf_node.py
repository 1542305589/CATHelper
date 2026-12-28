#!/usr/bin/env python3
"""Node-side performance tests for CATHelper straggler.

Runs the requested compute/network/IO tests locally and prints one JSON object:
  {"results": [TestResult, ...]}

Tests:
  matmul    FP16 MatMul (Cube) via torch_npu profiler (fallback: aclnnMatmul + msprof)
  sin       FP32 Sin (AIVector) via torch_npu profiler (fallback: aclnnSin + msprof)
  h2d/d2h   Host<->Device via ascend-dmi (fallback: aclrtMemcpyAsync)
  d2d_same  same-device D2D HBM via torch copy_ + profiler (fallback: aclrtMemcpyAsync)
  d2d_cross cross-device D2D via ascend-dmi p2p (fallback: aclrtMemcpyAsync)
  roce      hccn_tool -roce_test ib_send_bw (server/client pair)
"""
import argparse
import concurrent.futures
import ctypes
import csv
import glob
import json
import math
import os
import re
import shlex
import shutil
import statistics
import subprocess
import sys
import tempfile
import time

TORCH_ERR = ""
try:
    import torch
    import torch_npu
    TORCH_OK = True
except Exception as e:
    torch = None
    torch_npu = None
    TORCH_OK = False
    TORCH_ERR = repr(e)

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
    lib.aclInit.argtypes = [ctypes.c_char_p]
    lib.aclInit.restype = ctypes.c_int
    lib.aclFinalize.restype = ctypes.c_int
    ACL = lib
    try:
        ACL.aclInit(None)
    except Exception:
        pass
    return ACL


def acl_malloc(lib, nbytes):
    p = ctypes.c_void_p()
    r = lib.aclrtMalloc(ctypes.byref(p), nbytes, 0)
    if r != 0:
        raise RuntimeError("aclrtMalloc failed: %d" % r)
    return p


def acl_malloc_host(lib, nbytes):
    p = ctypes.c_void_p()
    r = lib.aclrtMallocHost(ctypes.byref(p), nbytes)
    if r != 0:
        raise RuntimeError("aclrtMallocHost failed: %d" % r)
    return p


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


def profile_run(tag, fn, iters, aic_metric, sync_each=True):
    outdir = tempfile.mkdtemp(prefix="catperf_%s_" % tag)
    try:
        exp = torch_npu.profiler._ExperimentalConfig(
            profiler_level=torch_npu.profiler.ProfilerLevel.Level1,
            aic_metrics=getattr(torch_npu.profiler.AiCMetrics, aic_metric),
            l2_cache=False,
            export_type=[torch_npu.profiler.ExportType.Text],
        )
        with torch_npu.profiler.profile(
            activities=[torch_npu.profiler.ProfilerActivity.NPU],
            schedule=torch_npu.profiler.schedule(wait=0, warmup=0, active=1, repeat=1),
            on_trace_ready=torch_npu.profiler.tensorboard_trace_handler(outdir),
            experimental_config=exp,
        ):
            for _ in range(iters):
                fn()
                if sync_each:
                    torch.npu.synchronize()
        return outdir
    except Exception:
        shutil.rmtree(outdir, ignore_errors=True)
        raise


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


def resolve_dtype(name, default):
    n = str(name or default).strip().lower()
    if n in ("fp32", "float32", "float"):
        return torch.float32, "fp32"
    if n in ("bf16", "bfloat16"):
        return torch.bfloat16, "bf16"
    if n in ("fp16", "float16", "half"):
        return torch.float16, "fp16"
    if default == "fp32":
        return torch.float32, "fp32"
    if default == "bf16":
        return torch.bfloat16, "bf16"
    return torch.float16, "fp16"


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
                  "fallback": "torch/torch_npu unavailable or forced; aclnnMatmul + msprof"}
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
                    "fallback": "torch/torch_npu unavailable or forced; aclnnSin + msprof"}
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
    force = set(cfg.get("force_fallback_tests") or [])
    if not TORCH_OK or "matmul" in force:
        return test_matmul_acl(cfg, tdef)
    t0 = time.time()
    res = result_base("matmul", tdef, t0)
    size = int(cfg.get("matmul_size") or 8192)
    dt, dt_name = resolve_dtype(cfg.get("matmul_dtype"), "fp16")
    try:
        torch.npu.set_device(int(cfg.get("device", 0)))
        a = torch.randn(size, size, dtype=dt, device="npu")
        b = torch.randn(size, size, dtype=dt, device="npu")
        for _ in range(5):
            c = torch.matmul(a, b)
        torch.npu.synchronize()
        flops = 2.0 * size * size * size
        detail = {"size": size, "dtype": dt_name, "kernel": "", "count": 0}
        dur_us = 0.0
        try:
            outdir = profile_run("matmul", lambda: torch.matmul(a, b), 10, "PipeUtilization")
            try:
                rows = read_csv_rows(outdir, "kernel_details.csv")
                cand = [r for r in rows if "MatMul" in r.get("Name", "")]
                if not cand:
                    cand = rows
                durs = [num(r.get("Duration(us)")) for r in cand if num(r.get("Duration(us)")) > 0]
                if durs:
                    dur_us = statistics.median(durs)
                    detail.update(kernel=cand[0].get("Name", ""), count=len(durs),
                                   duration_us=round(dur_us, 3),
                                   aic_mac_ratio=num(cand[0].get("aic_mac_ratio")),
                                   cube_utilization=num(cand[0].get("cube_utilization(%)")),
                                   aic_total_cycles=num(cand[0].get("aic_total_cycles")))
            finally:
                shutil.rmtree(outdir, ignore_errors=True)
        except Exception as e:
            detail["profiler_error"] = repr(e)
        if dur_us <= 0:
            ev = event_loop(lambda: torch.matmul(a, b), iters=20, warmup=5)
            dur_us = ev * 1000.0
            detail["timing"] = "torch.npu.Event fallback"
            res["data_source"] = "torch.npu.Event"
        tflops = flops / (dur_us * 1e-6) / 1e12
        res.update(status="ok", metric="TFLOPS", unit="TFLOPS", value=round(tflops, 3),
                   tflops=round(tflops, 3), dtype=dt_name, detail=detail)
    except Exception as e:
        res.update(error=repr(e))
    res["duration_ms"] = int((time.time() - t0) * 1000)
    return res


def test_sin(cfg, tdef):
    force = set(cfg.get("force_fallback_tests") or [])
    if not TORCH_OK or "sin" in force:
        return test_sin_acl(cfg, tdef)
    t0 = time.time()
    res = result_base("sin", tdef, t0)
    n = int(cfg.get("sin_elements") or (64 * 1024 * 1024))
    dt, dt_name = resolve_dtype(cfg.get("sin_dtype"), "fp32")
    try:
        torch.npu.set_device(int(cfg.get("device", 0)))
        x = torch.randn(n, dtype=dt, device="npu")
        for _ in range(5):
            y = torch.sin(x)
        torch.npu.synchronize()
        detail = {"elements": n, "dtype": dt_name, "kernel": "", "count": 0}
        dur_us = 0.0
        fops = 0.0
        ratio = 0.0
        aiv_time_us = 0.0
        try:
            outdir = profile_run("sin", lambda: torch.sin(x), 10, "ArithmeticUtilization")
            try:
                rows = read_csv_rows(outdir, "kernel_details.csv")
                cand = [r for r in rows if "Sin" in r.get("Name", "")]
                if not cand:
                    cand = rows
                durs = [num(r.get("Duration(us)")) for r in cand if num(r.get("Duration(us)")) > 0]
                if durs:
                    dur_us = statistics.median(durs)
                    r0 = cand[0]
                    fops = num(r0.get("aiv_vector_fops"))
                    r32 = num(r0.get("aiv_vec_fp32_ratio"))
                    r16 = num(r0.get("aiv_vec_fp16_ratio"))
                    ratio = r32 if dt_name == "fp32" else (r16 if r16 > 0 else r32)
                    aiv_time_us = num(r0.get("aiv_time(us)"))
                    detail.update(kernel=r0.get("Name", ""), count=len(durs),
                                   duration_us=round(dur_us, 3),
                                   aiv_vector_fops=fops, aiv_vec_fp32_ratio=r32,
                                   aiv_vec_fp16_ratio=r16, aiv_vec_ratio_used=ratio,
                                   aiv_time_us=aiv_time_us)
            finally:
                shutil.rmtree(outdir, ignore_errors=True)
        except Exception as e:
            detail["profiler_error"] = repr(e)
        if dur_us <= 0:
            ev = event_loop(lambda: torch.sin(x), iters=20, warmup=5)
            dur_us = ev * 1000.0
            detail["timing"] = "torch.npu.Event fallback"
            res["data_source"] = "torch.npu.Event"
        gelem_s = n / (dur_us * 1e-6) / 1e9
        active_tops = 0.0
        if fops > 0 and aiv_time_us > 0 and ratio > 0:
            active_tops = fops / (aiv_time_us * 1e-6 * ratio) / 1e12
            detail["active_pipe_tops"] = round(active_tops, 3)
        res.update(status="ok", metric="Gelem/s", unit="Gelem/s", value=round(gelem_s, 3),
                   gelem_s=round(gelem_s, 3), dtype=dt_name, detail=detail)
    except Exception as e:
        res.update(error=repr(e))
    res["duration_ms"] = int((time.time() - t0) * 1000)
    return res


def event_loop(fn, iters=10, warmup=3):
    for _ in range(warmup):
        fn()
    torch.npu.synchronize()
    s = torch.npu.Event(enable_timing=True)
    e = torch.npu.Event(enable_timing=True)
    s.record()
    for _ in range(iters):
        fn()
    e.record()
    torch.npu.synchronize()
    return s.elapsed_time(e) / iters


def dmi_tool():
    return shutil.which("ascend-dmi")


def test_dmi_io(cfg, tdef, kind):
    """kind: h2d / d2h / d2d_cross."""
    t0 = time.time()
    res = result_base("d2d_cross" if kind == "d2d_cross" else kind, tdef, t0)
    dev = int(cfg.get("device", 0))
    peer = int(cfg.get("peer_device", dev + 1))
    size = int(cfg.get("dmi_size_bytes") or (256 * 1024 * 1024))
    tool = dmi_tool()
    force = set(cfg.get("force_fallback_tests") or [])
    if tool and kind not in force:
        if kind in ("h2d", "d2h"):
            cmd = [tool, "--bw", "-t", kind, "-d", str(dev), "-s", str(size), "-q"]
        else:
            cmd = [tool, "--bw", "-t", "p2p", "--ds", str(dev), "--dd", str(peer),
                   "-s", str(size), "-q"]
        rc, out, ms = run_cmd(cmd, timeout=int(cfg.get("timeout_sec") or 120))
        uni, bidir = parse_dmi_line(out)
        detail = {"tool": "ascend-dmi", "command": " ".join(cmd), "returncode": rc,
                  "raw_tail": "\n".join(out.splitlines()[-12:])}
        if kind == "d2d_cross":
            detail.update(src_device=dev, dst_device=peer, bidirectional_gbps=round(bidir, 3))
        if uni > 0:
            res.update(status="ok", metric="GB/s", unit="GB/s", value=round(uni, 3),
                       bandwidth_gbps=round(uni, 3), detail=detail)
            res["duration_ms"] = int((time.time() - t0) * 1000)
            return res
        res["error"] = "ascend-dmi output not parsed (rc=%d)" % rc
        res["detail"] = detail
        if cfg.get("_dmi_strict"):
            res["status"] = "error"
            res["duration_ms"] = int((time.time() - t0) * 1000)
            return res
    try:
        if kind in ("h2d", "d2h"):
            uni = acl_h2d_d2h(dev, size, kind, cfg)
        else:
            uni = acl_d2d_cross(dev, peer, size, cfg)
        res.update(status="ok", metric="GB/s", unit="GB/s", value=round(uni, 3),
                   bandwidth_gbps=round(uni, 3),
                   data_source="aclrtMemcpyAsync（event fallback）",
                   detail={"size_bytes": size, "device": dev, "peer_device": peer,
                            "fallback": "ascend-dmi unavailable; aclrtMemcpyAsync + aclrtEvent"})
    except Exception as e:
        res.update(error=repr(e))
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


def acl_event_bandwidth(fn, lib, stream, iters=10, trials=3, warmup=3):
    for _ in range(warmup):
        fn()
    lib.aclrtSynchronizeStream(stream)
    es = ctypes.c_void_p()
    ee = ctypes.c_void_p()
    lib.aclrtCreateEvent(ctypes.byref(es))
    lib.aclrtCreateEvent(ctypes.byref(ee))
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
    return evs[len(evs) // 2]


def acl_h2d_d2h(dev, nbytes, kind, cfg):
    lib = get_acl()
    lib.aclrtSetDevice(dev)
    d = acl_malloc(lib, nbytes)
    h = acl_malloc_host(lib, nbytes)
    stream = ctypes.c_void_p()
    lib.aclrtCreateStream(ctypes.byref(stream))
    try:
        lib.aclrtMemset(d, nbytes, 0x3F, nbytes)
        memcpy_kind = 1 if kind == "h2d" else 2  # HOST_TO_DEVICE / DEVICE_TO_HOST
        if kind == "h2d":
            dst, src = d, h
        else:
            dst, src = h, d
        ms = acl_event_bandwidth(lambda: lib.aclrtMemcpyAsync(dst, nbytes, src, nbytes, memcpy_kind, stream),
                                 lib, stream)
        return nbytes / (ms / 1e3) / 1e9
    finally:
        lib.aclrtDestroyStream(stream)
        lib.aclrtFree(d)
        lib.aclrtFreeHost(h)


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
            lambda: lib.aclrtMemcpyAsync(d1, nbytes, d0, nbytes, 3, stream), lib, stream)
        return nbytes / (ms / 1e3) / 1e9
    finally:
        lib.aclrtDestroyStream(stream)
        lib.aclrtFree(d0)
        lib.aclrtFree(d1)


def acl_d2d_cross(src_dev, dst_dev, nbytes, cfg):
    lib = get_acl()
    lib.aclrtSetDevice(src_dev)
    lib.aclrtDeviceEnablePeerAccess(dst_dev, 0)
    d0 = acl_malloc(lib, nbytes)
    lib.aclrtSetDevice(dst_dev)
    lib.aclrtDeviceEnablePeerAccess(src_dev, 0)
    d1 = acl_malloc(lib, nbytes)
    stream = ctypes.c_void_p()
    lib.aclrtSetDevice(dst_dev)
    lib.aclrtCreateStream(ctypes.byref(stream))
    try:
        lib.aclrtSetDevice(src_dev)
        lib.aclrtMemset(d0, nbytes, 0x3F, nbytes)
        lib.aclrtSynchronizeStream(stream)
        lib.aclrtSetDevice(dst_dev)
        lib.aclrtMemset(d1, nbytes, 0, nbytes)
        lib.aclrtSynchronizeStream(stream)
        ms = acl_event_bandwidth(
            lambda: lib.aclrtMemcpyAsync(d1, nbytes, d0, nbytes, 3, stream), lib, stream)
        return nbytes / (ms / 1e3) / 1e9
    finally:
        lib.aclrtDestroyStream(stream)
        lib.aclrtSetDevice(dst_dev)
        lib.aclrtFree(d1)
        lib.aclrtSetDevice(src_dev)
        lib.aclrtFree(d0)


def acl_d2d_cross_bidir(src_dev, dst_dev, nbytes, cfg, iters=10, trials=3, warmup=3):
    lib = get_acl()
    lib.aclrtSetDevice(src_dev)
    lib.aclrtDeviceEnablePeerAccess(dst_dev, 0)
    a0 = acl_malloc(lib, nbytes)  # src_dev -> dst_dev
    b0 = acl_malloc(lib, nbytes)  # dst_dev -> src_dev (destination)
    lib.aclrtSetDevice(dst_dev)
    lib.aclrtDeviceEnablePeerAccess(src_dev, 0)
    a1 = acl_malloc(lib, nbytes)  # destination for a0
    b1 = acl_malloc(lib, nbytes)  # source for b0
    s0 = ctypes.c_void_p()
    s1 = ctypes.c_void_p()
    lib.aclrtSetDevice(src_dev)
    lib.aclrtCreateStream(ctypes.byref(s0))
    lib.aclrtSetDevice(dst_dev)
    lib.aclrtCreateStream(ctypes.byref(s1))
    e0s, e0e, e1s, e1e = ctypes.c_void_p(), ctypes.c_void_p(), ctypes.c_void_p(), ctypes.c_void_p()
    lib.aclrtSetDevice(src_dev)
    lib.aclrtCreateEvent(ctypes.byref(e0s))
    lib.aclrtCreateEvent(ctypes.byref(e0e))
    lib.aclrtSetDevice(dst_dev)
    lib.aclrtCreateEvent(ctypes.byref(e1s))
    lib.aclrtCreateEvent(ctypes.byref(e1e))

    def enqueue():
        lib.aclrtSetDevice(src_dev)
        lib.aclrtMemcpyAsync(a1, nbytes, a0, nbytes, 3, s0)
        lib.aclrtSetDevice(dst_dev)
        lib.aclrtMemcpyAsync(b0, nbytes, b1, nbytes, 3, s1)

    try:
        lib.aclrtSetDevice(src_dev)
        lib.aclrtMemset(a0, nbytes, 0x3F, nbytes)
        lib.aclrtMemset(b0, nbytes, 0, nbytes)
        lib.aclrtSetDevice(dst_dev)
        lib.aclrtMemset(a1, nbytes, 0, nbytes)
        lib.aclrtMemset(b1, nbytes, 0x3F, nbytes)
        for _ in range(warmup):
            enqueue()
        lib.aclrtSetDevice(src_dev)
        lib.aclrtSynchronizeStream(s0)
        lib.aclrtSetDevice(dst_dev)
        lib.aclrtSynchronizeStream(s1)
        times = []
        for _ in range(trials):
            lib.aclrtSetDevice(src_dev)
            lib.aclrtRecordEvent(e0s, s0)
            lib.aclrtSetDevice(dst_dev)
            lib.aclrtRecordEvent(e1s, s1)
            for _ in range(iters):
                enqueue()
            lib.aclrtSetDevice(src_dev)
            lib.aclrtRecordEvent(e0e, s0)
            lib.aclrtSetDevice(dst_dev)
            lib.aclrtRecordEvent(e1e, s1)
            lib.aclrtSetDevice(src_dev)
            lib.aclrtSynchronizeStream(s0)
            lib.aclrtSetDevice(dst_dev)
            lib.aclrtSynchronizeStream(s1)
            m0 = ctypes.c_float(0.0)
            m1 = ctypes.c_float(0.0)
            lib.aclrtEventElapsedTime(ctypes.byref(m0), e0s, e0e)
            lib.aclrtEventElapsedTime(ctypes.byref(m1), e1s, e1e)
            times.append(max(m0.value, m1.value) / iters)
        times.sort()
        ms = times[len(times) // 2]
        return 2.0 * nbytes / (ms / 1e3) / 1e9
    finally:
        lib.aclrtSetDevice(src_dev)
        lib.aclrtDestroyEvent(e0s)
        lib.aclrtDestroyEvent(e0e)
        lib.aclrtDestroyStream(s0)
        lib.aclrtSetDevice(dst_dev)
        lib.aclrtDestroyEvent(e1s)
        lib.aclrtDestroyEvent(e1e)
        lib.aclrtDestroyStream(s1)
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
    tool = dmi_tool()
    if tool and "d2d_same" not in force:
        cmd = [tool, "--bw", "-t", "d2d", "-d", str(dev), "-q"]
        rc, out, ms = run_cmd(cmd, timeout=int(cfg.get("timeout_sec") or 120))
        uni, bidir = parse_dmi_line(out)
        detail = {"tool": "ascend-dmi", "command": " ".join(cmd), "returncode": rc,
                  "raw_tail": "\n".join(out.splitlines()[-12:])}
        if uni > 0:
            res.update(status="ok", metric="GB/s", unit="GB/s", value=round(uni, 3),
                       bandwidth_gbps=round(uni, 3), data_source="ascend-dmi", detail=detail)
            res["duration_ms"] = int((time.time() - t0) * 1000)
            return res
        detail["error"] = "ascend-dmi output not parsed (rc=%d)" % rc
        if cfg.get("_dmi_strict"):
            res.update(status="error", error="ascend-dmi d2d failed on device %d" % dev, detail=detail)
            res["duration_ms"] = int((time.time() - t0) * 1000)
            return res
    try:
        if TORCH_OK:
            torch.npu.set_device(dev)
            x = torch.ones(nbytes // 4, dtype=torch.float32, device="npu")
            y = torch.empty_like(x)
            for _ in range(3):
                y.copy_(x)
            torch.npu.synchronize()
            detail = {"size_bytes": nbytes, "device": dev, "path": "same-device HBM",
                       "interface": "torch.copy_ (TensorMove)", "fallback": True}
            res["data_source"] = "profiler（memcpy fallback）"
            bw = 0.0
            try:
                outdir = profile_run("d2dsame", lambda: y.copy_(x), 10, "PipeUtilization")
                try:
                    rows = read_csv_rows(outdir, "kernel_details.csv")
                    cand = [r for r in rows if "TensorMove" in r.get("Name", "") or "Copy" in r.get("Name", "")]
                    if not cand:
                        cand = rows
                    durs = [num(r.get("Duration(us)")) for r in cand if num(r.get("Duration(us)")) > 0]
                    if durs:
                        dur = statistics.median(durs)
                        bw = nbytes / (dur * 1e-6) / 1e9
                        detail.update(kernel=cand[0].get("Name", ""),
                                       duration_us=round(dur, 3),
                                       aiv_mte2_ratio=num(cand[0].get("aiv_mte2_ratio")),
                                       aiv_mte3_ratio=num(cand[0].get("aiv_mte3_ratio")),
                                       aiv_vec_ratio=num(cand[0].get("aiv_vec_ratio")))
                finally:
                    shutil.rmtree(outdir, ignore_errors=True)
            except Exception as e:
                detail["profiler_error"] = repr(e)
            if bw <= 0:
                ms = event_loop(lambda: y.copy_(x), iters=10, warmup=3)
                bw = nbytes / (ms / 1e3) / 1e9
                detail["timing"] = "torch.npu.Event fallback"
                res["data_source"] = "torch.npu.Event（memcpy fallback）"
        else:
            bw = acl_d2d_same(dev, nbytes, cfg)
            detail = {"size_bytes": nbytes, "device": dev, "path": "same-device HBM",
                      "interface": "aclrtMemcpyAsync", "timing": "aclrtEvent", "fallback": True}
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
    tool = dmi_tool()
    force = set(cfg.get("force_fallback_tests") or [])
    method = str(cfg.get("d2d_method") or "auto").strip().lower()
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
        return [make_res(-1, -1, "skipped", error="只有一个可用 Device，跳过跨 Device D2D", data_source="ascend-dmi")]

    if method == "auto":
        methods = ["matrix", "pair", "operator"] if (tool and "d2d_cross" not in force) else ["operator"]
    else:
        methods = [method]

    last = []
    for m in methods:
        if m == "matrix":
            if not tool:
                last = [make_res(-1, -1, "error", error="ascend-dmi not found", data_source="ascend-dmi")]
                continue
            cmd = [tool, "--bw", "-t", "p2p", "-q", "-s", str(nbytes)]
            rc, out, ms = run_cmd(cmd, timeout=int(cfg.get("timeout_sec") or 120))
            uni_map, bidir_map = parse_dmi_matrix(out)
            detail_base = {"method": "matrix", "tool": "ascend-dmi", "command": " ".join(cmd),
                           "returncode": rc, "raw_tail": "\n".join(out.splitlines()[-20:])}
            out_list = []
            missing = []
            for a, b in pairs:
                u = uni_map.get((a, b), 0.0)
                bi = bidir_map.get((a, b), 0.0)
                if u <= 0 or bi <= 0:
                    missing.append("%d->%d" % (a, b))
                    continue
                d = dict(detail_base)
                d.update(src_device=a, dst_device=b, unidirectional_gbps=round(u, 3),
                          bidirectional_gbps=round(bi, 3))
                out_list.append(make_res(a, b, "ok", value=u, bidir=bi, data_source="ascend-dmi", detail=d))
            if missing:
                last = [make_res(-1, -1, "error",
                                 error="ascend-dmi matrix incomplete: missing %d/%d pairs (%s)" %
                                       (len(missing), len(pairs), ",".join(missing[:6])),
                                 data_source="ascend-dmi", detail=detail_base)]
                continue
            return out_list
        elif m == "pair":
            if not tool:
                last = [make_res(-1, -1, "error", error="ascend-dmi not found", data_source="ascend-dmi")]
                continue
            out_list = []
            failed = None
            for a, b in pairs:
                cmd = [tool, "--bw", "-t", "p2p", "--ds", str(a), "--dd", str(b),
                       "-s", str(nbytes), "-q"]
                rc, out, ms = run_cmd(cmd, timeout=int(cfg.get("timeout_sec") or 120))
                u, bi = parse_dmi_line(out)
                if u <= 0 or bi <= 0:
                    failed = (a, b, rc)
                    break
                d = {"method": "pair", "tool": "ascend-dmi", "command": " ".join(cmd),
                     "returncode": rc, "src_device": a, "dst_device": b,
                     "raw_tail": "\n".join(out.splitlines()[-12:])}
                out_list.append(make_res(a, b, "ok", value=u, bidir=bi, data_source="ascend-dmi", detail=d))
            if failed is not None:
                a, b, rc = failed
                last = [make_res(a, b, "error",
                                 error="ascend-dmi p2p failed on pair %d->%d (rc=%d)" % (a, b, rc),
                                 data_source="ascend-dmi")]
                continue
            return out_list
        else:  # operator fallback
            out_list = []
            for a, b in pairs:
                try:
                    u = acl_d2d_cross(a, b, nbytes, cfg)
                    bi = acl_d2d_cross_bidir(a, b, nbytes, cfg)
                    d = {"method": "operator", "src_device": a, "dst_device": b, "size_bytes": nbytes,
                         "fallback": "MEMCPY_ASYNC operator", "unidirectional_gbps": round(u, 3),
                         "bidirectional_gbps": round(bi, 3)}
                    out_list.append(make_res(a, b, "ok", value=u, bidir=bi,
                                             data_source="aclrtMemcpyAsync（event fallback）", detail=d))
                except Exception as e:
                    out_list.append(make_res(a, b, "error", error=repr(e),
                                             data_source="aclrtMemcpyAsync（event fallback）",
                                             detail={"method": "operator"}))
            last = out_list
            return out_list
    return last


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
                  data_source="mpirun+ascend-dmi", detail=detail or {})
        r["duration_ms"] = int((time.time() - t0) * 1000)
        return [r]

    if not local_ip or not peer_ip:
        return fail("hccs local/peer IP not configured", status="skipped")
    mpi = shutil.which("mpirun") or "/usr/local/mpich-4.1.3/bin/mpirun"
    dmi = shutil.which("ascend-dmi") or "/usr/local/Ascend/toolbox/latest/Ascend-DMI/bin/ascend-dmi"
    if not os.path.exists(mpi):
        return fail("mpirun not found: " + mpi, status="unsupported")
    if not os.path.exists(dmi):
        return fail("ascend-dmi not found: " + dmi, status="unsupported")

    mpi_bin = os.path.dirname(mpi)
    mpi_lib = os.path.join(os.path.dirname(mpi_bin), "lib")
    dmi_bin = os.path.dirname(dmi)
    env = os.environ.copy()
    env["PATH"] = ":".join(p for p in [mpi_bin, dmi_bin, env.get("PATH", "")] if p)
    env["LD_LIBRARY_PATH"] = ":".join(p for p in [mpi_lib, env.get("LD_LIBRARY_PATH", "")] if p)

    fd, hostfile = tempfile.mkstemp(prefix="catperf_hccs_hosts_")
    try:
        with os.fdopen(fd, "w") as f:
            f.write(local_ip + "\n" + peer_ip + "\n")
        cmd = [mpi, "-f", hostfile, "-n", "2", "-launcher", "ssh", dmi,
               "--bw", "-t", "p2p", "--sp", "2", "--ds", str(src_dev), "--dd", str(dst_dev),
               "-m", "device", "-s", str(size), "--et", str(et), "-q"]
        rc, out, ms = run_cmd(cmd, timeout=timeout, env=env)
    finally:
        try:
            os.remove(hostfile)
        except Exception:
            pass

    uni, bidir = parse_hccs_output(out)
    k_ab = (0, src_dev, 1, dst_dev)
    k_ba = (1, dst_dev, 0, src_dev)
    clean_lines = [ln for ln in out.splitlines()
                   if "tiling struct" not in ln and ln.strip()]
    raw_tail = "\n".join(clean_lines[-40:])
    if k_ab in uni and k_ab in bidir and k_ba in uni and k_ba in bidir:
        detail_base = {
            "method": "mpirun+ascend-dmi", "tool": "ascend-dmi",
            "command": " ".join(cmd), "returncode": rc,
            "local_ip": local_ip, "peer_ip": peer_ip,
            "src_device": src_dev, "dst_device": dst_dev,
            "size_bytes": size, "execute_times": et, "raw_tail": raw_tail,
        }
        out_list = []
        for src_rank, sdev, dst_rank, ddev, u, bi in [
            (0, src_dev, 1, dst_dev, uni[k_ab], bidir[k_ab]),
            (1, dst_dev, 0, src_dev, uni[k_ba], bidir[k_ba]),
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
                     data_source="mpirun+ascend-dmi", detail=d)
            r["duration_ms"] = int((time.time() - t0) * 1000)
            out_list.append(r)
        return out_list
    return fail("mpirun+ascend-dmi output not parsed (rc=%d)" % rc,
                detail={"command": " ".join(cmd), "returncode": rc,
                         "raw_tail": raw_tail, "local_ip": local_ip, "peer_ip": peer_ip})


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
    args = ap.parse_args()
    if args.acl_op:
        acl_op_child(args.acl_op, args.acl_size, args.acl_dtype, args.acl_device, args.acl_iters)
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

    dmi_capable = {"h2d", "d2h", "d2d_same"}

    def run_test_for_tid(tid, tdef, cfg_eff):
        out = []
        strict = bool(cfg_eff.get("_dmi_strict"))
        for dev in devices:
            dev_cfg = dict(cfg_eff)
            dev_cfg["device"] = dev
            dev_cfg["peer_device"] = -1
            r = run_one(tid, tdef, dev_cfg, dev, -1)
            out.append(r)
            if strict and (r.get("status") != "ok" or r.get("data_source") != "ascend-dmi"):
                # Fail fast: report the failure immediately instead of trying
                # the remaining devices on this node.
                break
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
        tool = dmi_tool()
        force = set(cfg.get("force_fallback_tests") or [])
        if tid in dmi_capable and tool and tid not in force:
            # Try ascend-dmi on ALL devices first; if any device fails, discard
            # the whole batch and retest ALL devices with operator fallback so
            # that every device uses the same measurement method.
            dmi_cfg = dict(cfg)
            dmi_cfg["_dmi_strict"] = True
            batch = run_test_for_tid(tid, tdef, dmi_cfg)
            ok_all = bool(batch) and all(
                r.get("status") == "ok" and r.get("data_source") == "ascend-dmi" for r in batch)
            if ok_all:
                results.extend(batch)
                continue
            if cfg.get("_dmi_strict"):
                # Center is coordinating the cross-node fallback: report this
                # node's ascend-dmi failure and let center retry ALL nodes.
                results.extend(batch)
                continue
            fb_cfg = dict(cfg)
            fb_list = list(force)
            if tid not in fb_list:
                fb_list.append(tid)
            fb_cfg["force_fallback_tests"] = fb_list
            fb_cfg["_dmi_strict"] = False
            batch2 = run_test_for_tid(tid, tdef, fb_cfg)
            for r in batch2:
                if not isinstance(r.get("detail"), dict):
                    r["detail"] = {}
                r["detail"]["fallback_reason"] = "ascend-dmi failed on at least one device; all devices retested with operator fallback"
            results.extend(batch2)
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
