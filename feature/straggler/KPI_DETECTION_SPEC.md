# Center KPI Detection Specification

> **实现现状（2026-12-24）**：当前实际检测为空间维度 major-band（0.7–1.3）算法，时间维度已关闭；多基线时异常表示不在任何基线带内。UI 异常明细表展示最近基线 / 比值 / 基线数 / 判定区间，median / MAD / z 为历史字段，不再由检测器产生，也不再展示。KPI 窗口聚合已移到守护进程侧：中心在 KPI 检测时并发拉取各已匹配守护进程的聚合值，中心 SQLite 只保存每个检测周期的聚合结果，不再保存守护进程上传的 5s 原始 KPI 点。

本文件只描述中心节点 KPI 检测能力，不描述整个 straggler 系统的其它功能。

## 1. 目标与范围

中心节点周期性地向已匹配的守护进程拉取各自本地原始 KPI 的窗口聚合值，对每个业务、每个节点、每张 device 做空间维度的异常检测。

- 检测周期：每个业务单独配置，默认 10s，最小 5s，与该业务的 profiler 检测周期完全独立。
- 检测指标：按守护进程聚合结果中出现过的 metric 动态渲染过滤选项（`kpi_metric_names` 索引维护；同时兼容旧库 `kpi_samples` 中出现过的 metric），所有已上报指标都可勾选检测；默认勾选 `power`、`aicore_util`、`aicore_freq` 与已上报指标的交集。
- 常见 11 个指标（`temp`、`power`、`aicore_freq`、`aicore_util`、`hbm_bandwidth_util`、`hbm_util`、`tx_bandwidth`、`rx_pfc_pkt`、`roce_tx_err_pkt`、`roce_out_of_order`、`roce_new_pkt_rty`）均有内置元数据；其中 `rx_pfc_pkt`、`roce_tx_err_pkt`、`roce_out_of_order`、`roce_new_pkt_rty` 为累计计数器，由守护进程聚合时计算窗口内增量（`last - first`，处理 64 位回绕）；**增量 > 0 直接判该设备该指标异常，增量 = 0 为正常，不参与 KMeans/major-band 检测**。其它新上报指标按连续指标走空间 KMeans/major-band。
- 守护进程同时从 JSONL 的 `python_gc`（pid → 原始 `<pid>.json` 快照）计算 Python GC 指标并以 pid 作为 `vals` key 上报：`python_gc_gen0_1m_collections`、`python_gc_gen0_1m_max_dur`、`python_gc_gen0_uncollected`、`python_gc_gen1_10m_collections`、`python_gc_gen1_10m_max_dur`、`python_gc_gen1_uncollected`、`python_gc_gen2_last_dur`、`python_gc_gen2_uncollected`、`rss`、`pss`、`private_dirty`。其中 3 个 `*_uncollected` 是累计计数器，按检测窗口计算 `uncollectable` 增量，增量 > 0 直接判异常，不走 KMeans/major-band；其余指标按连续指标处理。Python GC 指标按**进程维度**检测，与 NPU 卡级指标分离作用域：默认只选择 `comm` 以 `VLLM::Worker` 开头的 vLLM 最底层进程；筛选后的连续 GC 指标继续使用与卡级相同的空间 major-band/KMeans 参数（`k=0` 肘部法或 `k=2` + 正常区间 band），`uncollected` 仍走计数器非 0 直接异常。
- `nic_rx_all_pkg` 若上传也会出现在过滤选项并可检测（按连续指标）；CPU 指标不参与卡级检测。
- 检测只使用通过中心节点 device 过滤规则的 device，以及通过 metric 过滤勾选的指标。
- KPI 数据查询只保留内部 SQL，不对外提供 latest/history HTTP API。

## 2. 数据来源

### 2.1 守护进程本地原始数据

守护进程继续把 CATMonitor 的 `straggler_kpi_*.jsonl` 原始 KPI 数据保留在本地磁盘（`--kpi-dir`），不再向中心高频上报 5s 原始 KPI 点。守护进程提供聚合拉取接口：

```text
POST /daemon/kpi/aggregate
X-Match-Key: <per-daemon match key>
Body: {"window_sec": 60, "metrics": [...]}   // metrics 可选；不传则返回窗口内全部指标
```

守护进程以自己本地最新样本时间戳 `latest` 为窗口终点，聚合 `[latest - window_sec, latest]`，不使用中心下发的绝对 `window_end`（节点可能存在固定时间偏移）。响应包含：

```json
{
  "node": "hostname",
  "window_sec": 60,
  "window_start": 1730000000,
  "window_end": 1730000060,
  "sample_count": 12,
  "metric_names": ["power", "aicore_util", "rx_pfc_pkt"],
  "vals": {"0": {"power": 100, "aicore_util": 50, "rx_pfc_pkt": 3}}
}
```

守护进程聚合规则：

- 连续指标：取窗口内样本的 midmean（去最高/最低各 25% 后的中间 50% 平均；少于 4 个样本时取平均）。
- 4 个累计计数器（`rx_pfc_pkt`、`roce_tx_err_pkt`、`roce_out_of_order`、`roce_new_pkt_rty`）：取窗口内 `last - first` 增量并处理 64 位回绕；窗口内只有 1 个样本时**省略该指标字段**（不返回 0）并写入 `metric_names`。
- 中心把缺失字段按 `missing` 处理，不计为 0，并清零该 `(node, device, metric)` 的连续异常计数。
- Python GC 指标（`python_gc` 中每个 pid 作为独立 `vals` key，不做 midmean 聚合）：
  - `python_gc_gen0_1m_collections` / `python_gc_gen0_1m_max_dur`：gen0 在固定最近 1 分钟窗口内的 `collections` 变化量（窗口末累计值减窗口起始累计值，不除以时间）与最大 `durations[0]`；窗口数据历史不足 1 分钟时省略该字段；窗口已覆盖但没有任何 GC 事件时二者均报 `0`（不是缺失）。
  - `python_gc_gen1_10m_collections` / `python_gc_gen1_10m_max_dur`：gen1 在固定最近 10 分钟窗口内的同理指标；固定窗口与中心 KPI 检测周期无关，数据历史不足 10 分钟时省略；窗口足够但无事件时 `collections`/`max_dur` 报 `0`。
  - `python_gc_gen0_uncollected` / `python_gc_gen1_uncollected` / `python_gc_gen2_uncollected`：在中心提供的检测窗口 `[latest-window_sec, latest]` 内对 `gc_stats[gen].uncollectable` 累积值计算后减前增量（处理 64 位回绕）；窗口内该 pid 不足 2 个快照时省略字段；与网络累计计数器一致，中心检测到增量 > 0 直接判异常。
  - `python_gc_gen2_last_dur`：gen2 最近一次非空 `durations[2]` 列表的最后一个值；即使很久没有新的 gen2 事件也持续保留同一值（守护进程重启后可从本地 JSONL 历史恢复）。
  - `rss`：对中心检测窗口内该 pid 的 `rss_bytes` 取 midmean。
  - `pss` / `private_dirty`：直接取该 pid 最新快照的 `pss_bytes` / `private_dirty_bytes` 当前值，不做统计。
  - `durations[gen]` 为空表示快照周期内没有新的 GC 事件；GC 连续指标允许 0 值，选中进程全部为 0 时判为正常而不是 `skipped`/未检测。

### 2.2 中心聚合存储

中心 SQLite 新表 `kpi_aggregated_samples` 每个检测周期、每个 daemon/device 保存一行已聚合值：

```text
business, daemon, node, ts, device, metrics(JSON),
window_sec, window_start, window_end, sample_count, received_at
```

`ts` 是中心对齐后的检测周期时间戳；`window_start`/`window_end` 是守护进程本地样本时间戳，仅用于诊断，中心不与中心墙钟直接比较。中心只在检测周期对齐边界落库聚合值，不再保存守护进程上传的 5s 原始点。

旧的 `kpi_samples` 原始表和 `POST /center/kpi/{business}/{daemon}` 上报接口仅作为历史数据/旧版守护进程兼容保留；新版守护进程不再调用。中心查询方法在有聚合数据时优先读取 `kpi_aggregated_samples`，无聚合数据的旧库仍可读取 `kpi_samples`。检测读取 `metrics` 中由 metric 过滤勾选的指标；未勾选的指标不参与检测和 Debug 明细，缺失值不参与统计，也不进入参考窗口。

## 3. 检测周期与聚合

- 每个业务只有一个 KPI 检测周期 `kpi_interval_sec`（5–86400 秒）；添加业务表单和业务控制台默认 60s，只提供一个输入框。
- 旧的 `kpi_report_interval_sec` / `report_interval_sec` 字段仅做兼容：接口仍接受但忽略，保存时镜像为 `kpi_interval_sec`，不再参与调度或校验。
- 调度按单级周期执行检测，触发时间对齐到周期整秒边界；中心向该业务的所有已匹配守护进程并发请求 `POST /daemon/kpi/aggregate`，请求体携带权威 `window_sec`。匹配 `/daemon/match` 时也会下发 `kpi_interval_sec`，且每次拉取请求仍带当前 `window_sec`，因此周期调整后立即生效。
- 守护进程按自身最新样本时间戳聚合 `[latest-period, latest]`；中心把并发拉取到的结果写入当前检测周期 `ts=cycleEnd` 的 `kpi_aggregated_samples`，之后执行中心侧空间检测。
- 若某守护进程超时、请求失败、返回空数据，或其本地 `window_end` 与上一次已保存的值相比没有前进（同一 daemon 自身比较，不与中心墙钟比较），本轮按该节点缺失处理并清零该节点连续异常计数，不重复写入旧窗口。
- 每个 `(business, node, device)` 在一个检测周期内只使用守护进程返回的一个已聚合当前点（不再由中心对 5s 原始点二次聚合）。
- 一个检测周期产生一个当前点，并直接写入 `kpi_detect_run` 与 `kpi_debug_detail`；`kpi_detect_run.anomalies/flagged` 与 Debug 明细保持单次检测异常口径，`kpi_anomaly`（报告异常）只在连续异常达到阈值后写入。
- KPI 控制台默认（不勾选 Debug）只展示存在 `kpi_anomaly` 报告异常的检测轮次，详情只展示报告异常；勾选 Debug 后展示全部检测轮次以及该轮 `kpi_debug_detail` 的全部设备/指标明细。
- `kpi_debug_detail` 每个周期保存 `devices × 选中指标数` 条明细行，每行包含该周期的原始状态（`anomaly/ok/missing/skipped`）和 `load_state`；时间戳统一使用归一化周期边界 `floor(now / period) × period`，同一周期所有设备/指标时间一致。Debug 模式返回全部行；非 Debug 详情返回该周期 `status=anomaly` 的单次异常行（旧轮次没有明细时回退到 `kpi_anomaly`）。
- 连续异常按 `(business, node, device, metric)` 独立计数：只有该周期 `load_state=active` 且空间检测异常才 +1；正常、`not_active`、`unknown`、缺失或跳过都清零。
- 连续计数达到业务配置的 `kpi_anomaly_persist_count`（默认 5，范围 1–1000）时，把异常写入 `kpi_anomaly`（报告）并触发一次 profiler；之后若仍连续异常，每个后续周期继续写入异常，直到恢复/清零。
- `active` 使用与中心检测周期边界对应的回溯窗口 `[cycleEnd-period, cycleEnd]` 判定：vLLM 侧要求最新抓取在 60s 内、每个近 5 分钟内参与 metrics 的 DP engine 在窗口内至少有一个采样且窗口内**所有**采样的 `running >= 1`（不再检查 `aicore_util` 中位数）。任一参与 engine 在窗口内无采样或抓取过期按 `unknown` 处理，任一采样 `running < 1` 按 `not_active` 处理。
- 改变 KPI 周期会清空当前内存中的连续异常计数；下一次拉取会携带新的权威 `window_sec`。

## 4. 参考窗口

- 参考窗口不单独维护基线数据库。
- 参考窗口 = 该 `(business, node, device)` 最近 10000 个历史 ts 点。
- 参考窗口从 `kpi_aggregated_samples` 查询（旧库无聚合数据时兼容回退 `kpi_samples`），并排除已被标记为异常的 `(business, node, device, ts)`。
- 参考窗口先按与当前点相同的检测周期长度做聚合（midmean），再计算 median/MAD。
- 少于 100 个参考点：跳过时间维度异常判定；空间维度仍按同节点至少 3 张 device 执行。
- 参考窗口不做主动异常剔除。median/MAD 自身容忍少于 50% 的异常点。
- 参考窗口只做工作状态过滤，见下一节。

## 5. 工作状态过滤

工作状态过滤只用于参考窗口统计，不改变入库数据。

- 计算参考窗口的 `median_freq = median(aicore_freq)`。
- 计算 `freq_work = max(median_freq, current_freq)`。
- 保留 `aicore_freq >= freq_work * (1 - 10%)` 的参考点（10% 用于覆盖 1800→1900 的超频场景）。
- 如果参考窗口所有 `aicore_freq` 相同，则不过滤。
- 过滤后参考点少于 100：标记 `reference_invalid`，本轮跳过该 device 所有指标的时间维度检测；空间维度仍可用。
- 不重置参考窗口；继续使用最近 10000 个点，让旧点自然滚出。

已知工作频率范围：

- 最低工作频率约 800 MHz。
- 最高工作频率约 1800 MHz，人为超频可能到 1900 MHz。
- 该范围只用于理解工作状态，不硬编码到算法。

## 6. 统计方法

- 使用 median/MAD。
- 对每个 `(device, metric)` 独立计算：

```text
median = median(values)
mad = median(abs(value - median))
z = 0.6745 * (value - median) / mad
```

- `mad == 0` 或过小时使用每个指标的最小 MAD 下限；异常记录中的 `mad` 写有效下限值，避免除零和过度敏感：
  - `power`：5
  - `aicore_util`：5
  - `aicore_freq`：5
- 时间维度和空间维度使用相同的 median/MAD 方法。
- 不做参考窗口的两遍异常剔除。

## 7. n-sigma 参数

| 指标 | 时间维度 n | 空间维度 n | 方向 |
|---|---:|---:|---|
| `power` | 4 | 4 | 绝对值 |
| `aicore_util` | 4 | 4 | 绝对值 |
| `aicore_freq` | 3 | 3 | 只查低值 |

- `power` / `aicore_util`：`abs(z) > n` 为异常。
- `aicore_freq`：`z < -n` 为异常；高值不报异常。
- 每个业务的 n 可分别配置：
  - `power_time` / `power_space`
  - `util_time` / `util_space`
  - `freq_time` / `freq_space`
- 默认值：power/util 时间/空间均为 4，freq 时间/空间均为 3。
- 暂不做 persistence；如果误报多，再增加“连续 2 个周期异常才报”。

## 8. 时间维度检测

对每个 `(device, metric)`：

1. 取最近 10000 个参考点。
2. 应用工作状态过滤。
3. 计算 median/MAD。
4. 计算当前点 z。
5. 按第 7 节的方向和 n 判断异常。

特殊情况：

- 参考点少于 100：跳过时间维度异常判定。
- 参考窗口为空：第一个点无条件进入参考窗口。
- 当前 `aicore_freq > median + 3*MAD`：
  - 不报 `aicore_freq` 异常；
  - 说明参考窗口不是完全工作状态；
  - 用当前频率更新 `freq_work`，重新过滤参考窗口；
  - `power` / `aicore_util` 也用过滤后的参考窗口检测；
  - 如果过滤后参考点少于 100，标记 `reference_invalid`，本轮跳过该 device 所有指标的时间维度检测。

## 9. 空间维度检测

- 对同一 `(business, node, ts)` 的多个 device 比较。
- 同一节点至少 3 张 device 才执行空间维度检测；少于 3 张跳过。
- 每个指标独立计算 median/MAD。
- 方向：
  - `power` / `aicore_util`：`abs(z) > 4`。
  - `aicore_freq`：`z < -3`。
- 空间维度只使用通过 device 过滤的 device。

## 10. 冷启动与入库规则

- 参考窗口为空：第一个点无条件进入参考窗口。
- 参考点少于 100：
  - 时间维度异常判定跳过；
  - 当前点入库前仍做空间维度检查；
  - 空间维度异常的点不进入参考窗口。
- 参考点达到 100 后：
  - 当前点必须时间维度和空间维度都无异常才进入参考窗口；
  - 当前 device 异常：只拒绝当前 device 的当前点；
  - 其他 device 同 ts 的点只要自身无异常，仍然进入参考窗口；
  - 不做“一张卡异常导致同 ts 所有卡都不入库”的跨 device 排除。

## 11. 异常存储与参考窗口排除

异常结果存入内部 SQLite 表 `kpi_anomaly`：

```text
business, node, device, ts, metric, kind(time/space),
value, median, mad, z, created_at
```

异常记录的 `ts` 是检测窗口结束时间；参考窗口查询时排除 `s.ts > a.ts - 30 AND s.ts <= a.ts` 的任意异常记录，即：

- 当前 device 的当前 ts 只要任一指标时间/空间异常，该 device 该 ts 不进入后续参考窗口；
- 其他 device 不受影响。

## 11.1 全局漂移

- 每个 `(business, node, metric)` 维护连续全局漂移计数。
- 某一轮该 metric 满足 `flagged >= 3` 且 `flagged / devices >= 50%` 时计数 +1，否则清零。
- 连续 3 轮满足后确认全局漂移：
  - 回溯删除这 3 个 ts 下该 metric 的异常明细；
  - 重新统计对应 run 的 anomalies/flagged；
  - run 标记 `global_shift=true`；
  - 参考窗口起点 `reference_since[node]` 设为 `now - 100 * window`；
  - 最近 100 个窗口的异常点允许进入参考窗口；
  - 之后的新点恢复正常规则。
- 全局漂移确认不触发 profiler；只有非 global_shift 的真实异常才驱动 profiler 自动触发。

## 12. Profiler 自动触发

- 不再因为 `flagged > 50%` 设置 `invalid`，也不再跳过下一轮检测。
- 所有时间/空间异常都正常写入 `kpi_anomaly`。
- 连续异常阈值是业务字段 `kpi_anomaly_persist_count`（默认 5，范围 1–1000，可在业务控制台“KPI 检测参数”中调整）；达到阈值的 `(node, device, metric)` 在每个周期写入 `kpi_anomaly`，达到阈值的第一个周期自动触发一次该业务的 profiler 检测。
- profiler 触发后设置 10 分钟冷却；冷却期内或业务暂停时不触发。
- 同一连续异常 episode 只触发一次 profiler；恢复正常或出现非 active/缺失后连续计数清零，下一次重新累计满阈值可再次触发；修改阈值会清空内存中的连续异常计数。
- 连续计数遇到正常、`not_active`、`unknown`、缺失或跳过时清零。

## 12.1 参考窗口接纳率

- 异常点默认不进入参考窗口。
- 每个业务可配置 `kpi_reference_admit_ratio`（默认 0.1）。
- 检测到异常时，按该概率决定该 `(node, device, ts)` 的异常点是否仍进入参考窗口。
- 参考窗口查询只排除未接纳的异常点；接纳的异常点参与 median/MAD。
- median/MAD 对 <50% 的异常点仍稳健。
- 该触发不影响 KPI 检测周期本身。

## 13. 调度与结果

- KPI 检测周期是业务字段 `kpi_interval_sec`，添加业务时设置，也可通过 `POST /center/business/{name}/kpi_interval` 修改为 `{"interval_sec":10}`（5–86400）。
- 业务级指标过滤通过 `GET/POST /center/business/{name}/kpi/filter` 读取/保存：GET 返回 `metrics` 与 `metric_options`（按该业务守护进程上报的聚合结果/`metric_names` 动态提取的指标名，兼容旧 `kpi_samples` 历史）；POST 传 `{"metrics":[...]}` 保存勾选指标（空数组表示不检测任何指标，上报数据中不存在的指标名返回 400）。保存后会清空内存中的连续异常计数。
- 由于 KPI 已改为中心被动拉取，新业务首次检测前中心 SQLite 还没有聚合行；此时打开 `GET /center/business/{name}/kpi/devices` 或 `GET /center/business/{name}/kpi/filter` 且本地无数据时，中心会主动向已匹配守护进程请求一次当前窗口聚合元数据，并缓存设备清单（`kpi_device_inventory`）、进程清单（`kpi_process_inventory`：pid/comm）与指标名（`kpi_metric_names`），不写入伪造检测轮次；因此首次打开过滤弹窗即可看到可选 NPU device、vLLM 底层进程与指标并保存。
- 过滤弹窗额外提供按节点选择的 Python GC 进程列表（只渲染 `comm` 以 `VLLM::Worker` 开头的 vLLM 最底层进程，逐项展示 PID 与进程名、竖向排列）。`GET /center/business/{name}/kpi/devices` 返回 `nodes`（NPU device，不含 Python GC PID）与 `processes`（`node/pid/comm`）；`GET /center/business/{name}/kpi/filter` 返回 `filters`、`process_filters`、`metrics`、`metric_options`；`POST /center/business/{name}/kpi/filter` 保存进程过滤时传 `{"node","pids":[...],"process_filter_all":bool}`（`pids:[]` + `process_filter_all=false` 清除过滤；`process_filter_all=true` 过滤该节点全部进程）。默认未保存进程过滤时选中全部 vLLM 底层进程，已知非 vLLM 进程默认不参与检测。
- 连续异常阈值可通过 `POST /center/business/{name}/kpi_band` 的 `persist_count` 字段（或 `kpi_anomaly_persist_count` 别名）调整，范围 1–1000；业务状态返回 `kpi_anomaly_persist_count`。
- `kpi_report_interval_sec` / `report_interval_sec` 仅为兼容保留，接口仍接受但忽略。
- 业务添加/控制台里的 `interval_sec` 是 profiler 周期，不是 KPI 周期。
- 添加业务表单和业务控制台控制面板都只提供一个 KPI 检测周期输入框，前端和后端做范围校验。

- 中心节点启动一个独立的 KPI 检测循环，周期 10s。
- 每个 business 独立检测。
- 检测结果只写入内部 SQLite，不对外提供通用 KPI 数据查询 API；业务控制台的 KPI 检测 tab 通过 console-only 接口展示最近的检测运行和异常。
- 控制台只保留 KPI device 过滤配置接口。

## 14. 非目标

- 不维护独立基线数据库。
- 不做参考窗口异常剔除。
- 不做 10000 点淘汰。
- 不做 frequency 最大频率优先淘汰。
- 不做跨 device 的 ts 级联排除。
- 不做 persistence。
- 不检测其它 8 个 KPI 指标。
- 不对外提供 KPI 数据查询 API。
