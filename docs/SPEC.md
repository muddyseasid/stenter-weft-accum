# 接口契约与数据规范 (`docs/SPEC.md`)

## 1. 核心数据模型

### 1.1 针铗采样帧 (`PinFrameSample`)

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `lot_id` | `str` | 匹布批次编号（如 `LOT-001`） |
| `chamber_idx` | `int` | 烘箱区段编号（正整数，如 `1..8`） |
| `seq_no` | `int` | 采样序号，与 `(lot_id, chamber_idx)` 共同构成规范主键 |
| `event_ts_ms` | `int` | 采样事件时间戳（毫秒），用于因果水位围栏 |
| `width_mm` | `float` | 实时织物门幅（毫米） |
| `weft_skew_deg` | `float` | 实时纬斜角度（度） |
| `pin_tension_n` | `float` | 针铗张力（牛顿，默认 `42.0`） |
| `is_seam_pad` | `bool` | 接布缝填充掩码标记，为 `true` 时零贡献 |
| `is_pin_drop` | `bool` | 空针/脱铗掩码标记，为 `true` 时零贡献 |
| `sentinel_flag` | `bool` | 传感器异常哨兵标记，为 `true` 时零贡献 |

### 1.2 SQLite WAL 数据表定义

1. **`stenter_rules`**：存储多版本定型机张力控制规则。
   - 主键：`rule_version INTEGER PRIMARY KEY`
   - 核心字段：`generation_id`（单调递增代际号）、`rule_label`、`target_width_mm`、`max_skew_deg`、`overfeed_lr`、`clip_norm`、`drift_temperature`、`active`、`updated_ms`。
2. **`chamber_batches`**：批次幂等受理与撤回/回滚台账。
   - 主键：`batch_key TEXT PRIMARY KEY`
   - 核心字段：`rule_version`（外键）、`generation_id`、`lot_id`、`sample_count`、`valid_count`、`digest`、`status`（`APPLIED` / `RETRACTED` / `ROLLED_BACK`）、`created_ms`。
3. **`weft_checkpoints`**：控制参数与定点整型累积检查点快照。
   - 主键：`checkpoint_id INTEGER PRIMARY KEY AUTOINCREMENT`
   - 核心字段：`rule_version`（外键）、`generation_id`、`watermark_ms`、`step_count`、`total_valid_count`、`width_scaled_sum`、`skew_scaled_sum`、`overfeed_param`、`expand_param`、`parity_digest`、`note`、`created_ms`。
4. **`chamber_hold_episodes`**：烘箱过热停调/恢复代际台账（恢复资格跨断流保留）。
   - 主键：`episode_id INTEGER PRIMARY KEY AUTOINCREMENT`
   - 核心字段：`chamber_idx`、`status`（`HELD` / `RELEASED`）、`reason`、`opened_ms`、`effective_watermark_ms`（停调生效水位，之前的事件不改账）、`consecutive_stable`（当前连稳批次数）、`required_stable`（恢复所需连稳批次数）、`released_ms`、`recovery_effective_ms`（恢复生效水位，取恢复首批首样事件时间）、`last_batch_key`、`opened_batch_watermark`（开启时 `chamber_batches` 的最大 `rowid`，用于未结算批次判定）。
5. **`hold_adjudication_receipts`**：逐批裁定幂等回执（回执留依据）。
   - 主键：`(batch_key, chamber_idx)`
   - 核心字段：`episode_id`（外键）、`decision`（`stable` / `unstable` / `zero_fluctuation_guarded` / `insufficient_evidence` / `recovered`）、`valid_count`、`width_mean_mm`、`width_std_mm`、`consecutive_stable_after`、`released`、`receipt_digest`、`created_ms`。
   - 同一 `(batch_key, chamber_idx)` 重复提交返回既有回执且 `duplicate_replay=True`，连稳计数不重复推进（同批重试不重复放行）。

## 2. 数值不变量规格

- **定点缩放倍率**：`SCALE_FACTOR = 10**8`，采用 `ROUND_HALF_EVEN` 量化。
- **六态等价容差**：逐条（`single_record`）、微批（`micro_batch`）、合批（`full_batch`）、乱序（`shuffled_order`）、多分片（`multi_shard`）、接布缝填充（`padded_seam`）六种模式下，`max_abs_delta <= 1e-12` 且 `parity_digest` 与 `step_digest` 完全一致。
- **高基线偏移精度**：在 `width_mm` 基线达到 `10^8` 量级时，中心矩标准差误差 `< 1e-11`。
- **流式内存边界**：处理规模增长时峰值内存保持线性有界（`linear_memory_ok = true`），不保留二次方历史全量明细缓存。

## 3. HTTP API 规范

### `POST /api/v1/stenter/batches`
请求体 JSON：
```json
{
  "batch_key": "batch-2026-001",
  "expected_version": 1,
  "watermark_ms": 1700000020000,
  "commit_step": true,
  "samples": [
    {
      "lot_id": "LOT-001",
      "chamber_idx": 1,
      "seq_no": 1,
      "event_ts_ms": 1700000000100,
      "width_mm": 1602.4,
      "weft_skew_deg": 0.35,
      "pin_tension_n": 49.2
    }
  ]
}
```
响应：`200 OK` 返回 `batch_receipt`、`duplicate_replay`、`ingest`、`scaling`、`fold`、`step`、`drift` 与 `checkpoint`；版本不匹配时返回 `409 Conflict`。

### `POST /api/v1/stenter/rules`
请求体需提供 `expected_version`、`rule_label`、`target_width_mm`、`max_skew_deg`、`overfeed_lr`、`clip_norm` 与可选 `drift_temperature`，成功返回 `200 OK` 与新激活规则及重置后的步进器快照；版本冲突返回 `409 Conflict`。

### `POST /api/v1/stenter/rollback`
请求体需提供 `target_version`、`expected_current_version` 与可选 `reason`，返回 `rollback_audit`、`active_rule` 及恢复检查点后的 `stepper` 状态。目标版本不存在时返回 `404 Not Found`。

### `POST /api/v1/stenter/retract`
请求体需提供 `lot_id`，撤回该匹布在 WAL 与整型累积器中的全部贡献并返回更新后的 `fold` 与 `checkpoint`。

### `POST /api/v1/stenter/holds`
请求体需提供 `chamber_idx`、`effective_watermark_ms` 与可选 `reason`、`required_stable`，为单个烘箱开启过热停调代际。生效水位之后的该烘箱样本被闸门置零（停调期样本不得影响调节），生效水位之前的已结算批次不改账。该烘箱已存在未关闭代际时返回 `409 Conflict`。

### `GET /api/v1/stenter/holds`
返回 `open_holds`（未关闭代际及连稳进度）、`released_recent`（近期恢复代际）与 `unsettled_batches`（已登记但缺少裁定回执的未结算批次，供断流后续跑补齐再复核）。

### 逐批裁定与批提交响应
`POST /api/v1/stenter/batches` 的响应新增 `hold_adjudication`（本批各停调烘箱的裁定回执列表）与 `hold_gate`（本批被闸门置零的样本数与未关闭停调烘箱清单）。裁定统计按规范键排序去重、锚点平移高精度中心矩计算：拆批乱序与整批汇总一致，重复键与接布缝不计，零波动批次触发守护并清零连稳，证据不足批次保留连稳进度。连稳批次数达到 `required_stable` 时裁定为 `recovered`，恢复生效水位取该批首个有效样本事件时间，恢复首批即与其他烘箱同口径进入调节。

### `GET /api/v1/stenter/state` 与 `GET /api/v1/stenter/audit`
分别返回运行态实时汇总（活跃规则、水位、延迟队列数、步进器参数、整型累积槽、漂移裁决）与 WAL 持久化审计统计。

## 4. 命令行子命令规范

- `python3 -m stenter_weft_accum.cli demo [--db PATH]`：执行完整流水线并校验六态对拍，退出码 `0` 表示通过。
- `python3 -m stenter_weft_accum.cli bench --items N --batches B`：执行流式基准并输出吞吐、P50/P95 延迟与 `tracemalloc` 峰值内存。
- `python3 -m stenter_weft_accum.cli fault-replay`：执行六态对拍、迟到匹布撤回与退版梯度隔离全链路验证。
- `python3 -m stenter_weft_accum.cli hold-replay`：执行过热停调、逐批恢复裁定、断流重启补齐与等价基线对拍全链路验证。
- `python3 -m stenter_weft_accum.cli serve --host HOST --port PORT [--db PATH]`：启动标准库 HTTP 服务。
