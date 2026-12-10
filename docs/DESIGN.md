# 系统架构与数值稳定性设计 (`docs/DESIGN.md`)

## 1. 模块依赖有向无环图（DAG）

`src/stenter_weft_accum/` 严格划分为 8 个物理隔离的领域子包与顶层编排入口，依赖方向单向向下，杜绝循环引用与跨模块私有穿透：

```text
Layer 0: selvedge_pin_ingest      stenter_state_wal
               │                        │
Layer 1:       └────► weft_skew_scaler ◄┘
                           │
Layer 2:              chamber_shard_fold
                       │            │
Layer 3:   overfeed_grad_step   shrink_drift_arbiter
                       │            │
Layer 3b:      overheat_hold_recovery (ingest 契约 + WAL 持久化)
                       │
Layer 4:               weft_order_probe
                           │
Top:         runner.py -> http_api.py / cli.py
```

所有跨模块导入仅访问目标子包的公开门面（`__init__.py`、`contracts.py`、`service.py`）。

## 2. 批不变核心机制

### 2.1 规范键与因果事件水位
印染定型机多个烘箱采集的传感器帧以 `(lot_id, chamber_idx, seq_no)` 作为规范主键。`SelvedgePinIngestor` 执行严格因果水位围栏：所有 `event_ts_ms > watermark_ms` 的未来帧进入有界环形延迟队列，严禁泄露至当前批次的中心矩统计或梯度更新；当水位单调前移时再按序释放。接布缝（`is_seam_pad`）、空针脱铗（`is_pin_drop`）、非有限值（`NaN`/`Inf`）及负门幅哨兵值全部置为 `active=False` 且清零数值字段，确保掩码帧贡献恒为 0。

### 2.2 高基线抗相消中心矩与可合并桶
当门幅绝对坐标带有极大基线偏移（例如 `10^8 + 0.01 mm`）时，直接展开二阶平方差会产生严重精度丢失。`weft_skew_scaler` 对每个烘箱桶选取与排列顺序无关的最小有效值作为平移锚点，在高精度十进制上下文（34 位有效数字）下计算平移后偏移和与二阶中心矩，并在分片合并阶段使用并行中心矩组合公式，保证逐条拆分、微批切片、乱序重排与整批处理的均值与标准差误差 `< 1e-12`。对零方差烘箱及空烘箱显式触发保护标记，避免除零与 `NaN`。

### 2.3 `10**8` 定点整型微累积与精确匹布撤回
浮点加法不满足结合律，是微批/多烘箱分片数值漂移的根源。`chamber_shard_fold` 将每个有效残差按 `ROUND_HALF_EVEN` 量化为 `10**8` 倍整数，使跨分片合并满足严格交换律与结合律：
- 标量统计：`valid_count`、`width_scaled_sum`、`skew_scaled_sum`、`width_sq_scaled`、`skew_sq_scaled`、`cross_scaled`、`tension_scaled_sum` 均以任意精度整型累加。
- 集合摘要：将每个有效规范键的 128 位 `blake2b` 整数在模 `2**128` 环上累加，实现 O(1) 空间占用、顺序无关且完全可逆的 `parity_digest`。
- 迟到匹布撤回：按 `lot_id` 保存有界整型增量槽；撤回某匹布时直接做整型与模 `2**128` 减法，结果与从未摄入该匹布完全按位一致。

### 2.4 微批梯度累积与代际状态隔离
`overfeed_grad_step` 在整型域累计微批超喂梯度与扩幅梯度，仅在提交步进时统一除以 `accum_valid_count`、叠加 L2 权重衰减、按活跃规则的 `clip_norm` 执行范数限幅，并按逆平方根步长衰减更新控制参数。一旦规则版本切换或发生退版，`generation_id` 单调递增，步进器自动清空未提交的旧代际微批梯度，并在回滚时恢复目标版本检查点参数，阻断旧代际梯度污染。

### 2.5 极端得分防上下溢漂移仲裁
`shrink_drift_arbiter` 在计算多烘箱漂移权重前先过滤空烘箱（权重恒为 `0.0`），再对活跃烘箱得分除以温度后减去最大得分执行指数归一，即使面对 `+10^4` 或 `-10^4` 极端得分也不会触发溢出或全零下溢 `NaN`，活跃烘箱权重之和严格保持 `1.0`。

### 2.6 过热停调闸门与逐批恢复裁定
`overheat_hold_recovery` 面向中段烘箱过热停调场景，将"收批逐批裁定"建模为按 `(batch_key, chamber_idx)` 幂等的裁定状态机：

- **停调窗零权重闸门**：`OverheatHoldArbiter.gate_frames` 在归一化之前把停调窗内（`event_ts_ms >= effective_watermark_ms`）的该烘箱有效帧改写为 `active=False` 的零值掩码帧（`mask_reason="overheat_hold"`），后续中心矩、整型归约与梯度步进对其天然零贡献（停调期样本不得影响调节）；生效水位之前的事件与已结算批次一律不改账。
- **批不变稳定度统计**：裁定仅取停调窗内有效帧，按规范键排序去重（重复和接缝不计），在 34 位十进制上下文中做锚点平移中心矩归约，拆批、乱序、重复、`10^8` 级极端门幅基线下汇总与整批完全一致；零波动批次触发守护并保守清零连稳，证据不足批次保留连稳进度。
- **连稳恢复与同口径放行**：连续 `required_stable` 批门幅均值/波动同时落入容差即裁定 `recovered`，恢复生效水位取恢复首批首个有效样本事件时间——该批样本当即全量进入调节（恢复首批与其他烘箱同口径），停调窗样本则永久排除。
- **幂等回执与断流复原**：回执与代际进度在 `BEGIN IMMEDIATE` 事务内同事务落库，`(batch_key, chamber_idx)` 主键保证同批重试只重放回执、不重复推进连稳（同批重试不重复放行）；代际状态存于 `chamber_hold_episodes`，重启后由 WAL 复原（恢复资格跨断流保留），`opened_batch_watermark` 以单调 `rowid` 精确切分"开启前已结算"与"未结算"批次，后者经 `GET /api/v1/stenter/holds` 暴露并按幂等重提补齐再复核。裁定与闸门均为 O(批大小) 单趟处理，内存有界（运行守住性能）。

## 3. SQLite WAL 持久化与并发一致性

`stenter_state_wal` 维护 `stenter_rules`、`chamber_batches`、`weft_checkpoints`、`chamber_hold_episodes` 与 `hold_adjudication_receipts` 五张表，文件模式下启用 `WAL` 日志与外键约束。所有写入操作包裹在 `BEGIN IMMEDIATE` 事务内，通过 `expected_version` / `expected_generation` 乐观锁防止并发换版写穿；重复提交相同 `batch_key` 时返回 `duplicate_replay=True` 且不重复累加梯度；停调裁定回执与代际进度在同一事务落库，`(batch_key, chamber_idx)` 重复裁定只重放不推进。

## 4. 二期演进预留钩子

1. **动态异构微批拼包对齐**：可在 `SelvedgePinIngestor` 输出端扩展变长拼包调度器，将短匹布与长匹布按烘箱热度打包为统一微批槽位，借助现有掩码位与整型归约保持零误差。
2. **双版本灰度影子回滚隔离**：`StenterStateWALStore` 的 `generation_id` 与 `OverfeedGradStepper.isolate_generation` 已将规则参数与代际解耦，后续可增加 `shadow_generation_id` 轨道，在不影响主控制参数的前提下评估候选张力规则。
3. **自适应离群烘箱降权与增量对账快照**：`ShrinkDriftArbiter` 已产出逐烘箱稳定权重与隔离集合，二期可将非隔离烘箱的反漂移置信权重注入 `ChamberShardFolder` 的加权整型累积路径，并定期写入增量对账检查点。
