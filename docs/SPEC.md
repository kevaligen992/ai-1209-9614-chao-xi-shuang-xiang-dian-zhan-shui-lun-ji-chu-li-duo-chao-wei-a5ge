# 契约规范 (`SPEC.md`)

## 1. 领域数据契约

### 1.1 双向贯流机组遥测样本 (`TurbineTelemetryRecord`)

| 字段 | 类型 | 约束 | 说明 |
|---|---|---|---|
| `unit_id` | `str` | 非空 | 水轮机机组编号（如 `BULB-01`） |
| `ts_ms` | `int` | `>= 0` | 采样毫秒时间戳 |
| `record_seq` | `int` | `>= 0` | 同毫秒内单调序列号 |
| `shard_id` | `str` | 非空 | 潮位分片标识（如 `ebb-s1`） |
| `tidal_phase` | `str` | `ebb \| flood \| slack` | 潮汐工况相位 |
| `head_upstream_m` | `float` | 有限实数 | 上游库区水位高程（m） |
| `head_downstream_m` | `float` | 有限实数 | 下游海侧水位高程（m） |
| `blade_pitch_deg` | `float` | `[-15.0, 45.0]` | 转轮桨叶角（度） |
| `gate_opening_pct` | `float` | `[0.0, 100.0]` | 导水叶开度百分比 |
| `runner_rpm` | `float` | `>= 0.0` | 水轮机转速（rpm） |
| `power_mw` | `float` | 有限实数 | 发电机有功出力（MW） |
| `cavitation_index` | `float` | `>= 0.0` | 空化压力系数 |
| `unit_weight` | `float` | `>= 0.0` | 机组采样权重（`0.0` 表示空槽/停机哨兵） |
| `status` | `str` | `active \| slack \| offline \| padding \| maintenance` | 工况状态标记 |

### 1.2 潮位标定表规则 (`TideTableRule`)

| 字段 | 类型 | 说明 |
|---|---|---|
| `rule_version` | `str` | 标定表版本号（如 `tide-v1.0`） |
| `lock_rev` | `int` | 乐观锁单调修订号 |
| `ebb_head_scale` | `float` | 落潮净水头标定乘子 |
| `flood_head_scale` | `float` | 涨潮净水头标定乘子 |
| `min_active_head_m` | `float` | 最小有效发电净水头阈值（m） |
| `min_gate_opening_pct` | `float` | 最小有效导叶开度阈值（%） |
| `cavitation_limit` | `float` | 空化预警门限 |
| `is_active` | `bool` | 是否为当前生效标定表 |

## 2. 数值不变量与并发契约

1. **五态归约等价性**：同一批样本经由逐条、微批、全批、任意乱序与多潮位分片折叠归并后，`active_count`、`total_weight`、`power_mean`、`head_variance`、`weighted_feature_sums` 须保持精确一致。
2. **平潮掩码零贡献**：当 `tidal_phase == "slack"`、`status != "active"`、`unit_weight <= 0`、`gate_opening_pct <= min_gate_opening_pct` 或有效净水头低于 `min_active_head_m` 时，样本在汇总、均值、二阶矩及梯度中贡献恒为零。
3. **大偏移与极端尺度稳健性**：对于带巨大基准高程偏移（如 `1e9 + delta`）的水位序列与 `1e-12` 至 `1e12` 跨度水头特征，归约方差与范数计算不得出现精度塌陷、溢出或除零。
4. **因果窗口隔离**：所有 `ts_ms > cutoff_ts_ms` 的超前潮位观测一律被截断隔离，禁止参与当前批次计算。
5. **SQLite WAL 乐观锁与版本回滚**：标定表变更、分片提交、分片撤回及版本回滚均在 `BEGIN IMMEDIATE` 事务内校验 `expected_lock_rev`；回滚后旧版本检查点与累积器自动打上隔离栅栏标记，防止残余污染恢复后的计算状态。
6. **批次准入空批零推动**：当一批记录经当前规则掩码后有效发电行数为零（整片 `slack` 平潮、全 `padding/maintenance/offline` 或零权重空槽、或全部低于 `min_gate_opening_pct`/`min_active_head_m`）时，准入结论为 `empty`：禁止写入 `shard_commits`、禁止效率步进、禁止新建检查点、禁止递增 `lock_rev`，仅允许追加审计事件；同一 `idempotency_key` 的重复空批结论保持一致。
7. **同相受理范围与候补隔离**：准入按 `tidal_phase` 与 `unit_id` 轨道判定连续性；真实连续的大潮读数进入当前活跃规则版本的既有归约/步进/提交链路；物理上解释不了的孤立跳变或异常段以 `CandidateItem` 进入有界候补队列，不得进入当前版本累积器与模型。与 `cavitation_index > cavitation_limit` 共现的跳变按空化可解释处理：保留受理但必须经空化权重衰减。混合批允许部分受理（`partial`），被受理的连贯核心仍须满足五态归约等价性。
8. **准入复杂度与资源上限**：单批准入判定为 O(N) 时间与 O(N) 引用级额外空间（参考窗口定长、候补队列有界）；在 20,000 条典型混合潮位批次上，准入扫描耗时应处于百毫秒量级，端到端摄入峰值内存不得随批次线性失控。
