# 系统设计 (`DESIGN.md`)

## 1. 模块分层与单向依赖拓扑

系统按潮汐水轮机计算生命周期划分为八个物理独立的领域子包，顶层协调器 `coordinator.py` 串联各阶段服务，严格遵循无环单向依赖：

1. `sluice_head_feed`：遥测摄入、格式校验、因果截止时间拦截与分片切片。
2. `batch_admission`：批次准入 triage——按同相工况（ebb/flood）与同机组连续轨迹划定本批受理范围；空批短路不提交，解释不了的跳变逐记录进入候补队列，与空化共现的跳变按“空化可解释”保留并交下游衰减。检测为单遍 O(N)、定长参考窗口与有界队列。
3. `slack_tide_mask`：依据 `TideTableRule` 计算有效工况掩码、尺度解耦特征缩放与平潮零化。
4. `runner_power_sum`：基于规范化键序与十进制高精度上下文实现逐条/微批/合批/乱序/分片等价归约及可撤回累加。
5. `ebb_flood_stepper`：按涨潮/落潮分别维护线性效率回归向量，支持缩放范数裁剪与版本周期校验。
6. `cavitation_drift_gate`：检测机组空化超限与残差突变，并维护已回滚/废弃版本的隔离栅栏。
7. `tidal_wal_ledger`：基于 SQLite WAL 持久化标定表版本、分片幂等提交账本、迟到分片撤回重算与乐观锁回滚。
8. `head_revert_probe`：执行多相归约一致性核验、版本回滚残余隔离验证与线性复杂度压测探针。

依赖关系仅通过各子包的 `__init__.py`、`contracts.py` 与 `service.py` 公开接口流转，严禁跨模块引用内部私有细节。`batch_admission` 只依赖 `sluice_head_feed` 的记录契约与 `slack_tide_mask` 的规则/掩码判定，不反向依赖协调器或台账；协调器在既有 `ingest_and_step` 入口调用准入，通过范围的记录仍走原有掩码→归约→步进→WAL 提交链路。`admission_gate`、`batch_admission_gate` 仅为兼容性别名包。

## 2. 核心数值对齐机制

- **高程基准平移与高精度补偿累计**：计算上游/下游水位与出力方差时，先取首条有效样本作局部锚点偏移消除大基准常数，同时使用 50 位十进制上下文完成一阶、二阶中心矩与特征加权和归约，使分片合并与乱序归约均不产生浮点结合律漂移。
- **尺度归一化与范数安全裁剪**：计算梯度范数与特征缩放时先按最大绝对分量进行尺度提取，再求平方和并回乘尺度，避免极端微弱或超大水头特征引发上溢或下溢归零；方差分母强制不低于 `variance_floor`。
- **掩码零贡献隔离**：被屏蔽的平潮停机记录、维护空槽与零权重哨兵不进入有效计数 `active_count`、`total_weight`、一阶矩、二阶矩与梯度累计。

## 3. 版本演进与回滚隔离链路

`tidal_wal_ledger` 作为标定表规则的持久化真源，每次发布新标定版本或执行回滚都会递增 `lock_rev` 并触发下游联动：

- `slack_tide_mask` 绑定当前活跃 `TideTableRule` 的净水头缩放乘子与门限参数；
- `runner_power_sum` 在分片摘要中携带 `rule_version`，拒绝跨版本直接合并；
- `ebb_flood_stepper` 检查输入摘要与模型状态的版本号是否一致，版本切换或回滚时自动重置或加载目标版本干净检查点；
- `cavitation_drift_gate` 将被回滚版本的编号纳入栅栏集合，任何迟到分片或缓存状态若携带已隔离版本号即刻拦截并禁止写回模型参数。

## 4. 批次准入与候补隔离链路

`batch_admission` 在 `TidalStationCoordinator.ingest_and_step`（HTTP `/api/v1/tidal/ingest` 同一入口）取得因果截止后的 `FeedIntakeReport.accepted` 之后、空化衰减与归约之前执行：

1. **空批判定**：复用 `evaluate_slack_mask` 与当前 `TideTableRule` 门限统计有效发电行；有效行恒为零时判 `empty`，并细分 `flat_tide`（整片 slack）、`empty_tank`（padding/maintenance/offline 或零权重哨兵）、`below_operating_threshold`（ebb/flood 但导叶/水头/权重不达标）与 `no_records`。空批只写 `ADMISSION_EMPTY_BATCH` 审计事件，不插入 `shard_commits`、不写检查点、不递增 `lock_rev`、不步进模型。
2. **同相连续性划界**：有效行按 `(tidal_phase, unit_id)` 组成时间序轨道；以首三条中位数（短轨以首条为锚）建立稳健参考，顺序比较水头阶跃、出力-水头×导叶负载因子残差与直接出力阶跃；被标记的跳变记录不更新参考，避免污染后续邻接读数。
3. **空化解释**：跳变记录若 `cavitation_index > rule.cavitation_limit`，视为空化可解释的大潮波动，保留在受理范围并由 `attenuate_cavitation_outliers` 按 `(limit/cav)^2` 降权，再由漂移门决定是否建议回滚；不进入候补。
4. **分流结果**：`admitted`（全连贯）/ `partial`（连贯核心入版、跳变入队）/ `deferred`（无连贯核心）。入版记录集合保留全部被掩码行以维持既有归约计数与比特级等价；候补项进入线程安全、FIFO 有界的 `CandidateQueue`（按 `idempotency_key + canonical_key` 去重，超容淘汰最旧项），可经 `/candidates/review` 复核、`/candidates/ingest` 以 `force_admit` 重投。
5. **预算**：检测为 O(N) 单遍加每轨定长中位数，不复制记录载荷（队列仅持有记录引用）；20k 记录扫描约数十毫秒，50k 端到端摄入约 0.6s、峰值 RSS 约 71MiB。
