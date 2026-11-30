# schedule

负责副本修复、Leader/Region 均衡、分裂检查及 Operator 分步执行。

- 上游调用方：服务端后台调度循环。
- 下游依赖：`metadata` 只读快照、`common`、Protobuf。
- 修改注意：同一 Region 同时只允许一个 Operator；所有调度判断必须基于一致快照。

## Operator

- `Operator` 按顺序持有一组 `OperatorStep`，维护当前步骤索引和
  `kPending`/`kFinished` 状态。
- `Advance(region, response)` 根据最新 Region 状态跳过已完成步骤，并生成当前
  未完成步骤的调度指令；步骤未完成时重复返回同一指令。
- 支持 `AddLearnerStep`、`PromoteLearnerStep`、`TransferLeaderStep`、
  `RemovePeerStep` 和 `SplitRegionStep`。
- 副本与 Leader 步骤要求 Region ID 一致；Split 使用拆分键离开原区间或 Region ID
  变化作为完成信号。
- RemovePeer 禁止直接删除当前 Leader；执行期间目标变成 Leader 时，会动态选择
  其他健康 Voter 下发 TransferLeader，下一次心跳再继续删除。
- `IsTimeout(now)` 只判断尚未完成的 Operator；超时清理由后续
  `OperatorController` 负责。

## OperatorController

- Controller 使用互斥锁保护 Region 到 Operator 的映射，保证同一 Region 同时
  最多存在一个未完成 Operator。
- `max_pending_operators` 限制全局在途数量；达到上限时 `AddOperator` 返回可重试的
  `Timeout`。
- `Dispatch` 按 Region ID 查找并推进 Operator，完成后立即释放，不占用后续容量。
- `PruneExpired(now)` 删除全部超时 Operator 并返回删除数量。
- 所有状态修改均在 Controller 锁内完成，`Operator` 本身保持单线程状态机语义。
- 锁内只执行内存状态机操作，不调用持久化、网络或用户回调。

## ReplicaChecker

- `Check(cluster, region, out)` 每次最多生成一个副本修复 Operator。
- Down Peer 优先处理；Down Voter 数量不超标时生成
  `AddLearner → PromoteLearner → RemovePeer`，Down Leader 在 Promote 后插入
  `TransferLeader`。
- 无 Down Peer 且 Voter 不足时补齐副本；Voter 过多时删除非 Leader Voter。
- 新副本目标 Store 按可用容量降序、Region 数升序、Store ID 升序选择，并排除
  已有该 Region Peer 的 Store。
- 新 Peer 使用注入的 ID 分配回调；纯删除和健康检查不会消耗 Peer ID。
- Down 超时阈值由上游心跳分类负责，Checker 只消费 `down_peers`。

## BalanceSchedulers

- `BalanceLeaderScheduler` 从 Region 快照实时统计各 Up Store 的 Leader 数，
  在最大与最小差值超过容差时选择一个现有 Voter 执行 TransferLeader。
- `BalanceRegionScheduler` 统计各 Store 的 Region Peer 数，通过
  AddLearner → Promote → 可选 TransferLeader → RemovePeer 迁移一个副本。
- 默认容差为 1；每次 Schedule 最多生成一个 Operator，由 Controller 统一限流。
- 目标 Store 必须尚未承载该 Region；源 Peer 是 Leader 时删除前先迁移 Leader。
- Region 调度通过注入的 Peer ID 分配器创建新副本。

## SplitChecker

- `Check(region, out)` 在 Region 大小或写 QPS 达到阈值时生成一个 Split Operator。
- 默认阈值为 64 MiB 和 1,000,000 写 QPS；QPS 阈值设为 0 时禁用 QPS 触发。
- split key 可注入 Picker，未注入时使用 `start_key + '\0'`，并严格校验其位于原区间。
- 先分配新 Region ID，再按源 Peer 顺序分配新 Peer ID；Picker 或分配失败不生成 Operator。
- 新 Region Peer 保持源 Region 的 Store 分布，具体完成判断由 `SplitRegionStep` 负责。
