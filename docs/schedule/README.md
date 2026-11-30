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
- RemovePeer 禁止删除当前 Leader，调用方必须先完成 TransferLeader。
- `IsTimeout(now)` 只判断尚未完成的 Operator；超时清理由后续
  `OperatorController` 负责。
