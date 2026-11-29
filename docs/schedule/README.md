# schedule

负责副本修复、Leader/Region 均衡、分裂检查及 Operator 分步执行。

- 上游调用方：服务端后台调度循环。
- 下游依赖：`metadata` 只读快照、`common`、Protobuf。
- 修改注意：同一 Region 同时只允许一个 Operator；所有调度判断必须基于一致快照。
