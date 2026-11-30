# RaftPD

RaftPD 是面向 RaftKV 的分布式集群控制面，负责 Store/Region 元数据、区间路由、
全局授时和自动调度。

## 当前进度

- P0 工程骨架与控制面协议：已完成。
- P1.1 `StoreRegistry`：已完成。
- P1.2 `RoutingTable`：已完成。
- P1.3 `ClusterInfo`：已完成。
- P2.1 `MetadataStateMachine`：已完成。
- P2.2 `IdAllocator`：已完成。
- P3.1 `LeaseManager`：已完成。
- P3.2 `TsoAllocator`：已完成。
- P4.1 `Operator`：已完成。
- P4.2 `OperatorController`：已完成。
- P4.3 `ReplicaChecker`：已完成。
- P4.4 Leader/Region 均衡调度器：已完成。
- P4.5 `SplitChecker`：已完成。
- P5.1 `PdConfig`：已完成。
- P5.2 `PdServer` 与 RPC 路由注册：已完成。

## 文档

- 模块文档入口：[docs/README.md](docs/README.md)
- 技术设计：[pd_technical_design.md](pd_technical_design.md)
- 逐 Feature 验收清单：[pd_feature_record.md](pd_feature_record.md)

## 依赖提醒

`CMakeLists.txt` 当前通过 `RAFTKV_SOURCE_DIR` 引用同级 `KV-store` 源码。项目归档时
需要确认 RaftKV 的目录位置和最终依赖方式。
