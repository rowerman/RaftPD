# RaftPD 模块文档

| 模块 | 职责 | 主要上游 | 主要下游 |
| :--- | :--- | :--- | :--- |
| `common` | 复用 RaftKV 基础类型，并维护 PD RPC 方法编号 | 所有 RaftPD 模块 | RaftKV `common`、Protobuf |
| `metadata` | Store/Region 元数据、区间路由和集群快照 | RPC、调度器 | Raft、RaftKV `raft` |
| `tso` | 物理时间租约与批量时间戳分配 | RPC、服务端 | Raft、RaftKV `common` |
| `schedule` | 调度策略、Operator 状态机与并发控制 | 服务端后台线程 | metadata、Protobuf |
| `server` | 配置、RPC 注册和组件生命周期编排 | 入口程序 | `common`、`metadata`、`tso`、`schedule`、RaftKV `net/rpc` |
| `proto` | 跨进程请求、响应和调度命令的数据契约 | 所有业务模块 | Protobuf 运行时 |
| `tests` | 单元测试、仿真测试和性能测试 | 开发者、CI | 各模块公开接口 |

## 当前状态

| 阶段 | 状态 | 已完成内容 |
| :--- | :--- | :--- |
| P0 工程骨架 | 完成 | CMake、RaftKV 依赖、控制面协议、冒烟和协议测试 |
| F1.1 StoreRegistry | 完成 | Store 注册、心跳统计、管理状态、离线判定和单元测试 |
| F1.2 RoutingTable | 完成 | Region 索引、定位、扫描、Epoch 校验、原子 Split 和随机对拍 |
| F1.3 ClusterInfo | 完成 | 统一读写锁、元数据查询与更新、独立调度快照和并发测试 |
| F2.1 MetadataStateMachine | 完成 | Raft 元数据命令、事务式恢复、CRC 快照和持久化测试 |
| F2.2 IdAllocator | 完成 | 原子号段分配、Raft 批量预留、切主禁用和 50000 ID 并发测试 |
| F3.1 LeaseManager | 完成 | 物理时间预租约、持久化续约、时钟回拨保护和并发测试 |
| F3.2 TsoAllocator | 完成 | 64 位打包状态、CAS 批量分配、租约边界和 100 万次并发调用测试 |
| F4.1 Operator | 完成 | 多步骤状态机、副本迁移、Leader 迁移、Split、超时和错误校验 |
| F4.2 OperatorController | 完成 | Region 互斥、全局限流、完成清理、超时清理和并发测试 |
| F4.3 ReplicaChecker | 完成 | Down 副本替换、数量修复、目标 Store 选择和安全迁移 |
| F4.4 BalanceSchedulers | 完成 | Leader/Region 负载统计、容差控制、单步迁移和 100 Region 收敛 |
| F4.5 SplitChecker | 完成 | 大小/QPS 阈值、拆分键选择、Region/Peer ID 分配和 Split Operator |
| F5.1 PdConfig | 完成 | 默认值、文件解析、命令行覆盖、多节点 Peers 和严格校验 |
| F5.2 PdServer | 完成 | 六类 RPC、Leader 提示、Handler 线程池、后台调度、入口程序和三节点切主测试 |
| F6.1 SimCluster | 完成 | 200 Region、五 Store 扩容、故障补副本和恢复再均衡三场景收敛 |
| F6.2 pd_bench | 完成 | 单次/批量 TSO 与 GetRegion 多线程压测、QPS 和延迟分位报告 |
| F6.3 真实集群联调 | 完成 | 3 节点 RaftPD、4 节点 RaftKV、Agent 心跳、Leader 调整和故障副本替换 |

## 构建与依赖

工程默认使用 Debug 构建，依赖由共享 vcpkg 环境提供。RaftKV 通过
`RAFTKV_SOURCE_DIR` 接入，默认值为同级的 `../KV-store`。构建使用隔离的
ExternalProject，只构建 `raftkv_common`、`raftkv_net`、`raftkv_proto`、
`raftkv_rpc` 和 `raftkv_raft`，不会把 RaftKV 的测试注册到 RaftPD 的 CTest。

Debug 构建和全量测试：

```bash
cmake -S . -B build -G Ninja
cmake --build build --parallel
ctest --test-dir build --output-on-failure
```

只测试受影响范围时使用 CTest 正则，例如：

```bash
ctest --test-dir build -R '^store_registry_test$' --output-on-failure
```

Release 和 sanitizer 构建必须使用独立目录：

```bash
cmake -S . -B build-release -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake -S . -B build-asan -G Ninja -DENABLE_ASAN=ON
cmake -S . -B build-tsan -G Ninja -DENABLE_TSAN=ON
```

`ENABLE_ASAN=ON` 和 `ENABLE_TSAN=ON` 不能同时开启。TSan 测试由 CMake 自动使用
`setarch -R`，避免当前环境地址随机化导致运行时失败。各模块边界和修改注意事项见
对应目录中的 `README.md`。
