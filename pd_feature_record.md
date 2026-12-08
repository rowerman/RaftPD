# RaftPD 逐特性开发与验收清单（Feature Record）

本清单面向从零动手实现的开发者，将 **RaftPD（分布式集群控制面与调度中心）** 拆分为 **7 个阶段、24 个可独立编码与验证的 Feature**。每个 Feature 明确了**前置依赖、要建的文件、核心数据结构、必写函数、以及编译测试方法**，严格按顺序勾选 `[x]` 推进。

---

## Phase 0：工程骨架与公共依赖接入

### [x] F0.1 初始化 `raftpd` 目录结构与 `CMakeLists.txt`

- **目标**：搭建 `raftpd` 工程骨架，复用 `RaftKV` 的 `common / net / rpc / raft` 基础库，配置 Debug / Release 与 ASan / TSan 开关。
- **新建目录结构**：
  - `proto/`、`include/raftpd/{common,metadata,tso,schedule,server}/`、`src/{metadata,tso,schedule,server}/`、`tests/{unit,sim,bench}/`、`scripts/`
- **关键配置项（`CMakeLists.txt`）**：
  - 设置 `CMAKE_CXX_STANDARD 17`、`CMAKE_CXX_EXTENSIONS OFF`。
  - 通过 `add_subdirectory`、`find_package` 或隔离的 ExternalProject 引入 `raftkv_common`、`raftkv_net`、`raftkv_rpc`、`raftkv_raft`。
  - 开启 `-Wall -Wextra -Wpedantic` 及 `ENABLE_ASAN` / `ENABLE_TSAN` 选项。
- **编译与验收**：编写 `tests/unit/pd_smoke_test.cc`，执行 `cmake --build build && ctest --test-dir build --output-on-failure` 100% 通过。

### [x] F0.2 定义 `proto/pd.proto` 控制面协议

- **目标**：确定 Store/Region 元数据、心跳、TSO 与调度指令的 Protobuf 数据契约。
- **文件位置**：`proto/pd.proto`、`include/raftpd/common/pd_methods.h`
- **必写内容**：
  - `Store`、`Region`、`Peer`、`RegionEpoch` 结构体；
  - `TsoRequest / TsoResponse`、`AllocIdRequest / AllocIdResponse`；
  - `StoreHeartbeatRequest / Response`、`RegionHeartbeatRequest / Response`；
  - `GetRegionRequest / Response`、`ScanRegionsRequest / Response`；
  - `ChangePeerCmd`、`TransferLeaderCmd`、`SplitRegionCmd`。
- **测试验收**：编译生成 `.pb.h/.pb.cc`，编写序列化/反序列化往返测试通过。

---

## Phase 1：集群元数据与区间路由索引（Metadata Layer）

> **阶段目标**：在单机内存中先把 Store/Region 拓扑、区间二分查找与 Epoch 校验做扎实。

### [x] F1.1 `StoreRegistry` 节点状态管理

- **目标**：管理集群所有 `RaftKV` 节点的注册、地址映射、容量统计与离线判定。
- **文件位置**：`include/raftpd/metadata/store_registry.h`、`src/metadata/store_registry.cc`
- **核心数据结构**：
  - `struct StoreInfo { proto::Store meta; uint32_t region_count; uint32_t leader_count; uint64_t write_qps; uint64_t read_qps; SteadyTimePoint last_heartbeat; };`
  - `std::unordered_map<uint64_t, StoreInfo> stores_;`
- **必写函数**：
  - `UpsertStore(const proto::Store& store)`、`UpdateHeartbeat(const proto::StoreHeartbeatRequest& req, SteadyTimePoint now)`；
  - `MarkOffline(uint64_t store_id)`、`GetUpStores()`、`IsDisconnected(uint64_t store_id, SteadyTimePoint now, uint64_t max_downtime_ms)`。
- **测试验收**：模拟 5 个节点注册与心跳更新，停掉其中 1 个节点超过阈值后验证其被准确识别为 `Disconnected`。

### [x] F1.2 `RoutingTable` 区间路由索引与防空洞校验

- **目标**：实现毫秒级 `LocateKey`、范围 `ScanRegions` 与分片 `Split` 更新，保证区间严格连续不重叠。
- **文件位置**：`include/raftpd/metadata/routing_table.h`、`src/metadata/routing_table.cc`
- **核心数据结构**：
  - `struct RegionInfo { proto::Region meta; uint64_t leader_peer_id; uint64_t leader_store_id; uint64_t approx_size; uint64_t read_qps; uint64_t write_qps; std::vector<proto::Peer> down_peers; };`
  - `std::map<std::string, uint64_t> end_key_to_region_id_;`（注：用哨兵标记表示 `+∞` 无界右端点）
  - `std::unordered_map<uint64_t, RegionInfo> regions_;`
- **必写函数**：
  - `LocateKey(std::string_view key, RegionInfo* out) const`；
  - `ScanRegions(std::string_view start_key, std::string_view end_key, size_t limit, std::vector<RegionInfo>* out) const`；
  - `ApplyHeartbeat(const proto::RegionHeartbeatRequest& req)`（严格比对 `RegionEpoch`，拒绝旧 Epoch 覆盖）；
  - `ApplySplit(uint64_t source_id, const proto::Region& left, const proto::Region& right)`。
- **测试验收**：随机执行 1,000 次区间分裂与 10,000 次 `LocateKey`，与暴力线性扫描结果 100% 对拍一致，验证无重叠、无空洞。

### [x] F1.3 `ClusterSnapshot` 线程安全视图封装

- **目标**：利用 `std::shared_mutex` 为调度器和 RPC 查询提供一致性集群快照，隔离读写锁竞争。
- **文件位置**：`include/raftpd/metadata/cluster_info.h`、`src/metadata/cluster_info.cc`
- **必写函数**：`TakeScheduleSnapshot()`（短时间加 `shared_lock` 拷贝轻量化调度视图）、`UpdateRegion(...)`、`GetStore(...)`。
- **测试验收**：4 个线程并发 `LocateKey` + 2 个线程并发更新心跳/Split，TSan 零竞态警告。

---

## Phase 2：控制面高可用与元数据持久化（Raft Consensus Integration）

> **阶段目标**：让 PD 自身成为 3/5 节点强一致集群，Store/Region 元数据与 ID 永不丢失。

### [x] F2.1 `MetadataStateMachine`（基于 Raft 状态机接口）

- **目标**：实现 `raftkv::StateMachine`，将 `PutStore`、`PutRegion`、`AllocIdBatch`、`UpdateTsoLease` 作为 Raft 日志命令持久化。
- **文件位置**：`include/raftpd/metadata/metadata_state_machine.h`、`src/metadata/metadata_state_machine.cc`
- **核心数据结构**：
  - WAL/LSM 或本地快照目录保存全量 `Store`、`Region`、`next_alloc_id_`、`last_tso_physical_ms_`。
- **必写函数**：
  - `Apply(uint64_t log_index, const std::string& cmd_bytes)`；
  - `TakeSnapshot(uint64_t last_index, const std::string& dir)`、`LoadSnapshot(const std::string& dir)`。
- **测试验收**：写入 500 条 Region 变更后生成快照并重启恢复，验证内存 `RoutingTable` 与 `next_alloc_id_` 100% 还原。

### [x] F2.2 单调递增全局 `IdAllocator`

- **目标**：为新 Store、新 Region、新 Peer 分配全集群永不重复的 64 位 ID。
- **文件位置**：`include/raftpd/metadata/id_allocator.h`、`src/metadata/id_allocator.cc`
- **核心机制**：每次预分配一个号段（如 `batch_size = 1000`）写入 Raft 日志，内存中原子递增分配；号段耗尽或 Leader 切换时跳至下一号段。
- **范围分配**：`AllocateRange(count, first_id, last_id)` 返回连续闭区间；当前余量不足时丢弃旧号段尾部，按 `max(batch_size, count)` 预留新号段，确保单次范围不跨内部批次。
- **测试验收**：多线程并发申请 50,000 个 ID 并在中途切换 PD Leader，验证所有 ID 严格唯一且单调递增。

---

## Phase 3：全局授时器（TSO Engine）

> **阶段目标**：打造高并发、严格单调、抗时钟回拨的分布式时间戳引擎。

### [x] F3.1 `LeaseManager` 物理时间租约管理

- **目标**：PD Leader 上任时向 Raft 写入持久化的 TSO 物理时间窗口，防止切主或系统时间回拨导致时间戳倒退。
- **文件位置**：`include/raftpd/tso/lease_manager.h`、`src/tso/lease_manager.cc`
- **核心数据结构**：`std::atomic<uint64_t> persisted_limit_ms_`、`uint64_t lease_window_ms_ = 3000`。
- **必写函数**：
  - `InitializeOnLeaderElected(uint64_t last_persisted_ms)`（保证新起点严格 `> max(now_ms, last_persisted_ms)`）；
  - `RenewLease()`（后台定时推进窗口并落盘 Raft）。
- **测试验收**：注入系统时钟回拨 5 秒，验证新租约起点不会倒退。

### [x] F3.2 `TsoAllocator` 原子批分配器

- **目标**：在内存窗口内无盘 IO 地批量分配 `(physical_ms, logical)` 二元组。
- **文件位置**：`include/raftpd/tso/tso_allocator.h`、`src/tso/tso_allocator.cc`
- **核心数据结构**：将 64 位原子状态打包或使用自旋/细粒度锁保护 `{ uint64_t physical_ms; uint64_t logical; }`（`kMaxLogical = (1ULL << 18) - 1`）。
- **必写函数**：
  - `Allocate(uint32_t count, uint64_t* physical_ms, uint64_t* first_logical)`；
  - `TickUpdatePhysical(uint64_t now_ms)`（物理时间前进时重置 `logical = 0`；若 `logical` 耗尽且物理时间未前进则阻塞/推进物理位至租约上限内）。
- **测试验收**：16 线程并发调用 `Allocate(10)` 共 100 万次，验证生成的时间戳绝对有序且无重复，TSan 零告警。
- **实现状态**：单原子状态保存下一个时间戳，`Allocate` 通过 CAS 线性化批量预留；逻辑位耗尽后自然进位，不阻塞分配线程。
- **边界处理**：严格限制 46 位物理空间，批量结束水位不得越过持久化租约上限；切主后返回 `NotLeader`。
- **验证结果**：Debug、Release、ASan/UBSan、TSan 下 6/6 通过，100 万次并发调用无重复、无空洞。

---

## Phase 4：调度编排引擎（Operator & Schedulers）

> **阶段目标**：实现从“发现倾斜/故障”到“安全分步迁移”的完整自动化调度大脑。

### [x] F4.1 `Operator` 与多步骤状态机抽象

- **目标**：将复杂的副本或 Leader 变更拆解为原子步骤，支持检查完成状态与生成下发指令。
- **文件位置**：`include/raftpd/schedule/operator.h`、`src/schedule/operator.cc`
- **核心数据结构**：
  - `enum class OperatorKind { kReplica, kBalanceLeader, kBalanceRegion, kSplit };`
  - 步骤实现类：`AddLearnerStep`、`PromoteLearnerStep`、`TransferLeaderStep`、`RemovePeerStep`、`SplitRegionStep`。
- **必写函数**：
  - `Operator::Advance(const RegionInfo& region)`（推进已完成步骤，返回下一步需要下发的 `RegionHeartbeatResponse` 指令）；
  - `Operator::IsTimeout(SteadyTimePoint now) const`。
- **测试验收**：构造一个 4 步迁移 Operator，依次喂入模拟的 `RegionInfo` 变更，验证每步指令精确生成且最终进入 `kFinished`。
- **实现状态**：`Operator` 顺序管理五种步骤，未完成步骤重复下发，已满足步骤自动跳过。
- **安全边界**：拒绝错误 Region、缺失目标 Peer 和删除当前 Leader；Split 支持拆分键离开原区间或 Region ID 变化两种完成信号。
- **验证结果**：Debug、Release、ASan/UBSan、TSan 下 7/7 通过。

### [x] F4.2 `OperatorController` 并发控制与限流器

- **目标**：管理全集群在途 Operator，保证同一 Region 互斥执行并限制并发调度速率，避免调度风暴。
- **文件位置**：`include/raftpd/schedule/operator_controller.h`、`src/schedule/operator_controller.cc`
- **必写函数**：
  - `AddOperator(std::unique_ptr<Operator> op)`（检查 Region 冲突与各类别并发上限 `max_pending_operators_`）；
  - `Dispatch(const RegionInfo& region, proto::RegionHeartbeatResponse* resp)`；
  - `PruneExpired(SteadyTimePoint now)`。
- **测试验收**：向同一 Region 连续提交 2 个 Operator，验证第 2 个被拒绝；超时后清理再提交成功。
- **实现状态**：单一互斥锁保护 Region 表与全局容量，Dispatch 完成后立即释放 Operator。
- **并发边界**：重复 Region 优先返回 `InvalidArgument`，容量耗尽返回 `Timeout`；Prune 批量删除全部超时项。
- **验证结果**：Debug、Release、ASan/UBSan、TSan 下 6/6 通过，16 线程同 Region 竞争仅一个提交成功。

### [x] F4.3 `ReplicaChecker` 故障副本自愈策略

- **目标**：监控副本数不足、多余副本或长时间 `Down` 的副本，自动生成修复 Operator。
- **文件位置**：`include/raftpd/schedule/replica_checker.h`、`src/schedule/replica_checker.cc`
- **必写函数**：`Check(const ClusterSnapshot& cluster, const RegionInfo& region)`（按 Store 可用空间与副本分布打分选出最优目标 Store）。
- **测试验收**：模拟 4 节点集群中某 Store 下线，验证自动生成“向第 4 节点 `AddLearner -> Promote -> RemovePeer(down)`”修复计划。
- **实现状态**：Check 返回可执行 Operator，注入 Peer ID 分配器和时钟；目标 Store 按容量、Region 数、ID 确定选择。
- **安全边界**：Down Leader 先迁移再删除；多余 Voter 只删除非 Leader；数量已超标时不再补副本。
- **验证结果**：Debug、Release、ASan/UBSan、TSan 下 8/8 通过。

### [x] F4.4 `BalanceLeaderScheduler` 与 `BalanceRegionScheduler`

- **目标**：周期性检测 Store 间的 Leader 数量倾斜与存储容量倾斜，生成平滑迁移计划。
- **文件位置**：`include/raftpd/schedule/balance_schedulers.h`、`src/schedule/balance_schedulers.cc`
- **核心算法**：计算各 `Up` Store 的 Leader/Region 负载得分，仅当 `max_score - min_score > kBalanceTolerance` 时才生成迁移，防止无效抖动（Oscillation）。
- **测试验收**：构造 100 个 Region 全部集中在 Store 1 的极端倾斜集群，运行调度器若干轮后验证 Leader 与 Region 均匀分布到 3 个 Store。
- **实现状态**：从 Region 快照实时统计负载，每次生成一个迁移 Operator，默认容差为 1。
- **安全边界**：Leader 迁移只使用现有 Voter；Region 迁移排除已承载目标的 Store，源 Leader 删除前先 TransferLeader。
- **验证结果**：Debug、Release、ASan/UBSan、TSan 下 5/5 通过，100 Region 收敛到 34/33/33。

### [x] F4.5 `SplitChecker` 大分片拆分建议

- **目标**：根据心跳上报的 `approximate_size_bytes` 与 `write_qps`，触发超出阈值的 Region 进行分裂。
- **文件位置**：`include/raftpd/schedule/split_checker.h`、`src/schedule/split_checker.cc`
- **测试验收**：模拟某 Region 体积达到 `64 MB`，验证下发 `SplitRegionCmd`。
- **实现状态**：大小或写 QPS 达到阈值时生成 Split Operator，默认阈值为 64 MiB 和 1,000,000 QPS。
- **ID 与键选择**：先分配新 Region ID，再按源 Peer 顺序分配 Peer ID；支持注入 split key picker。
- **验证结果**：Debug、Release、ASan/UBSan、TSan 下 8/8 通过。

---

## Phase 5：服务端组装与接入（PD Server Layer）

> **阶段目标**：把 RPC 服务、后台调度循环和 Raft 控制面组装为可独立运行的 `raftpd_server`。

### [x] F5.1 `PdConfig` 与命令行/配置文件解析

- **目标**：支持配置节点 ID、监听地址、PD Peer 列表、数据目录、副本数与调度参数。
- **文件位置**：`include/raftpd/server/pd_config.h`、`src/server/pd_config.cc`
- **测试验收**：单元测试验证缺省值、非法配置拒绝与多节点参数解析。
- **实现状态**：支持部分覆盖的 `key = value` 文件、多节点 Peers 及命令行覆盖。
- **覆盖顺序**：默认/调用方输入 → 配置文件 → 命令行，不依赖命令行参数顺序。
- **验证结果**：Debug、Release、ASan/UBSan、TSan 下 7/7 通过。

### [x] F5.2 `PdServer` 全链路组装与 RPC 路由注册

- **目标**：注册 `GetTso`、`AllocId`、`StoreHeartbeat`、`RegionHeartbeat`、`GetRegion`、`ScanRegions` RPC 方法；非 Leader 节点自动返回 `leader_hint` 重定向。
- **文件位置**：`include/raftpd/server/pd_server.h`、`src/server/pd_server.cc`、`src/server/main.cc`
- **必写函数**：`Start()`、`Stop()`、各 RPC Handler、后台 Coordinator 定时调度循环。
- **测试验收**：本地拉起 3 节点 `raftpd_server` 集群，用测试客户端完成注册 Store、汇报 Region、申请 TSO 与 Kill Leader 后自动切主继续服务。
- **实现状态**：注册六类 RPC，Store/Region 心跳经 Raft 提交，非 Leader 返回
  `leader_hint`；Handler 线程池隔离网络 EventLoop，后台 Coordinator 定时提交调度。
- **验证结果**：Debug、Release、ASan/UBSan、TSan 下 `pd_server_test` 均为 2/2
  通过；三节点 Kill Leader 后新 Leader 可继续分配 ID 与 TSO。

---

## Phase 6：仿真收敛测试、联调与性能基准（Verification & Bench）

### [x] F6.1 多节点仿真调度收敛测试（`SimCluster`）

- **目标**：在内存仿真环境中运行完整 `PdServer` 与 5 个模拟 `RaftKV` Store（共 200 个初始 Region），注入节点扩容、宕机、恢复与随机心跳延迟。
- **文件位置**：`tests/sim/pd_sim_cluster_test.cc`
- **验收口径**：按用户确认，以功能最终收敛作为本轮通过条件，不以收敛耗时作为限制。
- **当前进度点（2026-11-30）**：
  - [x] 完成 `SimCluster` 测试方案和 200 Region 快照夹具设计。
  - [x] 新增 `tests/sim/pd_sim_cluster_test.cc`，覆盖扩容、Store 宕机补副本和
    Store 恢复再均衡三个场景。
  - [x] 在 CMake 中加入 `pd_sim_cluster_test` 目标、CTest 注册和 TSan
    运行器，测试目标可以编译。
  - [x] 修正 Store 心跳超时处理：超时 Store 会经 Raft 标记为
    `STORE_STATE_DISCONNECTED`，恢复心跳后回到 `UP`；相关单元和集成测试通过。
  - [x] 完成故障补副本停滞诊断，确认测试夹具心跳饥饿和 RemovePeer Operator
    失效是当前两个阻塞问题。
  - [x] 修复 RemovePeer 目标在执行期间变成 Leader 时只能等待超时的问题，并通过
    单元测试和完整三场景仿真测试。
- **验证结果**：扩容、故障补副本、恢复再均衡三个仿真场景全部通过；
  200 个 Region 最终均保持 3 个健康 Voter，`command_errors=0`。

### [x] F6.2 TSO 与路由查询压测工具（`pd_bench`）

- **目标**：多线程压测 `GetTso`（单次与 `count=100` 批量）及 `GetRegion` 吞吐与 P99 延迟。
- **文件位置**：`tests/bench/pd_bench.cc`、`tests/bench/pd_bench_core.h`、
  `tests/bench/pd_bench_core.cc`
- **验收标准**：输出完整的 QPS、P50/P99 延迟基线报告，用于简历量化指标。
- **实现状态**：
  - `pd_bench` 支持 `tso-single`、`tso-batch` 和 `get-region` 三类工作负载，
    默认连续运行全部工作负载。
  - 每个线程独立使用 EventLoop 和长连接，连接完成后统一预热和计时。
  - 报告包含请求数、成功数、失败数、测量窗口、RPC QPS、批量 Item QPS、
    P50/P95/P99/Max 延迟和最近错误。
  - `GetRegion` 使用 `key_prefix + (序号 % key_count)` 轮转查询。
- **使用方式**：

```bash
./build/pd_bench --address=127.0.0.1:9000 --threads=8 \
  --warmup-ms=1000 --duration-ms=10000 \
  --batch-count=100 --key-count=1000
```

- **验证结果**：`pd_bench_test` 在 Debug、Release、ASan/UBSan、TSan 下均为
  4/4 通过；测试启动真实单节点 PD，三类 RPC 均成功完成且零错误。

### [x] F6.3 与 `RaftKV` 真实集群联调脚本

- **目标**：编写 `scripts/cluster_up.sh`，一键拉起 3 节点 `raftpd_server` + 4 节点 `raftkv_server`，演示自动注册、心跳上报、Leader 均衡与宕机补副本。
- **文件位置**：`scripts/cluster_up.sh`、`src/integration/kv_agent.cc`、
  `include/raftpd/integration/kv_agent.h`
- **实现状态**：
  - `pd_kv_agent` 读取真实 RaftKV 节点状态，转换为 Store/Region 心跳。
  - RaftKV 增加初始 Voter 选择、Voter 状态查询和最小管理 RPC，用于执行 PD
    下发的加节点、删节点和 Leader 调整。
  - 集群初始使用 3 个 Voter 和 1 个备用节点；故障替换时由 PD 驱动加入备用节点并
    删除故障节点。
- **验证结果**：3 节点 RaftPD + 4 节点 RaftKV 自动注册、心跳、Leader 调整、
  Store 2 宕机后替换为 Store 4，以及修复后的 KV Put/Get 全部通过。
  RaftKV 与 RaftPD 受影响测试在 Debug、Release、ASan/UBSan、TSan 下均通过。
