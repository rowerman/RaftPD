# 分布式集群控制面与分片调度中心（RaftPD）技术设计文档

## 1. 项目概述与设计目标

本项目旨在使用现代 C++（**C++17**）构建一个与 `RaftKV` 存储节点配套的高可用集群控制面与调度中心（下文简称 **RaftPD**，对标 TiKV Placement Driver 架构）。`RaftPD` 作为整个分布式存储集群的“大脑”，负责**集群拓扑与元数据持久化、分片（Region/Shard）路由维护、全局单调递增授时（TSO）以及自动化负载均衡与故障自愈调度**。

`RaftPD` 本身不承载用户 KV 读写流量，而是通过内嵌 3/5 节点 Raft 共识组保证控制面自身的高可用与强一致，并通过心跳机制与 `RaftKV` 存储节点交互，将单 Raft 组 `RaftKV` 升级为可水平扩展的 Multi-Raft 分布式集群。

### 1.1 核心能力清单

- **高可用元数据底座**：内嵌 Raft 共识组持久化集群配置（Store 列表、Region 元数据、路由 Epoch、调度状态与 TSO 租约），支持控制面 Leader 故障自动切换。
- **全局授时器（TSO, Timestamp Oracle）**：提供毫秒级高并发全局唯一、严格单调递增的时间戳分配（`物理时间戳 + 逻辑计数器`），通过持久化租约窗口保证 Leader 切换或时钟回拨下绝不倒退。
- **分片拓扑与路由索引**：维护 `[start_key, end_key)` 区间分片映射、副本分布（Peers）与 Leader 位置，支持百万级区间 $O(\log N)$ 快速路由检索与版本 Epoch 校验。
- **心跳采集与集群观测**：周期性接收 `RaftKV` Store 心跳与 Region 心跳，实时感知节点磁盘容量、QPS、读写热点、离线与副本缺失状态。
- **多策略调度引擎与 Operator 状态机**：支持容量均衡、Leader 均衡、热点分片拆分（Split）与副本迁移/补齐，通过异步 Operator 状态机安全驱动成员变更，保证调度期间服务不中断。

### 1.2 核心技术选型总览

| 架构层次 | 核心技术方案 | 关键设计考量 |
| :--- | :--- | :--- |
| 开发语言与构建 | C++17 + CMake + Protobuf + GoogleTest | 与 `RaftKV` 保持同一工具链，直接复用 `common`、`net`、`rpc`、`raft` 基础组件 |
| 网络与 RPC 层 | epoll (ET) 主从 Reactor + 自定义二进制帧 + Protobuf | 复用 `RaftKV` 二进制帧协议，支持长连接心跳与高并发 TSO 批量请求 |
| 控制面共识层 | 内嵌 Raft Group（或独立 `MetadataStore` 状态机） | 保证 Store/Region 元数据与 TSO 租约强一致，避免控制面单点故障 |
| 路由索引结构 | 内存有序区间映射（`std::map` / B+ 树区间索引）+ 读写锁 | 支撑代理层高频路由拉取与心跳并发更新，保证区间不重叠、无空洞 |
| 调度编排模型 | Strategy Checker + Operator 异步有限状态机 | 将复杂的副本迁移拆解为原子可控步骤，支持超时取消与冲突互斥 |

---

## 2. 整体分层架构与线程模型

### 2.1 系统分层架构

```text
+-------------------------------------------------------------------+
|         下游: RaftProxy (拉取路由 / 申请 TSO)                        |
|         上游: RaftKV Nodes (Store 心跳 / Region 心跳 / 接收指令)     |
+-------------------------------------------------------------------+
                                  |  Custom Binary Frame + Protobuf
                                  v
+-------------------------------------------------------------------+
|  [Layer 1] 网络与异步 RPC 层 (复用 RaftKV net/rpc 模块)             |
+-------------------------------------------------------------------+
                                  |
         +------------------------+------------------------+
         v                        v                        v
+------------------+   +--------------------+   +-------------------+
| [Layer 2a]       |   | [Layer 2b]         |   | [Layer 2c]        |
| TSO 授时引擎     |   | 路由与集群元数据    |   | 调度与编排引擎     |
| - 物理+逻辑时间戳 |   | - Store 状态表     |   | - Balance Checker |
| - 租约持久化     |   | - Region 区间索引   |   | - Split Checker   |
| - 批量原子分配   |   | - 心跳合并更新      |   | - Operator 状态机 |
+------------------+   +--------------------+   +-------------------+
         |                        |                        |
         +------------------------+------------------------+
                                  v
+-------------------------------------------------------------------+
|  [Layer 3] 元数据持久化与共识层 (Raft Consensus + Snapshot)        |
+-------------------------------------------------------------------+
```

### 2.2 多线程模型与锁边界设计

| 线程组 | 线程数量 | 职责范围 | 跨线程通信方式 |
| :--- | :--- | :--- | :--- |
| Reactor IO 线程池 | 1 + N | 接收 `RaftKV` 心跳、`RaftProxy` 路由查询与 TSO 请求 | 轻量请求直读内存路由/TSO；变更事件投递至 Raft Actor |
| PD Raft Actor 线程 | 1 | 驱动控制面自身选主、元数据日志复制与状态机 Apply | MPSC 队列串行化元数据变更，无锁保护 Raft 核心状态 |
| TSO 租约续期线程 | 1 | 定时向 Raft 组申请并持久化下一段物理时间窗口（如每 1s 续约 3s 窗口） | 原子变量发布最新可用时间窗口，分配路径仅做无锁/CAS 递增 |
| 后台调度线程（Coordinator） | 1 | 定时扫描 `ClusterInfo`，运行各类 Scheduler 生成 `Operator`，在 Region 心跳响应中下发指令 | 持 `shared_lock` 扫描集群视图，Operator 队列独立加锁 |

### 2.3 核心交互全链路时序

#### 1. TSO 全局授时路径（高频无磁盘 IO）
1. **租约预分配**：PD Leader 上任后，读取 Raft 中持久化的 `last_tso_window`，向 Raft 写入一条大于 `max(now_ms, last_tso_window)` 的新租约截止时间（例如推进 3 秒），提交后加载到内存原子状态。
2. **高并发分配**：`RaftProxy` 发起 `GetTsoRequest(count)`，IO 线程直接对内存原子变量执行 `CAS` / 逻辑位累加，一次分配 `count` 个连续逻辑序号，**全程不走磁盘 `fsync`、不走 Raft 日志**。
3. **窗口推进**：当物理时间接近当前租约窗口或逻辑计数器达到上限（如 `2^18`）时，后台线程异步推进下一个物理窗口并持久化。

#### 2. Region 心跳与调度指令下发路径
1. **心跳上报**：每个 Region 的 `RaftKV` Leader 周期性（如每 5s 或 Epoch 变化时）发送 `RegionHeartbeatRequest`，携带当前 `RegionEpoch`、副本列表 `Peers`、近似数据量 `approximate_size`、读写 QPS 与 Pending 副本信息。
2. **元数据更新**：若 Epoch 更新或统计信息变化，PD 更新内存 `RoutingTable`（结构变化同步写 Raft 元数据），并推进关联的 `Operator` 状态机。
3. **指令 piggyback 下发**：Coordinator 若为该 Region 生成了待执行指令（如 `TransferLeader`、`AddLearner`、`SplitRegion`），直接在 `RegionHeartbeatResponse` 中携带该指令返回，无需 PD 主动反连 `RaftKV`。

---

## 3. 核心模块详细设计

### 3.1 集群与分片路由元数据（`ClusterInfo` & `RoutingTable`）

- **Store 模型**：`StoreInfo` 保存 `proto::Store meta`、`region_count`、
  `leader_count`、`write_qps`、`read_qps` 和 `last_heartbeat`。`meta` 包含
  `store_id`、监听地址、状态（`Up / Disconnected / Offline / Tombstone`）以及
  `capacity_bytes / available_bytes`；已用容量由这两个字段推导，不重复存储。
- **Store 管理**：`StoreRegistry` 负责注册、心跳合并、管理离线和掉线判断。首次注册
  使用单调时钟，心跳拒绝时间倒退；`OFFLINE/TOMBSTONE` 不会被普通心跳恢复。
  `StoreRegistry` 自身不加锁，后续由 `ClusterInfo` 统一提供线程安全边界。
- **Region 模型**：记录 `region_id`、键区间 `[start_key, end_key)`（空串代表负无穷/正无穷）、`RegionEpoch { conf_ver, version }`、`peers` 列表（含 `Voter / Learner` 角色）及当前 `leader_peer_id`。
- **区间路由索引**：
  - 使用按 `end_key` 排序的有序映射表（`std::map<std::string, RegionEntry>`，空串表示 `+∞` 哨兵），实现任意 `key` 的 $O(\log N)$ `LocateKey(key)` 与范围 `ScanRegions(start, end, limit)`。
  - **Epoch 冲突防护**：每次 `Split` 递增 `version`，每次成员变更递增 `conf_ver`；心跳与代理查询严格校验 Epoch，拒绝陈旧覆盖。
  - 已实现 `RoutingTable`：
    - 空查询键从最小右端点开始，非空查询键使用右端点下界并跳过相等端点；
    - 普通心跳只更新同一 Range，范围变化必须调用原子 `ApplySplit`；
    - Split 子 Region 要求边界连续、版本递增、配置版本不变、Store 集合一致。
- 已实现 `ClusterInfo`：
  - 组合 Store 与 Region 元数据，用一把 `std::shared_mutex` 统一读写边界；
  - `ClusterSnapshot` 包含排序后的 UP Store 和完整 Region 拷贝，调度器不持有内部引用；
  - `TakeScheduleSnapshot` 在同一共享锁内生成组合视图，初始化空表返回空快照。
- 已实现 `MetadataStateMachine`：
  - Raft 日志承担 WAL，状态机顺序应用 Store、Region、Split、ID 号段和 TSO 租约命令；
  - `MetadataView` 保存全部 Store 与 Region，`ReplaceMetadata` 完成事务式恢复；
  - 快照包含应用水位、分配水位和 TSO 水位，并使用版本号、Payload 长度和 CRC32 校验。
- 已实现 `IdAllocator`：
  - 单 ID 通过原子 CAS 分配，当前号段耗尽时由互斥锁串行预留下一号段；
  - `AllocateRange` 通过一次 CAS 预留连续范围；余量不足时跳到新号段预留
    `max(batch_size, count)` 个 ID，单次范围内部不允许跨号段拼接；
  - 预留回调把 `AllocIdBatch` 写入 Raft 状态机，分配器本身不依赖 Raft 类型；
  - 号段发布使用零起点屏障，防止并发线程读取新旧号段混合状态；
  - `StepDown` 禁用旧 Leader，切主时丢弃未使用号段，从持久化分配水位继续。

### 3.2 全局授时器（TSO）设计

- **64 位时间戳编码**：
  - 高 46 位：物理时间（毫秒级单调偏移，可支撑数千年）；
  - 低 18 位：同一毫秒内的逻辑计数器（单毫秒最多分配 `262,144` 个时间戳）。
- **单调性保障**：
  - 每次系统启动或 PD Leader 切换，强制从持久化租约时间 `persisted_ts + 1ms` 起跳；
  - 若发生系统时钟回拨（`system_clock < current_physical`），保持物理部分不变并借用逻辑位或等待窗口追平，确保全局绝对单调递增。
- 已实现 `LeaseManager`：
  - 新 Leader 使用 `max(now_ms, last_persisted_ms) + 1` 作为租约起点；
  - 初始化和续约先把新 limit 写入 Raft，持久化成功后才发布原子内存水位；
  - 系统时钟回拨时以当前持久化 limit 为下界继续推进；
  - `StepDown` 或 `NotLeader` 失败禁用旧实例，避免旧 Leader 继续发布窗口。
- 已实现 `TsoAllocator`：
  - 使用单个 64 位原子状态保存下一个时间戳，热路径通过 CAS 批量预留；
  - 逻辑位耗尽后自然进入下一物理毫秒，整批结束水位受持久化租约上限约束；
  - 时间推进只允许物理位向前，切主后同时检查分配器和租约实例状态。

### 3.3 调度器（Schedulers）与 Operator 状态机

调度器与执行器解耦：**Scheduler 只负责“发现问题并生成计划（Operator）”**，**OperatorController 负责“限流、互斥与分步推进”**。

- **内置调度策略**：
  1. **ReplicaChecker（故障自愈）**：发现副本数不足 `max_replicas`（默认 3）或有副本处于 `Offline/Down` 超过阈值（如 30s），生成补副本或剔除故障副本的 `Operator`。
  2. **BalanceLeaderScheduler（Leader 均衡）**：统计各 `Up` Store 的 Leader 数量/权重，将高负载节点的 Leader 迁移到低负载节点（生成 `TransferLeaderStep`）。
  3. **BalanceRegionScheduler（容量均衡）**：结合 Store 已用空间与 Region 数量，将大节点上的 Region 副本迁移至空闲节点。
  4. **HotRegion / SplitChecker（热点与大 Region 拆分）**：当 `approximate_size` 超过 `max_region_size`（如 64 MB）或 QPS 持续超限，下发 `AskSplit` 指令建议切分点。
- **Operator 状态机步进示例（安全迁移副本）**：
  - `Step 1`: `AddLearner(target_store)` → 等待心跳确认新副本已加入且日志追平；
  - `Step 2`: `PromoteLearner(target_store)` → 升级为正式 `Voter`；
  - `Step 3`（若原节点为 Leader）: `TransferLeader(other_voter)`；
  - `Step 4`: `RemovePeer(source_store)` → 标记 Operator 完成。
  - 同一 Region 同时只允许存在 1 个活跃 `Operator`，防止并发调度互相打架；超时未完成则自动取消并清理状态。
- 已实现 `Operator` 步骤状态机：
  - 五种步骤分别根据最新 `RegionInfo` 判断完成，并生成对应 heartbeat 指令；
  - 已完成步骤自动跳过，未完成步骤支持按心跳周期重复下发；
  - Split 使用拆分键离开原区间或 Region ID 变化作为完成信号；
  - RemovePeer 禁止直接删除当前 Leader；执行期间目标变成 Leader 时，动态选择
    其他健康 Voter 下发 TransferLeader，超时判断与清理责任分离。
- 已实现 `OperatorController`：
  - 使用单一互斥锁保证同一 Region 只有一个在途 Operator；
  - 全局 `max_pending_operators` 限制调度风暴，完成后立即释放容量；
  - `PruneExpired` 单次遍历清理全部超时 Operator。
- 已实现 `ReplicaChecker`：
  - 根据 `down_peers`、Voter 数和 `max_replicas` 选择替换、补齐或删除动作；
  - 新 Peer ID 通过注入回调分配，目标 Store 优先选择可用容量高且负载低的节点；
  - Down Leader 在删除前插入 TransferLeader，多余 Voter 只选择非 Leader 节点删除。
- 已实现 Leader/Region 均衡调度器：
  - 从一致 Region 快照实时统计 Store 负载，默认容差为 1；
  - Leader 调度迁移现有 Voter，Region 调度通过 Add/Promote/可选 Transfer/Remove 迁移副本；
  - 每次只生成一个 Operator，由 Controller 统一执行互斥与全局限流。
- 已实现 `SplitChecker`：
  - 按 Region 大小和写 QPS 阈值生成 Split Operator；
  - 支持注入拆分键选择器和全局 ID 分配器，默认键为 `start_key + '\0'`；
  - 新 Region 保持源 Peer 的 Store 分布，先分配 Region ID 再分配 Peer ID。

---

## 4. 核心 Protobuf 接口定义（`proto/pd.proto`）

完整字段定义以 `proto/pd.proto` 为唯一来源，设计约束如下：

| 契约组 | 消息 | 关键约束 |
| :--- | :--- | :--- |
| 元数据 | `Store`、`Region`、`Peer`、`RegionEpoch` | 枚举零值表示未指定；Region 使用 `[start_key, end_key)` |
| TSO | `TsoRequest/Response` | 返回批量首时间戳，后续序号按 18 位逻辑空间连续分配 |
| ID 分配 | `AllocIdRequest/Response` | 返回连续区间 `[first_id, first_id + count)` |
| Store 心跳 | `StoreHeartbeatRequest/Response` | 上报容量、Region/Leader 数和读写 QPS |
| Region 心跳 | `RegionHeartbeatRequest/Response` | 上报 Epoch、Leader、故障/待处理副本及负载统计 |
| 调度 | `ChangePeerCmd`、`TransferLeaderCmd`、`SplitRegionCmd` | 通过响应中的 `schedule_cmd oneof` 单步下发 |
| 路由 | `GetRegionRequest/Response`、`ScanRegionsRequest/Response` | 支持点查、范围扫描、分页和非 Leader 提示 |
| 元数据日志 | `MetadataCommand`、`SplitRegionCommand`、`MetadataSnapshot` | 命令类型显式编号；快照保存完整状态和三个水位 |

所有响应均包含 `error` 与 `leader_hint`。RPC 方法编号由
`include/raftpd/common/pd_methods.h` 统一定义，当前使用 301-306。

---

## 5. 核心 C++ 接口抽象与工程目录结构

### 5.1 推荐工程目录结构

```text
raftpd/
├── CMakeLists.txt
├── proto/
│   └── pd.proto
├── include/raftpd/
│   ├── common/          # 复用或引用 RaftKV common (Status, Slice, Logger, Coding)
│   ├── metadata/        # Store, Region, RoutingTable, MetadataStore (Raft-backed)
│   ├── tso/             # TsoAllocator, LeaseManager
│   ├── schedule/        # Scheduler 接口, Operator, OperatorController, Balance/Replica 策略
│   └── server/          # PdServer, PdConfig, HeartbeatService
├── src/                 # 对应实现
├── tests/
│   ├── unit/            # RoutingTable, TsoAllocator, Operator 状态机单元测试
│   ├── sim/             # 模拟多 Store 心跳与调度收敛测试
│   └── bench/           # TSO 高并发压测与路由查询压测
└── scripts/             # 本地 3 节点 PD 集群启停脚本
```

### 5.2 关键解耦接口设计

```cpp
namespace raftpd {

// 1. 路由表与元数据只读/更新接口
class RoutingTable {
 public:
  virtual ~RoutingTable() = default;
  virtual Status LocateKey(std::string_view key, RegionInfo* out) const = 0;
  virtual Status ScanRegions(std::string_view start_key,
                             std::string_view end_key,
                             size_t limit,
                             std::vector<RegionInfo>* out) const = 0;
  virtual Status ApplyRegionHeartbeat(const proto::RegionHeartbeatRequest& req) = 0;
  virtual Status ApplyRegionSplit(uint64_t source_region_id,
                                  const proto::Region& left,
                                  const proto::Region& right) = 0;
};

// 2. 调度策略抽象（插件化扩展各类均衡与修复策略）
class Scheduler {
 public:
  virtual ~Scheduler() = default;
  virtual std::string Name() const = 0;
  virtual bool IsScheduleAllowed(const ClusterSnapshot& cluster) const = 0;
  virtual std::vector<std::unique_ptr<Operator>> Schedule(
      const ClusterSnapshot& cluster) = 0;
};

// 3. 单步调度动作抽象
class OperatorStep {
 public:
  virtual ~OperatorStep() = default;
  virtual bool IsFinished(const RegionInfo& region) const = 0;
  virtual proto::RegionHeartbeatResponse BuildCommand(
      const RegionInfo& region) const = 0;
};

}  // namespace raftpd
```

### 5.3 配置解析

- `PdConfig` 统一保存节点 ID、监听地址、PD Peers、数据目录、副本数、调度周期、
  Operator 上限、TSO 租约、均衡容差和 Region 拆分阈值。
- 文本配置使用 `key = value`，允许部分覆盖；命令行参数最终覆盖配置文件。
- Peers 使用 `id@host:port` 列表，解析阶段校验 Node ID、地址和端口唯一性。
- 所有解析在临时配置副本上完成，失败不会污染入口程序持有的配置。

### 5.4 服务端组装

- `PdServer` 共享持有 `MetadataStateMachine`，通过轻量 `StateMachine` 适配器交给
  `RaftNode`，使服务查询与 Raft Apply 使用同一份状态。
- Store 与 Region 心跳都转换为 `MetadataCommand` 后提交 Raft；Region 心跳提交成功
  后才由 `OperatorController` 生成响应中的单步调度命令。
- ID、TSO 租约和 TSO 分配器按 Leader 任期整体创建；失去 Leader 时先禁用旧实例，
  新 Leader 从状态机持久化的 ID/TSO 水位继续。
- 独立 Coordinator 线程按调度周期读取一致元数据快照，每轮最多提交一个 Operator。
- 六个 PD RPC 的 Leader 检查统一读取 `RaftNodeStatus`；非 Leader 业务响应写入
  `error` 和 PD Peer 表中的 `leader_hint`。

---

## 6. 测试验证与故障注入方案

| 测试场景 | 验证手段 | 必须满足的正确性不变量 |
| :--- | :--- | :--- |
| Store 生命周期 | 5 个 Store 注册并更新心跳，停止 1 个超过阈值 | 在线 Store 可查询，离线 Store 被准确识别且管理状态不回退 |
| TSO 单调性与时钟回拨 | 模拟系统时钟回拨 5 秒 + 触发 PD Leader 强制切换 | 切换前后分配的所有 `(physical, logical)` 严格递增，零重复、零倒退 |
| 区间路由完整性 | 连续触发 1,000 次随机 Split 与并发 `LocateKey` | 全键空间 `[ "", "" )` 始终连续覆盖、无空洞、无重叠 |
| 节点宕机自动补副本 | 模拟 4 节点集群中 1 个 Store 心跳超时 `Offline` | `ReplicaChecker` 自动生成迁移 Operator，最终所有 Region 恢复 3 副本 |
| 调度互斥与超时清理 | 对同一 Region 同时注入容量不均与 Leader 不均 | 同一时刻只允许 1 个活跃 Operator；卡死时超时取消不阻塞后续调度 |
| 并发与内存安全 | 全量测试开启 ASan / UBSan / TSan | 零内存泄漏、零 Data Race |

---

## 7. 分阶段开发路线图

| 阶段 | 里程碑名称 | 核心交付物 | 阶段验收标准 | 状态 |
| :--- | :--- | :--- | :--- | :--- |
| M1 | 工程骨架与复用基座 | CMake 集成、复用 `net/rpc/raft` 模块、`pd.proto` 定义 | 空工程与 `pd.proto` 编译通过，Smoke Test 通过 | 完成 |
| M2 | 区间路由与元数据存储 | `RoutingTable`、`ClusterInfo`、`MetadataStore`（Raft 持久化） | 支持 10 万级 Region 插入、Split 与 $O(\log N)$ `LocateKey`，重启可恢复 | 进行中；F1.1/F1.2/F1.3/F2.1/F2.2 完成 |
| M3 | 高并发 TSO 授时引擎 | `LeaseManager`、`TsoAllocator`（批量分配 + 单调性保护） | 单机压测 TSO QPS 达数十万级，Leader 切换与时钟回拨测试零倒退 | 进行中；F3.1/F3.2 完成 |
| M4 | 心跳服务与 ID 分配器 | `StoreHeartbeat`、`RegionHeartbeat`、全局单调 `AllocID` | 多模拟 Store 节点可注册、续约心跳并实时更新集群视图 | 完成；F2.2/F5.2 |
| M5 | Operator 与调度引擎 | `Operator`、`OperatorController`、`ReplicaChecker`、`BalanceLeader/Region`、`SplitChecker` | 模拟 4/5 节点倾斜与宕机场景，自动收敛至均衡与健康副本数 | 完成；F4.1/F4.2/F4.3/F4.4/F4.5 |
| M6 | 与 `RaftKV` 联调验证 | 对接真实 `RaftKV` 集群、Split/Transfer 指令联调与压测报告 | 真实 3~4 节点 `RaftKV` + 3 节点 `RaftPD` 完成端到端扩容与故障自愈 | 完成；F6.1/F6.2/F6.3 |
