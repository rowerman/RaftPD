# metadata

负责 Store 注册、Region 路由、Epoch 校验、集群快照及 Raft 状态机持久化。

- 上游调用方：心跳 RPC、路由查询 RPC、调度器。
- 下游依赖：`common`、Protobuf、RaftKV `raft` 与存储抽象。
- 修改注意：路由更新必须保持区间连续且不重叠；旧 Epoch 不得覆盖新元数据。

当前已完成 `StoreRegistry`、`RoutingTable`、`ClusterInfo`、
`MetadataStateMachine` 和 `IdAllocator`。

## StoreInfo

| 字段 | 含义 |
| :--- | :--- |
| `meta` | Store ID、地址、管理状态和容量元数据 |
| `region_count` / `leader_count` | Store 当前承载的 Region 和 Leader 数 |
| `write_qps` / `read_qps` | 最近一次心跳上报的吞吐统计 |
| `last_heartbeat` | 最近一次心跳的单调时钟时间 |

## StoreRegistry

- 管理 Store 元数据、容量/QPS 统计和最后一次心跳时间。
- `UpsertStore` 校验非零 ID、非空地址、有效状态及
  `available_bytes <= capacity_bytes`。首次注册记录当前单调时钟；重复注册只替换
  `meta`，保留运行统计和最后心跳。
- `UpdateHeartbeat` 只接受已注册 Store；容量关系非法或时间倒退返回
  `InvalidArgument`。它更新容量、Region/Leader 数和 QPS，但不会恢复
  `OFFLINE/TOMBSTONE` 管理状态；`DISCONNECTED` 收到心跳后恢复为 `UP`。
- `MarkOffline` 将 Store 置为 `OFFLINE`，未知 Store 返回 `NotFound`，
  `TOMBSTONE` 禁止回退，重复标记是幂等成功。
- `GetUpStores` 只返回状态为 `UP` 的 Store 快照，并按 Store ID 排序。
- `GetAllStores` 返回包含 `DISCONNECTED/OFFLINE/TOMBSTONE` 的全量排序快照。
- `LoadStores` 校验全部条目后在临时表中构建索引；恢复时统一把心跳时间设置为加载时刻。
- `IsDisconnected` 对显式 `DISCONNECTED` 返回真；对 `UP` Store 仅在心跳时差严格
  大于阈值时返回真；`OFFLINE/TOMBSTONE` 和未知 Store 返回假。
- `GetStore` 返回指定 Store 的拷贝，未知 ID 或空输出指针返回错误。
- `StoreRegistry` 不持锁。所有并发访问必须由 F1.3 `ClusterInfo` 在统一读写锁边界内
  编排，不能直接共享可变状态。

## RegionInfo

| 字段 | 含义 |
| :--- | :--- |
| `meta` | Region ID、键区间、Epoch 和 Peer 列表 |
| `leader_peer_id` / `leader_store_id` | 当前 Region Leader 及所在 Store |
| `approx_size` | 最近一次心跳上报的近似数据量 |
| `read_qps` / `write_qps` | 最近一次心跳上报的读写吞吐 |
| `down_peers` | 心跳上报的异常副本 |

## RoutingTable

- 初始空表只接受覆盖全键空间的 Region `["", "")`。
- `end_key_to_region_id_` 按右端点排序；自定义比较器把空字符串作为真正的正无穷哨兵。
- `LocateKey` 返回包含指定键的唯一 Region；空查询键从最小右端点开始。
- `ScanRegions` 返回与 `[start_key, end_key)` 相交的 Region，并遵守 `limit`。
- `ApplyHeartbeat` 校验 Region、Peer、Leader 和 Epoch；相同 Epoch 不允许修改 Peer，
  高 Epoch 也不能通过普通心跳修改 Range。
- `ApplySplit` 原子替换源 Region；子 Region 必须边界连续、版本递增、配置版本不变、
  Store 集合一致且 Peer ID 互不冲突。
- `LoadRegions` 校验 Region/Leader、ID 唯一性和完整键空间覆盖，全部通过后才替换索引。
- `RoutingTable` 不持锁，失败路径不会留下部分索引更新。

## ClusterSnapshot

| 字段 | 含义 |
| :--- | :--- |
| `stores` | 当前所有 `UP` Store 的排序快照 |
| `regions` | 当前完整 Region 路由视图 |

快照中的对象全部为独立拷贝，调度线程可以在释放共享锁后使用，不会持有内部容器元素。

## ClusterInfo

- 组合 `StoreRegistry` 与 `RoutingTable`，并持有一把 `std::shared_mutex` 作为唯一并发
  访问边界；读取使用 `shared_lock`，更新使用 `unique_lock`。
- `UpsertStore`、`UpdateStoreHeartbeat`、`MarkStoreOffline` 转发 Store 更新；
  `GetStore`、`GetUpStores`、`IsStoreDisconnected` 在共享锁内生成查询结果。
- `UpdateRegion` 和 `SplitRegion` 分别转发 Region 心跳合并与原子 Split；
  `LocateKey` 和 `ScanRegions` 在共享锁内查询路由。
- `TakeScheduleSnapshot` 在同一共享锁内读取 Store 与 Region，返回独立
  `ClusterSnapshot`。初始 Region 表为空时返回成功和空视图，其他扫描错误原样传播。
- `TakeMetadataView` 导出包含全部 Store 的 `MetadataView`，供 Raft 状态机生成快照。
- `ReplaceMetadata` 先构建并校验新的 Store/Region 状态，再在独占锁内整体替换。

## MetadataStateMachine

- 实现 `raftkv::StateMachine`，按日志索引顺序应用 `PutStore`、`PutRegion`、
  `SplitRegion`、`AllocIdBatch` 和 `UpdateTsoLease`。
- Raft 日志承担 WAL；快照保存全部 Store、Region、`last_applied_index`、
  `next_alloc_id` 和 `last_tso_physical_ms`。
- 旧日志索引直接幂等成功；命令校验或应用失败时不推进应用水位。
- 快照文件包含魔数、版本、Payload 长度和 CRC32；加载时完整校验后才替换内存状态。
- `SplitRegion` 是必要的结构变更命令，保证日志压缩后仍能恢复分裂路由。

## IdAllocator

- 构造函数注入号段预留回调和默认 1000 的号段大小；回调负责把 `AllocIdBatch` 提交到
  Raft 并返回已提交号段首 ID。
- 单 ID 快路径使用原子 CAS 递增 `next_id_`，不获取互斥锁。
- `AllocateRange` 使用闭区间返回连续范围；号段余量足够时通过一次 CAS 预留整段。
- 范围请求无法放入当前余量时，放弃旧号段尾部并预留
  `max(batch_size, count)` 个 ID，保证单次范围全部来自同一号段。
- 号段耗尽时使用互斥锁串行预分配；发布新号段前临时清零起点，避免并发线程观察到
  新旧号段混合视图。
- 预留回调返回的起点必须非零、不会溢出且不小于旧号段终点。
- `StepDown` 禁用当前实例并清空内存号段；旧 Leader 后续分配返回 `NotLeader`，
  新 Leader 从状态机持久化的 `next_alloc_id` 继续。
- 切主和跨号段范围请求都允许产生空洞，但同一范围内部严格连续，所有 ID 不会重复或
  回退。

## 模块边界

- `StoreRegistry` 只负责 Store；`RoutingTable` 只负责 Region。
- `RoutingTable` 负责 Region 元数据、区间索引和 Epoch，不直接修改 Store 表。
- 两者需要组合查询时，只能由 `ClusterInfo` 在统一锁边界内编排，不能通过全局变量或
  直接访问彼此的私有容器建立隐式耦合。
