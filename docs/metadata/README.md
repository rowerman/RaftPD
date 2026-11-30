# metadata

负责 Store 注册、Region 路由、Epoch 校验、集群快照及 Raft 状态机持久化。

- 上游调用方：心跳 RPC、路由查询 RPC、调度器。
- 下游依赖：`common`、Protobuf、RaftKV `raft` 与存储抽象。
- 修改注意：路由更新必须保持区间连续且不重叠；旧 Epoch 不得覆盖新元数据。

当前已完成 `StoreRegistry`、`RoutingTable` 和 `ClusterInfo`；Raft 元数据状态机尚未实现。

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

## 模块边界

- `StoreRegistry` 只负责 Store；`RoutingTable` 只负责 Region。
- `RoutingTable` 负责 Region 元数据、区间索引和 Epoch，不直接修改 Store 表。
- 两者需要组合查询时，只能由 `ClusterInfo` 在统一锁边界内编排，不能通过全局变量或
  直接访问彼此的私有容器建立隐式耦合。
