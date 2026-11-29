# metadata

负责 Store 注册、Region 路由、Epoch 校验、集群快照及 Raft 状态机持久化。

- 上游调用方：心跳 RPC、路由查询 RPC、调度器。
- 下游依赖：`common`、Protobuf、RaftKV `raft` 与存储抽象。
- 修改注意：路由更新必须保持区间连续且不重叠；旧 Epoch 不得覆盖新元数据。

## StoreRegistry

- 管理 Store 元数据、容量/QPS 统计和最后一次心跳时间。
- 首次注册记录单调时钟；重复注册只更新元数据，不丢失运行统计。
- 心跳只接受已注册 Store，并拒绝时间倒退。心跳不会恢复 `OFFLINE/TOMBSTONE`
  管理状态，`DISCONNECTED` 在收到新心跳后恢复为 `UP`。
- `GetUpStores` 只返回 `UP` Store，并按 Store ID 排序。
- `IsDisconnected` 按心跳时差判断；`OFFLINE/TOMBSTONE` 属于管理状态，不计为掉线。
- 该类不持锁。F1.3 `ClusterInfo` 负责提供统一读写锁边界。
