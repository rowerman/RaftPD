# tso

负责 Leader 租约持久化和高并发、严格单调的物理/逻辑时间戳分配。

- 上游调用方：TSO RPC、服务端选主流程。
- 下游依赖：`common`、Raft 日志与状态机。
- 修改注意：分配热路径不得执行磁盘 I/O；切换 Leader 或时钟回拨时不得倒退。

## LeaseManager

- `InitializeOnLeaderElected(last_persisted_ms)` 计算
  `base = max(now_ms, last_persisted_ms)`，把 `base + 1` 作为新租约起点。
- 初始窗口上限为 `lease_start + lease_window_ms`，默认窗口为 3000 毫秒。
- `RenewLease()` 计算 `max(now_ms, current_limit) + lease_window_ms`，先持久化新上限，
  成功后才更新内存原子水位。
- 初始化与续约共享互斥锁，避免同一次窗口被并发预留；读路径只加载原子变量。
- 持久化失败不会更新内存上限；`NotLeader` 失败会禁用旧 Leader 实例。
- `LeaseStartMs()` 和 `PersistedLimitMs()` 供后续 `TsoAllocator` 判断可分配物理区间。
