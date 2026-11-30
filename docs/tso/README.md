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

## TsoAllocator

- 时间戳按 `(physical_ms << 18) | logical` 打包，逻辑位范围是
  `[0, 2^18 - 1]`，物理位最多 46 位。
- 原子变量保存下一个可分配时间戳；`Allocate()` 用一次 CAS 预留整批连续区间，
  成功后才写入首物理时间和首逻辑序号。
- 批量可以从逻辑位末值跨入下一物理毫秒；结束水位不能越过
  `LeaseManager::PersistedLimitMs()`。
- `TickUpdatePhysical()` 只推进物理时间并清零逻辑位；旧时间不会导致水位回退。
- 参数错误、租约耗尽、物理时间溢出和切主分别返回 `InvalidArgument`、
  `Timeout`、`Corruption` 和 `NotLeader`。
- 每个已初始化的 Leader 租约代次应新建一个分配器。新 Leader 必须先完成
  `LeaseManager` 初始化，再创建并初始化 `TsoAllocator`，避免复用旧租约起点。
