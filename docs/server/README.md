# server

负责配置解析、RPC 注册、后台线程和 PD 各组件生命周期管理。

- 上游调用方：`raftpd_server` 入口程序。
- 下游依赖：`common`、`metadata`、`tso`、`schedule`、RaftKV `net` 与 `rpc`。
- 修改注意：启动失败必须回滚已启动组件；非 Leader 请求必须返回 Leader 提示。

## PdConfig

- 保存节点 ID、监听地址、PD Peers、数据目录、副本数、调度周期、Operator 上限、
  TSO 租约、均衡容差和 Region 拆分阈值。
- 配置文件使用 `key = value`，支持部分覆盖；Peers 格式为
  `id@host:port,id@host:port`。
- 命令行支持 `--name=value` 与 `--name value`，覆盖顺序固定为调用方输入 →
  配置文件 → 命令行，与参数顺序无关。
- 节点 ID 为 0、非法地址/端口、重复 Peers、零副本和空数据目录均拒绝。
- `--help` 不要求配置有效；解析失败不会修改调用方原配置。

## PdServer

- `PdServer::Create` 创建并持有 `RaftLog`、共享 `MetadataStateMachine`、
  `RealRaftTransport`、`RpcServer` 与 `RaftNode`，启动前注册六个 PD RPC。
- RPC EventLoop 只负责解析和投递；需要等待 Raft 提交的业务 Handler 在 PD 自有
  Handler 线程池运行，避免阻塞 Raft 出站 RPC 的 EventLoop。
- `Start` 启动 RPC、Raft 和独立 Coordinator 线程；任一步失败会回滚已启动组件。
- `Stop` 幂等，依次阻止新 RPC、停止 Coordinator、禁用 Leader 运行组、停止 Raft
  和 RPC，允许挂起请求以 `Timeout` 或 `NotLeader` 结束。
- 元数据心跳通过 `MetadataCommand` 提交 Raft，成功后才查询路由或推进 Operator。
- ID、TSO 租约和 TSO 分配器随 Leader 任期整体重建；旧实例先 `StepDown`，新实例
  从状态机水位继续。
- Coordinator 每轮依次运行副本修复、Leader 均衡、Region 均衡和 Split 检查，最多
  提交一个 Operator。
- `GetRegion`、`ScanRegions`、`GetTso` 和 `AllocId` 只在 Leader 服务业务请求；
  非 Leader 响应写入 `error` 与从 PD Peer 表解析出的 `leader_hint`。
- `AllocId` 在 `leader_mutex` 内直接调用 `IdAllocator::AllocateRange`，不再逐 ID
  循环；响应继续通过 `first_id + count` 表示连续区间。
- 服务端当前复用 RaftKV 的 IPv4 RPC 与 Raft Transport，因此运行时地址必须是
  数字 IPv4 `host:port`。
