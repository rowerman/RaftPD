# proto

负责定义控制面 RPC 的跨进程数据契约。

- 上游调用方：`common`、`metadata`、`tso`、`schedule`、`server`。
- 下游依赖：Protobuf 编译器与运行库。
- 修改注意：已使用的字段编号不得改义；可选语义变化应新增字段并保持旧客户端可解析。

## 当前消息

- 元数据：`Store`、`Region`、`Peer`、`RegionEpoch`。
- 授时与分配：`TsoRequest/Response`、`AllocIdRequest/Response`。
- 心跳：Store/Region 心跳请求和响应；Region 心跳响应可携带单步调度命令。
- 路由：`GetRegionRequest/Response`、`ScanRegionsRequest/Response`。
- 调度：`ChangePeerCmd`、`TransferLeaderCmd`、`SplitRegionCmd`。
- 元数据日志：`MetadataCommand`、`SplitRegionCommand`、`AllocIdBatch`、
  `UpdateTsoLease`。
- 元数据快照：`MetadataStoreState`、`MetadataSnapshot`。

枚举零值统一为 `*_UNSPECIFIED`，用于识别缺省或无效状态。ID 分配由
`IdAllocator::AllocateRange` 保证单次请求返回连续区间，协议仍使用
`first_id + count` 表示；TSO 批量响应返回首时间戳并由逻辑位连续推导后续值；
所有 RPC 响应保留 `error` 和 `leader_hint`，支持非 Leader 重定向。构建目标
`raftpd_proto` 生成并公开
`pd.pb.h/pd.pb.cc`。`MetadataCommandType` 标识 Raft 元数据日志语义，已用类型和字段
编号不得改义。

`StoreHeartbeatRequest.address = 8` 是首次 Store 注册的兼容扩展；首次心跳必须携带，
后续心跳可省略。已有 Store 不允许通过心跳静默改变地址。
