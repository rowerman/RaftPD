# common

负责 RaftPD 的公共依赖适配和 RPC 方法编号。

- 上游调用方：`metadata`、`tso`、`schedule`、`server`。
- 下游依赖：RaftKV `common`、Protobuf。
- 修改注意：业务错误统一使用 `raftkv::Status`；RPC 方法编号一经发布不得复用。

`pd_methods.h` 当前保留 301-306，对应 TSO、ID 分配、Store/Region 心跳、
GetRegion 和 ScanRegions。编号属于线协议契约，不能因内部重构而调整。
