# server

负责配置解析、RPC 注册、后台线程和 PD 各组件生命周期管理。

- 上游调用方：`raftpd_server` 入口程序。
- 下游依赖：`common`、`metadata`、`tso`、`schedule`、RaftKV `net` 与 `rpc`。
- 修改注意：启动失败必须回滚已启动组件；非 Leader 请求必须返回 Leader 提示。
