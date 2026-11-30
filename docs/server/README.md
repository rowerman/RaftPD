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
