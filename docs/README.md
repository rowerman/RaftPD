# RaftPD 模块文档

| 模块 | 职责 | 主要上游 | 主要下游 |
| :--- | :--- | :--- | :--- |
| `common` | 复用 RaftKV 基础类型，并维护 PD RPC 方法编号 | 所有 RaftPD 模块 | RaftKV `common`、Protobuf |
| `metadata` | Store/Region 元数据、区间路由和集群快照 | RPC、调度器 | Raft、RaftKV `raft` |
| `tso` | 物理时间租约与批量时间戳分配 | RPC、服务端 | Raft、RaftKV `common` |
| `schedule` | 调度策略、Operator 状态机与并发控制 | 服务端后台线程 | metadata、Protobuf |
| `server` | 配置、RPC 注册和组件生命周期编排 | 入口程序 | `common`、`metadata`、`tso`、`schedule`、RaftKV `net/rpc` |

工程默认使用 Debug 构建，依赖由共享 vcpkg 环境提供。RaftKV 通过
`RAFTKV_SOURCE_DIR` 接入，默认值为同级的 `../KV-store`。构建命令：

```bash
cmake -S . -B build -G Ninja
cmake --build build
ctest --test-dir build --output-on-failure
```

`ENABLE_ASAN=ON` 和 `ENABLE_TSAN=ON` 必须使用独立构建目录且不能同时开启。
各模块的边界和修改注意事项见对应目录中的 `README.md`。
