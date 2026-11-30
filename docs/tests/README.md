# tests

- `unit`：模块边界清楚、可快速执行的单元测试。
- `sim`：多 Store、多 PD 节点的故障与收敛测试。
- `bench`：TSO 和路由查询吞吐、延迟基准。

修改注意：测试不得依赖固定端口或遗留临时目录；并发测试应可在 ASan/TSan 下复现。

## 当前目标

| 目标 | 覆盖范围 |
| :--- | :--- |
| `pd_smoke_test` | RaftKV 公共头文件、Protobuf 和基础静态库链接 |
| `pd_proto_test` | 全部控制面消息及调度 oneof 的序列化往返 |
| `store_registry_test` | Store 校验、注册、心跳、管理状态、排序和掉线阈值 |
| `routing_table_test` | Region 定位、扫描、Epoch、原子 Split 和随机无重叠对拍 |
| `cluster_info_test` | 统一锁接口、快照隔离、Store/Region 组合查询和并发更新 |
| `metadata_state_machine_test` | 元数据命令、500 次 Region 更新恢复、Split、CRC 快照和幂等性 |
| `id_allocator_test` | 原子号段分配、回调失败、切主空洞和 16 线程 50000 ID 并发 |
| `lease_manager_test` | 预租约、续约、时钟回拨、持久化失败、切主和并发续约 |
| `tso_allocator_test` | 批量跨逻辑位、租约续期、时钟推进、溢出和 16 线程 100 万次分配 |
| `operator_test` | 四步副本迁移、步骤跳过、Split、超时及非法操作检查 |
| `operator_controller_test` | Region 互斥、容量限制、完成清理、超时重提和 16 线程竞争 |
| `replica_checker_test` | Down 副本/Leader 替换、数量修复、目标选择、ID 失败和时钟 |
| `balance_schedulers_test` | Leader 收敛、100 Region 容量收敛、容差和分配失败 |
| `split_checker_test` | 大小/QPS 阈值、默认键、非法键、ID 失败和参数校验 |
| `pd_config_test` | 默认值、文件/命令行覆盖、多节点 Peers 和错误输入 |
| `pd_server_test` | 单节点 RPC 全链路、参数错误、调度下发、三节点选主与 Leader 故障切换 |
| `pd_bench_test` | 压测参数、延迟分位、报告格式和三类真实 RPC 工作负载 |
| `kv_agent_test` | PD/RaftKV Agent 参数、节点列表和非法配置校验 |

## 执行方式

修改后先运行受影响测试，例如：

```bash
ctest --test-dir build -R '^store_registry_test$' --output-on-failure
```

`pd_bench` 需要连接运行中的 PD Leader：

```bash
./build/pd_bench --address=127.0.0.1:9000 --threads=8 \
  --warmup-ms=1000 --duration-ms=10000
```

同时检查 Release、ASan/UBSan 和 TSan 时，先在独立的 `build-*` 目录配置，再对该目录
执行相同的 CTest 正则。当前 F1.1 的四个配置均为 7/7 通过，F1.2 的四个配置均为 5/5
通过；F1.3 的 `cluster_info_test` 四个配置均为 4/4 通过，受影响三个 CTest 目标也
全部通过。F2.1 的 `metadata_state_machine_test` 四个配置均为 5/5 通过，受影响五个
CTest 目标也全部通过。F2.2 的 `id_allocator_test` 四个配置均为 4/4 通过。
F3.1 的 `lease_manager_test` 四个配置均为 6/6 通过。F3.2 的
`tso_allocator_test` 四个配置均为 6/6 通过，相关 `lease_manager_test` 同时通过。
F4.1 的 `operator_test` 四个配置均为 7/7 通过。
F4.2 的 `operator_controller_test` 四个配置均为 6/6 通过，相关 `operator_test`
同时通过。
F4.3 的 `replica_checker_test` 四个配置均为 8/8 通过，相关 Controller 与 Operator
测试同时通过。
F4.4 的 `balance_schedulers_test` 四个配置均为 5/5 通过，相关 Controller 与
Operator 测试同时通过。
F4.5 的 `split_checker_test` 四个配置均为 8/8 通过，相关 Controller 与 Operator
测试同时通过。
F5.1 的 `pd_config_test` 四个配置均为 7/7 通过。
F5.2 的 `pd_server_test` 四个配置均为 2/2 通过，相关 `pd_proto_test` 为 7/7、
`pd_config_test` 为 7/7。三节点切主用例在 TSan 下连续重复 3 次通过。
F6.2 的 `pd_bench_test` 四个配置均为 4/4 通过，真实单节点 PD 上三类工作负载
均成功完成；`pd_bench` 命令行连接独立 PD 进程的短时冒烟压测通过。
F6.3 的 `kv_agent_test` 与 `replica_checker_test` 四个配置均通过；真实
`cluster_up.sh` 联调完成自动注册、Leader 调整、故障副本替换和修复后 KV 读写。
