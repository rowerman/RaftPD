# scripts

存放本地集群启动、停止和故障演练脚本。

- 上游调用方：开发者和 CI。
- 下游依赖：构建产物及本地运行目录。
- 修改注意：脚本只能操作自身创建的数据目录和进程，不得按进程名全局终止进程。

## cluster_up.sh

一键启动 3 节点 `raftpd_server`、4 节点 `raftkv_server` 和一个 `pd_kv_agent`，
验证真实跨项目联调：

```bash
./scripts/cluster_up.sh
```

执行流程：

1. 构建并启动 RaftPD、RaftKV 和 Agent。
2. RaftKV 以节点 1/2/3 为初始 Voter，节点 4 作为待加入节点。
3. Agent 上报 Store/Region 心跳，PD 下发一次 Leader 调整。
4. 停止 Voter 2，Agent 扩展为 4 节点监控。
5. PD 驱动加入 Store 4、移除 Store 2，最终 Voter 为 1/3/4。
6. 使用真实 `raftkv_cli` 完成 Put/Get。

日志和运行目录默认保留在 `RPD_BUILD_DIR/cluster-up.*`。脚本只终止本次记录的 PID，
并通过数据目录或 Agent 二进制路径确认进程归属。
