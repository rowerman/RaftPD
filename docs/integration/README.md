# integration

负责 RaftPD 与真实 RaftKV 集群之间的最小控制面桥接。

- 上游调用方：`pd_kv_agent` 和 `scripts/cluster_up.sh`。
- 下游依赖：RaftKV `KvStatus`、`KvAdmin` RPC，RaftPD `StoreHeartbeat`、
  `RegionHeartbeat` RPC。
- 修改注意：Agent 只转换观测数据和执行 PD 指令，不承载用户 KV 读写流量。

## pd_kv_agent

- 周期查询全部 RaftKV 节点状态。
- 将节点 ID 映射为 Store ID，并上报容量、Region/Leader 数和节点地址。
- 仅由 RaftKV Leader 上报一个覆盖全键空间的 Region。
- 记录 PD 分配的 Peer ID，并在 Region 心跳中保持该映射。
- 将 PD Add/Promote/Remove/TransferLeader 指令转换为 RaftKV 管理 RPC 调用。
- Leader 调整采用“旧 Leader 下台 + 目标 Voter 立即参选”，避免随机选主导致 PD
  Operator 长时间无法完成。
- Agent 对连续 Leader 调整设置最小间隔，避免单 Region 演示场景反复下台。
