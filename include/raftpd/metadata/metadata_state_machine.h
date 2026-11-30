#ifndef RAFTPD_METADATA_METADATA_STATE_MACHINE_H_
#define RAFTPD_METADATA_METADATA_STATE_MACHINE_H_

#include <cstdint>
#include <shared_mutex>
#include <string>
#include <string_view>

#include "raftpd/metadata/cluster_info.h"
#include "raftkv/raft/state_machine.h"

namespace raftpd {

// 按 Raft 日志顺序维护可持久化的集群元数据。
class MetadataStateMachine final : public raftkv::StateMachine {
 public:
  MetadataStateMachine() = default;

  // 解析并应用一条已提交元数据命令。
  raftkv::Status Apply(
      uint64_t log_index, const std::string& command) override;

  // 将 last_index 对应的全量状态写入空目录。
  raftkv::Status TakeSnapshot(
      uint64_t last_index, const std::string& directory) override;

  // 完整校验快照后事务式替换当前状态。
  raftkv::Status LoadSnapshot(const std::string& directory) override;

  // 返回下一个尚未预分配的 ID。
  uint64_t NextAllocId() const;

  // 返回已持久化的最大 TSO 物理时间。
  uint64_t LastTsoPhysicalMs() const;

  // 返回最后成功应用或恢复的日志索引。
  uint64_t LastAppliedIndex() const;

  // 复制指定 Store 的快照。
  raftkv::Status GetStore(uint64_t store_id, StoreInfo* out) const;

  // 用成功的 Store 心跳刷新运行统计和最后心跳时间。
  raftkv::Status UpdateStoreHeartbeat(
      const proto::StoreHeartbeatRequest& request,
      SteadyTimePoint now);

  // 判断 Store 是否已超过心跳阈值。
  bool IsStoreDisconnected(
      uint64_t store_id, SteadyTimePoint now,
      uint64_t max_downtime_ms) const;

  // 查找包含指定 key 的 Region。
  raftkv::Status LocateKey(std::string_view key,
                           RegionInfo* out) const;

  // 导出当前完整元数据视图。
  raftkv::Status TakeMetadataView(MetadataView* out) const;

 private:
  mutable std::shared_mutex mutex_;
  ClusterInfo cluster_info_;
  uint64_t last_applied_index_ = 0;
  uint64_t next_alloc_id_ = 1;
  uint64_t last_tso_physical_ms_ = 0;
};

}  // namespace raftpd

#endif  // RAFTPD_METADATA_METADATA_STATE_MACHINE_H_
