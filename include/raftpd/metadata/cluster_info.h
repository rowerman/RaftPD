#ifndef RAFTPD_METADATA_CLUSTER_INFO_H_
#define RAFTPD_METADATA_CLUSTER_INFO_H_

#include <cstddef>
#include <cstdint>
#include <shared_mutex>
#include <string_view>
#include <vector>

#include "raftpd/metadata/routing_table.h"
#include "raftpd/metadata/store_registry.h"
#include "raftkv/common/status.h"

namespace raftpd {

// 调度线程使用的独立集群视图，stores 仅包含 UP Store。
struct ClusterSnapshot {
  std::vector<StoreInfo> stores;
  std::vector<RegionInfo> regions;
};

// 状态机快照使用的完整元数据视图。
struct MetadataView {
  std::vector<StoreInfo> stores;
  std::vector<RegionInfo> regions;
};

// 为 Store 与 Region 元数据提供统一读写锁边界。
class ClusterInfo {
 public:
  // 注册或更新 Store 管理元数据。
  raftkv::Status UpsertStore(const proto::Store& store);

  // 合并 Store 心跳统计。
  raftkv::Status UpdateStoreHeartbeat(
      const proto::StoreHeartbeatRequest& req,
      SteadyTimePoint now);

  // 将 Store 标记为管理下线。
  raftkv::Status MarkStoreOffline(uint64_t store_id);

  // 判断 Store 是否超过心跳阈值。
  bool IsStoreDisconnected(uint64_t store_id, SteadyTimePoint now,
                           uint64_t max_downtime_ms) const;

  // 返回所有 UP Store 的排序快照。
  std::vector<StoreInfo> GetUpStores() const;

  // 复制指定 Store 的快照。
  raftkv::Status GetStore(uint64_t store_id, StoreInfo* out) const;

  // 查找包含指定 key 的 Region。
  raftkv::Status LocateKey(std::string_view key,
                           RegionInfo* out) const;

  // 扫描指定范围内的 Region。
  raftkv::Status ScanRegions(std::string_view start_key,
                             std::string_view end_key, size_t limit,
                             std::vector<RegionInfo>* out) const;

  // 合并 Region 心跳并更新路由统计。
  raftkv::Status UpdateRegion(
      const proto::RegionHeartbeatRequest& req);

  // 原子替换源 Region。
  raftkv::Status SplitRegion(uint64_t source_id,
                             const proto::Region& left,
                             const proto::Region& right);

  // 在共享锁内生成独立的调度视图。
  raftkv::Status TakeScheduleSnapshot(
      ClusterSnapshot* out) const;

  // 导出状态机恢复所需的全部元数据。
  raftkv::Status TakeMetadataView(MetadataView* out) const;

  // 事务式替换全部元数据；Store 心跳时间重置为 now。
  raftkv::Status ReplaceMetadata(const MetadataView& metadata,
                                 SteadyTimePoint now);

 private:
  mutable std::shared_mutex mutex_;
  StoreRegistry store_registry_;
  RoutingTable routing_table_;
};

}  // namespace raftpd

#endif  // RAFTPD_METADATA_CLUSTER_INFO_H_
