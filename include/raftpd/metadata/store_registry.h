#ifndef RAFTPD_METADATA_STORE_REGISTRY_H_
#define RAFTPD_METADATA_STORE_REGISTRY_H_

#include <chrono>
#include <cstdint>
#include <unordered_map>
#include <vector>

#include "pd.pb.h"
#include "raftkv/common/status.h"

namespace raftpd {

using SteadyTimePoint = std::chrono::steady_clock::time_point;

// Store 的快照数据和运行统计。
struct StoreInfo {
  proto::Store meta;
  uint32_t region_count = 0;
  uint32_t leader_count = 0;
  uint64_t write_qps = 0;
  uint64_t read_qps = 0;
  SteadyTimePoint last_heartbeat{};
};

// 管理 Store 元数据；并发访问由外层 ClusterInfo 串行化。
class StoreRegistry {
 public:
  // 注册或更新 Store 管理元数据。
  raftkv::Status UpsertStore(const proto::Store& store);

  // 合并一次 Store 心跳统计。
  raftkv::Status UpdateHeartbeat(
      const proto::StoreHeartbeatRequest& req,
      SteadyTimePoint now);

  // 将 Store 标记为管理下线。
  raftkv::Status MarkOffline(uint64_t store_id);

  // 返回所有 UP Store 的排序快照。
  std::vector<StoreInfo> GetUpStores() const;

  // 返回全部 Store 的排序快照。
  std::vector<StoreInfo> GetAllStores() const;

  // 事务式加载持久化 Store；心跳时间统一设置为 now。
  raftkv::Status LoadStores(std::vector<StoreInfo> stores,
                            SteadyTimePoint now);

  // 判断 Store 是否超过心跳阈值。
  bool IsDisconnected(uint64_t store_id, SteadyTimePoint now,
                      uint64_t max_downtime_ms) const;

  // 复制指定 Store 的快照。
  raftkv::Status GetStore(uint64_t store_id, StoreInfo* out) const;

 private:
  std::unordered_map<uint64_t, StoreInfo> stores_;
};

}  // namespace raftpd

#endif  // RAFTPD_METADATA_STORE_REGISTRY_H_
