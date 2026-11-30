#ifndef RAFTPD_METADATA_ROUTING_TABLE_H_
#define RAFTPD_METADATA_ROUTING_TABLE_H_

#include <cstddef>
#include <cstdint>
#include <map>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "pd.pb.h"
#include "raftkv/common/status.h"

namespace raftpd {

// Region 的路由元数据和运行统计。
struct RegionInfo {
  proto::Region meta;
  uint64_t leader_peer_id = 0;
  uint64_t leader_store_id = 0;
  uint64_t approx_size = 0;
  uint64_t read_qps = 0;
  uint64_t write_qps = 0;
  std::vector<proto::Peer> down_peers;
};

// 维护连续 Region 键空间；并发访问由外层 ClusterInfo 串行化。
class RoutingTable {
 public:
  // 查找包含 key 的 Region。
  raftkv::Status LocateKey(std::string_view key, RegionInfo* out) const;

  // 扫描与 [start_key, end_key) 相交的 Region。
  raftkv::Status ScanRegions(std::string_view start_key,
                             std::string_view end_key, size_t limit,
                             std::vector<RegionInfo>* out) const;

  // 合并 Region 心跳并校验 Epoch。
  raftkv::Status ApplyHeartbeat(
      const proto::RegionHeartbeatRequest& req);

  // 原子地将源 Region 替换为左右两个子 Region。
  raftkv::Status ApplySplit(uint64_t source_id,
                            const proto::Region& left,
                            const proto::Region& right);

  // 校验完整覆盖后事务式加载全部 Region。
  raftkv::Status LoadRegions(std::vector<RegionInfo> regions);

 private:
  struct EndKeyLess {
    bool operator()(const std::string& lhs,
                    const std::string& rhs) const;
  };

  std::map<std::string, uint64_t, EndKeyLess> end_key_to_region_id_;
  std::unordered_map<uint64_t, RegionInfo> regions_;
};

}  // namespace raftpd

#endif  // RAFTPD_METADATA_ROUTING_TABLE_H_
