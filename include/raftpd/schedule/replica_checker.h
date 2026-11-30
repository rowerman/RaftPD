#ifndef RAFTPD_SCHEDULE_REPLICA_CHECKER_H_
#define RAFTPD_SCHEDULE_REPLICA_CHECKER_H_

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>

#include "raftpd/metadata/store_registry.h"
#include "raftkv/common/status.h"

namespace raftpd {

struct ClusterSnapshot;
struct RegionInfo;
class Operator;

// 生成副本补齐、故障替换和多余副本清理计划。
class ReplicaChecker final {
 public:
  using PeerIdAllocator =
      std::function<raftkv::Status(uint64_t*)>;
  using Clock = std::function<SteadyTimePoint()>;

  explicit ReplicaChecker(
      size_t max_replicas = 3,
      PeerIdAllocator allocate_peer_id = PeerIdAllocator(),
      Clock clock = Clock(),
      std::chrono::milliseconds operator_timeout =
          std::chrono::milliseconds(30000));

  // 分析一个 Region，成功时可在 out 中返回至多一个 Operator。
  raftkv::Status Check(
      const ClusterSnapshot& cluster,
      const RegionInfo& region,
      std::unique_ptr<Operator>* out) const;

  size_t MaxReplicas() const;

 private:
  size_t max_replicas_;
  PeerIdAllocator allocate_peer_id_;
  Clock clock_;
  std::chrono::milliseconds operator_timeout_;
};

}  // namespace raftpd

#endif  // RAFTPD_SCHEDULE_REPLICA_CHECKER_H_
