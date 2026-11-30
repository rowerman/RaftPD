#ifndef RAFTPD_SCHEDULE_BALANCE_SCHEDULERS_H_
#define RAFTPD_SCHEDULE_BALANCE_SCHEDULERS_H_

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

inline constexpr size_t kBalanceTolerance = 1;

// 在 Store 间迁移 Region Leader。
class BalanceLeaderScheduler final {
 public:
  using Clock = std::function<SteadyTimePoint()>;

  explicit BalanceLeaderScheduler(
      size_t tolerance = kBalanceTolerance,
      Clock clock = Clock(),
      std::chrono::milliseconds operator_timeout =
          std::chrono::milliseconds(30000));

  raftkv::Status Schedule(
      const ClusterSnapshot& cluster,
      std::unique_ptr<Operator>* out) const;

  size_t Tolerance() const;

 private:
  size_t tolerance_;
  Clock clock_;
  std::chrono::milliseconds operator_timeout_;
};

// 在 Store 间迁移 Region 副本。
class BalanceRegionScheduler final {
 public:
  using PeerIdAllocator =
      std::function<raftkv::Status(uint64_t*)>;
  using Clock = std::function<SteadyTimePoint()>;

  explicit BalanceRegionScheduler(
      size_t tolerance = kBalanceTolerance,
      PeerIdAllocator allocate_peer_id = PeerIdAllocator(),
      Clock clock = Clock(),
      std::chrono::milliseconds operator_timeout =
          std::chrono::milliseconds(30000));

  raftkv::Status Schedule(
      const ClusterSnapshot& cluster,
      std::unique_ptr<Operator>* out) const;

  size_t Tolerance() const;

 private:
  size_t tolerance_;
  PeerIdAllocator allocate_peer_id_;
  Clock clock_;
  std::chrono::milliseconds operator_timeout_;
};

}  // namespace raftpd

#endif  // RAFTPD_SCHEDULE_BALANCE_SCHEDULERS_H_
