#ifndef RAFTPD_SCHEDULE_OPERATOR_CONTROLLER_H_
#define RAFTPD_SCHEDULE_OPERATOR_CONTROLLER_H_

#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <unordered_map>

#include "raftpd/schedule/operator.h"
#include "raftkv/common/status.h"

namespace raftpd {

// 管理在途 Operator，并提供 Region 互斥与全局容量限制。
class OperatorController final {
 public:
  explicit OperatorController(size_t max_pending_operators);

  // 接管 Operator 所有权；重复 Region 或容量耗尽时拒绝。
  raftkv::Status AddOperator(
      std::unique_ptr<Operator> op);

  // 推进指定 Region 的 Operator，并在完成后移除它。
  raftkv::Status Dispatch(
      const RegionInfo& region,
      proto::RegionHeartbeatResponse* response);

  // 删除已超时的 Operator，返回删除数量。
  size_t PruneExpired(SteadyTimePoint now);

  // 返回当前在途 Operator 数量。
  size_t Size() const;

  // 返回允许的最大在途数量。
  size_t MaxPendingOperators() const;

 private:
  const size_t max_pending_operators_;
  mutable std::mutex mutex_;
  std::unordered_map<uint64_t, std::unique_ptr<Operator>>
      operators_;
};

}  // namespace raftpd

#endif  // RAFTPD_SCHEDULE_OPERATOR_CONTROLLER_H_
