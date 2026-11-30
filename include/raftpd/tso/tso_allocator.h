#ifndef RAFTPD_TSO_TSO_ALLOCATOR_H_
#define RAFTPD_TSO_TSO_ALLOCATOR_H_

#include <atomic>
#include <cstdint>

#include "raftkv/common/status.h"

namespace raftpd {

class LeaseManager;

// 在持久化物理时间租约内批量分配严格递增的 TSO。
class TsoAllocator {
 public:
  static constexpr uint64_t kLogicalBits = 18;
  static constexpr uint64_t kLogicalSpace = 1ULL << kLogicalBits;
  static constexpr uint64_t kMaxLogical = kLogicalSpace - 1;
  static constexpr uint64_t kPhysicalBits = 46;
  static constexpr uint64_t kMaxPhysical =
      (1ULL << kPhysicalBits) - 1;

  // 租约对象必须比分配器存活更久。
  explicit TsoAllocator(LeaseManager& lease_manager);

  // 从当前 Leader 的租约起点初始化分配水位。
  raftkv::Status InitializeOnLeaderElected();

  // 预留 count 个连续时间戳，返回首个物理时间和逻辑序号。
  raftkv::Status Allocate(
      uint32_t count,
      uint64_t* physical_ms,
      uint64_t* first_logical);

  // 物理时间前进时推进水位，不修改已分配时间戳。
  raftkv::Status TickUpdatePhysical(uint64_t now_ms);

  // 停止当前实例继续分配。
  void StepDown();

  // 返回当前实例和租约是否均可继续分配。
  bool IsActive() const;

 private:
  LeaseManager* lease_manager_;
  std::atomic<uint64_t> next_timestamp_{0};
  std::atomic<bool> active_{false};
};

}  // namespace raftpd

#endif  // RAFTPD_TSO_TSO_ALLOCATOR_H_
