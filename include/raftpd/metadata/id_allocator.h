#ifndef RAFTPD_METADATA_ID_ALLOCATOR_H_
#define RAFTPD_METADATA_ID_ALLOCATOR_H_

#include <atomic>
#include <cstdint>
#include <functional>
#include <mutex>

#include "raftkv/common/status.h"

namespace raftpd {

// 在内存号段内分配全局 ID，号段耗尽时通过回调持久化下一段。
class IdAllocator {
 public:
  // 回调返回号段首 ID，并保证该号段已经写入 Raft。
  using ReserveBatch =
      std::function<raftkv::Status(uint32_t, uint64_t*)>;

  explicit IdAllocator(ReserveBatch reserve_batch,
                       uint32_t batch_size = 1000);

  // 分配一个严格递增的 ID。
  raftkv::Status Allocate(uint64_t* id);

  // 分配连续闭区间 [first_id, last_id]。
  raftkv::Status AllocateRange(uint32_t count,
                               uint64_t* first_id,
                               uint64_t* last_id);

  // 禁用当前 Leader 实例，后续分配返回 NotLeader。
  void StepDown();

 private:
  ReserveBatch reserve_batch_;
  const uint32_t batch_size_;
  std::mutex refill_mutex_;
  std::atomic<uint64_t> next_id_{0};
  std::atomic<uint64_t> end_id_{0};
  std::atomic<bool> active_{true};
};

}  // namespace raftpd

#endif  // RAFTPD_METADATA_ID_ALLOCATOR_H_
