#include "raftpd/metadata/id_allocator.h"

#include <limits>
#include <utility>

namespace raftpd {

IdAllocator::IdAllocator(
    ReserveBatch reserve_batch,
    uint32_t batch_size)
    : reserve_batch_(std::move(reserve_batch)),
      batch_size_(batch_size) {}

raftkv::Status IdAllocator::Allocate(uint64_t* id) {
  if (id == nullptr) {
    return raftkv::Status::InvalidArgument(
        "allocated id output is null");
  }
  if (!reserve_batch_ || batch_size_ == 0) {
    return raftkv::Status::InvalidArgument(
        "id allocator configuration is invalid");
  }

  while (true) {
    if (!active_.load(std::memory_order_acquire)) {
      return raftkv::Status::NotLeader(
          "id allocator is not active");
    }

    uint64_t current =
        next_id_.load(std::memory_order_acquire);
    const uint64_t end =
        end_id_.load(std::memory_order_acquire);
    if (current != 0 && current < end) {
      if (next_id_.compare_exchange_weak(
              current, current + 1,
              std::memory_order_acq_rel,
              std::memory_order_acquire)) {
        if (!active_.load(std::memory_order_acquire)) {
          return raftkv::Status::NotLeader(
              "id allocator stepped down");
        }
        *id = current;
        return raftkv::Status::OK();
      }
      continue;
    }

    std::unique_lock<std::mutex> lock(refill_mutex_);
    if (!active_.load(std::memory_order_acquire)) {
      return raftkv::Status::NotLeader(
          "id allocator is not active");
    }
    current = next_id_.load(std::memory_order_acquire);
    const uint64_t observed_end =
        end_id_.load(std::memory_order_acquire);
    if (current != 0 && current < observed_end) {
      continue;
    }

    // 发布新号段前清空起点，阻止并发线程读到新旧号段混合视图。
    next_id_.store(0, std::memory_order_release);
    uint64_t first_id = 0;
    const raftkv::Status status =
        reserve_batch_(batch_size_, &first_id);
    if (!status.ok()) {
      end_id_.store(0, std::memory_order_release);
      return status;
    }
    if (first_id == 0 ||
        first_id >
            std::numeric_limits<uint64_t>::max() - batch_size_) {
      end_id_.store(0, std::memory_order_release);
      return raftkv::Status::Corruption(
          "reserved id batch is invalid");
    }
    if (observed_end != 0 && first_id < observed_end) {
      end_id_.store(0, std::memory_order_release);
      return raftkv::Status::Corruption(
          "reserved id batch moves backwards");
    }
    if (!active_.load(std::memory_order_acquire)) {
      end_id_.store(0, std::memory_order_release);
      return raftkv::Status::NotLeader(
          "id allocator stepped down during reservation");
    }

    const uint64_t next_end = first_id + batch_size_;
    end_id_.store(next_end, std::memory_order_release);
    next_id_.store(first_id, std::memory_order_release);
  }
}

void IdAllocator::StepDown() {
  std::lock_guard<std::mutex> lock(refill_mutex_);
  active_.store(false, std::memory_order_release);
  next_id_.store(0, std::memory_order_release);
  end_id_.store(0, std::memory_order_release);
}

}  // namespace raftpd
