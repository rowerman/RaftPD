#include "raftpd/tso/tso_allocator.h"

#include "raftpd/tso/lease_manager.h"

namespace raftpd {
namespace {

uint64_t PackTimestamp(uint64_t physical_ms, uint64_t logical) {
  return (physical_ms << TsoAllocator::kLogicalBits) | logical;
}

raftkv::Status ValidateLease(
    uint64_t lease_start_ms, uint64_t lease_limit_ms) {
  if (lease_start_ms == 0 || lease_start_ms >= lease_limit_ms) {
    return raftkv::Status::Corruption("tso lease is invalid");
  }
  if (lease_start_ms > TsoAllocator::kMaxPhysical ||
      lease_limit_ms > TsoAllocator::kMaxPhysical + 1) {
    return raftkv::Status::Corruption(
        "tso lease exceeds physical timestamp range");
  }
  return raftkv::Status::OK();
}

}  // namespace

TsoAllocator::TsoAllocator(LeaseManager& lease_manager)
    : lease_manager_(&lease_manager) {}

raftkv::Status TsoAllocator::InitializeOnLeaderElected() {
  if (active_.load(std::memory_order_acquire)) {
    return raftkv::Status::InvalidArgument(
        "tso allocator is already active");
  }
  if (!lease_manager_->IsActive()) {
    return raftkv::Status::NotLeader(
        "tso lease manager is not active");
  }

  const uint64_t lease_start_ms =
      lease_manager_->LeaseStartMs();
  const uint64_t lease_limit_ms =
      lease_manager_->PersistedLimitMs();
  const raftkv::Status status =
      ValidateLease(lease_start_ms, lease_limit_ms);
  if (!status.ok()) {
    return status;
  }

  // 先发布起始水位，再开放分配，避免读者看到半初始化状态。
  next_timestamp_.store(
      PackTimestamp(lease_start_ms, 0),
      std::memory_order_release);
  active_.store(true, std::memory_order_release);
  return raftkv::Status::OK();
}

raftkv::Status TsoAllocator::Allocate(
    uint32_t count,
    uint64_t* physical_ms,
    uint64_t* first_logical) {
  if (count == 0 || physical_ms == nullptr ||
      first_logical == nullptr) {
    return raftkv::Status::InvalidArgument(
        "tso allocation arguments are invalid");
  }
  if (count > kLogicalSpace) {
    return raftkv::Status::InvalidArgument(
        "tso batch exceeds logical space");
  }
  if (!IsActive()) {
    return raftkv::Status::NotLeader(
        "tso allocator is not active");
  }

  const uint64_t lease_limit_ms =
      lease_manager_->PersistedLimitMs();
  if (lease_limit_ms == 0 ||
      lease_limit_ms > kMaxPhysical + 1) {
    return raftkv::Status::Corruption(
        "tso lease limit is outside physical range");
  }

  uint64_t current =
      next_timestamp_.load(std::memory_order_acquire);
  while (true) {
    const uint64_t next_timestamp = current + count;
    if (next_timestamp < current) {
      return raftkv::Status::Corruption(
          "tso timestamp state overflows");
    }

    // 结束水位恰好落在 limit 毫秒起点时，本批最后一个值仍有效。
    const uint64_t next_physical = next_timestamp >> kLogicalBits;
    const uint64_t next_logical =
        next_timestamp & kMaxLogical;
    if (next_physical > lease_limit_ms ||
        (next_physical == lease_limit_ms &&
         next_logical != 0)) {
      return raftkv::Status::Timeout(
          "physical tso lease is exhausted");
    }

    if (next_timestamp_.compare_exchange_weak(
            current, next_timestamp,
            std::memory_order_acq_rel,
            std::memory_order_acquire)) {
      *physical_ms = current >> kLogicalBits;
      *first_logical = current & kMaxLogical;
      return raftkv::Status::OK();
    }
  }
}

raftkv::Status TsoAllocator::TickUpdatePhysical(uint64_t now_ms) {
  if (!IsActive()) {
    return raftkv::Status::NotLeader(
        "tso allocator is not active");
  }
  if (now_ms > kMaxPhysical) {
    return raftkv::Status::Corruption(
        "physical time exceeds timestamp range");
  }

  const uint64_t lease_limit_ms =
      lease_manager_->PersistedLimitMs();
  if (lease_limit_ms == 0 ||
      lease_limit_ms > kMaxPhysical + 1) {
    return raftkv::Status::Corruption(
        "tso lease limit is outside physical range");
  }
  if (now_ms >= lease_limit_ms) {
    return raftkv::Status::Timeout(
        "physical time reached tso lease limit");
  }

  uint64_t current =
      next_timestamp_.load(std::memory_order_acquire);
  while ((current >> kLogicalBits) < now_ms) {
    const uint64_t desired = PackTimestamp(now_ms, 0);
    if (next_timestamp_.compare_exchange_weak(
            current, desired,
            std::memory_order_acq_rel,
            std::memory_order_acquire)) {
      return raftkv::Status::OK();
    }
  }
  return raftkv::Status::OK();
}

void TsoAllocator::StepDown() {
  active_.store(false, std::memory_order_release);
}

bool TsoAllocator::IsActive() const {
  return active_.load(std::memory_order_acquire) &&
         lease_manager_->IsActive();
}

}  // namespace raftpd
