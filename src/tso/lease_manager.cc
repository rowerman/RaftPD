#include "raftpd/tso/lease_manager.h"

#include <algorithm>
#include <chrono>
#include <limits>
#include <utility>

namespace raftpd {

LeaseManager::LeaseManager(
    PersistLease persist_lease,
    Clock clock,
    uint64_t lease_window_ms)
    : persist_lease_(std::move(persist_lease)),
      clock_(std::move(clock)),
      lease_window_ms_(lease_window_ms) {}

raftkv::Status LeaseManager::InitializeOnLeaderElected(
    uint64_t last_persisted_ms) {
  if (!persist_lease_ || lease_window_ms_ == 0) {
    return raftkv::Status::InvalidArgument(
        "lease manager configuration is invalid");
  }
  if (lease_window_ms_ >
      std::numeric_limits<uint64_t>::max() - 1) {
    return raftkv::Status::Corruption(
        "lease window is too large");
  }

  std::unique_lock<std::mutex> lock(renew_mutex_);
  if (active_.load(std::memory_order_acquire)) {
    return raftkv::Status::InvalidArgument(
        "lease manager is already active");
  }

  const uint64_t now_ms = NowMs();
  const uint64_t base =
      std::max(now_ms, last_persisted_ms);
  const uint64_t max = std::numeric_limits<uint64_t>::max();
  if (base > max - 1 - lease_window_ms_) {
    return raftkv::Status::Corruption(
        "initial tso lease overflows");
  }
  const uint64_t lease_start_ms = base + 1;
  const uint64_t new_limit_ms =
      lease_start_ms + lease_window_ms_;

  const raftkv::Status status =
      persist_lease_(new_limit_ms);
  if (!status.ok()) {
    if (status.code() == raftkv::Code::kNotLeader) {
      active_.store(false, std::memory_order_release);
    }
    return status;
  }

  // 持久化成功后才发布新租约，失败时读者继续看到旧水位。
  lease_start_ms_.store(
      lease_start_ms, std::memory_order_release);
  persisted_limit_ms_.store(
      new_limit_ms, std::memory_order_release);
  active_.store(true, std::memory_order_release);
  return raftkv::Status::OK();
}

raftkv::Status LeaseManager::RenewLease() {
  if (!persist_lease_ || lease_window_ms_ == 0) {
    return raftkv::Status::InvalidArgument(
        "lease manager configuration is invalid");
  }
  if (lease_window_ms_ >
      std::numeric_limits<uint64_t>::max() - 1) {
    return raftkv::Status::Corruption(
        "lease window is too large");
  }

  std::unique_lock<std::mutex> lock(renew_mutex_);
  if (!active_.load(std::memory_order_acquire)) {
    return raftkv::Status::NotLeader(
        "lease manager is not active");
  }

  const uint64_t current_limit =
      persisted_limit_ms_.load(std::memory_order_acquire);
  const uint64_t now_ms = NowMs();
  const uint64_t base =
      std::max(now_ms, current_limit);
  const uint64_t max = std::numeric_limits<uint64_t>::max();
  if (base > max - lease_window_ms_) {
    return raftkv::Status::Corruption(
        "renewed tso lease overflows");
  }
  const uint64_t new_limit_ms =
      base + lease_window_ms_;

  const raftkv::Status status =
      persist_lease_(new_limit_ms);
  if (!status.ok()) {
    if (status.code() == raftkv::Code::kNotLeader) {
      active_.store(false, std::memory_order_release);
    }
    return status;
  }

  persisted_limit_ms_.store(
      new_limit_ms, std::memory_order_release);
  return raftkv::Status::OK();
}

void LeaseManager::StepDown() {
  std::lock_guard<std::mutex> lock(renew_mutex_);
  active_.store(false, std::memory_order_release);
}

bool LeaseManager::IsActive() const {
  return active_.load(std::memory_order_acquire);
}

uint64_t LeaseManager::LeaseStartMs() const {
  return lease_start_ms_.load(std::memory_order_acquire);
}

uint64_t LeaseManager::PersistedLimitMs() const {
  return persisted_limit_ms_.load(std::memory_order_acquire);
}

uint64_t LeaseManager::NowMs() const {
  if (clock_) {
    return clock_();
  }
  const auto now = std::chrono::system_clock::now();
  const auto elapsed =
      std::chrono::duration_cast<std::chrono::milliseconds>(
          now.time_since_epoch())
          .count();
  return elapsed < 0 ? 0 : static_cast<uint64_t>(elapsed);
}

}  // namespace raftpd
