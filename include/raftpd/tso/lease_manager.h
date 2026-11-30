#ifndef RAFTPD_TSO_LEASE_MANAGER_H_
#define RAFTPD_TSO_LEASE_MANAGER_H_

#include <atomic>
#include <cstdint>
#include <functional>
#include <mutex>

#include "raftkv/common/status.h"

namespace raftpd {

// 管理当前 Leader 可用的 TSO 物理时间租约。
class LeaseManager {
 public:
  // 回调把新 limit 写入 Raft，成功返回后租约才可用。
  using PersistLease =
      std::function<raftkv::Status(uint64_t)>;

  // 返回当前系统毫秒时间，测试可注入故障时钟。
  using Clock = std::function<uint64_t()>;

  explicit LeaseManager(
      PersistLease persist_lease,
      Clock clock = Clock(),
      uint64_t lease_window_ms = 3000);

  // Leader 上任时初始化并持久化第一段租约。
  raftkv::Status InitializeOnLeaderElected(
      uint64_t last_persisted_ms);

  // 从当前 limit 向后持久化推进一个窗口。
  raftkv::Status RenewLease();

  // 禁用当前 Leader 实例。
  void StepDown();

  // 返回当前 Leader 是否仍可续约。
  bool IsActive() const;

  // 返回本租约允许分配的物理时间起点。
  uint64_t LeaseStartMs() const;

  // 返回已持久化的租约上限。
  uint64_t PersistedLimitMs() const;

 private:
  uint64_t NowMs() const;

  PersistLease persist_lease_;
  Clock clock_;
  const uint64_t lease_window_ms_;
  std::mutex renew_mutex_;
  std::atomic<uint64_t> lease_start_ms_{0};
  std::atomic<uint64_t> persisted_limit_ms_{0};
  std::atomic<bool> active_{false};
};

}  // namespace raftpd

#endif  // RAFTPD_TSO_LEASE_MANAGER_H_
