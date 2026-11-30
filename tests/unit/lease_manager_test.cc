#include "raftpd/tso/lease_manager.h"

#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <limits>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "pd.pb.h"
#include "raftpd/metadata/metadata_state_machine.h"
#include "raftkv/common/status.h"

namespace raftpd {
namespace {

class StateMachineLeasePersister {
 public:
  explicit StateMachineLeasePersister(MetadataStateMachine* machine)
      : machine_(machine) {}

  raftkv::Status Persist(uint64_t limit_ms) {
    std::lock_guard<std::mutex> lock(mutex_);
    proto::MetadataCommand command;
    command.set_type(proto::METADATA_COMMAND_TYPE_UPDATE_TSO_LEASE);
    command.mutable_update_tso_lease()->set_physical_ms(limit_ms);
    return machine_->Apply(
        log_index_++, command.SerializeAsString());
  }

 private:
  std::mutex mutex_;
  MetadataStateMachine* machine_;
  uint64_t log_index_ = 1;
};

TEST(LeaseManagerTest, InitializesAndRenewsPersistedWindow) {
  MetadataStateMachine machine;
  StateMachineLeasePersister persister(&machine);
  uint64_t now_ms = 5000;
  LeaseManager manager(
      [&persister](uint64_t limit) {
        return persister.Persist(limit);
      },
      [&now_ms]() { return now_ms; }, 3000);

  EXPECT_EQ(manager.LeaseStartMs(), 0U);
  EXPECT_EQ(manager.PersistedLimitMs(), 0U);
  ASSERT_TRUE(manager.InitializeOnLeaderElected(4000).ok());
  EXPECT_TRUE(manager.IsActive());
  EXPECT_EQ(manager.LeaseStartMs(), 5001U);
  EXPECT_EQ(manager.PersistedLimitMs(), 8001U);
  EXPECT_EQ(machine.LastTsoPhysicalMs(), 8001U);

  now_ms = 6000;
  ASSERT_TRUE(manager.RenewLease().ok());
  EXPECT_EQ(manager.LeaseStartMs(), 5001U);
  EXPECT_EQ(manager.PersistedLimitMs(), 11001U);
  EXPECT_EQ(machine.LastTsoPhysicalMs(), 11001U);
  EXPECT_EQ(
      manager.InitializeOnLeaderElected(11001).code(),
      raftkv::Code::kInvalidArgument);
}

TEST(LeaseManagerTest, ClockRollbackDoesNotRegressNewLeaderStart) {
  MetadataStateMachine machine;
  StateMachineLeasePersister persister(&machine);
  uint64_t now_ms = 20000;
  const auto persist = [&persister](uint64_t limit) {
    return persister.Persist(limit);
  };

  LeaseManager old_leader(
      persist, [&now_ms]() { return now_ms; }, 3000);
  ASSERT_TRUE(old_leader.InitializeOnLeaderElected(18000).ok());
  const uint64_t old_start = old_leader.LeaseStartMs();
  const uint64_t old_limit = old_leader.PersistedLimitMs();
  EXPECT_EQ(old_start, 20001U);
  EXPECT_EQ(old_limit, 23001U);
  old_leader.StepDown();

  now_ms = 15000;
  LeaseManager new_leader(
      persist, [&now_ms]() { return now_ms; }, 3000);
  ASSERT_TRUE(
      new_leader.InitializeOnLeaderElected(old_limit).ok());
  EXPECT_GT(new_leader.LeaseStartMs(), old_start);
  EXPECT_EQ(new_leader.LeaseStartMs(), 23002U);
  EXPECT_EQ(new_leader.PersistedLimitMs(), 26002U);
  EXPECT_EQ(machine.LastTsoPhysicalMs(), 26002U);

  now_ms = 1000;
  ASSERT_TRUE(new_leader.RenewLease().ok());
  EXPECT_EQ(new_leader.PersistedLimitMs(), 29002U);
}

TEST(LeaseManagerTest, PersistFailureDoesNotPublishLimit) {
  bool fail = true;
  uint64_t now_ms = 1000;
  LeaseManager manager(
      [&fail](uint64_t) {
        return fail
                   ? raftkv::Status::IOError("injected failure")
                   : raftkv::Status::OK();
      },
      [&now_ms]() { return now_ms; }, 100);

  EXPECT_EQ(manager.InitializeOnLeaderElected(0).code(),
            raftkv::Code::kIOError);
  EXPECT_FALSE(manager.IsActive());
  EXPECT_EQ(manager.LeaseStartMs(), 0U);
  EXPECT_EQ(manager.PersistedLimitMs(), 0U);

  fail = false;
  ASSERT_TRUE(manager.InitializeOnLeaderElected(0).ok());
  const uint64_t initialized_limit = manager.PersistedLimitMs();
  fail = true;
  EXPECT_EQ(manager.RenewLease().code(), raftkv::Code::kIOError);
  EXPECT_EQ(manager.PersistedLimitMs(), initialized_limit);
  EXPECT_TRUE(manager.IsActive());
}

TEST(LeaseManagerTest, NotLeaderFailureDisablesInstance) {
  uint64_t now_ms = 1000;
  bool initialized = false;
  LeaseManager manager(
      [&initialized](uint64_t) {
        if (!initialized) {
          initialized = true;
          return raftkv::Status::OK();
        }
        return raftkv::Status::NotLeader("lost leadership");
      },
      [&now_ms]() { return now_ms; }, 100);

  ASSERT_TRUE(manager.InitializeOnLeaderElected(0).ok());
  EXPECT_EQ(manager.RenewLease().code(),
            raftkv::Code::kNotLeader);
  EXPECT_FALSE(manager.IsActive());
  EXPECT_EQ(manager.RenewLease().code(),
            raftkv::Code::kNotLeader);
}

TEST(LeaseManagerTest, RejectsInvalidConfigurationAndOverflow) {
  uint64_t now_ms = 1;
  LeaseManager no_persister(
      LeaseManager::PersistLease(),
      [&now_ms]() { return now_ms; }, 100);
  EXPECT_EQ(
      no_persister.InitializeOnLeaderElected(0).code(),
      raftkv::Code::kInvalidArgument);

  LeaseManager zero_window(
      [](uint64_t) { return raftkv::Status::OK(); },
      [&now_ms]() { return now_ms; }, 0);
  EXPECT_EQ(zero_window.InitializeOnLeaderElected(0).code(),
            raftkv::Code::kInvalidArgument);

  LeaseManager overflow(
      [](uint64_t) { return raftkv::Status::OK(); },
      [&now_ms]() { return now_ms; }, 10);
  EXPECT_EQ(
      overflow
          .InitializeOnLeaderElected(
              std::numeric_limits<uint64_t>::max())
          .code(),
      raftkv::Code::kCorruption);
}

TEST(LeaseManagerTest, ConcurrentRenewalsRemainMonotonic) {
  constexpr int kThreadCount = 8;
  constexpr int kRenewalsPerThread = 100;

  MetadataStateMachine machine;
  StateMachineLeasePersister persister(&machine);
  uint64_t now_ms = 100;
  LeaseManager manager(
      [&persister](uint64_t limit) {
        return persister.Persist(limit);
      },
      [&now_ms]() { return now_ms; }, 1);
  ASSERT_TRUE(manager.InitializeOnLeaderElected(0).ok());
  EXPECT_EQ(manager.LeaseStartMs(), 101U);
  EXPECT_EQ(manager.PersistedLimitMs(), 102U);

  std::atomic<int> errors{0};
  std::vector<std::thread> threads;
  threads.reserve(kThreadCount);
  for (int thread_id = 0; thread_id < kThreadCount; ++thread_id) {
    threads.emplace_back([&manager, &errors]() {
      for (int i = 0; i < kRenewalsPerThread; ++i) {
        if (!manager.RenewLease().ok()) {
          errors.fetch_add(1, std::memory_order_relaxed);
        }
      }
    });
  }
  for (std::thread& thread : threads) {
    thread.join();
  }

  EXPECT_EQ(errors.load(std::memory_order_relaxed), 0);
  EXPECT_EQ(manager.PersistedLimitMs(),
            102U + kThreadCount * kRenewalsPerThread);
  EXPECT_EQ(machine.LastTsoPhysicalMs(),
            102U + kThreadCount * kRenewalsPerThread);
}

}  // namespace
}  // namespace raftpd
