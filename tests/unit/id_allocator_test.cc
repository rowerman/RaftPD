#include "raftpd/metadata/id_allocator.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "pd.pb.h"
#include "raftpd/metadata/metadata_state_machine.h"
#include "raftkv/common/status.h"

namespace raftpd {
namespace {

class StateMachineBatchReserver {
 public:
  explicit StateMachineBatchReserver(MetadataStateMachine* machine)
      : machine_(machine) {}

  raftkv::Status Reserve(uint32_t count, uint64_t* first_id) {
    if (first_id == nullptr) {
      return raftkv::Status::InvalidArgument(
          "batch first id output is null");
    }
    std::lock_guard<std::mutex> lock(mutex_);
    *first_id = machine_->NextAllocId();
    ++reserve_calls_;
    proto::MetadataCommand command;
    command.set_type(proto::METADATA_COMMAND_TYPE_ALLOC_ID_BATCH);
    command.mutable_alloc_id_batch()->set_first_id(*first_id);
    command.mutable_alloc_id_batch()->set_count(count);
    return machine_->Apply(
        log_index_++, command.SerializeAsString());
  }

  uint64_t reserve_calls() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return reserve_calls_;
  }

 private:
  mutable std::mutex mutex_;
  MetadataStateMachine* machine_;
  uint64_t log_index_ = 1;
  uint64_t reserve_calls_ = 0;
};

TEST(IdAllocatorTest, RejectsInvalidArgumentsAndReservationFailures) {
  IdAllocator no_output(
      [](uint32_t, uint64_t* first) {
        *first = 1;
        return raftkv::Status::OK();
      },
      4);
  EXPECT_EQ(no_output.Allocate(nullptr).code(),
            raftkv::Code::kInvalidArgument);

  IdAllocator zero_batch(
      [](uint32_t, uint64_t* first) {
        *first = 1;
        return raftkv::Status::OK();
      },
      0);
  uint64_t id = 0;
  EXPECT_EQ(zero_batch.Allocate(&id).code(),
            raftkv::Code::kInvalidArgument);

  IdAllocator failed(
      [](uint32_t, uint64_t*) {
        return raftkv::Status::IOError(
            "injected reservation failure");
      },
      4);
  EXPECT_EQ(failed.Allocate(&id).code(),
            raftkv::Code::kIOError);

  IdAllocator invalid_range(
      [](uint32_t, uint64_t* first) {
        *first = 0;
        return raftkv::Status::OK();
      },
      4);
  EXPECT_EQ(invalid_range.Allocate(&id).code(),
            raftkv::Code::kCorruption);
}

TEST(IdAllocatorTest, AllocatesSequentialIdsAcrossBatches) {
  MetadataStateMachine machine;
  StateMachineBatchReserver reserver(&machine);
  IdAllocator allocator(
      [&reserver](uint32_t count, uint64_t* first) {
        return reserver.Reserve(count, first);
      },
      4);

  for (uint64_t expected = 1; expected <= 10; ++expected) {
    uint64_t id = 0;
    ASSERT_TRUE(allocator.Allocate(&id).ok());
    EXPECT_EQ(id, expected);
  }
  EXPECT_EQ(reserver.reserve_calls(), 3U);
  EXPECT_EQ(machine.NextAllocId(), 13U);
}

TEST(IdAllocatorTest, ConcurrentAllocationProducesUniqueContiguousIds) {
  constexpr int kThreadCount = 16;
  constexpr int kIdsPerThread = 3125;
  constexpr uint32_t kBatchSize = 1000;

  MetadataStateMachine machine;
  StateMachineBatchReserver reserver(&machine);
  IdAllocator allocator(
      [&reserver](uint32_t count, uint64_t* first) {
        return reserver.Reserve(count, first);
      },
      kBatchSize);

  std::vector<std::vector<uint64_t>> allocated(kThreadCount);
  std::atomic<int> errors{0};
  std::vector<std::thread> threads;
  threads.reserve(kThreadCount);
  for (int thread_id = 0; thread_id < kThreadCount; ++thread_id) {
    threads.emplace_back([&allocator, &allocated, &errors, thread_id]() {
      allocated[thread_id].reserve(kIdsPerThread);
      for (int i = 0; i < kIdsPerThread; ++i) {
        uint64_t id = 0;
        if (!allocator.Allocate(&id).ok()) {
          errors.fetch_add(1, std::memory_order_relaxed);
          return;
        }
        allocated[thread_id].push_back(id);
      }
    });
  }
  for (std::thread& thread : threads) {
    thread.join();
  }

  ASSERT_EQ(errors.load(std::memory_order_relaxed), 0);
  std::vector<uint64_t> ids;
  ids.reserve(kThreadCount * kIdsPerThread);
  for (const std::vector<uint64_t>& thread_ids : allocated) {
    ASSERT_EQ(thread_ids.size(),
              static_cast<size_t>(kIdsPerThread));
    for (size_t i = 1; i < thread_ids.size(); ++i) {
      EXPECT_LT(thread_ids[i - 1], thread_ids[i]);
    }
    ids.insert(ids.end(), thread_ids.begin(), thread_ids.end());
  }
  std::sort(ids.begin(), ids.end());
  ASSERT_EQ(ids.size(),
            static_cast<size_t>(kThreadCount * kIdsPerThread));
  for (size_t i = 0; i < ids.size(); ++i) {
    ASSERT_EQ(ids[i], static_cast<uint64_t>(i + 1));
  }
  EXPECT_EQ(machine.NextAllocId(), 50001U);
  EXPECT_EQ(reserver.reserve_calls(), 50U);
}

TEST(IdAllocatorTest, StepDownSkipsUnusedRangeAndNewLeaderContinues) {
  MetadataStateMachine machine;
  StateMachineBatchReserver reserver(&machine);
  const auto reserve = [&reserver](uint32_t count, uint64_t* first) {
    return reserver.Reserve(count, first);
  };

  IdAllocator old_leader(reserve, 10);
  for (uint64_t expected = 1; expected <= 3; ++expected) {
    uint64_t id = 0;
    ASSERT_TRUE(old_leader.Allocate(&id).ok());
    EXPECT_EQ(id, expected);
  }

  old_leader.StepDown();
  uint64_t id = 0;
  EXPECT_EQ(old_leader.Allocate(&id).code(),
            raftkv::Code::kNotLeader);

  IdAllocator new_leader(reserve, 10);
  ASSERT_TRUE(new_leader.Allocate(&id).ok());
  EXPECT_EQ(id, 11U);
  ASSERT_TRUE(new_leader.Allocate(&id).ok());
  EXPECT_EQ(id, 12U);
  EXPECT_EQ(machine.NextAllocId(), 21U);
  EXPECT_EQ(reserver.reserve_calls(), 2U);
}

}  // namespace
}  // namespace raftpd
