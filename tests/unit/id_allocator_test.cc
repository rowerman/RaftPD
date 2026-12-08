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
    reserved_counts_.push_back(count);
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

  uint32_t last_reserved_count() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return reserved_counts_.back();
  }

 private:
  mutable std::mutex mutex_;
  MetadataStateMachine* machine_;
  uint64_t log_index_ = 1;
  uint64_t reserve_calls_ = 0;
  std::vector<uint32_t> reserved_counts_;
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
  uint64_t first = 0;
  uint64_t last = 0;
  EXPECT_EQ(no_output.AllocateRange(1, nullptr, &last).code(),
            raftkv::Code::kInvalidArgument);
  EXPECT_EQ(no_output.AllocateRange(1, &first, nullptr).code(),
            raftkv::Code::kInvalidArgument);
  EXPECT_EQ(no_output.AllocateRange(1, &first, &first).code(),
            raftkv::Code::kInvalidArgument);
  EXPECT_EQ(no_output.AllocateRange(0, &first, &last).code(),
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
  EXPECT_EQ(zero_batch.AllocateRange(1, &first, &last).code(),
            raftkv::Code::kInvalidArgument);

  IdAllocator failed(
      [](uint32_t, uint64_t*) {
        return raftkv::Status::IOError(
            "injected reservation failure");
      },
      4);
  EXPECT_EQ(failed.Allocate(&id).code(),
            raftkv::Code::kIOError);
  first = 77;
  last = 88;
  EXPECT_EQ(failed.AllocateRange(1, &first, &last).code(),
            raftkv::Code::kIOError);
  EXPECT_EQ(first, 77U);
  EXPECT_EQ(last, 88U);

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

TEST(IdAllocatorTest, AllocatesContiguousRangesAndSkipsRemainder) {
  MetadataStateMachine machine;
  StateMachineBatchReserver reserver(&machine);
  IdAllocator allocator(
      [&reserver](uint32_t count, uint64_t* first) {
        return reserver.Reserve(count, first);
      },
      4);

  uint64_t id = 0;
  ASSERT_TRUE(allocator.Allocate(&id).ok());
  EXPECT_EQ(id, 1U);

  uint64_t first = 0;
  uint64_t last = 0;
  ASSERT_TRUE(allocator.AllocateRange(4, &first, &last).ok());
  EXPECT_EQ(first, 5U);
  EXPECT_EQ(last, 8U);
  EXPECT_EQ(machine.NextAllocId(), 9U);
  EXPECT_EQ(reserver.reserve_calls(), 2U);
  EXPECT_EQ(reserver.last_reserved_count(), 4U);

  ASSERT_TRUE(allocator.Allocate(&id).ok());
  EXPECT_EQ(id, 9U);
  ASSERT_TRUE(allocator.AllocateRange(2, &first, &last).ok());
  EXPECT_EQ(first, 10U);
  EXPECT_EQ(last, 11U);

  ASSERT_TRUE(allocator.AllocateRange(4, &first, &last).ok());
  EXPECT_EQ(first, 13U);
  EXPECT_EQ(last, 16U);
  EXPECT_EQ(machine.NextAllocId(), 17U);
  EXPECT_EQ(reserver.reserve_calls(), 4U);
}

TEST(IdAllocatorTest, RangeLargerThanBatchReservesOneBlock) {
  MetadataStateMachine machine;
  StateMachineBatchReserver reserver(&machine);
  IdAllocator allocator(
      [&reserver](uint32_t count, uint64_t* first) {
        return reserver.Reserve(count, first);
      },
      4);

  uint64_t first = 0;
  uint64_t last = 0;
  ASSERT_TRUE(allocator.AllocateRange(9, &first, &last).ok());
  EXPECT_EQ(first, 1U);
  EXPECT_EQ(last, 9U);
  EXPECT_EQ(last - first + 1, 9U);
  EXPECT_EQ(machine.NextAllocId(), 10U);
  EXPECT_EQ(reserver.reserve_calls(), 1U);
  EXPECT_EQ(reserver.last_reserved_count(), 9U);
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

TEST(IdAllocatorTest, ConcurrentRangesAndIdsDoNotOverlap) {
  constexpr int kThreadCount = 16;
  constexpr int kOperationsPerThread = 200;
  constexpr uint32_t kBatchSize = 128;

  struct IdRange {
    uint64_t first;
    uint64_t last;
    uint64_t count;
  };

  MetadataStateMachine machine;
  StateMachineBatchReserver reserver(&machine);
  IdAllocator allocator(
      [&reserver](uint32_t count, uint64_t* first) {
        return reserver.Reserve(count, first);
      },
      kBatchSize);

  std::vector<std::vector<IdRange>> blocks(kThreadCount);
  std::atomic<int> errors{0};
  std::vector<std::thread> threads;
  threads.reserve(kThreadCount);
  for (int thread_id = 0; thread_id < kThreadCount; ++thread_id) {
    threads.emplace_back(
        [&allocator, &blocks, &errors, thread_id]() {
          blocks[thread_id].reserve(kOperationsPerThread);
          for (int operation = 0;
               operation < kOperationsPerThread; ++operation) {
            if ((operation + thread_id) % 3 == 0) {
              uint64_t id = 0;
              if (!allocator.Allocate(&id).ok()) {
                errors.fetch_add(1, std::memory_order_relaxed);
                return;
              }
              blocks[thread_id].push_back({id, id, 1});
              continue;
            }

            const uint32_t count =
                static_cast<uint32_t>(
                    (operation + thread_id) % 7 + 1);
            uint64_t first = 0;
            uint64_t last = 0;
            if (!allocator.AllocateRange(count, &first, &last).ok()) {
              errors.fetch_add(1, std::memory_order_relaxed);
              return;
            }
            blocks[thread_id].push_back({first, last, count});
          }
        });
  }
  for (std::thread& thread : threads) {
    thread.join();
  }

  ASSERT_EQ(errors.load(std::memory_order_relaxed), 0);
  std::vector<IdRange> all_blocks;
  all_blocks.reserve(kThreadCount * kOperationsPerThread);
  for (const std::vector<IdRange>& thread_blocks : blocks) {
    ASSERT_EQ(thread_blocks.size(),
              static_cast<size_t>(kOperationsPerThread));
    all_blocks.insert(
        all_blocks.end(), thread_blocks.begin(), thread_blocks.end());
  }
  std::sort(all_blocks.begin(), all_blocks.end(),
            [](const IdRange& lhs, const IdRange& rhs) {
              return lhs.first < rhs.first;
            });
  for (size_t index = 0; index < all_blocks.size(); ++index) {
    EXPECT_LE(all_blocks[index].first, all_blocks[index].last);
    EXPECT_EQ(all_blocks[index].last - all_blocks[index].first + 1,
              all_blocks[index].count);
    if (index != 0) {
      EXPECT_LT(all_blocks[index - 1].last, all_blocks[index].first);
    }
  }
  EXPECT_GT(machine.NextAllocId(), 1U);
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
  uint64_t first = 77;
  uint64_t last = 88;
  EXPECT_EQ(old_leader.AllocateRange(2, &first, &last).code(),
            raftkv::Code::kNotLeader);
  EXPECT_EQ(first, 77U);
  EXPECT_EQ(last, 88U);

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
