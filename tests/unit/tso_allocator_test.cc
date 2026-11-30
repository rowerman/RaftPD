#include "raftpd/tso/tso_allocator.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <limits>
#include <memory>
#include <thread>
#include <vector>

#include "raftpd/tso/lease_manager.h"
#include "raftkv/common/status.h"

namespace raftpd {
namespace {

constexpr uint64_t kLogicalBits = 18;
constexpr uint64_t kLogicalSpace = 1ULL << kLogicalBits;
constexpr uint64_t kLogicalMask = kLogicalSpace - 1;
constexpr uint64_t kMaxPhysical = (1ULL << 46) - 1;

uint64_t PackTimestamp(uint64_t physical_ms, uint64_t logical) {
  return (physical_ms << kLogicalBits) | logical;
}

class TsoAllocatorTest : public ::testing::Test {
 protected:
  void SetUp() override {
    CreateManager();
  }

  void CreateManager() {
    manager_ = std::make_unique<LeaseManager>(
        [](uint64_t) { return raftkv::Status::OK(); },
        [this]() { return now_ms_; },
        lease_window_ms_);
  }

  bool InitializeAllocator() {
    if (!manager_->InitializeOnLeaderElected(0).ok()) {
      return false;
    }
    allocator_ = std::make_unique<TsoAllocator>(*manager_);
    return allocator_->InitializeOnLeaderElected().ok();
  }

  uint64_t now_ms_ = 999;
  uint64_t lease_window_ms_ = 10;
  std::unique_ptr<LeaseManager> manager_;
  std::unique_ptr<TsoAllocator> allocator_;
};

TEST_F(TsoAllocatorTest, RejectsInvalidCallsAndStepDown) {
  allocator_ = std::make_unique<TsoAllocator>(*manager_);
  uint64_t physical_ms = 7;
  uint64_t logical = 9;
  EXPECT_EQ(
      allocator_->Allocate(1, &physical_ms, &logical).code(),
      raftkv::Code::kNotLeader);
  EXPECT_EQ(
      allocator_->TickUpdatePhysical(now_ms_).code(),
      raftkv::Code::kNotLeader);

  ASSERT_TRUE(InitializeAllocator());
  EXPECT_EQ(
      allocator_->Allocate(0, &physical_ms, &logical).code(),
      raftkv::Code::kInvalidArgument);
  EXPECT_EQ(
      allocator_->Allocate(1, nullptr, &logical).code(),
      raftkv::Code::kInvalidArgument);
  EXPECT_EQ(
      allocator_->Allocate(1, &physical_ms, nullptr).code(),
      raftkv::Code::kInvalidArgument);
  EXPECT_EQ(
      allocator_->Allocate(
          static_cast<uint32_t>(kLogicalSpace + 1),
          &physical_ms, &logical)
          .code(),
      raftkv::Code::kInvalidArgument);
  EXPECT_EQ(physical_ms, 7U);
  EXPECT_EQ(logical, 9U);

  EXPECT_EQ(
      allocator_->TickUpdatePhysical(kMaxPhysical + 1).code(),
      raftkv::Code::kCorruption);
  allocator_->StepDown();
  EXPECT_FALSE(allocator_->IsActive());
  EXPECT_EQ(
      allocator_->Allocate(1, &physical_ms, &logical).code(),
      raftkv::Code::kNotLeader);
}

TEST_F(TsoAllocatorTest, AllocatesBatchesAcrossLogicalBoundary) {
  ASSERT_TRUE(InitializeAllocator());

  uint64_t physical_ms = 0;
  uint64_t logical = 0;
  ASSERT_TRUE(
      allocator_
          ->Allocate(
              static_cast<uint32_t>(kLogicalSpace - 1),
              &physical_ms, &logical)
          .ok());
  EXPECT_EQ(physical_ms, 1000U);
  EXPECT_EQ(logical, 0U);

  const uint64_t first = PackTimestamp(physical_ms, logical);
  uint64_t second_physical = 0;
  uint64_t second_logical = 0;
  ASSERT_TRUE(
      allocator_
          ->Allocate(2, &second_physical, &second_logical)
          .ok());
  EXPECT_EQ(PackTimestamp(second_physical, second_logical),
            first + kLogicalSpace - 1);

  uint64_t third_physical = 0;
  uint64_t third_logical = 0;
  ASSERT_TRUE(
      allocator_
          ->Allocate(1, &third_physical, &third_logical)
          .ok());
  EXPECT_EQ(third_physical, 1001U);
  EXPECT_EQ(third_logical, 1U);
}

TEST_F(TsoAllocatorTest, TickAdvancesWithoutRegressing) {
  ASSERT_TRUE(InitializeAllocator());

  uint64_t physical_ms = 0;
  uint64_t logical = 0;
  ASSERT_TRUE(allocator_->Allocate(5, &physical_ms, &logical).ok());
  EXPECT_EQ(physical_ms, 1000U);
  EXPECT_EQ(logical, 0U);

  ASSERT_TRUE(allocator_->TickUpdatePhysical(1003).ok());
  ASSERT_TRUE(allocator_->TickUpdatePhysical(1002).ok());
  ASSERT_TRUE(allocator_->Allocate(2, &physical_ms, &logical).ok());
  EXPECT_EQ(physical_ms, 1003U);
  EXPECT_EQ(logical, 0U);

  ASSERT_TRUE(allocator_->Allocate(1, &physical_ms, &logical).ok());
  EXPECT_EQ(physical_ms, 1003U);
  EXPECT_EQ(logical, 2U);
}

TEST_F(TsoAllocatorTest, ExhaustionAndRenewalRespectLeaseLimit) {
  lease_window_ms_ = 1;
  CreateManager();
  ASSERT_TRUE(InitializeAllocator());

  uint64_t physical_ms = 0;
  uint64_t logical = 0;
  ASSERT_TRUE(
      allocator_
          ->Allocate(static_cast<uint32_t>(kLogicalSpace),
                     &physical_ms, &logical)
          .ok());
  EXPECT_EQ(physical_ms, 1000U);
  EXPECT_EQ(logical, 0U);

  EXPECT_EQ(
      allocator_->Allocate(1, &physical_ms, &logical).code(),
      raftkv::Code::kTimeout);
  EXPECT_EQ(
      allocator_->TickUpdatePhysical(1001).code(),
      raftkv::Code::kTimeout);

  ASSERT_TRUE(manager_->RenewLease().ok());
  ASSERT_TRUE(allocator_->Allocate(1, &physical_ms, &logical).ok());
  EXPECT_EQ(physical_ms, 1001U);
  EXPECT_EQ(logical, 0U);
}

TEST_F(TsoAllocatorTest, RejectsPhysicalTimestampOverflow) {
  now_ms_ = 1ULL << 46;
  manager_ = std::make_unique<LeaseManager>(
      [](uint64_t) { return raftkv::Status::OK(); },
      [this]() { return now_ms_; },
      lease_window_ms_);
  ASSERT_TRUE(manager_->InitializeOnLeaderElected(0).ok());
  allocator_ = std::make_unique<TsoAllocator>(*manager_);
  EXPECT_EQ(
      allocator_->InitializeOnLeaderElected().code(),
      raftkv::Code::kCorruption);
}

TEST_F(TsoAllocatorTest, ConcurrentBatchesAreUniqueAndContiguous) {
  constexpr int kThreadCount = 16;
  constexpr int kCallsPerThread = 62500;
  constexpr uint32_t kBatchSize = 10;
  lease_window_ms_ = 3000;
  CreateManager();
  ASSERT_TRUE(InitializeAllocator());

  std::vector<std::vector<uint64_t>> batch_starts(kThreadCount);
  std::atomic<int> errors{0};
  std::vector<std::thread> threads;
  threads.reserve(kThreadCount);
  for (int thread_id = 0; thread_id < kThreadCount; ++thread_id) {
    threads.emplace_back([this, &batch_starts, &errors, thread_id]() {
      std::vector<uint64_t>& starts = batch_starts[thread_id];
      starts.reserve(kCallsPerThread);
      for (int i = 0; i < kCallsPerThread; ++i) {
        uint64_t physical_ms = 0;
        uint64_t logical = 0;
        if (!allocator_
                 ->Allocate(
                     kBatchSize, &physical_ms, &logical)
                 .ok()) {
          errors.fetch_add(1, std::memory_order_relaxed);
          return;
        }
        starts.push_back(PackTimestamp(physical_ms, logical));
      }
    });
  }
  for (std::thread& thread : threads) {
    thread.join();
  }

  ASSERT_EQ(errors.load(std::memory_order_relaxed), 0);
  std::vector<uint64_t> all_starts;
  all_starts.reserve(kThreadCount * kCallsPerThread);
  for (const std::vector<uint64_t>& starts : batch_starts) {
    ASSERT_EQ(starts.size(), static_cast<size_t>(kCallsPerThread));
    all_starts.insert(
        all_starts.end(), starts.begin(), starts.end());
  }
  std::sort(all_starts.begin(), all_starts.end());

  const uint64_t first = PackTimestamp(1000, 0);
  for (size_t i = 0; i < all_starts.size(); ++i) {
    ASSERT_EQ(all_starts[i], first + i * kBatchSize);
  }
}

}  // namespace
}  // namespace raftpd
