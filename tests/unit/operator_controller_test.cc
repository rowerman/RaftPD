#include "raftpd/schedule/operator_controller.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <thread>
#include <utility>
#include <vector>

#include "raftpd/metadata/routing_table.h"
#include "raftpd/schedule/operator.h"
#include "raftkv/common/status.h"

namespace raftpd {
namespace {

proto::Peer MakePeer(uint64_t peer_id, uint64_t store_id) {
  proto::Peer peer;
  peer.set_id(peer_id);
  peer.set_store_id(store_id);
  peer.set_role(proto::PEER_ROLE_VOTER);
  return peer;
}

RegionInfo MakeRegion(uint64_t region_id) {
  RegionInfo region;
  region.meta.set_id(region_id);
  region.meta.set_start_key("a");
  region.meta.set_end_key("z");
  *region.meta.add_peers() = MakePeer(10, 1);
  region.leader_peer_id = 10;
  region.leader_store_id = 1;
  return region;
}

Operator MakePendingOperator(
    uint64_t region_id,
    SteadyTimePoint created_at = SteadyTimePoint{},
    std::chrono::milliseconds timeout =
        std::chrono::milliseconds(30000)) {
  std::vector<std::unique_ptr<OperatorStep>> steps;
  steps.push_back(std::make_unique<AddLearnerStep>(20, 2));
  return Operator(
      OperatorKind::kReplica, region_id, std::move(steps),
      created_at, timeout);
}

Operator MakeCompletableOperator(uint64_t region_id) {
  std::vector<std::unique_ptr<OperatorStep>> steps;
  steps.push_back(std::make_unique<RemovePeerStep>(20, 2));
  return Operator(
      OperatorKind::kReplica, region_id, std::move(steps),
      SteadyTimePoint{}, std::chrono::milliseconds(30000));
}

TEST(OperatorControllerTest, RejectsInvalidAndDuplicateOperators) {
  OperatorController controller(4);
  EXPECT_EQ(controller.AddOperator(nullptr).code(),
            raftkv::Code::kInvalidArgument);
  EXPECT_EQ(controller.AddOperator(
                        std::make_unique<Operator>(
                            OperatorKind::kReplica, 0,
                            std::vector<std::unique_ptr<OperatorStep>>{},
                            SteadyTimePoint{},
                            std::chrono::milliseconds(100)))
                .code(),
            raftkv::Code::kInvalidArgument);

  ASSERT_TRUE(
      controller.AddOperator(
                    std::make_unique<Operator>(
                        MakePendingOperator(100)))
          .ok());
  EXPECT_EQ(controller.Size(), 1U);
  EXPECT_EQ(
      controller
          .AddOperator(
              std::make_unique<Operator>(
                  MakePendingOperator(100)))
          .code(),
      raftkv::Code::kInvalidArgument);
  EXPECT_EQ(controller.Size(), 1U);

  Operator finished = MakeCompletableOperator(102);
  proto::RegionHeartbeatResponse response;
  ASSERT_TRUE(finished.Advance(MakeRegion(102), &response).ok());
  EXPECT_TRUE(finished.IsFinished());
  EXPECT_EQ(
      controller
          .AddOperator(
              std::make_unique<Operator>(std::move(finished)))
          .code(),
      raftkv::Code::kInvalidArgument);

  OperatorController disabled(0);
  EXPECT_EQ(
      disabled
          .AddOperator(
              std::make_unique<Operator>(
                  MakePendingOperator(101)))
          .code(),
      raftkv::Code::kTimeout);
}

TEST(OperatorControllerTest, EnforcesGlobalCapacity) {
  OperatorController controller(1);
  EXPECT_EQ(controller.MaxPendingOperators(), 1U);
  ASSERT_TRUE(
      controller.AddOperator(
                    std::make_unique<Operator>(
                        MakePendingOperator(100)))
          .ok());
  EXPECT_EQ(
      controller
          .AddOperator(
              std::make_unique<Operator>(
                  MakePendingOperator(101)))
          .code(),
      raftkv::Code::kTimeout);
  EXPECT_EQ(controller.Size(), 1U);
}

TEST(OperatorControllerTest, DispatchRemovesFinishedOperator) {
  OperatorController controller(2);
  ASSERT_TRUE(
      controller.AddOperator(
                    std::make_unique<Operator>(
                        MakeCompletableOperator(100)))
          .ok());
  const RegionInfo region = MakeRegion(100);
  proto::RegionHeartbeatResponse response;
  response.set_error("stale");

  ASSERT_TRUE(controller.Dispatch(region, &response).ok());
  EXPECT_EQ(controller.Size(), 0U);
  EXPECT_EQ(response.schedule_cmd_case(),
            proto::RegionHeartbeatResponse::SCHEDULE_CMD_NOT_SET);
  EXPECT_TRUE(response.error().empty());

  response.set_error("stale");
  EXPECT_EQ(controller.Dispatch(region, &response).code(),
            raftkv::Code::kNotFound);
  EXPECT_TRUE(response.error().empty());
  EXPECT_EQ(controller.Dispatch(region, nullptr).code(),
            raftkv::Code::kInvalidArgument);
}

TEST(OperatorControllerTest, DispatchKeepsPendingOperator) {
  OperatorController controller(2);
  ASSERT_TRUE(
      controller.AddOperator(
                    std::make_unique<Operator>(
                        MakePendingOperator(100)))
          .ok());
  const RegionInfo region = MakeRegion(100);
  proto::RegionHeartbeatResponse response;

  ASSERT_TRUE(controller.Dispatch(region, &response).ok());
  EXPECT_EQ(controller.Size(), 1U);
  EXPECT_EQ(controller.Dispatch(region, nullptr).code(),
            raftkv::Code::kInvalidArgument);
  EXPECT_EQ(controller.Size(), 1U);
  EXPECT_EQ(response.schedule_cmd_case(),
            proto::RegionHeartbeatResponse::kChangePeer);
  EXPECT_EQ(response.change_peer().type(),
            proto::CHANGE_PEER_TYPE_ADD_LEARNER);
}

TEST(OperatorControllerTest, PruneExpiredAllowsReplacement) {
  OperatorController controller(2);
  ASSERT_TRUE(
      controller.AddOperator(
                    std::make_unique<Operator>(
                        MakePendingOperator(
                            100, SteadyTimePoint{},
                            std::chrono::milliseconds(100))))
          .ok());
  EXPECT_EQ(
      controller.PruneExpired(
          SteadyTimePoint{} + std::chrono::milliseconds(99)),
      0U);
  EXPECT_EQ(controller.Size(), 1U);
  EXPECT_EQ(
      controller
          .AddOperator(
              std::make_unique<Operator>(
                  MakePendingOperator(100)))
          .code(),
      raftkv::Code::kInvalidArgument);

  EXPECT_EQ(
      controller.PruneExpired(
          SteadyTimePoint{} + std::chrono::milliseconds(100)),
      1U);
  EXPECT_EQ(controller.Size(), 0U);
  EXPECT_TRUE(
      controller
          .AddOperator(
              std::make_unique<Operator>(
                  MakePendingOperator(100)))
          .ok());
}

TEST(OperatorControllerTest, ConcurrentAddsToSameRegionAllowOne) {
  constexpr int kThreadCount = 16;
  OperatorController controller(kThreadCount);
  std::atomic<bool> start{false};
  std::vector<raftkv::Code> codes(kThreadCount);
  std::vector<std::thread> threads;
  threads.reserve(kThreadCount);
  for (int thread_id = 0; thread_id < kThreadCount; ++thread_id) {
    threads.emplace_back([&controller, &start, &codes, thread_id]() {
      while (!start.load(std::memory_order_acquire)) {
        std::this_thread::yield();
      }
      codes[thread_id] =
          controller
              .AddOperator(
                  std::make_unique<Operator>(
                      MakePendingOperator(100)))
              .code();
    });
  }
  start.store(true, std::memory_order_release);
  for (std::thread& thread : threads) {
    thread.join();
  }

  int accepted = 0;
  int rejected = 0;
  for (raftkv::Code code : codes) {
    accepted += code == raftkv::Code::kOk ? 1 : 0;
    rejected += code == raftkv::Code::kInvalidArgument ? 1 : 0;
  }
  EXPECT_EQ(accepted, 1);
  EXPECT_EQ(rejected, kThreadCount - 1);
  EXPECT_EQ(controller.Size(), 1U);
}

}  // namespace
}  // namespace raftpd
