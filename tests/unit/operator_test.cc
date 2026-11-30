#include "raftpd/schedule/operator.h"

#include <gtest/gtest.h>

#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "raftpd/metadata/routing_table.h"
#include "raftkv/common/status.h"

namespace raftpd {
namespace {

proto::Peer MakePeer(uint64_t peer_id, uint64_t store_id,
                     proto::PeerRole role) {
  proto::Peer peer;
  peer.set_id(peer_id);
  peer.set_store_id(store_id);
  peer.set_role(role);
  return peer;
}

RegionInfo MakeRegion(
    uint64_t region_id, std::vector<proto::Peer> peers,
    uint64_t leader_peer_id, uint64_t leader_store_id,
    std::string start_key = "a", std::string end_key = "z") {
  RegionInfo region;
  region.meta.set_id(region_id);
  region.meta.set_start_key(std::move(start_key));
  region.meta.set_end_key(std::move(end_key));
  region.meta.mutable_epoch()->set_conf_ver(3);
  region.meta.mutable_epoch()->set_version(5);
  for (proto::Peer& peer : peers) {
    *region.meta.add_peers() = std::move(peer);
  }
  region.leader_peer_id = leader_peer_id;
  region.leader_store_id = leader_store_id;
  return region;
}

Operator MakeMigrationOperator(SteadyTimePoint created_at) {
  std::vector<std::unique_ptr<OperatorStep>> steps;
  steps.push_back(std::make_unique<AddLearnerStep>(20, 2));
  steps.push_back(std::make_unique<PromoteLearnerStep>(20, 2));
  steps.push_back(std::make_unique<TransferLeaderStep>(20, 2));
  steps.push_back(std::make_unique<RemovePeerStep>(10, 1));
  return Operator(
      OperatorKind::kReplica, 100, std::move(steps), created_at,
      std::chrono::milliseconds(30000));
}

TEST(OperatorTest, AdvancesFourStepReplicaMigration) {
  const SteadyTimePoint now = SteadyTimePoint{};
  Operator op = MakeMigrationOperator(now);
  proto::RegionHeartbeatResponse response;
  RegionInfo region = MakeRegion(
      100, {MakePeer(10, 1, proto::PEER_ROLE_VOTER)}, 10, 1);

  ASSERT_TRUE(op.Advance(region, &response).ok());
  EXPECT_EQ(op.CurrentStepIndex(), 0U);
  EXPECT_EQ(response.region_id(), 100U);
  EXPECT_EQ(response.target_epoch().conf_ver(), 3U);
  EXPECT_EQ(response.schedule_cmd_case(),
            proto::RegionHeartbeatResponse::kChangePeer);
  EXPECT_EQ(response.change_peer().type(),
            proto::CHANGE_PEER_TYPE_ADD_LEARNER);
  EXPECT_EQ(response.change_peer().peer().id(), 20U);
  EXPECT_EQ(response.change_peer().peer().store_id(), 2U);
  EXPECT_EQ(response.change_peer().peer().role(),
            proto::PEER_ROLE_LEARNER);

  ASSERT_TRUE(op.Advance(region, &response).ok());
  EXPECT_EQ(response.change_peer().type(),
            proto::CHANGE_PEER_TYPE_ADD_LEARNER);

  region.meta.add_peers()->CopyFrom(
      MakePeer(20, 2, proto::PEER_ROLE_LEARNER));
  ASSERT_TRUE(op.Advance(region, &response).ok());
  EXPECT_EQ(op.CurrentStepIndex(), 1U);
  EXPECT_EQ(response.change_peer().type(),
            proto::CHANGE_PEER_TYPE_PROMOTE_LEARNER);
  EXPECT_EQ(response.change_peer().peer().role(),
            proto::PEER_ROLE_VOTER);

  region.meta.mutable_peers(1)->set_role(
      proto::PEER_ROLE_VOTER);
  ASSERT_TRUE(op.Advance(region, &response).ok());
  EXPECT_EQ(op.CurrentStepIndex(), 2U);
  EXPECT_EQ(response.schedule_cmd_case(),
            proto::RegionHeartbeatResponse::kTransferLeader);
  EXPECT_EQ(response.transfer_leader().target_peer_id(), 20U);
  EXPECT_EQ(response.transfer_leader().target_store_id(), 2U);

  region.leader_peer_id = 20;
  region.leader_store_id = 2;
  ASSERT_TRUE(op.Advance(region, &response).ok());
  EXPECT_EQ(op.CurrentStepIndex(), 3U);
  EXPECT_EQ(response.schedule_cmd_case(),
            proto::RegionHeartbeatResponse::kChangePeer);
  EXPECT_EQ(response.change_peer().type(),
            proto::CHANGE_PEER_TYPE_REMOVE_PEER);
  EXPECT_EQ(response.change_peer().peer().id(), 10U);

  region.meta.mutable_peers()->DeleteSubrange(0, 1);
  ASSERT_TRUE(op.Advance(region, &response).ok());
  EXPECT_TRUE(op.IsFinished());
  EXPECT_EQ(op.State(), OperatorState::kFinished);
  EXPECT_EQ(response.schedule_cmd_case(),
            proto::RegionHeartbeatResponse::SCHEDULE_CMD_NOT_SET);

  ASSERT_TRUE(op.Advance(region, &response).ok());
  EXPECT_TRUE(op.IsFinished());
  EXPECT_EQ(response.schedule_cmd_case(),
            proto::RegionHeartbeatResponse::SCHEDULE_CMD_NOT_SET);
}

TEST(OperatorTest, SkipsStepsAlreadySatisfiedByRegion) {
  Operator op = MakeMigrationOperator(SteadyTimePoint{});
  RegionInfo region = MakeRegion(
      100,
      {MakePeer(10, 1, proto::PEER_ROLE_VOTER),
       MakePeer(20, 2, proto::PEER_ROLE_VOTER)},
      20, 2);
  proto::RegionHeartbeatResponse response;

  ASSERT_TRUE(op.Advance(region, &response).ok());
  EXPECT_EQ(op.CurrentStepIndex(), 3U);
  EXPECT_EQ(response.change_peer().type(),
            proto::CHANGE_PEER_TYPE_REMOVE_PEER);
}

TEST(OperatorTest, RejectsWrongRegionAndRemovingCurrentLeader) {
  Operator migration = MakeMigrationOperator(SteadyTimePoint{});
  RegionInfo wrong_region = MakeRegion(
      101, {MakePeer(10, 1, proto::PEER_ROLE_VOTER)}, 10, 1);
  proto::RegionHeartbeatResponse response;
  EXPECT_EQ(migration.Advance(wrong_region, &response).code(),
            raftkv::Code::kCorruption);

  std::vector<std::unique_ptr<OperatorStep>> steps;
  steps.push_back(std::make_unique<RemovePeerStep>(10, 1));
  Operator remove_leader(
      OperatorKind::kReplica, 100, std::move(steps),
      SteadyTimePoint{}, std::chrono::milliseconds(30000));
  const RegionInfo region = MakeRegion(
      100, {MakePeer(10, 1, proto::PEER_ROLE_VOTER)}, 10, 1);
  EXPECT_EQ(remove_leader.Advance(region, &response).code(),
            raftkv::Code::kInvalidArgument);
  EXPECT_FALSE(remove_leader.IsFinished());
}

TEST(OperatorTest, TransfersLeaderBeforeRemovingCurrentLeader) {
  std::vector<std::unique_ptr<OperatorStep>> steps;
  steps.push_back(std::make_unique<RemovePeerStep>(10, 1));
  Operator remove_leader(
      OperatorKind::kReplica, 100, std::move(steps),
      SteadyTimePoint{}, std::chrono::milliseconds(30000));
  RegionInfo region = MakeRegion(
      100,
      {MakePeer(10, 1, proto::PEER_ROLE_VOTER),
       MakePeer(11, 2, proto::PEER_ROLE_VOTER),
       MakePeer(12, 3, proto::PEER_ROLE_VOTER)},
      10, 1);
  proto::RegionHeartbeatResponse response;

  ASSERT_TRUE(remove_leader.Advance(region, &response).ok());
  EXPECT_EQ(response.schedule_cmd_case(),
            proto::RegionHeartbeatResponse::kTransferLeader);
  EXPECT_EQ(response.transfer_leader().target_peer_id(), 11U);
  EXPECT_EQ(response.transfer_leader().target_store_id(), 2U);

  region.leader_peer_id = 11;
  region.leader_store_id = 2;
  ASSERT_TRUE(remove_leader.Advance(region, &response).ok());
  EXPECT_EQ(response.schedule_cmd_case(),
            proto::RegionHeartbeatResponse::kChangePeer);
  EXPECT_EQ(response.change_peer().type(),
            proto::CHANGE_PEER_TYPE_REMOVE_PEER);
  EXPECT_EQ(response.change_peer().peer().id(), 10U);
}

TEST(OperatorTest, RejectsMissingTargetPeerAndEmptyOperator) {
  std::vector<std::unique_ptr<OperatorStep>> promote_steps;
  promote_steps.push_back(
      std::make_unique<PromoteLearnerStep>(20, 2));
  Operator promote(
      OperatorKind::kReplica, 100, std::move(promote_steps),
      SteadyTimePoint{}, std::chrono::milliseconds(30000));
  const RegionInfo region = MakeRegion(
      100, {MakePeer(10, 1, proto::PEER_ROLE_VOTER)}, 10, 1);
  proto::RegionHeartbeatResponse response;
  EXPECT_EQ(promote.Advance(region, &response).code(),
            raftkv::Code::kNotFound);

  std::vector<std::unique_ptr<OperatorStep>> no_steps;
  Operator empty(
      OperatorKind::kBalanceLeader, 100, std::move(no_steps),
      SteadyTimePoint{}, std::chrono::milliseconds(30000));
  EXPECT_EQ(empty.Advance(region, &response).code(),
            raftkv::Code::kInvalidArgument);
  EXPECT_EQ(empty.Advance(region, nullptr).code(),
            raftkv::Code::kInvalidArgument);
}

TEST(OperatorTest, SplitStepCompletesWhenKeyLeavesSourceRegion) {
  std::vector<std::unique_ptr<OperatorStep>> steps;
  steps.push_back(std::make_unique<SplitRegionStep>(
      "m", 200, std::vector<uint64_t>{30, 31, 32}));
  Operator split(
      OperatorKind::kSplit, 100, std::move(steps),
      SteadyTimePoint{}, std::chrono::milliseconds(30000));
  RegionInfo region = MakeRegion(
      100, {MakePeer(10, 1, proto::PEER_ROLE_VOTER)}, 10, 1,
      "a", "z");
  proto::RegionHeartbeatResponse response;

  ASSERT_TRUE(split.Advance(region, &response).ok());
  EXPECT_EQ(response.schedule_cmd_case(),
            proto::RegionHeartbeatResponse::kSplitRegion);
  EXPECT_EQ(response.split_region().split_key(), "m");
  EXPECT_EQ(response.split_region().new_region_id(), 200U);
  EXPECT_EQ(response.split_region().new_peer_ids_size(), 3);

  region.meta.set_end_key("m");
  ASSERT_TRUE(split.Advance(region, &response).ok());
  EXPECT_TRUE(split.IsFinished());
  EXPECT_EQ(response.schedule_cmd_case(),
            proto::RegionHeartbeatResponse::SCHEDULE_CMD_NOT_SET);
}

TEST(OperatorTest, SplitRegionIdChangeIsCompletionSignal) {
  std::vector<std::unique_ptr<OperatorStep>> steps;
  steps.push_back(std::make_unique<SplitRegionStep>(
      "m", 200, std::vector<uint64_t>{30, 31, 32}));
  Operator split(
      OperatorKind::kSplit, 100, std::move(steps),
      SteadyTimePoint{}, std::chrono::milliseconds(30000));
  RegionInfo region = MakeRegion(
      100, {MakePeer(10, 1, proto::PEER_ROLE_VOTER)}, 10, 1,
      "a", "z");
  proto::RegionHeartbeatResponse response;
  ASSERT_TRUE(split.Advance(region, &response).ok());

  region.meta.set_id(200);
  ASSERT_TRUE(split.Advance(region, &response).ok());
  EXPECT_TRUE(split.IsFinished());
}

TEST(OperatorTest, TimeoutUsesDeadlineAndOnlyAppliesWhilePending) {
  const SteadyTimePoint start = SteadyTimePoint{};
  Operator op = MakeMigrationOperator(start);
  EXPECT_FALSE(op.IsTimeout(start + std::chrono::milliseconds(29999)));
  EXPECT_TRUE(op.IsTimeout(start + std::chrono::milliseconds(30000)));

  RegionInfo region = MakeRegion(
      100,
      {MakePeer(10, 1, proto::PEER_ROLE_VOTER),
       MakePeer(20, 2, proto::PEER_ROLE_VOTER)},
      20, 2);
  proto::RegionHeartbeatResponse response;
  ASSERT_TRUE(op.Advance(region, &response).ok());
  region.meta.mutable_peers()->DeleteSubrange(0, 1);
  ASSERT_TRUE(op.Advance(region, &response).ok());
  EXPECT_FALSE(op.IsTimeout(start + std::chrono::milliseconds(30001)));
}

}  // namespace
}  // namespace raftpd
