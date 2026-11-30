#include "raftpd/schedule/replica_checker.h"

#include <gtest/gtest.h>

#include <chrono>
#include <cstdint>
#include <memory>
#include <utility>
#include <vector>

#include "raftpd/metadata/cluster_info.h"
#include "raftpd/metadata/routing_table.h"
#include "raftpd/schedule/operator.h"
#include "raftkv/common/status.h"

namespace raftpd {
namespace {

proto::Peer MakeVoter(uint64_t peer_id, uint64_t store_id) {
  proto::Peer peer;
  peer.set_id(peer_id);
  peer.set_store_id(store_id);
  peer.set_role(proto::PEER_ROLE_VOTER);
  return peer;
}

StoreInfo MakeStore(uint64_t store_id, uint64_t available_bytes,
                    uint32_t region_count = 0) {
  StoreInfo store;
  store.meta.set_id(store_id);
  store.meta.set_state(proto::STORE_STATE_UP);
  store.meta.set_available_bytes(available_bytes);
  store.region_count = region_count;
  return store;
}

RegionInfo MakeRegion(
    uint64_t region_id, std::vector<proto::Peer> peers,
    uint64_t leader_peer_id, uint64_t leader_store_id,
    std::vector<proto::Peer> down_peers = {}) {
  RegionInfo region;
  region.meta.set_id(region_id);
  region.meta.set_start_key("a");
  region.meta.set_end_key("z");
  for (proto::Peer& peer : peers) {
    *region.meta.add_peers() = std::move(peer);
  }
  region.leader_peer_id = leader_peer_id;
  region.leader_store_id = leader_store_id;
  region.down_peers = std::move(down_peers);
  return region;
}

void RemovePeerById(RegionInfo* region, uint64_t peer_id) {
  auto* peers = region->meta.mutable_peers();
  for (int i = 0; i < peers->size(); ++i) {
    if (peers->Get(i).id() == peer_id) {
      peers->DeleteSubrange(i, 1);
      return;
    }
  }
}

void SetLastPeerRole(RegionInfo* region, proto::PeerRole role) {
  region->meta.mutable_peers(region->meta.peers_size() - 1)
      ->set_role(role);
}

ClusterSnapshot FourStoreCluster() {
  ClusterSnapshot cluster;
  cluster.stores = {
      MakeStore(1, 100), MakeStore(2, 200),
      MakeStore(3, 300), MakeStore(4, 400)};
  return cluster;
}

Operator MakePlaceholderOperator() {
  std::vector<std::unique_ptr<OperatorStep>> steps;
  steps.push_back(std::make_unique<AddLearnerStep>(1, 1));
  return Operator(
      OperatorKind::kReplica, 1, std::move(steps),
      SteadyTimePoint{}, std::chrono::milliseconds(100));
}

TEST(ReplicaCheckerTest, ReplacesDownPeerOnHealthiestStore) {
  int allocations = 0;
  ReplicaChecker checker(
      3,
      [&allocations](uint64_t* peer_id) {
        ++allocations;
        *peer_id = 20;
        return raftkv::Status::OK();
      },
      []() { return SteadyTimePoint{}; });
  ClusterSnapshot cluster = FourStoreCluster();
  const RegionInfo region = MakeRegion(
      100,
      {MakeVoter(10, 1), MakeVoter(11, 2), MakeVoter(12, 3)},
      10, 1, {MakeVoter(11, 2)});

  std::unique_ptr<Operator> op;
  ASSERT_TRUE(checker.Check(cluster, region, &op).ok());
  ASSERT_NE(op, nullptr);
  EXPECT_EQ(allocations, 1);
  EXPECT_EQ(op->Kind(), OperatorKind::kReplica);

  RegionInfo current = region;
  proto::RegionHeartbeatResponse response;
  ASSERT_TRUE(op->Advance(current, &response).ok());
  EXPECT_EQ(response.change_peer().type(),
            proto::CHANGE_PEER_TYPE_ADD_LEARNER);
  EXPECT_EQ(response.change_peer().peer().store_id(), 4U);

  current.meta.add_peers()->CopyFrom(MakeVoter(20, 4));
  SetLastPeerRole(&current, proto::PEER_ROLE_LEARNER);
  ASSERT_TRUE(op->Advance(current, &response).ok());
  EXPECT_EQ(response.change_peer().type(),
            proto::CHANGE_PEER_TYPE_PROMOTE_LEARNER);

  SetLastPeerRole(&current, proto::PEER_ROLE_VOTER);
  ASSERT_TRUE(op->Advance(current, &response).ok());
  EXPECT_EQ(response.change_peer().type(),
            proto::CHANGE_PEER_TYPE_REMOVE_PEER);
  EXPECT_EQ(response.change_peer().peer().id(), 11U);

  RemovePeerById(&current, 11);
  ASSERT_TRUE(op->Advance(current, &response).ok());
  EXPECT_TRUE(op->IsFinished());
}

TEST(ReplicaCheckerTest, ReplacesDownLeaderAfterTransfer) {
  ReplicaChecker checker(
      3,
      [](uint64_t* peer_id) {
        *peer_id = 20;
        return raftkv::Status::OK();
      },
      []() { return SteadyTimePoint{}; });
  ClusterSnapshot cluster = FourStoreCluster();
  const RegionInfo region = MakeRegion(
      100,
      {MakeVoter(10, 1), MakeVoter(11, 2), MakeVoter(12, 3)},
      10, 1, {MakeVoter(10, 1)});

  std::unique_ptr<Operator> op;
  ASSERT_TRUE(checker.Check(cluster, region, &op).ok());
  ASSERT_NE(op, nullptr);
  RegionInfo current = region;
  proto::RegionHeartbeatResponse response;
  ASSERT_TRUE(op->Advance(current, &response).ok());

  current.meta.add_peers()->CopyFrom(MakeVoter(20, 4));
  SetLastPeerRole(&current, proto::PEER_ROLE_LEARNER);
  ASSERT_TRUE(op->Advance(current, &response).ok());
  SetLastPeerRole(&current, proto::PEER_ROLE_VOTER);
  ASSERT_TRUE(op->Advance(current, &response).ok());
  EXPECT_EQ(response.schedule_cmd_case(),
            proto::RegionHeartbeatResponse::kTransferLeader);
  EXPECT_EQ(response.transfer_leader().target_peer_id(), 20U);

  current.leader_peer_id = 20;
  current.leader_store_id = 4;
  ASSERT_TRUE(op->Advance(current, &response).ok());
  EXPECT_EQ(response.change_peer().type(),
            proto::CHANGE_PEER_TYPE_REMOVE_PEER);
  EXPECT_EQ(response.change_peer().peer().id(), 10U);

  RemovePeerById(&current, 10);
  ASSERT_TRUE(op->Advance(current, &response).ok());
  EXPECT_TRUE(op->IsFinished());
}

TEST(ReplicaCheckerTest, AddsMissingVoterWithoutRemoval) {
  ReplicaChecker checker(
      3,
      [](uint64_t* peer_id) {
        *peer_id = 15;
        return raftkv::Status::OK();
      },
      []() { return SteadyTimePoint{}; });
  ClusterSnapshot cluster;
  cluster.stores = {
      MakeStore(1, 100), MakeStore(2, 200), MakeStore(3, 300)};
  const RegionInfo region = MakeRegion(
      100, {MakeVoter(10, 1), MakeVoter(11, 2)}, 10, 1);

  std::unique_ptr<Operator> op;
  ASSERT_TRUE(checker.Check(cluster, region, &op).ok());
  ASSERT_NE(op, nullptr);
  RegionInfo current = region;
  proto::RegionHeartbeatResponse response;
  ASSERT_TRUE(op->Advance(current, &response).ok());
  EXPECT_EQ(response.change_peer().type(),
            proto::CHANGE_PEER_TYPE_ADD_LEARNER);
  EXPECT_EQ(response.change_peer().peer().id(), 15U);
  EXPECT_EQ(response.change_peer().peer().store_id(), 3U);

  current.meta.add_peers()->CopyFrom(MakeVoter(15, 3));
  SetLastPeerRole(&current, proto::PEER_ROLE_LEARNER);
  ASSERT_TRUE(op->Advance(current, &response).ok());
  EXPECT_EQ(response.change_peer().type(),
            proto::CHANGE_PEER_TYPE_PROMOTE_LEARNER);
  SetLastPeerRole(&current, proto::PEER_ROLE_VOTER);
  ASSERT_TRUE(op->Advance(current, &response).ok());
  EXPECT_TRUE(op->IsFinished());
}

TEST(ReplicaCheckerTest, RemovesExcessVoterFromSmallestStore) {
  int allocations = 0;
  ReplicaChecker checker(
      3,
      [&allocations](uint64_t* peer_id) {
        ++allocations;
        *peer_id = 99;
        return raftkv::Status::OK();
      },
      []() { return SteadyTimePoint{}; });
  const ClusterSnapshot cluster = FourStoreCluster();
  const RegionInfo region = MakeRegion(
      100,
      {MakeVoter(10, 1), MakeVoter(11, 2), MakeVoter(12, 3),
       MakeVoter(13, 4)},
      10, 1);

  std::unique_ptr<Operator> op;
  ASSERT_TRUE(checker.Check(cluster, region, &op).ok());
  ASSERT_NE(op, nullptr);
  EXPECT_EQ(allocations, 0);
  proto::RegionHeartbeatResponse response;
  ASSERT_TRUE(op->Advance(region, &response).ok());
  EXPECT_EQ(response.change_peer().type(),
            proto::CHANGE_PEER_TYPE_REMOVE_PEER);
  EXPECT_EQ(response.change_peer().peer().id(), 11U);
}

TEST(ReplicaCheckerTest, RemovesDownExcessVoterWithoutReplacement) {
  int allocations = 0;
  ReplicaChecker checker(
      3,
      [&allocations](uint64_t* peer_id) {
        ++allocations;
        *peer_id = 99;
        return raftkv::Status::OK();
      },
      []() { return SteadyTimePoint{}; });
  const ClusterSnapshot cluster = FourStoreCluster();
  const RegionInfo region = MakeRegion(
      100,
      {MakeVoter(10, 1), MakeVoter(11, 2), MakeVoter(12, 3),
       MakeVoter(13, 4)},
      10, 1, {MakeVoter(11, 2)});

  std::unique_ptr<Operator> op;
  ASSERT_TRUE(checker.Check(cluster, region, &op).ok());
  ASSERT_NE(op, nullptr);
  EXPECT_EQ(allocations, 0);
  proto::RegionHeartbeatResponse response;
  ASSERT_TRUE(op->Advance(region, &response).ok());
  EXPECT_EQ(response.change_peer().type(),
            proto::CHANGE_PEER_TYPE_REMOVE_PEER);
  EXPECT_EQ(response.change_peer().peer().id(), 11U);
}

TEST(ReplicaCheckerTest, BalancedRegionProducesNoOperator) {
  int allocations = 0;
  ReplicaChecker checker(
      3,
      [&allocations](uint64_t* peer_id) {
        ++allocations;
        *peer_id = 99;
        return raftkv::Status::OK();
      });
  const ClusterSnapshot cluster = FourStoreCluster();
  const RegionInfo region = MakeRegion(
      100,
      {MakeVoter(10, 1), MakeVoter(11, 2), MakeVoter(12, 3)},
      10, 1);

  std::unique_ptr<Operator> op =
      std::make_unique<Operator>(MakePlaceholderOperator());
  EXPECT_TRUE(checker.Check(cluster, region, &op).ok());
  EXPECT_EQ(op, nullptr);
  EXPECT_EQ(allocations, 0);
}

TEST(ReplicaCheckerTest, ReportsMissingTargetAndPeerIdFailure) {
  ClusterSnapshot no_target;
  no_target.stores = {
      MakeStore(1, 100), MakeStore(2, 200), MakeStore(3, 300)};
  const RegionInfo region = MakeRegion(
      100,
      {MakeVoter(10, 1), MakeVoter(11, 2), MakeVoter(12, 3)},
      10, 1, {MakeVoter(11, 2)});
  ReplicaChecker unavailable(
      3,
      [](uint64_t* peer_id) {
        *peer_id = 20;
        return raftkv::Status::OK();
      });
  std::unique_ptr<Operator> op;
  EXPECT_EQ(unavailable.Check(no_target, region, &op).code(),
            raftkv::Code::kNotFound);
  EXPECT_EQ(op, nullptr);

  ReplicaChecker id_failure(
      3,
      [](uint64_t*) {
        return raftkv::Status::IOError("id allocation failed");
      });
  const ClusterSnapshot cluster = FourStoreCluster();
  EXPECT_EQ(id_failure.Check(cluster, region, &op).code(),
            raftkv::Code::kIOError);
  EXPECT_EQ(op, nullptr);
}

TEST(ReplicaCheckerTest, ValidatesConfigurationAndRecordsClock) {
  ReplicaChecker invalid(0);
  ClusterSnapshot cluster = FourStoreCluster();
  RegionInfo region = MakeRegion(
      100, {MakeVoter(10, 1), MakeVoter(11, 2)}, 10, 1);
  std::unique_ptr<Operator> op;
  EXPECT_EQ(invalid.Check(cluster, region, &op).code(),
            raftkv::Code::kInvalidArgument);
  EXPECT_EQ(invalid.Check(cluster, region, nullptr).code(),
            raftkv::Code::kInvalidArgument);

  region.meta.set_id(0);
  ReplicaChecker valid(
      3,
      [](uint64_t* peer_id) {
        *peer_id = 20;
        return raftkv::Status::OK();
      });
  EXPECT_EQ(valid.Check(cluster, region, &op).code(),
            raftkv::Code::kInvalidArgument);

  const SteadyTimePoint now =
      SteadyTimePoint{} + std::chrono::milliseconds(1234);
  ReplicaChecker timed(
      3,
      [](uint64_t* peer_id) {
        *peer_id = 20;
        return raftkv::Status::OK();
      },
      [now]() { return now; },
      std::chrono::milliseconds(500));
  region.meta.set_id(100);
  ASSERT_TRUE(timed.Check(cluster, region, &op).ok());
  ASSERT_NE(op, nullptr);
  EXPECT_EQ(op->CreatedAt(), now);
  EXPECT_EQ(op->Deadline(),
            now + std::chrono::milliseconds(500));
}

}  // namespace
}  // namespace raftpd
