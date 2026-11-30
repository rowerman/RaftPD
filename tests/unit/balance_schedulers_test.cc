#include "raftpd/schedule/balance_schedulers.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "raftpd/metadata/cluster_info.h"
#include "raftpd/metadata/routing_table.h"
#include "raftpd/schedule/operator.h"
#include "raftkv/common/status.h"

namespace raftpd {
namespace {

StoreInfo MakeStore(uint64_t store_id) {
  StoreInfo store;
  store.meta.set_id(store_id);
  store.meta.set_state(proto::STORE_STATE_UP);
  store.meta.set_available_bytes(1000);
  return store;
}

RegionInfo MakeRegion(
    uint64_t region_id, const std::vector<uint64_t>& peer_stores,
    uint64_t leader_store_id) {
  RegionInfo region;
  region.meta.set_id(region_id);
  region.meta.set_start_key(std::to_string(region_id));
  region.meta.set_end_key(std::to_string(region_id + 1));
  for (uint64_t store_id : peer_stores) {
    proto::Peer* peer = region.meta.add_peers();
    peer->set_id(region_id * 10 + store_id);
    peer->set_store_id(store_id);
    peer->set_role(proto::PEER_ROLE_VOTER);
    if (store_id == leader_store_id) {
      region.leader_peer_id = peer->id();
      region.leader_store_id = store_id;
    }
  }
  return region;
}

RegionInfo* FindRegion(ClusterSnapshot* cluster, uint64_t region_id) {
  for (RegionInfo& region : cluster->regions) {
    if (region.meta.id() == region_id) {
      return &region;
    }
  }
  return nullptr;
}

std::vector<uint32_t> CountLeaders(
    const ClusterSnapshot& cluster) {
  std::vector<uint32_t> counts(4, 0);
  for (const RegionInfo& region : cluster.regions) {
    if (region.leader_store_id >= 1 &&
        region.leader_store_id <= 3) {
      ++counts[region.leader_store_id];
    }
  }
  return counts;
}

std::vector<uint32_t> CountRegionPeers(
    const ClusterSnapshot& cluster) {
  std::vector<uint32_t> counts(4, 0);
  for (const RegionInfo& region : cluster.regions) {
    for (const proto::Peer& peer : region.meta.peers()) {
      if (peer.store_id() >= 1 && peer.store_id() <= 3) {
        ++counts[peer.store_id()];
      }
    }
  }
  return counts;
}

void RemovePeer(RegionInfo* region, uint64_t peer_id) {
  auto* peers = region->meta.mutable_peers();
  for (int i = 0; i < peers->size(); ++i) {
    if (peers->Get(i).id() == peer_id) {
      peers->DeleteSubrange(i, 1);
      return;
    }
  }
}

Operator MakePlaceholderOperator() {
  std::vector<std::unique_ptr<OperatorStep>> steps;
  steps.push_back(std::make_unique<TransferLeaderStep>(1, 1));
  return Operator(
      OperatorKind::kBalanceLeader, 1, std::move(steps),
      SteadyTimePoint{}, std::chrono::milliseconds(100));
}

TEST(BalanceSchedulersTest, LeaderSchedulerBalancesAllStores) {
  ClusterSnapshot cluster;
  cluster.stores = {MakeStore(1), MakeStore(2), MakeStore(3)};
  for (uint64_t region_id = 1; region_id <= 12; ++region_id) {
    cluster.regions.push_back(
        MakeRegion(region_id, {1, 2, 3}, 1));
  }
  const SteadyTimePoint now = SteadyTimePoint{};
  BalanceLeaderScheduler scheduler(
      1, [now]() { return now; },
      std::chrono::milliseconds(30000));

  int moves = 0;
  for (int round = 0; round < 100; ++round) {
    std::unique_ptr<Operator> op;
    ASSERT_TRUE(scheduler.Schedule(cluster, &op).ok());
    if (op == nullptr) {
      break;
    }
    EXPECT_EQ(op->Kind(), OperatorKind::kBalanceLeader);
    EXPECT_EQ(op->CreatedAt(), now);
    RegionInfo* region = FindRegion(&cluster, op->RegionId());
    ASSERT_NE(region, nullptr);
    proto::RegionHeartbeatResponse response;
    ASSERT_TRUE(op->Advance(*region, &response).ok());
    ASSERT_EQ(response.schedule_cmd_case(),
              proto::RegionHeartbeatResponse::kTransferLeader);
    region->leader_peer_id =
        response.transfer_leader().target_peer_id();
    region->leader_store_id =
        response.transfer_leader().target_store_id();
    ASSERT_TRUE(op->Advance(*region, &response).ok());
    EXPECT_TRUE(op->IsFinished());
    ++moves;
  }

  const std::vector<uint32_t> leaders = CountLeaders(cluster);
  EXPECT_EQ(leaders[1], 4U);
  EXPECT_EQ(leaders[2], 4U);
  EXPECT_EQ(leaders[3], 4U);
  EXPECT_GT(moves, 0);
}

TEST(BalanceSchedulersTest, RegionSchedulerBalancesOneHundredRegions) {
  ClusterSnapshot cluster;
  cluster.stores = {MakeStore(1), MakeStore(2), MakeStore(3)};
  for (uint64_t region_id = 1; region_id <= 100; ++region_id) {
    cluster.regions.push_back(MakeRegion(region_id, {1}, 1));
  }

  uint64_t next_peer_id = 10000;
  BalanceRegionScheduler scheduler(
      1,
      [&next_peer_id](uint64_t* peer_id) {
        *peer_id = next_peer_id++;
        return raftkv::Status::OK();
      },
      []() { return SteadyTimePoint{}; },
      std::chrono::milliseconds(30000));

  int moves = 0;
  for (int round = 0; round < 200; ++round) {
    std::unique_ptr<Operator> op;
    ASSERT_TRUE(scheduler.Schedule(cluster, &op).ok());
    if (op == nullptr) {
      break;
    }
    EXPECT_EQ(op->Kind(), OperatorKind::kBalanceRegion);
    RegionInfo* region = FindRegion(&cluster, op->RegionId());
    ASSERT_NE(region, nullptr);

    proto::RegionHeartbeatResponse response;
    ASSERT_TRUE(op->Advance(*region, &response).ok());
    ASSERT_EQ(response.change_peer().type(),
              proto::CHANGE_PEER_TYPE_ADD_LEARNER);
    const uint64_t new_peer_id = response.change_peer().peer().id();
    const uint64_t target_store_id =
        response.change_peer().peer().store_id();
    proto::Peer* new_peer = region->meta.add_peers();
    new_peer->set_id(new_peer_id);
    new_peer->set_store_id(target_store_id);
    new_peer->set_role(proto::PEER_ROLE_LEARNER);

    ASSERT_TRUE(op->Advance(*region, &response).ok());
    ASSERT_EQ(response.change_peer().type(),
              proto::CHANGE_PEER_TYPE_PROMOTE_LEARNER);
    new_peer->set_role(proto::PEER_ROLE_VOTER);

    ASSERT_TRUE(op->Advance(*region, &response).ok());
    ASSERT_EQ(response.schedule_cmd_case(),
              proto::RegionHeartbeatResponse::kTransferLeader);
    region->leader_peer_id =
        response.transfer_leader().target_peer_id();
    region->leader_store_id =
        response.transfer_leader().target_store_id();

    ASSERT_TRUE(op->Advance(*region, &response).ok());
    ASSERT_EQ(response.change_peer().type(),
              proto::CHANGE_PEER_TYPE_REMOVE_PEER);
    RemovePeer(region, response.change_peer().peer().id());
    ASSERT_TRUE(op->Advance(*region, &response).ok());
    EXPECT_TRUE(op->IsFinished());
    ++moves;
  }

  const std::vector<uint32_t> loads = CountRegionPeers(cluster);
  EXPECT_EQ(loads[1] + loads[2] + loads[3], 100U);
  EXPECT_LE(
      *std::max_element(loads.begin() + 1, loads.end()) -
          *std::min_element(loads.begin() + 1, loads.end()),
      1U);
  EXPECT_GT(moves, 0);
}

TEST(BalanceSchedulersTest, BalancedClusterProducesNoOperator) {
  ClusterSnapshot cluster;
  cluster.stores = {MakeStore(1), MakeStore(2), MakeStore(3)};
  for (uint64_t region_id = 1; region_id <= 6; ++region_id) {
    const uint64_t leader_store =
        static_cast<uint64_t>((region_id % 3) + 1);
    cluster.regions.push_back(
        MakeRegion(region_id, {1, 2, 3}, leader_store));
  }

  int allocations = 0;
  BalanceLeaderScheduler leader;
  BalanceRegionScheduler region(
      1,
      [&allocations](uint64_t* peer_id) {
        ++allocations;
        *peer_id = 99;
        return raftkv::Status::OK();
      });
  std::unique_ptr<Operator> op =
      std::make_unique<Operator>(MakePlaceholderOperator());
  ASSERT_TRUE(leader.Schedule(cluster, &op).ok());
  EXPECT_EQ(op, nullptr);
  op = std::make_unique<Operator>(MakePlaceholderOperator());
  ASSERT_TRUE(region.Schedule(cluster, &op).ok());
  EXPECT_EQ(op, nullptr);
  EXPECT_EQ(allocations, 0);
}

TEST(BalanceSchedulersTest, ReportsAllocationAndArgumentFailures) {
  ClusterSnapshot cluster;
  cluster.stores = {MakeStore(1), MakeStore(2), MakeStore(3)};
  cluster.regions.push_back(MakeRegion(1, {1}, 1));

  BalanceLeaderScheduler leader_invalid(
      1, BalanceLeaderScheduler::Clock(),
      std::chrono::milliseconds(0));
  std::unique_ptr<Operator> op;
  EXPECT_EQ(leader_invalid.Schedule(cluster, &op).code(),
            raftkv::Code::kInvalidArgument);
  BalanceLeaderScheduler leader;
  EXPECT_EQ(leader.Schedule(cluster, nullptr).code(),
            raftkv::Code::kInvalidArgument);

  BalanceRegionScheduler missing_allocator(0);
  EXPECT_EQ(missing_allocator.Schedule(cluster, &op).code(),
            raftkv::Code::kInvalidArgument);
  EXPECT_EQ(op, nullptr);

  BalanceRegionScheduler failed_allocator(
      0,
      [](uint64_t*) {
        return raftkv::Status::IOError("allocation failed");
      });
  EXPECT_EQ(failed_allocator.Schedule(cluster, &op).code(),
            raftkv::Code::kIOError);
  EXPECT_EQ(op, nullptr);
}

}  // namespace
}  // namespace raftpd
