#include "raftpd/schedule/balance_schedulers.h"

#include <utility>
#include <vector>

#include "raftpd/metadata/cluster_info.h"
#include "raftpd/metadata/routing_table.h"
#include "raftpd/schedule/operator.h"

namespace raftpd {
namespace {

struct StoreLoad {
  uint64_t store_id;
  size_t count;
};

bool FindExtremes(
    const std::vector<StoreLoad>& loads,
    size_t tolerance,
    StoreLoad* high,
    StoreLoad* low) {
  if (loads.empty()) {
    return false;
  }
  *high = loads.front();
  *low = loads.front();
  for (const StoreLoad& load : loads) {
    if (load.count > high->count ||
        (load.count == high->count &&
         load.store_id < high->store_id)) {
      *high = load;
    }
    if (load.count < low->count ||
        (load.count == low->count &&
         load.store_id < low->store_id)) {
      *low = load;
    }
  }
  return high->count - low->count > tolerance;
}

std::vector<StoreLoad> ComputeLeaderLoads(
    const ClusterSnapshot& cluster) {
  std::vector<StoreLoad> loads;
  loads.reserve(cluster.stores.size());
  for (const StoreInfo& store : cluster.stores) {
    loads.push_back({store.meta.id(), 0});
  }
  for (const RegionInfo& region : cluster.regions) {
    for (StoreLoad& load : loads) {
      if (load.store_id == region.leader_store_id) {
        ++load.count;
        break;
      }
    }
  }
  return loads;
}

std::vector<StoreLoad> ComputeRegionLoads(
    const ClusterSnapshot& cluster) {
  std::vector<StoreLoad> loads;
  loads.reserve(cluster.stores.size());
  for (const StoreInfo& store : cluster.stores) {
    loads.push_back({store.meta.id(), 0});
  }
  for (const RegionInfo& region : cluster.regions) {
    for (const proto::Peer& peer : region.meta.peers()) {
      for (StoreLoad& load : loads) {
        if (load.store_id == peer.store_id()) {
          ++load.count;
          break;
        }
      }
    }
  }
  return loads;
}

bool HasPeerOnStore(
    const RegionInfo& region, uint64_t store_id) {
  for (const proto::Peer& peer : region.meta.peers()) {
    if (peer.store_id() == store_id) {
      return true;
    }
  }
  return false;
}

const proto::Peer* FindVoterOnStore(
    const RegionInfo& region, uint64_t store_id) {
  for (const proto::Peer& peer : region.meta.peers()) {
    if (peer.store_id() == store_id &&
        peer.role() == proto::PEER_ROLE_VOTER) {
      return &peer;
    }
  }
  return nullptr;
}

const RegionInfo* FindLeaderTransferRegion(
    const ClusterSnapshot& cluster,
    uint64_t source_store_id,
    uint64_t target_store_id) {
  const RegionInfo* best = nullptr;
  for (const RegionInfo& region : cluster.regions) {
    if (region.leader_store_id != source_store_id ||
        FindVoterOnStore(region, target_store_id) == nullptr) {
      continue;
    }
    if (best == nullptr || region.meta.id() < best->meta.id()) {
      best = &region;
    }
  }
  return best;
}

const RegionInfo* FindRegionMoveRegion(
    const ClusterSnapshot& cluster,
    uint64_t source_store_id,
    uint64_t target_store_id,
    const proto::Peer** source_peer) {
  const RegionInfo* best = nullptr;
  const proto::Peer* best_peer = nullptr;
  for (const RegionInfo& region : cluster.regions) {
    const proto::Peer* source =
        FindVoterOnStore(region, source_store_id);
    if (source == nullptr ||
        HasPeerOnStore(region, target_store_id)) {
      continue;
    }
    if (best == nullptr || region.meta.id() < best->meta.id()) {
      best = &region;
      best_peer = source;
    }
  }
  *source_peer = best_peer;
  return best;
}

}  // namespace

BalanceLeaderScheduler::BalanceLeaderScheduler(
    size_t tolerance,
    Clock clock,
    std::chrono::milliseconds operator_timeout)
    : tolerance_(tolerance),
      clock_(std::move(clock)),
      operator_timeout_(operator_timeout) {}

raftkv::Status BalanceLeaderScheduler::Schedule(
    const ClusterSnapshot& cluster,
    std::unique_ptr<Operator>* out) const {
  if (out == nullptr) {
    return raftkv::Status::InvalidArgument(
        "leader scheduler output is null");
  }
  out->reset();
  if (operator_timeout_ <= std::chrono::milliseconds(0)) {
    return raftkv::Status::InvalidArgument(
        "leader scheduler timeout is invalid");
  }

  StoreLoad high{};
  StoreLoad low{};
  if (!FindExtremes(
          ComputeLeaderLoads(cluster), tolerance_, &high, &low)) {
    return raftkv::Status::OK();
  }
  const RegionInfo* region =
      FindLeaderTransferRegion(cluster, high.store_id, low.store_id);
  if (region == nullptr) {
    return raftkv::Status::OK();
  }
  const proto::Peer* target =
      FindVoterOnStore(*region, low.store_id);

  std::vector<std::unique_ptr<OperatorStep>> steps;
  steps.push_back(std::make_unique<TransferLeaderStep>(
      target->id(), target->store_id()));
  const SteadyTimePoint now =
      clock_ ? clock_() : std::chrono::steady_clock::now();
  *out = std::make_unique<Operator>(
      OperatorKind::kBalanceLeader, region->meta.id(),
      std::move(steps), now, operator_timeout_);
  return raftkv::Status::OK();
}

size_t BalanceLeaderScheduler::Tolerance() const {
  return tolerance_;
}

BalanceRegionScheduler::BalanceRegionScheduler(
    size_t tolerance,
    PeerIdAllocator allocate_peer_id,
    Clock clock,
    std::chrono::milliseconds operator_timeout)
    : tolerance_(tolerance),
      allocate_peer_id_(std::move(allocate_peer_id)),
      clock_(std::move(clock)),
      operator_timeout_(operator_timeout) {}

raftkv::Status BalanceRegionScheduler::Schedule(
    const ClusterSnapshot& cluster,
    std::unique_ptr<Operator>* out) const {
  if (out == nullptr) {
    return raftkv::Status::InvalidArgument(
        "region scheduler output is null");
  }
  out->reset();
  if (operator_timeout_ <= std::chrono::milliseconds(0)) {
    return raftkv::Status::InvalidArgument(
        "region scheduler timeout is invalid");
  }

  StoreLoad high{};
  StoreLoad low{};
  if (!FindExtremes(
          ComputeRegionLoads(cluster), tolerance_, &high, &low)) {
    return raftkv::Status::OK();
  }
  const proto::Peer* source = nullptr;
  const RegionInfo* region = FindRegionMoveRegion(
      cluster, high.store_id, low.store_id, &source);
  if (region == nullptr) {
    return raftkv::Status::OK();
  }
  if (!allocate_peer_id_) {
    return raftkv::Status::InvalidArgument(
        "peer id allocator is not configured");
  }

  uint64_t peer_id = 0;
  const raftkv::Status status =
      allocate_peer_id_(&peer_id);
  if (!status.ok()) {
    return status;
  }
  if (peer_id == 0) {
    return raftkv::Status::Corruption(
        "peer id allocator returned zero");
  }

  std::vector<std::unique_ptr<OperatorStep>> steps;
  steps.push_back(std::make_unique<AddLearnerStep>(
      peer_id, low.store_id));
  steps.push_back(std::make_unique<PromoteLearnerStep>(
      peer_id, low.store_id));
  if (source->id() == region->leader_peer_id &&
      source->store_id() == region->leader_store_id) {
    steps.push_back(std::make_unique<TransferLeaderStep>(
        peer_id, low.store_id));
  }
  steps.push_back(std::make_unique<RemovePeerStep>(
      source->id(), source->store_id()));

  const SteadyTimePoint now =
      clock_ ? clock_() : std::chrono::steady_clock::now();
  *out = std::make_unique<Operator>(
      OperatorKind::kBalanceRegion, region->meta.id(),
      std::move(steps), now, operator_timeout_);
  return raftkv::Status::OK();
}

size_t BalanceRegionScheduler::Tolerance() const {
  return tolerance_;
}

}  // namespace raftpd
