#include "raftpd/schedule/replica_checker.h"

#include <limits>
#include <utility>
#include <vector>

#include "raftpd/metadata/cluster_info.h"
#include "raftpd/metadata/routing_table.h"
#include "raftpd/schedule/operator.h"

namespace raftpd {
namespace {

const proto::Peer* FindPeerOnStore(
    const RegionInfo& region,
    uint64_t store_id) {
  for (const proto::Peer& peer : region.meta.peers()) {
    if (peer.store_id() == store_id) {
      return &peer;
    }
  }
  return nullptr;
}

bool IsDownPeer(
    const RegionInfo& region,
    const proto::Peer& peer) {
  for (const proto::Peer& down : region.down_peers) {
    if (down.id() == peer.id() &&
        down.store_id() == peer.store_id()) {
      return true;
    }
  }
  return false;
}

const proto::Peer* FindDownPeer(
    const RegionInfo& region) {
  for (const proto::Peer& peer : region.meta.peers()) {
    if (IsDownPeer(region, peer)) {
      return &peer;
    }
  }
  return nullptr;
}

uint32_t CountVoters(const RegionInfo& region) {
  uint32_t count = 0;
  for (const proto::Peer& peer : region.meta.peers()) {
    if (peer.role() == proto::PEER_ROLE_VOTER) {
      ++count;
    }
  }
  return count;
}

const StoreInfo* FindStore(
    const ClusterSnapshot& cluster,
    uint64_t store_id) {
  for (const StoreInfo& store : cluster.stores) {
    if (store.meta.id() == store_id) {
      return &store;
    }
  }
  return nullptr;
}

bool BetterTarget(
    const StoreInfo& candidate,
    const StoreInfo& current) {
  if (candidate.meta.available_bytes() !=
      current.meta.available_bytes()) {
    return candidate.meta.available_bytes() >
           current.meta.available_bytes();
  }
  if (candidate.region_count != current.region_count) {
    return candidate.region_count <
           current.region_count;
  }
  return candidate.meta.id() < current.meta.id();
}

const StoreInfo* SelectTargetStore(
    const ClusterSnapshot& cluster,
    const RegionInfo& region) {
  const StoreInfo* best = nullptr;
  for (const StoreInfo& store : cluster.stores) {
    if (FindPeerOnStore(region, store.meta.id()) != nullptr) {
      continue;
    }
    if (best == nullptr || BetterTarget(store, *best)) {
      best = &store;
    }
  }
  return best;
}

const proto::Peer* SelectExcessVoter(
    const ClusterSnapshot& cluster,
    const RegionInfo& region) {
  const proto::Peer* best = nullptr;
  uint64_t best_available =
      std::numeric_limits<uint64_t>::max();
  uint32_t best_regions =
      std::numeric_limits<uint32_t>::max();

  for (const proto::Peer& peer : region.meta.peers()) {
    if (peer.role() != proto::PEER_ROLE_VOTER ||
        (peer.id() == region.leader_peer_id &&
         peer.store_id() == region.leader_store_id)) {
      continue;
    }
    const StoreInfo* store =
        FindStore(cluster, peer.store_id());
    const uint64_t available =
        store == nullptr
            ? 0
            : store->meta.available_bytes();
    const uint32_t region_count =
        store == nullptr ? 0 : store->region_count;
    if (best == nullptr ||
        available < best_available ||
        (available == best_available &&
         region_count < best_regions) ||
        (available == best_available &&
         region_count == best_regions &&
         peer.id() < best->id())) {
      best = &peer;
      best_available = available;
      best_regions = region_count;
    }
  }
  return best;
}

const proto::Peer* SelectTransferTarget(
    const ClusterSnapshot& cluster,
    const RegionInfo& region,
    const proto::Peer& excluded) {
  const proto::Peer* best = nullptr;
  uint64_t best_available = 0;
  for (const proto::Peer& peer : region.meta.peers()) {
    if (peer.role() != proto::PEER_ROLE_VOTER ||
        (peer.id() == excluded.id() &&
         peer.store_id() == excluded.store_id()) ||
        IsDownPeer(region, peer)) {
      continue;
    }
    const StoreInfo* store =
        FindStore(cluster, peer.store_id());
    const uint64_t available =
        store == nullptr
            ? 0
            : store->meta.available_bytes();
    if (best == nullptr || available > best_available ||
        (available == best_available &&
         peer.id() < best->id())) {
      best = &peer;
      best_available = available;
    }
  }
  return best;
}

}  // namespace

ReplicaChecker::ReplicaChecker(
    size_t max_replicas,
    PeerIdAllocator allocate_peer_id,
    Clock clock,
    std::chrono::milliseconds operator_timeout)
    : max_replicas_(max_replicas),
      allocate_peer_id_(std::move(allocate_peer_id)),
      clock_(std::move(clock)),
      operator_timeout_(operator_timeout) {}

raftkv::Status ReplicaChecker::Check(
    const ClusterSnapshot& cluster,
    const RegionInfo& region,
    std::unique_ptr<Operator>* out) const {
  if (out == nullptr) {
    return raftkv::Status::InvalidArgument(
        "replica checker output is null");
  }
  out->reset();
  if (max_replicas_ == 0 || region.meta.id() == 0 ||
      operator_timeout_ <= std::chrono::milliseconds(0)) {
    return raftkv::Status::InvalidArgument(
        "replica checker configuration is invalid");
  }

  const SteadyTimePoint now =
      clock_ ? clock_() : std::chrono::steady_clock::now();
  const uint32_t voter_count = CountVoters(region);
  const proto::Peer* down = FindDownPeer(region);

  if (down != nullptr &&
      !(down->role() == proto::PEER_ROLE_VOTER &&
        voter_count <= max_replicas_)) {
    std::vector<std::unique_ptr<OperatorStep>> steps;
    if (down->id() == region.leader_peer_id &&
        down->store_id() == region.leader_store_id) {
      const proto::Peer* transfer =
          SelectTransferTarget(cluster, region, *down);
      if (transfer == nullptr) {
        return raftkv::Status::NotFound(
            "no healthy transfer target for down leader");
      }
      steps.push_back(std::make_unique<TransferLeaderStep>(
          transfer->id(), transfer->store_id()));
    }
    steps.push_back(std::make_unique<RemovePeerStep>(
        down->id(), down->store_id()));
    *out = std::make_unique<Operator>(
        OperatorKind::kReplica, region.meta.id(),
        std::move(steps), now, operator_timeout_);
    return raftkv::Status::OK();
  }

  if (down != nullptr &&
      down->role() == proto::PEER_ROLE_VOTER &&
      voter_count > max_replicas_) {
    std::vector<std::unique_ptr<OperatorStep>> steps;
    if (down->id() == region.leader_peer_id &&
        down->store_id() == region.leader_store_id) {
      const proto::Peer* transfer =
          SelectTransferTarget(cluster, region, *down);
      if (transfer == nullptr) {
        return raftkv::Status::NotFound(
            "no healthy transfer target for down leader");
      }
      steps.push_back(std::make_unique<TransferLeaderStep>(
          transfer->id(), transfer->store_id()));
    }
    steps.push_back(std::make_unique<RemovePeerStep>(
        down->id(), down->store_id()));
    *out = std::make_unique<Operator>(
        OperatorKind::kReplica, region.meta.id(),
        std::move(steps), now, operator_timeout_);
    return raftkv::Status::OK();
  }

  const bool needs_replica =
      down != nullptr || voter_count < max_replicas_;
  if (needs_replica) {
    const StoreInfo* target =
        SelectTargetStore(cluster, region);
    if (target == nullptr) {
      return raftkv::Status::NotFound(
          "no store can receive the replacement peer");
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
        peer_id, target->meta.id()));
    steps.push_back(std::make_unique<PromoteLearnerStep>(
        peer_id, target->meta.id()));
    if (down != nullptr) {
      if (down->id() == region.leader_peer_id &&
          down->store_id() == region.leader_store_id) {
        steps.push_back(std::make_unique<TransferLeaderStep>(
            peer_id, target->meta.id()));
      }
      steps.push_back(std::make_unique<RemovePeerStep>(
          down->id(), down->store_id()));
    }
    *out = std::make_unique<Operator>(
        OperatorKind::kReplica, region.meta.id(),
        std::move(steps), now, operator_timeout_);
    return raftkv::Status::OK();
  }

  if (voter_count > max_replicas_) {
    const proto::Peer* excess =
        SelectExcessVoter(cluster, region);
    if (excess == nullptr) {
      return raftkv::Status::NotFound(
          "no safe non-leader voter can be removed");
    }
    std::vector<std::unique_ptr<OperatorStep>> steps;
    steps.push_back(std::make_unique<RemovePeerStep>(
        excess->id(), excess->store_id()));
    *out = std::make_unique<Operator>(
        OperatorKind::kReplica, region.meta.id(),
        std::move(steps), now, operator_timeout_);
  }
  return raftkv::Status::OK();
}

size_t ReplicaChecker::MaxReplicas() const {
  return max_replicas_;
}

}  // namespace raftpd
