#include "raftpd/metadata/routing_table.h"

#include <algorithm>
#include <limits>
#include <set>
#include <tuple>
#include <utility>

namespace raftpd {
namespace {

using PeerIdentity = std::tuple<uint64_t, uint64_t, int>;

bool SameRange(const proto::Region& lhs, const proto::Region& rhs) {
  return lhs.start_key() == rhs.start_key() &&
         lhs.end_key() == rhs.end_key();
}

std::vector<PeerIdentity> PeerIdentities(const proto::Region& region) {
  std::vector<PeerIdentity> peers;
  peers.reserve(region.peers_size());
  for (const proto::Peer& peer : region.peers()) {
    peers.emplace_back(peer.id(), peer.store_id(),
                       static_cast<int>(peer.role()));
  }
  std::sort(peers.begin(), peers.end());
  return peers;
}

bool SamePeers(const proto::Region& lhs, const proto::Region& rhs) {
  return PeerIdentities(lhs) == PeerIdentities(rhs);
}

bool ValidPeers(const proto::Region& region) {
  std::set<uint64_t> peer_ids;
  std::set<uint64_t> store_ids;
  bool has_voter = false;
  for (const proto::Peer& peer : region.peers()) {
    if (peer.id() == 0 || peer.store_id() == 0 ||
        !proto::PeerRole_IsValid(peer.role()) ||
        peer.role() == proto::PEER_ROLE_UNSPECIFIED) {
      return false;
    }
    if (!peer_ids.insert(peer.id()).second ||
        !store_ids.insert(peer.store_id()).second) {
      return false;
    }
    has_voter = has_voter || peer.role() == proto::PEER_ROLE_VOTER;
  }
  return has_voter;
}

bool ValidRegion(const proto::Region& region) {
  if (region.id() == 0 || !ValidPeers(region)) {
    return false;
  }
  return region.end_key().empty() ||
         region.start_key() < region.end_key();
}

bool FindLeaderPeer(const proto::Region& region,
                    const proto::Peer& leader,
                    uint64_t* leader_peer_id) {
  if (leader.id() == 0 || leader.store_id() == 0) {
    return false;
  }
  for (const proto::Peer& peer : region.peers()) {
    if (peer.id() == leader.id()) {
      if (peer.store_id() != leader.store_id() ||
          peer.role() != proto::PEER_ROLE_VOTER) {
        return false;
      }
      *leader_peer_id = peer.id();
      return true;
    }
  }
  return false;
}

bool ValidLeader(const proto::Region& region, uint64_t peer_id,
                 uint64_t store_id) {
  if (peer_id == 0 || store_id == 0) {
    return false;
  }
  for (const proto::Peer& peer : region.peers()) {
    if (peer.id() == peer_id) {
      return peer.store_id() == store_id &&
             peer.role() == proto::PEER_ROLE_VOTER;
    }
  }
  return false;
}

bool FindVoterByStore(const proto::Region& region, uint64_t store_id,
                      uint64_t* peer_id) {
  for (const proto::Peer& peer : region.peers()) {
    if (peer.store_id() == store_id &&
        peer.role() == proto::PEER_ROLE_VOTER) {
      *peer_id = peer.id();
      return true;
    }
  }
  return false;
}

std::set<uint64_t> PeerStores(const proto::Region& region) {
  std::set<uint64_t> stores;
  for (const proto::Peer& peer : region.peers()) {
    stores.insert(peer.store_id());
  }
  return stores;
}

bool SameStoreSet(const proto::Region& lhs, const proto::Region& rhs) {
  return PeerStores(lhs) == PeerStores(rhs);
}

bool PeersDisjoint(const proto::Region& lhs, const proto::Region& rhs) {
  std::set<uint64_t> peer_ids;
  for (const proto::Peer& peer : lhs.peers()) {
    peer_ids.insert(peer.id());
  }
  for (const proto::Peer& peer : rhs.peers()) {
    if (!peer_ids.insert(peer.id()).second) {
      return false;
    }
  }
  return true;
}

enum class EpochRelation {
  kOlder,
  kEqual,
  kNewer,
  kConflict,
};

EpochRelation CompareEpoch(const proto::RegionEpoch& incoming,
                           const proto::RegionEpoch& current) {
  if (incoming.version() == current.version() &&
      incoming.conf_ver() == current.conf_ver()) {
    return EpochRelation::kEqual;
  }
  if (incoming.version() <= current.version() &&
      incoming.conf_ver() <= current.conf_ver()) {
    return EpochRelation::kOlder;
  }
  if (incoming.version() >= current.version() &&
      incoming.conf_ver() >= current.conf_ver()) {
    return EpochRelation::kNewer;
  }
  return EpochRelation::kConflict;
}

RegionInfo BuildRegionInfo(const proto::RegionHeartbeatRequest& req,
                           uint64_t leader_peer_id) {
  RegionInfo info;
  info.meta = req.region();
  info.leader_peer_id = leader_peer_id;
  info.leader_store_id = req.leader().store_id();
  info.approx_size = req.approximate_size_bytes();
  info.read_qps = req.read_qps();
  info.write_qps = req.write_qps();
  info.down_peers.assign(req.down_peers().begin(),
                         req.down_peers().end());
  return info;
}

}  // namespace

bool RoutingTable::EndKeyLess::operator()(
    const std::string& lhs,
    const std::string& rhs) const {
  if (lhs.empty()) {
    return false;
  }
  if (rhs.empty()) {
    return true;
  }
  return lhs < rhs;
}

raftkv::Status RoutingTable::ApplyHeartbeat(
    const proto::RegionHeartbeatRequest& req) {
  if (!req.has_region() || !ValidRegion(req.region())) {
    return raftkv::Status::InvalidArgument("invalid region metadata");
  }
  uint64_t leader_peer_id = 0;
  if (!FindLeaderPeer(req.region(), req.leader(),
                      &leader_peer_id)) {
    return raftkv::Status::InvalidArgument("invalid region leader");
  }

  RegionInfo incoming = BuildRegionInfo(req, leader_peer_id);
  const auto it = regions_.find(req.region().id());
  if (it == regions_.end()) {
    if (!regions_.empty() || !req.region().start_key().empty() ||
        !req.region().end_key().empty()) {
      return raftkv::Status::InvalidArgument(
          "new region must bootstrap the full key space");
    }
    regions_.emplace(req.region().id(), incoming);
    end_key_to_region_id_.emplace(req.region().end_key(),
                                  req.region().id());
    return raftkv::Status::OK();
  }

  if (!SameRange(it->second.meta, req.region())) {
    return raftkv::Status::InvalidArgument(
        "region range change requires split");
  }
  const EpochRelation relation =
      CompareEpoch(req.region().epoch(), it->second.meta.epoch());
  if (relation == EpochRelation::kOlder) {
    return raftkv::Status::InvalidArgument("stale region epoch");
  }
  if (relation == EpochRelation::kConflict) {
    return raftkv::Status::InvalidArgument("conflicting region epoch");
  }
  if (relation == EpochRelation::kEqual &&
      !SamePeers(it->second.meta, req.region())) {
    return raftkv::Status::InvalidArgument(
        "peer change requires a newer epoch");
  }

  // 新 Epoch 只允许更新同一区间，范围变化必须走原子 Split。
  it->second = incoming;
  return raftkv::Status::OK();
}

raftkv::Status RoutingTable::ApplySplit(
    uint64_t source_id,
    const proto::Region& left,
    const proto::Region& right) {
  const auto source_it = regions_.find(source_id);
  if (source_it == regions_.end()) {
    return raftkv::Status::NotFound("source region is not found");
  }
  const RegionInfo source = source_it->second;

  if (left.id() == 0 || right.id() == 0 ||
      left.id() == right.id() || left.id() == source_id ||
      right.id() == source_id ||
      regions_.find(left.id()) != regions_.end() ||
      regions_.find(right.id()) != regions_.end()) {
    return raftkv::Status::InvalidArgument(
        "split region ids are invalid");
  }
  if (!ValidRegion(left) || !ValidRegion(right)) {
    return raftkv::Status::InvalidArgument(
        "invalid split region metadata");
  }
  if (left.start_key() != source.meta.start_key() ||
      right.end_key() != source.meta.end_key() ||
      left.end_key().empty() ||
      right.start_key() != left.end_key()) {
    return raftkv::Status::InvalidArgument(
        "split ranges are not contiguous");
  }
  if (source.meta.epoch().version() ==
      std::numeric_limits<uint64_t>::max()) {
    return raftkv::Status::InvalidArgument("region version overflow");
  }
  const uint64_t child_version =
      source.meta.epoch().version() + 1;
  if (left.epoch().version() != child_version ||
      right.epoch().version() != child_version ||
      left.epoch().conf_ver() !=
          source.meta.epoch().conf_ver() ||
      right.epoch().conf_ver() !=
          source.meta.epoch().conf_ver()) {
    return raftkv::Status::InvalidArgument(
        "split region epoch is invalid");
  }
  if (!SameStoreSet(source.meta, left) ||
      !SameStoreSet(source.meta, right) ||
      !PeersDisjoint(left, right)) {
    return raftkv::Status::InvalidArgument(
        "split region peers are invalid");
  }

  uint64_t left_leader_id = 0;
  uint64_t right_leader_id = 0;
  if (!FindVoterByStore(left, source.leader_store_id,
                        &left_leader_id) ||
      !FindVoterByStore(right, source.leader_store_id,
                        &right_leader_id)) {
    return raftkv::Status::InvalidArgument(
        "split region leader store is missing");
  }

  RegionInfo left_info;
  left_info.meta = left;
  left_info.leader_peer_id = left_leader_id;
  left_info.leader_store_id = source.leader_store_id;

  RegionInfo right_info;
  right_info.meta = right;
  right_info.leader_peer_id = right_leader_id;
  right_info.leader_store_id = source.leader_store_id;

  // 全部校验通过后再替换，避免失败时留下半成品索引。
  end_key_to_region_id_.erase(source.meta.end_key());
  regions_.erase(source_id);
  regions_.emplace(left.id(), left_info);
  regions_.emplace(right.id(), right_info);
  end_key_to_region_id_.emplace(left.end_key(), left.id());
  end_key_to_region_id_.emplace(right.end_key(), right.id());
  return raftkv::Status::OK();
}

raftkv::Status RoutingTable::LoadRegions(
    std::vector<RegionInfo> regions) {
  std::sort(regions.begin(), regions.end(),
            [](const RegionInfo& lhs, const RegionInfo& rhs) {
              return lhs.meta.start_key() <
                     rhs.meta.start_key();
            });

  std::map<std::string, uint64_t, EndKeyLess> loaded_index;
  std::unordered_map<uint64_t, RegionInfo> loaded_regions;
  loaded_regions.reserve(regions.size());
  bool first = true;
  std::string previous_end;
  for (RegionInfo& info : regions) {
    if (!ValidRegion(info.meta) ||
        !ValidLeader(info.meta, info.leader_peer_id,
                     info.leader_store_id)) {
      return raftkv::Status::InvalidArgument(
          "invalid region in snapshot");
    }
    if (first) {
      if (!info.meta.start_key().empty()) {
        return raftkv::Status::InvalidArgument(
            "region snapshot must start at the key space beginning");
      }
      first = false;
    } else if (info.meta.start_key() != previous_end) {
      return raftkv::Status::InvalidArgument(
          "region snapshot has a gap or overlap");
    }
    previous_end = info.meta.end_key();

    const uint64_t region_id = info.meta.id();
    const std::string end_key = info.meta.end_key();
    if (!loaded_regions
             .emplace(region_id, std::move(info))
             .second) {
      return raftkv::Status::InvalidArgument(
          "duplicate region id in snapshot");
    }
    if (!loaded_index.emplace(end_key, region_id).second) {
      return raftkv::Status::InvalidArgument(
          "duplicate region end key in snapshot");
    }
  }
  if (!regions.empty() && !previous_end.empty()) {
    return raftkv::Status::InvalidArgument(
        "region snapshot must cover the key space end");
  }

  // 完整覆盖校验通过后一次性发布新索引。
  end_key_to_region_id_.swap(loaded_index);
  regions_.swap(loaded_regions);
  return raftkv::Status::OK();
}

raftkv::Status RoutingTable::LocateKey(
    std::string_view key,
    RegionInfo* out) const {
  if (out == nullptr) {
    return raftkv::Status::InvalidArgument("region output is null");
  }

  const std::string key_copy(key);
  auto index_it = key_copy.empty()
                      ? end_key_to_region_id_.begin()
                      : end_key_to_region_id_.lower_bound(key_copy);
  if (!key_copy.empty() &&
      index_it != end_key_to_region_id_.end() &&
      !index_it->first.empty() && index_it->first == key_copy) {
    ++index_it;
  }
  if (index_it == end_key_to_region_id_.end()) {
    return raftkv::Status::NotFound("key is not covered by any region");
  }
  const auto region_it = regions_.find(index_it->second);
  if (region_it == regions_.end() ||
      key < std::string_view(region_it->second.meta.start_key())) {
    return raftkv::Status::NotFound("key is not covered by any region");
  }

  *out = region_it->second;
  return raftkv::Status::OK();
}

raftkv::Status RoutingTable::ScanRegions(
    std::string_view start_key,
    std::string_view end_key,
    size_t limit,
    std::vector<RegionInfo>* out) const {
  if (out == nullptr) {
    return raftkv::Status::InvalidArgument("scan output is null");
  }
  out->clear();
  if (limit == 0) {
    return raftkv::Status::InvalidArgument(
        "scan limit must be positive");
  }

  const std::string start(start_key);
  const std::string end(end_key);
  if (!end.empty() && start >= end) {
    return raftkv::Status::InvalidArgument("invalid scan range");
  }

  auto index_it = start.empty()
                      ? end_key_to_region_id_.begin()
                      : end_key_to_region_id_.lower_bound(start);
  if (!start.empty() &&
      index_it != end_key_to_region_id_.end() &&
      !index_it->first.empty() && index_it->first == start) {
    ++index_it;
  }
  if (index_it == end_key_to_region_id_.end()) {
    return raftkv::Status::NotFound(
        "scan start is outside all regions");
  }
  const auto first_it = regions_.find(index_it->second);
  if (first_it == regions_.end() ||
      first_it->second.meta.start_key() > start) {
    return raftkv::Status::NotFound(
        "scan start is outside all regions");
  }

  while (index_it != end_key_to_region_id_.end() &&
         out->size() < limit) {
    const auto region_it = regions_.find(index_it->second);
    if (region_it == regions_.end()) {
      return raftkv::Status::Corruption(
          "region index is inconsistent");
    }
    if (!end.empty() &&
        region_it->second.meta.start_key() >= end) {
      break;
    }
    out->push_back(region_it->second);
    ++index_it;
  }
  return raftkv::Status::OK();
}

}  // namespace raftpd
