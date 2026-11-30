#include "raftpd/schedule/operator.h"

#include <utility>

#include "raftpd/metadata/routing_table.h"

namespace raftpd {
namespace {

const proto::Peer* FindPeer(
    const RegionInfo& region, uint64_t peer_id, uint64_t store_id) {
  for (const proto::Peer& peer : region.meta.peers()) {
    if (peer.id() == peer_id && peer.store_id() == store_id) {
      return &peer;
    }
  }
  return nullptr;
}

const proto::Peer* FindPeerOnStore(
    const RegionInfo& region, uint64_t store_id) {
  for (const proto::Peer& peer : region.meta.peers()) {
    if (peer.store_id() == store_id) {
      return &peer;
    }
  }
  return nullptr;
}

bool IsPeerDown(const RegionInfo& region,
                const proto::Peer& peer) {
  for (const proto::Peer& down_peer : region.down_peers) {
    if (down_peer.id() == peer.id() &&
        down_peer.store_id() == peer.store_id()) {
      return true;
    }
  }
  return false;
}

bool ContainsKey(const proto::Region& region,
                 const std::string& key) {
  if (!region.start_key().empty() &&
      key < region.start_key()) {
    return false;
  }
  if (!region.end_key().empty() &&
      key >= region.end_key()) {
    return false;
  }
  return true;
}

}  // namespace

AddLearnerStep::AddLearnerStep(
    uint64_t peer_id, uint64_t store_id)
    : peer_id_(peer_id), store_id_(store_id) {}

bool AddLearnerStep::IsFinished(
    const RegionInfo& region) const {
  return FindPeerOnStore(region, store_id_) != nullptr;
}

raftkv::Status AddLearnerStep::BuildCommand(
    const RegionInfo&,
    proto::RegionHeartbeatResponse* response) const {
  if (peer_id_ == 0 || store_id_ == 0) {
    return raftkv::Status::InvalidArgument(
        "add learner peer identifiers are invalid");
  }
  proto::ChangePeerCmd* command =
      response->mutable_change_peer();
  command->set_type(
      proto::CHANGE_PEER_TYPE_ADD_LEARNER);
  command->mutable_peer()->set_id(peer_id_);
  command->mutable_peer()->set_store_id(store_id_);
  command->mutable_peer()->set_role(proto::PEER_ROLE_LEARNER);
  return raftkv::Status::OK();
}

PromoteLearnerStep::PromoteLearnerStep(
    uint64_t peer_id, uint64_t store_id)
    : peer_id_(peer_id), store_id_(store_id) {}

bool PromoteLearnerStep::IsFinished(
    const RegionInfo& region) const {
  const proto::Peer* peer =
      FindPeer(region, peer_id_, store_id_);
  return peer != nullptr &&
         peer->role() == proto::PEER_ROLE_VOTER;
}

raftkv::Status PromoteLearnerStep::BuildCommand(
    const RegionInfo& region,
    proto::RegionHeartbeatResponse* response) const {
  if (peer_id_ == 0 || store_id_ == 0) {
    return raftkv::Status::InvalidArgument(
        "promote learner peer identifiers are invalid");
  }
  if (FindPeer(region, peer_id_, store_id_) == nullptr) {
    return raftkv::Status::NotFound(
        "promote learner target is missing");
  }
  proto::ChangePeerCmd* command =
      response->mutable_change_peer();
  command->set_type(
      proto::CHANGE_PEER_TYPE_PROMOTE_LEARNER);
  command->mutable_peer()->set_id(peer_id_);
  command->mutable_peer()->set_store_id(store_id_);
  command->mutable_peer()->set_role(proto::PEER_ROLE_VOTER);
  return raftkv::Status::OK();
}

TransferLeaderStep::TransferLeaderStep(
    uint64_t peer_id, uint64_t store_id)
    : peer_id_(peer_id), store_id_(store_id) {}

bool TransferLeaderStep::IsFinished(
    const RegionInfo& region) const {
  return region.leader_peer_id == peer_id_ &&
         region.leader_store_id == store_id_;
}

raftkv::Status TransferLeaderStep::BuildCommand(
    const RegionInfo& region,
    proto::RegionHeartbeatResponse* response) const {
  if (peer_id_ == 0 || store_id_ == 0) {
    return raftkv::Status::InvalidArgument(
        "transfer leader peer identifiers are invalid");
  }
  if (region.leader_peer_id == 0 ||
      region.leader_store_id == 0) {
    return raftkv::Status::Corruption(
        "region leader is missing");
  }
  const proto::Peer* peer =
      FindPeer(region, peer_id_, store_id_);
  if (peer == nullptr) {
    return raftkv::Status::NotFound(
        "transfer leader target is missing");
  }
  if (peer->role() != proto::PEER_ROLE_VOTER) {
    return raftkv::Status::InvalidArgument(
        "transfer leader target is not a voter");
  }
  proto::TransferLeaderCmd* command =
      response->mutable_transfer_leader();
  command->set_target_peer_id(peer_id_);
  command->set_target_store_id(store_id_);
  return raftkv::Status::OK();
}

RemovePeerStep::RemovePeerStep(
    uint64_t peer_id, uint64_t store_id)
    : peer_id_(peer_id), store_id_(store_id) {}

bool RemovePeerStep::IsFinished(
    const RegionInfo& region) const {
  return FindPeer(region, peer_id_, store_id_) == nullptr;
}

raftkv::Status RemovePeerStep::BuildCommand(
    const RegionInfo& region,
    proto::RegionHeartbeatResponse* response) const {
  if (peer_id_ == 0 || store_id_ == 0) {
    return raftkv::Status::InvalidArgument(
        "remove peer identifiers are invalid");
  }
  const proto::Peer* peer =
      FindPeer(region, peer_id_, store_id_);
  if (peer == nullptr) {
    return raftkv::Status::NotFound(
        "remove peer target is missing");
  }
  // Leader 在执行期间变化时，先迁移到其他健康 Voter。
  if (region.leader_peer_id == peer_id_ &&
      region.leader_store_id == store_id_) {
    const proto::Peer* transfer = nullptr;
    for (const proto::Peer& candidate : region.meta.peers()) {
      if (candidate.id() == peer_id_ ||
          candidate.role() != proto::PEER_ROLE_VOTER ||
          IsPeerDown(region, candidate)) {
        continue;
      }
      if (transfer == nullptr || candidate.id() < transfer->id()) {
        transfer = &candidate;
      }
    }
    if (transfer == nullptr) {
      return raftkv::Status::InvalidArgument(
          "cannot transfer leader before removing peer");
    }
    proto::TransferLeaderCmd* command =
        response->mutable_transfer_leader();
    command->set_target_peer_id(transfer->id());
    command->set_target_store_id(transfer->store_id());
    return raftkv::Status::OK();
  }
  proto::ChangePeerCmd* command =
      response->mutable_change_peer();
  command->set_type(
      proto::CHANGE_PEER_TYPE_REMOVE_PEER);
  command->mutable_peer()->CopyFrom(*peer);
  return raftkv::Status::OK();
}

SplitRegionStep::SplitRegionStep(
    std::string split_key, uint64_t new_region_id,
    std::vector<uint64_t> new_peer_ids)
    : split_key_(std::move(split_key)),
      new_region_id_(new_region_id),
      new_peer_ids_(std::move(new_peer_ids)) {}

bool SplitRegionStep::IsFinished(
    const RegionInfo& region) const {
  return !ContainsKey(region.meta, split_key_);
}

raftkv::Status SplitRegionStep::BuildCommand(
    const RegionInfo& region,
    proto::RegionHeartbeatResponse* response) const {
  if (split_key_.empty() ||
      !ContainsKey(region.meta, split_key_) ||
      new_region_id_ == 0 ||
      new_peer_ids_.empty()) {
    return raftkv::Status::InvalidArgument(
        "split region arguments are invalid");
  }
  if (!region.meta.start_key().empty() &&
      split_key_ == region.meta.start_key()) {
    return raftkv::Status::InvalidArgument(
        "split key must be inside region");
  }

  proto::SplitRegionCmd* command =
      response->mutable_split_region();
  command->set_split_key(split_key_);
  command->set_new_region_id(new_region_id_);
  for (uint64_t peer_id : new_peer_ids_) {
    if (peer_id == 0) {
      response->clear_split_region();
      return raftkv::Status::InvalidArgument(
          "split region peer id is invalid");
    }
    command->add_new_peer_ids(peer_id);
  }
  return raftkv::Status::OK();
}

Operator::Operator(
    OperatorKind kind, uint64_t region_id,
    std::vector<std::unique_ptr<OperatorStep>> steps,
    SteadyTimePoint created_at,
    std::chrono::milliseconds timeout)
    : kind_(kind),
      region_id_(region_id),
      steps_(std::move(steps)),
      created_at_(created_at),
      deadline_(created_at + timeout) {}

raftkv::Status Operator::Advance(
    const RegionInfo& region,
    proto::RegionHeartbeatResponse* response) {
  if (response == nullptr) {
    return raftkv::Status::InvalidArgument(
        "operator response is null");
  }
  response->Clear();
  if (state_ == OperatorState::kFinished) {
    return raftkv::Status::OK();
  }
  if (steps_.empty() || region_id_ == 0) {
    return raftkv::Status::InvalidArgument(
        "operator definition is invalid");
  }
  if (region.meta.id() != region_id_) {
    if (kind_ != OperatorKind::kSplit) {
      return raftkv::Status::Corruption(
          "operator region id mismatch");
    }
    // Split 后的子 Region 使用新 ID，ID 变化即代表原 Region 已拆分。
    state_ = OperatorState::kFinished;
    return raftkv::Status::OK();
  }

  while (current_step_index_ < steps_.size() &&
         steps_[current_step_index_]->IsFinished(region)) {
    ++current_step_index_;
  }
  if (current_step_index_ == steps_.size()) {
    state_ = OperatorState::kFinished;
    return raftkv::Status::OK();
  }

  response->set_region_id(region.meta.id());
  response->mutable_target_epoch()->CopyFrom(region.meta.epoch());
  const raftkv::Status status =
      steps_[current_step_index_]->BuildCommand(region, response);
  if (!status.ok()) {
    response->Clear();
  }
  return status;
}

bool Operator::IsTimeout(SteadyTimePoint now) const {
  return state_ == OperatorState::kPending &&
         now >= deadline_;
}

OperatorKind Operator::Kind() const {
  return kind_;
}

OperatorState Operator::State() const {
  return state_;
}

uint64_t Operator::RegionId() const {
  return region_id_;
}

size_t Operator::CurrentStepIndex() const {
  return current_step_index_;
}

bool Operator::IsFinished() const {
  return state_ == OperatorState::kFinished;
}

SteadyTimePoint Operator::CreatedAt() const {
  return created_at_;
}

SteadyTimePoint Operator::Deadline() const {
  return deadline_;
}

}  // namespace raftpd
