#include "raftpd/metadata/store_registry.h"

#include <algorithm>
#include <utility>

namespace raftpd {
namespace {

raftkv::Status ValidateStore(const proto::Store& store) {
  if (store.id() == 0) {
    return raftkv::Status::InvalidArgument(
        "store id must be non-zero");
  }
  if (store.address().empty()) {
    return raftkv::Status::InvalidArgument(
        "store address must not be empty");
  }
  if (!proto::StoreState_IsValid(store.state()) ||
      store.state() == proto::STORE_STATE_UNSPECIFIED) {
    return raftkv::Status::InvalidArgument("store state is invalid");
  }
  if (store.available_bytes() > store.capacity_bytes()) {
    return raftkv::Status::InvalidArgument(
        "store available bytes exceed capacity");
  }
  return raftkv::Status::OK();
}

}  // namespace

raftkv::Status StoreRegistry::UpsertStore(const proto::Store& store) {
  const raftkv::Status status = ValidateStore(store);
  if (!status.ok()) {
    return status;
  }

  const auto it = stores_.find(store.id());
  if (it == stores_.end()) {
    StoreInfo info;
    info.meta = store;
    info.last_heartbeat = std::chrono::steady_clock::now();
    stores_.emplace(store.id(), info);
  } else {
    // 管理元数据可更新，运行统计只由心跳维护。
    it->second.meta = store;
  }
  return raftkv::Status::OK();
}

raftkv::Status StoreRegistry::UpdateHeartbeat(
    const proto::StoreHeartbeatRequest& req,
    SteadyTimePoint now) {
  if (req.available_bytes() > req.capacity_bytes()) {
    return raftkv::Status::InvalidArgument(
        "heartbeat available bytes exceed capacity");
  }

  const auto it = stores_.find(req.store_id());
  if (it == stores_.end()) {
    return raftkv::Status::NotFound("store is not registered");
  }
  if (now < it->second.last_heartbeat) {
    return raftkv::Status::InvalidArgument(
        "heartbeat time moves backwards");
  }

  StoreInfo& info = it->second;
  info.meta.set_capacity_bytes(req.capacity_bytes());
  info.meta.set_available_bytes(req.available_bytes());
  info.region_count = req.region_count();
  info.leader_count = req.leader_count();
  info.write_qps = req.write_qps();
  info.read_qps = req.read_qps();
  info.last_heartbeat = now;

  if (info.meta.state() == proto::STORE_STATE_DISCONNECTED) {
    info.meta.set_state(proto::STORE_STATE_UP);
  }
  return raftkv::Status::OK();
}

raftkv::Status StoreRegistry::MarkOffline(uint64_t store_id) {
  const auto it = stores_.find(store_id);
  if (it == stores_.end()) {
    return raftkv::Status::NotFound("store is not registered");
  }
  if (it->second.meta.state() == proto::STORE_STATE_TOMBSTONE) {
    return raftkv::Status::InvalidArgument(
        "tombstone store cannot become offline");
  }

  it->second.meta.set_state(proto::STORE_STATE_OFFLINE);
  return raftkv::Status::OK();
}

std::vector<StoreInfo> StoreRegistry::GetUpStores() const {
  std::vector<StoreInfo> stores;
  stores.reserve(stores_.size());
  for (const auto& entry : stores_) {
    if (entry.second.meta.state() == proto::STORE_STATE_UP) {
      stores.push_back(entry.second);
    }
  }

  std::sort(stores.begin(), stores.end(),
            [](const StoreInfo& lhs, const StoreInfo& rhs) {
              return lhs.meta.id() < rhs.meta.id();
            });
  return stores;
}

std::vector<StoreInfo> StoreRegistry::GetAllStores() const {
  std::vector<StoreInfo> stores;
  stores.reserve(stores_.size());
  for (const auto& entry : stores_) {
    stores.push_back(entry.second);
  }
  std::sort(stores.begin(), stores.end(),
            [](const StoreInfo& lhs, const StoreInfo& rhs) {
              return lhs.meta.id() < rhs.meta.id();
            });
  return stores;
}

raftkv::Status StoreRegistry::LoadStores(
    std::vector<StoreInfo> stores,
    SteadyTimePoint now) {
  std::unordered_map<uint64_t, StoreInfo> loaded;
  loaded.reserve(stores.size());
  for (StoreInfo& info : stores) {
    const raftkv::Status status = ValidateStore(info.meta);
    if (!status.ok()) {
      return status;
    }
    if (!loaded
             .emplace(info.meta.id(), std::move(info))
             .second) {
      return raftkv::Status::InvalidArgument(
          "duplicate store id in snapshot");
    }
  }
  for (auto& entry : loaded) {
    entry.second.last_heartbeat = now;
  }

  // 全部条目校验完成后一次性替换，失败时保留原状态。
  stores_ = std::move(loaded);
  return raftkv::Status::OK();
}

bool StoreRegistry::IsDisconnected(
    uint64_t store_id,
    SteadyTimePoint now,
    uint64_t max_downtime_ms) const {
  const auto it = stores_.find(store_id);
  if (it == stores_.end()) {
    return false;
  }
  if (it->second.meta.state() == proto::STORE_STATE_DISCONNECTED) {
    return true;
  }
  if (it->second.meta.state() != proto::STORE_STATE_UP) {
    return false;
  }
  if (now <= it->second.last_heartbeat) {
    return false;
  }

  const auto elapsed_ms =
      std::chrono::duration_cast<std::chrono::milliseconds>(
          now - it->second.last_heartbeat)
          .count();
  return static_cast<uint64_t>(elapsed_ms) > max_downtime_ms;
}

raftkv::Status StoreRegistry::GetStore(
    uint64_t store_id,
    StoreInfo* out) const {
  if (out == nullptr) {
    return raftkv::Status::InvalidArgument("store output is null");
  }
  const auto it = stores_.find(store_id);
  if (it == stores_.end()) {
    return raftkv::Status::NotFound("store is not registered");
  }

  *out = it->second;
  return raftkv::Status::OK();
}

}  // namespace raftpd
