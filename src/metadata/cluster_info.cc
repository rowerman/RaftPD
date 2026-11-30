#include "raftpd/metadata/cluster_info.h"

#include <limits>
#include <mutex>
#include <utility>

namespace raftpd {

raftkv::Status ClusterInfo::UpsertStore(const proto::Store& store) {
  std::unique_lock<std::shared_mutex> lock(mutex_);
  return store_registry_.UpsertStore(store);
}

raftkv::Status ClusterInfo::UpdateStoreHeartbeat(
    const proto::StoreHeartbeatRequest& req,
    SteadyTimePoint now) {
  std::unique_lock<std::shared_mutex> lock(mutex_);
  return store_registry_.UpdateHeartbeat(req, now);
}

raftkv::Status ClusterInfo::MarkStoreOffline(uint64_t store_id) {
  std::unique_lock<std::shared_mutex> lock(mutex_);
  return store_registry_.MarkOffline(store_id);
}

bool ClusterInfo::IsStoreDisconnected(
    uint64_t store_id,
    SteadyTimePoint now,
    uint64_t max_downtime_ms) const {
  std::shared_lock<std::shared_mutex> lock(mutex_);
  return store_registry_.IsDisconnected(
      store_id, now, max_downtime_ms);
}

std::vector<StoreInfo> ClusterInfo::GetUpStores() const {
  std::shared_lock<std::shared_mutex> lock(mutex_);
  return store_registry_.GetUpStores();
}

raftkv::Status ClusterInfo::GetStore(
    uint64_t store_id,
    StoreInfo* out) const {
  std::shared_lock<std::shared_mutex> lock(mutex_);
  return store_registry_.GetStore(store_id, out);
}

raftkv::Status ClusterInfo::LocateKey(
    std::string_view key,
    RegionInfo* out) const {
  std::shared_lock<std::shared_mutex> lock(mutex_);
  return routing_table_.LocateKey(key, out);
}

raftkv::Status ClusterInfo::ScanRegions(
    std::string_view start_key,
    std::string_view end_key,
    size_t limit,
    std::vector<RegionInfo>* out) const {
  std::shared_lock<std::shared_mutex> lock(mutex_);
  return routing_table_.ScanRegions(start_key, end_key, limit, out);
}

raftkv::Status ClusterInfo::UpdateRegion(
    const proto::RegionHeartbeatRequest& req) {
  std::unique_lock<std::shared_mutex> lock(mutex_);
  return routing_table_.ApplyHeartbeat(req);
}

raftkv::Status ClusterInfo::SplitRegion(
    uint64_t source_id,
    const proto::Region& left,
    const proto::Region& right) {
  std::unique_lock<std::shared_mutex> lock(mutex_);
  return routing_table_.ApplySplit(source_id, left, right);
}

raftkv::Status ClusterInfo::TakeScheduleSnapshot(
    ClusterSnapshot* out) const {
  if (out == nullptr) {
    return raftkv::Status::InvalidArgument(
        "cluster snapshot output is null");
  }

  std::shared_lock<std::shared_mutex> lock(mutex_);
  ClusterSnapshot snapshot;
  snapshot.stores = store_registry_.GetUpStores();
  const raftkv::Status status = routing_table_.ScanRegions(
      "", "", std::numeric_limits<size_t>::max(), &snapshot.regions);
  if (!status.ok() && status.code() != raftkv::Code::kNotFound) {
    return status;
  }

  // Store 与 Region 在同一共享锁内读取，输出独立拷贝后再释放锁。
  *out = std::move(snapshot);
  return raftkv::Status::OK();
}

raftkv::Status ClusterInfo::TakeMetadataView(
    MetadataView* out) const {
  if (out == nullptr) {
    return raftkv::Status::InvalidArgument(
        "metadata view output is null");
  }

  std::shared_lock<std::shared_mutex> lock(mutex_);
  MetadataView view;
  view.stores = store_registry_.GetAllStores();
  const raftkv::Status status = routing_table_.ScanRegions(
      "", "", std::numeric_limits<size_t>::max(), &view.regions);
  if (!status.ok() && status.code() != raftkv::Code::kNotFound) {
    return status;
  }

  *out = std::move(view);
  return raftkv::Status::OK();
}

raftkv::Status ClusterInfo::ReplaceMetadata(
    const MetadataView& metadata,
    SteadyTimePoint now) {
  StoreRegistry loaded_stores;
  raftkv::Status status =
      loaded_stores.LoadStores(metadata.stores, now);
  if (!status.ok()) {
    return status;
  }

  RoutingTable loaded_regions;
  status = loaded_regions.LoadRegions(metadata.regions);
  if (!status.ok()) {
    return status;
  }

  std::unique_lock<std::shared_mutex> lock(mutex_);
  store_registry_ = std::move(loaded_stores);
  routing_table_ = std::move(loaded_regions);
  return raftkv::Status::OK();
}

}  // namespace raftpd
