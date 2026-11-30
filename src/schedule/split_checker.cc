#include "raftpd/schedule/split_checker.h"

#include <utility>
#include <vector>

#include "raftpd/metadata/routing_table.h"
#include "raftpd/schedule/operator.h"

namespace raftpd {
namespace {

bool ContainsKey(
    const proto::Region& region,
    const std::string& key) {
  if (key.empty()) {
    return false;
  }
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

raftkv::Status DefaultSplitKey(
    const RegionInfo& region,
    std::string* key) {
  *key = region.meta.start_key();
  key->push_back('\0');
  if (!ContainsKey(region.meta, *key)) {
    return raftkv::Status::InvalidArgument(
        "cannot derive a split key for region");
  }
  return raftkv::Status::OK();
}

}  // namespace

SplitChecker::SplitChecker(
    uint64_t max_region_size_bytes,
    uint64_t max_write_qps,
    IdAllocator allocate_id,
    SplitKeyPicker pick_split_key,
    Clock clock,
    std::chrono::milliseconds operator_timeout)
    : max_region_size_bytes_(max_region_size_bytes),
      max_write_qps_(max_write_qps),
      allocate_id_(std::move(allocate_id)),
      pick_split_key_(std::move(pick_split_key)),
      clock_(std::move(clock)),
      operator_timeout_(operator_timeout) {}

raftkv::Status SplitChecker::Check(
    const RegionInfo& region,
    std::unique_ptr<Operator>* out) const {
  if (out == nullptr) {
    return raftkv::Status::InvalidArgument(
        "split checker output is null");
  }
  out->reset();
  if (max_region_size_bytes_ == 0 ||
      operator_timeout_ <= std::chrono::milliseconds(0)) {
    return raftkv::Status::InvalidArgument(
        "split checker configuration is invalid");
  }

  const bool size_exceeded =
      region.approx_size >= max_region_size_bytes_;
  const bool qps_exceeded =
      max_write_qps_ != 0 &&
      region.write_qps >= max_write_qps_;
  if (!size_exceeded && !qps_exceeded) {
    return raftkv::Status::OK();
  }
  if (region.meta.id() == 0 ||
      region.meta.peers().empty()) {
    return raftkv::Status::InvalidArgument(
        "split region metadata is invalid");
  }

  std::string split_key;
  const raftkv::Status pick_status =
      pick_split_key_
          ? pick_split_key_(region, &split_key)
          : DefaultSplitKey(region, &split_key);
  if (!pick_status.ok()) {
    return pick_status;
  }
  if (!ContainsKey(region.meta, split_key)) {
    return raftkv::Status::InvalidArgument(
        "split key is outside the source region");
  }
  if (!allocate_id_) {
    return raftkv::Status::InvalidArgument(
        "id allocator is not configured");
  }

  uint64_t new_region_id = 0;
  raftkv::Status status = allocate_id_(&new_region_id);
  if (!status.ok()) {
    return status;
  }
  if (new_region_id == 0) {
    return raftkv::Status::Corruption(
        "id allocator returned zero region id");
  }

  std::vector<uint64_t> new_peer_ids;
  new_peer_ids.reserve(
      static_cast<size_t>(region.meta.peers_size()));
  for (int i = 0; i < region.meta.peers_size(); ++i) {
    uint64_t peer_id = 0;
    status = allocate_id_(&peer_id);
    if (!status.ok()) {
      return status;
    }
    if (peer_id == 0) {
      return raftkv::Status::Corruption(
          "id allocator returned zero peer id");
    }
    new_peer_ids.push_back(peer_id);
  }

  std::vector<std::unique_ptr<OperatorStep>> steps;
  steps.push_back(std::make_unique<SplitRegionStep>(
      std::move(split_key), new_region_id,
      std::move(new_peer_ids)));
  const SteadyTimePoint now =
      clock_ ? clock_() : std::chrono::steady_clock::now();
  *out = std::make_unique<Operator>(
      OperatorKind::kSplit, region.meta.id(),
      std::move(steps), now, operator_timeout_);
  return raftkv::Status::OK();
}

uint64_t SplitChecker::MaxRegionSizeBytes() const {
  return max_region_size_bytes_;
}

uint64_t SplitChecker::MaxWriteQps() const {
  return max_write_qps_;
}

}  // namespace raftpd
