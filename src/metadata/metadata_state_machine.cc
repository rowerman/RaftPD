#include "raftpd/metadata/metadata_state_machine.h"

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <limits>
#include <mutex>
#include <string>
#include <system_error>
#include <utility>
#include <vector>

#include "raftkv/common/coding.h"
#include "raftkv/common/crc32.h"

namespace raftpd {
namespace {

namespace fs = std::filesystem;

inline constexpr char kSnapshotMagic[] = "RPDMS001";
inline constexpr uint32_t kSnapshotVersion = 1;
inline constexpr size_t kMagicSize = sizeof(kSnapshotMagic) - 1;
inline constexpr size_t kHeaderSize =
    kMagicSize + sizeof(uint32_t) + sizeof(uint64_t) +
    sizeof(uint32_t);
inline constexpr char kSnapshotFile[] = "metadata_snapshot.bin";

raftkv::Status CheckEmptyDirectory(
    const std::string& directory) {
  if (directory.empty()) {
    return raftkv::Status::InvalidArgument(
        "metadata snapshot directory is empty");
  }
  const fs::path path(directory);
  std::error_code error;
  const fs::file_status file_status =
      fs::symlink_status(path, error);
  if (error) {
    return raftkv::Status::IOError(
        "inspect metadata snapshot directory: " +
        error.message());
  }
  if (!fs::is_directory(file_status)) {
    return raftkv::Status::InvalidArgument(
        "metadata snapshot path is not a directory");
  }
  fs::directory_iterator iterator(path, error);
  if (error) {
    return raftkv::Status::IOError(
        "scan metadata snapshot directory: " +
        error.message());
  }
  if (iterator != fs::directory_iterator()) {
    return raftkv::Status::InvalidArgument(
        "metadata snapshot directory is not empty");
  }
  return raftkv::Status::OK();
}

raftkv::Status WriteSnapshotFile(
    const std::string& directory,
    const std::string& payload) {
  if (payload.size() >
      std::numeric_limits<size_t>::max() - kHeaderSize) {
    return raftkv::Status::Corruption(
        "metadata snapshot payload is too large");
  }

  std::string envelope(kHeaderSize + payload.size(), '\0');
  std::memcpy(envelope.data(), kSnapshotMagic, kMagicSize);
  size_t offset = kMagicSize;
  raftkv::EncodeFixed32(envelope.data() + offset,
                        kSnapshotVersion);
  offset += sizeof(uint32_t);
  raftkv::EncodeFixed64(
      envelope.data() + offset,
      static_cast<uint64_t>(payload.size()));
  offset += sizeof(uint64_t);
  raftkv::EncodeFixed32(
      envelope.data() + offset,
      raftkv::Crc32(payload.data(), payload.size()));
  offset += sizeof(uint32_t);
  std::copy(payload.begin(), payload.end(),
            envelope.begin() + static_cast<std::ptrdiff_t>(offset));

  const fs::path final_path = fs::path(directory) / kSnapshotFile;
  const fs::path temporary_path =
      fs::path(directory) / (std::string(kSnapshotFile) + ".tmp");
  {
    std::ofstream output(
        temporary_path, std::ios::binary | std::ios::trunc);
    if (!output.is_open()) {
      return raftkv::Status::IOError(
          "create metadata snapshot file");
    }
    output.write(
        envelope.data(),
        static_cast<std::streamsize>(envelope.size()));
    output.flush();
    if (!output.good()) {
      return raftkv::Status::IOError(
          "write metadata snapshot file");
    }
  }

  std::error_code error;
  fs::rename(temporary_path, final_path, error);
  if (error) {
    fs::remove(temporary_path, error);
    return raftkv::Status::IOError(
        "publish metadata snapshot file: " +
        error.message());
  }
  return raftkv::Status::OK();
}

raftkv::Status ReadSnapshotFile(
    const std::string& directory,
    std::string* payload) {
  if (payload == nullptr) {
    return raftkv::Status::InvalidArgument(
        "metadata snapshot output is null");
  }
  if (directory.empty()) {
    return raftkv::Status::InvalidArgument(
        "metadata snapshot directory is empty");
  }

  const fs::path path =
      fs::path(directory) / kSnapshotFile;
  std::error_code error;
  const fs::file_status file_status =
      fs::symlink_status(path, error);
  if (error) {
    return raftkv::Status::IOError(
        "inspect metadata snapshot file: " +
        error.message());
  }
  if (!fs::is_regular_file(file_status)) {
    return raftkv::Status::Corruption(
        "metadata snapshot file is missing");
  }
  const uint64_t file_size = fs::file_size(path, error);
  if (error) {
    return raftkv::Status::IOError(
        "size metadata snapshot file: " +
        error.message());
  }
  if (file_size < kHeaderSize ||
      file_size >
          static_cast<uint64_t>(
              std::numeric_limits<size_t>::max())) {
    return raftkv::Status::Corruption(
        "metadata snapshot file size is invalid");
  }

  std::string bytes(static_cast<size_t>(file_size), '\0');
  std::ifstream input(path, std::ios::binary);
  if (!input.is_open()) {
    return raftkv::Status::IOError(
        "open metadata snapshot file");
  }
  input.read(bytes.data(),
             static_cast<std::streamsize>(bytes.size()));
  if (!input.good() &&
      !input.eof()) {
    return raftkv::Status::IOError(
        "read metadata snapshot file");
  }
  if (static_cast<uint64_t>(input.gcount()) != file_size) {
    return raftkv::Status::Corruption(
        "metadata snapshot file is truncated");
  }

  if (std::memcmp(bytes.data(), kSnapshotMagic, kMagicSize) != 0) {
    return raftkv::Status::Corruption(
        "metadata snapshot magic is invalid");
  }
  size_t offset = kMagicSize;
  const uint32_t version =
      raftkv::DecodeFixed32(bytes.data() + offset);
  offset += sizeof(uint32_t);
  const uint64_t payload_size =
      raftkv::DecodeFixed64(bytes.data() + offset);
  offset += sizeof(uint64_t);
  const uint32_t checksum =
      raftkv::DecodeFixed32(bytes.data() + offset);
  offset += sizeof(uint32_t);
  if (version != kSnapshotVersion) {
    return raftkv::Status::Corruption(
        "metadata snapshot version is unsupported");
  }
  if (payload_size != bytes.size() - kHeaderSize) {
    return raftkv::Status::Corruption(
        "metadata snapshot payload size is invalid");
  }
  const char* data = bytes.data() + offset;
  if (raftkv::Crc32(data, static_cast<size_t>(payload_size)) !=
      checksum) {
    return raftkv::Status::Corruption(
        "metadata snapshot checksum is invalid");
  }
  payload->assign(data, static_cast<size_t>(payload_size));
  return raftkv::Status::OK();
}

raftkv::Status BuildMetadataView(
    const proto::MetadataSnapshot& snapshot,
    MetadataView* view) {
  if (view == nullptr) {
    return raftkv::Status::InvalidArgument(
        "metadata view output is null");
  }

  MetadataView decoded;
  decoded.stores.reserve(snapshot.stores_size());
  for (const proto::MetadataStoreState& stored : snapshot.stores()) {
    if (!stored.has_store()) {
      return raftkv::Status::Corruption(
          "metadata snapshot store is missing");
    }
    StoreInfo info;
    info.meta = stored.store();
    info.region_count = stored.region_count();
    info.leader_count = stored.leader_count();
    info.write_qps = stored.write_qps();
    info.read_qps = stored.read_qps();
    decoded.stores.push_back(std::move(info));
  }

  decoded.regions.reserve(snapshot.regions_size());
  for (const proto::RegionHeartbeatRequest& heartbeat :
       snapshot.regions()) {
    if (!heartbeat.has_region() || !heartbeat.has_leader()) {
      return raftkv::Status::Corruption(
          "metadata snapshot region is incomplete");
    }
    RegionInfo info;
    info.meta = heartbeat.region();
    info.leader_peer_id = heartbeat.leader().id();
    info.leader_store_id = heartbeat.leader().store_id();
    info.approx_size = heartbeat.approximate_size_bytes();
    info.read_qps = heartbeat.read_qps();
    info.write_qps = heartbeat.write_qps();
    info.down_peers.assign(heartbeat.down_peers().begin(),
                           heartbeat.down_peers().end());
    decoded.regions.push_back(std::move(info));
  }

  *view = std::move(decoded);
  return raftkv::Status::OK();
}

raftkv::Status CopyMetadataToSnapshot(
    const MetadataView& view,
    proto::MetadataSnapshot* snapshot) {
  if (snapshot == nullptr) {
    return raftkv::Status::InvalidArgument(
        "metadata snapshot output is null");
  }

  for (const StoreInfo& info : view.stores) {
    proto::MetadataStoreState* stored =
        snapshot->add_stores();
    *stored->mutable_store() = info.meta;
    stored->set_region_count(info.region_count);
    stored->set_leader_count(info.leader_count);
    stored->set_write_qps(info.write_qps);
    stored->set_read_qps(info.read_qps);
  }

  for (const RegionInfo& info : view.regions) {
    proto::RegionHeartbeatRequest* heartbeat =
        snapshot->add_regions();
    *heartbeat->mutable_region() = info.meta;
    bool leader_found = false;
    for (const proto::Peer& peer : info.meta.peers()) {
      if (peer.id() == info.leader_peer_id) {
        *heartbeat->mutable_leader() = peer;
        leader_found = true;
        break;
      }
    }
    if (!leader_found) {
      return raftkv::Status::Corruption(
          "region leader is missing from metadata view");
    }
    heartbeat->mutable_down_peers()->Assign(
        info.down_peers.begin(), info.down_peers.end());
    heartbeat->set_approximate_size_bytes(info.approx_size);
    heartbeat->set_read_qps(info.read_qps);
    heartbeat->set_write_qps(info.write_qps);
  }
  return raftkv::Status::OK();
}

}  // namespace

raftkv::Status MetadataStateMachine::Apply(
    uint64_t log_index,
    const std::string& encoded) {
  if (log_index == 0) {
    return raftkv::Status::InvalidArgument(
        "metadata log index must be non-zero");
  }
  if (encoded.size() >
      static_cast<size_t>(std::numeric_limits<int>::max())) {
    return raftkv::Status::Corruption(
        "metadata command payload is too large");
  }

  proto::MetadataCommand command;
  if (!command.ParseFromArray(
          encoded.data(), static_cast<int>(encoded.size()))) {
    return raftkv::Status::Corruption(
        "metadata command cannot be decoded");
  }

  std::unique_lock<std::shared_mutex> lock(mutex_);
  if (log_index <= last_applied_index_) {
    return raftkv::Status::OK();
  }

  raftkv::Status status = raftkv::Status::OK();
  switch (command.type()) {
    case proto::METADATA_COMMAND_TYPE_PUT_STORE:
      if (!command.has_store()) {
        status = raftkv::Status::InvalidArgument(
            "put store command payload is missing");
      } else {
        status = cluster_info_.UpsertStore(command.store());
      }
      break;
    case proto::METADATA_COMMAND_TYPE_PUT_REGION:
      if (!command.has_region_heartbeat()) {
        status = raftkv::Status::InvalidArgument(
            "put region command payload is missing");
      } else {
        status =
            cluster_info_.UpdateRegion(command.region_heartbeat());
      }
      break;
    case proto::METADATA_COMMAND_TYPE_SPLIT_REGION:
      if (!command.has_split_region() ||
          !command.split_region().has_left() ||
          !command.split_region().has_right()) {
        status = raftkv::Status::InvalidArgument(
            "split region command payload is incomplete");
      } else {
        status = cluster_info_.SplitRegion(
            command.split_region().source_id(),
            command.split_region().left(),
            command.split_region().right());
      }
      break;
    case proto::METADATA_COMMAND_TYPE_ALLOC_ID_BATCH: {
      const uint64_t first_id =
          command.alloc_id_batch().first_id();
      const uint32_t count =
          command.alloc_id_batch().count();
      if (first_id == 0 || count == 0 ||
          first_id < next_alloc_id_ ||
          first_id >
              std::numeric_limits<uint64_t>::max() - count) {
        status = raftkv::Status::InvalidArgument(
            "allocated id batch is invalid");
      } else {
        next_alloc_id_ = first_id + count;
      }
      break;
    }
    case proto::METADATA_COMMAND_TYPE_UPDATE_TSO_LEASE:
      if (!command.has_update_tso_lease()) {
        status = raftkv::Status::InvalidArgument(
            "tso lease command payload is missing");
      } else if (
          command.update_tso_lease().physical_ms() <
          last_tso_physical_ms_) {
        status = raftkv::Status::InvalidArgument(
            "tso lease moves backwards");
      } else {
        last_tso_physical_ms_ =
            command.update_tso_lease().physical_ms();
      }
      break;
    case proto::METADATA_COMMAND_TYPE_UNSPECIFIED:
    default:
      status = raftkv::Status::InvalidArgument(
          "metadata command type is invalid");
      break;
  }

  if (!status.ok()) {
    return status;
  }
  last_applied_index_ = log_index;
  return raftkv::Status::OK();
}

raftkv::Status MetadataStateMachine::TakeSnapshot(
    uint64_t last_index,
    const std::string& directory) {
  proto::MetadataSnapshot snapshot;
  {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    if (last_index != last_applied_index_) {
      return raftkv::Status::InvalidArgument(
          "snapshot index does not match applied index");
    }
    MetadataView view;
    const raftkv::Status status =
        cluster_info_.TakeMetadataView(&view);
    if (!status.ok()) {
      return status;
    }
    snapshot.set_last_applied_index(last_applied_index_);
    snapshot.set_next_alloc_id(next_alloc_id_);
    snapshot.set_last_tso_physical_ms(last_tso_physical_ms_);
    const raftkv::Status copy_status =
        CopyMetadataToSnapshot(view, &snapshot);
    if (!copy_status.ok()) {
      return copy_status;
    }
  }

  const raftkv::Status directory_status =
      CheckEmptyDirectory(directory);
  if (!directory_status.ok()) {
    return directory_status;
  }
  std::string payload;
  if (!snapshot.SerializeToString(&payload)) {
    return raftkv::Status::Corruption(
        "metadata snapshot cannot be encoded");
  }
  return WriteSnapshotFile(directory, payload);
}

raftkv::Status MetadataStateMachine::LoadSnapshot(
    const std::string& directory) {
  std::string payload;
  raftkv::Status status =
      ReadSnapshotFile(directory, &payload);
  if (!status.ok()) {
    return status;
  }

  proto::MetadataSnapshot snapshot;
  if (!snapshot.ParseFromString(payload)) {
    return raftkv::Status::Corruption(
        "metadata snapshot cannot be decoded");
  }
  if (snapshot.next_alloc_id() == 0) {
    return raftkv::Status::Corruption(
        "metadata snapshot next alloc id is zero");
  }
  MetadataView view;
  status = BuildMetadataView(snapshot, &view);
  if (!status.ok()) {
    return status;
  }

  std::unique_lock<std::shared_mutex> lock(mutex_);
  status = cluster_info_.ReplaceMetadata(
      view, std::chrono::steady_clock::now());
  if (!status.ok()) {
    return status;
  }
  last_applied_index_ = snapshot.last_applied_index();
  next_alloc_id_ = snapshot.next_alloc_id();
  last_tso_physical_ms_ = snapshot.last_tso_physical_ms();
  return raftkv::Status::OK();
}

uint64_t MetadataStateMachine::NextAllocId() const {
  std::shared_lock<std::shared_mutex> lock(mutex_);
  return next_alloc_id_;
}

uint64_t MetadataStateMachine::LastTsoPhysicalMs() const {
  std::shared_lock<std::shared_mutex> lock(mutex_);
  return last_tso_physical_ms_;
}

uint64_t MetadataStateMachine::LastAppliedIndex() const {
  std::shared_lock<std::shared_mutex> lock(mutex_);
  return last_applied_index_;
}

raftkv::Status MetadataStateMachine::GetStore(
    uint64_t store_id,
    StoreInfo* out) const {
  std::shared_lock<std::shared_mutex> lock(mutex_);
  return cluster_info_.GetStore(store_id, out);
}

raftkv::Status MetadataStateMachine::UpdateStoreHeartbeat(
    const proto::StoreHeartbeatRequest& request,
    SteadyTimePoint now) {
  std::unique_lock<std::shared_mutex> lock(mutex_);
  return cluster_info_.UpdateStoreHeartbeat(request, now);
}

bool MetadataStateMachine::IsStoreDisconnected(
    uint64_t store_id, SteadyTimePoint now,
    uint64_t max_downtime_ms) const {
  std::shared_lock<std::shared_mutex> lock(mutex_);
  return cluster_info_.IsStoreDisconnected(
      store_id, now, max_downtime_ms);
}

raftkv::Status MetadataStateMachine::LocateKey(
    std::string_view key,
    RegionInfo* out) const {
  std::shared_lock<std::shared_mutex> lock(mutex_);
  return cluster_info_.LocateKey(key, out);
}

raftkv::Status MetadataStateMachine::TakeMetadataView(
    MetadataView* out) const {
  std::shared_lock<std::shared_mutex> lock(mutex_);
  return cluster_info_.TakeMetadataView(out);
}

}  // namespace raftpd
