#include "raftpd/metadata/metadata_state_machine.h"

#include <gtest/gtest.h>

#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <limits>
#include <stdexcept>
#include <string>
#include <system_error>

#include "pd.pb.h"
#include "raftkv/common/status.h"

namespace raftpd {
namespace {

namespace fs = std::filesystem;

class TempDir {
 public:
  TempDir() {
    char pattern[] = "/tmp/raftpd-metadata-state-machine-XXXXXX";
    const char* created = ::mkdtemp(pattern);
    if (created == nullptr) {
      throw std::runtime_error("mkdtemp failed");
    }
    path_ = created;
  }

  ~TempDir() {
    std::error_code error;
    fs::remove_all(path_, error);
  }

  TempDir(const TempDir&) = delete;
  TempDir& operator=(const TempDir&) = delete;

  std::string Path(const std::string& name) const {
    return path_ + "/" + name;
  }

 private:
  std::string path_;
};

proto::Peer MakePeer(uint64_t peer_id, uint64_t store_id) {
  proto::Peer peer;
  peer.set_id(peer_id);
  peer.set_store_id(store_id);
  peer.set_role(proto::PEER_ROLE_VOTER);
  return peer;
}

proto::Store MakeStore(uint64_t store_id,
                       proto::StoreState state = proto::STORE_STATE_UP) {
  proto::Store store;
  store.set_id(store_id);
  store.set_address("127.0.0.1:" + std::to_string(9000 + store_id));
  store.set_state(state);
  store.set_capacity_bytes(2000);
  store.set_available_bytes(1500);
  return store;
}

proto::Region MakeRegion(uint64_t region_id, const std::string& start_key,
                         const std::string& end_key, uint64_t version,
                         uint64_t peer_id_base) {
  proto::Region region;
  region.set_id(region_id);
  region.set_start_key(start_key);
  region.set_end_key(end_key);
  region.mutable_epoch()->set_version(version);
  region.mutable_epoch()->set_conf_ver(1);
  for (uint64_t store_id = 1; store_id <= 3; ++store_id) {
    *region.add_peers() = MakePeer(peer_id_base + store_id, store_id);
  }
  return region;
}

proto::RegionHeartbeatRequest MakeRegionHeartbeat(
    const proto::Region& region, uint64_t approximate_size,
    uint64_t read_qps) {
  proto::RegionHeartbeatRequest request;
  *request.mutable_region() = region;
  *request.mutable_leader() = region.peers(0);
  request.set_approximate_size_bytes(approximate_size);
  request.set_read_qps(read_qps);
  request.set_write_qps(20);
  return request;
}

proto::MetadataCommand PutStoreCommand(const proto::Store& store) {
  proto::MetadataCommand command;
  command.set_type(proto::METADATA_COMMAND_TYPE_PUT_STORE);
  *command.mutable_store() = store;
  return command;
}

proto::StoreHeartbeatRequest MakeStoreHeartbeat(uint64_t store_id) {
  proto::StoreHeartbeatRequest request;
  request.set_store_id(store_id);
  request.set_capacity_bytes(2500);
  request.set_available_bytes(1800);
  request.set_region_count(12);
  request.set_leader_count(4);
  request.set_read_qps(300);
  request.set_write_qps(30);
  return request;
}

proto::MetadataCommand PutRegionCommand(
    const proto::RegionHeartbeatRequest& heartbeat) {
  proto::MetadataCommand command;
  command.set_type(proto::METADATA_COMMAND_TYPE_PUT_REGION);
  *command.mutable_region_heartbeat() = heartbeat;
  return command;
}

proto::MetadataCommand SplitRegionCommand(
    uint64_t source_id, const proto::Region& left,
    const proto::Region& right) {
  proto::MetadataCommand command;
  command.set_type(proto::METADATA_COMMAND_TYPE_SPLIT_REGION);
  command.mutable_split_region()->set_source_id(source_id);
  *command.mutable_split_region()->mutable_left() = left;
  *command.mutable_split_region()->mutable_right() = right;
  return command;
}

proto::MetadataCommand AllocIdCommand(uint64_t first_id, uint32_t count) {
  proto::MetadataCommand command;
  command.set_type(proto::METADATA_COMMAND_TYPE_ALLOC_ID_BATCH);
  command.mutable_alloc_id_batch()->set_first_id(first_id);
  command.mutable_alloc_id_batch()->set_count(count);
  return command;
}

proto::MetadataCommand UpdateTsoCommand(uint64_t physical_ms) {
  proto::MetadataCommand command;
  command.set_type(proto::METADATA_COMMAND_TYPE_UPDATE_TSO_LEASE);
  command.mutable_update_tso_lease()->set_physical_ms(physical_ms);
  return command;
}

std::string EncodeCommand(const proto::MetadataCommand& command) {
  return command.SerializeAsString();
}

raftkv::Status ApplyCommand(
    MetadataStateMachine* machine, uint64_t log_index,
    const proto::MetadataCommand& command) {
  return machine->Apply(log_index, EncodeCommand(command));
}

std::string ReadFile(const std::string& path) {
  std::ifstream input(path, std::ios::binary);
  if (!input.is_open()) {
    throw std::runtime_error("open snapshot for read failed");
  }
  return std::string(
      std::istreambuf_iterator<char>(input),
      std::istreambuf_iterator<char>());
}

void WriteFile(const std::string& path, const std::string& data) {
  std::ofstream output(path, std::ios::binary | std::ios::trunc);
  if (!output.is_open()) {
    throw std::runtime_error("open snapshot for write failed");
  }
  output.write(data.data(), static_cast<std::streamsize>(data.size()));
  if (!output.good()) {
    throw std::runtime_error("write snapshot failed");
  }
}

TEST(MetadataStateMachineTest,
     RestoresStateAfterFiveHundredRegionUpdates) {
  MetadataStateMachine machine;
  ASSERT_TRUE(ApplyCommand(
                  &machine, 1, PutStoreCommand(MakeStore(1)))
                  .ok());

  const proto::Region full = MakeRegion(1, "", "", 1, 1000);
  for (uint64_t update = 0; update < 500; ++update) {
    ASSERT_TRUE(ApplyCommand(
                    &machine, update + 2,
                    PutRegionCommand(MakeRegionHeartbeat(
                        full, 1024 + update, 100 + update)))
                    .ok());
  }
  ASSERT_TRUE(ApplyCommand(
                  &machine, 502, AllocIdCommand(1000, 100))
                  .ok());
  ASSERT_TRUE(ApplyCommand(
                  &machine, 503, UpdateTsoCommand(1700000000000ULL))
                  .ok());
  EXPECT_EQ(machine.LastAppliedIndex(), 503U);
  EXPECT_EQ(machine.NextAllocId(), 1100U);
  EXPECT_EQ(machine.LastTsoPhysicalMs(), 1700000000000ULL);

  TempDir directory;
  const std::string snapshot_directory =
      directory.Path("snapshot");
  ASSERT_TRUE(fs::create_directory(snapshot_directory));
  ASSERT_TRUE(machine
                  .TakeSnapshot(machine.LastAppliedIndex(),
                                snapshot_directory)
                  .ok());

  MetadataStateMachine restored;
  ASSERT_TRUE(restored.LoadSnapshot(snapshot_directory).ok());
  EXPECT_EQ(restored.LastAppliedIndex(), 503U);
  EXPECT_EQ(restored.NextAllocId(), 1100U);
  EXPECT_EQ(restored.LastTsoPhysicalMs(), 1700000000000ULL);

  StoreInfo store;
  ASSERT_TRUE(restored.GetStore(1, &store).ok());
  EXPECT_EQ(store.meta.id(), 1U);
  RegionInfo region;
  ASSERT_TRUE(restored.LocateKey("user:1", &region).ok());
  EXPECT_EQ(region.meta.id(), 1U);
  EXPECT_EQ(region.approx_size, 1523U);
  EXPECT_EQ(region.read_qps, 599U);

  const proto::MetadataCommand stale =
      PutRegionCommand(MakeRegionHeartbeat(full, 999999, 999999));
  ASSERT_TRUE(restored.Apply(500, EncodeCommand(stale)).ok());
  ASSERT_TRUE(restored.LocateKey("user:1", &region).ok());
  EXPECT_EQ(region.read_qps, 599U);

  ASSERT_TRUE(ApplyCommand(
                  &restored, 504,
                  PutRegionCommand(
                      MakeRegionHeartbeat(full, 2048, 1000)))
                  .ok());
  ASSERT_TRUE(restored.LocateKey("user:1", &region).ok());
  EXPECT_EQ(region.read_qps, 1000U);
  EXPECT_EQ(restored.LastAppliedIndex(), 504U);
}

TEST(MetadataStateMachineTest, RestoresSplitAndAllStoreStates) {
  MetadataStateMachine machine;
  ASSERT_TRUE(ApplyCommand(
                  &machine, 1, PutStoreCommand(MakeStore(1)))
                  .ok());
  ASSERT_TRUE(ApplyCommand(
                  &machine, 2,
                  PutStoreCommand(MakeStore(
                      2, proto::STORE_STATE_OFFLINE)))
                  .ok());
  const proto::Region full = MakeRegion(1, "", "", 1, 1000);
  ASSERT_TRUE(ApplyCommand(
                  &machine, 3,
                  PutRegionCommand(MakeRegionHeartbeat(full, 100, 10)))
                  .ok());
  ASSERT_TRUE(ApplyCommand(
                  &machine, 4,
                  SplitRegionCommand(
                      1, MakeRegion(2, "", "m", 2, 2000),
                      MakeRegion(3, "m", "", 2, 3000)))
                  .ok());

  TempDir directory;
  const std::string snapshot_directory =
      directory.Path("snapshot");
  ASSERT_TRUE(fs::create_directory(snapshot_directory));
  ASSERT_TRUE(machine.TakeSnapshot(4, snapshot_directory).ok());

  MetadataStateMachine restored;
  ASSERT_TRUE(restored.LoadSnapshot(snapshot_directory).ok());
  StoreInfo store;
  ASSERT_TRUE(restored.GetStore(2, &store).ok());
  EXPECT_EQ(store.meta.state(), proto::STORE_STATE_OFFLINE);

  MetadataView view;
  ASSERT_TRUE(restored.TakeMetadataView(&view).ok());
  ASSERT_EQ(view.stores.size(), 2U);
  ASSERT_EQ(view.regions.size(), 2U);
  RegionInfo region;
  ASSERT_TRUE(restored.LocateKey("a", &region).ok());
  EXPECT_EQ(region.meta.id(), 2U);
  ASSERT_TRUE(restored.LocateKey("z", &region).ok());
  EXPECT_EQ(region.meta.id(), 3U);
}

TEST(MetadataStateMachineTest,
     RejectsMalformedAndInvalidCommandsWithoutAdvancing) {
  MetadataStateMachine machine;
  EXPECT_EQ(machine.Apply(1, std::string("\xff", 1)).code(),
            raftkv::Code::kCorruption);
  EXPECT_EQ(machine.LastAppliedIndex(), 0U);

  proto::MetadataCommand unspecified;
  EXPECT_EQ(ApplyCommand(&machine, 1, unspecified).code(),
            raftkv::Code::kInvalidArgument);

  proto::MetadataCommand missing_store;
  missing_store.set_type(proto::METADATA_COMMAND_TYPE_PUT_STORE);
  EXPECT_EQ(ApplyCommand(&machine, 1, missing_store).code(),
            raftkv::Code::kInvalidArgument);

  proto::MetadataCommand bad_region;
  bad_region.set_type(proto::METADATA_COMMAND_TYPE_PUT_REGION);
  bad_region.mutable_region_heartbeat();
  EXPECT_EQ(ApplyCommand(&machine, 1, bad_region).code(),
            raftkv::Code::kInvalidArgument);

  EXPECT_EQ(ApplyCommand(&machine, 1, AllocIdCommand(0, 10)).code(),
            raftkv::Code::kInvalidArgument);
  EXPECT_EQ(ApplyCommand(&machine, 1, AllocIdCommand(10, 0)).code(),
            raftkv::Code::kInvalidArgument);
  EXPECT_EQ(
      ApplyCommand(
          &machine, 1,
          AllocIdCommand(std::numeric_limits<uint64_t>::max(), 1))
          .code(),
      raftkv::Code::kInvalidArgument);
  EXPECT_EQ(machine.LastAppliedIndex(), 0U);
  EXPECT_EQ(machine.NextAllocId(), 1U);

  ASSERT_TRUE(
      ApplyCommand(&machine, 1, UpdateTsoCommand(1000)).ok());
  EXPECT_EQ(ApplyCommand(&machine, 2, UpdateTsoCommand(999)).code(),
            raftkv::Code::kInvalidArgument);
  EXPECT_EQ(machine.LastAppliedIndex(), 1U);
  EXPECT_EQ(machine.LastTsoPhysicalMs(), 1000U);
}

TEST(MetadataStateMachineTest, UpdatesStoreHeartbeatRuntimeState) {
  MetadataStateMachine machine;
  ASSERT_TRUE(ApplyCommand(
                  &machine, 1, PutStoreCommand(MakeStore(1)))
                  .ok());

  const SteadyTimePoint base = std::chrono::steady_clock::now();
  const proto::StoreHeartbeatRequest heartbeat =
      MakeStoreHeartbeat(1);
  ASSERT_TRUE(machine.UpdateStoreHeartbeat(heartbeat, base).ok());

  StoreInfo store;
  ASSERT_TRUE(machine.GetStore(1, &store).ok());
  EXPECT_EQ(store.last_heartbeat, base);
  EXPECT_EQ(store.meta.capacity_bytes(), 2500U);
  EXPECT_EQ(store.meta.available_bytes(), 1800U);
  EXPECT_EQ(store.region_count, 12U);
  EXPECT_EQ(store.leader_count, 4U);
  EXPECT_EQ(store.read_qps, 300U);
  EXPECT_EQ(store.write_qps, 30U);
  EXPECT_FALSE(machine.IsStoreDisconnected(1, base, 1000));
  EXPECT_FALSE(machine.IsStoreDisconnected(
      1, base + std::chrono::milliseconds(1000), 1000));
  EXPECT_TRUE(machine.IsStoreDisconnected(
      1, base + std::chrono::milliseconds(1001), 1000));
  EXPECT_EQ(
      machine
          .UpdateStoreHeartbeat(
              heartbeat, base - std::chrono::milliseconds(1))
          .code(),
      raftkv::Code::kInvalidArgument);
  EXPECT_EQ(
      machine.UpdateStoreHeartbeat(
          MakeStoreHeartbeat(99), base).code(),
      raftkv::Code::kNotFound);

  ASSERT_TRUE(ApplyCommand(
                  &machine, 2,
                  PutStoreCommand(MakeStore(
                      1, proto::STORE_STATE_DISCONNECTED)))
                  .ok());
  EXPECT_TRUE(machine.IsStoreDisconnected(1, base, 0));
  ASSERT_TRUE(machine
                  .UpdateStoreHeartbeat(
                      heartbeat,
                      base + std::chrono::seconds(1))
                  .ok());
  ASSERT_TRUE(machine.GetStore(1, &store).ok());
  EXPECT_EQ(store.meta.state(), proto::STORE_STATE_UP);
}

TEST(MetadataStateMachineTest,
     CorruptSnapshotDoesNotReplaceCurrentState) {
  MetadataStateMachine machine;
  const proto::Region full = MakeRegion(1, "", "", 1, 1000);
  ASSERT_TRUE(ApplyCommand(
                  &machine, 1,
                  PutRegionCommand(MakeRegionHeartbeat(full, 100, 10)))
                  .ok());

  TempDir directory;
  const std::string snapshot_directory =
      directory.Path("snapshot");
  ASSERT_TRUE(fs::create_directory(snapshot_directory));
  ASSERT_TRUE(machine.TakeSnapshot(1, snapshot_directory).ok());
  const std::string snapshot_file =
      snapshot_directory + "/metadata_snapshot.bin";

  ASSERT_TRUE(ApplyCommand(
                  &machine, 2,
                  PutRegionCommand(
                      MakeRegionHeartbeat(full, 200, 20)))
                  .ok());
  std::string bytes = ReadFile(snapshot_file);
  ASSERT_FALSE(bytes.empty());
  bytes.back() ^= 0x5A;
  WriteFile(snapshot_file, bytes);

  EXPECT_EQ(machine.LoadSnapshot(snapshot_directory).code(),
            raftkv::Code::kCorruption);
  RegionInfo region;
  ASSERT_TRUE(machine.LocateKey("a", &region).ok());
  EXPECT_EQ(region.approx_size, 200U);
  EXPECT_EQ(region.read_qps, 20U);
  EXPECT_EQ(machine.LastAppliedIndex(), 2U);
}

TEST(MetadataStateMachineTest, ValidatesSnapshotLifecycle) {
  MetadataStateMachine machine;
  TempDir directory;
  const std::string snapshot_directory =
      directory.Path("snapshot");
  ASSERT_TRUE(fs::create_directory(snapshot_directory));
  EXPECT_EQ(machine.TakeSnapshot(1, snapshot_directory).code(),
            raftkv::Code::kInvalidArgument);

  ASSERT_TRUE(machine.TakeSnapshot(0, snapshot_directory).ok());
  MetadataStateMachine restored;
  ASSERT_TRUE(restored.LoadSnapshot(snapshot_directory).ok());
  EXPECT_EQ(restored.LastAppliedIndex(), 0U);

  WriteFile(snapshot_directory + "/foreign", "data");
  EXPECT_EQ(machine.TakeSnapshot(0, snapshot_directory).code(),
            raftkv::Code::kInvalidArgument);
  EXPECT_EQ(machine.LoadSnapshot(directory.Path("missing")).code(),
            raftkv::Code::kIOError);
}

}  // namespace
}  // namespace raftpd
