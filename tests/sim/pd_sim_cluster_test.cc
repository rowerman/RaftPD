#include "raftpd/server/pd_server.h"

#include <arpa/inet.h>
#include <gtest/gtest.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <functional>
#include <future>
#include <iomanip>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <random>
#include <set>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "pd.pb.h"
#include "raftkv/common/status.h"
#include "raftkv/net/event_loop.h"
#include "raftkv/raft/raft_log.h"
#include "raftkv/raft/snapshot_bundle.h"
#include "raftkv/rpc/rpc_client.h"
#include "raftpd/common/pd_methods.h"
#include "raftpd/metadata/metadata_state_machine.h"
#include "raftpd/server/pd_config.h"

namespace raftpd {
namespace {

using std::chrono::milliseconds;
using std::chrono::steady_clock;

namespace fs = std::filesystem;

constexpr size_t kRegionCount = 200;
constexpr size_t kReplicaCount = 3;
constexpr size_t kStoreCount = 5;
constexpr uint64_t kStoreCapacity = 1ULL << 40;
constexpr uint64_t kRegionCost = 1ULL << 20;
constexpr int kMaxHeartbeatDelayMs = 2;
constexpr size_t kStoreWorkerLanes = 4;
constexpr auto kProgressReportInterval = std::chrono::seconds(5);

class TempDir {
 public:
  TempDir() {
    char pattern[] = "/tmp/raftpd-sim-test-XXXXXX";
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

  const std::string& path() const { return path_; }

  std::string Path(const std::string& name) const {
    return path_ + "/" + name;
  }

 private:
  std::string path_;
};

uint16_t AllocatePort() {
  const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) {
    throw std::runtime_error("socket failed");
  }
  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  address.sin_port = 0;
  if (::bind(fd, reinterpret_cast<sockaddr*>(&address),
             sizeof(address)) != 0) {
    ::close(fd);
    throw std::runtime_error("bind failed");
  }
  socklen_t length = sizeof(address);
  if (::getsockname(fd, reinterpret_cast<sockaddr*>(&address),
                    &length) != 0) {
    ::close(fd);
    throw std::runtime_error("getsockname failed");
  }
  const uint16_t port = ntohs(address.sin_port);
  ::close(fd);
  return port;
}

std::string Endpoint(uint16_t port) {
  return "127.0.0.1:" + std::to_string(port);
}

bool WaitUntil(const std::function<bool()>& predicate,
               milliseconds timeout = milliseconds(5000)) {
  const steady_clock::time_point deadline = steady_clock::now() + timeout;
  while (steady_clock::now() < deadline) {
    if (predicate()) {
      return true;
    }
    std::this_thread::sleep_for(milliseconds(10));
  }
  return predicate();
}

class LoopRunner {
 public:
  LoopRunner() {
    std::promise<raftkv::EventLoop*> ready;
    std::future<raftkv::EventLoop*> future = ready.get_future();
    thread_ = std::thread([this, &ready] {
      raftkv::EventLoop loop;
      loop_ = &loop;
      ready.set_value(loop_);
      loop.Loop();
      loop_ = nullptr;
    });
    loop_ = future.get();
  }

  ~LoopRunner() {
    if (!thread_.joinable()) {
      return;
    }
    if (loop_ != nullptr) {
      loop_->Quit();
    }
    thread_.join();
  }

  LoopRunner(const LoopRunner&) = delete;
  LoopRunner& operator=(const LoopRunner&) = delete;

  raftkv::EventLoop* loop() const { return loop_; }

  void RunSync(const std::function<void()>& callback) {
    std::promise<void> done;
    std::future<void> future = done.get_future();
    loop_->RunInLoop([&callback, &done] {
      callback();
      done.set_value();
    });
    future.get();
  }

 private:
  raftkv::EventLoop* loop_ = nullptr;
  std::thread thread_;
};

class ClientRunner {
 public:
  ClientRunner(const std::string& name, uint16_t port) {
    std::promise<raftkv::EventLoop*> ready;
    std::future<raftkv::EventLoop*> future = ready.get_future();
    thread_ = std::thread([this, name, port, &ready] {
      raftkv::EventLoop loop;
      loop_ = &loop;
      client_ = std::make_unique<raftkv::RpcClient>(
          &loop, name, "127.0.0.1", port);
      client_->Connect();
      ready.set_value(loop_);
      loop.Loop();
      loop_ = nullptr;
    });
    loop_ = future.get();
    if (!WaitUntil([this] { return client_->Connected(); })) {
      Shutdown();
      throw std::runtime_error("simulation client failed to connect");
    }
  }

  ~ClientRunner() { Shutdown(); }

  ClientRunner(const ClientRunner&) = delete;
  ClientRunner& operator=(const ClientRunner&) = delete;

  template <typename Request, typename Response>
  raftkv::Status Call(uint32_t method_id, const Request& request,
                      Response* response,
                      uint64_t timeout_ms = 5000) {
    if (response == nullptr) {
      return raftkv::Status::InvalidArgument(
          "simulation response is null");
    }

    struct Outcome {
      raftkv::Status status;
      raftkv::RpcFrame frame;
    };
    auto promise = std::make_shared<std::promise<Outcome>>();
    std::future<Outcome> future = promise->get_future();
    RunSync([this, method_id, &request, promise, timeout_ms] {
      client_->Call(
          method_id, request,
          [promise](raftkv::Status status,
                    const raftkv::RpcFrame& frame) {
            promise->set_value(Outcome{std::move(status), frame});
          },
          timeout_ms);
    });

    if (future.wait_for(milliseconds(timeout_ms + 1000)) !=
        std::future_status::ready) {
      return raftkv::Status::Timeout("simulation rpc timed out");
    }
    const Outcome outcome = future.get();
    if (!outcome.status.ok()) {
      return outcome.status;
    }
    if (outcome.frame.method_id != method_id ||
        outcome.frame.msg_type !=
            static_cast<uint8_t>(
                raftkv::RpcMessageType::kResponse)) {
      return raftkv::Status::Corruption(
          "unexpected simulation rpc frame");
    }
    if (!response->ParseFromString(outcome.frame.payload)) {
      return raftkv::Status::Corruption(
          "simulation response protobuf is invalid");
    }
    return raftkv::Status::OK();
  }

 private:
  void RunSync(const std::function<void()>& callback) {
    std::promise<void> done;
    std::future<void> future = done.get_future();
    loop_->RunInLoop([&callback, &done] {
      callback();
      done.set_value();
    });
    future.get();
  }

  void Shutdown() {
    if (!thread_.joinable()) {
      return;
    }
    RunSync([this] {
      if (client_ != nullptr) {
        client_->Disconnect();
        client_.reset();
      }
    });
    loop_->Quit();
    thread_.join();
    loop_ = nullptr;
  }

  raftkv::EventLoop* loop_ = nullptr;
  std::unique_ptr<raftkv::RpcClient> client_;
  std::thread thread_;
};

class PdServerRunner {
 public:
  explicit PdServerRunner(PdConfig config) : config_(std::move(config)) {}

  ~PdServerRunner() { Stop(); }

  PdServerRunner(const PdServerRunner&) = delete;
  PdServerRunner& operator=(const PdServerRunner&) = delete;

  raftkv::Status Start() {
    raftkv::Status status;
    loop_.RunSync([this, &status] {
      status = PdServer::Create(loop_.loop(), config_, &server_);
      if (status.ok()) {
        status = server_->Start();
      }
    });
    return status;
  }

  void Stop() {
    if (server_ == nullptr) {
      return;
    }
    loop_.RunSync([this] {
      if (server_ != nullptr) {
        server_->Stop();
        server_.reset();
      }
    });
  }

  PdServer* server() const { return server_.get(); }

 private:
  PdConfig config_;
  LoopRunner loop_;
  std::unique_ptr<PdServer> server_;
};

std::string SegmentKey(size_t index) {
  std::ostringstream output;
  output << "region-" << std::setw(6) << std::setfill('0') << index;
  return output.str();
}

struct SimRegion {
  proto::Region meta;
  uint64_t leader_peer_id = 0;
  uint64_t approximate_size_bytes = 4096;
  uint64_t read_qps = 10;
  uint64_t write_qps = 1;
};

raftkv::Status ApplyCommand(MetadataStateMachine* machine,
                            uint64_t index,
                            const proto::MetadataCommand& command) {
  std::string encoded;
  if (!command.SerializeToString(&encoded)) {
    return raftkv::Status::Corruption(
        "simulation metadata command cannot be encoded");
  }
  return machine->Apply(index, encoded);
}

proto::MetadataCommand PutStoreCommand(const proto::Store& store) {
  proto::MetadataCommand command;
  command.set_type(proto::METADATA_COMMAND_TYPE_PUT_STORE);
  *command.mutable_store() = store;
  return command;
}

proto::MetadataCommand PutRegionCommand(
    const proto::Region& region, const proto::Peer& leader,
    uint64_t approximate_size_bytes = 4096,
    uint64_t read_qps = 10, uint64_t write_qps = 1) {
  proto::MetadataCommand command;
  command.set_type(proto::METADATA_COMMAND_TYPE_PUT_REGION);
  proto::RegionHeartbeatRequest* heartbeat =
      command.mutable_region_heartbeat();
  *heartbeat->mutable_region() = region;
  *heartbeat->mutable_leader() = leader;
  heartbeat->set_approximate_size_bytes(
      approximate_size_bytes);
  heartbeat->set_read_qps(read_qps);
  heartbeat->set_write_qps(write_qps);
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

proto::MetadataCommand AllocIdCommand(
    uint64_t first_id, uint32_t count) {
  proto::MetadataCommand command;
  command.set_type(proto::METADATA_COMMAND_TYPE_ALLOC_ID_BATCH);
  command.mutable_alloc_id_batch()->set_first_id(first_id);
  command.mutable_alloc_id_batch()->set_count(count);
  return command;
}

class SnapshotFixture {
 public:
  static raftkv::Status Create(const std::string& data_dir,
                               size_t store_count,
                               std::vector<SimRegion>* regions) {
    if (regions == nullptr || store_count < kReplicaCount ||
        store_count > kStoreCount) {
      return raftkv::Status::InvalidArgument(
          "simulation snapshot arguments are invalid");
    }
    regions->clear();

    MetadataStateMachine machine;
    uint64_t next_id = 1;
    const auto allocate_id = [&next_id] { return next_id++; };
    uint64_t log_index = 1;

    for (size_t i = 0; i < store_count; ++i) {
      proto::Store store;
      store.set_id(static_cast<uint64_t>(i + 1));
      store.set_address(Endpoint(
          static_cast<uint16_t>(21000 + i)));
      store.set_state(proto::STORE_STATE_UP);
      store.set_capacity_bytes(kStoreCapacity);
      store.set_available_bytes(kStoreCapacity);
      const raftkv::Status status =
          ApplyCommand(&machine, log_index,
                       PutStoreCommand(store));
      if (!status.ok()) {
        return status;
      }
      ++log_index;
    }

    proto::Region initial;
    initial.set_id(allocate_id());
    initial.set_start_key("");
    initial.set_end_key("");
    initial.mutable_epoch()->set_conf_ver(1);
    initial.mutable_epoch()->set_version(1);
    uint64_t initial_leader_peer_id = 0;
    for (size_t i = 0; i < kReplicaCount; ++i) {
      proto::Peer* peer = initial.add_peers();
      peer->set_id(allocate_id());
      peer->set_store_id(static_cast<uint64_t>(i + 1));
      peer->set_role(proto::PEER_ROLE_VOTER);
      if (i == 0) {
        initial_leader_peer_id = peer->id();
      }
    }
    proto::Peer initial_leader;
    for (const proto::Peer& peer : initial.peers()) {
      if (peer.id() == initial_leader_peer_id) {
        initial_leader = peer;
        break;
      }
    }
    raftkv::Status status =
        ApplyCommand(&machine, log_index,
                     PutRegionCommand(initial, initial_leader));
    if (!status.ok()) {
      return status;
    }
    ++log_index;

    std::vector<proto::Region> leaves;
    leaves.reserve(kRegionCount);
    std::function<raftkv::Status(const proto::Region&, size_t,
                                 size_t)> split_range;
    split_range = [&](const proto::Region& source, size_t begin,
                      size_t end) -> raftkv::Status {
      if (end - begin == 1) {
        leaves.push_back(source);
        return raftkv::Status::OK();
      }

      const size_t middle = begin + (end - begin) / 2;
      proto::Region left;
      left.set_id(allocate_id());
      left.set_start_key(source.start_key());
      left.set_end_key(SegmentKey(middle));
      left.mutable_epoch()->set_conf_ver(
          source.epoch().conf_ver());
      left.mutable_epoch()->set_version(
          source.epoch().version() + 1);

      proto::Region right;
      right.set_id(allocate_id());
      right.set_start_key(left.end_key());
      right.set_end_key(source.end_key());
      right.mutable_epoch()->set_conf_ver(
          source.epoch().conf_ver());
      right.mutable_epoch()->set_version(
          source.epoch().version() + 1);

      uint64_t left_leader_peer_id = 0;
      uint64_t right_leader_peer_id = 0;
      for (const proto::Peer& peer : source.peers()) {
        proto::Peer* left_peer = left.add_peers();
        left_peer->set_id(allocate_id());
        left_peer->set_store_id(peer.store_id());
        left_peer->set_role(proto::PEER_ROLE_VOTER);
        if (peer.store_id() == 1) {
          left_leader_peer_id = left_peer->id();
        }

        proto::Peer* right_peer = right.add_peers();
        right_peer->set_id(allocate_id());
        right_peer->set_store_id(peer.store_id());
        right_peer->set_role(proto::PEER_ROLE_VOTER);
        if (peer.store_id() == 1) {
          right_leader_peer_id = right_peer->id();
        }
      }
      if (left_leader_peer_id == 0 ||
          right_leader_peer_id == 0) {
        return raftkv::Status::Corruption(
            "simulation split leader is missing");
      }

      status = ApplyCommand(
          &machine, log_index,
          SplitRegionCommand(source.id(), left, right));
      if (!status.ok()) {
        return status;
      }
      ++log_index;
      status = split_range(left, begin, middle);
      if (!status.ok()) {
        return status;
      }
      return split_range(right, middle, end);
    };

    status = split_range(initial, 0, kRegionCount);
    if (!status.ok()) {
      return status;
    }

    for (size_t i = 0; i < leaves.size(); ++i) {
      proto::Region balanced = leaves[i];
      balanced.mutable_peers()->Clear();
      balanced.mutable_epoch()->set_conf_ver(
          balanced.epoch().conf_ver() + 1);

      std::vector<proto::Peer> peers;
      for (size_t replica = 0; replica < kReplicaCount; ++replica) {
        proto::Peer peer;
        peer.set_id(allocate_id());
        peer.set_store_id(static_cast<uint64_t>(
            ((i + replica) % store_count) + 1));
        peer.set_role(proto::PEER_ROLE_VOTER);
        peers.push_back(peer);
        *balanced.add_peers() = peer;
      }
      const proto::Peer& leader = peers.front();
      status = ApplyCommand(
          &machine, log_index,
          PutRegionCommand(balanced, leader, 4096, 10, 1));
      if (!status.ok()) {
        return status;
      }
      ++log_index;

      SimRegion simulated;
      simulated.meta = balanced;
      simulated.leader_peer_id = leader.id();
      simulated.approximate_size_bytes = 4096;
      simulated.read_qps = 10;
      simulated.write_qps = 1;
      regions->push_back(std::move(simulated));
    }
    std::sort(
        regions->begin(), regions->end(),
        [](const SimRegion& lhs, const SimRegion& rhs) {
          return lhs.meta.start_key() < rhs.meta.start_key();
        });

    if (next_id <= 1) {
      return raftkv::Status::Corruption(
          "simulation id allocator is empty");
    }
    status = ApplyCommand(
        &machine, log_index,
        AllocIdCommand(1, static_cast<uint32_t>(next_id - 1)));
    if (!status.ok()) {
      return status;
    }
    ++log_index;
    const uint64_t snapshot_index = log_index - 1;

    std::error_code error;
    const std::string raft_dir = data_dir + "/raft";
    const std::string snapshot_root = raft_dir + "/snapshots";
    const std::string snapshot_name =
        "snapshot-" + std::to_string(snapshot_index) + "-1";
    const std::string snapshot_dir =
        snapshot_root + "/" + snapshot_name;
    const std::string state_dir = snapshot_dir + "/state";
    fs::create_directories(state_dir, error);
    if (error) {
      return raftkv::Status::IOError(
          "create simulation snapshot directory: " +
          error.message());
    }

    status = machine.TakeSnapshot(snapshot_index, state_dir);
    if (!status.ok()) {
      return status;
    }
    status = raftkv::PackSnapshotDirectory(
        state_dir, snapshot_dir + "/snapshot.bundle");
    if (!status.ok()) {
      return status;
    }

    std::unique_ptr<raftkv::RaftLog> log;
    status = raftkv::RaftLog::Open(raft_dir, &log);
    if (!status.ok()) {
      return status;
    }
    status = log->SaveHardState(1, std::nullopt);
    if (!status.ok()) {
      return status;
    }
    return log->ResetToSnapshot(snapshot_index, 1);
  }
};

class SimCluster {
 public:
  SimCluster(std::vector<SimRegion> regions, size_t store_count)
      : store_count_(store_count) {
    regions_.reserve(regions.size());
    for (SimRegion& region : regions) {
      const uint64_t id = region.meta.id();
      index_by_region_id_.emplace(id, regions_.size());
      regions_.push_back(std::move(region));
    }
    for (size_t i = 0; i < store_count_; ++i) {
      store_states_.emplace(static_cast<uint64_t>(i + 1),
                            proto::STORE_STATE_UP);
    }
  }

  std::optional<uint64_t> NextRegion(
      uint64_t store_id, size_t lane, size_t lane_count,
      std::mt19937* random) {
    (void)random;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      if (store_states_[store_id] != proto::STORE_STATE_UP) {
        return std::nullopt;
      }

      std::map<uint64_t, size_t> replica_counts;
      std::map<uint64_t, size_t> leader_counts;
      for (const auto& entry : store_states_) {
        if (entry.second == proto::STORE_STATE_UP) {
          replica_counts[entry.first] = 0;
          leader_counts[entry.first] = 0;
        }
      }
      bool has_fault_store = false;
      for (const auto& entry : store_states_) {
        has_fault_store =
            has_fault_store ||
            entry.second != proto::STORE_STATE_UP;
      }
      for (const SimRegion& region : regions_) {
        for (const proto::Peer& peer : region.meta.peers()) {
          const auto count_it =
              replica_counts.find(peer.store_id());
          if (count_it != replica_counts.end()) {
            ++count_it->second;
          }
        }
        const proto::Peer* leader =
            FindPeer(region.meta, region.leader_peer_id);
        if (leader != nullptr) {
          const auto leader_it =
              leader_counts.find(leader->store_id());
          if (leader_it != leader_counts.end()) {
            ++leader_it->second;
          }
        }
      }

      size_t replica_range = 0;
      if (!replica_counts.empty()) {
        const auto replica_minmax = std::minmax_element(
            replica_counts.begin(), replica_counts.end(),
            [](const auto& lhs, const auto& rhs) {
              return lhs.second < rhs.second;
            });
        replica_range =
            replica_minmax.second->second -
            replica_minmax.first->second;
      }
      if (!has_fault_store && leader_counts.size() > 1 &&
          replica_range <= 5) {
        const auto high_leader = std::max_element(
            leader_counts.begin(), leader_counts.end(),
            [](const auto& lhs, const auto& rhs) {
              if (lhs.second != rhs.second) {
                return lhs.second < rhs.second;
              }
              return lhs.first > rhs.first;
            });
        const auto low_leader = std::min_element(
            leader_counts.begin(), leader_counts.end(),
            [](const auto& lhs, const auto& rhs) {
              if (lhs.second != rhs.second) {
                return lhs.second < rhs.second;
              }
              return lhs.first < rhs.first;
            });
        if (high_leader->second > low_leader->second + 1) {
          const SimRegion* transfer_target = nullptr;
          for (const SimRegion& region : regions_) {
            if (active_regions_.count(region.meta.id()) != 0) {
              continue;
            }
            if (region.meta.id() % lane_count != lane) {
              continue;
            }
            const proto::Peer* leader =
                FindPeer(region.meta, region.leader_peer_id);
            if (leader == nullptr ||
                leader->store_id() != high_leader->first ||
                FindVoter(region.meta, low_leader->first) == nullptr) {
              continue;
            }
            if (transfer_target == nullptr ||
                region.meta.id() <
                    transfer_target->meta.id()) {
              transfer_target = &region;
            }
          }
          if (transfer_target != nullptr &&
              store_id == high_leader->first) {
            return transfer_target->meta.id();
          }
        }
      }

      if (!has_fault_store && replica_counts.size() > 1) {
        const auto high = std::max_element(
            replica_counts.begin(), replica_counts.end(),
            [](const auto& lhs, const auto& rhs) {
              if (lhs.second != rhs.second) {
                return lhs.second < rhs.second;
              }
              return lhs.first > rhs.first;
            });
        const auto low = std::min_element(
            replica_counts.begin(), replica_counts.end(),
            [](const auto& lhs, const auto& rhs) {
              if (lhs.second != rhs.second) {
                return lhs.second < rhs.second;
              }
              return lhs.first < rhs.first;
            });
        if (high->second > low->second + 1) {
          const SimRegion* balance_target = nullptr;
          for (const SimRegion& region : regions_) {
            if (active_regions_.count(region.meta.id()) != 0) {
              continue;
            }
            if (region.meta.id() % lane_count != lane) {
              continue;
            }
            if (FindVoter(region.meta, high->first) == nullptr ||
                FindStore(region.meta, low->first) != nullptr) {
              continue;
            }
            if (balance_target == nullptr ||
                region.meta.id() < balance_target->meta.id()) {
              balance_target = &region;
            }
          }
          if (balance_target != nullptr) {
            const proto::Peer* leader = FindPeer(
                balance_target->meta,
                balance_target->leader_peer_id);
            if (leader != nullptr &&
                leader->store_id() == store_id) {
              return balance_target->meta.id();
            }
          }
        }
      }

      const SimRegion* transient = nullptr;
      for (const SimRegion& region : regions_) {
        if (active_regions_.count(region.meta.id()) != 0) {
          continue;
        }
        if (region.meta.id() % lane_count != lane) {
          continue;
        }
        const proto::Peer* leader =
            FindPeer(region.meta, region.leader_peer_id);
        if (leader == nullptr ||
            leader->store_id() != store_id ||
            (region.meta.peers_size() ==
                 static_cast<int>(kReplicaCount) &&
             CountVoters(region.meta) == kReplicaCount)) {
          continue;
        }
        if (transient == nullptr ||
            region.meta.id() < transient->meta.id()) {
          transient = &region;
        }
      }
      if (transient != nullptr) {
        return transient->meta.id();
      }
    }

    std::vector<uint64_t> candidates;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      for (const SimRegion& region : regions_) {
        if (active_regions_.count(region.meta.id()) != 0) {
          continue;
        }
        if (region.meta.id() % lane_count != lane) {
          continue;
        }
        const proto::Peer* leader =
            FindPeer(region.meta, region.leader_peer_id);
        if (leader != nullptr &&
            leader->store_id() == store_id) {
          candidates.push_back(region.meta.id());
        }
      }
    }
    if (candidates.empty()) {
      return std::nullopt;
    }
    std::sort(candidates.begin(), candidates.end());
    uint64_t& cursor = next_region_cursor_[{store_id, lane}];
    const auto next = std::upper_bound(
        candidates.begin(), candidates.end(), cursor);
    const uint64_t selected =
        next == candidates.end() ? candidates.front() : *next;
    cursor = selected;
    return selected;
  }

  bool ActivateRegion(uint64_t store_id, uint64_t region_id) {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto index_it = index_by_region_id_.find(region_id);
    if (index_it == index_by_region_id_.end() ||
        active_regions_.count(region_id) != 0 ||
        store_states_[store_id] != proto::STORE_STATE_UP) {
      return false;
    }
    const SimRegion& region = regions_[index_it->second];
    const proto::Peer* leader =
        FindPeer(region.meta, region.leader_peer_id);
    if (leader == nullptr || leader->store_id() != store_id) {
      return false;
    }
    active_regions_.insert(region_id);
    ++selection_counts_[region_id];
    return true;
  }

  void DeactivateRegion(uint64_t region_id) {
    std::lock_guard<std::mutex> lock(mutex_);
    active_regions_.erase(region_id);
  }

  bool BuildRegionHeartbeat(
      uint64_t store_id, uint64_t region_id,
      proto::RegionHeartbeatRequest* request,
      std::string* error) {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto index_it = index_by_region_id_.find(region_id);
    if (index_it == index_by_region_id_.end()) {
      *error = "region is not present in simulation";
      return false;
    }
    const SimRegion& region = regions_[index_it->second];
    const proto::Peer* leader =
        FindPeer(region.meta, region.leader_peer_id);
    if (leader == nullptr || leader->store_id() != store_id ||
        store_states_[store_id] != proto::STORE_STATE_UP) {
      *error = "region leadership changed before heartbeat";
      return false;
    }

    request->Clear();
    *request->mutable_region() = region.meta;
    *request->mutable_leader() = *leader;
    for (const proto::Peer& peer : region.meta.peers()) {
      const auto state_it = store_states_.find(peer.store_id());
      if (state_it != store_states_.end() &&
          state_it->second != proto::STORE_STATE_UP) {
        *request->add_down_peers() = peer;
      }
    }
    request->set_approximate_size_bytes(
        region.approximate_size_bytes);
    request->set_read_qps(region.read_qps);
    request->set_write_qps(region.write_qps);
    return true;
  }

  void ApplyScheduleCommand(
      uint64_t region_id,
      const proto::RegionHeartbeatResponse& response,
      std::string* error) {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto index_it = index_by_region_id_.find(region_id);
    if (index_it == index_by_region_id_.end()) {
      *error = "scheduled region is missing";
      return;
    }
    SimRegion& region = regions_[index_it->second];
    switch (response.schedule_cmd_case()) {
      case proto::RegionHeartbeatResponse::kChangePeer: {
        const proto::ChangePeerCmd& command =
            response.change_peer();
        if (!command.has_peer()) {
          *error = "change peer command has no peer";
          return;
        }
        if (command.type() ==
            proto::CHANGE_PEER_TYPE_ADD_LEARNER) {
          ++add_learner_commands_;
          command_log_.push_back(
              "add r" + std::to_string(region_id) +
              " store" +
              std::to_string(command.peer().store_id()));
          if (FindStore(region.meta, command.peer().store_id()) !=
              nullptr) {
            *error = "add learner target store already has a peer";
            return;
          }
          *region.meta.add_peers() = command.peer();
          IncrementConfVersion(&region.meta);
        } else if (
            command.type() ==
            proto::CHANGE_PEER_TYPE_PROMOTE_LEARNER) {
          ++promote_commands_;
          command_log_.push_back(
              "promote r" + std::to_string(region_id) +
              " store" +
              std::to_string(command.peer().store_id()));
          proto::Peer* peer = FindMutablePeer(
              &region.meta, command.peer().id(),
              command.peer().store_id());
          if (peer == nullptr ||
              peer->role() != proto::PEER_ROLE_LEARNER) {
            *error = "promote learner target is invalid";
            return;
          }
          peer->set_role(proto::PEER_ROLE_VOTER);
          IncrementConfVersion(&region.meta);
        } else if (
            command.type() ==
            proto::CHANGE_PEER_TYPE_REMOVE_PEER) {
          ++remove_commands_;
          command_log_.push_back(
              "remove r" + std::to_string(region_id) +
              " store" +
              std::to_string(command.peer().store_id()));
          RemovePeer(&region, command.peer().id(),
                     command.peer().store_id(), error);
        } else {
          *error = "unsupported change peer command";
        }
        break;
      }
      case proto::RegionHeartbeatResponse::kTransferLeader: {
        ++transfer_commands_;
        command_log_.push_back(
            "transfer r" + std::to_string(region_id) +
            " store" +
            std::to_string(
                response.transfer_leader().target_store_id()));
        const proto::TransferLeaderCmd& command =
            response.transfer_leader();
        const proto::Peer* target = FindPeer(
            region.meta, command.target_peer_id());
        if (target == nullptr ||
            target->store_id() != command.target_store_id() ||
            target->role() != proto::PEER_ROLE_VOTER) {
          *error = "transfer leader target is invalid";
          return;
        }
        region.leader_peer_id = target->id();
        break;
      }
      case proto::RegionHeartbeatResponse::kSplitRegion:
        unexpected_split_.store(true);
        *error = "unexpected split command in convergence test";
        break;
      case proto::RegionHeartbeatResponse::SCHEDULE_CMD_NOT_SET:
        break;
    }
  }

  proto::StoreHeartbeatRequest BuildStoreHeartbeat(
      uint64_t store_id) {
    std::lock_guard<std::mutex> lock(mutex_);
    uint32_t region_count = 0;
    uint32_t leader_count = 0;
    for (const SimRegion& region : regions_) {
      for (const proto::Peer& peer : region.meta.peers()) {
        if (peer.store_id() == store_id) {
          ++region_count;
          break;
        }
      }
      const proto::Peer* leader =
          FindPeer(region.meta, region.leader_peer_id);
      if (leader != nullptr &&
          leader->store_id() == store_id) {
        ++leader_count;
      }
    }

    proto::StoreHeartbeatRequest request;
    request.set_store_id(store_id);
    request.set_address(Endpoint(
        static_cast<uint16_t>(21000 + store_id - 1)));
    request.set_capacity_bytes(kStoreCapacity);
    request.set_available_bytes(
        kStoreCapacity -
        static_cast<uint64_t>(region_count) * kRegionCost);
    request.set_region_count(region_count);
    request.set_leader_count(leader_count);
    request.set_read_qps(region_count * 10ULL);
    request.set_write_qps(region_count);
    return request;
  }

  void SetStoreState(uint64_t store_id, proto::StoreState state) {
    std::lock_guard<std::mutex> lock(mutex_);
    store_states_[store_id] = state;
    if (state == proto::STORE_STATE_UP) {
      return;
    }
    failure_heartbeat_counts_ = heartbeat_counts_;
    failure_selection_counts_ = selection_counts_;

    std::map<uint64_t, size_t> leader_counts;
    for (const auto& entry : store_states_) {
      if (entry.second == proto::STORE_STATE_UP) {
        leader_counts[entry.first] = 0;
      }
    }
    for (const SimRegion& region : regions_) {
      const proto::Peer* leader =
          FindPeer(region.meta, region.leader_peer_id);
      if (leader != nullptr) {
        const auto count_it =
            leader_counts.find(leader->store_id());
        if (count_it != leader_counts.end()) {
          ++count_it->second;
        }
      }
    }

    // Region Leader 转移到当前负载最低的健康 Voter。
    for (SimRegion& region : regions_) {
      const proto::Peer* leader =
          FindPeer(region.meta, region.leader_peer_id);
      if (leader == nullptr || leader->store_id() != store_id) {
        continue;
      }
      const proto::Peer* target = nullptr;
      for (const proto::Peer& peer : region.meta.peers()) {
        if (peer.role() == proto::PEER_ROLE_VOTER &&
            peer.id() != leader->id() &&
            store_states_[peer.store_id()] == proto::STORE_STATE_UP &&
            (target == nullptr ||
             leader_counts[peer.store_id()] <
                 leader_counts[target->store_id()] ||
             (leader_counts[peer.store_id()] ==
                  leader_counts[target->store_id()] &&
              peer.id() < target->id()))) {
          target = &peer;
        }
      }
      if (target != nullptr) {
        region.leader_peer_id = target->id();
        ++leader_counts[target->store_id()];
      }
    }
  }

  bool StoreIsUp(uint64_t store_id) const {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto it = store_states_.find(store_id);
    return it != store_states_.end() &&
           it->second == proto::STORE_STATE_UP;
  }

  bool UnexpectedSplit() const {
    return unexpected_split_.load();
  }

  void RecordHeartbeat(uint64_t region_id) {
    ++region_heartbeats_;
    std::lock_guard<std::mutex> lock(mutex_);
    ++heartbeat_counts_[region_id];
  }
  void RecordHeartbeatAttempt() { ++heartbeat_attempts_; }
  void RecordHeartbeatFailure(const raftkv::Status& status,
                              const std::string& response_error) {
    ++heartbeat_failures_;
    std::lock_guard<std::mutex> lock(error_mutex_);
    if (!status.ok()) {
      last_heartbeat_error_ = status.ToString();
    } else {
      last_heartbeat_error_ = response_error;
    }
  }
  void RecordCommand() { ++scheduled_commands_; }
  void RecordCommandError() { ++command_errors_; }

  std::string Metrics() const {
    std::string last_error;
    {
      std::lock_guard<std::mutex> lock(error_mutex_);
      last_error = last_heartbeat_error_;
    }
    std::ostringstream output;
    output << "attempts=" << heartbeat_attempts_.load()
           << " heartbeats=" << region_heartbeats_.load()
           << " heartbeat_failures="
           << heartbeat_failures_.load()
           << " commands=" << scheduled_commands_.load()
           << " add=" << add_learner_commands_.load()
           << " promote=" << promote_commands_.load()
           << " transfer=" << transfer_commands_.load()
           << " remove=" << remove_commands_.load()
           << " command_errors=" << command_errors_.load()
           << " last_error=" << last_error;
    return output.str();
  }

  std::string LocalDistribution() const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::map<uint64_t, size_t> replicas;
    for (const auto& entry : store_states_) {
      replicas[entry.first] = 0;
    }
    for (const SimRegion& region : regions_) {
      for (const proto::Peer& peer : region.meta.peers()) {
        ++replicas[peer.store_id()];
      }
    }
    std::ostringstream output;
    for (const auto& entry : replicas) {
      output << entry.first << ":" << entry.second << " ";
    }
    return output.str();
  }

  std::string FaultPeerDetails() const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::ostringstream output;
    for (const SimRegion& region : regions_) {
      bool has_fault_peer = false;
      for (const proto::Peer& peer : region.meta.peers()) {
        const auto state_it = store_states_.find(peer.store_id());
        if (state_it != store_states_.end() &&
            state_it->second != proto::STORE_STATE_UP) {
          has_fault_peer = true;
          break;
        }
      }
      if (!has_fault_peer) {
        continue;
      }

      const proto::Peer* leader =
          FindPeer(region.meta, region.leader_peer_id);
      const auto heartbeat_it =
          heartbeat_counts_.find(region.meta.id());
      const uint64_t heartbeat_count =
          heartbeat_it == heartbeat_counts_.end()
              ? 0
              : heartbeat_it->second;
      const auto baseline_it =
          failure_heartbeat_counts_.find(region.meta.id());
      const uint64_t baseline =
          baseline_it == failure_heartbeat_counts_.end()
              ? 0
              : baseline_it->second;
      const auto selection_it =
          selection_counts_.find(region.meta.id());
      const uint64_t selection_count =
          selection_it == selection_counts_.end()
              ? 0
              : selection_it->second;
      const auto selection_baseline_it =
          failure_selection_counts_.find(region.meta.id());
      const uint64_t selection_baseline =
          selection_baseline_it == failure_selection_counts_.end()
              ? 0
              : selection_baseline_it->second;
      output << region.meta.id()
             << ":leader="
             << (leader == nullptr ? 0 : leader->store_id())
             << ",post_failure_hb="
             << heartbeat_count - baseline
             << ",post_failure_picked="
             << selection_count - selection_baseline
             << ",active="
             << (active_regions_.count(region.meta.id()) != 0)
             << "; ";
    }
    return output.str();
  }

  std::string CommandLog() const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::ostringstream output;
    for (const std::string& line : command_log_) {
      output << line << "; ";
    }
    return output.str();
  }

 private:
  static const proto::Peer* FindPeer(
      const proto::Region& region, uint64_t peer_id) {
    for (const proto::Peer& peer : region.peers()) {
      if (peer.id() == peer_id) {
        return &peer;
      }
    }
    return nullptr;
  }

  static proto::Peer* FindMutablePeer(
      proto::Region* region, uint64_t peer_id,
      uint64_t store_id) {
    for (proto::Peer& peer : *region->mutable_peers()) {
      if (peer.id() == peer_id &&
          peer.store_id() == store_id) {
        return &peer;
      }
    }
    return nullptr;
  }

  static const proto::Peer* FindStore(
      const proto::Region& region, uint64_t store_id) {
    for (const proto::Peer& peer : region.peers()) {
      if (peer.store_id() == store_id) {
        return &peer;
      }
    }
    return nullptr;
  }

  static const proto::Peer* FindVoter(
      const proto::Region& region, uint64_t store_id) {
    for (const proto::Peer& peer : region.peers()) {
      if (peer.store_id() == store_id &&
          peer.role() == proto::PEER_ROLE_VOTER) {
        return &peer;
      }
    }
    return nullptr;
  }

  static size_t CountVoters(const proto::Region& region) {
    size_t count = 0;
    for (const proto::Peer& peer : region.peers()) {
      if (peer.role() == proto::PEER_ROLE_VOTER) {
        ++count;
      }
    }
    return count;
  }

  static void IncrementConfVersion(proto::Region* region) {
    region->mutable_epoch()->set_conf_ver(
        region->epoch().conf_ver() + 1);
  }

  static void RemovePeer(
      SimRegion* region, uint64_t peer_id, uint64_t store_id,
      std::string* error) {
    if (peer_id == region->leader_peer_id) {
      *error = "remove peer targets the current leader";
      return;
    }
    for (int i = 0; i < region->meta.peers_size(); ++i) {
      const proto::Peer& peer = region->meta.peers(i);
      if (peer.id() != peer_id ||
          peer.store_id() != store_id) {
        continue;
      }
      region->meta.mutable_peers()->DeleteSubrange(i, 1);
      IncrementConfVersion(&region->meta);
      return;
    }
    *error = "remove peer target is missing";
  }

  const size_t store_count_;
  mutable std::mutex mutex_;
  std::vector<SimRegion> regions_;
  std::unordered_map<uint64_t, size_t> index_by_region_id_;
  std::map<uint64_t, proto::StoreState> store_states_;
  std::set<uint64_t> active_regions_;
  std::unordered_map<uint64_t, uint64_t> heartbeat_counts_;
  std::unordered_map<uint64_t, uint64_t> failure_heartbeat_counts_;
  std::unordered_map<uint64_t, uint64_t> selection_counts_;
  std::unordered_map<uint64_t, uint64_t> failure_selection_counts_;
  std::map<std::pair<uint64_t, size_t>, uint64_t>
      next_region_cursor_;
  mutable std::vector<std::string> command_log_;
  std::atomic<bool> unexpected_split_{false};
  std::atomic<uint64_t> region_heartbeats_{0};
  std::atomic<uint64_t> heartbeat_attempts_{0};
  std::atomic<uint64_t> heartbeat_failures_{0};
  std::atomic<uint64_t> scheduled_commands_{0};
  std::atomic<uint64_t> add_learner_commands_{0};
  std::atomic<uint64_t> promote_commands_{0};
  std::atomic<uint64_t> transfer_commands_{0};
  std::atomic<uint64_t> remove_commands_{0};
  std::atomic<uint64_t> command_errors_{0};
  mutable std::mutex error_mutex_;
  std::string last_heartbeat_error_;
};

class SimStoreWorker {
 public:
  SimStoreWorker(uint64_t store_id, uint16_t pd_port,
                 SimCluster* cluster, size_t lane,
                 size_t lane_count)
      : store_id_(store_id),
        cluster_(cluster),
        lane_(lane),
        lane_count_(lane_count),
        client_(std::make_unique<ClientRunner>(
            "sim-store-" + std::to_string(store_id) + "-" +
                std::to_string(lane),
            pd_port)) {
    thread_ = std::thread([this] { Run(); });
  }

  ~SimStoreWorker() { Stop(); }

  SimStoreWorker(const SimStoreWorker&) = delete;
  SimStoreWorker& operator=(const SimStoreWorker&) = delete;

  void Stop() {
    if (stop_.exchange(true)) {
      return;
    }
    if (thread_.joinable()) {
      thread_.join();
    }
  }

  bool Registered() const { return registered_.load(); }

 private:
  void Run() {
    std::mt19937 random(static_cast<uint32_t>(
        0x9E3779B9U ^ static_cast<uint32_t>(store_id_)));
    std::uniform_int_distribution<int> delay_distribution(
        0, kMaxHeartbeatDelayMs);
    auto next_store_heartbeat = steady_clock::now();

    while (!stop_.load()) {
      const steady_clock::time_point now = steady_clock::now();
      if (now >= next_store_heartbeat) {
        if (lane_ == 0) {
          SendStoreHeartbeat();
        }
        next_store_heartbeat =
            now + milliseconds(250 + delay_distribution(random));
      }

      std::optional<uint64_t> region_id =
          cluster_->NextRegion(
              store_id_, lane_, lane_count_, &random);
      if (!region_id.has_value()) {
        std::this_thread::sleep_for(milliseconds(2));
        continue;
      }
      if (!cluster_->ActivateRegion(store_id_, *region_id)) {
        continue;
      }
      DriveRegion(*region_id, &delay_distribution, &random);
      cluster_->DeactivateRegion(*region_id);
    }
  }

  void DriveRegion(
      uint64_t region_id,
      std::uniform_int_distribution<int>* delay_distribution,
      std::mt19937* random) {
    for (int step = 0; step < 8 && !stop_.load(); ++step) {
      std::this_thread::sleep_for(
          milliseconds((*delay_distribution)(*random)));

      proto::RegionHeartbeatRequest request;
      std::string build_error;
      if (!cluster_->BuildRegionHeartbeat(
              store_id_, region_id, &request, &build_error)) {
        return;
      }
      proto::RegionHeartbeatResponse response;
      cluster_->RecordHeartbeatAttempt();
      const raftkv::Status call_status = client_->Call(
          kPdRegionHeartbeatRpcMethod, request, &response, 1000);
      if (!call_status.ok() || !response.error().empty()) {
        cluster_->RecordHeartbeatFailure(
            call_status, response.error());
        return;
      }
      cluster_->RecordHeartbeat(region_id);
      if (response.schedule_cmd_case() ==
          proto::RegionHeartbeatResponse::SCHEDULE_CMD_NOT_SET) {
        std::this_thread::sleep_for(milliseconds(25));
        return;
      }
      cluster_->RecordCommand();
      cluster_->ApplyScheduleCommand(
          region_id, response, &build_error);
      if (!build_error.empty()) {
        cluster_->RecordCommandError();
        return;
      }
    }
  }

  void SendStoreHeartbeat() {
    proto::StoreHeartbeatRequest request =
        cluster_->BuildStoreHeartbeat(store_id_);
    proto::StoreHeartbeatResponse response;
    const raftkv::Status status = client_->Call(
        kPdStoreHeartbeatRpcMethod, request, &response, 1000);
    if (status.ok() && response.error().empty()) {
      registered_.store(true);
    }
  }

  const uint64_t store_id_;
  SimCluster* const cluster_;
  const size_t lane_;
  const size_t lane_count_;
  std::unique_ptr<ClientRunner> client_;
  std::atomic<bool> stop_{false};
  std::atomic<bool> registered_{false};
  std::thread thread_;
};

PdConfig MakeConfig(uint16_t port, const std::string& data_dir,
                    size_t max_replicas = kReplicaCount) {
  PdConfig config;
  config.node_id = 1;
  config.listen_address = Endpoint(port);
  config.data_dir = data_dir;
  config.max_replicas = max_replicas;
  config.schedule_interval_ms = 1;
  config.store_heartbeat_timeout_ms = 1500;
  config.max_pending_operators = 200;
  config.tso_lease_window_ms = 3000;
  config.balance_tolerance = 1;
  config.max_region_size_bytes = 1ULL << 30;
  config.max_region_write_qps = 0;
  return config;
}

bool IsLeader(PdServer* server) {
  return server != nullptr &&
         server->GetRaftStatus().role == raftkv::Role::kLeader;
}

struct Distribution {
  std::map<uint64_t, size_t> replicas;
  std::map<uint64_t, size_t> leaders;
  size_t region_count = 0;
  std::string error;

  bool healthy() const { return error.empty(); }
};

void SetError(std::string message, Distribution* out) {
  out->error = std::move(message);
}

bool ReadDistribution(
    ClientRunner* client,
    const std::vector<uint64_t>& expected_stores,
    Distribution* out, bool include_leaders = true) {
  *out = Distribution();
  for (uint64_t store_id : expected_stores) {
    out->replicas[store_id] = 0;
    out->leaders[store_id] = 0;
  }

  proto::ScanRegionsRequest request;
  request.set_start_key("");
  request.set_end_key("");
  request.set_limit(1000);
  proto::ScanRegionsResponse response;
  const raftkv::Status status = client->Call(
      kPdScanRegionsRpcMethod, request, &response);
  if (!status.ok()) {
    SetError(status.ToString(), out);
    return false;
  }
  if (!response.error().empty()) {
    SetError(response.error(), out);
    return false;
  }
  if (response.has_more() ||
      response.regions_size() !=
          static_cast<int>(kRegionCount)) {
    SetError(
        "unexpected region count: " +
            std::to_string(response.regions_size()),
        out);
    return false;
  }

  std::vector<proto::Region> regions(
      response.regions().begin(), response.regions().end());
  std::sort(regions.begin(), regions.end(),
            [](const proto::Region& lhs,
               const proto::Region& rhs) {
              return lhs.start_key() < rhs.start_key();
            });
  if (!regions.front().start_key().empty() ||
      !regions.back().end_key().empty()) {
    SetError("region range does not cover the key space", out);
    return false;
  }
  for (size_t i = 1; i < regions.size(); ++i) {
    if (regions[i - 1].end_key() !=
        regions[i].start_key()) {
      SetError("region range has a gap or overlap", out);
      return false;
    }
  }

  const std::set<uint64_t> allowed(
      expected_stores.begin(), expected_stores.end());
  for (const proto::Region& region : regions) {
    size_t voters = 0;
    std::set<uint64_t> stores;
    for (const proto::Peer& peer : region.peers()) {
      if (peer.role() == proto::PEER_ROLE_VOTER) {
        ++voters;
      }
      if (!stores.insert(peer.store_id()).second) {
        SetError("region has duplicate stores", out);
        return false;
      }
      const auto count_it = out->replicas.find(peer.store_id());
      if (count_it == out->replicas.end() ||
          allowed.count(peer.store_id()) == 0) {
        SetError("region contains an unavailable store", out);
        return false;
      }
      ++count_it->second;
    }
    if (voters != kReplicaCount) {
      if (out->error.empty()) {
        out->error =
            "region " + std::to_string(region.id()) +
            " does not have three healthy voters";
      }
      continue;
    }

    if (include_leaders) {
      proto::GetRegionRequest leader_request;
      leader_request.set_key(region.start_key());
      proto::GetRegionResponse leader_response;
      const raftkv::Status leader_status = client->Call(
          kPdGetRegionRpcMethod, leader_request, &leader_response);
      if (!leader_status.ok()) {
        SetError(leader_status.ToString(), out);
        return false;
      }
      if (!leader_response.error().empty() ||
          leader_response.region().id() != region.id() ||
          leader_response.leader().id() == 0 ||
          leader_response.leader().role() !=
              proto::PEER_ROLE_VOTER) {
        SetError(
            "region leader metadata is invalid for " +
                std::to_string(region.id()),
            out);
        return false;
      }
      const uint64_t leader_store_id =
          leader_response.leader().store_id();
      const auto leader_it = out->leaders.find(leader_store_id);
      if (leader_it == out->leaders.end()) {
        SetError(
            "region leader is on an unavailable store", out);
        return false;
      }
      ++leader_it->second;
    }
  }

  out->region_count = regions.size();
  return out->error.empty();
}

double Variance(const std::map<uint64_t, size_t>& counts) {
  double sum = 0;
  for (const auto& entry : counts) {
    sum += static_cast<double>(entry.second);
  }
  const double mean = sum / counts.size();
  double variance = 0;
  for (const auto& entry : counts) {
    const double delta = static_cast<double>(entry.second) - mean;
    variance += delta * delta;
  }
  return variance / counts.size();
}

size_t Range(const std::map<uint64_t, size_t>& counts) {
  size_t minimum = counts.begin()->second;
  size_t maximum = counts.begin()->second;
  for (const auto& entry : counts) {
    minimum = std::min(minimum, entry.second);
    maximum = std::max(maximum, entry.second);
  }
  return maximum - minimum;
}

bool Balanced(const Distribution& distribution) {
  return distribution.healthy() &&
         Variance(distribution.replicas) <= 1.0 &&
         Variance(distribution.leaders) <= 1.0 &&
         Range(distribution.replicas) <= 1 &&
         Range(distribution.leaders) <= 1;
}

bool ReplicaBalanced(const Distribution& distribution) {
  return Variance(distribution.replicas) <= 1.0 &&
         Range(distribution.replicas) <= 1;
}

std::string Describe(const Distribution& distribution) {
  std::ostringstream output;
  output << "regions=" << distribution.region_count
         << " replicas=";
  for (const auto& entry : distribution.replicas) {
    output << entry.first << ":" << entry.second << " ";
  }
  output << "leaders=";
  for (const auto& entry : distribution.leaders) {
    output << entry.first << ":" << entry.second << " ";
  }
  output << "replica_variance="
         << Variance(distribution.replicas)
         << " leader_variance="
         << Variance(distribution.leaders);
  if (!distribution.error.empty()) {
    output << " error=" << distribution.error;
  }
  return output.str();
}

bool WaitForHealthy(
    ClientRunner* client,
    const SimCluster* cluster,
    const std::vector<uint64_t>& expected_stores,
    Distribution* result) {
  const steady_clock::time_point started = steady_clock::now();
  steady_clock::time_point next_report =
      started + kProgressReportInterval;
  while (true) {
    Distribution replicas;
    if (ReadDistribution(
            client, expected_stores, &replicas, false) &&
        ReplicaBalanced(replicas)) {
      Distribution complete;
      if (ReadDistribution(
              client, expected_stores, &complete, true) &&
          Balanced(complete)) {
        *result = std::move(complete);
        return true;
      }
      *result = std::move(complete);
    } else {
      *result = std::move(replicas);
    }
    const steady_clock::time_point now = steady_clock::now();
    if (now >= next_report) {
      const auto elapsed =
          std::chrono::duration_cast<std::chrono::milliseconds>(
              now - started);
      std::cerr << "waiting_ms=" << elapsed.count()
                << " " << Describe(*result)
                << " local=" << cluster->LocalDistribution()
                << " metrics=" << cluster->Metrics()
                << " fault_peers=" << cluster->FaultPeerDetails()
                << std::endl;
      next_report = now + kProgressReportInterval;
    }
    std::this_thread::sleep_for(milliseconds(50));
  }
}

bool WaitForRegistered(const std::vector<std::vector<
                           std::unique_ptr<SimStoreWorker>>>& workers) {
  return WaitUntil([&workers] {
    for (const auto& lanes : workers) {
      if (lanes.empty()) {
        continue;
      }
      if (!lanes.front()->Registered()) {
        return false;
      }
    }
    return true;
  });
}

std::vector<uint64_t> StoreIds(size_t count) {
  std::vector<uint64_t> stores;
  stores.reserve(count);
  for (size_t i = 0; i < count; ++i) {
    stores.push_back(static_cast<uint64_t>(i + 1));
  }
  return stores;
}

class SimHarness {
 public:
  explicit SimHarness(size_t initial_store_count,
                      size_t worker_store_count)
      : port_(AllocatePort()),
        data_dir_(directory_.Path("pd")),
        config_(MakeConfig(port_, data_dir_)) {
    const raftkv::Status fixture_status =
        SnapshotFixture::Create(
            data_dir_, initial_store_count, &initial_regions_);
    fixture_status_ = fixture_status;
    if (!fixture_status.ok()) {
      return;
    }
    cluster_ = std::make_unique<SimCluster>(
        std::move(initial_regions_), initial_store_count);
    server_ = std::make_unique<PdServerRunner>(config_);
    start_status_ = server_->Start();
    if (!start_status_.ok()) {
      return;
    }
    if (!WaitUntil([this] {
          return IsLeader(server_->server());
        })) {
      start_status_ = raftkv::Status::Timeout(
          "simulation pd leader was not elected");
      return;
    }
    client_ = std::make_unique<ClientRunner>(
        "sim-observer", server_->server()->Port());
    workers_.resize(kStoreCount);
    for (size_t i = 0; i < worker_store_count; ++i) {
      StartWorker(i, static_cast<uint64_t>(i + 1));
    }
    if (!WaitForRegistered(workers_)) {
      start_status_ = raftkv::Status::Timeout(
          "simulation stores did not register");
    }
  }

  ~SimHarness() {
    workers_.clear();
    client_.reset();
    if (server_ != nullptr) {
      server_->Stop();
    }
  }

  SimHarness(const SimHarness&) = delete;
  SimHarness& operator=(const SimHarness&) = delete;

  const raftkv::Status& fixture_status() const {
    return fixture_status_;
  }

  const raftkv::Status& start_status() const {
    return start_status_;
  }

  SimCluster* cluster() { return cluster_.get(); }
  ClientRunner* client() { return client_.get(); }

  SimStoreWorker* worker(size_t index) {
    const auto& lanes = workers_.at(index);
    return lanes.empty() ? nullptr : lanes.front().get();
  }

  void StartWorker(size_t index, uint64_t store_id) {
    std::vector<std::unique_ptr<SimStoreWorker>>& lanes =
        workers_.at(index);
    lanes.clear();
    for (size_t lane = 0; lane < kStoreWorkerLanes; ++lane) {
      lanes.push_back(std::make_unique<SimStoreWorker>(
          store_id, server_->server()->Port(), cluster_.get(),
          lane, kStoreWorkerLanes));
    }
  }

  void StopWorker(size_t index) {
    workers_.at(index).clear();
  }

 private:
  TempDir directory_;
  uint16_t port_;
  std::string data_dir_;
  PdConfig config_;
  raftkv::Status fixture_status_;
  raftkv::Status start_status_;
  std::vector<SimRegion> initial_regions_;
  std::unique_ptr<SimCluster> cluster_;
  std::unique_ptr<PdServerRunner> server_;
  std::unique_ptr<ClientRunner> client_;
  std::vector<std::vector<std::unique_ptr<SimStoreWorker>>>
      workers_;
};

TEST(PdSimClusterTest, ScaleOutConvergesWithFiveStores) {
  SimHarness harness(4, 4);
  ASSERT_TRUE(harness.fixture_status().ok())
      << harness.fixture_status().ToString();
  ASSERT_TRUE(harness.start_status().ok())
      << harness.start_status().ToString();

  Distribution initial;
  const steady_clock::time_point initial_started =
      steady_clock::now();
  const bool initial_ready = WaitForHealthy(
      harness.client(), harness.cluster(), StoreIds(4), &initial);
  const auto initial_elapsed =
      std::chrono::duration_cast<milliseconds>(
          steady_clock::now() - initial_started);
  ASSERT_TRUE(initial_ready)
      << Describe(initial) << " metrics="
      << harness.cluster()->Metrics();

  harness.cluster()->SetStoreState(5, proto::STORE_STATE_UP);
  harness.StartWorker(4, 5);
  ASSERT_TRUE(WaitUntil([&harness] {
    return harness.worker(4) != nullptr &&
           harness.worker(4)->Registered();
  })) << "the fifth simulation store did not register";

  Distribution converged;
  ASSERT_TRUE(WaitForHealthy(
      harness.client(), harness.cluster(), StoreIds(5), &converged))
      << Describe(converged) << " metrics="
      << harness.cluster()->Metrics()
      << " local="
      << harness.cluster()->LocalDistribution()
      << " commands_log="
      << harness.cluster()->CommandLog()
      << " initial_ms=" << initial_elapsed.count();
  EXPECT_FALSE(harness.cluster()->UnexpectedSplit());
}

TEST(PdSimClusterTest, FailedStoreReplicasAreReplaced) {
  SimHarness harness(5, 5);
  ASSERT_TRUE(harness.fixture_status().ok())
      << harness.fixture_status().ToString();
  ASSERT_TRUE(harness.start_status().ok())
      << harness.start_status().ToString();

  Distribution initial;
  ASSERT_TRUE(WaitForHealthy(
      harness.client(), harness.cluster(), StoreIds(5), &initial))
      << Describe(initial) << " metrics="
      << harness.cluster()->Metrics()
      << " local="
      << harness.cluster()->LocalDistribution()
      << " commands_log="
      << harness.cluster()->CommandLog();

  harness.cluster()->SetStoreState(
      5, proto::STORE_STATE_DISCONNECTED);
  harness.StopWorker(4);

  Distribution repaired;
  ASSERT_TRUE(WaitForHealthy(
      harness.client(), harness.cluster(), StoreIds(4), &repaired))
      << Describe(repaired) << " metrics="
      << harness.cluster()->Metrics()
      << " local="
      << harness.cluster()->LocalDistribution()
      << " commands_log="
      << harness.cluster()->CommandLog();
  EXPECT_FALSE(harness.cluster()->UnexpectedSplit());
}

TEST(PdSimClusterTest, RecoveredStoreReturnsToBalancedLoad) {
  SimHarness harness(5, 5);
  ASSERT_TRUE(harness.fixture_status().ok())
      << harness.fixture_status().ToString();
  ASSERT_TRUE(harness.start_status().ok())
      << harness.start_status().ToString();

  Distribution initial;
  ASSERT_TRUE(WaitForHealthy(
      harness.client(), harness.cluster(), StoreIds(5), &initial))
      << Describe(initial) << " metrics="
      << harness.cluster()->Metrics()
      << " local="
      << harness.cluster()->LocalDistribution()
      << " commands_log="
      << harness.cluster()->CommandLog();

  harness.cluster()->SetStoreState(
      5, proto::STORE_STATE_DISCONNECTED);
  harness.StopWorker(4);
  Distribution repaired;
  ASSERT_TRUE(WaitForHealthy(
      harness.client(), harness.cluster(), StoreIds(4), &repaired))
      << Describe(repaired) << " metrics="
      << harness.cluster()->Metrics()
      << " local="
      << harness.cluster()->LocalDistribution()
      << " commands_log="
      << harness.cluster()->CommandLog();

  harness.cluster()->SetStoreState(
      5, proto::STORE_STATE_UP);
  harness.StartWorker(4, 5);

  Distribution recovered;
  ASSERT_TRUE(WaitForHealthy(
      harness.client(), harness.cluster(), StoreIds(5), &recovered))
      << Describe(recovered) << " metrics="
      << harness.cluster()->Metrics()
      << " local="
      << harness.cluster()->LocalDistribution()
      << " commands_log="
      << harness.cluster()->CommandLog();
  EXPECT_FALSE(harness.cluster()->UnexpectedSplit());
}

}  // namespace
}  // namespace raftpd
