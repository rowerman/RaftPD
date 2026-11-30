#include "raftpd/server/pd_server.h"

#include <arpa/inet.h>
#include <gtest/gtest.h>
#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <functional>
#include <future>
#include <memory>
#include <set>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "pd.pb.h"
#include "raftkv/common/status.h"
#include "raftkv/net/event_loop.h"
#include "raftkv/rpc/rpc_client.h"
#include "raftpd/common/pd_methods.h"
#include "raftpd/server/pd_config.h"

namespace raftpd {
namespace {

using std::chrono::milliseconds;
using std::chrono::steady_clock;

namespace fs = std::filesystem;

constexpr uint64_t kStoreId = 10;
constexpr uint64_t kRegionId = 20;
constexpr uint64_t kPeerId = 30;

class TempDir {
 public:
  TempDir() {
    char pattern[] = "/tmp/raftpd-server-test-XXXXXX";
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

std::vector<uint16_t> AllocatePorts(size_t count) {
  std::vector<int> sockets;
  std::vector<uint16_t> ports;
  for (size_t i = 0; i < count; ++i) {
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
    sockets.push_back(fd);
    ports.push_back(ntohs(address.sin_port));
  }
  for (int fd : sockets) {
    ::close(fd);
  }
  return ports;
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
    std::this_thread::sleep_for(milliseconds(20));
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

class Client {
 public:
  explicit Client(uint16_t port) {
    std::promise<raftkv::EventLoop*> ready;
    std::future<raftkv::EventLoop*> future = ready.get_future();
    thread_ = std::thread([this, port, &ready] {
      raftkv::EventLoop loop;
      loop_ = &loop;
      client_ = std::make_unique<raftkv::RpcClient>(
          &loop, "pd-test-client", "127.0.0.1", port);
      client_->Connect();
      ready.set_value(loop_);
      loop.Loop();
      loop_ = nullptr;
    });
    loop_ = future.get();
    if (!WaitUntil([this] { return client_->Connected(); })) {
      RunSync([this] { client_.reset(); });
      loop_->Quit();
      thread_.join();
      loop_ = nullptr;
      throw std::runtime_error("test client failed to connect");
    }
  }

  ~Client() {
    if (!thread_.joinable()) {
      return;
    }
    RunSync([this] {
      client_->Disconnect();
      client_.reset();
    });
    loop_->Quit();
    thread_.join();
  }

  Client(const Client&) = delete;
  Client& operator=(const Client&) = delete;

  template <typename Request, typename Response>
  raftkv::Status Call(uint32_t method_id, const Request& request,
                      Response* response,
                      uint64_t timeout_ms = 5000) {
    if (response == nullptr) {
      return raftkv::Status::InvalidArgument(
          "test response is null");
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
      return raftkv::Status::Timeout("test rpc timed out");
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
          "unexpected test rpc frame");
    }
    if (!response->ParseFromString(outcome.frame.payload)) {
      return raftkv::Status::Corruption(
          "test rpc response protobuf is invalid");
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

  raftkv::EventLoop* loop_ = nullptr;
  std::unique_ptr<raftkv::RpcClient> client_;
  std::thread thread_;
};

class ServerNode {
 public:
  explicit ServerNode(PdConfig config) : config_(std::move(config)) {}

  ~ServerNode() { Stop(); }

  ServerNode(const ServerNode&) = delete;
  ServerNode& operator=(const ServerNode&) = delete;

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

PdConfig MakeConfig(uint64_t node_id, uint16_t port,
                    const std::string& data_dir,
                    std::vector<PdPeer> peers = {}) {
  PdConfig config;
  config.node_id = node_id;
  config.listen_address = Endpoint(port);
  config.pd_peers = std::move(peers);
  config.data_dir = data_dir;
  config.max_replicas = 3;
  config.schedule_interval_ms = 20;
  config.max_pending_operators = 64;
  config.tso_lease_window_ms = 3000;
  config.balance_tolerance = 1;
  config.max_region_size_bytes = 1024;
  config.max_region_write_qps = 0;
  return config;
}

proto::StoreHeartbeatRequest MakeStoreHeartbeat(uint16_t port) {
  proto::StoreHeartbeatRequest request;
  request.set_store_id(kStoreId);
  request.set_address(Endpoint(port));
  request.set_capacity_bytes(1ULL << 30);
  request.set_available_bytes(1ULL << 29);
  request.set_region_count(1);
  request.set_leader_count(1);
  request.set_read_qps(10);
  request.set_write_qps(5);
  return request;
}

proto::RegionHeartbeatRequest MakeRegionHeartbeat() {
  proto::RegionHeartbeatRequest request;
  proto::Region* region = request.mutable_region();
  region->set_id(kRegionId);
  region->set_start_key("");
  region->set_end_key("");
  region->mutable_epoch()->set_conf_ver(1);
  region->mutable_epoch()->set_version(1);
  proto::Peer* peer = region->add_peers();
  peer->set_id(kPeerId);
  peer->set_store_id(kStoreId);
  peer->set_role(proto::PEER_ROLE_VOTER);
  *request.mutable_leader() = *peer;
  request.set_approximate_size_bytes(2048);
  request.set_read_qps(10);
  request.set_write_qps(5);
  return request;
}

bool IsLeader(PdServer* server) {
  return server != nullptr &&
         server->GetRaftStatus().role == raftkv::Role::kLeader;
}

int FindLeader(const std::vector<std::unique_ptr<ServerNode>>& nodes) {
  for (size_t i = 0; i < nodes.size(); ++i) {
    if (IsLeader(nodes[i]->server())) {
      return static_cast<int>(i);
    }
  }
  return -1;
}

bool WaitLeader(const std::vector<std::unique_ptr<ServerNode>>& nodes,
                int excluded) {
  const steady_clock::time_point deadline =
      steady_clock::now() + milliseconds(10000);
  int stable_leader = -1;
  uint64_t stable_term = 0;
  steady_clock::time_point stable_since;
  while (steady_clock::now() < deadline) {
    bool matched_this_round = false;
    for (size_t i = 0; i < nodes.size(); ++i) {
      if (static_cast<int>(i) == excluded ||
          !IsLeader(nodes[i]->server())) {
        continue;
      }
      const raftkv::RaftNodeStatus leader =
          nodes[i]->server()->GetRaftStatus();
      bool all_match = leader.commit_index > 0;
      for (size_t j = 0; j < nodes.size() && all_match; ++j) {
        if (j == i ||
            static_cast<int>(j) == excluded ||
            nodes[j]->server() == nullptr) {
          continue;
        }
        const raftkv::RaftNodeStatus follower =
            nodes[j]->server()->GetRaftStatus();
        all_match =
            follower.current_term == leader.current_term &&
            follower.leader_id == leader.leader_id &&
            follower.commit_index == leader.commit_index;
      }
      if (!all_match) {
        continue;
      }
      matched_this_round = true;

      const auto now = steady_clock::now();
      if (stable_leader != static_cast<int>(i) ||
          stable_term != leader.current_term) {
        stable_leader = static_cast<int>(i);
        stable_term = leader.current_term;
        stable_since = now;
      } else if (now - stable_since >= milliseconds(300)) {
        return true;
      }
    }
    if (!matched_this_round) {
      stable_leader = -1;
      stable_term = 0;
    }
    std::this_thread::sleep_for(milliseconds(20));
  }
  return false;
}

uint64_t PackTso(uint64_t physical_ms, uint64_t logical) {
  return (physical_ms << 18U) | logical;
}

TEST(PdServerTest, ServesMetadataAllocationAndScheduleCommand) {
  const std::vector<uint16_t> ports = AllocatePorts(1);
  TempDir data;
  ServerNode node(MakeConfig(1, ports[0], data.Path("node-1")));
  const raftkv::Status start_status = node.Start();
  ASSERT_TRUE(start_status.ok()) << start_status.ToString();
  ASSERT_TRUE(WaitUntil([&node] {
    return IsLeader(node.server());
  }));

  Client client(node.server()->Port());

  proto::StoreHeartbeatRequest store_request =
      MakeStoreHeartbeat(ports[0]);
  proto::StoreHeartbeatResponse store_response;
  ASSERT_TRUE(client
                  .Call(kPdStoreHeartbeatRpcMethod, store_request,
                        &store_response)
                  .ok());
  EXPECT_TRUE(store_response.error().empty());

  proto::RegionHeartbeatRequest region_request =
      MakeRegionHeartbeat();
  proto::RegionHeartbeatResponse region_response;
  ASSERT_TRUE(client
                  .Call(kPdRegionHeartbeatRpcMethod, region_request,
                        &region_response)
                  .ok());
  EXPECT_TRUE(region_response.error().empty());

  proto::GetRegionRequest get_request;
  get_request.set_key("user:42");
  proto::GetRegionResponse get_response;
  ASSERT_TRUE(client
                  .Call(kPdGetRegionRpcMethod, get_request,
                        &get_response)
                  .ok());
  EXPECT_TRUE(get_response.error().empty());
  EXPECT_EQ(get_response.region().id(), kRegionId);
  EXPECT_EQ(get_response.leader().id(), kPeerId);
  EXPECT_EQ(get_response.leader_store().id(), kStoreId);

  proto::ScanRegionsRequest scan_request;
  scan_request.set_start_key("");
  scan_request.set_end_key("");
  scan_request.set_limit(1);
  proto::ScanRegionsResponse scan_response;
  ASSERT_TRUE(client
                  .Call(kPdScanRegionsRpcMethod, scan_request,
                        &scan_response)
                  .ok());
  EXPECT_TRUE(scan_response.error().empty());
  ASSERT_EQ(scan_response.regions_size(), 1);
  EXPECT_EQ(scan_response.regions(0).id(), kRegionId);
  EXPECT_FALSE(scan_response.has_more());

  proto::AllocIdRequest id_request;
  id_request.set_count(10);
  proto::AllocIdResponse first_ids;
  bool id_ready = false;
  for (int attempt = 0; attempt < 200 && !id_ready; ++attempt) {
    if (client
            .Call(kPdAllocIdRpcMethod, id_request, &first_ids)
            .ok() &&
        first_ids.error().empty()) {
      id_ready = true;
      break;
    }
    std::this_thread::sleep_for(milliseconds(20));
  }
  ASSERT_TRUE(id_ready);
  EXPECT_TRUE(first_ids.error().empty());
  EXPECT_EQ(first_ids.count(), 10U);
  EXPECT_GT(first_ids.first_id(), 0U);

  proto::AllocIdResponse second_ids;
  ASSERT_TRUE(client
                  .Call(kPdAllocIdRpcMethod, id_request, &second_ids)
                  .ok());
  EXPECT_TRUE(second_ids.error().empty());
  EXPECT_GE(second_ids.first_id(), first_ids.first_id() + 10);

  proto::TsoRequest tso_request;
  tso_request.set_count(10);
  proto::TsoResponse tso_response;
  bool tso_ready = false;
  for (int attempt = 0; attempt < 200 && !tso_ready; ++attempt) {
    if (client
            .Call(kPdGetTsoRpcMethod, tso_request, &tso_response)
            .ok() &&
        tso_response.error().empty()) {
      tso_ready = true;
      break;
    }
    std::this_thread::sleep_for(milliseconds(20));
  }
  ASSERT_TRUE(tso_ready);
  EXPECT_TRUE(tso_response.error().empty());
  EXPECT_EQ(tso_response.count(), 10U);
  EXPECT_GT(PackTso(tso_response.physical_ms(),
                    tso_response.logical()) +
                tso_response.count(),
            0U);

  bool observed_split = false;
  for (int attempt = 0; attempt < 100 && !observed_split; ++attempt) {
    proto::RegionHeartbeatResponse scheduled;
    ASSERT_TRUE(client
                    .Call(kPdRegionHeartbeatRpcMethod,
                          region_request, &scheduled)
                    .ok());
    ASSERT_TRUE(scheduled.error().empty());
    observed_split =
        scheduled.schedule_cmd_case() ==
        proto::RegionHeartbeatResponse::kSplitRegion;
    if (!observed_split) {
      std::this_thread::sleep_for(milliseconds(20));
    }
  }
  EXPECT_TRUE(observed_split);

  proto::StoreHeartbeatRequest missing_address =
      MakeStoreHeartbeat(ports[0]);
  missing_address.set_store_id(999);
  missing_address.clear_address();
  proto::StoreHeartbeatResponse invalid_response;
  ASSERT_TRUE(client
                  .Call(kPdStoreHeartbeatRpcMethod, missing_address,
                        &invalid_response)
                  .ok());
  EXPECT_FALSE(invalid_response.error().empty());
}

TEST(PdServerTest, MarksTimedOutStoreAndRecoversOnHeartbeat) {
  const std::vector<uint16_t> ports = AllocatePorts(1);
  TempDir data;
  PdConfig config = MakeConfig(1, ports[0], data.Path("node-1"));
  config.store_heartbeat_timeout_ms = 200;
  config.max_region_size_bytes = 1ULL << 30;
  ServerNode node(std::move(config));
  ASSERT_TRUE(node.Start().ok());
  ASSERT_TRUE(WaitUntil([&node] {
    return IsLeader(node.server());
  }));

  Client client(node.server()->Port());
  const proto::StoreHeartbeatRequest store_request =
      MakeStoreHeartbeat(ports[0]);
  proto::StoreHeartbeatResponse store_response;
  ASSERT_TRUE(client
                  .Call(kPdStoreHeartbeatRpcMethod, store_request,
                        &store_response)
                  .ok());
  ASSERT_TRUE(store_response.error().empty())
      << store_response.error();

  const proto::RegionHeartbeatRequest region_request =
      MakeRegionHeartbeat();
  proto::RegionHeartbeatResponse region_response;
  ASSERT_TRUE(client
                  .Call(kPdRegionHeartbeatRpcMethod, region_request,
                        &region_response)
                  .ok());
  ASSERT_TRUE(region_response.error().empty())
      << region_response.error();

  const auto leader_store = [&client](proto::Store* store) {
    proto::GetRegionRequest request;
    request.set_key("user:42");
    proto::GetRegionResponse response;
    if (!client
             .Call(kPdGetRegionRpcMethod, request, &response)
             .ok() ||
        !response.error().empty() ||
        !response.has_leader_store()) {
      return false;
    }
    *store = response.leader_store();
    return true;
  };

  proto::Store observed;
  ASSERT_TRUE(WaitUntil([&leader_store, &observed] {
    return leader_store(&observed) &&
           observed.state() == proto::STORE_STATE_DISCONNECTED;
  })) << "store was not marked disconnected";

  ASSERT_TRUE(client
                  .Call(kPdStoreHeartbeatRpcMethod, store_request,
                        &store_response)
                  .ok());
  ASSERT_TRUE(store_response.error().empty())
      << store_response.error();
  ASSERT_TRUE(WaitUntil([&leader_store, &observed] {
    return leader_store(&observed) &&
           observed.state() == proto::STORE_STATE_UP;
  })) << "store was not restored to up";
}

TEST(PdServerTest, ThreeNodesFailOverAndRedirectFollowers) {
  const std::vector<uint16_t> ports = AllocatePorts(3);
  std::vector<std::unique_ptr<TempDir>> directories;
  directories.reserve(3);
  for (int i = 0; i < 3; ++i) {
    directories.push_back(std::make_unique<TempDir>());
  }

  std::vector<PdPeer> peers;
  for (size_t i = 0; i < ports.size(); ++i) {
    peers.push_back(
        PdPeer{static_cast<uint64_t>(i + 1), Endpoint(ports[i])});
  }

  std::vector<std::unique_ptr<ServerNode>> nodes;
  for (size_t i = 0; i < ports.size(); ++i) {
    nodes.push_back(std::make_unique<ServerNode>(MakeConfig(
        static_cast<uint64_t>(i + 1), ports[i],
        directories[i]->Path("node"), peers)));
    ASSERT_TRUE(nodes.back()->Start().ok());
  }
  ASSERT_TRUE(WaitLeader(nodes, -1));

  const int first_leader = FindLeader(nodes);
  ASSERT_GE(first_leader, 0);
  const int first_follower = first_leader == 0 ? 1 : 0;
  const uint64_t leader_id =
      static_cast<uint64_t>(first_leader + 1);
  const std::string expected_hint = Endpoint(ports[first_leader]);
  ASSERT_TRUE(WaitUntil([&nodes, first_follower, leader_id] {
    const raftkv::RaftNodeStatus status =
        nodes[first_follower]->server()->GetRaftStatus();
    return status.leader_id == leader_id;
  }));

  Client follower_client(nodes[first_follower]->server()->Port());
  proto::GetRegionRequest get_request;
  get_request.set_key("missing");
  proto::GetRegionResponse follower_response;
  ASSERT_TRUE(follower_client
                  .Call(kPdGetRegionRpcMethod, get_request,
                        &follower_response)
                  .ok());
  EXPECT_FALSE(follower_response.error().empty());
  EXPECT_EQ(follower_response.leader_hint(), expected_hint);

  Client leader_client(nodes[first_leader]->server()->Port());
  proto::StoreHeartbeatRequest store_request =
      MakeStoreHeartbeat(ports[first_leader]);
  proto::StoreHeartbeatResponse store_response;
  const raftkv::Status store_status =
      leader_client.Call(
          kPdStoreHeartbeatRpcMethod, store_request, &store_response);
  const raftkv::RaftNodeStatus leader_status =
      nodes[first_leader]->server()->GetRaftStatus();
  ASSERT_TRUE(store_status.ok())
      << store_status.ToString() << " role="
      << static_cast<int>(leader_status.role)
      << " leader_id=" << leader_status.leader_id
      << " term=" << leader_status.current_term
      << " commit=" << leader_status.commit_index
      << " applied=" << leader_status.last_applied
      << " node_1_commit="
      << nodes[0]->server()->GetRaftStatus().commit_index
      << " node_2_commit="
      << nodes[1]->server()->GetRaftStatus().commit_index
      << " node_3_commit="
      << nodes[2]->server()->GetRaftStatus().commit_index
      << " node_1_role="
      << static_cast<int>(nodes[0]->server()->GetRaftStatus().role)
      << " node_1_term="
      << nodes[0]->server()->GetRaftStatus().current_term
      << " node_2_role="
      << static_cast<int>(nodes[1]->server()->GetRaftStatus().role)
      << " node_2_term="
      << nodes[1]->server()->GetRaftStatus().current_term
      << " node_3_role="
      << static_cast<int>(nodes[2]->server()->GetRaftStatus().role)
      << " node_3_term="
      << nodes[2]->server()->GetRaftStatus().current_term;
  ASSERT_TRUE(store_response.error().empty());

  proto::RegionHeartbeatRequest region_request =
      MakeRegionHeartbeat();
  proto::RegionHeartbeatResponse region_response;
  ASSERT_TRUE(leader_client
                  .Call(kPdRegionHeartbeatRpcMethod, region_request,
                        &region_response)
                  .ok());
  ASSERT_TRUE(region_response.error().empty())
      << region_response.error();

  proto::AllocIdRequest id_request;
  id_request.set_count(10);
  proto::AllocIdResponse first_ids;
  ASSERT_TRUE(leader_client
                  .Call(kPdAllocIdRpcMethod, id_request, &first_ids)
                  .ok());
  ASSERT_TRUE(first_ids.error().empty());

  proto::TsoRequest tso_request;
  tso_request.set_count(10);
  proto::TsoResponse first_tso;
  ASSERT_TRUE(leader_client
                  .Call(kPdGetTsoRpcMethod, tso_request, &first_tso)
                  .ok());
  ASSERT_TRUE(first_tso.error().empty());
  const uint64_t first_timestamp =
      PackTso(first_tso.physical_ms(), first_tso.logical());

  nodes[first_leader]->Stop();
  ASSERT_TRUE(WaitLeader(nodes, first_leader));
  const int second_leader = FindLeader(nodes);
  ASSERT_GE(second_leader, 0);
  ASSERT_NE(second_leader, first_leader);
  EXPECT_NE(static_cast<uint64_t>(second_leader + 1), leader_id);

  Client second_client(nodes[second_leader]->server()->Port());
  proto::AllocIdResponse second_ids;
  bool allocation_ready = false;
  for (int attempt = 0; attempt < 200 && !allocation_ready; ++attempt) {
    if (second_client
            .Call(kPdAllocIdRpcMethod, id_request, &second_ids)
            .ok() &&
        second_ids.error().empty()) {
      allocation_ready = true;
      break;
    }
    std::this_thread::sleep_for(milliseconds(20));
  }
  ASSERT_TRUE(allocation_ready);
  EXPECT_GE(second_ids.first_id(), first_ids.first_id() + 1000);

  proto::TsoResponse second_tso;
  bool tso_ready = false;
  for (int attempt = 0; attempt < 200 && !tso_ready; ++attempt) {
    if (second_client
            .Call(kPdGetTsoRpcMethod, tso_request, &second_tso)
            .ok() &&
        second_tso.error().empty()) {
      tso_ready = true;
      break;
    }
    std::this_thread::sleep_for(milliseconds(20));
  }
  ASSERT_TRUE(tso_ready);
  EXPECT_GT(PackTso(second_tso.physical_ms(),
                    second_tso.logical()),
            first_timestamp);
}

}  // namespace
}  // namespace raftpd
