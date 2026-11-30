#include "pd_bench_core.h"

#include <arpa/inet.h>
#include <gtest/gtest.h>
#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <future>
#include <memory>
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
#include "raftpd/server/pd_server.h"

namespace raftpd {
namespace {

using std::chrono::milliseconds;
using std::chrono::steady_clock;

namespace fs = std::filesystem;

class TempDir {
 public:
  TempDir() {
    char pattern[] = "/tmp/raftpd-bench-test-XXXXXX";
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
  const steady_clock::time_point deadline =
      steady_clock::now() + timeout;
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
          &loop, "pd-bench-test-client", "127.0.0.1", port);
      client_->Connect();
      ready.set_value(loop_);
      loop.Loop();
      loop_ = nullptr;
    });
    loop_ = future.get();
    if (!WaitUntil([this] { return client_->Connected(); })) {
      Shutdown();
      throw std::runtime_error("pd bench test client failed to connect");
    }
  }

  ~Client() { Shutdown(); }

  Client(const Client&) = delete;
  Client& operator=(const Client&) = delete;

  template <typename Request, typename Response>
  raftkv::Status Call(uint32_t method_id, const Request& request,
                      Response* response,
                      uint64_t timeout_ms = 5000) {
    if (response == nullptr) {
      return raftkv::Status::InvalidArgument(
          "pd bench test response is null");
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
      return raftkv::Status::Timeout(
          "pd bench test rpc timed out");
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
          "unexpected pd bench test rpc frame");
    }
    if (!response->ParseFromString(outcome.frame.payload)) {
      return raftkv::Status::Corruption(
          "pd bench test response protobuf is invalid");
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

PdConfig MakeConfig(uint16_t port, const std::string& data_dir) {
  PdConfig config;
  config.node_id = 1;
  config.listen_address = Endpoint(port);
  config.data_dir = data_dir;
  config.max_replicas = 1;
  config.schedule_interval_ms = 1000;
  config.max_pending_operators = 16;
  config.tso_lease_window_ms = 3000;
  config.balance_tolerance = 1;
  config.max_region_size_bytes = 1ULL << 30;
  config.max_region_write_qps = 0;
  return config;
}

proto::StoreHeartbeatRequest MakeStoreHeartbeat(uint16_t port) {
  proto::StoreHeartbeatRequest request;
  request.set_store_id(10);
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
  region->set_id(20);
  region->set_start_key("");
  region->set_end_key("");
  region->mutable_epoch()->set_conf_ver(1);
  region->mutable_epoch()->set_version(1);
  proto::Peer* peer = region->add_peers();
  peer->set_id(30);
  peer->set_store_id(10);
  peer->set_role(proto::PEER_ROLE_VOTER);
  *request.mutable_leader() = *peer;
  request.set_approximate_size_bytes(4096);
  request.set_read_qps(10);
  request.set_write_qps(5);
  return request;
}

std::vector<char*> Arguments(
    const std::vector<std::string>& values,
    std::vector<std::string>* storage) {
  *storage = values;
  std::vector<char*> arguments;
  arguments.reserve(storage->size());
  for (std::string& value : *storage) {
    arguments.push_back(value.data());
  }
  return arguments;
}

TEST(PdBenchTest, ParsesOptionsAndHelp) {
  std::vector<std::string> storage;
  std::vector<char*> arguments = Arguments(
      {"pd_bench", "--address=127.0.0.1:9100", "--threads", "8",
       "--warmup-ms=250", "--duration-ms=500",
       "--timeout-ms=750", "--batch-count=50",
       "--key-count=20", "--key-prefix=user:",
       "--workload=get-region"},
      &storage);
  bench::Options options;
  bool help = false;
  ASSERT_TRUE(bench::ParseOptions(
                  static_cast<int>(arguments.size()),
                  arguments.data(), &options, &help)
                  .ok());
  EXPECT_FALSE(help);
  EXPECT_EQ(options.host, "127.0.0.1");
  EXPECT_EQ(options.port, 9100U);
  EXPECT_EQ(options.threads, 8U);
  EXPECT_EQ(options.warmup_ms, 250U);
  EXPECT_EQ(options.duration_ms, 500U);
  EXPECT_EQ(options.timeout_ms, 750U);
  EXPECT_EQ(options.batch_count, 50U);
  EXPECT_EQ(options.key_count, 20U);
  EXPECT_EQ(options.key_prefix, "user:");
  EXPECT_EQ(options.workload, bench::Workload::kGetRegion);

  arguments = Arguments({"pd_bench", "--help"}, &storage);
  ASSERT_TRUE(bench::ParseOptions(
                  static_cast<int>(arguments.size()),
                  arguments.data(), &options, &help)
                  .ok());
  EXPECT_TRUE(help);

  arguments = Arguments({"pd_bench", "--duration-ms=0"}, &storage);
  EXPECT_EQ(bench::ParseOptions(
                static_cast<int>(arguments.size()),
                arguments.data(), &options, &help)
                .code(),
            raftkv::Code::kInvalidArgument);
  arguments = Arguments({"pd_bench", "--unknown=1"}, &storage);
  EXPECT_EQ(bench::ParseOptions(
                static_cast<int>(arguments.size()),
                arguments.data(), &options, &help)
                .code(),
            raftkv::Code::kInvalidArgument);
}

TEST(PdBenchTest, SummarizesLatencyAndBuildsRegionKeys) {
  std::vector<uint64_t> latencies;
  for (uint64_t value = 1; value <= 100; ++value) {
    latencies.push_back(value);
  }
  const bench::LatencySummary summary =
      bench::SummarizeLatencies(latencies);
  EXPECT_EQ(summary.p50_ns, 50U);
  EXPECT_EQ(summary.p95_ns, 95U);
  EXPECT_EQ(summary.p99_ns, 99U);
  EXPECT_EQ(summary.max_ns, 100U);
  EXPECT_EQ(bench::SummarizeLatencies({}).p99_ns, 0U);
  EXPECT_EQ(bench::BuildGetRegionKey("user:", 42), "user:42");
}

TEST(PdBenchTest, FormatsCompleteReport) {
  bench::Options options;
  options.threads = 2;
  options.duration_ms = 1000;
  bench::WorkloadResult result;
  result.name = "get-region";
  result.requests = 10;
  result.successes = 10;
  result.elapsed_ns = 1000000000;
  result.latencies_ns = {1000, 2000, 3000};
  const std::string report =
      bench::FormatReport(options, {result});
  EXPECT_NE(
      report.find(
          "workload\trequests\tsuccess\terrors\telapsed_ms"),
      std::string::npos);
  EXPECT_NE(report.find("rpc_qps"), std::string::npos);
  EXPECT_NE(report.find("p50_us"), std::string::npos);
  EXPECT_NE(report.find("p99_us"), std::string::npos);
  EXPECT_NE(report.find("get-region\t10\t10\t0\t1000.000"),
            std::string::npos);
}

TEST(PdBenchTest, RunsAllWorkloadsAgainstLocalPd) {
  const uint16_t port = AllocatePort();
  TempDir data;
  ServerNode server(
      MakeConfig(port, data.Path("pd")));
  ASSERT_TRUE(server.Start().ok());
  ASSERT_TRUE(WaitUntil([&server] {
    return server.server() != nullptr &&
           server.server()->GetRaftStatus().role ==
               raftkv::Role::kLeader;
  }, milliseconds(10000)));

  Client client(server.server()->Port());
  const proto::StoreHeartbeatRequest store_request =
      MakeStoreHeartbeat(port);
  ASSERT_TRUE(WaitUntil([&client, &store_request] {
    proto::StoreHeartbeatResponse response;
    return client
               .Call(kPdStoreHeartbeatRpcMethod,
                     store_request, &response)
               .ok() &&
           response.error().empty();
  }));
  const proto::RegionHeartbeatRequest region_request =
      MakeRegionHeartbeat();
  ASSERT_TRUE(WaitUntil([&client, &region_request] {
    proto::RegionHeartbeatResponse response;
    return client
               .Call(kPdRegionHeartbeatRpcMethod,
                     region_request, &response)
               .ok() &&
           response.error().empty();
  }));
  ASSERT_TRUE(WaitUntil([&client] {
    proto::TsoRequest request;
    request.set_count(1);
    proto::TsoResponse response;
    return client.Call(
                   kPdGetTsoRpcMethod, request, &response)
               .ok() &&
           response.error().empty();
  }));

  bench::Options options;
  options.host = "127.0.0.1";
  options.port = server.server()->Port();
  options.threads = 2;
  options.warmup_ms = 100;
  options.duration_ms = 200;
  options.timeout_ms = 2000;
  options.batch_count = 100;
  options.key_count = 1;

  std::vector<bench::WorkloadResult> results;
  const raftkv::Status status =
      bench::RunBenchmarks(options, &results);
  ASSERT_TRUE(status.ok()) << status.ToString();
  ASSERT_EQ(results.size(), 3U);
  for (const bench::WorkloadResult& result : results) {
    EXPECT_GT(result.successes, 0U) << result.name;
    EXPECT_EQ(result.errors, 0U) << result.last_error;
    EXPECT_FALSE(result.latencies_ns.empty());
  }
}

}  // namespace
}  // namespace raftpd
