#include "raftpd/integration/kv_agent.h"

#include <algorithm>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <functional>
#include <future>
#include <iostream>
#include <limits>
#include <map>
#include <memory>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "pd.pb.h"
#include "raftkv/net/event_loop.h"
#include "raftkv/rpc/kv_methods.h"
#include "raftkv/rpc/rpc_client.h"
#include "raftpd/common/pd_methods.h"
#include "rpc_kv.pb.h"

namespace raftpd {
namespace integration {
namespace {

using std::chrono::milliseconds;
using std::chrono::steady_clock;
namespace kv_proto = raftkv::proto;

template <typename Integer>
raftkv::Status ParseUnsigned(
    std::string_view text, Integer* output) {
  if (text.empty() || output == nullptr) {
    return raftkv::Status::InvalidArgument(
        "pd_kv_agent integer is empty");
  }
  Integer parsed = 0;
  const auto result =
      std::from_chars(text.data(), text.data() + text.size(), parsed);
  if (result.ec != std::errc() ||
      result.ptr != text.data() + text.size()) {
    return raftkv::Status::InvalidArgument(
        "pd_kv_agent integer is invalid: " + std::string(text));
  }
  *output = parsed;
  return raftkv::Status::OK();
}

raftkv::Status ParseEndpoint(
    std::string_view text, AgentEndpoint* endpoint) {
  const size_t separator = text.rfind(':');
  if (separator == std::string_view::npos ||
      separator == 0 ||
      text.find(':') != separator) {
    return raftkv::Status::InvalidArgument(
        "pd_kv_agent endpoint is invalid: " + std::string(text));
  }
  uint32_t port = 0;
  const raftkv::Status status =
      ParseUnsigned(text.substr(separator + 1), &port);
  if (!status.ok() || port == 0 || port > 65535) {
    return raftkv::Status::InvalidArgument(
        "pd_kv_agent endpoint port is invalid");
  }
  endpoint->host = std::string(text.substr(0, separator));
  endpoint->port = static_cast<uint16_t>(port);
  return raftkv::Status::OK();
}

raftkv::Status ParsePdEndpoints(
    std::string_view text,
    std::vector<AgentEndpoint>* endpoints) {
  endpoints->clear();
  size_t begin = 0;
  while (begin <= text.size()) {
    const size_t end = text.find(',', begin);
    const std::string_view item = text.substr(
        begin, end == std::string_view::npos
                   ? std::string_view::npos
                   : end - begin);
    AgentEndpoint endpoint;
    const raftkv::Status status =
        ParseEndpoint(item, &endpoint);
    if (!status.ok()) {
      return status;
    }
    endpoints->push_back(std::move(endpoint));
    if (end == std::string_view::npos) {
      break;
    }
    begin = end + 1;
    if (begin == text.size()) {
      return raftkv::Status::InvalidArgument(
          "pd_kv_agent endpoint list has an empty entry");
    }
  }
  if (endpoints->empty()) {
    return raftkv::Status::InvalidArgument(
        "pd_kv_agent endpoint list is empty");
  }
  return raftkv::Status::OK();
}

raftkv::Status ParseKvNodes(
    std::string_view text,
    std::vector<AgentKvNode>* nodes) {
  nodes->clear();
  std::unordered_map<uint64_t, bool> ids;
  size_t begin = 0;
  while (begin <= text.size()) {
    const size_t end = text.find(',', begin);
    const std::string_view item = text.substr(
        begin, end == std::string_view::npos
                   ? std::string_view::npos
                   : end - begin);
    const size_t separator = item.find('@');
    if (separator == std::string_view::npos ||
        separator == 0 || separator + 1 == item.size()) {
      return raftkv::Status::InvalidArgument(
          "pd_kv_agent kv node is invalid");
    }
    AgentKvNode node;
    const raftkv::Status id_status = ParseUnsigned(
        item.substr(0, separator), &node.node_id);
    if (!id_status.ok() || node.node_id == 0 ||
        node.node_id > std::numeric_limits<uint32_t>::max() ||
        !ids.emplace(node.node_id, true).second) {
      return raftkv::Status::InvalidArgument(
          "pd_kv_agent kv node id is invalid");
    }
    const raftkv::Status endpoint_status =
        ParseEndpoint(item.substr(separator + 1),
                      &node.endpoint);
    if (!endpoint_status.ok()) {
      return endpoint_status;
    }
    nodes->push_back(std::move(node));
    if (end == std::string_view::npos) {
      break;
    }
    begin = end + 1;
    if (begin == text.size()) {
      return raftkv::Status::InvalidArgument(
          "pd_kv_agent kv node list has an empty entry");
    }
  }
  if (nodes->empty()) {
    return raftkv::Status::InvalidArgument(
        "pd_kv_agent kv node list is empty");
  }
  return raftkv::Status::OK();
}

class LoopClient {
 public:
  LoopClient(std::string name, AgentEndpoint endpoint) {
    std::promise<raftkv::EventLoop*> ready;
    std::future<raftkv::EventLoop*> future = ready.get_future();
    thread_ = std::thread(
        [this, name = std::move(name),
         endpoint = std::move(endpoint), &ready] {
          raftkv::EventLoop loop;
          loop_ = &loop;
          client_ = std::make_unique<raftkv::RpcClient>(
              &loop, std::move(name), endpoint.host,
              endpoint.port);
          client_->Connect();
          ready.set_value(loop_);
          loop.Loop();
          loop_ = nullptr;
        });
    loop_ = future.get();
  }

  ~LoopClient() { Shutdown(); }

  LoopClient(const LoopClient&) = delete;
  LoopClient& operator=(const LoopClient&) = delete;

  bool connected() const { return client_->Connected(); }

  template <typename Request, typename Response>
  raftkv::Status Call(uint32_t method_id, const Request& request,
                      Response* response, uint64_t timeout_ms) const {
    if (!client_->Connected()) {
      return raftkv::Status::IOError(
          "pd_kv_agent client is disconnected");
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
          "pd_kv_agent rpc timed out");
    }
    const Outcome outcome = future.get();
    if (!outcome.status.ok()) {
      return outcome.status;
    }
    if (outcome.frame.method_id != method_id ||
        outcome.frame.msg_type !=
            static_cast<uint8_t>(
                raftkv::RpcMessageType::kResponse) ||
        !response->ParseFromString(outcome.frame.payload)) {
      return raftkv::Status::Corruption(
          "pd_kv_agent received an invalid rpc response");
    }
    return raftkv::Status::OK();
  }

 private:
  void RunSync(const std::function<void()>& callback) const {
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
    if (loop_ != nullptr) {
      RunSync([this] {
        if (client_ != nullptr) {
          client_->Disconnect();
          client_.reset();
        }
      });
      loop_->Quit();
    }
    thread_.join();
    loop_ = nullptr;
  }

  raftkv::EventLoop* loop_ = nullptr;
  std::unique_ptr<raftkv::RpcClient> client_;
  std::thread thread_;
};

raftkv::Status KvResponseStatus(
    const kv_proto::KvAdminResponse& response) {
  switch (response.status()) {
    case kv_proto::STATUS_CODE_OK:
      return raftkv::Status::OK();
    case kv_proto::STATUS_CODE_NOT_FOUND:
      return raftkv::Status::NotFound(response.message());
    case kv_proto::STATUS_CODE_NOT_LEADER:
      return raftkv::Status::NotLeader(response.message());
    case kv_proto::STATUS_CODE_TIMEOUT:
      return raftkv::Status::Timeout(response.message());
    case kv_proto::STATUS_CODE_INTERNAL:
      return raftkv::Status::IOError(response.message());
    case kv_proto::STATUS_CODE_INVALID_ARGUMENT:
      return raftkv::Status::InvalidArgument(response.message());
    default:
      return raftkv::Status::Corruption(
          "pd_kv_agent unknown kv status");
  }
}

raftkv::Status ApplyKvAdmin(
    LoopClient* leader, uint64_t timeout_ms,
    kv_proto::KvAdminCommandType type, uint32_t node_id) {
  kv_proto::KvAdminRequest request;
  request.set_type(type);
  if (type != kv_proto::KV_ADMIN_COMMAND_TYPE_STEP_DOWN) {
    request.set_node_id(node_id);
  }
  kv_proto::KvAdminResponse response;
  const raftkv::Status call_status = leader->Call(
      raftkv::kKvAdminRpcMethod, request, &response, timeout_ms);
  return call_status.ok() ? KvResponseStatus(response)
                          : call_status;
}

template <typename Response>
raftkv::Status CallPd(
    const std::vector<std::unique_ptr<LoopClient>>& clients,
    size_t* preferred, uint32_t method_id,
    const google::protobuf::Message& request,
    Response* response, uint64_t timeout_ms) {
  raftkv::Status last_status =
      raftkv::Status::IOError("pd_kv_agent has no PD endpoint");
  for (size_t attempt = 0; attempt < clients.size(); ++attempt) {
    const size_t index =
        (*preferred + attempt) % clients.size();
    const raftkv::Status call_status = clients[index]->Call(
        method_id, request, response, timeout_ms);
    if (!call_status.ok()) {
      last_status = call_status;
      continue;
    }
    if (response->error().empty()) {
      *preferred = index;
      return raftkv::Status::OK();
    }
    last_status = raftkv::Status::NotLeader(
        response->error());
  }
  return last_status;
}

std::string VoterList(const std::vector<uint32_t>& voters) {
  std::ostringstream output;
  for (size_t i = 0; i < voters.size(); ++i) {
    if (i != 0) {
      output << ',';
    }
    output << voters[i];
  }
  return output.str();
}

bool Contains(
    const std::vector<uint32_t>& values, uint32_t value) {
  return std::find(values.begin(), values.end(), value) !=
         values.end();
}

LoopClient* FindClient(
    const std::vector<std::unique_ptr<LoopClient>>& clients,
    const KvAgentConfig& config, uint64_t node_id) {
  for (size_t i = 0; i < config.kv_nodes.size(); ++i) {
    if (config.kv_nodes[i].node_id == node_id) {
      return clients[i].get();
    }
  }
  return nullptr;
}

void ApplyRegionCommand(
    const proto::RegionHeartbeatResponse& response,
    const kv_proto::KvStatusResponse& leader_status,
    const KvAgentConfig& config,
    const std::vector<std::unique_ptr<LoopClient>>& kv_clients,
    std::unordered_map<uint64_t, uint64_t>* node_peer_ids,
    uint64_t* membership_version,
    steady_clock::time_point* last_step_down) {
  const uint64_t leader_node_id = leader_status.node_id();
  LoopClient* leader =
      FindClient(kv_clients, config, leader_node_id);
  if (leader == nullptr) {
    return;
  }

  raftkv::Status status = raftkv::Status::OK();
  std::string action;
  bool is_step_down = false;
  if (response.schedule_cmd_case() ==
      proto::RegionHeartbeatResponse::kTransferLeader) {
    const steady_clock::time_point now = steady_clock::now();
    if (*last_step_down != steady_clock::time_point{} &&
        now - *last_step_down < std::chrono::seconds(5)) {
      return;
    }
    is_step_down = true;
    action = "step_down";
    status = ApplyKvAdmin(
        leader, config.timeout_ms,
        kv_proto::KV_ADMIN_COMMAND_TYPE_STEP_DOWN, 0);
    const uint64_t target_store =
        response.transfer_leader().target_store_id();
    if (status.ok()) {
      LoopClient* target =
          FindClient(kv_clients, config, target_store);
      if (target == nullptr) {
        status = raftkv::Status::NotFound(
            "transfer target client is missing");
      } else {
        status = ApplyKvAdmin(
            target, config.timeout_ms,
            kv_proto::KV_ADMIN_COMMAND_TYPE_CAMPAIGN,
            static_cast<uint32_t>(target_store));
      }
    }
  } else if (
      response.schedule_cmd_case() ==
      proto::RegionHeartbeatResponse::kChangePeer) {
    const proto::ChangePeerCmd& command = response.change_peer();
    const uint64_t store_id = command.peer().store_id();
    if (command.type() ==
        proto::CHANGE_PEER_TYPE_ADD_LEARNER) {
      (*node_peer_ids)[store_id] = command.peer().id();
      action = "add_voter store=" + std::to_string(store_id);
      status = ApplyKvAdmin(
          leader, config.timeout_ms,
          kv_proto::KV_ADMIN_COMMAND_TYPE_ADD_VOTER,
          static_cast<uint32_t>(store_id));
    } else if (
        command.type() ==
        proto::CHANGE_PEER_TYPE_REMOVE_PEER) {
      action = "remove_voter store=" + std::to_string(store_id);
      status = ApplyKvAdmin(
          leader, config.timeout_ms,
          kv_proto::KV_ADMIN_COMMAND_TYPE_REMOVE_VOTER,
          static_cast<uint32_t>(store_id));
    } else if (
        command.type() ==
        proto::CHANGE_PEER_TYPE_PROMOTE_LEARNER) {
      action = "promote store=" + std::to_string(store_id);
      status = Contains(
                   std::vector<uint32_t>(
                       leader_status.voters().begin(),
                       leader_status.voters().end()),
                   static_cast<uint32_t>(store_id))
                   ? raftkv::Status::OK()
                   : raftkv::Status::Timeout(
                         "voter is not ready");
    }
  }

  if (!action.empty()) {
    if (status.ok()) {
      if (is_step_down) {
        *last_step_down = steady_clock::now();
      }
      if (action.rfind("add_voter", 0) == 0 ||
          action.rfind("remove_voter", 0) == 0) {
        ++*membership_version;
      }
      std::cout << "[pd_kv_agent] applied " << action << '\n'
                << std::flush;
    } else if (status.code() != raftkv::Code::kNotLeader &&
               status.code() != raftkv::Code::kTimeout) {
      std::cerr << "[pd_kv_agent] " << action
                << " failed: " << status.ToString() << '\n'
                << std::flush;
    }
  }
}

}  // namespace

raftkv::Status ParseKvAgentCommandLine(
    int argc, char** argv, KvAgentConfig* config,
    bool* help_requested) {
  if (config == nullptr || help_requested == nullptr) {
    return raftkv::Status::InvalidArgument(
        "pd_kv_agent option output is null");
  }
  KvAgentConfig parsed;
  *help_requested = false;
  bool has_pd_endpoints = false;
  bool has_kv_nodes = false;

  for (int i = 1; i < argc; ++i) {
    const std::string_view argument = argv[i];
    if (argument == "--help" || argument == "-h") {
      *help_requested = true;
      *config = std::move(parsed);
      return raftkv::Status::OK();
    }
    if (argument.size() < 3 ||
        argument.substr(0, 2) != "--") {
      return raftkv::Status::InvalidArgument(
          "pd_kv_agent argument is invalid");
    }
    const size_t separator = argument.find('=');
    const std::string_view name =
        argument.substr(2, separator == std::string_view::npos
                               ? std::string_view::npos
                               : separator - 2);
    std::string_view value;
    if (separator != std::string_view::npos) {
      value = argument.substr(separator + 1);
    } else if (i + 1 < argc) {
      value = argv[++i];
    } else {
      return raftkv::Status::InvalidArgument(
          "pd_kv_agent option value is missing");
    }

    raftkv::Status status;
    if (name == "pd-endpoints") {
      status = ParsePdEndpoints(value, &parsed.pd_endpoints);
      has_pd_endpoints = status.ok();
    } else if (name == "kv-nodes") {
      status = ParseKvNodes(value, &parsed.kv_nodes);
      has_kv_nodes = status.ok();
    } else if (name == "region-id") {
      status = ParseUnsigned(value, &parsed.region_id);
    } else if (name == "interval-ms") {
      status = ParseUnsigned(value, &parsed.interval_ms);
    } else if (name == "timeout-ms") {
      status = ParseUnsigned(value, &parsed.timeout_ms);
    } else if (name == "capacity-bytes") {
      status =
          ParseUnsigned(value, &parsed.store_capacity_bytes);
    } else {
      return raftkv::Status::InvalidArgument(
          "pd_kv_agent option is unknown: " + std::string(name));
    }
    if (!status.ok()) {
      return status;
    }
  }

  if (!has_pd_endpoints || !has_kv_nodes ||
      parsed.region_id == 0 || parsed.interval_ms == 0 ||
      parsed.timeout_ms == 0 ||
      parsed.store_capacity_bytes == 0) {
    return raftkv::Status::InvalidArgument(
        "pd_kv_agent required options are invalid");
  }
  *config = std::move(parsed);
  return raftkv::Status::OK();
}

raftkv::Status RunKvAgent(
    const KvAgentConfig& config,
    const std::atomic<bool>* stop) {
  if (stop == nullptr || config.pd_endpoints.empty() ||
      config.kv_nodes.empty()) {
    return raftkv::Status::InvalidArgument(
        "pd_kv_agent configuration is invalid");
  }

  std::vector<std::unique_ptr<LoopClient>> pd_clients;
  pd_clients.reserve(config.pd_endpoints.size());
  for (size_t i = 0; i < config.pd_endpoints.size(); ++i) {
    pd_clients.push_back(std::make_unique<LoopClient>(
        "pd-agent-" + std::to_string(i),
        config.pd_endpoints[i]));
  }
  std::vector<std::unique_ptr<LoopClient>> kv_clients;
  kv_clients.reserve(config.kv_nodes.size());
  for (const AgentKvNode& node : config.kv_nodes) {
    kv_clients.push_back(std::make_unique<LoopClient>(
        "pd-agent-kv-" + std::to_string(node.node_id),
        node.endpoint));
  }

  std::unordered_map<uint64_t, uint64_t> node_peer_ids;
  for (const AgentKvNode& node : config.kv_nodes) {
    node_peer_ids.emplace(node.node_id, node.node_id);
  }
  uint64_t membership_version = 1;
  steady_clock::time_point last_step_down{};
  size_t preferred_pd = 0;
  std::string last_summary;
  steady_clock::time_point next_report = steady_clock::now();

  while (!stop->load(std::memory_order_acquire)) {
    std::map<uint64_t, kv_proto::KvStatusResponse> statuses;
    std::vector<uint32_t> voters;
    uint64_t leader_node_id = 0;
    for (size_t i = 0; i < config.kv_nodes.size(); ++i) {
      kv_proto::KvStatusRequest request;
      kv_proto::KvStatusResponse response;
      const raftkv::Status status = kv_clients[i]->Call(
          raftkv::kKvStatusRpcMethod, request, &response,
          config.timeout_ms);
      if (!status.ok() ||
          response.status() != kv_proto::STATUS_CODE_OK) {
        continue;
      }
      const uint64_t node_id = config.kv_nodes[i].node_id;
      if (response.role() == kv_proto::KV_NODE_ROLE_LEADER &&
          response.leader_id() == node_id) {
        leader_node_id = node_id;
        voters.assign(
            response.voters().begin(), response.voters().end());
      }
      statuses.emplace(node_id, std::move(response));
    }

    for (const AgentKvNode& node :
         config.kv_nodes) {
      const auto status_it = statuses.find(node.node_id);
      if (status_it == statuses.end()) {
        continue;
      }
      proto::StoreHeartbeatRequest request;
      request.set_store_id(node.node_id);
      request.set_address(
          node.endpoint.host + ":" +
          std::to_string(node.endpoint.port));
      request.set_capacity_bytes(config.store_capacity_bytes);
      const bool has_region =
          std::find(voters.begin(), voters.end(),
                    static_cast<uint32_t>(node.node_id)) !=
          voters.end();
      request.set_available_bytes(
          config.store_capacity_bytes -
          (has_region ? (64ULL << 20) : 0));
      request.set_region_count(has_region ? 1 : 0);
      request.set_leader_count(
          node.node_id == leader_node_id ? 1 : 0);
      request.set_read_qps(0);
      request.set_write_qps(0);
      proto::StoreHeartbeatResponse response;
      (void)CallPd(
          pd_clients, &preferred_pd,
          kPdStoreHeartbeatRpcMethod, request, &response,
          config.timeout_ms);
    }

    if (leader_node_id != 0 && !voters.empty()) {
      proto::RegionHeartbeatRequest request;
      proto::Region* region = request.mutable_region();
      region->set_id(config.region_id);
      region->set_start_key("");
      region->set_end_key("");
      region->mutable_epoch()->set_conf_ver(membership_version);
      region->mutable_epoch()->set_version(1);

      std::sort(voters.begin(), voters.end());
      for (uint32_t node_id : voters) {
        proto::Peer* peer = region->add_peers();
        const auto peer_it =
            node_peer_ids.find(node_id);
        peer->set_id(peer_it == node_peer_ids.end()
                         ? node_id
                         : peer_it->second);
        peer->set_store_id(node_id);
        peer->set_role(proto::PEER_ROLE_VOTER);
        if (statuses.count(node_id) == 0) {
          *request.add_down_peers() = *peer;
        }
      }
      const auto leader_peer_it =
          node_peer_ids.find(leader_node_id);
      request.mutable_leader()->set_id(
          leader_peer_it == node_peer_ids.end()
              ? leader_node_id
              : leader_peer_it->second);
      request.mutable_leader()->set_store_id(leader_node_id);
      request.mutable_leader()->set_role(
          proto::PEER_ROLE_VOTER);
      request.set_approximate_size_bytes(0);
      request.set_read_qps(0);
      request.set_write_qps(0);

      proto::RegionHeartbeatResponse response;
      const raftkv::Status heartbeat_status = CallPd(
          pd_clients, &preferred_pd,
          kPdRegionHeartbeatRpcMethod, request, &response,
          config.timeout_ms);
      if (heartbeat_status.ok()) {
        const auto leader_it =
            statuses.find(leader_node_id);
        if (leader_it != statuses.end()) {
          ApplyRegionCommand(
              response, leader_it->second, config, kv_clients,
              &node_peer_ids, &membership_version,
              &last_step_down);
        }
      }
    }

    const steady_clock::time_point now = steady_clock::now();
    const std::string summary =
        "leader=" + std::to_string(leader_node_id) +
        " voters=" + VoterList(voters);
    if (now >= next_report || summary != last_summary) {
      std::cout << "[pd_kv_agent] " << summary << '\n'
                << std::flush;
      last_summary = summary;
      next_report = now + std::chrono::seconds(2);
    }
    std::this_thread::sleep_for(
        milliseconds(config.interval_ms));
  }
  return raftkv::Status::OK();
}

}  // namespace integration
}  // namespace raftpd
