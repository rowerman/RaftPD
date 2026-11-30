#include "raftpd/server/pd_server.h"

#include <arpa/inet.h>

#include <algorithm>
#include <charconv>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <filesystem>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <vector>

#include "raftkv/net/event_loop.h"
#include "raftkv/raft/raft_log.h"
#include "raftkv/rpc/rpc_server.h"
#include "raftkv/server/real_raft_transport.h"
#include "raftpd/common/pd_methods.h"
#include "raftpd/metadata/id_allocator.h"
#include "raftpd/metadata/metadata_state_machine.h"
#include "raftpd/schedule/balance_schedulers.h"
#include "raftpd/schedule/operator_controller.h"
#include "raftpd/schedule/replica_checker.h"
#include "raftpd/schedule/split_checker.h"
#include "raftpd/tso/lease_manager.h"
#include "raftpd/tso/tso_allocator.h"

namespace raftpd {
namespace {

using Clock = std::chrono::steady_clock;

inline constexpr size_t kMaxScanLimit = 1000;
inline constexpr size_t kHandlerThreads = 4;
inline constexpr uint64_t kProposalTimeoutMs = 5000;
inline constexpr uint64_t kScheduleOperatorTimeoutMs = 30000;

struct Endpoint {
  std::string host;
  uint16_t port = 0;
};

struct ProposalResult {
  std::mutex mutex;
  std::condition_variable cv;
  bool completed = false;
  raftkv::Status status;
};

// 将需要等待 Raft 的 Handler 移出网络 EventLoop。
class TaskExecutor {
 public:
  using Task = std::function<void()>;

  explicit TaskExecutor(size_t thread_count) {
    for (size_t i = 0; i < thread_count; ++i) {
      threads_.emplace_back([this] { Run(); });
    }
  }

  ~TaskExecutor() { Stop(); }

  TaskExecutor(const TaskExecutor&) = delete;
  TaskExecutor& operator=(const TaskExecutor&) = delete;

  bool Submit(Task task) {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      if (stopping_) {
        return false;
      }
      tasks_.push_back(std::move(task));
    }
    cv_.notify_one();
    return true;
  }

  void Stop() {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      if (stopping_) {
        return;
      }
      stopping_ = true;
    }
    cv_.notify_all();
    for (std::thread& thread : threads_) {
      thread.join();
    }
    threads_.clear();
  }

 private:
  void Run() {
    while (true) {
      Task task;
      {
        std::unique_lock<std::mutex> lock(mutex_);
        cv_.wait(lock, [this] { return stopping_ || !tasks_.empty(); });
        if (tasks_.empty()) {
          return;
        }
        task = std::move(tasks_.front());
        tasks_.pop_front();
      }
      task();
    }
  }

  std::mutex mutex_;
  std::condition_variable cv_;
  std::deque<Task> tasks_;
  bool stopping_ = false;
  std::vector<std::thread> threads_;
};

std::string JoinPath(const std::string& directory,
                     const char* child) {
  return (std::filesystem::path(directory) / child).string();
}

raftkv::Status ParseEndpoint(std::string_view text,
                             Endpoint* endpoint) {
  if (endpoint == nullptr) {
    return raftkv::Status::InvalidArgument(
        "endpoint output is null");
  }
  const size_t separator = text.rfind(':');
  if (separator == std::string_view::npos ||
      separator == 0 || separator + 1 == text.size() ||
      text.find(':') != separator) {
    return raftkv::Status::InvalidArgument(
        "endpoint is invalid: " + std::string(text));
  }

  const std::string_view port_text = text.substr(separator + 1);
  uint32_t port = 0;
  const auto parsed = std::from_chars(
      port_text.data(), port_text.data() + port_text.size(), port);
  if (parsed.ec != std::errc() ||
      parsed.ptr != port_text.data() + port_text.size() ||
      port == 0 || port > std::numeric_limits<uint16_t>::max()) {
    return raftkv::Status::InvalidArgument(
        "endpoint port is invalid: " + std::string(text));
  }

  const std::string host(text.substr(0, separator));
  in_addr address {};
  if (::inet_pton(AF_INET, host.c_str(), &address) != 1) {
    return raftkv::Status::InvalidArgument(
        "endpoint host must be an IPv4 address: " + host);
  }
  endpoint->host = host;
  endpoint->port = static_cast<uint16_t>(port);
  return raftkv::Status::OK();
}

uint64_t NowMs() {
  const auto now = std::chrono::system_clock::now();
  const auto elapsed =
      std::chrono::duration_cast<std::chrono::milliseconds>(
          now.time_since_epoch())
          .count();
  return elapsed < 0 ? 0 : static_cast<uint64_t>(elapsed);
}

using PeerIdentity = std::tuple<uint64_t, uint64_t, int>;

std::vector<PeerIdentity> PeerIdentities(
    const proto::Region& region) {
  std::vector<PeerIdentity> peers;
  peers.reserve(region.peers_size());
  for (const proto::Peer& peer : region.peers()) {
    peers.emplace_back(peer.id(), peer.store_id(),
                       static_cast<int>(peer.role()));
  }
  std::sort(peers.begin(), peers.end());
  return peers;
}

bool HasValidPeers(const proto::Region& region,
                   const proto::Peer& leader) {
  if (leader.id() == 0 || leader.store_id() == 0 ||
      leader.role() != proto::PEER_ROLE_VOTER) {
    return false;
  }
  std::set<uint64_t> peer_ids;
  std::set<uint64_t> store_ids;
  bool has_voter = false;
  bool leader_found = false;
  for (const proto::Peer& peer : region.peers()) {
    if (peer.id() == 0 || peer.store_id() == 0 ||
        !proto::PeerRole_IsValid(peer.role()) ||
        peer.role() == proto::PEER_ROLE_UNSPECIFIED ||
        !peer_ids.insert(peer.id()).second ||
        !store_ids.insert(peer.store_id()).second) {
      return false;
    }
    has_voter = has_voter || peer.role() == proto::PEER_ROLE_VOTER;
    if (peer.id() == leader.id()) {
      leader_found = peer.store_id() == leader.store_id() &&
                     peer.role() == proto::PEER_ROLE_VOTER;
    }
  }
  return has_voter && leader_found;
}

enum class EpochRelation {
  kOlder,
  kEqual,
  kNewer,
  kConflict,
};

EpochRelation CompareEpoch(const proto::RegionEpoch& incoming,
                           const proto::RegionEpoch& current) {
  if (incoming.version() == current.version() &&
      incoming.conf_ver() == current.conf_ver()) {
    return EpochRelation::kEqual;
  }
  if (incoming.version() <= current.version() &&
      incoming.conf_ver() <= current.conf_ver()) {
    return EpochRelation::kOlder;
  }
  if (incoming.version() >= current.version() &&
      incoming.conf_ver() >= current.conf_ver()) {
    return EpochRelation::kNewer;
  }
  return EpochRelation::kConflict;
}

raftkv::Status ValidateRegionHeartbeat(
    const MetadataStateMachine& metadata,
    const proto::RegionHeartbeatRequest& request) {
  if (!request.has_region() || !request.has_leader()) {
    return raftkv::Status::InvalidArgument(
        "region heartbeat is incomplete");
  }
  const proto::Region& incoming = request.region();
  if (incoming.id() == 0 || !HasValidPeers(incoming, request.leader())) {
    return raftkv::Status::InvalidArgument(
        "region heartbeat peers or leader are invalid");
  }
  if (!incoming.end_key().empty() &&
      incoming.start_key() >= incoming.end_key()) {
    return raftkv::Status::InvalidArgument(
        "region heartbeat range is invalid");
  }

  RegionInfo existing;
  const raftkv::Status locate_status =
      metadata.LocateKey(incoming.start_key(), &existing);
  if (locate_status.code() == raftkv::Code::kNotFound) {
    MetadataView view;
    const raftkv::Status view_status =
        metadata.TakeMetadataView(&view);
    if (!view_status.ok()) {
      return view_status;
    }
    if (!view.regions.empty() || !incoming.start_key().empty() ||
        !incoming.end_key().empty()) {
      return raftkv::Status::InvalidArgument(
          "new region must bootstrap the complete key space");
    }
    return raftkv::Status::OK();
  }
  if (!locate_status.ok()) {
    return locate_status;
  }

  if (existing.meta.start_key() != incoming.start_key() ||
      existing.meta.end_key() != incoming.end_key()) {
    return raftkv::Status::InvalidArgument(
        "region range change requires split");
  }
  const EpochRelation relation =
      CompareEpoch(incoming.epoch(), existing.meta.epoch());
  if (relation == EpochRelation::kOlder) {
    return raftkv::Status::InvalidArgument(
        "stale region epoch");
  }
  if (relation == EpochRelation::kConflict) {
    return raftkv::Status::InvalidArgument(
        "conflicting region epoch");
  }
  if (relation == EpochRelation::kEqual &&
      PeerIdentities(existing.meta) != PeerIdentities(incoming)) {
    return raftkv::Status::InvalidArgument(
        "peer change requires a newer epoch");
  }
  return raftkv::Status::OK();
}

template <typename Response>
void FillFailureResponse(Response* response,
                         const raftkv::Status& status,
                         const std::string& leader_hint) {
  response->set_error(status.ToString());
  if (status.code() == raftkv::Code::kNotLeader) {
    response->set_leader_hint(leader_hint);
  }
}

// 为 Raft 提供共享状态机指针的全部权，不复制状态机实例。
class SharedMetadataStateMachine final
    : public raftkv::StateMachine {
 public:
  explicit SharedMetadataStateMachine(
      std::shared_ptr<MetadataStateMachine> machine)
      : machine_(std::move(machine)) {}

  raftkv::Status Apply(
      uint64_t log_index,
      const std::string& command) override {
    return machine_->Apply(log_index, command);
  }

  raftkv::Status TakeSnapshot(
      uint64_t last_index,
      const std::string& directory) override {
    return machine_->TakeSnapshot(last_index, directory);
  }

  raftkv::Status LoadSnapshot(
      const std::string& directory) override {
    return machine_->LoadSnapshot(directory);
  }

 private:
  std::shared_ptr<MetadataStateMachine> machine_;
};

}  // namespace

struct PdServer::Impl : public std::enable_shared_from_this<PdServer::Impl> {
  Impl(raftkv::EventLoop* event_loop, PdConfig server_config,
       uint16_t configured_listen_port,
       std::unordered_map<uint32_t, std::string> addresses,
       std::shared_ptr<MetadataStateMachine> metadata_machine,
       std::unique_ptr<raftkv::RpcServer> rpc,
       std::unique_ptr<raftkv::RaftNode> raft)
      : loop(event_loop),
        config(std::move(server_config)),
        port(configured_listen_port),
        leader_addresses(std::move(addresses)),
        metadata(std::move(metadata_machine)),
        rpc_server(std::move(rpc)),
        raft_node(std::move(raft)),
        operator_controller(config.max_pending_operators) {}

  ~Impl() { Stop(); }

  template <typename Request, typename Response>
  raftkv::Status RegisterMethod(
      uint32_t method_id,
      void (Impl::*handler)(const Request&, Response*)) {
    const std::weak_ptr<Impl> weak = weak_from_this();
    return rpc_server->RegisterMethod(
        method_id,
        [weak, handler](const raftkv::RpcFrame& frame,
                         raftkv::RpcReplyCallback done) {
          auto impl = weak.lock();
          if (impl == nullptr) {
            done(raftkv::Status::Timeout("pd server is stopped"),
                 nullptr);
            return;
          }
          Request request;
          if (!request.ParseFromString(frame.payload)) {
            done(raftkv::Status::InvalidArgument(
                     "pd rpc request protobuf is invalid"),
                 nullptr);
            return;
          }
          auto completion =
              std::make_shared<raftkv::RpcReplyCallback>(
                  std::move(done));
          TaskExecutor::Task task =
              [weak, handler, request = std::move(request),
               completion]() mutable {
                auto current = weak.lock();
                if (current == nullptr) {
                  (*completion)(raftkv::Status::Timeout(
                                    "pd server is stopped"),
                                nullptr);
                  return;
                }
                Response response;
                (current.get()->*handler)(request, &response);
                (*completion)(raftkv::Status::OK(), &response);
              };
          if (!impl->handler_executor.Submit(std::move(task))) {
            (*completion)(raftkv::Status::Timeout(
                              "pd handler executor is stopped"),
                          nullptr);
          }
        });
  }

  raftkv::Status RegisterRpcMethods() {
    raftkv::Status status =
        RegisterMethod<proto::TsoRequest, proto::TsoResponse>(
            kPdGetTsoRpcMethod, &Impl::HandleGetTso);
    if (!status.ok()) {
      return status;
    }
    status = RegisterMethod<proto::AllocIdRequest,
                            proto::AllocIdResponse>(
        kPdAllocIdRpcMethod, &Impl::HandleAllocId);
    if (!status.ok()) {
      return status;
    }
    status = RegisterMethod<proto::StoreHeartbeatRequest,
                            proto::StoreHeartbeatResponse>(
        kPdStoreHeartbeatRpcMethod, &Impl::HandleStoreHeartbeat);
    if (!status.ok()) {
      return status;
    }
    status = RegisterMethod<proto::RegionHeartbeatRequest,
                            proto::RegionHeartbeatResponse>(
        kPdRegionHeartbeatRpcMethod, &Impl::HandleRegionHeartbeat);
    if (!status.ok()) {
      return status;
    }
    status = RegisterMethod<proto::GetRegionRequest,
                            proto::GetRegionResponse>(
        kPdGetRegionRpcMethod, &Impl::HandleGetRegion);
    if (!status.ok()) {
      return status;
    }
    return RegisterMethod<proto::ScanRegionsRequest,
                          proto::ScanRegionsResponse>(
        kPdScanRegionsRpcMethod, &Impl::HandleScanRegions);
  }

  bool IsLeader() const {
    const raftkv::RaftNodeStatus status = raft_node->GetStatus();
    return status.running && status.role == raftkv::Role::kLeader;
  }

  std::string LeaderHint() const {
    const raftkv::RaftNodeStatus status = raft_node->GetStatus();
    if (status.role == raftkv::Role::kLeader ||
        status.leader_id == 0) {
      return {};
    }
    const auto iterator =
        leader_addresses.find(status.leader_id);
    return iterator == leader_addresses.end()
               ? std::string()
               : iterator->second;
  }

  template <typename Response>
  void ReplyFailure(Response* response,
                    const raftkv::Status& status) {
    FillFailureResponse(response, status, LeaderHint());
  }

  raftkv::Status ProposeMetadata(
      const proto::MetadataCommand& command) {
    std::string payload;
    if (!command.SerializeToString(&payload)) {
      return raftkv::Status::IOError(
          "serialize pd metadata command");
    }

    auto result = std::make_shared<ProposalResult>();
    raftkv::ProposeCallback completion =
        [result](raftkv::Status status) {
          {
            std::lock_guard<std::mutex> lock(result->mutex);
            result->status = std::move(status);
            result->completed = true;
          }
          result->cv.notify_one();
        };
    const raftkv::Status post_status = raft_node->PostEvent(
        raftkv::ProposeEvent{std::move(payload),
                             std::move(completion)});
    if (!post_status.ok()) {
      return post_status;
    }

    std::unique_lock<std::mutex> lock(result->mutex);
    if (!result->cv.wait_for(
            lock, std::chrono::milliseconds(kProposalTimeoutMs),
            [&result] { return result->completed; })) {
      return raftkv::Status::Timeout(
          "pd metadata proposal timed out");
    }
    return result->status;
  }

  raftkv::Status ReserveIdBatch(uint32_t count,
                                uint64_t* first_id) {
    if (count == 0 || first_id == nullptr) {
      return raftkv::Status::InvalidArgument(
          "reserved id batch arguments are invalid");
    }
    std::lock_guard<std::mutex> proposal_lock(
        metadata_proposal_mutex);
    const uint64_t first = metadata->NextAllocId();
    if (first == 0 ||
        static_cast<uint64_t>(count) >
            std::numeric_limits<uint64_t>::max() - first) {
      return raftkv::Status::Corruption(
          "reserved id batch overflows");
    }

    proto::MetadataCommand command;
    command.set_type(proto::METADATA_COMMAND_TYPE_ALLOC_ID_BATCH);
    command.mutable_alloc_id_batch()->set_first_id(first);
    command.mutable_alloc_id_batch()->set_count(count);
    const raftkv::Status status = ProposeMetadata(command);
    if (status.ok()) {
      *first_id = first;
    }
    return status;
  }

  raftkv::Status PersistTsoLease(uint64_t physical_ms) {
    std::lock_guard<std::mutex> proposal_lock(
        metadata_proposal_mutex);
    proto::MetadataCommand command;
    command.set_type(
        proto::METADATA_COMMAND_TYPE_UPDATE_TSO_LEASE);
    command.mutable_update_tso_lease()->set_physical_ms(
        physical_ms);
    return ProposeMetadata(command);
  }

  raftkv::Status AllocatePeerId(uint64_t* peer_id) {
    std::lock_guard<std::mutex> lock(leader_mutex);
    if (!leader_ready || id_allocator == nullptr) {
      return raftkv::Status::NotLeader(
          "pd id allocator is not active");
    }
    return id_allocator->Allocate(peer_id);
  }

  void DisableLeaderComponentsLocked() {
    if (tso_allocator != nullptr) {
      tso_allocator->StepDown();
    }
    if (lease_manager != nullptr) {
      lease_manager->StepDown();
    }
    if (id_allocator != nullptr) {
      id_allocator->StepDown();
    }
    tso_allocator.reset();
    lease_manager.reset();
    id_allocator.reset();
    leader_ready = false;
  }

  void DisableLeaderComponents() {
    std::lock_guard<std::mutex> lock(leader_mutex);
    DisableLeaderComponentsLocked();
  }

  void MaintainLeaderComponents() {
    if (!IsLeader()) {
      DisableLeaderComponents();
      return;
    }

    std::lock_guard<std::mutex> lock(leader_mutex);
    if (!leader_ready) {
      auto new_id_allocator = std::make_unique<IdAllocator>(
          [this](uint32_t count, uint64_t* first_id) {
            return ReserveIdBatch(count, first_id);
          });
      auto new_lease_manager = std::make_unique<LeaseManager>(
          [this](uint64_t limit_ms) {
            return PersistTsoLease(limit_ms);
          },
          LeaseManager::Clock(), config.tso_lease_window_ms);

      const raftkv::Status lease_status =
          new_lease_manager->InitializeOnLeaderElected(
              metadata->LastTsoPhysicalMs());
      if (!lease_status.ok()) {
        return;
      }
      auto new_tso_allocator =
          std::make_unique<TsoAllocator>(*new_lease_manager);
      const raftkv::Status tso_status =
          new_tso_allocator->InitializeOnLeaderElected();
      if (!tso_status.ok()) {
        new_lease_manager->StepDown();
        return;
      }

      id_allocator = std::move(new_id_allocator);
      lease_manager = std::move(new_lease_manager);
      tso_allocator = std::move(new_tso_allocator);
      leader_ready = true;
    }

    raftkv::Status tick_status =
        tso_allocator->TickUpdatePhysical(NowMs());
    if (tick_status.code() == raftkv::Code::kTimeout) {
      const raftkv::Status renew_status =
          lease_manager->RenewLease();
      if (renew_status.ok()) {
        tick_status =
            tso_allocator->TickUpdatePhysical(NowMs());
      } else {
        tick_status = renew_status;
      }
    }
    if (tick_status.code() == raftkv::Code::kNotLeader) {
      DisableLeaderComponentsLocked();
    }
  }

  void HandleGetTso(const proto::TsoRequest& request,
                    proto::TsoResponse* response) {
    if (!IsLeader()) {
      ReplyFailure(response, raftkv::Status::NotLeader(
                                 "pd tso requires the leader"));
      return;
    }
    if (request.count() == 0) {
      ReplyFailure(response, raftkv::Status::InvalidArgument(
                                 "tso count must be positive"));
      return;
    }

    raftkv::Status status;
    uint64_t physical_ms = 0;
    uint64_t first_logical = 0;
    {
      std::lock_guard<std::mutex> lock(leader_mutex);
      if (!leader_ready || tso_allocator == nullptr) {
        status = raftkv::Status::NotLeader(
            "pd tso allocator is not ready");
      } else {
        status = tso_allocator->Allocate(
            request.count(), &physical_ms, &first_logical);
      }
    }
    if (!status.ok()) {
      ReplyFailure(response, status);
      return;
    }
    response->set_physical_ms(physical_ms);
    response->set_logical(first_logical);
    response->set_count(request.count());
  }

  void HandleAllocId(const proto::AllocIdRequest& request,
                     proto::AllocIdResponse* response) {
    if (!IsLeader()) {
      ReplyFailure(response, raftkv::Status::NotLeader(
                                 "pd id allocation requires the leader"));
      return;
    }
    if (request.count() == 0) {
      ReplyFailure(response, raftkv::Status::InvalidArgument(
                                 "id count must be positive"));
      return;
    }

    raftkv::Status status;
    uint64_t first_id = 0;
    {
      std::lock_guard<std::mutex> lock(leader_mutex);
      if (!leader_ready || id_allocator == nullptr) {
        status = raftkv::Status::NotLeader(
            "pd id allocator is not ready");
      } else {
        for (uint32_t index = 0; index < request.count(); ++index) {
          uint64_t id = 0;
          status = id_allocator->Allocate(&id);
          if (!status.ok()) {
            break;
          }
          if (index == 0) {
            first_id = id;
          }
        }
        if (status.ok() &&
            request.count() >
                std::numeric_limits<uint64_t>::max() - first_id) {
          status = raftkv::Status::Corruption(
              "allocated id range overflows");
        }
      }
    }
    if (!status.ok()) {
      ReplyFailure(response, status);
      return;
    }
    response->set_first_id(first_id);
    response->set_count(request.count());
  }

  void HandleStoreHeartbeat(
      const proto::StoreHeartbeatRequest& request,
      proto::StoreHeartbeatResponse* response) {
    if (!IsLeader()) {
      ReplyFailure(response, raftkv::Status::NotLeader(
                                 "store heartbeat requires the leader"));
      return;
    }
    if (request.store_id() == 0 ||
        request.available_bytes() > request.capacity_bytes()) {
      ReplyFailure(response, raftkv::Status::InvalidArgument(
                                 "store heartbeat fields are invalid"));
      return;
    }

    {
      std::lock_guard<std::mutex> proposal_lock(
          metadata_proposal_mutex);
      proto::Store store;
      StoreInfo existing;
      const raftkv::Status existing_status =
          metadata->GetStore(request.store_id(), &existing);
      if (existing_status.ok()) {
        if (existing.meta.state() == proto::STORE_STATE_TOMBSTONE) {
          ReplyFailure(response, raftkv::Status::InvalidArgument(
                                     "tombstone store cannot heartbeat"));
          return;
        }
        if (!request.address().empty() &&
            request.address() != existing.meta.address()) {
          ReplyFailure(response, raftkv::Status::InvalidArgument(
                                     "store heartbeat address changed"));
          return;
        }
        store = existing.meta;
        if (store.state() == proto::STORE_STATE_DISCONNECTED) {
          store.set_state(proto::STORE_STATE_UP);
        }
      } else if (existing_status.code() == raftkv::Code::kNotFound) {
        if (request.address().empty()) {
          ReplyFailure(response, raftkv::Status::InvalidArgument(
                                     "new store heartbeat requires address"));
          return;
        }
        Endpoint endpoint;
        const raftkv::Status endpoint_status =
            ParseEndpoint(request.address(), &endpoint);
        if (!endpoint_status.ok()) {
          ReplyFailure(response, endpoint_status);
          return;
        }
        store.set_id(request.store_id());
        store.set_address(request.address());
        store.set_state(proto::STORE_STATE_UP);
      } else {
        ReplyFailure(response, existing_status);
        return;
      }

      store.set_capacity_bytes(request.capacity_bytes());
      store.set_available_bytes(request.available_bytes());
      proto::MetadataCommand command;
      command.set_type(proto::METADATA_COMMAND_TYPE_PUT_STORE);
      *command.mutable_store() = std::move(store);
      const raftkv::Status status = ProposeMetadata(command);
      if (status.ok()) {
        const raftkv::Status heartbeat_status =
            metadata->UpdateStoreHeartbeat(
                request, std::chrono::steady_clock::now());
        if (!heartbeat_status.ok()) {
          ReplyFailure(response, heartbeat_status);
        }
      } else {
        ReplyFailure(response, status);
      }
    }
  }

  void HandleRegionHeartbeat(
      const proto::RegionHeartbeatRequest& request,
      proto::RegionHeartbeatResponse* response) {
    if (!IsLeader()) {
      ReplyFailure(response, raftkv::Status::NotLeader(
                                 "region heartbeat requires the leader"));
      return;
    }
    {
      // 校验与提交串行化，避免旧心跳在校验后覆盖新 Epoch。
      std::lock_guard<std::mutex> proposal_lock(
          metadata_proposal_mutex);
      const raftkv::Status validation =
          ValidateRegionHeartbeat(*metadata, request);
      if (!validation.ok()) {
        ReplyFailure(response, validation);
        return;
      }

      proto::MetadataCommand command;
      command.set_type(proto::METADATA_COMMAND_TYPE_PUT_REGION);
      *command.mutable_region_heartbeat() = request;
      const raftkv::Status status = ProposeMetadata(command);
      if (!status.ok()) {
        ReplyFailure(response, status);
        return;
      }
    }

    RegionInfo region;
    const raftkv::Status locate_status =
        metadata->LocateKey(request.region().start_key(), &region);
    if (!locate_status.ok() ||
        region.meta.id() != request.region().id()) {
      return;
    }
    const raftkv::Status dispatch_status =
        operator_controller.Dispatch(region, response);
    if (!dispatch_status.ok() &&
        dispatch_status.code() != raftkv::Code::kNotFound) {
      ReplyFailure(response, dispatch_status);
    }
  }

  void HandleGetRegion(const proto::GetRegionRequest& request,
                       proto::GetRegionResponse* response) {
    if (!IsLeader()) {
      ReplyFailure(response, raftkv::Status::NotLeader(
                                 "region lookup requires the leader"));
      return;
    }

    RegionInfo info;
    const raftkv::Status locate_status =
        metadata->LocateKey(request.key(), &info);
    if (!locate_status.ok()) {
      ReplyFailure(response, locate_status);
      return;
    }
    const proto::Peer* leader = nullptr;
    for (const proto::Peer& peer : info.meta.peers()) {
      if (peer.id() == info.leader_peer_id) {
        leader = &peer;
        break;
      }
    }
    if (leader == nullptr) {
      ReplyFailure(response, raftkv::Status::Corruption(
                                 "region leader peer is missing"));
      return;
    }
    StoreInfo leader_store;
    const raftkv::Status store_status =
        metadata->GetStore(info.leader_store_id, &leader_store);
    if (!store_status.ok()) {
      ReplyFailure(response, store_status);
      return;
    }

    *response->mutable_region() = info.meta;
    *response->mutable_leader() = *leader;
    *response->mutable_leader_store() = leader_store.meta;
  }

  void HandleScanRegions(
      const proto::ScanRegionsRequest& request,
      proto::ScanRegionsResponse* response) {
    if (!IsLeader()) {
      ReplyFailure(response, raftkv::Status::NotLeader(
                                 "region scan requires the leader"));
      return;
    }
    if (request.limit() == 0 ||
        request.limit() > kMaxScanLimit ||
        (!request.end_key().empty() &&
         request.start_key() >= request.end_key())) {
      ReplyFailure(response, raftkv::Status::InvalidArgument(
                                 "region scan range or limit is invalid"));
      return;
    }

    MetadataView view;
    const raftkv::Status view_status =
        metadata->TakeMetadataView(&view);
    if (!view_status.ok()) {
      ReplyFailure(response, view_status);
      return;
    }

    size_t matched = 0;
    for (const RegionInfo& info : view.regions) {
      if (!request.end_key().empty() &&
          info.meta.start_key() >= request.end_key()) {
        break;
      }
      if (!request.start_key().empty() &&
          !info.meta.end_key().empty() &&
          info.meta.end_key() <= request.start_key()) {
        continue;
      }
      if (matched == request.limit()) {
        response->set_has_more(true);
        break;
      }
      response->add_regions()->CopyFrom(info.meta);
      ++matched;
    }
  }

  void RunSchedulingRound() {
    if (!IsLeader() ||
        operator_controller.Size() >=
            operator_controller.MaxPendingOperators()) {
      return;
    }
    const Clock::time_point now = Clock::now();
    operator_controller.PruneExpired(now);

    MetadataView view;
    if (!metadata->TakeMetadataView(&view).ok()) {
      return;
    }
    ClusterSnapshot cluster;
    for (const StoreInfo& store : view.stores) {
      if (store.meta.state() == proto::STORE_STATE_UP) {
        cluster.stores.push_back(store);
      }
    }
    cluster.regions = std::move(view.regions);

    auto clock = [] { return Clock::now(); };
    auto peer_id_allocator = [this](uint64_t* id) {
      return AllocatePeerId(id);
    };
    auto add_operator = [this](
                            std::unique_ptr<Operator>&& op) {
      if (op == nullptr) {
        return false;
      }
      return operator_controller.AddOperator(std::move(op)).ok();
    };

    const std::chrono::milliseconds operator_timeout(
        kScheduleOperatorTimeoutMs);
    ReplicaChecker replica_checker(
        config.max_replicas, peer_id_allocator, clock,
        operator_timeout);
    bool has_replica_work = false;
    for (const RegionInfo& region : cluster.regions) {
      std::unique_ptr<Operator> op;
      if (replica_checker.Check(cluster, region, &op).ok() &&
          op != nullptr) {
        has_replica_work = true;
        if (add_operator(std::move(op))) {
          return;
        }
      }
    }
    // 故障修复未完成时不执行低优先级均衡，避免副本迁回故障 Store。
    if (has_replica_work) {
      return;
    }

    BalanceLeaderScheduler leader_scheduler(
        config.balance_tolerance, clock, operator_timeout);
    std::unique_ptr<Operator> leader_operator;
    if (leader_scheduler.Schedule(cluster, &leader_operator).ok() &&
        add_operator(std::move(leader_operator))) {
      return;
    }

    BalanceRegionScheduler region_scheduler(
        config.balance_tolerance, peer_id_allocator, clock,
        operator_timeout);
    std::unique_ptr<Operator> region_operator;
    if (region_scheduler.Schedule(cluster, &region_operator).ok() &&
        add_operator(std::move(region_operator))) {
      return;
    }

    SplitChecker split_checker(
        config.max_region_size_bytes, config.max_region_write_qps,
        peer_id_allocator, SplitChecker::SplitKeyPicker(), clock,
        operator_timeout);
    for (const RegionInfo& region : cluster.regions) {
      std::unique_ptr<Operator> split_operator;
      if (split_checker.Check(region, &split_operator).ok() &&
          add_operator(std::move(split_operator))) {
        return;
      }
    }
  }

  void MarkTimedOutStores() {
    if (!IsLeader()) {
      return;
    }

    std::lock_guard<std::mutex> proposal_lock(
        metadata_proposal_mutex);
    MetadataView view;
    if (!metadata->TakeMetadataView(&view).ok()) {
      return;
    }

    const Clock::time_point now = Clock::now();
    for (const StoreInfo& store : view.stores) {
      if (store.meta.state() != proto::STORE_STATE_UP ||
          !metadata->IsStoreDisconnected(
              store.meta.id(), now,
              config.store_heartbeat_timeout_ms)) {
        continue;
      }

      proto::Store disconnected = store.meta;
      disconnected.set_state(proto::STORE_STATE_DISCONNECTED);
      proto::MetadataCommand command;
      command.set_type(proto::METADATA_COMMAND_TYPE_PUT_STORE);
      *command.mutable_store() = std::move(disconnected);
      if (!ProposeMetadata(command).ok()) {
        return;
      }
    }
  }

  void CoordinatorLoop() {
    std::unique_lock<std::mutex> lock(coordinator_mutex);
    while (!coordinator_stop) {
      if (coordinator_cv.wait_for(
              lock,
              std::chrono::milliseconds(config.schedule_interval_ms),
              [this] { return coordinator_stop; })) {
        break;
      }
      lock.unlock();
      MaintainLeaderComponents();
      MarkTimedOutStores();
      RunSchedulingRound();
      lock.lock();
    }
  }

  void StopCoordinator() {
    {
      std::lock_guard<std::mutex> lock(coordinator_mutex);
      coordinator_stop = true;
    }
    coordinator_cv.notify_all();
    if (coordinator.joinable()) {
      coordinator.join();
    }
  }

  raftkv::Status Start() {
    std::lock_guard<std::mutex> lock(lifecycle_mutex);
    if (started) {
      return raftkv::Status::OK();
    }
    if (stopping || stopped) {
      return raftkv::Status::InvalidArgument(
          "pd server cannot start after stop");
    }

    raftkv::Status status = rpc_server->Start();
    if (!status.ok()) {
      return status;
    }
    status = raft_node->Start();
    if (!status.ok()) {
      rpc_server->Stop();
      return status;
    }

    {
      std::lock_guard<std::mutex> coordinator_lock(
          coordinator_mutex);
      coordinator_stop = false;
    }
    try {
      coordinator = std::thread([this] { CoordinatorLoop(); });
    } catch (...) {
      raft_node->Stop();
      rpc_server->Stop();
      return raftkv::Status::IOError(
          "failed to start pd coordinator thread");
    }
    started = true;
    return raftkv::Status::OK();
  }

  raftkv::Status Stop() {
    std::unique_lock<std::mutex> lock(lifecycle_mutex);
    if (stopped) {
      return stop_status;
    }
    if (stopping) {
      lifecycle_cv.wait(lock, [this] { return stopped; });
      return stop_status;
    }
    if (!started && !stopping) {
      stopping = true;
    } else {
      stopping = true;
      started = false;
    }
    lock.unlock();

    rpc_server->Stop();
    StopCoordinator();
    handler_executor.Stop();
    DisableLeaderComponents();
    const raftkv::Status raft_status = raft_node->Stop();
    rpc_server->Stop();

    lock.lock();
    stop_status = raft_status;
    stopping = false;
    stopped = true;
    lifecycle_cv.notify_all();
    return stop_status;
  }

  uint16_t Port() const {
    std::lock_guard<std::mutex> lock(lifecycle_mutex);
    const uint16_t listened = rpc_server->Port();
    return listened != 0 ? listened : port;
  }

  raftkv::RaftNodeStatus GetRaftStatus() const {
    return raft_node->GetStatus();
  }

  raftkv::EventLoop* const loop;
  PdConfig config;
  const uint16_t port;
  std::unordered_map<uint32_t, std::string> leader_addresses;

  // RaftNode 持有引用 metadata 的适配器，因此 metadata 必须先声明。
  std::shared_ptr<MetadataStateMachine> metadata;
  std::unique_ptr<raftkv::RpcServer> rpc_server;
  std::unique_ptr<raftkv::RaftNode> raft_node;
  TaskExecutor handler_executor{kHandlerThreads};

  std::mutex metadata_proposal_mutex;
  mutable std::mutex leader_mutex;
  bool leader_ready = false;
  std::unique_ptr<IdAllocator> id_allocator;
  std::unique_ptr<LeaseManager> lease_manager;
  std::unique_ptr<TsoAllocator> tso_allocator;

  OperatorController operator_controller;

  mutable std::mutex lifecycle_mutex;
  std::condition_variable lifecycle_cv;
  bool started = false;
  bool stopping = false;
  bool stopped = false;
  raftkv::Status stop_status;

  std::mutex coordinator_mutex;
  std::condition_variable coordinator_cv;
  bool coordinator_stop = false;
  std::thread coordinator;
};

namespace {

raftkv::Status BuildServerDependencies(
    raftkv::EventLoop* loop, const PdConfig& config,
    uint16_t listen_port,
    std::unordered_map<uint32_t, std::string>* leader_addresses,
    std::shared_ptr<MetadataStateMachine>* metadata,
    std::unique_ptr<raftkv::RpcServer>* rpc_server,
    std::unique_ptr<raftkv::RaftNode>* raft_node) {
  Endpoint local_endpoint;
  raftkv::Status status =
      ParseEndpoint(config.listen_address, &local_endpoint);
  if (!status.ok()) {
    return status;
  }

  auto addresses =
      std::make_unique<std::unordered_map<uint32_t, std::string>>();
  addresses->emplace(static_cast<uint32_t>(config.node_id),
                     config.listen_address);
  std::vector<raftkv::RaftPeerAddress> transport_peers;
  std::vector<uint32_t> raft_peers;
  for (const PdPeer& configured_peer : config.pd_peers) {
    if (configured_peer.node_id >
        std::numeric_limits<uint32_t>::max()) {
      return raftkv::Status::InvalidArgument(
          "pd peer id exceeds Raft node id range");
    }
    const uint32_t peer_id =
        static_cast<uint32_t>(configured_peer.node_id);
    Endpoint endpoint;
    status = ParseEndpoint(configured_peer.address, &endpoint);
    if (!status.ok()) {
      return status;
    }
    addresses->emplace(peer_id, configured_peer.address);
    if (peer_id == config.node_id) {
      if (configured_peer.address != config.listen_address) {
        return raftkv::Status::InvalidArgument(
            "local pd peer address differs from listen address");
      }
      continue;
    }
    transport_peers.push_back(
        raftkv::RaftPeerAddress{
            peer_id, endpoint.host, endpoint.port});
    raft_peers.push_back(peer_id);
  }

  auto metadata_machine =
      std::make_shared<MetadataStateMachine>();
  std::unique_ptr<raftkv::RaftLog> raft_log;
  status = raftkv::RaftLog::Open(
      JoinPath(config.data_dir, "raft"), &raft_log);
  if (!status.ok()) {
    return status;
  }

  auto rpc = std::make_unique<raftkv::RpcServer>(
      loop, "pd-server-" + std::to_string(config.node_id),
      listen_port, 0, local_endpoint.host);

  raftkv::RealRaftTransportOptions transport_options;
  transport_options.local_node_id =
      static_cast<uint32_t>(config.node_id);
  transport_options.peers = std::move(transport_peers);
  std::unique_ptr<raftkv::RealRaftTransport> transport;
  status = raftkv::RealRaftTransport::Create(
      loop, std::move(transport_options), &transport);
  if (!status.ok()) {
    return status;
  }
  status = transport->RegisterRpcMethods(rpc.get());
  if (!status.ok()) {
    return status;
  }
  transport->Start();

  raftkv::RaftNodeOptions raft_options;
  raft_options.node_id = static_cast<uint32_t>(config.node_id);
  raft_options.peers = std::move(raft_peers);
  std::unique_ptr<raftkv::RaftNode> created_raft;
  status = raftkv::RaftNode::Create(
      raft_options, std::move(transport), std::move(raft_log),
      std::make_unique<SharedMetadataStateMachine>(metadata_machine),
      &created_raft);
  if (!status.ok()) {
    return status;
  }

  *leader_addresses = std::move(*addresses);
  *metadata = std::move(metadata_machine);
  *rpc_server = std::move(rpc);
  *raft_node = std::move(created_raft);
  return raftkv::Status::OK();
}

}  // namespace

PdServer::PdServer(std::shared_ptr<Impl> impl)
    : impl_(std::move(impl)) {}

PdServer::~PdServer() = default;

raftkv::Status PdServer::Create(
    raftkv::EventLoop* loop, PdConfig config,
    std::unique_ptr<PdServer>* server) {
  if (server == nullptr) {
    return raftkv::Status::InvalidArgument(
        "pd server output is null");
  }
  server->reset();
  if (loop == nullptr) {
    return raftkv::Status::InvalidArgument(
        "pd server event loop is null");
  }

  raftkv::Status status = ValidatePdConfig(config);
  if (!status.ok()) {
    return status;
  }
  if (config.node_id > std::numeric_limits<uint32_t>::max()) {
    return raftkv::Status::InvalidArgument(
        "pd node id exceeds Raft node id range");
  }
  Endpoint local_endpoint;
  status = ParseEndpoint(config.listen_address, &local_endpoint);
  if (!status.ok()) {
    return status;
  }

  std::unordered_map<uint32_t, std::string> addresses;
  std::shared_ptr<MetadataStateMachine> metadata;
  std::unique_ptr<raftkv::RpcServer> rpc;
  std::unique_ptr<raftkv::RaftNode> raft;
  status = BuildServerDependencies(
      loop, config, local_endpoint.port, &addresses, &metadata, &rpc,
      &raft);
  if (!status.ok()) {
    return status;
  }

  auto impl = std::make_shared<Impl>(
      loop, std::move(config), local_endpoint.port,
      std::move(addresses), std::move(metadata), std::move(rpc),
      std::move(raft));
  status = impl->RegisterRpcMethods();
  if (!status.ok()) {
    return status;
  }
  *server = std::unique_ptr<PdServer>(
      new PdServer(std::move(impl)));
  return raftkv::Status::OK();
}

raftkv::Status PdServer::Start() {
  return impl_->Start();
}

raftkv::Status PdServer::Stop() {
  return impl_->Stop();
}

uint16_t PdServer::Port() const {
  return impl_->Port();
}

raftkv::RaftNodeStatus PdServer::GetRaftStatus() const {
  return impl_->GetRaftStatus();
}

}  // namespace raftpd
