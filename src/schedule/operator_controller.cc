#include "raftpd/schedule/operator_controller.h"

#include <utility>

#include "raftpd/metadata/routing_table.h"

namespace raftpd {

OperatorController::OperatorController(
    size_t max_pending_operators)
    : max_pending_operators_(max_pending_operators) {}

raftkv::Status OperatorController::AddOperator(
    std::unique_ptr<Operator> op) {
  if (op == nullptr || op->RegionId() == 0 ||
      op->IsFinished()) {
    return raftkv::Status::InvalidArgument(
        "operator is invalid");
  }

  std::lock_guard<std::mutex> lock(mutex_);
  if (operators_.find(op->RegionId()) != operators_.end()) {
    return raftkv::Status::InvalidArgument(
        "region already has an active operator");
  }
  if (operators_.size() >= max_pending_operators_) {
    return raftkv::Status::Timeout(
        "pending operator capacity is exhausted");
  }

  const uint64_t region_id = op->RegionId();
  operators_.emplace(region_id, std::move(op));
  return raftkv::Status::OK();
}

raftkv::Status OperatorController::Dispatch(
    const RegionInfo& region,
    proto::RegionHeartbeatResponse* response) {
  if (response == nullptr) {
    return raftkv::Status::InvalidArgument(
        "operator dispatch response is null");
  }
  response->Clear();

  std::lock_guard<std::mutex> lock(mutex_);
  const auto it = operators_.find(region.meta.id());
  if (it == operators_.end()) {
    return raftkv::Status::NotFound(
        "region has no active operator");
  }

  const raftkv::Status status =
      it->second->Advance(region, response);
  if (!status.ok()) {
    return status;
  }
  if (it->second->IsFinished()) {
    operators_.erase(it);
  }
  return raftkv::Status::OK();
}

size_t OperatorController::PruneExpired(
    SteadyTimePoint now) {
  std::lock_guard<std::mutex> lock(mutex_);
  size_t removed = 0;
  for (auto it = operators_.begin();
       it != operators_.end();) {
    if (it->second->IsTimeout(now)) {
      it = operators_.erase(it);
      ++removed;
    } else {
      ++it;
    }
  }
  return removed;
}

size_t OperatorController::Size() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return operators_.size();
}

size_t OperatorController::MaxPendingOperators() const {
  return max_pending_operators_;
}

}  // namespace raftpd
