#ifndef RAFTPD_SCHEDULE_OPERATOR_H_
#define RAFTPD_SCHEDULE_OPERATOR_H_

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "pd.pb.h"
#include "raftpd/metadata/store_registry.h"
#include "raftkv/common/status.h"

namespace raftpd {

struct RegionInfo;

// 标识 Operator 的调度目的。
enum class OperatorKind {
  kReplica,
  kBalanceLeader,
  kBalanceRegion,
  kSplit,
};

// 标识 Operator 当前生命周期状态。
enum class OperatorState {
  kPending,
  kFinished,
};

// 定义一个可检查完成并按需生成指令的调度步骤。
class OperatorStep {
 public:
  virtual ~OperatorStep() = default;

  // 根据最新 Region 状态判断步骤是否已经完成。
  virtual bool IsFinished(const RegionInfo& region) const = 0;

  // 生成当前步骤尚未完成时需要下发的指令。
  virtual raftkv::Status BuildCommand(
      const RegionInfo& region,
      proto::RegionHeartbeatResponse* response) const = 0;
};

// 向目标 Store 添加 Learner。
class AddLearnerStep final : public OperatorStep {
 public:
  AddLearnerStep(uint64_t peer_id, uint64_t store_id);

  bool IsFinished(const RegionInfo& region) const override;
  raftkv::Status BuildCommand(
      const RegionInfo& region,
      proto::RegionHeartbeatResponse* response) const override;

 private:
  uint64_t peer_id_;
  uint64_t store_id_;
};

// 将目标 Learner 提升为 Voter。
class PromoteLearnerStep final : public OperatorStep {
 public:
  PromoteLearnerStep(uint64_t peer_id, uint64_t store_id);

  bool IsFinished(const RegionInfo& region) const override;
  raftkv::Status BuildCommand(
      const RegionInfo& region,
      proto::RegionHeartbeatResponse* response) const override;

 private:
  uint64_t peer_id_;
  uint64_t store_id_;
};

// 将 Region Leader 迁移到目标 Voter。
class TransferLeaderStep final : public OperatorStep {
 public:
  TransferLeaderStep(uint64_t peer_id, uint64_t store_id);

  bool IsFinished(const RegionInfo& region) const override;
  raftkv::Status BuildCommand(
      const RegionInfo& region,
      proto::RegionHeartbeatResponse* response) const override;

 private:
  uint64_t peer_id_;
  uint64_t store_id_;
};

// 删除目标 Peer。
class RemovePeerStep final : public OperatorStep {
 public:
  RemovePeerStep(uint64_t peer_id, uint64_t store_id);

  bool IsFinished(const RegionInfo& region) const override;
  raftkv::Status BuildCommand(
      const RegionInfo& region,
      proto::RegionHeartbeatResponse* response) const override;

 private:
  uint64_t peer_id_;
  uint64_t store_id_;
};

// 请求 Store 按指定键拆分 Region。
class SplitRegionStep final : public OperatorStep {
 public:
  SplitRegionStep(std::string split_key, uint64_t new_region_id,
                  std::vector<uint64_t> new_peer_ids);

  bool IsFinished(const RegionInfo& region) const override;
  raftkv::Status BuildCommand(
      const RegionInfo& region,
      proto::RegionHeartbeatResponse* response) const override;

 private:
  std::string split_key_;
  uint64_t new_region_id_;
  std::vector<uint64_t> new_peer_ids_;
};

// 按顺序推进一组调度步骤。
class Operator {
 public:
  Operator(OperatorKind kind, uint64_t region_id,
           std::vector<std::unique_ptr<OperatorStep>> steps,
           SteadyTimePoint created_at,
           std::chrono::milliseconds timeout);

  // 跳过已完成步骤，并生成当前未完成步骤的指令。
  raftkv::Status Advance(
      const RegionInfo& region,
      proto::RegionHeartbeatResponse* response);

  // 返回 Operator 是否已超过创建时设置的截止时间。
  bool IsTimeout(SteadyTimePoint now) const;

  OperatorKind Kind() const;
  OperatorState State() const;
  uint64_t RegionId() const;
  size_t CurrentStepIndex() const;
  bool IsFinished() const;
  SteadyTimePoint CreatedAt() const;
  SteadyTimePoint Deadline() const;

 private:
  OperatorKind kind_;
  uint64_t region_id_;
  std::vector<std::unique_ptr<OperatorStep>> steps_;
  SteadyTimePoint created_at_;
  SteadyTimePoint deadline_;
  size_t current_step_index_ = 0;
  OperatorState state_ = OperatorState::kPending;
};

}  // namespace raftpd

#endif  // RAFTPD_SCHEDULE_OPERATOR_H_
