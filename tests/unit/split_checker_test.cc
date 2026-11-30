#include "raftpd/schedule/split_checker.h"

#include <gtest/gtest.h>

#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "raftpd/metadata/routing_table.h"
#include "raftpd/schedule/operator.h"
#include "raftkv/common/status.h"

namespace raftpd {
namespace {

RegionInfo MakeRegion(
    uint64_t region_id = 100,
    uint64_t approx_size = 64ULL * 1024 * 1024,
    uint64_t write_qps = 100) {
  RegionInfo region;
  region.meta.set_id(region_id);
  region.meta.set_start_key("a");
  region.meta.set_end_key("z");
  for (uint64_t store_id = 1; store_id <= 2; ++store_id) {
    proto::Peer* peer = region.meta.add_peers();
    peer->set_id(10 + store_id);
    peer->set_store_id(store_id);
    peer->set_role(proto::PEER_ROLE_VOTER);
  }
  region.leader_peer_id = 11;
  region.leader_store_id = 1;
  region.approx_size = approx_size;
  region.write_qps = write_qps;
  return region;
}

class SequentialIds {
 public:
  explicit SequentialIds(std::vector<uint64_t> ids)
      : ids_(std::move(ids)) {}

  raftkv::Status Allocate(uint64_t* id) {
    if (next_ >= ids_.size()) {
      return raftkv::Status::Corruption("no scripted ids");
    }
    *id = ids_[next_++];
    return raftkv::Status::OK();
  }

  size_t calls() const { return next_; }

 private:
  std::vector<uint64_t> ids_;
  size_t next_ = 0;
};

TEST(SplitCheckerTest, SizeThresholdBuildsSplitOperation) {
  SequentialIds ids({200, 30, 31});
  const SteadyTimePoint now =
      SteadyTimePoint{} + std::chrono::milliseconds(500);
  SplitChecker checker(
      100,
      1000,
      [&ids](uint64_t* id) { return ids.Allocate(id); },
      [](const RegionInfo&, std::string* key) {
        *key = "m";
        return raftkv::Status::OK();
      },
      [now]() { return now; },
      std::chrono::milliseconds(1000));
  RegionInfo region = MakeRegion(100, 100, 10);

  std::unique_ptr<Operator> op;
  ASSERT_TRUE(checker.Check(region, &op).ok());
  ASSERT_NE(op, nullptr);
  EXPECT_EQ(op->Kind(), OperatorKind::kSplit);
  EXPECT_EQ(op->CreatedAt(), now);
  EXPECT_EQ(ids.calls(), 3U);

  proto::RegionHeartbeatResponse response;
  ASSERT_TRUE(op->Advance(region, &response).ok());
  ASSERT_EQ(response.schedule_cmd_case(),
            proto::RegionHeartbeatResponse::kSplitRegion);
  EXPECT_EQ(response.split_region().split_key(), "m");
  EXPECT_EQ(response.split_region().new_region_id(), 200U);
  ASSERT_EQ(response.split_region().new_peer_ids_size(), 2);
  EXPECT_EQ(response.split_region().new_peer_ids(0), 30U);
  EXPECT_EQ(response.split_region().new_peer_ids(1), 31U);

  region.meta.set_end_key("m");
  ASSERT_TRUE(op->Advance(region, &response).ok());
  EXPECT_TRUE(op->IsFinished());
}

TEST(SplitCheckerTest, QpsThresholdTriggersBelowSizeLimit) {
  SequentialIds ids({200, 30, 31});
  SplitChecker checker(
      100,
      1000,
      [&ids](uint64_t* id) { return ids.Allocate(id); },
      [](const RegionInfo&, std::string* key) {
        *key = "m";
        return raftkv::Status::OK();
      });
  RegionInfo region = MakeRegion(100, 99, 1000);

  std::unique_ptr<Operator> op;
  ASSERT_TRUE(checker.Check(region, &op).ok());
  ASSERT_NE(op, nullptr);
  EXPECT_EQ(op->Kind(), OperatorKind::kSplit);
}

TEST(SplitCheckerTest, BelowThresholdAndDisabledQpsProduceNoOperator) {
  int allocations = 0;
  int picks = 0;
  SplitChecker checker(
      100,
      0,
      [&allocations](uint64_t* id) {
        ++allocations;
        *id = 200;
        return raftkv::Status::OK();
      },
      [&picks](const RegionInfo&, std::string* key) {
        ++picks;
        *key = "m";
        return raftkv::Status::OK();
      });
  RegionInfo region = MakeRegion(100, 99, 1000000);

  std::unique_ptr<Operator> op;
  ASSERT_TRUE(checker.Check(region, &op).ok());
  EXPECT_EQ(op, nullptr);
  EXPECT_EQ(allocations, 0);
  EXPECT_EQ(picks, 0);
}

TEST(SplitCheckerTest, DefaultPickerKeepsKeyInsideRegion) {
  SequentialIds ids({200, 30, 31});
  SplitChecker checker(
      100,
      1000,
      [&ids](uint64_t* id) { return ids.Allocate(id); });
  RegionInfo region = MakeRegion(100, 100, 0);

  std::unique_ptr<Operator> op;
  ASSERT_TRUE(checker.Check(region, &op).ok());
  ASSERT_NE(op, nullptr);
  proto::RegionHeartbeatResponse response;
  ASSERT_TRUE(op->Advance(region, &response).ok());
  EXPECT_EQ(response.split_region().split_key(),
            std::string("a\0", 2));
}

TEST(SplitCheckerTest, RejectsOutsideSplitKeyWithoutAllocatingIds) {
  int allocations = 0;
  SplitChecker checker(
      100,
      1000,
      [&allocations](uint64_t* id) {
        ++allocations;
        *id = 200;
        return raftkv::Status::OK();
      },
      [](const RegionInfo&, std::string* key) {
        *key = "z";
        return raftkv::Status::OK();
      });
  RegionInfo region = MakeRegion(100, 100, 0);

  std::unique_ptr<Operator> op;
  EXPECT_EQ(checker.Check(region, &op).code(),
            raftkv::Code::kInvalidArgument);
  EXPECT_EQ(op, nullptr);
  EXPECT_EQ(allocations, 0);
}

TEST(SplitCheckerTest, PropagatesPickerAndIdFailures) {
  int allocations = 0;
  SplitChecker picker_failure(
      100,
      1000,
      [&allocations](uint64_t* id) {
        ++allocations;
        *id = 200;
        return raftkv::Status::OK();
      },
      [](const RegionInfo&, std::string*) {
        return raftkv::Status::IOError("picker failed");
      });
  RegionInfo region = MakeRegion(100, 100, 0);
  std::unique_ptr<Operator> op;
  EXPECT_EQ(picker_failure.Check(region, &op).code(),
            raftkv::Code::kIOError);
  EXPECT_EQ(allocations, 0);

  SplitChecker id_failure(
      100,
      1000,
      [](uint64_t*) {
        return raftkv::Status::IOError("id allocation failed");
      },
      [](const RegionInfo&, std::string* key) {
        *key = "m";
        return raftkv::Status::OK();
      });
  EXPECT_EQ(id_failure.Check(region, &op).code(),
            raftkv::Code::kIOError);
  EXPECT_EQ(op, nullptr);
}

TEST(SplitCheckerTest, ValidatesConfigurationAndInputs) {
  RegionInfo region = MakeRegion();
  std::unique_ptr<Operator> op;
  SplitChecker zero_size(0);
  EXPECT_EQ(zero_size.Check(region, &op).code(),
            raftkv::Code::kInvalidArgument);
  SplitChecker zero_timeout(
      100, 1000, SplitChecker::IdAllocator(),
      SplitChecker::SplitKeyPicker(), SplitChecker::Clock(),
      std::chrono::milliseconds(0));
  EXPECT_EQ(zero_timeout.Check(region, &op).code(),
            raftkv::Code::kInvalidArgument);

  SplitChecker checker(100);
  EXPECT_EQ(checker.Check(region, nullptr).code(),
            raftkv::Code::kInvalidArgument);
  RegionInfo no_peers = region;
  no_peers.meta.clear_peers();
  EXPECT_EQ(checker.Check(no_peers, &op).code(),
            raftkv::Code::kInvalidArgument);
}

TEST(SplitCheckerTest, RejectsZeroAllocatedIds) {
  SplitChecker checker(
      100,
      1000,
      [](uint64_t* id) {
        *id = 0;
        return raftkv::Status::OK();
      },
      [](const RegionInfo&, std::string* key) {
        *key = "m";
        return raftkv::Status::OK();
      });
  RegionInfo region = MakeRegion(100, 100, 0);
  std::unique_ptr<Operator> op;
  EXPECT_EQ(checker.Check(region, &op).code(),
            raftkv::Code::kCorruption);
  EXPECT_EQ(op, nullptr);
}

}  // namespace
}  // namespace raftpd
