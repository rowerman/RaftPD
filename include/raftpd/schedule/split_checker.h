#ifndef RAFTPD_SCHEDULE_SPLIT_CHECKER_H_
#define RAFTPD_SCHEDULE_SPLIT_CHECKER_H_

#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>

#include "raftpd/metadata/store_registry.h"
#include "raftkv/common/status.h"

namespace raftpd {

struct RegionInfo;
class Operator;

inline constexpr uint64_t kDefaultMaxRegionSizeBytes =
    64ULL * 1024 * 1024;
inline constexpr uint64_t kDefaultMaxWriteQps = 1000000;

// 根据 Region 大小与写 QPS 生成拆分建议。
class SplitChecker final {
 public:
  using IdAllocator =
      std::function<raftkv::Status(uint64_t*)>;
  using SplitKeyPicker = std::function<raftkv::Status(
      const RegionInfo&, std::string*)>;
  using Clock = std::function<SteadyTimePoint()>;

  explicit SplitChecker(
      uint64_t max_region_size_bytes =
          kDefaultMaxRegionSizeBytes,
      uint64_t max_write_qps = kDefaultMaxWriteQps,
      IdAllocator allocate_id = IdAllocator(),
      SplitKeyPicker pick_split_key = SplitKeyPicker(),
      Clock clock = Clock(),
      std::chrono::milliseconds operator_timeout =
          std::chrono::milliseconds(30000));

  raftkv::Status Check(
      const RegionInfo& region,
      std::unique_ptr<Operator>* out) const;

  uint64_t MaxRegionSizeBytes() const;
  uint64_t MaxWriteQps() const;

 private:
  uint64_t max_region_size_bytes_;
  uint64_t max_write_qps_;
  IdAllocator allocate_id_;
  SplitKeyPicker pick_split_key_;
  Clock clock_;
  std::chrono::milliseconds operator_timeout_;
};

}  // namespace raftpd

#endif  // RAFTPD_SCHEDULE_SPLIT_CHECKER_H_
