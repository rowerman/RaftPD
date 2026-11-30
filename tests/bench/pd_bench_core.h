#ifndef RAFTPD_TESTS_BENCH_PD_BENCH_CORE_H_
#define RAFTPD_TESTS_BENCH_PD_BENCH_CORE_H_

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

#include "raftkv/common/status.h"

namespace raftpd {
namespace bench {

// pd_bench 支持的工作负载。
enum class Workload {
  kAll,
  kTsoSingle,
  kTsoBatch,
  kGetRegion,
};

// pd_bench 命令行配置。
struct Options {
  std::string host = "127.0.0.1";
  uint16_t port = 9000;
  size_t threads = 4;
  uint64_t warmup_ms = 1000;
  uint64_t duration_ms = 10000;
  uint64_t timeout_ms = 1000;
  uint32_t batch_count = 100;
  uint64_t key_count = 1000;
  std::string key_prefix = "region-";
  Workload workload = Workload::kAll;
};

// 成功请求的分位延迟。
struct LatencySummary {
  uint64_t p50_ns = 0;
  uint64_t p95_ns = 0;
  uint64_t p99_ns = 0;
  uint64_t max_ns = 0;
};

// 单个工作负载的聚合结果。
struct WorkloadResult {
  std::string name;
  uint64_t requests = 0;
  uint64_t successes = 0;
  uint64_t errors = 0;
  uint64_t elapsed_ns = 0;
  uint64_t items_per_request = 1;
  std::vector<uint64_t> latencies_ns;
  std::string last_error;
};

// 解析命令行；help_requested 为 true 时其余字段保持默认值。
raftkv::Status ParseOptions(
    int argc, char** argv, Options* options,
    bool* help_requested);

// 返回工作负载名称。
const char* WorkloadName(Workload workload);

// 将轮转序号转换为 GetRegion 查询键。
std::string BuildGetRegionKey(
    const std::string& prefix, uint64_t sequence);

// 按最近秩计算 P50、P95、P99 和最大值。
LatencySummary SummarizeLatencies(
    const std::vector<uint64_t>& latencies);

// 生成稳定的文本报告。
std::string FormatReport(
    const Options& options,
    const std::vector<WorkloadResult>& results);

// 执行配置的一个或全部工作负载。
raftkv::Status RunBenchmarks(
    const Options& options,
    std::vector<WorkloadResult>* results);

}  // namespace bench
}  // namespace raftpd

#endif  // RAFTPD_TESTS_BENCH_PD_BENCH_CORE_H_
