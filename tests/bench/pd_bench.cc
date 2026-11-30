#include "pd_bench_core.h"

#include <exception>
#include <iostream>
#include <string>
#include <vector>

namespace {

void PrintUsage(const char* program) {
  std::cout
      << "Usage: " << program << " [options]\n"
      << "  --address=HOST:PORT\n"
      << "  --threads=N\n"
      << "  --warmup-ms=N\n"
      << "  --duration-ms=N\n"
      << "  --timeout-ms=N\n"
      << "  --batch-count=N\n"
      << "  --key-count=N\n"
      << "  --key-prefix=TEXT\n"
      << "  --workload=all|tso-single|tso-batch|get-region\n"
      << "  --help\n";
}

}  // namespace

int main(int argc, char** argv) {
  raftpd::bench::Options options;
  bool help_requested = false;
  raftkv::Status status = raftpd::bench::ParseOptions(
      argc, argv, &options, &help_requested);
  if (!status.ok()) {
    std::cerr << status.ToString() << '\n';
    PrintUsage(argv[0]);
    return 1;
  }
  if (help_requested) {
    PrintUsage(argv[0]);
    return 0;
  }

  try {
    std::vector<raftpd::bench::WorkloadResult> results;
    status = raftpd::bench::RunBenchmarks(options, &results);
    if (!status.ok()) {
      std::cerr << status.ToString() << '\n';
      return 1;
    }
    std::cout << raftpd::bench::FormatReport(options, results);

    bool every_workload_ran = true;
    for (const auto& result : results) {
      every_workload_ran =
          every_workload_ran && result.successes > 0;
    }
    return every_workload_ran ? 0 : 2;
  } catch (const std::exception& error) {
    std::cerr << "pd_bench failed: " << error.what() << '\n';
  } catch (...) {
    std::cerr << "pd_bench failed with unknown exception\n";
  }
  return 1;
}
