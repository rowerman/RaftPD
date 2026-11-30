#include "pd_bench_core.h"

#include <algorithm>
#include <charconv>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <exception>
#include <functional>
#include <future>
#include <iomanip>
#include <memory>
#include <mutex>
#include <sstream>
#include <string_view>
#include <thread>
#include <utility>

#include "pd.pb.h"
#include "raftkv/net/event_loop.h"
#include "raftkv/rpc/rpc_client.h"
#include "raftpd/common/pd_methods.h"

namespace raftpd {
namespace bench {
namespace {

using std::chrono::milliseconds;
using std::chrono::steady_clock;

constexpr uint64_t kMaxThreads = 256;

template <typename Integer>
raftkv::Status ParseUnsigned(
    std::string_view text, Integer* output) {
  if (text.empty() || output == nullptr) {
    return raftkv::Status::InvalidArgument(
        "pd_bench integer is empty");
  }
  Integer parsed = 0;
  const auto result =
      std::from_chars(text.data(), text.data() + text.size(), parsed);
  if (result.ec != std::errc() ||
      result.ptr != text.data() + text.size()) {
    return raftkv::Status::InvalidArgument(
        "pd_bench integer is invalid: " + std::string(text));
  }
  *output = parsed;
  return raftkv::Status::OK();
}

raftkv::Status ParseEndpoint(
    std::string_view text, Options* options) {
  const size_t separator = text.rfind(':');
  if (separator == std::string_view::npos ||
      separator == 0 ||
      text.find(':') != separator) {
    return raftkv::Status::InvalidArgument(
        "pd_bench address is invalid: " + std::string(text));
  }
  const std::string_view port_text = text.substr(separator + 1);
  uint32_t port = 0;
  const raftkv::Status status = ParseUnsigned(port_text, &port);
  if (!status.ok() || port == 0 || port > 65535) {
    return raftkv::Status::InvalidArgument(
        "pd_bench port is invalid: " + std::string(text));
  }
  options->host = std::string(text.substr(0, separator));
  options->port = static_cast<uint16_t>(port);
  return raftkv::Status::OK();
}

raftkv::Status ParseWorkload(
    std::string_view text, Workload* workload) {
  if (text == "all") {
    *workload = Workload::kAll;
  } else if (text == "tso-single") {
    *workload = Workload::kTsoSingle;
  } else if (text == "tso-batch") {
    *workload = Workload::kTsoBatch;
  } else if (text == "get-region") {
    *workload = Workload::kGetRegion;
  } else {
    return raftkv::Status::InvalidArgument(
        "pd_bench workload is invalid: " + std::string(text));
  }
  return raftkv::Status::OK();
}

raftkv::Status ValidateOptions(const Options& options) {
  if (options.host.empty() || options.port == 0 ||
      options.threads == 0 || options.threads > kMaxThreads ||
      options.duration_ms == 0 || options.timeout_ms == 0 ||
      options.batch_count == 0 || options.key_count == 0 ||
      options.key_prefix.empty()) {
    return raftkv::Status::InvalidArgument(
        "pd_bench options are invalid");
  }
  return raftkv::Status::OK();
}

bool WaitUntil(const std::function<bool()>& predicate,
               milliseconds timeout) {
  const steady_clock::time_point deadline =
      steady_clock::now() + timeout;
  while (steady_clock::now() < deadline) {
    if (predicate()) {
      return true;
    }
    std::this_thread::sleep_for(milliseconds(10));
  }
  return predicate();
}

class LoopClient {
 public:
  LoopClient(std::string name, std::string host, uint16_t port) {
    std::promise<raftkv::EventLoop*> ready;
    std::future<raftkv::EventLoop*> future = ready.get_future();
    thread_ = std::thread(
        [this, name = std::move(name),
         host = std::move(host), port, &ready] {
          raftkv::EventLoop loop;
          loop_ = &loop;
          client_ = std::make_unique<raftkv::RpcClient>(
              &loop, std::move(name), std::move(host), port);
          client_->Connect();
          ready.set_value(loop_);
          loop.Loop();
          loop_ = nullptr;
        });
    loop_ = future.get();
    connected_ = WaitUntil(
        [this] { return client_->Connected(); }, milliseconds(5000));
    if (!connected_) {
      Shutdown();
    }
  }

  ~LoopClient() { Shutdown(); }

  LoopClient(const LoopClient&) = delete;
  LoopClient& operator=(const LoopClient&) = delete;

  bool connected() const { return connected_; }

  template <typename Request, typename Response>
  raftkv::Status Call(uint32_t method_id, const Request& request,
                      Response* response,
                      uint64_t timeout_ms) const {
    if (response == nullptr) {
      return raftkv::Status::InvalidArgument(
          "pd_bench response is null");
    }
    if (!client_->Connected()) {
      return raftkv::Status::IOError(
          "pd_bench client is disconnected");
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
          "pd_bench rpc timed out");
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
          "pd_bench received an unexpected rpc frame");
    }
    if (!response->ParseFromString(outcome.frame.payload)) {
      return raftkv::Status::Corruption(
          "pd_bench response protobuf is invalid");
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
  bool connected_ = false;
};

struct WorkerResult {
  uint64_t requests = 0;
  uint64_t successes = 0;
  uint64_t errors = 0;
  std::vector<uint64_t> latencies_ns;
  std::string last_error;
};

struct StartGate {
  std::mutex mutex;
  std::condition_variable cv;
  size_t ready = 0;
  bool start = false;
  bool abort = false;
  std::string error;
  steady_clock::time_point warmup_deadline;
  steady_clock::time_point measure_deadline;
};

raftkv::Status RemoteError(const std::string& error) {
  return raftkv::Status::IOError(
      "pd_bench rpc response error: " + error);
}

raftkv::Status RunTsoRequest(
    const LoopClient& client, const Options& options,
    uint32_t count, uint64_t* latency_ns) {
  proto::TsoRequest request;
  request.set_count(count);
  proto::TsoResponse response;
  const steady_clock::time_point started = steady_clock::now();
  const raftkv::Status status = client.Call(
      kPdGetTsoRpcMethod, request, &response, options.timeout_ms);
  const steady_clock::time_point finished = steady_clock::now();
  *latency_ns = static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          finished - started)
          .count());
  if (!status.ok()) {
    return status;
  }
  if (!response.error().empty()) {
    return RemoteError(response.error());
  }
  if (response.count() != count) {
    return raftkv::Status::Corruption(
        "pd_bench tso count mismatch");
  }
  return raftkv::Status::OK();
}

raftkv::Status RunGetRegionRequest(
    const LoopClient& client, const Options& options,
    std::string_view key, uint64_t* latency_ns) {
  proto::GetRegionRequest request;
  request.set_key(std::string(key));
  proto::GetRegionResponse response;
  const steady_clock::time_point started = steady_clock::now();
  const raftkv::Status status = client.Call(
      kPdGetRegionRpcMethod, request, &response,
      options.timeout_ms);
  const steady_clock::time_point finished = steady_clock::now();
  *latency_ns = static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          finished - started)
          .count());
  if (!status.ok()) {
    return status;
  }
  if (!response.error().empty()) {
    return RemoteError(response.error());
  }
  if (!response.has_region() || !response.has_leader() ||
      !response.has_leader_store()) {
    return raftkv::Status::Corruption(
        "pd_bench get-region response is incomplete");
  }
  return raftkv::Status::OK();
}

void RunPhase(
    Workload workload, const LoopClient& client,
    const Options& options, size_t worker_id,
    steady_clock::time_point deadline, bool record,
    WorkerResult* result) {
  uint64_t sequence = worker_id;
  while (steady_clock::now() < deadline) {
    uint64_t latency_ns = 0;
    raftkv::Status status;
    if (workload == Workload::kTsoSingle) {
      status = RunTsoRequest(
          client, options, 1, &latency_ns);
    } else if (workload == Workload::kTsoBatch) {
      status = RunTsoRequest(
          client, options, options.batch_count, &latency_ns);
    } else {
      const std::string key = BuildGetRegionKey(
          options.key_prefix, sequence % options.key_count);
      status = RunGetRegionRequest(
          client, options, key, &latency_ns);
      sequence += options.threads;
    }

    if (!record) {
      continue;
    }
    ++result->requests;
    if (status.ok()) {
      ++result->successes;
      result->latencies_ns.push_back(latency_ns);
    } else {
      ++result->errors;
      result->last_error = status.ToString();
    }
  }
}

void RunWorker(
    Workload workload, const Options& options,
    size_t worker_id, StartGate* gate,
    WorkerResult* result) {
  bool reported_ready = false;
  try {
    LoopClient client(
        "pd-bench-" + std::to_string(worker_id),
        options.host, options.port);
    std::string setup_error;
    if (!client.connected()) {
      setup_error = "pd_bench worker failed to connect";
    }

    steady_clock::time_point warmup_deadline;
    steady_clock::time_point measure_deadline;
    {
      std::unique_lock<std::mutex> lock(gate->mutex);
      ++gate->ready;
      reported_ready = true;
      if (!setup_error.empty() && gate->error.empty()) {
        gate->error = setup_error;
      }
      gate->cv.notify_all();
      if (!setup_error.empty()) {
        return;
      }
      gate->cv.wait(lock, [gate] {
        return gate->start || gate->abort;
      });
      if (gate->abort) {
        return;
      }
      warmup_deadline = gate->warmup_deadline;
      measure_deadline = gate->measure_deadline;
    }

    RunPhase(
        workload, client, options, worker_id,
        warmup_deadline, false, result);
    RunPhase(
        workload, client, options, worker_id,
        measure_deadline, true, result);
  } catch (const std::exception& error) {
    std::lock_guard<std::mutex> lock(gate->mutex);
    if (!reported_ready) {
      ++gate->ready;
    }
    gate->abort = true;
    if (gate->error.empty()) {
      gate->error = error.what();
    }
    result->last_error = error.what();
    gate->cv.notify_all();
  } catch (...) {
    std::lock_guard<std::mutex> lock(gate->mutex);
    if (!reported_ready) {
      ++gate->ready;
    }
    gate->abort = true;
    if (gate->error.empty()) {
      gate->error = "pd_bench worker failed";
    }
    result->last_error = "pd_bench worker failed";
    gate->cv.notify_all();
  }
}

raftkv::Status RunWorkload(
    Workload workload, const Options& options,
    WorkloadResult* output) {
  StartGate gate;
  std::vector<WorkerResult> workers(options.threads);
  std::vector<std::thread> threads;
  threads.reserve(options.threads);
  for (size_t i = 0; i < options.threads; ++i) {
    threads.emplace_back(
        RunWorker, workload, std::cref(options), i, &gate,
        &workers[i]);
  }

  {
    std::unique_lock<std::mutex> lock(gate.mutex);
    if (!gate.cv.wait_for(
            lock, std::chrono::seconds(10),
            [&gate, &options] {
              return gate.ready == options.threads ||
                     !gate.error.empty();
            })) {
      gate.error = "pd_bench workers did not become ready";
    }
    if (gate.error.empty()) {
      const steady_clock::time_point now = steady_clock::now();
      gate.warmup_deadline =
          now + milliseconds(options.warmup_ms);
      gate.measure_deadline =
          gate.warmup_deadline + milliseconds(options.duration_ms);
      gate.start = true;
    } else {
      gate.abort = true;
    }
    gate.cv.notify_all();
  }
  for (std::thread& thread : threads) {
    thread.join();
  }
  if (!gate.error.empty()) {
    return raftkv::Status::IOError(gate.error);
  }

  output->name = WorkloadName(workload);
  output->elapsed_ns =
      options.duration_ms * 1000000ULL;
  output->items_per_request =
      workload == Workload::kTsoBatch
          ? options.batch_count
          : 1;
  for (const WorkerResult& worker : workers) {
    output->requests += worker.requests;
    output->successes += worker.successes;
    output->errors += worker.errors;
    output->latencies_ns.insert(
        output->latencies_ns.end(),
        worker.latencies_ns.begin(), worker.latencies_ns.end());
    if (!worker.last_error.empty()) {
      output->last_error = worker.last_error;
    }
  }
  return raftkv::Status::OK();
}

uint64_t Percentile(
    const std::vector<uint64_t>& sorted, uint32_t percent) {
  if (sorted.empty()) {
    return 0;
  }
  const size_t rank =
      (sorted.size() * percent + 99) / 100;
  return sorted[rank == 0 ? 0 : rank - 1];
}

}  // namespace

raftkv::Status ParseOptions(
    int argc, char** argv, Options* options,
    bool* help_requested) {
  if (options == nullptr || help_requested == nullptr ||
      argc < 0 || (argc > 0 && argv == nullptr)) {
    return raftkv::Status::InvalidArgument(
        "pd_bench option output is invalid");
  }

  Options parsed;
  *help_requested = false;
  for (int i = 1; i < argc; ++i) {
    const std::string_view argument = argv[i];
    if (argument == "--help" || argument == "-h") {
      *help_requested = true;
      *options = std::move(parsed);
      return raftkv::Status::OK();
    }
    if (argument.size() < 3 ||
        argument.substr(0, 2) != "--") {
      return raftkv::Status::InvalidArgument(
          "pd_bench argument is invalid: " +
              std::string(argument));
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
          "pd_bench option value is missing: " +
              std::string(name));
    }

    raftkv::Status status;
    if (name == "address") {
      status = ParseEndpoint(value, &parsed);
    } else if (name == "threads") {
      status = ParseUnsigned(value, &parsed.threads);
    } else if (name == "warmup-ms") {
      status = ParseUnsigned(value, &parsed.warmup_ms);
    } else if (name == "duration-ms") {
      status = ParseUnsigned(value, &parsed.duration_ms);
    } else if (name == "timeout-ms") {
      status = ParseUnsigned(value, &parsed.timeout_ms);
    } else if (name == "batch-count") {
      status = ParseUnsigned(value, &parsed.batch_count);
    } else if (name == "key-count") {
      status = ParseUnsigned(value, &parsed.key_count);
    } else if (name == "key-prefix") {
      parsed.key_prefix = std::string(value);
      status = raftkv::Status::OK();
    } else if (name == "workload") {
      status = ParseWorkload(value, &parsed.workload);
    } else {
      status = raftkv::Status::InvalidArgument(
          "pd_bench option is unknown: " + std::string(name));
    }
    if (!status.ok()) {
      return status;
    }
  }

  const raftkv::Status validation = ValidateOptions(parsed);
  if (!validation.ok()) {
    return validation;
  }
  *options = std::move(parsed);
  return raftkv::Status::OK();
}

const char* WorkloadName(Workload workload) {
  switch (workload) {
    case Workload::kAll:
      return "all";
    case Workload::kTsoSingle:
      return "tso-single";
    case Workload::kTsoBatch:
      return "tso-batch";
    case Workload::kGetRegion:
      return "get-region";
  }
  return "unknown";
}

std::string BuildGetRegionKey(
    const std::string& prefix, uint64_t sequence) {
  return prefix + std::to_string(sequence);
}

LatencySummary SummarizeLatencies(
    const std::vector<uint64_t>& latencies) {
  LatencySummary summary;
  if (latencies.empty()) {
    return summary;
  }
  std::vector<uint64_t> sorted = latencies;
  std::sort(sorted.begin(), sorted.end());
  summary.p50_ns = Percentile(sorted, 50);
  summary.p95_ns = Percentile(sorted, 95);
  summary.p99_ns = Percentile(sorted, 99);
  summary.max_ns = sorted.back();
  return summary;
}

std::string FormatReport(
    const Options& options,
    const std::vector<WorkloadResult>& results) {
  std::ostringstream output;
  output << "pd_bench address=" << options.host << ":"
         << options.port << " threads=" << options.threads
         << " warmup_ms=" << options.warmup_ms
         << " duration_ms=" << options.duration_ms
         << " batch_count=" << options.batch_count << '\n';
  output << "workload\trequests\tsuccess\terrors\telapsed_ms"
            "\trpc_qps\titem_qps\tp50_us\tp95_us\tp99_us"
            "\tmax_us\tlast_error\n";
  for (const WorkloadResult& result : results) {
    const LatencySummary latency =
        SummarizeLatencies(result.latencies_ns);
    const double seconds =
        static_cast<double>(result.elapsed_ns) / 1.0e9;
    const double qps = seconds > 0.0
                           ? static_cast<double>(result.successes) /
                                 seconds
                           : 0.0;
    const double item_qps =
        qps * static_cast<double>(result.items_per_request);
    output << result.name << '\t' << result.requests << '\t'
           << result.successes << '\t' << result.errors << '\t'
           << std::fixed << std::setprecision(3)
           << static_cast<double>(result.elapsed_ns) / 1.0e6
           << '\t' << std::setprecision(2) << qps << '\t'
           << item_qps << '\t'
           << static_cast<double>(latency.p50_ns) / 1.0e3
           << '\t'
           << static_cast<double>(latency.p95_ns) / 1.0e3
           << '\t'
           << static_cast<double>(latency.p99_ns) / 1.0e3
           << '\t'
           << static_cast<double>(latency.max_ns) / 1.0e3
           << '\t' << result.last_error << '\n';
  }
  return output.str();
}

raftkv::Status RunBenchmarks(
    const Options& options,
    std::vector<WorkloadResult>* results) {
  if (results == nullptr) {
    return raftkv::Status::InvalidArgument(
        "pd_bench results are null");
  }
  const raftkv::Status validation = ValidateOptions(options);
  if (!validation.ok()) {
    return validation;
  }

  std::vector<Workload> workloads;
  if (options.workload == Workload::kAll) {
    workloads = {
        Workload::kTsoSingle,
        Workload::kTsoBatch,
        Workload::kGetRegion,
    };
  } else {
    workloads.push_back(options.workload);
  }

  results->clear();
  results->reserve(workloads.size());
  for (Workload workload : workloads) {
    WorkloadResult result;
    const raftkv::Status status =
        RunWorkload(workload, options, &result);
    if (!status.ok()) {
      return status;
    }
    results->push_back(std::move(result));
  }
  return raftkv::Status::OK();
}

}  // namespace bench
}  // namespace raftpd
