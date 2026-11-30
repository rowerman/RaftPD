#include <atomic>
#include <csignal>
#include <exception>
#include <iostream>
#include <pthread.h>
#include <thread>

#include "raftpd/integration/kv_agent.h"

namespace {

void PrintUsage(const char* program) {
  std::cout
      << "Usage: " << program << " [options]\n"
      << "  --pd-endpoints=HOST:PORT,...\n"
      << "  --kv-nodes=ID@HOST:PORT,...\n"
      << "  --region-id=N\n"
      << "  --interval-ms=N\n"
      << "  --timeout-ms=N\n"
      << "  --capacity-bytes=N\n"
      << "  --help\n";
}

}  // namespace

int main(int argc, char** argv) {
  raftpd::integration::KvAgentConfig config;
  bool help_requested = false;
  raftkv::Status status =
      raftpd::integration::ParseKvAgentCommandLine(
          argc, argv, &config, &help_requested);
  if (!status.ok()) {
    std::cerr << status.ToString() << '\n';
    PrintUsage(argv[0]);
    return 1;
  }
  if (help_requested) {
    PrintUsage(argv[0]);
    return 0;
  }

  sigset_t signals;
  sigemptyset(&signals);
  sigaddset(&signals, SIGINT);
  sigaddset(&signals, SIGTERM);
  if (pthread_sigmask(SIG_BLOCK, &signals, nullptr) != 0) {
    std::cerr << "failed to block termination signals\n";
    return 1;
  }

  std::atomic<bool> stop{false};
  std::thread signal_thread([&stop, signals] {
    int signal = 0;
    (void)sigwait(&signals, &signal);
    stop.store(true, std::memory_order_release);
  });

  try {
    status = raftpd::integration::RunKvAgent(config, &stop);
  } catch (const std::exception& error) {
    std::cerr << "pd_kv_agent failed: " << error.what() << '\n';
    stop.store(true, std::memory_order_release);
    pthread_kill(signal_thread.native_handle(), SIGTERM);
    signal_thread.join();
    pthread_sigmask(SIG_UNBLOCK, &signals, nullptr);
    return 1;
  } catch (...) {
    std::cerr << "pd_kv_agent failed with unknown exception\n";
    stop.store(true, std::memory_order_release);
    pthread_kill(signal_thread.native_handle(), SIGTERM);
    signal_thread.join();
    pthread_sigmask(SIG_UNBLOCK, &signals, nullptr);
    return 1;
  }

  if (!stop.load(std::memory_order_acquire)) {
    pthread_kill(signal_thread.native_handle(), SIGTERM);
  }
  signal_thread.join();
  pthread_sigmask(SIG_UNBLOCK, &signals, nullptr);
  if (!status.ok()) {
    std::cerr << status.ToString() << '\n';
    return 1;
  }
  return 0;
}
