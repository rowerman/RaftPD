#include <pthread.h>

#include <csignal>
#include <exception>
#include <iostream>
#include <memory>
#include <thread>

#include "raftkv/net/event_loop.h"
#include "raftpd/server/pd_config.h"
#include "raftpd/server/pd_server.h"

namespace {

void PrintUsage(const char* program) {
  std::cout
      << "Usage: " << program << " [options]\n"
      << "  --config=PATH\n"
      << "  --node-id=ID\n"
      << "  --listen=HOST:PORT\n"
      << "  --peers=ID@HOST:PORT,...\n"
      << "  --data-dir=PATH\n"
      << "  --max-replicas=N\n"
      << "  --schedule-interval-ms=N\n"
      << "  --store-heartbeat-timeout-ms=N\n"
      << "  --max-pending-operators=N\n"
      << "  --tso-lease-window-ms=N\n"
      << "  --balance-tolerance=N\n"
      << "  --max-region-size-bytes=N\n"
      << "  --max-region-write-qps=N\n";
}

}  // namespace

int main(int argc, char** argv) {
  raftpd::PdConfig config;
  bool help_requested = false;
  raftkv::Status status = raftpd::ParsePdCommandLine(
      argc, argv, &config, &help_requested);
  if (!status.ok()) {
    std::cerr << status.ToString() << '\n';
    return 1;
  }
  if (help_requested) {
    PrintUsage(argv[0]);
    return 0;
  }

  // 终止信号由专用线程消费，避免 Raft 和 RPC 线程分别处理。
  sigset_t signals;
  sigemptyset(&signals);
  sigaddset(&signals, SIGINT);
  sigaddset(&signals, SIGTERM);
  if (pthread_sigmask(SIG_BLOCK, &signals, nullptr) != 0) {
    std::cerr << "failed to block termination signals\n";
    return 1;
  }

  try {
    raftkv::EventLoop loop;
    std::unique_ptr<raftpd::PdServer> server;
    status = raftpd::PdServer::Create(
        &loop, std::move(config), &server);
    if (!status.ok()) {
      std::cerr << status.ToString() << '\n';
      pthread_sigmask(SIG_UNBLOCK, &signals, nullptr);
      return 1;
    }
    status = server->Start();
    if (!status.ok()) {
      std::cerr << status.ToString() << '\n';
      server->Stop();
      pthread_sigmask(SIG_UNBLOCK, &signals, nullptr);
      return 1;
    }

    std::thread signal_thread([&loop, signals] {
      int signal = 0;
      (void)sigwait(&signals, &signal);
      loop.Quit();
    });

    std::cout << "raftpd_server listening on 127.0.0.1:"
              << server->Port() << '\n';
    loop.Loop();

    server->Stop();
    signal_thread.join();
    pthread_sigmask(SIG_UNBLOCK, &signals, nullptr);
    return 0;
  } catch (const std::exception& error) {
    std::cerr << "raftpd_server failed: " << error.what() << '\n';
  } catch (...) {
    std::cerr << "raftpd_server failed with unknown exception\n";
  }

  pthread_sigmask(SIG_UNBLOCK, &signals, nullptr);
  return 1;
}
