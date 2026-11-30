#ifndef RAFTPD_INTEGRATION_KV_AGENT_H_
#define RAFTPD_INTEGRATION_KV_AGENT_H_

#include <atomic>
#include <cstdint>
#include <string>
#include <vector>

#include "raftkv/common/status.h"

namespace raftpd {
namespace integration {

struct AgentEndpoint {
  std::string host;
  uint16_t port = 0;
};

struct AgentKvNode {
  uint64_t node_id = 0;
  AgentEndpoint endpoint;
};

// pd_kv_agent 的联调配置。
struct KvAgentConfig {
  std::vector<AgentEndpoint> pd_endpoints;
  std::vector<AgentKvNode> kv_nodes;
  uint64_t region_id = 1;
  uint64_t interval_ms = 200;
  uint64_t timeout_ms = 1000;
  uint64_t store_capacity_bytes = 1ULL << 30;
};

// 解析 pd_kv_agent 命令行。
raftkv::Status ParseKvAgentCommandLine(
    int argc, char** argv, KvAgentConfig* config,
    bool* help_requested);

// 周期性上报心跳并执行 PD 下发的管理指令。
raftkv::Status RunKvAgent(
    const KvAgentConfig& config,
    const std::atomic<bool>* stop);

}  // namespace integration
}  // namespace raftpd

#endif  // RAFTPD_INTEGRATION_KV_AGENT_H_
