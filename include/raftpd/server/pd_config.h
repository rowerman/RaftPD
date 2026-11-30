#ifndef RAFTPD_SERVER_PD_CONFIG_H_
#define RAFTPD_SERVER_PD_CONFIG_H_

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

#include "raftkv/common/status.h"

namespace raftpd {

// PD 节点的 Raft 地址。
struct PdPeer {
  uint64_t node_id = 0;
  std::string address;
};

// raftpd_server 的完整启动配置。
struct PdConfig {
  uint64_t node_id = 0;
  std::string listen_address = "127.0.0.1:9000";
  std::vector<PdPeer> pd_peers;
  std::string data_dir = "./raftpd-data";
  size_t max_replicas = 3;
  uint64_t schedule_interval_ms = 1000;
  uint64_t store_heartbeat_timeout_ms = 30000;
  size_t max_pending_operators = 64;
  uint64_t tso_lease_window_ms = 3000;
  size_t balance_tolerance = 1;
  uint64_t max_region_size_bytes = 64ULL * 1024 * 1024;
  uint64_t max_region_write_qps = 1000000;
};

// 校验节点、地址、副本和调度参数。
raftkv::Status ValidatePdConfig(const PdConfig& config);

// 从 key=value 文件覆盖配置，成功后整体提交。
raftkv::Status LoadPdConfigFile(
    const std::string& path, PdConfig* config);

// 解析命令行；配置文件先加载，再应用命令行覆盖。
raftkv::Status ParsePdCommandLine(
    int argc, char** argv, PdConfig* config,
    bool* help_requested);

}  // namespace raftpd

#endif  // RAFTPD_SERVER_PD_CONFIG_H_
