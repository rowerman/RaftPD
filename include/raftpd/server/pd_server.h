#ifndef RAFTPD_SERVER_PD_SERVER_H_
#define RAFTPD_SERVER_PD_SERVER_H_

#include <cstdint>
#include <memory>

#include "raftkv/common/status.h"
#include "raftkv/raft/raft_node.h"
#include "raftpd/server/pd_config.h"

namespace raftkv {
class EventLoop;
}

namespace raftpd {

// 组装 Raft、元数据、TSO、调度器和 RPC 的 PD 服务。
class PdServer final {
 public:
  // 创建服务并注册全部 RPC，不启动线程或监听器。
  static raftkv::Status Create(
      raftkv::EventLoop* loop,
      PdConfig config,
      std::unique_ptr<PdServer>* server);

  ~PdServer();

  PdServer(const PdServer&) = delete;
  PdServer& operator=(const PdServer&) = delete;

  // 启动 RPC、Raft 和后台调度；重复调用幂等。
  raftkv::Status Start();

  // 停止后台调度、Raft 和 RPC；幂等。
  raftkv::Status Stop();

  // Start 前返回配置端口，Start 后返回实际监听端口。
  uint16_t Port() const;

  // 线程安全地返回 Raft 状态镜像。
  raftkv::RaftNodeStatus GetRaftStatus() const;

 private:
  struct Impl;

  explicit PdServer(std::shared_ptr<Impl> impl);

  std::shared_ptr<Impl> impl_;
};

}  // namespace raftpd

#endif  // RAFTPD_SERVER_PD_SERVER_H_
