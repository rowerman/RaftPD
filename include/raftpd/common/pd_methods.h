#ifndef RAFTPD_COMMON_PD_METHODS_H_
#define RAFTPD_COMMON_PD_METHODS_H_

#include <cstdint>

namespace raftpd {

// RaftPD 自定义帧 RPC 的固定方法编号。
inline constexpr uint32_t kPdGetTsoRpcMethod = 301;
inline constexpr uint32_t kPdAllocIdRpcMethod = 302;
inline constexpr uint32_t kPdStoreHeartbeatRpcMethod = 303;
inline constexpr uint32_t kPdRegionHeartbeatRpcMethod = 304;
inline constexpr uint32_t kPdGetRegionRpcMethod = 305;
inline constexpr uint32_t kPdScanRegionsRpcMethod = 306;

}  // namespace raftpd

#endif  // RAFTPD_COMMON_PD_METHODS_H_
