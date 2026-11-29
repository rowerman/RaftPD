#include <gtest/gtest.h>
#include <google/protobuf/stubs/common.h>

#include "raftkv/common/status.h"
#include "raftkv/net/event_loop.h"
#include "raftkv/raft/state_machine.h"
#include "raftkv/rpc/frame_codec.h"

TEST(PdSmokeTest, SharedDependenciesAreAvailable) {
  EXPECT_TRUE(raftkv::Status::OK().ok());
  EXPECT_GT(raftkv::kRpcFrameMaxPayloadSize, 0U);
  EXPECT_GE(GOOGLE_PROTOBUF_VERSION, 3012000);
}
