#include "raftpd/integration/kv_agent.h"

#include <gtest/gtest.h>

#include <atomic>
#include <string>
#include <vector>

#include "raftkv/common/status.h"

namespace raftpd {
namespace {

std::vector<char*> Arguments(
    const std::vector<std::string>& values,
    std::vector<std::string>* storage) {
  *storage = values;
  std::vector<char*> arguments;
  arguments.reserve(storage->size());
  for (std::string& value : *storage) {
    arguments.push_back(value.data());
  }
  return arguments;
}

TEST(KvAgentTest, ParsesEndpointsAndRuntimeOptions) {
  std::vector<std::string> storage;
  std::vector<char*> arguments = Arguments(
      {"pd_kv_agent",
       "--pd-endpoints=127.0.0.1:19001,127.0.0.1:19002",
       "--kv-nodes=1@127.0.0.1:20001,2@127.0.0.1:20002",
       "--region-id", "7", "--interval-ms=250",
       "--timeout-ms=750", "--capacity-bytes=4096"},
      &storage);
  integration::KvAgentConfig config;
  bool help = false;
  ASSERT_TRUE(integration::ParseKvAgentCommandLine(
                  static_cast<int>(arguments.size()),
                  arguments.data(), &config, &help)
                  .ok());
  EXPECT_FALSE(help);
  ASSERT_EQ(config.pd_endpoints.size(), 2U);
  EXPECT_EQ(config.pd_endpoints[1].port, 19002U);
  ASSERT_EQ(config.kv_nodes.size(), 2U);
  EXPECT_EQ(config.kv_nodes[0].node_id, 1U);
  EXPECT_EQ(config.kv_nodes[1].endpoint.host, "127.0.0.1");
  EXPECT_EQ(config.region_id, 7U);
  EXPECT_EQ(config.interval_ms, 250U);
  EXPECT_EQ(config.timeout_ms, 750U);
  EXPECT_EQ(config.store_capacity_bytes, 4096U);
}

TEST(KvAgentTest, HandlesHelpAndRejectsInvalidInput) {
  std::vector<std::string> storage;
  std::vector<char*> arguments =
      Arguments({"pd_kv_agent", "--help"}, &storage);
  integration::KvAgentConfig config;
  bool help = false;
  ASSERT_TRUE(integration::ParseKvAgentCommandLine(
                  static_cast<int>(arguments.size()),
                  arguments.data(), &config, &help)
                  .ok());
  EXPECT_TRUE(help);

  arguments = Arguments(
      {"pd_kv_agent", "--pd-endpoints=127.0.0.1:19001"},
      &storage);
  EXPECT_EQ(integration::ParseKvAgentCommandLine(
                static_cast<int>(arguments.size()),
                arguments.data(), &config, &help)
                .code(),
            raftkv::Code::kInvalidArgument);

  arguments = Arguments(
      {"pd_kv_agent",
       "--pd-endpoints=127.0.0.1:19001",
       "--kv-nodes=1@127.0.0.1:20001,1@127.0.0.1:20002"},
      &storage);
  EXPECT_EQ(integration::ParseKvAgentCommandLine(
                static_cast<int>(arguments.size()),
                arguments.data(), &config, &help)
                .code(),
            raftkv::Code::kInvalidArgument);
}

TEST(KvAgentTest, RejectsInvalidRuntimeArguments) {
  integration::KvAgentConfig config;
  std::atomic<bool> stop{false};
  EXPECT_EQ(integration::RunKvAgent(config, nullptr).code(),
            raftkv::Code::kInvalidArgument);
  EXPECT_EQ(integration::RunKvAgent(config, &stop).code(),
            raftkv::Code::kInvalidArgument);
}

}  // namespace
}  // namespace raftpd
