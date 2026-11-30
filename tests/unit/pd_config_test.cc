#include "raftpd/server/pd_config.h"

#include <gtest/gtest.h>

#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <stdexcept>
#include <string>
#include <vector>

#include "raftkv/common/status.h"

namespace raftpd {
namespace {

class TempConfig {
 public:
  explicit TempConfig(const std::string& contents) {
    char pattern[] = "/tmp/raftpd-config-XXXXXX";
    const char* created = ::mkdtemp(pattern);
    if (created == nullptr) {
      throw std::runtime_error("mkdtemp failed");
    }
    directory_ = created;
    path_ = directory_ + "/pd.conf";
    std::ofstream output(path_);
    output << contents;
    if (!output) {
      throw std::runtime_error("failed to write config");
    }
  }

  ~TempConfig() {
    std::error_code error;
    std::filesystem::remove_all(directory_, error);
  }

  const std::string& path() const { return path_; }

 private:
  std::string directory_;
  std::string path_;
};

raftkv::Status ParseArgs(
    const std::vector<std::string>& arguments, PdConfig* config,
    bool* help_requested) {
  std::vector<char*> argv;
  argv.reserve(arguments.size());
  for (const std::string& argument : arguments) {
    argv.push_back(const_cast<char*>(argument.c_str()));
  }
  return ParsePdCommandLine(
      static_cast<int>(argv.size()), argv.data(),
      config, help_requested);
}

std::string ValidConfigFile() {
  return
      "# PD node 2\n"
      "node_id = 2\n"
      "listen_address = 0.0.0.0:9002\n"
      "pd_peers = 1@127.0.0.1:9001, 2@127.0.0.1:9002, "
      "3@127.0.0.1:9003\n"
      "data_dir = /tmp/raftpd-node2\n"
      "max_replicas = 5\n"
      "schedule_interval_ms = 250\n"
      "store_heartbeat_timeout_ms = 1500\n"
      "max_pending_operators = 128\n"
      "tso_lease_window_ms = 4000\n"
      "balance_tolerance = 2\n"
      "max_region_size_bytes = 1048576\n"
      "max_region_write_qps = 5000\n";
}

TEST(PdConfigTest, DefaultsAreStableAndRequireNodeId) {
  const PdConfig config;
  EXPECT_EQ(config.node_id, 0U);
  EXPECT_EQ(config.listen_address, "127.0.0.1:9000");
  EXPECT_TRUE(config.pd_peers.empty());
  EXPECT_EQ(config.data_dir, "./raftpd-data");
  EXPECT_EQ(config.max_replicas, 3U);
  EXPECT_EQ(config.schedule_interval_ms, 1000U);
  EXPECT_EQ(config.store_heartbeat_timeout_ms, 30000U);
  EXPECT_EQ(config.max_pending_operators, 64U);
  EXPECT_EQ(config.tso_lease_window_ms, 3000U);
  EXPECT_EQ(config.balance_tolerance, 1U);
  EXPECT_EQ(config.max_region_size_bytes, 64ULL * 1024 * 1024);
  EXPECT_EQ(config.max_region_write_qps, 1000000U);
  EXPECT_EQ(ValidatePdConfig(config).code(),
            raftkv::Code::kInvalidArgument);
}

TEST(PdConfigTest, ValidatesBoundsAddressesAndPeers) {
  PdConfig config;
  config.node_id = 1;
  EXPECT_TRUE(ValidatePdConfig(config).ok());

  config.max_replicas = 0;
  EXPECT_EQ(ValidatePdConfig(config).code(),
            raftkv::Code::kInvalidArgument);
  config.max_replicas = 3;

  config.store_heartbeat_timeout_ms = 0;
  EXPECT_EQ(ValidatePdConfig(config).code(),
            raftkv::Code::kInvalidArgument);
  config.store_heartbeat_timeout_ms = 30000;

  config.listen_address = "127.0.0.1:0";
  EXPECT_EQ(ValidatePdConfig(config).code(),
            raftkv::Code::kInvalidArgument);
  config.listen_address = "127.0.0.1:9000";

  config.pd_peers = {
      PdPeer{1, "127.0.0.1:9001"},
      PdPeer{2, "127.0.0.1:9002"}};
  EXPECT_TRUE(ValidatePdConfig(config).ok());
  config.pd_peers[1].node_id = 1;
  EXPECT_EQ(ValidatePdConfig(config).code(),
            raftkv::Code::kInvalidArgument);
  config.pd_peers[1] = PdPeer{2, "127.0.0.1:9002"};
  config.pd_peers.push_back(PdPeer{3, "127.0.0.1:9002"});
  EXPECT_EQ(ValidatePdConfig(config).code(),
            raftkv::Code::kInvalidArgument);
}

TEST(PdConfigTest, LoadsPartialFileAndMultiplePeers) {
  TempConfig file(ValidConfigFile());
  PdConfig config;
  ASSERT_TRUE(LoadPdConfigFile(file.path(), &config).ok());

  EXPECT_EQ(config.node_id, 2U);
  EXPECT_EQ(config.listen_address, "0.0.0.0:9002");
  ASSERT_EQ(config.pd_peers.size(), 3U);
  EXPECT_EQ(config.pd_peers[0].node_id, 1U);
  EXPECT_EQ(config.pd_peers[1].address, "127.0.0.1:9002");
  EXPECT_EQ(config.pd_peers[2].node_id, 3U);
  EXPECT_EQ(config.data_dir, "/tmp/raftpd-node2");
  EXPECT_EQ(config.max_replicas, 5U);
  EXPECT_EQ(config.schedule_interval_ms, 250U);
  EXPECT_EQ(config.store_heartbeat_timeout_ms, 1500U);
  EXPECT_EQ(config.max_pending_operators, 128U);
  EXPECT_EQ(config.tso_lease_window_ms, 4000U);
  EXPECT_EQ(config.balance_tolerance, 2U);
  EXPECT_EQ(config.max_region_size_bytes, 1048576U);
  EXPECT_EQ(config.max_region_write_qps, 5000U);
}

TEST(PdConfigTest, RejectsMalformedConfigFiles) {
  PdConfig config;
  TempConfig missing("listen_address=127.0.0.1:9000\n");
  EXPECT_EQ(LoadPdConfigFile(missing.path(), &config).code(),
            raftkv::Code::kInvalidArgument);

  TempConfig unknown(ValidConfigFile() + "unknown=1\n");
  EXPECT_EQ(LoadPdConfigFile(unknown.path(), &config).code(),
            raftkv::Code::kInvalidArgument);

  TempConfig duplicate(ValidConfigFile() + "max_replicas=4\n");
  EXPECT_EQ(LoadPdConfigFile(duplicate.path(), &config).code(),
            raftkv::Code::kInvalidArgument);

  TempConfig no_separator("node_id\n");
  EXPECT_EQ(LoadPdConfigFile(no_separator.path(), &config).code(),
            raftkv::Code::kInvalidArgument);

  TempConfig bad_peer(
      "node_id=1\n"
      "pd_peers=1@127.0.0.1:9001,1@127.0.0.1:9002\n");
  EXPECT_EQ(LoadPdConfigFile(bad_peer.path(), &config).code(),
            raftkv::Code::kInvalidArgument);

  EXPECT_EQ(LoadPdConfigFile("/tmp/raftpd-no-such-config", &config).code(),
            raftkv::Code::kIOError);
}

TEST(PdConfigTest, CommandLineOverridesFileIndependentOfOrder) {
  TempConfig file(ValidConfigFile());
  PdConfig config;
  bool help = false;
  const raftkv::Status status = ParseArgs(
      {"raftpd_server",
       "--node-id=3",
       "--listen", "127.0.0.1:7002",
       "--config", file.path(),
       "--peers=1@127.0.0.1:7001,3@127.0.0.1:7002",
       "--data-dir=/tmp/pd-cli",
       "--max-replicas=4",
       "--schedule-interval-ms", "500",
       "--store-heartbeat-timeout-ms=1750",
       "--max-pending-operators=16",
       "--tso-lease-window-ms=6000",
       "--balance-tolerance=3",
       "--max-region-size-bytes=2097152",
       "--max-region-write-qps=7000"},
      &config, &help);

  ASSERT_TRUE(status.ok()) << status.ToString();
  EXPECT_FALSE(help);
  EXPECT_EQ(config.node_id, 3U);
  EXPECT_EQ(config.listen_address, "127.0.0.1:7002");
  ASSERT_EQ(config.pd_peers.size(), 2U);
  EXPECT_EQ(config.pd_peers[0].node_id, 1U);
  EXPECT_EQ(config.pd_peers[1].node_id, 3U);
  EXPECT_EQ(config.data_dir, "/tmp/pd-cli");
  EXPECT_EQ(config.max_replicas, 4U);
  EXPECT_EQ(config.schedule_interval_ms, 500U);
  EXPECT_EQ(config.store_heartbeat_timeout_ms, 1750U);
  EXPECT_EQ(config.max_pending_operators, 16U);
  EXPECT_EQ(config.tso_lease_window_ms, 6000U);
  EXPECT_EQ(config.balance_tolerance, 3U);
  EXPECT_EQ(config.max_region_size_bytes, 2097152U);
  EXPECT_EQ(config.max_region_write_qps, 7000U);
}

TEST(PdConfigTest, HelpSkipsValidation) {
  PdConfig config;
  bool help = false;
  EXPECT_TRUE(ParseArgs(
                  {"raftpd_server", "--unknown=x", "--help"},
                  &config, &help)
                  .ok());
  EXPECT_TRUE(help);
}

TEST(PdConfigTest, RejectsInvalidCommandLines) {
  PdConfig config;
  config.node_id = 1;
  bool help = false;
  EXPECT_EQ(ParseArgs(
                {"raftpd_server", "--unknown=1"},
                &config, &help)
                .code(),
            raftkv::Code::kInvalidArgument);
  EXPECT_EQ(ParseArgs(
                {"raftpd_server", "--node-id=2", "--node-id=3"},
                &config, &help)
                .code(),
            raftkv::Code::kInvalidArgument);
  EXPECT_EQ(ParseArgs(
                {"raftpd_server", "--node-id"},
                &config, &help)
                .code(),
            raftkv::Code::kInvalidArgument);
  EXPECT_EQ(ParseArgs(
                {"raftpd_server", "--node-id=abc"},
                &config, &help)
                .code(),
            raftkv::Code::kInvalidArgument);
  EXPECT_EQ(ParseArgs(
                {"raftpd_server", "node-id=2"},
                &config, &help)
                .code(),
            raftkv::Code::kInvalidArgument);
  EXPECT_EQ(ParsePdCommandLine(
                1, nullptr, &config, &help)
                .code(),
            raftkv::Code::kInvalidArgument);
  EXPECT_EQ(ParsePdCommandLine(
                1, nullptr, nullptr, &help)
                .code(),
            raftkv::Code::kInvalidArgument);
}

}  // namespace
}  // namespace raftpd
