#include "raftpd/metadata/routing_table.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <limits>
#include <random>
#include <string>
#include <vector>

#include "pd.pb.h"
#include "raftkv/common/status.h"

namespace raftpd {
namespace {

constexpr uint64_t kMaxScanLimit = 2000;

proto::Peer MakePeer(uint64_t peer_id, uint64_t store_id,
                     proto::PeerRole role = proto::PEER_ROLE_VOTER) {
  proto::Peer peer;
  peer.set_id(peer_id);
  peer.set_store_id(store_id);
  peer.set_role(role);
  return peer;
}

proto::Region MakeRegion(uint64_t region_id, const std::string& start_key,
                         const std::string& end_key, uint64_t version = 1,
                         uint64_t conf_ver = 1,
                         uint64_t peer_id_base = 1000) {
  proto::Region region;
  region.set_id(region_id);
  region.set_start_key(start_key);
  region.set_end_key(end_key);
  region.mutable_epoch()->set_version(version);
  region.mutable_epoch()->set_conf_ver(conf_ver);
  for (uint64_t store_id = 1; store_id <= 3; ++store_id) {
    *region.add_peers() =
        MakePeer(peer_id_base + store_id, store_id);
  }
  return region;
}

proto::RegionHeartbeatRequest MakeHeartbeat(const proto::Region& region,
                                            uint64_t leader_store_id = 1) {
  proto::RegionHeartbeatRequest request;
  *request.mutable_region() = region;
  for (const proto::Peer& peer : region.peers()) {
    if (peer.store_id() == leader_store_id) {
      *request.mutable_leader() = peer;
      break;
    }
  }
  *request.add_down_peers() = MakePeer(9001, 9);
  request.set_approximate_size_bytes(1024);
  request.set_read_qps(100);
  request.set_write_qps(20);
  return request;
}

proto::Region MakeSplitChild(const proto::Region& source,
                             uint64_t region_id,
                             const std::string& start_key,
                             const std::string& end_key,
                             uint64_t peer_id_base) {
  proto::Region child;
  child.set_id(region_id);
  child.set_start_key(start_key);
  child.set_end_key(end_key);
  child.mutable_epoch()->set_version(
      source.epoch().version() + 1);
  child.mutable_epoch()->set_conf_ver(source.epoch().conf_ver());
  for (uint64_t store_id = 1; store_id <= 3; ++store_id) {
    *child.add_peers() =
        MakePeer(peer_id_base + store_id, store_id);
  }
  return child;
}

std::string EncodeKey(uint64_t value) {
  std::string key(8, '\0');
  for (size_t i = 0; i < key.size(); ++i) {
    key[key.size() - 1 - i] =
        static_cast<char>(value & 0xFFU);
    value >>= 8;
  }
  return key;
}

uint64_t DecodeKey(const std::string& key) {
  uint64_t value = 0;
  for (char byte : key) {
    value = (value << 8) | static_cast<uint8_t>(byte);
  }
  return value;
}

std::vector<RegionInfo> GetAllRegions(const RoutingTable& table) {
  std::vector<RegionInfo> regions;
  const raftkv::Status status =
      table.ScanRegions("", "", kMaxScanLimit, &regions);
  EXPECT_TRUE(status.ok()) << status.ToString();
  return regions;
}

void ExpectFullCoverage(const std::vector<RegionInfo>& regions) {
  ASSERT_FALSE(regions.empty());
  EXPECT_TRUE(regions.front().meta.start_key().empty());
  EXPECT_TRUE(regions.back().meta.end_key().empty());
  for (size_t i = 1; i < regions.size(); ++i) {
    EXPECT_EQ(regions[i - 1].meta.end_key(),
              regions[i].meta.start_key());
  }
}

bool ContainsKey(const proto::Region& region,
                 const std::string& key) {
  return region.start_key() <= key &&
         (region.end_key().empty() || key < region.end_key());
}

TEST(RoutingTableTest, BootstrapsAndUpdatesExistingRegion) {
  RoutingTable table;
  EXPECT_EQ(table.ApplyHeartbeat(MakeHeartbeat(
                                  MakeRegion(1, "", "m")))
                .code(),
            raftkv::Code::kInvalidArgument);

  proto::Region full = MakeRegion(1, "", "");
  ASSERT_TRUE(table.ApplyHeartbeat(MakeHeartbeat(full)).ok());

  RegionInfo located;
  ASSERT_TRUE(table.LocateKey("user:42", &located).ok());
  EXPECT_EQ(located.meta.id(), 1U);
  EXPECT_EQ(located.leader_peer_id, 1001U);
  EXPECT_EQ(located.leader_store_id, 1U);

  proto::RegionHeartbeatRequest update = MakeHeartbeat(full, 2);
  update.set_approximate_size_bytes(4096);
  update.set_read_qps(250);
  update.set_write_qps(50);
  ASSERT_TRUE(table.ApplyHeartbeat(update).ok());
  ASSERT_TRUE(table.LocateKey("", &located).ok());
  EXPECT_EQ(located.meta.id(), 1U);
  EXPECT_EQ(located.leader_peer_id, 1002U);
  EXPECT_EQ(located.leader_store_id, 2U);
  EXPECT_EQ(located.approx_size, 4096U);
  EXPECT_EQ(located.read_qps, 250U);
  EXPECT_EQ(located.write_qps, 50U);
  ASSERT_EQ(located.down_peers.size(), 1U);
  EXPECT_EQ(located.down_peers[0].id(), 9001U);
}

TEST(RoutingTableTest, RejectsStaleAndConflictingEpochs) {
  RoutingTable table;
  const proto::Region source = MakeRegion(1, "", "", 2, 2);
  ASSERT_TRUE(table.ApplyHeartbeat(MakeHeartbeat(source)).ok());

  EXPECT_EQ(table.ApplyHeartbeat(MakeHeartbeat(
                                  MakeRegion(1, "", "", 1, 2)))
                .code(),
            raftkv::Code::kInvalidArgument);
  EXPECT_EQ(table.ApplyHeartbeat(MakeHeartbeat(
                                  MakeRegion(1, "", "", 3, 1)))
                .code(),
            raftkv::Code::kInvalidArgument);
  EXPECT_EQ(table.ApplyHeartbeat(MakeHeartbeat(
                                  MakeRegion(1, "", "m", 3, 2)))
                .code(),
            raftkv::Code::kInvalidArgument);

  proto::Region same_epoch_new_peers =
      MakeRegion(1, "", "", 2, 2, 5000);
  EXPECT_EQ(table.ApplyHeartbeat(
                MakeHeartbeat(same_epoch_new_peers))
                .code(),
            raftkv::Code::kInvalidArgument);

  proto::Region conf_change =
      MakeRegion(1, "", "", 2, 3, 5000);
  ASSERT_TRUE(table.ApplyHeartbeat(MakeHeartbeat(conf_change)).ok());
  RegionInfo info;
  ASSERT_TRUE(table.LocateKey("abc", &info).ok());
  EXPECT_EQ(info.meta.epoch().conf_ver(), 3U);
  EXPECT_EQ(info.meta.peers(0).id(), 5001U);
}

TEST(RoutingTableTest, SplitsAtomicallyAndScansRanges) {
  RoutingTable table;
  const proto::Region source = MakeRegion(1, "", "");
  ASSERT_TRUE(table.ApplyHeartbeat(MakeHeartbeat(source)).ok());

  const proto::Region left =
      MakeSplitChild(source, 2, "", "m", 2000);
  const proto::Region right =
      MakeSplitChild(source, 3, "m", "", 3000);

  proto::Region bad = left;
  bad.set_end_key("");
  EXPECT_EQ(table.ApplySplit(1, bad, right).code(),
            raftkv::Code::kInvalidArgument);
  bad = left;
  bad.mutable_epoch()->set_version(1);
  EXPECT_EQ(table.ApplySplit(1, bad, right).code(),
            raftkv::Code::kInvalidArgument);
  bad = left;
  bad.clear_peers();
  for (uint64_t store_id = 1; store_id <= 2; ++store_id) {
    *bad.add_peers() = MakePeer(7000 + store_id, store_id);
  }
  EXPECT_EQ(table.ApplySplit(1, bad, right).code(),
            raftkv::Code::kInvalidArgument);
  bad = left;
  for (proto::Peer& peer : *bad.mutable_peers()) {
    if (peer.store_id() == 1) {
      peer.set_role(proto::PEER_ROLE_LEARNER);
    }
  }
  EXPECT_EQ(table.ApplySplit(1, bad, right).code(),
            raftkv::Code::kInvalidArgument);
  bad = left;
  bad.set_id(right.id());
  EXPECT_EQ(table.ApplySplit(1, bad, right).code(),
            raftkv::Code::kInvalidArgument);
  proto::Region overlapping_peers = right;
  for (int i = 0; i < overlapping_peers.peers_size(); ++i) {
    overlapping_peers.mutable_peers(i)->set_id(
        left.peers(i).id());
  }
  EXPECT_EQ(table.ApplySplit(1, left, overlapping_peers).code(),
            raftkv::Code::kInvalidArgument);
  EXPECT_EQ(table.ApplySplit(99, left, right).code(),
            raftkv::Code::kNotFound);

  std::vector<RegionInfo> unchanged = GetAllRegions(table);
  ASSERT_EQ(unchanged.size(), 1U);
  EXPECT_EQ(unchanged[0].meta.id(), 1U);

  ASSERT_TRUE(table.ApplySplit(1, left, right).ok());
  ASSERT_EQ(table.ApplySplit(1, left, right).code(),
            raftkv::Code::kNotFound);

  const proto::Region right_left =
      MakeSplitChild(right, 4, "m", "t", 4000);
  const proto::Region right_right =
      MakeSplitChild(right, 5, "t", "", 5000);
  ASSERT_TRUE(table.ApplySplit(3, right_left, right_right).ok());

  const std::vector<RegionInfo> regions = GetAllRegions(table);
  ASSERT_EQ(regions.size(), 3U);
  ExpectFullCoverage(regions);
  EXPECT_EQ(regions[0].meta.id(), 2U);
  EXPECT_EQ(regions[1].meta.start_key(), "m");
  EXPECT_EQ(regions[1].meta.end_key(), "t");
  EXPECT_EQ(regions[1].meta.epoch().version(), 3U);
  EXPECT_EQ(regions[1].leader_store_id, 1U);
  EXPECT_EQ(regions[1].leader_peer_id, 4001U);

  RegionInfo info;
  ASSERT_TRUE(table.LocateKey("m", &info).ok());
  EXPECT_EQ(info.meta.id(), 4U);
  ASSERT_TRUE(table.LocateKey("t", &info).ok());
  EXPECT_EQ(info.meta.id(), 5U);

  std::vector<RegionInfo> window;
  ASSERT_TRUE(table.ScanRegions("b", "t", 10, &window).ok());
  ASSERT_EQ(window.size(), 2U);
  EXPECT_EQ(window[0].meta.id(), 2U);
  EXPECT_EQ(window[1].meta.id(), 4U);

  ASSERT_TRUE(table.ScanRegions("m", "", 10, &window).ok());
  ASSERT_EQ(window.size(), 2U);
  EXPECT_EQ(window[0].meta.id(), 4U);
  EXPECT_EQ(window[1].meta.id(), 5U);

  ASSERT_TRUE(table.ScanRegions("", "", 1, &window).ok());
  ASSERT_EQ(window.size(), 1U);
  EXPECT_EQ(window[0].meta.id(), 2U);
}

TEST(RoutingTableTest, ValidatesArgumentsAndLeader) {
  RoutingTable table;
  const proto::Region source = MakeRegion(1, "", "");
  ASSERT_TRUE(table.ApplyHeartbeat(MakeHeartbeat(source)).ok());

  EXPECT_EQ(table.LocateKey("a", nullptr).code(),
            raftkv::Code::kInvalidArgument);
  EXPECT_EQ(table.ScanRegions("", "", 0, nullptr).code(),
            raftkv::Code::kInvalidArgument);
  std::vector<RegionInfo> regions;
  EXPECT_EQ(table.ScanRegions("a", "a", 10, &regions).code(),
            raftkv::Code::kInvalidArgument);
  EXPECT_EQ(table.ScanRegions("z", "a", 10, &regions).code(),
            raftkv::Code::kInvalidArgument);

  proto::RegionHeartbeatRequest no_region;
  EXPECT_EQ(table.ApplyHeartbeat(no_region).code(),
            raftkv::Code::kInvalidArgument);

  proto::RegionHeartbeatRequest bad_leader = MakeHeartbeat(source);
  bad_leader.mutable_leader()->set_id(99999);
  EXPECT_EQ(table.ApplyHeartbeat(bad_leader).code(),
            raftkv::Code::kInvalidArgument);
}

TEST(RoutingTableTest, LoadsCompleteRegionSetAtomically) {
  RoutingTable source;
  const proto::Region full = MakeRegion(1, "", "");
  ASSERT_TRUE(source.ApplyHeartbeat(MakeHeartbeat(full)).ok());
  ASSERT_TRUE(source.ApplySplit(
                         1, MakeSplitChild(full, 2, "", "m", 2000),
                         MakeSplitChild(full, 3, "m", "", 3000))
                  .ok());
  const std::vector<RegionInfo> exported = GetAllRegions(source);
  ASSERT_EQ(exported.size(), 2U);

  RoutingTable restored;
  ASSERT_TRUE(restored.LoadRegions(exported).ok());
  RegionInfo region;
  ASSERT_TRUE(restored.LocateKey("a", &region).ok());
  EXPECT_EQ(region.meta.id(), 2U);
  ASSERT_TRUE(restored.LocateKey("z", &region).ok());
  EXPECT_EQ(region.meta.id(), 3U);

  std::vector<RegionInfo> broken = exported;
  broken[0].meta.set_start_key("a");
  EXPECT_EQ(restored.LoadRegions(broken).code(),
            raftkv::Code::kInvalidArgument);
  ASSERT_TRUE(restored.LocateKey("z", &region).ok());
  EXPECT_EQ(region.meta.id(), 3U);

  std::vector<RegionInfo> invalid_leader = exported;
  invalid_leader[0].leader_peer_id = 999999;
  EXPECT_EQ(restored.LoadRegions(invalid_leader).code(),
            raftkv::Code::kInvalidArgument);

  ASSERT_TRUE(restored.LoadRegions({}).ok());
  std::vector<RegionInfo> empty;
  EXPECT_EQ(restored.ScanRegions("", "", 10, &empty).code(),
            raftkv::Code::kNotFound);
}

TEST(RoutingTableTest, RandomSplitsMatchLinearLocate) {
  RoutingTable table;
  uint64_t next_region_id = 1;
  ASSERT_TRUE(table
                  .ApplyHeartbeat(MakeHeartbeat(
                      MakeRegion(next_region_id++, "", "")))
                  .ok());

  std::mt19937_64 random(0x5241444654323031ULL);
  uint64_t next_peer_id = 10000;
  for (int split_index = 0; split_index < 1000; ++split_index) {
    std::vector<RegionInfo> regions = GetAllRegions(table);
    ASSERT_FALSE(regions.empty());
    std::uniform_int_distribution<size_t> region_distribution(
        0, regions.size() - 1);
    const RegionInfo& source =
        regions[region_distribution(random)];
    const uint64_t low = source.meta.start_key().empty()
                             ? 0
                             : DecodeKey(source.meta.start_key());
    const uint64_t high = source.meta.end_key().empty()
                              ? std::numeric_limits<uint64_t>::max()
                              : DecodeKey(source.meta.end_key());
    ASSERT_GT(high - low, 1U);
    const std::string split_key =
        EncodeKey(low + (high - low) / 2);

    const uint64_t left_id = next_region_id++;
    const uint64_t right_id = next_region_id++;
    const proto::Region left =
        MakeSplitChild(source.meta, left_id, source.meta.start_key(),
                       split_key, next_peer_id);
    next_peer_id += 10;
    const proto::Region right =
        MakeSplitChild(source.meta, right_id, split_key,
                       source.meta.end_key(), next_peer_id);
    next_peer_id += 10;
    ASSERT_TRUE(table.ApplySplit(source.meta.id(), left, right).ok());

    if (split_index % 50 == 0) {
      ExpectFullCoverage(GetAllRegions(table));
    }
  }

  const std::vector<RegionInfo> regions = GetAllRegions(table);
  ASSERT_EQ(regions.size(), 1001U);
  ExpectFullCoverage(regions);

  std::uniform_int_distribution<size_t> length_distribution(0, 16);
  std::uniform_int_distribution<int> byte_distribution(0, 255);
  for (int query_index = 0; query_index < 10000; ++query_index) {
    std::string key(length_distribution(random), '\0');
    for (char& byte : key) {
      byte = static_cast<char>(byte_distribution(random));
    }

    const RegionInfo* expected = nullptr;
    for (const RegionInfo& region : regions) {
      if (ContainsKey(region.meta, key)) {
        ASSERT_EQ(expected, nullptr);
        expected = &region;
      }
    }
    ASSERT_NE(expected, nullptr);

    RegionInfo located;
    ASSERT_TRUE(table.LocateKey(key, &located).ok());
    ASSERT_EQ(located.meta.id(), expected->meta.id());
    EXPECT_LE(located.meta.start_key(), key);
    EXPECT_TRUE(located.meta.end_key().empty() ||
                key < located.meta.end_key());
  }
}

}  // namespace
}  // namespace raftpd
