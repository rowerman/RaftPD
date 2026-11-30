#include "raftpd/metadata/cluster_info.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "pd.pb.h"
#include "raftkv/common/status.h"

namespace raftpd {
namespace {

proto::Peer MakePeer(uint64_t peer_id, uint64_t store_id) {
  proto::Peer peer;
  peer.set_id(peer_id);
  peer.set_store_id(store_id);
  peer.set_role(proto::PEER_ROLE_VOTER);
  return peer;
}

proto::Store MakeStore(uint64_t store_id,
                       proto::StoreState state = proto::STORE_STATE_UP) {
  proto::Store store;
  store.set_id(store_id);
  store.set_address("127.0.0.1:" + std::to_string(9000 + store_id));
  store.set_state(state);
  store.set_capacity_bytes(2000);
  store.set_available_bytes(1500);
  return store;
}

proto::StoreHeartbeatRequest MakeStoreHeartbeat(uint64_t store_id) {
  proto::StoreHeartbeatRequest request;
  request.set_store_id(store_id);
  request.set_capacity_bytes(2000);
  request.set_available_bytes(1500);
  request.set_region_count(20);
  request.set_leader_count(8);
  request.set_write_qps(150);
  request.set_read_qps(300);
  return request;
}

proto::Region MakeRegion(uint64_t region_id, const std::string& start_key,
                         const std::string& end_key, uint64_t version,
                         uint64_t peer_id_base) {
  proto::Region region;
  region.set_id(region_id);
  region.set_start_key(start_key);
  region.set_end_key(end_key);
  region.mutable_epoch()->set_version(version);
  region.mutable_epoch()->set_conf_ver(1);
  for (uint64_t store_id = 1; store_id <= 3; ++store_id) {
    *region.add_peers() = MakePeer(peer_id_base + store_id, store_id);
  }
  return region;
}

proto::RegionHeartbeatRequest MakeRegionHeartbeat(
    const proto::Region& region, uint64_t approximate_size,
    uint64_t read_qps) {
  proto::RegionHeartbeatRequest request;
  *request.mutable_region() = region;
  *request.mutable_leader() = region.peers(0);
  request.set_approximate_size_bytes(approximate_size);
  request.set_read_qps(read_qps);
  request.set_write_qps(20);
  return request;
}

std::string EncodeKey(uint64_t value) {
  std::string key(8, '\0');
  for (size_t i = 0; i < key.size(); ++i) {
    key[key.size() - 1 - i] = static_cast<char>(value & 0xFFU);
    value >>= 8;
  }
  return key;
}

struct SplitPlan {
  uint64_t source_id = 0;
  proto::Region left;
  proto::Region right;
};

TEST(ClusterInfoTest, UpdatesRegionAndRoutesQueries) {
  ClusterInfo cluster;
  const proto::Region full = MakeRegion(1, "", "", 1, 1000);
  ASSERT_TRUE(cluster.UpdateRegion(
                          MakeRegionHeartbeat(full, 1024, 100))
                  .ok());

  RegionInfo region;
  ASSERT_TRUE(cluster.LocateKey("user:1", &region).ok());
  EXPECT_EQ(region.meta.id(), 1U);
  EXPECT_EQ(region.approx_size, 1024U);

  ASSERT_TRUE(cluster.UpdateRegion(
                          MakeRegionHeartbeat(full, 4096, 250))
                  .ok());
  ASSERT_TRUE(cluster.LocateKey("user:1", &region).ok());
  EXPECT_EQ(region.approx_size, 4096U);
  EXPECT_EQ(region.read_qps, 250U);

  const proto::Region left = MakeRegion(2, "", "m", 2, 2000);
  const proto::Region right = MakeRegion(3, "m", "", 2, 3000);
  ASSERT_TRUE(cluster.SplitRegion(1, left, right).ok());
  ASSERT_TRUE(cluster.LocateKey("a", &region).ok());
  EXPECT_EQ(region.meta.id(), 2U);
  ASSERT_TRUE(cluster.LocateKey("m", &region).ok());
  EXPECT_EQ(region.meta.id(), 3U);

  std::vector<RegionInfo> scanned;
  ASSERT_TRUE(cluster.ScanRegions("a", "z", 10, &scanned).ok());
  ASSERT_EQ(scanned.size(), 2U);
  EXPECT_EQ(scanned[0].meta.id(), 2U);
  EXPECT_EQ(scanned[1].meta.id(), 3U);

  EXPECT_EQ(cluster.LocateKey("a", nullptr).code(),
            raftkv::Code::kInvalidArgument);
  EXPECT_EQ(cluster.ScanRegions("a", "z", 0, &scanned).code(),
            raftkv::Code::kInvalidArgument);
  EXPECT_EQ(cluster.SplitRegion(99, left, right).code(),
            raftkv::Code::kNotFound);
}

TEST(ClusterInfoTest, ManagesStoresWithConsistentQueries) {
  ClusterInfo cluster;
  ASSERT_TRUE(cluster.UpsertStore(MakeStore(1)).ok());
  ASSERT_TRUE(cluster.UpsertStore(MakeStore(2)).ok());

  const auto heartbeat_time =
      std::chrono::steady_clock::now() +
      std::chrono::seconds(1);
  ASSERT_TRUE(cluster.UpdateStoreHeartbeat(MakeStoreHeartbeat(1),
                                           heartbeat_time)
                  .ok());

  StoreInfo store;
  ASSERT_TRUE(cluster.GetStore(1, &store).ok());
  EXPECT_EQ(store.region_count, 20U);
  EXPECT_EQ(store.last_heartbeat, heartbeat_time);
  EXPECT_FALSE(
      cluster.IsStoreDisconnected(1, heartbeat_time, 1000));
  EXPECT_EQ(cluster.GetStore(1, nullptr).code(),
            raftkv::Code::kInvalidArgument);
  EXPECT_EQ(cluster.GetStore(99, &store).code(),
            raftkv::Code::kNotFound);

  ASSERT_TRUE(cluster.MarkStoreOffline(2).ok());
  ASSERT_TRUE(cluster.GetStore(2, &store).ok());
  EXPECT_EQ(store.meta.state(), proto::STORE_STATE_OFFLINE);
  EXPECT_EQ(cluster.MarkStoreOffline(2).ok(), true);
  EXPECT_EQ(cluster.MarkStoreOffline(99).code(),
            raftkv::Code::kNotFound);

  const std::vector<StoreInfo> up_stores = cluster.GetUpStores();
  ASSERT_EQ(up_stores.size(), 1U);
  EXPECT_EQ(up_stores[0].meta.id(), 1U);
}

TEST(ClusterInfoTest, TakesDetachedScheduleSnapshots) {
  ClusterInfo cluster;
  ClusterSnapshot empty;
  ASSERT_TRUE(cluster.TakeScheduleSnapshot(&empty).ok());
  EXPECT_TRUE(empty.stores.empty());
  EXPECT_TRUE(empty.regions.empty());
  EXPECT_EQ(cluster.TakeScheduleSnapshot(nullptr).code(),
            raftkv::Code::kInvalidArgument);

  ASSERT_TRUE(cluster.UpsertStore(MakeStore(1)).ok());
  ASSERT_TRUE(cluster.UpsertStore(MakeStore(2)).ok());
  const proto::Region full = MakeRegion(1, "", "", 1, 1000);
  ASSERT_TRUE(cluster.UpdateRegion(
                          MakeRegionHeartbeat(full, 1024, 100))
                  .ok());

  ClusterSnapshot first;
  ASSERT_TRUE(cluster.TakeScheduleSnapshot(&first).ok());
  ASSERT_EQ(first.stores.size(), 2U);
  ASSERT_EQ(first.regions.size(), 1U);
  EXPECT_EQ(first.stores[0].meta.capacity_bytes(), 2000U);
  EXPECT_EQ(first.regions[0].read_qps, 100U);

  const auto next_heartbeat =
      std::chrono::steady_clock::now() +
      std::chrono::seconds(1);
  proto::StoreHeartbeatRequest store_heartbeat =
      MakeStoreHeartbeat(1);
  store_heartbeat.set_capacity_bytes(9000);
  store_heartbeat.set_available_bytes(8000);
  ASSERT_TRUE(
      cluster.UpdateStoreHeartbeat(store_heartbeat, next_heartbeat)
          .ok());
  ASSERT_TRUE(cluster.UpdateRegion(
                          MakeRegionHeartbeat(full, 8192, 500))
                  .ok());

  ClusterSnapshot second;
  ASSERT_TRUE(cluster.TakeScheduleSnapshot(&second).ok());
  ASSERT_EQ(second.stores.size(), 2U);
  EXPECT_EQ(second.stores[0].meta.capacity_bytes(), 9000U);
  ASSERT_EQ(second.regions.size(), 1U);
  EXPECT_EQ(second.regions[0].read_qps, 500U);

  EXPECT_EQ(first.stores[0].meta.capacity_bytes(), 2000U);
  EXPECT_EQ(first.regions[0].read_qps, 100U);

  ASSERT_TRUE(cluster.MarkStoreOffline(2).ok());
  ClusterSnapshot third;
  ASSERT_TRUE(cluster.TakeScheduleSnapshot(&third).ok());
  ASSERT_EQ(third.stores.size(), 1U);
  EXPECT_EQ(third.stores[0].meta.id(), 1U);
}

TEST(ClusterInfoTest, ExportsAndReplacesCompleteMetadataView) {
  ClusterInfo source;
  ASSERT_TRUE(source.UpsertStore(MakeStore(1)).ok());
  ASSERT_TRUE(source.UpsertStore(MakeStore(2)).ok());
  ASSERT_TRUE(source.MarkStoreOffline(2).ok());
  const proto::Region full = MakeRegion(1, "", "", 1, 1000);
  ASSERT_TRUE(source.UpdateRegion(
                          MakeRegionHeartbeat(full, 1024, 100))
                  .ok());
  ASSERT_TRUE(source.SplitRegion(
                         1, MakeRegion(2, "", "m", 2, 2000),
                         MakeRegion(3, "m", "", 2, 3000))
                  .ok());

  MetadataView view;
  ASSERT_TRUE(source.TakeMetadataView(&view).ok());
  ASSERT_EQ(view.stores.size(), 2U);
  ASSERT_EQ(view.regions.size(), 2U);
  EXPECT_EQ(view.stores[1].meta.state(),
            proto::STORE_STATE_OFFLINE);
  EXPECT_EQ(source.TakeMetadataView(nullptr).code(),
            raftkv::Code::kInvalidArgument);

  ClusterInfo restored;
  ASSERT_TRUE(restored.UpsertStore(MakeStore(9)).ok());
  const auto restore_time =
      std::chrono::steady_clock::now() +
      std::chrono::seconds(1);
  ASSERT_TRUE(restored.ReplaceMetadata(view, restore_time).ok());
  StoreInfo store;
  EXPECT_EQ(restored.GetStore(9, &store).code(),
            raftkv::Code::kNotFound);
  ASSERT_TRUE(restored.GetStore(2, &store).ok());
  EXPECT_EQ(store.meta.state(), proto::STORE_STATE_OFFLINE);
  EXPECT_EQ(store.last_heartbeat, restore_time);
  RegionInfo region;
  ASSERT_TRUE(restored.LocateKey("z", &region).ok());
  EXPECT_EQ(region.meta.id(), 3U);

  MetadataView broken = view;
  broken.regions[0].meta.set_start_key("a");
  EXPECT_EQ(restored.ReplaceMetadata(broken, restore_time).code(),
            raftkv::Code::kInvalidArgument);
  ASSERT_TRUE(restored.LocateKey("z", &region).ok());
  EXPECT_EQ(region.meta.id(), 3U);
}

TEST(ClusterInfoTest, ConcurrentLocateHeartbeatAndSplit) {
  ClusterInfo cluster;
  for (uint64_t store_id = 1; store_id <= 3; ++store_id) {
    ASSERT_TRUE(cluster.UpsertStore(MakeStore(store_id)).ok());
  }

  const proto::Region full = MakeRegion(1, "", "", 1, 1000);
  ASSERT_TRUE(cluster.UpdateRegion(
                          MakeRegionHeartbeat(full, 1024, 100))
                  .ok());
  const proto::Region stable = MakeRegion(2, "", "m", 2, 2000);
  ASSERT_TRUE(cluster
                  .SplitRegion(1, stable,
                               MakeRegion(3, "m", "", 2, 3000))
                  .ok());

  constexpr uint64_t kSplitCount = 512;
  std::vector<SplitPlan> plans;
  plans.reserve(kSplitCount);
  uint64_t source_id = 3;
  uint64_t next_region_id = 4;
  uint64_t next_peer_base = 4000;
  uint64_t source_version = 2;
  std::string source_start = "m";
  for (uint64_t i = 1; i <= kSplitCount; ++i) {
    const std::string split_key = "m/" + EncodeKey(i);
    const uint64_t child_version = source_version + 1;
    SplitPlan plan;
    plan.source_id = source_id;
    plan.left =
        MakeRegion(next_region_id, source_start, split_key,
                   child_version, next_peer_base);
    plan.right =
        MakeRegion(next_region_id + 1, split_key, "", child_version,
                   next_peer_base + 1000);
    plans.push_back(std::move(plan));
    source_id = next_region_id + 1;
    source_start = split_key;
    next_region_id += 2;
    next_peer_base += 2000;
    ++source_version;
  }

  std::atomic<bool> start{false};
  std::atomic<int> errors{0};
  const auto wait_for_start = [&start]() {
    while (!start.load(std::memory_order_acquire)) {
      std::this_thread::yield();
    }
  };

  std::vector<std::thread> readers;
  readers.reserve(4);
  for (int thread_id = 0; thread_id < 4; ++thread_id) {
    readers.emplace_back(
        [&cluster, &start, &errors, &wait_for_start,
         thread_id]() {
          wait_for_start();
          for (int i = 0; i < 5000; ++i) {
            const std::string key =
                (i + thread_id) % 2 == 0
                    ? "a"
                    : "z/" + std::to_string(thread_id) + ":" +
                          std::to_string(i);
            RegionInfo region;
            if (!cluster.LocateKey(key, &region).ok()) {
              errors.fetch_add(1, std::memory_order_relaxed);
            }
          }
        });
  }

  std::thread heartbeat_writer(
      [&cluster, &start, &errors, &wait_for_start, &stable]() {
        wait_for_start();
        for (uint64_t i = 0; i < 2000; ++i) {
          if (!cluster
                   .UpdateRegion(
                       MakeRegionHeartbeat(stable, 1024 + i, 100 + i))
                   .ok()) {
            errors.fetch_add(1, std::memory_order_relaxed);
          }
        }
      });
  std::thread split_writer(
      [&cluster, &start, &errors, &wait_for_start, &plans]() {
        wait_for_start();
        for (const SplitPlan& plan : plans) {
          if (!cluster
                   .SplitRegion(plan.source_id, plan.left, plan.right)
                   .ok()) {
            errors.fetch_add(1, std::memory_order_relaxed);
          }
        }
      });

  start.store(true, std::memory_order_release);
  for (std::thread& reader : readers) {
    reader.join();
  }
  heartbeat_writer.join();
  split_writer.join();

  EXPECT_EQ(errors.load(std::memory_order_relaxed), 0);
  ClusterSnapshot snapshot;
  ASSERT_TRUE(cluster.TakeScheduleSnapshot(&snapshot).ok());
  EXPECT_EQ(snapshot.stores.size(), 3U);
  EXPECT_EQ(snapshot.regions.size(), 2U + kSplitCount);
}

}  // namespace
}  // namespace raftpd
