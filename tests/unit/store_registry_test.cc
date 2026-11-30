#include "raftpd/metadata/store_registry.h"

#include <gtest/gtest.h>

#include <chrono>
#include <string>
#include <vector>

#include "pd.pb.h"
#include "raftkv/common/status.h"

namespace raftpd {
namespace {

using std::chrono::milliseconds;
using std::chrono::seconds;

proto::Store MakeStore(uint64_t store_id, const std::string& address) {
  proto::Store store;
  store.set_id(store_id);
  store.set_address(address);
  store.set_state(proto::STORE_STATE_UP);
  store.set_capacity_bytes(1000);
  store.set_available_bytes(800);
  return store;
}

proto::StoreHeartbeatRequest MakeHeartbeat(uint64_t store_id) {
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

TEST(StoreRegistryTest, RejectsInvalidStoreMetadata) {
  StoreRegistry registry;

  proto::Store no_id = MakeStore(0, "127.0.0.1:9001");
  EXPECT_EQ(registry.UpsertStore(no_id).code(),
            raftkv::Code::kInvalidArgument);

  proto::Store no_address = MakeStore(1, "");
  EXPECT_EQ(registry.UpsertStore(no_address).code(),
            raftkv::Code::kInvalidArgument);

  proto::Store no_state = MakeStore(2, "127.0.0.1:9002");
  no_state.clear_state();
  EXPECT_EQ(registry.UpsertStore(no_state).code(),
            raftkv::Code::kInvalidArgument);

  proto::Store bad_capacity = MakeStore(3, "127.0.0.1:9003");
  bad_capacity.set_available_bytes(1001);
  EXPECT_EQ(registry.UpsertStore(bad_capacity).code(),
            raftkv::Code::kInvalidArgument);

  StoreInfo info;
  EXPECT_EQ(registry.GetStore(1, &info).code(), raftkv::Code::kNotFound);
}

TEST(StoreRegistryTest, UpsertPreservesRuntimeStateForExistingStore) {
  StoreRegistry registry;
  const auto base = std::chrono::steady_clock::now() + seconds(1);

  ASSERT_TRUE(registry
                  .UpsertStore(MakeStore(1, "127.0.0.1:9001"))
                  .ok());
  ASSERT_TRUE(registry.UpdateHeartbeat(MakeHeartbeat(1), base).ok());

  proto::Store updated = MakeStore(1, "127.0.0.1:9101");
  updated.set_capacity_bytes(3000);
  updated.set_available_bytes(2500);
  ASSERT_TRUE(registry.UpsertStore(updated).ok());

  StoreInfo info;
  ASSERT_TRUE(registry.GetStore(1, &info).ok());
  EXPECT_EQ(info.meta.address(), "127.0.0.1:9101");
  EXPECT_EQ(info.meta.capacity_bytes(), 3000U);
  EXPECT_EQ(info.meta.available_bytes(), 2500U);
  EXPECT_EQ(info.region_count, 20U);
  EXPECT_EQ(info.leader_count, 8U);
  EXPECT_EQ(info.write_qps, 150U);
  EXPECT_EQ(info.read_qps, 300U);
  EXPECT_EQ(info.last_heartbeat, base);
}

TEST(StoreRegistryTest, HeartbeatUpdatesStatisticsAndRejectsRegression) {
  StoreRegistry registry;
  const auto base = std::chrono::steady_clock::now() + seconds(1);

  EXPECT_EQ(registry.UpdateHeartbeat(MakeHeartbeat(1), base).code(),
            raftkv::Code::kNotFound);
  ASSERT_TRUE(registry
                  .UpsertStore(MakeStore(1, "127.0.0.1:9001"))
                  .ok());
  ASSERT_TRUE(registry.UpdateHeartbeat(MakeHeartbeat(1), base).ok());

  StoreInfo info;
  ASSERT_TRUE(registry.GetStore(1, &info).ok());
  EXPECT_EQ(info.meta.capacity_bytes(), 2000U);
  EXPECT_EQ(info.meta.available_bytes(), 1500U);
  EXPECT_EQ(info.region_count, 20U);
  EXPECT_EQ(info.leader_count, 8U);
  EXPECT_EQ(info.write_qps, 150U);
  EXPECT_EQ(info.read_qps, 300U);
  EXPECT_EQ(info.last_heartbeat, base);

  proto::StoreHeartbeatRequest stale = MakeHeartbeat(1);
  stale.set_capacity_bytes(9999);
  stale.set_available_bytes(9999);
  EXPECT_EQ(registry.UpdateHeartbeat(stale, base - milliseconds(1)).code(),
            raftkv::Code::kInvalidArgument);
  ASSERT_TRUE(registry.GetStore(1, &info).ok());
  EXPECT_EQ(info.meta.capacity_bytes(), 2000U);
  EXPECT_EQ(info.meta.available_bytes(), 1500U);
  EXPECT_EQ(info.last_heartbeat, base);
}

TEST(StoreRegistryTest, HeartbeatRecoversDisconnectedButPreservesOffline) {
  StoreRegistry registry;
  const auto base = std::chrono::steady_clock::now() + seconds(1);

  proto::Store disconnected = MakeStore(1, "127.0.0.1:9001");
  disconnected.set_state(proto::STORE_STATE_DISCONNECTED);
  ASSERT_TRUE(registry.UpsertStore(disconnected).ok());
  EXPECT_TRUE(registry.IsDisconnected(1, base, 0));
  ASSERT_TRUE(registry.UpdateHeartbeat(MakeHeartbeat(1), base).ok());
  EXPECT_FALSE(registry.IsDisconnected(1, base, 0));

  StoreInfo recovered;
  ASSERT_TRUE(registry.GetStore(1, &recovered).ok());
  EXPECT_EQ(recovered.meta.state(), proto::STORE_STATE_UP);

  ASSERT_TRUE(registry
                  .UpsertStore(MakeStore(2, "127.0.0.1:9002"))
                  .ok());
  ASSERT_TRUE(registry.MarkOffline(2).ok());
  ASSERT_TRUE(registry.UpdateHeartbeat(MakeHeartbeat(2), base).ok());

  StoreInfo offline;
  ASSERT_TRUE(registry.GetStore(2, &offline).ok());
  EXPECT_EQ(offline.meta.state(), proto::STORE_STATE_OFFLINE);
  EXPECT_EQ(offline.region_count, 20U);
  EXPECT_FALSE(registry.IsDisconnected(2, base + seconds(10), 1));
}

TEST(StoreRegistryTest, MarkOfflineFiltersUpStoresAndRejectsTombstone) {
  StoreRegistry registry;
  for (uint64_t store_id : {5U, 1U, 3U, 2U, 4U}) {
    ASSERT_TRUE(registry
                    .UpsertStore(
                        MakeStore(store_id, "127.0.0.1:" +
                                                std::to_string(9000 + store_id)))
                    .ok());
  }

  ASSERT_TRUE(registry.MarkOffline(3).ok());
  ASSERT_TRUE(registry.MarkOffline(3).ok());
  EXPECT_EQ(registry.MarkOffline(99).code(), raftkv::Code::kNotFound);

  const std::vector<StoreInfo> stores = registry.GetUpStores();
  ASSERT_EQ(stores.size(), 4U);
  EXPECT_EQ(stores[0].meta.id(), 1U);
  EXPECT_EQ(stores[1].meta.id(), 2U);
  EXPECT_EQ(stores[2].meta.id(), 4U);
  EXPECT_EQ(stores[3].meta.id(), 5U);

  proto::Store tombstone = MakeStore(6, "127.0.0.1:9006");
  tombstone.set_state(proto::STORE_STATE_TOMBSTONE);
  ASSERT_TRUE(registry.UpsertStore(tombstone).ok());
  EXPECT_EQ(registry.MarkOffline(6).code(), raftkv::Code::kInvalidArgument);
}

TEST(StoreRegistryTest, DetectsDisconnectedStoreAfterThreshold) {
  StoreRegistry registry;
  const auto base = std::chrono::steady_clock::now() + seconds(1);
  for (uint64_t store_id = 1; store_id <= 5; ++store_id) {
    ASSERT_TRUE(registry
                    .UpsertStore(
                        MakeStore(store_id, "127.0.0.1:" +
                                                std::to_string(9000 + store_id)))
                    .ok());
    ASSERT_TRUE(registry.UpdateHeartbeat(MakeHeartbeat(store_id), base).ok());
  }

  for (uint64_t store_id = 1; store_id <= 4; ++store_id) {
    ASSERT_TRUE(registry
                    .UpdateHeartbeat(MakeHeartbeat(store_id),
                                     base + milliseconds(350))
                    .ok());
  }

  constexpr uint64_t kMaxDowntimeMs = 400;
  const auto now = base + milliseconds(401);
  EXPECT_TRUE(registry.IsDisconnected(5, now, kMaxDowntimeMs));
  for (uint64_t store_id = 1; store_id <= 4; ++store_id) {
    EXPECT_FALSE(registry.IsDisconnected(store_id, now, kMaxDowntimeMs));
  }
  EXPECT_FALSE(registry.IsDisconnected(
      5, base + milliseconds(kMaxDowntimeMs), kMaxDowntimeMs));
  EXPECT_FALSE(registry.IsDisconnected(5, base, kMaxDowntimeMs));
  EXPECT_FALSE(registry.IsDisconnected(99, now, kMaxDowntimeMs));

  ASSERT_TRUE(registry.MarkOffline(5).ok());
  EXPECT_FALSE(registry.IsDisconnected(5, now, kMaxDowntimeMs));
}

TEST(StoreRegistryTest, GetStoreValidatesArguments) {
  StoreRegistry registry;
  ASSERT_TRUE(registry
                  .UpsertStore(MakeStore(1, "127.0.0.1:9001"))
                  .ok());

  EXPECT_EQ(registry.GetStore(1, nullptr).code(),
            raftkv::Code::kInvalidArgument);
  StoreInfo info;
  EXPECT_EQ(registry.GetStore(2, &info).code(), raftkv::Code::kNotFound);
}

TEST(StoreRegistryTest, ExportsAndLoadsAllStoreStates) {
  StoreRegistry source;
  const auto heartbeat_time =
      std::chrono::steady_clock::now() +
      seconds(1);
  ASSERT_TRUE(source
                  .UpsertStore(MakeStore(2, "127.0.0.1:9002"))
                  .ok());
  ASSERT_TRUE(source
                  .UpsertStore(MakeStore(1, "127.0.0.1:9001"))
                  .ok());
  ASSERT_TRUE(
      source.UpdateHeartbeat(MakeHeartbeat(2), heartbeat_time).ok());
  ASSERT_TRUE(source.MarkOffline(2).ok());

  const std::vector<StoreInfo> exported = source.GetAllStores();
  ASSERT_EQ(exported.size(), 2U);
  EXPECT_EQ(exported[0].meta.id(), 1U);
  EXPECT_EQ(exported[0].meta.state(), proto::STORE_STATE_UP);
  EXPECT_EQ(exported[1].meta.id(), 2U);
  EXPECT_EQ(exported[1].meta.state(), proto::STORE_STATE_OFFLINE);
  EXPECT_EQ(exported[1].region_count, 20U);

  StoreRegistry restored;
  const auto restore_time = heartbeat_time + seconds(10);
  ASSERT_TRUE(
      restored.LoadStores(exported, restore_time).ok());
  StoreInfo restored_store;
  ASSERT_TRUE(restored.GetStore(1, &restored_store).ok());
  EXPECT_EQ(restored_store.last_heartbeat, restore_time);
  ASSERT_TRUE(restored.GetStore(2, &restored_store).ok());
  EXPECT_EQ(restored_store.meta.state(), proto::STORE_STATE_OFFLINE);
  EXPECT_EQ(restored_store.region_count, 20U);
  EXPECT_EQ(restored_store.last_heartbeat, restore_time);

  std::vector<StoreInfo> duplicate = exported;
  duplicate.push_back(exported[0]);
  EXPECT_EQ(restored.LoadStores(duplicate, restore_time).code(),
            raftkv::Code::kInvalidArgument);
  ASSERT_TRUE(restored.GetStore(2, &restored_store).ok());
  EXPECT_EQ(restored_store.meta.id(), 2U);
}

}  // namespace
}  // namespace raftpd
