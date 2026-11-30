#include <gtest/gtest.h>

#include <set>
#include <string>

#include "pd.pb.h"
#include "raftpd/common/pd_methods.h"

namespace raftpd {
namespace {

template <typename Message>
Message RoundTrip(const Message& input) {
  std::string bytes;
  EXPECT_TRUE(input.SerializeToString(&bytes));
  Message output;
  EXPECT_TRUE(output.ParseFromString(bytes));
  return output;
}

TEST(PdProtoTest, MetadataMessagesRoundTrip) {
  proto::Store store;
  store.set_id(11);
  store.set_address("127.0.0.1:9001");
  store.set_state(proto::STORE_STATE_UP);
  store.set_capacity_bytes(1ULL << 40);
  store.set_available_bytes(1ULL << 39);

  proto::Peer peer;
  peer.set_id(21);
  peer.set_store_id(11);
  peer.set_role(proto::PEER_ROLE_VOTER);

  proto::RegionEpoch epoch;
  epoch.set_conf_ver(3);
  epoch.set_version(7);

  proto::Region region;
  region.set_id(31);
  region.set_start_key("a");
  region.set_end_key("z");
  *region.mutable_epoch() = epoch;
  *region.add_peers() = peer;

  const proto::Store store_copy = RoundTrip(store);
  const proto::Region region_copy = RoundTrip(region);
  EXPECT_EQ(store_copy.id(), 11U);
  EXPECT_EQ(store_copy.address(), "127.0.0.1:9001");
  EXPECT_EQ(store_copy.state(), proto::STORE_STATE_UP);
  EXPECT_EQ(store_copy.available_bytes(), 1ULL << 39);
  EXPECT_EQ(region_copy.id(), 31U);
  EXPECT_EQ(region_copy.start_key(), "a");
  EXPECT_EQ(region_copy.end_key(), "z");
  EXPECT_EQ(region_copy.epoch().conf_ver(), 3U);
  EXPECT_EQ(region_copy.epoch().version(), 7U);
  ASSERT_EQ(region_copy.peers_size(), 1);
  EXPECT_EQ(region_copy.peers(0).id(), 21U);
  EXPECT_EQ(region_copy.peers(0).role(), proto::PEER_ROLE_VOTER);
}

TEST(PdProtoTest, TsoAndIdAllocationRoundTrip) {
  proto::TsoRequest tso_request;
  tso_request.set_count(100);
  proto::TsoResponse tso_response;
  tso_response.set_physical_ms(1700000000000ULL);
  tso_response.set_logical(42);
  tso_response.set_count(100);
  tso_response.set_error("retry");
  tso_response.set_leader_hint("127.0.0.1:9002");

  proto::AllocIdRequest id_request;
  id_request.set_count(1000);
  proto::AllocIdResponse id_response;
  id_response.set_first_id(5000);
  id_response.set_count(1000);
  id_response.set_leader_hint("127.0.0.1:9003");

  const proto::TsoRequest tso_request_copy = RoundTrip(tso_request);
  const proto::TsoResponse tso_response_copy = RoundTrip(tso_response);
  const proto::AllocIdRequest id_request_copy = RoundTrip(id_request);
  const proto::AllocIdResponse id_response_copy = RoundTrip(id_response);
  EXPECT_EQ(tso_request_copy.count(), 100U);
  EXPECT_EQ(tso_response_copy.physical_ms(), 1700000000000ULL);
  EXPECT_EQ(tso_response_copy.logical(), 42U);
  EXPECT_EQ(tso_response_copy.count(), 100U);
  EXPECT_EQ(tso_response_copy.error(), "retry");
  EXPECT_EQ(tso_response_copy.leader_hint(), "127.0.0.1:9002");
  EXPECT_EQ(id_request_copy.count(), 1000U);
  EXPECT_EQ(id_response_copy.first_id(), 5000U);
  EXPECT_EQ(id_response_copy.count(), 1000U);
  EXPECT_EQ(id_response_copy.leader_hint(), "127.0.0.1:9003");
}

TEST(PdProtoTest, HeartbeatMessagesRoundTrip) {
  proto::StoreHeartbeatRequest store_request;
  store_request.set_store_id(11);
  store_request.set_address("127.0.0.1:9011");
  store_request.set_capacity_bytes(10000);
  store_request.set_available_bytes(7000);
  store_request.set_region_count(20);
  store_request.set_leader_count(8);
  store_request.set_write_qps(150);
  store_request.set_read_qps(300);

  proto::StoreHeartbeatResponse store_response;
  store_response.set_error("not leader");
  store_response.set_leader_hint("127.0.0.1:9004");

  proto::RegionHeartbeatRequest region_request;
  region_request.mutable_region()->set_id(31);
  region_request.mutable_region()->set_start_key("a");
  region_request.mutable_region()->set_end_key("m");
  region_request.mutable_leader()->set_id(21);
  region_request.mutable_leader()->set_store_id(11);
  region_request.add_down_peers()->set_id(22);
  region_request.add_pending_peers()->set_id(23);
  region_request.set_approximate_size_bytes(123456);
  region_request.set_read_qps(90);
  region_request.set_write_qps(10);

  proto::RegionHeartbeatResponse response;
  response.set_region_id(31);
  response.mutable_target_epoch()->set_version(8);
  response.mutable_change_peer()->set_type(
      proto::CHANGE_PEER_TYPE_ADD_LEARNER);
  response.mutable_change_peer()->mutable_peer()->set_id(24);
  response.mutable_change_peer()->mutable_peer()->set_store_id(12);

  const proto::StoreHeartbeatRequest store_copy =
      RoundTrip(store_request);
  const proto::StoreHeartbeatResponse store_response_copy =
      RoundTrip(store_response);
  const proto::RegionHeartbeatRequest region_copy =
      RoundTrip(region_request);
  const proto::RegionHeartbeatResponse response_copy =
      RoundTrip(response);
  EXPECT_EQ(store_copy.store_id(), 11U);
  EXPECT_EQ(store_copy.address(), "127.0.0.1:9011");
  EXPECT_EQ(store_copy.write_qps(), 150U);
  EXPECT_EQ(store_response_copy.error(), "not leader");
  EXPECT_EQ(store_response_copy.leader_hint(), "127.0.0.1:9004");
  EXPECT_EQ(region_copy.region().id(), 31U);
  EXPECT_EQ(region_copy.leader().store_id(), 11U);
  ASSERT_EQ(region_copy.down_peers_size(), 1);
  EXPECT_EQ(region_copy.down_peers(0).id(), 22U);
  ASSERT_EQ(region_copy.pending_peers_size(), 1);
  EXPECT_EQ(region_copy.pending_peers(0).id(), 23U);
  EXPECT_EQ(region_copy.approximate_size_bytes(), 123456U);
  EXPECT_EQ(response_copy.region_id(), 31U);
  EXPECT_EQ(response_copy.target_epoch().version(), 8U);
  EXPECT_EQ(response_copy.schedule_cmd_case(),
            proto::RegionHeartbeatResponse::kChangePeer);
  EXPECT_EQ(response_copy.change_peer().type(),
            proto::CHANGE_PEER_TYPE_ADD_LEARNER);
  EXPECT_EQ(response_copy.change_peer().peer().store_id(), 12U);
}

TEST(PdProtoTest, ScheduleCommandVariantsRoundTrip) {
  proto::RegionHeartbeatResponse response;
  response.set_region_id(41);
  response.mutable_transfer_leader()->set_target_peer_id(43);
  response.mutable_transfer_leader()->set_target_store_id(13);

  const proto::RegionHeartbeatResponse transfer_copy =
      RoundTrip(response);
  EXPECT_EQ(transfer_copy.schedule_cmd_case(),
            proto::RegionHeartbeatResponse::kTransferLeader);
  EXPECT_EQ(transfer_copy.transfer_leader().target_peer_id(), 43U);
  EXPECT_EQ(transfer_copy.transfer_leader().target_store_id(), 13U);

  response.clear_schedule_cmd();
  response.mutable_split_region()->set_split_key("m");
  response.mutable_split_region()->set_new_region_id(51);
  response.mutable_split_region()->add_new_peer_ids(61);
  response.mutable_split_region()->add_new_peer_ids(62);
  const proto::RegionHeartbeatResponse split_copy = RoundTrip(response);
  EXPECT_EQ(split_copy.schedule_cmd_case(),
            proto::RegionHeartbeatResponse::kSplitRegion);
  EXPECT_EQ(split_copy.split_region().split_key(), "m");
  EXPECT_EQ(split_copy.split_region().new_region_id(), 51U);
  ASSERT_EQ(split_copy.split_region().new_peer_ids_size(), 2);
  EXPECT_EQ(split_copy.split_region().new_peer_ids(0), 61U);
  EXPECT_EQ(split_copy.split_region().new_peer_ids(1), 62U);
}

TEST(PdProtoTest, RoutingRequestsAndResponsesRoundTrip) {
  proto::GetRegionRequest get_request;
  get_request.set_key("user:42");
  proto::GetRegionResponse get_response;
  get_response.mutable_region()->set_id(71);
  get_response.mutable_leader()->set_id(72);
  get_response.mutable_leader_store()->set_id(7);
  get_response.mutable_leader_store()->set_address("127.0.0.1:9007");
  get_response.set_leader_hint("127.0.0.1:9007");

  proto::ScanRegionsRequest scan_request;
  scan_request.set_start_key("a");
  scan_request.set_end_key("z");
  scan_request.set_limit(100);
  proto::ScanRegionsResponse scan_response;
  scan_response.add_regions()->set_id(71);
  scan_response.add_regions()->set_id(81);
  scan_response.set_has_more(true);

  const proto::GetRegionRequest get_request_copy =
      RoundTrip(get_request);
  const proto::GetRegionResponse get_response_copy =
      RoundTrip(get_response);
  const proto::ScanRegionsRequest scan_request_copy =
      RoundTrip(scan_request);
  const proto::ScanRegionsResponse scan_response_copy =
      RoundTrip(scan_response);
  EXPECT_EQ(get_request_copy.key(), "user:42");
  EXPECT_EQ(get_response_copy.region().id(), 71U);
  EXPECT_EQ(get_response_copy.leader().id(), 72U);
  EXPECT_EQ(get_response_copy.leader_store().address(),
            "127.0.0.1:9007");
  EXPECT_EQ(scan_request_copy.start_key(), "a");
  EXPECT_EQ(scan_request_copy.end_key(), "z");
  EXPECT_EQ(scan_request_copy.limit(), 100U);
  ASSERT_EQ(scan_response_copy.regions_size(), 2);
  EXPECT_EQ(scan_response_copy.regions(1).id(), 81U);
  EXPECT_TRUE(scan_response_copy.has_more());
}

TEST(PdProtoTest, MetadataCommandsAndSnapshotRoundTrip) {
  proto::MetadataCommand put_store;
  put_store.set_type(proto::METADATA_COMMAND_TYPE_PUT_STORE);
  put_store.mutable_store()->set_id(91);
  put_store.mutable_store()->set_address("127.0.0.1:9091");

  proto::MetadataCommand split;
  split.set_type(proto::METADATA_COMMAND_TYPE_SPLIT_REGION);
  split.mutable_split_region()->set_source_id(91);
  split.mutable_split_region()->mutable_left()->set_id(92);
  split.mutable_split_region()->mutable_right()->set_id(93);

  proto::MetadataCommand alloc;
  alloc.set_type(proto::METADATA_COMMAND_TYPE_ALLOC_ID_BATCH);
  alloc.mutable_alloc_id_batch()->set_first_id(1000);
  alloc.mutable_alloc_id_batch()->set_count(100);

  proto::MetadataCommand tso;
  tso.set_type(proto::METADATA_COMMAND_TYPE_UPDATE_TSO_LEASE);
  tso.mutable_update_tso_lease()->set_physical_ms(1700000000000ULL);

  proto::MetadataSnapshot snapshot;
  snapshot.set_last_applied_index(500);
  snapshot.set_next_alloc_id(1100);
  snapshot.set_last_tso_physical_ms(1700000000000ULL);
  proto::MetadataStoreState* store = snapshot.add_stores();
  store->mutable_store()->set_id(91);
  store->set_region_count(20);
  store->set_leader_count(8);
  store->set_write_qps(100);
  store->set_read_qps(200);

  const proto::MetadataCommand put_store_copy = RoundTrip(put_store);
  const proto::MetadataCommand split_copy = RoundTrip(split);
  const proto::MetadataCommand alloc_copy = RoundTrip(alloc);
  const proto::MetadataCommand tso_copy = RoundTrip(tso);
  const proto::MetadataSnapshot snapshot_copy = RoundTrip(snapshot);

  EXPECT_EQ(put_store_copy.type(),
            proto::METADATA_COMMAND_TYPE_PUT_STORE);
  EXPECT_EQ(put_store_copy.store().id(), 91U);
  EXPECT_EQ(split_copy.split_region().source_id(), 91U);
  EXPECT_EQ(split_copy.split_region().right().id(), 93U);
  EXPECT_EQ(alloc_copy.alloc_id_batch().first_id(), 1000U);
  EXPECT_EQ(alloc_copy.alloc_id_batch().count(), 100U);
  EXPECT_EQ(tso_copy.update_tso_lease().physical_ms(),
            1700000000000ULL);
  EXPECT_EQ(snapshot_copy.last_applied_index(), 500U);
  EXPECT_EQ(snapshot_copy.next_alloc_id(), 1100U);
  ASSERT_EQ(snapshot_copy.stores_size(), 1);
  EXPECT_EQ(snapshot_copy.stores(0).region_count(), 20U);
}

TEST(PdMethodsTest, MethodIdsAreUniqueAndStable) {
  const std::set<uint32_t> methods = {
      kPdGetTsoRpcMethod,       kPdAllocIdRpcMethod,
      kPdStoreHeartbeatRpcMethod,
      kPdRegionHeartbeatRpcMethod,
      kPdGetRegionRpcMethod,    kPdScanRegionsRpcMethod,
  };
  EXPECT_EQ(methods.size(), 6U);
  EXPECT_EQ(kPdGetTsoRpcMethod, 301U);
  EXPECT_EQ(kPdAllocIdRpcMethod, 302U);
  EXPECT_EQ(kPdStoreHeartbeatRpcMethod, 303U);
  EXPECT_EQ(kPdRegionHeartbeatRpcMethod, 304U);
  EXPECT_EQ(kPdGetRegionRpcMethod, 305U);
  EXPECT_EQ(kPdScanRegionsRpcMethod, 306U);
}

}  // namespace
}  // namespace raftpd
