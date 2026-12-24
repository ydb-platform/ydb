#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/discovery/discovery.h>
#include <ydb/public/api/protos/ydb_discovery.pb.h>

#include <library/cpp/testing/unittest/registar.h>

using namespace NYdb;

Y_UNIT_TEST_SUITE(DiscoveryEndpoints) {
    Y_UNIT_TEST(DiscoveryLocationIsNotAnEndpointLocation) {
        Ydb::Discovery::ListEndpointsResult proto;
        proto.set_self_location("zone-a");
        proto.add_endpoints()->set_location("zone-b");
        NDiscovery::TListEndpointsResult result(TStatus(EStatus::SUCCESS, {}), proto);
        UNIT_ASSERT_VALUES_EQUAL(result.GetSelfLocation(), "zone-a");
        UNIT_ASSERT_VALUES_EQUAL(result.GetEndpointsInfo().at(0).Location, "zone-b");
    }

    Y_UNIT_TEST(MissingDiscoveryLocationStaysEmpty) {
        Ydb::Discovery::ListEndpointsResult proto;
        proto.add_endpoints()->set_location("zone-b");
        NDiscovery::TListEndpointsResult result(TStatus(EStatus::SUCCESS, {}), proto);
        UNIT_ASSERT(result.GetSelfLocation().empty());
    }
}
