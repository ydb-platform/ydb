#include "mock_env.h"

Y_UNIT_TEST_SUITE(DiscoveryList) {
    Y_UNIT_TEST_F(ShowsDiscoveryLocationOnlyWhenRequested, TCliTestFixture) {
        auto& result = Service<TDiscoveryImpl>().Result;
        result.set_self_location("zone-a");
        auto* endpoint = result.mutable_endpoints(0);
        endpoint->set_location("zone-b");
        endpoint->add_service("table_service");

        const auto endpoints = GetEndpoint() + " [zone-b] #table_service\n";
        TList<TString> args{"-e", GetEndpoint(), "-d", GetDatabase(), "--no-discovery", "discovery", "list"};
        UNIT_ASSERT_VALUES_EQUAL(RunCli(args), endpoints);

        args.emplace_back("--show-discovery-location");
        UNIT_ASSERT_VALUES_EQUAL(RunCli(args), "Discovery location: [zone-a]\n" + endpoints);
    }

    Y_UNIT_TEST_F(MissingDiscoveryLocation, TCliTestFixture) {
        Service<TDiscoveryImpl>().Result.mutable_endpoints(0)->set_location("zone-b");
        const auto output = RunCli({"-e", GetEndpoint(), "-d", GetDatabase(), "--no-discovery", "discovery", "list", "--show-discovery-location"});
        UNIT_ASSERT_VALUES_EQUAL(output, "Discovery location: [unknown]\n" + GetEndpoint() + " [zone-b]\n");
    }
}
