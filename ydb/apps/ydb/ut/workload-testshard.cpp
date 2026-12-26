#include "mock_env.h"

#include <ydb/public/api/grpc/ydb_test_shard_v1.grpc.pb.h>

#include <atomic>

namespace {

const TString Config = "timing:\n  delay_start: 60\n";

class TTestShardService : public TMockGrpcServiceBase<Ydb::TestShardSet::V1::TestShardSetService::Service> {
public:
    grpc::Status CreateTestShardSet(grpc::ServerContext*, const Ydb::TestShardSet::CreateTestShardSetRequest* request,
                                    Ydb::TestShardSet::CreateTestShardSetResponse* response) override {
        CHECK_EXP(request->path() == TEST_DATABASE + "/load", "Unexpected path: " << request->path());
        CHECK_EXP(request->count() == 2, "Unexpected tablet count: " << request->count());
        CHECK_EXP(request->channels_size() == 3 && request->channels(0) == "ssd" && request->channels(1) == "ssd"
                  && request->channels(2) == "hdd", "Channel order or multiplicity changed");
        CHECK_EXP(request->config() == Config, "Unexpected configuration: " << request->config());
        CHECK_EXP(!Created.exchange(true), "Duplicate creation");

        Ydb::TestShardSet::CreateTestShardSetResult result;
        result.add_tablet_ids(72057594046678941ULL);
        result.add_tablet_ids(72057594046678942ULL);
        auto* operation = response->mutable_operation();
        operation->set_ready(true);
        operation->set_status(Ydb::StatusIds::SUCCESS);
        operation->mutable_result()->PackFrom(result);
        return grpc::Status::OK;
    }

    grpc::Status DeleteTestShardSet(grpc::ServerContext*, const Ydb::TestShardSet::DeleteTestShardSetRequest* request,
                                    Ydb::TestShardSet::DeleteTestShardSetResponse* response) override {
        CHECK_EXP(request->path() == TEST_DATABASE + "/load", "Unexpected cleanup path: " << request->path());
        CHECK_EXP(Created.exchange(false), "Deleting a set that does not exist");
        auto* operation = response->mutable_operation();
        operation->set_ready(true);
        operation->set_status(Ydb::StatusIds::SUCCESS);
        return grpc::Status::OK;
    }

    std::atomic<bool> Created{false};
};

class TTestShardFixture : public TCliTestFixture {
    void AddServices() override {
        EnvHomeFile("ydb/bin/config.json", R"({"check_version":false})");
        TCliTestFixture::AddServices();
        AddService<TTestShardService>();
    }
};

} // namespace

Y_UNIT_TEST_SUITE(TestShardWorkload) {
    Y_UNIT_TEST_F(CreateAndCleanTabletSet, TTestShardFixture) {
        const auto path = GetDatabase() + "/load";
        const auto config = EnvFile(Config, "load.yaml");
        TList<TString> init = {"-e", GetEndpoint(), "-d", GetDatabase(), "workload", "testshard", "init",
                               path, "--count", "2", "--channels", "ssd,ssd,hdd", "--config-file", config + ".missing"};
        TString error;
        ExpectFail();
        RunCli(init, {}, {}, &error);
        UNIT_ASSERT_STRING_CONTAINS(error, "Config file not found: " + init.back());
        UNIT_ASSERT(!Service<TTestShardService>().Created.load());

        init.back() = config;
        UNIT_ASSERT_STRING_CONTAINS(RunCli(init), "Tablet IDs: 72057594046678941, 72057594046678942");
        UNIT_ASSERT(Service<TTestShardService>().Created.load());
        RunCli({"-e", GetEndpoint(), "-d", GetDatabase(), "workload", "testshard", "clean", path});
        UNIT_ASSERT(!Service<TTestShardService>().Created.load());
    }
}
