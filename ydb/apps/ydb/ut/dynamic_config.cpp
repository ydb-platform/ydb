#include "mock_env.h"

#include <ydb/public/api/grpc/draft/ydb_dynamic_config_v1.grpc.pb.h>

#include <mutex>

namespace {

class TDynamicConfigService : public TMockGrpcServiceBase<Ydb::DynamicConfig::V1::DynamicConfigService::Service> {
public:
    grpc::Status GetNodeLabels(grpc::ServerContext*, const Ydb::DynamicConfig::GetNodeLabelsRequest* request,
                               Ydb::DynamicConfig::GetNodeLabelsResponse* response) override {
        CHECK_EXP(request->node_id() == 17, "Expected labels for node 17");
        Ydb::DynamicConfig::GetNodeLabelsResult result;
        auto* label = result.add_labels();
        label->set_label("tenant");
        label->set_value("/Root/canary");
        response->mutable_operation()->mutable_result()->PackFrom(result);
        return Success(response);
    }

    grpc::Status RemoveVolatileConfig(grpc::ServerContext*, const Ydb::DynamicConfig::RemoveVolatileConfigRequest* request,
                                     Ydb::DynamicConfig::RemoveVolatileConfigResponse* response) override {
        std::lock_guard guard(Lock);
        Removals.push_back(*request);
        return Success(response);
    }

    TVector<Ydb::DynamicConfig::RemoveVolatileConfigRequest> TakeRemovals() {
        std::lock_guard guard(Lock);
        return std::exchange(Removals, {});
    }

private:
    std::mutex Lock;
    TVector<Ydb::DynamicConfig::RemoveVolatileConfigRequest> Removals;

    static grpc::Status Success(auto* response) {
        response->mutable_operation()->set_ready(true);
        response->mutable_operation()->set_status(Ydb::StatusIds::SUCCESS);
        return grpc::Status::OK;
    }
};

class TDynamicConfigFixture : public TCliTestFixture {
public:
    void AddServices() override {
        EnvHomeFile("ydb/bin/config.json", R"({"check_version":false})");
        TCliTestFixture::AddServices();
        AddService<TDynamicConfigService>();
    }
};

} // namespace

Y_UNIT_TEST_SUITE(DynamicConfigCli) {
    Y_UNIT_TEST_F(ResolveDraftForExistingNode, TDynamicConfigFixture) {
        const auto draft = EnvFile(R"(metadata: {kind: MainConfig, cluster: staging, version: 5}
config:
  log_config: {default_level: 4}
allowed_labels:
  tenant: {type: string}
selector_config:
- description: trace canary
  selector: {tenant: /Root/canary}
  config: !inherit
    log_config: {default_level: 7}
)");
        const auto output = RunCli({"-e", GetEndpoint(), "-d", GetDatabase(), "-y", "admin", "cluster", "config",
                                    "resolve", "--filename", draft, "--node-id", "17"});
        UNIT_ASSERT_STRING_CONTAINS(output, "/Root/canary");
        UNIT_ASSERT_STRING_CONTAINS(output, "default_level: 7");
        UNIT_ASSERT(!output.Contains("default_level: 4"));
    }

    Y_UNIT_TEST_F(DropVolatileConfigDistinguishesForceFromAll, TDynamicConfigFixture) {
        auto drop = [&](TList<TString> options) {
            TList<TString> args = {"-e", GetEndpoint(), "-d", GetDatabase(), "-y", "admin", "volatile-config", "drop"};
            args.insert(args.end(), options.begin(), options.end());
            RunCli(std::move(args));
            return Service<TDynamicConfigService>().TakeRemovals();
        };

        ExpectFail();
        UNIT_ASSERT(drop({"--id", "3", "--all", "--force"}).empty());

        const auto file = EnvFile("metadata: {kind: VolatileConfig, cluster: staging, version: 5, id: 3}\n");
        const auto saved = drop({"--filename", file});
        UNIT_ASSERT_VALUES_EQUAL(saved.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(saved[0].identity().cluster(), "staging");
        UNIT_ASSERT_VALUES_EQUAL(saved[0].identity().version(), 5);
        UNIT_ASSERT_VALUES_EQUAL(saved[0].ids().ids_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(saved[0].ids().ids(0), 3);

        const auto forced = drop({"--id", "3", "--force"});
        UNIT_ASSERT_VALUES_EQUAL(forced.size(), 1);
        UNIT_ASSERT(forced[0].force());
        UNIT_ASSERT_VALUES_EQUAL(forced[0].ids().ids_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(forced[0].ids().ids(0), 3);

        const auto all = drop({"--all", "--cluster", "staging", "--version", "5"});
        UNIT_ASSERT_VALUES_EQUAL(all.size(), 1);
        UNIT_ASSERT(all[0].all());
        UNIT_ASSERT_VALUES_EQUAL(all[0].identity().cluster(), "staging");
        UNIT_ASSERT_VALUES_EQUAL(all[0].identity().version(), 5);
    }
}
