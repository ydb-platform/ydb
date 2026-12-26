#include "schema.h"

#include <ydb/core/persqueue/public/describer/describer.h>
#include <ydb/core/persqueue/public/utils.h>
#include <ydb/core/testlib/grpc_request/grpc_request.h>
#include <ydb/library/aclib/aclib.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/query/client.h>
#include <ydb/public/api/protos/ydb_persqueue_v1.pb.h>
#include <ydb/public/sdk/cpp/src/client/topic/ut/ut_utils/topic_sdk_test_setup.h>

namespace NKikimr::NPQ::NSchema {

using namespace NYdb::NTopic::NTests;
using namespace NKikimr::Tests::NGrpc;
using namespace NKikimr::NPQ::NSchema;

std::shared_ptr<TTopicSdkTestSetup> CreateSetup() {
    auto setup = std::make_shared<TTopicSdkTestSetup>("PQv1");
    setup->GetServer().EnableLogs({
            NKikimrServices::PQ_SCHEMA,
            NKikimrServices::PQ_MLP_DESCRIBER,
        },
        NActors::NLog::PRI_DEBUG
    );
    setup->GetServer().EnableLogs({
            NKikimrServices::PERSQUEUE,
            NKikimrServices::PERSQUEUE_READ_BALANCER,
        },
        NActors::NLog::PRI_INFO
    );

    return setup;
}

THolder<TEvSchemaResponse> DoRequest(NActors::TTestActorRuntime& runtime, Ydb::Topic::CreateTopicRequest request) {
    auto edge = runtime.AllocateEdgeActor();
    runtime.Register(CreateCreateTopicActor(edge, {
        .Database = "/Root",
        .Request = request,
        .UserToken = nullptr,
        .IfNotExists = false,
        .PrepareOnly = false,
        .Cookie = 0,
    }));

    return runtime.GrabEdgeEvent<TEvSchemaResponse>(TDuration::Seconds(5));
}

    

using namespace NYdb;
using namespace NYdb::NQuery;

Y_UNIT_TEST_SUITE(CreateTopic) {

Y_UNIT_TEST(CreateTopicWithNameEqDB) {

    auto setup = CreateSetup();
    auto& runtime = setup->GetRuntime();
    runtime.GetAppData().PQConfig.SetTopicsAreFirstClassCitizen(true);

    Ydb::Topic::CreateTopicRequest request;
    request.set_path("/Root");

    auto result = DoRequest(runtime, request);

    auto status = result->Status;
    UNIT_ASSERT(status);
    UNIT_ASSERT_VALUES_EQUAL_C(status, Ydb::StatusIds::SCHEME_ERROR, result->ErrorMessage);
}

Y_UNIT_TEST(DropReplicationConsumerOnFrozenCdcStream) {
    auto setup = CreateSetup();
    auto& runtime = setup->GetRuntime();
    auto& app = runtime.GetAppData();
    app.FeatureFlags.SetEnableTopicDiskSubDomainQuota(true);

    TDriver driver(setup->MakeDriverConfig());
    auto session = TQueryClient(driver).GetSession().GetValueSync().GetSession();
    for (const auto* ddl : {
        "CREATE TABLE src (id Uint64, PRIMARY KEY (id))",
        "ALTER TABLE src ADD CHANGEFEED feed WITH (FORMAT = 'JSON', MODE = 'UPDATES')",
    }) {
        const auto result = session.ExecuteQuery(ddl, TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    const TString path = "/Root/src/feed";
    const auto alter = [&](Ydb::Topic::AlterTopicRequest request, Ydb::StatusIds::StatusCode status) {
        request.set_path(path);
        auto token = MakeIntrusive<NACLib::TUserToken>("root@builtin", TVector<NACLib::TSID>{});
        token->SaveSerializationInfo();
        const auto edge = runtime.AllocateEdgeActor();
        runtime.Register(CreateAlterTopicActor(edge, {
            .Database = "/Root",
            .Request = std::move(request),
            .UserToken = std::move(token),
        }));
        const auto result = runtime.GrabEdgeEvent<TEvSchemaResponse>(TDuration::Seconds(10));
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL_C(result->Status, status, result->ErrorMessage);
    };

    Ydb::Topic::AlterTopicRequest request;
    auto* mirror = request.add_add_consumers();
    mirror->set_name("mirror");
    mirror->set_important(true);
    (*request.mutable_alter_attributes())["_ydb_replication_consumer"] = "mirror";
    alter(std::move(request), Ydb::StatusIds::SUCCESS);

    Ydb::Topic::AlterTopicRequest addApp;
    addApp.add_add_consumers()->set_name("app");
    alter(std::move(addApp), Ydb::StatusIds::SUCCESS);

    const auto describe = [&] {
        const auto edge = runtime.AllocateEdgeActor();
        runtime.Register(NDescriber::CreateDescriberActor(edge, "/Root", {path}));
        const auto result = runtime.GrabEdgeEvent<NDescriber::TEvDescribeTopicsResponse>(TDuration::Seconds(5));
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(result->Topics.size(), 1);
        const auto& topic = result->Topics.begin()->second;
        UNIT_ASSERT_VALUES_EQUAL(topic.Status, NDescriber::EStatus::SUCCESS);
        return topic.Info->Description.GetPQTabletConfig();
    };
    const auto before = describe();
    app.AdministrationAllowedSIDs = {"admin@builtin"};
    app.FeatureFlags.SetEnableClientModifications(false);

    Ydb::Topic::AlterTopicRequest dropApp;
    dropApp.add_drop_consumers("app");
    alter(std::move(dropApp), Ydb::StatusIds::PRECONDITION_FAILED);

    Ydb::Topic::AlterTopicRequest dropMirror;
    dropMirror.add_drop_consumers("mirror");
    alter(std::move(dropMirror), Ydb::StatusIds::SUCCESS);

    const auto after = describe();
    UNIT_ASSERT(!NPQ::GetConsumer(after, "mirror"));
    const auto* appBefore = NPQ::GetConsumer(before, "app");
    const auto* appAfter = NPQ::GetConsumer(after, "app");
    UNIT_ASSERT(appBefore && appAfter);
    UNIT_ASSERT_VALUES_EQUAL(appBefore->SerializeAsString(), appAfter->SerializeAsString());
}

};

} // namespace NKikimr::NPQ::NSchema
