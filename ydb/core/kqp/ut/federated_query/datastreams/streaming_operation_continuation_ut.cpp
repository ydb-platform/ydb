#include "common.h"

#include <ydb/core/base/feature_flags_service.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/kqp/common/events/script_executions.h>
#include <ydb/core/kqp/common/kqp_script_executions.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/kqp/ut/federated_query/common/common.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/library/testlib/pq_helpers/mock_pq_gateway.h>
#include <ydb/library/yql/providers/s3/actors/yql_s3_actors_factory_impl.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>
#include <ydb/services/metadata/service.h>

#include <library/cpp/json/json_reader.h>
#include <library/cpp/protobuf/json/json2proto.h>

#include <util/generic/guid.h>
#include <util/system/env.h>

namespace NKikimr::NKqp {
namespace {

using namespace NYdb;
using namespace NYdb::NQuery;

struct TContinuationTest {
    static std::shared_ptr<TKikimrRunner> CreateRunner() {
        NKikimrConfig::TAppConfig config;
        config.MutableFeatureFlags()->SetEnableStreamingQueries(true);
        config.MutableQueryServiceConfig()->SetAllExternalDataSourcesAreAvailable(true);
        return NFederatedQueryTest::MakeKikimrRunner(
            /* initializeHttpGateway */ false, /* connectorClient */ nullptr, /* databaseAsyncResolver */ nullptr, config,
            NYql::NDq::CreateS3ActorsFactory(), {
                .PqGateway = NTestUtils::CreateMockPqGateway(),
                .UseLocalCheckpointsInStreamingQueries = true,
                .UseRealThreads = false,
            });
    }

    const TString InputTopic = "input-" + CreateGuidAsString();
    const TString OutputTopic = "output-" + CreateGuidAsString();
    std::shared_ptr<TKikimrRunner> Runner = CreateRunner();
    TTestActorRuntime& Runtime = *Runner->GetTestServer().GetRuntime();
    TQueryClient Client = Runner->GetQueryClient(TClientSettings().AuthToken(BUILTIN_ACL_ROOT));
    TQueryClient MetadataClient = Runner->GetQueryClient(TClientSettings().AuthToken(BUILTIN_ACL_METADATA));

    TContinuationTest() {
        Runtime.SetRegistrationObserverFunc([](auto& runtime, const TActorId&, const TActorId& actor) {
            runtime.EnableScheduleForActor(actor);
        });

        Runtime.GetAppData().FeatureFlags.SetEnableStreamingQueries(true);
        Runtime.EnableScheduleForActor(Runtime.GetActorSystem(0)->LookupLocalService(NMetadata::NProvider::MakeServiceId(Runtime.GetNodeId())));

        const auto endpoint = GetEnv("YDB_ENDPOINT");
        const auto database = GetEnv("YDB_DATABASE");
        TDriver externalDriver(TDriverConfig().SetEndpoint(endpoint).SetDatabase(database));
        NTopic::TTopicClient topics(externalDriver);

        for (const auto& name : { InputTopic, OutputTopic }) {
            auto status = topics.CreateTopic(name, NTopic::TCreateTopicSettings().PartitioningSettings(1, 1)).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
        }

        Exec(TStringBuilder() << "CREATE EXTERNAL DATA SOURCE Source WITH (SOURCE_TYPE = 'Ydb', LOCATION = '" << endpoint
                              << "', DATABASE_NAME = '" << database << "', AUTH_METHOD = 'NONE');");
    }

    auto Start(const TString& query) {
        return Client.ExecuteQuery(
            query, TTxControl::NoTx(), TExecuteQuerySettings().RetrySettings(NYdb::NRetry::TRetryOperationSettings().MaxRetries(0)));
    }

    void Exec(const TString& query) {
        auto result = Runtime.WaitFuture(Start(query), TDuration::Seconds(60));
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    TExecuteQueryResult ExecMetadata(const TString& query) {
        auto result = Runtime.WaitFuture(MetadataClient.ExecuteQuery(query, TTxControl::NoTx()), TDuration::Seconds(60));
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        return result;
    }

    TString CreateQuery() const {
        return TStringBuilder() << "CREATE STREAMING QUERY ContinuedQuery WITH (RUN = FALSE) AS DO BEGIN "
                                   "INSERT INTO Source.`"
                                << OutputTopic << "` SELECT value FROM Source.`" << InputTopic
                                << "` WITH (FORMAT = 'raw', SCHEMA (value String NOT NULL)); END DO;";
    }

    NKikimrKqp::TStreamingQueryState CheckRow() {
        auto result = ExecMetadata("SELECT state FROM `.metadata/streaming/queries` WHERE query_path = '/Root/ContinuedQuery';");
        TResultSetParser rows(result.GetResultSet(0));
        UNIT_ASSERT_VALUES_EQUAL(rows.RowsCount(), 1);
        UNIT_ASSERT(rows.TryNextRow());
        const auto json = rows.ColumnParser("state").GetOptionalJson();
        UNIT_ASSERT(json);
        NJson::TJsonValue value;
        UNIT_ASSERT(NJson::ReadJsonTree(*json, &value));
        NKikimrKqp::TStreamingQueryState state;
        NProtobufJson::Json2Proto(value, state);
        return state;
    }

    void CheckDropped() {
        const auto description = Navigate(Runtime, Runtime.AllocateEdgeActor(), "/Root/ContinuedQuery", NSchemeCache::TSchemeCacheNavigate::OpPath);
        UNIT_ASSERT_VALUES_EQUAL(description->ResultSet.at(0).Status, NSchemeCache::TSchemeCacheNavigate::EStatus::PathErrorUnknown);
        auto result = ExecMetadata("SELECT * FROM `.metadata/streaming/queries` WHERE query_path = '/Root/ContinuedQuery';");
        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSet(0).RowsCount(), 0);
    }

    template <typename TCondition>
    void WaitFor(const TString& description, const TCondition& condition) {
        Runtime.WaitFor(description, condition, TDuration::Seconds(60));
    }
};

} // namespace

Y_UNIT_TEST_SUITE(KqpStreamingOperationContinuation) {
    Y_UNIT_TEST(RecoversAfterLosingAccessToStreamingScriptExecution) {
        TContinuationTest f;
        f.Exec(f.CreateQuery());
        auto denied = f.Runtime.AddObserver<TEvGetScriptExecutionOperation>([&](auto& ev) {
            f.Runtime.Send(new IEventHandle(ev->Sender, ev->Recipient,
                new TEvGetScriptExecutionOperationResponse(Ydb::StatusIds::UNAUTHORIZED, { NYql::TIssue("Script lookup denied") }),
                /* flags */ 0, ev->Cookie));
            ev.Reset();
        });
        const auto result = f.Runtime.WaitFuture(f.Start("ALTER STREAMING QUERY ContinuedQuery SET (RUN = TRUE)"), TDuration::Seconds(60));
        UNIT_ASSERT(!result.IsSuccess());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Script lookup denied");
        denied.Remove();

        const auto state = f.CheckRow();
        UNIT_ASSERT_C(state.GetStatus() == NKikimrKqp::TStreamingQueryState::STATUS_STARTING, state.DebugString());
        UNIT_ASSERT(state.HasCurrentExecutionId());
        f.Exec("ALTER STREAMING QUERY ContinuedQuery SET (RUN = FALSE)");
        const auto stopped = f.CheckRow();
        UNIT_ASSERT(!stopped.HasCurrentExecutionId());
        UNIT_ASSERT_VALUES_EQUAL(stopped.PreviousExecutionIdsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(stopped.GetPreviousExecutionIds(0), state.GetCurrentExecutionId());
        f.Exec("DROP STREAMING QUERY ContinuedQuery");
        f.CheckDropped();
    }

    Y_UNIT_TEST(ClearsMissingStreamingScriptExecution) {
        TContinuationTest f;
        f.Exec(f.CreateQuery());
        auto acknowledgeWithoutCreating = f.Runtime.AddObserver<TEvKqp::TEvScriptRequest>([&](auto& ev) {
            const auto& id = ev->Get()->ExecutionId.value();
            f.Runtime.Send(new IEventHandle(
                ev->Sender, ev->Recipient, new TEvKqp::TEvScriptResponse(ScriptExecutionOperationFromExecutionId(id), id,
                                               Ydb::Query::EXEC_STATUS_STARTING, Ydb::Query::EXEC_MODE_EXECUTE), /* flags */ 0, ev->Cookie));
            ev.Reset();
        });
        const auto result = f.Runtime.WaitFuture(f.Start("ALTER STREAMING QUERY ContinuedQuery SET (RUN = TRUE)"), TDuration::Seconds(60));
        UNIT_ASSERT(!result.IsSuccess());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Script execution operation not found");
        acknowledgeWithoutCreating.Remove();

        const auto state = f.CheckRow();
        UNIT_ASSERT_C(state.GetStatus() == NKikimrKqp::TStreamingQueryState::STATUS_STOPPED, state.DebugString());
        UNIT_ASSERT(!state.HasCurrentExecutionId());
        f.Exec("DROP STREAMING QUERY ContinuedQuery");
        f.CheckDropped();
    }

    Y_UNIT_TEST(StopsExistingStreamingQueryDuringSecureScriptMigration) {
        TContinuationTest f;
        const auto setSecure = [&](bool secure) {
            f.Runtime.GetAppData().FeatureFlags.SetEnableSecureScriptExecutions(secure);
            f.Runtime.Send(MakeKqpProxyID(f.Runtime.GetNodeId()), f.Runtime.AllocateEdgeActor(), new TEvFeatureFlags::TEvChanged());
        };
        setSecure(false);
        f.Exec(f.CreateQuery());
        f.Exec("ALTER STREAMING QUERY ContinuedQuery SET (RUN = TRUE)");
        const auto executionId = f.CheckRow().GetCurrentExecutionId();
        UNIT_ASSERT(executionId);

        TBlockEvents<TEvTxUserProxy::TEvProposeTransaction> migration(f.Runtime, [](const auto& ev) {
            const auto& scheme = ev->Get()->Record.GetTransaction().GetModifyScheme();
            return scheme.GetOperationType() == NKikimrSchemeOp::ESchemeOpModifyACL && scheme.GetModifyACL().GetName() == "script_executions";
        });
        setSecure(true);
        f.WaitFor("script table ACL update in flight", [&] {
            return !migration.empty();
        });

        bool cancelRequested = false;
        auto cancelObserver = f.Runtime.AddObserver<TEvCancelScriptExecutionOperation>([&](const auto&) {
            cancelRequested = true;
        });
        auto stop = f.Start("ALTER STREAMING QUERY ContinuedQuery SET (RUN = FALSE)");
        f.WaitFor("cancellation submitted during migration", [&] {
            return cancelRequested;
        });
        UNIT_ASSERT(!stop.HasValue());
        migration.Unblock().Stop();

        const auto result = f.Runtime.WaitFuture(stop, TDuration::Seconds(60));
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        const auto state = f.CheckRow();
        UNIT_ASSERT_C(state.GetStatus() == NKikimrKqp::TStreamingQueryState::STATUS_STOPPED, state.DebugString());
        UNIT_ASSERT(!state.HasCurrentExecutionId());
        UNIT_ASSERT_VALUES_EQUAL(state.PreviousExecutionIdsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(state.GetPreviousExecutionIds(0), executionId);
        f.Exec("DROP STREAMING QUERY ContinuedQuery");
        f.CheckDropped();
    }
}

} // namespace NKikimr::NKqp
