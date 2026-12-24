#include "common.h"

#include <ydb/core/base/counters.h>
#include <ydb/core/base/metadata.h>
#include <ydb/core/formats/arrow/serializer/abstract.h>
#include <ydb/core/fq/libs/checkpoint_storage/events/events.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/kqp/common/events/stream.h>
#include <ydb/core/kqp/ut/federated_query/common/common.h>

#include <ydb/library/yql/dq/actors/compute/dq_compute_actor.h>
#include <ydb/library/yql/providers/s3/actors/yql_s3_actors_factory_impl.h>
#include <ydb/services/metadata/abstract/events.h>

namespace NKikimr::NKqp {
namespace {

using namespace NYdb;
using namespace NYdb::NQuery;

// The topics run in the recipe cluster. Only the local database needs a
// simulated runtime, so we can control individual Query Service replies.
struct TLocalLookup {
    static std::shared_ptr<TKikimrRunner> CreateRunner() {
        NKikimrConfig::TAppConfig config;
        config.MutableQueryServiceConfig()->SetAllExternalDataSourcesAreAvailable(true);
        config.MutableTableServiceConfig()->SetEnableDqSourceStreamLookupJoin(true);
        auto& flags = *config.MutableFeatureFlags();
        flags.SetEnableStreamingQueries(true);
        flags.SetEnableStreamingQueriesCounters(true);
        flags.SetEnableDqSourceStreamLookupJoinLocalLookups(true);
        flags.SetEnableSecureScriptExecutions(false);
        return NFederatedQueryTest::MakeKikimrRunner(false, nullptr, nullptr, config, NYql::NDq::CreateS3ActorsFactory(),
            { .EnableScriptExecutionBackgroundChecks = false, .UseLocalCheckpointsInStreamingQueries = true, .UseRealThreads = false });
    }

    std::shared_ptr<TKikimrRunner> Runner = CreateRunner();
    TTestActorRuntime& Runtime = *Runner->GetTestServer().GetRuntime();
    TQueryClient Client = Runner->GetQueryClient(TClientSettings().AuthToken(BUILTIN_ACL_ROOT));
    std::shared_ptr<NTopic::IReadSession> Reader;
    std::vector<std::string> Output;

    TLocalLookup(TStreamingTestFixture& fixture, const TString& input, const TString& output) {
        Runtime.SetRegistrationObserverFunc([](auto& runtime, const TActorId&, const TActorId& actor) {
            runtime.EnableScheduleForActor(actor);
        });
        Runtime.EnableScheduleForActor(Runtime.GetActorSystem(0)->LookupLocalService(NMetadata::NProvider::MakeServiceId(Runtime.GetNodeId(0))));

        NTopic::TReadSessionSettings settings;
        settings.WithoutConsumer().AppendTopics(NTopic::TTopicReadSettings(output).AppendPartitionIds(0));
        settings.EventHandlers_.StartPartitionSessionHandler([](auto& event) {
            event.Confirm(0);
        });
        Reader = fixture.GetTopicClient()->CreateReadSession(settings);

        Exec(TStringBuilder() << "CREATE EXTERNAL DATA SOURCE Source WITH (SOURCE_TYPE = 'Ydb', LOCATION = '" << fixture.YDB_ENDPOINT
                              << "', DATABASE_NAME = '" << fixture.YDB_DATABASE << "', AUTH_METHOD = 'NONE')");
        Exec("CREATE TABLE SljLookup (id Int32 NOT NULL, k String NOT NULL, v String NOT NULL, PRIMARY KEY (id))");
        Exec("UPSERT INTO SljLookup (id, k, v) VALUES (1, 'a', 'one'), (2, 'a', 'two'), (3, 'b', 'three'), (4, 'c', 'four')");
        Exec(TStringBuilder() << R"(
            CREATE STREAMING QUERY Enrich AS DO BEGIN
                INSERT INTO Source.`)"
                              << output << R"(`
                SELECT s.Data || ':' || (r.v ?? 'missing')
                FROM Source.`)"
                              << input << R"(` AS s
                LEFT JOIN /*+ streamlookup(FullscanLimit 0 MaxCachedRows 0) */ SljLookup AS r
                    ON s.Data = r.k;
            END DO;)");
        WaitCheckpoints();
    }

    ~TLocalLookup() {
        Runner->RunCall([&] {
            Runner->GetDriverMut()->Stop(true);
            return false;
        });
    }

    TExecuteQueryResult Exec(const TString& sql) {
        auto result = Runtime.WaitFuture(Client.ExecuteQuery(sql, TTxControl::NoTx()), TDuration::Seconds(60));
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        return result;
    }

    void WaitCheckpoints() {
        // Only Enrich runs in this cluster. Wait for storage acknowledgements,
        // including a barrier that started after this call.
        ui32 completed = 0;
        auto observer = Runtime.AddObserver<NFq::TEvCheckpointStorage::TEvCompleteCheckpointResponse>([&](auto& ev) {
            if (!ev->Get()->Issues) {
                ++completed;
            }
        });
        Runtime.WaitFor("two streaming checkpoints", [&] {
            return completed >= 2;
        }, TDuration::Seconds(60));
    }

    void Drain() {
        for (auto& event : Reader->GetEvents(false)) {
            if (const auto* data = std::get_if<NTopic::TReadSessionEvent::TDataReceivedEvent>(&event)) {
                for (const auto& message : data->GetMessages()) {
                    Output.emplace_back(message.GetData());
                }
            }
        }
    }

    void WaitOutput(const std::string& value) {
        Runtime.WaitFor(TStringBuilder() << "lookup output " << value, [&] {
            Drain();
            return IsIn(Output, value);
        }, TDuration::Seconds(60));
    }

    static bool IsLookup(const TEvKqp::TEvQueryRequest& request) {
        return request.GetQuery().Contains("SljLookup") && request.GetYdbParameters().contains("$keyTupleList");
    }

    auto SourceCounters() {
        // The default label traversal descends into host="", a sibling of DqLookup.
        auto kqp = GetServiceCounters(Runtime.GetAppData().Counters, "kqp", /* skipAddedLabels */ false);
        auto query = kqp->GetSubgroup("subsystem", "DqLookup")->GetSubgroup("tx_id", "/Root/Enrich");
        auto task = query->FindSubgroup("task_id");
        UNIT_ASSERT(task);
        auto input = task->FindSubgroup("input");
        UNIT_ASSERT(input);
        auto source = input->FindSubgroup("component", "LookupSrc");
        UNIT_ASSERT(source);
        return source;
    }

    void SendPart(TActorId rpc, TActorId sender, ui64 seqNo, const std::string& value) {
        using namespace NYql::NConnector::NTest;
        auto batch = MakeRecordBatch(MakeArray<arrow::BinaryBuilder>("k", std::vector<std::string>{ "a" }, arrow::binary()),
            MakeArray<arrow::BinaryBuilder>("v", std::vector<std::string>{ value }, arrow::binary()));
        auto part = MakeHolder<TEvKqpExecuterStreamData>();
        part->Record.SetSeqNo(seqNo);
        auto& result = *part->Record.MutableResultSet();
        result.set_format(Ydb::ResultSet::FORMAT_ARROW);
        result.set_data(NArrow::NSerialization::TSerializerContainer::GetDefaultSerializer()->SerializeFull(batch));
        Runtime.Send(rpc, sender, part.Release(), 0, true);
    }
};

}   // namespace

Y_UNIT_TEST_SUITE(KqpLocalStreamLookup) {
    Y_UNIT_TEST_F(PartialResultRetry, TStreamingTestFixture) {
        const auto input = MakeExternalName("lookupInput");
        const auto output = MakeExternalName("lookupOutput");
        CreateScopedTopic(input);
        CreateScopedTopic(output);
        TLocalLookup test(*this, input, output);

        // Replace just the first two executions of the keyed SELECT. The
        // real local RPC, session, response decoder and retry timer stay in use.
        const auto sender = test.Runtime.AllocateEdgeActor();
        auto source = test.SourceCounters();
        auto inFlight = source->FindCounter("InFlight");
        UNIT_ASSERT(inFlight);
        ui32 attempts = 0;
        auto observer = test.Runtime.AddObserver<TEvKqp::TEvQueryRequest>([&](auto& ev) {
            if (!TLocalLookup::IsLookup(*ev->Get()) || attempts >= 2) {
                return;
            }
            const auto rpc = ev->Sender;
            ++attempts;
            UNIT_ASSERT_VALUES_EQUAL(inFlight->Val(), 1);
            // The retry must see the first part already processed by the same actor.
            UNIT_ASSERT_VALUES_EQUAL(source->GetCounter("Rows", true)->Val(), attempts - 1);
            test.SendPart(rpc, sender, 1, "one");
            if (attempts == 2) {
                test.SendPart(rpc, sender, 2, "two");
            }
            auto reply = MakeHolder<TEvKqp::TEvQueryResponse>();
            reply->Record.SetYdbStatus(attempts == 1 ? Ydb::StatusIds::UNAVAILABLE : Ydb::StatusIds::SUCCESS);
            test.Runtime.Send(rpc, sender, reply.Release(), 0, true);
            ev.Reset();
        });

        WriteTopicMessage(input, "a");
        test.WaitOutput("a:two");
        UNIT_ASSERT_VALUES_EQUAL(attempts, 2);
        UNIT_ASSERT_EQUAL(source, test.SourceCounters());
        UNIT_ASSERT_VALUES_EQUAL(source->GetCounter("Reqs", true)->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(source->GetCounter("Chunks", true)->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(source->GetCounter("Rows", true)->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(inFlight->Val(), 0);

        WriteTopicMessage(input, "b");
        test.WaitOutput("b:three");
        test.WaitCheckpoints();
        test.Drain();
        Sort(test.Output);
        UNIT_ASSERT_VALUES_EQUAL(test.Output, (std::vector<std::string>{ "a:one", "a:two", "b:three" }));
        UNIT_ASSERT_VALUES_EQUAL(source->GetCounter("Reqs", true)->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(inFlight->Val(), 0);
        test.Exec("DROP STREAMING QUERY Enrich");
    }

    Y_UNIT_TEST_F(BlockedLookupRecovery, TStreamingTestFixture) {
        const auto input = MakeExternalName("lookupInput");
        const auto output = MakeExternalName("lookupOutput");
        CreateScopedTopic(input);
        CreateScopedTopic(output);
        TLocalLookup test(*this, input, output);

        WriteTopicMessage(input, "b");
        test.WaitOutput("b:three");
        test.WaitCheckpoints();

        auto inFlight = test.SourceCounters()->FindCounter("InFlight");
        UNIT_ASSERT(inFlight);
        {
            // Leave the local RPC unanswered until its execution is cancelled.
            bool blocked = false;
            auto block = test.Runtime.AddObserver<TEvKqp::TEvQueryRequest>([&](auto& ev) {
                if (TLocalLookup::IsLookup(*ev->Get())) {
                    blocked = true;
                    ev.Reset();
                }
            });
            WriteTopicMessage(input, "a");
            test.Runtime.WaitFor("blocked local lookup", [&] {
                return blocked;
            }, TDuration::Seconds(60));

            bool injected = false;
            auto barrier = test.Runtime.AddObserver<NYql::NDq::TEvDqCompute::TEvInjectCheckpoint>([&](auto&) {
                injected = true;
            });
            test.Runtime.WaitFor("checkpoint during lookup", [&] {
                return injected;
            }, TDuration::Seconds(60));
            UNIT_ASSERT_VALUES_EQUAL(inFlight->Val(), 1);
            test.Exec("ALTER STREAMING QUERY Enrich SET (RUN = FALSE)");
            test.Runtime.WaitFor("lookup cancellation", [&] {
                return inFlight->Val() == 0;
            }, TDuration::Seconds(60));
        }
        test.Drain();
        for (const auto& row : test.Output) {
            UNIT_ASSERT_VALUES_EQUAL(row, "b:three");
        }

        bool restored = false;
        auto restore = test.Runtime.AddObserver<NYql::NDq::TEvDqCompute::TEvRestoreFromCheckpoint>([&](auto&) {
            restored = true;
        });
        test.Exec("ALTER STREAMING QUERY Enrich SET (RUN = TRUE)");
        test.WaitOutput("a:one");
        test.WaitOutput("a:two");
        UNIT_ASSERT(restored);

        WriteTopicMessage(input, "c");
        test.WaitOutput("c:four");
        test.WaitCheckpoints();
        test.Drain();
        // Topic delivery may replay valid rows across the restart.
        SortUnique(test.Output);
        UNIT_ASSERT_VALUES_EQUAL(test.Output, (std::vector<std::string>{ "a:one", "a:two", "b:three", "c:four" }));
        UNIT_ASSERT_VALUES_EQUAL(test.SourceCounters()->GetCounter("InFlight")->Val(), 0);
        test.Exec("DROP STREAMING QUERY Enrich");
    }
}

}   // namespace NKikimr::NKqp
