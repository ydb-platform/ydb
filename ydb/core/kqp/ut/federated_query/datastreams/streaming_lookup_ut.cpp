#include "common.h"

#include <ydb/core/base/counters.h>
#include <ydb/core/base/metadata.h>
#include <ydb/core/formats/arrow/serializer/abstract.h>
#include <ydb/core/fq/libs/checkpoint_storage/events/events.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/kqp/common/events/stream.h>
#include <ydb/core/kqp/node_service/kqp_node_service.h>
#include <ydb/core/kqp/ut/federated_query/common/common.h>

#include <ydb/library/yql/dq/actors/compute/dq_compute_actor.h>
#include <ydb/library/yql/dq/actors/compute/dq_compute_actor_async_io.h>
#include <ydb/library/yql/providers/s3/actors/yql_s3_actors_factory_impl.h>
#include <ydb/services/metadata/abstract/events.h>

#include <fmt/format.h>

namespace NKikimr::NKqp {
namespace {

using namespace NYdb;
using namespace NYdb::NQuery;
using namespace fmt::literals;

TString LookupQuery(const TString& input, const TString& output, const TString& options) {
    return fmt::format(R"(
        CREATE STREAMING QUERY Enrich AS DO BEGIN
            PRAGMA ydb.MaxTasksPerStage = "2";
            INSERT INTO Source.`{output}`
            SELECT s.Data || ':' || (r.v ?? 'missing')
            FROM Source.`{input}` AS s
            LEFT JOIN /*+ streamlookup({options}) */ SljLookup AS r
                ON s.Data = r.k;
        END DO;)", "input"_a = input, "output"_a = output, "options"_a = options);
}

struct TLookupFeatures {
    bool Shuffle = false;
    bool Fullscan = false;
};

// The topics run in the recipe cluster. Only the local database needs a
// simulated runtime, so we can control individual Query Service replies.
struct TLocalLookup {
    static std::shared_ptr<TKikimrRunner> CreateRunner(TLookupFeatures features) {
        NKikimrConfig::TAppConfig config;
        config.MutableQueryServiceConfig()->SetAllExternalDataSourcesAreAvailable(true);
        config.MutableTableServiceConfig()->SetEnableDqSourceStreamLookupJoin(true);
        auto& flags = *config.MutableFeatureFlags();
        flags.SetEnableStreamingQueries(true);
        flags.SetEnableStreamingQueriesCounters(true);
        flags.SetEnableDqSourceStreamLookupJoinLocalLookups(true);
        flags.SetEnableDqSourceStreamLookupJoinShuffleMode(features.Shuffle);
        flags.SetEnableDqSourceStreamLookupJoinFullscan(features.Fullscan);
        flags.SetEnableSecureScriptExecutions(false);
        return NFederatedQueryTest::MakeKikimrRunner(false, nullptr, nullptr, config, NYql::NDq::CreateS3ActorsFactory(),
            { .EnableScriptExecutionBackgroundChecks = false, .UseLocalCheckpointsInStreamingQueries = true, .UseRealThreads = false });
    }

    std::shared_ptr<TKikimrRunner> Runner;
    TString InputTopic;
    TString OutputTopic;
    TTestActorRuntime& Runtime = *Runner->GetTestServer().GetRuntime();
    TQueryClient Client = Runner->GetQueryClient(TClientSettings().AuthToken(BUILTIN_ACL_ROOT));
    std::shared_ptr<NTopic::IReadSession> Reader;
    std::vector<std::string> Output;

    TLocalLookup(TStreamingTestFixture& fixture, const TString& input, const TString& output, TLookupFeatures features = {})
        : Runner(CreateRunner(features))
        , InputTopic(input)
        , OutputTopic(output)
    {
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

        Exec(fmt::format(R"(
            CREATE EXTERNAL DATA SOURCE Source WITH (
                SOURCE_TYPE = 'Ydb',
                LOCATION = '{endpoint}',
                DATABASE_NAME = '{database_name}',
                AUTH_METHOD = 'NONE'
            );)", "endpoint"_a = fixture.YDB_ENDPOINT, "database_name"_a = fixture.YDB_DATABASE));
        Exec("CREATE TABLE SljLookup (id Int32 NOT NULL, k String NOT NULL, v String NOT NULL, PRIMARY KEY (id))");
        Exec("UPSERT INTO SljLookup (id, k, v) VALUES (1, 'a', 'one'), (2, 'a', 'two'), (3, 'b', 'three'), (4, 'c', 'four')");
    }

    auto ObserveLookupTasks(auto callback) {
        return Runtime.AddObserver<TEvKqpNode::TEvStartKqpTasksRequest>([callback](auto& ev) {
            for (const auto& task : ev->Get()->Record.GetTasks()) {
                for (const auto& in : task.GetInputs()) {
                    NYql::NDqProto::TDqInputTransformLookupSettings settings;
                    if (in.GetTransform().GetSettings().UnpackTo(&settings)) {
                        callback(task.GetId(), in, settings);
                    }
                }
            }
        });
    }

    void Start(const TString& options = "FullscanLimit 0 MaxCachedRows 0") {
        Exec(LookupQuery(InputTopic, OutputTopic, options));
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

    auto QueryCounters() {
        // The default label traversal descends into host="", a sibling of DqLookup.
        auto kqp = GetServiceCounters(Runtime.GetAppData().Counters, "kqp", /* skipAddedLabels */ false);
        return kqp->GetSubgroup("subsystem", "DqLookup")->GetSubgroup("tx_id", "/Root/Enrich");
    }

    auto SourceCounters() {
        auto task = QueryCounters()->FindSubgroup("task_id");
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
        test.Start();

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
        test.Start();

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

    Y_UNIT_TEST_F(ShuffleRouting, TStreamingTestFixture) {
        for (const TString mode : { "Off", "Map", "Hash" }) {
            const auto input = MakeExternalName("lookupInput");
            const auto output = MakeExternalName("lookupOutput");
            CreateScopedTopic(input);
            CreateScopedTopic(output);
            AlterTopic(input, NTopic::TAlterTopicSettings{}.AlterPartitioningSettings(2, 2));
            TLocalLookup test(*this, input, output, { .Shuffle = true });

            TSet<ui64> upstream;
            TMap<ui64, ui32> channels;
            auto observer = test.ObserveLookupTasks([&](ui64 id, const auto& in, const auto& settings) {
                UNIT_ASSERT_VALUES_EQUAL(settings.GetFullscanLimit(), 0);
                channels[id] = in.ChannelsSize();
                for (const auto& channel : in.GetChannels()) {
                    upstream.insert(channel.GetSrcTaskId());
                }
            });
            test.Start("ShuffleMode " + mode + " FullscanLimit 0 MaxCachedRows 10 TTL 300");
            UNIT_ASSERT_VALUES_EQUAL_C(upstream.size(), 2, mode);
            UNIT_ASSERT_VALUES_EQUAL_C(channels.size(), mode == "Off" ? 1 : 2, mode);
            for (const auto& [id, count] : channels) {
                UNIT_ASSERT_VALUES_EQUAL_C(count, mode == "Map" ? 1 : 2, mode << " task " << id);
            }

            // Map preserves partition affinity. Off funnels both partitions into one
            // task, while Hash sends equal keys to the same one of two tasks.
            auto query = test.QueryCounters();
            for (ui32 step = 0; step < 4; ++step) {
                WriteTopicMessage(input, "b", step % 2);
                test.WaitOutput("b:three");
                UNIT_ASSERT_VALUES_EQUAL(test.Output.size(), 1);
                test.Output.clear();
                ui64 reads = 0;
                for (const auto& [id, _] : channels) {
                    auto task = query->FindSubgroup("task_id", ToString(id));
                    UNIT_ASSERT(task);
                    auto transform = task->FindSubgroup("input");
                    UNIT_ASSERT(transform);
                    auto source = transform->FindSubgroup("component", "LookupSrc");
                    UNIT_ASSERT(source);
                    auto keys = source->GetCounter("Keys", true)->Val();
                    UNIT_ASSERT(keys <= 1);
                    UNIT_ASSERT_VALUES_EQUAL(source->GetCounter("Reqs", true)->Val(), keys);
                    UNIT_ASSERT_VALUES_EQUAL(source->GetCounter("Fullscans", true)->Val(), 0);
                    reads += keys;
                }
                UNIT_ASSERT_VALUES_EQUAL_C(reads, mode == "Map" && step > 0 ? 2 : 1, mode);
            }
            test.Exec("DROP STREAMING QUERY Enrich");
        }
    }

    Y_UNIT_TEST_F(DisabledLookupFeatures, TStreamingTestFixture) {
        auto& config = SetupAppConfig();
        config.MutableQueryServiceConfig()->SetProgressStatsPeriodMs(0);
        config.MutableTableServiceConfig()->SetEnableDqSourceStreamLookupJoin(true);
        auto& flags = *config.MutableFeatureFlags();
        flags.SetEnableDqSourceStreamLookupJoinLocalLookups(true);
        flags.SetEnableDqSourceStreamLookupJoinShuffleMode(false);
        flags.SetEnableDqSourceStreamLookupJoinFullscan(false);

        const auto input = MakeExternalName("lookupInput");
        const auto output = MakeExternalName("lookupOutput");
        CreateScopedTopic(input);
        CreateScopedTopic(output);
        CreatePqSource("Source");
        ExecQuery("CREATE TABLE SljLookup (k String NOT NULL, v String, PRIMARY KEY (k))");

        auto reject = [&](const TString& options, const TString& issue) {
            ExecQuery(LookupQuery(input, output, options), EStatus::GENERIC_ERROR, issue);
            // The object is registered before startup validates the task graph.
            ExecQuery("DROP STREAMING QUERY Enrich");
        };
        reject("ShuffleMode Map FullscanLimit 0", "EnableDqSourceStreamLookupJoinShuffleMode disabled, but ShuffleMode is Map");
        reject("ShuffleMode Hash FullscanLimit 0", "EnableDqSourceStreamLookupJoinShuffleMode disabled, but ShuffleMode is Hash");
        reject("ShuffleMode Off FullscanLimit 1", "EnableDqSourceStreamLookupJoinFullscan disabled, but FullscanLimit is 1");
        ExecQuery(LookupQuery(input, output, "ShuffleMode Off FullscanLimit 0"));
        ExecQuery("DROP STREAMING QUERY Enrich");
    }

    Y_UNIT_TEST_TWIN_F(OmittedLookupOptions, Fullscan, TStreamingTestFixture) {
        const auto input = MakeExternalName("lookupInput");
        const auto output = MakeExternalName("lookupOutput");
        CreateScopedTopic(input);
        CreateScopedTopic(output);
        TLocalLookup test(*this, input, output, { .Fullscan = Fullscan });

        bool seen = false;
        auto tasks = test.ObserveLookupTasks([&](ui64, const auto&, const auto& settings) {
            seen = true;
            UNIT_ASSERT_VALUES_EQUAL(settings.GetCacheTtlSeconds(), 300);
            UNIT_ASSERT_VALUES_EQUAL(settings.GetCacheLimit(), 1'000'000);
            UNIT_ASSERT_VALUES_EQUAL(settings.GetMaxDelayedRows(), 1'000'000);
            // Disabled scans are explicitly zero. Otherwise the transform
            // uses the cache limit, capped by the local lookup source.
            UNIT_ASSERT_VALUES_EQUAL(settings.HasFullscanLimit(), !Fullscan);
            UNIT_ASSERT_VALUES_EQUAL(settings.GetFullscanLimit(), 0);
        });
        TVector<size_t> limits;
        auto requests = test.Runtime.AddObserver<NYql::NDq::IDqAsyncLookupSource::TEvLookupRequest>([&](auto& ev) {
            limits.push_back(ev->Get()->FullscanLimit);
        });
        test.Start("");
        UNIT_ASSERT(seen);
        WriteTopicMessage(input, "b");
        test.WaitOutput("b:three");
        Sort(limits);
        UNIT_ASSERT_VALUES_EQUAL(limits, Fullscan ? (TVector<size_t>{ 0, 20'000 }) : TVector<size_t>{ 0 });
        test.Exec("DROP STREAMING QUERY Enrich");
    }
}

}   // namespace NKikimr::NKqp
