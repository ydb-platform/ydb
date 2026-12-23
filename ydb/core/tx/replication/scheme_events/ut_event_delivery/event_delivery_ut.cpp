#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/tx/replication/scheme_events/replication_source/replication_source.h>
#include <ydb/core/tx/replication/scheme_events/proto/scheme_events.pb.h>
#include <ydb/core/tx/replication/ut_helpers/test_env.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash_set.h>
#include <util/string/builder.h>

namespace NKikimr::NReplication::NSchemeEvents {

namespace {

using NKikimrReplicationSchemeEvents::TEvent;
using NKikimrReplicationSchemeEvents::TEventBatch;

const TString Database = "/Root";
const TString TopicPath = "/Root/scheme_events";
constexpr TStringBuf PoolName = "pool27";

template <typename TPredicate>
void WaitFor(TPredicate&& predicate, TStringBuf description) {
    const auto deadline = TInstant::Now() + TDuration::Seconds(60);
    while (!predicate()) {
        UNIT_ASSERT_C(TInstant::Now() < deadline, "Timed out waiting for " << description);
        Sleep(TDuration::MilliSeconds(100));
    }
}

NTestHelpers::TFeatureFlags MakeFeatureFlags() {
    NTestHelpers::TFeatureFlags flags;
    flags.FeatureFlags.SetEnableResourcePools(true);
    flags.FeatureFlags.SetEnableSchemeShardTxEventLog(true);
    return flags;
}

bool IsUpsertedWithLimit(const TEvent& event, TStringBuf limit) {
    const auto& properties = event.GetResourcePoolUpserted().GetDescription().GetProperties().GetProperties();
    const auto found = properties.find("concurrent_query_limit");
    return found != properties.end() && found->second == limit;
}

class TSchemeEventsStand {
public:
    TSchemeEventsStand()
        : Env(MakeFeatureFlags())
        , SchemeShardId(Env.GetSchemeshardId(Database))
        , TopicClient(Env.GetDriver())
    {
        const auto created = TopicClient.CreateTopic(
            TopicPath,
            NYdb::NTopic::TCreateTopicSettings().PartitioningSettings(1, 1)).GetValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());

        ReadSession = TopicClient.CreateReadSession(NYdb::NTopic::TReadSessionSettings()
            .WithoutConsumer()
            .AppendTopics(NYdb::NTopic::TTopicReadSettings(TopicPath).AppendPartitionIds(0)));
    }

    ~TSchemeEventsStand() {
        StopReplicationSource();
        ReadSession->Close(TDuration::Seconds(10));
    }

    void StartReplicationSource() {
        auto& runtime = Env.GetRuntime();
        TopicWriterActor = runtime.Register(CreateTopicWriterActor({
            .Database = Database,
            .TopicPath = TopicPath,
            .ProducerId = TStringBuilder() << "schemeshard-" << SchemeShardId,
        }));
        ReplicationSourceActor = runtime.Register(CreateReplicationSource({
            .SchemeCache = std::make_shared<TSchemeCacheClient>(),
            .SchemeShard = std::make_shared<TSchemeShardClient>(SchemeShardId),
            .TopicWriter = std::make_shared<TTopicWriterClient>(TopicWriterActor),
        }));
    }

    void StopReplicationSource() {
        for (auto* actor : {&ReplicationSourceActor, &TopicWriterActor}) {
            if (*actor) {
                Env.SendAsync(*actor, new NActors::TEvents::TEvPoison());
                *actor = {};
            }
        }
    }

    void RestartSchemeShard() {
        const ui64 generation = GetSchemeShardGeneration();
        Env.SendAsync(SchemeShardId, new NActors::TEvents::TEvPoison());
        WaitFor([&] {
            return GetSchemeShardGeneration() > generation;
        }, "a new SchemeShard generation");
    }

    void ExecuteSchemeQuery(const TString& query) {
        NYdb::NTable::TTableClient client(Env.GetDriver());
        const auto status = client.RetryOperationSync([&](NYdb::NTable::TSession session) {
            return session.ExecuteSchemeQuery(query).GetValueSync();
        });
        UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
    }

    template <typename TPredicate>
    void WaitForPoolEvent(TPredicate&& predicate, TStringBuf description) {
        WaitFor([&] {
            ReadNewEvents();
            return AnyOf(PoolEvents, predicate);
        }, description);
    }

    const TVector<TEvent>& GetPoolEvents() const {
        return PoolEvents;
    }

    THashSet<ui64> GetPoolSeqNos() const {
        THashSet<ui64> seqNos;
        for (const auto& event : PoolEvents) {
            seqNos.insert(event.GetSeqNo());
        }
        return seqNos;
    }

private:
    ui64 GetSchemeShardGeneration() {
        auto& runtime = Env.GetRuntime();
        const auto client = runtime.AllocateEdgeActor();
        NTabletPipe::TClientConfig config;
        config.RetryPolicy = NTabletPipe::TClientRetryPolicy::WithRetries();
        runtime.Register(NTabletPipe::CreateClient(client, SchemeShardId, config));
        return runtime.GrabEdgeEvent<TEvTabletPipe::TEvClientConnected>(client)->Get()->Generation;
    }

    void ReadNewEvents() {
        while (auto event = ReadSession->GetEvent()) {
            if (auto* start = std::get_if<NYdb::NTopic::TReadSessionEvent::TStartPartitionSessionEvent>(&*event)) {
                start->Confirm(0);
            } else if (auto* data = std::get_if<NYdb::NTopic::TReadSessionEvent::TDataReceivedEvent>(&*event)) {
                for (const auto& message : data->GetMessages()) {
                    CollectPoolEvents(TString(message.GetData()));
                }
            } else if (auto* closed = std::get_if<NYdb::NTopic::TSessionClosedEvent>(&*event)) {
                UNIT_FAIL(closed->DebugString());
            }
        }
    }

    void CollectPoolEvents(const TString& message) {
        TEventBatch batch;
        UNIT_ASSERT(batch.ParseFromString(message));
        for (const auto& event : batch.GetEvents()) {
            if (TStringBuf(event.GetEntity().GetPath()).EndsWith(PoolName)) {
                PoolEvents.push_back(event);
            }
        }
    }

    NTestHelpers::TEnv<> Env;
    const ui64 SchemeShardId;
    NYdb::NTopic::TTopicClient TopicClient;
    std::shared_ptr<NYdb::NTopic::IReadSession> ReadSession;
    NActors::TActorId TopicWriterActor;
    NActors::TActorId ReplicationSourceActor;
    TVector<TEvent> PoolEvents;
};

}

Y_UNIT_TEST_SUITE(TSchemeEventDeliveryTest) {
    Y_UNIT_TEST(ShouldDeliverUpsertedWhenResourcePoolIsCreated) {
        // given
        TSchemeEventsStand stand;
        stand.StartReplicationSource();

        // when
        stand.ExecuteSchemeQuery("CREATE RESOURCE POOL pool27 WITH (CONCURRENT_QUERY_LIMIT = 5)");

        // then
        stand.WaitForPoolEvent([](const TEvent& event) {
            return IsUpsertedWithLimit(event, "5");
        }, "the created pool");
        UNIT_ASSERT(!stand.GetPoolEvents().front().GetOwner().empty());
    }

    Y_UNIT_TEST(ShouldDeliverNewLimitWhenResourcePoolIsAltered) {
        // given
        TSchemeEventsStand stand;
        stand.StartReplicationSource();
        stand.ExecuteSchemeQuery("CREATE RESOURCE POOL pool27 WITH (CONCURRENT_QUERY_LIMIT = 5)");

        // when
        stand.ExecuteSchemeQuery("ALTER RESOURCE POOL pool27 SET (CONCURRENT_QUERY_LIMIT = 2)");

        // then
        stand.WaitForPoolEvent([](const TEvent& event) {
            return IsUpsertedWithLimit(event, "2");
        }, "the altered pool");
    }

    Y_UNIT_TEST(ShouldDeliverDroppedWhenResourcePoolIsDropped) {
        // given
        TSchemeEventsStand stand;
        stand.StartReplicationSource();
        stand.ExecuteSchemeQuery("CREATE RESOURCE POOL pool27 WITH (CONCURRENT_QUERY_LIMIT = 5)");

        // when
        stand.ExecuteSchemeQuery("DROP RESOURCE POOL pool27");

        // then
        stand.WaitForPoolEvent([](const TEvent& event) {
            return event.HasResourcePoolDropped();
        }, "the dropped pool");
        UNIT_ASSERT(stand.GetPoolEvents().back().HasResourcePoolDropped());
    }

    Y_UNIT_TEST(ShouldDeliverEveryChangeOnceWhenReplicationSourceIsRestarted) {
        // given
        TSchemeEventsStand stand;
        stand.StartReplicationSource();
        stand.ExecuteSchemeQuery("CREATE RESOURCE POOL pool27 WITH (CONCURRENT_QUERY_LIMIT = 5)");
        stand.WaitForPoolEvent([](const TEvent& event) {
            return IsUpsertedWithLimit(event, "5");
        }, "the created pool");
        stand.StopReplicationSource();
        stand.ExecuteSchemeQuery("ALTER RESOURCE POOL pool27 SET (CONCURRENT_QUERY_LIMIT = 2)");

        // when
        stand.StartReplicationSource();

        // then
        stand.WaitForPoolEvent([](const TEvent& event) {
            return IsUpsertedWithLimit(event, "2");
        }, "the pool altered while the sender was down");
        UNIT_ASSERT_VALUES_EQUAL(stand.GetPoolEvents().size(), 2u);
        UNIT_ASSERT_LT(stand.GetPoolEvents()[0].GetSeqNo(), stand.GetPoolEvents()[1].GetSeqNo());
    }

    Y_UNIT_TEST(ShouldDeliverChangeWhenSchemeShardIsRestarted) {
        // given
        TSchemeEventsStand stand;
        stand.StartReplicationSource();
        stand.ExecuteSchemeQuery("CREATE RESOURCE POOL pool27 WITH (CONCURRENT_QUERY_LIMIT = 5)");
        stand.WaitForPoolEvent([](const TEvent& event) {
            return IsUpsertedWithLimit(event, "5");
        }, "the created pool");

        // when
        stand.RestartSchemeShard();
        stand.ExecuteSchemeQuery("ALTER RESOURCE POOL pool27 SET (CONCURRENT_QUERY_LIMIT = 2)");

        // then
        stand.WaitForPoolEvent([](const TEvent& event) {
            return IsUpsertedWithLimit(event, "2");
        }, "the pool altered after the SchemeShard restart");
        UNIT_ASSERT_VALUES_EQUAL(stand.GetPoolSeqNos().size(), stand.GetPoolEvents().size());
    }
}

}
