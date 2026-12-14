<<<<<<< HEAD
=======
#include <ydb/core/base/counters.h>
#include <ydb/core/persqueue/common/percentiles.h>
#include <ydb/core/persqueue/pqrb/read_balancer.h>
#include <ydb/core/persqueue/public/constants.h>
>>>>>>> 0d1e5a6a0ab (Use inc/dec operation to avoid counters overwrite from YMQ and MLP  (#62538))
#include <ydb/core/persqueue/pqrb/read_balancer__metrics.h>
#include <ydb/core/persqueue/pqrb/read_balancer__sqs_metrics.h>
#include <ydb/core/protos/pqconfig.pb.h>
<<<<<<< HEAD
=======
#include <ydb/core/tablet/tablet_counters_protobuf.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/basics/runtime.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/testlib/helpers.h>
>>>>>>> 0d1e5a6a0ab (Use inc/dec operation to avoid counters overwrite from YMQ and MLP  (#62538))

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NPQ {

<<<<<<< HEAD
Y_UNIT_TEST_SUITE(TPqrbMetrics) {

=======
namespace {

class TRunMetricsTest : public TActorBootstrapped<TRunMetricsTest> {
public:
    TRunMetricsTest(TActorId edge, std::function<void(const TActorContext&)> test)
        : Edge(edge)
        , Test(std::move(test))
    {}

    void Bootstrap() {
        Test(ActorContext());
        Send(Edge, new TEvents::TEvWakeup());
        PassAway();
    }

private:
    TActorId Edge;
    std::function<void(const TActorContext&)> Test;
};

struct TExportedMetrics : NMonitoring::ICountableConsumer {
    THashMap<TString, ui64> Counters;
    size_t Histograms = 0;

    void OnCounter(const TString&, const TString& name, const NMonitoring::TCounterForPtr* counter) override {
        Counters[name] = counter->Val();
    }

    void OnHistogram(const TString&, const TString&, NMonitoring::IHistogramSnapshotPtr, bool) override {
        ++Histograms;
    }

    void OnGroupBegin(const TString&, const TString&, const NMonitoring::TDynamicCounters*) override {}
    void OnGroupEnd(const TString&, const TString&, const NMonitoring::TDynamicCounters*) override {}
};

NKikimrPQ::TPQTabletConfig MakeSqsTopicConfig() {
    NKikimrPQ::TPQTabletConfig config;
    config.SetEnableCompactification(true);
    config.SetSqsExportMetrics(true);
    config.SetSqsAccountName("account");
    config.SetSqsQueueName("queue");
    config.AddAllPartitions()->SetPartitionId(0);
    auto* consumer = config.AddConsumers();
    consumer->SetName("ydb-sqs-consumer");
    consumer->SetType(NKikimrPQ::TPQTabletConfig::CONSUMER_TYPE_MLP);
    return config;
}

// Partition 0 reports round * 100 bytes and round * 2 messages of the SQS consumer commit lag (the queue MessagesCount).
NKikimrPQ::TStatusResponse_TPartResult MakeSqsPartitionStatus(ui64 round) {
    NKikimrPQ::TStatusResponse_TPartResult status;
    status.SetPartition(0);
    status.SetPartitionSize(round * 100);
    status.SetUsedReserveSize(round * 10);
    status.SetAvgWriteSpeedPerSec(round);
    auto* counters = status.MutableAggregatedCounters();
    for (int i = 0; i <= METRIC_TOTAL_PART_SIZE; ++i) {
        counters->AddValues(i == METRIC_TOTAL_PART_SIZE ? round * 100 : 0);
    }
    auto* consumerCounters = counters->AddConsumerAggregatedCounters();
    consumerCounters->SetConsumer("ydb-sqs-consumer");
    for (int i = 0; i <= METRIC_TOTAL_COMMIT_MESSAGE_LAG; ++i) {
        consumerCounters->AddValues(i == METRIC_TOTAL_COMMIT_MESSAGE_LAG ? round * 2 : 0);
    }
    return status;
}

} // namespace

Y_UNIT_TEST_SUITE(TPqrbMetrics) {

Y_UNIT_TEST_TWIN(DisableMonitoringMetrics, initiallyDisabled) {
    NActors::TTestBasicRuntime runtime(1, false);
    runtime.Initialize(TAppPrepare().Unwrap());
    runtime.GetAppData().Counters = new NMonitoring::TDynamicCounters();
    const auto edge = runtime.AllocateEdgeActor();
    runtime.Register(new TRunMetricsTest(edge, [&](const TActorContext& ctx) {
        auto root = AppData(ctx)->Counters;
        auto exportMetrics = [&] {
            TExportedMetrics exported;
            // GetServiceCounters also registers utils/CounterLookups, which is not a topic metric.
            for (const auto* service : {"topics", "topics_serverless", "sqs", "ymq_public"}) {
                if (auto group = root->FindSubgroup("counters", service)) {
                    group->Accept("counters", service, exported);
                }
            }
            return exported;
        };
        TDatabaseInfo database;
        database.DatabasePath = "/Root";
        const TString topicPath = "/Root/topic";
        NKikimrPQ::TPQTabletConfig config = MakeSqsTopicConfig();
        UNIT_ASSERT(!config.HasMetricsLevel());
        if (initiallyDisabled) {
            config.SetMetricsLevel(METRICS_LEVEL_DISABLED);
        }

        TTopicMetricsHandler handler;
        // Config is loaded before SchemeCache provides the database path and labels.
        database.DatabasePath.clear();
        handler.UpdateConfig(config, database, topicPath, ctx);
        UNIT_ASSERT(!root->FindSubgroup("counters", "topics"));
        UNIT_ASSERT(!root->FindSubgroup("counters", "topics_serverless"));

        database.DatabasePath = "/Root";
        handler.Initialize(config, database, topicPath, ctx);
        const auto initial = exportMetrics();
        UNIT_ASSERT_VALUES_EQUAL(initial.Counters.empty(), initiallyDisabled);
        UNIT_ASSERT_VALUES_EQUAL(initial.Histograms == 0, initiallyDisabled);

        ui64 round = 0;
        const std::optional<ui32> levels[] = {
            initiallyDisabled ? std::optional<ui32>(METRICS_LEVEL_DISABLED) : std::nullopt,
            METRICS_LEVEL_OBJECT, METRICS_LEVEL_DISABLED, METRICS_LEVEL_DISABLED,
            std::nullopt, METRICS_LEVEL_DISABLED, METRICS_LEVEL_DETAILED, METRICS_LEVEL_DATABASE
        };
        for (const auto level : levels) {
            ++round;
            const bool disabled = level.has_value() && *level == METRICS_LEVEL_DISABLED;
            if (level) {
                config.SetMetricsLevel(*level);
            } else {
                config.ClearMetricsLevel();
            }
            handler.UpdateConfig(config, database, topicPath, ctx);
            handler.Handle(MakeSqsPartitionStatus(round));
            handler.UpdateMetrics();

            NKikimrPQ::TEvTopicSqsActionMetrics action;
            action.MutableSendMessage()->SetSendMessageCount(1);
            handler.AddSqsActionMetrics(action);

            // Statistics used by SchemeShard must advance even when nothing is exported.
            UNIT_ASSERT_VALUES_EQUAL(handler.GetTopicMetrics().TotalDataSize, round * 100);
            UNIT_ASSERT_VALUES_EQUAL(handler.GetTopicMetrics().TotalUsedReserveSize, round * 10);
            UNIT_ASSERT_VALUES_EQUAL(handler.GetTopicMetrics().TotalAvgWriteSpeedPerSec, round);
            UNIT_ASSERT_VALUES_EQUAL(handler.GetPartitionMetrics().at(0).DataSize, round * 100);
            UNIT_ASSERT_VALUES_EQUAL(handler.GetPartitionMetrics().at(0).UsedReserveSize, round * 10);

            // Accept uses the same traversal (including expiration) as monitoring encoders.
            const auto exported = exportMetrics();
            if (disabled) {
                UNIT_ASSERT_C(exported.Counters.empty(), "Disabled metrics are still exported");
                UNIT_ASSERT_VALUES_EQUAL(exported.Histograms, 0);
            } else {
                UNIT_ASSERT_VALUES_EQUAL(exported.Counters.at("topic.storage_bytes"), round * 100);
                UNIT_ASSERT_VALUES_EQUAL(exported.Counters.at("topic.committed_lag_messages"), round * 2);
                UNIT_ASSERT_VALUES_EQUAL(exported.Counters.at("topic.partition.active_count"), 1);
                UNIT_ASSERT_VALUES_EQUAL(exported.Counters.at("MessagesCount"), round * 2);
                UNIT_ASSERT(exported.Counters.at("SendMessage_Count") > 0);
                UNIT_ASSERT(exported.Histograms > 0);
            }
        }
    }));
    auto done = runtime.GrabEdgeEvent<TEvents::TEvWakeup>(edge, TDuration::Seconds(5));
    UNIT_ASSERT(done);
}

>>>>>>> 0d1e5a6a0ab (Use inc/dec operation to avoid counters overwrite from YMQ and MLP  (#62538))
Y_UNIT_TEST(SqsMetricsApplicableRequiresExportFlagAndQueueName) {
    NKikimrPQ::TPQTabletConfig config;
    UNIT_ASSERT(!TTopicSqsMetricsHandler::IsApplicable(config));

    config.SetSqsExportMetrics(true);
    UNIT_ASSERT(!TTopicSqsMetricsHandler::IsApplicable(config));

    config.SetSqsQueueName("q");
    UNIT_ASSERT(TTopicSqsMetricsHandler::IsApplicable(config));

    config.SetSqsExportMetrics(false);
    UNIT_ASSERT(!TTopicSqsMetricsHandler::IsApplicable(config));
}

Y_UNIT_TEST_TWIN(SqsGaugeKeepsQueueLeaderContribution, cloud) {
    NActors::TTestBasicRuntime runtime(1, false);
    runtime.Initialize(TAppPrepare().Unwrap());
    runtime.GetAppData().Counters = new NMonitoring::TDynamicCounters();
    const auto edge = runtime.AllocateEdgeActor();
    runtime.Register(new TRunMetricsTest(edge, [&](const TActorContext& ctx) {
        // The YMQ queue leader writes the messages it still keeps in tables to the same sensor.
        const auto messagesCount = cloud
            ? GetServiceCounters(AppData(ctx)->Counters, "ymq_public")->GetSubgroup("cloud", "account")->GetSubgroup("folder", "folder")->GetSubgroup("queue", "queue")->GetExpiringNamedCounter("name", "queue.messages.stored_count", false)
            : GetServiceCounters(AppData(ctx)->Counters, "sqs")->GetSubgroup("subsystem", "core")->GetSubgroup("user", "account")->GetSubgroup("queue", "queue")->GetExpiringNamedCounter("sensor", "MessagesCount", false);
        *messagesCount += 7;

        TDatabaseInfo database;
        database.DatabasePath = "/Root";
        const TString topicPath = "/Root/topic";
        NKikimrPQ::TPQTabletConfig config = MakeSqsTopicConfig();
        if (cloud) {
            config.SetSqsFolderId("folder");
        }
        TTopicMetricsHandler handler;
        handler.Initialize(config, database, topicPath, ctx);
        for (const ui64 round : {3, 1}) {
            handler.Handle(MakeSqsPartitionStatus(round));
            handler.UpdateMetrics();
            UNIT_ASSERT_VALUES_EQUAL(messagesCount->Val(), 7 + round * 2);
        }

        config.SetMetricsLevel(METRICS_LEVEL_DISABLED);
        handler.UpdateConfig(config, database, topicPath, ctx);
        UNIT_ASSERT_VALUES_EQUAL(messagesCount->Val(), 7);
    }));
    auto done = runtime.GrabEdgeEvent<TEvents::TEvWakeup>(edge, TDuration::Seconds(5));
    UNIT_ASSERT(done);
}

Y_UNIT_TEST(SqsHistogramKeepsQueueLeaderSamples) {
    NActors::TTestBasicRuntime runtime(1, false);
    runtime.Initialize(TAppPrepare().Unwrap());
    runtime.GetAppData().Counters = new NMonitoring::TDynamicCounters();
    const auto edge = runtime.AllocateEdgeActor();
    runtime.Register(new TRunMetricsTest(edge, [&](const TActorContext& ctx) {
        // The YMQ queue leader collects the messages it serves from tables into the same histogram.
        const auto reside = GetServiceCounters(AppData(ctx)->Counters, "sqs")->GetSubgroup("subsystem", "core")->GetSubgroup("user", "account")->GetSubgroup("queue", "queue")->GetExpiringNamedHistogram("sensor", "MessageReside_Duration", NMonitoring::ExplicitHistogram(SLOW_LATENCY_BOUNDS));
        reside->Collect(SLOW_LATENCY_BOUNDS[0], 3);
        const auto total = [&] {
            const auto snapshot = reside->Snapshot();
            ui64 sum = 0;
            for (ui32 i = 0; i < snapshot->Count(); ++i) {
                sum += snapshot->Value(i);
            }
            return sum;
        };

        TTopicSqsMetricsHandler handler(MakeSqsTopicConfig(), ctx);
        const TTabletLabeledCountersBase empty;
        const TVector<ui64> lockAttempts(MLP_LOCKS_BOUNDS.size() + 1, 0);
        const TVector<ui64> lockingDuration(SLOW_LATENCY_BOUNDS.size() + 1, 0);
        TVector<ui64> topicReside(SLOW_LATENCY_BOUNDS.size() + 1, 0);
        // The first update of a restarted read balancer only sets the baseline; a partition restart drops the sum.
        for (const auto [topicCount, expectedTotal] : {std::pair<ui64, ui64>{10, 3}, {14, 7}, {2, 7}, {5, 10}}) {
            topicReside.back() = topicCount;
            handler.Update(empty, empty, lockAttempts, lockingDuration, topicReside, 0);
            UNIT_ASSERT_VALUES_EQUAL(total(), expectedTotal);
        }
    }));
    auto done = runtime.GrabEdgeEvent<TEvents::TEvWakeup>(edge, TDuration::Seconds(5));
    UNIT_ASSERT(done);
}

Y_UNIT_TEST(SqsDerivativeAddsOnlyTopicGrowth) {
    NActors::TTestBasicRuntime runtime(1, false);
    runtime.Initialize(TAppPrepare().Unwrap());
    runtime.GetAppData().Counters = new NMonitoring::TDynamicCounters();
    const auto edge = runtime.AllocateEdgeActor();
    runtime.Register(new TRunMetricsTest(edge, [&](const TActorContext& ctx) {
        // The YMQ queue leader adds the messages it moves and purges from tables to the same sensors.
        const auto queue = GetServiceCounters(AppData(ctx)->Counters, "sqs")->GetSubgroup("subsystem", "core")->GetSubgroup("user", "account")->GetSubgroup("queue", "queue");
        const auto movedToDlq = queue->GetExpiringNamedCounter("sensor", "MessagesMovedToDLQ", true);
        const auto purged = queue->GetExpiringNamedCounter("sensor", "MessagesPurged", true);
        *movedToDlq += 5;
        *purged += 5;

        const TTabletLabeledCountersBase empty;
        const TVector<ui64> lockAttempts(MLP_LOCKS_BOUNDS.size() + 1, 0);
        const TVector<ui64> durations(SLOW_LATENCY_BOUNDS.size() + 1, 0);
        const auto update = [&](TTopicSqsMetricsHandler& handler, ui64 topicCount, i64 expected) {
            TTabletLabeledCountersBase mlpConsumerCounters(CreateProtobufTabletLabeledCounters<EMLPConsumerLabeledCounters_descriptor>());
            mlpConsumerCounters.GetCounters()[METRIC_PURGED_COUNT].Set(topicCount);
            handler.Update(empty, mlpConsumerCounters, lockAttempts, durations, durations, topicCount);
            UNIT_ASSERT_VALUES_EQUAL(movedToDlq->Val(), expected);
            UNIT_ASSERT_VALUES_EQUAL(purged->Val(), expected);
        };
        {
            TTopicSqsMetricsHandler handler(MakeSqsTopicConfig(), ctx);
            update(handler, 100, 5);
            update(handler, 110, 15);
        }
        TTopicSqsMetricsHandler restarted(MakeSqsTopicConfig(), ctx);
        update(restarted, 120, 15);
        update(restarted, 15, 15);
        update(restarted, 25, 25);
    }));
    auto done = runtime.GrabEdgeEvent<TEvents::TEvWakeup>(edge, TDuration::Seconds(5));
    UNIT_ASSERT(done);
}

Y_UNIT_TEST(InitializePartitionsAggregatesTopicMetrics) {
    TTopicMetricsHandler handler;
    handler.InitializePartitions(0, 10, 1);
    handler.InitializePartitions(1, 25, 4);

    UNIT_ASSERT_VALUES_EQUAL(handler.GetTopicMetrics().TotalDataSize, 35u);
    UNIT_ASSERT_VALUES_EQUAL(handler.GetTopicMetrics().TotalUsedReserveSize, 5u);
    UNIT_ASSERT_VALUES_EQUAL(handler.GetPartitionMetrics().size(), 2u);
    UNIT_ASSERT_VALUES_EQUAL(handler.GetPartitionMetrics().at(1).DataSize, 25u);
}

} // Y_UNIT_TEST_SUITE(TPqrbMetrics)

} // namespace NKikimr::NPQ
