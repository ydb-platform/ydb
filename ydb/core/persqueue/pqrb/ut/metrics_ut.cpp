#include <ydb/core/base/counters.h>
#include <ydb/core/persqueue/common/percentiles.h>
#include <ydb/core/persqueue/pqrb/read_balancer.h>
#include <ydb/core/persqueue/public/constants.h>
#include <ydb/core/persqueue/pqrb/read_balancer__metrics.h>
#include <ydb/core/persqueue/pqrb/read_balancer__sqs_metrics.h>
#include <ydb/core/protos/counters_pq.pb.h>
#include <ydb/core/protos/pqconfig.pb.h>
#include <ydb/core/tablet/tablet_counters_protobuf.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/basics/runtime.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/testlib/helpers.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/hash.h>

#include <functional>
#include <optional>

namespace NKikimr::NPQ {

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

// Partition 0 reports round * 100 bytes, round * 2 of commit lag, and round * 3 of METRIC_MESSAGE_COUNT (the queue MessagesCount).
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
    auto* mlpCounters = counters->AddMLPConsumerCounters();
    mlpCounters->SetConsumer("ydb-sqs-consumer");
    for (int i = 0; i <= EMLPConsumerLabeledCounters::METRIC_MESSAGE_COUNT; ++i) {
        mlpCounters->AddCountersValues(i == EMLPConsumerLabeledCounters::METRIC_MESSAGE_COUNT ? round * 3 : 0);
    }
    return status;
}

// The SQS consumer of the partition reports `count` as its cumulative purged, moved to DLQ and reside duration (+Inf bucket) values.
NKikimrPQ::TStatusResponse_TPartResult MakeSqsMlpPartitionStatus(ui32 partition, ui64 count) {
    NKikimrPQ::TStatusResponse_TPartResult status;
    status.SetPartition(partition);
    auto* consumer = status.MutableAggregatedCounters()->AddMLPConsumerCounters();
    consumer->SetConsumer("ydb-sqs-consumer");
    for (size_t i = 0; i < NAux::GetLabeledCounterOpts<EMLPConsumerLabeledCounters_descriptor>()->Size; ++i) {
        consumer->AddCountersValues(i == METRIC_PURGED_COUNT ? count : 0);
    }
    for (size_t i = 0; i <= MLP_LOCKS_BOUNDS.size(); ++i) {
        consumer->AddMessageLocksValues(0);
    }
    for (size_t i = 0; i <= SLOW_LATENCY_BOUNDS.size(); ++i) {
        consumer->AddMessageLockingDurationValues(0);
        consumer->AddWaitingLockingDurationValues(i == SLOW_LATENCY_BOUNDS.size() ? count : 0);
    }
    consumer->SetDeletedByMovedToDLQ(count);
    return status;
}

// The partition reports an empty entry for an MLP consumer that has not sent its state yet.
NKikimrPQ::TStatusResponse_TPartResult MakeSqsUnreportedPartitionStatus(ui32 partition) {
    NKikimrPQ::TStatusResponse_TPartResult status;
    status.SetPartition(partition);
    status.MutableAggregatedCounters()->AddMLPConsumerCounters();
    return status;
}

ui64 HistogramTotal(const NMonitoring::THistogramPtr& histogram) {
    const auto snapshot = histogram->Snapshot();
    ui64 total = 0;
    for (ui32 i = 0; i < snapshot->Count(); ++i) {
        total += snapshot->Value(i);
    }
    return total;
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
                UNIT_ASSERT_VALUES_EQUAL(exported.Counters.at("MessagesCount"), round * 3);
                UNIT_ASSERT(exported.Counters.at("SendMessage_Count") > 0);
                UNIT_ASSERT(exported.Histograms > 0);
            }
        }
    }));
    auto done = runtime.GrabEdgeEvent<TEvents::TEvWakeup>(edge, TDuration::Seconds(5));
    UNIT_ASSERT(done);
}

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
            UNIT_ASSERT_VALUES_EQUAL(messagesCount->Val(), 7 + round * 3);
        }

        config.SetMetricsLevel(METRICS_LEVEL_DISABLED);
        handler.UpdateConfig(config, database, topicPath, ctx);
        UNIT_ASSERT_VALUES_EQUAL(messagesCount->Val(), 7);
    }));
    auto done = runtime.GrabEdgeEvent<TEvents::TEvWakeup>(edge, TDuration::Seconds(5));
    UNIT_ASSERT(done);
}

Y_UNIT_TEST(SqsQueuesInFolder) {
    NActors::TTestBasicRuntime runtime(1, false);
    runtime.Initialize(TAppPrepare().Unwrap());
    runtime.GetAppData().Counters = new NMonitoring::TDynamicCounters();
    const auto edge = runtime.AllocateEdgeActor();
    runtime.Register(new TRunMetricsTest(edge, [&](const TActorContext& ctx) {
        const auto queuesCount = [&](const TString& folder) {
            return GetServiceCounters(AppData(ctx)->Counters, "ymq_public")->GetSubgroup("cloud", "account")->GetSubgroup("folder", folder)->GetExpiringNamedCounter("name", "queue.total_count", false);
        };
        const auto folder1 = queuesCount("folder1");
        const auto folder2 = queuesCount("folder2");

        TDatabaseInfo database;
        database.DatabasePath = "/Root";
        const auto makeConfig = [](const TString& folder, const TString& queue) {
            NKikimrPQ::TPQTabletConfig config = MakeSqsTopicConfig();
            config.SetSqsFolderId(folder);
            config.SetSqsQueueName(queue);
            return config;
        };

        TTopicMetricsHandler handler1;
        handler1.Initialize(makeConfig("folder1", "queue1"), database, "/Root/topic1", ctx);
        UNIT_ASSERT_VALUES_EQUAL(folder1->Val(), 1);
        {
            TTopicMetricsHandler handler2;
            handler2.Initialize(makeConfig("folder1", "queue2"), database, "/Root/topic2", ctx);
            UNIT_ASSERT_VALUES_EQUAL(folder1->Val(), 2);

            // a config update does not count the queue twice
            handler2.UpdateConfig(makeConfig("folder1", "queue2"), database, "/Root/topic2", ctx);
            UNIT_ASSERT_VALUES_EQUAL(folder1->Val(), 2);
            UNIT_ASSERT_VALUES_EQUAL(folder2->Val(), 0);
        }
        UNIT_ASSERT_VALUES_EQUAL(folder1->Val(), 1);
    }));
    auto done = runtime.GrabEdgeEvent<TEvents::TEvWakeup>(edge, TDuration::Seconds(5));
    UNIT_ASSERT(done);
}

Y_UNIT_TEST(SqsCumulativeMetricsAddOnlyPartitionGrowth) {
    NActors::TTestBasicRuntime runtime(1, false);
    runtime.Initialize(TAppPrepare().Unwrap());
    runtime.GetAppData().Counters = new NMonitoring::TDynamicCounters();
    const auto edge = runtime.AllocateEdgeActor();
    runtime.Register(new TRunMetricsTest(edge, [&](const TActorContext& ctx) {
        // The YMQ queue leader adds the messages it serves from tables to the same sensors.
        const auto queue = GetServiceCounters(AppData(ctx)->Counters, "sqs")->GetSubgroup("subsystem", "core")->GetSubgroup("user", "account")->GetSubgroup("queue", "queue");
        const auto movedToDlq = queue->GetExpiringNamedCounter("sensor", "MessagesMovedToDLQ", true);
        const auto purged = queue->GetExpiringNamedCounter("sensor", "MessagesPurged", true);
        const auto reside = queue->GetExpiringNamedHistogram("sensor", "MessageReside_Duration", NMonitoring::ExplicitHistogram(SLOW_LATENCY_BOUNDS));
        *movedToDlq += 5;
        *purged += 5;
        reside->Collect(SLOW_LATENCY_BOUNDS[0], 5);

        TDatabaseInfo database;
        database.DatabasePath = "/Root";
        TTopicMetricsHandler handler;
        handler.Initialize(MakeSqsTopicConfig(), database, "/Root/topic", ctx);
        const auto round = [&](std::initializer_list<std::pair<ui32, ui64>> partitions, i64 expected) {
            for (const auto& [partition, count] : partitions) {
                handler.Handle(MakeSqsMlpPartitionStatus(partition, count));
            }
            handler.UpdateMetrics();
            UNIT_ASSERT_VALUES_EQUAL(movedToDlq->Val(), expected);
            UNIT_ASSERT_VALUES_EQUAL(purged->Val(), expected);
            UNIT_ASSERT_VALUES_EQUAL(HistogramTotal(reside), expected);
        };
        round({{0, 40}, {1, 60}}, 5);
        // A stats wakeup flushes the round before partition 1 replies, then the late reply arrives alone.
        round({{0, 40}}, 5);
        round({{1, 60}}, 5);
        round({{0, 40}, {1, 60}}, 5);
        round({{0, 50}, {1, 60}}, 15);
        // Partition 1 restarted and counts from zero.
        round({{1, 4}}, 19);
    }));
    auto done = runtime.GrabEdgeEvent<TEvents::TEvWakeup>(edge, TDuration::Seconds(5));
    UNIT_ASSERT(done);
}

Y_UNIT_TEST(SqsCumulativeMetricsCountFirstConsumerReportOfSeenPartition) {
    NActors::TTestBasicRuntime runtime(1, false);
    runtime.Initialize(TAppPrepare().Unwrap());
    runtime.GetAppData().Counters = new NMonitoring::TDynamicCounters();
    const auto edge = runtime.AllocateEdgeActor();
    runtime.Register(new TRunMetricsTest(edge, [&](const TActorContext& ctx) {
        const auto queue = GetServiceCounters(AppData(ctx)->Counters, "sqs")->GetSubgroup("subsystem", "core")->GetSubgroup("user", "account")->GetSubgroup("queue", "queue");
        const auto movedToDlq = queue->GetExpiringNamedCounter("sensor", "MessagesMovedToDLQ", true);
        const auto reside = queue->GetExpiringNamedHistogram("sensor", "MessageReside_Duration", NMonitoring::ExplicitHistogram(SLOW_LATENCY_BOUNDS));

        TDatabaseInfo database;
        database.DatabasePath = "/Root";
        TTopicMetricsHandler handler;
        handler.Initialize(MakeSqsTopicConfig(), database, "/Root/topic", ctx);
        const auto round = [&](NKikimrPQ::TStatusResponse_TPartResult status, i64 expected) {
            handler.Handle(std::move(status));
            handler.UpdateMetrics();
            UNIT_ASSERT_VALUES_EQUAL(movedToDlq->Val(), expected);
            UNIT_ASSERT_VALUES_EQUAL(HistogramTotal(reside), expected);
        };
        round(MakeSqsUnreportedPartitionStatus(0), 0);
        round(MakeSqsMlpPartitionStatus(0, 3), 3);
        // The partition restarted: its consumer has not reported yet, so the known values stay the baseline.
        round(MakeSqsUnreportedPartitionStatus(0), 3);
        round(MakeSqsMlpPartitionStatus(0, 5), 5);
    }));
    auto done = runtime.GrabEdgeEvent<TEvents::TEvWakeup>(edge, TDuration::Seconds(5));
    UNIT_ASSERT(done);
}

Y_UNIT_TEST(SqsCumulativeMetricsSurviveConfigUpdate) {
    NActors::TTestBasicRuntime runtime(1, false);
    runtime.Initialize(TAppPrepare().Unwrap());
    runtime.GetAppData().Counters = new NMonitoring::TDynamicCounters();
    const auto edge = runtime.AllocateEdgeActor();
    runtime.Register(new TRunMetricsTest(edge, [&](const TActorContext& ctx) {
        const auto movedToDlq = [&](const TString& queueName) {
            return GetServiceCounters(AppData(ctx)->Counters, "sqs")->GetSubgroup("subsystem", "core")->GetSubgroup("user", "account")->GetSubgroup("queue", queueName)->GetExpiringNamedCounter("sensor", "MessagesMovedToDLQ", true);
        };
        const auto queueCounter = movedToDlq("queue");
        const auto renamedCounter = movedToDlq("renamed");

        TDatabaseInfo database;
        database.DatabasePath = "/Root";
        const TString topicPath = "/Root/topic";
        auto config = MakeSqsTopicConfig();
        TTopicMetricsHandler handler;
        handler.Initialize(config, database, topicPath, ctx);
        const auto round = [&](ui64 count) {
            handler.Handle(MakeSqsMlpPartitionStatus(0, count));
            handler.UpdateMetrics();
        };
        round(40);
        config.AddConsumers()->SetName("other");
        handler.UpdateConfig(config, database, topicPath, ctx);
        round(50);
        UNIT_ASSERT_VALUES_EQUAL(queueCounter->Val(), 10);

        config.SetSqsQueueName("renamed");
        handler.UpdateConfig(config, database, topicPath, ctx);
        round(60);
        round(70);
        UNIT_ASSERT_VALUES_EQUAL(queueCounter->Val(), 10);
        UNIT_ASSERT_VALUES_EQUAL(renamedCounter->Val(), 10);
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
