#include "tablet_counters.h"
#include "tablet_counters_protobuf.h"
#include "private/aggregated_tablet_counters.h"

#include <ydb/core/protos/counters_blob_depot.pb.h>
#include <ydb/core/protos/counters_bs_controller.pb.h>
#include <ydb/core/protos/counters_cms.pb.h>
#include <ydb/core/protos/counters_columnshard.pb.h>
#include <ydb/core/protos/counters_coordinator.pb.h>
#include <ydb/core/protos/counters_datashard.pb.h>
#include <ydb/core/protos/counters_hive.pb.h>
#include <ydb/core/protos/counters_replication.pb.h>
#include <ydb/core/protos/counters_schemeshard.pb.h>
#include <ydb/core/protos/counters_statistics_aggregator.pb.h>
#include <ydb/core/protos/counters_tx_proxy.pb.h>
#include <ydb/core/protos/sys_view.pb.h>
#include <ydb/core/tablet_flat/flat_executor_counters.h>

#include <google/protobuf/descriptor.pb.h>
#include <library/cpp/monlib/consumers/collecting_consumer.h>
#include <library/cpp/monlib/dynamic_counters/encode.h>
#include <library/cpp/monlib/encode/spack/spack_v1.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/xrange.h>
#include <util/stream/str.h>

namespace NKikimr {

Y_UNIT_TEST_SUITE(TTabletCountersPercentile) {

    static void CheckValues(const TTabletPercentileCounter& counter, const std::vector<ui64>& gold) {
        UNIT_ASSERT_VALUES_EQUAL(counter.GetRangeCount(), gold.size());

        std::vector<ui64> values;
        values.reserve(gold.size());
        for (auto i: xrange(gold.size())) {
            values.push_back(counter.GetRangeValue(i));
        }

        UNIT_ASSERT_VALUES_EQUAL(values, gold);
    }

    static void CheckRanges(
        const TTabletPercentileCounter& counter,
        const std::vector<TTabletPercentileCounter::TRangeDef>& gold)
    {
        UNIT_ASSERT_VALUES_EQUAL(counter.GetRangeCount(), gold.size());
        for (auto i: xrange(gold.size())) {
            const auto bound = counter.GetRangeBound(i);
            const char* name = counter.GetRangeName(i);
            UNIT_ASSERT_VALUES_EQUAL(bound, gold[i].RangeVal);
            UNIT_ASSERT_VALUES_EQUAL(TStringBuf(name), TStringBuf(gold[i].RangeName));
        }
    }

    Y_UNIT_TEST(SingleBucket) {
        const TTabletPercentileCounter::TRangeDef ranges[1] = {
            {0, "0"},
        };

        std::vector<TTabletPercentileCounter::TRangeDef> goldRanges(ranges, ranges + 1);
        goldRanges.push_back({Max<ui64>(), "inf"});

        TTabletPercentileCounter counter;
        counter.Initialize(ranges, true);

        CheckRanges(counter, goldRanges);

        counter.IncrementFor(0);
        counter.IncrementFor(0);

        counter.IncrementFor(1);
        counter.IncrementFor(2);
        counter.IncrementFor(2);
        counter.IncrementFor(3);
        counter.IncrementFor(4);
        counter.IncrementFor(1000);

        const std::vector<ui64> goldValues = {2, 6};
        CheckValues(counter, goldValues);
    }

    Y_UNIT_TEST(WithoutZero) {
        const TTabletPercentileCounter::TRangeDef ranges[4] = {
            {1, "1"},
            {2, "2"},
            {10, "10"},
            {11, "11"},
        };

        std::vector<TTabletPercentileCounter::TRangeDef> goldRanges(ranges, ranges + 4);
        goldRanges.push_back({Max<ui64>(), "inf"});

        TTabletPercentileCounter counter;
        counter.Initialize(ranges, true);

        CheckRanges(counter, goldRanges);

        counter.IncrementFor(0);
        counter.IncrementFor(0);
        counter.IncrementFor(1);

        counter.IncrementFor(2);
        counter.IncrementFor(2);
        counter.IncrementFor(2);
        counter.IncrementFor(2);
        counter.IncrementFor(2);

        counter.IncrementFor(3);
        counter.IncrementFor(4);
        counter.IncrementFor(4);
        counter.IncrementFor(10);
        counter.IncrementFor(10);
        counter.IncrementFor(10);

        counter.IncrementFor(11);

        counter.IncrementFor(12);
        counter.IncrementFor(13);
        counter.IncrementFor(100);
        counter.IncrementFor(10000);

        const std::vector<ui64> goldValues = {3, 5, 6, 1, 4};
        CheckValues(counter, goldValues);
    }

    Y_UNIT_TEST(StartFromZero) {
        const TTabletPercentileCounter::TRangeDef ranges[5] = {
            {0, "0"},
            {1, "1"},
            {2, "2"},
            {10, "10"},
            {11, "11"},
        };

        std::vector<TTabletPercentileCounter::TRangeDef> goldRanges(ranges, ranges + 5);
        goldRanges.push_back({Max<ui64>(), "inf"});

        TTabletPercentileCounter counter;
        counter.Initialize(ranges, true);

        CheckRanges(counter, goldRanges);

        counter.IncrementFor(0);
        counter.IncrementFor(0);

        counter.IncrementFor(1);

        counter.IncrementFor(2);
        counter.IncrementFor(2);
        counter.IncrementFor(2);
        counter.IncrementFor(2);
        counter.IncrementFor(2);

        counter.IncrementFor(3);
        counter.IncrementFor(4);
        counter.IncrementFor(4);
        counter.IncrementFor(10);
        counter.IncrementFor(10);
        counter.IncrementFor(10);

        counter.IncrementFor(11);

        counter.IncrementFor(13);
        counter.IncrementFor(100);
        counter.IncrementFor(10000);

        const std::vector<ui64> goldValues = {2, 1, 5, 6, 1, 3};
        CheckValues(counter, goldValues);
    }
}

Y_UNIT_TEST_SUITE(TTabletCountersParsedOpts) {
    template <const NProtoBuf::EnumDescriptor* TxTypesDesc()>
    static void CheckDeprecatedTxTypesHaveNoNames() {
        const auto* opts = NAux::GetOpts<ETxTypeSimpleCounters_descriptor, ETxTypeSimpleCounters_descriptor, TxTypesDesc>();
        for (int i = 0; i < TxTypesDesc()->value_count(); ++i) {
            const auto* txType = TxTypesDesc()->value(i);
            const char* name = opts->GetNames()[opts->TxOffset + i * opts->TxCountersSize + COUNTER_TT_INFLY];
            UNIT_ASSERT_VALUES_EQUAL_C(!name, txType->options().deprecated(), txType->full_name());
        }
    }

    Y_UNIT_TEST(DeprecatedTxTypesHaveNoNames) {
        CheckDeprecatedTxTypesHaveNoNames<NBlobStorageController::ETxTypes_descriptor>();
        CheckDeprecatedTxTypesHaveNoNames<NCms::ETxTypes_descriptor>();
        CheckDeprecatedTxTypesHaveNoNames<NColumnShard::ETxTypes_descriptor>();
        CheckDeprecatedTxTypesHaveNoNames<NFlatTxCoordinator::ETxTypes_descriptor>();
        CheckDeprecatedTxTypesHaveNoNames<NDataShard::ETxTypes_descriptor>();
        CheckDeprecatedTxTypesHaveNoNames<NHive::ETxTypes_descriptor>();
        CheckDeprecatedTxTypesHaveNoNames<NReplication::ETxTypes_descriptor>();
        CheckDeprecatedTxTypesHaveNoNames<NSchemeShard::ETxTypes_descriptor>();
        CheckDeprecatedTxTypesHaveNoNames<NStat::ETxTypes_descriptor>();
        CheckDeprecatedTxTypesHaveNoNames<NTxProxy::ETxTypes_descriptor>();
    }

    Y_UNIT_TEST(DeprecatedTxTypeKeepsSysViewLayout) {
        TProtobufTabletCounters<NDataShard::ESimpleCounters_descriptor, NDataShard::ECumulativeCounters_descriptor,
            NDataShard::EPercentileCounters_descriptor, NDataShard::ETxTypes_descriptor> counters;
        counters.TxCumulative(NDataShard::TXTYPE_PROPOSE_DATA_DEPRECATED, COUNTER_TT_RW_COMPLETED).Increment(5);
        counters.TxCumulative(NDataShard::TXTYPE_PROGRESS_START, COUNTER_TT_RW_COMPLETED).Increment(7);

        NPrivate::TAggregatedTabletCounters node(MakeIntrusive<NMonitoring::TDynamicCounters>());
        node.Initialize(&counters);
        node.Apply(1, &counters, TTabletTypes::DataShard, TInstant::Now());
        node.RecalcAll();
        NKikimrSysView::TDbCounters sum, max;
        node.ToProto(sum, max);

        // Expected slots come from the enums alone, so a layout that drops deprecated slots fails here
        const size_t txOffset = NDataShard::ECumulativeCounters_descriptor()->value_count();
        const size_t txCounters = ETxTypeCumulativeCounters_descriptor()->value_count();
        UNIT_ASSERT_VALUES_EQUAL(sum.CumulativeSize(), txOffset + NDataShard::ETxTypes_descriptor()->value_count() * txCounters);
        UNIT_ASSERT_VALUES_EQUAL(sum.GetCumulative(txOffset + NDataShard::TXTYPE_PROPOSE_DATA_DEPRECATED * txCounters + COUNTER_TT_RW_COMPLETED), 0u);
        UNIT_ASSERT_VALUES_EQUAL(sum.GetCumulative(txOffset + NDataShard::TXTYPE_PROGRESS_START * txCounters + COUNTER_TT_RW_COMPLETED), 7u);

        auto processorGroup = MakeIntrusive<NMonitoring::TDynamicCounters>();
        NPrivate::TAggregatedTabletCounters processor(processorGroup);
        processor.Initialize(&counters);
        processor.FromProto(sum, max);
        UNIT_ASSERT_VALUES_EQUAL(processorGroup->GetCounter("DataShard/TxProgressStart/RwCompleted", true)->Val(), 7);
    }
}

Y_UNIT_TEST_SUITE(TTabletCountersPublish) {
    Y_UNIT_TEST(UnwrittenCountersAreNotPublished) {
        auto executorGroup = MakeIntrusive<NMonitoring::TDynamicCounters>();
        NTabletFlatExecutor::TExecutorCounters executorCounters;
        NPrivate::TAggregatedTabletCounters executor(executorGroup);
        executor.Initialize(&executorCounters);
        UNIT_ASSERT(!executorGroup->FindCounter("SUM(CacheFreshSize)"));
        UNIT_ASSERT(executorGroup->FindCounter("SUM(CacheTotalSharedBody)"));
        UNIT_ASSERT(!executorGroup->FindCounter("TxWastedBytes"));
        UNIT_ASSERT(executorGroup->FindCounter("TxCachedBytes"));

        auto blobDepotGroup = MakeIntrusive<NMonitoring::TDynamicCounters>();
        TProtobufTabletCounters<NKikimrBlobDepot::ESimpleCounters_descriptor, NKikimrBlobDepot::ECumulativeCounters_descriptor,
            NKikimrBlobDepot::EPercentileCounters_descriptor, NKikimrBlobDepot::ETxTypes_descriptor> blobDepotCounters;
        NPrivate::TAggregatedTabletCounters blobDepot(blobDepotGroup);
        blobDepot.Initialize(&blobDepotCounters);
        UNIT_ASSERT(!blobDepotGroup->FindCounter("SUM(BlobDepot/S3/Get/ReadsInFlight)"));
        UNIT_ASSERT(blobDepotGroup->FindCounter("SUM(BlobDepot/S3/Put/WritesInFlight)"));
        UNIT_ASSERT(!blobDepotGroup->FindCounter("BlobDepot/S3/Gets/Ok"));
        UNIT_ASSERT(blobDepotGroup->FindCounter("BlobDepot/S3/Puts/Ok"));
        UNIT_ASSERT(!blobDepotGroup->FindHistogram("BlobDepot/S3/Router/Balancer/LatencyMs"));
        UNIT_ASSERT(blobDepotGroup->FindHistogram("BlobDepot/SelectGroups"));

        auto appGroup = MakeIntrusive<NMonitoring::TDynamicCounters>();
        TProtobufTabletCounters<NDataShard::ESimpleCounters_descriptor, NDataShard::ECumulativeCounters_descriptor,
            NDataShard::EPercentileCounters_descriptor, NDataShard::ETxTypes_descriptor> appCounters;
        NPrivate::TAggregatedTabletCounters app(appGroup);
        app.Initialize(&appCounters);
        UNIT_ASSERT(!appGroup->FindCounter("DataShard/TxInit/WrittenBytes"));
        UNIT_ASSERT(appGroup->FindCounter("DataShard/TxInit/RedoWrittenBytes"));
        UNIT_ASSERT(!appGroup->FindCounter("DataShard/ReadColumnsRows"));
        UNIT_ASSERT(appGroup->FindCounter("DataShard/ScannedRows"));
        UNIT_ASSERT(!appGroup->FindHistogram("DataShard/TxProgressExecLatency"));
        UNIT_ASSERT(appGroup->FindHistogram("DataShard/ProposeQueueLatency"));

        auto replicationGroup = MakeIntrusive<NMonitoring::TDynamicCounters>();
        TProtobufTabletCounters<NReplication::ESimpleCounters_descriptor, NReplication::ECumulativeCounters_descriptor,
            NReplication::EPercentileCounters_descriptor, NReplication::ETxTypes_descriptor> replicationCounters;
        NPrivate::TAggregatedTabletCounters replication(replicationGroup);
        replication.Initialize(&replicationCounters);
        UNIT_ASSERT(!replicationGroup->FindCounter("ReplicationController/TxPrepareAttachDst/RwCompleted"));
        UNIT_ASSERT(replicationGroup->FindCounter("ReplicationController/TxIndexBuild/RwCompleted"));
    }

    static const NProtoBuf::EnumDescriptor* TestLazyCounters() {
        static NProtoBuf::DescriptorPool pool(NProtoBuf::DescriptorPool::generated_pool());
        static const auto* descriptor = [] {
            NProtoBuf::FileDescriptorProto file;
            file.set_name("test_lazy_counters.proto");
            file.add_dependency(TCounterOptions::descriptor()->file()->name());
            auto* counters = file.add_enum_type();
            counters->set_name("ETestCounters");
            auto* counter = counters->add_value();
            counter->set_name("TEST_BYTES");
            counter->set_number(0);
            auto* opts = counter->mutable_options()->MutableExtension(CounterOpts);
            opts->SetName("TestBytes");
            opts->SetLazy(true);
            const auto* built = pool.BuildFile(file);
            UNIT_ASSERT(built);
            return built->enum_type(0);
        }();
        return descriptor;
    }

    Y_UNIT_TEST(LazyCounterMetadataSurvivesSliceAndReport) {
        using TFirst = TAppProtobufTabletCounters<NDataShard::ESimpleCounters_descriptor,
            NDataShard::ECumulativeCounters_descriptor, NDataShard::EPercentileCounters_descriptor>;
        using TSecond = TAppProtobufTabletCounters<NDataShard::ESimpleCounters_descriptor,
            TestLazyCounters, NDataShard::EPercentileCounters_descriptor>;
        TProtobufTabletCountersPair<TFirst, TSecond> pair;
        auto& counters = *pair.GetSecondTabletCounters();
        TTabletCountersBase baseline;
        counters.RememberCurrentStateAsBaseline(baseline);
        auto report = counters.MakeDiffForAggr(baseline);

        const THashSet<TString> selected{"TestBytes"};
        auto group = MakeIntrusive<NMonitoring::TDynamicCounters>();
        NPrivate::TAggregatedTabletCounters owner(group);
        owner.Initialize(report.Get(), &selected);
        const auto rate = group->FindCounter("TestBytes");
        UNIT_ASSERT(rate && rate->IsIdleLazy());
        counters.Cumulative()[0].Increment(7);
        report = counters.MakeDiffForAggr(baseline);
        owner.Apply(1, report.Get(), TTabletTypes::DataShard, TInstant::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(rate->Val(), 7);
        UNIT_ASSERT_VALUES_EQUAL(*rate->StartTimeSeconds(), 10u);

        NKikimrSysView::TDbCounters sum, max;
        owner.ToProto(sum, max);
        group->ResetCounters(true);
        UNIT_ASSERT(rate->IsIdleLazy());
        owner.FromProto(sum, max);
        UNIT_ASSERT_VALUES_EQUAL(rate->Val(), 7);
        UNIT_ASSERT_VALUES_EQUAL(*rate->StartTimeSeconds(), 0u);
        sum.SetCumulative(0, 0);
        owner.FromProto(sum, max);
        UNIT_ASSERT(rate->IsIdleLazy());
    }

    Y_UNIT_TEST(AnnexExportsIdleZeroAndFirstWrite) {
        using namespace NMonitoring;
        const TString annex = "DataShard/TxRead/AnnexWrittenBytes";
        const THashSet<TString> selected{annex};
        TProtobufTabletCounters<NDataShard::ESimpleCounters_descriptor, NDataShard::ECumulativeCounters_descriptor,
            NDataShard::EPercentileCounters_descriptor, NDataShard::ETxTypes_descriptor> counters;
        auto group = MakeIntrusive<TDynamicCounters>();
        NPrivate::TAggregatedTabletCounters owner(group);
        owner.Initialize(&counters, &selected);

        auto checkPull = [&](ui64 expected) {
            TString spack;
            TStringOutput binary(spack);
            group->Accept("", "", *CreateEncoder(&binary, EFormat::SPACK));
            TStringInput input(spack);
            TCollectingConsumer decoded;
            DecodeSpackV1(&input, &decoded);
            const auto rate = FindIf(decoded.Metrics.begin(), decoded.Metrics.end(), [&](const TMetricData& metric) {
                const auto sensor = metric.Labels.Find("sensor");
                return sensor && sensor->Value() == annex;
            });
            UNIT_ASSERT(rate != decoded.Metrics.end());
            UNIT_ASSERT_EQUAL(rate->Kind, EMetricType::RATE);
            UNIT_ASSERT_VALUES_EQUAL(rate->Values->Size(), 1u);
            UNIT_ASSERT_VALUES_EQUAL((*rate->Values)[0].GetValue().AsUint64(), expected);

            TString text;
            TStringOutput prometheus(text);
            group->Accept("", "", *CreateEncoder(&prometheus, EFormat::PROMETHEUS));
            UNIT_ASSERT_STRING_CONTAINS(text, "\nDataShard_TxRead_AnnexWrittenBytes " + ToString(expected) + "\n");
        };
        auto report = [&](ui32 seconds, ui64 bytes) {
            counters.TxCumulative(NDataShard::TXTYPE_READ, COUNTER_TT_ANNEX_WRITTEN_BYTES).Increment(bytes);
            owner.Apply(1, &counters, TTabletTypes::DataShard, TInstant::Seconds(seconds));
            counters.Cumulative().ResetCounters();
        };
        report(10, 0);
        checkPull(0);
        report(20, 4096);
        checkPull(4096);
        report(30, 0);
        checkPull(4096);
    }
}

} // NKikimr
