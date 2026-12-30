#include <ydb/core/tx/datashard/ut_common/datashard_ut_common.h>

#include <ydb/core/base/tablet.h>
#include <ydb/core/protos/tablet.pb.h>

#include <library/cpp/testing/unittest/registar.h>

using namespace NKikimr;
using namespace NKikimr::NDataShard;

namespace {

// App counter names are prefixed with the tablet type name from the
// TabletTypeName proto option (tablet_counters_protobuf.h, GetFilePrefix).

const NKikimrTabletBase::TTabletCumulativeCounter* FindCumulativeCounter(
    const NKikimrTabletBase::TTabletCountersBase& counters,
    const TString& name)
{
    for (const auto& counter : counters.GetCumulativeCounters()) {
        if (counter.GetName() == name) {
            return &counter;
        }
    }

    return nullptr;
}

const NKikimrTabletBase::TTabletPercentileCounter* FindPercentileCounter(
    const NKikimrTabletBase::TTabletCountersBase& counters,
    const TString& name)
{
    for (const auto& counter : counters.GetPercentileCounters()) {
        if (counter.GetName() == name) {
            return &counter;
        }
    }

    return nullptr;
}

ui64 SumBucketValues(const NKikimrTabletBase::TTabletPercentileCounter& counter) {
    ui64 sum = 0;
    for (const auto& value : counter.GetValues()) {
        sum += value;
    }

    return sum;
}

NKikimrTabletBase::TEvGetCountersResponse GetDataShardCounters(Tests::TServer::TPtr server, ui64 shardId) {
    auto runtime = server->GetRuntime();
    const auto sender = runtime->AllocateEdgeActor();
    runtime->SendToPipe(shardId, sender, new TEvTablet::TEvGetCounters());
    auto ev = runtime->GrabEdgeEventRethrow<TEvTablet::TEvGetCountersResponse>(sender);
    UNIT_ASSERT_C(ev, "no TEvGetCountersResponse from shard " << shardId);
    return ev->Get()->Record;
}

} // namespace

Y_UNIT_TEST_SUITE(DataShardSchemeTxCounters) {

    Y_UNIT_TEST(SchemeTxLatencyCounters) {
        TPortManager pm;
        Tests::TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetUseRealThreads(false);

        Tests::TServer::TPtr server = new Tests::TServer(serverSettings);
        auto runtime = server->GetRuntime();
        const TActorId edgeSender = runtime->AllocateEdgeActor();

        InitRoot(server, edgeSender);

        auto [shards, tableId] = CreateShardedTable(server, edgeSender, "/Root", "test_table", 1);
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1u);

        auto before = GetDataShardCounters(server, shards[0]);
        const auto& beforeApp = before.GetTabletCounters().GetAppCounters();

        const auto* completeBefore = FindCumulativeCounter(beforeApp, "DataShard/SchemeTxComplete");
        UNIT_ASSERT_C(completeBefore, "SchemeTxComplete counter not found");
        UNIT_ASSERT_C(completeBefore->GetValue() >= 1,
            "CREATE TABLE configure scheme tx was not counted");

        const char* histogramNames[] = {
            "DataShard/SchemeTxWaitLatencyMs",
            "DataShard/SchemeTxDepWaitLatencyMs",
            "DataShard/SchemeTxExecLatencyMs",
            "DataShard/SchemeTxTotalLatencyMs",
        };
        const ui32 expectedBuckets[] = { 17, 17, 17, 17 };

        ui64 samplesBefore[4] = { 0 };
        for (size_t i = 0; i < 4; ++i) {
            const auto* counter = FindPercentileCounter(beforeApp, histogramNames[i]);
            UNIT_ASSERT_C(counter, "Percentile counter not found: " << histogramNames[i]);
            UNIT_ASSERT_VALUES_EQUAL(counter->ValuesSize(), expectedBuckets[i]);
            samplesBefore[i] = SumBucketValues(*counter);
            UNIT_ASSERT_C(samplesBefore[i] >= 1,
                "No samples recorded for " << histogramNames[i] << " after CREATE TABLE");
        }

        const ui64 txId = AsyncAlterAddExtraColumn(server, "/Root", "test_table");
        WaitTxNotification(server, edgeSender, txId);

        auto after = GetDataShardCounters(server, shards[0]);
        const auto& afterApp = after.GetTabletCounters().GetAppCounters();

        const auto* completeAfter = FindCumulativeCounter(afterApp, "DataShard/SchemeTxComplete");
        UNIT_ASSERT_C(completeAfter, "SchemeTxComplete counter not found after ALTER");
        UNIT_ASSERT_C(completeAfter->GetValue() > completeBefore->GetValue(),
            "ALTER scheme tx was not counted");

        for (size_t i = 0; i < 4; ++i) {
            const auto* counter = FindPercentileCounter(afterApp, histogramNames[i]);
            UNIT_ASSERT_C(counter, "Percentile counter not found: " << histogramNames[i]);
            const ui64 samples = SumBucketValues(*counter);
            UNIT_ASSERT_C(samples > samplesBefore[i],
                "No new samples for " << histogramNames[i] << " after ALTER");
        }
    }

}
