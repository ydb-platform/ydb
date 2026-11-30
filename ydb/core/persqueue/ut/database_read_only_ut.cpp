#include <ydb/core/persqueue/ut/common/pq_ut_common.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/public/api/protos/ydb_status_codes.pb.h>
#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NPQ {
namespace {

NKikimrPQ::TDatabaseReadOnlyResult SetReadOnly(TTestContext& context, ui64 epoch,
    bool readOnly, bool cdc = false, bool asyncReplication = false, const TString& database = "/Root/PQ")
{
    auto request = MakeHolder<TEvPersQueue::TEvDatabaseReadOnly>();
    request->Record.SetEpoch(epoch);
    request->Record.SetReadOnly(readOnly);
    request->Record.SetSchemeShardId(100);
    request->Record.SetDomainPathId(1);
    request->Record.SetDatabasePath(database);
    request->Record.SetCdcTopic(cdc);
    request->Record.SetAsyncReplication(asyncReplication);
    context.Runtime->SendToPipe(context.TabletId, context.Edge, request.Release(), 0, GetPipeConfigWithRetries());
    return context.Runtime->GrabEdgeEventRethrow<TEvPersQueue::TEvDatabaseReadOnlyResult>(context.Edge)->Get()->Record;
}

void WaitReadOnly(TTestContext& context, ui64 epoch, bool readOnly,
    bool cdc = false, bool asyncReplication = false)
{
    for (size_t attempt = 0; attempt < 300; ++attempt) {
        const auto result = SetReadOnly(context, epoch, readOnly, cdc, asyncReplication);
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), ui32(Ydb::StatusIds::SUCCESS), result.ShortDebugString());
        if (result.GetReady()) {
            return;
        }
        context.Runtime->SimulateSleep(TDuration::MilliSeconds(10));
    }
    UNIT_FAIL("PQ DATA_READ_ONLY did not complete");
}

NKikimrClient::TResponse WriteRejected(TTestContext& context, ui32 partition, bool fromCdc = false) {
    auto request = MakeHolder<TEvPersQueue::TEvRequest>();
    auto* part = request->Record.MutablePartitionRequest();
    part->SetPartition(partition);
    part->SetFromCdc(fromCdc);
    auto* write = part->AddCmdWrite();
    write->SetSourceId("producer");
    write->SetSeqNo(1);
    write->SetData("data");
    write->SetCreateTimeMS(1);
    context.Runtime->SendToPipe(context.TabletId, context.Edge, request.Release(), 0, GetPipeConfigWithRetries());
    return context.Runtime->GrabEdgeEventRethrow<TEvPersQueue::TEvResponse>(context.Edge)->Get()->Record;
}

NKikimrClient::TResponse Commit(TTestContext& context, const TString& consumer, bool kafka = false) {
    auto request = MakeHolder<TEvPersQueue::TEvRequest>();
    auto* part = request->Record.MutablePartitionRequest();
    part->SetPartition(0);
    part->SetKafkaApi(kafka);
    auto* commit = part->MutableCmdSetClientOffset();
    commit->SetClientId(consumer);
    commit->SetOffset(1);
    context.Runtime->SendToPipe(context.TabletId, context.Edge, request.Release(), 0, GetPipeConfigWithRetries());
    return context.Runtime->GrabEdgeEventRethrow<TEvPersQueue::TEvResponse>(context.Edge)->Get()->Record;
}

} // namespace

Y_UNIT_TEST_SUITE(PqDatabaseReadOnly) {
    Y_UNIT_TEST(FenceSurvivesRestartAndConfigChangeAndRejectsOldEpoch) {
        TTestContext context;
        TFinalizer finalizer(context);
        context.Prepare();
        PQTabletPrepare({.deleteTime = 10000, .partitions = 2}, {}, context);
        CmdWrite(0, "source", {{1, "before"}}, context);
        WaitReadOnly(context, 1, true);
        for (ui32 partition : {0u, 1u}) {
            UNIT_ASSERT_VALUES_EQUAL(WriteRejected(context, partition).GetErrorCode(), NPersQueue::NErrorCode::PRECONDITION_FAILED);
        }
        // A trusted-writer marker alone cannot bypass a fence on an ordinary topic.
        UNIT_ASSERT_VALUES_EQUAL(WriteRejected(context, 0, true).GetErrorCode(), NPersQueue::NErrorCode::PRECONDITION_FAILED);
        PQTabletRestart(context);
        WaitReadOnly(context, 1, true);
        UNIT_ASSERT_VALUES_EQUAL(WriteRejected(context, 0).GetErrorCode(), NPersQueue::NErrorCode::PRECONDITION_FAILED);
        PQTabletPrepare({.deleteTime = 10000, .partitions = 2}, {}, context);
        UNIT_ASSERT_VALUES_EQUAL(WriteRejected(context, 0).GetErrorCode(), NPersQueue::NErrorCode::PRECONDITION_FAILED);
        WaitReadOnly(context, 2, false);
        UNIT_ASSERT_VALUES_EQUAL(SetReadOnly(context, 1, true).GetStatus(), ui32(Ydb::StatusIds::ABORTED));
        CmdWrite(0, "source", {{2, "after"}}, context);
    }

    Y_UNIT_TEST(WaitsForPreFenceWrite) {
        TTestContext context;
        TFinalizer finalizer(context);
        context.Prepare();
        PQTabletPrepare({.deleteTime = 10000, .partitions = 1}, {}, context);
        const auto owner = CmdSetOwner(0, context).first;
        NActors::TBlockEvents<TEvPQ::TEvProxyResponse> acknowledgements(*context.Runtime);
        WriteData(0, "source", {{1, "data"}}, context, owner, 0, -1);
        context.Runtime->WaitFor("write result", [&] { return !acknowledgements.empty(); });
        UNIT_ASSERT(!SetReadOnly(context, 1, true).GetReady());
        context.Runtime->SimulateSleep(TDuration::MilliSeconds(100));
        UNIT_ASSERT(!SetReadOnly(context, 1, true).GetReady());
        acknowledgements.Stop().Unblock();
        context.Runtime->GrabEdgeEventRethrow<TEvPersQueue::TEvResponse>(context.Edge);
        WaitReadOnly(context, 1, true);
    }

    Y_UNIT_TEST(RejectsOtherDatabaseAndConflictingTarget) {
        TTestContext context;
        TFinalizer finalizer(context);
        context.Prepare();
        PQTabletPrepare({.deleteTime = 10000, .partitions = 1}, {}, context);
        UNIT_ASSERT_VALUES_EQUAL(SetReadOnly(context, 1, true, false, false, "/Root/Other").GetStatus(),
            ui32(Ydb::StatusIds::PRECONDITION_FAILED));
        CmdWrite(0, "source", {{1, "data"}}, context);
        WaitReadOnly(context, 1, true);
        UNIT_ASSERT_VALUES_EQUAL(SetReadOnly(context, 1, false).GetStatus(), ui32(Ydb::StatusIds::ABORTED));
        WaitReadOnly(context, 2, false);
        CmdWrite(0, "source", {{2, "data"}}, context);
    }

    Y_UNIT_TEST_TWIN(OnlyTopicApiReplicationCommitsBypassFence, asyncReplication) {
        TTestContext context;
        TFinalizer finalizer(context);
        context.Prepare();
        PQTabletPrepare({.deleteTime = 10000, .partitions = 1}, {
            {.Name = "reader"},
            {.Name = "replicator", .Type = NKikimrPQ::TPQTabletConfig::CONSUMER_TYPE_REPLICATION}}, context);
        CmdWrite(0, "source", {{1, "data"}}, context);
        WaitReadOnly(context, 1, true, true, asyncReplication);
        const auto ordinary = Commit(context, "reader");
        UNIT_ASSERT_VALUES_EQUAL_C(ordinary.GetErrorCode(), asyncReplication
            ? NPersQueue::NErrorCode::OK : NPersQueue::NErrorCode::PRECONDITION_FAILED, ordinary.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(Commit(context, "replicator").GetErrorCode(), NPersQueue::NErrorCode::OK);
        UNIT_ASSERT_VALUES_EQUAL(Commit(context, "replicator", true).GetErrorCode(), NPersQueue::NErrorCode::PRECONDITION_FAILED);
        // CDC delivery continues after PQ has fenced its client API.
        auto markCdc = context.Runtime->AddObserver<TEvPersQueue::TEvRequest>([](auto& ev) {
            if (ev->Get()->Record.GetPartitionRequest().CmdWriteSize()) {
                ev->Get()->Record.MutablePartitionRequest()->SetFromCdc(true);
            }
        });
        CmdWrite(0, "source", {{2, "cdc"}}, context);
        PQTabletRestart(context);
        WaitReadOnly(context, 1, true, true, asyncReplication);
        CmdWrite(0, "source", {{3, "cdc after restart"}}, context);
    }
}

} // namespace NKikimr::NPQ
