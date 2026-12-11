#include <ydb/library/testlib/helpers.h>
#include <ydb/core/persqueue/ut/common/pq_ut_common.h>
#include <ydb/core/persqueue/common/key.h>
#include <ydb/core/persqueue/public/utils.h>
#include <ydb/core/keyvalue/keyvalue_events.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/tx/tx_processing.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/public/api/protos/ydb_status_codes.pb.h>
#include <ydb/public/lib/base/msgbus_status.h>
#include <library/cpp/testing/unittest/registar.h>
#include <util/generic/algorithm.h>
#include <util/generic/strbuf.h>
#include <tuple>

namespace NKikimr::NPQ {
namespace {

void PrepareTopic(const TTabletPreparationParameters& parameters,
        TConstArrayRef<TConsumerPreparationParameters> consumers, TTestContext& context, bool withIdentity = true) {
    static ui64 configTxId = 100000;
    auto config = MakePQTabletConfig(parameters, consumers, *context.Runtime, ++configTxId);
    config.SetYdbDatabasePath(parameters.databasePath);
    if (withIdentity) {
        config.MutableId()->SetOwnerId(100);
        config.MutableId()->SetId(2);
    } else {
        config.ClearId();
    }
    SendPQTabletConfig(*context.Runtime, context.TabletId, context.Edge, config, configTxId, configTxId);
}

THolder<TEvPersQueue::TEvProposeTransaction> MakeModeProposal(ui64 txId, ui64 version, bool readOnly,
    const TActorId& source)
{
    auto proposal = MakeHolder<TEvPersQueue::TEvProposeTransaction>();
    proposal->MutableRecord()->SetTxId(txId);
    ActorIdToProto(source, proposal->MutableRecord()->MutableSourceActor());
    auto& mode = *proposal->MutableRecord()->MutableDatabaseReadOnly();
    mode.SetVersion(version);
    mode.SetReadOnly(readOnly);
    mode.SetSchemeShardId(100);
    mode.SetDomainPathId(1);
    mode.SetDatabasePath("/Root/PQ");
    return proposal;
}

NKikimrPQ::TEvProposeTransactionResult WaitForModeResult(TTestContext& context, ui64 txId) {
    return context.Runtime->GrabEdgeEventIf<TEvPersQueue::TEvProposeTransactionResult>(context.Edge,
        [=](const auto& event) { return event->Get()->Record.GetTxId() == txId; })->Get()->Record;
}

NKikimrPQ::TEvProposeTransactionResult PrepareMode(TTestContext& context, ui64 txId, ui64 version, bool readOnly) {
    auto proposal = MakeModeProposal(txId, version, readOnly, context.Edge);
    context.Runtime->SendToPipe(context.TabletId, context.Edge, proposal.Release(), 0, GetPipeConfigWithRetries());
    return WaitForModeResult(context, txId);
}

void CancelMode(TTestContext& context, ui64 txId, ui64 version) {
    const auto tablet = ResolveTablet(*context.Runtime, context.TabletId);
    bool received = false;
    auto observer = context.Runtime->AddObserver<TEvDataShard::TEvCancelTransactionProposal>([&](auto& event) {
        if (event->GetRecipientRewrite() == tablet && event->Get()->Record.GetTxId() == txId
            && event->Get()->Record.GetDatabaseReadOnlyVersion() == version)
        {
            received = true;
        }
    });
    auto cancel = MakeHolder<TEvDataShard::TEvCancelTransactionProposal>(txId);
    cancel->Record.SetDatabaseReadOnlyVersion(version);
    cancel->Record.SetSchemeShardId(100);
    cancel->Record.SetDomainOwnerId(100);
    cancel->Record.SetDomainLocalPathId(1);
    cancel->Record.SetDatabasePath("/Root/PQ");
    context.Runtime->SendToPipe(context.TabletId, context.Edge, cancel.Release(), 0, GetPipeConfigWithRetries());
    context.Runtime->WaitFor("cancellation delivered to PQ", [&] { return received; });
}

NKikimrTxDataShard::TEvProposeTransactionAttachResult AttachMode(TTestContext& context, ui64 txId,
    const TActorId& source)
{
    auto attach = MakeHolder<TEvDataShard::TEvProposeTransactionAttach>();
    attach->Record.SetTxId(txId);
    attach->Record.SetTabletId(context.TabletId);
    context.Runtime->SendToPipe(context.TabletId, source, attach.Release(), 0, GetPipeConfigWithRetries());
    return context.Runtime->GrabEdgeEventRethrow<TEvDataShard::TEvProposeTransactionAttachResult>(source)->Get()->Record;
}

void WaitModeCancellation(TTestContext& context, ui64 txId, ui64 version, const TActorId& source, bool deleted) {
    for (size_t attempt = 0; attempt < 300; ++attempt) {
        const auto result = AttachMode(context, txId, source);
        if (!deleted) {
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrProto::OK);
        }
        if (result.GetDatabaseReadOnlyCancelledVersion() >= version
            && (!deleted || result.GetStatus() == NKikimrProto::NODATA))
        {
            return;
        }
        context.Runtime->SimulateSleep(TDuration::MilliSeconds(10));
    }
    UNIT_FAIL("PQ did not confirm READ_ONLY cancellation: txId=" << txId << " deleted=" << deleted);
}

void PlanMode(TTestContext& context, ui64 txId, ui64 step) {
    auto plan = MakeHolder<TEvTxProcessing::TEvPlanStep>(step, 0, context.TabletId);
    auto* transaction = plan->Record.AddTransactions();
    transaction->SetTxId(txId);
    ActorIdToProto(context.Edge, transaction->MutableAckTo());
    context.Runtime->SendToPipe(context.TabletId, context.Edge, plan.Release(), 0, GetPipeConfigWithRetries());
}

NKikimrPQ::TDatabaseReadOnlyResult GetModeStatus(TTestContext& context, ui64 txId, ui64 version, bool readOnly) {
    auto request = MakeHolder<TEvPersQueue::TEvDatabaseReadOnly>();
    request->Record.SetVersion(version);
    request->Record.SetReadOnly(readOnly);
    request->Record.SetSchemeShardId(100);
    request->Record.SetDomainPathId(1);
    request->Record.SetDatabasePath("/Root/PQ");
    request->Record.SetModeTxId(txId);
    context.Runtime->SendToPipe(context.TabletId, context.Edge, request.Release(), 0, GetPipeConfigWithRetries());
    return context.Runtime->GrabEdgeEventRethrow<TEvPersQueue::TEvDatabaseReadOnlyResult>(context.Edge)->Get()->Record;
}

void WaitModeApplied(TTestContext& context, ui64 txId, ui64 version, bool readOnly) {
    for (size_t attempt = 0; attempt < 300; ++attempt) {
        const auto result = GetModeStatus(context, txId, version, readOnly);
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), ui32(Ydb::StatusIds::SUCCESS), result.ShortDebugString());
        if (result.GetReady() && result.GetModeApplied()) {
            return;
        }
        context.Runtime->SimulateSleep(TDuration::MilliSeconds(10));
    }
    UNIT_FAIL("PQ did not recover its applied READ_ONLY transaction");
}

NKikimrPQ::TTransaction ReadModeTransaction(TTestContext& context, ui64 txId) {
    auto request = MakeHolder<TEvKeyValue::TEvRequest>();
    request->Record.AddCmdRead()->SetKey(GetTxKey(txId));
    context.Runtime->SendToPipe(context.TabletId, context.Edge, request.Release(), 0, GetPipeConfigWithRetries());
    const auto response = context.Runtime->GrabEdgeEventRethrow<TEvKeyValue::TEvResponse>(context.Edge);
    UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetStatus(), NMsgBusProxy::MSTATUS_OK);
    UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.ReadResultSize(), 1);
    const auto& read = response->Get()->Record.GetReadResult(0);
    UNIT_ASSERT_VALUES_EQUAL(read.GetStatus(), ui32(NKikimrProto::OK));
    NKikimrPQ::TTransaction transaction;
    UNIT_ASSERT(transaction.ParseFromString(read.GetValue()));
    return transaction;
}

NKikimrPQ::TDatabaseReadOnlyResult SetReadOnly(TTestContext& context, ui64 version,
    bool readOnly, bool cdc = false, bool asyncReplication = false, const TString& database = "/Root/PQ")
{
    auto request = MakeHolder<TEvPersQueue::TEvDatabaseReadOnly>();
    request->Record.SetVersion(version);
    request->Record.SetReadOnly(readOnly);
    request->Record.SetSchemeShardId(100);
    request->Record.SetDomainPathId(1);
    request->Record.SetDatabasePath(database);
    request->Record.SetCdcTopic(cdc);
    request->Record.SetAsyncReplication(asyncReplication);
    context.Runtime->SendToPipe(context.TabletId, context.Edge, request.Release(), 0, GetPipeConfigWithRetries());
    auto result = context.Runtime->GrabEdgeEventRethrow<TEvPersQueue::TEvDatabaseReadOnlyResult>(context.Edge)->Get()->Record;
    if (result.GetStatus() != Ydb::StatusIds::PRECONDITION_FAILED
        || !result.GetIssue().Contains("Install READ_ONLY"))
    {
        return result;
    }
    const ui64 txId = 1000000 + version;
    auto proposal = MakeHolder<TEvPersQueue::TEvProposeTransaction>();
    proposal->MutableRecord()->SetTxId(txId);
    ActorIdToProto(context.Edge, proposal->MutableRecord()->MutableSourceActor());
    auto& mode = *proposal->MutableRecord()->MutableDatabaseReadOnly();
    mode.SetVersion(version);
    mode.SetReadOnly(readOnly);
    mode.SetSchemeShardId(100);
    mode.SetDomainPathId(1);
    mode.SetDatabasePath(database);
    mode.SetCdcTopic(cdc);
    mode.SetAsyncReplication(asyncReplication);
    context.Runtime->SendToPipe(context.TabletId, context.Edge, proposal.Release(), 0, GetPipeConfigWithRetries());
    const auto prepared = WaitForModeResult(context, txId);
    UNIT_ASSERT_VALUES_EQUAL_C(prepared.GetStatus(), NKikimrPQ::TEvProposeTransactionResult::PREPARED, prepared.ShortDebugString());
    auto plan = MakeHolder<TEvTxProcessing::TEvPlanStep>();
    plan->Record.SetStep(prepared.GetMinStep());
    auto* planned = plan->Record.AddTransactions();
    planned->SetTxId(txId);
    ActorIdToProto(context.Edge, planned->MutableAckTo());
    context.Runtime->SendToPipe(context.TabletId, context.Edge, plan.Release(), 0, GetPipeConfigWithRetries());
    const auto complete = WaitForModeResult(context, txId);
    UNIT_ASSERT_VALUES_EQUAL_C(complete.GetStatus(), NKikimrPQ::TEvProposeTransactionResult::COMPLETE, complete.ShortDebugString());
    return SetReadOnly(context, version, readOnly, cdc, asyncReplication, database);
}

void WaitReadOnly(TTestContext& context, ui64 version, bool readOnly,
    bool cdc = false, bool asyncReplication = false)
{
    for (size_t attempt = 0; attempt < 300; ++attempt) {
        const auto result = SetReadOnly(context, version, readOnly, cdc, asyncReplication);
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), ui32(Ydb::StatusIds::SUCCESS), result.ShortDebugString());
        if (result.GetReady()) {
            return;
        }
        context.Runtime->SimulateSleep(TDuration::MilliSeconds(10));
    }
    UNIT_FAIL("PQ READ_ONLY did not complete");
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

void SendResetOffset(TTestContext& context, const TActorId& sender, const TString& consumer,
    NKikimrPQ::TEvResetOffsetRequest::PositionCase position, ui64 cookie = 41)
{
    auto request = MakeHolder<TEvPQ::TEvResetOffsetRequest>("/Root/PQ/topic", consumer, 0, position,
        TInstant::Max().MilliSeconds(), cookie);
    context.Runtime->SendToPipe(context.TabletId, sender, request.Release(), 0, GetPipeConfigWithRetries());
}

NKikimrPQ::TEvResetOffsetResponse ResetOffset(TTestContext& context, const TString& consumer,
    NKikimrPQ::TEvResetOffsetRequest::PositionCase position, ui64 cookie = 41)
{
    const auto sender = context.Runtime->AllocateEdgeActor();
    SendResetOffset(context, sender, consumer, position, cookie);
    const auto response = context.Runtime->GrabEdgeEventRethrow<TEvPQ::TEvResetOffsetResponse>(sender);
    UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetCookie(), cookie);
    return response->Get()->Record;
}

TWriteId SendSupportiveOwnership(TTestContext& context, const TActorId& sender, TActorId* pipeResult = nullptr) {
    const auto pipe = context.Runtime->ConnectToPipe(context.TabletId, sender, 0, GetPipeConfigWithRetries());
    if (pipeResult) {
        *pipeResult = pipe;
    }
    auto request = MakeHolder<TEvPersQueue::TEvRequest>();
    auto& partition = *request->Record.MutablePartitionRequest();
    partition.SetPartition(0);
    partition.SetNeedSupportivePartition(true);
    partition.SetCookie(51);
    ActorIdToProto(pipe, partition.MutablePipeClient());
    auto& writeId = *partition.MutableWriteId();
    writeId.SetKafkaTransaction(true);
    writeId.MutableKafkaProducerInstanceId()->SetId(12345);
    writeId.MutableKafkaProducerInstanceId()->SetEpoch(0);
    partition.MutableCmdGetOwnership()->SetOwner("read-only-supportive");
    partition.MutableCmdGetOwnership()->SetForce(true);
    const auto identity = GetWriteId(partition);
    context.Runtime->SendToPipe(context.TabletId, sender, request.Release(), 0, GetPipeConfigWithRetries(), pipe);
    return identity;
}

void SendImmediateOffsetCommit(TTestContext& context, const TActorId& sender, const TString& consumer,
    ui64 begin, ui64 end, bool force = false)
{
    auto proposal = MakeHolder<TEvPersQueue::TEvProposeTransaction>();
    auto& record = *proposal->MutableRecord();
    ActorIdToProto(sender, record.MutableSourceActor());
    auto& data = *record.MutableData();
    data.SetImmediate(true); // Real immediate proposals may all have TxId=0.
    data.SetOp(NKikimrPQ::TDataTransaction::Commit);
    auto& operation = *data.AddOperations();
    operation.SetPartitionId(0);
    auto& read = *operation.MutableRead()->MutableTopic();
    read.SetConsumer(consumer);
    read.SetCommitOffsetsBegin(begin);
    read.SetCommitOffsetsEnd(end);
    read.SetForceCommit(force);
    context.Runtime->SendToPipe(context.TabletId, sender, proposal.Release(), 0, GetPipeConfigWithRetries());
}

void ApplyModeWithPendingImmediate(TTestContext& context, ui64 modeTxId) {
    const auto prepared = PrepareMode(context, modeTxId, 1, true);
    UNIT_ASSERT_VALUES_EQUAL_C(prepared.GetStatus(), NKikimrPQ::TEvProposeTransactionResult::PREPARED,
        prepared.ShortDebugString());
    PlanMode(context, modeTxId, prepared.GetMinStep());
    const auto applied = WaitForModeResult(context, modeTxId);
    UNIT_ASSERT_VALUES_EQUAL_C(applied.GetStatus(), NKikimrPQ::TEvProposeTransactionResult::COMPLETE,
        applied.ShortDebugString());
    const auto status = GetModeStatus(context, modeTxId, 1, true);
    UNIT_ASSERT_VALUES_EQUAL_C(status.GetStatus(), ui32(Ydb::StatusIds::SUCCESS), status.ShortDebugString());
    UNIT_ASSERT_C(status.GetModeApplied(), status.ShortDebugString());
    UNIT_ASSERT_C(!status.GetReady(), "READ_ONLY completed before the immediate transaction: " << status.ShortDebugString());
}

} // namespace

Y_UNIT_TEST_SUITE(PqDatabaseReadOnly) {
    Y_UNIT_TEST(FenceSurvivesRestartAndConfigChangeAndRejectsOldVersion) {
        TTestContext context;
        TFinalizer finalizer(context);
        context.Prepare();
        PrepareTopic({.deleteTime = 10000, .partitions = 2}, {}, context);
        CmdWrite(0, "source", {{1, "before"}}, context);
        WaitReadOnly(context, 1, true);
        for (ui32 partition : {0u, 1u}) {
            UNIT_ASSERT_EQUAL(WriteRejected(context, partition).GetErrorCode(), NPersQueue::NErrorCode::PRECONDITION_FAILED);
        }
        // A trusted-writer marker alone cannot bypass a fence on an ordinary topic.
        UNIT_ASSERT_EQUAL(WriteRejected(context, 0, true).GetErrorCode(), NPersQueue::NErrorCode::PRECONDITION_FAILED);
        PQTabletRestart(context);
        WaitReadOnly(context, 1, true);
        UNIT_ASSERT_EQUAL(WriteRejected(context, 0).GetErrorCode(), NPersQueue::NErrorCode::PRECONDITION_FAILED);
        PrepareTopic({.deleteTime = 10000, .partitions = 2}, {}, context);
        UNIT_ASSERT_EQUAL(WriteRejected(context, 0).GetErrorCode(), NPersQueue::NErrorCode::PRECONDITION_FAILED);
        WaitReadOnly(context, 2, false);
        UNIT_ASSERT_VALUES_EQUAL(SetReadOnly(context, 1, true).GetStatus(), ui32(Ydb::StatusIds::ABORTED));
        CmdWrite(0, "source", {{2, "after"}}, context);
    }

    Y_UNIT_TEST(WaitsForPreFenceWrite) {
        TTestContext context;
        TFinalizer finalizer(context);
        context.Prepare();
        PrepareTopic({.deleteTime = 10000, .partitions = 1}, {}, context);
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

    Y_UNIT_TEST_QUAD(ResetOffsetIsBlockedUntilReadOnlyIsRemoved, Restart, LargeMessage) {
        TTestContext context;
        TFinalizer finalizer(context);
        context.Prepare();
        PrepareTopic({.deleteTime = 10000, .partitions = 1}, {{.Name = "reader"}}, context);
        const TString payload(LargeMessage ? 600 * 1024 : 16, 'x');
        CmdWrite(0, "source", {{1, payload}, {2, payload}, {3, payload}}, context);
        UNIT_ASSERT_VALUES_EQUAL(ResetOffset(context, "reader", NKikimrPQ::TEvResetOffsetRequest::kLatest).GetStatus(),
            Ydb::StatusIds::SUCCESS);
        CmdGetOffset(0, "reader", 3, context);
        // A terminal error must remove its tracking cookie as well.
        UNIT_ASSERT_VALUES_EQUAL(ResetOffset(context, "reader", NKikimrPQ::TEvResetOffsetRequest::POSITION_NOT_SET, 40).GetStatus(),
            Ydb::StatusIds::BAD_REQUEST);
        WaitReadOnly(context, 1, true);
        if (Restart) {
            PQTabletRestart(context);
            WaitReadOnly(context, 1, true);
        }
        for (const auto position : {NKikimrPQ::TEvResetOffsetRequest::kEarliest,
                NKikimrPQ::TEvResetOffsetRequest::kLatest, NKikimrPQ::TEvResetOffsetRequest::kFromWrittenAt})
        {
            const auto response = ResetOffset(context, "reader", position);
            UNIT_ASSERT_VALUES_EQUAL_C(response.GetStatus(), Ydb::StatusIds::PRECONDITION_FAILED, response.ShortDebugString());
            CmdGetOffset(0, "reader", 3, context);
        }
        WaitReadOnly(context, 2, false);
        UNIT_ASSERT_VALUES_EQUAL(ResetOffset(context, "reader", NKikimrPQ::TEvResetOffsetRequest::kEarliest, 42).GetStatus(),
            Ydb::StatusIds::SUCCESS);
        CmdGetOffset(0, "reader", 0, context);
        UNIT_ASSERT_VALUES_EQUAL(ResetOffset(context, "reader", NKikimrPQ::TEvResetOffsetRequest::kFromWrittenAt, 43).GetStatus(),
            Ydb::StatusIds::SUCCESS);
        CmdGetOffset(0, "reader", 3, context);
    }

    Y_UNIT_TEST_QUAD(ReadOnlyDrainsAcceptedResetOffsets, BeforeExecution, Timestamp) {
        TTestContext context;
        TFinalizer finalizer(context);
        context.Prepare();
        PrepareTopic({.deleteTime = 10000, .partitions = 1}, {{.Name = "reader"}}, context);
        CmdWrite(0, "source", {{1, "one"}, {2, "two"}, {3, "three"}}, context);
        const auto tablet = ResolveTablet(*context.Runtime, context.TabletId);
        NActors::TBlockEvents<TEvPQ::TEvResetOffsetRequest> requests(*context.Runtime, [&](const auto& event) {
            return BeforeExecution && event->GetRecipientRewrite() != tablet;
        });
        NActors::TBlockEvents<TEvPQ::TEvResetOffsetResponse> responses(*context.Runtime, [&](const auto& event) {
            return !BeforeExecution && event->Sender != tablet;
        });
        const auto sender = context.Runtime->AllocateEdgeActor();
        SendResetOffset(context, sender, "reader", Timestamp
            ? NKikimrPQ::TEvResetOffsetRequest::kFromWrittenAt : NKikimrPQ::TEvResetOffsetRequest::kLatest);
        context.Runtime->WaitFor("accepted reset held before execution or reply", [&] {
            return !requests.empty() || !responses.empty();
        });
        const auto pending = SetReadOnly(context, 1, true);
        UNIT_ASSERT_VALUES_EQUAL(pending.GetStatus(), ui32(Ydb::StatusIds::SUCCESS));
        UNIT_ASSERT(!pending.GetReady());
        bool installed = false;
        for (size_t attempt = 0; attempt < 300; ++attempt) {
            const auto state = GetModeStatus(context, 1000001, 1, true);
            UNIT_ASSERT_VALUES_EQUAL(state.GetStatus(), ui32(Ydb::StatusIds::SUCCESS));
            UNIT_ASSERT(!state.GetReady());
            if (state.GetModeApplied()) {
                installed = true;
                break;
            }
            context.Runtime->SimulateSleep(TDuration::MilliSeconds(10));
        }
        UNIT_ASSERT_C(installed, "Mode application must finish while the accepted reset still holds drain");
        CmdGetOffset(0, "reader", BeforeExecution ? 0 : 3, context);
        const auto denied = ResetOffset(context, "reader", NKikimrPQ::TEvResetOffsetRequest::kEarliest, 42);
        UNIT_ASSERT_VALUES_EQUAL(denied.GetStatus(), Ydb::StatusIds::PRECONDITION_FAILED);
        UNIT_ASSERT(!SetReadOnly(context, 1, true).GetReady());
        requests.Stop().Unblock();
        responses.Stop().Unblock();
        const auto reset = context.Runtime->GrabEdgeEventRethrow<TEvPQ::TEvResetOffsetResponse>(sender);
        UNIT_ASSERT_VALUES_EQUAL(reset->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(reset->Get()->Record.GetCookie(), 41);
        WaitReadOnly(context, 1, true);
        CmdGetOffset(0, "reader", 3, context);
        WaitReadOnly(context, 2, false);
    }

    Y_UNIT_TEST_TWIN(ResetOffsetRetainsReplicationConsumerExemptions, asyncReplication) {
        TTestContext context;
        TFinalizer finalizer(context);
        context.Prepare();
        PrepareTopic({.deleteTime = 10000, .partitions = 1}, {{.Name = "reader"},
            {.Name = "replicator", .Type = NKikimrPQ::TPQTabletConfig::CONSUMER_TYPE_REPLICATION}}, context);
        CmdWrite(0, "source", {{1, "one"}}, context);
        WaitReadOnly(context, 1, true, true, asyncReplication);
        UNIT_ASSERT_VALUES_EQUAL(ResetOffset(context, "replicator", NKikimrPQ::TEvResetOffsetRequest::kLatest).GetStatus(),
            Ydb::StatusIds::SUCCESS);
        CmdGetOffset(0, "replicator", 1, context);
        UNIT_ASSERT_VALUES_EQUAL(ResetOffset(context, "reader", NKikimrPQ::TEvResetOffsetRequest::kLatest).GetStatus(),
            asyncReplication ? Ydb::StatusIds::SUCCESS : Ydb::StatusIds::PRECONDITION_FAILED);
        WaitReadOnly(context, 2, false, true, asyncReplication);
    }

    Y_UNIT_TEST_QUAD(ModeTracksSupportivePartitionCreationAcknowledgementAndRemoval, readOnly, RemoveBeforeAck) {
        TTestContext context;
        TFinalizer finalizer(context);
        context.Prepare();
        PrepareTopic({.deleteTime = 10000, .partitions = 1}, {}, context);
        if (!readOnly) {
            WaitReadOnly(context, 1, true);
        }
        const ui64 version = readOnly ? 1 : 2;
        constexpr ui64 txId = 950001;
        const auto prepared = PrepareMode(context, txId, version, readOnly);
        UNIT_ASSERT_VALUES_EQUAL(prepared.GetStatus(), NKikimrPQ::TEvProposeTransactionResult::PREPARED);
        const auto tablet = ResolveTablet(*context.Runtime, context.TabletId);
        ui64 modeCookie = 0;
        ui64 ownershipCookie = 0;
        bool creating = false;
        auto writes = context.Runtime->AddObserver<TEvKeyValue::TEvRequest>([&](auto& event) {
            if (event->Sender != tablet) {
                return;
            }
            for (const auto& command : event->Get()->Record.GetCmdWrite()) {
                if (command.GetKey() == "_database_read_only") {
                    modeCookie = event->Get()->Record.GetCookie();
                } else if (creating && command.GetKey() == "_txinfo") {
                    ownershipCookie = event->Get()->Record.GetCookie();
                }
            }
        });
        NActors::TBlockEvents<TEvKeyValue::TEvResponse> modePersisted(*context.Runtime, [&](const auto& event) {
            return modeCookie && event->GetRecipientRewrite() == tablet
                && event->Get()->Record.GetCookie() == modeCookie;
        });
        NActors::TBlockEvents<TEvKeyValue::TEvResponse> ownershipPersisted(*context.Runtime, [&](const auto& event) {
            return ownershipCookie && event->GetRecipientRewrite() == tablet
                && event->Get()->Record.GetCookie() == ownershipCookie;
        });
        TActorId original;
        bool originalApplied = false;
        auto statuses = context.Runtime->AddObserver<TEvPQ::TEvSubDomainStatus>([&](auto& event) {
            if (event->Sender == tablet && event->Get()->Record.HasDatabaseReadOnlyVersion()
                && event->Get()->Record.GetDatabaseReadOnlyVersion() == version)
            {
                UNIT_ASSERT_C(event->GetRecipientRewrite(), "READ_ONLY must not be sent to an empty actor address");
                if (!original) {
                    original = event->GetRecipientRewrite();
                }
            }
        });
        auto acks = context.Runtime->AddObserver<TEvPQ::TEvDatabaseReadOnlyApplied>([&](auto& event) {
            if (event->Get()->Version == version && event->Sender == original) {
                originalApplied = true;
            }
        });
        NActors::TBlockEvents<TEvPQ::TEvDatabaseReadOnlyApplied> supportiveAck(*context.Runtime, [&](const auto& event) {
            return event->Get()->Version == version && original && event->Sender != original;
        });
        NActors::TBlockEvents<TEvPersQueue::TEvProposeTransactionResult> completed(*context.Runtime, [=](const auto& event) {
            return event->Get()->Record.GetTxId() == txId
                && event->Get()->Record.GetStatus() == NKikimrPQ::TEvProposeTransactionResult::COMPLETE;
        });
        PlanMode(context, txId, prepared.GetMinStep());
        context.Runtime->WaitFor("durable mode awaiting KV reply", [&] { return !modePersisted.empty(); });
        creating = true;
        const auto owner = context.Runtime->AllocateEdgeActor();
        const auto writeId = SendSupportiveOwnership(context, owner);
        context.Runtime->WaitFor("supportive placeholder awaiting KV reply", [&] { return !ownershipPersisted.empty(); });
        // Complete the mode write first: the supportive partition has no actor.
        modePersisted.Stop().Unblock();
        context.Runtime->WaitFor("original partition applied READ_ONLY", [&] { return originalApplied; });
        UNIT_ASSERT(!GetModeStatus(context, txId, version, readOnly).GetModeApplied());
        UNIT_ASSERT(completed.empty());
        ownershipPersisted.Stop().Unblock();
        context.Runtime->WaitFor("real supportive actor acknowledged READ_ONLY", [&] { return !supportiveAck.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(supportiveAck.front()->Get()->ReadOnly, readOnly);
        UNIT_ASSERT(!GetModeStatus(context, txId, version, readOnly).GetModeApplied());
        UNIT_ASSERT(completed.empty());
        const auto ownership = context.Runtime->GrabEdgeEventRethrow<TEvPersQueue::TEvResponse>(owner);
        UNIT_ASSERT_EQUAL_C(ownership->Get()->Record.GetErrorCode(), NPersQueue::NErrorCode::OK,
            ownership->Get()->Record.ShortDebugString());
        if (RemoveBeforeAck) {
            // Removing a supportive partition must remove its ACK obligation
            // and wake the mode transaction even when this was its last ACK.
            context.Runtime->SendToPipe(context.TabletId, context.Edge,
                new TEvPQ::TEvTransactionCompleted(writeId), 0, GetPipeConfigWithRetries());
        } else {
            supportiveAck.Stop().Unblock();
        }
        WaitModeApplied(context, txId, version, readOnly);
        context.Runtime->WaitFor("completed mode after supportive ACK or removal", [&] { return !completed.empty(); });
        completed.Stop().Unblock();
        if (RemoveBeforeAck) {
            supportiveAck.Stop().Unblock(); // A late ACK from the removed actor is harmless.
        }
        WaitReadOnly(context, version + 1, false);
        CmdWrite(0, "source", {{1, "after transition"}}, context);
    }

    Y_UNIT_TEST(RejectsOtherDatabaseAndConflictingTarget) {
        TTestContext context;
        TFinalizer finalizer(context);
        context.Prepare();
        PrepareTopic({.deleteTime = 10000, .partitions = 1}, {}, context);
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
        PrepareTopic({.deleteTime = 10000, .partitions = 1}, {
            {.Name = "reader"},
            {.Name = "replicator", .Type = NKikimrPQ::TPQTabletConfig::CONSUMER_TYPE_REPLICATION}}, context);
        CmdWrite(0, "source", {{1, "data"}}, context);
        WaitReadOnly(context, 1, true, true, asyncReplication);
        const auto ordinary = Commit(context, "reader");
        UNIT_ASSERT_EQUAL_C(ordinary.GetErrorCode(), asyncReplication
            ? NPersQueue::NErrorCode::OK : NPersQueue::NErrorCode::PRECONDITION_FAILED, ordinary.ShortDebugString());
        UNIT_ASSERT_EQUAL(Commit(context, "replicator").GetErrorCode(), NPersQueue::NErrorCode::OK);
        UNIT_ASSERT_EQUAL(Commit(context, "replicator", true).GetErrorCode(), NPersQueue::NErrorCode::PRECONDITION_FAILED);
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
    Y_UNIT_TEST(PreparedModeWaitsForPlanAndActualPartitionApplication) {
        TTestContext context;
        TFinalizer finalizer(context);
        context.Prepare();
        PrepareTopic({.deleteTime = 10000, .partitions = 2}, {}, context);
        constexpr ui64 txId = 900001;
        const auto prepared = PrepareMode(context, txId, 1, true);
        UNIT_ASSERT_VALUES_EQUAL(prepared.GetStatus(), NKikimrPQ::TEvProposeTransactionResult::PREPARED);
        CmdWrite(0, "source", {{1, "before plan"}}, context);
        NActors::TBlockEvents<TEvPQ::TEvDatabaseReadOnlyApplied> applied(*context.Runtime);
        NActors::TBlockEvents<TEvPersQueue::TEvProposeTransactionResult> completed(*context.Runtime, [](const auto& event) {
            return event->Get()->Record.GetStatus() == NKikimrPQ::TEvProposeTransactionResult::COMPLETE;
        });
        PlanMode(context, txId, prepared.GetMinStep());
        context.Runtime->WaitFor("all partition applications", [&] { return applied.size() == 2; });
        UNIT_ASSERT(completed.empty());
        UNIT_ASSERT_EQUAL(WriteRejected(context, 0).GetErrorCode(), NPersQueue::NErrorCode::PRECONDITION_FAILED);
        applied.Unblock(1);
        context.Runtime->SimulateSleep(TDuration::MilliSeconds(100));
        UNIT_ASSERT(completed.empty());
        applied.Stop().Unblock();
        context.Runtime->WaitFor("durable mode COMPLETE", [&] { return !completed.empty(); });
        completed.Stop().Unblock();
        WaitReadOnly(context, 1, true);
        WaitReadOnly(context, 2, false);
        CmdWrite(0, "source", {{2, "after open"}}, context);
    }

    Y_UNIT_TEST(ModeWaitsBehindEarlierTransactionWithPartitionPredicates) {
        TTestContext context;
        TFinalizer finalizer(context);
        context.Prepare();
        PrepareTopic({.deleteTime = 10000, .partitions = 1}, {{.Name = "reader"}}, context);
        CmdWrite(0, "source", {{1, "before mode"}}, context);
        constexpr ui64 dataTxId = 940010;
        auto proposal = MakeHolder<TEvPersQueue::TEvProposeTransaction>();
        proposal->MutableRecord()->SetTxId(dataTxId);
        ActorIdToProto(context.Edge, proposal->MutableRecord()->MutableSourceActor());
        auto& data = *proposal->MutableRecord()->MutableData();
        data.SetOp(NKikimrPQ::TDataTransaction::Commit);
        auto& operation = *data.AddOperations();
        operation.SetPartitionId(0);
        auto& read = *operation.MutableRead()->MutableTopic();
        read.SetConsumer("reader");
        read.SetCommitOffsetsBegin(0);
        read.SetCommitOffsetsEnd(1);
        context.Runtime->SendToPipe(context.TabletId, context.Edge, proposal.Release(), 0, GetPipeConfigWithRetries());
        const auto prepared = WaitForModeResult(context, dataTxId);
        UNIT_ASSERT_VALUES_EQUAL(prepared.GetStatus(), NKikimrPQ::TEvProposeTransactionResult::PREPARED);
        NActors::TBlockEvents<TEvPQ::TEvTxCalcPredicateResult> predicates(*context.Runtime, [=](const auto& event) {
            return event->Get()->TxId == dataTxId;
        });
        PlanMode(context, dataTxId, prepared.GetMinStep());
        context.Runtime->WaitFor("earlier transaction predicate", [&] { return !predicates.empty(); });
        constexpr ui64 modeTxId = 940011;
        const auto mode = PrepareMode(context, modeTxId, 1, true);
        UNIT_ASSERT_VALUES_EQUAL(mode.GetStatus(), NKikimrPQ::TEvProposeTransactionResult::PREPARED);
        NActors::TBlockEvents<TEvPersQueue::TEvProposeTransactionResult> completed(*context.Runtime, [=](const auto& event) {
            return event->Get()->Record.GetTxId() == modeTxId
                && event->Get()->Record.GetStatus() == NKikimrPQ::TEvProposeTransactionResult::COMPLETE;
        });
        PlanMode(context, modeTxId, mode.GetMinStep());
        context.Runtime->SimulateSleep(TDuration::MilliSeconds(100));
        UNIT_ASSERT(completed.empty());
        predicates.Stop().Unblock();
        const auto earlier = context.Runtime->GrabEdgeEventRethrow<TEvPersQueue::TEvProposeTransactionResult>(context.Edge)->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(earlier.GetTxId(), dataTxId);
        UNIT_ASSERT_VALUES_EQUAL(earlier.GetStatus(), NKikimrPQ::TEvProposeTransactionResult::COMPLETE);
        context.Runtime->WaitFor("mode after earlier transaction", [&] { return !completed.empty(); });
        completed.Stop().Unblock();
        WaitModeApplied(context, modeTxId, 1, true);
        UNIT_ASSERT_EQUAL(WriteRejected(context, 0).GetErrorCode(), NPersQueue::NErrorCode::PRECONDITION_FAILED);
        WaitReadOnly(context, 2, false);
        CmdWrite(0, "source", {{2, "after mode"}}, context);
    }

    Y_UNIT_TEST_TWIN(AppliedModeRecoversBeforePartitionAcknowledgements, readOnly) {
        TTestContext context;
        TFinalizer finalizer(context);
        context.Prepare();
        PrepareTopic({.deleteTime = 10000, .partitions = 2}, {}, context);
        if (!readOnly) {
            WaitReadOnly(context, 1, true);
        }
        const ui64 version = readOnly ? 1 : 2;
        constexpr ui64 txId = 940001;
        const auto prepared = PrepareMode(context, txId, version, readOnly);
        UNIT_ASSERT_VALUES_EQUAL(prepared.GetStatus(), NKikimrPQ::TEvProposeTransactionResult::PREPARED);
        NActors::TBlockEvents<TEvPQ::TEvDatabaseReadOnlyApplied> applied(*context.Runtime, [=](const auto& event) {
            return event->Get()->Version == version && event->Get()->ReadOnly == readOnly;
        });
        NActors::TBlockEvents<TEvPersQueue::TEvProposeTransactionResult> completed(*context.Runtime, [=](const auto& event) {
            return event->Get()->Record.GetTxId() == txId
                && event->Get()->Record.GetStatus() == NKikimrPQ::TEvProposeTransactionResult::COMPLETE;
        });
        PlanMode(context, txId, prepared.GetMinStep());
        context.Runtime->WaitFor("mode persisted and sent to both partitions", [&] { return applied.size() >= 2; });
        UNIT_ASSERT(completed.empty());
        const auto stored = ReadModeTransaction(context, txId);
        UNIT_ASSERT_EQUAL_C(stored.GetState(), NKikimrPQ::TTransaction::PREPARED, stored.ShortDebugString());
        UNIT_ASSERT(!stored.HasStep());
        // Drop replies addressed to the old tablet. After reboot, retain the
        // fresh application ACKs as well: restoring the plan is not completion.
        applied.clear();
        PQTabletRestart(context);
        context.Runtime->WaitFor("recovered partition applications", [&] { return applied.size() >= 2; });
        const auto pending = GetModeStatus(context, txId, version, readOnly);
        UNIT_ASSERT_VALUES_EQUAL(pending.GetStatus(), ui32(Ydb::StatusIds::SUCCESS));
        UNIT_ASSERT(!pending.GetModeApplied());
        UNIT_ASSERT(!pending.GetReady());
        UNIT_ASSERT(completed.empty());
        applied.Stop().Unblock();
        // There is deliberately no second PlanMode call after the restart.
        WaitModeApplied(context, txId, version, readOnly);
        context.Runtime->WaitFor("recovered COMPLETE", [&] { return !completed.empty(); });
        completed.Stop().Unblock();
        WaitReadOnly(context, version + 1, false);
        CmdWrite(0, "source", {{1, "after recovery"}}, context);
    }

    Y_UNIT_TEST_TWIN(LostCompleteRecoversAfterPlanAckBeforeTransactionDeletion, readOnly) {
        TTestContext context;
        TFinalizer finalizer(context);
        context.Prepare();
        PrepareTopic({.deleteTime = 10000, .partitions = 2}, {}, context);
        if (!readOnly) {
            WaitReadOnly(context, 1, true);
        }
        const ui64 version = readOnly ? 1 : 2;
        constexpr ui64 txId = 940002;
        const auto prepared = PrepareMode(context, txId, version, readOnly);
        UNIT_ASSERT_VALUES_EQUAL(prepared.GetStatus(), NKikimrPQ::TEvProposeTransactionResult::PREPARED);
        NActors::TBlockEvents<TEvKeyValue::TEvRequest> deletion(*context.Runtime, [=](const auto& event) {
            for (const auto& command : event->Get()->Record.GetCmdDeleteRange()) {
                if (command.GetRange().GetFrom() == GetTxKey(txId)
                    && command.GetRange().GetTo() == GetTxKey(txId + 1))
                {
                    return true;
                }
            }
            return false;
        });
        bool completeLost = false;
        auto responses = context.Runtime->AddObserver<TEvPersQueue::TEvProposeTransactionResult>([&](auto& event) {
            if (event->Get()->Record.GetTxId() == txId
                && event->Get()->Record.GetStatus() == NKikimrPQ::TEvProposeTransactionResult::COMPLETE)
            {
                completeLost = true;
                event.Reset();
            }
        });
        bool planAcknowledged = false;
        auto planAcks = context.Runtime->AddObserver<TEvTxProcessing::TEvPlanStepAck>([&](auto& event) {
            if (event->Get()->Record.GetTabletId() == context.TabletId
                && event->Get()->Record.GetStep() == prepared.GetMinStep())
            {
                for (auto acknowledged : event->Get()->Record.GetTxId()) {
                    planAcknowledged |= acknowledged == txId;
                }
            }
        });
        PlanMode(context, txId, prepared.GetMinStep());
        context.Runtime->WaitFor("lost COMPLETE, acknowledged plan and blocked deletion", [&] {
            return completeLost && planAcknowledged && !deletion.empty();
        });
        const auto stored = ReadModeTransaction(context, txId);
        UNIT_ASSERT_EQUAL_C(stored.GetState(), NKikimrPQ::TTransaction::PREPARED, stored.ShortDebugString());
        UNIT_ASSERT(!stored.HasStep());
        // The deletion never reached KV. Discard its old actor's request and
        // recover exclusively from durable state, without replaying the plan.
        deletion.Stop();
        deletion.clear();
        PQTabletRestart(context);
        WaitModeApplied(context, txId, version, readOnly);
        UNIT_ASSERT(!GetTabletKeys(context).contains(GetTxKey(txId)));
        if (readOnly) {
            UNIT_ASSERT_EQUAL(WriteRejected(context, 0).GetErrorCode(), NPersQueue::NErrorCode::PRECONDITION_FAILED);
        } else {
            CmdWrite(0, "source", {{1, "OPEN recovered"}}, context);
        }
        // Recovery must also leave the transaction machinery usable by the
        // following transition, rather than only faking ModeApplied=true.
        WaitReadOnly(context, version + 1, !readOnly);
        WaitReadOnly(context, version + 2, false);
        CmdWrite(0, "source", {{2, "following transition"}}, context);
    }

    Y_UNIT_TEST(CancelledVersionSurvivesRestartAndRejectsLatePrepare) {
        TTestContext context;
        TFinalizer finalizer(context);
        context.Prepare();
        PrepareTopic({.deleteTime = 10000, .partitions = 1}, {}, context);
        constexpr ui64 txId = 900002;
        auto cancel = MakeHolder<TEvDataShard::TEvCancelTransactionProposal>(txId);
        cancel->Record.SetDatabaseReadOnlyVersion(1);
        cancel->Record.SetSchemeShardId(100);
        cancel->Record.SetDomainOwnerId(100);
        cancel->Record.SetDomainLocalPathId(1);
        cancel->Record.SetDatabasePath("/Root/PQ");
        context.Runtime->SendToPipe(context.TabletId, context.Edge, cancel.Release(), 0, GetPipeConfigWithRetries());
        // Observe the committed watermark, not a local send or a sleep.
        bool committed = false;
        for (size_t attempt = 0; attempt < 300; ++attempt) {
            auto attach = MakeHolder<TEvDataShard::TEvProposeTransactionAttach>();
            attach->Record.SetTxId(txId);
            attach->Record.SetTabletId(context.TabletId);
            context.Runtime->SendToPipe(context.TabletId, context.Edge, attach.Release(), 0, GetPipeConfigWithRetries());
            const auto response = context.Runtime->GrabEdgeEventRethrow<TEvDataShard::TEvProposeTransactionAttachResult>(context.Edge);
            if (response->Get()->Record.GetDatabaseReadOnlyCancelledVersion() == 1) {
                UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetStatus(), NKikimrProto::NODATA);
                committed = true;
                break;
            }
            context.Runtime->SimulateSleep(TDuration::MilliSeconds(10));
        }
        UNIT_ASSERT(committed);
        PQTabletRestart(context);
        const auto stale = PrepareMode(context, txId, 1, true);
        UNIT_ASSERT_VALUES_EQUAL_C(stale.GetStatus(), NKikimrPQ::TEvProposeTransactionResult::ABORTED, stale.ShortDebugString());
        CmdWrite(0, "source", {{1, "not fenced by cancelled prepare"}}, context);
        WaitReadOnly(context, 2, true);
        WaitReadOnly(context, 3, false);
    }

    Y_UNIT_TEST(OnlyNativeReplicationDistributedCommitsMayPrepareAfterReadOnly) {
        TTestContext context;
        TFinalizer finalizer(context);
        context.Prepare();
        PrepareTopic({.deleteTime = 10000, .partitions = 1}, {
            {.Name = "reader"}, {.Name = "replicator", .Type = NKikimrPQ::TPQTabletConfig::CONSUMER_TYPE_REPLICATION}}, context);
        CmdWrite(0, "source", {{1, "data"}}, context);
        WaitReadOnly(context, 1, true);
        auto propose = [&](ui64 txId, const TString& consumer, bool force, bool mixed) {
            auto request = MakeHolder<TEvPersQueue::TEvProposeTransaction>();
            request->MutableRecord()->SetTxId(txId);
            ActorIdToProto(context.Edge, request->MutableRecord()->MutableSourceActor());
            auto& data = *request->MutableRecord()->MutableData();
            data.SetOp(NKikimrPQ::TDataTransaction::Commit);
            auto& operation = *data.AddOperations();
            operation.SetPartitionId(0);
            auto& read = *operation.MutableRead()->MutableTopic();
            read.SetConsumer(consumer);
            read.SetCommitOffsetsBegin(0);
            read.SetCommitOffsetsEnd(1);
            read.SetForceCommit(force);
            if (mixed) {
                auto* ordinary = data.AddOperations();
                ordinary->CopyFrom(operation);
                ordinary->MutableRead()->MutableTopic()->SetForceCommit(false);
            }
            context.Runtime->SendToPipe(context.TabletId, context.Edge, request.Release(), 0, GetPipeConfigWithRetries());
            return WaitForModeResult(context, txId);
        };
        for (const auto& test : {std::make_tuple("reader", true, false), std::make_tuple("replicator", false, false),
                std::make_tuple("replicator", true, true)})
        {
            static ui64 rejectedTxId = 910000;
            const auto rejected = propose(++rejectedTxId, std::get<0>(test), std::get<1>(test), std::get<2>(test));
            UNIT_ASSERT_VALUES_EQUAL_C(rejected.GetStatus(), NKikimrPQ::TEvProposeTransactionResult::ABORTED, rejected.ShortDebugString());
        }
        constexpr ui64 acceptedTxId = 920000;
        const auto accepted = propose(acceptedTxId, "replicator", true, false);
        UNIT_ASSERT_VALUES_EQUAL_C(accepted.GetStatus(), NKikimrPQ::TEvProposeTransactionResult::PREPARED, accepted.ShortDebugString());
        PlanMode(context, acceptedTxId, accepted.GetMinStep() + 1);
        const auto complete = WaitForModeResult(context, acceptedTxId);
        UNIT_ASSERT_VALUES_EQUAL(complete.GetStatus(), NKikimrPQ::TEvProposeTransactionResult::COMPLETE);
    }

    Y_UNIT_TEST(ClientHeartbeatCannotBypassReadOnlyWriteAdmission) {
        TTestContext context;
        TFinalizer finalizer(context);
        context.Prepare();
        PrepareTopic({.deleteTime = 10000, .partitions = 1}, {}, context);
        WaitReadOnly(context, 1, true);
        auto request = MakeHolder<TEvPersQueue::TEvRequest>();
        request->Record.MutablePartitionRequest()->SetPartition(0);
        request->Record.MutablePartitionRequest()->MutableCmdEmitHeartbeat();
        context.Runtime->SendToPipe(context.TabletId, context.Edge, request.Release(), 0, GetPipeConfigWithRetries());
        const auto response = context.Runtime->GrabEdgeEventRethrow<TEvPersQueue::TEvResponse>(context.Edge);
        UNIT_ASSERT_EQUAL(response->Get()->Record.GetErrorCode(), NPersQueue::NErrorCode::PRECONDITION_FAILED);
    }

    Y_UNIT_TEST(LegacyTopicOwnerRequiresTrustedSchemeCacheMembership) {
        TTestContext context;
        TFinalizer finalizer(context);
        context.Prepare();
        PrepareTopic({.deleteTime = 10000, .partitions = 1}, {}, context, false);
        const auto cache = context.Runtime->AllocateEdgeActor();
        context.Runtime->RegisterService(MakeSchemeCacheID(), cache);
        auto replyNavigation = [&](bool correctMembership) {
            auto event = context.Runtime->GrabEdgeEventRethrow<TEvTxProxySchemeCache::TEvNavigateKeySet>(cache);
            auto request = std::move(event->Get()->Request);
            auto& entry = request->ResultSet.front();
            entry.Status = NSchemeCache::TSchemeCacheNavigate::EStatus::Ok;
            entry.DomainInfo = new NSchemeCache::TDomainInfo(TPathId(100, 1), TPathId(100, 1));
            auto group = MakeIntrusive<NSchemeCache::TSchemeCacheNavigate::TPQGroupInfo>();
            group->Description.AddPartitions()->SetTabletId(correctMembership ? context.TabletId : context.TabletId + 1);
            entry.PQGroupInfo = std::move(group);
            context.Runtime->Send(new IEventHandle(event->Sender, cache,
                new TEvTxProxySchemeCache::TEvNavigateKeySetResult(request.Release())), 0, true);
        };
        const auto unverified = PrepareMode(context, 930000, 1, true);
        UNIT_ASSERT_VALUES_EQUAL(unverified.GetStatus(), NKikimrPQ::TEvProposeTransactionResult::OVERLOADED);
        replyNavigation(false);
        CmdWrite(0, "source", {{1, "still writable"}}, context);
        context.Runtime->SimulateSleep(TDuration::Seconds(1)); // Identity lookup retry interval.
        const auto unresolved = PrepareMode(context, 930001, 1, true);
        UNIT_ASSERT_VALUES_EQUAL(unresolved.GetStatus(), NKikimrPQ::TEvProposeTransactionResult::OVERLOADED);
        replyNavigation(true);
        const auto prepared = PrepareMode(context, 930001, 1, true);
        UNIT_ASSERT_VALUES_EQUAL_C(prepared.GetStatus(), NKikimrPQ::TEvProposeTransactionResult::PREPARED,
            prepared.ShortDebugString());
        PlanMode(context, 930001, prepared.GetMinStep());
        const auto complete = WaitForModeResult(context, 930001);
        UNIT_ASSERT_VALUES_EQUAL(complete.GetStatus(), NKikimrPQ::TEvProposeTransactionResult::COMPLETE);
        WaitReadOnly(context, 1, true);
        UNIT_ASSERT_EQUAL(WriteRejected(context, 0).GetErrorCode(), NPersQueue::NErrorCode::PRECONDITION_FAILED);
        PQTabletRestart(context);
        WaitReadOnly(context, 1, true);
    }

    Y_UNIT_TEST(RepeatedModePrepareWaitsForDurablePrepared) {
        TTestContext context;
        TFinalizer finalizer(context);
        context.Prepare();
        PrepareTopic({.deleteTime = 10000, .partitions = 1}, {}, context);
        constexpr ui64 txId = 970006;
        const auto tablet = ResolveTablet(*context.Runtime, context.TabletId);
        const auto source = context.Runtime->AllocateEdgeActor();
        bool retryReceived = false;
        auto requests = context.Runtime->AddObserver<TEvPersQueue::TEvProposeTransaction>([&](auto& event) {
            if (event->GetRecipientRewrite() == tablet && event->Get()->GetRecord().GetTxId() == txId
                && ActorIdFromProto(event->Get()->GetRecord().GetSourceActor()) == source)
            {
                retryReceived = true;
            }
        });
        NActors::TBlockEvents<TEvKeyValue::TEvRequest> persistence(*context.Runtime, [=](const auto& event) {
            return event->Sender == tablet && AnyOf(event->Get()->Record.GetCmdWrite(), [=](const auto& command) {
                return command.GetKey() == GetTxKey(txId);
            });
        });
        NActors::TBlockEvents<TEvPersQueue::TEvProposeTransactionResult> prepared(*context.Runtime, [=](const auto& event) {
            return event->Get()->Record.GetTxId() == txId
                && event->Get()->Record.GetStatus() == NKikimrPQ::TEvProposeTransactionResult::PREPARED;
        });
        auto first = MakeModeProposal(txId, 1, true, context.Edge);
        context.Runtime->SendToPipe(context.TabletId, context.Edge, first.Release(), 0, GetPipeConfigWithRetries());
        context.Runtime->WaitFor("prepare persistence blocked", [&] { return !persistence.empty(); });
        auto retry = MakeModeProposal(txId, 1, true, source);
        context.Runtime->SendToPipe(context.TabletId, source, retry.Release(), 0, GetPipeConfigWithRetries());
        context.Runtime->WaitFor("retry received before persistence", [&] { return retryReceived; });
        UNIT_ASSERT(prepared.empty());
        persistence.Stop().Unblock();
        context.Runtime->WaitFor("both prepares acknowledged after persistence", [&] { return prepared.size() == 2; });
        prepared.Stop().Unblock();
        const auto original = context.Runtime->GrabEdgeEventRethrow<TEvPersQueue::TEvProposeTransactionResult>(context.Edge);
        const auto repeated = context.Runtime->GrabEdgeEventRethrow<TEvPersQueue::TEvProposeTransactionResult>(source);
        UNIT_ASSERT_VALUES_EQUAL(original->Get()->Record.GetMinStep(), repeated->Get()->Record.GetMinStep());
        PlanMode(context, txId, original->Get()->Record.GetMinStep());
        const auto complete = context.Runtime->GrabEdgeEventRethrow<TEvPersQueue::TEvProposeTransactionResult>(source);
        UNIT_ASSERT_VALUES_EQUAL(complete->Get()->Record.GetStatus(), NKikimrPQ::TEvProposeTransactionResult::COMPLETE);
        WaitModeApplied(context, txId, 1, true);
        UNIT_ASSERT_VALUES_EQUAL(ResolveTablet(*context.Runtime, context.TabletId), tablet);
        WaitReadOnly(context, 2, false);
    }

    Y_UNIT_TEST_QUAD(RepeatedModePrepareWaitsForPartitionAcknowledgements, readOnly, queuedRetry) {
        TTestContext context;
        TFinalizer finalizer(context);
        context.Prepare();
        PrepareTopic({.deleteTime = 10000, .partitions = 2}, {}, context);
        if (!readOnly) {
            WaitReadOnly(context, 1, true);
        }
        const ui64 version = readOnly ? 1 : 2;
        constexpr ui64 txId = 970001;
        const auto prepared = PrepareMode(context, txId, version, readOnly);
        UNIT_ASSERT_VALUES_EQUAL(prepared.GetStatus(), NKikimrPQ::TEvProposeTransactionResult::PREPARED);
        const auto tablet = ResolveTablet(*context.Runtime, context.TabletId);
        const auto retrySource = context.Runtime->AllocateEdgeActor();
        bool retryReceived = false;
        auto requests = context.Runtime->AddObserver<TEvPersQueue::TEvProposeTransaction>([&](auto& event) {
            if (event->GetRecipientRewrite() == tablet && event->Get()->GetRecord().GetTxId() == txId
                && ActorIdFromProto(event->Get()->GetRecord().GetSourceActor()) == retrySource)
            {
                retryReceived = true;
            }
        });
        NActors::TBlockEvents<TEvPQ::TEvDatabaseReadOnlyApplied> applied(*context.Runtime, [=](const auto& event) {
            return event->Get()->Version == version && event->Get()->ReadOnly == readOnly;
        });
        NActors::TBlockEvents<TEvPersQueue::TEvProposeTransactionResult> completed(*context.Runtime, [=](const auto& event) {
            return event->Get()->Record.GetTxId() == txId
                && event->Get()->Record.GetStatus() == NKikimrPQ::TEvProposeTransactionResult::COMPLETE;
        });
        NActors::TBlockEvents<TEvKeyValue::TEvRequest> prepareCycle(*context.Runtime, [&](const auto& event) {
            return queuedRetry && event->Sender == tablet
                && AnyOf(event->Get()->Record.GetCmdWrite(), [](const auto& command) { return command.GetKey() == "_txinfo"; });
        });
        auto sendRetry = [&] {
            auto proposal = MakeModeProposal(txId, version, readOnly, retrySource);
            context.Runtime->SendToPipe(context.TabletId, retrySource, proposal.Release(), 0, GetPipeConfigWithRetries());
        };
        if (queuedRetry) {
            // Start an ordinary prepare-response write cycle and keep it busy.
            // A second retry is admitted while PREPARED but dequeued after plan.
            auto first = MakeModeProposal(txId, version, readOnly, context.Edge);
            context.Runtime->SendToPipe(context.TabletId, context.Edge, first.Release(), 0, GetPipeConfigWithRetries());
            context.Runtime->WaitFor("prepare response write cycle", [&] { return !prepareCycle.empty(); });
            sendRetry();
            context.Runtime->WaitFor("retry queued before plan", [&] { return retryReceived; });
        }
        PlanMode(context, txId, prepared.GetMinStep());
        context.Runtime->WaitFor("mode awaits both partition ACKs", [&] { return applied.size() == 2; });
        if (queuedRetry) {
            prepareCycle.Stop().Unblock();
            const auto response = context.Runtime->GrabEdgeEventRethrow<TEvPersQueue::TEvProposeTransactionResult>(context.Edge);
            UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetStatus(), NKikimrPQ::TEvProposeTransactionResult::PREPARED);
        } else {
            sendRetry();
            context.Runtime->WaitFor("retry received after plan", [&] { return retryReceived; });
        }
        const auto pending = GetModeStatus(context, txId, version, readOnly);
        UNIT_ASSERT_VALUES_EQUAL(pending.GetStatus(), ui32(Ydb::StatusIds::SUCCESS));
        UNIT_ASSERT(!pending.GetModeApplied());
        UNIT_ASSERT(!pending.GetReady());
        UNIT_ASSERT(completed.empty());
        UNIT_ASSERT_VALUES_EQUAL(ResolveTablet(*context.Runtime, context.TabletId), tablet);
        UNIT_ASSERT_VALUES_EQUAL(applied.size(), 2);
        applied.Stop().Unblock();
        context.Runtime->WaitFor("original transition completes after ACKs", [&] { return !completed.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(completed.front()->GetRecipientRewrite(), retrySource);
        UNIT_ASSERT_VALUES_EQUAL(completed.front()->Get()->Record.GetStep(), prepared.GetMinStep());
        completed.Stop().Unblock();
        const auto complete = context.Runtime->GrabEdgeEventRethrow<TEvPersQueue::TEvProposeTransactionResult>(retrySource);
        UNIT_ASSERT_VALUES_EQUAL(complete->Get()->Record.GetTxId(), txId);
        WaitModeApplied(context, txId, version, readOnly);
        WaitReadOnly(context, version + 1, false);
        CmdWrite(0, "source", {{1, "after repeated prepare"}}, context);
    }

    Y_UNIT_TEST(RepeatedModePrepareRejectsDifferentPayload) {
        TTestContext context;
        TFinalizer finalizer(context);
        context.Prepare();
        PrepareTopic({.deleteTime = 10000, .partitions = 1}, {}, context);
        constexpr ui64 txId = 970002;
        const auto prepared = PrepareMode(context, txId, 1, true);
        UNIT_ASSERT_VALUES_EQUAL(prepared.GetStatus(), NKikimrPQ::TEvProposeTransactionResult::PREPARED);
        const auto tablet = ResolveTablet(*context.Runtime, context.TabletId);
        const auto source = context.Runtime->AllocateEdgeActor();
        for (const auto* field : {"version", "read_only", "domain", "cdc", "replication", "missing_read_only"}) {
            auto proposal = MakeModeProposal(txId, 1, true, source);
            auto& mode = *proposal->MutableRecord()->MutableDatabaseReadOnly();
            if (TStringBuf(field) == "version") {
                mode.SetVersion(2);
            } else if (TStringBuf(field) == "read_only") {
                mode.SetReadOnly(false);
            } else if (TStringBuf(field) == "domain") {
                mode.SetDomainPathId(2);
            } else if (TStringBuf(field) == "cdc") {
                mode.SetCdcTopic(true);
            } else if (TStringBuf(field) == "replication") {
                mode.SetAsyncReplication(true);
            } else {
                mode.ClearReadOnly();
            }
            context.Runtime->SendToPipe(context.TabletId, source, proposal.Release(), 0, GetPipeConfigWithRetries());
            const auto rejected = context.Runtime->GrabEdgeEventRethrow<TEvPersQueue::TEvProposeTransactionResult>(source);
            UNIT_ASSERT_VALUES_EQUAL_C(rejected->Get()->Record.GetStatus(), NKikimrPQ::TEvProposeTransactionResult::ABORTED, field);
        }
        CancelMode(context, txId, 2); // A different version cannot cancel this proposal.
        const auto attached = AttachMode(context, txId, source);
        UNIT_ASSERT_VALUES_EQUAL(attached.GetStatus(), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(attached.GetDatabaseReadOnlyCancelledVersion(), 0);
        const auto repeated = PrepareMode(context, txId, 1, true);
        UNIT_ASSERT_VALUES_EQUAL(repeated.GetStatus(), NKikimrPQ::TEvProposeTransactionResult::PREPARED);
        UNIT_ASSERT_VALUES_EQUAL(repeated.GetMinStep(), prepared.GetMinStep());
        PlanMode(context, txId, prepared.GetMinStep());
        const auto completed = context.Runtime->GrabEdgeEventRethrow<TEvPersQueue::TEvProposeTransactionResult>(context.Edge);
        UNIT_ASSERT_VALUES_EQUAL(completed->Get()->Record.GetStatus(), NKikimrPQ::TEvProposeTransactionResult::COMPLETE);
        WaitModeApplied(context, txId, 1, true);
        UNIT_ASSERT_VALUES_EQUAL(ResolveTablet(*context.Runtime, context.TabletId), tablet);
        WaitReadOnly(context, 2, false);
    }

    Y_UNIT_TEST(ModeProposalAndCancellationCannotReuseDataTransactionId) {
        TTestContext context;
        TFinalizer finalizer(context);
        context.Prepare();
        PrepareTopic({.deleteTime = 10000, .partitions = 1}, {{.Name = "reader"}}, context);
        CmdWrite(0, "source", {{1, "before data transaction"}}, context);
        constexpr ui64 txId = 970005;
        auto data = MakeHolder<TEvPersQueue::TEvProposeTransaction>();
        data->MutableRecord()->SetTxId(txId);
        ActorIdToProto(context.Edge, data->MutableRecord()->MutableSourceActor());
        auto& body = *data->MutableRecord()->MutableData();
        body.SetOp(NKikimrPQ::TDataTransaction::Commit);
        auto& operation = *body.AddOperations();
        operation.SetPartitionId(0);
        auto& read = *operation.MutableRead()->MutableTopic();
        read.SetConsumer("reader");
        read.SetCommitOffsetsBegin(0);
        read.SetCommitOffsetsEnd(1);
        context.Runtime->SendToPipe(context.TabletId, context.Edge, data.Release(), 0, GetPipeConfigWithRetries());
        const auto prepared = WaitForModeResult(context, txId);
        UNIT_ASSERT_VALUES_EQUAL(prepared.GetStatus(), NKikimrPQ::TEvProposeTransactionResult::PREPARED);
        const auto source = context.Runtime->AllocateEdgeActor();
        auto mode = MakeModeProposal(txId, 1, true, source);
        context.Runtime->SendToPipe(context.TabletId, source, mode.Release(), 0, GetPipeConfigWithRetries());
        const auto rejected = context.Runtime->GrabEdgeEventRethrow<TEvPersQueue::TEvProposeTransactionResult>(source);
        UNIT_ASSERT_VALUES_EQUAL(rejected->Get()->Record.GetStatus(), NKikimrPQ::TEvProposeTransactionResult::ABORTED);
        CancelMode(context, txId, 1);
        const auto attached = AttachMode(context, txId, context.Edge);
        UNIT_ASSERT_VALUES_EQUAL(attached.GetStatus(), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(attached.GetDatabaseReadOnlyCancelledVersion(), 0);
        PlanMode(context, txId, prepared.GetMinStep());
        const auto completed = context.Runtime->GrabEdgeEventRethrow<TEvPersQueue::TEvProposeTransactionResult>(context.Edge);
        UNIT_ASSERT_VALUES_EQUAL(completed->Get()->Record.GetStatus(), NKikimrPQ::TEvProposeTransactionResult::COMPLETE);
        CmdWrite(0, "source", {{2, "data transaction completed without a mode fence"}}, context);
    }

    Y_UNIT_TEST(RepeatedModePrepareReturnsResultWhileDeletingCompletedTransaction) {
        TTestContext context;
        TFinalizer finalizer(context);
        context.Prepare();
        PrepareTopic({.deleteTime = 10000, .partitions = 1}, {}, context);
        constexpr ui64 txId = 970003;
        const auto prepared = PrepareMode(context, txId, 1, true);
        UNIT_ASSERT_VALUES_EQUAL(prepared.GetStatus(), NKikimrPQ::TEvProposeTransactionResult::PREPARED);
        const auto tablet = ResolveTablet(*context.Runtime, context.TabletId);
        NActors::TBlockEvents<TEvKeyValue::TEvRequest> deletion(*context.Runtime, [=](const auto& event) {
            return AnyOf(event->Get()->Record.GetCmdDeleteRange(), [=](const auto& command) {
                return command.GetRange().GetFrom() == GetTxKey(txId)
                    && command.GetRange().GetTo() == GetTxKey(txId + 1);
            });
        });
        PlanMode(context, txId, prepared.GetMinStep());
        const auto completed = context.Runtime->GrabEdgeEventRethrow<TEvPersQueue::TEvProposeTransactionResult>(context.Edge);
        UNIT_ASSERT_VALUES_EQUAL(completed->Get()->Record.GetStatus(), NKikimrPQ::TEvProposeTransactionResult::COMPLETE);
        context.Runtime->WaitFor("completed transaction deletion pending", [&] { return !deletion.empty(); });
        const auto source = context.Runtime->AllocateEdgeActor();
        auto retry = MakeModeProposal(txId, 1, true, source);
        context.Runtime->SendToPipe(context.TabletId, source, retry.Release(), 0, GetPipeConfigWithRetries());
        const auto repeated = context.Runtime->GrabEdgeEventRethrow<TEvPersQueue::TEvProposeTransactionResult>(source);
        UNIT_ASSERT_VALUES_EQUAL(repeated->Get()->Record.GetStatus(), NKikimrPQ::TEvProposeTransactionResult::COMPLETE);
        UNIT_ASSERT_VALUES_EQUAL(repeated->Get()->Record.GetStep(), prepared.GetMinStep());
        UNIT_ASSERT_VALUES_EQUAL(ResolveTablet(*context.Runtime, context.TabletId), tablet);
        deletion.Stop().Unblock();
        WaitModeApplied(context, txId, 1, true);
        WaitReadOnly(context, 2, false);
    }

    Y_UNIT_TEST_TWIN(RepeatedModeCancellationWaitsForDeletion, restart) {
        TTestContext context;
        TFinalizer finalizer(context);
        context.Prepare();
        PrepareTopic({.deleteTime = 10000, .partitions = 1}, {}, context);
        constexpr ui64 txId = 970004;
        const auto prepared = PrepareMode(context, txId, 1, true);
        UNIT_ASSERT_VALUES_EQUAL(prepared.GetStatus(), NKikimrPQ::TEvProposeTransactionResult::PREPARED);
        const auto tablet = ResolveTablet(*context.Runtime, context.TabletId);
        ui64 cancellationCookie = 0;
        auto writes = context.Runtime->AddObserver<TEvKeyValue::TEvRequest>([&](auto& event) {
            if (event->Sender == tablet && AnyOf(event->Get()->Record.GetCmdWrite(), [](const auto& command) {
                    return command.GetKey() == "_database_read_only";
                }))
            {
                cancellationCookie = event->Get()->Record.GetCookie();
            }
        });
        NActors::TBlockEvents<TEvKeyValue::TEvResponse> watermark(*context.Runtime, [&](const auto& event) {
            return cancellationCookie && event->GetRecipientRewrite() == tablet
                && event->Get()->Record.GetCookie() == cancellationCookie;
        });
        NActors::TBlockEvents<TEvKeyValue::TEvRequest> deletion(*context.Runtime, [=](const auto& event) {
            return AnyOf(event->Get()->Record.GetCmdDeleteRange(), [=](const auto& command) {
                return command.GetRange().GetFrom() == GetTxKey(txId)
                    && command.GetRange().GetTo() == GetTxKey(txId + 1);
            });
        });
        CancelMode(context, txId, 1);
        context.Runtime->WaitFor("cancellation watermark and transaction deletion blocked", [&] {
            return !watermark.empty() && !deletion.empty();
        });
        const auto source = context.Runtime->AllocateEdgeActor();
        const auto before = AttachMode(context, txId, source);
        UNIT_ASSERT_VALUES_EQUAL(before.GetStatus(), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(before.GetDatabaseReadOnlyCancelledVersion(), 0);
        CancelMode(context, txId, 1);
        const auto stillPending = AttachMode(context, txId, source);
        UNIT_ASSERT_VALUES_EQUAL(stillPending.GetStatus(), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(stillPending.GetDatabaseReadOnlyCancelledVersion(), 0);
        watermark.Stop().Unblock();
        WaitModeCancellation(context, txId, 1, source, false);
        CancelMode(context, txId, 1);
        CancelMode(context, txId, 1);
        const auto cancelled = AttachMode(context, txId, source);
        UNIT_ASSERT_VALUES_EQUAL(cancelled.GetStatus(), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(cancelled.GetDatabaseReadOnlyCancelledVersion(), 1);
        UNIT_ASSERT_VALUES_EQUAL(deletion.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(ResolveTablet(*context.Runtime, context.TabletId), tablet);
        const auto lateSource = context.Runtime->AllocateEdgeActor();
        auto proposeLate = [&] {
            auto proposal = MakeModeProposal(txId, 1, true, lateSource);
            context.Runtime->SendToPipe(context.TabletId, lateSource, proposal.Release(), 0, GetPipeConfigWithRetries());
            const auto result = context.Runtime->GrabEdgeEventRethrow<TEvPersQueue::TEvProposeTransactionResult>(lateSource);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), NKikimrPQ::TEvProposeTransactionResult::ABORTED);
        };
        proposeLate(); // A cancelled DELETING transaction must not be re-prepared.
        if (restart) {
            // Only the watermark is durable. The prepared transaction survives
            // and must still be deleted by a cancellation retry after reboot.
            deletion.Stop();
            deletion.clear();
            PQTabletRestart(context);
            const auto recovered = AttachMode(context, txId, source);
            UNIT_ASSERT_VALUES_EQUAL(recovered.GetStatus(), NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(recovered.GetDatabaseReadOnlyCancelledVersion(), 1);
            proposeLate();
            CancelMode(context, txId, 1);
        } else {
            deletion.Stop().Unblock();
        }
        WaitModeCancellation(context, txId, 1, source, true);
        proposeLate();
        CmdWrite(0, "source", {{1, "cancelled mode did not install a fence"}}, context);
        WaitReadOnly(context, 2, true);
        WaitReadOnly(context, 3, false);
    }

    Y_UNIT_TEST_QUAD(ImmediateWriteDrainWaitsForWriteInfoAndPersistence, largeMessage, failWriteInfo) {
        TTestContext context;
        TFinalizer finalizer(context);
        context.Prepare();
        PrepareTopic({.deleteTime = 10000, .partitions = 1}, {{.Name = "reader"}}, context);
        auto& runtime = *context.Runtime;
        const auto writer = runtime.AllocateEdgeActor();
        TActorId pipe;
        const auto writeId = SendSupportiveOwnership(context, writer, &pipe);
        const auto owned = runtime.GrabEdgeEventRethrow<TEvPersQueue::TEvResponse>(writer)->Get()->Record;
        UNIT_ASSERT_EQUAL_C(owned.GetErrorCode(), NPersQueue::NErrorCode::OK, owned.ShortDebugString());
        const auto& ownership = owned.GetPartitionResponse().GetCmdGetOwnershipResult();
        const TString payload(largeMessage ? 600 * 1024 : 16, 'x');
        auto write = MakeHolder<TEvPersQueue::TEvRequest>();
        auto& partition = *write->Record.MutablePartitionRequest();
        partition.SetPartition(0);
        partition.SetOwnerCookie(ownership.GetOwnerCookie());
        partition.SetMessageNo(0);
        SetWriteId(partition, writeId);
        ActorIdToProto(pipe, partition.MutablePipeClient());
        auto& command = *partition.AddCmdWrite();
        command.SetSourceId("immediate-drain-source");
        command.SetSeqNo(1);
        command.SetData(payload);
        command.SetUncompressedSize(payload.size());
        command.SetCreateTimeMS(1);
        command.SetDisableDeduplication(true);
        command.SetIgnoreQuotaDeadline(true);
        command.SetExternalOperation(true);
        runtime.SendToPipe(context.TabletId, writer, write.Release(), 0, GetPipeConfigWithRetries(), pipe);
        const auto staged = runtime.GrabEdgeEventRethrow<TEvPersQueue::TEvResponse>(writer);
        UNIT_ASSERT_EQUAL_C(staged->Get()->Record.GetErrorCode(), NPersQueue::NErrorCode::OK,
            staged->Get()->Record.ShortDebugString());

        NActors::TBlockEvents<TEvPQ::TEvGetWriteInfoResponse> writeInfo(runtime);
        auto proposal = MakeHolder<TEvPersQueue::TEvProposeTransaction>();
        auto& record = *proposal->MutableRecord();
        ActorIdToProto(writer, record.MutableSourceActor());
        auto& data = *record.MutableData();
        data.SetOp(NKikimrPQ::TDataTransaction::Commit);
        data.SetImmediate(true);
        SetWriteId(data, writeId);
        auto& operation = *data.AddOperations();
        operation.SetPartitionId(0);
        operation.SetPath("/Root/PQ/topic");
        operation.SetKafkaTransaction(true);
        runtime.SendToPipe(context.TabletId, writer, proposal.Release(), 0, GetPipeConfigWithRetries());
        runtime.WaitFor("immediate commit waiting for WriteInfo", [&] { return !writeInfo.empty(); });
        const auto main = writeInfo.front()->GetRecipientRewrite();
        constexpr ui64 modeTxId = 980001;
        ApplyModeWithPendingImmediate(context, modeTxId);
        UNIT_ASSERT_EQUAL(WriteRejected(context, 0).GetErrorCode(), NPersQueue::NErrorCode::PRECONDITION_FAILED);

        if (failWriteInfo) {
            const auto supportive = writeInfo.front()->Sender;
            writeInfo.Stop().clear();
            runtime.Send(new IEventHandle(main, supportive,
                new TEvPQ::TEvGetWriteInfoError(0, "injected WriteInfo failure")));
        } else {
            NActors::TBlockEvents<TEvKeyValue::TEvResponse> persistence(runtime, [&](const auto& event) {
                return event->GetRecipientRewrite() == main;
            });
            writeInfo.Stop().Unblock();
            runtime.WaitFor("immediate publication waiting for persistence acknowledgement", [&] { return !persistence.empty(); });
            const auto pending = GetModeStatus(context, modeTxId, 1, true);
            UNIT_ASSERT_C(pending.GetModeApplied() && !pending.GetReady(), pending.ShortDebugString());
            persistence.Stop().Unblock();
        }
        const auto committed = runtime.GrabEdgeEventRethrow<TEvPersQueue::TEvProposeTransactionResult>(writer);
        UNIT_ASSERT_VALUES_EQUAL_C(committed->Get()->Record.GetStatus(), failWriteInfo
            ? NKikimrPQ::TEvProposeTransactionResult::ABORTED : NKikimrPQ::TEvProposeTransactionResult::COMPLETE,
            committed->Get()->Record.ShortDebugString());
        auto checkPublishedData = [&] {
            auto request = MakeHolder<TEvPersQueue::TEvRequest>();
            auto& partition = *request->Record.MutablePartitionRequest();
            partition.SetPartition(0);
            auto& read = *partition.MutableCmdRead();
            read.SetOffset(0);
            read.SetClientId("reader");
            read.SetCount(1);
            read.SetBytes(payload.size() + 1024);
            runtime.SendToPipe(context.TabletId, writer, request.Release(), 0, GetPipeConfigWithRetries());
            const auto response = runtime.GrabEdgeEventRethrow<TEvPersQueue::TEvResponse>(writer);
            const auto& record = response->Get()->Record;
            UNIT_ASSERT_EQUAL_C(record.GetErrorCode(), NPersQueue::NErrorCode::OK, record.ShortDebugString());
            UNIT_ASSERT(record.GetPartitionResponse().HasCmdReadResult());
            const auto& result = record.GetPartitionResponse().GetCmdReadResult();
            UNIT_ASSERT_VALUES_EQUAL(result.ResultSize(), failWriteInfo ? 0 : 1);
            if (!failWriteInfo) {
                UNIT_ASSERT_VALUES_EQUAL(result.GetResult(0).GetOffset(), 0);
                UNIT_ASSERT_VALUES_EQUAL(result.GetResult(0).GetData(), payload);
            }
        };
        WaitModeApplied(context, modeTxId, 1, true);
        checkPublishedData();
        PQTabletRestart(context);
        WaitModeApplied(context, modeTxId, 1, true);
        checkPublishedData();
        WaitReadOnly(context, 2, false);
        CmdWrite(0, "source", {{1, "after"}}, context);
    }

    Y_UNIT_TEST(ImmediateOffsetDrainExcludesLaterReplicationCommitsAndKeepsBoundaryOnRetry) {
        TTestContext context;
        TFinalizer finalizer(context);
        context.Prepare();
        PrepareTopic({.deleteTime = 10000, .partitions = 1}, {
            {.Name = "reader"},
            {.Name = "replicator", .Type = NKikimrPQ::TPQTabletConfig::CONSUMER_TYPE_REPLICATION}}, context);
        CmdWrite(0, "source", {{1, "first"}, {2, "second"}}, context);
        auto& runtime = *context.Runtime;
        const auto client = runtime.AllocateEdgeActor();
        const auto replication = runtime.AllocateEdgeActor();
        const auto tablet = ResolveTablet(runtime, context.TabletId);
        TActorId main;
        auto forwarded = runtime.AddObserver<TEvPersQueue::TEvProposeTransaction>([&](auto& event) {
            if (event->Sender == tablet && event->Get()->GetRecord().GetData().GetImmediate()) {
                main = event->GetRecipientRewrite();
            }
        });
        NActors::TBlockEvents<TEvKeyValue::TEvResponse> persistence(runtime, [&](const auto& event) {
            return main && event->GetRecipientRewrite() == main;
        });
        SendImmediateOffsetCommit(context, client, "reader", 0, 1);
        runtime.WaitFor("immediate offset commit waiting for persistence acknowledgement", [&] { return !persistence.empty(); });
        constexpr ui64 modeTxId = 980002;
        ApplyModeWithPendingImmediate(context, modeTxId);
        bool replicationAccepted = false;
        auto accepted = runtime.AddObserver<TEvPersQueue::TEvProposeTransaction>([&](auto& event) {
            replicationAccepted |= event->Sender == tablet && event->GetRecipientRewrite() == main
                && ActorIdFromProto(event->Get()->GetRecord().GetSourceActor()) == replication;
        });
        SendImmediateOffsetCommit(context, replication, "replicator", 0, 2, true);
        runtime.WaitFor("post-fence replication commit accepted by partition", [&] { return replicationAccepted; });
        auto status = MakeHolder<TEvPQ::TEvSubDomainStatus>(false);
        status->Record.SetDatabaseReadOnly(true);
        status->Record.SetDatabaseReadOnlyVersion(1);
        runtime.Send(new IEventHandle(main, tablet, status.Release()));
        runtime.SimulateSleep(TDuration::MilliSeconds(100));
        UNIT_ASSERT(!GetModeStatus(context, modeTxId, 1, true).GetReady());
        persistence.Unblock(1);
        const auto committed = runtime.GrabEdgeEventRethrow<TEvPersQueue::TEvProposeTransactionResult>(client);
        UNIT_ASSERT_VALUES_EQUAL_C(committed->Get()->Record.GetStatus(), NKikimrPQ::TEvProposeTransactionResult::COMPLETE,
            committed->Get()->Record.ShortDebugString());
        runtime.WaitFor("later replication commit still waiting for its own persistence acknowledgement", [&] { return !persistence.empty(); });
        WaitModeApplied(context, modeTxId, 1, true);
        persistence.Stop().Unblock();
        const auto replicated = runtime.GrabEdgeEventRethrow<TEvPersQueue::TEvProposeTransactionResult>(replication);
        UNIT_ASSERT_VALUES_EQUAL_C(replicated->Get()->Record.GetStatus(), NKikimrPQ::TEvProposeTransactionResult::COMPLETE,
            replicated->Get()->Record.ShortDebugString());
        PQTabletRestart(context);
        WaitModeApplied(context, modeTxId, 1, true);
        CmdGetOffset(0, "reader", 1, context);
        CmdGetOffset(0, "replicator", 2, context);
    }

    Y_UNIT_TEST_TWIN(ImmediateOffsetDrainRecoversAfterRestartWithPendingPersistence, persisted) {
        TTestContext context;
        TFinalizer finalizer(context);
        context.Prepare();
        PrepareTopic({.deleteTime = 10000, .partitions = 1}, {{.Name = "reader"}}, context);
        CmdWrite(0, "source", {{1, "first"}}, context);
        auto& runtime = *context.Runtime;
        const auto client = runtime.AllocateEdgeActor();
        const auto tablet = ResolveTablet(runtime, context.TabletId);
        TActorId main;
        auto forwarded = runtime.AddObserver<TEvPersQueue::TEvProposeTransaction>([&](auto& event) {
            if (event->Sender == tablet && event->Get()->GetRecord().GetData().GetImmediate()) {
                main = event->GetRecipientRewrite();
            }
        });
        NActors::TBlockEvents<TEvKeyValue::TEvRequest> requests(runtime, [&](const auto& event) {
            return !persisted && main && event->Sender == main && event->Get()->Record.CmdWriteSize();
        });
        NActors::TBlockEvents<TEvKeyValue::TEvResponse> replies(runtime, [&](const auto& event) {
            return persisted && main && event->GetRecipientRewrite() == main;
        });
        SendImmediateOffsetCommit(context, client, "reader", 0, 1);
        runtime.WaitFor("immediate offset commit paused at persistence", [&] {
            return persisted ? !replies.empty() : !requests.empty();
        });
        constexpr ui64 modeTxId = 980003;
        ApplyModeWithPendingImmediate(context, modeTxId);
        PQTabletRestart(context);
        WaitModeApplied(context, modeTxId, 1, true);
        // In-memory immediate transactions are not replayed after restart.
        // The recovered offset must reflect only the write that reached KV.
        CmdGetOffset(0, "reader", persisted ? 1 : 0, context);
        requests.Stop().Unblock();
        replies.Stop().Unblock();
        runtime.SimulateSleep(TDuration::MilliSeconds(100));
        CmdGetOffset(0, "reader", persisted ? 1 : 0, context);
        UNIT_ASSERT_EQUAL(WriteRejected(context, 0).GetErrorCode(), NPersQueue::NErrorCode::PRECONDITION_FAILED);
        WaitReadOnly(context, 2, false);
        CmdWrite(0, "source", {{2, "after"}}, context);
    }

    Y_UNIT_TEST(PartitionDrainRejectsStaleUnknownAndDuplicateAcknowledgementsAndRecoversAfterRestart) {
        TTestContext context;
        TFinalizer finalizer(context);
        context.Prepare();
        PrepareTopic({.deleteTime = 10000, .partitions = 2}, {}, context);
        auto& runtime = *context.Runtime;
        NActors::TBlockEvents<TEvPQ::TEvDatabaseReadOnlyDrained> drained(runtime, [](const auto& event) {
            return event->Get()->Version == 1 && event->Cookie != 777;
        });
        const auto pending = SetReadOnly(context, 1, true);
        UNIT_ASSERT_C(pending.GetModeApplied() && !pending.GetReady(), pending.ShortDebugString());
        auto partitionActors = [&] {
            THashSet<TActorId> actors;
            for (size_t i = 0; i < drained.size(); ++i) {
                actors.insert(drained[i]->Sender);
            }
            return actors;
        };
        runtime.WaitFor("drain acknowledgements from both partitions", [&] { return partitionActors().size() == 2; });
        const auto oldActors = partitionActors();
        auto acknowledge = [&](const TActorId& sender, ui64 version, bool readOnly) {
            runtime.Send(new IEventHandle(ResolveTablet(runtime, context.TabletId), sender,
                new TEvPQ::TEvDatabaseReadOnlyDrained(version, readOnly), 0, 777));
        };
        // Cookie 777 bypasses the blocker for explicit fault injection only.
        const auto firstActor = *oldActors.begin();
        acknowledge(firstActor, 0, true);
        acknowledge(runtime.AllocateEdgeActor(), 1, true);
        acknowledge(firstActor, 1, false);
        runtime.SimulateSleep(TDuration::MilliSeconds(100));
        UNIT_ASSERT(!SetReadOnly(context, 1, true).GetReady());
        // Repeating the same sender must not satisfy the other partition.
        acknowledge(firstActor, 1, true);
        acknowledge(firstActor, 1, true);
        runtime.SimulateSleep(TDuration::MilliSeconds(100));
        UNIT_ASSERT(!SetReadOnly(context, 1, true).GetReady());
        drained.clear();
        PQTabletRestart(context);
        runtime.WaitFor("fresh partition drain acknowledgements after restart", [&] { return partitionActors().size() == 2; });
        for (const auto& actor : oldActors) {
            acknowledge(actor, 1, true);
        }
        runtime.SimulateSleep(TDuration::MilliSeconds(100));
        UNIT_ASSERT(!SetReadOnly(context, 1, true).GetReady());
        drained.Stop().Unblock();
        WaitReadOnly(context, 1, true);
        WaitReadOnly(context, 2, false);
        CmdWrite(0, "source", {{1, "after"}}, context);
    }

}

} // namespace NKikimr::NPQ
