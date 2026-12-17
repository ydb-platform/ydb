#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/schemeshard/tx_completion_log.h>
#include <ydb/core/tx/schemeshard/tx_completion_log_proto.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>
#include <ydb/library/aclib/aclib.h>

#include <library/cpp/testing/unittest/registar.h>

using namespace NKikimr;
using namespace NKikimr::NSchemeShard;
using namespace NSchemeShardUT_Private;

namespace {

NKikimrScheme::TEvTxCompletionsBatch SubscribeToCompletions(
    TTestBasicRuntime& runtime,
    const TActorId& sender,
    ui64 fromSeqNo,
    const TVector<ETxType>& txTypeFilter = {},
    const TVector<NKikimrSchemeOp::EOperationType>& operationTypeFilter = {},
    ui64 cookie = 0)
{
    auto request = MakeHolder<TEvSchemeShard::TEvSubscribeTxCompletions>(fromSeqNo);
    for (const auto txType : txTypeFilter) {
        request->Record.AddTxTypeFilter(static_cast<ui32>(txType));
    }
    for (const auto operationType : operationTypeFilter) {
        request->Record.AddOperationTypeFilter(operationType);
    }
    const TActorId pipeClient = runtime.ConnectToPipe(
        TTestTxConfig::SchemeShard,
        sender,
        0,
        NTabletPipe::TClientConfig());
    runtime.SendToPipe(pipeClient, sender, request.Release(), 0, cookie);
    auto response = runtime.GrabEdgeEventRethrow<TEvSchemeShard::TEvTxCompletionsBatch>(sender);
    UNIT_ASSERT_VALUES_EQUAL(response->Cookie, cookie);
    return response->Get()->Record;
}

void AcknowledgeCompletions(
    TTestBasicRuntime& runtime,
    const TActorId& sender,
    ui64 upToSeqNo)
{
    auto request = MakeHolder<TEvSchemeShard::TEvAckTxCompletions>(upToSeqNo);
    ForwardToTablet(runtime, TTestTxConfig::SchemeShard, sender, request.Release());
    runtime.SimulateSleep(TDuration::MilliSeconds(100));
}

TTxCompletionRecord MakeSampleRecord(TTxId txId, ETxType txType, const TString& path) {
    TTxCompletionRecord record;
    record.TxId = txId;
    record.PlanStep = TStepId(9100);
    record.TxType = txType;
    record.Target = TTxCompletionPath{
        .PathId = TPathId(41, ui64(txId)),
        .Path = path,
        .Version = 4,
    };
    record.CreatedAtUs = 123456789;
    return record;
}

const NKikimrScheme::TCompletedTx* FindCompletionByTxType(
    const NKikimrScheme::TEvTxCompletionsBatch& batch,
    ETxType txType)
{
    for (const auto& item : batch.GetItems()) {
        if (item.GetTxType() == static_cast<ui32>(txType)) {
            return &item;
        }
    }
    return nullptr;
}

}

Y_UNIT_TEST_SUITE(TTxCompletionLogModelTest) {
    Y_UNIT_TEST(ShouldHideUncommittedEntriesUntilMarkedCommitted) {
        // given
        TTxCompletionLog log(10);
        const auto first = log.AppendCompletion(MakeSampleRecord(TTxId(101), ETxType::TxMkDir, "/Root/dir1"));
        const auto second = log.AppendCompletion(MakeSampleRecord(TTxId(102), ETxType::TxCreateTable, "/Root/dir1/t1"));

        // when
        const auto beforeCommit = log.ReadFrom(1, {});
        log.MarkCommitted(first.Inserted.SeqNo);
        const auto afterFirstCommit = log.ReadFrom(1, {});
        log.MarkCommitted(second.Inserted.SeqNo);
        const auto afterSecondCommit = log.ReadFrom(1, {});

        // then
        UNIT_ASSERT_VALUES_EQUAL(beforeCommit.LastSeqNo, 0u);
        UNIT_ASSERT(beforeCommit.Items.empty());
        UNIT_ASSERT_VALUES_EQUAL(afterFirstCommit.LastSeqNo, 1u);
        UNIT_ASSERT_VALUES_EQUAL(afterFirstCommit.Items.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(afterFirstCommit.Items[0].SeqNo, 1u);
        UNIT_ASSERT_VALUES_EQUAL(afterSecondCommit.LastSeqNo, 2u);
        UNIT_ASSERT_VALUES_EQUAL(afterSecondCommit.Items.size(), 2u);
    }

    Y_UNIT_TEST(ShouldAssignMonotonicSeqNosAdvanceTruncatedOnAckAndReadAfterAck) {
        // given
        TTxCompletionLog log(10);
        const auto first = log.AppendCompletion(MakeSampleRecord(TTxId(101), ETxType::TxMkDir, "/Root/dir1"));
        const auto second = log.AppendCompletion(MakeSampleRecord(TTxId(102), ETxType::TxCreateTable, "/Root/dir1/t1"));
        log.MarkCommitted(second.Inserted.SeqNo);

        // when
        const auto ackDiff = log.AcknowledgeUpTo(first.Inserted.SeqNo);
        const auto staleRead = log.ReadFrom(1, {});
        const auto remaining = log.ReadFrom(2, {});

        // then
        UNIT_ASSERT_VALUES_EQUAL(first.Inserted.SeqNo, 1u);
        UNIT_ASSERT_VALUES_EQUAL(second.Inserted.SeqNo, 2u);
        UNIT_ASSERT_VALUES_EQUAL(ackDiff.DeletedSeqNos.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(ackDiff.DeletedSeqNos[0], 1u);
        UNIT_ASSERT(ackDiff.MetadataChanged);
        UNIT_ASSERT_VALUES_EQUAL(ackDiff.TruncatedUpToSeqNo, 1u);
        UNIT_ASSERT(staleRead.Truncated);
        UNIT_ASSERT(staleRead.Items.empty());
        UNIT_ASSERT(!remaining.Truncated);
        UNIT_ASSERT_VALUES_EQUAL(remaining.Items.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(remaining.Items[0].SeqNo, 2u);
    }

    Y_UNIT_TEST(ShouldEvictOldestEntriesAndReportTruncatedWhenLimitExceeded) {
        // given
        TTxCompletionLog log(2);
        log.AppendCompletion(MakeSampleRecord(TTxId(101), ETxType::TxMkDir, "/Root/d1"));
        log.AppendCompletion(MakeSampleRecord(TTxId(102), ETxType::TxMkDir, "/Root/d2"));

        // when
        const auto third = log.AppendCompletion(MakeSampleRecord(TTxId(103), ETxType::TxMkDir, "/Root/d3"));
        log.MarkCommitted(third.Inserted.SeqNo);
        const auto truncatedRead = log.ReadFrom(1, {});
        const auto validRead = log.ReadFrom(2, {});

        // then
        UNIT_ASSERT_VALUES_EQUAL(third.EvictedSeqNos.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(third.EvictedSeqNos[0], 1u);
        UNIT_ASSERT_VALUES_EQUAL(log.GetTruncatedUpToSeqNo(), 1u);
        UNIT_ASSERT(truncatedRead.Truncated);
        UNIT_ASSERT(truncatedRead.Items.empty());
        UNIT_ASSERT(!validRead.Truncated);
        UNIT_ASSERT_VALUES_EQUAL(validRead.Items.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(validRead.Items[0].SeqNo, 2u);
        UNIT_ASSERT_VALUES_EQUAL(validRead.Items[1].SeqNo, 3u);
    }

    Y_UNIT_TEST(ShouldFilterEntriesByTxTypeAndOperationType) {
        // given
        TTxCompletionLog log(10);
        log.AppendCompletion(MakeSampleRecord(TTxId(101), ETxType::TxMkDir, "/Root/d1"));
        log.AppendCompletion(MakeSampleRecord(TTxId(102), ETxType::TxAlterResourcePool, "/Root/pool27"));
        auto loginRecord = MakeSampleRecord(TTxId(103), ETxType::TxInvalid, "/Root");
        loginRecord.OperationType = NKikimrSchemeOp::ESchemeOpAlterLogin;
        const auto third = log.AppendCompletion(std::move(loginRecord));
        log.MarkCommitted(third.Inserted.SeqNo);

        TTxCompletionLog::TSubscriptionFilter filter;
        filter.TxTypes.insert(static_cast<ui32>(ETxType::TxAlterResourcePool));
        filter.OperationTypes.insert(static_cast<ui32>(NKikimrSchemeOp::ESchemeOpAlterLogin));

        // when
        const auto readResult = log.ReadFrom(1, filter);

        // then
        UNIT_ASSERT(!readResult.Truncated);
        UNIT_ASSERT_VALUES_EQUAL(readResult.Items.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(readResult.Items[0].Target.Path, "/Root/pool27");
        UNIT_ASSERT_VALUES_EQUAL(readResult.Items[1].Target.Path, "/Root");
    }

    Y_UNIT_TEST(ShouldRoundTripProtoSerialization) {
        // given
        auto original = MakeSampleRecord(TTxId(561), ETxType::TxMoveTable, "/Root/new_t");
        original.SeqNo = 8;
        original.OperationType = NKikimrSchemeOp::ESchemeOpMoveTable;
        original.Source = TTxCompletionPath{
            .PathId = TPathId(41, 12),
            .Path = "/Root/old_t",
            .Version = 2,
        };

        // when
        const auto proto = TTxCompletionProtoConverter::SerializeRecord(original);
        const auto [parsed, error] = TTxCompletionProtoConverter::ParseRecord(proto);

        // then
        UNIT_ASSERT_C(parsed.has_value(), error);
        UNIT_ASSERT(*parsed == original);
    }
}

Y_UNIT_TEST_SUITE(TSchemeShardTxCompletionLogTest) {
    Y_UNIT_TEST(ShouldRecordNothingWhenFeatureFlagDisabled) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxCompletionLog(false);
        ui64 txId = 100;

        // when
        TestMkDir(runtime, ++txId, "/MyRoot", "DirDisabled");
        env.TestWaitNotification(runtime, txId);
        const auto sender = runtime.AllocateEdgeActor();
        const auto batch = SubscribeToCompletions(runtime, sender, 1);

        // then
        UNIT_ASSERT(!batch.GetTruncated());
        UNIT_ASSERT_VALUES_EQUAL(batch.GetLastSeqNo(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(batch.ItemsSize(), 0u);
    }

    Y_UNIT_TEST(ShouldPublishResourcePoolAlterWithPlanStepAndPreserveCookieOnLivePush) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxCompletionLog(true);
        ui64 txId = 100;

        TestMkDir(runtime, ++txId, "/MyRoot", ".metadata/workload_manager/pools");
        env.TestWaitNotification(runtime, txId);
        TestCreateResourcePool(runtime, ++txId, "/MyRoot/.metadata/workload_manager/pools", R"(
            Name: "pool27"
        )");
        env.TestWaitNotification(runtime, txId);

        const auto subscriber = runtime.AllocateEdgeActor();
        const ui64 subscriptionCookie = 777;
        const auto initialBatch = SubscribeToCompletions(runtime, subscriber, 1, {}, {}, subscriptionCookie);
        UNIT_ASSERT_GT(initialBatch.GetLastSeqNo(), 0u);

        // when
        TestAlterResourcePool(runtime, ++txId, "/MyRoot/.metadata/workload_manager/pools", R"(
            Name: "pool27"
            Properties {
                Properties {
                    key: "concurrent_query_limit"
                    value: "2"
                }
            }
        )");
        env.TestWaitNotification(runtime, txId);
        auto liveEvent = runtime.GrabEdgeEventRethrow<TEvSchemeShard::TEvTxCompletionsBatch>(subscriber);
        const auto& liveBatch = liveEvent->Get()->Record;

        // then
        UNIT_ASSERT_VALUES_EQUAL(liveEvent->Cookie, subscriptionCookie);
        const auto* alterItem = FindCompletionByTxType(liveBatch, ETxType::TxAlterResourcePool);
        UNIT_ASSERT(alterItem != nullptr);
        UNIT_ASSERT_VALUES_EQUAL(alterItem->GetTxId(), txId);
        UNIT_ASSERT_VALUES_EQUAL(alterItem->GetOperationType(), NKikimrSchemeOp::ESchemeOpAlterResourcePool);
        UNIT_ASSERT_GT(alterItem->GetPlanStep(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(alterItem->GetTarget().GetPath(), "/MyRoot/.metadata/workload_manager/pools/pool27");
        UNIT_ASSERT_GT(alterItem->GetTarget().GetVersion(), 0u);
    }

    Y_UNIT_TEST(ShouldPublishMoveTableWithSourceAndTargetPaths) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxCompletionLog(true);
        ui64 txId = 100;

        TestCreateTable(runtime, ++txId, "/MyRoot", R"(
            Name: "OldTable"
            Columns { Name: "key" Type: "Uint32" }
            KeyColumnNames: ["key"]
        )");
        env.TestWaitNotification(runtime, txId);

        // when
        TestMoveTable(runtime, ++txId, "/MyRoot/OldTable", "/MyRoot/NewTable");
        env.TestWaitNotification(runtime, txId);
        const auto subscriber = runtime.AllocateEdgeActor();
        const auto batch = SubscribeToCompletions(runtime, subscriber, 1, {ETxType::TxMoveTable});

        // then
        UNIT_ASSERT_VALUES_EQUAL(batch.ItemsSize(), 1u);
        const auto& moveItem = batch.GetItems(0);
        UNIT_ASSERT_VALUES_EQUAL(moveItem.GetTxId(), txId);
        UNIT_ASSERT_GT(moveItem.GetPlanStep(), 0u);
        UNIT_ASSERT(moveItem.HasSource());
        UNIT_ASSERT_VALUES_EQUAL(moveItem.GetSource().GetPath(), "/MyRoot/OldTable");
        UNIT_ASSERT_VALUES_EQUAL(moveItem.GetTarget().GetPath(), "/MyRoot/NewTable");
    }

    Y_UNIT_TEST(ShouldPublishImmediateModifyAclAndFilterAlterLoginByOperationType) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxCompletionLog(true);
        ui64 txId = 100;

        TestMkDir(runtime, ++txId, "/MyRoot", "AclDir");
        env.TestWaitNotification(runtime, txId);

        // when
        NACLib::TDiffACL diffAcl;
        diffAcl.AddAccess(NACLib::EAccessType::Allow, NACLib::DescribeSchema, "user1@builtin");
        TestModifyACL(runtime, ++txId, "/MyRoot", "AclDir", diffAcl.SerializeAsString(), "");
        const ui64 aclTxId = txId;

        CreateAlterLoginCreateGroup(runtime, ++txId, "/MyRoot", "group1");
        const ui64 loginTxId = txId;

        const auto subscriber = runtime.AllocateEdgeActor();
        const auto filteredBatch = SubscribeToCompletions(
            runtime,
            subscriber,
            1,
            {ETxType::TxModifyACL},
            {NKikimrSchemeOp::ESchemeOpAlterLogin});

        // then
        UNIT_ASSERT_VALUES_EQUAL(filteredBatch.ItemsSize(), 2u);
        bool foundAcl = false;
        bool foundLogin = false;
        for (const auto& item : filteredBatch.GetItems()) {
            if (item.GetTxId() == aclTxId) {
                foundAcl = true;
                UNIT_ASSERT_VALUES_EQUAL(item.GetTxType(), static_cast<ui32>(ETxType::TxModifyACL));
                UNIT_ASSERT_VALUES_EQUAL(item.GetTarget().GetPath(), "/MyRoot/AclDir");
            }
            if (item.GetTxId() == loginTxId) {
                foundLogin = true;
                UNIT_ASSERT_VALUES_EQUAL(item.GetOperationType(), NKikimrSchemeOp::ESchemeOpAlterLogin);
                UNIT_ASSERT_VALUES_EQUAL(item.GetTarget().GetPath(), "/MyRoot");
            }
        }
        UNIT_ASSERT(foundAcl);
        UNIT_ASSERT(foundLogin);
    }

    Y_UNIT_TEST(ShouldSurviveRebootBeforeAckAndPersistTruncatedWatermarkAfterAck) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxCompletionLog(true);
        ui64 txId = 100;

        TestMkDir(runtime, ++txId, "/MyRoot", "PersistDir");
        env.TestWaitNotification(runtime, txId);
        const ui64 dirTxId = txId;

        // when
        const auto sender = runtime.AllocateEdgeActor();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        const auto beforeAck = SubscribeToCompletions(runtime, sender, 1);
        UNIT_ASSERT_GT(beforeAck.ItemsSize(), 0u);
        const ui64 lastSeqNo = beforeAck.GetLastSeqNo();

        AcknowledgeCompletions(runtime, sender, lastSeqNo);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        const auto staleAfterAck = SubscribeToCompletions(runtime, sender, 1);
        const auto freshAfterAck = SubscribeToCompletions(runtime, sender, lastSeqNo + 1);

        // then
        bool foundBeforeAck = false;
        for (const auto& item : beforeAck.GetItems()) {
            if (item.GetTxId() == dirTxId) {
                foundBeforeAck = true;
            }
        }
        UNIT_ASSERT(foundBeforeAck);
        UNIT_ASSERT(staleAfterAck.GetTruncated());
        UNIT_ASSERT_VALUES_EQUAL(staleAfterAck.GetTruncatedUpToSeqNo(), lastSeqNo);
        UNIT_ASSERT_VALUES_EQUAL(staleAfterAck.ItemsSize(), 0u);
        UNIT_ASSERT(!freshAfterAck.GetTruncated());
        UNIT_ASSERT_VALUES_EQUAL(freshAfterAck.ItemsSize(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(freshAfterAck.GetLastSeqNo(), lastSeqNo);
    }

    Y_UNIT_TEST(ShouldClearSubscriberWhenTabletPipeDisconnects) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxCompletionLog(true);
        ui64 txId = 100;

        const auto subscriber = runtime.AllocateEdgeActor();
        const TActorId pipeClient = runtime.ConnectToPipe(
            TTestTxConfig::SchemeShard,
            subscriber,
            0,
            NTabletPipe::TClientConfig());
        runtime.SendToPipe(
            pipeClient,
            subscriber,
            new TEvSchemeShard::TEvSubscribeTxCompletions(1),
            0,
            42);
        auto initialReply = runtime.GrabEdgeEventRethrow<TEvSchemeShard::TEvTxCompletionsBatch>(subscriber);
        UNIT_ASSERT_VALUES_EQUAL(initialReply->Cookie, 42u);

        // when
        runtime.ClosePipe(pipeClient, subscriber, 0);
        runtime.SimulateSleep(TDuration::MilliSeconds(100));

        TestMkDir(runtime, ++txId, "/MyRoot", "AfterPipeClose");
        env.TestWaitNotification(runtime, txId);

        // then
        const auto unexpectedPush = runtime.GrabEdgeEvent<TEvSchemeShard::TEvTxCompletionsBatch>(
            subscriber,
            TDuration::MilliSeconds(200));
        UNIT_ASSERT(!unexpectedPush);
    }

    Y_UNIT_TEST(ShouldSkipAlreadyExistsMkDir) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxCompletionLog(true);
        ui64 txId = 100;

        TestMkDir(runtime, ++txId, "/MyRoot", "IdempotentDir");
        env.TestWaitNotification(runtime, txId);

        const auto subscriber = runtime.AllocateEdgeActor();
        const auto beforeRetry = SubscribeToCompletions(runtime, subscriber, 1);
        const ui64 seqNoBeforeRetry = beforeRetry.GetLastSeqNo();

        // when
        TestMkDir(runtime, ++txId, "/MyRoot", "IdempotentDir", {{NKikimrScheme::StatusAlreadyExists}});
        const auto afterRetry = SubscribeToCompletions(runtime, subscriber, 1);

        // then
        UNIT_ASSERT_VALUES_EQUAL(afterRetry.GetLastSeqNo(), seqNoBeforeRetry);
    }
}
