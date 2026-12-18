#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/schemeshard/schemeshard_subop_types.h>
#include <ydb/core/tx/schemeshard/tx_completion/outbox.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>

#include <library/cpp/testing/unittest/registar.h>

using namespace NKikimr;
using namespace NKikimr::NSchemeShard;
using namespace NSchemeShardUT_Private;

namespace {

NKikimrScheme::TEvTxCompletionsBatch SubscribeToCompletions(
    TTestBasicRuntime& runtime,
    const TActorId& sender,
    ui64 fromSeqNo,
    ui64 cookie = 0)
{
    const TActorId pipeClient = runtime.ConnectToPipe(
        TTestTxConfig::SchemeShard,
        sender,
        0,
        GetPipeConfigWithRetries());
    runtime.SendToPipe(
        pipeClient,
        sender,
        new TEvSchemeShard::TEvSubscribeTxCompletions(fromSeqNo),
        0,
        cookie);
    auto response = runtime.GrabEdgeEventRethrow<TEvSchemeShard::TEvTxCompletionsBatch>(sender);
    UNIT_ASSERT_VALUES_EQUAL(response->Cookie, cookie);
    return response->Get()->Record;
}

void ConfirmCompletions(
    TTestBasicRuntime& runtime,
    const TActorId& sender,
    ui64 upToSeqNo)
{
    ForwardToTablet(
        runtime,
        TTestTxConfig::SchemeShard,
        sender,
        new TEvSchemeShard::TEvAckTxCompletions(upToSeqNo));
    runtime.SimulateSleep(TDuration::MilliSeconds(100));
}

NKikimrScheme::TCompletedTx MakeSampleCompletedTx(ui64 txId, ETxType txType, const TString& path) {
    NKikimrScheme::TCompletedTx record;
    record.SetTxId(txId);
    record.SetPlanStep(9100);
    record.SetTxType(static_cast<ui32>(txType));
    record.SetCreatedAtUs(123456789);
    record.MutableTarget()->MutablePathId()->SetOwnerId(41);
    record.MutableTarget()->MutablePathId()->SetLocalId(txId);
    record.MutableTarget()->SetPath(path);
    record.MutableTarget()->SetVersion(4);
    record.MutableTarget()->SetParentPathType(NKikimrSchemeOp::EPathTypeDir);
    return record;
}

const NKikimrScheme::TCompletedTx* FindCompletionByTxTypeAndPath(
    const NKikimrScheme::TEvTxCompletionsBatch& batch,
    ETxType txType,
    const TString& targetPath)
{
    for (const auto& item : batch.GetItems()) {
        if (item.GetTxType() == static_cast<ui32>(txType)
            && item.GetTarget().GetPath() == targetPath)
        {
            return &item;
        }
    }
    return nullptr;
}

}

Y_UNIT_TEST_SUITE(TTxCompletionOutboxTest) {
    Y_UNIT_TEST(ShouldAssignMonotonicSeqNosAndAdvanceTruncatedOnConfirm) {
        // given
        TTxCompletionOutbox outbox(10);
        const auto first = outbox.RegisterTxCompletion(MakeSampleCompletedTx(101, ETxType::TxMkDir, "/Root/dir1"));
        const auto second = outbox.RegisterTxCompletion(MakeSampleCompletedTx(102, ETxType::TxCreateTable, "/Root/dir1/t1"));

        // when
        outbox.ConfirmBatch(first.GetSeqNo());
        const auto staleBatch = outbox.GetNextBatch(1);
        const auto remainingBatch = outbox.GetNextBatch(2);

        // then
        UNIT_ASSERT_VALUES_EQUAL(first.GetSeqNo(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(second.GetSeqNo(), 2u);
        UNIT_ASSERT(staleBatch.GetTruncated());
        UNIT_ASSERT_VALUES_EQUAL(staleBatch.GetTruncatedUpToSeqNo(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(staleBatch.ItemsSize(), 0u);
        UNIT_ASSERT(!remainingBatch.GetTruncated());
        UNIT_ASSERT_VALUES_EQUAL(remainingBatch.ItemsSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(remainingBatch.GetItems(0).GetSeqNo(), 2u);
    }

    Y_UNIT_TEST(ShouldEvictOldestRecordsAndReportTruncatedWhenLimitExceeded) {
        // given
        TTxCompletionOutbox outbox(2);
        outbox.RegisterTxCompletion(MakeSampleCompletedTx(101, ETxType::TxMkDir, "/Root/d1"));
        outbox.RegisterTxCompletion(MakeSampleCompletedTx(102, ETxType::TxMkDir, "/Root/d2"));

        // when
        outbox.RegisterTxCompletion(MakeSampleCompletedTx(103, ETxType::TxMkDir, "/Root/d3"));
        const auto truncatedBatch = outbox.GetNextBatch(1);
        const auto validBatch = outbox.GetNextBatch(2);

        // then
        UNIT_ASSERT(truncatedBatch.GetTruncated());
        UNIT_ASSERT_VALUES_EQUAL(truncatedBatch.GetTruncatedUpToSeqNo(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(truncatedBatch.ItemsSize(), 0u);
        UNIT_ASSERT(!validBatch.GetTruncated());
        UNIT_ASSERT_VALUES_EQUAL(validBatch.ItemsSize(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(validBatch.GetItems(0).GetSeqNo(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(validBatch.GetItems(1).GetSeqNo(), 3u);
    }

    Y_UNIT_TEST(ShouldPaginateNextBatchAndPreserveWatermarkInLiveBatch) {
        // given
        TTxCompletionOutbox outbox(10);
        const auto first = outbox.RegisterTxCompletion(MakeSampleCompletedTx(101, ETxType::TxMkDir, "/Root/p1"));
        const auto second = outbox.RegisterTxCompletion(MakeSampleCompletedTx(102, ETxType::TxMkDir, "/Root/p2"));
        const auto third = outbox.RegisterTxCompletion(MakeSampleCompletedTx(103, ETxType::TxMkDir, "/Root/p3"));
        outbox.ConfirmBatch(first.GetSeqNo());

        // when
        const auto page = outbox.GetNextBatch(second.GetSeqNo(), 1);
        const auto liveBatch = outbox.BuildLiveBatch({third});

        // then
        UNIT_ASSERT(!page.GetTruncated());
        UNIT_ASSERT_VALUES_EQUAL(page.GetLastSeqNo(), third.GetSeqNo());
        UNIT_ASSERT_VALUES_EQUAL(page.ItemsSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(page.GetItems(0).GetSeqNo(), second.GetSeqNo());
        UNIT_ASSERT(!liveBatch.GetTruncated());
        UNIT_ASSERT_VALUES_EQUAL(liveBatch.GetTruncatedUpToSeqNo(), first.GetSeqNo());
        UNIT_ASSERT_VALUES_EQUAL(liveBatch.GetLastSeqNo(), third.GetSeqNo());
        UNIT_ASSERT_VALUES_EQUAL(liveBatch.ItemsSize(), 1u);
    }
}

Y_UNIT_TEST_SUITE(TSchemeShardTxCompletionTest) {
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

    Y_UNIT_TEST(ShouldPublishResourcePoolAlterWithPlanStepAndLivePush) {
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
        const auto initialBatch = SubscribeToCompletions(runtime, subscriber, 1, subscriptionCookie);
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
        UNIT_ASSERT(!liveBatch.GetTruncated());
        const auto* alterItem = FindCompletionByTxTypeAndPath(
            liveBatch,
            ETxType::TxAlterResourcePool,
            "/MyRoot/.metadata/workload_manager/pools/pool27");
        UNIT_ASSERT(alterItem != nullptr);
        UNIT_ASSERT_VALUES_EQUAL(liveBatch.GetLastSeqNo(), alterItem->GetSeqNo());
        UNIT_ASSERT_VALUES_EQUAL(alterItem->GetTxId(), txId);
        UNIT_ASSERT_GT(alterItem->GetPlanStep(), 0u);
        UNIT_ASSERT_GT(alterItem->GetTarget().GetVersion(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(
            alterItem->GetTarget().GetParentPathType(),
            NKikimrSchemeOp::EPathTypeDir);
    }

    Y_UNIT_TEST(ShouldPublishMoveTableWithSourceTargetAndParentPathType) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxCompletionLog(true);
        ui64 txId = 100;

        TestCreateIndexedTable(runtime, ++txId, "/MyRoot", R"(
            TableDescription {
                Name: "OldTable"
                Columns { Name: "key" Type: "Uint64" }
                Columns { Name: "value" Type: "Utf8" }
                KeyColumnNames: ["key"]
            }
            IndexDescription {
                Name: "Idx"
                KeyColumnNames: ["value"]
            }
        )");
        env.TestWaitNotification(runtime, txId);

        // when
        TestMoveTable(runtime, ++txId, "/MyRoot/OldTable", "/MyRoot/NewTable");
        env.TestWaitNotification(runtime, txId);
        const auto subscriber = runtime.AllocateEdgeActor();
        const auto batch = SubscribeToCompletions(runtime, subscriber, 1);

        // then
        const auto* mainMove = FindCompletionByTxTypeAndPath(batch, ETxType::TxMoveTable, "/MyRoot/NewTable");
        UNIT_ASSERT(mainMove != nullptr);
        UNIT_ASSERT_VALUES_EQUAL(mainMove->GetTxId(), txId);
        UNIT_ASSERT_GT(mainMove->GetPlanStep(), 0u);
        UNIT_ASSERT(mainMove->HasSource());
        UNIT_ASSERT_VALUES_EQUAL(mainMove->GetSource().GetPath(), "/MyRoot/OldTable");
        UNIT_ASSERT_VALUES_EQUAL(mainMove->GetTarget().GetParentPathType(), NKikimrSchemeOp::EPathTypeDir);

        const auto* indexImplMove = FindCompletionByTxTypeAndPath(
            batch,
            ETxType::TxMoveTable,
            "/MyRoot/NewTable/Idx/indexImplTable");
        UNIT_ASSERT(indexImplMove != nullptr);
        UNIT_ASSERT_VALUES_EQUAL(indexImplMove->GetTxId(), txId);
        UNIT_ASSERT_VALUES_EQUAL(
            indexImplMove->GetTarget().GetParentPathType(),
            NKikimrSchemeOp::EPathTypeTableIndex);
    }

    Y_UNIT_TEST(ShouldSurviveRebootBeforeConfirmAndPersistTruncatedWatermarkAfterConfirm) {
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
        const auto beforeConfirm = SubscribeToCompletions(runtime, sender, 1);
        UNIT_ASSERT_GT(beforeConfirm.ItemsSize(), 0u);
        const ui64 lastSeqNo = beforeConfirm.GetLastSeqNo();

        ConfirmCompletions(runtime, sender, lastSeqNo);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        const auto staleAfterConfirm = SubscribeToCompletions(runtime, sender, 1);
        const auto freshAfterConfirm = SubscribeToCompletions(runtime, sender, lastSeqNo + 1);

        // then
        const auto* persistedItem = FindCompletionByTxTypeAndPath(
            beforeConfirm,
            ETxType::TxMkDir,
            "/MyRoot/PersistDir");
        UNIT_ASSERT(persistedItem != nullptr);
        UNIT_ASSERT_VALUES_EQUAL(persistedItem->GetTxId(), dirTxId);
        UNIT_ASSERT(staleAfterConfirm.GetTruncated());
        UNIT_ASSERT_VALUES_EQUAL(staleAfterConfirm.GetTruncatedUpToSeqNo(), lastSeqNo);
        UNIT_ASSERT_VALUES_EQUAL(staleAfterConfirm.ItemsSize(), 0u);
        UNIT_ASSERT(!freshAfterConfirm.GetTruncated());
        UNIT_ASSERT_VALUES_EQUAL(freshAfterConfirm.ItemsSize(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(freshAfterConfirm.GetLastSeqNo(), lastSeqNo);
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
            GetPipeConfigWithRetries());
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

    Y_UNIT_TEST(ShouldNotPushLiveBatchAfterTruncatedSubscribe) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxCompletionLog(true);
        ui64 txId = 100;

        TestMkDir(runtime, ++txId, "/MyRoot", "TruncDir1");
        env.TestWaitNotification(runtime, txId);
        const auto sender = runtime.AllocateEdgeActor();
        const auto initialBatch = SubscribeToCompletions(runtime, sender, 1);
        ConfirmCompletions(runtime, sender, initialBatch.GetLastSeqNo());

        // when
        const auto staleSubscriber = runtime.AllocateEdgeActor();
        const auto truncatedReply = SubscribeToCompletions(runtime, staleSubscriber, 1);
        TestMkDir(runtime, ++txId, "/MyRoot", "TruncDir2");
        env.TestWaitNotification(runtime, txId);

        // then
        UNIT_ASSERT(truncatedReply.GetTruncated());
        const auto unexpectedPush = runtime.GrabEdgeEvent<TEvSchemeShard::TEvTxCompletionsBatch>(
            staleSubscriber,
            TDuration::MilliSeconds(200));
        UNIT_ASSERT(!unexpectedPush);
    }
}
