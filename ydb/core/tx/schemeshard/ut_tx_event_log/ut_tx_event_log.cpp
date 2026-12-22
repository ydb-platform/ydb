#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/control/lib/immediate_control_board_impl.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/schemeshard/schemeshard_subop_types.h>
#include <ydb/core/tx/schemeshard/tx_event_log/model.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>

#include <library/cpp/testing/unittest/registar.h>

using namespace NKikimr;
using namespace NKikimr::NSchemeShard;
using namespace NSchemeShardUT_Private;

namespace {

TActorId SendReadTxEvents(
    TTestBasicRuntime& runtime,
    const TActorId& sender,
    ui64 fromSeqNo,
    ui64 confirmedSeqNo = 0,
    ui64 cookie = 0,
    ui64 maxBatchSize = 0)
{
    const TActorId pipeClient = runtime.ConnectToPipe(
        TTestTxConfig::SchemeShard,
        sender,
        0,
        GetPipeConfigWithRetries());
    runtime.SendToPipe(
        pipeClient,
        sender,
        new TEvSchemeShard::TEvReadTxEvents(fromSeqNo, confirmedSeqNo, maxBatchSize),
        0,
        cookie);
    return pipeClient;
}

NKikimrScheme::TEvTxEventsBatch ReadTxEvents(
    TTestBasicRuntime& runtime,
    const TActorId& sender,
    ui64 fromSeqNo,
    ui64 confirmedSeqNo = 0,
    ui64 cookie = 0,
    ui64 maxBatchSize = 0)
{
    SendReadTxEvents(runtime, sender, fromSeqNo, confirmedSeqNo, cookie, maxBatchSize);
    auto response = runtime.GrabEdgeEventRethrow<TEvSchemeShard::TEvTxEventsBatch>(sender);
    UNIT_ASSERT_VALUES_EQUAL(response->Cookie, cookie);
    return response->Get()->Record;
}

NKikimrScheme::TEvTxEventsBatch CompleteResync(
    TTestBasicRuntime& runtime,
    const TActorId& sender,
    ui64 resumeSeqNo)
{
    auto request = MakeHolder<TEvSchemeShard::TEvReadTxEvents>(resumeSeqNo, resumeSeqNo - 1);
    request->Record.SetResyncCompleted(true);
    ForwardToTablet(runtime, TTestTxConfig::SchemeShard, sender, request.Release());
    return runtime.GrabEdgeEventRethrow<TEvSchemeShard::TEvTxEventsBatch>(sender)->Get()->Record;
}

NKikimrScheme::TTxEvent MakeSampleTxEvent(ui64 txId, ETxType txType, const TString& path) {
    NKikimrScheme::TTxEvent event;
    event.SetTxId(txId);
    event.SetPlanStep(9100);
    event.SetTxType(static_cast<ui32>(txType));
    event.SetCreatedAtUs(123456789);
    event.MutableTarget()->MutablePathId()->SetOwnerId(41);
    event.MutableTarget()->MutablePathId()->SetLocalId(txId);
    event.MutableTarget()->SetPath(path);
    event.MutableTarget()->SetVersion(4);
    event.MutableTarget()->SetParentPathType(NKikimrSchemeOp::EPathTypeDir);
    return event;
}

const NKikimrScheme::TTxEvent* FindEventByTxTypeAndPath(
    const NKikimrScheme::TEvTxEventsBatch& batch,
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

Y_UNIT_TEST_SUITE(TTxEventLogTest) {
    Y_UNIT_TEST(ShouldAssignMonotonicSeqNosAndAdvanceStartOnConfirm) {
        // given
        TTxEventLogSettings settings;
        settings.MaxEntries = 10;
        settings.MaxBatchSize = 2;
        TTxEventLog log;
        const auto first = log.RegisterTxEvent(MakeSampleTxEvent(101, ETxType::TxMkDir, "/Root/d1"), settings);
        const auto second = log.RegisterTxEvent(MakeSampleTxEvent(102, ETxType::TxMkDir, "/Root/d2"), settings);
        const auto third = log.RegisterTxEvent(MakeSampleTxEvent(103, ETxType::TxMkDir, "/Root/d3"), settings);

        // when
        log.ConfirmSentUpTo(second->GetSeqNo(), settings);

        // then
        UNIT_ASSERT(first.has_value());
        UNIT_ASSERT(second.has_value());
        UNIT_ASSERT(third.has_value());
        UNIT_ASSERT_VALUES_EQUAL(first->GetSeqNo(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(second->GetSeqNo(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(third->GetSeqNo(), 3u);
        UNIT_ASSERT_VALUES_EQUAL(log.GetStartSeqNo(), 3u);
        UNIT_ASSERT_VALUES_EQUAL(log.GetEndSeqNo(), 4u);
        UNIT_ASSERT(!log.IsOverflowed());
    }

    Y_UNIT_TEST(ShouldEnterOverflowAtLimitAndReopenCleanWindow) {
        // given
        TTxEventLogSettings settings;
        settings.MaxEntries = 2;
        TTxEventLog log;
        UNIT_ASSERT(log.RegisterTxEvent(MakeSampleTxEvent(101, ETxType::TxMkDir, "/Root/d1"), settings).has_value());
        UNIT_ASSERT(log.RegisterTxEvent(MakeSampleTxEvent(102, ETxType::TxMkDir, "/Root/d2"), settings).has_value());

        // when
        const auto droppedOnOverflow = log.RegisterTxEvent(
            MakeSampleTxEvent(103, ETxType::TxMkDir, "/Root/d3"),
            settings);
        const ui64 resumeSeqNo = log.GetEndSeqNo();
        TTxEventLog reopened = log;
        reopened.ReopenAfterOverflow();
        const auto afterReopen = reopened.RegisterTxEvent(
            MakeSampleTxEvent(104, ETxType::TxMkDir, "/Root/d4"),
            settings);

        // then
        UNIT_ASSERT(!droppedOnOverflow.has_value());
        UNIT_ASSERT(log.IsOverflowed());
        UNIT_ASSERT_VALUES_EQUAL(log.GetStartSeqNo(), 3u);
        UNIT_ASSERT_VALUES_EQUAL(log.GetEndSeqNo(), 3u);
        UNIT_ASSERT(!reopened.IsOverflowed());
        UNIT_ASSERT(afterReopen.has_value());
        UNIT_ASSERT_VALUES_EQUAL(afterReopen->GetSeqNo(), 3u);
        UNIT_ASSERT_VALUES_EQUAL(reopened.GetStartSeqNo(), resumeSeqNo);
        UNIT_ASSERT_VALUES_EQUAL(reopened.GetEndSeqNo(), 4u);
        UNIT_ASSERT(reopened.HasStaleEvents());
    }

    Y_UNIT_TEST(ShouldDeleteStaleEventsInBatchesUntilNoneIsLeft) {
        // given
        TTxEventLogSettings settings;
        settings.MaxBatchSize = 2;
        TTxEventLog log;
        for (ui64 txId = 101; txId <= 105; ++txId) {
            UNIT_ASSERT(log.RegisterTxEvent(MakeSampleTxEvent(txId, ETxType::TxMkDir, "/Root/d"), settings).has_value());
        }

        // when
        log.ConfirmSentUpTo(5, settings);
        const bool hasStaleAfterConfirm = log.HasStaleEvents();
        log.DeleteStaleEvents(settings.MaxBatchSize);
        const bool hasStaleAfterSecondBatch = log.HasStaleEvents();
        log.DeleteStaleEvents(settings.MaxBatchSize);

        // then
        UNIT_ASSERT(hasStaleAfterConfirm);
        UNIT_ASSERT(hasStaleAfterSecondBatch);
        UNIT_ASSERT(!log.HasStaleEvents());
        UNIT_ASSERT_VALUES_EQUAL(log.GetStartSeqNo(), 6u);
    }
}

Y_UNIT_TEST_SUITE(TSchemeShardTxEventLogTest) {
    Y_UNIT_TEST(ShouldRecordNothingWhenFeatureFlagDisabled) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(false);
        ui64 txId = 100;

        // when
        TestMkDir(runtime, ++txId, "/MyRoot", "DirDisabled");
        env.TestWaitNotification(runtime, txId);
        const auto sender = runtime.AllocateEdgeActor();
        const auto reply = ReadTxEvents(runtime, sender, 2);

        // then
        UNIT_ASSERT_VALUES_EQUAL(reply.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_RESYNC_REQUIRED);
        UNIT_ASSERT_VALUES_EQUAL(reply.GetStartSeqNo(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(reply.GetEndSeqNo(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(reply.ItemsSize(), 0u);
    }

    Y_UNIT_TEST(ShouldWakeWaitingReaderWhenResourcePoolAltered) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;

        TestMkDir(runtime, ++txId, "/MyRoot", ".metadata/workload_manager/pools");
        env.TestWaitNotification(runtime, txId);
        TestCreateResourcePool(runtime, ++txId, "/MyRoot/.metadata/workload_manager/pools", R"(
            Name: "pool27"
        )");
        env.TestWaitNotification(runtime, txId);

        const auto reader = runtime.AllocateEdgeActor();
        const auto initialBatch = ReadTxEvents(runtime, reader, 1);
        UNIT_ASSERT_VALUES_EQUAL(initialBatch.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_OK);
        const ui64 tailSeqNo = initialBatch.GetEndSeqNo();

        // when
        const ui64 readCookie = 777;
        SendReadTxEvents(runtime, reader, tailSeqNo, tailSeqNo - 1, readCookie);
        runtime.SimulateSleep(TDuration::MilliSeconds(100));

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
        auto wokenEvent = runtime.GrabEdgeEventRethrow<TEvSchemeShard::TEvTxEventsBatch>(reader);
        const auto& wokenBatch = wokenEvent->Get()->Record;

        // then
        UNIT_ASSERT_VALUES_EQUAL(wokenEvent->Cookie, readCookie);
        UNIT_ASSERT_VALUES_EQUAL(wokenBatch.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_OK);
        const auto* alterItem = FindEventByTxTypeAndPath(
            wokenBatch,
            ETxType::TxAlterResourcePool,
            "/MyRoot/.metadata/workload_manager/pools/pool27");
        UNIT_ASSERT(alterItem != nullptr);
        UNIT_ASSERT_VALUES_EQUAL(alterItem->GetSeqNo(), tailSeqNo);
        UNIT_ASSERT_VALUES_EQUAL(wokenBatch.GetEndSeqNo(), alterItem->GetSeqNo() + 1);
        UNIT_ASSERT_VALUES_EQUAL(alterItem->GetTxId(), txId);
        UNIT_ASSERT_GT(alterItem->GetTarget().GetVersion(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(
            alterItem->GetTarget().GetParentPathType(),
            NKikimrSchemeOp::EPathTypeDir);
    }

    Y_UNIT_TEST(ShouldRecordMoveTableWithSourceTargetAndParentPathType) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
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
        const auto reader = runtime.AllocateEdgeActor();
        const auto batch = ReadTxEvents(runtime, reader, 1);

        // then
        UNIT_ASSERT_VALUES_EQUAL(batch.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_OK);
        const auto* mainMove = FindEventByTxTypeAndPath(batch, ETxType::TxMoveTable, "/MyRoot/NewTable");
        UNIT_ASSERT(mainMove != nullptr);
        UNIT_ASSERT_VALUES_EQUAL(mainMove->GetTxId(), txId);
        UNIT_ASSERT_GT(mainMove->GetPlanStep(), 0u);
        UNIT_ASSERT(mainMove->HasSource());
        UNIT_ASSERT_VALUES_EQUAL(mainMove->GetSource().GetPath(), "/MyRoot/OldTable");
        UNIT_ASSERT_VALUES_EQUAL(mainMove->GetTarget().GetParentPathType(), NKikimrSchemeOp::EPathTypeDir);

        const auto* indexImplMove = FindEventByTxTypeAndPath(
            batch,
            ETxType::TxMoveTable,
            "/MyRoot/NewTable/Idx/indexImplTable");
        UNIT_ASSERT(indexImplMove != nullptr);
        UNIT_ASSERT_VALUES_EQUAL(indexImplMove->GetTxId(), txId);
        UNIT_ASSERT_VALUES_EQUAL(
            indexImplMove->GetTarget().GetParentPathType(),
            NKikimrSchemeOp::EPathTypeTableIndex);
    }

    Y_UNIT_TEST(ShouldSurviveRebootAndRequireResyncAfterConfirmOrFutureCursor) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;

        TestMkDir(runtime, ++txId, "/MyRoot", "PersistDir");
        env.TestWaitNotification(runtime, txId);
        const ui64 dirTxId = txId;

        // when
        const auto sender = runtime.AllocateEdgeActor();
        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        const auto beforeConfirm = ReadTxEvents(runtime, sender, 1);
        UNIT_ASSERT_VALUES_EQUAL(beforeConfirm.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_OK);
        const ui64 endSeqNo = beforeConfirm.GetEndSeqNo();

        SendReadTxEvents(runtime, sender, endSeqNo, endSeqNo - 1);
        runtime.SimulateSleep(TDuration::MilliSeconds(100));

        RebootTablet(runtime, TTestTxConfig::SchemeShard, sender);
        const auto staleReply = ReadTxEvents(runtime, sender, 1);
        const auto futureReply = ReadTxEvents(runtime, sender, endSeqNo + 10);

        // then
        const auto* persistedItem = FindEventByTxTypeAndPath(
            beforeConfirm,
            ETxType::TxMkDir,
            "/MyRoot/PersistDir");
        UNIT_ASSERT(persistedItem != nullptr);
        UNIT_ASSERT_VALUES_EQUAL(persistedItem->GetTxId(), dirTxId);
        UNIT_ASSERT_VALUES_EQUAL(staleReply.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_RESYNC_REQUIRED);
        UNIT_ASSERT_VALUES_EQUAL(staleReply.GetStartSeqNo(), endSeqNo);
        UNIT_ASSERT_VALUES_EQUAL(staleReply.GetEndSeqNo(), endSeqNo);
        UNIT_ASSERT_VALUES_EQUAL(futureReply.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_RESYNC_REQUIRED);
        UNIT_ASSERT_VALUES_EQUAL(futureReply.GetEndSeqNo(), endSeqNo);
    }

    Y_UNIT_TEST(ShouldEnterOverflowAndResumeRecordingOnResyncRead) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        TControlBoard::SetValue(2, runtime.GetAppData().Icb->SchemeShardControls.TxEventLogMaxEntries);
        ui64 txId = 100;

        TestMkDir(runtime, ++txId, "/MyRoot", "Ov1");
        env.TestWaitNotification(runtime, txId);
        TestMkDir(runtime, ++txId, "/MyRoot", "Ov2");
        env.TestWaitNotification(runtime, txId);
        TestMkDir(runtime, ++txId, "/MyRoot", "Ov3");
        env.TestWaitNotification(runtime, txId);

        // when
        const auto reader = runtime.AllocateEdgeActor();
        const auto resyncReply = ReadTxEvents(runtime, reader, 1);
        const ui64 resumeSeqNo = resyncReply.GetEndSeqNo();

        TestMkDir(runtime, ++txId, "/MyRoot", "AfterResume");
        env.TestWaitNotification(runtime, txId);
        const auto resumedBatch = CompleteResync(runtime, reader, resumeSeqNo);

        // then
        UNIT_ASSERT_VALUES_EQUAL(resyncReply.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_RESYNC_REQUIRED);
        UNIT_ASSERT_VALUES_EQUAL(resyncReply.GetStartSeqNo(), resumeSeqNo);
        UNIT_ASSERT_VALUES_EQUAL(resumedBatch.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_OK);
        const auto* afterResumeItem = FindEventByTxTypeAndPath(
            resumedBatch,
            ETxType::TxMkDir,
            "/MyRoot/AfterResume");
        UNIT_ASSERT(afterResumeItem != nullptr);
        UNIT_ASSERT_VALUES_EQUAL(afterResumeItem->GetSeqNo(), resumeSeqNo);
    }

    Y_UNIT_TEST(ShouldContinueFromFirstUnconfirmedWhenCursorIsEmpty) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;
        TestMkDir(runtime, ++txId, "/MyRoot", "Confirmed");
        env.TestWaitNotification(runtime, txId);
        TestMkDir(runtime, ++txId, "/MyRoot", "Unconfirmed");
        env.TestWaitNotification(runtime, txId);
        const auto reader = runtime.AllocateEdgeActor();
        ReadTxEvents(runtime, reader, 2, 1);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, reader);

        // when
        const auto batch = ReadTxEvents(runtime, reader, 0);

        // then
        UNIT_ASSERT_VALUES_EQUAL(batch.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_OK);
        UNIT_ASSERT_VALUES_EQUAL(batch.ItemsSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(batch.GetItems(0).GetSeqNo(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(batch.GetItems(0).GetTarget().GetPath(), "/MyRoot/Unconfirmed");
    }

    Y_UNIT_TEST(ShouldRequireResyncAgainWhenReaderRestartsBeforeFinishingIt) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        TControlBoard::SetValue(1, runtime.GetAppData().Icb->SchemeShardControls.TxEventLogMaxEntries);
        ui64 txId = 100;
        TestMkDir(runtime, ++txId, "/MyRoot", "Recorded");
        env.TestWaitNotification(runtime, txId);
        TestMkDir(runtime, ++txId, "/MyRoot", "Lost");
        env.TestWaitNotification(runtime, txId);
        const auto reader = runtime.AllocateEdgeActor();
        const auto firstReply = ReadTxEvents(runtime, reader, 0);
        RebootTablet(runtime, TTestTxConfig::SchemeShard, reader);

        // when
        const auto replyAfterRestart = ReadTxEvents(runtime, reader, 0);

        // then
        UNIT_ASSERT_VALUES_EQUAL(firstReply.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_RESYNC_REQUIRED);
        UNIT_ASSERT_VALUES_EQUAL(replyAfterRestart.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_RESYNC_REQUIRED);
        UNIT_ASSERT_VALUES_EQUAL(replyAfterRestart.GetEndSeqNo(), firstReply.GetEndSeqNo());
    }

    Y_UNIT_TEST(ShouldRequireResyncWhenExplicitCursorDoesNotReportItCompleted) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        TControlBoard::SetValue(1, runtime.GetAppData().Icb->SchemeShardControls.TxEventLogMaxEntries);
        ui64 txId = 100;
        TestMkDir(runtime, ++txId, "/MyRoot", "Recorded");
        env.TestWaitNotification(runtime, txId);
        TestMkDir(runtime, ++txId, "/MyRoot", "Lost");
        env.TestWaitNotification(runtime, txId);
        const auto reader = runtime.AllocateEdgeActor();
        ReadTxEvents(runtime, reader, 2, 1);

        // when
        const auto repeatedReply = ReadTxEvents(runtime, reader, 2, 1);

        // then
        UNIT_ASSERT_VALUES_EQUAL(repeatedReply.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_RESYNC_REQUIRED);
    }

    Y_UNIT_TEST(ShouldRequireResyncWhenOperationsPassedWhileLogWasDisabled) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        auto& featureFlags = runtime.GetAppData().FeatureFlags;
        featureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;
        TestMkDir(runtime, ++txId, "/MyRoot", "Before");
        env.TestWaitNotification(runtime, txId);
        featureFlags.SetEnableSchemeShardTxEventLog(false);
        TestMkDir(runtime, ++txId, "/MyRoot", "Unrecorded");
        env.TestWaitNotification(runtime, txId);
        featureFlags.SetEnableSchemeShardTxEventLog(true);

        // when
        const auto reply = ReadTxEvents(runtime, runtime.AllocateEdgeActor(), 0);

        // then
        UNIT_ASSERT_VALUES_EQUAL(reply.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_RESYNC_REQUIRED);
    }

    Y_UNIT_TEST(ShouldRequireResyncAgainWhenOperationIsSkippedDuringResync) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        auto& featureFlags = runtime.GetAppData().FeatureFlags;
        featureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;
        TestMkDir(runtime, ++txId, "/MyRoot", "Before");
        env.TestWaitNotification(runtime, txId);
        featureFlags.SetEnableSchemeShardTxEventLog(false);
        TestMkDir(runtime, ++txId, "/MyRoot", "SkippedBeforeResync");
        env.TestWaitNotification(runtime, txId);
        const auto reader = runtime.AllocateEdgeActor();
        const ui64 resumeSeqNo = ReadTxEvents(runtime, reader, 0).GetEndSeqNo();
        TestMkDir(runtime, ++txId, "/MyRoot", "SkippedDuringResync");
        env.TestWaitNotification(runtime, txId);

        // when
        const auto reply = CompleteResync(runtime, reader, resumeSeqNo);

        // then
        UNIT_ASSERT_VALUES_EQUAL(reply.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_RESYNC_REQUIRED);
        UNIT_ASSERT_GT(reply.GetEndSeqNo(), resumeSeqNo);
    }

    Y_UNIT_TEST(ShouldTellWaitingReaderToResyncWhenOperationWasSkipped) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        auto& featureFlags = runtime.GetAppData().FeatureFlags;
        featureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;
        const auto reader = runtime.AllocateEdgeActor();
        SendReadTxEvents(runtime, reader, 0);
        runtime.SimulateSleep(TDuration::MilliSeconds(100));
        featureFlags.SetEnableSchemeShardTxEventLog(false);
        TestMkDir(runtime, ++txId, "/MyRoot", "Skipped");
        env.TestWaitNotification(runtime, txId);
        featureFlags.SetEnableSchemeShardTxEventLog(true);

        // when
        TestMkDir(runtime, ++txId, "/MyRoot", "Recorded");
        env.TestWaitNotification(runtime, txId);

        // then
        const auto reply = runtime.GrabEdgeEventRethrow<TEvSchemeShard::TEvTxEventsBatch>(reader);
        UNIT_ASSERT_VALUES_EQUAL(
            reply->Get()->Record.GetStatus(),
            NKikimrScheme::TEvTxEventsBatch::STATUS_RESYNC_REQUIRED);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.ItemsSize(), 0u);
    }

    Y_UNIT_TEST(ShouldAnswerReplacedReaderWhenAnotherOneStartsWaiting) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        const auto oldReader = runtime.AllocateEdgeActor();
        SendReadTxEvents(runtime, oldReader, 0);
        runtime.SimulateSleep(TDuration::MilliSeconds(100));

        // when
        SendReadTxEvents(runtime, runtime.AllocateEdgeActor(), 0);

        // then
        const auto reply = runtime.GrabEdgeEventRethrow<TEvSchemeShard::TEvTxEventsBatch>(oldReader);
        UNIT_ASSERT_VALUES_EQUAL(
            reply->Get()->Record.GetStatus(),
            NKikimrScheme::TEvTxEventsBatch::STATUS_OVERLOADED);
    }

    Y_UNIT_TEST(ShouldContinueFromFirstUnconfirmedWhenResyncIsFinished) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        TControlBoard::SetValue(1, runtime.GetAppData().Icb->SchemeShardControls.TxEventLogMaxEntries);
        ui64 txId = 100;
        TestMkDir(runtime, ++txId, "/MyRoot", "Recorded");
        env.TestWaitNotification(runtime, txId);
        TestMkDir(runtime, ++txId, "/MyRoot", "Lost");
        env.TestWaitNotification(runtime, txId);
        const auto reader = runtime.AllocateEdgeActor();
        const ui64 resumeSeqNo = ReadTxEvents(runtime, reader, 0).GetEndSeqNo();
        TestMkDir(runtime, ++txId, "/MyRoot", "DuringResync");
        env.TestWaitNotification(runtime, txId);
        CompleteResync(runtime, reader, resumeSeqNo);

        // when
        const auto batch = ReadTxEvents(runtime, reader, 0);

        // then
        UNIT_ASSERT_VALUES_EQUAL(batch.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_OK);
        UNIT_ASSERT_VALUES_EQUAL(batch.ItemsSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(batch.GetItems(0).GetTarget().GetPath(), "/MyRoot/DuringResync");
    }

    Y_UNIT_TEST(ShouldThrottleAndPauseReadsViaIcbControls) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;

        TestMkDir(runtime, ++txId, "/MyRoot", "ThrottleDir1");
        env.TestWaitNotification(runtime, txId);
        TestMkDir(runtime, ++txId, "/MyRoot", "ThrottleDir2");
        env.TestWaitNotification(runtime, txId);

        const auto reader = runtime.AllocateEdgeActor();

        // when
        TControlBoard::SetValue(0, runtime.GetAppData().Icb->SchemeShardControls.TxEventLogReadEnabled);
        const auto pausedReply = ReadTxEvents(runtime, reader, 1);

        TControlBoard::SetValue(1, runtime.GetAppData().Icb->SchemeShardControls.TxEventLogReadEnabled);
        TControlBoard::SetValue(5000, runtime.GetAppData().Icb->SchemeShardControls.TxEventLogReadIntervalDelayMs);
        const auto firstBatch = ReadTxEvents(runtime, reader, 1, 0, 0, 1);
        const auto throttledReply = ReadTxEvents(runtime, reader, 2, 1, 0, 1);

        // then
        UNIT_ASSERT_VALUES_EQUAL(pausedReply.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_OVERLOADED);
        UNIT_ASSERT_VALUES_EQUAL(firstBatch.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_OK);
        UNIT_ASSERT_VALUES_EQUAL(firstBatch.ItemsSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(throttledReply.GetStatus(), NKikimrScheme::TEvTxEventsBatch::STATUS_OVERLOADED);
        UNIT_ASSERT_GT(throttledReply.GetRetryAfterMs(), 0u);
    }

    Y_UNIT_TEST(ShouldClearWaitingReaderWhenTabletPipeDisconnects) {
        // given
        TTestBasicRuntime runtime;
        TTestEnv env(runtime);
        runtime.GetAppData().FeatureFlags.SetEnableSchemeShardTxEventLog(true);
        ui64 txId = 100;

        const auto reader = runtime.AllocateEdgeActor();
        const TActorId pipeClient = SendReadTxEvents(runtime, reader, 1, 0, 42);
        runtime.SimulateSleep(TDuration::MilliSeconds(100));

        // when
        runtime.ClosePipe(pipeClient, reader, 0);
        runtime.SimulateSleep(TDuration::MilliSeconds(100));

        TestMkDir(runtime, ++txId, "/MyRoot", "AfterPipeClose");
        env.TestWaitNotification(runtime, txId);

        // then
        const auto unexpectedBatch = runtime.GrabEdgeEvent<TEvSchemeShard::TEvTxEventsBatch>(
            reader,
            TDuration::MilliSeconds(200));
        UNIT_ASSERT(!unexpectedBatch);
    }
}
