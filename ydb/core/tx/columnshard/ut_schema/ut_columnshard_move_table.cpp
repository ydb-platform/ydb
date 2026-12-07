#include <ydb/core/base/blobstorage.h>
#include <ydb/core/kqp/compute_actor/kqp_compute_events.h>
#include <ydb/core/tx/columnshard/columnshard_impl.h>
#include <ydb/core/tx/columnshard/engines/changes/cleanup_portions.h>
#include <ydb/core/tx/columnshard/engines/changes/compaction.h>
#include <ydb/core/tx/columnshard/engines/changes/with_appended.h>
#include <ydb/core/tx/columnshard/engines/portions/portion_info.h>
#include <ydb/core/tx/columnshard/engines/scheme/objects_cache.h>
#include <ydb/core/tx/columnshard/hooks/abstract/abstract.h>
#include <ydb/core/tx/columnshard/hooks/testing/controller.h>
#include <ydb/core/tx/columnshard/operations/write_data.h>
#include <ydb/core/tx/columnshard/test_helper/columnshard_ut_common.h>
#include <ydb/core/tx/columnshard/test_helper/controllers.h>
#include <ydb/core/tx/columnshard/test_helper/shard_reader.h>
#include <ydb/core/tx/columnshard/test_helper/test_combinator.h>
#include <ydb/core/tx/columnshard/transactions/operators/ev_write/sync.h>

#include <ydb/library/actors/protos/unittests.pb.h>
#include <ydb/library/yverify_stream/yverify_stream.h>

#include <arrow/api.h>
#include <arrow/ipc/reader.h>
#include <util/string/join.h>
#include <util/string/printf.h>

namespace NKikimr {

using namespace NColumnShard;
using namespace Tests;
using namespace NTxUT;

using TTypeId = NScheme::TTypeId;
using TTypeInfo = NScheme::TTypeInfo;
using TDefaultTestsController = NKikimr::NYDBTest::NColumnShard::TController;

Y_UNIT_TEST_SUITE(MoveTable) {
    Y_UNIT_TEST(EmptyTable) {
        TTestBasicRuntime runtime;
        TTester::Setup(runtime);
        auto csDefaultControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();
        TActorId sender = runtime.AllocateEdgeActor();

        const ui64 srcPathId = 1;
        TestTableDescription testTable{};
        auto planStep = PrepareTablet(runtime, srcPathId, testTable.Schema);

        ui64 txId = 10;
        const ui64 dstPathId = 2;
        planStep = ProposeSchemaTx(runtime, sender, TTestSchema::MoveTableTxBody(srcPathId, dstPathId, 1), ++txId);
        PlanSchemaTx(runtime, sender, { planStep, txId });
    }

    Y_UNIT_TEST(WithUncomittedData) {
        TTestBasicRuntime runtime;
        TTester::Setup(runtime);
        auto csDefaultControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();
        TActorId sender = runtime.AllocateEdgeActor();

        const ui64 srcPathId = 1;
        TestTableDescription testTable{};
        auto planStep = PrepareTablet(runtime, srcPathId, testTable.Schema);

        ui64 txId = 10;
        int writeId = 10;
        std::vector<ui64> writeIds;
        const bool ok =
            WriteData(runtime, sender, writeId++, srcPathId, MakeTestBlob({ 0, 100 }, testTable.Schema), testTable.Schema, true, &writeIds);
        UNIT_ASSERT(ok);
        const ui64 dstPathId = 2;
        planStep = ProposeSchemaTx(runtime, sender, TTestSchema::MoveTableTxBody(srcPathId, dstPathId, 1), ++txId);
        {
            const bool ok = WriteData(
                runtime, sender, writeId++, srcPathId, MakeTestBlob({ 100, 200 }, testTable.Schema), testTable.Schema, true, &writeIds);
            UNIT_ASSERT(!ok);
        }
        PlanSchemaTx(runtime, sender, { planStep, txId });
        {
            TShardReader reader(runtime, TTestTxConfig::TxTablet0, srcPathId, NOlap::TSnapshot(planStep, txId));
            reader.SetReplyColumnIds(TTestSchema::ExtractIds(testTable.Schema));
            auto rb = reader.ReadAll();
            UNIT_ASSERT(!rb);
        }
        {
            TShardReader reader(runtime, TTestTxConfig::TxTablet0, dstPathId, NOlap::TSnapshot(planStep, txId));
            reader.SetReplyColumnIds(TTestSchema::ExtractIds(testTable.Schema));
            auto rb = reader.ReadAll();
            UNIT_ASSERT(!rb);
        }
    }

    Y_UNIT_TEST_COMBINATOR_3(WithCommitInProgress, Reboot, Distributed, MoveFirst) {
        TTestBasicRuntime runtime;
        TTester::Setup(runtime);
        auto controller = NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();
        TActorId sender = runtime.AllocateEdgeActor();

        const ui64 srcPathId = 1;
        const ui64 dstPathId = 2;
        const ui64 otherPathId = 3;
        TestTableDescription testTable{};
        auto planStep = PrepareTablet(runtime, srcPathId, testTable.Schema);
        NKikimrTxColumnShard::TSchemaTxBody createOther;
        UNIT_ASSERT(
            createOther.ParseFromString(TTestSchema::CreateTableTxBody(otherPathId, testTable.Standalone, testTable.Schema, testTable.Pk)));
        createOther.MutableSeqNo()->SetRound(2);
        planStep = ProposeSchemaTx(runtime, sender, createOther.SerializeAsString(), 10);
        PlanSchemaTx(runtime, sender, { planStep, 10 });

        const ui64 lockId = 1;
        const ui64 notProposedLockId = 2;
        const ui64 otherLockId = 3;
        int writeId = 10;
        std::vector<ui64> writeIds;
        for (const auto& [pathId, lock] :
            std::vector<std::pair<ui64, ui64>>{ { srcPathId, lockId }, { srcPathId, notProposedLockId }, { otherPathId, otherLockId } }) {
            UNIT_ASSERT(WriteData(runtime, sender, writeId++, pathId, MakeTestBlob({ 0, 100 }, testTable.Schema), testTable.Schema, true,
                &writeIds, NEvWrite::EModificationType::Upsert, lock));
        }
        const ui64 commitTxId = 11;
        if constexpr (Distributed) {
            auto commit = std::make_unique<NEvents::TDataEvents::TEvWrite>(commitTxId, NKikimrDataEvents::TEvWrite::MODE_PREPARE);
            auto& locks = *commit->Record.MutableLocks();
            locks.SetOp(NKikimrDataEvents::TKqpLocks::Commit);
            locks.AddSendingShards(TTestTxConfig::TxTablet0);
            locks.AddReceivingShards(TTestTxConfig::TxTablet0);
            locks.SetArbiterColumnShard(TTestTxConfig::TxTablet0);
            const auto* lock = controller->GetTheOnlyShard()->GetOperationsManager().GetLockOptional(lockId);
            UNIT_ASSERT(lock);
            auto* protoLock = locks.AddLocks();
            protoLock->SetLockId(lockId);
            protoLock->SetGeneration(lock->GetGeneration());
            protoLock->SetCounter(lock->GetInternalGenerationCounter());
            ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, commit.release());
            auto result = runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(sender);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED);
        } else {
            Y_UNUSED(ProposeCommit(runtime, sender, commitTxId, writeIds, lockId));
        }
        const ui64 otherCommitTxId = 12;
        Y_UNUSED(ProposeCommit(runtime, sender, otherCommitTxId, writeIds, otherLockId));
        // A schema transaction on another table must not block MoveTable either.
        createOther.MutableEnsureTables()->MutableTables(0)->SetPathId(99);
        createOther.MutableSeqNo()->SetRound(3);
        const ui64 otherSchemaTxId = 13;
        Y_UNUSED(ProposeSchemaTx(runtime, sender, createOther.SerializeAsString(), otherSchemaTxId));

        const ui64 moveTxId = 14;
        auto move = std::make_unique<TEvColumnShard::TEvProposeTransaction>(
            NKikimrTxColumnShard::TX_KIND_SCHEMA, 0, sender, moveTxId, TTestSchema::MoveTableTxBody(srcPathId, dstPathId, 1), 0, 0);
        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, move.release());
        auto prepared = runtime.GrabEdgeEvent<TEvColumnShard::TEvProposeTransactionResult>(sender, TDuration::Seconds(2));
        UNIT_ASSERT_C(prepared, "MoveTable must prepare without waiting for unplanned commits");
        UNIT_ASSERT_EQUAL(prepared->Get()->Record.GetStatus(), NKikimrTxColumnShard::PREPARED);
        UNIT_ASSERT(controller->GetTheOnlyShard()->GetOperationsManager().GetLockOptional(lockId)->IsBroken());
        UNIT_ASSERT(!controller->GetTheOnlyShard()->GetOperationsManager().GetLockOptional(otherLockId)->IsBroken());
        UNIT_ASSERT(controller->GetTheOnlyShard()->GetOperationsManager().GetLockOptional(notProposedLockId)->IsBroken());
        planStep = TPlanStep{ prepared->Get()->Record.GetMinStep() };
        if constexpr (Reboot) {
            RebootTablet(runtime, TTestTxConfig::TxTablet0, sender);
        }
        if constexpr (MoveFirst) {
            PlanSchemaTx(runtime, sender, { planStep, moveTxId });
            if constexpr (Reboot) {
                // The abort must survive even after the rename has completed.
                RebootTablet(runtime, TTestTxConfig::TxTablet0, sender);
            }
            planStep = TPlanStep{ planStep.Val() + 1 };
        }

        const auto planCommit = [&](const ui64 txId, const NKikimrDataEvents::TEvWriteResult::EStatus expectedStatus) {
            auto plan = std::make_unique<TEvTxProcessing::TEvPlanStep>(planStep.Val(), 0, TTestTxConfig::TxTablet0);
            auto* tx = plan->Record.AddTransactions();
            tx->SetTxId(txId);
            ActorIdToProto(sender, tx->MutableAckTo());
            ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, plan.release());
            auto result = runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(sender, TDuration::Seconds(5));
            UNIT_ASSERT(result);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetTxId(), txId);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), expectedStatus);
        };
        planCommit(commitTxId, NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN);
        UNIT_ASSERT(!controller->GetTheOnlyShard()->GetOperationsManager().GetLockOptional(lockId));
        if constexpr (!MoveFirst) {
            planStep = TPlanStep{ planStep.Val() + 1 };
            PlanSchemaTx(runtime, sender, { planStep, moveTxId });
        }

        planStep = TPlanStep{ planStep.Val() + 1 };
        // Rename leaves the other lock intact, but a restart breaks all restored locks.
        planCommit(otherCommitTxId,
            Reboot ? NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN : NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        planStep = TPlanStep{ planStep.Val() + 1 };
        PlanSchemaTx(runtime, sender, { planStep, otherSchemaTxId });
        for (const auto& [pathId, expectedRows] :
            std::vector<std::pair<ui64, ui32>>{ { srcPathId, 0 }, { dstPathId, 0 }, { otherPathId, Reboot ? 0 : 100 } }) {
            TShardReader reader(runtime, TTestTxConfig::TxTablet0, pathId, NOlap::TSnapshot{ planStep, otherSchemaTxId });
            reader.SetReplyColumnIds(TTestSchema::ExtractIds(testTable.Schema));
            const auto batch = reader.ReadAll();
            UNIT_ASSERT_VALUES_EQUAL(batch ? batch->num_rows() : 0, expectedRows);
        }
    }

    Y_UNIT_TEST(WriteToOtherTableAfterMoveKeepsLockBroken) {
        TTestBasicRuntime runtime;
        TTester::Setup(runtime);
        auto controller = NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();
        TActorId sender = runtime.AllocateEdgeActor();

        const ui64 srcPathId = 1;
        const ui64 dstPathId = 2;
        const ui64 otherPathId = 3;
        TestTableDescription testTable{};
        auto planStep = PrepareTablet(runtime, srcPathId, testTable.Schema);
        NKikimrTxColumnShard::TSchemaTxBody createOther;
        UNIT_ASSERT(
            createOther.ParseFromString(TTestSchema::CreateTableTxBody(otherPathId, testTable.Standalone, testTable.Schema, testTable.Pk)));
        createOther.MutableSeqNo()->SetRound(2);
        planStep = ProposeSchemaTx(runtime, sender, createOther.SerializeAsString(), 10);
        PlanSchemaTx(runtime, sender, { planStep, 10 });

        const ui64 lockId = 1;
        std::vector<ui64> writeIds;
        UNIT_ASSERT(WriteData(runtime, sender, 10, srcPathId, MakeTestBlob({ 0, 100 }, testTable.Schema), testTable.Schema, true, &writeIds,
            NEvWrite::EModificationType::Upsert, lockId));

        const ui64 moveTxId = 11;
        planStep = ProposeSchemaTx(runtime, sender, TTestSchema::MoveTableTxBody(srcPathId, dstPathId, 1), moveTxId);
        PlanSchemaTx(runtime, sender, { planStep, moveTxId });
        const auto* lock = controller->GetTheOnlyShard()->GetOperationsManager().GetLockOptional(lockId);
        UNIT_ASSERT(lock);
        UNIT_ASSERT(lock->IsBroken());

        // The same transaction keeps writing to a table that was not moved.
        Y_UNUSED(WriteData(runtime, sender, 11, otherPathId, MakeTestBlob({ 100, 200 }, testTable.Schema), testTable.Schema, true, &writeIds,
            NEvWrite::EModificationType::Upsert, lockId));
        UNIT_ASSERT(controller->GetTheOnlyShard()->GetOperationsManager().GetLockOptional(lockId)->IsBroken());

        // The commit must not succeed with only the writes made after the move.
        ProposeCommitFail(runtime, sender, TTestTxConfig::TxTablet0, 12, writeIds, lockId);
    }

    Y_UNIT_TEST_COMBINATOR_2(WithReadLock, Reboot, Planned) {
        TTestBasicRuntime runtime;
        TTester::Setup(runtime);
        auto controller = NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();
        TActorId sender = runtime.AllocateEdgeActor();
        const ui64 srcPathId = 1;
        const ui64 dstPathId = 2;
        const ui64 lockId = 123;
        const ui64 commitTxId = 20;
        const ui64 moveTxId = 21;
        const ui64 simpleCommitTxId = 22;
        const ui64 simpleLockId = 124;
        const ui64 peerTabletId = TTestTxConfig::TxTablet0 + 1;
        TestTableDescription testTable{};
        auto planStep = PrepareTablet(runtime, srcPathId, testTable.Schema);
        std::vector<ui64> writeIds;
        UNIT_ASSERT(WriteData(runtime, sender, 10, srcPathId, MakeTestBlob({ 0, 100 }, testTable.Schema), testTable.Schema, true, &writeIds));
        planStep = ProposeCommit(runtime, sender, 11, writeIds);
        PlanCommit(runtime, sender, planStep, 11);

        {
            auto scanObserver = runtime.AddObserver<TEvDataShard::TEvKqpScan>([&](auto& ev) {
                ev->Get()->Record.SetLockTxId(lockId);
                ev->Get()->Record.SetLockNodeId(runtime.GetNodeId());
            });
            TShardReader reader(runtime, TTestTxConfig::TxTablet0, srcPathId, NOlap::TSnapshot{ planStep, 11 });
            reader.SetReplyColumnIds(TTestSchema::ExtractIds(testTable.Schema));
            const auto batch = reader.ReadAll();
            UNIT_ASSERT(batch);
            UNIT_ASSERT_VALUES_EQUAL(batch->num_rows(), 100);
        }
        const auto* lock = controller->GetTheOnlyShard()->GetOperationsManager().GetLockOptional(lockId);
        UNIT_ASSERT(lock);
        UNIT_ASSERT(lock->GetWriteOperations().empty());
        UNIT_ASSERT(!lock->GetEvents().empty());
        auto commit = std::make_unique<NEvents::TDataEvents::TEvWrite>(commitTxId, NKikimrDataEvents::TEvWrite::MODE_PREPARE);
        auto& locks = *commit->Record.MutableLocks();
        locks.SetOp(NKikimrDataEvents::TKqpLocks::Commit);
        locks.AddSendingShards(TTestTxConfig::TxTablet0);
        locks.AddSendingShards(peerTabletId);
        locks.AddReceivingShards(TTestTxConfig::TxTablet0);
        locks.SetArbiterColumnShard(TTestTxConfig::TxTablet0);
        auto* protoLock = locks.AddLocks();
        protoLock->SetLockId(lockId);
        protoLock->SetGeneration(lock->GetGeneration());
        protoLock->SetCounter(lock->GetInternalGenerationCounter());
        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, commit.release());
        auto prepared = runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(sender);
        UNIT_ASSERT_VALUES_EQUAL(prepared->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED);
        planStep = TPlanStep{ prepared->Get()->Record.GetMinStep() };
        if constexpr (Planned) {
            UNIT_ASSERT(WriteData(runtime, sender, 12, srcPathId, MakeTestBlob({ 100, 200 }, testTable.Schema), testTable.Schema, true,
                &writeIds, NEvWrite::EModificationType::Upsert, simpleLockId));
            const auto simpleMinStep = ProposeCommit(runtime, sender, simpleCommitTxId, writeIds, simpleLockId);
            planStep = TPlanStep{ Max(planStep.Val(), simpleMinStep.Val()) };
        }
        const auto sendPlan = [&] {
            auto plan = std::make_unique<TEvTxProcessing::TEvPlanStep>(planStep.Val(), 0, TTestTxConfig::TxTablet0);
            auto* tx = plan->Record.AddTransactions();
            tx->SetTxId(commitTxId);
            ActorIdToProto(sender, tx->MutableAckTo());
            if constexpr (Planned) {
                auto* simpleTx = plan->Record.AddTransactions();
                simpleTx->SetTxId(simpleCommitTxId);
                ActorIdToProto(sender, simpleTx->MutableAckTo());
            }
            ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, plan.release());
        };
        if constexpr (Planned) {
            sendPlan();
            runtime.WaitFor("local commit vote saved, waiting for peer", [&] {
                const auto op = controller->GetTheOnlyShard()->GetProgressTxController().GetTxOperatorAs<TEvWriteCommitSyncTransactionOperator>(
                    commitTxId, ETxOperatorStatus::InProgress);
                return op->SerializeToProto().GetPrimaryTabletData().WaitShardsBrokenFlagsSize() == 1;
            });
        }
        auto move = std::make_unique<TEvColumnShard::TEvProposeTransaction>(
            NKikimrTxColumnShard::TX_KIND_SCHEMA, 0, sender, moveTxId, TTestSchema::MoveTableTxBody(srcPathId, dstPathId, 1), 0, 0);
        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, move.release());
        auto movePrepared = runtime.GrabEdgeEvent<TEvColumnShard::TEvProposeTransactionResult>(sender, TDuration::Seconds(2));
        UNIT_ASSERT_C(movePrepared, "MoveTable must not wait for the read participant");
        UNIT_ASSERT_EQUAL(movePrepared->Get()->Record.GetStatus(), NKikimrTxColumnShard::PREPARED);
        UNIT_ASSERT_VALUES_EQUAL(controller->GetTheOnlyShard()->GetOperationsManager().GetLockOptional(lockId)->IsBroken(), !Planned);
        if constexpr (Planned) {
            // The simple commit has a plan step but is queued behind the distributed participant.
            const auto* shard = controller->GetTheOnlyShard();
            UNIT_ASSERT(shard->GetProgressTxController().GetTxOperator(simpleCommitTxId, ETxOperatorStatus::InProgress)->IsPlanned());
            UNIT_ASSERT(!shard->GetOperationsManager().GetLockOptional(simpleLockId)->IsBroken());
        }
        const auto movePlanStep = TPlanStep{ Max(movePrepared->Get()->Record.GetMinStep(), planStep.Val() + 1) };
        if constexpr (Reboot) {
            RebootTablet(runtime, TTestTxConfig::TxTablet0, sender);
        }
        if constexpr (!Planned) {
            PlanSchemaTx(runtime, sender, { movePlanStep, moveTxId });
            if constexpr (Reboot) {
                RebootTablet(runtime, TTestTxConfig::TxTablet0, sender);
            }
            planStep = TPlanStep{ movePlanStep.Val() + 1 };
            sendPlan();
        }
        // Finish the distributed protocol after rename has prepared (or already completed).
        NKikimrTx::TReadSetData readSet;
        readSet.SetDecision(NKikimrTx::TReadSetData::DECISION_COMMIT);
        ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, new TEvTxProcessing::TEvReadSet(planStep.Val(), commitTxId, peerTabletId,
                                                                       TTestTxConfig::TxTablet0, peerTabletId, readSet.SerializeAsString()));
        auto result = runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(sender, TDuration::Seconds(5));
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetTxId(), commitTxId);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(),
            Planned ? NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED : NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN);
        if constexpr (Planned) {
            auto simpleResult = runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(sender, TDuration::Seconds(5));
            UNIT_ASSERT(simpleResult);
            UNIT_ASSERT_VALUES_EQUAL(simpleResult->Get()->Record.GetTxId(), simpleCommitTxId);
            UNIT_ASSERT_VALUES_EQUAL(simpleResult->Get()->Record.GetStatus(),
                Reboot ? NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN : NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
            PlanSchemaTx(runtime, sender, { movePlanStep, moveTxId });
            planStep = movePlanStep;
        }
        TShardReader reader(runtime, TTestTxConfig::TxTablet0, dstPathId, NOlap::TSnapshot{ planStep, Planned ? moveTxId : commitTxId });
        reader.SetReplyColumnIds(TTestSchema::ExtractIds(testTable.Schema));
        const auto batch = reader.ReadAll();
        UNIT_ASSERT(batch);
        UNIT_ASSERT_VALUES_EQUAL(batch->num_rows(), Planned && !Reboot ? 200 : 100);
    }

    Y_UNIT_TEST_DUO(WithData, Reboot) {
        TTestBasicRuntime runtime;
        TTester::Setup(runtime);
        auto csDefaultControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();
        TActorId sender = runtime.AllocateEdgeActor();

        const ui64 srcPathId = 1;
        TestTableDescription testTable{};
        auto planStep = PrepareTablet(runtime, srcPathId, testTable.Schema);

        ui64 txId = 10;
        int writeId = 10;
        std::vector<ui64> writeIds;
        const bool ok =
            WriteData(runtime, sender, writeId++, srcPathId, MakeTestBlob({ 0, 100 }, testTable.Schema), testTable.Schema, true, &writeIds);
        UNIT_ASSERT(ok);
        planStep = ProposeCommit(runtime, sender, ++txId, writeIds);
        PlanCommit(runtime, sender, planStep, txId);

        const ui64 dstPathId = 2;
        planStep = ProposeSchemaTx(runtime, sender, TTestSchema::MoveTableTxBody(srcPathId, dstPathId, 1), ++txId);
        PlanSchemaTx(runtime, sender, { planStep, txId });

        if (Reboot) {
            RebootTablet(runtime, TTestTxConfig::TxTablet0, sender);
        }

        //TODO fix me https://github.com/ydb-platform/ydb/issues/22489
        const auto expectedCachedCount = Reboot ? 2 : 1;
        UNIT_ASSERT_EQUAL(expectedCachedCount, NOlap::TSchemaCachesManager::GetCachedOwnersCount());

        {
            TShardReader reader(runtime, TTestTxConfig::TxTablet0, dstPathId, NOlap::TSnapshot(planStep, txId));
            reader.SetReplyColumnIds(TTestSchema::ExtractIds(testTable.Schema));
            auto rb = reader.ReadAll();
            UNIT_ASSERT(rb);
            UNIT_ASSERT_EQUAL(rb->num_rows(), 100);
        }

        {
            TShardReader reader(runtime, TTestTxConfig::TxTablet0, srcPathId, NOlap::TSnapshot(planStep, txId));
            reader.SetReplyColumnIds(TTestSchema::ExtractIds(testTable.Schema));
            auto rb = reader.ReadAll();
            UNIT_ASSERT(!rb);
        }
    }

    Y_UNIT_TEST(RenameAbsentTable_Negative) {
        TTestBasicRuntime runtime;
        TTester::Setup(runtime);
        auto csDefaultControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();
        TActorId sender = runtime.AllocateEdgeActor();

        const ui64 srcPathId = 1;
        TestTableDescription testTable{};
        const auto& planStep = PrepareTablet(runtime, srcPathId, testTable.Schema);
        Y_UNUSED(planStep);

        const ui64 absentPathId = 111;
        const ui64 dstPathId = 2;
        ui64 txId = 10;
        ProposeSchemaTxFail(runtime, sender, TTestSchema::MoveTableTxBody(absentPathId, dstPathId, 1), ++txId);
    }

    Y_UNIT_TEST(RenameToItself_Negative) {
        TTestBasicRuntime runtime;
        TTester::Setup(runtime);
        auto csDefaultControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();
        TActorId sender = runtime.AllocateEdgeActor();

        const ui64 srcPathId = 1;
        TestTableDescription testTable{};
        const auto& planStep = PrepareTablet(runtime, srcPathId, testTable.Schema);
        Y_UNUSED(planStep);
        ui64 txId = 10;
        ProposeSchemaTxFail(runtime, sender, TTestSchema::MoveTableTxBody(srcPathId, srcPathId, 1), ++txId);
    }

<<<<<<< HEAD
    Y_UNIT_TEST(WaitTxsIgnoresUnrelatedTxCompleted) {
=======
    // Verifies that MoveTable uses independent per-path seq_no tracking on the destination path.
    // Analogous to CopyAndDropIndependentSeqNo but for MoveTable.
    Y_UNIT_TEST(MoveTableIndependentSeqNo) {
>>>>>>> 2cb0d09f9fd (multitable move has been fixed (#61753))
        TTestBasicRuntime runtime;
        TTester::Setup(runtime);
        auto csDefaultControllerGuard = NKikimr::NYDBTest::TControllers::RegisterCSControllerGuard<TDefaultTestsController>();
        TActorId sender = runtime.AllocateEdgeActor();

        const ui64 srcPathId = 1;
        TestTableDescription testTable{};
<<<<<<< HEAD
        Y_UNUSED(PrepareTablet(runtime, srcPathId, testTable.Schema));

        ui64 txId = 10;
        int writeId = 10;
        std::vector<ui64> writeIdsSrc;
        const auto lockSrc = 1;
        {
            const bool ok = WriteData(runtime, sender, writeId++, srcPathId, MakeTestBlob({ 0, 100 }, testTable.Schema), testTable.Schema, true,
                &writeIdsSrc, NEvWrite::EModificationType::Upsert, lockSrc);
            UNIT_ASSERT(ok);
        }
        const auto commitSrcTxId = ++txId;
        const auto commitSrcPlanStep = ProposeCommit(runtime, sender, commitSrcTxId, writeIdsSrc, lockSrc);

        const ui64 dstPathId = 2;
        const auto moveTableTxId = ++txId;
        {
            auto event = std::make_unique<TEvColumnShard::TEvProposeTransaction>(
                NKikimrTxColumnShard::TX_KIND_SCHEMA, 0, sender, moveTableTxId, TTestSchema::MoveTableTxBody(srcPathId, dstPathId, 1), 0, 0);
            ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, event.release());
        }
        // Let MoveTable propose execute and register TWaitTxs before an unrelated tx completes.
        runtime.SimulateSleep(TDuration::MilliSeconds(100));

        TPlanStep lastPlanStep = commitSrcPlanStep;
        {
            constexpr ui64 auxPathId = 99;
            NKikimrTxColumnShard::TSchemaTxBody auxTx;
            Y_ABORT_UNLESS(auxTx.ParseFromString(TTestSchema::CreateTableTxBody(auxPathId, testTable.Schema, testTable.Pk)));
            auxTx.MutableSeqNo()->SetRound(2);
            TString auxTxBody;
            Y_PROTOBUF_SUPPRESS_NODISCARD auxTx.SerializeToString(&auxTxBody);
            const auto auxPlan = ProposeSchemaTx(runtime, sender, auxTxBody, ++txId);
            PlanSchemaTx(runtime, sender, { auxPlan, txId });
            lastPlanStep = auxPlan;
        }

        PlanCommit(runtime, sender, TPlanStep{ lastPlanStep.Val() + 1 }, commitSrcTxId);

        auto ev = runtime.GrabEdgeEvent<TEvColumnShard::TEvProposeTransactionResult>(sender);
        UNIT_ASSERT(ev);
        const auto& res = ev->Get()->Record;
        UNIT_ASSERT_EQUAL(res.GetTxId(), moveTableTxId);
        UNIT_ASSERT_EQUAL(res.GetStatus(), NKikimrTxColumnShard::PREPARED);
        const auto moveTablePlanStep = TPlanStep{ res.GetMaxStep() };
        PlanSchemaTx(runtime, sender, { moveTablePlanStep, moveTableTxId });

        {
            TShardReader reader(runtime, TTestTxConfig::TxTablet0, dstPathId, NOlap::TSnapshot{ moveTablePlanStep, moveTableTxId });
=======
        auto planStep = PrepareTablet(runtime, srcPathId, testTable.Schema);

        ui64 txId = 10;
        int writeId = 10;

        // Write and commit data to srcPathId so that move has something to work with
        std::vector<ui64> writeIds;
        {
            const bool ok =
                WriteData(runtime, sender, writeId++, srcPathId, MakeTestBlob({ 0, 100 }, testTable.Schema), testTable.Schema, true, &writeIds);
            UNIT_ASSERT(ok);
        }
        planStep = ProposeCommit(runtime, sender, ++txId, writeIds);
        PlanCommit(runtime, sender, planStep, txId);

        // MoveTable: src=1 -> dst=2, round=5 (high round for path 2)
        const ui64 moveDstPathId = 2;
        planStep = ProposeSchemaTx(runtime, sender, TTestSchema::MoveTableTxBody(srcPathId, moveDstPathId, 5), ++txId);
        PlanSchemaTx(runtime, sender, { planStep, txId });

        // Verify data is readable from the moved table
        {
            TShardReader reader(runtime, TTestTxConfig::TxTablet0, moveDstPathId, NOlap::TSnapshot(planStep, txId));
>>>>>>> 2cb0d09f9fd (multitable move has been fixed (#61753))
            reader.SetReplyColumnIds(TTestSchema::ExtractIds(testTable.Schema));
            auto rb = reader.ReadAll();
            UNIT_ASSERT(rb);
            UNIT_ASSERT_EQUAL(rb->num_rows(), 100);
        }
<<<<<<< HEAD
=======

        // DropTable: path=2, round=1 (lower round than the MoveTable's round=5 for same path — should fail)
        ProposeSchemaTxFail(runtime, sender, TTestSchema::DropTableTxBody(moveDstPathId, 1), ++txId);

        // DropTable on path 2 with round=6 should succeed (higher round than MoveTable's round=5)
        planStep = ProposeSchemaTx(runtime, sender, TTestSchema::DropTableTxBody(moveDstPathId, 6), ++txId);
        PlanSchemaTx(runtime, sender, { planStep, txId });
>>>>>>> 2cb0d09f9fd (multitable move has been fixed (#61753))
    }
}
}   // namespace NKikimr
