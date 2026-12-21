#include "shard_with_portions.h"

#include <ydb/core/base/tx_processing.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/columnshard/bg_tasks/events/local.h>
#include <ydb/core/tx/columnshard/columnshard_schema.h>
#include <ydb/core/tx/columnshard/engines/changes/cleanup_portions.h>
#include <ydb/core/tx/columnshard/engines/changes/compaction.h>

#include <algorithm>
#include <set>

namespace NKikimr {

using namespace NColumnShard;
using namespace NTxUT;
using namespace NTxUT::NPortionTests;

namespace {

TString TruncateTableTxBody(ui64 tableId, ui32 round) {
    NKikimrTxColumnShard::TSchemaTxBody tx;
    TSchemeShardLocalPathId::FromRawValue(tableId).ToProto(*tx.MutableTruncateTable());
    tx.MutableSeqNo()->SetRound(round);
    return tx.SerializeAsString();
}

class TObservedCleanup: public NOlap::TCleanupPortionsColumnEngineChanges {
    void DoWriteIndexOnExecute(TColumnShard* self, NOlap::TWriteIndexContext& context) override {
        TCleanupPortionsColumnEngineChanges::DoWriteIndexOnExecute(self, context);
        LastTruncateOnExecute = context.EngineLogs.GetTables().begin()->second->GetLastTruncate();
    }

public:
    using TCleanupPortionsColumnEngineChanges::TCleanupPortionsColumnEngineChanges;
    std::optional<NOlap::TSnapshot> LastTruncateOnExecute;
};

class TTruncateShard: public TShardWithPortionsBase<> {
public:
    using TShardWithPortionsBase::TShardWithPortionsBase;

    NOlap::TSnapshot ProposeTruncate(ui32 round = 2) {
        const auto txId = TxId++;
        return { ProposeSchemaTx(Runtime, Sender, TruncateTableTxBody(TableId, round), txId), txId };
    }

    NOlap::TSnapshot Truncate(ui32 round = 2) {
        const auto truncate = ProposeTruncate(round);
        PlanSchemaTx(Runtime, Sender, truncate);
        return truncate;
    }

    ui64 RowsAt(const NOlap::TSnapshot& snapshot) {
        TShardReader reader(Runtime, TTestTxConfig::TxTablet0, TableId, snapshot);
        reader.SetReplyColumnIds(Table.GetColumnIds({ "timestamp" }));
        reader.ReadAll();
        UNIT_ASSERT(reader.IsCorrectlyFinished());
        return reader.GetRecordsCount();
    }

    const TLockFeatures& GetLock(ui64 lockId) {
        return Controller->GetTheOnlyShard()->GetOperationsManager().GetLockVerified(lockId);
    }

    std::unique_ptr<TShardReader> RegisterLockingScan(ui64 lockId, const NOlap::TSnapshot& snapshot, ui64 tableId = TableId,
        NKikimrDataEvents::ELockMode mode = NKikimrDataEvents::OPTIMISTIC) {
        auto reader = std::make_unique<TShardReader>(Runtime, TTestTxConfig::TxTablet0, tableId, snapshot);
        reader->SetReplyColumnIds(Table.GetColumnIds({ "timestamp" }));
        reader->AddRange(MakeTestRange({ 1, 1 }, true, true, Table.Pk));
        const auto configureScan = Runtime.AddObserver<TEvDataShard::TEvKqpScan>([lockId, mode](const auto& ev) {
            ev->Get()->Record.SetTxId(lockId);
            ev->Get()->Record.SetScanId(1);
            ev->Get()->Record.SetLockTxId(lockId);
            ev->Get()->Record.SetLockMode(mode);
        });
        reader->StartScanner();
        Runtime.WaitFor("scan registered its lock", [&] {
            const auto* lock = Controller->GetTheOnlyShard()->GetOperationsManager().GetLockOptional(lockId);
            return lock && (mode == NKikimrDataEvents::OPTIMISTIC_SNAPSHOT_ISOLATION ||
                               lock->HasReadLockForTable(TSchemeShardLocalPathId::FromRawValue(tableId)));
        }, TDuration::Seconds(10));
        return reader;
    }

    std::unique_ptr<TShardReader> StartLockingScan(ui64 lockId, ui64 tableId = TableId) {
        auto reader = RegisterLockingScan(lockId, Snapshot, tableId);
        UNIT_ASSERT(reader->WaitScannerAnswer(TDuration::Seconds(10)));
        UNIT_ASSERT(!reader->IsError());
        UNIT_ASSERT(!GetLock(lockId).IsBroken());
        return reader;
    }

    bool ReadLockBrokenAt(const NOlap::TSnapshot& snapshot, ui64 tableId = TableId) {
        const auto lockId = TxId++;
        auto reader = RegisterLockingScan(lockId, snapshot, tableId);
        UNIT_ASSERT(reader->WaitScannerAnswer(TDuration::Seconds(10)));
        UNIT_ASSERT(!reader->IsError());
        ReadRows(*reader);
        return GetLock(lockId).IsBroken();
    }

    void WriteUnderLock(ui64 lockId) {
        UNIT_ASSERT(WriteData(Runtime, Sender, TxId++, TableId, MakeTestBlob({ 600, 610 }, Table.Schema), Table.Schema, true, nullptr,
            NEvWrite::EModificationType::Replace, lockId));
        UNIT_ASSERT(!GetLock(lockId).GetWriteOperations().empty());
        UNIT_ASSERT(!GetLock(lockId).IsBroken());
    }

    NKikimrDataEvents::TEvWriteResult WaitWriteReply() {
        const auto result = Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(Sender, TDuration::Seconds(10));
        UNIT_ASSERT(result);
        return result->Get()->Record;
    }

    NKikimrDataEvents::TEvWriteResult::EStatus SnapshotIsolatedReplace(ui64 lockId, ui64 tableId = TableId) {
        const auto configureWrite = Runtime.AddObserver<NEvents::TDataEvents::TEvWrite>([this](const auto& ev) {
            auto& record = ev->Get()->Record;
            record.SetLockMode(NKikimrDataEvents::OPTIMISTIC_SNAPSHOT_ISOLATION);
            record.MutableMvccSnapshot()->SetStep(Snapshot.GetPlanStep());
            record.MutableMvccSnapshot()->SetTxId(Snapshot.GetTxId());
        });
        UNIT_ASSERT(WriteData(Runtime, Sender, TxId++, tableId, MakeTestBlob({ 600, 610 }, Table.Schema), Table.Schema, false, nullptr,
            NEvWrite::EModificationType::Replace, lockId));
        return WaitWriteReply().GetStatus();
    }

    void CheckCommitAbortsAfterTruncate(ui64 lockId) {
        const auto txId = TxId++;
        const auto minStep = ProposeCommit(Runtime, Sender, txId, {}, lockId);
        UNIT_ASSERT(!GetLock(lockId).IsBroken());
        const auto truncate = Truncate();
        PlanWriteTx(Runtime, Sender, { std::max(minStep.Val(), truncate.GetPlanStep() + 1), txId }, false);
        const auto result = WaitWriteReply();
        UNIT_ASSERT_VALUES_EQUAL(result.GetTxId(), txId);
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN);
    }

    void Plan(ui64 tabletId, ui64 step, std::initializer_list<ui64> txIds) {
        auto plan = MakeHolder<TEvTxProcessing::TEvPlanStep>(step, 0, tabletId);
        for (const auto txId : txIds) {
            plan->Record.AddTransactions()->SetTxId(txId);
        }
        ForwardToTablet(Runtime, tabletId, Sender, plan.Release());
    }

    void CreatePeer(ui64 tabletId) {
        CreateTestBootstrapper(Runtime, CreateTestTabletInfo(tabletId, TTabletTypes::ColumnShard), &CreateColumnShard);
        Runtime.WaitFor("peer started", [&] {
            return Controller->IsActiveTablet(tabletId);
        }, TDuration::Seconds(10));
        const auto txId = TxId++;
        const auto body = TTestSchema::CreateInitShardTxBody(TableId, true, Table.Schema, Table.Pk);
        auto create = MakeHolder<TEvColumnShard::TEvProposeTransaction>(NKikimrTxColumnShard::TX_KIND_SCHEMA, 0, Sender, txId, body, 0, 0);
        *create->Record.MutableProcessingParams() = ExtractProcessingParams(*Runtime.GetAppData().DomainsInfo->GetDomain());
        ForwardToTablet(Runtime, tabletId, Sender, create.Release());
        const auto prepared = Runtime.GrabEdgeEvent<TEvColumnShard::TEvProposeTransactionResult>(Sender, TDuration::Seconds(10));
        UNIT_ASSERT(prepared);
        UNIT_ASSERT_EQUAL(prepared->Get()->Record.GetStatus(), NKikimrTxColumnShard::PREPARED);
        ForwardToTablet(Runtime, tabletId, Sender, new TEvColumnShard::TEvNotifyTxCompletion(txId));
        Plan(tabletId, prepared->Get()->Record.GetMinStep(), { txId });
        WaitSchemaTxCompletion(Runtime, Sender, txId);
    }

    ui64 PrepareParticipant(ui64 tabletId, ui64 lockId, ui64 txId) {
        UNIT_ASSERT(WriteData(Runtime, Sender, tabletId, TxId++, TableId, MakeTestBlob({ 600, 610 }, Table.Schema), Table.Schema, nullptr,
            NEvWrite::EModificationType::Replace, lockId));
        const auto write = WaitWriteReply();
        UNIT_ASSERT_VALUES_EQUAL(write.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        UNIT_ASSERT_VALUES_EQUAL(write.TxLocksSize(), 1);

        auto commit = MakeHolder<NEvents::TDataEvents::TEvWrite>(txId, NKikimrDataEvents::TEvWrite::MODE_PREPARE);
        auto& locks = *commit->Record.MutableLocks();
        locks.SetOp(NKikimrDataEvents::TKqpLocks::Commit);
        *locks.AddLocks() = write.GetTxLocks(0);
        for (const auto id : { TTestTxConfig::TxTablet0, TTestTxConfig::TxTablet1 }) {
            locks.AddSendingShards(id);
            locks.AddReceivingShards(id);
        }
        locks.SetArbiterColumnShard(TTestTxConfig::TxTablet1);
        ForwardToTablet(Runtime, tabletId, Sender, commit.Release());
        const auto prepared = WaitWriteReply();
        UNIT_ASSERT_VALUES_EQUAL(prepared.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED);
        return prepared.GetMinStep();
    }

    TEvPrivate::TEvWriteIndex::TPtr TakeCompaction() {
        WriteAndCommit(TableId, { 0, 100 });
        TBlockEvents<TEvPrivate::TEvWriteIndex> publication(Runtime, [](const auto& ev) {
            return ev->Get()->GetPutStatus() == NKikimrProto::OK &&
                   dynamic_cast<const NOlap::TCompactColumnEngineChanges*>(ev->Get()->IndexChanges.get());
        });
        Controller->EnableBackground(NYDBTest::ICSController::EBackground::Compaction);
        SendPeriodicWakeup();
        Runtime.WaitFor("compaction ready to publish", [&] {
            return !publication.empty();
        }, TDuration::Seconds(30));
        Controller->DisableBackground(NYDBTest::ICSController::EBackground::Compaction);
        return std::move(publication.front());
    }

    auto BlockCommitCompletion() {
        return TBlockEvents<TEvTablet::TEvCommitResult>(Runtime, [](const auto& ev) {
            return ev->Get()->TabletID == TTestTxConfig::TxTablet0;
        });
    }

    void WaitTruncateExecuted(const NOlap::TSnapshot& truncate) {
        Runtime.WaitFor("truncate executed", [&] {
            return Engine().GetTables().begin()->second->GetLastTruncate() == truncate;
        }, TDuration::Seconds(10));
    }

    void ExecutePlannedTruncate(const NOlap::TSnapshot& truncate) {
        Plan(TTestTxConfig::TxTablet0, truncate.GetPlanStep(), { truncate.GetTxId() });
        WaitTruncateExecuted(truncate);
    }

    void PersistTruncates(const std::vector<NOlap::TSnapshot>& snapshots) {
        class TTxSaveTruncates: public NTabletFlatExecutor::ITransaction {
            const TInternalPathId PathId;
            const std::vector<NOlap::TSnapshot> Snapshots;
            bool& Done;

        public:
            TTxSaveTruncates(TInternalPathId pathId, const std::vector<NOlap::TSnapshot>& snapshots, bool& done)
                : PathId(pathId)
                , Snapshots(snapshots)
                , Done(done)
            {
            }

            bool Execute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext&) override {
                NIceDb::TNiceDb db(txc.DB);
                for (const auto& snapshot : Snapshots) {
                    Schema::SaveTableTruncate(db, PathId, snapshot);
                }
                return true;
            }

            void Complete(const TActorContext&) override {
                Done = true;
            }
        };

        bool done = false;
        const auto pathId = Engine().GetTables().begin()->first;
        Runtime.Send(Controller->GetTheOnlyShard()->SelfId(), Sender,
            new NOlap::NBackground::TEvExecuteGeneralLocalTransaction(std::make_unique<TTxSaveTruncates>(pathId, snapshots, done)));
        Runtime.WaitFor("truncate markers persisted", [&] {
            return done;
        }, TDuration::Seconds(10));
    }

    NOlap::TSnapshot BeforeFirstWrite() {
        auto first = Snapshot;
        for (const auto& [_, portion] : Engine().GetTables().begin()->second->GetPortions()) {
            first = std::min(first, portion->GetAppearanceSnapshotVerified());
        }
        return first.GetPreviousSnapshot();
    }

    std::shared_ptr<TObservedCleanup> RunMarkerCleanup(const NOlap::TSnapshot& truncate, NKikimrProto::EReplyStatus status) {
        const auto tabletId = Controller->GetTheOnlyShard()->SelfId();
        auto* tablet = dynamic_cast<TColumnShard*>(Runtime.FindActor(tabletId));
        UNIT_ASSERT(tablet);
        const auto finished = Controller->GetCleaningFinishedCounter().Val();
        const auto cleanup = Runtime.RunCall([&] {
            auto task = std::make_shared<TObservedCleanup>(tablet->GetStoragesManager());
            task->SetTruncatesToDrop({ { Engine().GetTables().begin()->first, truncate } });
            task->SetMinSnapshotForNewReads(Snapshot);
            task->Start(*tablet);
            return task;
        });
        auto event = std::make_unique<TEvPrivate::TEvWriteIndex>(cleanup, false);
        event->SetPutStatus(status);
        Runtime.Send(tabletId, Sender, event.release());
        Runtime.WaitFor("marker cleanup finished", [&] {
            return Controller->GetCleaningFinishedCounter().Val() > finished;
        }, TDuration::Seconds(10));
        return cleanup;
    }
};

}   // namespace

Y_UNIT_TEST_SUITE(TColumnShardTruncate) {
    Y_UNIT_TEST(PlannedTruncateMarksLivePortions) {
        TTruncateShard shard({ .DeferredLoading = false });
        shard.Controller->DisableBackground(NYDBTest::ICSController::EBackground::Cleanup);
        const auto truncate = shard.Truncate();

        const auto& portions = shard.Engine().GetTables().begin()->second->GetPortions();
        UNIT_ASSERT(!portions.empty());
        for (const auto& [_, portion] : portions) {
            UNIT_ASSERT_VALUES_EQUAL(portion->GetRemoveSnapshotVerified(), truncate);
        }
    }

    Y_UNIT_TEST(RejectTruncateOfReadOnlyCopy) {
        TTruncateShard shard({ .DeferredLoading = false });
        const ui64 copyId = TableId + 1;
        Y_UNUSED(SetupSchema(shard.Runtime, shard.Sender, TTestSchema::CopyTableTxBody(TableId, copyId, 2), shard.TxId++));
        ProposeSchemaTxFail(shard.Runtime, shard.Sender, TruncateTableTxBody(copyId, 3), shard.TxId++);
    }

    Y_UNIT_TEST(ScanKeepsItsSnapshotAcrossTruncate) {
        TTruncateShard shard({ .DeferredLoading = false });
        auto reader = shard.StartScan({ 0, 499 });
        UNIT_ASSERT(reader->WaitScannerAnswer());
        UNIT_ASSERT(!reader->IsError());

        const auto truncate = shard.Truncate();
        UNIT_ASSERT_VALUES_EQUAL(shard.RowsAt(truncate), 0);
        UNIT_ASSERT_VALUES_EQUAL(shard.ReadRows(*reader), 300);
    }

    Y_UNIT_TEST(TruncateBreaksRunningReadLockOnExecute) {
        TTruncateShard shard({ .DeferredLoading = false });
        const auto lockId = shard.TxId++;
        auto reader = shard.StartLockingScan(lockId);
        const auto truncate = shard.ProposeTruncate();
        UNIT_ASSERT(!shard.GetLock(lockId).IsBroken());

        auto commits = shard.BlockCommitCompletion();
        shard.ExecutePlannedTruncate(truncate);
        UNIT_ASSERT(shard.GetLock(lockId).IsBroken());
        commits.Stop().Unblock();
        UNIT_ASSERT_VALUES_EQUAL(shard.ReadRows(*reader), 1);
    }

    Y_UNIT_TEST(TruncateBreaksLockAfterScanFinishes) {
        TTruncateShard shard({ .DeferredLoading = false });
        const auto lockId = shard.TxId++;
        shard.ReadRows(*shard.StartLockingScan(lockId));
        shard.Truncate();
        UNIT_ASSERT(shard.GetLock(lockId).IsBroken());
    }

    Y_UNIT_TEST(TruncateBreaksReadWriteLock) {
        TTruncateShard shard({ .DeferredLoading = false });
        const auto lockId = shard.TxId++;
        shard.ReadRows(*shard.StartLockingScan(lockId));
        shard.WriteUnderLock(lockId);
        shard.Truncate();
        UNIT_ASSERT(shard.GetLock(lockId).IsBroken());
    }

    Y_UNIT_TEST(TruncatePreservesWriteOnlyLock) {
        TTruncateShard shard({ .DeferredLoading = false });
        const auto lockId = shard.TxId++;
        shard.WriteUnderLock(lockId);
        shard.Truncate();
        UNIT_ASSERT(!shard.GetLock(lockId).IsBroken());
    }

    Y_UNIT_TEST(TruncatePreservesReadLockOnAnotherTable) {
        TTruncateShard shard({ .TableCount = 2, .DeferredLoading = false });
        const auto lockId = shard.TxId++;
        shard.ReadRows(*shard.StartLockingScan(lockId, TableId + 1));
        shard.Truncate();
        UNIT_ASSERT(!shard.GetLock(lockId).IsBroken());
    }

    Y_UNIT_TEST(TruncatePreservesReadLockOnCopy) {
        TTruncateShard shard({ .DeferredLoading = false });
        const ui64 copyId = TableId + 1;
        Y_UNUSED(SetupSchema(shard.Runtime, shard.Sender, TTestSchema::CopyTableTxBody(TableId, copyId, 2), shard.TxId++));
        const auto lockId = shard.TxId++;
        shard.ReadRows(*shard.StartLockingScan(lockId, copyId));
        shard.Truncate(3);
        UNIT_ASSERT(!shard.GetLock(lockId).IsBroken());
    }

    Y_UNIT_TEST(LateReadLockAtTruncateBoundary) {
        TTruncateShard shard({ .DeferredLoading = false });
        const auto truncate = shard.Truncate();
        UNIT_ASSERT(shard.ReadLockBrokenAt(truncate.GetPreviousSnapshot()));
        UNIT_ASSERT(shard.ReadLockBrokenAt(truncate));
        UNIT_ASSERT(!shard.ReadLockBrokenAt({ truncate.GetPlanStep(), truncate.GetTxId() + 1 }));
    }

    Y_UNIT_TEST(LateReadLockOnEmptyTruncatedTable) {
        TTruncateShard shard({ .DeferredLoading = false });
        shard.Controller->DisableBackground(NYDBTest::ICSController::EBackground::Cleanup);
        const ui64 emptyTable = TableId + 1;
        const auto create = TTestSchema::CreateTableTxBody(emptyTable, shard.Table.Standalone, shard.Table.Schema, shard.Table.Pk, {}, 1);
        Y_UNUSED(SetupSchema(shard.Runtime, shard.Sender, create, shard.TxId++));
        const auto txId = shard.TxId++;
        const auto step = SetupSchema(shard.Runtime, shard.Sender, TruncateTableTxBody(emptyTable, 2), txId);
        UNIT_ASSERT(shard.ReadLockBrokenAt({ step, txId }, emptyTable));
    }

    Y_UNIT_TEST(LateReadLockBeforeTruncateComplete) {
        TTruncateShard shard({ .DeferredLoading = false });
        const auto truncate = shard.ProposeTruncate();
        auto commits = shard.BlockCommitCompletion();
        shard.ExecutePlannedTruncate(truncate);

        const auto lockId = shard.TxId++;
        auto reader = shard.RegisterLockingScan(lockId, shard.Snapshot);
        UNIT_ASSERT(shard.Controller->GetTheOnlyShard()->GetSnapshotOrdering().GetLastCompletedTx() < truncate);
        UNIT_ASSERT(shard.GetLock(lockId).IsBroken());
        commits.Stop().Unblock();
        UNIT_ASSERT(reader->WaitScannerAnswer(TDuration::Seconds(10)));
        UNIT_ASSERT(!reader->IsError());
        UNIT_ASSERT_VALUES_EQUAL(shard.ReadRows(*reader), 1);
    }

    Y_UNIT_TEST(LateReadLockAfterTruncateRestart) {
        TTruncateShard shard({ .DeferredLoading = false });
        shard.Controller->DisableBackground(NYDBTest::ICSController::EBackground::Cleanup);
        shard.Truncate();
        shard.WriteAndCommit(TableId, { 600, 610 });
        shard.Truncate(3);
        shard.Reboot();
        UNIT_ASSERT(shard.ReadLockBrokenAt(shard.Snapshot));
    }

    Y_UNIT_TEST(LateReadLockOnCopySurvivesSourceTruncate) {
        TTruncateShard shard({ .DeferredLoading = false });
        const ui64 copyId = TableId + 1;
        Y_UNUSED(SetupSchema(shard.Runtime, shard.Sender, TTestSchema::CopyTableTxBody(TableId, copyId, 2), shard.TxId++));
        const auto truncate = shard.Truncate(3);
        UNIT_ASSERT(!shard.ReadLockBrokenAt(truncate, copyId));
    }

    Y_UNIT_TEST(CommitSerializableReadWriteAfterTruncate) {
        TTruncateShard shard({ .DeferredLoading = false });
        const auto lockId = shard.TxId++;
        shard.ReadRows(*shard.StartLockingScan(lockId));
        shard.WriteUnderLock(lockId);
        shard.CheckCommitAbortsAfterTruncate(lockId);
    }

    Y_UNIT_TEST(CommitSerializableBlindWriteAfterTruncate) {
        TTruncateShard shard({ .DeferredLoading = false });
        const auto lockId = shard.TxId++;
        shard.WriteUnderLock(lockId);
        shard.Truncate();
        const auto txId = shard.TxId++;
        const NOlap::TSnapshot commit(ProposeCommit(shard.Runtime, shard.Sender, txId, {}, lockId), txId);
        PlanWriteTx(shard.Runtime, shard.Sender, commit);
        UNIT_ASSERT_VALUES_EQUAL(shard.RowsAt(commit), 10);
    }

    Y_UNIT_TEST(CommitSnapshotIsolatedReadAcrossTruncate) {
        TTruncateShard shard({ .TableCount = 2, .DeferredLoading = false });
        const auto lockId = shard.TxId++;
        auto reader = shard.RegisterLockingScan(lockId, shard.Snapshot, TableId, NKikimrDataEvents::OPTIMISTIC_SNAPSHOT_ISOLATION);
        UNIT_ASSERT(reader->WaitScannerAnswer(TDuration::Seconds(10)));
        UNIT_ASSERT(!reader->IsError());
        UNIT_ASSERT_VALUES_EQUAL(shard.SnapshotIsolatedReplace(lockId, TableId + 1), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        shard.Truncate();
        UNIT_ASSERT_VALUES_EQUAL(shard.ReadRows(*reader), 1);
        const auto txId = shard.TxId++;
        PlanWriteTx(shard.Runtime, shard.Sender, { ProposeCommit(shard.Runtime, shard.Sender, txId, {}, lockId), txId });
    }

    Y_UNIT_TEST(CommitSnapshotIsolatedWriteAfterTruncate) {
        TTruncateShard shard({ .DeferredLoading = false });
        const auto lockId = shard.TxId++;
        UNIT_ASSERT_VALUES_EQUAL(shard.SnapshotIsolatedReplace(lockId), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        shard.CheckCommitAbortsAfterTruncate(lockId);
    }

    Y_UNIT_TEST(LateSnapshotIsolatedWriteAfterTruncate) {
        TTruncateShard shard({ .DeferredLoading = false });
        shard.Truncate();
        UNIT_ASSERT_VALUES_EQUAL(shard.SnapshotIsolatedReplace(shard.TxId++), NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN);
    }

    Y_UNIT_TEST(CommitDecisionSurvivesTruncateBeforeComplete) {
        TTruncateShard shard({ .DeferredLoading = false });
        const auto lockId = shard.TxId++;
        shard.ReadRows(*shard.StartLockingScan(lockId));
        shard.WriteUnderLock(lockId);
        const auto txId = shard.TxId++;
        const auto minStep = ProposeCommit(shard.Runtime, shard.Sender, txId, {}, lockId);
        const auto truncate = shard.ProposeTruncate();
        const auto step = std::max(minStep.Val(), truncate.GetPlanStep());

        auto commits = shard.BlockCommitCompletion();
        shard.Plan(TTestTxConfig::TxTablet0, step, { txId, truncate.GetTxId() });
        shard.WaitTruncateExecuted({ step, truncate.GetTxId() });
        UNIT_ASSERT(shard.GetLock(lockId).IsBroken());
        commits.Stop().Unblock();
        const auto result = shard.WaitWriteReply();
        UNIT_ASSERT_VALUES_EQUAL(result.GetTxId(), txId);
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
    }

    Y_UNIT_TEST(CommitDistributedTransactionWithTruncatedSecondary) {
        TTruncateShard shard({ .DeferredLoading = false });
        const auto lockId = shard.TxId++;
        shard.ReadRows(*shard.StartLockingScan(lockId));
        const ui64 secondary = TTestTxConfig::TxTablet0;
        const ui64 arbiter = TTestTxConfig::TxTablet1;
        shard.CreatePeer(arbiter);
        const auto txId = shard.TxId++;
        const auto secondaryMin = shard.PrepareParticipant(secondary, lockId, txId);
        const auto arbiterMin = shard.PrepareParticipant(arbiter, lockId, txId);
        const auto truncate = shard.Truncate();
        const auto step = std::max({ secondaryMin, arbiterMin, truncate.GetPlanStep() + 1 });
        shard.Plan(secondary, step, { txId });
        shard.Plan(arbiter, step, { txId });

        std::set<ui64> pending = { secondary, arbiter };
        while (!pending.empty()) {
            const auto record = shard.WaitWriteReply();
            UNIT_ASSERT_VALUES_EQUAL(record.GetTxId(), txId);
            UNIT_ASSERT(pending.erase(record.GetOrigin()));
            UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN);
        }
    }

    Y_UNIT_TEST(FullLoadRestoresVisibilityBetweenTruncates) {
        TTruncateShard shard({ .DeferredLoading = false });
        shard.Controller->DisableBackground(NYDBTest::ICSController::EBackground::Cleanup);
        const auto before = shard.Snapshot;
        const auto first = shard.Truncate();
        shard.WriteAndCommit(TableId, { 600, 610 });
        const auto between = shard.Snapshot;
        const auto second = shard.Truncate(3);
        shard.Reboot();

        const auto& markers = shard.Engine().GetTables().begin()->second->GetTruncates();
        UNIT_ASSERT(markers.contains(first));
        UNIT_ASSERT(markers.contains(second));
        UNIT_ASSERT_VALUES_EQUAL(shard.RowsAt(before), 300);
        UNIT_ASSERT_VALUES_EQUAL(shard.RowsAt(first), 0);
        UNIT_ASSERT_VALUES_EQUAL(shard.RowsAt(between), 10);
        UNIT_ASSERT_VALUES_EQUAL(shard.RowsAt(second), 0);
    }

    Y_UNIT_TEST(TruncateDuringDeferredLoading) {
        TTruncateShard shard;
        shard.Controller->DisableBackground(NYDBTest::ICSController::EBackground::Cleanup);
        shard.AllowBatches(1);
        shard.Reboot();
        shard.WaitBatchesLoaded(1);
        const auto& granule = *shard.Engine().GetTables().begin()->second;
        UNIT_ASSERT_VALUES_EQUAL(granule.GetDataStats().GetWritten().GetRecordsCount(), 100);
        UNIT_ASSERT_VALUES_EQUAL(shard.GetTableStats().GetRowCount(), 300);

        shard.Truncate();
        UNIT_ASSERT_VALUES_EQUAL(shard.GetTableStats().GetRowCount(), 0);
        shard.AllowBatches(std::nullopt);
        shard.WaitBatchesLoaded(3);
        UNIT_ASSERT_VALUES_EQUAL(granule.GetDataStats().GetRemoved().GetRecordsCount(), 300);
        UNIT_ASSERT(granule.GetActivePortions().empty());
    }

    Y_UNIT_TEST(DeferredBatchRegistersBetweenTruncateExecuteAndComplete) {
        TTruncateShard shard;
        shard.AllowBatches(1);
        shard.Reboot();
        shard.WaitBatchesLoaded(1);
        const auto& granule = *shard.Engine().GetTables().begin()->second;
        UNIT_ASSERT_VALUES_EQUAL(granule.GetPortions().size(), 1);
        const auto first = granule.GetPortions().begin()->second;
        const auto proposal = shard.ProposeTruncate();
        const NOlap::TSnapshot truncate(proposal.GetPlanStep() + 1, proposal.GetTxId());

        // The read-only batch completes with the preceding write, here an empty plan step.
        auto commits = shard.BlockCommitCompletion();
        shard.Plan(TTestTxConfig::TxTablet0, proposal.GetPlanStep(), {});
        shard.Runtime.WaitFor("empty plan step awaiting completion", [&] {
            return !commits.empty();
        }, TDuration::Seconds(10));
        shard.AllowBatches(2);
        shard.ExecutePlannedTruncate(truncate);
        UNIT_ASSERT_VALUES_EQUAL(granule.GetPortions().size(), 1);

        commits.Unblock(1);
        shard.WaitBatchesLoaded(2);
        UNIT_ASSERT(!first->HasRemoveSnapshot());
        UNIT_ASSERT_VALUES_EQUAL(granule.GetPortions().size(), 2);
        for (const auto& [_, portion] : granule.GetPortions()) {
            if (portion != first) {
                UNIT_ASSERT_VALUES_EQUAL(portion->GetRemoveSnapshotVerified(), truncate);
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(granule.GetDataStats().GetRemoved().GetRecordsCount(), 200);
        commits.Stop().Unblock();
        shard.Runtime.WaitFor("truncate completed", [&] {
            return first->HasRemoveSnapshot();
        }, TDuration::Seconds(10));
    }

    Y_UNIT_TEST(DeferredLoadAccountsForTruncatedPortions) {
        TTruncateShard shard;
        const auto truncate = shard.Snapshot;
        shard.WriteAndCommit(TableId, { 600, 610 });
        shard.PersistTruncates({ truncate });
        shard.AllowBatches(2);
        shard.Reboot();
        shard.WaitBatchesLoaded(2);

        const auto& granule = *shard.Engine().GetTables().begin()->second;
        UNIT_ASSERT_VALUES_EQUAL(granule.GetLastTruncate().value(), truncate);
        UNIT_ASSERT_VALUES_EQUAL(granule.GetDataStats().GetRemoved().GetRecordsCount(), 100);
        UNIT_ASSERT_VALUES_EQUAL(granule.GetDataStats().GetWritten().GetRecordsCount(), 10);
        shard.AllowBatches(std::nullopt);
        shard.WaitBatchesLoaded(4);
        shard.Runtime.WaitFor("recount reflects the truncate", [&] {
            return shard.GetTableStats().GetRowCount() == 10;
        }, TDuration::Seconds(10));
    }

    Y_UNIT_TEST(TruncateCoversCompactionAtTheSameSnapshot) {
        TTruncateShard shard({ .DeferredLoading = false });
        shard.Controller->DisableBackground(NYDBTest::ICSController::EBackground::Cleanup);
        shard.WriteAndCommit(TableId, { 0, 100 });
        shard.Controller->EnableBackground(NYDBTest::ICSController::EBackground::Compaction);
        shard.SendPeriodicWakeup();
        shard.Runtime.WaitFor("compacted", [&] {
            return shard.Controller->GetCompactionFinishedCounter().Val() > 0;
        }, TDuration::Seconds(30));
        shard.Controller->DisableBackground(NYDBTest::ICSController::EBackground::Compaction);
        const auto active = shard.Engine().GetTables().begin()->second->GetActivePortions();
        const auto it = std::find_if(active.begin(), active.end(), [](const auto& portion) {
            return portion->GetPortionType() == NOlap::EPortionType::Compacted;
        });
        UNIT_ASSERT(it != active.end());
        const auto appearance = (*it)->GetAppearanceSnapshotVerified();
        UNIT_ASSERT((*it)->RecordSnapshotMin() < appearance);
        const auto portionId = (*it)->GetPortionId();
        shard.PersistTruncates({ appearance });
        shard.Reboot();

        const auto& portion = shard.Engine().GetTables().begin()->second->GetPortionVerified(portionId);
        UNIT_ASSERT_VALUES_EQUAL(portion.GetRemoveSnapshotVerified(), appearance);
    }

    Y_UNIT_TEST(TruncateRemovesCompactionOutputPublishedBetweenExecuteAndComplete) {
        TTruncateShard shard({ .DeferredLoading = false });
        shard.Controller->DisableBackground(NYDBTest::ICSController::EBackground::Cleanup);
        auto publication = shard.TakeCompaction();
        const auto compaction = std::static_pointer_cast<NOlap::TCompactColumnEngineChanges>(publication->Get()->IndexChanges);
        const auto truncate = shard.ProposeTruncate();
        const auto& granule = *shard.Engine().GetTables().begin()->second;

        auto commits = shard.BlockCommitCompletion();
        shard.Runtime.Send(publication.Release(), 0, true);
        shard.Runtime.WaitFor("compaction executed", [&] {
            return granule.GetDataStats().GetCompacted().GetCount() > 0;
        }, TDuration::Seconds(10));
        shard.ExecutePlannedTruncate(truncate);
        UNIT_ASSERT_VALUES_EQUAL(granule.GetDataStats().GetCompacted().GetCount(), 0);
        UNIT_ASSERT_VALUES_EQUAL(shard.GetTableStats().GetRowCount(), 0);
        UNIT_ASSERT(!compaction->GetAppendedPortions().empty());
        std::vector<ui64> outputs;
        for (const auto& output : compaction->GetAppendedPortions()) {
            const auto id = output.GetPortionResult().GetPortionInfo().GetPortionId();
            UNIT_ASSERT(!granule.GetPortions().contains(id));
            outputs.push_back(id);
        }

        commits.Stop().Unblock();
        shard.Runtime.WaitFor("truncate completed", [&] {
            return shard.Controller->GetTheOnlyShard()->GetSnapshotOrdering().GetLastCompletedTx() == truncate;
        }, TDuration::Seconds(10));
        for (const auto id : outputs) {
            UNIT_ASSERT_VALUES_EQUAL(granule.GetPortionVerified(id).GetRemoveSnapshotVerified(), truncate);
        }
    }

    Y_UNIT_TEST(TruncateCancelsCompactionAfterSuccessfulPut) {
        TTruncateShard shard({ .DeferredLoading = false });
        shard.Controller->DisableBackground(NYDBTest::ICSController::EBackground::GC);
        shard.Controller->DisableBackground(NYDBTest::ICSController::EBackground::Cleanup);
        auto publication = shard.TakeCompaction();
        const auto truncate = shard.ProposeTruncate();

        const auto changes = publication->Get()->IndexChanges;
        UNIT_ASSERT_GT(changes->GetBlobsAction().GetWritingBlobsCount(), 0);
        const auto* tablet = shard.Controller->GetTheOnlyShard();
        const auto& locks = tablet->GetDataLocksManager();
        const auto& input = changes->GetPortionsToAccess().front();
        UNIT_ASSERT(locks->IsLocked(input, NOlap::NDataLocks::ELockCategory::Cleanup));
        const auto& granule = shard.Engine().GetGranuleVerified(input->GetPathId());
        const auto portionsBefore = granule.GetPortions().size();
        const auto keptBlobs = [&] {
            return CountLocalDbTableRows(shard.Runtime, TTestTxConfig::TxTablet0, "BlobsToKeep", "'('('BlobId (Null) (Void)))", "'('BlobId)");
        };
        const auto keptBefore = keptBlobs();
        const auto writesBefore = tablet->GetTabletCounters().GetValue(COUNTER_WRITE_SUCCESS);

        auto commits = shard.BlockCommitCompletion();
        shard.ExecutePlannedTruncate(truncate);
        shard.Runtime.Send(publication.Release(), 0, true);
        shard.Runtime.WaitFor("compaction aborted before truncate completes", [&] {
            return changes->IsAborted();
        }, TDuration::Seconds(10));
        for (const auto& portion : changes->GetPortionsToAccess()) {
            UNIT_ASSERT(!portion->HasRemoveSnapshot());
            UNIT_ASSERT(!locks->IsLocked(portion, NOlap::NDataLocks::ELockCategory::Cleanup));
        }
        commits.Stop().Unblock();
        shard.Runtime.WaitFor("cancelled compaction completed", [&] {
            return shard.Controller->GetCompactionFinishedCounter().Val() > 0;
        }, TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(granule.GetPortions().size(), portionsBefore);
        UNIT_ASSERT_VALUES_EQUAL(keptBlobs(), keptBefore);
        UNIT_ASSERT_VALUES_EQUAL(tablet->GetTabletCounters().GetValue(COUNTER_WRITE_SUCCESS), writesBefore);
    }

    Y_UNIT_TEST(MarkerOnlyCleanupErasesSelectedTruncateOnExecute) {
        TTruncateShard shard({ .DeferredLoading = false });
        shard.Controller->DisableBackground(NYDBTest::ICSController::EBackground::Cleanup);
        const auto truncate = shard.BeforeFirstWrite();
        const auto earlier = truncate.GetPreviousSnapshot();
        shard.PersistTruncates({ earlier, truncate });
        shard.Reboot();

        const auto cleanup = shard.RunMarkerCleanup(truncate, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(cleanup->LastTruncateOnExecute.value(), earlier);
        shard.Reboot();
        UNIT_ASSERT_VALUES_EQUAL(shard.Engine().GetTables().begin()->second->GetLastTruncate().value(), earlier);
    }

    Y_UNIT_TEST(MarkerOnlyCleanupPersistsReadBoundary) {
        TTruncateShard shard({ .DeferredLoading = false });
        shard.Controller->DisableBackground(NYDBTest::ICSController::EBackground::Cleanup);
        shard.Runtime.GetAppData().FeatureFlags.SetEnableSnapshotsLocking(false);
        shard.Controller->SetOverrideMaxReadStaleness(TDuration::Max());
        const auto truncate = shard.BeforeFirstWrite();
        shard.PersistTruncates({ truncate });
        shard.Reboot();
        shard.RunMarkerCleanup(truncate, NKikimrProto::OK);
        shard.Reboot();

        TShardReader reader(shard.Runtime, TTestTxConfig::TxTablet0, TableId, shard.Snapshot.GetPreviousSnapshot());
        reader.SetReplyColumnIds(shard.Table.GetColumnIds({ "timestamp" }));
        reader.ReadAll();
        UNIT_ASSERT(reader.IsError());
        UNIT_ASSERT(!reader.GetErrors().empty());
        UNIT_ASSERT_STRING_CONTAINS(reader.GetErrors().front().message(), "Snapshot too old");
    }

    Y_UNIT_TEST(AbortedCleanupKeepsTruncate) {
        TTruncateShard shard({ .DeferredLoading = false });
        shard.Controller->DisableBackground(NYDBTest::ICSController::EBackground::Cleanup);
        const auto truncate = shard.BeforeFirstWrite();
        shard.PersistTruncates({ truncate });
        shard.Reboot();

        UNIT_ASSERT(shard.RunMarkerCleanup(truncate, NKikimrProto::ERROR)->IsAborted());
        UNIT_ASSERT_VALUES_EQUAL(shard.Engine().GetTables().begin()->second->GetLastTruncate().value(), truncate);
        shard.Reboot();
        UNIT_ASSERT_VALUES_EQUAL(shard.Engine().GetTables().begin()->second->GetLastTruncate().value(), truncate);
    }

    Y_UNIT_TEST(ScheduledCleanupRetiresMarkerWithoutPortionsToDrop) {
        TTruncateShard shard({ .DeferredLoading = false });
        shard.Controller->DisableBackground(NYDBTest::ICSController::EBackground::Cleanup);
        shard.Runtime.GetAppData().FeatureFlags.SetEnableSnapshotsLocking(false);
        shard.Controller->SetOverrideMaxReadStaleness(TDuration::Zero());
        const auto truncate = shard.BeforeFirstWrite();
        shard.PersistTruncates({ truncate });
        shard.Reboot();

        const auto& granule = *shard.Engine().GetTables().begin()->second;
        UNIT_ASSERT_VALUES_EQUAL(granule.GetLastTruncate().value(), truncate);
        shard.Controller->EnableBackground(NYDBTest::ICSController::EBackground::Cleanup);
        shard.SendPeriodicWakeup();
        shard.Runtime.WaitFor("marker cleanup finished", [&] {
            return !granule.GetLastTruncate();
        }, TDuration::Seconds(10));
    }

    Y_UNIT_TEST(CleanupDropsPortionsAndTruncateTogether) {
        TTruncateShard shard({ .DeferredLoading = false });
        shard.Controller->DisableBackground(NYDBTest::ICSController::EBackground::Cleanup);
        shard.Runtime.GetAppData().FeatureFlags.SetEnableSnapshotsLocking(false);
        shard.Controller->SetOverrideMaxReadStaleness(TDuration::Zero());
        const auto earlier = shard.BeforeFirstWrite();
        shard.PersistTruncates({ earlier, shard.Snapshot });
        shard.Reboot();

        TBlockEvents<TEvPrivate::TEvWriteIndex> events(shard.Runtime, [](const auto& ev) {
            return dynamic_cast<const NOlap::TCleanupPortionsColumnEngineChanges*>(ev->Get()->IndexChanges.get());
        });
        shard.Controller->EnableBackground(NYDBTest::ICSController::EBackground::Cleanup);
        AdvanceMediatorTime(shard.Runtime, shard.Sender, shard.Snapshot.GetPlanStep() + 1);
        shard.SendPeriodicWakeup();
        shard.Runtime.WaitFor("portion cleanup ready", [&] {
            return !events.empty();
        }, TDuration::Seconds(10));
        shard.Controller->DisableBackground(NYDBTest::ICSController::EBackground::Cleanup);
        const auto& granule = *shard.Engine().GetTables().begin()->second;
        auto cleanup = std::static_pointer_cast<NOlap::TCleanupPortionsColumnEngineChanges>(events.front()->Get()->IndexChanges);
        UNIT_ASSERT(!cleanup->GetPortionsToDrop().empty());
        UNIT_ASSERT_VALUES_EQUAL(cleanup->GetTruncatesToDrop().size(), 1);
        UNIT_ASSERT(cleanup->GetTruncatesToDrop().front() == std::make_pair(granule.GetPathId(), earlier));
        events.Stop().Unblock();
        shard.Runtime.WaitFor("portions erased", [&] {
            return granule.GetPortions().empty();
        }, TDuration::Seconds(10));
        UNIT_ASSERT(!granule.GetTruncates().contains(earlier));
        UNIT_ASSERT(granule.GetTruncates().contains(shard.Snapshot));
    }

    Y_UNIT_TEST(DroppedTableLeavesNoTruncateMarkers) {
        TTruncateShard shard({ .DeferredLoading = false });
        shard.Runtime.GetAppData().FeatureFlags.SetEnableSnapshotsLocking(false);
        shard.Controller->SetOverrideMaxReadStaleness(TDuration::Seconds(1));
        shard.PersistTruncates({ shard.Snapshot });
        shard.Reboot();
        const auto step = SetupSchema(shard.Runtime, shard.Sender, TTestSchema::DropTableTxBody(TableId, 2), shard.TxId++);
        AdvanceMediatorTime(shard.Runtime, shard.Sender, step.Val() + 2000);
        shard.SendPeriodicWakeup();
        shard.Runtime.WaitFor("table removed", [&] {
            return shard.Engine().GetTables().empty();
        }, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(
            CountLocalDbTableRows(shard.Runtime, TTestTxConfig::TxTablet0, "TableTruncates",
                "'('('InternalPathId (Null) (Void)) '('PlanStep (Null) (Void)) '('TxId (Null) (Void)))", "'('InternalPathId)"), 0);
    }
}

}   // namespace NKikimr
