#include "shard_with_portions.h"

#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/columnshard/bg_tasks/events/local.h>
#include <ydb/core/tx/columnshard/columnshard_schema.h>
#include <ydb/core/tx/columnshard/engines/changes/cleanup_portions.h>
#include <ydb/core/tx/columnshard/engines/changes/compaction.h>

#include <algorithm>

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
        const auto txId = shard.TxId++;
        const auto step = SetupSchema(shard.Runtime, shard.Sender, TruncateTableTxBody(TableId, 2), txId);
        const NOlap::TSnapshot truncate(step, txId);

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

    Y_UNIT_TEST(FullLoadRestoresVisibilityBetweenTruncates) {
        TTruncateShard shard({ .DeferredLoading = false });
        const auto first = shard.Snapshot;
        shard.WriteAndCommit(TableId, { 600, 610 });
        const auto second = shard.Snapshot;
        shard.PersistTruncates({ first, second });
        shard.Reboot();

        shard.Snapshot = NOlap::TSnapshot(second.GetPlanStep(), shard.TxId - 1);
        auto reader = shard.StartScan({ 0, 609 });
        UNIT_ASSERT(reader->WaitScannerAnswer());
        UNIT_ASSERT_VALUES_EQUAL(shard.ReadRows(*reader), 10);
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

    Y_UNIT_TEST(TruncateCancelsCompactionAfterSuccessfulPut) {
        TTruncateShard shard({ .DeferredLoading = false });
        shard.Controller->DisableBackground(NYDBTest::ICSController::EBackground::GC);
        shard.WriteAndCommit(TableId, { 0, 100 });
        TBlockEvents<TEvPrivate::TEvWriteIndex> publication(shard.Runtime, [](const auto& ev) {
            return ev->Get()->GetPutStatus() == NKikimrProto::OK &&
                   dynamic_cast<const NOlap::TCompactColumnEngineChanges*>(ev->Get()->IndexChanges.get());
        });
        shard.Controller->EnableBackground(NYDBTest::ICSController::EBackground::Compaction);
        shard.SendPeriodicWakeup();
        shard.Runtime.WaitFor("compaction ready to publish", [&] {
            return !publication.empty();
        }, TDuration::Seconds(30));
        shard.Controller->DisableBackground(NYDBTest::ICSController::EBackground::Compaction);

        const auto changes = publication.front()->Get()->IndexChanges;
        UNIT_ASSERT_GT(changes->GetBlobsAction().GetWritingBlobsCount(), 0);
        const auto* tablet = shard.Controller->GetTheOnlyShard();
        const auto& locks = tablet->GetDataLocksManager();
        const auto& input = changes->GetPortionsToAccess().front();
        UNIT_ASSERT(locks->IsLocked(input, NOlap::NDataLocks::ELockCategory::Cleanup));
        auto& granule = shard.Engine().MutableGranuleVerified(input->GetPathId());
        const auto portionsBefore = granule.GetPortions().size();
        const auto keptBlobs = [&] {
            return CountLocalDbTableRows(shard.Runtime, TTestTxConfig::TxTablet0, "BlobsToKeep", "'('('BlobId (Null) (Void)))", "'('BlobId)");
        };
        const auto keptBefore = keptBlobs();
        const auto writesBefore = tablet->GetTabletCounters().GetValue(COUNTER_WRITE_SUCCESS);

        granule.AddTruncate(shard.Snapshot);
        publication.Stop().Unblock();
        shard.Runtime.WaitFor("compaction finished", [&] {
            return shard.Controller->GetCompactionFinishedCounter().Val() > 0;
        }, TDuration::Seconds(30));

        UNIT_ASSERT(changes->IsAborted());
        UNIT_ASSERT_VALUES_EQUAL(granule.GetPortions().size(), portionsBefore);
        for (const auto& portion : changes->GetPortionsToAccess()) {
            UNIT_ASSERT(!portion->HasRemoveSnapshot());
            UNIT_ASSERT(!locks->IsLocked(portion, NOlap::NDataLocks::ELockCategory::Cleanup));
        }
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
