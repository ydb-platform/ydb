#include "shard_with_portions.h"

#include <ydb/core/tx/columnshard/bg_tasks/events/local.h>
#include <ydb/core/tx/columnshard/columnshard_schema.h>
#include <ydb/core/tx/columnshard/engines/portions/compacted.h>

#include <algorithm>

namespace NKikimr {

using namespace NColumnShard;
using namespace NTxUT;
using namespace NTxUT::NPortionTests;

namespace {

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
};

}   // namespace

Y_UNIT_TEST_SUITE(TColumnShardTruncate) {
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
        const auto appearance = static_cast<const NOlap::TCompactedPortionInfo&>(**it).GetAppeared();
        const auto portionId = (*it)->GetPortionId();
        shard.PersistTruncates({ appearance });
        shard.Reboot();

        const auto& portion = shard.Engine().GetTables().begin()->second->GetPortionVerified(portionId);
        UNIT_ASSERT_VALUES_EQUAL(portion.GetRemoveSnapshotVerified(), appearance);
    }

    Y_UNIT_TEST(FinalDropErasesTruncateMarkers) {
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
