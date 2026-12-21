#include <ydb/core/tablet_flat/test/libs/table/test_dbase.h>
#include <ydb/core/tx/columnshard/columnshard_schema.h>
#include <ydb/core/tx/columnshard/engines/db_wrapper.h>
#include <ydb/core/tx/columnshard/test_helper/portion_test_helper.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NOlap::NTest {

Y_UNIT_TEST_SUITE(TWrittenPortion) {
    const TSnapshot Before(10, 49);
    const TSnapshot AtCommit(10, 50);

    class TPortionDb {
        NTable::NTest::TDbExec Tx;
        NTable::TDatabase& Database = *Tx.operator->();
        TDbWrapper Wrapper{ Database, nullptr };

    public:
        TPortionDb() {
            using TSchema = NColumnShard::Schema;
            Tx.Begin();
            TSchema::SchemaTables<TSchema::IndexPortions>::Materialize(Database);
            Tx.Commit();
        }

        void Save(const TWrittenPortionInfo& portion) {
            Tx.Begin();
            NIceDb::TNiceDb db(Database);
            portion.SaveMetaToDatabase({ TUnifiedBlobId(1, TLogoBlobID(1, 1, 1, 2, 100, 0)) }, db);
            Tx.Commit();
        }

        void SaveWriteResult(TWrittenPortionInfo& portion) {
            Tx.Begin();
            portion.CommitToDatabase(Wrapper);
            Tx.Commit();
        }

        void CheckAbortFlag(const TPortionAddress& address, bool expected) {
            using T = NColumnShard::Schema::IndexPortions;
            Tx.Begin();
            NIceDb::TNiceDb db(Database);
            auto row = db.Table<T>().Key(address.GetPathId().GetRawValue(), address.GetPortionId()).Select<T::Aborted>();
            UNIT_ASSERT(row.IsReady() && !row.EndOfSet());
            UNIT_ASSERT(row.HaveValue<T::Aborted>());
            UNIT_ASSERT_VALUES_EQUAL(row.GetValue<T::Aborted>(), expected);
            Tx.Commit();
        }

        void SaveLegacySnapshots(const TPortionAddress& address, const TSnapshot& commit, const TSnapshot& removal) {
            using T = NColumnShard::Schema::IndexPortions;
            Tx.Begin();
            NIceDb::TNiceDb db(Database);
            db.Table<T>().Key(address.GetPathId().GetRawValue(), address.GetPortionId()).Update<T::CommitPlanStep, T::CommitTxId, T::XPlanStep,
                T::XTxId>(commit.GetPlanStep(), commit.GetTxId(), removal.GetPlanStep(), removal.GetTxId());
            Tx.Commit();
        }

        std::shared_ptr<TPortionInfo> Load(const TPortionAddress& address) {
            std::shared_ptr<TPortionInfo> loaded;
            Tx.Begin();
            UNIT_ASSERT(Wrapper.LoadPortionVerified(address, [&](auto constructor, const auto& meta) {
                TFakeGroupSelector groups;
                UNIT_ASSERT(constructor->MutableMeta().LoadMetadata(meta, MakePortionTestIndexInfo(), groups));
                loaded = constructor->Build();
            }));
            Tx.Commit();
            return loaded;
        }
    };

    Y_UNIT_TEST(AbortByOlderBinaryIsRecognizedAfterUpgrade) {
        auto portion = MakeTestUncommittedPortion(TInternalPathId::FromRawValue(1), 1, 1);
        TPortionDb db;
        db.Save(*portion);
        db.SaveLegacySnapshots(portion->GetAddress(), AtCommit, AtCommit);
        UNIT_ASSERT(db.Load(portion->GetAddress())->IsAborted());
    }

    Y_UNIT_TEST(LegacyRepairKeepsItsRemovalSnapshot) {
        auto portion = MakeTestUncommittedPortion(TInternalPathId::FromRawValue(1), 1, 1);
        TPortionDb db;
        db.Save(*portion);
        const TSnapshot repair(1, 1);
        db.SaveLegacySnapshots(portion->GetAddress(), AtCommit, repair);
        const auto loaded = db.Load(portion->GetAddress());
        UNIT_ASSERT_VALUES_EQUAL(loaded->GetRemoveSnapshotVerified(), repair);
        UNIT_ASSERT(!loaded->MayGetForScanAt(Before));
    }

    Y_UNIT_TEST(RemovingCopyLeavesOriginalVisible) {
        auto portion = MakeTestWrittenPortion(TInternalPathId::FromRawValue(1), 1, 1, AtCommit);
        auto copy = portion->MakeCopy();
        copy->SetRemoveSnapshot(AtCommit);
        UNIT_ASSERT(portion->IsVisible(AtCommit));
        UNIT_ASSERT(!copy->IsVisible(AtCommit));
        UNIT_ASSERT(!copy->IsAborted());
    }

    Y_UNIT_TEST(VisibilityAndConflictChecksAtCommitAndRemoval) {
        const TSnapshot atRemoval(10, 51);
        auto portion = MakeTestWrittenPortion(TInternalPathId::FromRawValue(1), 1, 1, AtCommit);
        portion->SetRemoveSnapshot(atRemoval);

        UNIT_ASSERT(!portion->IsVisible(Before));
        UNIT_ASSERT(portion->MayGetForScanAt(Before));

        UNIT_ASSERT(portion->IsVisible(AtCommit));
        UNIT_ASSERT(portion->MayGetForScanAt(AtCommit));

        UNIT_ASSERT(!portion->IsVisible(atRemoval));
        UNIT_ASSERT(!portion->MayGetForScanAt(atRemoval));
    }

    Y_UNIT_TEST(RebuildingPreservesWriteState) {
        const auto check = [](const TWrittenPortionInfo& portion) {
            auto constructor = portion.BuildConstructor(/*withMetadata=*/false);
            constructor->MutableMeta() = MakeTestPortionMeta(1, 2, 1, AtCommit, {});
            const auto rebuilt = constructor->Build();
            UNIT_ASSERT_VALUES_EQUAL(rebuilt->IsCommitted(), portion.IsCommitted());
            UNIT_ASSERT_VALUES_EQUAL(rebuilt->IsAborted(), portion.IsAborted());
            UNIT_ASSERT(rebuilt->GetRemoveSnapshotOptional() == portion.GetRemoveSnapshotOptional());
            if (portion.IsCommitted()) {
                UNIT_ASSERT_VALUES_EQUAL(rebuilt->RecordSnapshotMin(), portion.GetCommitSnapshotVerified());
            }
        };

        auto portion = MakeTestUncommittedPortion(TInternalPathId::FromRawValue(1), 1, 1);
        check(*portion);
        portion->Commit(AtCommit);
        check(*portion);
        portion->SetRemoveSnapshot(AtCommit);
        check(*portion);

        auto aborted = MakeTestUncommittedPortion(TInternalPathId::FromRawValue(1), 2, 1);
        aborted->Abort(AtCommit);
        check(*aborted);
    }

    Y_UNIT_TEST(RemovalAtCommitPreservesConflictsAfterReload) {
        auto portion = MakeTestUncommittedPortion(TInternalPathId::FromRawValue(1), 1, 1);
        portion->Commit(AtCommit);
        portion->SetRemoveSnapshot(AtCommit);
        TPortionDb db;
        db.Save(*portion);
        db.CheckAbortFlag(portion->GetAddress(), false);
        const auto loaded = db.Load(portion->GetAddress());
        UNIT_ASSERT(!loaded->IsAborted());
        UNIT_ASSERT(loaded->MayGetForScanAt(Before));
        UNIT_ASSERT(!loaded->MayGetForScanAt(AtCommit));
    }

    Y_UNIT_TEST(AbortedWriteStaysExcludedFromConflictChecksAfterReload) {
        auto portion = MakeTestUncommittedPortion(TInternalPathId::FromRawValue(1), 1, 1);
        TPortionDb db;
        db.Save(*portion);
        portion->Abort(AtCommit);
        db.SaveWriteResult(*portion);
        db.CheckAbortFlag(portion->GetAddress(), true);
        const auto loaded = db.Load(portion->GetAddress());
        UNIT_ASSERT(loaded->IsAborted());
        UNIT_ASSERT(!loaded->MayGetForScanAt(Before));
    }
}

}   // namespace NKikimr::NOlap::NTest
