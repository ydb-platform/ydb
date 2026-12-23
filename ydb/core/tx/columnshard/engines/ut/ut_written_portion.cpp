#include <ydb/core/tablet_flat/test/libs/table/test_dbase.h>
#include <ydb/core/tx/columnshard/columnshard_schema.h>
#include <ydb/core/tx/columnshard/engines/db_wrapper.h>
#include <ydb/core/tx/columnshard/test_helper/portion_test_helper.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NOlap::NTest {

Y_UNIT_TEST_SUITE(TWrittenPortion) {
    const TSnapshot Before(10, 49);
    const TSnapshot AtCommit(10, 50);
    const TSnapshot AtRemoval(10, 51);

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

        void Save(const TPortionInfo& portion) {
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

        std::shared_ptr<TPortionInfo> Load(const TPortionAddress& address) {
            std::shared_ptr<TPortionInfo> loaded;
            Tx.Begin();
            UNIT_ASSERT(Wrapper.LoadPortions([&](auto constructor, const auto& meta) {
                UNIT_ASSERT(!loaded);
                UNIT_ASSERT(constructor->GetAddress() == address);
                TFakeGroupSelector groups;
                UNIT_ASSERT(constructor->MutableMeta().LoadMetadata(meta, MakePortionTestIndexInfo(), groups));
                loaded = constructor->Build();
                return true;
            }));
            UNIT_ASSERT(loaded);
            Tx.Commit();
            return loaded;
        }
    };

    Y_UNIT_TEST(LegacyRepairKeepsItsRemovalSnapshot) {
        const TSnapshot repair(1, 1);
        auto portion = MakeTestWrittenPortion(TInternalPathId::FromRawValue(1), 1, 1, AtCommit);
        portion->SetRemoveSnapshot(repair);
        TPortionDb db;
        db.Save(*portion);
        const auto loaded = db.Load(portion->GetAddress());
        UNIT_ASSERT_VALUES_EQUAL(loaded->GetRemoveSnapshotVerified(), repair);
        UNIT_ASSERT(!loaded->MayGetForScanAt(Before));
    }

    Y_UNIT_TEST(RemovingCopyLeavesOriginalVisible) {
        auto portion = MakeTestWrittenPortion(TInternalPathId::FromRawValue(1), 1, 1, AtCommit);
        auto copy = portion->MakeCopy();
        copy->SetRemoveSnapshot(AtRemoval);
        UNIT_ASSERT(portion->IsVisible(AtRemoval));
        UNIT_ASSERT(!copy->IsVisible(AtRemoval));
        UNIT_ASSERT(!copy->IsAborted());
    }

    Y_UNIT_TEST(VisibilityAndConflictChecksAtCommitAndRemoval) {
        auto portion = MakeTestWrittenPortion(TInternalPathId::FromRawValue(1), 1, 1, AtCommit);
        portion->SetRemoveSnapshot(AtRemoval);

        UNIT_ASSERT(!portion->IsVisible(Before));
        UNIT_ASSERT(portion->MayGetForScanAt(Before));

        UNIT_ASSERT(portion->IsVisible(AtCommit));
        UNIT_ASSERT(portion->MayGetForScanAt(AtCommit));

        UNIT_ASSERT(!portion->IsVisible(AtRemoval));
        UNIT_ASSERT(!portion->MayGetForScanAt(AtRemoval));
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
        portion->SetRemoveSnapshot(AtRemoval);
        check(*portion);

        auto aborted = MakeTestUncommittedPortion(TInternalPathId::FromRawValue(1), 2, 1);
        aborted->Abort(AtCommit);
        check(*aborted);
    }

    Y_UNIT_TEST(RemovedWritePreservesVisibilityAfterReload) {
        auto portion = MakeTestWrittenPortion(TInternalPathId::FromRawValue(1), 1, 1, AtCommit);
        portion->SetRemoveSnapshot(AtRemoval);
        TPortionDb db;
        db.Save(*portion);
        const auto loaded = db.Load(portion->GetAddress());
        UNIT_ASSERT(!loaded->IsAborted());
        UNIT_ASSERT(loaded->MayGetForScanAt(Before));
        UNIT_ASSERT(loaded->IsVisible(AtCommit));
        UNIT_ASSERT(!loaded->IsVisible(AtRemoval));
    }

    Y_UNIT_TEST(AbortedWriteStaysExcludedFromConflictChecksAfterReload) {
        auto portion = MakeTestUncommittedPortion(TInternalPathId::FromRawValue(1), 1, 1);
        TPortionDb db;
        db.Save(*portion);
        portion->Abort(AtCommit);
        db.SaveWriteResult(*portion);
        const auto loaded = db.Load(portion->GetAddress());
        UNIT_ASSERT(loaded->IsAborted());
        UNIT_ASSERT(!loaded->MayGetForScanAt(Before));
    }
}

}   // namespace NKikimr::NOlap::NTest
