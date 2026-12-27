#include <ydb/core/base/blobstorage.h>
#include <ydb/core/tablet_flat/test/libs/table/test_dbase.h>
#include <ydb/core/tx/columnshard/blobs_action/bs/blob_manager.h>
#include <ydb/core/tx/columnshard/columnshard_schema.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NOlap {

Y_UNIT_TEST_SUITE(TBlobManagerDeletion) {
    Y_UNIT_TEST(SmallBlobCountedFromExecuteThroughComplete) {
        NTable::NTest::TDbExec tx;
        auto& database = *tx.operator->();
        TBlobManagerDb db(database);
        using TSchema = NColumnShard::Schema;
        tx.Begin();
        TSchema::SchemaTables<TSchema::BlobsToDelete, TSchema::BlobsToDeleteWT>::Materialize(database);
        tx.Commit();

        const TTabletId tabletId{ 1 };
        TBlobManager manager(MakeIntrusive<TTabletStorageInfo>(ui64(tabletId), TTabletTypes::ColumnShard), 1, tabletId);
        const TUnifiedBlobId blob(1, TLogoBlobID(ui64(tabletId), 1, 1, 2, 100, 0));
        auto assertBlobCountedOnce = [&] {
            UNIT_ASSERT(manager.HasPendingDelete(blob));
            UNIT_ASSERT(manager.GetBlobsToDeleteAll().Contains(tabletId, blob));
            const auto stats = manager.CalcSmallBlobsToDelete(blob.BlobSize());
            UNIT_ASSERT_VALUES_EQUAL(stats.Count, 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.VolumeBytes, blob.BlobSize());
        };

        UNIT_ASSERT(!manager.HasPendingDelete(blob));
        tx.Begin();
        manager.DeleteBlobOnExecute(tabletId, blob, db);
        tx.Commit();
        assertBlobCountedOnce();
        UNIT_ASSERT(!manager.HasToDelete(blob, tabletId));

        manager.DeleteBlobOnComplete(tabletId, blob);
        assertBlobCountedOnce();
        UNIT_ASSERT(manager.HasToDelete(blob, tabletId));
    }
}

}   // namespace NKikimr::NOlap
