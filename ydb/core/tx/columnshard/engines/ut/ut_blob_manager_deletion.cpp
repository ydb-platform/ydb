#include <ydb/core/base/blobstorage.h>
#include <ydb/core/tablet_flat/test/libs/table/test_dbase.h>
#include <ydb/core/tx/columnshard/blobs_action/bs/blob_manager.h>
#include <ydb/core/tx/columnshard/columnshard_schema.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NOlap {

Y_UNIT_TEST_SUITE(TBlobManagerDeletion) {
    Y_UNIT_TEST(RestartResumesPendingNoTxBlobCleanup) {
        using TSchema = NColumnShard::Schema;
        NTable::NTest::TDbExec tx;
        const TTabletId tabletId{ 1 };

        tx.Begin();
        TSchema::SchemaTables<TSchema::PendingNoTxBlobs, TSchema::BlobsToKeep, TSchema::BlobsToDelete, TSchema::BlobsToDeleteWT>::Materialize(
            *tx.operator->());
        tx.Commit();

        tx.Begin();
        std::vector<TUnifiedBlobId> blobs;
        for (ui32 cookie = 0; cookie < 5; ++cookie) {
            blobs.emplace_back(1, TLogoBlobID(ui64(tabletId), 1, 1, 2, 100, cookie));
            TBlobManagerDb(*tx.operator->()).AddPendingNoTxBlob(blobs.back());
        }
        tx.Commit();

        auto discardBatch = [&] {
            tx.Begin();
            bool finished = false;
            UNIT_ASSERT(TBlobManagerDb(*tx.operator->()).DiscardPendingNoTxBlobs(tabletId, 2, finished));
            tx.Commit();
            return finished;
        };

        UNIT_ASSERT(!discardBatch());
        tx.Replay(NTable::NTest::EPlay::Boot);

        tx.Begin();
        std::vector<TUnifiedBlobId> remaining;
        UNIT_ASSERT(TBlobManagerDb(*tx.operator->()).LoadPendingNoTxBlobs(remaining));
        UNIT_ASSERT_VALUES_EQUAL(remaining.size(), 3);
        tx.Commit();

        UNIT_ASSERT(!discardBatch());
        UNIT_ASSERT(discardBatch());

        tx.Begin();
        TTabletsByBlob toDelete;
        std::vector<TUnifiedBlobId> toKeep;
        TFakeGroupSelector groups;
        UNIT_ASSERT(TBlobManagerDb(*tx.operator->()).LoadLists(toKeep, toDelete, &groups, tabletId));
        for (const auto& blob : blobs) {
            UNIT_ASSERT(toDelete.Contains(tabletId, blob));
        }
        tx.Commit();
    }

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
            const auto stats = manager.CalcSmallBlobsToDelete(blob.BlobSize());
            UNIT_ASSERT_VALUES_EQUAL(stats.Count, 1);
            UNIT_ASSERT_VALUES_EQUAL(stats.VolumeBytes, blob.BlobSize());
        };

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
