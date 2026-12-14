#include <ydb/core/base/blobstorage.h>
#include <ydb/core/tablet_flat/test/libs/table/test_dbase.h>
#include <ydb/core/tx/columnshard/blobs_action/abstract/storages_manager.h>
#include <ydb/core/tx/columnshard/blobs_action/bs/blob_manager.h>
#include <ydb/core/tx/columnshard/blobs_action/bs/storage.h>
#include <ydb/core/tx/columnshard/blobs_action/local/storage.h>
#include <ydb/core/tx/columnshard/blobs_action/tier/gc_info.h>
#include <ydb/core/tx/columnshard/blobs_action/tier/storage.h>
#include <ydb/core/tx/columnshard/columnshard_schema.h>
#include <ydb/core/tx/columnshard/counters/error_collector.h>
#include <ydb/core/wrappers/fake_storage.h>
#include <ydb/core/wrappers/fake_storage_config.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NOlap {

namespace {

class TTierRecoveryStoragesManager: public IStoragesManager {
private:
    TIntrusivePtr<TTabletStorageInfo> TabletInfo = new TTabletStorageInfo();
    std::shared_ptr<NDataSharing::TSharedBlobsManager> SharedBlobsManager = std::make_shared<NDataSharing::TSharedBlobsManager>(TTabletId(1));
    std::shared_ptr<NColumnShard::TErrorCollector> ErrorCollector = std::make_shared<NColumnShard::TErrorCollector>();

    bool DoLoadIdempotency(NTable::TDatabase& /*database*/) override {
        return true;
    }

    std::shared_ptr<IBlobsStorageOperator> DoBuildOperator(const TString& storageId) override {
        if (storageId == DefaultStorageId) {
            return std::make_shared<NBlobOperations::NBlobStorage::TOperator>(
                storageId, NActors::TActorId(), TabletInfo, GetGeneration(), SharedBlobsManager->GetStorageManagerGuarantee(storageId));
        }
        if (storageId == LocalMetadataStorageId) {
            return std::make_shared<NBlobOperations::NLocal::TOperator>(storageId, SharedBlobsManager->GetStorageManagerGuarantee(storageId));
        }

        Singleton<NWrappers::NExternalStorage::TFakeExternalStorage>()->SetSecretKey("fakeSecret");
        return std::make_shared<NBlobOperations::NTier::TOperator>(storageId, NActors::TActorId(),
            std::make_shared<NWrappers::NExternalStorage::TFakeExternalStorageConfig>("fakeBucket", "fakeSecret"),
            SharedBlobsManager->GetStorageManagerGuarantee(storageId), GetGeneration(), ErrorCollector);
    }

    const std::shared_ptr<NDataSharing::TSharedBlobsManager>& DoGetSharedBlobsManager() const override {
        return SharedBlobsManager;
    }
};

}   // namespace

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

    Y_UNIT_TEST(RestoresAllPersistedTierQueues) {
        NTable::NTest::TDbExec tx;
        auto& database = *tx.operator->();
        TBlobManagerDb db(database);
        using TSchema = NColumnShard::Schema;

        const TTabletId tabletId{ 1 };
        const TUnifiedBlobId draftBlob(Max<ui32>(), TLogoBlobID(ui64(tabletId), 1, 1, 2, 100, 0));
        const TUnifiedBlobId deleteBlob(Max<ui32>(), TLogoBlobID(ui64(tabletId), 1, 2, 2, 100, 0));
        const TUnifiedBlobId mixedDraftBlob(Max<ui32>(), TLogoBlobID(ui64(tabletId), 1, 3, 2, 100, 0));
        const TUnifiedBlobId mixedDeleteBlob(Max<ui32>(), TLogoBlobID(ui64(tabletId), 1, 4, 2, 100, 0));

        tx.Begin();
        NIceDb::TNiceDb(database).Materialize<TSchema>();
        db.AddTierDraftBlobId("draft-only", draftBlob);
        db.AddTierBlobToDelete("delete-only", deleteBlob, tabletId);
        db.AddTierDraftBlobId("mixed", mixedDraftBlob);
        db.AddTierBlobToDelete("mixed", mixedDeleteBlob, tabletId);
        tx.Commit();

        TTierRecoveryStoragesManager manager;
        manager.Initialize(1);
        tx.Begin();
        UNIT_ASSERT(manager.LoadIdempotency(database));
        tx.Commit();

        const auto checkDraft = [&](const TString& storageId, const TUnifiedBlobId& expectedBlob) {
            const auto storage = manager.GetOperatorOptional(storageId);
            UNIT_ASSERT(storage);
            const auto gcInfo = std::dynamic_pointer_cast<NBlobOperations::NTier::TGCInfo>(storage->GetBlobsTracker());
            UNIT_ASSERT(gcInfo);
            std::deque<TUnifiedBlobId> drafts;
            TTabletsByBlob deletes;
            UNIT_ASSERT(gcInfo->ExtractForGC(drafts, deletes, 100));
            UNIT_ASSERT_VALUES_EQUAL(drafts.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(drafts.front().ToStringNew(), expectedBlob.ToStringNew());
        };

        UNIT_ASSERT(manager.GetOperatorVerified("delete-only")->HasToDelete(deleteBlob, tabletId));
        UNIT_ASSERT(manager.GetOperatorVerified("mixed")->HasToDelete(mixedDeleteBlob, tabletId));
        checkDraft("draft-only", draftBlob);
        checkDraft("mixed", mixedDraftBlob);
    }
}

}   // namespace NKikimr::NOlap
