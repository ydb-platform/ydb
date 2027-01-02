#include <ydb/core/tx/columnshard/blobs_action/blob_manager_db.h>
#include <ydb/core/tx/columnshard/blobs_action/tier/gc.h>
#include <ydb/core/tx/columnshard/blobs_action/tier/gc_info.h>
#include <ydb/core/tx/columnshard/columnshard.h>
#include <ydb/core/tx/columnshard/columnshard_impl.h>
#include <ydb/core/tx/columnshard/test_helper/columnshard_ut_common.h>
#include <ydb/core/tx/columnshard/test_helper/controllers.h>

namespace NKikimr {

using namespace NColumnShard;
using namespace NTxUT;

namespace {

class TRecoveryController: public NOlap::TWaitCompactionController {
public:
    NYDBTest::ILocalDBModifier::TPtr Modifier;

    NYDBTest::ILocalDBModifier::TPtr BuildLocalBaseModifier() const override {
        return Modifier;
    }
};

class TAddTierCleanupQueues: public NYDBTest::ILocalDBModifier {
private:
    const TString StorageId;
    const std::vector<NOlap::TUnifiedBlobId> DraftBlobIds;
    const NOlap::TUnifiedBlobId DeleteBlobId;

public:
    TAddTierCleanupQueues(TString storageId, std::vector<NOlap::TUnifiedBlobId> draftBlobIds, NOlap::TUnifiedBlobId deleteBlobId)
        : StorageId(std::move(storageId))
        , DraftBlobIds(std::move(draftBlobIds))
        , DeleteBlobId(std::move(deleteBlobId))
    {
    }

    void Apply(NTabletFlatExecutor::TTransactionContext& txc) const override {
        NOlap::TBlobManagerDb db(txc.DB);
        for (const auto& blobId : DraftBlobIds) {
            db.AddTierDraftBlobId(StorageId, blobId);
        }
        db.AddTierBlobToDelete(StorageId, DeleteBlobId, NOlap::TTabletId(TTestTxConfig::TxTablet0));
    }
};

}   // namespace

Y_UNIT_TEST_SUITE(TTierCleanupRecovery) {
    Y_UNIT_TEST(RestoresHistoricalTierQueues) {
        auto controller = NYDBTest::TControllers::RegisterCSControllerGuard<TRecoveryController>();
        controller->DisableBackground(NYDBTest::ICSController::EBackground::GC);

        TTestBasicRuntime runtime;
        TTester::Setup(runtime);
        auto sender = runtime.AllocateEdgeActor();
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::ColumnShard), &CreateColumnShard);
        TDispatchOptions options;
        options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot));
        runtime.DispatchEvents(options);

        const ui64 tableId = 1;
        const TString storageId = "/cold";
        const TestTableDescription table;
        TTestSchema::TTableSpecials specials;
        specials.Tiers.emplace_back(storageId).EvictAfter = TDuration::Hours(1);
        Y_UNUSED(SetupSchema(runtime, sender, TTestSchema::CreateStandaloneTableTxBody(tableId, table.Schema, table.Pk, specials), 10));
        controller->OverrideTierConfigs(runtime, sender, TTestSchema::BuildSnapshot(specials));
        Y_UNUSED(SetupSchema(runtime, sender, TTestSchema::AlterTableTxBody(tableId, true, 1, table.Schema, table.Pk, {}), 11));

        constexpr ui32 draftsCount = 1001;
        std::vector<NOlap::TUnifiedBlobId> draftBlobs;
        for (ui32 i = 0; i < draftsCount; ++i) {
            draftBlobs.emplace_back(Max<ui32>(), TLogoBlobID(TTestTxConfig::TxTablet0, 1, i + 1, 2, 100, 0));
        }
        const NOlap::TUnifiedBlobId deleteBlob(Max<ui32>(), TLogoBlobID(TTestTxConfig::TxTablet0, 1, draftsCount + 1, 2, 100, 0));
        controller->Modifier = std::make_shared<TAddTierCleanupQueues>(storageId, draftBlobs, deleteBlob);
        RebootTablet(runtime, TTestTxConfig::TxTablet0, sender);

        const auto storage = controller->GetTheOnlyShard()->GetStoragesManager()->GetOperatorOptional(storageId);
        UNIT_ASSERT(storage);
        UNIT_ASSERT(storage->HasToDelete(deleteBlob, NOlap::TTabletId(TTestTxConfig::TxTablet0)));

        const auto gcAction = storage->CreateGC();
        const auto gcTask = std::dynamic_pointer_cast<NOlap::NBlobOperations::NTier::TGCTask>(gcAction);
        UNIT_ASSERT(gcTask);
        UNIT_ASSERT_VALUES_EQUAL(gcTask->GetDraftBlobIds().size(), 1000);

        const auto gcInfo = std::dynamic_pointer_cast<NOlap::NBlobOperations::NTier::TGCInfo>(storage->GetBlobsTracker());
        UNIT_ASSERT(gcInfo);
        std::deque<NOlap::TUnifiedBlobId> drafts;
        NOlap::TTabletsByBlob deletes;
        UNIT_ASSERT(gcInfo->ExtractForGC(drafts, deletes, 100));
        UNIT_ASSERT_VALUES_EQUAL(drafts.size(), 1);

        THashSet<TString> restoredDrafts;
        for (const auto& blobId : gcTask->GetDraftBlobIds()) {
            restoredDrafts.insert(blobId.ToStringNew());
        }
        restoredDrafts.insert(drafts.front().ToStringNew());
        UNIT_ASSERT_VALUES_EQUAL(restoredDrafts.size(), draftsCount);
        for (const auto& blobId : draftBlobs) {
            UNIT_ASSERT(restoredDrafts.contains(blobId.ToStringNew()));
        }
    }
}

}   // namespace NKikimr
