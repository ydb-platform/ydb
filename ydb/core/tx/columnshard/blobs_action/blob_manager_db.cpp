#include "blob_manager_db.h"

#include <ydb/core/tx/columnshard/columnshard_schema.h>
#include <ydb/core/tx/columnshard/common/tablet_id.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD_BLOBS_BS

namespace NKikimr::NOlap {

using namespace NKikimr::NColumnShard;

bool TBlobManagerDb::LoadGCBarrierPreparation(TGenStep& genStep) {
    ui64 gen = 0;
    ui64 step = 0;
    NIceDb::TNiceDb db(Database);
    if (!Schema::GetSpecialValueOpt(db, Schema::EValueIds::GCBarrierPreparationGen, gen) ||
        !Schema::GetSpecialValueOpt(db, Schema::EValueIds::GCBarrierPreparationStep, step)) {
        return false;
    }
    genStep = TGenStep(gen, step);
    return true;
}

void TBlobManagerDb::SaveGCBarrierPreparation(const TGenStep& genStep) {
    SaveGCBarrierPreparation(Database, genStep);
}

void TBlobManagerDb::SaveGCBarrierPreparation(NTable::TDatabase& database, const TGenStep& genStep) {
    NIceDb::TNiceDb db(database);
    Schema::SaveSpecialValue(db, Schema::EValueIds::GCBarrierPreparationGen, genStep.Generation());
    Schema::SaveSpecialValue(db, Schema::EValueIds::GCBarrierPreparationStep, genStep.Step());
}

bool TBlobManagerDb::LoadLastGcBarrier(TGenStep& lastCollectedGenStep) {
    NIceDb::TNiceDb db(Database);
    ui64 gen = 0;
    ui64 step = 0;
    if (!Schema::GetSpecialValueOpt(db, Schema::EValueIds::LastGcBarrierGen, gen) ||
        !Schema::GetSpecialValueOpt(db, Schema::EValueIds::LastGcBarrierStep, step)) {
        return false;
    }
    lastCollectedGenStep = TGenStep(gen, step);
    return true;
}

void TBlobManagerDb::SaveLastGcBarrier(const TGenStep& lastCollectedGenStep) {
    NIceDb::TNiceDb db(Database);
    Schema::SaveSpecialValue(db, Schema::EValueIds::LastGcBarrierGen, lastCollectedGenStep.Generation());
    Schema::SaveSpecialValue(db, Schema::EValueIds::LastGcBarrierStep, lastCollectedGenStep.Step());
}

bool TBlobManagerDb::LoadLists(std::vector<TUnifiedBlobId>& blobsToKeep, TTabletsByBlob& blobsToDelete,
    const IBlobGroupSelector* dsGroupSelector, const TTabletId selfTabletId) {
    blobsToKeep.clear();
    TTabletsByBlob blobsToDeleteLocal;

    NIceDb::TNiceDb db(Database);

    {
        auto rowset = db.Table<Schema::BlobsToKeep>().Select();
        if (!rowset.IsReady()) {
            return false;
        }

        TString error;

        while (!rowset.EndOfSet()) {
            const TString blobIdStr = rowset.GetValue<Schema::BlobsToKeep::BlobId>();
            TUnifiedBlobId unifiedBlobId = TUnifiedBlobId::ParseFromString(blobIdStr, dsGroupSelector, error);
            YDB_LOG_VERIFY(unifiedBlobId.IsValid(),
                {"event", "cannot_parse_blob"},
                {"error", error},
                {"originalString", blobIdStr});
            YDB_LOG_DEBUG("",
                {"event", "LOAD_KEEP"},
                {"blobId", unifiedBlobId.ToStringNew()});
            blobsToKeep.push_back(unifiedBlobId);
            if (!rowset.Next()) {
                return false;
            }
        }
    }

    {
        auto rowset = db.Table<Schema::BlobsToDelete>().Select();
        if (!rowset.IsReady()) {
            return false;
        }

        TString error;

        while (!rowset.EndOfSet()) {
            const TString blobIdStr = rowset.GetValue<Schema::BlobsToDelete::BlobId>();
            TUnifiedBlobId unifiedBlobId = TUnifiedBlobId::ParseFromString(blobIdStr, dsGroupSelector, error);
            YDB_LOG_VERIFY(unifiedBlobId.IsValid(),
                {"event", "cannot_parse_blob"},
                {"error", error},
                {"originalString", blobIdStr});
            YDB_LOG_DEBUG("",
                {"event", "LOAD_DELETE"},
                {"blobId", unifiedBlobId.ToStringNew()});
            blobsToDeleteLocal.Add(selfTabletId, unifiedBlobId);
            if (!rowset.Next()) {
                return false;
            }
        }
    }

    {
        auto rowset = db.Table<Schema::BlobsToDeleteWT>().Select();
        if (!rowset.IsReady()) {
            return false;
        }

        TString error;

        while (!rowset.EndOfSet()) {
            const TString blobIdStr = rowset.GetValue<Schema::BlobsToDeleteWT::BlobId>();
            TUnifiedBlobId unifiedBlobId = TUnifiedBlobId::ParseFromString(blobIdStr, dsGroupSelector, error);
            YDB_LOG_VERIFY(unifiedBlobId.IsValid(),
                {"event", "cannot_parse_blob"},
                {"error", error},
                {"originalString", blobIdStr});
            blobsToDeleteLocal.Add((TTabletId)rowset.GetValue<Schema::BlobsToDeleteWT::TabletId>(), unifiedBlobId);
            if (!rowset.Next()) {
                return false;
            }
        }
    }
    std::swap(blobsToDeleteLocal, blobsToDelete);

    return true;
}

void TBlobManagerDb::AddPendingNoTxBlob(const TUnifiedBlobId& blobId) {
    NIceDb::TNiceDb db(Database);
    db.Table<Schema::PendingNoTxBlobs>().Key(blobId.ToStringNew()).Update();
}

void TBlobManagerDb::ErasePendingNoTxBlob(const TUnifiedBlobId& blobId) {
    NIceDb::TNiceDb db(Database);
    db.Table<Schema::PendingNoTxBlobs>().Key(blobId.ToStringNew()).Delete();
}

bool TBlobManagerDb::LoadPendingNoTxBlobs(std::vector<TUnifiedBlobId>& blobs, size_t limit) const {
    YDB_LOG_VERIFY(limit > 0);
    NIceDb::TNiceDb db(Database);
    auto rows = db.Table<Schema::PendingNoTxBlobs>().Select();
    if (!rows.IsReady()) {
        return false;
    }
    std::vector<TUnifiedBlobId> pending;
    while (!rows.EndOfSet()) {
        TString error;
        auto id = TUnifiedBlobId::ParseFromString(rows.GetValue<Schema::PendingNoTxBlobs::BlobId>(), nullptr, error);
        YDB_LOG_VERIFY(id.IsValid(), {"error", error});
        pending.emplace_back(id);
        if (pending.size() == limit) {
            break;
        }
        if (!rows.Next()) {
            return false;
        }
    }
    blobs = std::move(pending);
    return true;
}

bool TBlobManagerDb::DiscardPendingNoTxBlobs(TTabletId tabletId, size_t batchSize, bool& finished) {
    std::vector<TUnifiedBlobId> pending;
    if (!LoadPendingNoTxBlobs(pending, batchSize)) {
        return false;
    }
    for (const auto& blobId : pending) {
        AddBlobToDelete(blobId, tabletId);
        ErasePendingNoTxBlob(blobId);
    }
    finished = pending.size() < batchSize;
    return true;
}

void TBlobManagerDb::AddBlobToKeep(const TUnifiedBlobId& blobId) {
    NIceDb::TNiceDb db(Database);
    db.Table<Schema::BlobsToKeep>().Key(blobId.ToStringLegacy()).Update();
}

void TBlobManagerDb::EraseBlobToKeep(const TUnifiedBlobId& blobId) {
    YDB_LOG_DEBUG("",
        {"event", "ERASE_KEEP"},
        {"blobId", blobId.ToStringNew()});
    NIceDb::TNiceDb db(Database);
    db.Table<Schema::BlobsToKeep>().Key(blobId.ToStringLegacy()).Delete();
    db.Table<Schema::BlobsToKeep>().Key(blobId.ToStringNew()).Delete();
}

void TBlobManagerDb::AddBlobToDelete(const TUnifiedBlobId& blobId, const TTabletId tabletId) {
    NIceDb::TNiceDb db(Database);
    db.Table<Schema::BlobsToDeleteWT>().Key(blobId.ToStringLegacy(), (ui64)tabletId).Update();
    db.Table<Schema::BlobsToDelete>().Key(blobId.ToStringLegacy()).Update();
}

void TBlobManagerDb::EraseBlobToDelete(const TUnifiedBlobId& blobId, const TTabletId tabletId) {
    NIceDb::TNiceDb db(Database);
    db.Table<Schema::BlobsToDelete>().Key(blobId.ToStringLegacy()).Delete();
    db.Table<Schema::BlobsToDelete>().Key(blobId.ToStringNew()).Delete();
    db.Table<Schema::BlobsToDeleteWT>().Key(blobId.ToStringLegacy(), (ui64)tabletId).Delete();
    db.Table<Schema::BlobsToDeleteWT>().Key(blobId.ToStringNew(), (ui64)tabletId).Delete();
}

bool TBlobManagerDb::LoadTierLists(
    const TString& storageId, TTabletsByBlob& blobsToDelete, std::deque<TUnifiedBlobId>& draftBlobsToDelete, const TTabletId selfTabletId) {
    TTabletsByBlob localBlobsToDelete;
    std::deque<TUnifiedBlobId> localDraftBlobsToDelete;

    NIceDb::TNiceDb db(Database);

    {
        auto rowset = db.Table<Schema::TierBlobsToDelete>().Prefix(storageId).Select();
        if (!rowset.IsReady()) {
            return false;
        }

        TString error;

        while (!rowset.EndOfSet()) {
            const TString blobIdStr = rowset.GetValue<Schema::TierBlobsToDelete::BlobId>();
            TUnifiedBlobId unifiedBlobId = TUnifiedBlobId::ParseFromString(blobIdStr, nullptr, error);
            YDB_LOG_VERIFY(unifiedBlobId.IsValid(),
                {"event", "cannot_parse_blob"},
                {"error", error},
                {"originalString", blobIdStr});

            localBlobsToDelete.Add(selfTabletId, unifiedBlobId);
            if (!rowset.Next()) {
                return false;
            }
        }
    }

    {
        auto rowset = db.Table<Schema::TierBlobsToDeleteWT>().Prefix(storageId).Select();
        if (!rowset.IsReady()) {
            return false;
        }

        TString error;

        while (!rowset.EndOfSet()) {
            const TString blobIdStr = rowset.GetValue<Schema::TierBlobsToDeleteWT::BlobId>();
            TUnifiedBlobId unifiedBlobId = TUnifiedBlobId::ParseFromString(blobIdStr, nullptr, error);
            YDB_LOG_VERIFY(unifiedBlobId.IsValid(),
                {"event", "cannot_parse_blob"},
                {"error", error},
                {"originalString", blobIdStr});

            localBlobsToDelete.Add((TTabletId)rowset.GetValue<Schema::TierBlobsToDeleteWT::TabletId>(), unifiedBlobId);
            if (!rowset.Next()) {
                return false;
            }
        }
    }

    {
        auto rowset = db.Table<Schema::TierBlobsDraft>().Prefix(storageId).Select();
        if (!rowset.IsReady()) {
            return false;
        }

        TString error;

        while (!rowset.EndOfSet()) {
            const TString blobIdStr = rowset.GetValue<Schema::TierBlobsDraft::BlobId>();
            TUnifiedBlobId unifiedBlobId = TUnifiedBlobId::ParseFromString(blobIdStr, nullptr, error);
            YDB_LOG_VERIFY(unifiedBlobId.IsValid(),
                {"event", "cannot_parse_blob"},
                {"error", error},
                {"originalString", blobIdStr});

            localDraftBlobsToDelete.emplace_back(std::move(unifiedBlobId));
            if (!rowset.Next()) {
                return false;
            }
        }
    }

    std::swap(localBlobsToDelete, blobsToDelete);
    std::swap(localDraftBlobsToDelete, draftBlobsToDelete);

    return true;
}

void TBlobManagerDb::AddTierBlobToDelete(const TString& storageId, const TUnifiedBlobId& blobId, const TTabletId tabletId) {
    NIceDb::TNiceDb db(Database);
    db.Table<Schema::TierBlobsToDeleteWT>().Key(storageId, blobId.ToStringNew(), (ui64)tabletId).Update();
    db.Table<Schema::TierBlobsToDelete>().Key(storageId, blobId.ToStringNew()).Update();
}

void TBlobManagerDb::RemoveTierBlobToDelete(const TString& storageId, const TUnifiedBlobId& blobId, const TTabletId tabletId) {
    NIceDb::TNiceDb db(Database);
    db.Table<Schema::TierBlobsToDeleteWT>().Key(storageId, blobId.ToStringNew(), (ui64)tabletId).Delete();
    db.Table<Schema::TierBlobsToDelete>().Key(storageId, blobId.ToStringNew()).Delete();
}

void TBlobManagerDb::AddTierDraftBlobId(const TString& storageId, const TUnifiedBlobId& blobId) {
    NIceDb::TNiceDb db(Database);
    db.Table<Schema::TierBlobsDraft>().Key(storageId, blobId.ToStringNew()).Update();
}

void TBlobManagerDb::RemoveTierDraftBlobId(const TString& storageId, const TUnifiedBlobId& blobId) {
    NIceDb::TNiceDb db(Database);
    db.Table<Schema::TierBlobsDraft>().Key(storageId, blobId.ToStringNew()).Delete();
}

void TBlobManagerDb::RemoveBlobSharing(const TString& storageId, const TUnifiedBlobId& blobId, const TTabletId tabletId) {
    NIceDb::TNiceDb db(Database);
    db.Table<Schema::SharedBlobIds>().Key(storageId, blobId.ToStringNew(), (ui64)tabletId).Delete();
}

void TBlobManagerDb::AddBlobSharing(const TString& storageId, const TUnifiedBlobId& blobId, const TTabletId tabletId) {
    NIceDb::TNiceDb db(Database);
    db.Table<Schema::SharedBlobIds>().Key(storageId, blobId.ToStringNew(), (ui64)tabletId).Update();
}

void TBlobManagerDb::RemoveBorrowedBlob(const TString& storageId, const TUnifiedBlobId& blobId) {
    NIceDb::TNiceDb db(Database);
    db.Table<Schema::BorrowedBlobIds>().Key(storageId, blobId.ToStringNew()).Delete();
}

void TBlobManagerDb::AddBorrowedBlob(const TString& storageId, const TUnifiedBlobId& blobId, const TTabletId tabletId) {
    NIceDb::TNiceDb db(Database);
    db.Table<Schema::BorrowedBlobIds>()
        .Key(storageId, blobId.ToStringNew())
        .Update(NIceDb::TUpdate<Schema::BorrowedBlobIds::TabletId>((ui64)tabletId));
}

}   // namespace NKikimr::NOlap
