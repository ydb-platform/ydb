#include "data_stats_by_storage.h"

#include <ydb/core/tx/columnshard/engines/portions/portion_info.h>

namespace NKikimr::NColumnShard {

namespace {

const TString& GetBlobStorageId() {
    return NOlap::NBlobOperations::TGlobal::DefaultStorageId;
}

template <class TGetGroup>
NOlap::TSimplePortionsGroupInfo SumGroups(
    const THashMap<TString, TStorageStats>& storages, const std::optional<TString>& storageId, const TGetGroup& getGroup) {
    NOlap::TSimplePortionsGroupInfo result;
    for (const auto& [id, storage] : storages) {
        if (!storageId || id == *storageId) {
            result += getGroup(storage);
        }
    }
    return result;
}

}   // namespace

NOlap::TSimplePortionsGroupInfo& TStorageStats::GetGroup(const EPortionGroup group) {
    switch (group) {
        case EPortionGroup::Uncommitted:
            return Uncommitted;
        case EPortionGroup::Written:
            return Written;
        case EPortionGroup::Compacted:
            return Compacted;
        case EPortionGroup::Removed:
            return Removed;
    }
}

void TStorageStats::AddPortion(const NOlap::TPortionInfo& portion, const EPortionGroup group) {
    GetGroup(group).AddPortion(portion);
}

void TStorageStats::RemovePortion(const NOlap::TPortionInfo& portion, const EPortionGroup group) {
    GetGroup(group).RemovePortion(portion);
}

void TStorageStats::MoveActiveToRemoved(TStorageStats& total) {
    const auto active = Written + Compacted;
    total.Written -= Written;
    total.Compacted -= Compacted;
    total.Removed += active;
    Removed += active;
    Written = {};
    Compacted = {};
}

void TStorageStats::AddSmallBlob(const ui64 bytes) {
    SmallBlobsBytes += (i64)bytes;
    ++SmallBlobsCount;
}

void TStorageStats::RemoveSmallBlob(const ui64 bytes) {
    SmallBlobsBytes -= (i64)bytes;
    --SmallBlobsCount;
}

bool TStorageStats::IsEmpty() const {
    return Uncommitted.IsEmpty() && Written.IsEmpty() && Compacted.IsEmpty() && Removed.IsEmpty() && !SmallBlobsBytes && !SmallBlobsCount;
}

void TDataStatsByStorage::AddPortion(const NOlap::TPortionInfo& portion, const EPortionGroup group, const ui64 blobStorageSmallBlobBytes) {
    Storages[portion.GetTierNameDef(GetBlobStorageId())].AddPortion(portion, group);
    if (blobStorageSmallBlobBytes) {
        Storages[GetBlobStorageId()].AddSmallBlob(blobStorageSmallBlobBytes);
    }
}

void TDataStatsByStorage::RemovePortion(const NOlap::TPortionInfo& portion, const EPortionGroup group, const ui64 blobStorageSmallBlobBytes) {
    const TString storageId = portion.GetTierNameDef(GetBlobStorageId());
    GetStorageVerified(storageId).RemovePortion(portion, group);
    if (blobStorageSmallBlobBytes) {
        GetStorageVerified(GetBlobStorageId()).RemoveSmallBlob(blobStorageSmallBlobBytes);
        EraseStorageIfEmpty(GetBlobStorageId());
    }
    EraseStorageIfEmpty(storageId);
}

void TDataStatsByStorage::MoveActiveToRemoved(TDataStatsByStorage& total) {
    for (auto& [storageId, storage] : Storages) {
        storage.MoveActiveToRemoved(total.GetStorageVerified(storageId));
    }
}

TStorageStats& TDataStatsByStorage::GetStorageVerified(const TString& storageId) {
    auto it = Storages.find(storageId);
    YDB_LOG_VERIFY(it != Storages.end(),
        {"storageId", storageId});
    return it->second;
}

void TDataStatsByStorage::EraseStorageIfEmpty(const TString& storageId) {
    auto it = Storages.find(storageId);
    if (it != Storages.end() && it->second.IsEmpty()) {
        Storages.erase(it);
    }
}

const TStorageStats& TDataStatsByStorage::GetStorageStats(const TString& storageId) const {
    static const TStorageStats empty;
    auto it = Storages.find(storageId);
    return it == Storages.end() ? empty : it->second;
}

NOlap::TSimplePortionsGroupInfo TDataStatsByStorage::GetUncommitted(const std::optional<TString>& storageId) const {
    return SumGroups(Storages, storageId, [](const TStorageStats& storage) {
        return storage.GetUncommitted();
    });
}

NOlap::TSimplePortionsGroupInfo TDataStatsByStorage::GetWritten(const std::optional<TString>& storageId) const {
    return SumGroups(Storages, storageId, [](const TStorageStats& storage) {
        return storage.GetWritten();
    });
}

NOlap::TSimplePortionsGroupInfo TDataStatsByStorage::GetCompacted(const std::optional<TString>& storageId) const {
    return SumGroups(Storages, storageId, [](const TStorageStats& storage) {
        return storage.GetCompacted();
    });
}

NOlap::TSimplePortionsGroupInfo TDataStatsByStorage::GetRemoved(const std::optional<TString>& storageId) const {
    return SumGroups(Storages, storageId, [](const TStorageStats& storage) {
        return storage.GetRemoved();
    });
}

NOlap::TSimplePortionsGroupInfo TDataStatsByStorage::GetAll(const std::optional<TString>& storageId) const {
    return SumGroups(Storages, storageId, [](const TStorageStats& storage) {
        return storage.GetAll();
    });
}

NOlap::TSmallBlobsStat TDataStatsByStorage::GetSmallBlobs(const std::optional<TString>& storageId) const {
    NOlap::TSmallBlobsStat result;
    for (const auto& [id, storage] : Storages) {
        if (!storageId || id == *storageId) {
            const NOlap::TSmallBlobsStat stat = storage.GetSmallBlobs();
            result.VolumeBytes += stat.VolumeBytes;
            result.Count += stat.Count;
        }
    }
    return result;
}

}   // namespace NKikimr::NColumnShard
