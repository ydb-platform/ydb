#include "db_wrapper.h"
#include "defs.h"
#include "global_dictionary.h"
#include "index_portions_by_last_key.h"

#include "portions/constructor_accessor.h"
#include "portions/constructor_portion.h"

#include <ydb/core/protos/config.pb.h>
#include <ydb/core/tx/columnshard/columnshard_schema.h>
#include <ydb/core/tx/sharding/sharding.h>

#include <util/string/builder.h>

#include <algorithm>

namespace NKikimr::NOlap {
namespace {

std::pair<std::unique_ptr<NOlap::TPortionInfoConstructor>, NKikimrTxColumnShard::TIndexPortionMeta> MakePortionInfoConstructor(
    const auto& rowset) {
    YDB_LOG_VERIFY(rowset.IsReady());
    YDB_LOG_VERIFY(!rowset.EndOfSet());

    using IndexPortions = NColumnShard::Schema::IndexPortions;
    std::unique_ptr<NOlap::TPortionInfoConstructor> portion;
    NKikimrTxColumnShard::TIndexPortionMeta metaProto;
    const TString metadata = rowset.template GetValue<IndexPortions::Metadata>();
    YDB_LOG_VERIFY(metaProto.ParseFromArray(metadata.data(), metadata.size()),
        {"event", "cannot parse metadata as protobuf"});

    if (rowset.template GetValueOrDefault<IndexPortions::InsertWriteId>(0)) {
        auto portionImpl =
            std::make_unique<TWrittenPortionInfoConstructor>(TInternalPathId::FromRawValue(rowset.template GetValue<IndexPortions::PathId>()),
                rowset.template GetValue<IndexPortions::PortionId>());
        portionImpl->SetInsertWriteId((TInsertWriteId)rowset.template GetValue<IndexPortions::InsertWriteId>());
        if (rowset.template GetValueOrDefault<IndexPortions::CommitPlanStep>(0)) {
            portionImpl->SetCommitSnapshot(
                TSnapshot(rowset.template GetValue<IndexPortions::CommitPlanStep>(), rowset.template GetValue<IndexPortions::CommitTxId>()));
        } else {
            YDB_LOG_VERIFY(!rowset.template GetValueOrDefault<IndexPortions::CommitTxId>(0));
        }
        portion.reset(portionImpl.release());
    } else {
        YDB_LOG_VERIFY(metaProto.HasCompactedPortion());
        YDB_LOG_VERIFY(metaProto.GetCompactedPortion().HasAppearanceSnapshot());
        auto cPortion =
            std::make_unique<TCompactedPortionInfoConstructor>(TInternalPathId::FromRawValue(rowset.template GetValue<IndexPortions::PathId>()),
                rowset.template GetValue<IndexPortions::PortionId>());
        TSnapshot snapshot = TSnapshot::Zero();
        snapshot.DeserializeFromProto(metaProto.GetCompactedPortion().GetAppearanceSnapshot()).Validate();
        cPortion->SetAppearanceSnapshot(snapshot);
        portion = std::move(cPortion);
    }
    portion->SetSchemaVersion(rowset.template GetValue<IndexPortions::SchemaVersion>());
    if (rowset.template HaveValue<IndexPortions::ShardingVersion>() && rowset.template GetValue<IndexPortions::ShardingVersion>()) {
        portion->SetShardingVersion(rowset.template GetValue<IndexPortions::ShardingVersion>());
    }
    portion->SetRemoveSnapshot(rowset.template GetValue<IndexPortions::XPlanStep>(), rowset.template GetValue<IndexPortions::XTxId>());
    return std::make_pair(std::move(portion), std::move(metaProto));
}

}   // namespace

TConclusion<bool> TDbWrapper::PrepareAccessorData(const std::vector<TPortionAccessorConstructor*>& portions,
    const NKikimrConfig::TColumnShardConfig& config, const NGlobalDictionary::TDictionaryIds& dictionaryIds) {
    YDB_LOG_ENSURE(!Database.HasChanges());

    struct TDictionaryBinding {
        TChunkMeta* Target;
        ui64 DictionaryId;
        std::vector<ui64> EntityIds;
    };

    std::vector<TDictionaryBinding> bindings;
    NGlobalDictionary::TDb dictionaryDb(Database);
    for (auto* portion : portions) {
        YDB_LOG_ENSURE(portion && !portion->Constructed);
        for (auto& record : portion->Records) {
            const auto& data = record.GetMeta().GetAdditionalAccessorData();
            if (!data) {
                continue;
            }
            if (auto dictionary = data->GetDictionaryRequest()) {
                const ui64 schemaVersion = portion->GetPortionConstructor().GetSchemaVersionVerified();
                const auto* columns = dictionaryIds.FindPtr(schemaVersion);
                const auto* dictionaryId = columns ? columns->FindPtr(record.GetColumnId()) : nullptr;
                if (!dictionaryId || !*dictionaryId) {
                    Database.RollbackChanges();
                    return TConclusionStatus::Fail(TStringBuilder() << "Missing global dictionary for schema version " << schemaVersion
                                                                    << ", column " << record.GetColumnId());
                }
                const NGlobalDictionary::TDictionaryAddress address{ portion->GetPortionConstructor().GetPathId(), record.GetColumnId(),
                    *dictionaryId };
                std::vector<ui64> entityIds;
                const auto registered = dictionaryDb.RegisterValues(address, dictionary->Values, config, entityIds);
                if (registered.IsFail()) {
                    Database.RollbackChanges();
                    return registered;
                }
                if (!*registered) {
                    return false;
                }
                bindings.push_back({ &record.MutableMeta(), entityIds.empty() ? 0 : address.DictionaryId, std::move(entityIds) });
            }
        }
    }
    for (const auto& binding : bindings) {
        const auto bound = binding.Target->GetAdditionalAccessorData()->BindDictionary(binding.DictionaryId, binding.EntityIds);
        YDB_LOG_ENSURE(bound.IsSuccess(), { "error", bound.GetErrorMessage() });
        binding.Target->SetAdditionalAccessorData(*bound);
    }
    return true;
}

TConclusion<bool> TDbWrapper::LoadAccessorData(std::shared_ptr<TPortionDataAccessor>& accessor) {
    using TSubColumnsData = NArrow::NAccessor::TSubColumnsAccessorData;
    NGlobalDictionary::TDb dictionaryDb(Database);
    THashMap<TChunkAddress, std::shared_ptr<NArrow::NAccessor::IAdditionalAccessorData>> additionalData;
    bool ready = true;
    for (const auto& record : accessor->GetRecordsVerified()) {
        const auto data = std::dynamic_pointer_cast<TSubColumnsData>(record.GetMeta().GetAdditionalAccessorData());
        if (!data || data->GetPathNames()) {
            continue;
        }
        const auto& proto = data->GetProto();
        const NGlobalDictionary::TDictionaryAddress address{ accessor->GetPortionInfo().GetPathId(), record.GetColumnId(),
            proto.GetDictionaryId() };
        std::vector<ui64> ids;
        ids.reserve(proto.GetKeySubColumns().size() + proto.GetOtherSubColumns().size());
        for (const auto& column : proto.GetKeySubColumns()) {
            ids.emplace_back(column.GetGlobalPathId());
        }
        for (const auto& column : proto.GetOtherSubColumns()) {
            ids.emplace_back(column.GetGlobalPathId());
        }
        TSubColumnsData::TPathNames names;
        if (!ids.empty()) {
            if (!address.IsValid() || std::find(ids.begin(), ids.end(), ui64(0)) != ids.end()) {
                return TConclusionStatus::Fail(TStringBuilder() << "Invalid SubColumns V2 dictionary reference: " << address.DebugString());
            }
            std::optional<NGlobalDictionary::TDictionaryInfo> info;
            std::vector<std::optional<TString>> values;
            const bool infoReady = dictionaryDb.LoadDictionary(address, info);
            const bool valuesReady = dictionaryDb.LoadValues(address, ids, values);
            if (!infoReady || !valuesReady) {
                ready = false;
                continue;
            }
            if (!info) {
                return TConclusionStatus::Fail(TStringBuilder() << "Global dictionary is missing: " << address.DebugString());
            }
            names.KeyPaths.reserve(proto.GetKeySubColumns().size());
            names.OtherPaths.reserve(proto.GetOtherSubColumns().size());
            for (size_t i = 0; i < ids.size(); ++i) {
                if (!values[i] || ids[i] > info->LastEntityId) {
                    return TConclusionStatus::Fail(
                        TStringBuilder() << "Global dictionary has no entity " << ids[i] << ": " << address.DebugString());
                }
                auto& paths = i < static_cast<size_t>(proto.GetKeySubColumns().size()) ? names.KeyPaths : names.OtherPaths;
                paths.emplace_back(std::make_shared<const TString>(std::move(*values[i])));
            }
        }
        additionalData.emplace(record.GetAddress(), data->WithPathNames(std::move(names)));
    }
    if (!ready) {
        return false;
    }
    if (!additionalData.empty()) {
        accessor = std::make_shared<TPortionDataAccessor>(accessor->WithAdditionalAccessorData(std::move(additionalData)));
    }
    return true;
}

void TDbWrapper::WriteColumn(
    const TPortionDataAccessor& acc, const NOlap::TPortionInfo& portion, const TColumnRecord& row, const ui32 firstPKColumnId) {
    if (!AppDataVerified().ColumnShardConfig.GetColumnChunksV1Usage() && !AppDataVerified().ColumnShardConfig.GetColumnChunksV0Usage()) {
        return;
    }
    NIceDb::TNiceDb db(Database);
    using IndexColumnsV1 = NColumnShard::Schema::IndexColumnsV1;
    auto rowProto = row.GetMeta().SerializeToProto();
    if (AppDataVerified().ColumnShardConfig.GetColumnChunksV1Usage()) {
        db.Table<IndexColumnsV1>()
            .Key(portion.GetPathId().GetRawValue(), portion.GetPortionId(), row.ColumnId, row.Chunk)
            .Update(NIceDb::TUpdate<IndexColumnsV1::BlobIdx>(row.GetBlobRange().GetBlobIdxVerified()),
                NIceDb::TUpdate<IndexColumnsV1::Metadata>(rowProto.SerializeAsString()),
                NIceDb::TUpdate<IndexColumnsV1::Offset>(row.BlobRange.Offset), NIceDb::TUpdate<IndexColumnsV1::Size>(row.BlobRange.Size));
    }
    if (AppDataVerified().ColumnShardConfig.GetColumnChunksV0Usage()) {
        if (row.GetChunkIdx() == 0 && row.GetColumnId() == firstPKColumnId) {
            *rowProto.MutablePortionMeta() = portion.GetMeta().SerializeToProto(acc.GetBlobIds(),
                portion.GetPortionType() == EPortionType::Compacted ? NPortion::EProduced::SPLIT_COMPACTED : NPortion::EProduced::INSERTED);
        }
        using IndexColumns = NColumnShard::Schema::IndexColumns;
        auto removeSnapshot = portion.GetRemoveSnapshotOptional();
        db.Table<IndexColumns>()
            .Key(0, 0, row.ColumnId, 1, 1, portion.GetPortionId(), row.Chunk)
            .Update(NIceDb::TUpdate<IndexColumns::XPlanStep>(removeSnapshot ? removeSnapshot->GetPlanStep() : 0),
                NIceDb::TUpdate<IndexColumns::XTxId>(removeSnapshot ? removeSnapshot->GetTxId() : 0),
                NIceDb::TUpdate<IndexColumns::Blob>(acc.GetBlobId(row.GetBlobRange().GetBlobIdxVerified()).SerializeBinary()),
                NIceDb::TUpdate<IndexColumns::BlobIdx>(row.GetBlobRange().GetBlobIdxVerified()),
                NIceDb::TUpdate<IndexColumns::Metadata>(rowProto.SerializeAsString()),
                NIceDb::TUpdate<IndexColumns::Offset>(row.BlobRange.Offset), NIceDb::TUpdate<IndexColumns::Size>(row.BlobRange.Size),
                NIceDb::TUpdate<IndexColumns::PathId>(portion.GetPathId().GetRawValue()));
    }
}

void TDbWrapper::WritePortion(const std::vector<TUnifiedBlobId>& blobIds, const NOlap::TPortionInfo& portion) {
    NIceDb::TNiceDb db(Database);
    portion.SaveMetaToDatabase(blobIds, db);
    TIndexPortionsByLastKey::Upsert(Database, portion);
}

void TDbWrapper::CommitPortion(const NOlap::TPortionInfo& portion, const TSnapshot& commitSnapshot) {
    NIceDb::TNiceDb db(Database);
    using IndexPortions = NColumnShard::Schema::IndexPortions;
    if (portion.HasRemoveSnapshot()) {
        db.Table<IndexPortions>()
            .Key(portion.GetPathId().GetRawValue(), portion.GetPortionId())
            .Update(NIceDb::TUpdate<IndexPortions::CommitPlanStep>(commitSnapshot.GetPlanStep()),
                NIceDb::TUpdate<IndexPortions::CommitTxId>(commitSnapshot.GetTxId()),
                NIceDb::TUpdate<IndexPortions::XPlanStep>(portion.GetRemoveSnapshotVerified().GetPlanStep()),
                NIceDb::TUpdate<IndexPortions::XTxId>(portion.GetRemoveSnapshotVerified().GetTxId()));
    } else {
        db.Table<IndexPortions>()
            .Key(portion.GetPathId().GetRawValue(), portion.GetPortionId())
            .Update(NIceDb::TUpdate<IndexPortions::CommitPlanStep>(commitSnapshot.GetPlanStep()),
                NIceDb::TUpdate<IndexPortions::CommitTxId>(commitSnapshot.GetTxId()));
    }
}

void TDbWrapper::ErasePortion(const NOlap::TPortionInfo& portion) {
    NIceDb::TNiceDb db(Database);
    db.Table<NColumnShard::Schema::IndexPortions>().Key(portion.GetPathId().GetRawValue(), portion.GetPortionId()).Delete();
    db.Table<NColumnShard::Schema::IndexColumnsV2>().Key(portion.GetPathId().GetRawValue(), portion.GetPortionId()).Delete();
    TIndexPortionsByLastKey::Erase(Database, portion);
}

void TDbWrapper::EraseColumn(const NOlap::TPortionInfo& portion, const TColumnRecord& row) {
    NIceDb::TNiceDb db(Database);
    if (AppDataVerified().ColumnShardConfig.GetColumnChunksV1Usage()) {
        using IndexColumnsV1 = NColumnShard::Schema::IndexColumnsV1;
        db.Table<IndexColumnsV1>().Key(portion.GetPathId().GetRawValue(), portion.GetPortionId(), row.ColumnId, row.Chunk).Delete();
    }
    if (AppDataVerified().ColumnShardConfig.GetColumnChunksV0Usage()) {
        using IndexColumns = NColumnShard::Schema::IndexColumns;
        db.Table<IndexColumns>().Key(0, 0, row.ColumnId, 1, 1, portion.GetPortionId(), row.Chunk).Delete();
    }
}

bool TDbWrapper::LoadColumns(const std::function<void(TColumnChunkLoadContextV2&&)>& callback, const std::optional<TInternalPathId> prefixPathId,
    const std::optional<ui64> fromPortionId, const std::optional<TInternalPathId> toPathId, const std::optional<ui64> toPortionId) {
    NIceDb::TNiceDb db(Database);
    using IndexColumnsV2 = NColumnShard::Schema::IndexColumnsV2;
    const auto pred = [&](auto& rowset) {
        if (!rowset.IsReady()) {
            return false;
        }

        while (!rowset.EndOfSet()) {
            YDB_LOG_VERIFY(DsGroupSelector);
            NOlap::TColumnChunkLoadContextV2 chunkLoadContext(rowset, *DsGroupSelector);
            callback(std::move(chunkLoadContext));

            if (!rowset.Next()) {
                return false;
            }
        }
        return true;
    };
    if (toPathId && toPortionId && prefixPathId && fromPortionId) {
        auto rowset = db.Table<IndexColumnsV2>()
                          .GreaterOrEqual(prefixPathId->GetRawValue(), fromPortionId.value())
                          .LessOrEqual(toPathId->GetRawValue(), toPortionId.value())
                          .Select();
        return pred(rowset);
    } else if (prefixPathId && fromPortionId) {
        auto rowset = db.Table<IndexColumnsV2>().GreaterOrEqual(prefixPathId->GetRawValue(), fromPortionId.value()).Select();
        return pred(rowset);
    } else if (prefixPathId) {
        auto rowset = db.Table<IndexColumnsV2>().Prefix(prefixPathId->GetRawValue()).Select();
        return pred(rowset);
    } else {
        auto rowset = db.Table<IndexColumnsV2>().Select();
        return pred(rowset);
    }
}

bool TDbWrapper::LoadPortionVerified(const TPortionAddress& address,
    const std::function<void(std::unique_ptr<NOlap::TPortionInfoConstructor>&&, const NKikimrTxColumnShard::TIndexPortionMeta&)>& callback) {
    NIceDb::TNiceDb db(Database);
    auto rowset = db.Table<NColumnShard::Schema::IndexPortions>().Key(address.GetPathId().GetRawValue(), address.GetPortionId()).Select();
    if (!rowset.IsReady()) {
        return false;
    }
    YDB_LOG_VERIFY(!rowset.EndOfSet(),
        {"address", address.DebugString()});
    auto [portion, metaProto] = MakePortionInfoConstructor(rowset);
    callback(std::move(portion), metaProto);
    return true;
}

bool TDbWrapper::LoadPortions(
    const std::function<bool(std::unique_ptr<NOlap::TPortionInfoConstructor>&&, const NKikimrTxColumnShard::TIndexPortionMeta&)>& callback,
    const std::optional<TInternalPathId> pathId, const std::optional<ui64> portionId) {
    NIceDb::TNiceDb db(Database);
    using IndexPortions = NColumnShard::Schema::IndexPortions;
    const auto pred = [&](auto& rowset) {
        if (!rowset.IsReady()) {
            return false;
        }

        while (!rowset.EndOfSet()) {
            auto [portion, metaProto] = MakePortionInfoConstructor(rowset);
            if (!callback(std::move(portion), metaProto)) {
                return false;
            }
            if (!rowset.Next()) {
                return false;
            }
        }
        return true;
    };
    if (pathId && portionId) {
        auto rowset = db.Table<IndexPortions>().GreaterOrEqual(pathId->GetRawValue(), portionId.value()).Select();
        return pred(rowset);
    } else if (pathId) {
        auto rowset = db.Table<IndexPortions>().Prefix(pathId->GetRawValue()).Select();
        return pred(rowset);
    } else {
        auto rowset = db.Table<IndexPortions>().Select();
        return pred(rowset);
    }
}

void TDbWrapper::WriteIndex(const TPortionDataAccessor& acc, const TPortionInfo& portion, const TIndexChunk& row) {
    using IndexIndexes = NColumnShard::Schema::IndexIndexes;
    NIceDb::TNiceDb db(Database);
    if (auto bRange = row.GetBlobRangeOptional()) {
        YDB_LOG_VERIFY(bRange->IsValid());
        db.Table<IndexIndexes>()
            .Key(portion.GetPathId().GetRawValue(), portion.GetPortionId(), row.GetIndexId(), row.GetChunkIdx())
            .Update(NIceDb::TUpdate<IndexIndexes::Blob>(acc.GetBlobId(bRange->GetBlobIdxVerified()).SerializeBinary()),
                NIceDb::TUpdate<IndexIndexes::BlobIdx>(bRange->GetBlobIdxVerified()), NIceDb::TUpdate<IndexIndexes::Offset>(bRange->Offset),
                NIceDb::TUpdate<IndexIndexes::Size>(row.GetDataSize()), NIceDb::TUpdate<IndexIndexes::RecordsCount>(row.GetRecordsCount()),
                NIceDb::TUpdate<IndexIndexes::RawBytes>(row.GetRawBytes()));
    } else if (auto bData = row.GetBlobDataOptional()) {
        db.Table<IndexIndexes>()
            .Key(portion.GetPathId().GetRawValue(), portion.GetPortionId(), row.GetIndexId(), row.GetChunkIdx())
            .Update(NIceDb::TUpdate<IndexIndexes::BlobData>(*bData), NIceDb::TUpdate<IndexIndexes::RecordsCount>(row.GetRecordsCount()),
                NIceDb::TUpdate<IndexIndexes::RawBytes>(row.GetRawBytes()));
    } else {
        YDB_LOG_VERIFY(false);
    }
}

void TDbWrapper::EraseIndex(const TPortionInfo& portion, const TIndexChunk& row) {
    NIceDb::TNiceDb db(Database);
    using IndexIndexes = NColumnShard::Schema::IndexIndexes;
    db.Table<IndexIndexes>().Key(portion.GetPathId().GetRawValue(), portion.GetPortionId(), row.GetIndexId(), row.GetChunkIdx()).Delete();
}

bool TDbWrapper::LoadIndexes(const std::function<void(const TInternalPathId pathId, const ui64 portionId, TIndexChunkLoadContext&&)>& callback,
    const std::optional<TInternalPathId> prefixPathId, const std::optional<ui64> prefixPortionId, const std::optional<TInternalPathId> toPathId,
    const std::optional<ui64> toPortionId) {
    NIceDb::TNiceDb db(Database);
    using IndexIndexes = NColumnShard::Schema::IndexIndexes;
    const auto pred = [&](auto& rowset) {
        if (!rowset.IsReady()) {
            return false;
        }

        while (!rowset.EndOfSet()) {
            NOlap::TIndexChunkLoadContext chunkLoadContext(rowset, DsGroupSelector);
            callback(TInternalPathId::FromRawValue(rowset.template GetValue<IndexIndexes::PathId>()),
                rowset.template GetValue<IndexIndexes::PortionId>(), std::move(chunkLoadContext));

            if (!rowset.Next()) {
                return false;
            }
        }
        return true;
    };
    if (toPathId && toPortionId && prefixPathId && prefixPortionId) {
        auto rowset = db.Table<IndexIndexes>()
                          .GreaterOrEqual(prefixPathId->GetRawValue(), prefixPortionId.value())
                          .LessOrEqual(toPathId->GetRawValue(), toPortionId.value())
                          .Select();
        return pred(rowset);
    } else if (prefixPathId && prefixPortionId) {
        auto rowset = db.Table<IndexIndexes>().Prefix(prefixPathId->GetRawValue(), prefixPortionId.value()).Select();
        return pred(rowset);
    } else if (prefixPathId) {
        auto rowset = db.Table<IndexIndexes>().Prefix(prefixPathId->GetRawValue()).Select();
        return pred(rowset);
    } else {
        auto rowset = db.Table<IndexIndexes>().Select();
        return pred(rowset);
    }
}

void TDbWrapper::WriteCounter(ui32 counterId, ui64 value) {
    NIceDb::TNiceDb db(Database);
    return NColumnShard::Schema::IndexCounters_Write(db, counterId, value);
}

bool TDbWrapper::LoadCounters(const std::function<void(ui32 id, ui64 value)>& callback) {
    NIceDb::TNiceDb db(Database);
    return NColumnShard::Schema::IndexCounters_Load(db, callback);
}

void TDbWrapper::WriteEssentialStats(
    const TInternalPathId pathId, const TString& storageId, const NKikimrTxColumnShard::TEssentialStats& stats) {
    using EssentialStats = NColumnShard::Schema::EssentialStats;
    NIceDb::TNiceDb db(Database);
    db.Table<EssentialStats>().Key(pathId.GetRawValue(), storageId).Update(NIceDb::TUpdate<EssentialStats::Stats>(stats.SerializeAsString()));
}

void TDbWrapper::EraseEssentialStats(const TInternalPathId pathId, const TString& storageId) {
    NIceDb::TNiceDb db(Database);
    db.Table<NColumnShard::Schema::EssentialStats>().Key(pathId.GetRawValue(), storageId).Delete();
}

bool TDbWrapper::LoadEssentialStats(
    const std::function<void(const TInternalPathId pathId, const TString& storageId, NKikimrTxColumnShard::TEssentialStats&& stats)>& callback) {
    using EssentialStats = NColumnShard::Schema::EssentialStats;
    NIceDb::TNiceDb db(Database);
    auto rowset = db.Table<EssentialStats>().Select();
    if (!rowset.IsReady()) {
        return false;
    }
    while (!rowset.EndOfSet()) {
        NKikimrTxColumnShard::TEssentialStats stats;
        YDB_LOG_VERIFY(stats.ParseFromString(rowset.GetValue<EssentialStats::Stats>()));
        callback(TInternalPathId::FromRawValue(rowset.GetValue<EssentialStats::PathId>()), rowset.GetValue<EssentialStats::StorageId>(),
            std::move(stats));
        if (!rowset.Next()) {
            return false;
        }
    }
    return true;
}

TConclusion<THashMap<TInternalPathId, std::map<NOlap::TSnapshot, TGranuleShardingInfo>>> TDbWrapper::LoadGranulesShardingInfo() {
    using Schema = NColumnShard::Schema;
    NIceDb::TNiceDb db(Database);
    auto rowset = db.Table<Schema::ShardingInfo>().Select();
    if (!rowset.IsReady()) {
        return TConclusionStatus::Fail("cannot read rowset");
    }
    THashMap<TInternalPathId, std::map<TSnapshot, TGranuleShardingInfo>> result;
    while (!rowset.EndOfSet()) {
        NOlap::TSnapshot snapshot = NOlap::TSnapshot::Zero();
        snapshot.DeserializeFromString(rowset.GetValue<Schema::ShardingInfo::Snapshot>()).Validate();
        NSharding::TGranuleShardingLogicContainer logic;
        logic.DeserializeFromString(rowset.GetValue<Schema::ShardingInfo::Logic>()).Validate();
        TGranuleShardingInfo gShardingInfo(logic, snapshot, rowset.GetValue<Schema::ShardingInfo::VersionId>(),
            TInternalPathId::FromRawValue(rowset.GetValue<Schema::ShardingInfo::PathId>()));
        YDB_LOG_VERIFY(result[gShardingInfo.GetPathId()].emplace(gShardingInfo.GetSinceSnapshot(), gShardingInfo).second);

        if (!rowset.Next()) {
            return TConclusionStatus::Fail("cannot read rowset");
        }
    }
    return result;
}

void TDbWrapper::WriteColumns(const NOlap::TPortionInfo& portion, const NKikimrTxColumnShard::TIndexPortionAccessor& proto,
    const NKikimrTxColumnShard::TIndexPortionBlobsInfo& protoBlobs) {
    NIceDb::TNiceDb db(Database);
    using IndexColumnsV2 = NColumnShard::Schema::IndexColumnsV2;
    db.Table<IndexColumnsV2>()
        .Key(portion.GetPathId().GetRawValue(), portion.GetPortionId())
        .Update(NIceDb::TUpdate<IndexColumnsV2::Metadata>(proto.SerializeAsString()))
        .Update(NIceDb::TUpdate<IndexColumnsV2::BlobIds>(protoBlobs.SerializeAsString()));
}

}   // namespace NKikimr::NOlap
