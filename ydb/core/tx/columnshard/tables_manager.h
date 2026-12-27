#pragma once

#include "columnshard_schema.h"

#include "blobs_action/abstract/storages_manager.h"
#include "data_accessor/manager.h"
#include "engines/column_engine.h"
#include "engines/global_dictionary.h"
#include "engines/metadata_accessor.h"

#include <ydb/core/base/row_version.h>
#include <ydb/core/protos/tx_columnshard.pb.h>
#include <ydb/core/tx/columnshard/blobs_action/abstract/storage.h>
#include <ydb/core/tx/columnshard/common/path_id.h>
#include <ydb/core/tx/columnshard/engines/scheme/tiering/tier_info.h>
#include <ydb/core/tx/columnshard/engines/storage/data_stats/shard_data_stats.h>

#include <ydb/library/accessor/accessor.h>

#include <util/digest/numeric.h>

namespace NKikimr::NColumnShard {

template <class TVersionData>
class TVersionedSchema {
private:
    TMap<NOlap::TSnapshot, ui64> Versions;
    TMap<ui64, TVersionData> VersionsById;
    TMap<ui64, NOlap::TSnapshot> MinVersionById;

public:
    bool IsEmpty() const {
        return VersionsById.empty();
    }

    const TMap<ui64, TVersionData>& GetVersionsById() const {
        return VersionsById;
    }

    TMap<ui64, TVersionData>& MutableVersionsById() {
        return VersionsById;
    }

    NOlap::TSnapshot GetMinVersionForId(const ui64 sVersion) const {
        auto it = MinVersionById.find(sVersion);
        Y_ABORT_UNLESS(it != MinVersionById.end());
        return it->second;
    }

    void AddVersion(const NOlap::TSnapshot& snapshot, const TVersionData& versionInfo) {
        ui64 ssVersion = 0;
        if (versionInfo.HasSchema()) {
            ssVersion = versionInfo.GetSchema().GetVersion();
        }
        VersionsById.emplace(ssVersion, versionInfo);
        Y_ABORT_UNLESS(Versions.emplace(snapshot, ssVersion).second);

        auto it = MinVersionById.find(ssVersion);
        if (it == MinVersionById.end()) {
            MinVersionById.emplace(ssVersion, snapshot);
        } else {
            it->second = std::min(snapshot, it->second);
        }
    }
};

class TSchemaPreset: public TVersionedSchema<NKikimrTxColumnShard::TSchemaPresetVersionInfo> {
public:
    using TSchemaPresetVersionInfo = NKikimrTxColumnShard::TSchemaPresetVersionInfo;
    ui32 Id = 0;
    TString Name;

public:
    bool IsStandaloneTable() const {
        return Id == 0;
    }

    const TString& GetName() const {
        return Name;
    }

    ui32 GetId() const {
        return Id;
    }

    void Deserialize(const NKikimrSchemeOp::TColumnTableSchemaPreset& presetProto);

    template <class TRow>
    bool InitFromDB(const TRow& rowset) {
        Id = rowset.template GetValue<Schema::SchemaPresetInfo::Id>();
        if (!IsStandaloneTable()) {
            Name = rowset.template GetValue<Schema::SchemaPresetInfo::Name>();
        }
        Y_ABORT_UNLESS(!Id || Name == "default", "Unsupported preset at load time");
        return true;
    }
};

class TTableInfo {
    struct TPathInfo {
        std::optional<NOlap::TSnapshot> DropVersion;
        std::optional<NOlap::TSnapshot> CopyVersion;
        std::optional<TString> LastCompletedBackupTransaction;
        bool IsReadOnly = false;
    };

    TInternalPathId InternalPathId;
    std::map<TSchemeShardLocalPathId, TPathInfo> SchemeShardLocalPathIds;   // path ids the tables is known as at SchemeShard
    YDB_READONLY_DEF(TSet<NOlap::TSnapshot>, Versions);

public:
    bool IsEmpty() const {
        return Versions.empty();
    }

    const TInternalPathId& GetInternalPathId() const {
        return InternalPathId;
    }

    bool CanBeUsedAt(const NOlap::TSnapshot& snapshot) const {
        if (Versions.empty()) {
            return false;
        }
        const NOlap::TSnapshot minVersion = *Versions.begin();
        for (const auto& [_, pathInfo] : SchemeShardLocalPathIds) {
            const NOlap::TSnapshot appearVersion = pathInfo.CopyVersion.value_or(minVersion);
            if (snapshot < appearVersion) {
                continue;
            }
            if (!pathInfo.DropVersion || snapshot < *pathInfo.DropVersion) {
                return true;
            }
        }
        return false;
    }

    std::set<TUnifiedPathId> GetPathIds() const {
        std::set<NColumnShard::TUnifiedPathId> paths;
        for (const auto& [schemeShardLocalPathId, _] : SchemeShardLocalPathIds) {
            paths.insert(NColumnShard::TUnifiedPathId::BuildValid(InternalPathId, schemeShardLocalPathId));
        }
        return paths;
    }

    const std::optional<NOlap::TSnapshot> GetDropVersionOptional() const {
        for (const auto& [schemeShardLocalPathId, pathInfo] : SchemeShardLocalPathIds) {
            if (!pathInfo.DropVersion) {
                return std::nullopt;
            }
        }
        std::optional<NOlap::TSnapshot> dropVersion;
        for (const auto& [schemeShardLocalPathId, pathInfo] : SchemeShardLocalPathIds) {
            if (!dropVersion || *dropVersion < *pathInfo.DropVersion) {
                dropVersion = pathInfo.DropVersion;
            }
        }
        YDB_LOG_VERIFY(dropVersion);
        return *dropVersion;
    }

    void Merge(TTableInfo&& other) {
        YDB_LOG_VERIFY(InternalPathId == other.InternalPathId);
        Versions.insert(other.Versions.begin(), other.Versions.end());
        for (auto&& [schemeShardLocalPathId, pathInfo] : other.SchemeShardLocalPathIds) {
            SchemeShardLocalPathIds[schemeShardLocalPathId] = std::move(pathInfo);   // override
        }
    }

    void Remove(const TSchemeShardLocalPathId schemeShardLocalPathId) {
        SchemeShardLocalPathIds.erase(schemeShardLocalPathId);
    }

    const NOlap::TSnapshot GetDropVersionVerified() const {
        auto dropVersion = GetDropVersionOptional();
        YDB_LOG_VERIFY(dropVersion);
        return *dropVersion;
    }

    void SetDropVersion(const TSchemeShardLocalPathId& schemeShardLocalPathId, const NOlap::TSnapshot& version) {
        auto it = SchemeShardLocalPathIds.find(schemeShardLocalPathId);
        YDB_LOG_VERIFY(it != SchemeShardLocalPathIds.end());
        auto& pathInfo = it->second;
        YDB_LOG_VERIFY(!pathInfo.DropVersion,
            {"exists", pathInfo.DropVersion->DebugString()},
            {"version", version.DebugString()});
        pathInfo.DropVersion = version;
    }

    bool IsReadOnly(const TSchemeShardLocalPathId& schemeShardLocalPathId) const {
        auto it = SchemeShardLocalPathIds.find(schemeShardLocalPathId);
        YDB_LOG_VERIFY(it != SchemeShardLocalPathIds.end());
        return it->second.IsReadOnly;
    }

    std::optional<NOlap::TSnapshot> GetCopyVersionOptional(const TSchemeShardLocalPathId& schemeShardLocalPathId) const {
        const auto it = SchemeShardLocalPathIds.find(schemeShardLocalPathId);
        if (it == SchemeShardLocalPathIds.end()) {
            return std::nullopt;
        }
        if (it->second.DropVersion) {
            return std::nullopt;
        }
        return it->second.CopyVersion;
    }

    void SetCopyVersion(const TSchemeShardLocalPathId& schemeShardLocalPathId, const NOlap::TSnapshot& version) {
        auto& pathInfo = SchemeShardLocalPathIds[schemeShardLocalPathId];
        YDB_LOG_VERIFY(!pathInfo.CopyVersion,
            {"exists", pathInfo.CopyVersion->DebugString()},
            {"version", version.DebugString()});
        pathInfo.CopyVersion = version;
    }

    void SetReadOnly(const TSchemeShardLocalPathId& schemeShardLocalPathId, const bool isReadOnly) {
        auto& pathInfo = SchemeShardLocalPathIds[schemeShardLocalPathId];
        YDB_LOG_VERIFY(!pathInfo.IsReadOnly,
            {"exists", pathInfo.IsReadOnly},
            {"version", isReadOnly});
        pathInfo.IsReadOnly = isReadOnly;
    }

    void SetLastCompletedBackupTransaction(const TSchemeShardLocalPathId& schemeShardLocalPathId, TString serializedBackupTx) {
        auto it = SchemeShardLocalPathIds.find(schemeShardLocalPathId);
        YDB_LOG_VERIFY(it != SchemeShardLocalPathIds.end());
        it->second.LastCompletedBackupTransaction = std::move(serializedBackupTx);
    }

    void AddVersion(const NOlap::TSnapshot& snapshot) {
        Versions.insert(snapshot);
    }

    void CollectReadOnlyTablesSnapshots(TSet<NOlap::TSnapshot>& target) const {
        for (const auto& [_, pathInfo] : SchemeShardLocalPathIds) {
            if (pathInfo.CopyVersion && !pathInfo.DropVersion) {
                target.insert(*pathInfo.CopyVersion);
            }
        }
    }

    void RenameTableSchemeShardLocalPathId(
        NIceDb::TNiceDb& db, const TSchemeShardLocalPathId oldPathId, const TSchemeShardLocalPathId newPathId) {
        auto it = SchemeShardLocalPathIds.find(oldPathId);
        YDB_LOG_VERIFY(it != SchemeShardLocalPathIds.end());
        const auto& pathInfo = it->second;
        if (!pathInfo.IsReadOnly) {   // v0 can't be read-only. backward compatibility
            Schema::SaveTableSchemeShardLocalPathId(db, InternalPathId, newPathId);
        }
        Schema::RenameTableSchemeShardLocalPathIdV1(db, InternalPathId, oldPathId, newPathId, pathInfo.DropVersion, pathInfo.CopyVersion,
            pathInfo.LastCompletedBackupTransaction, pathInfo.IsReadOnly);
        YDB_LOG_VERIFY(SchemeShardLocalPathIds
                       .insert({newPathId, TPathInfo{pathInfo.DropVersion, pathInfo.CopyVersion,
                                              pathInfo.LastCompletedBackupTransaction, pathInfo.IsReadOnly}})
                       .second);
        SchemeShardLocalPathIds.erase(oldPathId);
    }

    void CopySchemeShardLocalPathId(NIceDb::TNiceDb& db, const TSchemeShardLocalPathId srcSchemeShardLocalPathId,
        const TSchemeShardLocalPathId dstSchemeShardLocalPathId, const NOlap::TSnapshot& copyVersion) {
        auto it = SchemeShardLocalPathIds.find(srcSchemeShardLocalPathId);
        YDB_LOG_VERIFY(it != SchemeShardLocalPathIds.end());
        const auto dstIt = SchemeShardLocalPathIds.find(dstSchemeShardLocalPathId);
        if (dstIt == SchemeShardLocalPathIds.end()) {
            Schema::CopySchemeShardLocalPathIdV1(
                db, InternalPathId, dstSchemeShardLocalPathId, it->second.DropVersion, copyVersion, std::nullopt, true);
            YDB_LOG_VERIFY(SchemeShardLocalPathIds
                           .insert({dstSchemeShardLocalPathId, TPathInfo{it->second.DropVersion, copyVersion, std::nullopt, true}})
                           .second);
            return;
        }
        YDB_LOG_VERIFY(dstIt->second.CopyVersion == copyVersion,
            {"expected", copyVersion.DebugString()},
            {"actual", dstIt->second.CopyVersion->DebugString()});
        YDB_LOG_VERIFY(dstIt->second.IsReadOnly);
    }

    bool IsDropped(const std::optional<NOlap::TSnapshot>& minReadSnapshot = std::nullopt) const {
        auto dropVersion = GetDropVersionOptional();
        if (!dropVersion) {
            return false;
        }
        if (!minReadSnapshot) {
            return true;
        }
        return *dropVersion <= *minReadSnapshot;
    }

    TTableInfo(const std::set<TUnifiedPathId>& unifiedPathIds) {
        YDB_LOG_VERIFY(unifiedPathIds.size());
        for (const auto& unifiedPathId : unifiedPathIds) {
            YDB_LOG_VERIFY(!InternalPathId || InternalPathId == unifiedPathId.InternalPathId);
            InternalPathId = unifiedPathId.InternalPathId;
            YDB_LOG_VERIFY(SchemeShardLocalPathIds.insert({unifiedPathId.SchemeShardLocalPathId, {}}).second);
        }
        YDB_LOG_VERIFY(SchemeShardLocalPathIds.size());
    }

    template <class TRow>
    static TTableInfo InitFromDB(const TRow& rowset) {
        const auto internalPathId = TInternalPathId::FromRawValue(rowset.template GetValue<Schema::TableInfo::PathId>());
        YDB_LOG_VERIFY(internalPathId);
        const auto& schemeShardLocalPathId =
            TSchemeShardLocalPathId::FromRawValue(rowset.template HaveValue<Schema::TableInfo::SchemeShardLocalPathId>()
                                                      ? rowset.template GetValue<Schema::TableInfo::SchemeShardLocalPathId>()
                                                      : internalPathId.GetRawValue());
        YDB_LOG_VERIFY(schemeShardLocalPathId);
        TTableInfo result({ TUnifiedPathId::BuildValid(internalPathId, schemeShardLocalPathId) });
        if (rowset.template HaveValue<Schema::TableInfo::DropStep>() && rowset.template HaveValue<Schema::TableInfo::DropTxId>()) {
            result.SetDropVersion(schemeShardLocalPathId, NOlap::TSnapshot(rowset.template GetValue<Schema::TableInfo::DropStep>(),
                                                              rowset.template GetValue<Schema::TableInfo::DropTxId>()));
        }
        return result;
    }

    template <class TRow>
    static TTableInfo InitFromDBV1(const TRow& rowset) {
        const auto internalPathId = TInternalPathId::FromRawValue(rowset.template GetValue<Schema::TableInfoV1::PathId>());
        YDB_LOG_VERIFY(internalPathId);
        const auto schemeShardLocalPathId =
            TSchemeShardLocalPathId::FromRawValue(rowset.template GetValue<Schema::TableInfoV1::SchemeShardLocalPathId>());
        YDB_LOG_VERIFY(schemeShardLocalPathId);
        TTableInfo result({ TUnifiedPathId::BuildValid(internalPathId, schemeShardLocalPathId) });
        if (rowset.template HaveValue<Schema::TableInfoV1::DropStep>() && rowset.template HaveValue<Schema::TableInfoV1::DropTxId>()) {
            result.SetDropVersion(schemeShardLocalPathId, NOlap::TSnapshot(rowset.template GetValue<Schema::TableInfoV1::DropStep>(),
                                                              rowset.template GetValue<Schema::TableInfoV1::DropTxId>()));
        }
        if (rowset.template HaveValue<Schema::TableInfoV1::CopyStep>() && rowset.template HaveValue<Schema::TableInfoV1::CopyTxId>()) {
            result.SetCopyVersion(schemeShardLocalPathId, NOlap::TSnapshot(rowset.template GetValue<Schema::TableInfoV1::CopyStep>(),
                                                              rowset.template GetValue<Schema::TableInfoV1::CopyTxId>()));
        }
        if (rowset.template HaveValue<Schema::TableInfoV1::LastCompletedBackupTransaction>()) {
            result.SchemeShardLocalPathIds[schemeShardLocalPathId].LastCompletedBackupTransaction =
                rowset.template GetValue<Schema::TableInfoV1::LastCompletedBackupTransaction>();
        }
        if (rowset.template HaveValue<Schema::TableInfoV1::IsReadOnly>()) {
            result.SetReadOnly(schemeShardLocalPathId, rowset.template GetValue<Schema::TableInfoV1::IsReadOnly>());
        }
        return result;
    }
};

class TTtlVersions {
private:
    THashMap<TInternalPathId, std::map<NOlap::TSnapshot, std::optional<NOlap::TTiering>>> Ttl;

    void AddVersion(const TInternalPathId pathId, const NOlap::TSnapshot& snapshot, std::optional<NOlap::TTiering> ttl) {
        auto [it, inserted] = Ttl[pathId].emplace(snapshot, ttl);
        YDB_LOG_VERIFY(inserted || it->second == ttl,
            {"snapshot", snapshot});
    }

public:
    void AddVersionFromProto(
        const TInternalPathId pathId, const NOlap::TSnapshot& snapshot, const NKikimrSchemeOp::TColumnDataLifeCycle& ttlSettings) {
        std::optional<NOlap::TTiering> ttlVersion;
        if (ttlSettings.HasEnabled()) {
            NOlap::TTiering deserializedTtl;
            YDB_LOG_VERIFY(deserializedTtl.DeserializeFromProto(ttlSettings.GetEnabled()).IsSuccess());
            ttlVersion.emplace(std::move(deserializedTtl));
        }
        AddVersion(pathId, snapshot, ttlVersion);
    }

    std::optional<NOlap::TTiering> GetTableTtl(const TInternalPathId pathId, const NOlap::TSnapshot& snapshot = NOlap::TSnapshot::Max()) const {
        auto findTable = Ttl.FindPtr(pathId);
        if (!findTable) {
            return std::nullopt;
        }
        const auto findTtl = findTable->upper_bound(snapshot);
        if (findTtl == findTable->begin()) {
            return std::nullopt;
        }
        return std::prev(findTtl)->second;
    }

    ui64 GetMemoryUsage() const {
        ui64 memory = 0;
        for (const auto& [_, ttlVersions] : Ttl) {
            memory += ttlVersions.size() * sizeof(NOlap::TTiering);
        }
        return memory;
    }
};

class TTablesManager: public NOlap::IPathIdTranslator {
private:
    THashMap<TInternalPathId, TTableInfo> Tables;
    THashMap<TSchemeShardLocalPathId, TInternalPathId> SchemeShardLocalToInternal;
    THashMap<TSchemeShardLocalPathId, TInternalPathId> RenamingLocalToInternal;   // Paths that are being renamed
    THashMap<TSchemeShardLocalPathId, TInternalPathId> CopyingLocalToInternal;   // Paths that are being copied
    THashSet<ui32> SchemaPresetsIds;
    THashMap<ui32, NKikimrSchemeOp::TColumnTableSchema> ActualSchemaForPreset;
    NOlap::NGlobalDictionary::TDictionaryIds DictionaryIds;
    ui64 LastDictionaryId = 0;
    std::map<NOlap::TSnapshot, THashSet<TInternalPathId>> PathsToDrop;
    TSet<NOlap::TSnapshot> ReadOnlyTablesSnapshots;
    TTtlVersions Ttl;
    std::unique_ptr<NOlap::IColumnEngine> PrimaryIndex;
    std::shared_ptr<NOlap::IStoragesManager> StoragesManager;
    NOlap::NDataAccessorControl::TDataAccessorsManagerContainer DataAccessorsManager;
    std::unique_ptr<TTableLoadTimeCounters> LoadTimeCounters;
    YDB_READONLY_DEF(NBackgroundTasks::TControlInterfaceContainer<NOlap::TSchemaObjectsCache>, SchemaObjectsCache);
    std::shared_ptr<TShardDataStats> DataStats;
    ui64 TabletId = 0;
    bool GenerateInternalPathId;
    std::optional<TUnifiedPathId> TabletPathId;
    TInternalPathId MaxInternalPathId;

    void RegisterReadOnlyTableSnapshot(const NOlap::TSnapshot& version);
    void RebuildReadOnlyTablesSnapshots();
    void PrepareDictionaryIds(ui32 presetId, NKikimrSchemeOp::TColumnTableSchema& schema, NIceDb::TNiceDb& db);
    void LoadDictionaryIds(const NOlap::IColumnEngine::TSchemaVersionView& schema, ui64 previousVersion);

    friend class TTxInit;

public:   //IPathIdTranslator
    virtual std::optional<std::set<NColumnShard::TSchemeShardLocalPathId>> ResolveSchemeShardLocalPathIdsOptional(
        const TInternalPathId internalPathId) const override;
    virtual std::optional<TInternalPathId> ResolveInternalPathIdOptional(
        const NColumnShard::TSchemeShardLocalPathId schemeShardLocalPathId, const bool withTabletPathId) const override;
    virtual std::optional<NOlap::TSnapshot> GetCopyVersionOptional(
        const NColumnShard::TSchemeShardLocalPathId schemeShardLocalPathId) const override;
    virtual std::vector<NOlap::TSnapshot> GetReadOnlyTablesSnapshots() const override;

public:
    TTablesManager(const std::shared_ptr<NOlap::IStoragesManager>& storagesManager,
        const std::shared_ptr<NOlap::NDataAccessorControl::IDataAccessorsManager>& dataAccessorsManager,
        const std::shared_ptr<TShardDataStats>& dataStats, const ui64 tabletId);

    TConclusion<std::shared_ptr<NOlap::ITableMetadataAccessor>> BuildTableMetadataAccessor(const TString& tablePath,
        const TSchemeShardLocalPathId externalPathId, const std::optional<NOlap::TSnapshot>& readSnapshot = std::nullopt) const;
    std::shared_ptr<NOlap::ITableMetadataAccessor> BuildTableMetadataAccessor(const TString& tablePath, const TInternalPathId internalPathId,
        const TSchemeShardLocalPathId externalPathId, const std::optional<NOlap::TSnapshot>& readSnapshot = std::nullopt);

    class TSchemaAddress {
    private:
        YDB_READONLY(ui32, PresetId, 0);
        YDB_READONLY(NOlap::TSnapshot, Snapshot, NOlap::TSnapshot::Zero());

    public:
        TString DebugString() const {
            return TStringBuilder() << PresetId << "," << Snapshot.DebugString();
        }

        TSchemaAddress(const ui32 presetId, const NOlap::TSnapshot& snapshot)
            : PresetId(presetId)
            , Snapshot(snapshot)
        {
        }

        explicit operator size_t() const {
            return CombineHashes<size_t>((size_t)PresetId, (size_t)Snapshot);
        }

        bool operator==(const TSchemaAddress& item) const {
            return std::tie(PresetId, Snapshot) == std::tie(item.PresetId, item.Snapshot);
        }

        bool operator<(const TSchemaAddress& item) const {
            YDB_LOG_VERIFY(PresetId == item.PresetId);
            return Snapshot < item.Snapshot;
        }
    };

    class TSchemasChain {
    private:
        YDB_READONLY_DEF(std::set<TSchemaAddress>, ToRemove);
        TSchemaAddress Finish;

    public:
        const TSchemaAddress& GetFinish() const {
            return Finish;
        }

        void FillAddressesTo(std::set<TSchemaAddress>& addresses) const {
            addresses.insert(ToRemove.begin(), ToRemove.end());
            addresses.emplace(Finish);
        }

        TSchemasChain(const std::set<TSchemaAddress>& toRemove, const TSchemaAddress& finish)
            : ToRemove(toRemove)
            , Finish(finish)
        {
            YDB_LOG_VERIFY(toRemove.size());
            YDB_LOG_VERIFY(*ToRemove.rbegin() < Finish);
        }
    };

    std::vector<TSchemasChain> ExtractSchemasToClean() const;

    std::optional<TUnifiedPathId> GetTabletPathIdOptional() const {
        return TabletPathId;
    }

    TUnifiedPathId GetTabletPathIdVerified() const {
        YDB_LOG_VERIFY(TabletPathId.has_value());
        YDB_LOG_VERIFY(TabletPathId->InternalPathId.IsValid());
        YDB_LOG_VERIFY(TabletPathId->SchemeShardLocalPathId.IsValid());
        return *TabletPathId;
    }

    const std::unique_ptr<TTableLoadTimeCounters>& GetLoadTimeCounters() const {
        return LoadTimeCounters;
    }

    bool TryFinalizeDropPathOnExecute(NTable::TDatabase& dbTable, const TInternalPathId pathId) const;
    bool TryFinalizeDropPathOnComplete(const TInternalPathId pathId);

    THashMap<TInternalPathId, NOlap::TTiering> GetTtl(const NOlap::TSnapshot& snapshot = NOlap::TSnapshot::Max()) const {
        THashMap<TInternalPathId, NOlap::TTiering> ttl;
        for (const auto& [pathId, info] : Tables) {
            if (info.IsDropped(snapshot)) {
                continue;
            }
            if (auto tableTtl = Ttl.GetTableTtl(pathId, snapshot)) {
                ttl.emplace(pathId, std::move(*tableTtl));
            }
        }
        return ttl;
    }

    std::optional<NOlap::TTiering> GetTableTtl(const TInternalPathId pathId, const NOlap::TSnapshot& snapshot = NOlap::TSnapshot::Max()) const {
        return Ttl.GetTableTtl(pathId, snapshot);
    }

    const std::map<NOlap::TSnapshot, THashSet<TInternalPathId>>& GetPathsToDrop() const {
        return PathsToDrop;
    }

    const THashMap<TInternalPathId, TTableInfo>& GetTables() const {
        return Tables;
    }

    const THashSet<ui32>& GetSchemaPresets() const {
        return SchemaPresetsIds;
    }

    // Tables belonging to a column store carry a non-standalone schema preset (id != 0), whereas
    // standalone column tables use an inline schema (their only preset, if any, is the id-0
    // placeholder registered on load). So a non-zero preset id means this tablet backs a column store.
    bool IsStoreTablet() const {
        for (const ui32 presetId : SchemaPresetsIds) {
            if (presetId != 0) {
                return true;
            }
        }
        return false;
    }

    bool HasPrimaryIndex() const {
        return !!PrimaryIndex;
    }

    void MoveTablePropose(const TSchemeShardLocalPathId schemeShardLocalPathId);
    void MoveTableProgress(
        NIceDb::TNiceDb& db, const TSchemeShardLocalPathId oldSchemeShardLocalPathId, const TSchemeShardLocalPathId newSchemeShardLocalPathId);

    void CopyTablePropose(const TSchemeShardLocalPathId srcSchemeShardLocalPathId);
    void CopyTablePlanStep(NIceDb::TNiceDb& db, const NOlap::TSnapshot& version, const TSchemeShardLocalPathId srcSchemeShardLocalPathId,
        const TSchemeShardLocalPathId dstSchemeShardLocalPathId);
    void CopyTableProgress(NIceDb::TNiceDb& db, const NOlap::TSnapshot& version, const TSchemeShardLocalPathId srcSchemeShardLocalPathId,
        const TSchemeShardLocalPathId dstSchemeShardLocalPathId);

    void TruncateTableOnExecute(NTable::TDatabase& db, const NOlap::TSnapshot& version, TSchemeShardLocalPathId schemeShardLocalPathId);
    void TruncateTableOnComplete(
        TSchemeShardLocalPathId schemeShardLocalPathId, const NOlap::TSnapshot& version, const TTabletCountersHandle& counters);

    void AddTableInfo(const NKikimr::NColumnShard::TUnifiedPathId unifiedPathId, TTableInfo&& tableInfo);

    NOlap::IColumnEngine& MutablePrimaryIndex() const {
        Y_ABORT_UNLESS(!!PrimaryIndex);
        return *PrimaryIndex;
    }

    const NOlap::TIndexInfo& GetIndexInfo(const NOlap::TSnapshot& version) const {
        Y_ABORT_UNLESS(!!PrimaryIndex);
        return PrimaryIndex->GetVersionedIndex().GetSchemaVerified(version)->GetIndexInfo();
    }

    const std::unique_ptr<NOlap::IColumnEngine>& GetPrimaryIndex() const {
        return PrimaryIndex;
    }

    const NOlap::IColumnEngine& GetPrimaryIndexSafe() const {
        Y_ABORT_UNLESS(!!PrimaryIndex);
        return *PrimaryIndex;
    }

    template <class TIndex>
    TIndex& MutablePrimaryIndexAsVerified() const {
        YDB_LOG_VERIFY(!!PrimaryIndex);
        auto result = dynamic_cast<TIndex*>(PrimaryIndex.get());
        YDB_LOG_VERIFY(result);
        return *result;
    }

    template <class TIndex>
    const TIndex& GetPrimaryIndexAsVerified() const {
        YDB_LOG_VERIFY(!!PrimaryIndex);
        auto result = dynamic_cast<const TIndex*>(PrimaryIndex.get());
        YDB_LOG_VERIFY(result);
        return *result;
    }

    template <class TIndex>
    const TIndex* GetPrimaryIndexAsOptional() const {
        if (!PrimaryIndex) {
            return nullptr;
        }
        auto result = dynamic_cast<const TIndex*>(PrimaryIndex.get());
        YDB_LOG_VERIFY(result);
        return result;
    }

    template <class TIndex>
    TIndex* MutablePrimaryIndexAsOptional() const {
        if (!PrimaryIndex) {
            return nullptr;
        }
        auto result = dynamic_cast<TIndex*>(PrimaryIndex.get());
        YDB_LOG_VERIFY(result);
        return result;
    }

    bool InitFromDB(NIceDb::TNiceDb& db);
    void Init(NIceDb::TNiceDb& db, const TSchemeShardLocalPathId tabletSchemeShardLocalPathId, const TTabletStorageInfo* info);
    // adds the time of each step to durations, so that a caller can sum them over attempts
    bool InitFromDB(NIceDb::TNiceDb& db, const TTabletStorageInfo* info, TTablesLoadDurations* durations = nullptr);
    const NOlap::NGlobalDictionary::TDictionaryIds& GetDictionaryIds() const;
    ui64 AllocateDictionaryId(NIceDb::TNiceDb& db);

    const TTableInfo& GetTable(const TInternalPathId pathId, const bool withDeleted = false) const;

    void SetLastCompletedBackupTransaction(const TSchemeShardLocalPathId schemeShardLocalPathId, TString serializedBackupTx) {
        const auto internalPathId = ResolveInternalPathIdVerified(schemeShardLocalPathId, false);
        auto* table = Tables.FindPtr(internalPathId);
        YDB_LOG_VERIFY(table);
        table->SetLastCompletedBackupTransaction(schemeShardLocalPathId, std::move(serializedBackupTx));
    }

    ui64 GetMemoryUsage() const;
    TInternalPathId GetOrCreateInternalPathId(const TSchemeShardLocalPathId schemShardLocalPathId);
    THashMap<TSchemeShardLocalPathId, TInternalPathId> ResolveInternalPathIds(
        const TSchemeShardLocalPathId from, const TSchemeShardLocalPathId to) const;
    bool HasTable(const TInternalPathId pathId, const bool withDeleted = false,
        const std::optional<NOlap::TSnapshot> minReadSnapshot = std::nullopt) const;
    bool IsReadyForStartWrite(const TInternalPathId pathId, const bool withDeleted) const;
    bool IsTableAvailableAt(const TInternalPathId pathId, const NOlap::TSnapshot& snapshot) const;
    bool HasPreset(const ui32 presetId) const;

    void DropTable(const TSchemeShardLocalPathId schemeShardLocalPathId, const TInternalPathId pathId, const NOlap::TSnapshot& version,
        NIceDb::TNiceDb& db);
    void DropPreset(const ui32 presetId, const NOlap::TSnapshot& version, NIceDb::TNiceDb& db);

    void RegisterTable(TTableInfo&& table, NIceDb::TNiceDb& db);
    bool RegisterSchemaPreset(const TSchemaPreset& schemaPreset, NIceDb::TNiceDb& db);

    void AddSchemaVersion(
        const ui32 presetId, const NOlap::TSnapshot& version, const NKikimrSchemeOp::TColumnTableSchema& schema, NIceDb::TNiceDb& db);
    void AddTableVersion(const TInternalPathId pathId, const NOlap::TSnapshot& version,
        const NKikimrTxColumnShard::TTableVersionInfo& versionInfo, const std::optional<NKikimrSchemeOp::TColumnTableSchema>& schema,
        NIceDb::TNiceDb& db);
    bool FillMonitoringReport(NTabletFlatExecutor::TTransactionContext& txc, NJson::TJsonValue& json);

    [[nodiscard]] std::unique_ptr<NTabletFlatExecutor::ITransaction> CreateAddShardingInfoTx(TColumnShard& owner,
        const NColumnShard::TSchemeShardLocalPathId pathId, const ui64 versionId,
        const NSharding::TGranuleShardingLogicContainer& tabletShardingLogic) const;
};

}   // namespace NKikimr::NColumnShard
