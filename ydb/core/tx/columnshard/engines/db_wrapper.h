#pragma once
#include "defs.h"
#include "global_dictionary.h"

#include "scheme/versions/versioned_index.h"

#include <ydb/core/tx/columnshard/common/blob.h>
#include <ydb/core/tx/columnshard/common/path_id.h>
#include <ydb/core/tx/columnshard/common/snapshot.h>
#include <ydb/core/tx/columnshard/engines/protos/essential_stats.pb.h>
#include <ydb/core/tx/columnshard/engines/protos/portion_info.pb.h>

namespace NKikimrConfig {
class TColumnShardConfig;
}

namespace NKikimrTxColumnShard {
class TIndexPortionMeta;
}

namespace NKikimr::NTable {
class TDatabase;
}

namespace NKikimr::NOlap {

class TColumnChunkLoadContextV2;
class TIndexChunkLoadContext;
class TColumnRecord;
class TIndexChunk;
struct TGranuleRecord;
class IColumnEngine;
class TPortionDataAccessor;
class TPortionInfo;
class TPortionInfoConstructor;
class TPortionAccessorConstructor;
class TPortionAddress;

class IDbWrapper {
public:
    virtual ~IDbWrapper() = default;

    virtual const IBlobGroupSelector* GetDsGroupSelector() const = 0;

    const IBlobGroupSelector& GetDsGroupSelectorVerified() const {
        const auto* result = GetDsGroupSelector();
        YDB_LOG_VERIFY(result);
        return *result;
    }

    virtual void WriteColumns(const NOlap::TPortionInfo& portion, const NKikimrTxColumnShard::TIndexPortionAccessor& proto,
        const NKikimrTxColumnShard::TIndexPortionBlobsInfo& protoBlobs) = 0;

    virtual void WriteColumn(
        const TPortionDataAccessor& acc, const TPortionInfo& portion, const TColumnRecord& row, const ui32 firstPKColumnId) = 0;
    virtual void EraseColumn(const TPortionInfo& portion, const TColumnRecord& row) = 0;
    virtual bool LoadColumns(const std::function<void(TColumnChunkLoadContextV2&&)>& callback,
        const std::optional<TInternalPathId> prefixPathId = std::nullopt, const std::optional<ui64> fromPortionId = std::nullopt,
        const std::optional<TInternalPathId> toPathId = std::nullopt, const std::optional<ui64> toPortionId = std::nullopt) = 0;

    virtual void WritePortion(const std::vector<TUnifiedBlobId>& blobIds, const NOlap::TPortionInfo& portion) = 0;
    virtual void CommitPortion(const NOlap::TPortionInfo& portion, const TSnapshot& commitSnapshot) = 0;
    virtual void ErasePortion(const NOlap::TPortionInfo& portion) = 0;
    virtual bool LoadPortions(
        const std::function<bool(std::unique_ptr<NOlap::TPortionInfoConstructor>&&, const NKikimrTxColumnShard::TIndexPortionMeta&)>& callback,
        const std::optional<TInternalPathId> pathId = std::nullopt, const std::optional<ui64> portionId = std::nullopt) = 0;

    virtual void WriteIndex(const TPortionDataAccessor& acc, const TPortionInfo& portion, const TIndexChunk& row) = 0;
    virtual void EraseIndex(const TPortionInfo& portion, const TIndexChunk& row) = 0;
    virtual bool LoadIndexes(const std::function<void(const TInternalPathId pathId, const ui64 portionId, TIndexChunkLoadContext&&)>& callback,
        const std::optional<TInternalPathId> prefixPathId = std::nullopt, const std::optional<ui64> prefixPortionId = std::nullopt,
        const std::optional<TInternalPathId> toPathId = std::nullopt, const std::optional<ui64> toPortionId = std::nullopt) = 0;

    virtual void WriteCounter(ui32 counterId, ui64 value) = 0;
    virtual bool LoadCounters(const std::function<void(ui32 id, ui64 value)>& callback) = 0;

    virtual void WriteEssentialStats(
        const TInternalPathId pathId, const TString& storageId, const NKikimrTxColumnShard::TEssentialStats& stats) = 0;
    virtual void EraseEssentialStats(const TInternalPathId pathId, const TString& storageId) = 0;
    virtual bool LoadEssentialStats(
        const std::function<void(const TInternalPathId pathId, const TString& storageId, NKikimrTxColumnShard::TEssentialStats&& stats)>&
            callback) = 0;

    virtual TConclusion<THashMap<TInternalPathId, std::map<TSnapshot, TGranuleShardingInfo>>> LoadGranulesShardingInfo() = 0;
};

class TDbWrapper: public IDbWrapper {
public:
    TDbWrapper(NTable::TDatabase& db, const IBlobGroupSelector* dsGroupSelector)
        : Database(db)
        , DsGroupSelector(dsGroupSelector)
    {
    }

    TConclusion<bool> PrepareAccessorData(const std::vector<TPortionAccessorConstructor*>& portions,
        const NKikimrConfig::TColumnShardConfig& config, const NGlobalDictionary::TDictionaryIds& dictionaryIds);

    TConclusion<bool> LoadAccessorData(const std::shared_ptr<TPortionDataAccessor>& accessor);

    void WritePortion(const std::vector<TUnifiedBlobId>& blobIds, const NOlap::TPortionInfo& portion) override;
    void CommitPortion(const NOlap::TPortionInfo& portion, const TSnapshot& commitSnapshot) override;
    void ErasePortion(const NOlap::TPortionInfo& portion) override;
    bool LoadPortions(
        const std::function<bool(std::unique_ptr<NOlap::TPortionInfoConstructor>&&, const NKikimrTxColumnShard::TIndexPortionMeta&)>& callback,
        const std::optional<TInternalPathId> pathId = std::nullopt, const std::optional<ui64> portionId = std::nullopt) override;
    bool LoadPortionVerified(const TPortionAddress& address,
        const std::function<void(std::unique_ptr<NOlap::TPortionInfoConstructor>&&, const NKikimrTxColumnShard::TIndexPortionMeta&)>& callback);

    void WriteColumn(
        const TPortionDataAccessor& acc, const NOlap::TPortionInfo& portion, const TColumnRecord& row, const ui32 firstPKColumnId) override;
    void WriteColumns(const NOlap::TPortionInfo& portion, const NKikimrTxColumnShard::TIndexPortionAccessor& proto,
        const NKikimrTxColumnShard::TIndexPortionBlobsInfo& protoBlobs) override;
    void EraseColumn(const NOlap::TPortionInfo& portion, const TColumnRecord& row) override;
    bool LoadColumns(const std::function<void(TColumnChunkLoadContextV2&&)>& callback,
        const std::optional<TInternalPathId> prefixPathId = std::nullopt, const std::optional<ui64> fromPortionId = std::nullopt,
        const std::optional<TInternalPathId> toPathId = std::nullopt, const std::optional<ui64> toPortionId = std::nullopt) override;

    virtual void WriteIndex(const TPortionDataAccessor& acc, const TPortionInfo& portion, const TIndexChunk& row) override;
    virtual void EraseIndex(const TPortionInfo& portion, const TIndexChunk& row) override;
    virtual bool LoadIndexes(const std::function<void(const TInternalPathId pathId, const ui64 portionId, TIndexChunkLoadContext&&)>& callback,
        const std::optional<TInternalPathId> prefixPathId = std::nullopt, const std::optional<ui64> prefixPortionId = std::nullopt,
        const std::optional<TInternalPathId> toPathId = std::nullopt, const std::optional<ui64> toPortionId = std::nullopt) override;

    void WriteCounter(ui32 counterId, ui64 value) override;
    bool LoadCounters(const std::function<void(ui32 id, ui64 value)>& callback) override;

    void WriteEssentialStats(
        const TInternalPathId pathId, const TString& storageId, const NKikimrTxColumnShard::TEssentialStats& stats) override;
    void EraseEssentialStats(const TInternalPathId pathId, const TString& storageId) override;
    bool LoadEssentialStats(
        const std::function<void(const TInternalPathId pathId, const TString& storageId, NKikimrTxColumnShard::TEssentialStats&& stats)>&
            callback) override;

    virtual TConclusion<THashMap<TInternalPathId, std::map<TSnapshot, TGranuleShardingInfo>>> LoadGranulesShardingInfo() override;

    virtual const IBlobGroupSelector* GetDsGroupSelector() const override {
        return DsGroupSelector;
    }

private:
    NTable::TDatabase& Database;
    const IBlobGroupSelector* DsGroupSelector;
};

}   // namespace NKikimr::NOlap
