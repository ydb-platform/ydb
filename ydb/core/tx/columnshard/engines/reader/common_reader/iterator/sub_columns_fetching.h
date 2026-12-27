#pragma once
#include "constructor.h"
#include "dictionary_fetching.h"

#include <ydb/core/formats/arrow/accessor/common/additional_data.h>
#include <ydb/core/formats/arrow/accessor/common/chunk_data.h>
#include <ydb/core/formats/arrow/accessor/composite/accessor.h>
#include <ydb/core/formats/arrow/accessor/plain/accessor.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/constructor.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/dense_encoding/constructors.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/partial.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/read_layout.h>
#include <ydb/core/tx/columnshard/counters/sub_columns.h>
#include <ydb/core/tx/columnshard/engines/reader/tracing/data_source_probes.h>

#include <ydb/library/actors/core/log.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/array/concatenate.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/array/util.h>

#include <map>

namespace NKikimr::NOlap::NReader::NCommon {

LWTRACE_USING(YDB_CS_DATA_SOURCE);

class TSubColumnChunkRestoreInfo {
private:
    std::optional<TBlobRange> BlobRange;
    std::optional<TString> BlobData;
    YDB_READONLY(ui32, ColumnIdx, 0);
    // Only the dictionary prefix of the key column is read; the restored array holds the distinct values, not rows.
    YDB_READONLY(bool, DictionaryOnly, false);

public:
    TSubColumnChunkRestoreInfo(const TBlobRange& range, ui32 columnIdx, bool dictionaryOnly = false);
    const std::optional<TBlobRange>& GetBlobRangeOptional() const;
    TString GetBlobDataVerified() const;
    void SetBlobData(const TString& data);
};

class TColumnChunkRestoreInfo {
private:
    struct TPayloadHeaderRead {
        NArrow::NAccessor::NSubColumns::NV2::TPayloadRange PayloadRange;
        TBlobRange ReadRange;
        TString Prefix;
    };

    const NArrow::NAccessor::TChunkConstructionData ChunkExternalInfo;
    const NArrow::NAccessor::NSubColumns::TSettings Settings;
    THashMap<ui32, TSubColumnChunkRestoreInfo> Chunks;
    YDB_ACCESSOR_DEF(std::optional<TBlobRange>, HeaderRange);
    std::shared_ptr<NArrow::NAccessor::TSubColumnsPartialArray> PartialArray;
    YDB_READONLY_DEF(TBlobRange, FullChunkRange);
    YDB_ACCESSOR_DEF(std::optional<TBlobRange>, OthersReadData);
    YDB_READONLY_DEF(std::optional<TString>, OthersBlobs);
    YDB_ACCESSOR_DEF(TString, SavedBlob);
    YDB_READONLY(bool, ReadingInitialized, false);
    std::optional<NArrow::NAccessor::NSubColumns::NV2::TReadLayout> ReadLayout;
    std::vector<std::optional<NArrow::NAccessor::NSubColumns::NV2::TSubColumnPayloadHeader>> ColumnHeaders;
    std::optional<NArrow::NAccessor::NSubColumns::NV2::TOthersPayloadHeader> OthersHeader;
    std::map<std::pair<bool, ui32>, TPayloadHeaderRead> PayloadHeaders;
    YDB_READONLY_DEF(std::shared_ptr<NArrow::TColumnFilter>, BodyFilter);
    std::shared_ptr<NArrow::TColumnFilter> PlanningFilter;

    static ui32 GetHeaderPrefetchBytes();
    TConclusionStatus BuildPartialReader();
    std::shared_ptr<NArrow::NAccessor::TSubColumnsPartialArray> GetPlanningArray() const;
    TConclusionStatus FinishDictionaryOnly(const TSubColumnChunkRestoreInfo& chunk, const IDataSource& source);

public:
    TColumnChunkRestoreInfo(const TBlobRange& fullChunkRange, const NArrow::NAccessor::TChunkConstructionData& chunkExternalInfo,
        const NArrow::NAccessor::NSubColumns::TSettings& settings);
    static TColumnChunkRestoreInfo BuildEmpty(
        const NArrow::NAccessor::TChunkConstructionData& chunkExternalInfo, const NArrow::NAccessor::NSubColumns::TSettings& settings);

    TConclusionStatus InitMetadataReader();
    void InitHeaderReading(const std::shared_ptr<IBlobsReadingAction>& reading);
    TConclusion<ui64> ReadPayloadHeaders(
        const std::shared_ptr<IBlobsReadingAction>& reading, const TString& storageId, NBlobOperations::NRead::TCompositeReadBlobs& blobs);
    bool HasPendingHeaders() const;
    bool HasPendingPayloadHeaders() const;
    void SetBodyFilter(std::shared_ptr<NArrow::TColumnFilter> filter);
    void SetPlanningFilter(std::shared_ptr<NArrow::TColumnFilter> filter);
    void SetOthersBlob(const TString& blob);
    ui32 GetRecordsCount() const;
    TConclusionStatus RestoreBodies(
        const std::shared_ptr<NArrow::TColumnFilter>& applyFilter, const NColumnShard::TSubColumnCounters& counters, bool deserialize);
    TConclusion<bool> Finish(const std::shared_ptr<NArrow::TColumnFilter>& applyFilter, const IDataSource& source);
    std::optional<ui32> GetDictionaryPrefixSize(ui32 colIndex) const;
    bool HasPartialArray() const;
    bool CanRestoreDictionaryOnly(const TString& subColumnName, const NArrow::NAccessor::NSubColumns::TParsedJsonPath& parsedPath) const;
    void InitReading(const std::shared_ptr<IBlobsReadingAction>& reading, const std::vector<TString>& subColumns,
        const std::vector<NArrow::NAccessor::NSubColumns::TParsedJsonPath>& parsedPaths, bool dictionaryOnly);
    const std::shared_ptr<NArrow::NAccessor::TSubColumnsPartialArray>& GetPartialArray() const;
    TConclusionStatus InitPartialReader(const TString& blob);
    void InitPartialReader(const std::shared_ptr<NArrow::NAccessor::IChunkedArray>& accessor);
    const THashMap<ui32, TSubColumnChunkRestoreInfo>& GetChunks() const;
    THashMap<ui32, TSubColumnChunkRestoreInfo>& MutableChunks();
    void AddFetchData(const TBlobRange& subRange, ui32 colIndex, bool dictionaryOnly = false);
};

class TSubColumnsReadPlanner {
private:
    bool DictionaryOnly;
    bool BodyReadingStarted = false;

    bool AllChunksSupportDictionaryOnly(const std::vector<TColumnChunkRestoreInfo>& chunks, const std::vector<TString>& subColumns,
        const std::vector<NArrow::NAccessor::NSubColumns::TParsedJsonPath>& parsedPaths) const;

public:
    explicit TSubColumnsReadPlanner(bool dictionaryOnly);
    void DisableDictionaryOnly();
    bool IsDictionaryOnly() const;
    void InitNextReading(std::vector<TColumnChunkRestoreInfo>& chunks, const std::shared_ptr<IBlobsReadingAction>& reading,
        const std::vector<TString>& subColumns, const std::vector<NArrow::NAccessor::NSubColumns::TParsedJsonPath>& parsedPaths);
};

class TSubColumnsFetchLogic: public IKernelFetchLogic {
private:
    using TBase = IKernelFetchLogic;

    const NArrow::NAccessor::TChunkConstructionData ChunkExternalInfo;
    const NArrow::NAccessor::NSubColumns::TSettings Settings;
    const std::vector<TString> SubColumns;
    std::vector<TString> JsonPaths;
    std::vector<NArrow::NAccessor::NSubColumns::TParsedJsonPath> ParsedPaths;
    IDataSource& Source;
    const std::shared_ptr<ISnapshotSchema> SourceSchema;

    std::vector<TColumnChunkRestoreInfo> ColumnChunks;
    std::optional<TString> StorageId;
    bool NeedToAddResource = false;
    TSubColumnsReadPlanner ReadPlanner;
    std::optional<TString> ReadError;

    static const NArrow::NAccessor::NSubColumns::TSettings& GetSettings(const NArrow::NAccessor::TConstructorContainer& accessor);

    virtual TConclusionStatus DoOnDataCollected(TFetchingResultContext& context) override;

    virtual void DoOnDataReceived(TReadActionsCollection& nextRead, NBlobOperations::NRead::TCompositeReadBlobs& blobs) override;

    virtual void DoStart(TReadActionsCollection& nextRead, TFetchingResultContext& context) override;

public:
    TSubColumnsFetchLogic(const ui32 columnId, IDataSource& source, const std::shared_ptr<ISnapshotSchema>& sourceSchema,
        const ui32 recordsCount, const std::vector<TString>& subColumns, const bool dictionaryOnly = false);

    TSubColumnsFetchLogic(const ui32 columnId, IDataSource& source, const std::vector<TString>& subColumns, const bool dictionaryOnly = false);
};

}   // namespace NKikimr::NOlap::NReader::NCommon
