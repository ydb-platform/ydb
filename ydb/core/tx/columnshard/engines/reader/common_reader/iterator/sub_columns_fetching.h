#pragma once
#include "constructor.h"
#include "dictionary_fetching.h"

#include <ydb/core/formats/arrow/accessor/common/additional_data.h>
#include <ydb/core/formats/arrow/accessor/common/chunk_data.h>
#include <ydb/core/formats/arrow/accessor/composite/accessor.h>
#include <ydb/core/formats/arrow/accessor/plain/accessor.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/constructor.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/dense_encoding/constructors.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/layout.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/partial.h>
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
    TSubColumnChunkRestoreInfo(const TBlobRange& range, const ui32 columnIdx, const bool dictionaryOnly = false)
        : BlobRange(range)
        , ColumnIdx(columnIdx)
        , DictionaryOnly(dictionaryOnly)
    {
    }

    const std::optional<TBlobRange>& GetBlobRangeOptional() const {
        return BlobRange;
    }

    TString GetBlobDataVerified() const {
        YDB_LOG_ENSURE(BlobData);
        return *BlobData;
    }

    void SetBlobData(const TString& data) {
        YDB_LOG_ENSURE(BlobRange && !BlobData);
        BlobRange.reset();
        BlobData = data;
    }
};

class TColumnChunkRestoreInfo {
private:
    struct TPathAddress {
        ui32 Index;
        bool IsColumn;
    };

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
    std::map<std::pair<bool, ui32>, TPayloadHeaderRead> PayloadHeaders;
    std::optional<NArrow::NAccessor::NSubColumns::NV2::TReadLayout> Layout;
    std::map<ui32, NArrow::NAccessor::NSubColumns::NV2::TSubColumnPayloadHeader> ColumnHeaders;
    std::optional<NArrow::NAccessor::NSubColumns::NV2::TOthersPayloadHeader> OthersHeader;
    YDB_READONLY_DEF(std::shared_ptr<NArrow::TColumnFilter>, BodyFilter);
    std::shared_ptr<NArrow::TColumnFilter> PlanningFilter;

    static ui32 GetHeaderPrefetchBytes();
    std::optional<TPathAddress> ResolvePath(const std::shared_ptr<NArrow::NAccessor::TSubColumnsPartialArray>& array,
        const NArrow::NAccessor::NSubColumns::TParsedJsonPath& path) const;
    TConclusionStatus ReadPayloadHeader(bool isColumn, ui32 index, TStringBuf prefix);
    void UpdateHeader();
    std::optional<NArrow::NAccessor::NSubColumns::NV2::TPayloadRange> GetReadRange(ui32 index, bool isColumn, bool bodyOnly) const;
    std::shared_ptr<NArrow::NAccessor::IAdditionalAccessorData> GetDictionaryAdditionalData(ui32 columnIndex) const;
    std::shared_ptr<NArrow::NAccessor::TSubColumnsPartialArray> GetPlanningArray() const;
    TConclusion<std::shared_ptr<arrow::Array>> BuildDictionaryOnlyValues(ui32 columnIndex, ui32 localIndex, const TString& blob) const;

public:
    TConclusionStatus InitMetadataReader();
    void InitHeaderReading(const std::shared_ptr<IBlobsReadingAction>& reading, const std::vector<TString>& subColumns,
        const std::vector<NArrow::NAccessor::NSubColumns::TParsedJsonPath>& parsedPaths, bool dictionaryOnly);
    TConclusion<ui64> ReadPayloadHeaders(
        const std::shared_ptr<IBlobsReadingAction>& reading, const TString& storageId, NBlobOperations::NRead::TCompositeReadBlobs& blobs);
    bool HasPendingHeaders() const;
    bool HasPendingPayloadHeaders() const;
    void SetBodyFilter(std::shared_ptr<NArrow::TColumnFilter> filter);
    void SetPlanningFilter(std::shared_ptr<NArrow::TColumnFilter> filter);

    ui64 GetColumnRawBytes(ui32 index) const;
    TString GetColumnName(ui32 index) const;
    TConclusionStatus RestoreBodies(
        const std::shared_ptr<NArrow::TColumnFilter>& applyFilter, const NColumnShard::TSubColumnCounters& counters, bool deserialize);

    void SetOthersBlob(const TString& blob) {
        YDB_LOG_ENSURE(OthersReadData);
        OthersReadData.reset();
        OthersBlobs = blob;
    }

    ui32 GetRecordsCount() const {
        return ChunkExternalInfo.GetRecordsCount();
    }

    TConclusionStatus FinishDictionaryOnly(const TSubColumnChunkRestoreInfo& chunk, const IDataSource& source) {
        const auto& header = PartialArray->GetHeader();
        const ui32 colIdx = chunk.GetColumnIdx();
        const TString subColumnName = GetColumnName(colIdx);
        const ui32 localIndex = header.GetColumnStats().GetExactKeyIndexVerified(subColumnName);
        const TString& blob = chunk.GetBlobDataVerified();
        source.GetContext()->GetCommonContext()->GetCounters().GetSubColumns()->GetColumnCounters().OnRead(blob.size());
        auto valuesConclusion = BuildDictionaryOnlyValues(colIdx, localIndex, blob);
        if (valuesConclusion.IsFail()) {
            return TConclusionStatus::Fail(TStringBuilder() << "sub column '" << subColumnName
                                                            << "' dictionary-only restore failed: " << valuesConclusion.GetErrorMessage());
        }
        if (!valuesConclusion.GetResult()) {
            return TConclusionStatus::Fail(TStringBuilder() << "sub column '" << subColumnName << "' is not dictionary encoded");
        }
        std::shared_ptr<arrow::Array> values = valuesConclusion.DetachResult();
        if (header.GetColumnStats().GetColumnRecordsCount(localIndex) < GetRecordsCount() && values->null_count() == 0) {
            // Some rows have no value for this key: the dictionary itself carries no null variant, add one.
            auto nullValue = NArrow::TStatusValidator::GetValid(arrow::MakeArrayOfNull(values->type(), 1));
            values = NArrow::TStatusValidator::GetValid(arrow::Concatenate({ values, nullValue }));
        }
        if (values->length() > Max<ui32>()) {
            return TConclusionStatus::Fail("SubColumns dictionary values count exceeds uint32");
        }
        const ui32 dictLen = values->length();
        NArrow::NAccessor::TPartialColumnsData columnsData;
        columnsData.AddColumn(localIndex, std::make_shared<NArrow::NAccessor::TTrivialArray>(values));
        // `header` is a reference into the old PartialArray: copy it before the old array is released.
        const NArrow::NAccessor::NSubColumns::TSubColumnsHeader headerCopy = header;
        const auto settings = PartialArray->GetSettings();
        PartialArray = std::make_shared<NArrow::NAccessor::TSubColumnsPartialArray>(
            headerCopy, std::move(columnsData), std::nullopt, ChunkExternalInfo.GetColumnType(), dictLen, settings);
        return TConclusionStatus::Success();
    }

    TConclusion<bool> Finish(const IDataSource& source) {
        YDB_LOG_ENSURE(PartialArray && !HasPendingHeaders() && !OthersReadData && !OthersBlobs);
        if (Chunks.size() == 1 && Chunks.begin()->second.GetDictionaryOnly()) {
            YDB_LOG_ENSURE(!BodyFilter && !PartialArray->HasOthers());
            const auto status = FinishDictionaryOnly(Chunks.begin()->second, source);
            if (status.IsFail()) {
                return status;
            }
            return true;
        }
        YDB_LOG_ENSURE(Chunks.empty());
        return false;
    }

    std::optional<ui32> GetDictionaryPrefixSize(const ui32 colIndex) const {
        const auto additionalData = GetDictionaryAdditionalData(colIndex);
        const auto* dictData = dynamic_cast<const NArrow::NAccessor::TDictionaryAccessorData*>(additionalData.get());
        if (!dictData || !dictData->DictionaryBlobSize) {
            return std::nullopt;
        }
        return dictData->DictionaryBlobSize;
    }

    bool HasPartialArray() const {
        return !!PartialArray;
    }

    std::optional<bool> CanRestoreDictionaryOnly(
        const TString& subColumnName, const NArrow::NAccessor::NSubColumns::TParsedJsonPath& parsedPath) const {
        if (!PartialArray) {
            return std::nullopt;
        }
        if (PartialArray->HasSubColumnData(subColumnName)) {
            return false;
        }
        const auto path = ResolvePath(PartialArray, parsedPath);
        if (!path || !path->IsColumn) {
            return false;
        }
        const auto body = GetReadRange(path->Index, true, true);
        if (!body) {
            return std::nullopt;
        }
        const auto prefix = GetDictionaryPrefixSize(path->Index);
        return prefix && *prefix <= body->Size;
    }

    void InitReading(const std::shared_ptr<IBlobsReadingAction>& reading, const std::vector<TString>& subColumns,
        const std::vector<NArrow::NAccessor::NSubColumns::TParsedJsonPath>& parsedPaths, const bool dictionaryOnly) {
        YDB_LOG_ENSURE(PartialArray && !HasPendingHeaders());
        ReadingInitialized = true;
        if (PlanningFilter && PlanningFilter->IsTotalDenyFilter()) {
            return;
        }
        const auto planningArray = GetPlanningArray();
        for (ui32 i = 0; i < subColumns.size(); ++i) {
            if (planningArray->HasSubColumnData(subColumns[i])) {
                continue;
            }
            const auto path = ResolvePath(planningArray, parsedPaths[i]);
            if (path && path->IsColumn) {
                const ui32 index = path->Index;
                if (Chunks.contains(index)) {
                    continue;
                }
                const auto body = GetReadRange(index, true, dictionaryOnly);
                YDB_LOG_ENSURE(body);
                auto prefix = dictionaryOnly ? GetDictionaryPrefixSize(index) : std::nullopt;
                if (prefix && *prefix > body->Size) {
                    prefix.reset();
                }
                const auto range = FullChunkRange.BuildSubset(body->Offset, prefix.value_or(body->Size));
                reading->AddRange(range);
                AddFetchData(range, index, prefix.has_value());
            } else if (path && !PartialArray->HasOthers() && !OthersReadData && !OthersBlobs) {
                const auto body = GetReadRange(0, false, false);
                YDB_LOG_ENSURE(body);
                OthersReadData = FullChunkRange.BuildSubset(body->Offset, body->Size);
                reading->AddRange(*OthersReadData);
            }
        }
    }

    const std::shared_ptr<NArrow::NAccessor::TSubColumnsPartialArray>& GetPartialArray() const {
        YDB_LOG_ENSURE(PartialArray);
        return PartialArray;
    }

    TConclusionStatus InitPartialReader(const TString& blob) {
        YDB_LOG_ENSURE(HeaderRange && !PartialArray);
        HeaderRange.reset();
        auto result = NArrow::NAccessor::NSubColumns::TConstructor::BuildPartialReader(blob, ChunkExternalInfo, Settings);
        if (result.IsFail()) {
            return result;
        }
        PartialArray = result.DetachResult();
        return TConclusionStatus::Success();
    }

    void InitPartialReader(const std::shared_ptr<NArrow::NAccessor::IChunkedArray>& accessor) {
        YDB_LOG_ENSURE(!HasPendingHeaders() && !PartialArray && accessor);
        YDB_LOG_ENSURE(accessor->GetType() == NArrow::NAccessor::IChunkedArray::EType::SubColumnsPartialArray, {"type", accessor->GetType()});
        PartialArray = std::static_pointer_cast<NArrow::NAccessor::TSubColumnsPartialArray>(accessor);
    }

    TColumnChunkRestoreInfo(const TBlobRange& fullChunkRange, const NArrow::NAccessor::TChunkConstructionData& chunkExternalInfo,
        const NArrow::NAccessor::NSubColumns::TSettings& settings)
        : ChunkExternalInfo(chunkExternalInfo)
        , Settings(settings)
        , FullChunkRange(fullChunkRange)
    {
    }

    static TColumnChunkRestoreInfo BuildEmpty(
        const NArrow::NAccessor::TChunkConstructionData& chunkExternalInfo, const NArrow::NAccessor::NSubColumns::TSettings& settings) {
        TColumnChunkRestoreInfo result(TBlobRange(), chunkExternalInfo, settings);
        result.PartialArray = NArrow::NAccessor::TSubColumnsPartialArray::BuildEmpty(
            chunkExternalInfo.GetColumnType(), chunkExternalInfo.GetRecordsCount(), settings);
        return result;
    }

    const THashMap<ui32, TSubColumnChunkRestoreInfo>& GetChunks() const {
        return Chunks;
    }

    THashMap<ui32, TSubColumnChunkRestoreInfo>& MutableChunks() {
        return Chunks;
    }

    void AddFetchData(const TBlobRange& subRange, const ui32 colIndex, const bool dictionaryOnly = false) {
        YDB_LOG_ENSURE(Chunks.try_emplace(colIndex, subRange, colIndex, dictionaryOnly).second);
    }
};

class TSubColumnsReadPlanner {
private:
    bool DictionaryOnly;
    bool BodyReadingStarted = false;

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

    static const NArrow::NAccessor::NSubColumns::TSettings& GetSettings(const NArrow::NAccessor::TConstructorContainer& accessor) {
        const auto* subColumnsAccessor = dynamic_cast<const NArrow::NAccessor::NSubColumns::TConstructor*>(accessor.GetObjectPtr().get());
        YDB_LOG_ENSURE(subColumnsAccessor);
        return subColumnsAccessor->GetSettings();
    }

    virtual TConclusionStatus DoOnDataCollected(TFetchingResultContext& context) override {
        if (ReadError) {
            return TConclusionStatus::Fail(*ReadError);
        }
        const bool usedDictionaryOnly = ReadPlanner.IsDictionaryOnly();
        YDB_LOG_ENSURE(NeedToAddResource || !usedDictionaryOnly);
        NArrow::NAccessor::TCompositeChunkedArray::TBuilder compositeBuilder(ChunkExternalInfo.GetColumnType());
        for (auto& chunk : ColumnChunks) {
            const auto conclusion = chunk.Finish(context.GetSource());
            if (conclusion.IsFail()) {
                return conclusion;
            }
            YDB_LOG_ENSURE(*conclusion == (usedDictionaryOnly && chunk.GetFullChunkRange().GetSize()), { "entity", GetEntityId() });
            if (NeedToAddResource || chunk.GetFullChunkRange().GetSize()) {
                compositeBuilder.AddChunk(chunk.GetPartialArray());
            }
        }
        if (NeedToAddResource) {
            context.GetAccessors().AddVerified(GetEntityId(), compositeBuilder.Finish(), true);
        } else {
            context.GetAccessors().Upsert(GetEntityId(), compositeBuilder.Finish(), false);
        }
        if (usedDictionaryOnly) {
            const auto& filter = context.GetAccessors().GetFilter();
            YDB_LOG_ENSURE(NCommon::IsDictionaryOnlyFetchCompatible(filter), { "filter", filter.DebugString() });
            context.GetSource().MutableStageData().MarkDictionaryOnlyFetch(GetEntityId());
            context.GetSource().GetContext()->GetCommonContext()->GetCounters().OnDictionaryOnlyOptimization();
        }
        return TConclusionStatus::Success();
    }

    virtual void DoOnDataReceived(TReadActionsCollection& nextRead, NBlobOperations::NRead::TCompositeReadBlobs& blobs) override {
        if (ReadError) {
            return;
        }
        YDB_LOG_ENSURE(ColumnChunks.size());
        YDB_LOG_ENSURE(!!StorageId);
        TBlobsAction blobsAction(StoragesManager, NBlobOperations::EConsumer::SCAN);
        auto reading = blobsAction.GetReading(*StorageId);
        reading->SetIsBackgroundProcess(false);
        ui32 chunkIndex = 0;
        for (auto&& i : ColumnChunks) {
            if (i.HasPendingPayloadHeaders()) {
                const auto headerStart = TInstant::Now();
                auto result = i.ReadPayloadHeaders(reading, *StorageId, blobs);
                if (result.IsFail()) {
                    if (!ReadError) {
                        ReadError = result.GetErrorMessage();
                    }
                } else {
                    const auto headerDuration = TInstant::Now() - headerStart;
                    const auto columnLoader = SourceSchema->GetColumnLoaderVerified(GetEntityId());
                    const TString columnName = columnLoader->GetField() ? TString(columnLoader->GetField()->name()) : TString("unknown");
                    const ui64 blobBytes = *result;
                    LWTRACK(SubColumnsHeaderRead, Source.GetDataSourceOrbit(), Source.GetRawPathId(), Source.GetTabletId(), Source.GetTxId(),
                        Source.GetSourceId(), GetEntityId(), columnName, headerDuration, chunkIndex, blobBytes, blobBytes);
                    Source.AddBytesRead(blobBytes);
                }
            } else if (!!i.GetHeaderRange()) {
                const auto headerStart = TInstant::Now();
                const TString readBlob = blobs.ExtractVerified(*StorageId, *i.GetHeaderRange());
                const TString blob = i.GetSavedBlob() ? (i.GetSavedBlob() + readBlob) : readBlob;
                const auto fullHeader = NArrow::NAccessor::NSubColumns::TConstructor::GetFullHeaderSize(blob);
                if (!fullHeader.IsFail() && *fullHeader <= blob.size()) {
                    i.SetSavedBlob(Default<TString>());
                    auto conclusion = i.InitPartialReader(blob);
                    if (conclusion.IsFail()) {
                        if (!ReadError) {
                            ReadError = conclusion.GetErrorMessage();
                        }
                        ++chunkIndex;
                        continue;
                    }
                    const auto headerDuration = TInstant::Now() - headerStart;
                    auto columnLoader = SourceSchema->GetColumnLoaderVerified(GetEntityId());
                    TString columnName = columnLoader->GetField() ? TString(columnLoader->GetField()->name()) : TString("unknown");
                    const ui64 blobBytes = blob.size();
                    const ui64 rawBytes = i.GetPartialArray()->GetHeader().GetHeaderSize();
                    LWTRACK(SubColumnsHeaderRead, Source.GetDataSourceOrbit(), Source.GetRawPathId(), Source.GetTabletId(), Source.GetTxId(),
                        Source.GetSourceId(), GetEntityId(), columnName, headerDuration, chunkIndex, blobBytes, rawBytes);
                    Source.AddBytesRead(blobBytes);
                } else {
                    i.SetSavedBlob(blob);
                    ui32 size = 0;
                    if (fullHeader.IsFail()) {
                        size = NArrow::NAccessor::NSubColumns::TConstructor::GetHeaderSize(blob).DetachResult();
                    } else {
                        size = *fullHeader;
                    }
                    YDB_LOG_ENSURE(blob.size() < size,
                        {"blob", blob.size()},
                        {"size", size});
                    const TBlobRange headerRange = i.GetFullChunkRange().BuildSubset(blob.size(), size - blob.size());
                    reading->AddRange(headerRange);
                    i.SetHeaderRange(headerRange);
                }
            } else {
                if (!!i.GetOthersReadData()) {
                    const auto dataStart = TInstant::Now();
                    i.SetOthersBlob(blobs.ExtractVerified(*StorageId, *i.GetOthersReadData()));
                    const auto dataDuration = TInstant::Now() - dataStart;
                    auto columnLoader = SourceSchema->GetColumnLoaderVerified(GetEntityId());
                    TString columnName = columnLoader->GetField() ? TString(columnLoader->GetField()->name()) : TString("unknown");
                    const ui64 blobBytes = i.GetOthersBlobs()->size();
                    const ui64 rawBytes = i.GetPartialArray()->GetHeader().GetOthersSize();
                    LWTRACK(SubColumnsDataRead, Source.GetDataSourceOrbit(), Source.GetRawPathId(), Source.GetTabletId(), Source.GetTxId(),
                        Source.GetSourceId(), GetEntityId(), columnName, dataDuration, "others", chunkIndex, blobBytes, rawBytes);
                    Source.AddBytesRead(blobBytes);
                }
                for (auto&& [columnIndex, chunkData] : i.MutableChunks()) {
                    if (!!chunkData.GetBlobRangeOptional()) {
                        const auto dataStart = TInstant::Now();
                        chunkData.SetBlobData(blobs.ExtractVerified(*StorageId, *chunkData.GetBlobRangeOptional()));
                        const auto dataDuration = TInstant::Now() - dataStart;
                        auto columnLoader = SourceSchema->GetColumnLoaderVerified(GetEntityId());
                        TString columnName = columnLoader->GetField() ? TString(columnLoader->GetField()->name()) : TString("unknown");
                        const ui64 blobBytes = chunkData.GetBlobDataVerified().size();
                        const ui64 rawBytes = i.GetColumnRawBytes(columnIndex);
                        LWTRACK(SubColumnsDataRead, Source.GetDataSourceOrbit(), Source.GetRawPathId(), Source.GetTabletId(), Source.GetTxId(),
                            Source.GetSourceId(), GetEntityId(), columnName, dataDuration, i.GetColumnName(columnIndex), chunkIndex, blobBytes,
                            rawBytes);
                        Source.AddBytesRead(blobBytes);
                    }
                }
            }
            ++chunkIndex;
        }
        if (ReadError) {
            return;
        }
        for (auto& chunk : ColumnChunks) {
            if (!ReadPlanner.IsDictionaryOnly() && chunk.HasPartialArray()) {
                const auto result = chunk.RestoreBodies(
                    chunk.GetBodyFilter(), *Source.GetContext()->GetCommonContext()->GetCounters().GetSubColumns(), Source.IsSourceInMemory());
                if (result.IsFail()) {
                    ReadError = result.GetErrorMessage();
                    return;
                }
            }
        }
        ReadPlanner.InitNextReading(ColumnChunks, reading, SubColumns, ParsedPaths);
        nextRead.Add(reading);
    }

    virtual void DoStart(TReadActionsCollection& nextRead, TFetchingResultContext& context) override {
        auto& source = context.GetSource();
        auto columnChunks = source.GetPortionAccessor().GetColumnChunksPointers(GetEntityId());
        YDB_LOG_ENSURE(columnChunks.size());
        StorageId = source.GetColumnStorageId(GetEntityId());
        TBlobsAction blobsAction(StoragesManager, NBlobOperations::EConsumer::SCAN);
        auto reading = blobsAction.GetReading(*StorageId);
        reading->SetIsBackgroundProcess(false);
        auto filterPtr = context.GetAppliedFilter();
        const NArrow::TColumnFilter& cFilter = filterPtr ? *filterPtr : NArrow::TColumnFilter::BuildAllowFilter();
        auto itFilter = cFilter.GetBegin(false, context.GetRecordsCount());
        bool itFinished = false;

        auto accessor = context.GetAccessors().GetAccessorOptional(GetEntityId());
        NeedToAddResource = !accessor;
        if (!NeedToAddResource || SubColumns.size() != 1 || !NCommon::IsDictionaryOnlyFetchCompatible(cFilter)) {
            // Existing (row-aligned) accessor or several keys of the column: dictionary values cannot replace rows.
            ReadPlanner.DisableDictionaryOnly();
        }
        std::vector<std::shared_ptr<NArrow::NAccessor::IChunkedArray>> chunks;
        if (!NeedToAddResource) {
            if (accessor->GetType() == NArrow::NAccessor::IChunkedArray::EType::CompositeChunkedArray) {
                auto composite = std::static_pointer_cast<NArrow::NAccessor::TCompositeChunkedArray>(accessor);
                chunks = composite->GetChunks();
            } else {
                chunks.emplace_back(accessor);
            }
        }
        ui32 resChunkIdx = 0;
        ui32 recordOffset = 0;
        for (ui32 chunkIdx = 0; chunkIdx < columnChunks.size(); ++chunkIdx) {
            auto& meta = columnChunks[chunkIdx]->GetMeta();
            YDB_LOG_ENSURE(!itFinished);
            if (!itFilter.IsBatchForSkip(meta.GetRecordsCount())) {
                const TBlobRange range = source.RestoreBlobRange(columnChunks[chunkIdx]->BlobRange);
                ColumnChunks.emplace_back(range,
                    ChunkExternalInfo.GetSubset(meta.GetRecordsCount()).WithAdditionalAccessorData(meta.GetAdditionalAccessorData()), Settings);
                if (!NeedToAddResource) {
                    YDB_LOG_ENSURE(resChunkIdx < chunks.size(),
                        {"chunks", chunks.size()},
                        {"meta", columnChunks.size()},
                        {"need", NeedToAddResource});
                    ColumnChunks.back().InitPartialReader(chunks[resChunkIdx]);
                    if (const auto& appliedFilter = context.GetAccessors().GetAppliedFilter()) {
                        ColumnChunks.back().SetBodyFilter(
                            std::make_shared<NArrow::TColumnFilter>(appliedFilter->Slice(recordOffset, meta.GetRecordsCount())));
                    }
                    ++resChunkIdx;
                } else {
                    if (const auto& appliedFilter = context.GetAccessors().GetAppliedFilter()) {
                        ColumnChunks.back().SetPlanningFilter(
                            std::make_shared<NArrow::TColumnFilter>(appliedFilter->Slice(recordOffset, meta.GetRecordsCount())));
                    }
                }
                const auto result = ColumnChunks.back().InitMetadataReader();
                if (result.IsFail()) {
                    ReadError = result.GetErrorMessage();
                    return;
                }
            } else {
                ColumnChunks.emplace_back(TColumnChunkRestoreInfo::BuildEmpty(ChunkExternalInfo.GetSubset(meta.GetRecordsCount()), Settings));
            }
            recordOffset += meta.GetRecordsCount();
            itFinished = !itFilter.Next(meta.GetRecordsCount());
        }
        YDB_LOG_ENSURE(NeedToAddResource || (resChunkIdx == chunks.size()));
        YDB_LOG_ENSURE(itFinished,
            {"filter", itFilter.DebugString()},
            {"count", context.GetRecordsCount()});
        ReadPlanner.InitNextReading(ColumnChunks, reading, SubColumns, ParsedPaths);
        for (auto&& i : blobsAction.GetReadingActions()) {
            nextRead.Add(i);
        }
    }

public:
    TSubColumnsFetchLogic(const ui32 columnId, IDataSource& source, const std::shared_ptr<ISnapshotSchema>& sourceSchema,
        const ui32 recordsCount, const std::vector<TString>& subColumns, const bool dictionaryOnly = false)
        : TBase(columnId, source.GetContext()->GetCommonContext()->GetStoragesManager())
        , ChunkExternalInfo(sourceSchema->GetColumnLoaderVerified(GetEntityId())->BuildAccessorContext(recordsCount))
        , Settings(GetSettings(sourceSchema->GetColumnLoaderVerified(GetEntityId())->GetAccessorConstructor()))
        , SubColumns(subColumns)
        , Source(source)
        , SourceSchema(sourceSchema)
        , ReadPlanner(dictionaryOnly)
    {
        JsonPaths.reserve(SubColumns.size());
        ParsedPaths.reserve(SubColumns.size());
        for (const auto& subColumn : SubColumns) {
            JsonPaths.emplace_back(NArrow::NAccessor::NSubColumns::ToJsonPath(subColumn));
        }
        for (const auto& jsonPath : JsonPaths) {
            auto parsedPath = NArrow::NAccessor::NSubColumns::ParseJsonPathAsSubcolumn(jsonPath);
            YDB_LOG_ENSURE(parsedPath.IsSuccess(),
                {"path", jsonPath},
                {"error", parsedPath.GetErrorMessage()});
            ParsedPaths.emplace_back(parsedPath.DetachResult());
        }
        const auto loader = sourceSchema->GetColumnLoaderVerified(GetEntityId());
        YDB_LOG_ENSURE(loader->GetAccessorConstructor()->GetType() == NArrow::NAccessor::IChunkedArray::EType::SubColumnsArray,
            {"type", loader->GetAccessorConstructor()->GetType()});
    }

    TSubColumnsFetchLogic(const ui32 columnId, IDataSource& source, const std::vector<TString>& subColumns, const bool dictionaryOnly = false)
        : TSubColumnsFetchLogic(columnId, source, source.GetSourceSchema(), source.GetRecordsCount(), subColumns, dictionaryOnly)
    {
    }
};

}   // namespace NKikimr::NOlap::NReader::NCommon
