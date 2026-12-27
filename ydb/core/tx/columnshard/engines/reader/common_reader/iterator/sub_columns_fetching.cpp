#include "sub_columns_fetching.h"

#include <ydb/core/base/appdata.h>

#include <util/system/byteorder.h>
#include <util/system/unaligned_mem.h>

namespace NKikimr::NOlap::NReader::NCommon {

namespace NSubColumns = NArrow::NAccessor::NSubColumns;

TSubColumnChunkRestoreInfo::TSubColumnChunkRestoreInfo(const TBlobRange& range, const ui32 columnIdx, const bool dictionaryOnly)
    : BlobRange(range)
    , ColumnIdx(columnIdx)
    , DictionaryOnly(dictionaryOnly)
{
}

const std::optional<TBlobRange>& TSubColumnChunkRestoreInfo::GetBlobRangeOptional() const {
    return BlobRange;
}

TString TSubColumnChunkRestoreInfo::GetBlobDataVerified() const {
    YDB_LOG_ENSURE(BlobData);
    return *BlobData;
}

void TSubColumnChunkRestoreInfo::SetBlobData(const TString& data) {
    YDB_LOG_ENSURE(BlobRange && !BlobData);
    BlobRange.reset();
    BlobData = data;
}

TColumnChunkRestoreInfo::TColumnChunkRestoreInfo(
    const TBlobRange& fullChunkRange, const NArrow::NAccessor::TChunkConstructionData& chunkExternalInfo, const NSubColumns::TSettings& settings)
    : ChunkExternalInfo(chunkExternalInfo)
    , Settings(settings)
    , FullChunkRange(fullChunkRange)
{
}

TColumnChunkRestoreInfo TColumnChunkRestoreInfo::BuildEmpty(
    const NArrow::NAccessor::TChunkConstructionData& chunkExternalInfo, const NSubColumns::TSettings& settings) {
    TColumnChunkRestoreInfo result(TBlobRange(), chunkExternalInfo, settings);
    result.PartialArray =
        NArrow::NAccessor::TSubColumnsPartialArray::BuildEmpty(chunkExternalInfo.GetColumnType(), chunkExternalInfo.GetRecordsCount(), settings);
    return result;
}

TConclusionStatus TColumnChunkRestoreInfo::InitMetadataReader() {
    YDB_LOG_ENSURE(!PartialArray);
    auto metadata = std::dynamic_pointer_cast<const NArrow::NAccessor::TSubColumnsAccessorData>(ChunkExternalInfo.GetAdditionalAccessorData());
    if (!metadata) {
        return TConclusionStatus::Success();
    }
    auto layout = NSubColumns::NV2::TReadLayout::Build(std::move(metadata), FullChunkRange.GetSize());
    if (layout.IsFail()) {
        return layout;
    }
    PartialArray = std::make_shared<NArrow::NAccessor::TSubColumnsPartialArray>(
        NSubColumns::TSubColumnsHeader::BuildFromV2(layout.DetachResult()), GetRecordsCount(), ChunkExternalInfo.GetColumnType(), Settings);
    return TConclusionStatus::Success();
}

void TColumnChunkRestoreInfo::InitHeaderReading(const std::shared_ptr<IBlobsReadingAction>& reading, const std::vector<TString>& subColumns,
    const std::vector<NSubColumns::TParsedJsonPath>& parsedPaths, const bool dictionaryOnly) {
    if (HasPendingHeaders()) {
        return;
    }
    if (!PartialArray) {
        HeaderRange = FullChunkRange.BuildSubset(0, std::min<ui32>(FullChunkRange.GetSize(), GetHeaderPrefetchBytes()));
        reading->AddRange(*HeaderRange);
        return;
    }
    const auto& header = PartialArray->GetHeader();
    if (!header.IsSubColumnsV2() || (!subColumns.empty() && !dictionaryOnly)) {
        return;
    }
    auto addHeader = [&](const bool isColumn, const ui32 index, const NSubColumns::TReadRange& range) {
        const auto readRange = FullChunkRange.BuildSubset(range.GetOffset(), sizeof(ui32));
        PayloadHeaders.emplace(std::make_pair(isColumn, index), TPayloadHeaderRead{ { range.GetOffset(), range.GetSize() }, readRange, {} });
        reading->AddRange(readRange);
    };
    if (subColumns.empty()) {
        for (ui32 i = 0; i < header.GetColumnsCount(); ++i) {
            if (!header.IsColumnHeaderLoaded(i)) {
                addHeader(true, i, header.GetColumnReadRange(i));
            }
        }
        if (header.HasOthers() && !header.IsOthersHeaderLoaded()) {
            addHeader(false, 0, header.GetOthersReadRange());
        }
    } else {
        YDB_LOG_ENSURE(parsedPaths.size() == 1);
        auto path = PartialArray->ResolvePath(parsedPaths.front());
        YDB_LOG_ENSURE(path.IsSuccess(), { "error", path.GetErrorMessage() });
        if (path.GetResult() && path.GetResult()->IsColumn) {
            const ui32 index = path.GetResult()->Path.ColumnIndex;
            if (!header.IsColumnHeaderLoaded(index)) {
                addHeader(true, index, header.GetColumnReadRange(index));
            }
        }
    }
}

TConclusion<ui64> TColumnChunkRestoreInfo::ReadPayloadHeaders(
    const std::shared_ptr<IBlobsReadingAction>& reading, const TString& storageId, NBlobOperations::NRead::TCompositeReadBlobs& blobs) {
    ui64 bytesRead = 0;
    std::optional<TString> error;
    for (auto& [_, state] : PayloadHeaders) {
        const auto data = blobs.ExtractVerified(storageId, state.ReadRange);
        bytesRead += data.size();
        if (data.size() != state.ReadRange.GetSize()) {
            error = "SubColumns V2 payload header read is truncated";
        }
        state.Prefix += data;
    }
    if (error) {
        return TConclusionStatus::Fail(*error);
    }
    for (const auto& [_, state] : PayloadHeaders) {
        if (state.Prefix.size() < sizeof(ui32)) {
            return TConclusionStatus::Fail("SubColumns V2 payload size prefix is truncated");
        }
        const ui32 protoSize = LittleToHost(ReadUnaligned<ui32>(state.Prefix.data()));
        if (protoSize > static_cast<ui32>(Max<int>()) || sizeof(ui32) + ui64(protoSize) >= state.PayloadRange.Size) {
            return TConclusionStatus::Fail("SubColumns V2 payload header exceeds its range");
        }
    }
    for (auto it = PayloadHeaders.begin(); it != PayloadHeaders.end();) {
        auto& state = it->second;
        const ui32 headerSize = sizeof(ui32) + LittleToHost(ReadUnaligned<ui32>(state.Prefix.data()));
        if (state.Prefix.size() < headerSize) {
            state.ReadRange = FullChunkRange.BuildSubset(state.PayloadRange.Offset + state.Prefix.size(), headerSize - state.Prefix.size());
            reading->AddRange(state.ReadRange);
            ++it;
        } else {
            auto& header = PartialArray->MutableHeader();
            const auto status = it->first.first ? header.InitColumnHeader(it->first.second, state.Prefix, GetRecordsCount())
                                                : header.InitOthersHeader(state.Prefix, GetRecordsCount());
            if (status.IsFail()) {
                return status;
            }
            it = PayloadHeaders.erase(it);
        }
    }
    return bytesRead;
}

bool TColumnChunkRestoreInfo::HasPendingHeaders() const {
    return HeaderRange || !PayloadHeaders.empty();
}

bool TColumnChunkRestoreInfo::HasPendingPayloadHeaders() const {
    return !PayloadHeaders.empty();
}

void TColumnChunkRestoreInfo::SetBodyFilter(std::shared_ptr<NArrow::TColumnFilter> filter) {
    BodyFilter = std::move(filter);
}

void TColumnChunkRestoreInfo::SetPlanningFilter(std::shared_ptr<NArrow::TColumnFilter> filter) {
    PlanningFilter = std::move(filter);
}

std::shared_ptr<NArrow::NAccessor::TSubColumnsPartialArray> TColumnChunkRestoreInfo::GetPlanningArray() const {
    if (PlanningFilter && !PlanningFilter->IsTotalAllowFilter()) {
        return std::static_pointer_cast<NArrow::NAccessor::TSubColumnsPartialArray>(PlanningFilter->Apply(PartialArray));
    }
    return PartialArray;
}

void TColumnChunkRestoreInfo::SetOthersBlob(const TString& blob) {
    YDB_LOG_ENSURE(OthersReadData);
    OthersReadData.reset();
    OthersBlobs = blob;
}

ui32 TColumnChunkRestoreInfo::GetRecordsCount() const {
    return ChunkExternalInfo.GetRecordsCount();
}

TConclusionStatus TColumnChunkRestoreInfo::RestoreBodies(
    const std::shared_ptr<NArrow::TColumnFilter>& applyFilter, const NColumnShard::TSubColumnCounters& counters, const bool deserialize) {
    YDB_LOG_ENSURE(PartialArray);
    if (Chunks.size() == 1 && Chunks.begin()->second.GetDictionaryOnly()) {
        return TConclusionStatus::Success();
    }
    const bool hasBodies = OthersBlobs || !Chunks.empty();
    if (hasBodies) {
        if (applyFilter) {
            if (const auto count = applyFilter->GetRecordsCount(); count && *count != GetRecordsCount()) {
                return TConclusionStatus::Fail("SubColumns body filter does not match chunk rows count");
            }
        }
        const ui32 resultRecordsCount = applyFilter ? applyFilter->GetFilteredCount().value_or(GetRecordsCount()) : GetRecordsCount();
        if (resultRecordsCount != PartialArray->GetRecordsCount()) {
            return TConclusionStatus::Fail("SubColumns body filter does not match accessor rows count");
        }
    }
    if (OthersBlobs) {
        counters.GetOtherCounters().OnRead(OthersBlobs->size());
        const auto status = PartialArray->InitOthers(*OthersBlobs, ChunkExternalInfo, applyFilter, !!applyFilter || deserialize);
        if (status.IsFail()) {
            return status;
        }
        OthersBlobs.reset();
    }
    auto& header = PartialArray->MutableHeader();
    for (const auto& [index, chunk] : Chunks) {
        YDB_LOG_ENSURE(!chunk.GetDictionaryOnly());
        const auto body = chunk.GetBlobDataVerified();
        counters.GetColumnCounters().OnRead(body.size());
        auto decoded = header.ReadColumn(index, body, ChunkExternalInfo, PartialArray->GetSettings().GetEncodingParams(), deserialize);
        if (decoded.IsFail()) {
            return decoded;
        }
        auto array = decoded.DetachResult();
        PartialArray->AddColumn(index, applyFilter ? applyFilter->Apply(array) : array);
    }
    Chunks.clear();
    if (hasBodies) {
        ReadingInitialized = false;
    }
    return TConclusionStatus::Success();
}

TConclusionStatus TColumnChunkRestoreInfo::FinishDictionaryOnly(const TSubColumnChunkRestoreInfo& chunk, const IDataSource& source) {
    const auto& header = PartialArray->GetHeader();
    const ui32 colIdx = chunk.GetColumnIdx();
    const TString subColumnName = header.GetColumnName(colIdx);
    const auto constructor = header.GetAccessorConstructor(colIdx, PartialArray->GetSettings().GetEncodingParams());
    const auto field = header.GetField(colIdx);
    auto additionalData = header.GetColumnAdditionalData(colIdx);
    const NArrow::NAccessor::TChunkConstructionData info =
        NArrow::NAccessor::TChunkConstructionData(GetRecordsCount(), nullptr, field->type(), ChunkExternalInfo.GetDefaultSerializer())
            .WithAdditionalAccessorData(additionalData);
    const TString& blob = chunk.GetBlobDataVerified();
    source.GetContext()->GetCommonContext()->GetCounters().GetSubColumns()->GetColumnCounters().OnRead(blob.size());
    auto valuesConclusion = NArrow::NAccessor::NSubColumns::BuildDictionaryOnlyValues(constructor, blob, info);
    if (valuesConclusion.IsFail()) {
        return TConclusionStatus::Fail(
            TStringBuilder() << "sub column '" << subColumnName << "' dictionary-only restore failed: " << valuesConclusion.GetErrorMessage());
    }
    if (!valuesConclusion.GetResult()) {
        return TConclusionStatus::Fail(TStringBuilder() << "sub column '" << subColumnName << "' is not dictionary encoded");
    }
    std::shared_ptr<arrow::Array> values = valuesConclusion.DetachResult();
    if (header.GetColumnRecordsCount(colIdx) < GetRecordsCount() && values->null_count() == 0) {
        // Some rows have no value for this key: the dictionary itself carries no null variant, add one.
        auto nullValue = NArrow::TStatusValidator::GetValid(arrow::MakeArrayOfNull(values->type(), 1));
        values = NArrow::TStatusValidator::GetValid(arrow::Concatenate({ values, nullValue }));
    }
    if (values->length() > Max<ui32>()) {
        return TConclusionStatus::Fail("SubColumns dictionary values count exceeds uint32");
    }
    const ui32 dictLen = values->length();
    NArrow::NAccessor::TPartialColumnsData columnsData;
    columnsData.AddColumn(colIdx, std::make_shared<NArrow::NAccessor::TTrivialArray>(values));
    // `header` is a reference into the old PartialArray: copy it before the old array is released.
    const NArrow::NAccessor::NSubColumns::TSubColumnsHeader headerCopy = header;
    const auto settings = PartialArray->GetSettings();
    PartialArray = std::make_shared<NArrow::NAccessor::TSubColumnsPartialArray>(
        headerCopy, std::move(columnsData), std::nullopt, ChunkExternalInfo.GetColumnType(), dictLen, settings);
    return TConclusionStatus::Success();
}

TConclusion<bool> TColumnChunkRestoreInfo::Finish(const std::shared_ptr<NArrow::TColumnFilter>& applyFilter, const IDataSource& source) {
    YDB_LOG_ENSURE(PartialArray && !HasPendingHeaders() && !OthersReadData);
    if (Chunks.size() == 1 && Chunks.begin()->second.GetDictionaryOnly()) {
        YDB_LOG_ENSURE(!applyFilter && !PartialArray->HasOthers());
        const auto status = FinishDictionaryOnly(Chunks.begin()->second, source);
        if (status.IsFail()) {
            return status;
        }
        return true;
    }
    const auto status =
        RestoreBodies(applyFilter, *source.GetContext()->GetCommonContext()->GetCounters().GetSubColumns(), source.IsSourceInMemory());
    if (status.IsFail()) {
        return status;
    }
    return false;
}

std::optional<ui32> TColumnChunkRestoreInfo::GetDictionaryPrefixSize(const ui32 colIndex) const {
    const auto& header = PartialArray->GetHeader();
    if (!header.IsColumnHeaderLoaded(colIndex) ||
        header.GetAccessorConstructor(colIndex, PartialArray->GetSettings().GetEncodingParams())->GetType() !=
            NArrow::NAccessor::IChunkedArray::EType::Dictionary) {
        return std::nullopt;
    }
    const auto additionalData = header.GetColumnAdditionalData(colIndex);
    const auto* dictData = dynamic_cast<const NArrow::NAccessor::TDictionaryAccessorData*>(additionalData.get());
    if (!dictData || !dictData->DictionaryBlobSize) {
        return std::nullopt;
    }
    return dictData->DictionaryBlobSize;
}

bool TColumnChunkRestoreInfo::HasPartialArray() const {
    return !!PartialArray;
}

std::optional<bool> TColumnChunkRestoreInfo::CanRestoreDictionaryOnly(
    const TString& subColumnName, const NSubColumns::TParsedJsonPath& parsedPath) const {
    if (!PartialArray) {
        return std::nullopt;
    }
    if (PartialArray->HasSubColumnData(subColumnName)) {
        return false;
    }
    const auto pathResult = PartialArray->ResolvePath(parsedPath);
    if (pathResult.IsFail() || !pathResult.GetResult() || !pathResult.GetResult()->IsColumn) {
        return false;
    }
    const ui32 index = pathResult.GetResult()->Path.ColumnIndex;
    const auto& header = PartialArray->GetHeader();
    if (!header.IsColumnHeaderLoaded(index)) {
        return std::nullopt;
    }
    const auto prefix = GetDictionaryPrefixSize(index);
    return prefix && *prefix <= header.GetColumnBodyReadRange(index).GetSize();
}

void TColumnChunkRestoreInfo::InitReading(const std::shared_ptr<IBlobsReadingAction>& reading, const std::vector<TString>& subColumns,
    const std::vector<NSubColumns::TParsedJsonPath>& parsedPaths, const bool dictionaryOnly) {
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
        auto pathResult = planningArray->ResolvePath(parsedPaths[i]);
        YDB_LOG_ENSURE(pathResult.IsSuccess(), {"subColumnName", subColumns[i]}, {"error", pathResult.GetErrorMessage()});
        const auto path = pathResult.DetachResult();
        if (path && path->IsColumn) {
            const ui32 index = path->Path.ColumnIndex;
            if (Chunks.contains(index)) {
                continue;
            }
            const auto body = dictionaryOnly ? PartialArray->GetHeader().GetColumnBodyReadRange(index) : PartialArray->GetColumnReadRange(index);
            auto prefix = dictionaryOnly ? GetDictionaryPrefixSize(index) : std::nullopt;
            if (prefix && *prefix > body.GetSize()) {
                prefix.reset();
            }
            const auto range = FullChunkRange.BuildSubset(body.GetOffset(), prefix.value_or(body.GetSize()));
            reading->AddRange(range);
            AddFetchData(range, index, prefix.has_value());
        } else if (path && !PartialArray->HasOthers() && !OthersReadData && !OthersBlobs) {
            const auto body = PartialArray->GetHeader().GetOthersReadRange();
            OthersReadData = FullChunkRange.BuildSubset(body.GetOffset(), body.GetSize());
            reading->AddRange(*OthersReadData);
        }
    }
}

const std::shared_ptr<NArrow::NAccessor::TSubColumnsPartialArray>& TColumnChunkRestoreInfo::GetPartialArray() const {
    YDB_LOG_ENSURE(PartialArray);
    return PartialArray;
}

TConclusionStatus TColumnChunkRestoreInfo::InitPartialReader(const TString& blob) {
    YDB_LOG_ENSURE(HeaderRange && !PartialArray);
    HeaderRange.reset();
    auto result = NSubColumns::TConstructor::BuildPartialReader(blob, ChunkExternalInfo, Settings);
    if (result.IsFail()) {
        return result;
    }
    PartialArray = result.DetachResult();
    return TConclusionStatus::Success();
}

void TColumnChunkRestoreInfo::InitPartialReader(const std::shared_ptr<NArrow::NAccessor::IChunkedArray>& accessor) {
    YDB_LOG_ENSURE(!HasPendingHeaders() && !PartialArray && accessor);
    YDB_LOG_ENSURE(accessor->GetType() == NArrow::NAccessor::IChunkedArray::EType::SubColumnsPartialArray, {"type", accessor->GetType()});
    PartialArray = std::static_pointer_cast<NArrow::NAccessor::TSubColumnsPartialArray>(accessor);
}

const THashMap<ui32, TSubColumnChunkRestoreInfo>& TColumnChunkRestoreInfo::GetChunks() const {
    return Chunks;
}

THashMap<ui32, TSubColumnChunkRestoreInfo>& TColumnChunkRestoreInfo::MutableChunks() {
    return Chunks;
}

void TColumnChunkRestoreInfo::AddFetchData(const TBlobRange& subRange, const ui32 colIndex, const bool dictionaryOnly) {
    YDB_LOG_ENSURE(Chunks.try_emplace(colIndex, subRange, colIndex, dictionaryOnly).second);
}

ui32 TColumnChunkRestoreInfo::GetHeaderPrefetchBytes() {
    ui32 result = 4096;
    if (HasAppData() && AppData()->ColumnShardConfig.HasSubColumnsHeaderPrefetchBytes()) {
        result = AppData()->ColumnShardConfig.GetSubColumnsHeaderPrefetchBytes();
    }
    YDB_LOG_ENSURE(result >= sizeof(ui32), {"subColumnsHeaderPrefetchBytes", result});
    return result;
}

TSubColumnsReadPlanner::TSubColumnsReadPlanner(const bool dictionaryOnly)
    : DictionaryOnly(dictionaryOnly)
{
}

void TSubColumnsReadPlanner::DisableDictionaryOnly() {
    YDB_LOG_ENSURE(!BodyReadingStarted);
    DictionaryOnly = false;
}

bool TSubColumnsReadPlanner::IsDictionaryOnly() const {
    return DictionaryOnly;
}

void TSubColumnsReadPlanner::InitNextReading(std::vector<TColumnChunkRestoreInfo>& chunks, const std::shared_ptr<IBlobsReadingAction>& reading,
    const std::vector<TString>& subColumns, const std::vector<NSubColumns::TParsedJsonPath>& parsedPaths) {
    YDB_LOG_ENSURE(subColumns.size() == parsedPaths.size());
    bool dictionaryReady = true;
    if (!BodyReadingStarted && DictionaryOnly) {
        bool anyRealChunk = false;
        if (subColumns.size() != 1) {
            DictionaryOnly = false;
        } else {
            for (const auto& chunk : chunks) {
                if (!chunk.GetFullChunkRange().GetSize()) {
                    continue;
                }
                anyRealChunk = true;
                const auto supported = chunk.CanRestoreDictionaryOnly(subColumns.front(), parsedPaths.front());
                dictionaryReady &= supported.has_value();
                if (supported && !*supported) {
                    DictionaryOnly = false;
                }
            }
        }
        DictionaryOnly &= anyRealChunk;
    }
    bool headersPending = false;
    bool payloadHeadersPending = false;
    for (auto& chunk : chunks) {
        if (chunk.GetFullChunkRange().GetSize()) {
            chunk.InitHeaderReading(reading, subColumns, parsedPaths, DictionaryOnly);
            headersPending |= chunk.HasPendingHeaders();
            payloadHeadersPending |= chunk.HasPendingPayloadHeaders();
        }
    }
    if (payloadHeadersPending || (DictionaryOnly && (!dictionaryReady || headersPending))) {
        return;
    }
    BodyReadingStarted = true;
    for (auto& chunk : chunks) {
        if (!chunk.GetReadingInitialized() && chunk.GetFullChunkRange().GetSize() && !chunk.HasPendingHeaders()) {
            chunk.InitReading(reading, subColumns, parsedPaths, DictionaryOnly);
        }
    }
}

const NArrow::NAccessor::NSubColumns::TSettings& TSubColumnsFetchLogic::GetSettings(const NArrow::NAccessor::TConstructorContainer& accessor) {
    const auto* subColumnsAccessor = dynamic_cast<const NArrow::NAccessor::NSubColumns::TConstructor*>(accessor.GetObjectPtr().get());
    YDB_LOG_ENSURE(subColumnsAccessor);
    return subColumnsAccessor->GetSettings();
}

TConclusionStatus TSubColumnsFetchLogic::DoOnDataCollected(TFetchingResultContext& context) {
    if (ReadError) {
        return TConclusionStatus::Fail(*ReadError);
    }
    if (NeedToAddResource) {
        NArrow::NAccessor::TCompositeChunkedArray::TBuilder compositeBuilder(ChunkExternalInfo.GetColumnType());
        // Mixed encodings across physical chunks of one sub-column cannot share a dictionary-only row space.
        // Either every restored chunk is dictionary-only, or none is (full row-aligned read).
        bool usedDictionaryOnly = ReadPlanner.IsDictionaryOnly();
        for (auto&& i : ColumnChunks) {
            auto conclusion = i.Finish(nullptr, context.GetSource());
            if (conclusion.IsFail()) {
                return conclusion;
            }
            if (!i.GetFullChunkRange().GetSize()) {
                YDB_LOG_ENSURE(!*conclusion,
                    {"entity", GetEntityId()});
            } else if (usedDictionaryOnly) {
                YDB_LOG_ENSURE(*conclusion,
                    {"entity", GetEntityId()});
            } else {
                YDB_LOG_ENSURE(!*conclusion,
                    {"entity", GetEntityId()});
            }
            compositeBuilder.AddChunk(i.GetPartialArray());
        }
        context.GetAccessors().AddVerified(GetEntityId(), compositeBuilder.Finish(), true);
        if (usedDictionaryOnly) {
            const NArrow::TColumnFilter& filter = context.GetAccessors().GetFilter();
            YDB_LOG_ENSURE(NCommon::IsDictionaryOnlyFetchCompatible(filter),
                {"filter", filter.DebugString()});
            context.GetSource().MutableStageData().MarkDictionaryOnlyFetch(GetEntityId());
            context.GetSource().GetContext()->GetCommonContext()->GetCounters().OnDictionaryOnlyOptimization();
        }
    } else {
        YDB_LOG_ENSURE(!ReadPlanner.IsDictionaryOnly());
        ui32 pos = 0;
        for (auto&& i : ColumnChunks) {
            const auto& appliedFilter = context.GetAccessors().GetAppliedFilter();
            TConclusion<bool> conclusion = false;
            if (appliedFilter) {
                conclusion =
                    i.Finish(std::make_shared<NArrow::TColumnFilter>(appliedFilter->Slice(pos, i.GetRecordsCount())), context.GetSource());
            } else {
                conclusion = i.Finish(nullptr, context.GetSource());
            }
            if (conclusion.IsFail()) {
                return conclusion;
            }
            YDB_LOG_ENSURE(!*conclusion);
            pos += i.GetRecordsCount();
        }
    }
    return TConclusionStatus::Success();
}

void TSubColumnsFetchLogic::DoOnDataReceived(TReadActionsCollection& nextRead, NBlobOperations::NRead::TCompositeReadBlobs& blobs) {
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
                    const ui64 rawBytes = i.GetPartialArray()->GetHeader().GetColumnRawBytes(columnIndex).value_or(0);
                    LWTRACK(SubColumnsDataRead, Source.GetDataSourceOrbit(), Source.GetRawPathId(), Source.GetTabletId(), Source.GetTxId(),
                        Source.GetSourceId(), GetEntityId(), columnName, dataDuration,
                        i.GetPartialArray()->GetHeader().GetColumnName(columnIndex), chunkIndex, blobBytes, rawBytes);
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

void TSubColumnsFetchLogic::DoStart(TReadActionsCollection& nextRead, TFetchingResultContext& context) {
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
                const auto result = ColumnChunks.back().InitMetadataReader();
                if (result.IsFail()) {
                    ReadError = result.GetErrorMessage();
                    return;
                }
                if (const auto& appliedFilter = context.GetAccessors().GetAppliedFilter()) {
                    ColumnChunks.back().SetPlanningFilter(
                        std::make_shared<NArrow::TColumnFilter>(appliedFilter->Slice(recordOffset, meta.GetRecordsCount())));
                }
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

TSubColumnsFetchLogic::TSubColumnsFetchLogic(const ui32 columnId, IDataSource& source, const std::shared_ptr<ISnapshotSchema>& sourceSchema,
    const ui32 recordsCount, const std::vector<TString>& subColumns, const bool dictionaryOnly)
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
        auto parsedPath = NArrow::NAccessor::NSubColumns::ParseJsonPath(jsonPath);
        YDB_LOG_ENSURE(parsedPath.IsSuccess(),
            {"path", jsonPath},
            {"error", parsedPath.GetErrorMessage()});
        ParsedPaths.emplace_back(parsedPath.DetachResult());
    }
    const auto loader = sourceSchema->GetColumnLoaderVerified(GetEntityId());
    YDB_LOG_ENSURE(loader->GetAccessorConstructor()->GetType() == NArrow::NAccessor::IChunkedArray::EType::SubColumnsArray,
        {"type", loader->GetAccessorConstructor()->GetType()});
}

TSubColumnsFetchLogic::TSubColumnsFetchLogic(
    const ui32 columnId, IDataSource& source, const std::vector<TString>& subColumns, const bool dictionaryOnly)
    : TSubColumnsFetchLogic(columnId, source, source.GetSourceSchema(), source.GetRecordsCount(), subColumns, dictionaryOnly)
{
}

}   // namespace NKikimr::NOlap::NReader::NCommon
