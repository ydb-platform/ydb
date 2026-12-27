#include "sub_columns_fetching.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/formats/arrow/accessor/composite_serial/accessor.h>

#include <util/system/byteorder.h>
#include <util/system/unaligned_mem.h>

namespace NKikimr::NOlap::NReader::NCommon {

namespace NSubColumns = NArrow::NAccessor::NSubColumns;

namespace {

using TPartialArray = NArrow::NAccessor::TSubColumnsPartialArray;
using IArray = NArrow::NAccessor::IChunkedArray;
namespace NV2 = NSubColumns::NV2;

struct TPathAddress {
    ui32 Index;
    bool IsColumn;
};

class TSubColumnsV2Array: public TPartialArray {
public:
    struct TState {
        std::shared_ptr<const NV2::TReadLayout> Layout;
        ui32 SourceRows;
        NArrow::TColumnFilter Selection = NArrow::TColumnFilter::BuildAllowFilter();
        std::map<ui32, NV2::TSubColumnPayloadHeader> Headers;
        THashMap<ui32, std::shared_ptr<IArray>> Columns;
        std::optional<NV2::TOthersPayloadHeader> OthersHeader;
        std::optional<NSubColumns::TOthersData> Others;
    };

private:
    struct TProjection {
        NSubColumns::TSubColumnsHeader Header;
        NArrow::NAccessor::TPartialColumnsData Columns;
    };

    TState State;

    static TProjection Project(const TState& state) {
        ui32 headerSize = 0;
        std::map<TStringBuf, ui32> sorted;
        for (const auto& [index, header] : state.Headers) {
            headerSize += header.GetBodyRange().Offset;
            sorted.emplace(*state.Layout->GetPathNames().KeyPaths[index], index);
        }
        auto stats = NSubColumns::TDictStats::MakeBuilder();
        NArrow::NAccessor::TPartialColumnsData columns;
        NKikimrArrowAccessorProto::TSubColumnsAccessor proto;
        for (const auto& [name, index] : sorted) {
            const auto& header = state.Headers.at(index);
            const auto array = state.Columns.find(index);
            const ui32 count = array == state.Columns.end() ? header.GetProto().GetRecordsCount()
                                                            : array->second->GetRecordsCount() - array->second->GetNullsCount();
            if (!count) {
                continue;
            }
            const ui32 localIndex = proto.KeyColumnsSize();
            stats.Add(std::string_view(name.data(), name.size()), header.GetProto().GetRecordsCount(), header.GetProto().GetRawBytes(),
                header.BuildAccessorConstructor()->GetType(), static_cast<NSubColumns::EValueType>(header.GetProto().GetValueType()));
            auto* key = proto.AddKeyColumns();
            key->SetSize(header.GetBodyRange().Size);
            if (const auto metadata = header.BuildAdditionalAccessorData()->SerializeToProto()) {
                *key->MutableAdditionalAccessorData() = *metadata;
            }
            if (array != state.Columns.end()) {
                columns.AddColumn(localIndex, array->second);
            }
        }
        auto others = NSubColumns::TDictStats::BuildEmpty();
        if (state.Others) {
            others = state.Others->GetStats();
        } else if (state.OthersHeader) {
            std::map<TStringBuf, ui32> sortedOthers;
            const auto& paths = state.Layout->GetPathNames().OtherPaths;
            for (ui32 index = 0; index < paths.size(); ++index) {
                sortedOthers.emplace(*paths[index], index);
            }
            auto builder = NSubColumns::TDictStats::MakeBuilder();
            for (const auto& [name, index] : sortedOthers) {
                const auto& item = state.OthersHeader->GetProto().GetPathStats(index);
                if (item.GetRecordsCount()) {
                    builder.Add(std::string_view(name.data(), name.size()), item.GetRecordsCount(), item.GetRawBytes(), IArray::EType::Array,
                        NSubColumns::EValueType::BinaryJson);
                }
            }
            others = builder.Finish();
        }
        if (state.OthersHeader) {
            headerSize += state.OthersHeader->GetBodyRange().Offset;
            const auto& header = state.OthersHeader->GetProto();
            proto.SetOtherRecordsCount(state.Others ? state.Others->GetRecords()->GetRecordsCount() : header.GetRecordsCount());
            proto.AddOtherColumns()->SetSize(header.GetRecordIndicesSize());
            proto.AddOtherColumns()->SetSize(header.GetKeysSize());
            proto.AddOtherColumns()->SetSize(header.GetValuesSize());
        }
        return { NSubColumns::TSubColumnsHeader(stats.Finish(), std::move(others), std::move(proto), headerSize), std::move(columns) };
    }

    std::shared_ptr<IArray> DoApplyFilter(const NArrow::TColumnFilter& filter) const override {
        auto state = State;
        state.Selection = state.Selection.CombineSequentialAnd(filter);
        for (auto& [_, array] : state.Columns) {
            array = filter.Apply(array);
        }
        if (state.Others) {
            state.Others = state.Others->ApplyFilter(filter, GetSettings());
        }
        return Build(std::move(state), GetDataType(), GetSettings());
    }

    std::shared_ptr<IArray> DoISlice(const ui32 offset, const ui32 count) const override {
        auto filter = NArrow::TColumnFilter::BuildAllowFilter();
        filter.Add(false, offset);
        filter.Add(true, count);
        filter.Add(false, GetRecordsCount() - offset - count);
        return DoApplyFilter(filter);
    }

public:
    TSubColumnsV2Array(
        TState&& state, TProjection&& projection, const std::shared_ptr<arrow::DataType>& type, const NSubColumns::TSettings& settings)
        : TPartialArray(projection.Header, std::move(projection.Columns), std::optional(state.Others), type,
              state.Selection.GetFilteredCount().value_or(state.SourceRows), settings)
        , State(std::move(state))
    {
    }

    static std::shared_ptr<TSubColumnsV2Array> Build(
        TState state, const std::shared_ptr<arrow::DataType>& type, const NSubColumns::TSettings& settings) {
        auto projection = Project(state);
        return std::make_shared<TSubColumnsV2Array>(std::move(state), std::move(projection), type, settings);
    }

    const TState& GetState() const {
        return State;
    }

    std::optional<TPathAddress> ResolvePath(const NSubColumns::TParsedJsonPath& path) const {
        TString name;
        std::optional<TPathAddress> result;
        for (ui32 i = 0; i < path.Items.PathItems.size(); ++i) {
            if (path.Items.PathTypes[i] != NYql::NJsonPath::EJsonPathItemType::MemberAccess) {
                break;
            }
            NSubColumns::AppendSubcolumnName(name, path.Items.PathItems[i]);
            if (const auto index = State.Layout->FindColumnIndex(name)) {
                const auto header = State.Headers.find(*index);
                const auto array = State.Columns.find(*index);
                if ((header == State.Headers.end() || header->second.GetProto().GetRecordsCount()) &&
                    (array == State.Columns.end() || array->second->GetRecordsCount() != array->second->GetNullsCount())) {
                    result = TPathAddress{ *index, true };
                    continue;
                }
            }
            if (const auto index = State.Layout->FindOtherIndex(name)) {
                if (State.Others ? State.Others->GetStats().GetExactKeyIndexOptional(name).has_value()
                                 : !State.OthersHeader || State.OthersHeader->GetProto().GetPathStats(*index).GetRecordsCount()) {
                    result = TPathAddress{ *index, false };
                }
            }
        }
        return result;
    }

    bool HasSubColumnData(const TString& name) const override {
        if (!name) {
            return false;
        }
        const auto jsonPath = NSubColumns::ToJsonPath(name);
        const auto parsed = NSubColumns::ParseJsonPath(jsonPath);
        YDB_LOG_ENSURE(parsed.IsSuccess(), { "error", parsed.GetErrorMessage() });
        const auto path = ResolvePath(*parsed);
        return !path || (path->IsColumn ? State.Columns.contains(path->Index) : State.Others.has_value());
    }
};

const TSubColumnsV2Array* AsV2(const std::shared_ptr<TPartialArray>& array) {
    return dynamic_cast<const TSubColumnsV2Array*>(array.get());
}

std::optional<TPathAddress> ResolvePath(const std::shared_ptr<TPartialArray>& array, const NSubColumns::TParsedJsonPath& path) {
    if (const auto* v2 = AsV2(array)) {
        return v2->ResolvePath(path);
    }
    auto result = NSubColumns::ResolveBestPath(array->GetHeader().GetColumnStats(), array->GetHeader().GetOtherStats(), path);
    YDB_LOG_ENSURE(result.IsSuccess(), { "error", result.GetErrorMessage() });
    if (const auto match = result.DetachResult()) {
        return TPathAddress{ match->Path.ColumnIndex, match->IsColumn };
    }
    return std::nullopt;
}

TString GetColumnName(const std::shared_ptr<TPartialArray>& array, const ui32 index) {
    if (const auto* v2 = AsV2(array)) {
        return *v2->GetState().Layout->GetPathNames().KeyPaths[index];
    }
    return array->GetHeader().GetColumnStats().GetColumnNameString(index);
}

ui64 GetColumnRawBytes(const std::shared_ptr<TPartialArray>& array, const ui32 index) {
    if (const auto* v2 = AsV2(array)) {
        const auto& headers = v2->GetState().Headers;
        const auto header = headers.find(index);
        return header == headers.end() ? 0 : header->second.GetProto().GetRawBytes();
    }
    return array->GetHeader().GetColumnStats().GetColumnSize(index);
}

TConclusionStatus ReadPayloadHeader(TSubColumnsV2Array::TState& state, const bool isColumn, const ui32 index, const TStringBuf prefix) {
    if (isColumn) {
        auto header = NV2::TSubColumnPayloadHeader::ReadHeader(prefix, state.Layout->GetColumnReadRange(index).Size, state.SourceRows);
        if (header.IsFail()) {
            return header;
        }
        state.Headers.insert_or_assign(index, header.DetachResult());
    } else {
        auto header = NV2::TOthersPayloadHeader::ReadHeader(
            prefix, state.Layout->GetOthersReadRange()->Size, state.SourceRows, state.Layout->GetPathNames().OtherPaths.size());
        if (header.IsFail()) {
            return header;
        }
        state.OthersHeader = header.DetachResult();
    }
    return TConclusionStatus::Success();
}

}   // namespace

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
    PartialArray = TSubColumnsV2Array::Build(
        { std::make_shared<const NV2::TReadLayout>(layout.DetachResult()), GetRecordsCount() }, ChunkExternalInfo.GetColumnType(), Settings);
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
    const auto* v2 = AsV2(PartialArray);
    if (!v2 || (!subColumns.empty() && !dictionaryOnly)) {
        return;
    }
    const auto& state = v2->GetState();
    auto addHeader = [&](const bool isColumn, const ui32 index, const NV2::TPayloadRange& range) {
        const auto readRange = FullChunkRange.BuildSubset(range.Offset, sizeof(ui32));
        PayloadHeaders.emplace(std::make_pair(isColumn, index), TPayloadHeaderRead{ range, readRange, {} });
        reading->AddRange(readRange);
    };
    if (subColumns.empty()) {
        for (ui32 i = 0; i < state.Layout->GetPathNames().KeyPaths.size(); ++i) {
            if (!state.Headers.contains(i)) {
                addHeader(true, i, state.Layout->GetColumnReadRange(i));
            }
        }
        if (state.Layout->GetOthersReadRange() && !state.OthersHeader) {
            addHeader(false, 0, *state.Layout->GetOthersReadRange());
        }
    } else {
        YDB_LOG_ENSURE(parsedPaths.size() == 1);
        if (const auto path = v2->ResolvePath(parsedPaths.front()); path && path->IsColumn && !state.Headers.contains(path->Index)) {
            addHeader(true, path->Index, state.Layout->GetColumnReadRange(path->Index));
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
    auto arrayState = AsV2(PartialArray)->GetState();
    for (auto it = PayloadHeaders.begin(); it != PayloadHeaders.end();) {
        auto& state = it->second;
        const ui32 headerSize = sizeof(ui32) + LittleToHost(ReadUnaligned<ui32>(state.Prefix.data()));
        if (state.Prefix.size() < headerSize) {
            state.ReadRange = FullChunkRange.BuildSubset(state.PayloadRange.Offset + state.Prefix.size(), headerSize - state.Prefix.size());
            reading->AddRange(state.ReadRange);
            ++it;
        } else {
            const auto status = ReadPayloadHeader(arrayState, it->first.first, it->first.second, state.Prefix);
            if (status.IsFail()) {
                return status;
            }
            it = PayloadHeaders.erase(it);
        }
    }
    PartialArray = TSubColumnsV2Array::Build(std::move(arrayState), ChunkExternalInfo.GetColumnType(), Settings);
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
    if (!hasBodies) {
        return TConclusionStatus::Success();
    }
    if (applyFilter) {
        if (const auto count = applyFilter->GetRecordsCount(); count && *count != GetRecordsCount()) {
            return TConclusionStatus::Fail("SubColumns body filter does not match chunk rows count");
        }
        if (applyFilter->GetFilteredCount().value_or(GetRecordsCount()) != PartialArray->GetRecordsCount()) {
            return TConclusionStatus::Fail("SubColumns body filter does not match accessor rows count");
        }
    }
    std::optional<TSubColumnsV2Array::TState> state;
    if (const auto* v2 = AsV2(PartialArray)) {
        state = v2->GetState();
        YDB_LOG_ENSURE(state->SourceRows == GetRecordsCount());
    }
    if (OthersBlobs) {
        counters.GetOtherCounters().OnRead(OthersBlobs->size());
        if (state) {
            if (OthersBlobs->size() != state->Layout->GetOthersReadRange()->Size) {
                return TConclusionStatus::Fail("SubColumns V2 others payload is truncated");
            }
            const auto status = ReadPayloadHeader(*state, false, 0, *OthersBlobs);
            if (status.IsFail()) {
                return status;
            }
            const auto range = state->OthersHeader->GetBodyRange();
            auto others = NV2::DeserializeOthersBody(TStringBuf(OthersBlobs->data() + range.Offset, range.Size), *state->OthersHeader,
                state->Layout->GetPathNames().OtherPaths, ChunkExternalInfo);
            if (others.IsFail()) {
                return others;
            }
            state->Others = state->Selection.IsTotalAllowFilter() ? others.DetachResult() : others->ApplyFilter(state->Selection, Settings);
        } else {
            PartialArray->InitOthers(*OthersBlobs, ChunkExternalInfo, applyFilter, !!applyFilter || deserialize);
        }
        OthersBlobs.reset();
    }
    for (const auto& [index, chunk] : Chunks) {
        YDB_LOG_ENSURE(!chunk.GetDictionaryOnly());
        const auto blob = chunk.GetBlobDataVerified();
        counters.GetColumnCounters().OnRead(blob.size());
        if (state) {
            if (blob.size() != state->Layout->GetColumnReadRange(index).Size) {
                return TConclusionStatus::Fail("SubColumns V2 key payload is truncated");
            }
            const auto status = ReadPayloadHeader(*state, true, index, blob);
            if (status.IsFail()) {
                return status;
            }
            const auto& header = state->Headers.at(index);
            const auto& range = header.GetBodyRange();
            auto array = NV2::DeserializeColumnBody(TString(blob.data() + range.Offset, range.Size), header, ChunkExternalInfo);
            if (array.IsFail()) {
                return array;
            }
            state->Columns.emplace(index, state->Selection.Apply(*array));
        } else {
            const auto& header = PartialArray->GetHeader();
            auto loader = std::make_shared<TColumnLoader>(ChunkExternalInfo.GetDefaultSerializer(),
                header.GetAccessorConstructor(index, Settings.GetEncodingParams()), header.GetField(index), nullptr, 0);
            auto metadata =
                NArrow::NAccessor::BuildAdditionalAccessorData(header.GetAddressesProto().GetKeyColumns(index).GetAdditionalAccessorData());
            const std::shared_ptr<IArray> array =
                deserialize ? loader->ApplyVerified(blob, GetRecordsCount(), std::nullopt, metadata)
                            : std::make_shared<NArrow::NAccessor::TDeserializeChunkedArray>(GetRecordsCount(), loader, blob, true, metadata);
            PartialArray->AddColumn(index, applyFilter ? applyFilter->Apply(array) : array);
        }
    }
    if (state) {
        PartialArray = TSubColumnsV2Array::Build(std::move(*state), ChunkExternalInfo.GetColumnType(), Settings);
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
    const TString subColumnName = GetColumnName(PartialArray, colIdx);
    const auto* v2 = AsV2(PartialArray);
    const ui32 localIndex = v2 ? header.GetColumnStats().GetExactKeyIndexVerified(subColumnName) : colIdx;
    const auto constructor = v2 ? v2->GetState().Headers.at(colIdx).BuildAccessorConstructor()
                                : header.GetAccessorConstructor(localIndex, Settings.GetEncodingParams());
    const auto field = header.GetField(localIndex);
    auto additionalData =
        v2 ? v2->GetState().Headers.at(colIdx).BuildAdditionalAccessorData()
           : NArrow::NAccessor::BuildAdditionalAccessorData(header.GetAddressesProto().GetKeyColumns(localIndex).GetAdditionalAccessorData());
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
    std::shared_ptr<NArrow::NAccessor::IAdditionalAccessorData> additionalData;
    if (const auto* v2 = AsV2(PartialArray)) {
        const auto& headers = v2->GetState().Headers;
        const auto header = headers.find(colIndex);
        if (header == headers.end() || header->second.BuildAccessorConstructor()->GetType() != IArray::EType::Dictionary) {
            return std::nullopt;
        }
        additionalData = header->second.BuildAdditionalAccessorData();
    } else {
        const auto& header = PartialArray->GetHeader();
        if (header.GetColumnStats().GetAccessorType(colIndex) != IArray::EType::Dictionary) {
            return std::nullopt;
        }
        additionalData =
            NArrow::NAccessor::BuildAdditionalAccessorData(header.GetAddressesProto().GetKeyColumns(colIndex).GetAdditionalAccessorData());
    }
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
    const auto path = ResolvePath(PartialArray, parsedPath);
    if (!path || !path->IsColumn) {
        return false;
    }
    ui32 bodySize;
    if (const auto* v2 = AsV2(PartialArray)) {
        const auto& headers = v2->GetState().Headers;
        const auto header = headers.find(path->Index);
        if (header == headers.end()) {
            return std::nullopt;
        }
        bodySize = header->second.GetBodyRange().Size;
    } else {
        bodySize = PartialArray->GetColumnReadRange(path->Index).GetSize();
    }
    const auto prefix = GetDictionaryPrefixSize(path->Index);
    return prefix && *prefix <= bodySize;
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
        const auto path = ResolvePath(planningArray, parsedPaths[i]);
        const auto* v2 = AsV2(PartialArray);
        if (path && path->IsColumn) {
            const ui32 index = path->Index;
            if (Chunks.contains(index)) {
                continue;
            }
            auto body =
                v2 ? v2->GetState().Layout->GetColumnReadRange(index) : NV2::TPayloadRange{ PartialArray->GetColumnReadRange(index).GetOffset(),
                    PartialArray->GetColumnReadRange(index).GetSize() };
            if (v2 && dictionaryOnly) {
                const auto& range = v2->GetState().Headers.at(index).GetBodyRange();
                body = { body.Offset + range.Offset, range.Size };
            }
            auto prefix = dictionaryOnly ? GetDictionaryPrefixSize(index) : std::nullopt;
            if (prefix && *prefix > body.Size) {
                prefix.reset();
            }
            const auto range = FullChunkRange.BuildSubset(body.Offset, prefix.value_or(body.Size));
            reading->AddRange(range);
            AddFetchData(range, index, prefix.has_value());
        } else if (path && !PartialArray->HasOthers() && !OthersReadData && !OthersBlobs) {
            const auto body = v2 ? *v2->GetState().Layout->GetOthersReadRange()
                                 : NV2::TPayloadRange{ PartialArray->GetHeader().GetOthersReadRange().GetOffset(),
                                       PartialArray->GetHeader().GetOthersReadRange().GetSize() };
            OthersReadData = FullChunkRange.BuildSubset(body.Offset, body.Size);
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
        NArrow::NAccessor::TCompositeChunkedArray::TBuilder compositeBuilder(ChunkExternalInfo.GetColumnType());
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
            if (i.GetFullChunkRange().GetSize()) {
                compositeBuilder.AddChunk(i.GetPartialArray());
            }
            pos += i.GetRecordsCount();
        }
        context.GetAccessors().Upsert(GetEntityId(), compositeBuilder.Finish(), false);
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
                    const ui64 rawBytes = GetColumnRawBytes(i.GetPartialArray(), columnIndex);
                    LWTRACK(SubColumnsDataRead, Source.GetDataSourceOrbit(), Source.GetRawPathId(), Source.GetTabletId(), Source.GetTxId(),
                        Source.GetSourceId(), GetEntityId(), columnName, dataDuration, GetColumnName(i.GetPartialArray(), columnIndex),
                        chunkIndex, blobBytes, rawBytes);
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
