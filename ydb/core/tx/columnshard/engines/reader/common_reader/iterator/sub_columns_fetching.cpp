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

    std::optional<std::pair<ui32, bool>> ResolvePath(const NSubColumns::TParsedJsonPath& path) const {
        TString name;
        std::optional<std::pair<ui32, bool>> result;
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
                    result = std::pair<ui32, bool>{ *index, true };
                    continue;
                }
            }
            if (const auto index = State.Layout->FindOtherIndex(name)) {
                if (State.Others ? State.Others->GetStats().GetExactKeyIndexOptional(name).has_value()
                                 : !State.OthersHeader || State.OthersHeader->GetProto().GetPathStats(*index).GetRecordsCount()) {
                    result = std::pair<ui32, bool>{ *index, false };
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
        const auto parsed = NSubColumns::ParseJsonPathAsSubcolumn(jsonPath);
        YDB_LOG_ENSURE(parsed.IsSuccess(), { "error", parsed.GetErrorMessage() });
        const auto path = ResolvePath(*parsed);
        return !path || (path->second ? State.Columns.contains(path->first) : State.Others.has_value());
    }
};

const TSubColumnsV2Array* AsV2(const std::shared_ptr<TPartialArray>& array) {
    return dynamic_cast<const TSubColumnsV2Array*>(array.get());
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

std::optional<TColumnChunkRestoreInfo::TPathAddress> TColumnChunkRestoreInfo::ResolvePath(
    const std::shared_ptr<TPartialArray>& array, const NSubColumns::TParsedJsonPath& path) {
    if (const auto* v2 = AsV2(array)) {
        const auto result = v2->ResolvePath(path);
        return result ? std::optional<TPathAddress>(TPathAddress{ result->first, result->second }) : std::nullopt;
    }
    auto result = NSubColumns::ResolveBestPath(array->GetHeader().GetColumnStats(), array->GetHeader().GetOtherStats(), path);
    YDB_LOG_ENSURE(result.IsSuccess(), { "error", result.GetErrorMessage() });
    if (const auto match = result.DetachResult()) {
        return TPathAddress{ match->Path.ColumnIndex, match->IsColumn };
    }
    return std::nullopt;
}

TString TColumnChunkRestoreInfo::GetColumnName(const ui32 index) const {
    if (const auto* v2 = AsV2(PartialArray)) {
        return *v2->GetState().Layout->GetPathNames().KeyPaths[index];
    }
    return PartialArray->GetHeader().GetColumnStats().GetColumnNameString(index);
}

ui64 TColumnChunkRestoreInfo::GetColumnRawBytes(const ui32 index) const {
    if (const auto* v2 = AsV2(PartialArray)) {
        const auto& headers = v2->GetState().Headers;
        const auto header = headers.find(index);
        return header == headers.end() ? 0 : header->second.GetProto().GetRawBytes();
    }
    return PartialArray->GetHeader().GetColumnStats().GetColumnSize(index);
}

std::optional<NV2::TPayloadRange> TColumnChunkRestoreInfo::GetReadRange(const ui32 index, const bool isColumn, const bool bodyOnly) const {
    if (const auto* v2 = AsV2(PartialArray)) {
        const auto& state = v2->GetState();
        if (!isColumn) {
            return state.Layout->GetOthersReadRange();
        }
        auto range = state.Layout->GetColumnReadRange(index);
        if (bodyOnly) {
            const auto header = state.Headers.find(index);
            if (header == state.Headers.end()) {
                return std::nullopt;
            }
            const auto body = header->second.GetBodyRange();
            range = { range.Offset + body.Offset, body.Size };
        }
        return range;
    }
    const auto range = isColumn ? PartialArray->GetColumnReadRange(index) : PartialArray->GetHeader().GetOthersReadRange();
    return NV2::TPayloadRange{ range.GetOffset(), range.GetSize() };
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
        if (const auto path = v2->ResolvePath(parsedPaths.front()); path && path->second && !state.Headers.contains(path->first)) {
            addHeader(true, path->first, state.Layout->GetColumnReadRange(path->first));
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
        state.Prefix += data;
        if (data.size() != state.ReadRange.GetSize() || state.Prefix.size() < sizeof(ui32)) {
            error = "SubColumns V2 payload header read is truncated";
            continue;
        }
        const ui32 protoSize = LittleToHost(ReadUnaligned<ui32>(state.Prefix.data()));
        if (protoSize > static_cast<ui32>(Max<int>()) || sizeof(ui32) + ui64(protoSize) >= state.PayloadRange.Size) {
            error = "SubColumns V2 payload header exceeds its range";
        }
    }
    if (error) {
        return TConclusionStatus::Fail(*error);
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

TConclusionStatus TColumnChunkRestoreInfo::RestoreBodies(
    const std::shared_ptr<NArrow::TColumnFilter>& applyFilter, const NColumnShard::TSubColumnCounters& counters, const bool deserialize) {
    YDB_LOG_ENSURE(PartialArray);
    if (Chunks.size() == 1 && Chunks.begin()->second.GetDictionaryOnly()) {
        return TConclusionStatus::Success();
    }
    if (!OthersBlobs && Chunks.empty()) {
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
    ReadingInitialized = false;
    return TConclusionStatus::Success();
}

TConclusion<std::shared_ptr<arrow::Array>> TColumnChunkRestoreInfo::BuildDictionaryOnlyValues(
    const ui32 columnIndex, const ui32 localIndex, const TString& blob) const {
    const auto& header = PartialArray->GetHeader();
    const auto* v2 = AsV2(PartialArray);
    const auto constructor = v2 ? v2->GetState().Headers.at(columnIndex).BuildAccessorConstructor()
                                : header.GetAccessorConstructor(localIndex, Settings.GetEncodingParams());
    auto additionalData =
        v2 ? v2->GetState().Headers.at(columnIndex).BuildAdditionalAccessorData()
           : NArrow::NAccessor::BuildAdditionalAccessorData(header.GetAddressesProto().GetKeyColumns(localIndex).GetAdditionalAccessorData());
    const auto info = NArrow::NAccessor::TChunkConstructionData(
        GetRecordsCount(), nullptr, header.GetField(localIndex)->type(), ChunkExternalInfo.GetDefaultSerializer())
                          .WithAdditionalAccessorData(additionalData);
    return NSubColumns::BuildDictionaryOnlyValues(constructor, blob, info);
}

std::shared_ptr<NArrow::NAccessor::IAdditionalAccessorData> TColumnChunkRestoreInfo::GetDictionaryAdditionalData(const ui32 colIndex) const {
    std::shared_ptr<NArrow::NAccessor::IAdditionalAccessorData> additionalData;
    if (const auto* v2 = AsV2(PartialArray)) {
        const auto& headers = v2->GetState().Headers;
        const auto header = headers.find(colIndex);
        if (header == headers.end() || header->second.BuildAccessorConstructor()->GetType() != IArray::EType::Dictionary) {
            return nullptr;
        }
        additionalData = header->second.BuildAdditionalAccessorData();
    } else {
        const auto& header = PartialArray->GetHeader();
        if (header.GetColumnStats().GetAccessorType(colIndex) != IArray::EType::Dictionary) {
            return nullptr;
        }
        additionalData =
            NArrow::NAccessor::BuildAdditionalAccessorData(header.GetAddressesProto().GetKeyColumns(colIndex).GetAdditionalAccessorData());
    }
    return additionalData;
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

}   // namespace NKikimr::NOlap::NReader::NCommon
