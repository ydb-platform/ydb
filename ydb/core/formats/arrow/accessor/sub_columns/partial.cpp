#include "constructor.h"
#include "partial.h"
#include "reader.h"

#include <ydb/core/formats/arrow/accessor/plain/accessor.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/dense_encoding/constructors.h>

#include <ydb/library/conclusion/verify/verify.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/array/concatenate.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/array/util.h>

namespace NKikimr::NArrow::NAccessor {

bool TPartialColumnsData::IsColumnEmpty(const ui32 columnId) const {
    const auto it = ColumnsData.find(columnId);
    if (it == ColumnsData.end()) {
        return false;
    }
    const auto& array = it->second;
    if (!array->GetRecordsCount()) {
        return true;
    }
    switch (array->GetType()) {
        case IChunkedArray::EType::Array:
        case IChunkedArray::EType::ChunkedArray:
        case IChunkedArray::EType::SparsedArray:
        case IChunkedArray::EType::Dictionary:
            return array->GetNullsCount() == array->GetRecordsCount();
        default:
            return false;
    }
}

TSubColumnsPartialArray::TSubColumnsPartialArray(std::shared_ptr<const NSubColumns::NV2::TReadLayout> layout, const ui32 recordsCount,
    const std::shared_ptr<arrow::DataType>& dataType, const NSubColumns::TSettings& settings)
    : TBase(recordsCount, EType::SubColumnsPartialArray, dataType)
    , ReadState(TV2State{ std::move(layout), recordsCount, {}, std::nullopt })
    , Settings(settings)
{
    YDB_LOG_VERIFY_OR_THROW(std::get<TV2State>(ReadState).Layout);
}

TSubColumnsPartialArray::TSubColumnsPartialArray(TReadState readState, TPartialColumnsData columnsData,
    std::optional<NSubColumns::TOthersData> othersData, const std::shared_ptr<arrow::DataType>& dataType, const ui32 recordsCount,
    const NSubColumns::TSettings& settings)
    : TBase(recordsCount, EType::SubColumnsPartialArray, dataType)
    , ReadState(std::move(readState))
    , PartialColumnsData(std::move(columnsData))
    , OthersData(std::move(othersData))
    , Settings(settings)
{
}

std::shared_ptr<IChunkedArray> TSubColumnsPartialArray::DoApplyFilter(const TColumnFilter& filter) const {
    std::optional<NSubColumns::TOthersData> others;
    if (OthersData) {
        others = OthersData->ApplyFilter(filter, Settings);
    }
    return std::shared_ptr<TSubColumnsPartialArray>(new TSubColumnsPartialArray(
        ReadState, PartialColumnsData.ApplyFilter(filter), std::move(others), GetDataType(), filter.GetFilteredCountVerified(), Settings));
}

std::shared_ptr<IChunkedArray> TSubColumnsPartialArray::DoISlice(const ui32 offset, const ui32 count) const {
    std::optional<NSubColumns::TOthersData> others;
    if (OthersData) {
        others = OthersData->Slice(offset, count, Settings);
    }
    return std::shared_ptr<TSubColumnsPartialArray>(
        new TSubColumnsPartialArray(ReadState, PartialColumnsData.Slice(offset, count), std::move(others), GetDataType(), count, Settings));
}

const NSubColumns::NV2::TReadLayout& TSubColumnsPartialArray::GetReadLayout() const {
    YDB_LOG_VERIFY_OR_THROW(IsSubColumnsV2());
    return *std::get<TV2State>(ReadState).Layout;
}

const NSubColumns::NV2::TSubColumnPayloadHeader* TSubColumnsPartialArray::GetColumnPayloadHeader(const ui32 index) const {
    YDB_LOG_VERIFY_OR_THROW(IsSubColumnsV2());
    const auto& headers = std::get<TV2State>(ReadState).ColumnHeaders;
    const auto it = headers.find(index);
    return it == headers.end() ? nullptr : &it->second;
}

const NSubColumns::NV2::TOthersPayloadHeader* TSubColumnsPartialArray::GetOthersPayloadHeader() const {
    YDB_LOG_VERIFY_OR_THROW(IsSubColumnsV2());
    const auto& header = std::get<TV2State>(ReadState).OthersHeader;
    return header ? &*header : nullptr;
}

TConclusionStatus TSubColumnsPartialArray::InitColumnHeader(const ui32 index, const TStringBuf prefix) {
    YDB_LOG_VERIFY_OR_THROW(IsSubColumnsV2());
    auto& state = std::get<TV2State>(ReadState);
    if (index >= state.Layout->GetPathNames().KeyPaths.size() || state.ColumnHeaders.contains(index)) {
        return TConclusionStatus::Fail("SubColumns V2 key header index is invalid or already loaded");
    }
    auto header =
        NSubColumns::NV2::TSubColumnPayloadHeader::ReadHeader(prefix, state.Layout->GetColumnReadRange(index).Size, state.SourceRecordsCount);
    if (header.IsFail()) {
        return header;
    }
    state.ColumnHeaders.emplace(index, header.DetachResult());
    return TConclusionStatus::Success();
}

TConclusionStatus TSubColumnsPartialArray::InitOthersHeader(const TStringBuf prefix) {
    YDB_LOG_VERIFY_OR_THROW(IsSubColumnsV2());
    auto& state = std::get<TV2State>(ReadState);
    if (!state.Layout->GetOthersReadRange() || state.OthersHeader) {
        return TConclusionStatus::Fail("SubColumns V2 others header is absent or already loaded");
    }
    auto header = NSubColumns::NV2::TOthersPayloadHeader::ReadHeader(
        prefix, state.Layout->GetOthersReadRange()->Size, state.SourceRecordsCount, state.Layout->GetPathNames().OtherPaths.size());
    if (header.IsFail()) {
        return header;
    }
    state.OthersHeader = header.DetachResult();
    return TConclusionStatus::Success();
}

TConclusionStatus TSubColumnsPartialArray::ValidateV2BodyContext(
    const TChunkConstructionData& externalInfo, const std::shared_ptr<TColumnFilter>& applyFilter) const {
    YDB_LOG_VERIFY_OR_THROW(IsSubColumnsV2());
    const ui32 sourceRecordsCount = std::get<TV2State>(ReadState).SourceRecordsCount;
    if (externalInfo.GetRecordsCount() != sourceRecordsCount) {
        return TConclusionStatus::Fail("SubColumns V2 body context does not match source rows count");
    }
    ui32 recordsCount = sourceRecordsCount;
    if (applyFilter) {
        if (const auto count = applyFilter->GetRecordsCount(); count && *count != sourceRecordsCount) {
            return TConclusionStatus::Fail("SubColumns V2 body filter does not match source rows count");
        }
        recordsCount = applyFilter->GetFilteredCount().value_or(sourceRecordsCount);
    }
    if (recordsCount != GetRecordsCount()) {
        return TConclusionStatus::Fail("SubColumns V2 body filter does not match accessor rows count");
    }
    return TConclusionStatus::Success();
}

TConclusionStatus TSubColumnsPartialArray::InitColumnBody(
    const ui32 index, const TString& body, const TChunkConstructionData& externalInfo, const std::shared_ptr<TColumnFilter>& applyFilter) {
    const auto* header = GetColumnPayloadHeader(index);
    if (!header || PartialColumnsData.HasColumn(index)) {
        return TConclusionStatus::Fail("SubColumns V2 key header is not loaded or body is already loaded");
    }
    auto status = ValidateV2BodyContext(externalInfo, applyFilter);
    if (status.IsFail()) {
        return status;
    }
    auto result = NSubColumns::NV2::DeserializeColumnBody(body, *header, externalInfo);
    if (result.IsFail()) {
        return result;
    }
    auto array = result.DetachResult();
    if (applyFilter) {
        array = applyFilter->Apply(array);
    }
    AddColumn(index, array);
    return TConclusionStatus::Success();
}

TConclusionStatus TSubColumnsPartialArray::InitOthersBody(
    const TString& body, const TChunkConstructionData& externalInfo, const std::shared_ptr<TColumnFilter>& applyFilter) {
    const auto* header = GetOthersPayloadHeader();
    if (!header || OthersData) {
        return TConclusionStatus::Fail("SubColumns V2 others header is not loaded or body is already loaded");
    }
    auto status = ValidateV2BodyContext(externalInfo, applyFilter);
    if (status.IsFail()) {
        return status;
    }
    auto result = NSubColumns::NV2::DeserializeOthersBody(body, *header, GetReadLayout().GetPathNames().OtherPaths, externalInfo);
    if (result.IsFail()) {
        return result;
    }
    auto others = result.DetachResult();
    if (applyFilter) {
        others = others.ApplyFilter(*applyFilter, Settings);
    }
    AddOthers(std::move(others));
    return TConclusionStatus::Success();
}

TConclusion<std::shared_ptr<TSubColumnsPartialArray>> TSubColumnsPartialArray::BuildDictionaryOnly(
    const ui32 index, const TString& dictionaryBody, const TChunkConstructionData& sourceInfo) const {
    if (!IsSubColumnsV2()) {
        return TConclusionStatus::Fail("SubColumns V2 dictionary-only reader requires V2 metadata");
    }
    const auto* header = GetColumnPayloadHeader(index);
    if (!header || !header->GetProto().HasDictionary()) {
        return TConclusionStatus::Fail("SubColumns V2 dictionary header is not loaded");
    }
    const ui32 sourceRecordsCount = std::get<TV2State>(ReadState).SourceRecordsCount;
    if (sourceInfo.GetRecordsCount() != sourceRecordsCount) {
        return TConclusionStatus::Fail("SubColumns V2 dictionary context does not match source rows count");
    }
    if (dictionaryBody.size() != header->GetProto().GetDictionary().GetDictionaryBlobSize()) {
        return TConclusionStatus::Fail("SubColumns V2 dictionary body size does not match header");
    }
    const TChunkConstructionData context(sourceRecordsCount, nullptr,
        NSubColumns::GetArrowTypeForValueType(static_cast<NSubColumns::EValueType>(header->GetProto().GetValueType())),
        sourceInfo.GetDefaultSerializer(), std::nullopt, header->BuildAdditionalAccessorData());
    auto result = NSubColumns::BuildDictionaryOnlyValues(header->BuildAccessorConstructor(), dictionaryBody, context);
    if (result.IsFail()) {
        return result;
    }
    auto values = result.DetachResult();
    if (!values) {
        return TConclusionStatus::Fail("SubColumns V2 key is not dictionary encoded");
    }
    if (header->GetProto().GetRecordsCount() < sourceRecordsCount && !values->null_count()) {
        auto nullValue = NArrow::TStatusValidator::GetValid(arrow::MakeArrayOfNull(values->type(), 1));
        values = NArrow::TStatusValidator::GetValid(arrow::Concatenate({ values, nullValue }));
    }
    if (values->length() > Max<ui32>()) {
        return TConclusionStatus::Fail("SubColumns V2 dictionary values count exceeds uint32");
    }
    TPartialColumnsData columns;
    columns.AddColumn(index, std::make_shared<TTrivialArray>(values));
    return std::shared_ptr<TSubColumnsPartialArray>(
        new TSubColumnsPartialArray(ReadState, std::move(columns), std::nullopt, GetDataType(), values->length(), Settings));
}

bool TSubColumnsPartialArray::HasV2PathValues(const NSubColumns::NV2::TReadLayout::TPathAddress& address) const {
    if (address.IsColumn) {
        const auto* header = GetColumnPayloadHeader(address.Index);
        return (!header || header->GetProto().GetRecordsCount()) && !PartialColumnsData.IsColumnEmpty(address.Index);
    }
    if (OthersData) {
        const auto& name = *GetReadLayout().GetPathNames().OtherPaths[address.Index];
        return OthersData->GetStats().GetExactKeyIndexOptional(std::string_view(name.data(), name.size())).has_value();
    }
    const auto* header = GetOthersPayloadHeader();
    return !header || header->GetProto().GetPathStats(address.Index).GetRecordsCount();
}

std::optional<NSubColumns::NV2::TReadLayout::TResolvedPath> TSubColumnsPartialArray::ResolveV2Path(
    const NSubColumns::TParsedJsonPath& path) const {
    return GetReadLayout().ResolvePath(path, [this](const auto& address) {
        return HasV2PathValues(address);
    });
}

TConclusion<std::optional<NSubColumns::TResolvedPathMatch>> TSubColumnsPartialArray::ResolveLegacyPath(
    const NSubColumns::TParsedJsonPath& path) const {
    const auto& header = GetHeader();
    return NSubColumns::ResolveBestPath(header.GetColumnStats(), OthersData ? OthersData->GetStats() : header.GetOtherStats(), path);
}

bool TSubColumnsPartialArray::NeedFetch(const std::string_view colName) const {
    const TString jsonPath = NSubColumns::ToJsonPath(colName);
    auto parsed = NSubColumns::ParseJsonPath(jsonPath);
    YDB_LOG_VERIFY_OR_THROW(parsed.IsSuccess(), { "column", colName }, { "error", parsed.GetErrorMessage() });
    if (IsSubColumnsV2()) {
        const auto path = ResolveV2Path(parsed.GetResult());
        return path && (path->Address.IsColumn ? !PartialColumnsData.HasColumn(path->Address.Index) : !OthersData);
    }
    auto pathResult = ResolveLegacyPath(parsed.GetResult());
    YDB_LOG_VERIFY_OR_THROW(pathResult.IsSuccess(), { "column", colName }, { "error", pathResult.GetErrorMessage() });
    const auto path = pathResult.DetachResult();
    return path && (path->IsColumn ? !PartialColumnsData.HasColumn(path->Path.ColumnIndex) : !OthersData);
}

void TSubColumnsPartialArray::AddColumn(const ui32 columnIndex, const std::shared_ptr<IChunkedArray>& arr) {
    if (IsSubColumnsV2()) {
        const auto* header = GetColumnPayloadHeader(columnIndex);
        YDB_LOG_VERIFY_OR_THROW(header && arr);
        YDB_LOG_VERIFY_OR_THROW(arr->GetRecordsCount() == GetRecordsCount());
        YDB_LOG_VERIFY_OR_THROW(arr->GetDataType()->Equals(
            NSubColumns::GetArrowTypeForValueType(static_cast<NSubColumns::EValueType>(header->GetProto().GetValueType()))));
    }
    PartialColumnsData.AddColumn(columnIndex, arr);
}

void TSubColumnsPartialArray::AddOthers(NSubColumns::TOthersData data) {
    YDB_LOG_VERIFY_OR_THROW(!OthersData);
    YDB_LOG_VERIFY_OR_THROW(!IsSubColumnsV2() || GetOthersPayloadHeader());
    OthersData = std::move(data);
}

void TSubColumnsPartialArray::InitOthers(const TString& blob, const TChunkConstructionData& externalInfo,
    const std::shared_ptr<NArrow::TColumnFilter>& applyFilter, const bool deserialize) {
    YDB_LOG_VERIFY_OR_THROW(!OthersData);
    const auto& header = GetHeader();
    auto container = NSubColumns::TConstructor::BuildOthersContainer(blob, header.GetAddressesProto(), externalInfo, deserialize);
    OthersData = NSubColumns::TOthersData(header.GetOtherStats(), container.DetachResult());
    if (applyFilter) {
        OthersData = OthersData->ApplyFilter(*applyFilter, Settings);
    }
    StoreOthersString = blob;
}

TConclusion<std::shared_ptr<NSubColumns::TJsonPathAccessor>> TSubColumnsPartialArray::GetPathAccessor(
    const NSubColumns::TParsedJsonPath& parsedPath, const ui32 recordsCount) const {
    if (IsSubColumnsV2()) {
        return GetV2PathAccessor(parsedPath, recordsCount);
    }
    const auto& header = GetHeader();
    const auto& headerStats = header.GetColumnStats();
    auto columnsResult = headerStats.ResolvePath(parsedPath, [this](const ui32 columnIndex) {
        return PartialColumnsData.HasColumn(columnIndex);
    });
    if (columnsResult.IsFail()) {
        return TConclusionStatus::Fail(columnsResult.GetErrorMessage());
    }
    auto columnsPath = columnsResult.DetachResult();
    std::optional<NSubColumns::TDictStats::TResolvedPath> othersPath;
    if (OthersData) {
        auto othersResult = OthersData->GetStats().ResolvePath(parsedPath);
        if (othersResult.IsFail()) {
            return TConclusionStatus::Fail(othersResult.GetErrorMessage());
        }
        othersPath = othersResult.DetachResult();
    }
    if (othersPath && (!columnsPath || !NSubColumns::TDictStats::TResolvedPath::IsBetterOrEqualMatchThan(*columnsPath, *othersPath))) {
        return OthersData->GetPathAccessor(std::move(*othersPath), recordsCount);
    }
    if (columnsPath) {
        return std::make_shared<NSubColumns::TJsonPathAccessor>(
            PartialColumnsData.GetAccessorVerified(columnsPath->ColumnIndex), std::move(columnsPath->RemainingPath), columnsPath->ValueType);
    }
    auto headerColumnsResult = header.GetColumnStats().ResolvePath(parsedPath);
    if (headerColumnsResult.IsFail()) {
        return TConclusionStatus::Fail(headerColumnsResult.GetErrorMessage());
    }
    auto headerOthersResult = header.GetOtherStats().ResolvePath(parsedPath);
    if (headerOthersResult.IsFail()) {
        return TConclusionStatus::Fail(headerOthersResult.GetErrorMessage());
    }
    // A matching path must be loaded before accessor creation.
    // Fetch planning and lookup use the same canonical path resolution.
    YDB_LOG_VERIFY_OR_THROW(!headerColumnsResult.DetachResult());
    YDB_LOG_VERIFY_OR_THROW(OthersData || !headerOthersResult.DetachResult());
    return NSubColumns::TOthersData::BuildEmptyPathAccessor(recordsCount);
}

TConclusion<std::shared_ptr<NSubColumns::TJsonPathAccessor>> TSubColumnsPartialArray::GetV2PathAccessor(
    const NSubColumns::TParsedJsonPath& parsedPath, const ui32 recordsCount) const {
    auto columnsPath = GetReadLayout().ResolvePath(parsedPath, [this](const auto& address) {
        return address.IsColumn && PartialColumnsData.HasColumn(address.Index) && HasV2PathValues(address);
    });
    std::optional<NSubColumns::TDictStats::TResolvedPath> othersPath;
    if (OthersData) {
        auto result = OthersData->GetStats().ResolvePath(parsedPath);
        if (result.IsFail()) {
            return result;
        }
        othersPath = result.DetachResult();
    }
    if (othersPath && (!columnsPath || othersPath->RemainingPath.size() < columnsPath->RemainingPath.size())) {
        return OthersData->GetPathAccessor(std::move(*othersPath), recordsCount);
    }
    if (columnsPath) {
        const ui32 index = columnsPath->Address.Index;
        return std::make_shared<NSubColumns::TJsonPathAccessor>(PartialColumnsData.GetAccessorVerified(index),
            std::move(columnsPath->RemainingPath),
            static_cast<NSubColumns::EValueType>(GetColumnPayloadHeader(index)->GetProto().GetValueType()));
    }
    if (ResolveV2Path(parsedPath)) {
        return TConclusionStatus::Fail("SubColumns V2 matching path must be loaded before accessor creation");
    }
    return NSubColumns::TOthersData::BuildEmptyPathAccessor(recordsCount);
}

}   // namespace NKikimr::NArrow::NAccessor
