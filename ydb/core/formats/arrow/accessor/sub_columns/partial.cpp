#include "partial.h"

#include <ydb/library/conclusion/verify/verify.h>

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

TSubColumnsPartialArray::TSubColumnsPartialArray(TSubColumnsHeader&& header, const ui32 recordsCount,
    const std::shared_ptr<arrow::DataType>& dataType, const NSubColumns::TSettings& settings)
    : TBase(recordsCount, EType::SubColumnsPartialArray, dataType)
    , Header(std::move(header))
    , Settings(settings)
{
}

TSubColumnsPartialArray::TSubColumnsPartialArray(const TSubColumnsHeader& header, TPartialColumnsData&& columnsData,
    std::optional<NSubColumns::TOthersData>&& othersData, const std::shared_ptr<arrow::DataType>& dataType, const ui32 recordsCount,
    const NSubColumns::TSettings& settings)
    : TBase(recordsCount, EType::SubColumnsPartialArray, dataType)
    , Header(header)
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
    return std::make_shared<TSubColumnsPartialArray>(
        Header, PartialColumnsData.ApplyFilter(filter), std::move(others), GetDataType(), filter.GetFilteredCountVerified(), Settings);
}

std::shared_ptr<IChunkedArray> TSubColumnsPartialArray::DoISlice(const ui32 offset, const ui32 count) const {
    std::optional<NSubColumns::TOthersData> others;
    if (OthersData) {
        others = OthersData->Slice(offset, count, Settings);
    }
    return std::make_shared<TSubColumnsPartialArray>(
        Header, PartialColumnsData.Slice(offset, count), std::move(others), GetDataType(), count, Settings);
}

TConclusion<std::optional<TSubColumnsPartialArray::TResolvedPath>> TSubColumnsPartialArray::ResolvePath(
    const NSubColumns::TParsedJsonPath& path) const {
    auto column = NSubColumns::ResolveSubColumnPath(path, [this](const TString& name) -> std::optional<ui32> {
        const auto index = Header.FindColumnIndex(name);
        return index && !Header.IsColumnEmpty(*index) && !PartialColumnsData.IsColumnEmpty(*index) ? index : std::nullopt;
    });
    auto other = NSubColumns::ResolveSubColumnPath(path, [this](const TString& name) {
        return OthersData ? OthersData->GetStats().GetExactKeyIndexOptional(std::string_view(name.data(), name.size()))
                          : Header.FindOtherIndex(name);
    });
    if (!other || (column && column->RemainingPath.size() <= other->RemainingPath.size())) {
        return column ? std::optional<TResolvedPath>(TResolvedPath{ std::move(*column), true }) : std::nullopt;
    }
    return TResolvedPath{ std::move(*other), false };
}

TSubColumnsPartialArray::TSubColumnsHeader& TSubColumnsPartialArray::MutableHeader() {
    return Header;
}

bool TSubColumnsPartialArray::NeedFetch(const std::string_view colName) const {
    const TString jsonPath = NSubColumns::ToJsonPath(colName);
    auto parsed = NSubColumns::ParseJsonPath(jsonPath);
    YDB_LOG_ENSURE(parsed.IsSuccess(), { "column", colName }, { "error", parsed.GetErrorMessage() });
    auto pathResult = ResolvePath(parsed.GetResult());
    YDB_LOG_ENSURE(pathResult.IsSuccess(), { "column", colName }, { "error", pathResult.GetErrorMessage() });
    const auto path = pathResult.DetachResult();
    return path && (path->IsColumn ? !PartialColumnsData.HasColumn(path->Path.ColumnIndex) : !OthersData);
}

void TSubColumnsPartialArray::AddColumn(const ui32 columnIndex, const std::shared_ptr<IChunkedArray>& arr) {
    PartialColumnsData.AddColumn(columnIndex, arr);
}

TConclusionStatus TSubColumnsPartialArray::InitOthers(const TString& blob, const TChunkConstructionData& externalInfo,
    const std::shared_ptr<NArrow::TColumnFilter>& applyFilter, const bool deserialize) {
    YDB_LOG_ENSURE(!OthersData);
    auto others = Header.ReadOthers(blob, externalInfo, deserialize);
    if (others.IsFail()) {
        return others;
    }
    OthersData = others.DetachResult();
    if (applyFilter) {
        OthersData = OthersData->ApplyFilter(*applyFilter, Settings);
    }
    StoreOthersString = blob;
    return TConclusionStatus::Success();
}

NSubColumns::TReadRange TSubColumnsPartialArray::GetColumnReadRange(const ui32 colIndex) const {
    return Header.GetColumnReadRange(colIndex);
}

TConclusion<std::shared_ptr<NSubColumns::TJsonPathAccessor>> TSubColumnsPartialArray::GetPathAccessor(
    const NSubColumns::TParsedJsonPath& parsedPath, const ui32 recordsCount) const {
    auto columnsPath = NSubColumns::ResolveSubColumnPath(parsedPath, [this](const TString& name) -> std::optional<ui32> {
        const auto index = Header.FindColumnIndex(name);
        return index && !Header.IsColumnEmpty(*index) && PartialColumnsData.HasColumn(*index) && !PartialColumnsData.IsColumnEmpty(*index)
                   ? index
                   : std::nullopt;
    });
    std::optional<NSubColumns::TDictStats::TResolvedPath> othersPath;
    if (OthersData) {
        auto othersResult = OthersData->GetStats().ResolvePath(parsedPath);
        if (othersResult.IsFail()) {
            return othersResult;
        }
        othersPath = othersResult.DetachResult();
    }
    if (othersPath && (!columnsPath || othersPath->RemainingPath.size() < columnsPath->RemainingPath.size())) {
        return OthersData->GetPathAccessor(std::move(*othersPath), recordsCount);
    }
    if (columnsPath) {
        const auto& array = PartialColumnsData.GetAccessorVerified(columnsPath->ColumnIndex);
        NSubColumns::EValueType valueType;
        switch (array->GetDataType()->id()) {
            case arrow::Type::BINARY:
                valueType = NSubColumns::EValueType::BinaryJson;
                break;
            case arrow::Type::STRING:
                valueType = NSubColumns::EValueType::String;
                break;
            case arrow::Type::DOUBLE:
                valueType = NSubColumns::EValueType::Double;
                break;
            case arrow::Type::BOOL:
                valueType = NSubColumns::EValueType::Bool;
                break;
            default:
                return TConclusionStatus::Fail("Unsupported subcolumn value type");
        }
        return std::make_shared<NSubColumns::TJsonPathAccessor>(array, std::move(columnsPath->RemainingPath), valueType);
    }
    auto path = ResolvePath(parsedPath);
    if (path.IsFail()) {
        return path;
    }
    if (path.GetResult()) {
        return TConclusionStatus::Fail("Matching subcolumn must be loaded before accessor creation");
    }
    return NSubColumns::TOthersData::BuildEmptyPathAccessor(recordsCount);
}

}   // namespace NKikimr::NArrow::NAccessor
