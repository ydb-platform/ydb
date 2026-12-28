#include "constructor.h"
#include "partial.h"
#include <ydb/library/conclusion/verify/verify.h>

namespace NKikimr::NArrow::NAccessor {

void TSubColumnsPartialArray::InitOthers(const TString& blob, const TChunkConstructionData& externalInfo,
    const std::shared_ptr<NArrow::TColumnFilter>& applyFilter, const bool deserialize) {
    YDB_LOG_VERIFY_OR_THROW(!OthersData);
    auto container = NSubColumns::TConstructor::BuildOthersContainer(blob, Header.GetAddressesProto(), externalInfo, deserialize);
    OthersData = NSubColumns::TOthersData(Header.GetOtherStats(), container.DetachResult());
    if (applyFilter) {
        OthersData = OthersData->ApplyFilter(*applyFilter, Settings);
    }
    StoreOthersString = blob;
}

TConclusion<std::shared_ptr<NSubColumns::TJsonPathAccessor>> TSubColumnsPartialArray::GetPathAccessor(
    const NSubColumns::TParsedJsonPath& parsedPath, const ui32 recordsCount) const {
    const auto& headerStats = Header.GetColumnStats();
    auto columnsResult = headerStats.ResolvePath(parsedPath, [this](const ui32 columnIndex) {
        return Header.IsSubColumnsV2() || PartialColumnsData.HasColumn(columnIndex);
    });
    if (columnsResult.IsFail()) {
        return TConclusionStatus::Fail(columnsResult.GetErrorMessage());
    }
    auto columnsPath = columnsResult.DetachResult();
    std::optional<NSubColumns::TDictStats::TResolvedPath> othersPath;
    if (Header.IsSubColumnsV2() || OthersData) {
        auto othersResult = Header.GetOtherStats().ResolvePath(parsedPath);
        if (othersResult.IsFail()) {
            return TConclusionStatus::Fail(othersResult.GetErrorMessage());
        }
        othersPath = othersResult.DetachResult();
    }
    if (othersPath && (!columnsPath || !NSubColumns::TDictStats::TResolvedPath::IsBetterOrEqualMatchThan(*columnsPath, *othersPath))) {
        YDB_LOG_ENSURE(OthersData);
        const auto index = OthersData->GetStats().GetExactKeyIndexOptional(Header.GetOtherStats().GetColumnName(othersPath->ColumnIndex));
        if (!index) {
            return NSubColumns::TOthersData::BuildEmptyPathAccessor(recordsCount);
        }
        othersPath->ColumnIndex = *index;
        return OthersData->GetPathAccessor(std::move(*othersPath), recordsCount);
    }
    if (columnsPath) {
        YDB_LOG_ENSURE(PartialColumnsData.HasColumn(columnsPath->ColumnIndex) && columnsPath->ValueType);
        return std::make_shared<NSubColumns::TJsonPathAccessor>(PartialColumnsData.GetAccessorVerified(columnsPath->ColumnIndex),
            std::move(columnsPath->RemainingPath), *columnsPath->ValueType);
    }
    auto headerColumnsResult = Header.GetColumnStats().ResolvePath(parsedPath);
    if (headerColumnsResult.IsFail()) {
        return TConclusionStatus::Fail(headerColumnsResult.GetErrorMessage());
    }
    auto headerOthersResult = Header.GetOtherStats().ResolvePath(parsedPath);
    if (headerOthersResult.IsFail()) {
        return TConclusionStatus::Fail(headerOthersResult.GetErrorMessage());
    }
    YDB_LOG_ENSURE(!headerColumnsResult.DetachResult());
    YDB_LOG_ENSURE(!headerOthersResult.DetachResult());
    return NSubColumns::TOthersData::BuildEmptyPathAccessor(recordsCount);
}

std::shared_ptr<TSubColumnsPartialArray> TSubColumnsPartialArray::WithHeader(const TSubColumnsHeader& header) const {
    auto result = std::make_shared<TSubColumnsPartialArray>(
        header, TPartialColumnsData(PartialColumnsData), std::optional(OthersData), GetDataType(), GetRecordsCount(), Settings);
    result->StoreOthersString = StoreOthersString;
    return result;
}

}   // namespace NKikimr::NArrow::NAccessor
