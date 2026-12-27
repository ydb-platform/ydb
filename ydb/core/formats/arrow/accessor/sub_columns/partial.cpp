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
    const auto path = ResolvePath(parsedPath, !PendingPaths);
    if (!path) {
        YDB_LOG_ENSURE(!ResolvePath(parsedPath));
        return NSubColumns::TOthersData::BuildEmptyPathAccessor(recordsCount);
    }
    YDB_LOG_ENSURE(path->HasData, {"path", path->Name});
    const auto& stats = path->IsColumn ? Header.GetColumnStats() : OthersData->GetStats();
    const auto index = stats.GetExactKeyIndexOptional(path->Name);
    YDB_LOG_ENSURE(index);
    auto resolved = stats.ResolvePath(parsedPath, [index](const ui32 columnIndex) {
        return columnIndex == *index;
    });
    if (resolved.IsFail()) {
        return TConclusionStatus::Fail(resolved.GetErrorMessage());
    }
    auto valuePath = resolved.DetachResult();
    YDB_LOG_ENSURE(valuePath);
    if (path->IsColumn) {
        return std::make_shared<NSubColumns::TJsonPathAccessor>(PartialColumnsData.GetAccessorVerified(*index),
            std::move(valuePath->RemainingPath), valuePath->ValueType);
    }
    return OthersData->GetPathAccessor(std::move(*valuePath), recordsCount);
}

std::optional<TSubColumnsPartialArray::TPath> TSubColumnsPartialArray::ResolvePath(
    const NSubColumns::TParsedJsonPath& parsedPath, const bool onlyLoaded) const {
    const auto& items = parsedPath.Items;
    YDB_LOG_ENSURE(items.PathItems.size() == items.PathTypes.size());
    const auto& columnStats = Header.GetColumnStats();
    const auto& otherStats = OthersData ? OthersData->GetStats() : Header.GetOtherStats();
    TString name;
    std::optional<TPath> result;
    for (ui32 i = 0; i < items.PathItems.size(); ++i) {
        if (items.PathTypes[i] != NYql::NJsonPath::EJsonPathItemType::MemberAccess) {
            break;
        }
        NSubColumns::AppendSubcolumnName(name, items.PathItems[i]);
        if (PendingPaths) {
            if (const auto pending = PendingPaths->find(name); pending != PendingPaths->end()) {
                if (!onlyLoaded) {
                    result = TPath{ name, pending->second, false };
                }
                continue;
            }
        }
        if (const auto index = columnStats.GetExactKeyIndexOptional(name)) {
            const bool hasData = PartialColumnsData.HasColumn(*index);
            if (PendingPaths && hasData) {
                const auto& array = PartialColumnsData.GetAccessorVerified(*index);
                if (array->GetRecordsCount() == array->GetNullsCount()) {
                    continue;
                }
            }
            if (!onlyLoaded || hasData) {
                result = TPath{ name, true, hasData };
            }
        } else if ((!onlyLoaded || OthersData) && otherStats.GetExactKeyIndexOptional(name)) {
            result = TPath{ name, false, OthersData.has_value() };
        }
    }
    return result;
}

const std::shared_ptr<const TSubColumnsPartialArray::TPendingPaths>& TSubColumnsPartialArray::GetPendingPaths() const {
    return PendingPaths;
}

std::shared_ptr<TSubColumnsPartialArray> TSubColumnsPartialArray::WithHeader(
    const TSubColumnsHeader& header, std::shared_ptr<const TPendingPaths> pendingPaths) const {
    TPartialColumnsData columns;
    for (ui32 index = 0; index < Header.GetColumnStats().GetColumnsCount(); ++index) {
        if (PartialColumnsData.HasColumn(index)) {
            const auto mappedIndex = header.GetColumnStats().GetExactKeyIndexOptional(Header.GetColumnStats().GetColumnName(index));
            YDB_LOG_ENSURE(mappedIndex);
            columns.AddColumn(*mappedIndex, PartialColumnsData.GetAccessorVerified(index));
        }
    }
    auto result = std::make_shared<TSubColumnsPartialArray>(
        header, std::move(columns), std::optional(OthersData), GetDataType(), GetRecordsCount(), Settings, std::move(pendingPaths));
    result->StoreOthersString = StoreOthersString;
    return result;
}

void TSubColumnsPartialArray::SetOthers(NSubColumns::TOthersData others) {
    YDB_LOG_ENSURE(!OthersData);
    OthersData = std::move(others);
}

}   // namespace NKikimr::NArrow::NAccessor
