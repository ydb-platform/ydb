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
    std::vector<std::shared_ptr<NSubColumns::TJsonPathAccessor>> accessors;
    bool hasNotLoadedMatch = false;
    for (auto&& match : NSubColumns::ResolvePathMatches(Header.GetColumnStats(), Header.GetOtherStats(), parsedPath)) {
        auto& path = match.Path;
        if (!IsLoaded(match)) {
            hasNotLoadedMatch = true;
        } else if (match.IsColumn) {
            accessors.emplace_back(std::make_shared<NSubColumns::TJsonPathAccessor>(
                PartialColumnsData.GetAccessorVerified(path.ColumnIndex), std::move(path.RemainingPath), path.ValueType));
        } else if (const auto keyIndex =
                       OthersData->GetStats().GetExactKeyIndexOptional(Header.GetOtherStats().GetColumnName(path.ColumnIndex))) {
            // Filter and slice renumber the keys left in Others, so the index from the header cannot be used here.
            path.ColumnIndex = *keyIndex;
            accessors.emplace_back(OthersData->GetPathAccessor(std::move(path), recordsCount));
        }
    }
    if (accessors.empty()) {
        // A matching path must be loaded before accessor creation.
        // Fetch planning and lookup use the same canonical path resolution.
        YDB_LOG_VERIFY_OR_THROW(!hasNotLoadedMatch);
        return NSubColumns::TOthersData::BuildEmptyPathAccessor(recordsCount);
    }
    return NSubColumns::MergePathAccessors(accessors);
}

}   // namespace NKikimr::NArrow::NAccessor
