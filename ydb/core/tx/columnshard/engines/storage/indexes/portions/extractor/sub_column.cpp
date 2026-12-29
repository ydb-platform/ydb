#include "sub_column.h"

#include <ydb/core/formats/arrow/accessor/sub_columns/accessor.h>

#include <algorithm>

namespace NKikimr::NOlap::NIndexes {

namespace {

NArrow::NAccessor::NSubColumns::TParsedJsonPath ParseIndexPath(const TStringBuf jsonPath) {
    auto result = NArrow::NAccessor::NSubColumns::ParseJsonPathAsSubcolumn(jsonPath);
    YDB_LOG_VERIFY(result.IsSuccess(),
        {"path", jsonPath},
        {"error", result.GetErrorMessage()});
    return result.DetachResult();
}

std::vector<NArrow::NAccessor::NSubColumns::TResolvedPathMatch> ResolveIndexPath(
    const NArrow::NAccessor::TSubColumnsArray& subColumns, const NArrow::NAccessor::NSubColumns::TParsedJsonPath& path) {
    // A subscript is an arbitrary expression, e.g. ["0".double()], that is not safe to execute while building an index.
    if (std::ranges::find(path.Items.PathTypes, NYql::NJsonPath::EJsonPathItemType::ArrayAccess) != path.Items.PathTypes.end()) {
        return {};
    }
    return NArrow::NAccessor::NSubColumns::ResolvePathMatches(
        subColumns.GetColumnsData().GetStats(), subColumns.GetOthersData().GetStats(), path);
}

}   // namespace

void TSubColumnDataExtractor::DoVisitAll(const std::shared_ptr<NArrow::NAccessor::IChunkedArray>& dataArray,
    const TChunkVisitor& /*chunkVisitor*/, const TRecordVisitor& recordVisitor) const {
    YDB_LOG_VERIFY(dataArray->GetType() == NArrow::NAccessor::IChunkedArray::EType::SubColumnsArray);
    const auto subColumns = std::static_pointer_cast<NArrow::NAccessor::TSubColumnsArray>(dataArray);
    const auto jsonPath = NArrow::NAccessor::NSubColumns::ToJsonPath(SubColumnName);
    const auto parsedPath = ParseIndexPath(jsonPath);
    const auto matches = ResolveIndexPath(*subColumns, parsedPath);
    if (matches.empty()) {
        return;
    }
    if (matches.size() == 1 && matches.front().Path.RemainingPath.empty()) {
        // The only source holds the values themselves: read them in place, without expanding a dictionary.
        const ui32 keyIndex = matches.front().Path.ColumnIndex;
        if (matches.front().IsColumn) {
            for (auto iterator = subColumns->GetColumnsData().BuildIterator(keyIndex); iterator.IsValid(); iterator.Next()) {
                recordVisitor(iterator.GetValue(), 0);
            }
        } else {
            for (auto iterator = subColumns->GetOthersData().BuildIterator(); iterator.IsValid(); iterator.Next()) {
                if (iterator.GetKeyIndex() == keyIndex) {
                    recordVisitor(iterator.GetValue(), 0);
                }
            }
        }
        return;
    }
    // The index must cover exactly the values a scan gets for this path, including those nested in a stored prefix.
    const auto accessor = subColumns->GetPathAccessor(parsedPath, subColumns->GetRecordsCount());
    YDB_LOG_VERIFY(accessor.IsSuccess(),
        {"path", jsonPath},
        {"error", accessor.GetErrorMessage()});
    accessor.GetResult()->VisitValues([&](const std::optional<TStringBuf>& value) {
        if (value) {
            recordVisitor(NArrow::NAccessor::TJsonValueView::OfString(*value), 0);
        }
    });
}

THashMap<ui64, ui32> TSubColumnDataExtractor::DoGetIndexHitsCount(const std::shared_ptr<NArrow::NAccessor::IChunkedArray>& dataArray) const {
    YDB_LOG_VERIFY(dataArray->GetType() == NArrow::NAccessor::IChunkedArray::EType::SubColumnsArray);
    const auto subColumns = std::static_pointer_cast<NArrow::NAccessor::TSubColumnsArray>(dataArray);
    const auto& columnStats = subColumns->GetColumnsData().GetStats();
    const auto& otherStats = subColumns->GetOthersData().GetStats();
    const auto jsonPath = NArrow::NAccessor::NSubColumns::ToJsonPath(SubColumnName);
    THashMap<ui64, ui32> result;
    for (const auto& match : ResolveIndexPath(*subColumns, ParseIndexPath(jsonPath))) {
        result[NRequest::TOriginalDataAddress::CalcSubColumnHash(SubColumnName)] +=
            (match.IsColumn ? columnStats : otherStats).GetColumnRecordsCount(match.Path.ColumnIndex);
    }
    return result;
}

}   // namespace NKikimr::NOlap::NIndexes
