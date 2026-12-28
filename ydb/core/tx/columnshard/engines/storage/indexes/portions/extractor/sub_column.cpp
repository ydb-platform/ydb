#include "sub_column.h"

#include <ydb/core/formats/arrow/accessor/sub_columns/accessor.h>

namespace NKikimr::NOlap::NIndexes {

namespace {

NArrow::NAccessor::NSubColumns::TParsedJsonPath ParseIndexPath(const TStringBuf jsonPath) {
    auto result = NArrow::NAccessor::NSubColumns::ParseJsonPathAsSubcolumn(jsonPath);
    YDB_LOG_VERIFY(result.IsSuccess(),
        {"path", jsonPath},
        {"error", result.GetErrorMessage()});
    return result.DetachResult();
}

}   // namespace

void TSubColumnDataExtractor::DoVisitAll(const std::shared_ptr<NArrow::NAccessor::IChunkedArray>& dataArray,
    const TChunkVisitor& /*chunkVisitor*/, const TRecordVisitor& recordVisitor) const {
    YDB_LOG_VERIFY(dataArray->GetType() == NArrow::NAccessor::IChunkedArray::EType::SubColumnsArray);
    const auto subColumns = std::static_pointer_cast<NArrow::NAccessor::TSubColumnsArray>(dataArray);
    const auto jsonPath = NArrow::NAccessor::NSubColumns::ToJsonPath(SubColumnName);
    // The index must cover exactly the values a scan gets for this path, including those nested in a stored prefix.
    const auto accessor = subColumns->GetPathAccessor(ParseIndexPath(jsonPath), subColumns->GetRecordsCount());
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
    for (const auto& match : NArrow::NAccessor::NSubColumns::ResolvePathMatches(columnStats, otherStats, ParseIndexPath(jsonPath))) {
        result[NRequest::TOriginalDataAddress::CalcSubColumnHash(SubColumnName)] +=
            (match.IsColumn ? columnStats : otherStats).GetColumnRecordsCount(match.Path.ColumnIndex);
    }
    return result;
}

}   // namespace NKikimr::NOlap::NIndexes
