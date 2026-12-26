#pragma once

#include <ydb/core/formats/arrow/accessor/common/value_type.h>

#include <ydb/core/formats/arrow/accessor/abstract/accessor.h>
#include <ydb/library/conclusion/result.h>
#include <ydb/library/conclusion/verify/verify.h>
#include <yql/essentials/minikql/jsonpath/parser/parser.h>
#include <ydb/library/accessor/accessor.h>

#include <util/generic/string.h>
#include <util/generic/vector.h>

#include <memory>
#include <functional>
#include <optional>
#include <utility>

namespace NKikimr::NArrow::NAccessor::NSubColumns {

// Should be in JSONPath (Query Expressions for JSON) format (RFC: https://datatracker.ietf.org/doc/html/rfc9535)
using TJsonPath = TString;
using TJsonPathBuf = TStringBuf;

TString QuoteJsonItem(TStringBuf item);
void AppendSubcolumnName(TString& currentPrefix, TStringBuf item);
TString BuildSubcolumnName(TStringBuf currentPrefix, TStringBuf item);
size_t EstimateSubcolumnNameSize(TStringBuf path, size_t pathItemsCount);
TJsonPath ToJsonPath(TStringBuf path);

struct TSplittedJsonPath {
    TVector<TString> PathItems;
    TVector<NYql::NJsonPath::EJsonPathItemType> PathTypes;
    TVector<TJsonPathBuf::size_type> StartPositions;
};

struct TParsedJsonPath {
    TJsonPathBuf Source;
    TSplittedJsonPath Items;
};

struct TSubColumnPathMatch {
    ui32 ColumnIndex;
    TString RemainingPath;
};

template <class TLookup>
std::optional<TSubColumnPathMatch> ResolveSubColumnPath(const TParsedJsonPath& jsonPath, const TLookup& findAvailableIndex) {
    const auto& [pathItems, pathTypes, startPositions] = jsonPath.Items;
    YDB_LOG_VERIFY_OR_THROW(pathItems.size() == pathTypes.size());
    YDB_LOG_VERIFY_OR_THROW(pathItems.size() == startPositions.size());

    TString columnName;
    columnName.reserve(EstimateSubcolumnNameSize(jsonPath.Source, pathItems.size()));
    std::optional<ui32> columnIndex;
    ui32 matchedItemsCount = 0;
    for (ui32 i = 0; i < pathItems.size(); ++i) {
        if (pathTypes[i] != NYql::NJsonPath::EJsonPathItemType::MemberAccess) {
            break;
        }
        AppendSubcolumnName(columnName, pathItems[i]);
        if (auto index = findAvailableIndex(columnName)) {
            columnIndex = index;
            matchedItemsCount = i + 1;
        }
    }
    if (!columnIndex) {
        return std::nullopt;
    }

    TString remainingPath;
    // strict is required, because there is a memory problem in NYql::NJsonPath::ExecuteJsonPath with lax and BinaryJson
    if (matchedItemsCount < startPositions.size()) {
        remainingPath = "strict $" + TString(jsonPath.Source.data() + startPositions[matchedItemsCount],
                                         jsonPath.Source.size() - startPositions[matchedItemsCount]);
    }
    return TSubColumnPathMatch{ *columnIndex, std::move(remainingPath) };
}

TConclusion<TParsedJsonPath> ParseJsonPathAsSubcolumn(TJsonPathBuf jsonPath);

TConclusionStatus ValidateSubcolumnPath(TJsonPathBuf jsonPath);

inline bool IsValidSubcolumnPath(TJsonPathBuf jsonPath) {
    return ValidateSubcolumnPath(jsonPath).IsSuccess();
}

TString ToSubcolumnName(TStringBuf path);


class TJsonPathAccessor {
    YDB_READONLY_DEF(std::shared_ptr<IChunkedArray>, ChunkedArrayAccessor);
    YDB_READONLY_DEF(TString, RemainingPath);
    YDB_READONLY(EValueType, ValueType, EValueType::BinaryJson);
    NYql::NJsonPath::TJsonPathPtr RemainingPathPtr;

public:
    using TValuesVisitor = std::function<void(const std::optional<TStringBuf>& value)>;

    TJsonPathAccessor(std::shared_ptr<IChunkedArray> accessor, TString remainingPath, EValueType valueType);

    std::shared_ptr<IChunkedArray> GetNativeStringArray() const;
    void VisitValues(const TValuesVisitor& visitor) const;

    bool IsValid() const {
        return ChunkedArrayAccessor != nullptr;
    }

    ui64 GetRecordsCount() const {
        return ChunkedArrayAccessor ? ChunkedArrayAccessor->GetRecordsCount() : 0;
    }
};

} // namespace NKikimr::NArrow::NAccessor::NSubColumns
