#pragma once

#include <ydb/core/formats/arrow/accessor/common/value_type.h>

#include <ydb/core/formats/arrow/accessor/abstract/accessor.h>
#include <ydb/library/conclusion/result.h>
#include <yql/essentials/minikql/jsonpath/parser/parser.h>
#include <ydb/library/accessor/accessor.h>

#include <util/generic/string.h>
#include <util/generic/vector.h>

#include <memory>
#include <functional>
#include <vector>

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

// Combines accessors of one JSONPath over different stored columns of the same rows:
// every row takes its value from the first accessor that has one.
std::shared_ptr<TJsonPathAccessor> MergePathAccessors(const std::vector<std::shared_ptr<TJsonPathAccessor>>& accessors);

} // namespace NKikimr::NArrow::NAccessor::NSubColumns
