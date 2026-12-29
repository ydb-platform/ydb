#include "json_value_path.h"
#include <ydb/core/formats/arrow/accessor/common/types.h>

#include <arrow/array/array_binary.h>
#include <ydb/core/formats/arrow/accessor/common/json_value_view.h>
#include <ydb/core/formats/arrow/accessor/plain/accessor.h>
#include <ydb/library/actors/core/log.h>
#include <yql/essentials/minikql/jsonpath/jsonpath.h>
#include <yql/essentials/types/binary_json/read.h>
#include <util/charset/utf8.h>

#include <algorithm>
#include <ranges>
#include <ydb/library/conclusion/verify/verify.h>

namespace NKikimr::NArrow::NAccessor::NSubColumns {

namespace {

void AppendQuotedJsonItem(TString& result, const TStringBuf item) {
    result.append("\"");

    for (char ch : item) {
        if (ch == '"') {
            result.append("\\\"");
        } else if (ch == '\\') {
            result.append("\\\\");
        } else {
            result.append(1, ch);
        }
    }

    result.append("\"");
}

}

TString QuoteJsonItem(const TStringBuf item) {
    TString result;
    result.reserve(item.size() + 2);
    AppendQuotedJsonItem(result, item);
    return result;
}

void AppendSubcolumnName(TString& currentPrefix, const TStringBuf item) {
    if (!currentPrefix.empty()) {
        currentPrefix.append(".");
    }
    AppendQuotedJsonItem(currentPrefix, item);
}

TString BuildSubcolumnName(const TStringBuf currentPrefix, const TStringBuf item) {
    TString result(currentPrefix);
    AppendSubcolumnName(result, item);
    return result;
}

size_t EstimateSubcolumnNameSize(const TStringBuf path, const size_t pathItemsCount) {
    // Every canonical member adds a pair of quotes.
    return path.size() + 2 * pathItemsCount;
}

TJsonPath ToJsonPath(TStringBuf path) {
    if (!path.StartsWith('"')) {
        return TString("$.") + QuoteJsonItem(path);
    }
    return TString("$.") + path;
}

namespace {

struct TJsonPathSplitSettings {
    bool FillTypes = false;
    bool FillStartPositions = false;
};

TConclusion<TSplittedJsonPath> SplitJsonPath(TJsonPathBuf jsonPath, const TJsonPathSplitSettings& settings) {
    NYql::TIssues issues;
    auto path = NYql::NJsonPath::ParseJsonPath(jsonPath, issues, 5);
    if (!path) {
        return TConclusionStatus::Fail(issues.ToOneLineString());
    }

    TVector<size_t> codepointByteOffsets;
    codepointByteOffsets.reserve(jsonPath.size());
    TVector<size_t> lineStarts{0};
    for (size_t bytePos = 0; bytePos < jsonPath.size(); ++bytePos) {
        if (!IsUTF8ContinuationByte(static_cast<unsigned char>(jsonPath[bytePos]))) {
            codepointByteOffsets.push_back(bytePos);
            if (jsonPath[bytePos] == '\n') {
                lineStarts.push_back(codepointByteOffsets.size());
            }
        }
    }

    NYql::NJsonPath::TJsonPathReader reader(path);
    auto it = &reader.ReadFirst();
    auto prevPos = jsonPath.size();
    TSplittedJsonPath result;

    while (it->Type == NYql::NJsonPath::EJsonPathItemType::MemberAccess || it->Type == NYql::NJsonPath::EJsonPathItemType::ArrayAccess) {
        auto currentPos = codepointByteOffsets[lineStarts[it->Pos.Row - 1] + it->Pos.Column];
        if (settings.FillTypes) {
            result.PathTypes.push_back(it->Type);
        }
        if (settings.FillStartPositions) {
            result.StartPositions.push_back(currentPos);
        }

        if (it->Type == NYql::NJsonPath::EJsonPathItemType::ArrayAccess) {
            if (currentPos >= jsonPath.size() || prevPos < currentPos) {
                return TConclusionStatus::Fail("Invalid path: " + TString(jsonPath.data(), jsonPath.size()));
            }
            result.PathItems.push_back(TString(jsonPath.data() + currentPos, prevPos - currentPos));
        } else {
            auto val = it->GetString();
            result.PathItems.push_back(TString(val.data(), val.size()));
        }

        prevPos = currentPos;
        it = &reader.ReadInput(*it);
    }

    if (it->Type != NYql::NJsonPath::EJsonPathItemType::ContextObject) {
        return TConclusionStatus::Fail("Unsupported path: " + TString(jsonPath.data(), jsonPath.size()));
    }

    std::ranges::reverse(result.PathItems);
    if (settings.FillTypes) {
        std::ranges::reverse(result.PathTypes);
    }
    if (settings.FillStartPositions) {
        std::ranges::reverse(result.StartPositions);
    }

    return result;
}

} // namespace

TConclusion<TParsedJsonPath> ParseJsonPathAsSubcolumn(const TJsonPathBuf jsonPath) {
    auto result = SplitJsonPath(jsonPath, TJsonPathSplitSettings{.FillTypes = true, .FillStartPositions = true});
    if (result.IsFail()) {
        return TConclusionStatus::Fail(result.GetErrorMessage());
    }
    return TParsedJsonPath{jsonPath, result.DetachResult()};
}

TConclusionStatus ValidateSubcolumnPath(TJsonPathBuf jsonPath) {
    const auto result = SplitJsonPath(jsonPath, TJsonPathSplitSettings{.FillTypes = false, .FillStartPositions = false});
    if (result.IsSuccess()) {
        return TConclusionStatus::Success();
    }
    return TConclusionStatus::Fail(result.GetErrorMessage());
}

TString ToSubcolumnName(TStringBuf path) {
    auto pathItemsResult = SplitJsonPath(path, TJsonPathSplitSettings{.FillTypes = true, .FillStartPositions = false});
    if (pathItemsResult.IsFail()) {
        pathItemsResult = SplitJsonPath(ToJsonPath(path), TJsonPathSplitSettings{.FillTypes = true, .FillStartPositions = false});
        if (pathItemsResult.IsFail()) {
            return TString(path);
        }
    }
    auto [pathItems, pathTypes, _] = pathItemsResult.DetachResult();
    TString result;
    result.reserve(EstimateSubcolumnNameSize(path, pathItems.size()));
    for (decltype(pathItems)::size_type i = 0; i < pathItems.size(); ++i) {
        if (pathTypes[i] == NYql::NJsonPath::EJsonPathItemType::ArrayAccess) {
            result.append(pathItems[i]);
        } else {
            AppendSubcolumnName(result, pathItems[i]);
        }
    }

    return result;
}

TJsonPathAccessor::TJsonPathAccessor(std::shared_ptr<IChunkedArray> accessor, TString remainingPath, const EValueType valueType)
    : ChunkedArrayAccessor(std::move(accessor))
    , RemainingPath(std::move(remainingPath))
    , ValueType(valueType) {
    if (!RemainingPath.empty()) {
        NYql::TIssues issues;
        RemainingPathPtr = NYql::NJsonPath::ParseJsonPath(RemainingPath, issues, 5);
        YDB_LOG_VERIFY_OR_THROW(issues.Empty(),
            {"remainingPath", RemainingPath},
            {"issues", issues});
    }
}

std::shared_ptr<IChunkedArray> TJsonPathAccessor::GetNativeStringArray() const {
    if (!RemainingPath.empty() || ValueType != EValueType::String || !ChunkedArrayAccessor ||
        (ChunkedArrayAccessor->GetType() != IChunkedArray::EType::Array &&
            ChunkedArrayAccessor->GetType() != IChunkedArray::EType::Dictionary) ||
        ChunkedArrayAccessor->GetDataType()->id() != arrow::Type::STRING) {
        return nullptr;
    }
    return ChunkedArrayAccessor;
}

void TJsonPathAccessor::VisitValues(const TValuesVisitor& visitor) const {
    if (!ChunkedArrayAccessor) {
        return;
    }

    ChunkedArrayAccessor->VisitValues([&](std::shared_ptr<arrow::Array> arr) {
        YDB_LOG_VERIFY_OR_THROW(arr);
        for (int64_t i = 0; i < arr->length(); ++i) {
            if (arr->IsNull(i)) {
                visitor(std::nullopt);
                continue;
            }

            const auto value = ArrayElementToJsonValueView(*arr, i, ValueType);
            if (auto scalar = value.GetScalarOptional()) {
                // A scalar has no sub-structure, so a remaining path cannot resolve against it.
                visitor(RemainingPathPtr ? std::nullopt : scalar);
                continue;
            }

            const auto blob = value.GetBinaryJsonBlobOptional();
            if (!RemainingPathPtr || !blob) {
                visitor(std::nullopt);
                continue;
            }

            auto reader = NBinaryJson::TBinaryJsonReader::Make(*blob);
            auto binaryJsonRoot = NYql::NJsonPath::TValue(reader->GetRootCursor());
            const auto result = NYql::NJsonPath::ExecuteJsonPath(RemainingPathPtr, binaryJsonRoot, NYql::NJsonPath::TVariablesMap{}, nullptr);
            if (result.IsError()) {
                visitor(std::nullopt);
                continue;
            }
            const auto& nodes = result.GetNodes();
            if (nodes.size() != 1) {
                // TODO: Find case when it is needed and maybe support
                visitor(std::nullopt);
                continue;
            }
            const auto& node = nodes[0];
            switch (node.GetType()) {
                case NYql::NJsonPath::EValueType::Bool:
                    visitor(node.GetBool() ? "true" : "false");
                    break;
                case NYql::NJsonPath::EValueType::Number: {
                    // Must match the format of numbers stored under their exact path.
                    const auto number = TJsonValueView::OfNumber(node.GetNumber());
                    visitor(number.GetScalarOptional());
                    break;
                }
                case NYql::NJsonPath::EValueType::String:
                    visitor(node.GetString());
                    break;
                case NYql::NJsonPath::EValueType::Null:
                case NYql::NJsonPath::EValueType::Object:
                case NYql::NJsonPath::EValueType::Array:
                    visitor(std::nullopt);
                    break;
            }
        }
    });
}

std::shared_ptr<TJsonPathAccessor> MergePathAccessors(const std::vector<std::shared_ptr<TJsonPathAccessor>>& accessors) {
    YDB_LOG_VERIFY_OR_THROW(!accessors.empty());
    if (accessors.size() == 1) {
        return accessors.front();
    }

    const ui32 recordsCount = accessors.front()->GetRecordsCount();
    std::shared_ptr<arrow::StringArray> merged;
    for (const auto& accessor : accessors | std::views::reverse) {
        auto builder = TTrivialArray::MakeBuilderUtf8(recordsCount);
        ui32 recordIndex = 0;
        accessor->VisitValues([&](const std::optional<TStringBuf>& value) {
            if (value) {
                builder.AddRecord(recordIndex, *value);
            } else if (merged && !merged->IsNull(recordIndex)) {
                const auto view = merged->GetView(recordIndex);
                builder.AddRecord(recordIndex, std::string_view(view.data(), view.size()));
            }
            ++recordIndex;
        });
        YDB_LOG_VERIFY_OR_THROW(recordIndex == recordsCount,
            {"visited", recordIndex},
            {"expected", recordsCount});
        const auto array = std::static_pointer_cast<TTrivialArray>(builder.Finish(recordsCount));
        merged = std::static_pointer_cast<arrow::StringArray>(array->GetArray());
    }
    return std::make_shared<TJsonPathAccessor>(std::make_shared<TTrivialArray>(merged), TString(), EValueType::String);
}

} // namespace NKikimr::NArrow::NAccessor::NSubColumns
