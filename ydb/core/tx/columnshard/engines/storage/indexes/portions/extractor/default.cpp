#include "default.h"

#include <ydb/core/formats/arrow/accessor/sub_columns/accessor.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/partial.h>

#include <util/digest/fnv.h>
#include <util/system/unaligned_mem.h>
#include <yql/essentials/types/binary_json/read.h>

namespace NKikimr::NOlap::NIndexes {

namespace {

// Calls visitor(value, path hash) for every scalar reachable from the object by member access only.
template <class TVisitor>
void VisitObjectScalars(const TString& path, const NBinaryJson::TContainerCursor& object, const TVisitor& visitor) {
    for (auto it = object.GetObjectIterator(); it.HasNext();) {
        const auto [key, value] = it.Next();
        if (key.GetType() != NBinaryJson::EEntryType::String) {
            continue;
        }
        const TString valuePath = NArrow::NAccessor::NSubColumns::BuildSubcolumnName(path, key.GetString());
        const auto visit = [&](const NArrow::NAccessor::TJsonValueView& view) {
            visitor(view, NRequest::TOriginalDataAddress::CalcSubColumnHash(valuePath));
        };
        switch (value.GetType()) {
            case NBinaryJson::EEntryType::Container:
                if (const auto container = value.GetContainer(); container.GetType() == NBinaryJson::EContainerType::Object) {
                    VisitObjectScalars(valuePath, container, visitor);
                }
                break;
            case NBinaryJson::EEntryType::String:
                visit(NArrow::NAccessor::TJsonValueView::OfString(value.GetString()));
                break;
            case NBinaryJson::EEntryType::Number:
                visit(NArrow::NAccessor::TJsonValueView::OfNumber(value.GetNumber()));
                break;
            case NBinaryJson::EEntryType::BoolTrue:
                visit(NArrow::NAccessor::TJsonValueView::OfBool(true));
                break;
            case NBinaryJson::EEntryType::BoolFalse:
                visit(NArrow::NAccessor::TJsonValueView::OfBool(false));
                break;
            case NBinaryJson::EEntryType::Null:
                break;
        }
    }
}

// A stored value can be an object, e.g. with SCAN_FIRST_LEVEL_ONLY=true: "a" holds {"b": 1}. A scan finds $.a.b in it,
// so the index has to know this value under the path "a"."b" as well.
template <class TVisitor>
void VisitNestedScalars(const std::string_view path, const NArrow::NAccessor::TJsonValueView& value, const TVisitor& visitor) {
    const auto blob = value.GetBinaryJsonBlobOptional();
    // Most values are scalars, look at the root container type before creating a reader.
    if (!blob || blob->size() < sizeof(NBinaryJson::THeader) + sizeof(NBinaryJson::TMeta) ||
        ReadUnaligned<NBinaryJson::TMeta>(blob->data() + sizeof(NBinaryJson::THeader)).Type != NBinaryJson::EContainerType::Object) {
        return;
    }
    VisitObjectScalars(TString(path), NBinaryJson::TBinaryJsonReader::Make(*blob)->GetRootCursor(), visitor);
}

// Canonical names quote members, so an unquoted bracket is an array access.
bool HasArrayAccess(const TStringBuf canonicalName) {
    bool quoted = false;
    for (size_t i = 0; i < canonicalName.size(); ++i) {
        if (quoted && canonicalName[i] == '\\') {
            ++i;
        } else if (canonicalName[i] == '"') {
            quoted = !quoted;
        } else if (!quoted && canonicalName[i] == '[') {
            return true;
        }
    }
    return false;
}

}   // namespace

void TDefaultDataExtractor::VisitSimple(
    const std::shared_ptr<NArrow::NAccessor::IChunkedArray>& dataArray, const ui64 hashBase, const TChunkVisitor& visitor) const {
    const auto visitorLocal = [&](const std::shared_ptr<arrow::Array>& arr) {
        visitor(arr, hashBase);
    };
    // Set-membership indexes (bloom/ngram) only need the value set.
    dataArray->VisitDistinctValues(visitorLocal);
}

void TDefaultDataExtractor::DoVisitAll(const std::shared_ptr<NArrow::NAccessor::IChunkedArray>& dataArray, const TChunkVisitor& chunkVisitor,
    const TRecordVisitor& recordVisitor) const {
    if (dataArray->GetType() != NArrow::NAccessor::IChunkedArray::EType::SubColumnsArray) {
        VisitSimple(dataArray, 0, chunkVisitor);
        return;
    }
    const auto subColumns = std::static_pointer_cast<NArrow::NAccessor::TSubColumnsArray>(dataArray);
    for (ui32 idx = 0; idx < subColumns->GetColumnsData().GetRecords()->GetColumnsCount(); ++idx) {
        const std::string_view svColName = subColumns->GetColumnsData().GetStats().GetColumnName(idx);
        const ui64 hashBase = NRequest::TOriginalDataAddress::CalcSubColumnHash(svColName);
        auto iterator = subColumns->GetColumnsData().BuildIterator(idx);
        for (; iterator.IsValid(); iterator.Next()) {
            const auto value = iterator.GetValue();
            recordVisitor(value, hashBase);
            VisitNestedScalars(svColName, value, recordVisitor);
        }
    }
    std::vector<ui64> hashByColumnIdx;
    for (ui32 idx = 0; idx < subColumns->GetOthersData().GetStats().GetColumnsCount(); ++idx) {
        const std::string_view svColName = subColumns->GetOthersData().GetStats().GetColumnName(idx);
        hashByColumnIdx.emplace_back(NRequest::TOriginalDataAddress::CalcSubColumnHash(svColName));
    }
    auto iterator = subColumns->GetOthersData().BuildIterator();
    for (; iterator.IsValid(); iterator.Next()) {
        const auto value = iterator.GetValue();
        recordVisitor(value, hashByColumnIdx[iterator.GetKeyIndex()]);
        VisitNestedScalars(subColumns->GetOthersData().GetStats().GetColumnName(iterator.GetKeyIndex()), value, recordVisitor);
    }
}

bool TDefaultDataExtractor::DoCheckForIndex(const NRequest::TOriginalDataAddress& request, ui64* hashBase) const {
    if (request.GetSubColumnName()) {
        // Array elements are not indexed, the index knows nothing about such paths.
        if (HasArrayAccess(request.GetSubColumnName().GetValue())) {
            return false;
        }
        if (hashBase) {
            *hashBase = NRequest::TOriginalDataAddress::CalcSubColumnHash(request.GetSubColumnName().GetValue());
        }
    }
    return true;
}

THashMap<ui64, ui32> TDefaultDataExtractor::DoGetIndexHitsCount(const std::shared_ptr<NArrow::NAccessor::IChunkedArray>& dataArray) const {
    THashMap<ui64, ui32> result;
    if (dataArray->GetType() != NArrow::NAccessor::IChunkedArray::EType::SubColumnsArray) {
        result.emplace(0, dataArray->GetRecordsCount());
    } else {
        const auto subColumns = std::static_pointer_cast<NArrow::NAccessor::TSubColumnsArray>(dataArray);
        const auto countNested = [&result](const NArrow::NAccessor::TJsonValueView& /*value*/, const ui64 hashBase) {
            ++result[hashBase];
        };
        {
            auto& stats = subColumns->GetColumnsData().GetStats();
            for (ui32 i = 0; i < stats.GetColumnsCount(); ++i) {
                result[NRequest::TOriginalDataAddress::CalcSubColumnHash(stats.GetColumnName(i))] += stats.GetColumnRecordsCount(i);
                if (stats.GetValueType(i) != NArrow::NAccessor::NSubColumns::EValueType::BinaryJson) {
                    continue;
                }
                for (auto iterator = subColumns->GetColumnsData().BuildIterator(i); iterator.IsValid(); iterator.Next()) {
                    VisitNestedScalars(stats.GetColumnName(i), iterator.GetValue(), countNested);
                }
            }
        }
        {
            auto& stats = subColumns->GetOthersData().GetStats();
            for (ui32 i = 0; i < stats.GetColumnsCount(); ++i) {
                result[NRequest::TOriginalDataAddress::CalcSubColumnHash(stats.GetColumnName(i))] += stats.GetColumnRecordsCount(i);
            }
            for (auto iterator = subColumns->GetOthersData().BuildIterator(); iterator.IsValid(); iterator.Next()) {
                VisitNestedScalars(stats.GetColumnName(iterator.GetKeyIndex()), iterator.GetValue(), countNested);
            }
        }
    }
    return result;
}

}   // namespace NKikimr::NOlap::NIndexes
