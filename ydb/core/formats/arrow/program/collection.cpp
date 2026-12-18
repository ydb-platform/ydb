#include "collection.h"

#include <ydb/core/formats/arrow/accessor/composite/accessor.h>
#include <ydb/core/formats/arrow/accessor/plain/accessor.h>

#include <ydb/library/actors/core/log.h>
#include <ydb/library/conclusion/verify/verify.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/table.h>
#include <util/string/join.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD_SCAN

namespace NKikimr::NArrow::NAccessor {

void TAccessorsCollection::Upsert(const ui32 columnId, const std::shared_ptr<IChunkedArray>& data, const bool withFilter) {
    Remove(columnId, true);
    AddVerified(columnId, data, withFilter);
}

void TAccessorsCollection::AddCalculated(const ui32 columnId, const arrow::Datum& data) {
    if (data.is_scalar()) {
        AddConstantVerified(columnId, data.scalar());
        RecordsCountActual = 1;
    } else {
        AddVerified(columnId, TAccessorCollectedContainer(data), false);
    }
}

void TAccessorsCollection::AddInput(const ui32 columnId, const arrow::Datum& data, const bool withFilter) {
    if (data.is_scalar()) {
<<<<<<< HEAD
        AFL_VERIFY(!withFilter);
=======
        YDB_LOG_VERIFY_OR_THROW(!withFilter);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        AddConstantVerified(columnId, data.scalar());
        RecordsCountActual = 1;
    } else {
        AddVerified(columnId, TAccessorCollectedContainer(data), withFilter);
    }
}

void TAccessorsCollection::AddVerified(const ui32 columnId, const std::shared_ptr<IChunkedArray>& data, const bool withFilter) {
    AddVerified(columnId, TAccessorCollectedContainer(data), withFilter);
}

void TAccessorsCollection::AddVerified(const ui32 columnId, const TAccessorCollectedContainer& data, const bool withFilter) {
<<<<<<< HEAD
    AFL_VERIFY(columnId);
    if (UseFilter && withFilter && !Filter->IsTotalAllowFilter()) {
        auto filtered = Filter->Apply(data.GetData());
        RecordsCountActual = filtered->GetRecordsCount();
        AFL_VERIFY(Accessors.emplace(columnId, filtered).second)("id", columnId);
=======
    YDB_LOG_VERIFY_OR_THROW(columnId);
    if (UseFilter && withFilter && !Filter->IsTotalAllowFilter()) {
        auto filtered = Filter->Apply(data.GetData());
        RecordsCountActual = filtered->GetRecordsCount();
        YDB_LOG_VERIFY_OR_THROW(Accessors.emplace(columnId, filtered).second,
            {"id", columnId});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    } else {
        if (Filter->IsTotalAllowFilter()) {
            RecordsCountActual = data->GetRecordsCount();
        } else {
            RecordsCountActual = Filter->GetFilteredCount();
        }
<<<<<<< HEAD
        AFL_VERIFY(Accessors.emplace(columnId, data).second);
=======
        YDB_LOG_VERIFY_OR_THROW(Accessors.emplace(columnId, data).second);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    }
}

std::shared_ptr<arrow::Array> TAccessorsCollection::GetArrayVerified(const ui32 columnId) const {
    auto chunked = GetAccessorVerified(columnId)->GetChunkedArray();
    if (chunked->num_chunks() == 1) {
        return chunked->chunk(0);
    }
    arrow::FieldVector fields = { GetFieldVerified(columnId) };
    auto schema = std::make_shared<arrow::Schema>(fields);
    return NArrow::ToBatch(arrow::Table::Make(schema, { chunked }))->column(0);
}

std::shared_ptr<arrow::Table> TAccessorsCollection::GetTable(const std::vector<ui32>& columnIds) const {
<<<<<<< HEAD
    AFL_VERIFY(columnIds.size());
=======
    YDB_LOG_VERIFY_OR_THROW(columnIds.size());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    auto accessors = GetAccessors(columnIds);
    std::vector<std::shared_ptr<arrow::Field>> fields;
    std::vector<std::shared_ptr<arrow::ChunkedArray>> arrays;
    std::optional<ui32> recordsCount;
    ui32 idx = 0;
    for (auto&& arr : accessors) {
        fields.emplace_back(std::make_shared<arrow::Field>(::ToString(columnIds[idx]), arr->GetDataType()));
        arrays.emplace_back(arr->GetChunkedArray());
        if (!recordsCount) {
            recordsCount = arr->GetRecordsCount();
        } else {
<<<<<<< HEAD
            AFL_VERIFY(*recordsCount == arr->GetRecordsCount());
        }
        ++idx;
    }
    AFL_VERIFY(recordsCount);
=======
            YDB_LOG_VERIFY_OR_THROW(*recordsCount == arr->GetRecordsCount());
        }
        ++idx;
    }
    YDB_LOG_VERIFY_OR_THROW(recordsCount);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    return arrow::Table::Make(std::make_shared<arrow::Schema>(std::move(fields)), std::move(arrays), *recordsCount);
}

std::shared_ptr<IChunkedArray> TAccessorsCollection::ExtractAccessorOptional(const ui32 columnId) {
    auto result = GetAccessorOptional(columnId);
    if (!!result) {
        Remove(columnId);
    }
    return result;
}

std::vector<std::shared_ptr<IChunkedArray>> TAccessorsCollection::ExtractAccessors(const std::vector<ui32>& columnIds) {
    auto result = GetAccessors(columnIds);
    Remove(columnIds);
    return result;
}

std::vector<std::shared_ptr<IChunkedArray>> TAccessorsCollection::GetAccessors(const std::vector<ui32>& columnIds) const {
    if (columnIds.empty()) {
        return {};
    }
    std::vector<std::shared_ptr<IChunkedArray>> result;
    std::optional<ui32> recordsCount;
    for (auto&& i : columnIds) {
        auto accessor = GetAccessorVerified(i);
        if (!recordsCount) {
            recordsCount = accessor->GetRecordsCount();
        } else {
<<<<<<< HEAD
            AFL_VERIFY(*recordsCount == accessor->GetRecordsCount())("rc", recordsCount)("accessor", accessor->GetRecordsCount());
        }
        result.emplace_back(accessor);
    }
    AFL_VERIFY(recordsCount);
=======
            YDB_LOG_VERIFY_OR_THROW(*recordsCount == accessor->GetRecordsCount(),
                {"rc", recordsCount},
                {"accessor", accessor->GetRecordsCount()});
        }
        result.emplace_back(accessor);
    }
    YDB_LOG_VERIFY_OR_THROW(recordsCount);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    return result;
}

TAccessorsCollection::TChunkedArguments TAccessorsCollection::GetArguments(
    const std::vector<ui32>& columnIds, const bool concatenate, const bool allowDictionaryValuesExtraction) const {
    if (columnIds.empty()) {
        return TChunkedArguments::Empty();
    }
    TChunkedArguments result;
    std::shared_ptr<IChunkedArray> specialArgument;
    std::optional<ui32> specialArgumentIndex;
    if (allowDictionaryValuesExtraction) {
        for (ui32 index = 0; index < columnIds.size(); ++index) {
            const ui32 columnId = columnIds[index];
            const auto& accessor = GetAccessorOptional(columnId);
            if (!accessor) {
                continue;
            }
            if (!specialArgument && (accessor->GetType() == IChunkedArray::EType::Dictionary ||
                                        accessor->GetType() == IChunkedArray::EType::CompositeChunkedArray)) {
                specialArgument = accessor;
                specialArgumentIndex = index;
            } else {
                specialArgument.reset();
                specialArgumentIndex.reset();
                break;
            }
        }
    }
    //    NActors::TLogContextGuard lGuard = NActors::TLogContextBuilder::Build()("ids", JoinSeq(",", columnIds))("records_count", RecordsCountActual)(
    //        "use_filter", UseFilter)("filter", Filter->DebugString());
    for (ui32 index = 0; index < columnIds.size(); ++index) {
        const ui32 i = columnIds[index];
        auto it = Accessors.find(i);
        if (it == Accessors.end()) {
            result.AddScalar(GetConstantScalarVerified(i));
        } else if (specialArgument) {
<<<<<<< HEAD
            AFL_VERIFY(specialArgumentIndex);
            AFL_VERIFY(*specialArgumentIndex == index);
=======
            YDB_LOG_VERIFY_OR_THROW(specialArgumentIndex);
            YDB_LOG_VERIFY_OR_THROW(*specialArgumentIndex == index);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            if (specialArgument->GetType() == IChunkedArray::EType::Dictionary) {
                result.AddDictionary(std::static_pointer_cast<TDictionaryArray>(specialArgument), index);
            } else {
                result.AddComposite(std::static_pointer_cast<TCompositeChunkedArray>(specialArgument)->GetChunks(), index);
            }
        } else {
            result.AddArray(it->second.GetData(), i);
        }
    }
    result.StartRead(concatenate);
    return result;
}

std::shared_ptr<IChunkedArray> TAccessorsCollection::GetConstantVerified(const ui32 columnId, const ui32 recordsCount) const {
    auto it = Constants.find(columnId);
<<<<<<< HEAD
    AFL_VERIFY(it != Constants.end());
    return std::make_shared<TTrivialArray>(NArrow::TStatusValidator::GetValid(arrow::MakeArrayFromScalar(*it->second, recordsCount)));
=======
    YDB_LOG_VERIFY_OR_THROW(it != Constants.end());
    return std::make_shared<TTrivialArray>(NArrow::TStatusValidator::GetValidOrThrow(arrow::MakeArrayFromScalar(*it->second, recordsCount)));
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
}

const std::shared_ptr<arrow::Scalar>& TAccessorsCollection::GetConstantScalarVerified(const ui32 columnId) const {
    auto it = Constants.find(columnId);
<<<<<<< HEAD
    AFL_VERIFY(it != Constants.end())("id", columnId);
=======
    YDB_LOG_VERIFY_OR_THROW(it != Constants.end(),
        {"id", columnId});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    return it->second;
}

const std::shared_ptr<arrow::Scalar>& TAccessorsCollection::GetConstantScalarOptional(const ui32 columnId) const {
    auto it = Constants.find(columnId);
    if (it != Constants.end()) {
        return it->second;
    } else {
        return Default<std::shared_ptr<arrow::Scalar>>();
    }
}

TAccessorsCollection::TAccessorsCollection(const std::shared_ptr<arrow::RecordBatch>& data, const NSSA::IColumnResolver& resolver) {
    ui32 idx = 0;
    for (auto&& i : data->columns()) {
        const std::string arrName = data->schema()->field(idx)->name();
        TString name(arrName.data(), arrName.size());
        AddVerified(resolver.GetColumnIdVerified(name), std::make_shared<TTrivialArray>(i), false);
        ++idx;
    }
}

TAccessorsCollection::TAccessorsCollection(const std::shared_ptr<arrow::Table>& data, const NSSA::IColumnResolver& resolver) {
    ui32 idx = 0;
    for (auto&& i : data->columns()) {
        const std::string arrName = data->schema()->field(idx)->name();
        TString name(arrName.data(), arrName.size());
        AddVerified(resolver.GetColumnIdVerified(name), std::make_shared<TTrivialChunkedArray>(i), false);
        ++idx;
    }
}

std::shared_ptr<arrow::RecordBatch> TAccessorsCollection::ToBatch(const NSSA::IColumnResolver* resolver, const bool strictResolver) const {
    auto table = ToGeneralContainer(resolver, {}, strictResolver)->BuildTableVerified();
    return NArrow::ToBatch(table);
}

std::shared_ptr<arrow::Table> TAccessorsCollection::ToTable(
    const std::optional<std::set<ui32>>& columnIds, const NSSA::IColumnResolver* resolver, const bool strictResolver) const {
    return ToGeneralContainer(resolver, columnIds, strictResolver)->BuildTableVerified();
}

std::shared_ptr<NArrow::TGeneralContainer> TAccessorsCollection::ToGeneralContainer(
    const NSSA::IColumnResolver* resolver, const std::optional<std::set<ui32>>& columnIds, const bool strictResolver) const {
    const auto predColumnName = [&](const ui32 colId) {
        TString colName;
        if (resolver) {
            if (strictResolver) {
                colName = resolver->GetColumnName(colId);
            } else {
                colName = resolver->GetColumnName(colId, false);
            }
        }
        if (!colName) {
            colName = ::ToString(colId);
        }
        return colName;
    };
    std::vector<std::shared_ptr<arrow::Field>> fields;
    std::vector<std::shared_ptr<IChunkedArray>> arrays;
    if (ColumnIdsSequence.size()) {
        for (auto&& i : ColumnIdsSequence) {
            if (columnIds && !columnIds->contains(i)) {
                continue;
            }
            if (auto accessor = GetAccessorOptional(i)) {
                fields.emplace_back(std::make_shared<arrow::Field>(predColumnName(i), accessor->GetDataType()));
                arrays.emplace_back(accessor);
            } else {
                const auto& scalar = GetConstantScalarVerified(i);
                fields.emplace_back(std::make_shared<arrow::Field>(predColumnName(i), scalar->type));
                arrays.emplace_back(std::make_shared<NAccessor::TTrivialArray>(scalar));
            }
        }
    } else {
        for (auto&& i : Accessors) {
            if (columnIds && !columnIds->contains(i.first)) {
                continue;
            }
            fields.emplace_back(std::make_shared<arrow::Field>(predColumnName(i.first), i.second->GetDataType()));
            arrays.emplace_back(i.second.GetData());
        }
    }
    return std::make_shared<TGeneralContainer>(std::move(fields), std::move(arrays));
}

std::optional<TAccessorsCollection> TAccessorsCollection::SelectOptional(const std::vector<ui32>& indexes, const bool withFilters) const {
    TAccessorsCollection result;
    for (auto&& i : indexes) {
        auto it = Accessors.find(i);
        if (it == Accessors.end()) {
            auto itConst = Constants.find(i);
            if (itConst == Constants.end()) {
                return std::nullopt;
            } else {
                result.AddConstantVerified(i, itConst->second);
            }
        } else {
            result.AddVerified(i, it->second, false);
        }
    }
    if (withFilters) {
        result.UseFilter = UseFilter;
        result.Filter = std::make_shared<TColumnFilter>(*Filter);
        result.RecordsCountActual = Filter->GetFilteredCount();
    }
    return result;
}

TConclusionStatus TAccessorsCollection::AddFilter(const TColumnFilter& filter) {
    if (filter.IsTotalAllowFilter()) {
        // IsTotalAllowFilter() is true for both the sentinel empty filter and a single-span Add(true, N)
        // carrying row-count metadata; only the latter passes the !IsEmpty() gate below.
        if (filter.IsEmpty()) {
            return TConclusionStatus::Success();
        }
        // Exclusive duplicate interval: allow-all over explicit row span. Keep metadata for fetch gates.
        if (!UseFilter && Filter->IsEmpty()) {
            *Filter = filter;
            RecordsCountActual = filter.GetFilteredCount();
        }
        return TConclusionStatus::Success();
    }
    if (!UseFilter) {
        // The filters are merged position by position, so both have to describe the same row space.
        YDB_LOG_VERIFY_OR_FAIL(Filter->IsEmpty() || filter.IsEmpty() || Filter->GetRecordsCount() == filter.GetRecordsCount(),
            {"event", "filter_row_space_mismatch"},
            {"collected_records", Filter->GetRecordsCount()},
            {"filter_records", filter.GetRecordsCount()});
        *Filter = Filter->And(filter);
    } else {
        // The filter is applied to the held arrays, so it has to be built over their current length.
        const std::optional<ui32> currentRecords = Accessors.empty() ? RecordsCountActual : Accessors.begin()->second->GetRecordsCount();
        YDB_LOG_VERIFY_OR_FAIL(!currentRecords || filter.IsEmpty() || *currentRecords == filter.GetRecordsCountVerified(),
            {"event", "filter_row_space_mismatch"},
            {"current_records", currentRecords},
            {"filter_records", filter.GetRecordsCount()});
        *Filter = Filter->CombineSequentialAnd(filter);
        for (auto&& i : Accessors) {
            i.second = TAccessorCollectedContainer(i.second.GetData()->ApplyFilter(filter, i.second.GetData()));
        }
    }
    RecordsCountActual = Filter->GetFilteredCount();
    return TConclusionStatus::Success();
}

void TAccessorsCollection::RemainOnly(const std::vector<ui32>& columns, const bool useAsSequence) {
    THashSet<ui32> columnIds;
    for (auto&& i : columns) {
        columnIds.emplace(i);
    }
    THashSet<ui32> toRemove;
    for (auto&& [i, _] : Accessors) {
        if (!columnIds.contains(i)) {
            toRemove.emplace(i);
        } else {
            columnIds.erase(i);
        }
    }
    for (auto&& [i, _] : Constants) {
        if (!columnIds.contains(i)) {
            toRemove.emplace(i);
        } else {
            columnIds.erase(i);
        }
    }
<<<<<<< HEAD
    AFL_VERIFY(columnIds.empty());
=======
    YDB_LOG_VERIFY_OR_THROW(columnIds.empty());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    for (auto&& i : toRemove) {
        Remove(i);
    }
    if (useAsSequence) {
        ColumnIdsSequence = columns;
    }
}

void TAccessorsCollection::AddBatch(
    const std::shared_ptr<TGeneralContainer>& container, const NSSA::IColumnResolver& resolver, const bool withFilter) {
    for (ui32 i = 0; i < container->GetColumnsCount(); ++i) {
        AddVerified(
            resolver.GetColumnIdVerified(container->GetSchema()->GetFieldVerified(i)->name()), container->GetColumnVerified(i), withFilter);
    }
}

TAccessorCollectedContainer::TAccessorCollectedContainer(const arrow::Datum& data) {
    if (data.is_array()) {
        Data = std::make_shared<TTrivialArray>(data.make_array());
    } else if (data.is_arraylike()) {
        if (data.chunked_array()->num_chunks() == 1) {
            Data = std::make_shared<TTrivialArray>(data.chunked_array()->chunk(0));
        } else {
            Data = std::make_shared<TTrivialChunkedArray>(data.chunked_array());
        }
    } else {
<<<<<<< HEAD
        AFL_VERIFY(false)("kind", data.ToString());
=======
        YDB_LOG_VERIFY_OR_THROW(false,
            {"kind", data});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    }
}

}   // namespace NKikimr::NArrow::NAccessor
