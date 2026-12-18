#pragma once

#include "abstract.h"

#include <ydb/core/formats/arrow/accessor/abstract/accessor.h>
#include <ydb/core/formats/arrow/accessor/dictionary/accessor.h>
#include <ydb/core/formats/arrow/filter/filter.h>
#include <ydb/core/formats/arrow/container/container.h>

#include <ydb/library/formats/arrow/validation/validation.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/datum.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/type.h>

#include <variant>
#include <ydb/library/conclusion/verify/verify.h>

namespace NKikimr::NArrow::NAccessor {

class TAccessorCollectedContainer {
private:
    std::shared_ptr<NArrow::NAccessor::IChunkedArray> Data;

public:
    explicit TAccessorCollectedContainer(const std::shared_ptr<NArrow::NAccessor::IChunkedArray>& data)
        : Data(data) {
<<<<<<< HEAD
        AFL_VERIFY(Data);
=======
        YDB_LOG_VERIFY_OR_THROW(Data);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    }

    explicit TAccessorCollectedContainer(const arrow::Datum& data);

    const std::shared_ptr<NArrow::NAccessor::IChunkedArray>& GetData() const {
        return Data;
    }

    const NArrow::NAccessor::IChunkedArray* operator->() const {
        return Data.get();
    }
};

class TAccessorsCollection {
private:
    THashMap<ui32, TAccessorCollectedContainer> Accessors;
    THashMap<ui32, std::shared_ptr<arrow::Scalar>> Constants;
    std::vector<ui32> ColumnIdsSequence;
    std::shared_ptr<TColumnFilter> Filter = std::make_shared<TColumnFilter>(TColumnFilter::BuildAllowFilter());
    bool UseFilter = true;
    std::optional<ui32> RecordsCountActual;
    const std::optional<ui32> RecordsCountOriginal;
    THashSet<i64> Markers;

public:
    void TakeSequenceFrom(const TAccessorsCollection& collection) {
<<<<<<< HEAD
        AFL_VERIFY(ColumnIdsSequence.empty() || ColumnIdsSequence == collection.ColumnIdsSequence);
=======
        YDB_LOG_VERIFY_OR_THROW(ColumnIdsSequence.empty() || ColumnIdsSequence == collection.ColumnIdsSequence);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        ColumnIdsSequence = collection.ColumnIdsSequence;
    }

    bool HasMarker(const i64 marker) const {
        return Markers.contains(marker);
    }

    void AddMarker(const i64 marker) {
<<<<<<< HEAD
        AFL_VERIFY(Markers.emplace(marker).second);
    }

    void RemoveMarker(const i64 marker) {
        AFL_VERIFY(Markers.erase(marker));
=======
        YDB_LOG_VERIFY_OR_THROW(Markers.emplace(marker).second);
    }

    void RemoveMarker(const i64 marker) {
        YDB_LOG_VERIFY_OR_THROW(Markers.erase(marker));
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    }

    bool IsEmptyFilter() const {
        return Filter->IsTotalDenyFilter();
    }

    bool HasData() const {
        return Accessors.size() || !!RecordsCountActual;
    }

    bool HasDataAndResultIsEmpty() const {
        if (!HasData()) {
            return false;
        }
        return !GetRecordsCountActualVerified() || IsEmptyFilter();
    }

    bool HasSomeUsefulInfo() const {
        return !!RecordsCountActual && *RecordsCountActual;
    }

    std::optional<ui32> GetRecordsCountActualOptional() const {
        return RecordsCountActual;
    }

    ui32 GetRecordsCountActualVerified() const {
<<<<<<< HEAD
        AFL_VERIFY(!!RecordsCountActual);
=======
        YDB_LOG_VERIFY_OR_THROW(!!RecordsCountActual);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return *RecordsCountActual;
    }

    // Length of the arrays currently held (the row space the next filter must be built in).
    ui32 GetRecordsCountRobustVerified() const {
        if (!Accessors.empty()) {
            return Accessors.begin()->second->GetRecordsCount();
        }
        if (UseFilter) {
<<<<<<< HEAD
            AFL_VERIFY(!!RecordsCountActual);
=======
            YDB_LOG_VERIFY_OR_THROW(!!RecordsCountActual);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            return *RecordsCountActual;
        }
        // Not-applied filter mode: arrays keep their original length once a non-trivial filter is collected. Before that
        // the length follows the added accessors: a dictionary-only fetch shortens the row space to the dictionary.
        if (RecordsCountActual && Filter->IsTotalAllowFilter()) {
            return *RecordsCountActual;
        }
<<<<<<< HEAD
        AFL_VERIFY(!!RecordsCountOriginal);
=======
        YDB_LOG_VERIFY_OR_THROW(!!RecordsCountOriginal);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return *RecordsCountOriginal;
    }

    TAccessorsCollection() = default;
    TAccessorsCollection(const ui32 baseRecordsCount)
        : RecordsCountActual(baseRecordsCount)
        , RecordsCountOriginal(baseRecordsCount) {
    }

    std::optional<TAccessorsCollection> SelectOptional(const std::vector<ui32>& indexes, const bool withFilters) const;

    bool GetFilterUsage() const {
        return UseFilter;
    }

    const TColumnFilter& GetFilter() const {
        return *Filter;
    }

    void SetFilterUsage(const bool value) {
        if (UseFilter == value) {
            return;
        }
<<<<<<< HEAD
        AFL_VERIFY(Filter->IsTotalAllowFilter());
=======
        YDB_LOG_VERIFY_OR_THROW(Filter->IsTotalAllowFilter());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        UseFilter = value;
    }

    void AddBatch(const std::shared_ptr<TGeneralContainer>& container, const NSSA::IColumnResolver& resolver, const bool withFilter);

    TAccessorsCollection(const std::shared_ptr<arrow::RecordBatch>& data, const NSSA::IColumnResolver& resolver);
    TAccessorsCollection(const std::shared_ptr<arrow::Table>& data, const NSSA::IColumnResolver& resolver);

    std::shared_ptr<TGeneralContainer> ToGeneralContainer(const NSSA::IColumnResolver* resolver = nullptr,
        const std::optional<std::set<ui32>>& columnIds = std::nullopt, const bool strictResolver = true) const;

    std::shared_ptr<arrow::RecordBatch> ToBatch(const NSSA::IColumnResolver* resolver = nullptr, const bool strictResolver = true) const;
    std::shared_ptr<arrow::Table> ToTable(const std::optional<std::set<ui32>>& columnIds = std::nullopt,
        const NSSA::IColumnResolver* resolver = nullptr, const bool strictResolver = true) const;

    std::shared_ptr<IChunkedArray> GetConstantVerified(const ui32 columnId, const ui32 recordsCount) const;
    const std::shared_ptr<arrow::Scalar>& GetConstantScalarVerified(const ui32 columnId) const;
    const std::shared_ptr<arrow::Scalar>& GetConstantScalarOptional(const ui32 columnId) const;

    void Clear() {
        Accessors.clear();
        Filter = std::make_shared<TColumnFilter>(TColumnFilter::BuildAllowFilter());
        RecordsCountActual = std::nullopt;
    }

    ui32 GetColumnsCount() const {
        return Accessors.size() + Constants.size();
    }

    bool HasColumn(const ui32 id) const {
        return Accessors.contains(id) || Constants.contains(id);
    }

    void AddCalculated(const ui32 columnId, const arrow::Datum& data);
    void AddInput(const ui32 columnId, const arrow::Datum& data, const bool withFilter);
    void AddVerified(const ui32 columnId, const std::shared_ptr<IChunkedArray>& data, const bool withFilter);
    void AddVerified(const ui32 columnId, const TAccessorCollectedContainer& data, const bool withFilter);
    void Upsert(const ui32 columnId, const std::shared_ptr<IChunkedArray>& data, const bool withFilter);

    void AddConstantVerified(const ui32 columnId, const std::shared_ptr<arrow::Scalar>& scalar) {
<<<<<<< HEAD
        AFL_VERIFY(columnId);
        AFL_VERIFY(scalar);
        AFL_VERIFY(Constants.emplace(columnId, scalar).second);
=======
        YDB_LOG_VERIFY_OR_THROW(columnId);
        YDB_LOG_VERIFY_OR_THROW(scalar);
        YDB_LOG_VERIFY_OR_THROW(Constants.emplace(columnId, scalar).second);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    }

    class TChunksMerger {
    private:
        std::vector<arrow::Datum> Chunks;
        bool Finished = false;
        bool IsScalar = false;

    public:
        void AddChunk(const arrow::Datum& datum) {
<<<<<<< HEAD
            AFL_VERIFY(!Finished);
=======
            YDB_LOG_VERIFY_OR_THROW(!Finished);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            Chunks.emplace_back(datum);
            if (datum.is_scalar()) {
                IsScalar = true;
            }
        }

        [[nodiscard]] TConclusion<arrow::Datum> Execute() {
<<<<<<< HEAD
            AFL_VERIFY(!Finished);
=======
            YDB_LOG_VERIFY_OR_THROW(!Finished);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            Finished = true;
            if (IsScalar) {
                if (Chunks.size() == 1) {
                    return Chunks.front();
                } else {
                    return TConclusionStatus::Fail("cannot merge datum as scalars");
                }
            }
            std::vector<std::shared_ptr<arrow::Array>> chunks;
            for (auto&& i : Chunks) {
                if (i.is_array()) {
                    chunks.emplace_back(i.make_array());
                } else if (i.is_arraylike()) {
                    for (auto&& c : i.chunked_array()->chunks()) {
                        chunks.emplace_back(c);
                    }
                } else {
                    return TConclusionStatus::Fail("cannot merge datum with type: " + ::ToString((ui32)i.kind()));
                }
            }
            if (chunks.size() == 1) {
                return chunks.front();
            } else {
                auto result = arrow::ChunkedArray::Make(chunks);
                if (!result.ok()) {
                    return TConclusionStatus::Fail(result.status().message());
                } else {
                    return *result;
                }
            }
        }
    };

    class TChunkedArguments: public TMoveOnly {
    public:
        struct TBatch {
            std::vector<arrow::Datum> Arguments;
            // If set, one of actual Arguments for this batch has been replaced with its values and the original dictionary stored here.
            std::shared_ptr<TDictionaryArray> Dictionary;
            ui32 DictionaryIndex = 0;
        };

    private:
        std::vector<std::shared_ptr<IChunkedArray>> ArraysOriginal;
        ui32 LastColumnId = 0;
        std::vector<std::shared_ptr<arrow::ChunkedArray>> Arrays;
        std::vector<arrow::Datum> Scalars;
        using TPart = std::variant<arrow::Datum, std::shared_ptr<TDictionaryArray>>;

        // A single dictionary will become {IsComposite=false, Parts=[TDictionaryArray{}]}
        // A composite with a single dictionary inside will become {IsComposite=true, Parts=[TDictionaryArray{}]}
        // A composite with a dictionary and a plain array inside will become {IsComposite=true, Parts=[TDictionaryArray{}, Datum{}]}
        struct TSpecialArgument {
            const ui32 Index;
            const bool IsComposite;
            const std::vector<TPart> Parts;
            ui32 NextPartIndex = 0;

            TSpecialArgument(const ui32 index, const bool isComposite, std::vector<TPart>&& parts)
                : Index(index)
                , IsComposite(isComposite)
                , Parts(std::move(parts))
            {
            }
        };
        std::optional<TSpecialArgument> SpecialArgument;

        std::shared_ptr<arrow::Table> Table;
        std::vector<std::shared_ptr<arrow::Field>> Fields;
        class TArrayAddress {
        private:
            YDB_READONLY_DEF(std::optional<ui32>, ArrayIndex);
            YDB_READONLY_DEF(std::optional<ui32>, ScalarIndex);

        public:
            static TArrayAddress Array(const ui32 index) {
                TArrayAddress result;
                result.ArrayIndex = index;
                return result;
            }
            static TArrayAddress Scalar(const ui32 index) {
                TArrayAddress result;
                result.ScalarIndex = index;
                return result;
            }

            arrow::Datum GetDatum(const std::shared_ptr<arrow::RecordBatch>& batch, const std::vector<arrow::Datum>& scalars) const {
                if (ArrayIndex) {
<<<<<<< HEAD
                    AFL_VERIFY(*ArrayIndex < (ui32)batch->num_columns());
                    return batch->column_data(*ArrayIndex);
                } else {
                    AFL_VERIFY(ScalarIndex);
                    AFL_VERIFY(*ScalarIndex < scalars.size());
=======
                    YDB_LOG_VERIFY_OR_THROW(*ArrayIndex < (ui32)batch->num_columns());
                    return batch->column_data(*ArrayIndex);
                } else {
                    YDB_LOG_VERIFY_OR_THROW(ScalarIndex);
                    YDB_LOG_VERIFY_OR_THROW(*ScalarIndex < scalars.size());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
                    return scalars[*ScalarIndex];
                }
            }
        };

        std::vector<TArrayAddress> Addresses;
        std::optional<arrow::TableBatchReader> TableReader;
        bool Started = false;
        bool Finished = false;
        bool ConstantsRead = false;

    public:
        void AddArray(const std::shared_ptr<IChunkedArray>& arr, ui32 columnId) {
<<<<<<< HEAD
            AFL_VERIFY(!Started);
            if (Arrays.size()) {
                AFL_VERIFY(ArraysOriginal.back()->GetRecordsCount() == arr->GetRecordsCount())("last", ArraysOriginal.back()->GetRecordsCount())(
                                                                         "new", arr->GetRecordsCount())("last_type",
                                                                         ArraysOriginal.back()->GetType())("current_type", arr->GetType())
                                                                         ("last_column", LastColumnId)("current_column", columnId);
=======
            YDB_LOG_VERIFY_OR_THROW(!Started);
            if (Arrays.size()) {
                YDB_LOG_VERIFY_OR_THROW(ArraysOriginal.back()->GetRecordsCount() == arr->GetRecordsCount(),
                    {"last", ArraysOriginal.back()->GetRecordsCount()},
                    {"new", arr->GetRecordsCount()},
                    {"lastType", ArraysOriginal.back()->GetType()},
                    {"currentType", arr->GetType()},
                    {"lastColumn", LastColumnId},
                    {"currentColumn", columnId});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            }
            LastColumnId = columnId;
            ArraysOriginal.emplace_back(arr);
            Arrays.emplace_back(arr->GetChunkedArray());
            Addresses.emplace_back(TArrayAddress::Array(Arrays.size() - 1));
            Fields.emplace_back(std::make_shared<arrow::Field>(::ToString(Fields.size() + 1), arr->GetDataType()));
        }

        void AddScalar(const std::shared_ptr<arrow::Scalar>& scalar) {
<<<<<<< HEAD
            AFL_VERIFY(!Started);
=======
            YDB_LOG_VERIFY_OR_THROW(!Started);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            Scalars.emplace_back(scalar);
            Addresses.emplace_back(TArrayAddress::Scalar(Scalars.size() - 1));
        }

        void AddDictionary(const std::shared_ptr<TDictionaryArray>& dictionary, const ui32 index) {
<<<<<<< HEAD
            AFL_VERIFY(!Started);
            AFL_VERIFY(Arrays.empty());
            AFL_VERIFY(!SpecialArgument);
=======
            YDB_LOG_VERIFY_OR_THROW(!Started);
            YDB_LOG_VERIFY_OR_THROW(Arrays.empty());
            YDB_LOG_VERIFY_OR_THROW(!SpecialArgument);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            std::vector<TPart> parts;
            parts.emplace_back(dictionary);
            SpecialArgument.emplace(index, false, std::move(parts));
        }

        void AddComposite(const std::vector<std::shared_ptr<IChunkedArray>>& chunks, const ui32 index) {
<<<<<<< HEAD
            AFL_VERIFY(!Started);
            AFL_VERIFY(Arrays.empty());
            AFL_VERIFY(!SpecialArgument);
=======
            YDB_LOG_VERIFY_OR_THROW(!Started);
            YDB_LOG_VERIFY_OR_THROW(Arrays.empty());
            YDB_LOG_VERIFY_OR_THROW(!SpecialArgument);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            std::vector<TPart> parts;
            parts.reserve(chunks.size());
            for (const auto& chunk : chunks) {
                if (chunk->GetType() == IChunkedArray::EType::Dictionary) {
                    const auto dictionary = std::static_pointer_cast<TDictionaryArray>(chunk);
                    parts.emplace_back(dictionary);
                } else {
                    // Some kernels do not support arrow chunked arrays, so unwrap them here.
                    // Expect that those are trivial/sparsed and do not trigger data copying.
                    const auto chunked = chunk->GetChunkedArray();
                    parts.reserve(parts.size() + chunked->num_chunks());
                    for (const auto& array : chunked->chunks()) {
                        parts.emplace_back(array);
                    }
                }
            }
            SpecialArgument.emplace(index, true, std::move(parts));
        }

        bool HasUnwrappedComposite() const {
            return SpecialArgument && SpecialArgument->IsComposite;
        }

        void StartRead(const bool concatenate) {
            Started = true;
<<<<<<< HEAD
            AFL_VERIFY(!Table);
            AFL_VERIFY(Arrays.size() || Scalars.size() || SpecialArgument);
=======
            YDB_LOG_VERIFY_OR_THROW(!Table);
            YDB_LOG_VERIFY_OR_THROW(Arrays.size() || Scalars.size() || SpecialArgument);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            if (Arrays.size()) {
                Table = arrow::Table::Make(std::make_shared<arrow::Schema>(Fields), Arrays);
                if (concatenate) {
                    Table = TStatusValidator::GetValidOrThrow(Table->CombineChunks());
                }
                TableReader.emplace(*Table);
            }
        }

        static TChunkedArguments Empty() {
            TChunkedArguments result;
            result.Started = true;
            return result;
        }

        std::optional<TBatch> ReadNext() {
<<<<<<< HEAD
            AFL_VERIFY(Started);
            AFL_VERIFY(!Finished);
=======
            YDB_LOG_VERIFY_OR_THROW(Started);
            YDB_LOG_VERIFY_OR_THROW(!Finished);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            if (SpecialArgument) {
                if (SpecialArgument->NextPartIndex == SpecialArgument->Parts.size()) {
                    Finished = true;
                    return {};
                }
                const auto& part = SpecialArgument->Parts[SpecialArgument->NextPartIndex++];
                auto arguments = Scalars;
                if (const auto* array = std::get_if<arrow::Datum>(&part)) {
                    arguments.insert(arguments.begin() + SpecialArgument->Index, *array);
                    return TBatch{ std::move(arguments), nullptr, 0 };
                }
                const auto& dictionary = std::get<std::shared_ptr<TDictionaryArray>>(part);
                arguments.insert(arguments.begin() + SpecialArgument->Index, dictionary->GetDictionary());
                return TBatch{ std::move(arguments), dictionary, SpecialArgument->Index };
            }
            if (Arrays.empty() && Scalars.empty()) {
                Finished = true;
                return {};
            }
            if (Arrays.empty() && Scalars.size()) {
                if (ConstantsRead) {
                    Finished = true;
                    return {};
                }
                ConstantsRead = true;
                return TBatch{ Scalars, nullptr, 0 };
            } else {
<<<<<<< HEAD
                AFL_VERIFY(Table);
=======
                YDB_LOG_VERIFY_OR_THROW(Table);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
                std::shared_ptr<arrow::RecordBatch> chunk;
                TStatusValidator::ValidateOrThrow(TableReader->ReadNext(&chunk));
                if (!chunk) {
                    Finished = true;
                    return {};
                }
                std::vector<arrow::Datum> arguments;
                for (auto&& i : Addresses) {
                    arguments.emplace_back(i.GetDatum(chunk, Scalars));
                }
                return TBatch{ std::move(arguments), nullptr, 0 };
            }
        }

        TChunkedArguments() = default;
    };

    TChunkedArguments GetArguments(const std::vector<ui32>& columnIds, const bool concatenate, const bool allowDictionaryValuesExtraction) const;
    std::vector<std::shared_ptr<IChunkedArray>> GetAccessors(const std::vector<ui32>& columnIds) const;
    std::vector<std::shared_ptr<IChunkedArray>> ExtractAccessors(const std::vector<ui32>& columnIds);
    std::shared_ptr<IChunkedArray> ExtractAccessorOptional(const ui32 columnId);

    std::shared_ptr<arrow::Table> GetTable(const std::vector<ui32>& columnIds) const;

    void Remove(const std::vector<ui32>& columnIds, const bool optional = false) {
        for (auto&& i : columnIds) {
            Remove(i, optional);
        }
    }

    void Remove(const ui32 columnId, const bool optional = false) {
        auto it = Accessors.find(columnId);
        if (it != Accessors.end()) {
            Accessors.erase(it);
        } else {
            auto itConst = Constants.find(columnId);
            if (!optional) {
<<<<<<< HEAD
                AFL_VERIFY(itConst != Constants.end());
=======
                YDB_LOG_VERIFY_OR_THROW(itConst != Constants.end());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            } else {
                if (itConst == Constants.end()) {
                    return;
                }
            }
            Constants.erase(itConst);
        }
    }

    template <class TColumnIdOwner>
    void Remove(const std::vector<TColumnIdOwner>& columns, const bool optional = false) {
        for (auto&& i : columns) {
            Remove(i.GetColumnId(), optional);
        }
    }

    [[nodiscard]] TConclusionStatus CutFilter(const ui32 recordsCount, const ui32 limit, const bool reverse) {
        if (recordsCount < limit) {
            return TConclusionStatus::Success();
        }
        if (UseFilter) {
            auto filter = NArrow::TColumnFilter::BuildAllowFilter().Cut(recordsCount, limit, reverse);
            return AddFilter(filter);
        } else {
            *Filter = Filter->Cut(recordsCount, limit, reverse);
            return TConclusionStatus::Success();
        }
    }

    void RemainOnly(const std::vector<ui32>& columns, const bool useAsSequence);

    arrow::Datum GetDatumVerified(const ui32 columnId) const {
        auto chunked = GetAccessorVerified(columnId)->GetChunkedArray();
        if (chunked->num_chunks() == 1) {
            return chunked->chunk(0);
        }
        return chunked;
    }

    std::optional<arrow::Datum> GetDatumOptional(const ui32 columnId) const {
        auto acc = GetAccessorOptional(columnId);
        if (!acc) {
            return std::nullopt;
        }
        auto chunked = acc->GetChunkedArray();
        if (chunked->num_chunks() == 1) {
            return chunked->chunk(0);
        }
        return chunked;
    }

    std::shared_ptr<arrow::ChunkedArray> GetChunkedArrayVerified(const ui32 columnId) const {
        return GetAccessorVerified(columnId)->GetChunkedArray();
    }

    const std::shared_ptr<IChunkedArray>& GetAccessorVerified(const ui32 columnId) const {
        auto it = Accessors.find(columnId);
<<<<<<< HEAD
        AFL_VERIFY(it != Accessors.end())("id", columnId);
=======
        YDB_LOG_VERIFY_OR_THROW(it != Accessors.end(),
            {"id", columnId});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return it->second.GetData();
    }

    const std::shared_ptr<IChunkedArray>& GetAccessorOptional(const ui32 columnId) const {
        auto it = Accessors.find(columnId);
        if (it != Accessors.end()) {
            return it->second.GetData();
        } else {
            return Default<std::shared_ptr<IChunkedArray>>();
        }
    }

    std::shared_ptr<arrow::Array> GetArrayVerified(const ui32 columnId) const;

    std::shared_ptr<arrow::Field> GetFieldVerified(const ui32 columnId) const {
        auto it = Accessors.find(columnId);
<<<<<<< HEAD
        AFL_VERIFY(it != Accessors.end());
=======
        YDB_LOG_VERIFY_OR_THROW(it != Accessors.end());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return std::make_shared<arrow::Field>(::ToString(columnId), it->second->GetDataType());
    }

    ui32 GetFilteredCount(const ui32 recordsCount, const ui32 defLimit) const {
        return std::min(Filter->GetFilteredCount().value_or(recordsCount), defLimit);
    }

    const std::shared_ptr<NArrow::TColumnFilter>& GetAppliedFilter() const {
        return UseFilter ? Filter : Default<std::shared_ptr<NArrow::TColumnFilter>>();
    }

    std::shared_ptr<NArrow::TColumnFilter> GetNotAppliedFilter() const {
        return UseFilter ? nullptr : Filter;
    }

    // Narrows the collection by the filter. The filter has to be built in the current row space: the length of the held
    // arrays (filter applied) or the length of the already collected filter (filter not applied). A mismatch is an
    // invariant violation reported as a failed status (the process aborts in debug builds).
    [[nodiscard]] TConclusionStatus AddFilter(const TColumnFilter& filter);
};

}   // namespace NKikimr::NArrow::NAccessor
