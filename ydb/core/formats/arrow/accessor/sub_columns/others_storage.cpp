#include "others_storage.h"

#include <ydb/core/formats/arrow/accessor/plain/accessor.h>
#include <ydb/core/formats/arrow/accessor/sparsed/accessor.h>
#include <ydb/core/formats/arrow/container/filterable/filterable.h>
#include <ydb/core/formats/arrow/filter/filter.h>
#include <ydb/core/formats/arrow/arrow_helpers.h>

#include <ydb/library/formats/arrow/arrow_helpers.h>
#include <ydb/library/formats/arrow/simple_arrays_cache.h>

#include <yql/essentials/types/binary_json/read.h>
#include <ydb/library/conclusion/verify/verify.h>

namespace NKikimr::NArrow::NAccessor::NSubColumns {

TOthersData::TBuilderWithStats::TBuilderWithStats() {
    Builders = NArrow::MakeBuilders(GetSchema());
<<<<<<< HEAD
    AFL_VERIFY(Builders.size() == 3);
    AFL_VERIFY(Builders[0]->type()->id() == arrow::uint32()->id());
    AFL_VERIFY(Builders[1]->type()->id() == arrow::uint32()->id());
    AFL_VERIFY(Builders[2]->type()->id() == arrow::binary()->id());
=======
    YDB_LOG_VERIFY_OR_THROW(Builders.size() == 3);
    YDB_LOG_VERIFY_OR_THROW(Builders[0]->type()->id() == arrow::uint32()->id());
    YDB_LOG_VERIFY_OR_THROW(Builders[1]->type()->id() == arrow::uint32()->id());
    YDB_LOG_VERIFY_OR_THROW(Builders[2]->type()->id() == arrow::binary()->id());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    RecordIndex = static_cast<arrow::UInt32Builder*>(Builders[0].get());
    KeyIndex = static_cast<arrow::UInt32Builder*>(Builders[1].get());
    Values = static_cast<arrow::BinaryBuilder*>(Builders[2].get());
}

void TOthersData::TBuilderWithStats::AddImpl(const ui32 recordIndex, const ui32 keyIndex, const std::string_view* value) {
<<<<<<< HEAD
    AFL_VERIFY(Builders.size());
=======
    YDB_LOG_VERIFY_OR_THROW(Builders.size());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    if (StatsByKeyIndex.size() <= keyIndex) {
        StatsByKeyIndex.resize((keyIndex + 1) * 2);
    }
    if (value) {
        StatsByKeyIndex[keyIndex].AddValue(*value);
    }
    if (!LastRecordIndex) {
        LastRecordIndex = recordIndex;
        LastKeyIndex = keyIndex;
    } else {
<<<<<<< HEAD
        AFL_VERIFY(*LastRecordIndex < recordIndex || (*LastRecordIndex == recordIndex/* && *LastKeyIndex < keyIndex*/));
=======
        YDB_LOG_VERIFY_OR_THROW(*LastRecordIndex < recordIndex || (*LastRecordIndex == recordIndex/* && *LastKeyIndex < keyIndex*/));
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    }
    TStatusValidator::ValidateOrThrow(RecordIndex->Append(recordIndex));
    RTKeyIndexes.emplace_back(keyIndex);
    if (value) {
        TStatusValidator::ValidateOrThrow(Values->Append(value->data(), value->size()));
    } else {
        TStatusValidator::ValidateOrThrow(Values->AppendNull());
    }
    ++RecordsCount;
}

TOthersData TOthersData::TBuilderWithStats::Finish(const TFinishContext& finishContext) {
<<<<<<< HEAD
    AFL_VERIFY(Builders.size());
    auto arrRecordIndex = NArrow::FinishBuilder(std::move(Builders[0]));
    auto arrValues = NArrow::FinishBuilder(std::move(Builders[2]));
    AFL_VERIFY(arrRecordIndex->type()->id() == arrow::uint32()->id());
=======
    YDB_LOG_VERIFY_OR_THROW(Builders.size());
    auto arrRecordIndex = NArrow::FinishBuilder(std::move(Builders[0]));
    auto arrValues = NArrow::FinishBuilder(std::move(Builders[2]));
    YDB_LOG_VERIFY_OR_THROW(arrRecordIndex->type()->id() == arrow::uint32()->id());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    auto arrRecordIndexValue = std::static_pointer_cast<arrow::UInt32Array>(arrRecordIndex);
    std::optional<TDictStats> resultStats = finishContext.GetActualStats();
    if (finishContext.GetRemap()) {
        for (ui32 idx = 0; idx < RTKeyIndexes.size(); ++idx) {
<<<<<<< HEAD
            AFL_VERIFY(RTKeyIndexes[idx] < finishContext.GetRemap()->size());
            const ui32 newIndex = (*finishContext.GetRemap())[RTKeyIndexes[idx]];
            AFL_VERIFY(newIndex < finishContext.GetActualStats().GetColumnsCount());
            TStatusValidator::Validate(KeyIndex->Append(newIndex));
            if (idx) {
                const ui32 predKeyIndex = (*finishContext.GetRemap())[RTKeyIndexes[idx - 1]];
                AFL_VERIFY((arrRecordIndexValue->Value(idx - 1) < arrRecordIndexValue->Value(idx)) ||
                (arrRecordIndexValue->Value(idx - 1) == arrRecordIndexValue->Value(idx) && predKeyIndex < newIndex))(
                                                                   "r1", arrRecordIndexValue->Value(idx - 1))(
                                                                   "r2", arrRecordIndexValue->Value(idx))("k1", predKeyIndex)("k2", newIndex);
=======
            YDB_LOG_VERIFY_OR_THROW(RTKeyIndexes[idx] < finishContext.GetRemap()->size());
            const ui32 newIndex = (*finishContext.GetRemap())[RTKeyIndexes[idx]];
            YDB_LOG_VERIFY_OR_THROW(newIndex < finishContext.GetActualStats().GetColumnsCount());
            TStatusValidator::ValidateOrThrow(KeyIndex->Append(newIndex));
            if (idx) {
                const ui32 predKeyIndex = (*finishContext.GetRemap())[RTKeyIndexes[idx - 1]];
                YDB_LOG_VERIFY_OR_THROW((arrRecordIndexValue->Value(idx - 1) < arrRecordIndexValue->Value(idx)) ||
                (arrRecordIndexValue->Value(idx - 1) == arrRecordIndexValue->Value(idx) && predKeyIndex < newIndex),
                    {"r1", arrRecordIndexValue->Value(idx - 1)},
                    {"r2", arrRecordIndexValue->Value(idx)},
                    {"k1", predKeyIndex},
                    {"k2", newIndex});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            }
        }
    } else {
        for (ui32 idx = 0; idx < RTKeyIndexes.size(); ++idx) {
            TStatusValidator::ValidateOrThrow(KeyIndex->Append(RTKeyIndexes[idx]));
            if (idx) {
<<<<<<< HEAD
                AFL_VERIFY((arrRecordIndexValue->Value(idx - 1) < arrRecordIndexValue->Value(idx)) ||
                (arrRecordIndexValue->Value(idx - 1) == arrRecordIndexValue->Value(idx) && RTKeyIndexes[idx - 1] < RTKeyIndexes[idx]))("r1",
                                                                   arrRecordIndexValue->Value(idx - 1))("r2", arrRecordIndexValue->Value(idx))(
                                                                   "k1", RTKeyIndexes[idx - 1])("k2", RTKeyIndexes[idx]);
=======
                YDB_LOG_VERIFY_OR_THROW((arrRecordIndexValue->Value(idx - 1) < arrRecordIndexValue->Value(idx)) ||
                (arrRecordIndexValue->Value(idx - 1) == arrRecordIndexValue->Value(idx) && RTKeyIndexes[idx - 1] < RTKeyIndexes[idx]),
                    {"r1", arrRecordIndexValue->Value(idx - 1)},
                    {"r2", arrRecordIndexValue->Value(idx)},
                    {"k1", RTKeyIndexes[idx - 1]},
                    {"k2", RTKeyIndexes[idx]});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            }
        }
    }
    auto arrKeyIndexes = NArrow::FinishBuilder(std::move(Builders[1]));
    std::vector<std::shared_ptr<arrow::Array>> arrays = { arrRecordIndex, arrKeyIndexes, arrValues };
    return TOthersData(*resultStats, std::make_shared<TGeneralContainer>(arrow::RecordBatch::Make(GetSchema(), RecordsCount, arrays)));
}

class TUsedKeysCollection {
private:
    std::map<ui32, TDictStats::TRTStats> UsedKeys;
    const TDictStats& Stats;
    std::vector<ui32> OriginalKeys;

public:
    TUsedKeysCollection(const TDictStats& stats)
        : Stats(stats) {
    }

    std::vector<ui32> BuildDecoder() const {
        std::vector<ui32> keyIndexDecoder;
        if (!UsedKeys.size()) {
            return keyIndexDecoder;
        }
        keyIndexDecoder.resize(UsedKeys.rbegin()->first + 1, Max<ui32>());
        ui32 idx = 0;
        for (auto&& i : UsedKeys) {
            keyIndexDecoder[i.first] = idx++;
        }
        return keyIndexDecoder;
    }

    void AddKeyInfo(const ui32 keyIndex, const std::string_view value) {
        auto itUsedKey = UsedKeys.find(keyIndex);
        if (itUsedKey == UsedKeys.end()) {
            itUsedKey = UsedKeys.emplace(keyIndex, Stats.GetColumnName(keyIndex)).first;
        }
        itUsedKey->second.AddValue(value);
    }

    TDictStats BuildStats(const TSettings& settings, const ui32 recordsCount) const {
        TDictStats::TBuilder statBuilder;
        for (auto&& i : UsedKeys) {
            statBuilder.Add(i.second.GetKeyName(), i.second.GetRecordsCount(), i.second.GetDataSize(),
                i.second.GetAccessorType(settings, recordsCount), OthersExplicitBinaryJson);
        }
        return statBuilder.Finish();
    }
};

TOthersData TOthersData::ApplyFilter(const TColumnFilter& filter, const TSettings& settings) const {
    if (filter.IsTotalAllowFilter()) {
        return *this;
    } else if (filter.IsTotalDenyFilter()) {
        return TOthersData::BuildEmpty();
    }

    TOthersData::TIterator itOthersData = BuildIterator();
    bool currentAcceptance = filter.GetStartValue();
    ui32 filterIntervalStart = 0;
    ui32 shiftSkippedCount = 0;
    TColumnFilter newFilter = TColumnFilter::BuildAllowFilter();
    auto recordIndexBuilder = NArrow::MakeBuilder(arrow::uint32());
    auto valuesBuilder = NArrow::MakeBuilder(arrow::binary());
    TUsedKeysCollection usedKeys(Stats);
    std::vector<ui32> originalKeys;
    std::optional<ui32> predRecordIndex;
    const ui32 resultRecordsCount = filter.GetFilteredCountVerified();
    for (auto it = filter.GetFilter().begin(); itOthersData.IsValid() && it != filter.GetFilter().end(); ++it) {
        for (; itOthersData.IsValid(); itOthersData.Next()) {
            if (itOthersData.GetRecordIndex() < filterIntervalStart) {
<<<<<<< HEAD
                AFL_VERIFY(false);
            } else if (itOthersData.GetRecordIndex() < filterIntervalStart + *it) {
                if (currentAcceptance) {
                    AFL_VERIFY(shiftSkippedCount <= itOthersData.GetRecordIndex())("shift", shiftSkippedCount)(
                                                      "record_index", itOthersData.GetRecordIndex());
                    const ui32 filteredRecordIndex = itOthersData.GetRecordIndex() - shiftSkippedCount;
                    if (predRecordIndex) {
                        AFL_VERIFY(*predRecordIndex <= filteredRecordIndex)("pred", predRecordIndex)("index", filteredRecordIndex);
                    }
                    predRecordIndex = filteredRecordIndex;
                    AFL_VERIFY(filteredRecordIndex < resultRecordsCount)("new_record_index", filteredRecordIndex)("count", resultRecordsCount)(
                        "shift", shiftSkippedCount)("record_index", itOthersData.GetRecordIndex());
=======
                YDB_LOG_VERIFY_OR_THROW(false);
            } else if (itOthersData.GetRecordIndex() < filterIntervalStart + *it) {
                if (currentAcceptance) {
                    YDB_LOG_VERIFY_OR_THROW(shiftSkippedCount <= itOthersData.GetRecordIndex(),
                        {"shift", shiftSkippedCount},
                        {"recordIndex", itOthersData.GetRecordIndex()});
                    const ui32 filteredRecordIndex = itOthersData.GetRecordIndex() - shiftSkippedCount;
                    if (predRecordIndex) {
                        YDB_LOG_VERIFY_OR_THROW(*predRecordIndex <= filteredRecordIndex,
                            {"pred", predRecordIndex},
                            {"index", filteredRecordIndex});
                    }
                    predRecordIndex = filteredRecordIndex;
                    YDB_LOG_VERIFY_OR_THROW(filteredRecordIndex < resultRecordsCount,
                        {"newRecordIndex", filteredRecordIndex},
                        {"count", resultRecordsCount},
                        {"shift", shiftSkippedCount},
                        {"recordIndex", itOthersData.GetRecordIndex()});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
                    NArrow::Append<arrow::UInt32Type>(*recordIndexBuilder, filteredRecordIndex);
                    NArrow::Append<arrow::BinaryType>(*valuesBuilder, arrow::util::string_view(itOthersData.GetRawValue().data(), itOthersData.GetRawValue().size()));
                    originalKeys.emplace_back(itOthersData.GetKeyIndex());
                    usedKeys.AddKeyInfo(itOthersData.GetKeyIndex(), itOthersData.GetRawValue());
                }
            } else {
                break;
            }
        }
        if (!currentAcceptance) {
            shiftSkippedCount += *it;
        }
        currentAcceptance = !currentAcceptance;
        filterIntervalStart += *it;
    }
    auto stats = usedKeys.BuildStats(settings, resultRecordsCount);
    const std::vector<ui32> decoder = usedKeys.BuildDecoder();
    auto keyIndexBuilder = NArrow::MakeBuilder(arrow::uint32());
    for (auto&& i : originalKeys) {
        NArrow::Append<arrow::UInt32Type>(*keyIndexBuilder, decoder[i]);
    }
    auto recordIndexes = NArrow::FinishBuilder(std::move(recordIndexBuilder));
    auto keyIndexes = NArrow::FinishBuilder(std::move(keyIndexBuilder));
    auto values = NArrow::FinishBuilder(std::move(valuesBuilder));

    std::vector<std::shared_ptr<IChunkedArray>> arrays = { std::make_shared<TTrivialArray>(recordIndexes),
        std::make_shared<TTrivialArray>(keyIndexes), std::make_shared<TTrivialArray>(values) };
    auto records = std::make_shared<TGeneralContainer>(GetSchema(), std::move(arrays));
    return TOthersData(stats, records);
}

TOthersData TOthersData::Slice(const ui32 offset, const ui32 count, const TSettings& settings) const {
<<<<<<< HEAD
    AFL_VERIFY(Records->GetColumnsCount() == 3);
=======
    YDB_LOG_VERIFY_OR_THROW(Records->GetColumnsCount() == 3);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    if (!count || !Records || !Records->num_rows()) {
        return TOthersData::BuildEmpty();
    }
    TOthersData::TIterator itOthersData = BuildIterator();
    if (!itOthersData.IsValid()) {
        return TOthersData::BuildEmpty();
    }
    std::optional<ui32> startPosition = itOthersData.FindPosition(offset);
    std::optional<ui32> finishPosition = itOthersData.FindPosition(offset + count);
    if (!startPosition || startPosition == finishPosition) {
        return TOthersData::BuildEmpty();
    }
    TUsedKeysCollection usedKeys(Stats);
    {
        itOthersData.MoveToPosition(*startPosition);
        for (; itOthersData.IsValid() && itOthersData.GetRecordIndex() < offset + count; itOthersData.Next()) {
            usedKeys.AddKeyInfo(itOthersData.GetKeyIndex(), itOthersData.GetRawValue());
        }
    }
    const std::vector<ui32> keyIndexDecoder = usedKeys.BuildDecoder();
    const TDictStats sliceStats = usedKeys.BuildStats(settings, count);

    {
        auto recordIndexBuilder = NArrow::MakeBuilder(arrow::uint32());
        auto keyIndexBuilder = NArrow::MakeBuilder(arrow::uint32());
        itOthersData.MoveToPosition(*startPosition);
        for (; itOthersData.IsValid() && itOthersData.GetRecordIndex() < offset + count; itOthersData.Next()) {
            NArrow::Append<arrow::UInt32Type>(*recordIndexBuilder, itOthersData.GetRecordIndex() - offset);
<<<<<<< HEAD
            AFL_VERIFY(itOthersData.GetKeyIndex() < keyIndexDecoder.size());
            const ui32 newKeyIndex = keyIndexDecoder[itOthersData.GetKeyIndex()];
            AFL_VERIFY(newKeyIndex < sliceStats.GetColumnsCount());
=======
            YDB_LOG_VERIFY_OR_THROW(itOthersData.GetKeyIndex() < keyIndexDecoder.size());
            const ui32 newKeyIndex = keyIndexDecoder[itOthersData.GetKeyIndex()];
            YDB_LOG_VERIFY_OR_THROW(newKeyIndex < sliceStats.GetColumnsCount());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            NArrow::Append<arrow::UInt32Type>(*keyIndexBuilder, keyIndexDecoder[itOthersData.GetKeyIndex()]);
        }
        auto recordIndexes = NArrow::FinishBuilder(std::move(recordIndexBuilder));
        auto keyIndexes = NArrow::FinishBuilder(std::move(keyIndexBuilder));
        std::vector<std::shared_ptr<IChunkedArray>> arrays = { std::make_shared<TTrivialArray>(recordIndexes),
            std::make_shared<TTrivialArray>(keyIndexes),
            GetValuesArray()->ISlice(*startPosition, finishPosition.value_or(GetValuesArray()->GetRecordsCount()) - *startPosition) };
        auto sliceRecords = std::make_shared<TGeneralContainer>(GetSchema(), std::move(arrays));
        return TOthersData(sliceStats, sliceRecords);
    }
}

TOthersData TOthersData::BuildEmpty() {
    static TOthersData result = []() {
        auto records = std::make_shared<TGeneralContainer>(0);
        for (auto&& f : TOthersData::GetSchema()->fields()) {
            records->AddField(f, NArrow::TThreadSimpleArraysCache::GetNull(f->type(), 0)).Validate();
        }
        return TOthersData(TDictStats::BuildEmpty(), records);
    }();
    return result;
}

TConclusion<std::shared_ptr<TJsonPathAccessor>> TOthersData::GetPathAccessor(const std::string_view path, const ui32 recordsCount) const {
    auto jsonPathAccessorTrie = std::make_shared<NKikimr::NArrow::NAccessor::NSubColumns::TJsonPathAccessorTrie>();
    for (ui32 i = 0; i < Stats.GetColumnsCount(); ++i) {
        auto insertResult = jsonPathAccessorTrie->Insert(ToJsonPath(Stats.GetColumnName(i)), nullptr, OthersExplicitBinaryJson, i);
        AFL_VERIFY(insertResult.IsSuccess())("error", insertResult.GetErrorMessage());
    }
    auto accessorResult = jsonPathAccessorTrie->GetAccessor(path);
    if (accessorResult.IsFail()) {
        return accessorResult;
    }

    auto accessor = accessorResult.DetachResult();
    if (!accessor) {
        return std::shared_ptr<TJsonPathAccessor>{};
    }

    auto idx = accessor->GetCookie();
    if (!idx) {
        return std::make_shared<TJsonPathAccessor>(
            std::make_shared<TSparsedArray>(nullptr, arrow::binary(), recordsCount), TString{}, OthersExplicitBinaryJson);
    }
    TColumnFilter filter = TColumnFilter::BuildAllowFilter();
    for (TIterator it(Records); it.IsValid(); it.Next()) {
        filter.Add(it.GetKeyIndex() == *idx);
    }
    auto recordsFiltered = NArrow::ApplyFilter(filter, Records);
    auto table = recordsFiltered->BuildTableVerified(std::set<std::string>({ "record_idx", "value" }));

    TSparsedArray::TBuilder builder(nullptr, arrow::binary());
    auto batch = ToBatch(table);
    builder.AddChunk(recordsCount, batch->GetColumnByName("record_idx"), batch->GetColumnByName("value"));
    return std::make_shared<TJsonPathAccessor>(builder.Finish(), accessor->GetRemainingPath(), OthersExplicitBinaryJson);
}

NArrow::NAccessor::TJsonValueView TOthersData::TIterator::GetValue() const {
<<<<<<< HEAD
    AFL_VERIFY(IsValid());
=======
    YDB_LOG_VERIFY_OR_THROW(IsValid());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    auto view = Values->GetView(CurrentIndex);
    return NArrow::NAccessor::TJsonValueView::OfBinaryJson(TStringBuf(view.data(), view.size()));
}

}   // namespace NKikimr::NArrow::NAccessor::NSubColumns
