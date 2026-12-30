#include "filter.h"

#include <ydb/core/formats/arrow/accessor/abstract/accessor.h>
#include <ydb/core/formats/arrow/switch/switch_type.h>

#include <ydb/library/actors/core/log.h>
#include <ydb/library/formats/arrow/arrow_helpers.h>
#include <ydb/library/yverify_stream/yverify_stream.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/array/builder_primitive.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/chunked_array.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/compute/api_vector.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/record_batch.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/table.h>
#include <ydb/library/conclusion/verify/verify.h>

namespace NKikimr::NArrow {

#define Y_VERIFY_OK(status) YDB_ABORT_UNLESS_OR_THROW(status.ok(), "%s", status.ToString().c_str())

TColumnFilter::TSlicesIterator::TSlicesIterator(const TColumnFilter& owner, const std::optional<ui32> start, const std::optional<ui32> count)
    : Owner(owner)
    , StartIndex(start)
    , Count(count) {
    AFL_VERIFY(!!StartIndex == !!Count);
    AFL_VERIFY(Owner.GetFilter().size());
    if (StartIndex) {
        AFL_VERIFY(*StartIndex + *Count <= owner.GetRecordsCountVerified())("start", *StartIndex)("count", *count)("size", owner.GetRecordsCount());
    }
}

TColumnFilter::TApplyContext& TColumnFilter::TApplyContext::Slice(const ui32 start, const ui32 count) {
<<<<<<< HEAD
    AFL_VERIFY(!StartPos && !Count);
=======
    YDB_LOG_VERIFY_OR_THROW(!StartPos && !Count);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    StartPos = start;
    Count = count;
    return *this;
}

ui32 TColumnFilter::TSlicesIterator::GetSliceSize() const {
    AFL_VERIFY(IsValid());
    if (!StartIndex) {
        return *CurrentIterator;
    } else {
        const ui32 startIndex = GetStartIndex();
        const ui32 finishIndex = std::min<ui32>(CurrentStartIndex + *CurrentIterator, *StartIndex + *Count);
        AFL_VERIFY(startIndex < finishIndex)("start", startIndex)("finish", finishIndex);
        return finishIndex - startIndex;
    }
}

void TColumnFilter::TSlicesIterator::Start() {
    CurrentStartIndex = 0;
    CurrentIsFiltered = Owner.GetStartValue();
    CurrentIterator = Owner.GetFilter().begin();
    if (StartIndex) {
        while (IsValid() && CurrentStartIndex + *CurrentIterator < *StartIndex) {
            AFL_VERIFY(Next());
        }
        AFL_VERIFY(IsValid());
    }
}

bool TColumnFilter::TSlicesIterator::Next() {
    AFL_VERIFY(IsValid());
    CurrentIsFiltered = !CurrentIsFiltered;
    CurrentStartIndex += *CurrentIterator;
    ++CurrentIterator;
    return IsValid();
}

bool TColumnFilter::TIterator::Next(const ui32 size) {
    YDB_ABORT_UNLESS_OR_THROW(size);
    if (CurrentRemainVolume > size) {
        InternalPosition += size;
        CurrentRemainVolume -= size;
        return true;
    }
    if (!FilterPointer && CurrentRemainVolume == size) {
        InternalPosition += size;
        CurrentRemainVolume -= size;
        return false;
    }
    YDB_ABORT_UNLESS_OR_THROW(FilterPointer);
    ui32 sizeRemain = size;
    while (Position != FinishPosition) {
        const ui32 currentVolume = (*FilterPointer)[Position];
        if (currentVolume > sizeRemain + InternalPosition) {
            InternalPosition += sizeRemain;
            CurrentRemainVolume = currentVolume - InternalPosition;
            return true;
        } else {
            sizeRemain -= currentVolume - InternalPosition;
            InternalPosition = 0;
            CurrentValue = !CurrentValue;
            Position += DeltaPosition;
        }
    }
    YDB_ABORT_UNLESS_OR_THROW(Position == FinishPosition);
    CurrentRemainVolume = 0;
    return false;
}

TString TColumnFilter::TIterator::DebugString() const {
    TStringBuilder sb;
    if (FilterPointer) {
        sb << "filter_pointer=";
        ui32 idx = 0;
        ui64 sum = 0;
        for (auto&& i : *FilterPointer) {
            sb << i << ",";
            sum += i;
            if (++idx > 100) {
                break;
            }
        }
        sb << ";sum=" << sum << ";";
    }
    sb << "internal_position=" << InternalPosition << ";";
    sb << "position=" << Position << ";";
    sb << "current=" << CurrentValue << ";";
    sb << "finish=" << FinishPosition << ";";
    sb << "delta=" << DeltaPosition << ";";
    sb << "remain=" << CurrentRemainVolume << ";";
    return sb;
}

std::shared_ptr<arrow::BooleanArray> TColumnFilter::BuildArrowFilter(
    const ui32 expectedSize, const std::optional<ui32> startPos, const std::optional<ui32> count) const {
<<<<<<< HEAD
    AFL_VERIFY(!!startPos == !!count);
=======
    YDB_LOG_VERIFY_OR_THROW(!!startPos == !!count);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    auto& simpleFilter = BuildSimpleFilter();
    arrow::BooleanBuilder builder;
    auto res = builder.Reserve(count.value_or(expectedSize));
    if (startPos) {
<<<<<<< HEAD
        AFL_VERIFY(*startPos + *count <= simpleFilter.size());
=======
        YDB_LOG_VERIFY_OR_THROW(*startPos + *count <= simpleFilter.size());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        Y_VERIFY_OK(builder.AppendValues(simpleFilter.begin() + *startPos, simpleFilter.begin() + *startPos + *count));
    } else {
        Y_VERIFY_OK(builder.AppendValues(simpleFilter));
    }
    std::shared_ptr<arrow::BooleanArray> out;
    TStatusValidator::ValidateOrThrow(builder.Finish(&out));
    return out;
}

bool TColumnFilter::IsTotalAllowFilter() const {
    if (DefaultFilterValue && Filter.empty()) {
        return true;
    }
    if (Filter.size() == 1 && LastValue) {
        return true;
    }
    return false;
}

bool TColumnFilter::IsTotalDenyFilter() const {
    if (!DefaultFilterValue && Filter.empty()) {
        return true;
    }
    if (Filter.size() == 1 && !LastValue) {
        return true;
    }
    return false;
}

void TColumnFilter::Reset(const ui32 count) {
    RecordsCount = 0;
    FilterPlain.reset();
    Filter.clear();
    Filter.reserve(count / 4);
}

void TColumnFilter::Add(const bool value, const ui32 count) {
    if (!count) {
        return;
    }
    if (Y_UNLIKELY(LastValue != value || !RecordsCount)) {
        Filter.emplace_back(count);
        LastValue = value;
    } else {
        Filter.back() += count;
    }
    RecordsCount += count;
}

ui32 TColumnFilter::CrossSize(const ui32 s1, const ui32 f1, const ui32 s2, const ui32 f2) {
    const ui32 f = std::min(f1, f2);
    const ui32 s = std::max(s1, s2);
    YDB_ABORT_UNLESS_OR_THROW(f >= s);
    return f - s;
}

std::shared_ptr<arrow::Table> ApplyArrowFilterToTable(const std::shared_ptr<arrow::Table>& table, const TColumnFilter& filter) {
    auto res = arrow::compute::Filter(table, filter.BuildArrowFilter(table->num_rows()));
    YDB_LOG_VERIFY_OR_THROW(res.ok(), {"status", res.status().ToString()});
    YDB_ABORT_UNLESS_OR_THROW(res->kind() == arrow::Datum::TABLE);
    return res->table();
}

std::shared_ptr<arrow::Table> ApplySlicesToTable(const std::shared_ptr<arrow::Table>& table, TColumnFilter::TSlicesIterator slices) {
    std::vector<std::shared_ptr<arrow::Table>> slicesData;
    for (slices.Start(); slices.IsValid(); slices.Next()) {
        if (!slices.IsFiltered()) {
            continue;
        }
        slicesData.emplace_back(table->Slice(slices.GetStartIndex(), slices.GetSliceSize()));
    }
    return TStatusValidator::GetValid(arrow::ConcatenateTables(slicesData));
}

namespace {

void VerifyFilterSize(const TColumnFilter& filter, const ui32 recordsCount, const TColumnFilter::TApplyContext& context) {
    if (!filter.IsEmpty()) {
        if (context.HasSlice()) {
<<<<<<< HEAD
            AFL_VERIFY(filter.GetRecordsCountVerified() >= *context.GetStartPos() + *context.GetCount())(
                                                                                    "filter_size", filter.GetRecordsCountVerified())(
                                                                                    "start", context.GetStartPos())("count", context.GetCount());
            AFL_VERIFY(*context.GetCount() == (size_t)recordsCount)("count", context.GetCount())("batch_size", recordsCount);
        } else {
            AFL_VERIFY(filter.GetRecordsCountVerified() == (size_t)recordsCount)("filter_size", filter.GetRecordsCountVerified())(
                                                             "batch_size", recordsCount);
=======
            YDB_LOG_VERIFY_OR_THROW(filter.GetRecordsCountVerified() >= *context.GetStartPos() + *context.GetCount(),
                {"filterSize", filter.GetRecordsCountVerified()},
                {"start", context.GetStartPos()},
                {"count", context.GetCount()});
            YDB_LOG_VERIFY_OR_THROW(*context.GetCount() == (size_t)recordsCount,
                {"count", context.GetCount()},
                {"batchSize", recordsCount});
        } else {
            YDB_LOG_VERIFY_OR_THROW(filter.GetRecordsCountVerified() == (size_t)recordsCount,
                {"filterSize", filter.GetRecordsCountVerified()},
                {"batchSize", recordsCount});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        }
    }
}

bool ShouldTrySlices(const TColumnFilter& filter, const TColumnFilter::TApplyContext& context) {
    return context.GetTrySlices() && filter.GetFilter().size() * 10 < filter.GetRecordsCountVerified() &&
        filter.GetRecordsCountVerified() < filter.GetFilteredCountVerified() * 50;
}

class TArrowTableFilterable: public TColumnFilter::IFilterable {
private:
    std::shared_ptr<arrow::Table> Table;

public:
    explicit TArrowTableFilterable(const std::shared_ptr<arrow::Table>& table)
        : Table(table) {
    }

    const std::shared_ptr<arrow::Table>& GetData() const {
        return Table;
    }

    ui32 GetRecordsCount() const override {
        return Table ? Table->num_rows() : 0;
    }

    void ApplyEmpty() override {
        Table = Table->Slice(0, 0);
    }

    void ApplyArrowFilter(const TColumnFilter& filter) override {
        Table = ApplyArrowFilterToTable(Table, filter);
    }

    void ApplySlicesFilter(TColumnFilter::TSlicesIterator slices) override {
        Table = ApplySlicesToTable(Table, slices);
    }
};

class TArrowRecordBatchFilterable: public TColumnFilter::IFilterable {
private:
    std::shared_ptr<arrow::RecordBatch> Batch;

public:
    explicit TArrowRecordBatchFilterable(const std::shared_ptr<arrow::RecordBatch>& batch)
        : Batch(batch) {
    }

    const std::shared_ptr<arrow::RecordBatch>& GetData() const {
        return Batch;
    }

    ui32 GetRecordsCount() const override {
        return Batch ? Batch->num_rows() : 0;
    }

    void ApplyEmpty() override {
        Batch = Batch->Slice(0, 0);
    }

    void ApplyArrowFilter(const TColumnFilter& filter) override {
        auto res = arrow::compute::Filter(Batch, filter.BuildArrowFilter(Batch->num_rows()));
        YDB_LOG_VERIFY_OR_THROW(res.ok(), {"status", res.status().ToString()});
        YDB_ABORT_UNLESS_OR_THROW(res->kind() == arrow::Datum::RECORD_BATCH);
        Batch = res->record_batch();
    }

    void ApplySlicesFilter(TColumnFilter::TSlicesIterator slices) override {
        AFL_VERIFY(slices.GetRecordsCount() == Batch->num_rows());
        std::vector<std::shared_ptr<arrow::RecordBatch>> slicesData;
        for (slices.Start(); slices.IsValid(); slices.Next()) {
            if (!slices.IsFiltered()) {
                continue;
            }
            slicesData.emplace_back(Batch->Slice(slices.GetStartIndex(), slices.GetSliceSize()));
        }
        Batch = NArrow::ToBatch(TStatusValidator::GetValid(arrow::Table::FromRecordBatches(slicesData)));
    }
};

}   // namespace

void TColumnFilter::Apply(std::shared_ptr<IFilterable>& batch, const TApplyContext& context) const {
    if (!batch || !batch->GetRecordsCount()) {
        return;
    }
    VerifyFilterSize(*this, batch->GetRecordsCount(), context);
    if (IsTotalDenyFilter()) {
        batch->ApplyEmpty();
        return;
    }
    if (IsTotalAllowFilter()) {
        return;
    }
    if (ShouldTrySlices(*this, context)) {
        batch->ApplySlicesFilter(BuildSlicesIterator(context.GetStartPos(), context.GetCount()));
    } else if (context.HasSlice()) {
        batch->ApplyArrowFilter(Slice(*context.GetStartPos(), *context.GetCount()));
    } else {
        batch->ApplyArrowFilter(*this);
    }
}

void TColumnFilter::Apply(std::shared_ptr<arrow::RecordBatch>& batch, const TApplyContext& context) const {
    if (!batch || !batch->num_rows()) {
        return;
    }
    auto filterable = std::make_shared<TArrowRecordBatchFilterable>(batch);
    std::shared_ptr<IFilterable> impl = filterable;
    Apply(impl, context);
    batch = filterable->GetData();
}

void TColumnFilter::Apply(std::shared_ptr<arrow::Table>& batch, const TApplyContext& context) const {
    if (!batch || !batch->num_rows()) {
        return;
    }
    auto filterable = std::make_shared<TArrowTableFilterable>(batch);
    std::shared_ptr<IFilterable> impl = filterable;
    Apply(impl, context);
    batch = filterable->GetData();
}

void TColumnFilter::Apply(const ui32 expectedRecordsCount, std::vector<arrow::Datum*>& datums) const {
    if (IsTotalAllowFilter()) {
        return;
    }
    if (IsTotalDenyFilter()) {
        for (auto&& d : datums) {
<<<<<<< HEAD
            AFL_VERIFY(d);
=======
            YDB_LOG_VERIFY_OR_THROW(d);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            switch (d->kind()) {
                case arrow::Datum::ARRAY:
                    *d = d->array()->Slice(0, 0);
                    break;
                case arrow::Datum::CHUNKED_ARRAY:
                    *d = d->chunked_array()->Slice(0, 0);
                    break;
                case arrow::Datum::RECORD_BATCH:
                    *d = d->record_batch()->Slice(0, 0);
                    break;
                case arrow::Datum::TABLE:
                    *d = d->table()->Slice(0, 0);
                    break;
                default:
<<<<<<< HEAD
                    AFL_VERIFY(false);
=======
                    YDB_LOG_VERIFY_OR_THROW(false);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            }
        }
    } else {
        auto filter = BuildArrowFilter(expectedRecordsCount);
        for (auto&& d : datums) {
<<<<<<< HEAD
            AFL_VERIFY(d);
            *d = TStatusValidator::GetValid(arrow::compute::Filter(*d, filter));
=======
            YDB_LOG_VERIFY_OR_THROW(d);
            *d = TStatusValidator::GetValidOrThrow(arrow::compute::Filter(*d, filter));
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        }
    }
}

std::shared_ptr<NAccessor::IChunkedArray> TColumnFilter::Apply(
    const std::shared_ptr<NAccessor::IChunkedArray>& source, const TApplyContext& context /*= Default<TApplyContext>()*/) const {
    if (context.HasSlice()) {
        auto sliceArray = source->ISlice(*context.GetStartPos(), *context.GetCount());
        return sliceArray->ApplyFilter(*this, sliceArray);
    } else {
        return source->ApplyFilter(*this, source);
    }
}

const std::vector<bool>& TColumnFilter::BuildSimpleFilter() const {
    if (!FilterPlain) {
        YDB_ABORT_UNLESS_OR_THROW(RecordsCount);
        std::vector<bool> result;
        result.resize(RecordsCount, true);
        bool currentValue = GetStartValue();
        ui32 currentPosition = 0;
        for (auto&& i : Filter) {
            if (!currentValue) {
                memset(&result[currentPosition], 0, sizeof(bool) * i);
            }
            currentPosition += i;
            currentValue = !currentValue;
        }
        FilterPlain = std::move(result);
    }
    return *FilterPlain;
}

class TMergePolicyAnd {
private:
public:
    static bool HasValue(const bool /*a*/, const bool /*b*/) {
        return true;
    }
    static bool Calc(const bool a, const bool b) {
        return a && b;
    }
    static TColumnFilter MergeWithSimple(const TColumnFilter& filter, const bool simpleValue) {
        if (simpleValue) {
            return filter;
        } else {
            return TColumnFilter::BuildDenyFilter();
        }
    }
    static TColumnFilter MergeWithSimple(const bool simpleValue, const TColumnFilter& filter) {
        return MergeWithSimple(filter, simpleValue);
    }
};

class TMergePolicyOr {
private:
public:
    static bool HasValue(const bool /*a*/, const bool /*b*/) {
        return true;
    }
    static bool Calc(const bool a, const bool b) {
        return a || b;
    }
    static TColumnFilter MergeWithSimple(const TColumnFilter& filter, const bool simpleValue) {
        if (simpleValue) {
            return TColumnFilter::BuildAllowFilter();
        } else {
            return filter;
        }
    }
    static TColumnFilter MergeWithSimple(const bool simpleValue, const TColumnFilter& filter) {
        return MergeWithSimple(filter, simpleValue);
    }
};

class TMergePolicyApplyFilter {
private:
public:
    static bool HasValue(const bool /*a*/, const bool b) {
        return b;
    }
    static bool Calc(const bool a, const bool /*b*/) {
        return a;
    }
    static TColumnFilter MergeWithSimple(const TColumnFilter& filter, const bool simpleValue) {
        if (simpleValue) {
            return filter;
        } else {
            return TColumnFilter::BuildDenyFilter();
        }
    }
    static TColumnFilter MergeWithSimple(const bool simpleValue, const TColumnFilter& filter) {
        const auto count = filter.GetRecordsCount();
        if (simpleValue) {
            TColumnFilter result = TColumnFilter::BuildAllowFilter();
            if (count) {
                result.Add(true, *count);
            }
            return result;
        } else {
            TColumnFilter result = TColumnFilter::BuildDenyFilter();
            if (count) {
                result.Add(false, *count);
            }
            return result;
        }
    }
};

class TColumnFilter::TMergerImpl {
private:
    const TColumnFilter& Filter1;
    const TColumnFilter& Filter2;

public:
    TMergerImpl(const TColumnFilter& filter1, const TColumnFilter& filter2)
        : Filter1(filter1)
        , Filter2(filter2) {
    }

    template <class TMergePolicy>
    TColumnFilter Merge() const {
        if (Filter1.empty() && Filter2.empty()) {
            return TColumnFilter(TMergePolicy::Calc(Filter1.DefaultFilterValue, Filter2.DefaultFilterValue));
        } else if (Filter1.empty()) {
            return TMergePolicy::MergeWithSimple(Filter1.DefaultFilterValue, Filter2);
        } else if (Filter2.empty()) {
            return TMergePolicy::MergeWithSimple(Filter1, Filter2.DefaultFilterValue);
        } else {
            YDB_ABORT_UNLESS_OR_THROW(Filter1.RecordsCount == Filter2.RecordsCount);
            auto it1 = Filter1.Filter.cbegin();
            auto it2 = Filter2.Filter.cbegin();

            std::vector<ui32> resultFilter;
            resultFilter.reserve(Filter1.Filter.size() + Filter2.Filter.size());
            ui32 pos1 = 0;
            ui32 pos2 = 0;
            bool curValue1 = Filter1.GetStartValue();
            bool curValue2 = Filter2.GetStartValue();
            bool curCurrent = false;
            ui32 count = 0;

            while (it1 != Filter1.Filter.cend() && it2 != Filter2.Filter.cend()) {
                const ui32 delta = TColumnFilter::CrossSize(pos2, pos2 + *it2, pos1, pos1 + *it1);
                if (delta && TMergePolicy::HasValue(curValue1, curValue2)) {
                    if (!count || curCurrent != TMergePolicy::Calc(curValue1, curValue2)) {
                        resultFilter.emplace_back(delta);
                        curCurrent = TMergePolicy::Calc(curValue1, curValue2);
                    } else {
                        resultFilter.back() += delta;
                    }
                    count += delta;
                }
                if (pos1 + *it1 < pos2 + *it2) {
                    pos1 += *it1;
                    curValue1 = !curValue1;
                    ++it1;
                } else if (pos1 + *it1 > pos2 + *it2) {
                    pos2 += *it2;
                    curValue2 = !curValue2;
                    ++it2;
                } else {
                    curValue2 = !curValue2;
                    curValue1 = !curValue1;
                    pos1 += *it1;
                    pos2 += *it2;
                    ++it1;
                    ++it2;
                }
            }
            YDB_ABORT_UNLESS_OR_THROW(it1 == Filter1.Filter.end() && it2 == Filter2.Filter.cend());
            TColumnFilter result = TColumnFilter::BuildAllowFilter();
            std::swap(resultFilter, result.Filter);
            std::swap(curCurrent, result.LastValue);
            std::swap(count, result.RecordsCount);
            return result;
        }
    }
};

TColumnFilter TColumnFilter::And(const TColumnFilter& extFilter) const {
    ResetCaches();
    return TMergerImpl(*this, extFilter).Merge<TMergePolicyAnd>();
}

TColumnFilter TColumnFilter::Or(const TColumnFilter& extFilter) const {
    ResetCaches();
    return TMergerImpl(*this, extFilter).Merge<TMergePolicyOr>();
}

TColumnFilter TColumnFilter::ApplyFilterFrom(const TColumnFilter& extFilter) const {
    ResetCaches();
    return TMergerImpl(*this, extFilter).Merge<TMergePolicyApplyFilter>();
}

TColumnFilter TColumnFilter::CombineSequentialAnd(const TColumnFilter& extFilter) const {
    ResetCaches();
    if (Filter.empty()) {
        return TMergePolicyAnd::MergeWithSimple(DefaultFilterValue, extFilter);
    } else if (extFilter.Filter.empty()) {
        return TMergePolicyAnd::MergeWithSimple(*this, extFilter.DefaultFilterValue);
    } else {
        auto itSelf = Filter.begin();
        auto itExt = extFilter.Filter.cbegin();

        std::vector<ui32> resultFilter;
        resultFilter.reserve(Filter.size() + extFilter.Filter.size());
        ui32 selfPos = 0;
        ui32 extPos = 0;
        bool curSelf = GetStartValue();
        bool curExt = extFilter.GetStartValue();
        bool curCurrent = false;
        ui32 count = 0;

        while (itSelf != Filter.end()) {
            YDB_ABORT_UNLESS_OR_THROW(!curSelf || itExt != extFilter.Filter.cend());
            const ui32 delta = curSelf ? CrossSize(extPos, extPos + *itExt, selfPos, selfPos + *itSelf) : *itSelf;
            if (delta) {
                if (!count || curCurrent != (curSelf && curExt)) {
                    resultFilter.emplace_back(delta);
                    curCurrent = curSelf && curExt;
                } else {
                    resultFilter.back() += delta;
                }
                count += delta;
            }
            if (!curSelf) {
                extPos += *itSelf;
                selfPos += *itSelf;
                curSelf = !curSelf;
                ++itSelf;
            } else if (selfPos + *itSelf < extPos + *itExt) {
                selfPos += *itSelf;
                curSelf = !curSelf;
                ++itSelf;
            } else if (selfPos + *itSelf > extPos + *itExt) {
                extPos += *itExt;
                curExt = !curExt;
                ++itExt;
            } else {
                curExt = !curExt;
                curSelf = !curSelf;
                selfPos += *itSelf;
                extPos += *itExt;
                ++itSelf;
                ++itExt;
            }
        }
<<<<<<< HEAD
        AFL_VERIFY(itSelf == Filter.end() && itExt == extFilter.Filter.cend());
=======
        YDB_LOG_VERIFY_OR_THROW(itSelf == Filter.end() && itExt == extFilter.Filter.cend());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        TColumnFilter result = TColumnFilter::BuildAllowFilter();
        std::swap(resultFilter, result.Filter);
        std::swap(curCurrent, result.LastValue);
        std::swap(count, result.RecordsCount);
        return result;
    }
}

TColumnFilter::TIterator TColumnFilter::GetBegin(const bool reverse, const ui32 expectedSize) const {
    return GetIterator(reverse, expectedSize, 0);
}

TColumnFilter::TIterator TColumnFilter::GetIterator(const bool reverse, const ui32 expectedSize, const ui64 startOffset) const {
<<<<<<< HEAD
    AFL_VERIFY(expectedSize >= startOffset);
=======
    YDB_LOG_VERIFY_OR_THROW(expectedSize >= startOffset);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    if (IsTotalAllowFilter()) {
        return TIterator(reverse, expectedSize, true, startOffset);
    } else if (IsTotalDenyFilter()) {
        return TIterator(reverse, expectedSize, false, startOffset);
    } else {
<<<<<<< HEAD
        AFL_VERIFY(expectedSize == GetRecordsCountVerified())("expected", expectedSize)("count", GetRecordsCountVerified())("reverse", reverse);
=======
        YDB_LOG_VERIFY_OR_THROW(expectedSize == GetRecordsCountVerified(),
            {"expected", expectedSize},
            {"count", GetRecordsCountVerified()},
            {"reverse", reverse});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return TIterator(reverse, Filter, GetStartValue(reverse), startOffset);
    }
}

std::optional<ui32> TColumnFilter::GetFilteredCount() const {
    if (!FilteredCount) {
        if (IsTotalAllowFilter()) {
            if (!RecordsCount) {
                return {};
            } else {
                FilteredCount = RecordsCount;
            }
        } else if (IsTotalDenyFilter()) {
            FilteredCount = 0;
        } else {
            FilteredCount = 0;
            bool current = GetStartValue();
            for (auto&& i : Filter) {
                if (current) {
                    *FilteredCount += i;
                }
                current = !current;
            }
        }
    }
    return *FilteredCount;
}

void TColumnFilter::Append(const TColumnFilter& filter) {
    bool currentVal = filter.GetStartValue();
    for (auto&& i : filter.Filter) {
        Add(currentVal, i);
        currentVal = !currentVal;
    }
}

std::optional<ui32> TColumnFilter::GetRecordsCount() const {
    if (Filter.size()) {
<<<<<<< HEAD
        AFL_VERIFY(RecordsCount);
=======
        YDB_LOG_VERIFY_OR_THROW(RecordsCount);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return RecordsCount;
    } else {
        return std::nullopt;
    }
}

ui32 TColumnFilter::GetRecordsCountVerified() const {
<<<<<<< HEAD
    AFL_VERIFY(Filter.size());
    AFL_VERIFY(RecordsCount);
=======
    YDB_LOG_VERIFY_OR_THROW(Filter.size());
    YDB_LOG_VERIFY_OR_THROW(RecordsCount);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    return RecordsCount;
}

ui32 TColumnFilter::GetFilteredCountVerified() const {
    const std::optional<ui32> result = GetFilteredCount();
<<<<<<< HEAD
    AFL_VERIFY(!!result);
=======
    YDB_LOG_VERIFY_OR_THROW(!!result);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    return *result;
}

TColumnFilter TColumnFilter::Slice(const ui32 offset, const ui32 count) const {
<<<<<<< HEAD
    AFL_VERIFY(count);
=======
    YDB_LOG_VERIFY_OR_THROW(count);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    if (IsTotalAllowFilter()) {
        return TColumnFilter::BuildAllowFilter();
    }
    if (IsTotalDenyFilter()) {
        return TColumnFilter::BuildDenyFilter();
    }
<<<<<<< HEAD
    AFL_VERIFY(offset + count <= GetRecordsCountVerified())("offset", offset)("count", count)("records_count", GetRecordsCountVerified());
=======
    YDB_LOG_VERIFY_OR_THROW(offset + count <= GetRecordsCountVerified(),
        {"offset", offset},
        {"count", count},
        {"recordsCount", GetRecordsCountVerified()});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    std::vector<ui32> chunks;
    ui32 index = 0;
    bool currentValue = GetStartValue();

    const auto buildResult = [](std::vector<ui32>&& chunks, const bool currentValue, const ui32 count) {
        TColumnFilter result = TColumnFilter::BuildAllowFilter();
        result.LastValue = !currentValue;
        result.Filter = std::move(chunks);
        result.RecordsCount = count;
        return result;
    };
    ui32 countFilter = 0;
    for (auto&& i : Filter) {
        const ui32 nextIndex = index + i;
        if (index >= offset + count) {
<<<<<<< HEAD
            AFL_VERIFY(countFilter == count);
=======
            YDB_LOG_VERIFY_OR_THROW(countFilter == count);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            return buildResult(std::move(chunks), currentValue, count);
        } else if (nextIndex > offset) {
            chunks.emplace_back(std::min(nextIndex, offset + count) - std::max(index, offset));
            countFilter += chunks.back();
        }
        currentValue = !currentValue;
        index = nextIndex;
    }
<<<<<<< HEAD
    AFL_VERIFY(countFilter == count);
    AFL_VERIFY(offset + count <= index)("index", index)("offset", offset)("count", count);
=======
    YDB_LOG_VERIFY_OR_THROW(countFilter == count);
    YDB_LOG_VERIFY_OR_THROW(offset + count <= index,
        {"index", index},
        {"offset", offset},
        {"count", count});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    return buildResult(std::move(chunks), currentValue, count);
}

bool TColumnFilter::CheckSlice(const ui32 offset, const ui32 count) const {
    if (IsTotalAllowFilter()) {
        return true;
    }
    if (IsTotalDenyFilter()) {
        return false;
    }
    ui32 index = 0;
    bool currentValue = GetStartValue();
    for (auto&& i : Filter) {
        const ui32 nextIndex = index + i;
        if (index >= offset + count) {
            return false;
        } else if (nextIndex > offset) {
            if (currentValue) {
                return true;
            }
        }
        currentValue = !currentValue;
        index = nextIndex;
    }
<<<<<<< HEAD
    AFL_VERIFY(offset + count <= index)("index", index)("offset", offset)("count", count);
=======
    YDB_LOG_VERIFY_OR_THROW(offset + count <= index,
        {"index", index},
        {"offset", offset},
        {"count", count});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    return false;
}

TString TColumnFilter::DebugString() const {
    TStringBuilder sb;
    sb << "{" << GetStartValue() << "}";
    sb << "[";
    for (ui32 i = 0; i < Filter.size(); ++i) {
        sb << Filter[i];
        if (i + 1 < Filter.size()) {
            sb << ",";
        }
    }
    sb << "]";
    return sb;
}

TColumnFilter TColumnFilter::Cut(const ui32 totalRecordsCount, const ui32 limit, const bool reverse) const {
    if (IsTotalDenyFilter()) {
        return TColumnFilter::BuildDenyFilter();
    }
    TColumnFilter result = TColumnFilter::BuildAllowFilter();
    if (IsTotalAllowFilter()) {
        if (totalRecordsCount <= limit) {
            return result;
        }
        if (reverse) {
            result.Add(false, totalRecordsCount - limit);
            result.Add(true, limit);
        } else {
            result.Add(true, limit);
            result.Add(false, totalRecordsCount - limit);
        }
    } else {
<<<<<<< HEAD
        AFL_VERIFY(GetRecordsCountVerified() == totalRecordsCount)("total", GetRecordsCountVerified())("ext", totalRecordsCount);
=======
        YDB_LOG_VERIFY_OR_THROW(GetRecordsCountVerified() == totalRecordsCount,
            {"total", GetRecordsCountVerified()},
            {"ext", totalRecordsCount});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        ui32 cutCount = 0;
        bool currentValue = reverse ? LastValue : GetStartValue();
        const auto scan = [&](auto begin, auto end) {
            for (auto it = begin; it != end; ++it) {
<<<<<<< HEAD
                AFL_VERIFY(cutCount <= limit);
=======
                YDB_LOG_VERIFY_OR_THROW(cutCount <= limit);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
                if (currentValue) {
                    if (cutCount < limit) {
                        if (limit <= cutCount + *it) {
                            result.Add(true, limit - cutCount);
                            result.Add(false, cutCount + *it - limit);
                            cutCount = limit;
                        } else {
                            result.Add(true, *it);
                            cutCount += *it;
                        }
                    } else {
                        result.Add(false, *it);
                    }
                }
                if (!currentValue) {
                    result.Add(false, *it);
                }
                currentValue = !currentValue;
            }
        };
        if (reverse) {
            scan(Filter.rbegin(), Filter.rend());
        } else {
            scan(Filter.begin(), Filter.end());
        }
        if (reverse) {
            std::reverse(result.Filter.begin(), result.Filter.end());
            result.LastValue = result.GetStartValue();
        }
    }
    return result;
}

TColumnFilter TColumnFilter::CreateReversed() const {
    if (IsTotalDenyFilter() || IsTotalAllowFilter()) {
        return *this;
    }
    TColumnFilter result = *this;
    std::reverse(result.Filter.begin(), result.Filter.end());
    if (result.FilterPlain) {
        std::reverse(result.FilterPlain->begin(), result.FilterPlain->end());
    }
    result.LastValue = result.Filter.size() % 2 != 0 ? result.LastValue : !result.LastValue;
    return result;
}

}   // namespace NKikimr::NArrow
