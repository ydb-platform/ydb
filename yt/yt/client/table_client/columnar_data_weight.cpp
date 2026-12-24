#include "columnar_data_weight.h"

#include "columnar.h"
#include "logical_type.h"
#include "unversioned_row.h"

#include <library/cpp/yt/mpl/concepts.h>

#include <algorithm>
#include <tuple>

namespace NYT::NTableClient {

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

using TColumn = IUnversionedColumnarRowBatch::TColumn;

////////////////////////////////////////////////////////////////////////////////

bool IsNull(const TColumn& column, i64 index)
{
    if (!column.Values) {
        return true;
    }

    return column.NullBitmap && GetBit(column.NullBitmap->Data, index);
}

////////////////////////////////////////////////////////////////////////////////

template <class TIndex>
i64 AccumulateDictionaryWeights(
    const TColumn& column,
    TMutableRange<i64> weights,
    const NMpl::CInvocable<i64(i64)> auto& readWeight)
{
    const auto& dictionary = *column.Dictionary;
    const auto& values = *dictionary.ValueColumn;
    auto indexes = column.GetTypedValues<TIndex>();
    i64 maxWeight = 0;
    for (i64 rowIndex = 0; rowIndex < std::ssize(weights); ++rowIndex) {
        auto index = column.StartIndex + rowIndex;
        if (!dictionary.ZeroMeansNull && IsNull(column, index)) {
            continue;
        }
        ui64 dictionaryIndex = indexes[index];
        if (dictionary.ZeroMeansNull && dictionaryIndex == 0) {
            continue;
        }
        dictionaryIndex -= dictionary.ZeroMeansNull;
        if (dictionaryIndex >= static_cast<ui64>(values.ValueCount)) {
            THROW_ERROR_EXCEPTION("Columnar dictionary index is out of range")
                .With("dictionary_index", dictionaryIndex)
                .With("value_count", values.ValueCount);
        }

        auto valueIndex = values.StartIndex + static_cast<i64>(dictionaryIndex);
        auto weight = IsNull(values, valueIndex) ? 0 : readWeight(valueIndex);
        weights[rowIndex] += weight;
        maxWeight = std::max(maxWeight, weight);
    }
    return maxWeight;
}

////////////////////////////////////////////////////////////////////////////////

i64 AccumulateWeights(
    const TColumn& column,
    TMutableRange<i64> weights,
    const NMpl::CInvocable<i64(i64)> auto& readWeight)
{
    if (column.Dictionary) {
        switch (column.Values->BitWidth) {
            case 8:
                return AccumulateDictionaryWeights<ui8>(column, weights, readWeight);

            case 16:
                return AccumulateDictionaryWeights<ui16>(column, weights, readWeight);

            case 32:
                return AccumulateDictionaryWeights<ui32>(column, weights, readWeight);

            case 64:
                return AccumulateDictionaryWeights<ui64>(column, weights, readWeight);

            default:
                YT_ABORT();
        }
    }

    i64 maxWeight = 0;
    for (i64 rowIndex = 0; rowIndex < std::ssize(weights); ++rowIndex) {
        auto index = column.StartIndex + rowIndex;
        auto weight = IsNull(column, index) ? 0 : readWeight(index);
        weights[rowIndex] += weight;
        maxWeight = std::max(maxWeight, weight);
    }
    return maxWeight;
}

////////////////////////////////////////////////////////////////////////////////

template <bool EncodedOffsets>
i64 AccumulateStringWeights(const TColumn& column, TMutableRange<i64> weights)
{
    const auto& values = column.Dictionary ? *column.Dictionary->ValueColumn : column;
    auto offsets = values.GetTypedValues<ui32>();
    const auto& strings = *values.Strings;
    return AccumulateWeights(
        column,
        weights,
        [&] (i64 index) {
            i64 begin;
            i64 end;
            if constexpr (EncodedOffsets) {
                std::tie(begin, end) = DecodeStringRange(offsets, *strings.AvgLength, index);
            } else {
                begin = index == 0 ? 0 : offsets[index - 1];
                end = offsets[index];
            }
            if (begin < 0 || end < begin || end > std::ssize(strings.Data)) {
                THROW_ERROR_EXCEPTION("Invalid columnar string offsets")
                    .With("value_index", index)
                    .With("begin_offset", begin)
                    .With("end_offset", end);
            }
            return end - begin;
        });
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

void AccumulateColumnarDataWeights(
    const TColumn& column,
    TMutableRange<i64> weights,
    TNonNullPtr<i64> maxValueWeight)
{
    YT_VERIFY(std::ssize(weights) <= column.ValueCount);

    *maxValueWeight = 0;
    if (!column.Values || weights.Empty()) {
        return;
    }
    const auto& values = column.Dictionary ? *column.Dictionary->ValueColumn : column;
    auto type = GetWireType(values.Type);
    if (IsStringLikeType(type) && values.Values) {
        *maxValueWeight = values.Strings->AvgLength
            ? AccumulateStringWeights<true>(column, weights)
            : AccumulateStringWeights<false>(column, weights);
        return;
    }
    auto weight = IsStringLikeType(type) ? 0 : GetDataWeight(type);
    if (!column.Dictionary && !column.NullBitmap) {
        for (auto& rowWeight : weights) {
            rowWeight += weight;
        }
        *maxValueWeight = weight;
        return;
    }
    *maxValueWeight = AccumulateWeights(column, weights, [weight] (i64 /*index*/) {
        return weight;
    });
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTableClient
