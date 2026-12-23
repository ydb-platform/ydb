#pragma once

#include <util/generic/vector.h>
#include <util/system/types.h>

#include <cstddef>
#include <string>
#include <tuple>
#include <utility>

namespace NKikimr::NMiniKQL::NTest {

inline constexpr unsigned CombineAndFoldInputSeed = 42;
inline constexpr double CombineAndFoldSampleLowerBound = -999.0;
inline constexpr double CombineAndFoldSampleUpperBound = 999.0;

inline constexpr int CombineSignedKeyMin = -100;
inline constexpr int CombineSignedKeyMax = 100;
inline constexpr size_t CombineSignedKeyRangeSize = CombineSignedKeyMax - CombineSignedKeyMin + 1;

// Keep the string representation used by the timed C++ unordered_map baseline.
using TTupleKey = std::pair<ui32, std::string>;
using TTpchLineItem = std::tuple<ui64, std::string, std::string, double, double, double, double>;

template <typename TKey>
using TKeyRows = TVector<std::pair<TKey, double>>;

TKeyRows<i8> MakeSignedKeyAggregationRows();
TKeyRows<std::string> MakeStringKeyAggregationRows();
TKeyRows<TTupleKey> MakeTupleKeyAggregationRows();
TVector<TTpchLineItem> MakeTpchLineItemRows();

} // namespace NKikimr::NMiniKQL::NTest
