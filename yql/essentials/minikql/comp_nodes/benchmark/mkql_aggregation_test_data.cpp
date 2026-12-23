#include "mkql_aggregation_test_data.h"

#include <yql/essentials/minikql/comp_nodes/test_support/mkql_combine_test_program.h>

#include <util/random/mersenne.h>
#include <util/string/cast.h>

#include <array>
#include <cmath>

namespace NKikimr::NMiniKQL::NTest {
namespace {

constexpr size_t AggregationRowCount = 222'222;
constexpr ui32 TupleKeyRadix = 10;
constexpr ui32 TupleKeyGroupCount = 100;

} // namespace

TKeyRows<i8> MakeSignedKeyAggregationRows() {
    TMersenne<ui64> random(CombineAndFoldInputSeed);
    TKeyRows<i8> rows(Reserve(AggregationRowCount));
    for (size_t index = 0; index < AggregationRowCount; ++index) {
        const auto key = CombineSignedKeyMin + static_cast<int>(random.Uniform(CombineSignedKeyRangeSize));
        rows.emplace_back(key, std::lerp(CombineAndFoldSampleLowerBound, CombineAndFoldSampleUpperBound, random.GenRandReal2()));
    }
    return rows;
}

TKeyRows<std::string> MakeStringKeyAggregationRows() {
    TKeyRows<std::string> rows(Reserve(AggregationRowCount));
    for (const auto& [key, value] : MakeSignedKeyAggregationRows()) {
        rows.emplace_back(ToString(key), value);
    }
    return rows;
}

TKeyRows<TTupleKey> MakeTupleKeyAggregationRows() {
    TMersenne<ui64> random(CombineAndFoldInputSeed);
    TKeyRows<TTupleKey> rows(Reserve(AggregationRowCount));
    for (size_t index = 0; index < AggregationRowCount; ++index) {
        const auto key = static_cast<ui16>(random.GenRand());
        const auto value = std::lerp(CombineAndFoldSampleLowerBound, CombineAndFoldSampleUpperBound, random.GenRandReal2());
        rows.emplace_back(TTupleKey{key / TupleKeyRadix % TupleKeyGroupCount, ToString(key % TupleKeyRadix)}, value);
    }
    return rows;
}

TVector<TTpchLineItem> MakeTpchLineItemRows() {
    constexpr ui64 FirstShipDate = 694'303'200'000'000;
    constexpr ui64 DatesPastCutoff = 5;
    constexpr std::array<std::pair<const char*, const char*>, 4> LineStatuses = {{
        {"N", "O"},
        {"A", "F"},
        {"N", "F"},
        {"R", "F"},
    }};
    TMersenne<ui64> random(CombineAndFoldInputSeed);
    TVector<TTpchLineItem> rows(Reserve(AggregationRowCount));
    for (size_t index = 0; index < AggregationRowCount; ++index) {
        const auto& [returnFlag, status] = LineStatuses[random.Uniform(LineStatuses.size())];
        const auto date = random.Uniform(FirstShipDate, TpchLastIncludedShipDate + DatesPastCutoff + 1);
        const auto price = std::lerp(900.0, 105'000.0, random.GenRandReal2());
        const auto tax = 0.08 * random.GenRandReal2();
        const auto discount = 0.1 * random.GenRandReal2();
        const auto quantity = std::lerp(1.0, 50.0, random.GenRandReal2());
        rows.emplace_back(date, returnFlag, status, price, tax, discount, quantity);
    }
    return rows;
}

} // namespace NKikimr::NMiniKQL::NTest
