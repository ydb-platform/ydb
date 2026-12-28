#include <ydb/core/formats/arrow/accessor/abstract/minmax_utils.h>

#include <library/cpp/testing/unittest/registar.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/api.h>

namespace NKikimr::NArrow::NAccessor {

Y_UNIT_TEST_SUITE(MinMaxBinary) {
    Y_UNIT_TEST(NullRoundTrip) {
        const auto type = arrow::timestamp(arrow::TimeUnit::MICRO);
        const TString serialized = TMinMax::MakeNull(type).ToBinaryString();
        UNIT_ASSERT_VALUES_EQUAL(serialized, "0");
        UNIT_ASSERT(TMinMax::FromBinaryString(serialized, type).IsNull());
    }

    Y_UNIT_TEST(ValuesRoundTrip) {
        const auto type = arrow::int64();
        TMinMax minMax = TMinMax::MakeNull(type);
        minMax.UniteWith(*arrow::StructScalar::Make(
            { std::make_shared<arrow::Int64Scalar>(-5), std::make_shared<arrow::Int64Scalar>(7) }, { "min", "max" }).ValueOrDie());
        const TString serialized = minMax.ToBinaryString();
        const TMinMax parsed = TMinMax::FromBinaryString(serialized, type);
        UNIT_ASSERT(!parsed.IsNull());
        UNIT_ASSERT_VALUES_EQUAL(static_cast<const arrow::Int64Scalar&>(*parsed.Min()).value, -5);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<const arrow::Int64Scalar&>(*parsed.Max()).value, 7);
    }

    // Older binaries wrote this byte as the min_max payload when the indexed column was absent from the indexed data
    // (a column added after the rows were written). It has to stay readable as "no values".
    Y_UNIT_TEST(LegacyAbsentColumnPlaceholder) {
        const auto type = arrow::timestamp(arrow::TimeUnit::MICRO);
        const TString placeholder(1, '\0');
        UNIT_ASSERT(TMinMax::FromBinaryString(placeholder, type).IsNull());
    }
}

}   // namespace NKikimr::NArrow::NAccessor
