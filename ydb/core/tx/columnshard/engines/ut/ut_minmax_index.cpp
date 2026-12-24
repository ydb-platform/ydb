#include <ydb/core/formats/arrow/accessor/abstract/minmax_utils.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/min_max/meta.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/array/builder_primitive.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/scalar.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/type.h>
#include <library/cpp/testing/unittest/registar.h>
#include <util/generic/ylimits.h>

namespace NKikimr::NArrow::NAccessor {

namespace {

void CheckRoundTrip(const TMinMax& original) {
    TString serialized = original.ToBinaryString();
    TMinMax restored = TMinMax::FromBinaryString(serialized, original.Min()->type);

    if (original.IsNull()) {
        UNIT_ASSERT(restored.IsNull());
    } else {
        UNIT_ASSERT(!restored.IsNull());
        UNIT_ASSERT(original.Min()->Equals(restored.Min()));
        UNIT_ASSERT(original.Max()->Equals(restored.Max()));
    }
}

}   // namespace

Y_UNIT_TEST_SUITE(TMinMaxSerializationTests) {
    Y_UNIT_TEST(NullRoundTrip) {
        auto type = arrow::int32();
        TMinMax minmax = TMinMax::MakeNull(type);
        CheckRoundTrip(minmax);
    }

    Y_UNIT_TEST(Int32RoundTrip) {
        auto type = arrow::int32();
        auto minScalar = std::make_shared<arrow::Int32Scalar>(-100);
        auto maxScalar = std::make_shared<arrow::Int32Scalar>(200);
        TMinMax minmax = *arrow::StructScalar::Make({ minScalar, maxScalar }, { "min", "max" }).ValueOrDie();
        CheckRoundTrip(minmax);
    }

    Y_UNIT_TEST(ComputedIntervalBoundsRoundTrip) {
        const auto type = arrow::duration(arrow::TimeUnit::MICRO);
        arrow::DurationBuilder builder(type, arrow::default_memory_pool());
        UNIT_ASSERT(builder.AppendValues({ -10, -20 }).ok());

        const auto minmax = TMinMax::Compute(builder.Finish().ValueOrDie());
        UNIT_ASSERT(minmax.Min()->Equals(arrow::DurationScalar(-20, type)));
        UNIT_ASSERT(minmax.Max()->Equals(arrow::DurationScalar(-10, type)));
        CheckRoundTrip(minmax);
    }
}

namespace {

using EOp = NArrow::NSSA::TIndexCheckOperation::EOperation;
using NOlap::NIndexes::NMinMax::TIndexMeta;

TMinMax MakeChunkFromScalars(const std::shared_ptr<arrow::Scalar>& min, const std::shared_ptr<arrow::Scalar>& max) {
    return *arrow::StructScalar::Make({ min, max }, { "min", "max" }).ValueOrDie();
}

TMinMax MakeChunk(i32 min, i32 max) {
    return MakeChunkFromScalars(std::make_shared<arrow::Int32Scalar>(min), std::make_shared<arrow::Int32Scalar>(max));
}

bool Skip(TMinMax indexValues, i32 request, EOp op) {
    return TIndexMeta::Skip(indexValues, std::make_shared<arrow::Int32Scalar>(request), NArrow::NSSA::TIndexCheckOperation(op, true));
}

}   // namespace

Y_UNIT_TEST_SUITE(TMinMaxIndexSkipCorrectness) {
    // indexValues = [10, 20]; request values: 9 (below min), 10 (at min), 15 (inside), 20 (at max), 21 (above max)

    Y_UNIT_TEST(Equals) {
        // skip iff request < min OR request > max
        auto indexValues = MakeChunk(10, 20);
        UNIT_ASSERT(Skip(indexValues, 9, EOp::Equals));
        UNIT_ASSERT(!Skip(indexValues, 10, EOp::Equals));
        UNIT_ASSERT(!Skip(indexValues, 15, EOp::Equals));
        UNIT_ASSERT(!Skip(indexValues, 20, EOp::Equals));
        UNIT_ASSERT(Skip(indexValues, 21, EOp::Equals));
    }

    Y_UNIT_TEST(Less) {
        // WHERE col < request → skip iff request <= min
        auto indexValues = MakeChunk(10, 20);
        UNIT_ASSERT(Skip(indexValues, 9, EOp::Less));
        UNIT_ASSERT(Skip(indexValues, 10, EOp::Less));
        UNIT_ASSERT(!Skip(indexValues, 15, EOp::Less));
        UNIT_ASSERT(!Skip(indexValues, 20, EOp::Less));
        UNIT_ASSERT(!Skip(indexValues, 21, EOp::Less));
    }

    Y_UNIT_TEST(Greater) {
        // WHERE col > request → skip iff request >= max
        auto indexValues = MakeChunk(10, 20);
        UNIT_ASSERT(!Skip(indexValues, 9, EOp::Greater));
        UNIT_ASSERT(!Skip(indexValues, 10, EOp::Greater));
        UNIT_ASSERT(!Skip(indexValues, 15, EOp::Greater));
        UNIT_ASSERT(Skip(indexValues, 20, EOp::Greater));
        UNIT_ASSERT(Skip(indexValues, 21, EOp::Greater));
    }

    Y_UNIT_TEST(LessOrEqual) {
        // WHERE col <= request → skip iff request < min
        auto indexValues = MakeChunk(10, 20);
        UNIT_ASSERT(Skip(indexValues, 9, EOp::LessOrEqual));
        UNIT_ASSERT(!Skip(indexValues, 10, EOp::LessOrEqual));
        UNIT_ASSERT(!Skip(indexValues, 15, EOp::LessOrEqual));
        UNIT_ASSERT(!Skip(indexValues, 20, EOp::LessOrEqual));
        UNIT_ASSERT(!Skip(indexValues, 21, EOp::LessOrEqual));
    }

    Y_UNIT_TEST(GreaterOrEqual) {
        // WHERE col >= request → skip iff request > max
        auto indexValues = MakeChunk(10, 20);
        UNIT_ASSERT(!Skip(indexValues, 9, EOp::GreaterOrEqual));
        UNIT_ASSERT(!Skip(indexValues, 10, EOp::GreaterOrEqual));
        UNIT_ASSERT(!Skip(indexValues, 15, EOp::GreaterOrEqual));
        UNIT_ASSERT(!Skip(indexValues, 20, EOp::GreaterOrEqual));
        UNIT_ASSERT(Skip(indexValues, 21, EOp::GreaterOrEqual));
    }

    Y_UNIT_TEST(NullChunk) {
        // all-NULL chunk is always skipped for any non-null predicate
        auto indexValues = TMinMax::MakeNull(arrow::int32());
        UNIT_ASSERT(Skip(indexValues, 15, EOp::Equals));
        UNIT_ASSERT(Skip(indexValues, 15, EOp::Less));
        UNIT_ASSERT(Skip(indexValues, 15, EOp::Greater));
        UNIT_ASSERT(Skip(indexValues, 15, EOp::LessOrEqual));
        UNIT_ASSERT(Skip(indexValues, 15, EOp::GreaterOrEqual));
    }

    Y_UNIT_TEST(IntervalWithInt64Request) {
        const auto type = arrow::duration(arrow::TimeUnit::MICRO);
        const auto indexValues =
            MakeChunkFromScalars(std::make_shared<arrow::DurationScalar>(-20, type), std::make_shared<arrow::DurationScalar>(-10, type));
        UNIT_ASSERT(!TIndexMeta::Skip(indexValues, std::make_shared<arrow::Int64Scalar>(-15), { EOp::Equals, true }));
        UNIT_ASSERT(TIndexMeta::Skip(indexValues, std::make_shared<arrow::Int64Scalar>(-25), { EOp::Equals, true }));
    }

    Y_UNIT_TEST(UInt64BoundsOutsideInt64Range) {
        const auto bound = std::make_shared<arrow::UInt64Scalar>(Max<ui64>());
        const auto indexValues = MakeChunkFromScalars(bound, bound);
        UNIT_ASSERT(!TIndexMeta::Skip(indexValues, std::make_shared<arrow::Int64Scalar>(-1), { EOp::Greater, true }));
        UNIT_ASSERT(TIndexMeta::Skip(indexValues, bound, { EOp::Greater, true }));
    }

    Y_UNIT_TEST(Int64UpperBoundOutsideExactDoubleRange) {
        const auto indexValues = MakeChunkFromScalars(std::make_shared<arrow::Int64Scalar>(0), std::make_shared<arrow::Int64Scalar>(Max<i64>()));
        UNIT_ASSERT(!TIndexMeta::Skip(indexValues, std::make_shared<arrow::DoubleScalar>(1.5), { EOp::Equals, true }));
    }

}   // Y_UNIT_TEST_SUITE

}   // namespace NKikimr::NArrow::NAccessor
