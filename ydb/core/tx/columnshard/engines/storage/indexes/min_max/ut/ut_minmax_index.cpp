#include <ydb/core/formats/arrow/accessor/abstract/minmax_utils.h>
#include <ydb/core/formats/arrow/accessor/composite/accessor.h>
#include <ydb/core/formats/arrow/accessor/dictionary/accessor.h>
#include <ydb/core/formats/arrow/accessor/plain/accessor.h>
#include <ydb/core/formats/arrow/accessor/sparsed/accessor.h>
#include <ydb/core/tx/columnshard/engines/scheme/index_info.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/min_max/data.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/min_max/meta.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/portions/extractor/default.h>
#include <ydb/core/tx/columnshard/test_helper/helper.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/array/builder_binary.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/array/builder_primitive.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/memory_pool.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/scalar.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/type.h>
#include <library/cpp/testing/unittest/registar.h>
#include <util/datetime/base.h>
#include <util/generic/ylimits.h>

#include <cmath>
#include <limits>
#include <tuple>

namespace NKikimr::NArrow::NAccessor {

namespace {

using ESerializationHeader = TMinMax::ESerializationHeader;

// Unsupported header values, including all low-bit combinations of a future format.
constexpr ui8 UnknownSerializationHeaders[] = { '2', '3', 0x7f, 0x84, 0x85, 0x86, 0x87, 0xff };

void CheckRoundTrip(const TMinMax& original) {
    TString serialized = original.ToBinaryString();
    const auto expectedHeader = original.IsNull() ? ESerializationHeader::AllNulls : ESerializationHeader::MinMaxWithoutFlags;
    UNIT_ASSERT_VALUES_EQUAL(serialized[0], static_cast<char>(expectedHeader));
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
    Y_UNIT_TEST(ComparableBoundsAndNullPresence) {
        using NOlap::NIndexes::NMinMax::TIndexData;
        const auto type = arrow::int32();
        const TMinMax bounds(
            *arrow::StructScalar::Make({ std::make_shared<arrow::Int32Scalar>(-10), std::make_shared<arrow::Int32Scalar>(20) }, { "min", "max" })
                 .ValueOrDie());

        for (const bool hasNulls : { false, true }) {
            const TString data = TIndexData(bounds, hasNulls, false).ToBinaryString();
            const auto expectedHeader = hasNulls ? ESerializationHeader::MinMaxWithNulls : ESerializationHeader::MinMaxWithoutNullsOrNaNs;
            UNIT_ASSERT_VALUES_EQUAL(data[0], static_cast<char>(expectedHeader));
            const auto restored = TIndexData::FromBinaryString(data, type);
            UNIT_ASSERT(restored.HasNulls() == hasNulls);
            UNIT_ASSERT(restored.HasNaNs() == false);
            UNIT_ASSERT(restored.MinComparableValue()->Equals(bounds.Min()));
            UNIT_ASSERT(restored.MaxComparableValue()->Equals(bounds.Max()));
            UNIT_ASSERT_VALUES_EQUAL(restored.ToBinaryString(), data);

            // Older readers still get the exact non-null bounds, including negative minima.
            const auto legacyRead = TMinMax::FromBinaryString(data, type);
            UNIT_ASSERT(legacyRead.Min()->Equals(bounds.Min()));
            UNIT_ASSERT(legacyRead.Max()->Equals(bounds.Max()));
        }

        const auto legacy = TIndexData::FromBinaryString(bounds.ToBinaryString(), type);
        UNIT_ASSERT(legacy.MinComparableValue()->Equals(bounds.Min()));
        UNIT_ASSERT(legacy.MaxComparableValue()->Equals(bounds.Max()));
        UNIT_ASSERT(!legacy.HasNulls().has_value());
        UNIT_ASSERT(legacy.HasNaNs() == false);
        for (const auto header : { ESerializationHeader::AllNulls, ESerializationHeader::LegacyAllNulls }) {
            const TString data(1, static_cast<char>(header));
            const auto allNull = TIndexData::FromBinaryString(data, type);
            UNIT_ASSERT(!allNull.HasComparableValues());
            UNIT_ASSERT(allNull.HasNulls() == true);
            UNIT_ASSERT(allNull.HasNaNs() == false);
            UNIT_ASSERT_VALUES_EQUAL(allNull.ToBinaryString(), TString(1, static_cast<char>(ESerializationHeader::AllNulls)));
        }
    }

    Y_UNIT_TEST(UnknownHeadersKeepLegacyBounds) {
        using NOlap::NIndexes::NMinMax::TIndexData;
        const auto type = arrow::int32();
        const TMinMax bounds(
            *arrow::StructScalar::Make({ std::make_shared<arrow::Int32Scalar>(-10), std::make_shared<arrow::Int32Scalar>(20) }, { "min", "max" })
                 .ValueOrDie());
        for (const ui8 header : UnknownSerializationHeaders) {
            auto wire = bounds.ToBinaryString();
            wire[0] = static_cast<char>(header);
            const auto data = TIndexData::FromBinaryString(wire, type);
            UNIT_ASSERT(data.MinComparableValue()->Equals(bounds.Min()));
            UNIT_ASSERT(data.MaxComparableValue()->Equals(bounds.Max()));
            UNIT_ASSERT(!data.HasNulls().has_value());
            UNIT_ASSERT(data.HasNaNs() == false);
        }
    }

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
using NOlap::NIndexes::NMinMax::TIndexData;
using NOlap::NIndexes::NMinMax::TIndexMeta;

std::shared_ptr<TTrivialArray> MakeDoubleArray(const std::vector<std::optional<double>>& values) {
    arrow::DoubleBuilder builder;
    for (const auto& value : values) {
        UNIT_ASSERT((value ? builder.Append(*value) : builder.AppendNull()).ok());
    }
    return std::make_shared<TTrivialArray>(builder.Finish().ValueOrDie());
}

TMinMax MakeChunkFromScalars(const std::shared_ptr<arrow::Scalar>& min, const std::shared_ptr<arrow::Scalar>& max) {
    return *arrow::StructScalar::Make({ min, max }, { "min", "max" }).ValueOrDie();
}

TMinMax MakeChunk(i32 min, i32 max) {
    return MakeChunkFromScalars(std::make_shared<arrow::Int32Scalar>(min), std::make_shared<arrow::Int32Scalar>(max));
}

bool Skip(TMinMax indexValues, i32 request, EOp op) {
    return TIndexMeta::Skip(
        indexValues, std::make_shared<arrow::Int32Scalar>(request), NArrow::NSSA::TIndexCheckOperation(op, true, std::nullopt));
}

bool CheckMinMaxIndexValue(const NScheme::TTypeInfo& columnType, const std::shared_ptr<arrow::Scalar>& storedValue,
    const std::shared_ptr<arrow::Scalar>& requestValue, const std::optional<ui32> requestTypeId) {
    constexpr ui32 ValueColumnId = 1;
    NKikimrSchemeOp::TColumnTableSchema proto;
    *proto.AddColumns() = NArrow::NTest::TTestColumn("value", columnType).CreateColumn(ValueColumnId);
    proto.AddKeyColumnNames("value");
    proto.SetVersion(1);
    auto cache = std::make_shared<NOlap::TSchemaObjectsCache>();
    auto indexInfo = NOlap::TIndexInfo::BuildFromProto(1, proto, NOlap::TTestStoragesManager::GetInstance(), cache);
    UNIT_ASSERT(indexInfo);

    const TIndexMeta index(ValueColumnId, "minmax_value", NOlap::IStoragesManager::DefaultStorageId, false, ValueColumnId,
        NOlap::NIndexes::TReadDataExtractorContainer(std::make_shared<NOlap::NIndexes::TDefaultDataExtractor>()));
    const auto indexData = MakeChunkFromScalars(storedValue, storedValue).ToBinaryString();
    return index.CheckValue(indexData, std::nullopt, requestValue, { EOp::Equals, true, requestTypeId }, *indexInfo);
}

}   // namespace

Y_UNIT_TEST_SUITE(TMinMaxIndexData) {
    Y_UNIT_TEST(SpecialValueCombinations) {
        const auto check = []<class TArrowType>() {
            using TBuilder = typename arrow::TypeTraits<TArrowType>::BuilderType;
            using TScalar = typename arrow::TypeTraits<TArrowType>::ScalarType;
            using TValue = typename TArrowType::c_type;
            const auto type = arrow::TypeTraits<TArrowType>::type_singleton();
            // Every nonempty combination of comparable values, NULL and NaN.
            for (const auto& [hasNulls, hasNaNs, hasComparableValues, expectedHeader] :
                { std::tuple{ true, false, false, ESerializationHeader::AllNulls },
                    std::tuple{ false, true, false, ESerializationHeader::MinMaxWithNaNs },
                    std::tuple{ true, true, false, ESerializationHeader::MinMaxWithNullsAndNaNs },
                    std::tuple{ false, false, true, ESerializationHeader::MinMaxWithoutNullsOrNaNs },
                    std::tuple{ true, false, true, ESerializationHeader::MinMaxWithNulls },
                    std::tuple{ false, true, true, ESerializationHeader::MinMaxWithNaNs },
                    std::tuple{ true, true, true, ESerializationHeader::MinMaxWithNullsAndNaNs } }) {
                TBuilder builder;
                if (hasNulls) {
                    UNIT_ASSERT(builder.AppendNull().ok());
                }
                if (hasNaNs) {
                    UNIT_ASSERT(builder.Append(std::numeric_limits<TValue>::quiet_NaN()).ok());
                }
                if (hasComparableValues) {
                    UNIT_ASSERT(builder.AppendValues({ -10, 20 }).ok());
                }
                const auto array = builder.Finish().ValueOrDie();
                const auto original = TIndexData::Build(std::make_shared<TTrivialArray>(array));
                const TString wire = original.ToBinaryString();
                UNIT_ASSERT_VALUES_EQUAL(wire[0], static_cast<char>(expectedHeader));
                const auto restored = TIndexData::FromBinaryString(wire, type);
                for (const auto* data : { &original, &restored }) {
                    UNIT_ASSERT(data->HasNulls() == hasNulls);
                    UNIT_ASSERT(data->HasNaNs() == hasNaNs);
                    UNIT_ASSERT_VALUES_EQUAL(data->HasComparableValues(), hasComparableValues);
                    if (hasComparableValues) {
                        UNIT_ASSERT(data->MinComparableValue()->Equals(TScalar(-10)));
                        UNIT_ASSERT(data->MaxComparableValue()->Equals(TScalar(20)));
                    } else {
                        UNIT_ASSERT(!data->MinComparableValue()->is_valid);
                        UNIT_ASSERT(!data->MaxComparableValue()->is_valid);
                    }
                }
                UNIT_ASSERT_VALUES_EQUAL(restored.ToBinaryString(), wire);
                // Downgraded readers get exactly the bounds that Arrow used to write.
                const auto legacy = TMinMax::FromBinaryString(wire, type);
                const auto oldBounds = TMinMax::Compute(array);
                UNIT_ASSERT(legacy.Min()->Equals(oldBounds.Min()));
                UNIT_ASSERT(legacy.Max()->Equals(oldBounds.Max()));
                for (const auto op : { EOp::Equals, EOp::Less, EOp::LessOrEqual, EOp::Greater, EOp::GreaterOrEqual }) {
                    UNIT_ASSERT_VALUES_EQUAL(TIndexMeta::Skip(restored.GetComparableBounds(), std::make_shared<TScalar>(0),
                                                 { op, true, std::nullopt }), !hasComparableValues);
                }
            }
        };
        check.template operator()<arrow::FloatType>();
        check.template operator()<arrow::DoubleType>();
    }

    Y_UNIT_TEST(InfinitiesAndSignedZerosAreComparable) {
        const double inf = std::numeric_limits<double>::infinity();
        for (const auto& values : { std::vector<std::optional<double>>{ -inf, 1, inf }, std::vector<std::optional<double>>{ inf },
                 std::vector<std::optional<double>>{ -inf }, std::vector<std::optional<double>>{ -0.0, 0.0 },
                 std::vector<std::optional<double>>{ std::numeric_limits<double>::denorm_min() } }) {
            const auto array = MakeDoubleArray(values);
            const auto index = TIndexData::Build(array);
            const auto restored = TIndexData::FromBinaryString(index.ToBinaryString(), arrow::float64());
            UNIT_ASSERT(restored.HasComparableValues());
            UNIT_ASSERT(restored.HasNulls() == false);
            UNIT_ASSERT(restored.HasNaNs() == false);
            const auto expected = array->GetMinMaxScalars();
            UNIT_ASSERT(restored.MinComparableValue()->Equals(expected.Min()));
            UNIT_ASSERT(restored.MaxComparableValue()->Equals(expected.Max()));
        }
    }

    Y_UNIT_TEST(LegacySpecialValuePresenceIsUnknown) {
        const auto array = MakeDoubleArray({ 5, 10 });
        const auto oldBounds = array->GetMinMaxScalars();
        for (const auto& values :
            { array, MakeDoubleArray({ std::nullopt, 5, 10 }), MakeDoubleArray({ 5, 10, std::numeric_limits<double>::quiet_NaN() }) }) {
            const auto wire = values->GetMinMaxScalars().ToBinaryString();
            UNIT_ASSERT_VALUES_EQUAL(wire[0], static_cast<char>(ESerializationHeader::MinMaxWithoutFlags));
            const auto data = TIndexData::FromBinaryString(wire, arrow::float64());
            UNIT_ASSERT(!data.HasNaNs().has_value());
            UNIT_ASSERT(!data.HasNulls().has_value());
            auto merged = TIndexData::Build(array);
            merged.UniteWith(data);
            UNIT_ASSERT(!merged.HasNaNs().has_value());
            merged.UniteWith(TIndexData::Build(MakeDoubleArray({ std::nullopt, std::numeric_limits<double>::quiet_NaN() })));
            UNIT_ASSERT(merged.HasNaNs() == true);
            UNIT_ASSERT(merged.HasNulls() == true);
            // Once both flags are known, the merged index can be serialized.
            const auto restored = TIndexData::FromBinaryString(merged.ToBinaryString(), arrow::float64());
            UNIT_ASSERT(restored.HasNaNs() == true);
            UNIT_ASSERT(restored.HasNulls() == true);
            UNIT_ASSERT(restored.MinComparableValue()->Equals(arrow::DoubleScalar(5)));
            UNIT_ASSERT(restored.MaxComparableValue()->Equals(arrow::DoubleScalar(10)));
        }

        const auto allNaNs = MakeDoubleArray({ std::numeric_limits<double>::quiet_NaN() });
        const auto wire = allNaNs->GetMinMaxScalars().ToBinaryString();
        const auto data = TIndexData::FromBinaryString(wire, arrow::float64());
        UNIT_ASSERT(!data.HasComparableValues());
        UNIT_ASSERT(data.HasNaNs() == true);
        UNIT_ASSERT(!data.HasNulls().has_value());

        auto mixed = TIndexData::FromBinaryString(oldBounds.ToBinaryString(), arrow::float64());
        mixed.UniteWith(TIndexData::Build(allNaNs));
        UNIT_ASSERT(mixed.HasNaNs() == true);
        UNIT_ASSERT(!mixed.HasNulls().has_value());
        UNIT_ASSERT(mixed.MinComparableValue()->Equals(arrow::DoubleScalar(5)));
        UNIT_ASSERT(mixed.MaxComparableValue()->Equals(arrow::DoubleScalar(10)));
    }

    Y_UNIT_TEST(UnknownHeadersUseLegacyNaNHandling) {
        const double nan = std::numeric_limits<double>::quiet_NaN();
        const auto nanScalar = std::make_shared<arrow::DoubleScalar>(nan);
        const auto comparableBounds = MakeDoubleArray({ 5, 10 })->GetMinMaxScalars();
        const auto noComparableBounds = MakeDoubleArray({ nan })->GetMinMaxScalars();
        const auto nanBounds = MakeChunkFromScalars(nanScalar, nanScalar);
        for (const auto& bounds : { comparableBounds, noComparableBounds, nanBounds }) {
            const auto legacy = TIndexData::FromBinaryString(bounds.ToBinaryString(), arrow::float64());
            for (const ui8 header : UnknownSerializationHeaders) {
                auto wire = bounds.ToBinaryString();
                wire[0] = static_cast<char>(header);
                const auto data = TIndexData::FromBinaryString(wire, arrow::float64());
                UNIT_ASSERT(data.HasNulls() == legacy.HasNulls());
                UNIT_ASSERT(data.HasNaNs() == legacy.HasNaNs());
                UNIT_ASSERT_VALUES_EQUAL(data.HasComparableValues(), legacy.HasComparableValues());
                UNIT_ASSERT(data.MinComparableValue()->Equals(legacy.MinComparableValue()));
                UNIT_ASSERT(data.MaxComparableValue()->Equals(legacy.MaxComparableValue()));
            }
        }
    }

    Y_UNIT_TEST(MergeChunksWithNoComparableValues) {
        const auto values = MakeDoubleArray({ -10, 20 });
        const auto nulls = MakeDoubleArray({ std::nullopt });
        const auto nans = MakeDoubleArray({ std::numeric_limits<double>::quiet_NaN() });
        for (const bool reverse : { false, true }) {
            std::vector<std::shared_ptr<IChunkedArray>> chunks = reverse ? std::vector<std::shared_ptr<IChunkedArray>>{ nans, nulls, values }
                                                                         : std::vector<std::shared_ptr<IChunkedArray>>{ values, nulls, nans };
            TIndexData merged(TMinMax::MakeNull(arrow::float64()), false, false);
            for (const auto& chunk : chunks) {
                const auto index = TIndexData::Build(chunk);
                merged.UniteWith(TIndexData::FromBinaryString(index.ToBinaryString(), arrow::float64()));
            }
            const auto composite = TIndexData::Build(std::make_shared<TCompositeChunkedArray>(std::move(chunks), 4, arrow::float64()));
            UNIT_ASSERT_VALUES_EQUAL(merged.ToBinaryString(), composite.ToBinaryString());
            UNIT_ASSERT(merged.HasNulls() == true);
            UNIT_ASSERT(merged.HasNaNs() == true);
            UNIT_ASSERT(merged.MinComparableValue()->Equals(arrow::DoubleScalar(-10)));
            UNIT_ASSERT(merged.MaxComparableValue()->Equals(arrow::DoubleScalar(20)));
        }
    }

    Y_UNIT_TEST(LegacyNaNBoundsDoNotHideComparableValues) {
        const auto nan = std::make_shared<arrow::DoubleScalar>(std::numeric_limits<double>::quiet_NaN());
        auto legacy = TMinMax::MakeNull(arrow::float64());
        legacy.Min() = nan;
        legacy.Max() = nan;
        // The old UniteWith cannot recover finite bounds after a sparse NaN default.
        legacy.UniteWith(MakeDoubleArray({ -10, 20 })->GetMinMaxScalars());
        const auto data = TIndexData::FromBinaryString(legacy.ToBinaryString(), arrow::float64());
        UNIT_ASSERT(data.HasNaNs() == true);
        UNIT_ASSERT(data.HasComparableValues());
        for (const auto op : { EOp::Equals, EOp::Less, EOp::LessOrEqual, EOp::Greater, EOp::GreaterOrEqual }) {
            UNIT_ASSERT(!TIndexMeta::Skip(data.GetComparableBounds(), std::make_shared<arrow::DoubleScalar>(0), { op, true, std::nullopt }));
        }
    }

    Y_UNIT_TEST(DictionarySlicesOnlyCountReferencedValues) {
        const auto values = MakeDoubleArray({ 5, std::numeric_limits<double>::quiet_NaN(), std::nullopt, -100 });
        const auto dictionary = values->GetChunkedArray()->chunk(0);
        const auto check = [&]<class TPositionType>() {
            typename arrow::TypeTraits<TPositionType>::BuilderType builder;
            UNIT_ASSERT(builder.AppendValues({ 3, 0, 1, 2 }).ok());
            UNIT_ASSERT(builder.AppendNull().ok());
            const auto positions = builder.Finish().ValueOrDie();
            const auto accessor = std::make_shared<TDictionaryArray>(dictionary, positions);
            for (const auto& [offset, count, hasNulls, hasNaNs, hasValues] : { std::tuple{ 1, 0, false, false, false },
                     std::tuple{ 1, 1, false, false, true }, std::tuple{ 1, 2, false, true, true }, std::tuple{ 1, 3, true, true, true },
                     std::tuple{ 2, 1, false, true, false }, std::tuple{ 3, 1, true, false, false }, std::tuple{ 4, 1, true, false, false } }) {
                const auto data = TIndexData::Build(accessor->ISlice(offset, count));
                UNIT_ASSERT(data.HasNulls() == hasNulls);
                UNIT_ASSERT(data.HasNaNs() == hasNaNs);
                UNIT_ASSERT_VALUES_EQUAL(data.HasComparableValues(), hasValues);
                if (hasValues) {
                    UNIT_ASSERT(data.MinComparableValue()->Equals(arrow::DoubleScalar(5)));
                    UNIT_ASSERT(data.MaxComparableValue()->Equals(arrow::DoubleScalar(5)));
                }
            }
        };
        check.template operator()<arrow::UInt8Type>();
        check.template operator()<arrow::UInt16Type>();
        check.template operator()<arrow::UInt32Type>();
    }

    Y_UNIT_TEST(DictionaryNullPositionsWithoutNullEntry) {
        const auto dictionary = MakeDoubleArray({ 5 })->GetChunkedArray()->chunk(0);
        arrow::UInt8Builder builder;
        UNIT_ASSERT(builder.AppendNull().ok());
        UNIT_ASSERT(builder.Append(0).ok());
        const auto positions = builder.Finish().ValueOrDie();
        const auto data = TIndexData::Build(std::make_shared<TDictionaryArray>(dictionary, positions));
        UNIT_ASSERT(data.HasNulls() == true);
        UNIT_ASSERT(data.HasNaNs() == false);
        UNIT_ASSERT(data.HasComparableValues());
        UNIT_ASSERT(data.MinComparableValue()->Equals(arrow::DoubleScalar(5)));
        UNIT_ASSERT(data.MaxComparableValue()->Equals(arrow::DoubleScalar(5)));
    }

    SIMPLE_UNIT_FORKED_TEST(DictionaryRepeatedStringsUseBoundedMemory) {
        constexpr ui32 RecordsCount = 15000;
        constexpr i64 MaxPeak = 8 * 1024 * 1024;
        const std::string value(16 * 1024, 'x');
        auto* pool = arrow::default_memory_pool();
        for (const bool composite : { false, true }) {
            arrow::StringBuilder dictionaryBuilder;
            UNIT_ASSERT(dictionaryBuilder.Append(value).ok());
            arrow::UInt8Builder positionsBuilder;
            UNIT_ASSERT(positionsBuilder.AppendValues(std::vector<ui8>(RecordsCount, 0)).ok());
            std::shared_ptr<IChunkedArray> accessor =
                std::make_shared<TDictionaryArray>(dictionaryBuilder.Finish().ValueOrDie(), positionsBuilder.Finish().ValueOrDie());
            if (composite) {
                accessor = std::make_shared<TCompositeChunkedArray>(
                    std::vector<std::shared_ptr<IChunkedArray>>{ accessor }, RecordsCount, arrow::utf8());
            }
            // Run in a fresh process so earlier Arrow allocations cannot hide a temporary expansion.
            UNIT_ASSERT_C(pool->max_memory() < MaxPeak, "Unexpected Arrow memory baseline: " << pool->max_memory());
            const auto data = TIndexData::Build(accessor);
            UNIT_ASSERT_C(pool->max_memory() < MaxPeak, "Dictionary min/max expanded repeated strings: " << pool->max_memory());
            UNIT_ASSERT(data.HasNulls() == false);
            UNIT_ASSERT(data.HasNaNs() == false);
            UNIT_ASSERT(data.MinComparableValue()->Equals(arrow::StringScalar(value)));
            UNIT_ASSERT(data.MaxComparableValue()->Equals(arrow::StringScalar(value)));
        }
    }

    Y_UNIT_TEST(SparseNullDefaultMatchesDenseStatistics) {
        const double nan = std::numeric_limits<double>::quiet_NaN();
        const std::vector<std::vector<std::optional<double>>> cases = { { std::nullopt, -10, std::nullopt, 20, std::nullopt },
            { std::nullopt, nan, std::nullopt, -10, 20 }, { std::nullopt, nan, std::nullopt }, { std::nullopt, std::nullopt }, { -10, 20 }, {} };
        for (const auto& values : cases) {
            const auto dense = MakeDoubleArray(values);
            const auto expected = TIndexData::Build(dense);
            const auto actual = TIndexData::Build(TSparsedArray::Make(*dense, nullptr));
            UNIT_ASSERT(actual.HasNulls() == expected.HasNulls());
            UNIT_ASSERT(actual.HasNaNs() == expected.HasNaNs());
            UNIT_ASSERT(actual.MinComparableValue()->Equals(expected.MinComparableValue()));
            UNIT_ASSERT(actual.MaxComparableValue()->Equals(expected.MaxComparableValue()));
        }
    }

    Y_UNIT_TEST(SparseNaNDefaultOnlyCountsWhenPresent) {
        const auto nan = std::make_shared<arrow::DoubleScalar>(std::numeric_limits<double>::quiet_NaN());
        for (const bool useDefault : { false, true }) {
            arrow::UInt32Builder indices;
            UNIT_ASSERT(indices.Append(0).ok());
            arrow::DoubleBuilder values;
            UNIT_ASSERT(values.Append(5).ok());
            TSparsedArray::TBuilder builder(nan, arrow::float64());
            builder.AddChunk(useDefault ? 2 : 1, indices.Finish().ValueOrDie(), values.Finish().ValueOrDie());
            const auto data = TIndexData::Build(builder.Finish());
            UNIT_ASSERT(data.HasNulls() == false);
            UNIT_ASSERT(data.HasNaNs() == useDefault);
            UNIT_ASSERT(data.MinComparableValue()->Equals(arrow::DoubleScalar(5)));
            UNIT_ASSERT(data.MaxComparableValue()->Equals(arrow::DoubleScalar(5)));
        }
        const auto data = TIndexData::Build(std::make_shared<TSparsedArray>(nan, arrow::float64(), 10));
        UNIT_ASSERT(data.HasNaNs() == true);
        UNIT_ASSERT(data.HasNulls() == false);
        UNIT_ASSERT(!data.HasComparableValues());
    }
}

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
        UNIT_ASSERT(!TIndexMeta::Skip(indexValues, std::make_shared<arrow::Int64Scalar>(-15), { EOp::Equals, true, std::nullopt }));
        UNIT_ASSERT(TIndexMeta::Skip(indexValues, std::make_shared<arrow::Int64Scalar>(-25), { EOp::Equals, true, std::nullopt }));
    }

    Y_UNIT_TEST(UInt64BoundsOutsideInt64Range) {
        const auto bound = std::make_shared<arrow::UInt64Scalar>(Max<ui64>());
        const auto indexValues = MakeChunkFromScalars(bound, bound);
        UNIT_ASSERT(!TIndexMeta::Skip(indexValues, std::make_shared<arrow::Int64Scalar>(-1), { EOp::Greater, true, std::nullopt }));
        UNIT_ASSERT(TIndexMeta::Skip(indexValues, bound, { EOp::Greater, true, std::nullopt }));
    }

    Y_UNIT_TEST(Int64UpperBoundOutsideExactDoubleRange) {
        const auto indexValues = MakeChunkFromScalars(std::make_shared<arrow::Int64Scalar>(0), std::make_shared<arrow::Int64Scalar>(Max<i64>()));
        UNIT_ASSERT(!TIndexMeta::Skip(indexValues, std::make_shared<arrow::DoubleScalar>(1.5), { EOp::Equals, true, std::nullopt }));
    }

    Y_UNIT_TEST(MixedInt64DateTypesKeepPortion) {
        const auto seconds = static_cast<i64>(TDuration::Seconds(1).Seconds());
        const auto micros = static_cast<i64>(TDuration::Seconds(1).MicroSeconds());
        UNIT_ASSERT(CheckMinMaxIndexValue(NScheme::TTypeInfo(NScheme::NTypeIds::Datetime64), std::make_shared<arrow::Int64Scalar>(seconds),
            std::make_shared<arrow::Int64Scalar>(micros), NScheme::NTypeIds::Timestamp64));
        UNIT_ASSERT(CheckMinMaxIndexValue(NScheme::TTypeInfo(NScheme::NTypeIds::Timestamp64), std::make_shared<arrow::Int64Scalar>(micros),
            std::make_shared<arrow::Int64Scalar>(seconds), NScheme::NTypeIds::Datetime64));
    }

    Y_UNIT_TEST(MixedDateAndTimestampKeepPortion) {
        const auto micros = static_cast<ui64>(TDuration::Seconds(1).MicroSeconds());
        UNIT_ASSERT(CheckMinMaxIndexValue(NScheme::TTypeInfo(NScheme::NTypeIds::Timestamp),
            std::make_shared<arrow::TimestampScalar>(micros, arrow::timestamp(arrow::TimeUnit::MICRO)), std::make_shared<arrow::UInt16Scalar>(1),
            NScheme::NTypeIds::Date));
    }

    Y_UNIT_TEST(SameInt64DateTypesSkipAbsentValue) {
        const auto seconds = static_cast<i64>(TDuration::Seconds(1).Seconds());
        const auto micros = static_cast<i64>(TDuration::Seconds(1).MicroSeconds());
        UNIT_ASSERT(!CheckMinMaxIndexValue(NScheme::TTypeInfo(NScheme::NTypeIds::Datetime64), std::make_shared<arrow::Int64Scalar>(seconds),
            std::make_shared<arrow::Int64Scalar>(0), NScheme::NTypeIds::Datetime64));
        UNIT_ASSERT(!CheckMinMaxIndexValue(NScheme::TTypeInfo(NScheme::NTypeIds::Timestamp64), std::make_shared<arrow::Int64Scalar>(micros),
            std::make_shared<arrow::Int64Scalar>(0), NScheme::NTypeIds::Timestamp64));
    }

    Y_UNIT_TEST(SameTimestampSkipsAbsentValue) {
        const auto micros = static_cast<i64>(TDuration::Seconds(1).MicroSeconds());
        UNIT_ASSERT(!CheckMinMaxIndexValue(NScheme::TTypeInfo(NScheme::NTypeIds::Timestamp),
            std::make_shared<arrow::TimestampScalar>(micros, arrow::timestamp(arrow::TimeUnit::MICRO)), std::make_shared<arrow::UInt64Scalar>(0),
            NScheme::NTypeIds::Timestamp));
    }

    Y_UNIT_TEST(UnknownInt64DateTypeKeepsPortion) {
        const auto seconds = static_cast<i64>(TDuration::Seconds(1).Seconds());
        UNIT_ASSERT(CheckMinMaxIndexValue(NScheme::TTypeInfo(NScheme::NTypeIds::Datetime64), std::make_shared<arrow::Int64Scalar>(seconds),
            std::make_shared<arrow::Int64Scalar>(0), std::nullopt));
    }

}   // Y_UNIT_TEST_SUITE

}   // namespace NKikimr::NArrow::NAccessor
