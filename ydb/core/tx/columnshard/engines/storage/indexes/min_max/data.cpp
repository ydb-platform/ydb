#include "data.h"

#include <ydb/core/formats/arrow/accessor/abstract/accessor.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/array/array_primitive.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/chunked_array.h>

#include <cmath>
#include <limits>

namespace NKikimr::NOlap::NIndexes::NMinMax {

namespace {

using NArrow::NAccessor::IChunkedArray;
using NArrow::NAccessor::TMinMax;

// Old readers ignore the header except for '0' and the single-byte '\0'.
// Keep their two length-prefixed scalar payloads, and encode the new flags in the header.
constexpr ui8 ExplicitFlags = 0x80;
constexpr ui8 HasNullsFlag = 0x01;
constexpr ui8 HasNaNsFlag = 0x02;
constexpr double Infinity = std::numeric_limits<double>::infinity();

bool IsFloating(const std::shared_ptr<arrow::DataType>& type) {
    return type->id() == arrow::Type::FLOAT || type->id() == arrow::Type::DOUBLE;
}

std::optional<bool> UnitePresence(std::optional<bool> left, std::optional<bool> right) {
    if (left == true || right == true) {
        return true;
    }
    return left.has_value() && right.has_value() ? std::optional<bool>(false) : std::nullopt;
}

TMinMax MakeFloatingBounds(const std::shared_ptr<arrow::DataType>& type, double min, double max) {
    return *arrow::StructScalar::Make(
        { arrow::DoubleScalar(min).CastTo(type).ValueOrDie(), arrow::DoubleScalar(max).CastTo(type).ValueOrDie() }, { "min", "max" })
                .ValueOrDie();
}

template <class TArrowType>
bool ContainsNaN(const arrow::ChunkedArray& data) {
    for (const auto& chunk : data.chunks()) {
        for (const auto value : static_cast<const arrow::NumericArray<TArrowType>&>(*chunk)) {
            if (value && std::isnan(*value)) {
                return true;
            }
        }
    }
    return false;
}

}   // namespace

void TIndexData::UniteWith(const TIndexData& other) {
    ComparableBounds.UniteWith(other.ComparableBounds);
    HasNullValues = UnitePresence(HasNullValues, other.HasNullValues);
    HasNaNValues = UnitePresence(HasNaNValues, other.HasNaNValues);
}

TIndexData TIndexData::Build(const std::shared_ptr<IChunkedArray>& data) {
    arrow::ArrayVector chunks;
    data->VisitDistinctValues([&](std::shared_ptr<arrow::Array> chunk) {
        chunks.emplace_back(std::move(chunk));
    });
    const auto values = std::make_shared<arrow::ChunkedArray>(std::move(chunks), data->GetDataType());
    auto bounds = TMinMax::Compute(values);
    const bool hasNaNs = (values->type()->id() == arrow::Type::FLOAT && ContainsNaN<arrow::FloatType>(*values)) ||
                         (values->type()->id() == arrow::Type::DOUBLE && ContainsNaN<arrow::DoubleType>(*values));
    if (hasNaNs && NArrow::NAccessor::NArrowCompare::Greater(bounds.Min(), bounds.Max())) {
        // Arrow returns (+inf, -inf) when all non-null values are NaN.
        bounds = TMinMax::MakeNull(values->type());
    }
    return TIndexData(std::move(bounds), data->HasNulls().value_or(values->null_count() != 0), hasNaNs);
}

TString TIndexData::ToBinaryString() const {
    YDB_LOG_VERIFY_OR_THROW(
        HasNullValues.has_value() && HasNaNValues.has_value(), { "details", "cannot serialize min/max with unknown special-value presence" });
    if (!HasComparableValues() && !*HasNaNValues) {
        // An index on an absent/all-NULL column keeps the original one-byte representation.
        YDB_LOG_VERIFY_OR_THROW(HasNullValues == true);
        return ComparableBounds.ToBinaryString();
    }
    auto wireBounds = HasComparableValues() ? ComparableBounds : MakeFloatingBounds(ComparableBounds.ElementType(), Infinity, -Infinity);
    TString result = wireBounds.ToBinaryString();
    result[0] = static_cast<char>(ExplicitFlags | (*HasNullValues ? HasNullsFlag : 0) | (*HasNaNValues ? HasNaNsFlag : 0));
    return result;
}

TIndexData TIndexData::FromBinaryString(std::string_view data, const std::shared_ptr<arrow::DataType>& type) {
    auto bounds = TMinMax::FromBinaryString(data, type);
    if (bounds.IsNull()) {
        return TIndexData(std::move(bounds), true, false);
    }
    const auto flags = static_cast<ui8>(data[0]);
    std::optional<bool> hasNulls = data[0] == '2' ? std::optional<bool>(true) : std::nullopt;
    std::optional<bool> hasNaNs = IsFloating(type) ? std::nullopt : std::optional<bool>(false);
    if (flags & ExplicitFlags) {
        YDB_LOG_VERIFY_OR_THROW(!(flags & ~(ExplicitFlags | HasNullsFlag | HasNaNsFlag)));
        hasNulls = bool(flags & HasNullsFlag);
        hasNaNs = bool(flags & HasNaNsFlag);
    }
    if (IsFloating(type)) {
        const auto value = [](const std::shared_ptr<arrow::Scalar>& scalar) -> double {
            return scalar->type->id() == arrow::Type::FLOAT ? static_cast<const arrow::FloatScalar&>(*scalar).value
                                                            : static_cast<const arrow::DoubleScalar&>(*scalar).value;
        };
        const double min = value(bounds.Min());
        const double max = value(bounds.Max());
        if (std::isnan(min) || std::isnan(max)) {
            // Legacy sparse NaN defaults could mask other values; retain every possible numeric value.
            bounds = MakeFloatingBounds(type, -Infinity, Infinity);
            hasNaNs = true;
        } else if (min > max) {
            // The wire representation (+inf, -inf) has no comparable values.
            bounds = TMinMax::MakeNull(type);
            hasNaNs = true;
        }
    }
    YDB_LOG_VERIFY_OR_THROW(!(flags & ExplicitFlags) || hasNaNs == bool(flags & HasNaNsFlag));
    return TIndexData(std::move(bounds), hasNulls, hasNaNs);
}

}   // namespace NKikimr::NOlap::NIndexes::NMinMax
