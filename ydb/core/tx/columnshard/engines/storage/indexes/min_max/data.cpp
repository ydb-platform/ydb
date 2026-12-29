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
using ESerializationHeader = TMinMax::ESerializationHeader;

constexpr double Infinity = std::numeric_limits<double>::infinity();

bool IsFloating(const std::shared_ptr<arrow::DataType>& type) {
    return type->id() == arrow::Type::FLOAT || type->id() == arrow::Type::DOUBLE;
}

struct TSpecialValuePresence {
    std::optional<bool> HasNulls;
    std::optional<bool> HasNaNs;
};

TSpecialValuePresence DecodeSpecialValuePresence(ESerializationHeader header, const std::shared_ptr<arrow::DataType>& type) {
    switch (header) {
        case ESerializationHeader::MinMaxWithoutNullsOrNaNs:
            return { false, false };
        case ESerializationHeader::MinMaxWithNulls:
            return { true, false };
        case ESerializationHeader::MinMaxWithNaNs:
            return { false, true };
        case ESerializationHeader::MinMaxWithNullsAndNaNs:
            return { true, true };
        case ESerializationHeader::MinMaxWithoutFlags:
        default:
            // Future headers can be read after a rollback while the scalar payloads and bounds semantics stay compatible.
            return { std::nullopt, IsFloating(type) ? std::nullopt : std::optional<bool>(false) };
    }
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
    const auto header = *HasNaNValues
                            ? (*HasNullValues ? ESerializationHeader::MinMaxWithNullsAndNaNs : ESerializationHeader::MinMaxWithNaNs)
                            : (*HasNullValues ? ESerializationHeader::MinMaxWithNulls : ESerializationHeader::MinMaxWithoutNullsOrNaNs);
    result[0] = static_cast<char>(header);
    return result;
}

TIndexData TIndexData::FromBinaryString(std::string_view data, const std::shared_ptr<arrow::DataType>& type) {
    auto bounds = TMinMax::FromBinaryString(data, type);
    if (bounds.IsNull()) {
        return TIndexData(std::move(bounds), true, false);
    }
    const auto header = static_cast<ESerializationHeader>(static_cast<ui8>(data[0]));
    auto [hasNulls, hasNaNs] = DecodeSpecialValuePresence(header, type);
    const auto serializedHasNaNs = hasNaNs;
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
    YDB_LOG_VERIFY_OR_THROW(!serializedHasNaNs.has_value() || hasNaNs == serializedHasNaNs);
    return TIndexData(std::move(bounds), hasNulls, hasNaNs);
}

}   // namespace NKikimr::NOlap::NIndexes::NMinMax
