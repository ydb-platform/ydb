#include "kqp_opt_predicate_selectivity.h"
#include "kqp_opt_stat.h"

#include <yql/essentials/core/histogram/eq_height_histogram_reader.h>
#include <yql/essentials/minikql/computation/presort.h>
#include <yql/essentials/minikql/mkql_alloc.h>
#include <yql/essentials/minikql/mkql_type_ops.h>
#include <yql/essentials/core/yql_expr_type_annotation.h>
#include <yql/essentials/core/yql_opt_utils.h>
#include <yql/essentials/utils/log/log.h>
#include <yql/essentials/public/decimal/yql_decimal.h>

#include <cstdio>

using namespace NYql;
using namespace NYql::NNodes;

namespace {

    using namespace NKikimr::NKqp;
    using namespace NKikimr::NKqp::NPredicateTree;

    const double TWO_COLUMNS_DEFAULT_SELECTIVITY = 0.3;
    const double PARAMETER_LIST_DEFAULT_SIZE = 10.0;

    double DefaultEqualitySelectivity(const std::shared_ptr<NKikimr::NKqp::TOptimizerStatistics>& stats, const TString& attributeName) {
        if (stats == nullptr) {
            return 1.0;
        }

        if (stats->KeyColumns && stats->KeyColumns->Data.size() == 1 && attributeName == stats->KeyColumns->Data[0]) {
            return 1.0 / std::max<double>(stats->Nrows, 1.0);
        } else {
            if (stats->Nrows > 1) {
                return 0.1;
            }

            return 1.0;
        }
    }

    double DefaultInequalitySelectivity(const std::shared_ptr<NKikimr::NKqp::TOptimizerStatistics>& stats, const TString& attributeName) {
        Y_UNUSED(attributeName);

        if (stats == nullptr) {
            return 1.0;
        }

        return 0.4;
    }

    // EstimateEqual clamps a value outside the histogram domain into the edge bucket; no rows equal such a value.
    // An in-domain value whose bucket count truncates to 0 rows is floored to one row.
    // EstimateLess is avoided: its GetBorderValue multiplies in T and overflows for wide signed domains.
    template <typename T>
    ui64 EstimateEqualInDomain(const std::shared_ptr<NKikimr::TEqWidthHistogramEstimator>& estimator, T val) {
        const ui64 total = estimator->GetNumElements();
        const ui64 lessOrEqual = estimator->EstimateLessOrEqual<T>(val);
        const ui64 greaterOrEqual = estimator->EstimateGreaterOrEqual<T>(val);
        if ((lessOrEqual == 0 && greaterOrEqual == total) || (greaterOrEqual == 0 && lessOrEqual == total)) {
            return 0;
        }
        return std::max<ui64>(estimator->EstimateEqual<T>(val), 1);
    }

    // Estimates number of rows based on histogram and predicate type.
    // Supported types by histogram: i8, i16, i32, ui8, ui16, ui32, ui64, float, double
    template <typename T>
    TMaybe<ui64> EstimateInequalityPredicateByType(const std::shared_ptr<NKikimr::TEqWidthHistogramEstimator>& estimator,
                                                    T val, EInequalityPredicateType predicate) {
        switch (predicate) {
            case EInequalityPredicateType::Less:
                return estimator->EstimateLess<T>(val);
            case EInequalityPredicateType::LessOrEqual:
                return estimator->EstimateLessOrEqual<T>(val);
            case EInequalityPredicateType::Greater:
                return estimator->EstimateGreater<T>(val);
            case EInequalityPredicateType::GreaterOrEqual:
                return estimator->EstimateGreaterOrEqual<T>(val);
            case EInequalityPredicateType::Equal:
                return EstimateEqualInDomain<T>(estimator, val);
            case EInequalityPredicateType::NotEqual:
                auto equal = EstimateEqualInDomain<T>(estimator, val);
                auto total = estimator->GetNumElements();
                return (equal <= total) ? (total - equal) : 0;
        }
        return Nothing();
    }

    template <typename T>
    TMaybe<ui64> EstimateRangePredicateByType(const std::shared_ptr<NKikimr::TEqWidthHistogramEstimator>& estimator,
                                                T leftVal, T rightVal,
                                                EInequalityPredicateType leftPredicate, EInequalityPredicateType rightPredicate) {
        if (leftVal > rightVal) {
            return Nothing();
        } else if (leftVal == rightVal) {
            return EstimateEqualInDomain<T>(estimator, leftVal);
        }

        if (leftPredicate == EInequalityPredicateType::Greater && rightPredicate == EInequalityPredicateType::Less) {
            return estimator->EstimateRangeGreaterLess<T>(leftVal, rightVal);
        } else if (leftPredicate == EInequalityPredicateType::Greater && rightPredicate == EInequalityPredicateType::LessOrEqual) {
            return estimator->EstimateRangeGreaterLessOrEqual<T>(leftVal, rightVal);
        } else if (leftPredicate == EInequalityPredicateType::GreaterOrEqual && rightPredicate == EInequalityPredicateType::Less) {
            return estimator->EstimateRangeGreaterOrEqualLess<T>(leftVal, rightVal);
        } else if (leftPredicate == EInequalityPredicateType::GreaterOrEqual && rightPredicate == EInequalityPredicateType::LessOrEqual) {
            return estimator->EstimateRangeGreaterOrEqualLessOrEqual<T>(leftVal, rightVal);
        }

        return Nothing();
    }

    // Returns a number of rows based on predicate.
    TMaybe<ui64> EstimateInequalityPredicateByHistogramImpl(NYql::NNodes::TExprBase maybeLiteral, const TString& columnType,
                                            const std::shared_ptr<NKikimr::TEqWidthHistogramEstimator>& eqWidthHistogram,
                                            EInequalityPredicateType predicate) {
        const TMaybe<TString> literal = ExtractLiteral(maybeLiteral);
        if (literal.Defined()) {
            const TString value = literal.GetRef();
            if (columnType == "Bool") {
                ui8 val = FromString<bool>(value);
                return EstimateInequalityPredicateByType<ui8>(eqWidthHistogram, val, predicate);
            } else if (columnType == "Uint8") {
                ui8 val = FromString<ui8>(value);
                return EstimateInequalityPredicateByType<ui8>(eqWidthHistogram, val, predicate);
            } else if (columnType == "Int8") {
                i8 val = FromString<i8>(value);
                return EstimateInequalityPredicateByType<i8>(eqWidthHistogram, val, predicate);
            } else if (columnType == "Uint16") {
                ui16 val = FromString<ui16>(value);
                return EstimateInequalityPredicateByType<ui16>(eqWidthHistogram, val, predicate);
            } else if (columnType == "Int16") {
                i16 val = FromString<i16>(value);
                return EstimateInequalityPredicateByType<i16>(eqWidthHistogram, val, predicate);
            } else if (columnType == "Uint32") {
                ui32 val = FromString<ui32>(value);
                return EstimateInequalityPredicateByType<ui32>(eqWidthHistogram, val, predicate);
            } else if (columnType == "Int32") {
                i32 val = FromString<i32>(value);
                return EstimateInequalityPredicateByType<i32>(eqWidthHistogram, val, predicate);
            } else if (columnType == "Uint64") {
                ui64 val = FromString<ui64>(value);
                return EstimateInequalityPredicateByType<ui64>(eqWidthHistogram, val, predicate);
            } else if (columnType == "Int64") {
                i64 val = FromString<i64>(value);
                return EstimateInequalityPredicateByType<i64>(eqWidthHistogram, val, predicate);
            } else if (columnType == "Float") {
                float val = FromString<float>(value);
                return EstimateInequalityPredicateByType<float>(eqWidthHistogram, val, predicate);
            } else if (columnType == "Double" || columnType.StartsWith("Decimal")) {
                double val = FromString<double>(value);
                return EstimateInequalityPredicateByType<double>(eqWidthHistogram, val, predicate);
            } else if (columnType == "Date") {
                ui16 val = FromString<ui16>(value);
                return EstimateInequalityPredicateByType<ui16>(eqWidthHistogram, val, predicate);
            } else if (columnType == "Date32") {
                i32 val = FromString<i32>(value);
                return EstimateInequalityPredicateByType<i32>(eqWidthHistogram, val, predicate);
            } else if (columnType == "Datetime") {
                ui32 val = FromString<ui32>(value);
                return EstimateInequalityPredicateByType<ui32>(eqWidthHistogram, val, predicate);
            } else if (columnType == "Timestamp") {
                ui64 val = FromString<ui64>(value);
                return EstimateInequalityPredicateByType<ui64>(eqWidthHistogram, val, predicate);
            } else if (columnType == "Interval" || columnType == "Interval64" || columnType == "Datetime64" || columnType == "Timestamp64") {
                i64 val = FromString<i64>(value);
                return EstimateInequalityPredicateByType<i64>(eqWidthHistogram, val, predicate);
            }

            // TODO: Add support for other types.
            // Utf8, String, Text, Uuid, Bytes, DyNumber, Yson, Json, JsonDocument
            return Nothing();
        }

        return Nothing();
    }

    TMaybe<ui64> EstimateInequalityPredicateByHistogram(NYql::NNodes::TExprBase maybeLiteral, const TString& columnType,
                                            const std::shared_ptr<NKikimr::TEqWidthHistogramEstimator>& eqWidthHistogram,
                                            EInequalityPredicateType predicate) {
        try {
            return EstimateInequalityPredicateByHistogramImpl(maybeLiteral, columnType, eqWidthHistogram, predicate);
        } catch (const yexception&) {
            return Nothing();
        }
    }

    TMaybe<ui64> EstimateRangePredicateByHistogramImpl(NYql::NNodes::TExprBase maybeLeftLiteral, NYql::NNodes::TExprBase maybeRightLiteral,
                                            const TString& columnType,
                                            const std::shared_ptr<NKikimr::TEqWidthHistogramEstimator>& eqWidthHistogram,
                                            EInequalityPredicateType leftPredicate, EInequalityPredicateType rightPredicate) {
        const TMaybe<TString> leftLiteral = ExtractLiteral(maybeLeftLiteral);
        const TMaybe<TString> rightLiteral = ExtractLiteral(maybeRightLiteral);

        if (leftLiteral.Defined() && rightLiteral.Defined()) {
            const TString leftValue = leftLiteral.GetRef();
            const TString rightValue = rightLiteral.GetRef();

            if (columnType == "Bool") {
                ui8 leftVal = FromString<bool>(leftValue);
                ui8 rightVal = FromString<bool>(rightValue);
                return EstimateRangePredicateByType<ui8>(eqWidthHistogram, leftVal, rightVal, leftPredicate, rightPredicate);
            } else if (columnType == "Uint8") {
                ui8 leftVal = FromString<ui8>(leftValue);
                ui8 rightVal = FromString<ui8>(rightValue);
                return EstimateRangePredicateByType<ui8>(eqWidthHistogram, leftVal, rightVal, leftPredicate, rightPredicate);
            } else if (columnType == "Int8") {
                i8 leftVal = FromString<i8>(leftValue);
                i8 rightVal = FromString<i8>(rightValue);
                return EstimateRangePredicateByType<i8>(eqWidthHistogram, leftVal, rightVal, leftPredicate, rightPredicate);
            } else if (columnType == "Uint16") {
                ui16 leftVal = FromString<ui16>(leftValue);
                ui16 rightVal = FromString<ui16>(rightValue);
                return EstimateRangePredicateByType<ui16>(eqWidthHistogram, leftVal, rightVal, leftPredicate, rightPredicate);
            } else if (columnType == "Int16") {
                i16 leftVal = FromString<i16>(leftValue);
                i16 rightVal = FromString<i16>(rightValue);
                return EstimateRangePredicateByType<i16>(eqWidthHistogram, leftVal, rightVal, leftPredicate, rightPredicate);
            } else if (columnType == "Uint32") {
                ui32 leftVal = FromString<ui32>(leftValue);
                ui32 rightVal = FromString<ui32>(rightValue);
                return EstimateRangePredicateByType<ui32>(eqWidthHistogram, leftVal, rightVal, leftPredicate, rightPredicate);
            } else if (columnType == "Int32") {
                i32 leftVal = FromString<i32>(leftValue);
                i32 rightVal = FromString<i32>(rightValue);
                return EstimateRangePredicateByType<i32>(eqWidthHistogram, leftVal, rightVal, leftPredicate, rightPredicate);
            } else if (columnType == "Uint64") {
                ui64 leftVal = FromString<ui64>(leftValue);
                ui64 rightVal = FromString<ui64>(rightValue);
                return EstimateRangePredicateByType<ui64>(eqWidthHistogram, leftVal, rightVal, leftPredicate, rightPredicate);
            } else if (columnType == "Int64") {
                i64 leftVal = FromString<i64>(leftValue);
                i64 rightVal = FromString<i64>(rightValue);
                return EstimateRangePredicateByType<i64>(eqWidthHistogram, leftVal, rightVal, leftPredicate, rightPredicate);
            } else if (columnType == "Float") {
                float leftVal = FromString<float>(leftValue);
                float rightVal = FromString<float>(rightValue);
                return EstimateRangePredicateByType<float>(eqWidthHistogram, leftVal, rightVal, leftPredicate, rightPredicate);
            } else if (columnType == "Double" || columnType.StartsWith("Decimal")) {
                double leftVal = FromString<double>(leftValue);
                double rightVal = FromString<double>(rightValue);
                return EstimateRangePredicateByType<double>(eqWidthHistogram, leftVal, rightVal, leftPredicate, rightPredicate);
            } else if (columnType == "Date") {
                ui16 leftVal = FromString<ui16>(leftValue);
                ui16 rightVal = FromString<ui16>(rightValue);
                return EstimateRangePredicateByType<ui16>(eqWidthHistogram, leftVal, rightVal, leftPredicate, rightPredicate);
            } else if (columnType == "Date32") {
                i32 leftVal = FromString<i32>(leftValue);
                i32 rightVal = FromString<i32>(rightValue);
                return EstimateRangePredicateByType<i32>(eqWidthHistogram, leftVal, rightVal, leftPredicate, rightPredicate);
            } else if (columnType == "Datetime") {
                ui32 leftVal = FromString<ui32>(leftValue);
                ui32 rightVal = FromString<ui32>(rightValue);
                return EstimateRangePredicateByType<ui32>(eqWidthHistogram, leftVal, rightVal, leftPredicate, rightPredicate);
            } else if (columnType == "Timestamp") {
                ui64 leftVal = FromString<ui64>(leftValue);
                ui64 rightVal = FromString<ui64>(rightValue);
                return EstimateRangePredicateByType<ui64>(eqWidthHistogram, leftVal, rightVal, leftPredicate, rightPredicate);
            } else if (columnType == "Interval" || columnType == "Interval64" || columnType == "Datetime64" || columnType == "Timestamp64") {
                i64 leftVal = FromString<i64>(leftValue);
                i64 rightVal = FromString<i64>(rightValue);
                return EstimateRangePredicateByType<i64>(eqWidthHistogram, leftVal, rightVal, leftPredicate, rightPredicate);
            }

            // TODO: Add support for other types.
            // Utf8, String, Text, Uuid, Bytes, DyNumber, Yson, Json, JsonDocument
            return Nothing();
        }

        return Nothing();
    }

    TMaybe<ui64> EstimateRangePredicateByHistogram(NYql::NNodes::TExprBase maybeLeftLiteral, NYql::NNodes::TExprBase maybeRightLiteral,
                                            const TString& columnType,
                                            const std::shared_ptr<NKikimr::TEqWidthHistogramEstimator>& eqWidthHistogram,
                                            EInequalityPredicateType leftPredicate, EInequalityPredicateType rightPredicate) {
        try {
            return EstimateRangePredicateByHistogramImpl(maybeLeftLiteral, maybeRightLiteral, columnType, eqWidthHistogram, leftPredicate, rightPredicate);
        } catch (const yexception&) {
            return Nothing();
        }
    }

    // ANALYZE hashes a Decimal value as its 16-byte TInt128 scaled to the column. The key of a literal is built
    // from the literal's own precision and scale and rescaled exactly; NoMatch if no stored value can equal it.
    struct TDecimalSketchKey {
        bool NoMatch = false;
        NYql::NDecimal::TInt128 Value = 0;
    };

    TMaybe<TDecimalSketchKey> MakeDecimalSketchKey(NYql::NNodes::TExprBase literal, const TString& value, const TString& columnType) {
        unsigned columnPrecision = 0;
        unsigned columnScale = 0;
        if (std::sscanf(columnType.c_str(), "Decimal(%u,%u)", &columnPrecision, &columnScale) != 2) {
            return Nothing();
        }

        if (auto just = literal.Maybe<NYql::NNodes::TCoJust>()) {
            literal = just.Cast().Input();
        }
        ui8 literalPrecision = 0;
        ui8 literalScale = 0;
        if (!GetDecimalParams(literal.Ref().GetTypeAnn(), literalPrecision, literalScale)) {
            // an integer literal is a Decimal of scale 0
            const NYql::TTypeAnnotationNode* type = literal.Ref().GetTypeAnn();
            if (!type || type->GetKind() != ETypeAnnotationKind::Data || !IsDataTypeIntegral(type->Cast<TDataExprType>()->GetSlot())) {
                return Nothing();
            }
            literalPrecision = NYql::NDecimal::MaxPrecision;
        }

        auto key = NYql::NDecimal::FromString(value, literalPrecision, literalScale);
        if (!NYql::NDecimal::IsNormal(key)) {
            return Nothing();
        }
        if (columnScale >= literalScale) {
            for (ui32 i = literalScale; i < columnScale; ++i) {
                key *= 10;
                if (!NYql::NDecimal::IsNormal(key, columnPrecision)) {
                    return TDecimalSketchKey{.NoMatch = true};
                }
            }
        } else {
            NYql::NDecimal::TInt128 divisor = 1;
            for (ui32 i = columnScale; i < literalScale; ++i) {
                divisor *= 10;
            }
            if (key % divisor != 0) {
                return TDecimalSketchKey{.NoMatch = true};
            }
            key /= divisor;
        }
        if (!NYql::NDecimal::IsNormal(key, columnPrecision)) {
            return TDecimalSketchKey{.NoMatch = true};
        }
        return TDecimalSketchKey{.Value = key};
    }

    TMaybe<ui32> EstimateEqualityPredicateBySketchImpl(NYql::NNodes::TExprBase maybeLiteral, TString columnType,
                                        const std::shared_ptr<NKikimr::TCountMinSketch>& countMinSketch) {
        const TMaybe<TString> literal = ExtractLiteral(maybeLiteral);
        if (literal.Defined()) {
            const TString value = literal.GetRef();
            if (columnType == "Bool") {
                ui8 val = FromString<bool>(value);
                return countMinSketch->Probe(reinterpret_cast<const char*>(&val), sizeof(val));
            } else if (columnType == "Uint8") {
                ui8 val = FromString<ui8>(value);
                return countMinSketch->Probe(reinterpret_cast<const char*>(&val), sizeof(val));
            } else if (columnType == "Int8") {
                i8 val = FromString<i8>(value);
                return countMinSketch->Probe(reinterpret_cast<const char*>(&val), sizeof(val));
            } else if (columnType == "Uint16") {
                ui16 val = FromString<ui16>(value);
                return countMinSketch->Probe(reinterpret_cast<const char*>(&val), sizeof(val));
            } else if (columnType == "Int16") {
                i16 val = FromString<i16>(value);
                return countMinSketch->Probe(reinterpret_cast<const char*>(&val), sizeof(val));
            } else if (columnType == "Uint32") {
                ui32 val = FromString<ui32>(value);
                return countMinSketch->Probe(reinterpret_cast<const char*>(&val), sizeof(val));
            } else if (columnType == "Int32") {
                i32 val = FromString<i32>(value);
                return countMinSketch->Probe(reinterpret_cast<const char*>(&val), sizeof(val));
            } else if (columnType == "Uint64") {
                ui64 val = FromString<ui64>(value);
                return countMinSketch->Probe(reinterpret_cast<const char*>(&val), sizeof(val));
            } else if (columnType == "Int64") {
                i64 val = FromString<i64>(value);
                return countMinSketch->Probe(reinterpret_cast<const char*>(&val), sizeof(val));
            } else if (columnType == "Float") {
                float val = FromString<float>(value);
                return countMinSketch->Probe(reinterpret_cast<const char*>(&val), sizeof(val));
            } else if (columnType.StartsWith("Decimal")) {
                const auto key = MakeDecimalSketchKey(maybeLiteral, value, columnType);
                if (!key) {
                    return Nothing();
                }
                if (key->NoMatch) {
                    return 0u;
                }
                return countMinSketch->Probe(reinterpret_cast<const char*>(&key->Value), sizeof(key->Value));
            } else if (columnType == "Double") {
                double val = FromString<double>(value);
                return countMinSketch->Probe(reinterpret_cast<const char*>(&val), sizeof(val));
            } else if (columnType == "Date") {
                ui16 val = FromString<ui16>(value);
                return countMinSketch->Probe(reinterpret_cast<const char*>(&val), sizeof(val));
            } else if (columnType == "Date32") {
                i32 val = FromString<i32>(value);
                return countMinSketch->Probe(reinterpret_cast<const char*>(&val), sizeof(val));
            } else if (columnType == "Datetime") {
                ui32 val = FromString<ui32>(value);
                return countMinSketch->Probe(reinterpret_cast<const char*>(&val), sizeof(val));
            } else if (columnType == "Timestamp") {
                ui64 val = FromString<ui64>(value);
                return countMinSketch->Probe(reinterpret_cast<const char*>(&val), sizeof(val));
            } else if (columnType == "Interval" || columnType == "Interval64" || columnType == "Datetime64" || columnType == "Timestamp64") {
                i64 val = FromString<i64>(value);
                return countMinSketch->Probe(reinterpret_cast<const char*>(&val), sizeof(val));
            } else if (columnType == "Utf8" || columnType == "String" || columnType == "Yson" || columnType == "Json") {
                return countMinSketch->Probe(value.data(), value.size());
            } else if (columnType == "Uuid") {
                const ui64* uuidData = reinterpret_cast<const ui64*>(value.data());
                std::pair<ui64, ui64> val{};
                val.first = uuidData[0];   // low128
                val.second = uuidData[1];  // high128
                return countMinSketch->Probe(reinterpret_cast<const char*>(&val), sizeof(val));
            }

            // TODO: Add support for other types.
            // Text, Bytes, DyNumber, JsonDocument
            return Nothing();
        }

        return Nothing();
    }

    TMaybe<ui32> EstimateEqualityPredicateBySketch(NYql::NNodes::TExprBase maybeLiteral, TString columnType,
                                        const std::shared_ptr<NKikimr::TCountMinSketch>& countMinSketch) {
        try {
            return EstimateEqualityPredicateBySketchImpl(maybeLiteral, columnType, countMinSketch);
        } catch (const yexception&) {
            return Nothing();
        }
    }
}

namespace NKikimr::NKqp {

using namespace NPredicateTree;

namespace {

// The least key greater than every key starting with the prefix, Nothing if there is none
TMaybe<TString> KeyPrefixSuccessor(TString prefix) {
    while (!prefix.empty() && static_cast<ui8>(prefix.back()) == 0xFF) {
        prefix.pop_back();
    }
    if (prefix.empty()) {
        return Nothing();
    }
    prefix.back() = static_cast<char>(static_cast<ui8>(prefix.back()) + 1);
    return prefix;
}

const TColumnStatistics& FindColumnStatistics(const TOptimizerStatistics& stats, const TString& attributeName) {
    static const TColumnStatistics empty;
    const auto& data = stats.ColumnStatistics->Data;
    if (const auto it = data.find(attributeName); it != data.end()) {
        return it->second;
    }
    if (const auto dotPos = attributeName.find('.'); dotPos != TString::npos) {
        if (const auto it = data.find(attributeName.substr(dotPos + 1)); it != data.end()) {
            return it->second;
        }
    }
    return empty;
}

TMaybe<double> EqualitySelectivityByHistogram(const TOptimizerStatistics& stats, const TColumnStatistics& columnStats, const TExprBase& value) {
    if (!columnStats.EqWidthHistogramEstimator || stats.Nrows <= 0 || !IsEqWidthHistogramPointEstimateType(columnStats.Type)) {
        return Nothing();
    }

    const TMaybe<ui64> estimation = EstimateInequalityPredicateByHistogram(
        value, columnStats.Type, columnStats.EqWidthHistogramEstimator, EInequalityPredicateType::Equal);
    if (!estimation.Defined()) {
        return Nothing();
    }

    return std::min(1.0, estimation.GetRef() / stats.Nrows);
}

TMaybe<double> EqualitySelectivityByDistinctCount(const TColumnStatistics& columnStats) {
    const auto distinct = columnStats.GetDistinctCount();
    if (!distinct || *distinct < 1.0) {
        return Nothing();
    }
    return 1.0 / *distinct;
}

// Sorted disjoint ranges (-inf, a) (a, b) ... (z, +inf) are the domain minus the points a..z, which is what
// `col != a` and `col NOT IN (a, ..., z)` normalize to; summing the ranges would double the inequality default.
TMaybe<TVector<TPredicateRange>> ExcludedPoints(const TVector<TPredicateRange>& ranges) {
    if (ranges.size() < 2 || ranges.front().LeftBound.Defined() || ranges.back().RightBound.Defined()) {
        return Nothing();
    }
    TVector<TPredicateRange> points;
    for (size_t i = 0; i + 1 < ranges.size(); ++i) {
        const auto& lower = ranges[i];
        const auto& upper = ranges[i + 1];
        if (!lower.RightBound.Defined() || !upper.LeftBound.Defined() || !lower.Right.Defined()
            || lower.RightInclusive || upper.LeftInclusive || lower.RightBound.GetRef() != upper.LeftBound.GetRef()) {
            return Nothing();
        }
        points.push_back(TPredicateRange{
            .Left = lower.Right, .LeftBound = lower.RightBound, .LeftInclusive = true,
            .Right = lower.Right, .RightBound = lower.RightBound, .RightInclusive = true});
    }
    return points;
}

// The conjuncts on one column, as a part of a tuple histogram key
struct TKeyPartConstraint {
    std::shared_ptr<TTreeNode> Child;
    TString ColumnType;
    bool Nullable = false;
    TMaybe<std::pair<ui8, ui8>> DecimalParams;
    TVector<TPredicateRange> Ranges;
    bool AllPoints = false;
};

bool IsPoint(const TPredicateRange& range) {
    return range.LeftBound.Defined() && range.RightBound.Defined() && range.LeftBound.GetRef() == range.RightBound.GetRef()
        && range.LeftInclusive && range.RightInclusive;
}

TMaybe<TString> GetLiteralTypeName(const TMaybe<TExprBase>& expr) {
    if (!expr) {
        return Nothing();
    }

    TExprBase literal = expr.GetRef();
    if (auto just = literal.Maybe<TCoJust>()) {
        literal = just.Cast().Input();
    }

    if (!literal.Maybe<TCoDataCtor>()) {
        return Nothing();
    }
    return TString(literal.Ref().Content());
}

bool IsIntegerTypeName(const TString& type) {
    static const THashSet<TString> integers = {"Int8", "Uint8", "Int16", "Uint16", "Int32", "Uint32", "Int64", "Uint64"};
    return integers.contains(type);
}

// The bound is a literal of the column's value domain: any integer for an integer column, the same type otherwise,
// e.g. a Date literal against a Timestamp column counts days, not microseconds.
bool IsBoundOfColumnType(const TMaybe<TExprBase>& expr, const TString& columnType) {
    const auto literalType = GetLiteralTypeName(expr);
    if (!literalType) {
        return false;
    }

    // A Decimal column's type carries its parameters, a Decimal literal's callable name does not
    if (columnType.StartsWith("Decimal(")) {
        return *literalType == "Decimal" || IsIntegerTypeName(*literalType);
    }

    return IsIntegerTypeName(columnType) ? IsIntegerTypeName(*literalType) : *literalType == columnType;
}

// A column member compared with literals: a Comparison leaf, a MergedRanges leaf, or an IN list, which normalizes to
// an Or of one MergedRanges leaf.
TMaybe<TKeyPartConstraint> GetKeyPartConstraint(const std::shared_ptr<TTreeNode>& child) {
    const TTreeNode* leaf = child.get();
    if (leaf->Operator == ELogicalOperator::Or && leaf->Children.size() == 1) {
        leaf = leaf->Children.front().get();
    }

    if (leaf->Operator != ELogicalOperator::Leaf || !leaf->DistinctPreserved || leaf->ColumnType.empty()) {
        return Nothing();
    }

    TKeyPartConstraint constraint{.Child = child, .ColumnType = leaf->ColumnType};
    const TTreeNode* attributeLeaf = leaf;
    if (leaf->Kind == EPredicateKind::Comparison && (leaf->Range.LeftBound || leaf->Range.RightBound)) {
        constraint.Ranges.push_back(leaf->Range);
    } else if (leaf->Kind == EPredicateKind::MergedRanges && !leaf->Ranges.empty() && !leaf->MergedLeaves.empty()) {
        constraint.Ranges = leaf->Ranges;
        attributeLeaf = leaf->MergedLeaves.front().get();
    } else {
        return Nothing();
    }

    // The histogram key carries a presence byte for a nullable column, as its member type tells
    const auto member = attributeLeaf->Left ? attributeLeaf->Left->Maybe<TCoMember>() : TMaybeNode<TCoMember>();
    if (!member || !member.Cast().Ref().GetTypeAnn()) {
        return Nothing();
    }

    constraint.Nullable = member.Cast().Ref().GetTypeAnn()->GetKind() == ETypeAnnotationKind::Optional;
    if (ui8 precision = 0, scale = 0; GetDecimalParams(member.Cast().Ref().GetTypeAnn(), precision, scale)) {
        constraint.DecimalParams = std::make_pair(precision, scale);
    }

    for (const auto& range : constraint.Ranges) {
        if ((range.LeftBound && !IsBoundOfColumnType(range.Left, constraint.ColumnType))
                || (range.RightBound && !IsBoundOfColumnType(range.Right, constraint.ColumnType))) {
            return Nothing();
        }
    }

    constraint.AllPoints = AllOf(constraint.Ranges, IsPoint);
    return constraint;
}

struct TKeyPrefixMatch {
    const NKikimr::TEqHeightHistogram* Histogram = nullptr;
    TVector<const TKeyPartConstraint*> Prefix;
};

// The literal ranges a filter puts on the leading columns of a tuple equi-height histogram: points on every column
// but the last, which may be a range.
struct TKeyPrefixFilter {
    struct TRange {
        TMaybe<TString> LeftBound;
        bool LeftInclusive = false;
        TMaybe<TString> RightBound;
        bool RightInclusive = false;
    };

    struct TPart {
        TString ColumnType;
        // Set for a Decimal column, whose literals encode as integers scaled to the column's scale
        TMaybe<std::pair<ui8, ui8>> DecimalParams;
        TVector<TRange> Ranges;
    };

    TVector<TPart> Parts;
    // The last column's own selectivity, applied where a point prefix falls inside one bucket
    double LastColumnShare = 1.0;
    // The share of the histogram's rows in the ranges
    double Selectivity = 1.0;
};

// The tuple whose longest prefix the conjuncts constrain: points on every column but the last, which may be a range.
// A column with conjuncts in two of them is left out. byColumn holds the constraints the match points to.
TMaybe<TKeyPrefixMatch> FindKeyPrefix(const TOptimizerStatistics& stats, const TVector<std::shared_ptr<TTreeNode>>& conjuncts,
                                      THashMap<TString, TKeyPartConstraint>& byColumn) {
    if (!stats.ColumnStatistics || stats.ColumnStatistics->MultiData.empty()) {
        return Nothing();
    }

    THashSet<TString> repeated;
    for (const auto& child : conjuncts) {
        const TTreeNode* leaf = child->Operator == ELogicalOperator::Or && child->Children.size() == 1 ? child->Children.front().get() : child.get();
        auto constraint = GetKeyPartConstraint(child);
        if (!constraint) {
            continue;
        }

        if (!byColumn.emplace(leaf->Attribute, std::move(*constraint)).second) {
            repeated.insert(leaf->Attribute);
        }
    }

    for (const auto& attribute : repeated) {
        byColumn.erase(attribute);
    }

    if (byColumn.size() < 2) {
        return Nothing();
    }

    auto findConstraint = [&byColumn](const TString& column) -> const TKeyPartConstraint* {
        if (const auto it = byColumn.find(column); it != byColumn.end()) {
            return &it->second;
        }

        for (const auto& [attribute, constraint] : byColumn) {
            if (const auto dotPos = attribute.find('.'); dotPos != TString::npos && attribute.substr(dotPos + 1) == column) {
                return &constraint;
            }
        }
        return nullptr;
    };

    TMaybe<TKeyPrefixMatch> best;
    for (const auto& [_, tuple] : stats.ColumnStatistics->MultiData) {
        if (!tuple.EqHeightHistogram || tuple.EqHeightHistogram->GetNumBuckets() == 0 || tuple.EqHeightHistogram->GetTotalCount() == 0) {
            continue;
        }

        TVector<const TKeyPartConstraint*> parts;
        for (const auto& column : tuple.Columns) {
            const auto* constraint = findConstraint(column);
            if (!constraint) {
                break;
            }

            parts.push_back(constraint);
            if (!constraint->AllPoints) {
                break;
            }
        }

        if (parts.size() >= 2 && (!best || parts.size() > best->Prefix.size())) {
            best = TKeyPrefixMatch{.Histogram = tuple.EqHeightHistogram.get(), .Prefix = std::move(parts)};
        }
    }
    return best;
}

// The column's part of a histogram key, encoded as ANALYZE's PresortKey encodes the column; an empty value is NULL
void AppendPresortKey(TString& key, NUdf::EDataSlot slot, bool nullable, const NUdf::TUnboxedValuePod& value) {
    NMiniKQL::TPresortEncoder encoder;
    encoder.AddType(slot, nullable);
    encoder.Start();
    encoder.Encode(nullable && value ? value.MakeOptional() : value);
    key += encoder.Finish();
}

// A range on one leading column of a tuple histogram, its bounds the column's part of a key
struct TKeyColumnRange {
    TMaybe<TString> Left;
    bool LeftInclusive = false;
    TMaybe<TString> Right;
    bool RightInclusive = false;
};

struct TKeyColumn {
    TVector<TKeyColumnRange> Ranges;
    bool Nullable = false;
};

constexpr size_t MaxKeyPrefixRanges = 64;

bool IsPointRange(const TKeyColumnRange& range) {
    return range.Left && range.Right && range.LeftInclusive && range.RightInclusive && *range.Left == *range.Right;
}

// Rows in the key ranges: points on every column but the last, ranges on the last. A point prefix inside one bucket
// gets its interpolated rows times lastColumnShare, since past the prefix the last column's bytes do not spread over
// the byte space; a prefix over several buckets is resolved by their bounds. Nothing if a column but the last is not
// restricted to points, or the cross product holds more than MaxKeyPrefixRanges ranges.
TMaybe<double> EstimatePrefixRanges(const NKikimr::TEqHeightHistogram& histogram, const TVector<TKeyColumn>& columns,
                                    double lastColumnShare) {
    if (columns.empty() || histogram.GetNumBuckets() == 0) {
        return Nothing();
    }

    // Rows with keys in [left, right), right unbounded if absent
    auto rangeRows = [&histogram](TStringBuf left, const TMaybe<TString>& right) {
        return static_cast<double>(right ? histogram.EstimateRangeGreaterOrEqualLess(left, *right)
                                         : histogram.EstimateGreaterOrEqual(left));
    };

    TVector<TString> prefixes = {TString()};
    for (size_t i = 0; i + 1 < columns.size(); ++i) {
        TVector<TString> extended;
        for (const auto& prefix : prefixes) {
            for (const auto& point : columns[i].Ranges) {
                if (!IsPointRange(point)) {
                    return Nothing();
                }
                extended.push_back(prefix + *point.Left);
            }
        }
        prefixes = std::move(extended);
        if (prefixes.size() > MaxKeyPrefixRanges) {
            return Nothing();
        }
    }

    const auto& last = columns.back();
    if (prefixes.size() * last.Ranges.size() > MaxKeyPrefixRanges) {
        return Nothing();
    }

    double rows = 0.0;
    for (const auto& prefix : prefixes) {
        if (!prefix.empty()) {
            const auto prefixEnd = KeyPrefixSuccessor(prefix);
            // No bucket ends among the keys with the prefix, so they lie inside one bucket
            const bool insideBucket = prefixEnd ? histogram.EstimateRangeGreaterOrEqualLess(prefix, *prefixEnd) == 0
                                                : histogram.EstimateGreaterOrEqual(prefix) == 0;
            if (insideBucket) {
                rows += rangeRows(prefix, prefixEnd) * std::clamp(lastColumnShare, 0.0, 1.0);
                continue;
            }
        }

        for (const auto& range : last.Ranges) {
            // [left, right) over the keys: an inclusive bound takes every key with the bound as a prefix
            TString left = prefix;
            if (range.Left) {
                left += *range.Left;
                if (!range.LeftInclusive) {
                    auto successor = KeyPrefixSuccessor(left);
                    if (!successor) {
                        continue;
                    }
                    left = std::move(*successor);
                }
            } else if (last.Nullable) {
                // The nulls of the column order first and a comparison excludes them
                TString null = prefix;
                AppendPresortKey(null, NUdf::EDataSlot::Bool, true, NUdf::TUnboxedValuePod());
                left = *KeyPrefixSuccessor(null);
            }

            TMaybe<TString> right;
            if (range.Right) {
                auto key = prefix + *range.Right;
                right = range.RightInclusive ? KeyPrefixSuccessor(key) : TMaybe<TString>(std::move(key));
            } else if (!prefix.empty()) {
                right = KeyPrefixSuccessor(prefix);
            }

            rows += rangeRows(left, right);
        }
    }
    return rows;
}

template <typename T>
NUdf::TUnboxedValuePod NumberValue(TStringBuf literal) {
    T value;
    return TryFromString<T>(literal, value) ? NUdf::TUnboxedValuePod(value) : NUdf::TUnboxedValuePod();
}

// A date or time literal may hold the stored number instead of the text form ValueFromString parses
NUdf::TUnboxedValuePod TimeValueFromNumber(NUdf::EDataSlot slot, TStringBuf literal) {
    switch (slot) {
        case NUdf::EDataSlot::Date:
            return NumberValue<ui16>(literal);
        case NUdf::EDataSlot::Datetime:
            return NumberValue<ui32>(literal);
        case NUdf::EDataSlot::Timestamp:
            return NumberValue<ui64>(literal);
        case NUdf::EDataSlot::Date32:
            return NumberValue<i32>(literal);
        case NUdf::EDataSlot::Interval:
        case NUdf::EDataSlot::Datetime64:
        case NUdf::EDataSlot::Timestamp64:
        case NUdf::EDataSlot::Interval64:
            return NumberValue<i64>(literal);
        default:
            return NUdf::TUnboxedValuePod();
    }
}

// False for a type without a presort encoding or a literal out of the column's domain. String values longer than the
// embedded size need a TScopedAlloc.
bool AppendLiteralKey(TString& key, const TKeyPrefixFilter::TPart& part, TStringBuf literal, bool nullable) {
    if (part.DecimalParams) {
        const auto [precision, scale] = *part.DecimalParams;
        const auto value = NYql::NDecimal::FromString(literal, precision, scale);
        if (!NYql::NDecimal::IsNormal(value, precision)) {
            return false;
        }
        AppendPresortKey(key, NUdf::EDataSlot::Decimal, nullable, NUdf::TUnboxedValuePod(value));
        return true;
    }

    const auto slot = NUdf::FindDataSlot(part.ColumnType);
    if (!slot || *slot == NUdf::EDataSlot::Yson || *slot == NUdf::EDataSlot::Json
        || *slot == NUdf::EDataSlot::JsonDocument || *slot == NUdf::EDataSlot::Decimal) {
        return false;
    }

    NUdf::TUnboxedValue value = TimeValueFromNumber(*slot, literal);
    if (!value) {
        value = NMiniKQL::ValueFromString(*slot, NUdf::TStringRef(literal.data(), literal.size()));
    }
    if (!value) {
        return false;
    }

    AppendPresortKey(key, *slot, nullable, value);
    return true;
}

// Rows of the histogram in the filter's key ranges, each tuple column encoded with the given nullability.
// Nothing when a value cannot be encoded or there are too many ranges.
TMaybe<double> EstimateKeyPrefixFilterRows(
    const NKikimr::TEqHeightHistogram& histogram, const TKeyPrefixFilter& filter, const TVector<bool>& nullable) {
    if (filter.Parts.empty() || nullable.size() < filter.Parts.size()) {
        return Nothing();
    }

    NKikimr::NMiniKQL::TScopedAlloc alloc(__LOCATION__);
    TVector<TKeyColumn> columns;
    for (size_t i = 0; i < filter.Parts.size(); ++i) {
        const auto& part = filter.Parts[i];
        auto& column = columns.emplace_back();
        column.Nullable = nullable[i];
        for (const auto& range : part.Ranges) {
            auto& encoded = column.Ranges.emplace_back();
            encoded.LeftInclusive = range.LeftInclusive;
            encoded.RightInclusive = range.RightInclusive;
            if (range.LeftBound && !AppendLiteralKey(encoded.Left.ConstructInPlace(), part, *range.LeftBound, nullable[i])) {
                return Nothing();
            }
            if (range.RightBound && !AppendLiteralKey(encoded.Right.ConstructInPlace(), part, *range.RightBound, nullable[i])) {
                return Nothing();
            }
        }
    }
    return EstimatePrefixRanges(histogram, columns, filter.LastColumnShare);
}

// The match as a filter with its estimated selectivity; Nothing when the histogram cannot estimate it
TMaybe<TKeyPrefixFilter> MakeKeyPrefixFilter(const TKeyPrefixMatch& match, double lastColumnShare) {
    TKeyPrefixFilter filter{.LastColumnShare = lastColumnShare};
    TVector<bool> nullable;

    for (const auto* part : match.Prefix) {
        auto& added = filter.Parts.emplace_back();
        added.ColumnType = part->ColumnType;
        added.DecimalParams = part->DecimalParams;

        for (const auto& range : part->Ranges) {
            added.Ranges.push_back({.LeftBound = range.LeftBound, .LeftInclusive = range.LeftInclusive,
                                    .RightBound = range.RightBound, .RightInclusive = range.RightInclusive});
        }
        nullable.push_back(part->Nullable);
    }

    const auto rows = EstimateKeyPrefixFilterRows(*match.Histogram, filter, nullable);
    if (!rows) {
        return Nothing();
    }

    filter.Selectivity = std::min(1.0, *rows / static_cast<double>(match.Histogram->GetTotalCount()));
    return filter;
}

} // anonymous namespace

// Point estimates are reliable only for 64-bit integer layouts: EstimateEqual loads the bucket width as ui64 while
// GetBucketWidth stores sizeof(T) bytes, and for Float / Double it returns the whole bucket count.
bool IsEqWidthHistogramPointEstimateType(const TString& columnType) {
    static const THashSet<TString> supported = {
        "Uint64", "Int64", "Timestamp", "Interval", "Interval64", "Datetime64", "Timestamp64",
    };
    return supported.contains(columnType);
}

double EstimateColumnEquality(const TOptimizerStatistics& left, const TString& leftName,
                              const TOptimizerStatistics& right, const TString& rightName, bool negated) {
    if (left.ColumnStatistics && right.ColumnStatistics) {
        const auto lhs = EqualitySelectivityByDistinctCount(FindColumnStatistics(left, leftName));
        const auto rhs = EqualitySelectivityByDistinctCount(FindColumnStatistics(right, rightName));
        if (lhs && rhs) {
            // With containment of the smaller domain, P(x = y) = 1 / max(NDV).
            const double selectivity = std::min(lhs.GetRef(), rhs.GetRef());
            return negated ? 1.0 - selectivity : selectivity;
        }
    }
    return TWO_COLUMNS_DEFAULT_SELECTIVITY;
}

double TPredicateSelectivityComputer::ComputeInequalitySelectivity(
    const TExprBase& left,
    const TExprBase& right,
    EInequalityPredicateType predicate
) {
    if (IsAttribute(right) && Builder.IsConstantWithParams(left)) {
        return ComputeInequalitySelectivity(right, left, GetOppositePredicateType(predicate));
    }

    if (auto attribute = IsAttribute(left)) {
        // In case both arguments refer to an attribute, return TWO_COLUMNS_DEFAULT_SELECTIVITY
        if (IsAttribute(right)) {
            return TWO_COLUMNS_DEFAULT_SELECTIVITY;
        }

        // In case the right side is a constant that can be extracted, compute the selectivity using statistics
        else if (Builder.IsConstantWithParams(right)) {
            TString attributeName = attribute.GetRef();
            if (!Builder.IsConstant(right)) {
                return DefaultInequalitySelectivity(Stats, attributeName);
            }

            if (!Stats || !Stats->ColumnStatistics) {
                return DefaultInequalitySelectivity(Stats, attributeName);
            }

            if (const auto eqWidthHistogram = FindColumnStatistics(*Stats, attributeName).EqWidthHistogramEstimator) {
                const auto columnType = FindColumnStatistics(*Stats, attributeName).Type;
                TMaybe<ui64> estimation = EstimateInequalityPredicateByHistogram(right, columnType, eqWidthHistogram, predicate);
                if (!estimation.Defined() || !Stats->Nrows) {
                    return DefaultInequalitySelectivity(Stats, attributeName);
                }
                return estimation.GetRef() / std::max(Stats->Nrows, 1e-4);
            }
            return DefaultInequalitySelectivity(Stats, attributeName);
        }
    }

    return 1.0;
}

double TPredicateSelectivityComputer::ComputeEqualitySelectivity(
    const TExprBase& left,
    const TExprBase& right
) {
    if (IsAttribute(right) && Builder.IsConstantWithParams(left)) {
        return ComputeEqualitySelectivity(right, left);
    }

    if (auto attribute = IsAttribute(left)) {
        // In case both arguments refer to an attribute, return TWO_COLUMNS_DEFAULT_SELECTIVITY
        if (IsAttribute(right)) {
            return TWO_COLUMNS_DEFAULT_SELECTIVITY;
        }

        // In case the right side is a constant that can be extracted, compute the selectivity using statistics
        else if (Builder.IsConstantWithParams(right)) {
            TString attributeName = attribute.GetRef();
            if (!Stats || !Stats->ColumnStatistics) {
                return DefaultEqualitySelectivity(Stats, attributeName);
            }

            // A parameter value can't probe the sketch or the histogram, only the distinct count applies.
            const auto& columnStats = FindColumnStatistics(*Stats, attributeName);
            const bool distinctPreserved = PreservesDistinctValues(left);
            // A Decimal sketch holds the column's own values, which only an exact widening cast keeps
            const bool sketchApplies = distinctPreserved || !columnStats.Type.StartsWith("Decimal");
            if (Builder.IsConstant(right)) {
                if (columnStats.CountMinSketch && Stats->Nrows && sketchApplies) {
                    TMaybe<ui32> estimation = EstimateEqualityPredicateBySketch(right, columnStats.Type, columnStats.CountMinSketch);
                    if (estimation.Defined()) {
                        return estimation.GetRef() / std::max(Stats->Nrows, 1e-4);
                    }
                }
                if (const auto selectivity = distinctPreserved ? EqualitySelectivityByHistogram(*Stats, columnStats, right) : Nothing()) {
                    return selectivity.GetRef();
                }
            }
            if (const auto selectivity = distinctPreserved ? EqualitySelectivityByDistinctCount(columnStats) : Nothing()) {
                return selectivity.GetRef();
            }
            return DefaultEqualitySelectivity(Stats, attributeName);
        }
    }

    return 1.0;
}

double TPredicateSelectivityComputer::ComputeComparisonSelectivity(
    const TExprBase& left,
    const TExprBase& right,
    bool containString
) {
    // column is on the left
    if (IsAttribute(left)) {
        // both sides refer to an attribute
        if (IsAttribute(right)) {
            return TWO_COLUMNS_DEFAULT_SELECTIVITY;
        }
        // In case the right side is a constant that can be extracted, compute the selectivity using statistics
        // Currently, we just return 0.5 for LIKE str% and 0.1 for LIKE %str% string predicates
        else if (Builder.IsConstantWithParams(right)) {
            if (containString && Builder.IsConstant(right)) {
                return 0.1;
            }
            return 0.5;
        }
    }

    return 1.0;
}

double TPredicateSelectivityComputer::ReComputeEstimation(const TString& attributeName, const TPredicateRange& mergedRange, bool distinctPreserved) {
    // unbounded range
    if (!mergedRange.LeftBound.Defined() && !mergedRange.RightBound.Defined()) {
        return 1.0;
    }

    if (!Stats || !Stats->ColumnStatistics) {
        return DefaultEqualitySelectivity(Stats, attributeName);
    }

    if (!Stats->Nrows) {
        return DefaultEqualitySelectivity(Stats, attributeName); 
    }

    // point predicate logic
    if (mergedRange.LeftBound.Defined() && mergedRange.RightBound.Defined()
            && mergedRange.LeftBound.GetRef() == mergedRange.RightBound.GetRef()) {

        if (!mergedRange.LeftInclusive || !mergedRange.RightInclusive) {
            return 0.0;
        }

        if (!mergedRange.Left.Defined() || !mergedRange.Right.Defined()) {
            return DefaultEqualitySelectivity(Stats, attributeName);
        }

        const auto& columnStats = FindColumnStatistics(*Stats, attributeName);
        if (columnStats.CountMinSketch && (distinctPreserved || !columnStats.Type.StartsWith("Decimal"))) {
            TMaybe<ui32> estimation = EstimateEqualityPredicateBySketch(
                mergedRange.Left.GetRef(),
                columnStats.Type,
                columnStats.CountMinSketch
            );
            if (estimation.Defined()) {
                return (double) estimation.GetRef() / std::max(Stats->Nrows, 1e-4);
            }
        }
        if (distinctPreserved) {
            if (const auto selectivity = EqualitySelectivityByHistogram(*Stats, columnStats, mergedRange.Left.GetRef())) {
                return selectivity.GetRef();
            }
            if (const auto selectivity = EqualitySelectivityByDistinctCount(columnStats)) {
                return selectivity.GetRef();
            }
        }

        return DefaultEqualitySelectivity(Stats, attributeName);
    }

    // range predicate logic
    if (mergedRange.LeftBound.Defined() && mergedRange.RightBound.Defined()) {

        if (!mergedRange.Left.Defined() || !mergedRange.Right.Defined()) {
            return DefaultInequalitySelectivity(Stats, attributeName);
        }

        EInequalityPredicateType leftInequalitySign = EInequalityPredicateType::Greater;
        if (mergedRange.LeftInclusive) {
            leftInequalitySign = EInequalityPredicateType::GreaterOrEqual;
        }

        EInequalityPredicateType rightInequalitySign = EInequalityPredicateType::Less;
        if (mergedRange.RightInclusive) {
            rightInequalitySign = EInequalityPredicateType::LessOrEqual;
        }

        if (const auto eqWidthHistogram = FindColumnStatistics(*Stats, attributeName).EqWidthHistogramEstimator) {
            const auto columnType = FindColumnStatistics(*Stats, attributeName).Type;
            TMaybe<ui64> estimation = EstimateRangePredicateByHistogram(
                mergedRange.Left.GetRef(),
                mergedRange.Right.GetRef(),
                columnType,
                eqWidthHistogram,
                leftInequalitySign,
                rightInequalitySign
            );

            if (!estimation.Defined()) {
                return DefaultInequalitySelectivity(Stats, attributeName);
            }
            return (double) estimation.GetRef() / std::max(Stats->Nrows, 1e-4);
        }

        return DefaultInequalitySelectivity(Stats, attributeName);
    }

    // inequality predicate logic
    if (!mergedRange.Left.Defined() && !mergedRange.Right.Defined()) {
        return DefaultInequalitySelectivity(Stats, attributeName);
    }

    TMaybe<TExprBase> nodePtr;
    EInequalityPredicateType inequalitySign;
    if (mergedRange.Left.Defined()) {
        nodePtr = mergedRange.Left.GetRef();
        inequalitySign = EInequalityPredicateType::Greater;
        if (mergedRange.LeftInclusive) {
            inequalitySign = EInequalityPredicateType::GreaterOrEqual;
        }
    } else if (mergedRange.Right.Defined()) {
        nodePtr = mergedRange.Right.GetRef();
        inequalitySign = EInequalityPredicateType::Less;
        if (mergedRange.RightInclusive) {
            inequalitySign = EInequalityPredicateType::LessOrEqual;
        }
    }

    if (const auto eqWidthHistogram = FindColumnStatistics(*Stats, attributeName).EqWidthHistogramEstimator) {
        const auto columnType = FindColumnStatistics(*Stats, attributeName).Type;
        TMaybe<ui64> estimation = EstimateInequalityPredicateByHistogram(
            nodePtr.GetRef(),
            columnType,
            eqWidthHistogram,
            inequalitySign
        );

        if (!estimation.Defined()) {
            return DefaultInequalitySelectivity(Stats, attributeName);
        }
        return (double) estimation.GetRef() / std::max(Stats->Nrows, 1e-4);
    }

    return DefaultInequalitySelectivity(Stats, attributeName);
}

double TPredicateSelectivityComputer::ComputeLeafSelectivity(const TTreeNode& leaf) {
    switch (leaf.Kind) {
        case EPredicateKind::Comparison:
            if (leaf.Sign == EInequalityPredicateType::Equal) {
                return ComputeEqualitySelectivity(leaf.Left.GetRef(), leaf.Right.GetRef());
            }
            return ComputeInequalitySelectivity(leaf.Left.GetRef(), leaf.Right.GetRef(), leaf.Sign);

        case EPredicateKind::MergedRanges: {
            // without statistics, or on a table of at most one row, a point defaults to 1.0 and its complement would be 0
            if (const auto excluded = Stats && Stats->Nrows > 1 ? ExcludedPoints(leaf.Ranges) : Nothing()) {
                double pointsSelectivity = 0.0;
                for (const auto& point : *excluded) {
                    pointsSelectivity += ReComputeEstimation(leaf.Attribute, point, leaf.DistinctPreserved);
                }
                return std::max(0.0, 1.0 - pointsSelectivity);
            }
            // a range unbounded on both sides covers the domain and estimates to 1.0
            double selectivity = 0.0;
            for (const auto& range : leaf.Ranges) {
                selectivity += ReComputeEstimation(leaf.Attribute, range, leaf.DistinctPreserved);
            }
            return std::min(1.0, selectivity);
        }

        case EPredicateKind::StringMatch: {
            const double selectivity = ComputeComparisonSelectivity(leaf.Left.GetRef(), leaf.Right.GetRef(), leaf.ContainString);
            return leaf.UnderNot ? 1.0 - selectivity : selectivity;
        }

        case EPredicateKind::TwoColumns: {
            const auto left = leaf.Left ? IsAttribute(leaf.Left.GetRef()) : Nothing();
            const auto right = leaf.Right ? IsAttribute(leaf.Right.GetRef()) : Nothing();
            if (leaf.Sign == EInequalityPredicateType::Equal && left && right && Stats
                    && PreservesDistinctValues(leaf.Left.GetRef()) && PreservesDistinctValues(leaf.Right.GetRef())) {
                return EstimateColumnEquality(*Stats, left.GetRef(), *Stats, right.GetRef(), leaf.UnderNot);
            }
            return TWO_COLUMNS_DEFAULT_SELECTIVITY;
        }
        case EPredicateKind::ParameterSet: {
            // without a distinct count 10 x 0.1 already covers the domain; the list's coverage of a small domain is
            // unknown, so NOT IN keeps every row rather than collapsing to 0
            if (!leaf.UnderNot && leaf.DistinctPreserved && Stats && Stats->ColumnStatistics) {
                if (const auto selectivity = EqualitySelectivityByDistinctCount(FindColumnStatistics(*Stats, leaf.Attribute))) {
                    return std::min(1.0, PARAMETER_LIST_DEFAULT_SIZE * selectivity.GetRef());
                }
            }
            return 1.0;
        }
        case EPredicateKind::Regex:
            return leaf.UnderNot ? 1.0 - 0.5 : 0.5;
        case EPredicateKind::BoolLiteral:
            return leaf.BoolValue ? 1.0 : 0.0;
        case EPredicateKind::NonAttribute: // EmptyAttr
        case EPredicateKind::NonConstant: // ConstantExprWithParams
        case EPredicateKind::NullCheck:
        case EPredicateKind::Unknown:
            return 1.0;
        case EPredicateKind::Parameter: { // EmptyConstantExpr
            if (!Stats) {
                return 1.0;
            }
            double selectivity = 0.0;
            if (leaf.Sign != EInequalityPredicateType::Equal) {
                selectivity = DefaultInequalitySelectivity(Stats, leaf.Attribute);
            } else if (const auto byDistinct = Stats->ColumnStatistics && leaf.DistinctPreserved
                    ? EqualitySelectivityByDistinctCount(FindColumnStatistics(*Stats, leaf.Attribute)) : Nothing()) {
                selectivity = byDistinct.GetRef();
            } else {
                selectivity = DefaultEqualitySelectivity(Stats, leaf.Attribute);
            }
            return leaf.UnderNot ? 1.0 - selectivity : selectivity;
        }
    }
    return 1.0;
}

TMaybe<double> TPredicateSelectivityComputer::ComputeTupleSelectivity(const TTreeNode& andNode, THashSet<const TTreeNode*>& covered) {
    if (!Stats) {
        return Nothing();
    }

    THashMap<TString, TKeyPartConstraint> byColumn;
    const auto match = FindKeyPrefix(*Stats, andNode.Children, byColumn);
    if (!match) {
        return Nothing();
    }

    // Inside a point prefix the histogram does not tell how the last column spreads, its own statistics do
    auto filter = MakeKeyPrefixFilter(*match, ComputeSelectivity(match->Prefix.back()->Child));
    if (!filter) {
        return Nothing();
    }

    for (const auto* part : match->Prefix) {
        covered.insert(part->Child.get());
    }
    return filter->Selectivity;
}

double TPredicateSelectivityComputer::ComputeSelectivity(const std::shared_ptr<TTreeNode>& node) {
    if (!node) { // it is empty tree, i.e. no selection predicates
        return 1.0;
    }

    if (node->Operator == ELogicalOperator::Leaf) {
        return ComputeLeafSelectivity(*node);
    }

    if (node->Operator == ELogicalOperator::And) {
        // Correlated conjuncts over a tuple histogram's leading columns are estimated together, the rest independently
        THashSet<const TTreeNode*> covered;
        double resSelectivity = ComputeTupleSelectivity(*node, covered).GetOrElse(1.0);
        for (const auto& child : node->Children) {
            if (!covered.contains(child.get())) {
                resSelectivity *= ComputeSelectivity(child);
            }
        }
        // cap at 1.0 to stop error propagation
        return std::min(1.0, resSelectivity);
    }

    // processing Or nodes
    double resSelectivity = 0.0;
    size_t unknownChildren = 0;
    for (const auto& child : node->Children) {
        if (!child || (child->Operator == ELogicalOperator::Leaf && child->Kind == EPredicateKind::Unknown)) {
            ++unknownChildren;
            continue;
        }
        resSelectivity += ComputeSelectivity(child);
    }
    if (unknownChildren > 0 && unknownChildren == node->Children.size()) {
        return 1.0;
    }
    // cap at 1.0 to stop error propagation
    return std::min(1.0, resSelectivity);
}

double TPredicateSelectivityComputer::Compute(const NNodes::TExprBase& input) {
    std::shared_ptr<TTreeNode> rootNode = Builder.Build(input);
    if (!rootNode) {
        return 1.0;
    }
    YQL_CLOG(TRACE, CoreDq) << "\nPredicate tree:\n" << rootNode->ToString();

    TSet<TString> tableAliases;
    CollectTableAliases(rootNode, tableAliases);

    if (tableAliases.size() == 0) {
        YQL_CLOG(TRACE, CoreDq) << "No table aliases in computing selectivity.";
    } else if (tableAliases.size() != 1) {
        YQL_CLOG(TRACE, CoreDq) << "Multiple table aliases in computing selectivity.";
    }

    const std::shared_ptr<TTreeNode> normalizedNode = TPredicateTreeBuilder::Normalize(rootNode);
    YQL_CLOG(TRACE, CoreDq) << "\nNormalized tree:\n" << normalizedNode->ToString();

    return std::min(1.0, ComputeSelectivity(normalizedNode));
}

} // namespace NKikimr::NKqp
