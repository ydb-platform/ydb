#include "query_helpers.h"
#include "query.h"
#include "ast.h"
#include "helpers.h"
#include "key_trie.h"
#include "expr_builder_base.h"
#include "query_preparer.h"

#include <yt/yt/client/table_client/comparator.h>
#include <yt/yt/client/table_client/name_table.h>
#include <yt/yt/client/table_client/schema.h>
#include <yt/yt/client/table_client/unversioned_row.h>

#include <yt/yt/client/tablet_client/public.h>

#include <library/cpp/int128/int128.h>

namespace NYT::NQueryClient {

using namespace NTableClient;

using ::ToString;

////////////////////////////////////////////////////////////////////////////////

bool IsTrue(TConstExpressionPtr expr)
{
    if (auto literalExpr = expr->As<TLiteralExpression>()) {
        TValue value = literalExpr->Value;
        if (value.Type == EValueType::Boolean) {
            return value.Data.Boolean;
        }
    }
    return false;
}

TConstExpressionPtr MakeAndExpression(TConstExpressionPtr lhs, TConstExpressionPtr rhs)
{
    if (!lhs) {
        return rhs;
    } else if (!rhs) {
        return lhs;
    }

    if (auto literalExpr = lhs->As<TLiteralExpression>()) {
        TValue value = literalExpr->Value;
        if (value.Type == EValueType::Boolean) {
            return value.Data.Boolean ? rhs : lhs;
        }
    }

    if (auto literalExpr = rhs->As<TLiteralExpression>()) {
        TValue value = literalExpr->Value;
        if (value.Type == EValueType::Boolean) {
            return value.Data.Boolean ? lhs : rhs;
        }
    }

    return New<TBinaryOpExpression>(
        EValueType::Boolean,
        EBinaryOp::And,
        lhs,
        rhs);
}

TConstExpressionPtr MakeOrExpression(TConstExpressionPtr lhs, TConstExpressionPtr rhs)
{
    if (auto literalExpr = lhs->As<TLiteralExpression>()) {
        TValue value = literalExpr->Value;
        if (value.Type == EValueType::Boolean) {
            return value.Data.Boolean ? lhs : rhs;
        }
    }

    if (auto literalExpr = rhs->As<TLiteralExpression>()) {
        TValue value = literalExpr->Value;
        if (value.Type == EValueType::Boolean) {
            return value.Data.Boolean ? rhs : lhs;
        }
    }

    return New<TBinaryOpExpression>(
        EValueType::Boolean,
        EBinaryOp::Or,
        lhs,
        rhs);
}

namespace {

int CompareRow(TRow lhs, TRow rhs, const std::vector<size_t>& mapping)
{
    for (auto index : mapping) {
        int result = CompareRowValuesCheckingNaN(lhs.Begin()[index], rhs.Begin()[index]);

        if (result != 0) {
            return result;
        }
    }
    return 0;
}

void SortRows(
    std::vector<TRow>::iterator begin,
    std::vector<TRow>::iterator end,
    const std::vector<size_t>& mapping)
{
    std::sort(begin, end, [&] (TRow lhs, TRow rhs) {
        return CompareRow(lhs, rhs, mapping) < 0;
    });
}

void SortRows(
    std::vector<std::pair<TRow, size_t>>::iterator begin,
    std::vector<std::pair<TRow, size_t>>::iterator end,
    const std::vector<size_t>& mapping)
{
    std::sort(begin, end, [&] (const std::pair<TRow, size_t>& lhs, const std::pair<TRow, size_t>& rhs) {
        return CompareRow(lhs.first, rhs.first, mapping) < 0;
    });
}

} // namespace

TConstExpressionPtr EliminateInExpression(
    TRange<TRow> lookupKeys,
    const TInExpression* inExpr,
    const TKeyColumns& keyColumns,
    size_t keyPrefixSize,
    const std::vector<std::pair<TBound, TBound>>* bounds)
{
    static auto trueLiteral = New<TLiteralExpression>(
        EValueType::Boolean,
        MakeUnversionedBooleanValue(true));
    static auto falseLiteral = New<TLiteralExpression>(
        EValueType::Boolean,
        MakeUnversionedBooleanValue(false));

    std::vector<size_t> valueMapping;
    std::vector<size_t> keyMapping;
    std::optional<size_t> rangeArgIndex;

    bool allArgsAreKey = true;
    for (size_t argumentIndex = 0; argumentIndex < inExpr->Arguments.size(); ++argumentIndex) {
        const auto& argument = inExpr->Arguments[argumentIndex];
        auto referenceExpr = argument->As<TReferenceExpression>();
        int keyIndex = referenceExpr
            ? ColumnNameToKeyPartIndex(keyColumns, referenceExpr->ColumnName)
            : -1;
        if (keyIndex == -1 || keyIndex >= static_cast<int>(keyPrefixSize)) {
            allArgsAreKey = false;
        } else {
            valueMapping.push_back(argumentIndex);
            keyMapping.push_back(keyIndex);
        }

        if (bounds && keyIndex == static_cast<int>(keyPrefixSize)) {
            rangeArgIndex = argumentIndex;
        }
    }

    auto compareKeyAndValue = [&] (TRow lhs, TRow rhs) {
        for (int index = 0; index < std::ssize(valueMapping); ++index) {
            int result = CompareRowValues(lhs.Begin()[keyMapping[index]], rhs.Begin()[valueMapping[index]]);

            if (result != 0) {
                return result;
            }
        }
        return 0;
    };

    std::vector<TRow> sortedValues(inExpr->Values.Begin(), inExpr->Values.End());
    if (!allArgsAreKey) {
        SortRows(sortedValues.begin(), sortedValues.end(), valueMapping);
    }

    std::vector<std::pair<TRow, size_t>> sortedKeys(lookupKeys.Size());
    for (size_t index = 0; index < lookupKeys.Size(); ++index) {
        sortedKeys[index] = std::pair(lookupKeys[index], index);
    }
    SortRows(sortedKeys.begin(), sortedKeys.end(), keyMapping);

    std::vector<TRow> filteredValues;
    bool hasExtraLookupKeys = false;
    size_t keyIndex = 0;
    size_t tupleIndex = 0;
    while (keyIndex < sortedKeys.size() && tupleIndex < sortedValues.size()) {
        auto currentKey = sortedKeys[keyIndex];
        auto currentValue = sortedValues[tupleIndex];

        int result = compareKeyAndValue(currentKey.first, currentValue);
        if (result == 0) {
            auto keyIndexBegin = keyIndex;
            do {
                ++keyIndex;
            } while (keyIndex < sortedKeys.size()
                && CompareRow(currentKey.first, sortedKeys[keyIndex].first, keyMapping) == 0);

            // from keyIndexBegin to keyIndex
            std::vector<TBound> unitedBounds;
            if (bounds) {
                std::vector<std::vector<TBound>> allBounds;
                for (size_t index = keyIndexBegin; index < keyIndex; ++index) {
                    auto lowerAndUpper = (*bounds)[sortedKeys[index].second];

                    allBounds.push_back(std::vector<TBound>{lowerAndUpper.first, lowerAndUpper.second});
                }

                UniteBounds(&allBounds);

                YT_VERIFY(!allBounds.empty());
                unitedBounds = std::move(allBounds.front());
            }

            do {
                if (!rangeArgIndex || Covers(unitedBounds, sortedValues[tupleIndex][*rangeArgIndex])) {
                    filteredValues.push_back(sortedValues[tupleIndex]);
                }
                ++tupleIndex;
            } while (tupleIndex < sortedValues.size() &&
                CompareRow(currentValue, sortedValues[tupleIndex], valueMapping) == 0);
        } else if (result < 0) {
            hasExtraLookupKeys = true;
            ++keyIndex;
        } else {
            ++tupleIndex;
        }
    }

    if (keyIndex != sortedKeys.size()) {
        hasExtraLookupKeys = true;
    }

    if (!hasExtraLookupKeys && allArgsAreKey) {
        return trueLiteral;
    } else {
        if (filteredValues.empty()) {
            return falseLiteral;
        } else {
            std::sort(filteredValues.begin(), filteredValues.end());
            return New<TInExpression>(
                inExpr->Arguments,
                MakeSharedRange(std::move(filteredValues), inExpr->Values));
        }
    }
}

TConstExpressionPtr EliminatePredicate(
    TRange<TRowRange> keyRanges,
    TConstExpressionPtr expr,
    const TKeyColumns& keyColumns)
{
    auto trueLiteral = New<TLiteralExpression>(
        EValueType::Boolean,
        MakeUnversionedBooleanValue(true));
    auto falseLiteral = New<TLiteralExpression>(
        EValueType::Boolean,
        MakeUnversionedBooleanValue(false));

    int minCommonPrefixSize = std::numeric_limits<int>::max();
    for (const auto& keyRange : keyRanges) {
        int commonPrefixSize = 0;
        while (commonPrefixSize < static_cast<int>(keyRange.first.GetCount())
            && commonPrefixSize + 1 < static_cast<int>(keyRange.second.GetCount())
            && keyRange.first[commonPrefixSize] == keyRange.second[commonPrefixSize])
        {
            commonPrefixSize++;
        }
        minCommonPrefixSize = std::min(minCommonPrefixSize, commonPrefixSize);
    }

    auto getBounds = [] (const TRowRange& keyRange, size_t keyPartIndex) -> std::pair<TBound, TBound> {
        auto lower = keyPartIndex < keyRange.first.GetCount()
            ? TBound(keyRange.first[keyPartIndex], /*included*/ true)
            : TBound(MakeUnversionedSentinelValue(EValueType::Min), /*included*/ false);

        YT_VERIFY(keyPartIndex < keyRange.second.GetCount());
        auto upper = TBound(keyRange.second[keyPartIndex], keyPartIndex + 1 < keyRange.second.GetCount());

        return std::pair(lower, upper);
    };

    // Is it a good idea? Heavy, not always useful calculation.
    std::vector<std::vector<TBound>> unitedBoundsByColumn(minCommonPrefixSize + 1);
    for (int keyPartIndex = 0; keyPartIndex <= minCommonPrefixSize; ++keyPartIndex) {
        std::vector<std::vector<TBound>> allBounds;
        for (const auto& keyRange : keyRanges) {
            auto bounds = getBounds(keyRange, keyPartIndex);
            allBounds.push_back(std::vector<TBound>{bounds.first, bounds.second});
        }

        UniteBounds(&allBounds);
        YT_VERIFY(!allBounds.empty());
        unitedBoundsByColumn[keyPartIndex] = std::move(allBounds.front());
    }

    std::function<TConstExpressionPtr(TConstExpressionPtr expr)> refinePredicate =
        [&] (TConstExpressionPtr expr)->TConstExpressionPtr
    {
        if (auto binaryOpExpr = expr->As<TBinaryOpExpression>()) {
            auto opcode = binaryOpExpr->Opcode;
            auto lhsExpr = binaryOpExpr->Lhs;
            auto rhsExpr = binaryOpExpr->Rhs;

            if (opcode == EBinaryOp::And) {
                return MakeAndExpression( // eliminate constants
                    refinePredicate(lhsExpr),
                    refinePredicate(rhsExpr));
            } else if (opcode == EBinaryOp::Or) {
                return MakeOrExpression(
                    refinePredicate(lhsExpr),
                    refinePredicate(rhsExpr));
            } else {
                if (rhsExpr->As<TReferenceExpression>()) {
                    // Ensure that references are on the left.
                    std::swap(lhsExpr, rhsExpr);
                    opcode = GetReversedBinaryOpcode(opcode);
                }

                auto referenceExpr = lhsExpr->As<TReferenceExpression>();
                auto constantExpr = rhsExpr->As<TLiteralExpression>();

                if (referenceExpr && constantExpr) {
                    int keyPartIndex = ColumnNameToKeyPartIndex(keyColumns, referenceExpr->ColumnName);
                    if (keyPartIndex >= 0 && keyPartIndex <= minCommonPrefixSize) {
                        auto value = TValue(constantExpr->Value);

                        std::vector<TBound> bounds;

                        switch (opcode) {
                            case EBinaryOp::Equal:
                                bounds.emplace_back(value, /*included*/ true);
                                bounds.emplace_back(value, /*included*/ true);
                                break;

                            case EBinaryOp::NotEqual:
                                bounds.emplace_back(MakeUnversionedSentinelValue(EValueType::Min), /*included*/ true);
                                bounds.emplace_back(value, /*included*/ false);
                                bounds.emplace_back(value, /*included*/ false);
                                bounds.emplace_back(MakeUnversionedSentinelValue(EValueType::Max), /*included*/ true);
                                break;

                            case EBinaryOp::Less:
                                bounds.emplace_back(MakeUnversionedSentinelValue(EValueType::Min), /*included*/ true);
                                bounds.emplace_back(value, /*included*/ false);
                                break;

                            case EBinaryOp::LessOrEqual:
                                bounds.emplace_back(MakeUnversionedSentinelValue(EValueType::Min), /*included*/ true);
                                bounds.emplace_back(value, /*included*/ true);
                                break;

                            case EBinaryOp::Greater:
                                bounds.emplace_back(value, /*included*/ false);
                                bounds.emplace_back(MakeUnversionedSentinelValue(EValueType::Max), /*included*/ true);
                                break;

                            case EBinaryOp::GreaterOrEqual:
                                bounds.emplace_back(value, /*included*/ true);
                                bounds.emplace_back(MakeUnversionedSentinelValue(EValueType::Max), /*included*/ true);
                                break;

                            default:
                                break;
                        }

                        if (!bounds.empty()) {
                            auto resultBounds = IntersectBounds(bounds, unitedBoundsByColumn[keyPartIndex]);

                            if (resultBounds.empty()) {
                                return falseLiteral;
                            } else if (resultBounds == unitedBoundsByColumn[keyPartIndex]) {
                                return trueLiteral;
                            }
                        }
                    }
                }
            }
        } else if (auto inExpr = expr->As<TInExpression>()) {
            std::vector<TRow> lookupKeys;
            std::vector<std::pair<TBound, TBound>> bounds;
            for (const auto& keyRange : keyRanges) {
                lookupKeys.push_back(keyRange.first);
                bounds.push_back(getBounds(keyRange, minCommonPrefixSize));
            }

            return EliminateInExpression(TRange(lookupKeys), inExpr, keyColumns, minCommonPrefixSize, &bounds);
        }

        return expr;
    };

    return refinePredicate(expr);
}

TConstExpressionPtr EliminatePredicate(
    TRange<TRow> lookupKeys,
    TConstExpressionPtr expr,
    const TKeyColumns& keyColumns)
{
    std::function<TConstExpressionPtr(TConstExpressionPtr expr)> refinePredicate =
        [&] (TConstExpressionPtr expr)->TConstExpressionPtr
    {
        if (auto binaryOpExpr = expr->As<TBinaryOpExpression>()) {
            auto opcode = binaryOpExpr->Opcode;
            auto lhsExpr = binaryOpExpr->Lhs;
            auto rhsExpr = binaryOpExpr->Rhs;

            // Eliminate constants.
            if (opcode == EBinaryOp::And) {
                return MakeAndExpression(
                    refinePredicate(lhsExpr),
                    refinePredicate(rhsExpr));
            } else if (opcode == EBinaryOp::Or) {
                return MakeOrExpression(
                    refinePredicate(lhsExpr),
                    refinePredicate(rhsExpr));
            }
        } else if (auto inExpr = expr->As<TInExpression>()) {
            return EliminateInExpression(lookupKeys, inExpr, keyColumns, keyColumns.size(), /*bounds*/ nullptr);
        }

        return expr;
    };

    return refinePredicate(expr);
}

TKeyRange Unite(const TKeyRange& first, const TKeyRange& second)
{
    const auto& lower = ChooseMinKey(first.first, second.first);
    const auto& upper = ChooseMaxKey(first.second, second.second);
    return std::pair(lower, upper);
}

TRowRange Unite(const TRowRange& first, const TRowRange& second)
{
    const auto& lower = std::min(first.first, second.first);
    const auto& upper = std::max(first.second, second.second);
    return std::pair(lower, upper);
}

TKeyRange Intersect(const TKeyRange& first, const TKeyRange& second)
{
    const auto* leftmost = &first;
    const auto* rightmost = &second;

    if (leftmost->first > rightmost->first) {
        std::swap(leftmost, rightmost);
    }

    if (rightmost->first > leftmost->second) {
        // Empty intersection.
        return std::pair(rightmost->first, rightmost->first);
    }

    if (rightmost->second > leftmost->second) {
        return std::pair(rightmost->first, leftmost->second);
    } else {
        return std::pair(rightmost->first, rightmost->second);
    }
}

TRowRange Intersect(const TRowRange& first, const TRowRange& second)
{
    const auto* leftmost = &first;
    const auto* rightmost = &second;

    if (leftmost->first > rightmost->first) {
        std::swap(leftmost, rightmost);
    }

    if (rightmost->first > leftmost->second) {
        // Empty intersection.
        return std::pair(rightmost->first, rightmost->first);
    }

    if (rightmost->second > leftmost->second) {
        return std::pair(rightmost->first, leftmost->second);
    } else {
        return std::pair(rightmost->first, rightmost->second);
    }
}

bool IsEmpty(const TKeyRange& keyRange)
{
    return keyRange.first >= keyRange.second;
}

bool IsEmpty(const TRowRange& keyRange)
{
    return keyRange.first >= keyRange.second;
}

bool AreAllReferencesInSchema(TConstExpressionPtr expr, const TTableSchema& tableSchema)
{
    if (auto referenceExpr = expr->As<TReferenceExpression>()) {
        return tableSchema.FindColumn(referenceExpr->ColumnName);
    } else if (expr->As<TLiteralExpression>()) {
        return true;
    } else if (auto binaryOpExpr = expr->As<TBinaryOpExpression>()) {
        return AreAllReferencesInSchema(binaryOpExpr->Lhs, tableSchema) && AreAllReferencesInSchema(binaryOpExpr->Rhs, tableSchema);
    } else if (auto unaryOpExpr = expr->As<TUnaryOpExpression>()) {
        return AreAllReferencesInSchema(unaryOpExpr->Operand, tableSchema);
    } else if (auto functionExpr = expr->As<TFunctionExpression>()) {
        bool result = true;
        for (const auto& argument : functionExpr->Arguments) {
            result = result && AreAllReferencesInSchema(argument, tableSchema);
        }
        return result;
    } else if (auto inExpr = expr->As<TInExpression>()) {
        bool result = true;
        for (const auto& argument : inExpr->Arguments) {
            result = result && AreAllReferencesInSchema(argument, tableSchema);
        }
        return result;
    }

    return false;
}

void CollectOperands(std::vector<TConstExpressionPtr>* operands, TConstExpressionPtr expr)
{
    if (!expr) {
        return;
    }

    if (auto binaryOpExpr = expr->As<TBinaryOpExpression>()) {
        auto opcode = binaryOpExpr->Opcode;
        if (opcode == EBinaryOp::And) {
            CollectOperands(operands, binaryOpExpr->Lhs);
            CollectOperands(operands, binaryOpExpr->Rhs);
        } else {
            operands->push_back(expr);
        }
    } else {
        operands->push_back(expr);
    }
}

TConstExpressionPtr BuildBalancedConjunction(TRange<TConstExpressionPtr> predicates)
{
    if (predicates.empty()) {
        return New<TLiteralExpression>(
            EValueType::Boolean,
            MakeUnversionedBooleanValue(true));
    }
    if (predicates.size() == 1) {
        return predicates[0];
    }
    auto middle = predicates.begin() + predicates.size() / 2;
    return MakeAndExpression(
        BuildBalancedConjunction(TRange<TConstExpressionPtr>{predicates.begin(), middle}),
        BuildBalancedConjunction(TRange<TConstExpressionPtr>{middle, predicates.end()}));

}

std::pair<TConstExpressionPtr, TConstExpressionPtr> SplitPredicateByColumnSubset(
    TConstExpressionPtr root,
    const TTableSchema& tableSchema)
{
    // Collect AND operands.
    std::vector<TConstExpressionPtr> operands;
    CollectOperands(&operands, root);

    auto remainingBegin = std::stable_partition(
        operands.begin(),
        operands.end(),
        [&] (const TConstExpressionPtr& expr) {
            return AreAllReferencesInSchema(expr, tableSchema);
        });

    auto operandsRange = TRange<TConstExpressionPtr>(operands);
    auto middle = static_cast<size_t>(remainingBegin - operands.begin());
    auto projected = BuildBalancedConjunction(operandsRange.Slice(0, middle));
    auto remaining = BuildBalancedConjunction(operandsRange.Slice(middle, operandsRange.Size()));

    return std::pair(projected, remaining);
}

// Wrapper around CompareRowValues that checks that its arguments are not nan.
int CompareRowValuesCheckingNaN(const TUnversionedValue& lhs, const TUnversionedValue& rhs)
{
    if (lhs.Type == rhs.Type && lhs.Type == EValueType::Double &&
        (std::isnan(lhs.Data.Double) || std::isnan(rhs.Data.Double)))
    {
        THROW_ERROR_EXCEPTION(NTableClient::EErrorCode::InvalidDoubleValue, "NaN value is not comparable");
    }
    return CompareRowValues(lhs, rhs);
}

ui64 GetEvaluatedColumnModulo(const TConstExpressionPtr& expr)
{
    ui64 moduloExpansion = 1;
    auto binaryExpr = expr->As<TBinaryOpExpression>();

    if (binaryExpr && binaryExpr->Opcode == EBinaryOp::Modulo) {
        if (auto literalExpr = binaryExpr->Rhs->As<TLiteralExpression>()) {
            TUnversionedValue value = literalExpr->Value;
            switch (value.Type) {
                case EValueType::Int64:
                    moduloExpansion *= value.Data.Int64 * 2;
                    break;

                case EValueType::Uint64:
                    moduloExpansion *= value.Data.Uint64 + 1;
                    break;

                default:
                    break;
            }
        }
    }

    return moduloExpansion;
}

bool ShouldPrefetchJoinSource(
    const TConstQueryPtr& query,
    const TJoinClause& joinClause,
    size_t minKeyWidth)
{
    if (query->ScanOrder == EScanOrder::Ordered) {
        return false;
    }

    bool inferredRangesCompletelyDefineRhsRanges =
        (joinClause.CommonKeyPrefix >= minKeyWidth) && (minKeyWidth > 0);

    if (!inferredRangesCompletelyDefineRhsRanges) {
        return false;
    }

    auto definedKeyColumns = query->GetRenamedSchema()->Columns();
    definedKeyColumns.resize(minKeyWidth);

    auto lhsTableWhereClause = SplitPredicateByColumnSubset(
        query->WhereClause,
        *query->GetRenamedSchema()).first;
    bool lhsQueryCanBeSelective = SplitPredicateByColumnSubset(
        lhsTableWhereClause,
        TTableSchema(definedKeyColumns))
        .second->As<TLiteralExpression>() == nullptr;

    return !lhsQueryCanBeSelective;
}

////////////////////////////////////////////////////////////////////////////////

namespace {

std::pair<i128, i128> GetUniformReshardColumnBounds(const TColumnSchema& column)
{
    auto type = column.CastToV1Type();
    bool isSigned = IsIntegralTypeSigned(type);
    i128 size = static_cast<i128>(1) << GetIntegralTypeBitWidth(type);
    i128 lower = isSigned ? -size / 2 : 0;
    i128 upper = lower + size - 1;

    if (column.Expression()) {
        auto parsed = ParseSource(*column.Expression(), EParseMode::Expression);
        auto* binaryExpression = std::get<NAst::TExpressionPtr>(parsed->AstHead.Ast)->As<NAst::TBinaryOpExpression>();
        if (binaryExpression && binaryExpression->Opcode == EBinaryOp::Modulo &&
            binaryExpression->Rhs.size() == 1)
        {
            auto* literal = binaryExpression->Rhs.front()->As<NAst::TLiteralExpression>();
            if (literal && IsIntegralType(GetType(literal->Value))) {
                auto value = GetValue(literal->Value);
                i128 modulo = value.Type == EValueType::Int64
                    ? static_cast<i128>(value.Data.Int64)
                    : static_cast<i128>(value.Data.Uint64);
                if (modulo == 0) {
                    THROW_ERROR_EXCEPTION("Cannot pick uniform pivot keys for a modulo expression with zero divisor")
                        .With("column", column.Name());
                }
                if (modulo > 0) {
                    lower = std::max(lower, isSigned ? -modulo + 1 : static_cast<i128>(0));
                    upper = std::min(upper, modulo - 1);
                }
            }
        }
    }

    return {lower, upper};
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

std::vector<TLegacyOwningKey> ComputeUniformPivotKeys(const TTableSchema& schema, int tabletCount)
{
    if (tabletCount <= 0) {
        THROW_ERROR_EXCEPTION("Tablet count must be positive, got %v", tabletCount);
    }

    if (tabletCount > NTabletClient::MaxTabletCount) {
        THROW_ERROR_EXCEPTION("Tablet count cannot exceed the limit of %v",
            NTabletClient::MaxTabletCount);
    }

    if (schema.IsEmpty()) {
        THROW_ERROR_EXCEPTION("Table schema is empty");
    }

    const auto& column = schema.Columns()[0];
    if (column.SortOrder() != ESortOrder::Ascending) {
        THROW_ERROR_EXCEPTION("Table is not sorted");
    }
    if (!column.IsOfV1Type()) {
        THROW_ERROR_EXCEPTION("First key column type %Qv is too complex",
            *column.LogicalType());
    }
    if (!IsIntegralType(column.CastToV1Type())) {
        THROW_ERROR_EXCEPTION("First key column has improper type: expected integral, got %Qv",
            *column.LogicalType());
    }

    auto [lower, upper] = GetUniformReshardColumnBounds(column);
    i128 rangeSize = upper - lower + 1;
    bool isSigned = IsIntegralTypeSigned(column.CastToV1Type());
    tabletCount = static_cast<int>(std::min<i128>(tabletCount, rangeSize));

    TUnversionedOwningRowBuilder builder;
    std::vector<TLegacyOwningKey> pivots;
    pivots.push_back(builder.FinishRow());

    for (int tabletIndex = 1; tabletIndex < tabletCount; ++tabletIndex) {
        i128 value = lower + rangeSize * tabletIndex / tabletCount;
        if (isSigned) {
            builder.AddValue(MakeUnversionedInt64Value(static_cast<i64>(value)));
        } else {
            builder.AddValue(MakeUnversionedUint64Value(static_cast<ui64>(value)));
        }
        pivots.push_back(builder.FinishRow());
    }

    return pivots;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NQueryClient

