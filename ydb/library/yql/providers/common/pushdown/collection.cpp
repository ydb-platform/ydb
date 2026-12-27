#include "collection.h"

#include <yql/essentials/core/yql_expr_type_annotation.h>

#include <vector>

namespace NYql::NPushdown {

using namespace NNodes;

namespace {

// Build and markup a predicate tree whose leaves are expressions:
//          A  OR  B
//          |      |
//       C AND D   COALESCE(X, Y, Z)
//       |     |            |  |  |
//   Member   Comparision    .....
//
// Each node has flag if it can be pushed entirely,
// Next some tree nodes will be split
class TPredicateMarkup {
    using EFlag = TSettings::EFeatureFlag;

public:
    TPredicateMarkup(const TExprBase& lambdaArg, const TSettings& settings, TExprContext& ctx)
        : LambdaArg(lambdaArg)
        , Settings(settings)
        , Ctx(ctx)
    {
    }

    void MarkupPredicates(const TExprBase& predicate, TPredicateNode& predicateTree) {
        if (auto coalesce = predicate.Maybe<TCoCoalesce>()) {
            if (Settings.IsEnabled(EFlag::JustPassthroughOperators)) {
                CollectChildrenPredicates(predicate, predicateTree);
            } else {
                predicateTree.CanBePushed = CoalesceCanBePushed(coalesce.Cast());
            }
        } else if (auto compare = predicate.Maybe<TCoCompare>()) {
            predicateTree.CanBePushed = CompareCanBePushed(compare.Cast());
        } else if (auto exists = predicate.Maybe<TCoExists>()) {
            predicateTree.CanBePushed = ExistsCanBePushed(exists.Cast());
        } else if (auto notOp = predicate.Maybe<TCoNot>()) {
            const auto value = notOp.Cast().Value();
            TPredicateNode child(value);
            MarkupPredicates(value, child);
            predicateTree.Op = EBoolOp::Not;
            predicateTree.CanBePushed = child.CanBePushed;
            predicateTree.Children.emplace_back(child);
        } else if (predicate.Maybe<TCoAnd>()) {
            predicateTree.Op = EBoolOp::And;
            CollectChildrenPredicates(predicate, predicateTree);
        } else if (predicate.Maybe<TCoOr>()) {
            predicateTree.Op = EBoolOp::Or;
            CollectChildrenPredicates(predicate, predicateTree);
        } else if (Settings.IsEnabled(EFlag::LogicalXorOperator) && predicate.Maybe<TCoXor>()) {
            predicateTree.Op = EBoolOp::Xor;
            CollectChildrenPredicates(predicate, predicateTree);
        } else if (auto jsonExists = predicate.Maybe<TCoJsonExists>()) {
            predicateTree.CanBePushed = JsonExistsCanBePushed(jsonExists.Cast());
        } else if (Settings.IsEnabled(EFlag::JustPassthroughOperators) && (predicate.Maybe<TCoIf>() || predicate.Maybe<TCoJust>())) {
            CollectChildrenPredicates(predicate, predicateTree);
        } else if (auto sqlIn = predicate.Maybe<TCoSqlIn>()) {
            predicateTree.CanBePushed = SqlInCanBePushed(sqlIn.Cast());
        } else if (predicate.Ref().IsCallable({ "IsNotDistinctFrom", "IsDistinctFrom" })) {
            predicateTree.CanBePushed = IsDistinctCanBePushed(predicate);
        } else if (auto apply = predicate.Maybe<TCoApply>()) {
            predicateTree.CanBePushed = ApplyCanBePushed(apply.Cast());
        } else if (Settings.IsEnabled(EFlag::ExpressionAsPredicate)) {
            predicateTree.CanBePushed = CheckExpressionNodeForPushdown(predicate);
        } else {
            predicateTree.CanBePushed = false;
        }
    }

    void CollectChildrenPredicates(const TExprBase& node, TPredicateNode& predicateTree) {
        predicateTree.Children.reserve(node.Ref().ChildrenSize());
        predicateTree.CanBePushed = true;
        for (const auto& childNodePtr : node.Ref().Children()) {
            TPredicateNode child(childNodePtr);
            MarkupPredicates(TExprBase(childNodePtr), child);

            predicateTree.Children.emplace_back(child);
            predicateTree.CanBePushed &= child.CanBePushed;
        }
    }

private:
    // Type helpers
    static std::optional<NUdf::EDataSlot> DataSlotFromDataType(const TTypeAnnotationNode* typeAnn) {
        if (!typeAnn || typeAnn->GetKind() != ETypeAnnotationKind::Data) {
            return std::nullopt;
        }
        return typeAnn->Cast<TDataExprType>()->GetSlot();
    }

    static std::optional<NUdf::EDataSlot> DataSlotFromOptionalDataType(const TTypeAnnotationNode* typeAnn) {
        if (typeAnn->GetKind() == ETypeAnnotationKind::Optional) {
            typeAnn = typeAnn->Cast<TOptionalExprType>()->GetItemType();
        }
        return DataSlotFromDataType(typeAnn);
    }

    static const TTypeAnnotationNode* UnwrapExprType(const TTypeAnnotationNode* typeAnn) {
        if (!typeAnn) {
            return nullptr;
        }
        if (const auto typeExpr = typeAnn->Cast<TTypeExprType>()) {
            return typeExpr->GetType();
        }
        return nullptr;
    }

    static bool IsStringType(std::optional<NUdf::EDataSlot> dataSlot) {
        return dataSlot && (IsDataTypeString(*dataSlot) || *dataSlot == NUdf::EDataSlot::JsonDocument);
    }

    static bool IsUtf8Type(std::optional<NUdf::EDataSlot> dataSlot) {
        return dataSlot == NUdf::EDataSlot::Utf8;
    }

    static bool IsDateTimeType(std::optional<NUdf::EDataSlot> dataSlot) {
        return dataSlot == NUdf::EDataSlot::Date || dataSlot == NUdf::EDataSlot::Timestamp || dataSlot == NUdf::EDataSlot::Interval;
    }

    static bool IsUuidType(std::optional<NUdf::EDataSlot> dataSlot) {
        return dataSlot == NUdf::EDataSlot::Uuid;
    }

    static bool IsDecimalType(std::optional<NUdf::EDataSlot> dataSlot) {
        return dataSlot == NUdf::EDataSlot::Decimal;
    }

    static bool IsDyNumberType(std::optional<NUdf::EDataSlot> dataSlot) {
        return dataSlot == NUdf::EDataSlot::DyNumber;
    }

    static bool IsNumericType(std::optional<NUdf::EDataSlot> dataSlot) {
        return dataSlot && IsDataTypeNumeric(*dataSlot);
    }

    static bool IsSignedIntegralType(std::optional<NUdf::EDataSlot> dataSlot) {
        return dataSlot && IsDataTypeSigned(*dataSlot);
    }

    static bool IsUnsignedIntegralType(std::optional<NUdf::EDataSlot> dataSlot) {
        return dataSlot && IsDataTypeUnsigned(*dataSlot);
    }

    static bool IsComparableTypes(const TTypeAnnotationNode* left, const TTypeAnnotationNode* right, bool equality) {
        if (equality) {
            return CanCompare<true>(left, right) != ECompareOptions::Uncomparable;
        }
        return CanCompare<false>(left, right) != ECompareOptions::Uncomparable;
    }

    static bool IsStringExpr(const TExprBase& expr) {
        return IsStringType(DataSlotFromOptionalDataType(expr.Ref().GetTypeAnn()));
    }

    static bool IsUtf8Expr(const TExprBase& expr) {
        return IsUtf8Type(DataSlotFromOptionalDataType(expr.Ref().GetTypeAnn()));
    }

    // Callable helpers
    static bool IsSimpleLikeOperator(const TCoCompare& predicate) {
        // Only cases $A LIKE $B, where $B:
        // "%str", "str%", "%str%"
        return predicate.Maybe<TCoCmpStringContains>() || predicate.Maybe<TCoCmpStartsWith>() || predicate.Maybe<TCoCmpEndsWith>();
    }

    static std::vector<TExprBase> GetComparisonNodes(const TExprBase& node) {
        std::vector<TExprBase> result;
        if (const auto maybeList = node.Maybe<TExprList>()) {
            const auto nodeList = maybeList.Cast();
            result.reserve(nodeList.Size());
            for (size_t i = 0; i < nodeList.Size(); ++i) {
                result.emplace_back(nodeList.Item(i));
            }
        } else {
            result.emplace_back(node);
        }
        return result;
    }

private:
    // Generic expression checking
    bool IsSupportedDataType(const TCoDataCtor& node) const {
        if (node.Maybe<TCoBool>() || node.Maybe<TCoFloat>() || node.Maybe<TCoDouble>() || node.Maybe<TCoInt8>() || node.Maybe<TCoInt16>() ||
            node.Maybe<TCoInt32>() || node.Maybe<TCoInt64>() || node.Maybe<TCoUint8>() || node.Maybe<TCoUint16>() || node.Maybe<TCoUint32>() ||
            node.Maybe<TCoUint64>()) {
            return true;
        }
        if (Settings.IsEnabled(EFlag::DateCtor) && node.Maybe<TCoDate>()) {
            return true;
        }
        if (Settings.IsEnabled(EFlag::TimestampCtor) && node.Maybe<TCoTimestamp>()) {
            return true;
        }
        if (Settings.IsEnabled(EFlag::IntervalCtor) && node.Maybe<TCoInterval>()) {
            return true;
        }
        if (Settings.IsEnabled(EFlag::StringTypes) && (node.Maybe<TCoUtf8>() || node.Maybe<TCoString>())) {
            return true;
        }
        if (Settings.IsEnabled(EFlag::DecimalCtor) && node.Maybe<TCoDecimal>()) {
            return true;
        }
        if (Settings.IsEnabled(EFlag::UuidType) && node.Maybe<TCoUuid>()) {
            return true;
        }
        return false;
    }

    bool IsMemberColumn(const TCoMember& member) {
        // Allow member access for top level predicate argument
        if (member.Struct().Raw() == LambdaArg.Raw()) {
            return Settings.IsMemberEnabled(TString(member.Name().Value()));
        }
        if (Settings.IsEnabled(EFlag::AnyExpressionExceptMember)) {
            return true;
        }
        if (Settings.IsEnabled(EFlag::StructOperators)) {
            return CheckExpressionNodeForPushdown(member.Struct());
        }
        return false;
    }

    bool IsSupportedNth(const TCoNth& nth) {
        if (Settings.IsEnabled(EFlag::StructOperators)) {
            return CheckExpressionNodeForPushdown(nth.Tuple());
        }
        return false;
    }

    bool IsSupportedLookup(const TCoLookup& lookup) {
        if (Settings.IsEnabled(EFlag::ListOperators)) {
            auto collection = lookup.Collection().Ptr();
            if (collection->IsCallable("ToIndexDict") && collection->ChildrenSize() == 1) {
                collection = collection->ChildPtr(0);
            }
            if (CheckExpressionNodeForPushdown(TExprBase(collection)) && CheckExpressionNodeForPushdown(lookup.Lookup())) {
                return true;
            }
        }
        return false;
    }

    bool IsMemberColumn(const TExprBase& node) {
        if (const auto member = node.Maybe<TCoMember>()) {
            return IsMemberColumn(member.Cast());
        }
        return false;
    }

    bool IsSupportedSafeCast(const TCoSafeCast& cast) {
        if (!Settings.IsEnabled(EFlag::CastExpression)) {
            return false;
        }

        const auto targetType = DataSlotFromOptionalDataType(UnwrapExprType(cast.Type().Ref().GetTypeAnn()));
        if (targetType == EDataSlot::Bool || IsNumericType(targetType) || IsStringType(targetType) && Settings.IsEnabled(EFlag::StringTypes) ||
            IsDateTimeType(targetType) && Settings.IsEnabled(EFlag::DateTimeTypes)) {
            return CheckExpressionNodeForPushdown(cast.Value());
        }
        return false;
    }

    bool IsSupportedToBytes(const TExprBase& toBytes) {
        if (!Settings.IsEnabled(EFlag::ToBytesFromStringExpressions)) {
            return false;
        }
        if (toBytes.Ref().ChildrenSize() != 1) {
            return false;
        }

        auto toBytesExpr = TExprBase(toBytes.Ref().ChildPtr(0));
        if (!IsStringExpr(toBytesExpr)) {
            return false;
        }
        return CheckExpressionNodeForPushdown(toBytesExpr);
    }

    bool IsSupportedToString(const TExprBase& toString) {
        if (!Settings.IsEnabled(EFlag::ToStringFromStringExpressions)) {
            return false;
        }

        if (toString.Ref().ChildrenSize() != 1) {
            return false;
        }

        auto toStringExpr = TExprBase(toString.Ref().ChildPtr(0));
        if (!IsStringExpr(toStringExpr)) {
            return false;
        }
        return CheckExpressionNodeForPushdown(toStringExpr);
    }

    bool IsSupportedLambda(const TCoLambda& lambda, ui64 numberArguments) {
        const auto args = lambda.Args();
        if (args.Size() != numberArguments) {
            return false;
        }

        // Add arguments into current context
        for (const auto& argPtr : args.Ref().Children()) {
            YQL_ENSURE(LambdaArguments.insert(argPtr.Get()).second, "Found duplicated lambda argument");
        }

        const bool result = CheckExpressionNodeForPushdown(lambda.Body());

        // Remove arguments from current context
        for (const auto& argPtr : args.Ref().Children()) {
            LambdaArguments.erase(argPtr.Get());
        }

        return result;
    }

    bool IsSupportedFlatMap(const TCoFlatMap& flatMap) {
        if (!Settings.IsEnabled(EFlag::FlatMapOverOptionals)) {
            return false;
        }

        const auto input = flatMap.Input();
        if (!DataSlotFromOptionalDataType(input.Ref().GetTypeAnn())) {
            // Supported only simple flat map over one optional
            return false;
        }
        if (!CheckExpressionNodeForPushdown(input)) {
            return false;
        }

        // Expected exactly one argument for flat map lambda
        return IsSupportedLambda(flatMap.Lambda(), 1);
    }

    bool IsLambdaArgument(const TExprBase& expr) const {
        return LambdaArguments.contains(expr.Raw());
    }

public:
    bool CheckExpressionNodeForPushdown(const TExprBase& node) {
        Cerr << node.Raw()->Dump() << Endl;
        if (auto maybeMember = node.Maybe<TCoMember>()) {
            return IsMemberColumn(maybeMember.Cast());
        }
        if (Settings.IsEnabled(EFlag::AnyExpressionExceptMember)) {
            return true;
        }
        if (auto maybeNth = node.Maybe<TCoNth>()) {
            return IsSupportedNth(maybeNth.Cast());
        }
        if (auto maybeLookup = node.Maybe<TCoLookup>()) {
            return IsSupportedLookup(maybeLookup.Cast());
        }
        if (auto list = ExtractListHeadInput(node)) {
            return Settings.IsEnabled(EFlag::ListOperators) && CheckExpressionNodeForPushdown(list.Cast());
        }
        if (auto maybeSafeCast = node.Maybe<TCoSafeCast>()) {
            return IsSupportedSafeCast(maybeSafeCast.Cast());
        }
        if (node.Ref().IsCallable({ "ToBytes" })) {
            return IsSupportedToBytes(node);
        }
        if (node.Ref().IsCallable({ "ToString" })) {
            return IsSupportedToString(node);
        }
        if (auto maybeData = node.Maybe<TCoDataCtor>()) {
            return IsSupportedDataType(maybeData.Cast());
        }
        if (Settings.IsEnabled(EFlag::JsonPassthrough)) {
            if (node.Maybe<TCoJsonQueryBase>()) {
                const auto& jsonQueryBase = node.Cast<TCoJsonQueryBase>();
                TStringBuilder err;
                return (ExtractJsonValuePassthrough(jsonQueryBase, err) || ExtractJsonQueryPassthrough(jsonQueryBase, err) ||
                           ExtractJsonExistsPassthrough(jsonQueryBase, err)) &&
                       CheckExpressionNodeForPushdown(jsonQueryBase.Json()) && CheckExpressionNodeForPushdown(jsonQueryBase.JsonPath());
            }
        }
        if (Settings.IsEnabled(EFlag::JsonQueryOperators) && node.Maybe<TCoJsonQueryBase>()) {
            if (!node.Maybe<TCoJsonValue>()) {
                return false;
            }

            // Currently we support only simple columns in pushdown
            const auto jsonOp = node.Cast<TCoJsonQueryBase>();
            return jsonOp.Json().Maybe<TCoMember>() && jsonOp.JsonPath().Maybe<TCoUtf8>();
        }
        if (node.Maybe<TCoNull>()) {
            return true;
        }
        if (Settings.IsEnabled(EFlag::ParameterExpression) && node.Maybe<TCoParameter>()) {
            return true;
        }
        if (const auto op = node.Maybe<TCoUnaryArithmetic>(); op && Settings.IsEnabled(EFlag::UnaryOperators)) {
            return CheckExpressionNodeForPushdown(op.Cast().Arg());
        }
        if (const auto op = node.Maybe<TCoBinaryArithmetic>(); op && Settings.IsEnabled(EFlag::ArithmeticalExpressions)) {
            if (!Settings.IsEnabled(EFlag::DivisionExpressions) && (op.Maybe<TCoDiv>() || op.Maybe<TCoMod>())) {
                return false;
            }
            return CheckExpressionNodeForPushdown(op.Cast().Left()) && CheckExpressionNodeForPushdown(op.Cast().Right());
        }
        if (Settings.IsEnabled(EFlag::JustPassthroughOperators) && (node.Maybe<TCoCoalesce>() || node.Maybe<TCoJust>())) {
            for (const auto& childNodePtr : node.Ref().Children()) {
                if (!CheckExpressionNodeForPushdown(TExprBase(childNodePtr))) {
                    return false;
                }
            }
            return true;
        }
        if (const auto maybeIf = node.Maybe<TCoIf>(); maybeIf && Settings.IsEnabled(EFlag::JustPassthroughOperators)) {
            const auto& sqlIf = maybeIf.Cast();
            const auto& predicate = sqlIf.Predicate();

            // Check if predicate pushdown
            TPredicateNode ifPredicate(predicate);
            MarkupPredicates(predicate, ifPredicate);

            // Check if expressions pushdown
            return ifPredicate.CanBePushed && CheckExpressionNodeForPushdown(sqlIf.ThenValue()) &&
                   CheckExpressionNodeForPushdown(sqlIf.ElseValue());
        }

        if (auto flatMap = node.Maybe<TCoFlatMap>()) {
            return IsSupportedFlatMap(flatMap.Cast());
        }
        if (auto maybeDependsOn = node.Maybe<TCoDependsOn>()) {
            return DependsOnCanBePushed(maybeDependsOn.Cast());
        }
        if (auto maybeUnwrap = node.Maybe<TCoUnwrap>()) {
            return UnwrapCanBePushed(maybeUnwrap.Cast());
        }
        if (auto maybeMin = node.Maybe<TCoMin>()) {
            return MinCanBePushed(maybeMin.Cast());
        }
        if (auto maybeMax = node.Maybe<TCoMax>()) {
            return MaxCanBePushed(maybeMax.Cast());
        }
        if (Settings.IsEnabled(EFlag::PredicateAsExpression)) {
            if (auto apply = node.Maybe<TCoApply>()) {
                return ApplyCanBePushed(apply.Cast());
            }
            if (auto maybeCompare = node.Maybe<TCoCompare>()) {
                return CompareCanBePushed(maybeCompare.Cast());
            }
            if (auto maybeIn = node.Maybe<TCoSqlIn>()) {
                return SqlInCanBePushed(maybeIn.Cast());
            }
            if (auto exists = node.Maybe<TCoExists>()) {
                return ExistsCanBePushed(exists.Cast());
            }
            if (node.Ref().IsCallable({ "IsNotDistinctFrom", "IsDistinctFrom" })) {
                return IsDistinctCanBePushed(node);
            }
        }
        if (auto maybeNonDeterministic = node.Maybe<TCoNonDeterministicBase>()) {
            return NonDeterministicCanBePushed(maybeNonDeterministic.Cast());
        }
        return IsLambdaArgument(node);
    }

private:
    // Comparision checking
    bool IsSupportedLikeOperator(const TCoCompare& compare) const {
        if (!IsSimpleLikeOperator(compare)) {
            return false;
        }
        if (Settings.IsEnabled(EFlag::LikeOperator)) {
            return true;
        }
        if (Settings.IsEnabled(EFlag::LikeOperatorOnlyForUtf8) && IsUtf8Expr(compare.Left()) && IsUtf8Expr(compare.Right())) {
            return true;
        }
        return false;
    }

    bool IsSupportedCompareOperator(const TCoCompare& compare) const {
        if (compare.Maybe<TCoCmpLess>() || compare.Maybe<TCoCmpLessOrEqual>() || compare.Maybe<TCoCmpGreater>() ||
            compare.Maybe<TCoCmpGreaterOrEqual>() || compare.Maybe<TCoCmpEqual>() || compare.Maybe<TCoCmpNotEqual>() ||
            compare.Maybe<TCoAggrEqual>() || compare.Maybe<TCoAggrNotEqual>()) {
            return true;
        }
        if (IsSupportedLikeOperator(compare)) {
            return true;
        }
        return false;
    }

    bool IsComparableArguments(const TExprBase& left, const TExprBase& right, bool equality) const {
        if (Settings.IsEnabled(EFlag::DoNotCheckCompareArgumentsTypes)) {
            return true;
        }

        const auto leftType = DataSlotFromOptionalDataType(left.Ref().GetTypeAnn());
        const auto rightType = DataSlotFromOptionalDataType(right.Ref().GetTypeAnn());
        if (!leftType || !rightType) {
            return IsComparableTypes(left.Ref().GetTypeAnn(), right.Ref().GetTypeAnn(), equality);
        }
        if (!Settings.IsEnabled(EFlag::StringTypes) && (IsStringType(leftType) || IsStringType(rightType))) {
            return false;
        }
        if (!Settings.IsEnabled(EFlag::DateTimeTypes) && (IsDateTimeType(leftType) || IsDateTimeType(rightType))) {
            return false;
        }
        if (!Settings.IsEnabled(EFlag::UuidType) && (IsUuidType(leftType) || IsUuidType(rightType))) {
            return false;
        }
        if (!Settings.IsEnabled(EFlag::DecimalType) && (IsDecimalType(leftType) || IsDecimalType(rightType))) {
            return false;
        }
        if (!Settings.IsEnabled(EFlag::DyNumberType) && (IsDyNumberType(leftType) || IsDyNumberType(rightType))) {
            return false;
        }
        if (leftType == rightType) {
            return true;
        }

        // We check:
        // - signed / unsigned quality by each side
        // - sizes of data types like data / interval
        switch (*leftType) {
            case NUdf::EDataSlot::Int8:
            case NUdf::EDataSlot::Int16:
            case NUdf::EDataSlot::Int32:
            case NUdf::EDataSlot::Int64:
                return Settings.IsEnabled(EFlag::ImplicitConversionToInt64) && IsSignedIntegralType(rightType);

            case NUdf::EDataSlot::Uint8:
            case NUdf::EDataSlot::Uint16:
                if (rightType == NUdf::EDataSlot::Date) {
                    return true;
                }
                [[fallthrough]];
            case NUdf::EDataSlot::Uint32:
                if (rightType == NUdf::EDataSlot::Datetime) {
                    return true;
                }
                [[fallthrough]];
            case NUdf::EDataSlot::Uint64:
                if (rightType == NUdf::EDataSlot::Timestamp || rightType == NUdf::EDataSlot::Interval) {
                    return true;
                }
                return Settings.IsEnabled(EFlag::ImplicitConversionToInt64) && IsUnsignedIntegralType(rightType);

            case NUdf::EDataSlot::Date:
                return rightType == NUdf::EDataSlot::Uint16;
            case NUdf::EDataSlot::Datetime:
                return rightType == NUdf::EDataSlot::Uint32;
            case NUdf::EDataSlot::Timestamp:
            case NUdf::EDataSlot::Interval:
                return rightType == NUdf::EDataSlot::Uint64;

            case NUdf::EDataSlot::Bool:
            case NUdf::EDataSlot::Float:
            case NUdf::EDataSlot::Double:
            case NUdf::EDataSlot::Decimal:
                return false;

            default:
                return IsComparableTypes(left.Ref().GetTypeAnn(), right.Ref().GetTypeAnn(), equality);
        }
    }

    bool IsSupportedComparisonParameters(const TCoCompare& compare) {
        const TTypeAnnotationNode* inputType = LambdaArg.Ptr()->GetTypeAnn();
        switch (inputType->GetKind()) {
            case ETypeAnnotationKind::Flow:
                inputType = inputType->Cast<TFlowExprType>()->GetItemType();
                break;
            case ETypeAnnotationKind::Stream:
                inputType = inputType->Cast<TStreamExprType>()->GetItemType();
                break;
            case ETypeAnnotationKind::Struct:
                break;
            default:
                // We do not know how process input that is not a sequence of elements
                return false;
        }
        YQL_ENSURE(inputType->GetKind() == ETypeAnnotationKind::Struct, "Unexpected predicate input type " << ui64(inputType->GetKind()));

        const auto leftList = GetComparisonNodes(compare.Left());
        const auto rightList = GetComparisonNodes(compare.Right());
        YQL_ENSURE(leftList.size() == rightList.size(),
            "Compression parameters should have same size but got " << leftList.size() << " vs " << rightList.size());

        for (size_t i = 0; i < leftList.size(); ++i) {
            if (!CheckExpressionNodeForPushdown(leftList[i]) || !CheckExpressionNodeForPushdown(rightList[i])) {
                return false;
            }
            if (!IsComparableArguments(leftList[i], rightList[i],
                    compare.Maybe<TCoCmpEqual>() || compare.Maybe<TCoCmpNotEqual>() || compare.Maybe<TCoAggrEqual>() ||
                        compare.Maybe<TCoAggrNotEqual>())) {
                return false;
            }
        }
        return true;
    }

    bool CompareCanBePushed(const TCoCompare& compare) {
        if (!IsSupportedCompareOperator(compare)) {
            return false;
        }
        if (!IsSupportedComparisonParameters(compare)) {
            return false;
        }
        return true;
    }

private:
    // Boolean predicates checking
    bool SqlInCanBePushed(const TCoSqlIn& sqlIn) {
        if (!Settings.IsEnabled(EFlag::InOperator)) {
            return false;
        }

        const TExprBase& expr = sqlIn.Collection();
        const TExprBase& lookup = sqlIn.Lookup();
        if (!CheckExpressionNodeForPushdown(lookup)) {
            return false;
        }

        TExprNode::TPtr collection;
        if (expr.Ref().IsList()) {
            collection = expr.Ptr();
        } else if (auto maybeAsList = expr.Maybe<TCoAsList>()) {
            collection = maybeAsList.Cast().Ptr();
        } else {
            return false;
        }

        for (const auto& childNodePtr : collection->Children()) {
            if (!CheckExpressionNodeForPushdown(TExprBase(childNodePtr))) {
                return false;
            }
            if (!IsComparableArguments(lookup, TExprBase(childNodePtr), true)) {
                return false;
            }
        }
        return true;
    }

    bool IsDistinctCanBePushed(const TExprBase& predicate) {
        if (!Settings.IsEnabled(EFlag::IsDistinctOperator)) {
            return false;
        }
        if (predicate.Ref().ChildrenSize() != 2) {
            return false;
        }

        const auto left = TExprBase(predicate.Ref().ChildPtr(0));
        const auto right = TExprBase(predicate.Ref().ChildPtr(1));
        if (!CheckExpressionNodeForPushdown(left) || !CheckExpressionNodeForPushdown(right)) {
            return false;
        }
        return IsComparableArguments(left, right, true);
    }

    bool JsonExistsCanBePushed(const TCoJsonExists& jsonExists) {
        if (Settings.IsEnabled(EFlag::JsonPassthrough)) {
            return CheckExpressionNodeForPushdown(jsonExists);
        }
        if (!Settings.IsEnabled(EFlag::JsonExistsOperator)) {
            return false;
        }

        const auto maybeMember = jsonExists.Json().Maybe<TCoMember>();
        if (!maybeMember || !jsonExists.JsonPath().Maybe<TCoUtf8>()) {
            // Currently we support only simple columns in pushdown
            return false;
        }
        return IsMemberColumn(maybeMember.Cast());
    }

    bool CoalesceCanBePushed(const TCoCoalesce& coalesce) {
        if (!coalesce.Value().Maybe<TCoBool>()) {
            return false;
        }

        TPredicateNode predicateTree(coalesce.Predicate());
        MarkupPredicates(coalesce.Predicate(), predicateTree);
        return predicateTree.CanBePushed;
    }

    bool ExistsCanBePushed(const TCoExists& exists) {
        return IsMemberColumn(exists.Optional());
    }

    bool UdfCanBePushed(const TCoUdf& udf, const TExprNode::TListType& children) {
        const TString functionName(udf.MethodName());
        if (!Settings.IsEnabledFunction(functionName)) {
            return false;
        }

        if (functionName == "Re2.Grep") {
            if (children.size() != 2) {
                // Expected exactly one argument (first child of apply is callable)
                return false;
            }

            const auto& udfSettings = udf.Settings();
            if (udfSettings && !udfSettings.Cast().Empty()) {
                // Expected empty udf settings
                return false;
            }

            const auto& maybeRunConfig = udf.RunConfigValue();
            if (!maybeRunConfig) {
                // Expected non empty run config
                return false;
            }
            const auto& runConfig = maybeRunConfig.Cast().Ref();

            if (runConfig.ChildrenSize() != 2) {
                // Expected exactly two run config settings
                return false;
            }
            if (!TExprBase(runConfig.ChildPtr(1)).Maybe<TCoNothing>()) {
                // Expected empty regexp settings
                return false;
            }

            return CheckExpressionNodeForPushdown(TExprBase(runConfig.ChildPtr(0)));
        }
        return false;
    }

    bool ApplyCanBePushed(const TCoApply& apply) {
        // Check if callable is a UDF and can be pushed
        auto udf = apply.Callable().Maybe<TCoUdf>();
        if (!udf || !UdfCanBePushed(udf.Cast(), apply.Ref().ChildrenList())) {
            if (Settings.IsEnabled(EFlag::LikeOperatorComplex)) {
                auto settings = ExtractLikeSettings(apply);
                if (settings) {
                    if (!CheckExpressionNodeForPushdown(TExprBase(settings->Pattern))) {
                        return false;
                    }
                    if (!CheckExpressionNodeForPushdown(TExprBase(settings->Haystack))) {
                        return false;
                    }
                    if (settings->Escape && !CheckExpressionNodeForPushdown(TExprBase(settings->Escape))) {
                        return false;
                    }
                    return true;
                }
            }
            return false;
        }

        // Check if all arguments can be pushed
        for (size_t i = 1; i < apply.Ref().ChildrenSize(); ++i) {
            if (!CheckExpressionNodeForPushdown(TExprBase(apply.Ref().ChildPtr(i)))) {
                return false;
            }
        }

        return true;
    }

    bool DependsOnCanBePushed(const TCoDependsOn& dependsOn) {
        return CheckExpressionNodeForPushdown(dependsOn.Input());
    }

    bool UnwrapCanBePushed(const TCoUnwrap& unwrap) {
        if (!Settings.IsEnabled(EFlag::JustPassthroughOperators)) {
            return false;
        }

        return CheckExpressionNodeForPushdown(unwrap.Optional());
    }

    bool MaxCanBePushed(const TCoMax& sqlMax) {
        if (!Settings.IsEnabled(EFlag::MinMax)) {
            return false;
        }

        for (const auto& childNodePtr : sqlMax.Args()) {
            if (!CheckExpressionNodeForPushdown(TExprBase(childNodePtr))) {
                return false;
            }
        }
        return true;
    }

    bool MinCanBePushed(const TCoMin& sqlMin) {
        if (!Settings.IsEnabled(EFlag::MinMax)) {
            return false;
        }

        for (const auto& childNodePtr : sqlMin.Args()) {
            if (!CheckExpressionNodeForPushdown(TExprBase(childNodePtr))) {
                return false;
            }
        }
        return true;
    }

    bool NonDeterministicCanBePushed(const TCoNonDeterministicBase& nonDeterministic) {
        if (!Settings.IsEnabled(EFlag::NonDeterministic)) {
            return false;
        }

        if (const auto maybeCurrentUtcTimestamp = nonDeterministic.Maybe<TCoCurrentUtcTimestamp>()) {
            const auto currentUtcTimestamp = maybeCurrentUtcTimestamp.Cast();
            for (const auto& childNodePtr : currentUtcTimestamp.Args()) {
                if (!CheckExpressionNodeForPushdown(TExprBase(childNodePtr))) {
                    return false;
                }
            }
            return true;
        } else {
            return false;
        }
    }

private:
    const TExprBase& LambdaArg;   // Predicate input item, has struct type
    const TSettings& Settings;
    [[maybe_unused]] TExprContext& Ctx;   // To be used for pretty printing

    std::unordered_set<const TExprNode*> LambdaArguments;
};

}   // namespace

TMaybeNode<TExprBase> ExtractListHeadInput(const TExprBase& node) {
    if (auto head = node.Maybe<TCoHead>()) {
        return head.Cast().Input().Ptr();
    }

    // ListHead on an optional list becomes FlatMap(list, x -> Head(x)).
    // A FlatMap over a list of lists has different semantics.
    if (auto flatMap = node.Maybe<TCoFlatMap>()) {
        const auto input = flatMap.Cast().Input();
        const auto type = input.Ref().GetTypeAnn();
        if (type && type->GetKind() == ETypeAnnotationKind::Optional &&
            type->Cast<TOptionalExprType>()->GetItemType()->GetKind() == ETypeAnnotationKind::List) {
            const auto lambda = flatMap.Cast().Lambda();
            const auto head = lambda.Body().Maybe<TCoHead>();
            if (head && lambda.Args().Size() == 1 && head.Cast().Input().Raw() == lambda.Args().Arg(0).Raw()) {
                return input.Ptr();
            }
        }
    }
    return {};
}

std::optional<TLikeSettings> ExtractLikeSettings(const NNodes::TExprBase& node)
{
    // (Re2::Match(Re2::PatternFromLike($likePattern), Re2:Options($caseSensitive AS CaseSensitive)))($haystack)
    // (plus some mix of Apply/Just/AssumeStrict)
    auto maybeApply = node.Maybe<TCoApply>();
    if (!maybeApply) {
        return std::nullopt;
    }

    auto apply = maybeApply.Cast();
    if (apply.Ref().ChildrenSize() != 1 + 1) {
        return std::nullopt;
    }

    auto matchNode = apply.Callable().Ptr();
    if (matchNode->IsCallable("AssumeStrict")) {
        if (matchNode->ChildrenSize() != 1) {
            return std::nullopt;
        }
        matchNode = matchNode->ChildPtr(0);
    }

    auto maybeMatch = TExprBase(matchNode).Maybe<TCoUdf>();
    if (!maybeMatch) {
        return std::nullopt;
    }

    auto matchUdf = maybeMatch.Cast();
    if (matchUdf.MethodName() != "Re2.Match") {
        return std::nullopt;
    }

    auto maybeMatchRunConfigValue = matchUdf.RunConfigValue();
    if (!maybeMatchRunConfigValue) {
        return std::nullopt;
    }

    const auto& matchRunConfigValueNode = maybeMatchRunConfigValue.Cast().Ref();
    if (matchRunConfigValueNode.ChildrenSize() != 2) {
        return std::nullopt;
    }

    auto regexp = matchRunConfigValueNode.ChildPtr(0);
    if (!regexp->IsCallable("Apply") || regexp->ChildrenSize() < 2 || regexp->ChildrenSize() > 3) {
        return std::nullopt;
    }

    auto patternFromLike = regexp->ChildPtr(0);
    auto maybePatternFromLikeUdf = TExprBase(patternFromLike).Maybe<TCoUdf>();
    if (!maybePatternFromLikeUdf) {
        return std::nullopt;
    }

    auto patternFromLikeUdf = maybePatternFromLikeUdf.Cast();
    if (patternFromLikeUdf.MethodName() != "Re2.PatternFromLike") {
        return std::nullopt;
    }
    if (!patternFromLikeUdf.RunConfigValue().Maybe<TCoVoid>()) {
        return std::nullopt;
    }

    TLikeSettings settings;
    settings.Pattern = regexp->ChildPtr(1);
    settings.Haystack = apply.Ref().ChildPtr(1);
    if (regexp->ChildrenSize() > 2) {
        settings.Escape = regexp->ChildPtr(2);
    }

    auto just = matchRunConfigValueNode.ChildPtr(1);
    if (!just->IsCallable("Just") || just->ChildrenSize() != 1) {
        return std::nullopt;
    }

    auto namedApply = just->ChildPtr(0);
    if (!namedApply->IsCallable("NamedApply") || namedApply->ChildrenSize() <= 2) {
        return std::nullopt;
    }

    auto options = namedApply->ChildPtr(0);
    auto maybeOptionsUdf = TExprBase(options).Maybe<TCoUdf>();
    if (!maybeOptionsUdf) {
        return std::nullopt;
    }

    if (!namedApply->Child(1)->IsList() || namedApply->Child(1)->ChildrenSize() != 0) {
        return std::nullopt;
    }

    auto optionsUdf = maybeOptionsUdf.Cast();
    if (optionsUdf.MethodName() != "Re2.Options") {
        return std::nullopt;
    }
    if (!optionsUdf.RunConfigValue().Maybe<TCoVoid>()) {
        return std::nullopt;
    }

    auto maybeAsStruct = TExprBase(namedApply->ChildPtr(2)).Maybe<TCoAsStruct>();
    if (!maybeAsStruct) {
        return std::nullopt;
    }

    for (const auto& child : maybeAsStruct.Cast()) {
        if (child.Size() != 2) {
            return std::nullopt;
        }

        auto maybeName = child.Item(0).Maybe<TCoAtom>();
        if (!maybeName) {
            return std::nullopt;
        }

        auto valueNode = child.Item(1).Ptr();

        if (maybeName.Cast().StringValue() == "CaseSensitive") {
            if (auto maybeJust = TExprBase(valueNode).Maybe<TCoJust>()) {
                valueNode = maybeJust.Cast().Input().Ptr();
            }

            auto maybeBool = TExprBase(valueNode).Maybe<TCoBool>();
            if (!maybeBool) {
                return std::nullopt;
            }

            auto boolValue = TryFromString<bool>(maybeBool.Cast().Literal().StringValue());
            if (!boolValue) {
                return std::nullopt;
            }

            settings.CaseSensitive = *boolValue;
            continue;
        }

        // Re2::Option(xxx AS Utf8) could've been used for passing Utf8-mode,
        // but currently unimplemented: [I]LIKE always works in utf8 mode;
        // trigger test failure if anything changed (pushdown will require changes);
        // Note: *all* callers will require changes by then
        return std::nullopt;
    }
    return settings;
}

namespace {

std::optional<TJsonPassthroughSettings> ExtractJsonPassthrough(const TCoJsonQueryBase& jsonQueryBase, TStringBuilder& err, TStringBuf prefix) {
    if (!jsonQueryBase.Variables().Ptr()->IsCallable("EmptyDict")) {
        err << prefix << "PASSING: " << jsonQueryBase.Variables().Ptr()->Dump();
        return std::nullopt;
    }
    return TJsonPassthroughSettings{};
}

}   // namespace

std::optional<TJsonPassthroughSettings> ExtractJsonValuePassthrough(const NNodes::TExprBase& node, TStringBuilder& err) {
    constexpr TStringBuf prefix = "JSON_VALUE: Unsupported ";
    const auto& maybeJsonValue = node.Maybe<TCoJsonValue>();
    if (!maybeJsonValue) {
        return std::nullopt;
    }
    const auto& jsonValue = maybeJsonValue.Cast();

    auto settings = ExtractJsonPassthrough(jsonValue, err, prefix);
    if (!settings) {
        return std::nullopt;
    }

    if (const auto& emptyMode = jsonValue.OnEmptyMode().StringValue(); emptyMode != "DefaultValue") {
        // TODO: "Error"
        err << prefix << "EmptyMode: " << emptyMode;
        return std::nullopt;
    }
    if (!jsonValue.OnEmpty().Maybe<TCoNull>()) {
        // TODO: supported expression with DefaultValue
        err << prefix << "OnEmpty: " << jsonValue.OnEmpty().Ptr()->Dump();
        return std::nullopt;
    }
    if (const auto& errorMode = jsonValue.OnErrorMode().StringValue(); errorMode != "DefaultValue") {
        // TODO: "Error"
        err << prefix << "ErrorMode: " << errorMode;
        return std::nullopt;
    }
    if (!jsonValue.OnError().Maybe<TCoNull>()) {
        // TODO: supported expression with DefaultValue
        err << prefix << "OnError: " << jsonValue.OnError().Ptr()->Dump();
        return std::nullopt;
    }

    return settings;
}

std::optional<TJsonPassthroughSettings> ExtractJsonExistsPassthrough(const NNodes::TExprBase& node, TStringBuilder& err) {
    constexpr TStringBuf prefix = "JSON_EXISTS: Unsupported ";
    const auto& maybeJsonExists = node.Maybe<TCoJsonExists>();
    if (!maybeJsonExists) {
        return std::nullopt;
    }
    const auto& jsonExists = maybeJsonExists.Cast();

    auto settings = ExtractJsonPassthrough(jsonExists, err, prefix);
    if (!settings) {
        return std::nullopt;
    }

    if (!jsonExists.OnError()) {
        // TODO support ERROR ON ERROR
        err << prefix << "OnError: " << "ERROR";
        return std::nullopt;
    } else {
        if (const auto& maybeJust = jsonExists.OnError().Maybe<TCoJust>()) {
            if (const auto& maybeBool = maybeJust.Cast().Input().Maybe<TCoBool>()) {
                // support FALSE ON ERROR (default): (Just (Bool '"false"))
                if (!FromString<bool>(maybeBool.Cast().Literal().StringValue())) {
                    return settings;
                }
            }
        }
        // TODO support TRUE ON ERROR: (Just (Bool "true"))
        // TODO support UNKNOWN ON ERROR: (Nothing (OptionalType (DataType '"Bool")))
        err << prefix << "OnError: " << jsonExists.OnError().Raw()->Dump();
        return std::nullopt;
    }

    return settings;
}

std::optional<TJsonPassthroughSettings> ExtractJsonQueryPassthrough(const NNodes::TExprBase& node, TStringBuilder& err) {
    constexpr TStringBuf prefix = "JSON_QUERY: Unsupported ";
    const auto& maybeJsonQuery = node.Maybe<TCoJsonQuery>();
    if (!maybeJsonQuery) {
        return std::nullopt;
    }
    const auto& jsonQuery = maybeJsonQuery.Cast();

    auto settings = ExtractJsonPassthrough(jsonQuery, err, prefix);
    if (!settings) {
        return std::nullopt;
    }

    if (const auto& emptyMode = jsonQuery.OnEmpty().StringValue(); emptyMode != "Null") {
        // TODO: support "Error"
        err << prefix << "OnEmpty: " << emptyMode;
        return std::nullopt;
    }
    if (const auto& errorMode = jsonQuery.OnError().StringValue(); errorMode != "Null") {
        // TODO: support "Error"
        err << prefix << "OnError: " << errorMode;
        return std::nullopt;
    }
    if (const auto& wrapMode = jsonQuery.WrapMode().StringValue(); wrapMode != "NoWrap") {
        // TODO: support "Wrap"
        err << prefix << "WrapMode: " << wrapMode;
        return std::nullopt;
    }

    return settings;
}

void CollectPredicates(TExprContext& ctx, const TExprBase& predicate, TPredicateNode& predicateTree, const TExprBase& lambdaArg,
    const TExprBase& /*lambdaBody*/, const TSettings& settings) {
    TPredicateMarkup markup(lambdaArg, settings, ctx);
    markup.MarkupPredicates(predicate, predicateTree);
}

[[nodiscard]] bool TestExprForPushdown(TExprContext& ctx, const TExprBase& lambdaArg, const TExprBase& lambdaBody, const TSettings& settings) {
    TPredicateMarkup markup(lambdaArg, settings, ctx);
    return markup.CheckExpressionNodeForPushdown(lambdaBody);
}

}   // namespace NYql::NPushdown
