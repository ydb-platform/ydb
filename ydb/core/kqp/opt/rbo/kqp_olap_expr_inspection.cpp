#include "kqp_olap_expr_inspection.h"

#include <ydb/library/yql/utils/plan/plan_utils.h>

#include <yql/essentials/ast/yql_ast_escaping.h>
#include <yql/essentials/core/expr_nodes/yql_expr_nodes.h>
#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_opt_utils.h>

#include <util/datetime/base.h>
#include <util/generic/hash.h>
#include <util/string/cast.h>
#include <util/stream/str.h>
#include <util/string/vector.h>

#include <utility>

namespace NKikimr::NKqp::NOpt {

using namespace NYql;
using namespace NYql::NNodes;

namespace {

const THashMap<TString, TString>& ComparisonSigns() {
    static const THashMap<TString, TString> signs = {
        {"eq", " == "},
        {"neq", " != "},
        {"lt", " < "},
        {"lte", " <= "},
        {"gt", " > "},
        {"gte", " >= "}
    };
    return signs;
}

// SSA substring operations and the YQL functions they come from.
const THashMap<TString, TString>& SubstringFunctions() {
    static const THashMap<TString, TString> functions = {
        {"string_contains", "StringContains"},
        {"starts_with", "StartsWith"},
        {"ends_with", "EndsWith"}
    };
    return functions;
}

constexpr ui32 MaxOlapFormatDepth = 32;
constexpr TStringBuf UnknownOlapOperand = "<expr>";

bool IsAtomListComparison(const TCoAtomList& list, TString* columnName = nullptr) {
    const auto listPtr = list.Ptr();
    const size_t listSize = listPtr->Children().size();
    if (listSize != 3 && listSize != 4) {
        return false;
    }

    const auto op = TString(listPtr->Child(0)->Content());
    if (!ComparisonSigns().contains(op) && !SubstringFunctions().contains(op)) {
        return false;
    }

    if (columnName) {
        *columnName = TString(listPtr->Child(1)->Content());
    }
    return true;
}

void AddColumn(TOlapFilterInspection& inspection, const TString& columnName) {
    if (!columnName.empty()) {
        inspection.Columns.insert(columnName);
    }
}

void InspectOlapExpressionImpl(const TExprNode::TPtr& node, TOlapFilterInspection& inspection) {
    if (!node) {
        return;
    }

    if (const auto maybeFilter = TMaybeNode<TKqpOlapFilter>(node)) {
        inspection.HasOlapFilter = true;
        const auto filter = maybeFilter.Cast();
        InspectOlapExpressionImpl(filter.Input().Ptr(), inspection);
        InspectOlapExpressionImpl(filter.Condition().Ptr(), inspection);
        return;
    }

    if (const auto maybeProjections = TMaybeNode<TKqpOlapProjections>(node)) {
        inspection.HasOlapProjections = true;
        const auto projections = maybeProjections.Cast();
        InspectOlapExpressionImpl(projections.Input().Ptr(), inspection);
        for (const auto& projectionNode : projections.Projections()) {
            const auto projection = TExprBase(projectionNode).Cast<TKqpOlapProjection>();
            inspection.ProjectionColumns.emplace_back(projection.ColumnName().StringValue());
            InspectOlapExpressionImpl(projection.OlapOperation().Ptr(), inspection);
        }
        return;
    }

    if (const auto maybeColumnArg = TMaybeNode<TKqpOlapApplyColumnArg>(node)) {
        inspection.HasOlapApply = true;
        AddColumn(inspection, TString(maybeColumnArg.Cast().ColumnName().StringValue()));
        return;
    }

    if (node->IsCallable("Member")) {
        if (node->ChildrenSize() == 2 && node->Child(1)->IsAtom()) {
            AddColumn(inspection, TString(node->Child(1)->Content()));
        }
        return;
    }

    if (const auto maybeJsonValue = TMaybeNode<TKqpOlapJsonValue>(node)) {
        AddColumn(inspection, TString(maybeJsonValue.Cast().Column().StringValue()));
        return;
    }

    if (const auto maybeJsonExists = TMaybeNode<TKqpOlapJsonExists>(node)) {
        AddColumn(inspection, TString(maybeJsonExists.Cast().Column().StringValue()));
        return;
    }

    if (const auto maybeExists = TMaybeNode<TKqpOlapFilterExists>(node)) {
        AddColumn(inspection, TString(maybeExists.Cast().Column().StringValue()));
        return;
    }

    if (const auto maybeUnaryOp = TMaybeNode<TKqpOlapFilterUnaryOp>(node)) {
        InspectOlapExpressionImpl(maybeUnaryOp.Cast().Arg().Ptr(), inspection);
        return;
    }

    if (const auto maybeBinaryOp = TMaybeNode<TKqpOlapFilterBinaryOp>(node)) {
        const auto binaryOp = maybeBinaryOp.Cast();
        InspectOlapExpressionImpl(binaryOp.Left().Ptr(), inspection);
        InspectOlapExpressionImpl(binaryOp.Right().Ptr(), inspection);
        return;
    }

    if (const auto maybeTernaryOp = TMaybeNode<TKqpOlapFilterTernaryOp>(node)) {
        const auto ternaryOp = maybeTernaryOp.Cast();
        InspectOlapExpressionImpl(ternaryOp.First().Ptr(), inspection);
        InspectOlapExpressionImpl(ternaryOp.Second().Ptr(), inspection);
        InspectOlapExpressionImpl(ternaryOp.Third().Ptr(), inspection);
        return;
    }

    if (const auto maybeNot = TMaybeNode<TKqpOlapNot>(node)) {
        InspectOlapExpressionImpl(maybeNot.Cast().Value().Ptr(), inspection);
        return;
    }

    if (TKqpOlapAnd::Match(node.Get()) || TKqpOlapOr::Match(node.Get()) || TKqpOlapXor::Match(node.Get())) {
        for (const auto& child : node->ChildrenList()) {
            InspectOlapExpressionImpl(child, inspection);
        }
        return;
    }

    if (const auto maybeAtomList = TMaybeNode<TCoAtomList>(node)) {
        TString columnName;
        if (IsAtomListComparison(maybeAtomList.Cast(), &columnName)) {
            AddColumn(inspection, columnName);
            return;
        }

        for (const auto& child : node->ChildrenList()) {
            InspectOlapExpressionImpl(child, inspection);
        }
        return;
    }

    if (const auto maybeApply = TMaybeNode<TKqpOlapApply>(node)) {
        inspection.HasOlapApply = true;
        InspectOlapExpressionImpl(maybeApply.Cast().Lambda().Ptr(), inspection);
        return;
    }

    for (const auto& child : node->ChildrenList()) {
        InspectOlapExpressionImpl(child, inspection);
    }
}

// Operator atom of a pushed operation tuple '('op args...), empty for anything else.
TStringBuf OlapOperator(const TExprNode& node) {
    return node.IsList() && node.ChildrenSize() >= 2 && node.Child(0)->IsAtom() ? node.Child(0)->Content() : TStringBuf();
}

bool IsOlapLogical(const TExprNode& node) {
    return TKqpOlapAnd::Match(&node) || TKqpOlapOr::Match(&node) || TKqpOlapXor::Match(&node);
}

const TExprNode& StripOlapJust(const TExprNode& node) {
    const TExprNode* current = &node;
    while ((OlapOperator(*current) == "just" && current->ChildrenSize() == 2) ||
        (current->IsCallable("Just") && current->ChildrenSize() == 1))
    {
        current = current->Children().back().Get();
    }
    return *current;
}

bool IsBoolFalse(const TExprNode& node) {
    const auto& value = StripOlapJust(node);
    return value.IsCallable("Bool") && value.ChildrenSize() >= 1 && value.Child(0)->IsAtom() &&
        (value.Child(0)->Content() == "false" || value.Child(0)->Content() == "0");
}

std::optional<TString> FormatOlapLiteral(const TExprNode& node) {
    if (!TCoDataCtor::Match(&node) || node.ChildrenSize() == 0 || !node.Child(0)->IsAtom()) {
        return std::nullopt;
    }
    const TStringBuf type = node.Content();
    const TStringBuf value = node.Child(0)->Content();
    if (type == "String" || type == "Utf8") {
        return QuoteExplainString(value);
    }
    if (type.StartsWith("Date") || type.StartsWith("Timestamp")) {
        return FormatTemporalLiteral(type, value);
    }
    if (type == "Bool" || type == "Decimal" || type == "Float" || type == "Double" ||
        type.StartsWith("Uint") || (type.StartsWith("Int") && !type.StartsWith("Interval")))
    {
        return TString(value);
    }
    // Interval, Uuid, Json, ...: keep the type next to the raw value.
    return TStringBuilder() << type << '(' << QuoteExplainString(value) << ')';
}

using TColumnNames = THashMap<TString, TString>;

TString MapColumn(const TString& column, const TColumnNames* names) {
    if (names) {
        // C++17 if-with-initializer: `it` is scoped to this if statement.
        if (const auto it = names->find(column); it != names->end()) {
            return it->second;
        }
    }
    return column;
}

const TExprNode* StripAssumeStrict(const TExprNode* node) {
    while (node->IsCallable({"AssumeStrict", "AssumeNonStrict"}) && node->ChildrenSize() == 1) {
        node = node->Child(0);
    }
    return node;
}

std::optional<TString> GetStringLiteral(const TExprNode& node) {
    const auto& value = StripOlapJust(node);
    if (value.IsCallable({"String", "Utf8"}) && value.ChildrenSize() >= 1 && value.Child(0)->IsAtom()) {
        return TString(value.Child(0)->Content());
    }
    return std::nullopt;
}

// Looks for '("CaseSensitive" (Just (Bool 'false))) inside the Re2.Options struct.
bool HasCaseInsensitiveOption(const TExprNode& node, ui32 depth = 0) {
    if (depth > 16) {
        return false;
    }
    if (node.IsList() && node.ChildrenSize() == 2 && node.Child(0)->IsAtom() && node.Child(0)->Content() == "CaseSensitive") {
        const TExprNode* value = node.Child(1);
        while (value->IsCallable("Just") && value->ChildrenSize() == 1) {
            value = value->Child(0);
        }
        return value->IsCallable("Bool") && value->ChildrenSize() >= 1 && value->Child(0)->IsAtom() &&
            (value->Child(0)->Content() == "false" || value->Child(0)->Content() == "0");
    }
    for (const auto& child : node.Children()) {
        if (HasCaseInsensitiveOption(*child, depth + 1)) {
            return true;
        }
    }
    return false;
}

TString FormatOlapUdfArgument(const TExprBase& argument, const TOlapFormatOptions& opts) {
    if (const auto column = argument.Maybe<TKqpOlapApplyColumnArg>()) {
        return TStringBuilder() << '`' << MapColumn(TString(column.Cast().ColumnName().StringValue()), opts.ColumnNames) << '`';
    }
    return NPlanUtils::PrettyExprStr(argument);
}

TString FormatOlapUdf(const TKqpOlapUdf& udf, const TOlapFormatOptions& opts) {
    TVector<TString> args;
    for (const auto& argument : udf.Args()) {
        args.emplace_back(FormatOlapUdfArgument(TExprBase(argument), opts));
    }
    return TStringBuilder() << "Udf(" << udf.KernelName().StringValue() << ")(" << JoinStrings(args, ", ") << ')';
}

using TApplyArgNames = THashMap<const TExprNode*, TString>;

bool IsApplyLogical(const TExprNode& node) {
    return node.IsCallable({"And", "Or", "Xor"});
}

bool IsApplyInfix(const TExprNode& node) {
    return node.ChildrenSize() == 2 && node.IsCallable({"==", "!=", "<", "<=", ">", ">=", "+", "-", "*", "/", "%"});
}

// The YQL body of a KqpOlapApply lambda. Its parameters print as the bound column names.
std::optional<TString> FormatApplyExpr(const TExprNode::TPtr& node, const TApplyArgNames& argNames, bool predicate, ui32 depth);

TString FormatApplyValue(const TExprNode::TPtr& node, const TApplyArgNames& argNames, ui32 depth) {
    return FormatApplyExpr(node, argNames, false, depth + 1).value_or(TString(UnknownOlapOperand));
}

TString FormatApplyOperand(const TExprNode::TPtr& node, const TApplyArgNames& argNames, ui32 depth) {
    auto text = FormatApplyValue(node, argNames, depth);
    if (IsApplyInfix(*node) || (IsApplyLogical(*node) && node->ChildrenSize() > 1)) {
        return TStringBuilder() << '(' << text << ')';
    }
    return text;
}

// The DataType name of a cast target, looking through Optional.
std::optional<TStringBuf> CastTypeName(const TExprNode& type) {
    const TExprNode* current = &type;
    if (current->IsCallable("OptionalType") && current->ChildrenSize() == 1) {
        current = current->Child(0);
    }
    if (current->IsCallable("DataType") && current->ChildrenSize() >= 1 && current->Child(0)->IsAtom()) {
        return current->Child(0)->Content();
    }
    return std::nullopt;
}

std::optional<TString> FormatApplyExpr(const TExprNode::TPtr& node, const TApplyArgNames& argNames, bool predicate, ui32 depth) {
    if (!node || depth > MaxOlapFormatDepth) {
        return std::nullopt;
    }
    if (const auto it = argNames.find(node.Get()); it != argNames.end()) {
        return it->second;
    }
    if (auto literal = FormatOlapLiteral(*node)) {
        return literal;
    }
    if (!node->IsCallable()) {
        return std::nullopt;
    }
    if (node->IsCallable("Null")) {
        return TString("NULL");
    }
    if (node->IsCallable({"Just", "Unwrap", "AssumeStrict", "AssumeNonStrict"}) && node->ChildrenSize() >= 1) {
        return FormatApplyExpr(node->ChildPtr(0), argNames, predicate, depth + 1);
    }

    // The matched value of LIKE / MATCH / REGEXP: string conversions add nothing to read.
    std::function<std::optional<TString>(const TExprNode::TPtr&)> re2Value = [&](const TExprNode::TPtr& value) {
        if (value->IsCallable({"Just", "ToString", "SafeCast", "Convert", "Unwrap", "Coalesce"}) && value->ChildrenSize() >= 1) {
            return re2Value(value->ChildPtr(0));
        }
        return FormatApplyExpr(value, argNames, false, depth + 1);
    };
    if (node->IsCallable("Not") && node->ChildrenSize() == 1) {
        if (auto re2 = TryFormatRe2Match(node->ChildPtr(0), re2Value, true)) {
            return re2;
        }
        return TStringBuilder() << "NOT " << FormatApplyOperand(node->ChildPtr(0), argNames, depth);
    }
    if (auto re2 = TryFormatRe2Match(node, re2Value, false)) {
        return re2;
    }

    if (IsApplyLogical(*node)) {
        const bool isXor = node->IsCallable("Xor");
        TVector<TString> parts;
        for (const auto& child : node->Children()) {
            TString part = FormatApplyExpr(child, argNames, predicate && !isXor, depth + 1).value_or(TString(UnknownOlapOperand));
            if (IsApplyLogical(*child) && child->ChildrenSize() > 1) {
                part = TStringBuilder() << '(' << part << ')';
            }
            parts.push_back(std::move(part));
        }
        return JoinStrings(parts, isXor ? " XOR " : (node->IsCallable("And") ? " AND " : " OR "));
    }
    if (node->IsCallable("Coalesce") && node->ChildrenSize() == 2) {
        if (predicate && IsBoolFalse(*node->Child(1))) {
            return FormatApplyExpr(node->ChildPtr(0), argNames, true, depth + 1);
        }
        return TStringBuilder() << "Coalesce(" << FormatApplyValue(node->ChildPtr(0), argNames, depth) << ", "
            << FormatApplyValue(node->ChildPtr(1), argNames, depth) << ')';
    }
    if (node->IsCallable("Exists") && node->ChildrenSize() == 1) {
        return TStringBuilder() << FormatApplyOperand(node->ChildPtr(0), argNames, depth) << " IS NOT NULL";
    }
    if (IsApplyInfix(*node)) {
        return TStringBuilder() << FormatApplyOperand(node->ChildPtr(0), argNames, depth) << ' ' << node->Content() << ' '
            << FormatApplyOperand(node->ChildPtr(1), argNames, depth);
    }
    if (node->IsCallable({"SafeCast", "StrictCast"}) && node->ChildrenSize() == 2) {
        if (const auto type = CastTypeName(*node->Child(1))) {
            return TStringBuilder() << "CAST(" << FormatApplyValue(node->ChildPtr(0), argNames, depth) << " AS " << *type << ')';
        }
    }

    TVector<TString> args;
    for (const auto& child : node->Children()) {
        args.push_back(child->IsAtom() ? TString(child->Content()) : FormatApplyValue(child, argNames, depth));
    }
    return TStringBuilder() << node->Content() << '(' << JoinStrings(args, ", ") << ')';
}

std::optional<TString> FormatOlapApply(const TKqpOlapApply& apply, const TOlapFormatOptions& opts, bool predicate) {
    const auto lambda = apply.Lambda();
    const auto& lambdaArgs = lambda.Args().Ref();
    const auto& applyArgs = *apply.Ref().Child(TKqpOlapApply::idx_Args);

    // Lambda parameter i is bound to KqpOlapApplyColumnArg i.
    THashMap<const TExprNode*, TString> argNames;
    for (ui32 i = 0; i < lambdaArgs.ChildrenSize() && i < applyArgs.ChildrenSize(); ++i) {
        if (const auto column = TMaybeNode<TKqpOlapApplyColumnArg>(applyArgs.ChildPtr(i))) {
            argNames.emplace(lambdaArgs.Child(i), MapColumn(TString(column.Cast().ColumnName().StringValue()), opts.ColumnNames));
        }
    }

    return FormatApplyExpr(lambda.Body().Ptr(), argNames, predicate, 0);
}

// predicate: the node sits where the scan keeps a row only on TRUE (the condition root, or under AND/OR).
// There NULL and false reject a row alike; under NOT or XOR, or as a value, they differ.
std::optional<TString> FormatOlapExpr(const TExprNode::TPtr& node, const TOlapFormatOptions& opts, bool predicate, ui32 depth);

TString FormatOlapValue(const TExprNode::TPtr& node, const TOlapFormatOptions& opts, ui32 depth) {
    return FormatOlapExpr(node, opts, false, depth + 1).value_or(TString(UnknownOlapOperand));
}

// Operands that are operations themselves get parentheses: `(a + 1) == 2`.
TString FormatOlapOperand(const TExprNode::TPtr& node, const TOlapFormatOptions& opts, ui32 depth) {
    auto text = FormatOlapValue(node, opts, depth);
    const auto op = OlapOperator(*node);
    const bool infix = (node->ChildrenSize() == 3 || node->ChildrenSize() == 4) && !op.empty() && op != "??" &&
        !SubstringFunctions().contains(op);
    if (infix || IsOlapLogical(*node)) {
        return TStringBuilder() << '(' << text << ')';
    }
    return text;
}

TString FormatOlapSubstring(TStringBuf op, const TExprNode::TPtr& value, const TExprNode::TPtr& pattern,
    const TOlapFormatOptions& opts, bool negated, ui32 depth)
{
    const auto text = FormatOlapOperand(value, opts, depth);
    // The negation is chosen here, never patched into the rendered text: the pattern may contain any words.
    if (const auto literal = GetStringLiteral(*pattern); literal && !HasLikeMetacharacters(*literal)) {
        const TString prefix = op == "starts_with" ? "" : "%";
        const TString suffix = op == "ends_with" ? "" : "%";
        return TStringBuilder() << text << (negated ? " NOT LIKE " : " LIKE ") << QuoteExplainString(prefix + *literal + suffix);
    }
    // A literal `%` or `_` would read as a LIKE wildcard: keep the function form.
    return TStringBuilder() << (negated ? "NOT " : "") << SubstringFunctions().at(TString(op))
        << '(' << text << ", " << FormatOlapValue(pattern, opts, depth) << ')';
}

std::optional<TString> FormatOlapOperation(const TExprNode::TPtr& node, const TOlapFormatOptions& opts, bool predicate, ui32 depth) {
    // KqpOlapFilterExists: '(column)
    if (node->ChildrenSize() == 1 && node->Child(0)->IsAtom()) {
        return TStringBuilder() << MapColumn(TString(node->Child(0)->Content()), opts.ColumnNames) << " IS NOT NULL";
    }
    const auto op = OlapOperator(*node);
    if (op.empty()) {
        return std::nullopt;
    }

    if (node->ChildrenSize() == 2) {
        const auto arg = node->ChildPtr(1);
        if (op == "just") {
            return FormatOlapExpr(arg, opts, predicate, depth + 1);
        }
        const auto operand = FormatOlapOperand(arg, opts, depth);
        if (op == "exists") {
            return TStringBuilder() << operand << " IS NOT NULL";
        }
        if (op == "empty") {
            return TStringBuilder() << operand << " IS NULL";
        }
        if (op == "not") {
            return TStringBuilder() << "NOT " << operand;
        }
        if (op == "minus") {
            return TStringBuilder() << '-' << operand;
        }
        return TStringBuilder() << op << '(' << operand << ')';
    }

    if (node->ChildrenSize() == 5 && op == "if") {
        return TStringBuilder() << "If(" << FormatOlapValue(node->ChildPtr(1), opts, depth) << ", "
            << FormatOlapValue(node->ChildPtr(2), opts, depth) << ", " << FormatOlapValue(node->ChildPtr(3), opts, depth) << ')';
    }

    if (node->ChildrenSize() != 3 && node->ChildrenSize() != 4) {
        return std::nullopt;
    }
    // '('op left right [type]): either side may be a column, a literal or a nested operation.
    const auto left = node->ChildPtr(1);
    const auto right = node->ChildPtr(2);
    if (op == "??") {
        if (predicate && IsBoolFalse(*right)) {
            return FormatOlapExpr(left, opts, true, depth + 1);
        }
        return TStringBuilder() << "Coalesce(" << FormatOlapValue(left, opts, depth) << ", " << FormatOlapValue(right, opts, depth) << ')';
    }
    if (SubstringFunctions().contains(op)) {
        return FormatOlapSubstring(op, left, right, opts, false, depth);
    }
    if (const auto it = ComparisonSigns().find(op); it != ComparisonSigns().end()) {
        return TStringBuilder() << FormatOlapOperand(left, opts, depth) << it->second << FormatOlapOperand(right, opts, depth);
    }
    if (op == "+" || op == "-" || op == "*" || op == "/" || op == "%") {
        return TStringBuilder() << FormatOlapOperand(left, opts, depth) << ' ' << op << ' ' << FormatOlapOperand(right, opts, depth);
    }
    return std::nullopt;
}

std::optional<TString> FormatOlapExpr(const TExprNode::TPtr& node, const TOlapFormatOptions& opts, bool predicate, ui32 depth) {
    if (!node || depth > MaxOlapFormatDepth) {
        return std::nullopt;
    }
    if (node->IsAtom()) {
        return MapColumn(TString(node->Content()), opts.ColumnNames);
    }
    if (const auto column = TMaybeNode<TKqpOlapApplyColumnArg>(node)) {
        return MapColumn(TString(column.Cast().ColumnName().StringValue()), opts.ColumnNames);
    }
    if (const auto json = TMaybeNode<TKqpOlapJsonOperationBase>(node); json && (TKqpOlapJsonValue::Match(node.Get()) || TKqpOlapJsonExists::Match(node.Get()))) {
        const auto path = FormatOlapLiteral(json.Cast().Path().Ref()).value_or(TString(UnknownOlapOperand));
        return TStringBuilder() << (TKqpOlapJsonValue::Match(node.Get()) ? "JSON_VALUE(" : "JSON_EXISTS(")
            << MapColumn(TString(json.Cast().Column().StringValue()), opts.ColumnNames) << ", " << path << ')';
    }
    if (node->IsCallable("Null")) {
        return TString("NULL");
    }
    if (node->IsCallable("Parameter") && node->ChildrenSize() >= 1 && node->Child(0)->IsAtom()) {
        return TString(node->Child(0)->Content());
    }

    if (const auto maybeNot = TMaybeNode<TKqpOlapNot>(node)) {
        const auto value = maybeNot.Cast().Value().Ptr();
        const auto op = OlapOperator(*value);
        if (SubstringFunctions().contains(op) && (value->ChildrenSize() == 3 || value->ChildrenSize() == 4)) {
            return FormatOlapSubstring(op, value->ChildPtr(1), value->ChildPtr(2), opts, true, depth);
        }
        return TStringBuilder() << "NOT (" << FormatOlapValue(value, opts, depth) << ')';
    }

    if (IsOlapLogical(*node)) {
        const bool isXor = TKqpOlapXor::Match(node.Get());
        TVector<TString> parts;
        for (const auto& child : node->Children()) {
            auto part = FormatOlapExpr(child, opts, predicate && !isXor, depth + 1);
            if (!part) {
                // An operand that cannot be rendered stays visible: dropping it would change the predicate.
                parts.emplace_back(UnknownOlapOperand);
                continue;
            }
            // Without parentheses `A OR (B AND C)` and `(A OR B) AND C` print identically.
            if (IsOlapLogical(*child) && child->ChildrenSize() > 1) {
                part = TStringBuilder() << '(' << *part << ')';
            }
            parts.push_back(std::move(*part));
        }
        const TString delim = TKqpOlapAnd::Match(node.Get()) ? " AND " : (isXor ? " XOR " : " OR ");
        return JoinStrings(parts, delim);
    }

    if (const auto olapApply = TMaybeNode<TKqpOlapApply>(node)) {
        auto text = FormatOlapApply(olapApply.Cast(), opts, predicate);
        if (text && opts.MarkApply) {
            text = TStringBuilder() << "OlapApply(" << *text << ')';
        }
        return text;
    }
    if (const auto olapUdf = TMaybeNode<TKqpOlapUdf>(node)) {
        return FormatOlapUdf(olapUdf.Cast(), opts);
    }

    if (node->IsList()) {
        return FormatOlapOperation(node, opts, predicate, depth);
    }
    return FormatOlapLiteral(*node);
}

bool IsOlapColumnAtomPosition(const TExprNode& node, ui32 index) {
    if (node.IsCallable("KqpOlapProjection")) {
        return index == TKqpOlapProjection::idx_ColumnName || index == TKqpOlapProjection::idx_OlapOperation;
    }
    if (node.IsCallable("KqpOlapFilter")) {
        return index == TKqpOlapFilter::idx_Condition;
    }
    if (node.IsCallable("KqpOlapNot") || node.IsCallable("KqpOlapAnd") ||
        node.IsCallable("KqpOlapOr") || node.IsCallable("KqpOlapXor")) {
        return true;
    }
    if (node.IsCallable("SafeCast")) {
        return index == TCoSafeCast::idx_Value;
    }
    if (node.IsCallable("KqpOlapApplyColumnArg")) {
        return index == TKqpOlapApplyColumnArg::idx_ColumnName;
    }

    if (node.IsCallable("KqpOlapJsonValue") || node.IsCallable("KqpOlapJsonExists")) {
        return index == TKqpOlapJsonValue::idx_Column;
    }

    if (!node.IsList()) {
        return false;
    }

    const auto size = node.ChildrenSize();
    if (size == 1) {
        return index == 0;
    }
    return size <= 5 && index > 0 && node.Child(0)->IsAtom();
}

TExprNode::TPtr RenameColumnAtom(const TExprNode::TPtr& atom, const THashMap<TString, TString>& renameMap, TExprContext& ctx) {
    const auto it = renameMap.find(TString(atom->Content()));
    return it == renameMap.end() ? atom : ctx.NewAtom(atom->Pos(), it->second);
}

TExprNode::TPtr RenameColumnsImpl(const TExprNode::TPtr& node, const THashMap<TString, TString>& renameMap,
    TExprContext& ctx, const TExprNode* rowArgument)
{
    if (!node) {
        return node;
    }

    if (node->IsLambda()) {
        // Kernel lambdas are handled separately below: their fields are user data.
        Y_ENSURE(node->Head().ChildrenSize() == 1);
        auto body = RenameColumnsImpl(node->TailPtr(), renameMap, ctx, &node->Head().Head());
        return body == node->TailPtr() ? node : ctx.ChangeChild(*node, 1, std::move(body));
    }

    if (node->IsCallable("Member")) {
        auto input = RenameColumnsImpl(node->HeadPtr(), renameMap, ctx, rowArgument);
        auto name = &node->Head() == rowArgument ? RenameColumnAtom(node->TailPtr(), renameMap, ctx) : node->TailPtr();
        return input == node->HeadPtr() && name == node->TailPtr()
            ? node : ctx.ChangeChildren(*node, {std::move(input), std::move(name)});
    }

    if (const auto column = TMaybeNode<TKqpOlapApplyColumnArg>(node)) {
        // Only the top-level fields describe bindings. Nested StructTypes are values.
        const auto rowType = column.Cast().TableRowType().Ptr();
        Y_ENSURE(rowType->IsCallable("StructType"), "Expected expanded OLAP input row type");
        auto items = rowType->ChildrenList();
        for (auto& item : items) {
            auto name = RenameColumnAtom(item->HeadPtr(), renameMap, ctx);
            if (name != item->HeadPtr()) {
                item = ctx.ChangeChild(*item, 0, std::move(name));
            }
        }
        auto type = items == rowType->ChildrenList() ? rowType : ctx.ChangeChildren(*rowType, std::move(items));
        auto name = RenameColumnAtom(column.Cast().ColumnName().Ptr(), renameMap, ctx);
        return type == rowType && name == column.Cast().ColumnName().Ptr()
            ? node : ctx.ChangeChildren(*node, {std::move(type), std::move(name)});
    }

    if (TCoDataCtor::Match(node.Get()) || TCoParameter::Match(node.Get()) || node->IsCallable("StructType")) {
        return node;
    }

    bool changed = false;
    auto children = node->ChildrenList();
    for (ui32 i = 0; i < children.size(); ++i) {
        // Apply's lambda operates on column values; its local fields and literal
        // lists are not table bindings. Only Args belongs to the OLAP namespace.
        if (TKqpOlapApply::Match(node.Get()) && i != TKqpOlapApply::idx_Args) {
            continue;
        }
        if (children[i]->IsAtom() && IsOlapColumnAtomPosition(*node, i)) {
            auto renamed = RenameColumnAtom(children[i], renameMap, ctx);
            if (renamed != children[i]) {
                children[i] = std::move(renamed);
                changed = true;
            }
            continue;
        }

        auto renamed = RenameColumnsImpl(children[i], renameMap, ctx, rowArgument);
        if (renamed != children[i]) {
            children[i] = std::move(renamed);
            changed = true;
        }
    }

    return changed ? ctx.ChangeChildren(*node, std::move(children)) : node;
}

} // anonymous namespace

TOlapFilterInspection TOlapFilterInspector::Inspect(const TExprNode::TPtr& node) {
    TOlapFilterInspection inspection;
    InspectOlapExpressionImpl(node, inspection);
    return inspection;
}

TOlapFilterInspection TOlapFilterInspector::InspectLambda(const TExprNode::TPtr& lambda) {
    TOlapFilterInspection inspection;
    if (!lambda) {
        return inspection;
    }

    try {
        InspectOlapExpressionImpl(lambda, inspection);
    } catch (...) {
        inspection.RequiresAllInputColumns = true;
    }
    return inspection;
}

TExprNode::TPtr TOlapFilterInspector::RenameColumns(
    const TExprNode::TPtr& node,
    const THashMap<TString, TString>& renameMap,
    TExprContext& ctx)
{
    if (renameMap.empty()) {
        return node;
    }
    return RenameColumnsImpl(node, renameMap, ctx, nullptr);
}

TString TOlapFilterInspector::Format(const TKqpOlapFilter& filter, const TOlapFormatOptions& options) {
    // Empty result = nothing readable; the RBO scan then falls back to the original predicate.
    auto result = FormatOlapExpr(filter.Condition().Ptr(), options, true, 0).value_or(TString());
    if (auto maybeInnerFilter = TMaybeNode<TKqpOlapFilter>(filter.Input().Ptr())) {
        // Stacked filters are a conjunction.
        auto inner = Format(maybeInnerFilter.Cast(), options);
        if (inner.empty() && result.empty()) {
            return {};
        }
        return TStringBuilder() << '(' << (inner.empty() ? TString(UnknownOlapOperand) : inner) << ") AND ("
            << (result.empty() ? TString(UnknownOlapOperand) : result) << ')';
    }
    return result;
}

TOlapFilterInspection InspectOlapExpression(const TExprNode::TPtr& node) {
    return TOlapFilterInspector::Inspect(node);
}

TOlapFilterInspection InspectOlapProcessLambda(const TExprNode::TPtr& lambda) {
    return TOlapFilterInspector::InspectLambda(lambda);
}

TString FormatOlapFilter(const TKqpOlapFilter& filter, const TOlapFormatOptions& options) {
    return TOlapFilterInspector::Format(filter, options);
}

TString QuoteExplainString(TStringBuf value) {
    // Escapes quotes, control and non-UTF-8 bytes; EscapeArbitraryAtom emits the surrounding quotes itself.
    TStringStream out;
    EscapeArbitraryAtom(value, '"', &out);
    return out.Str();
}

bool HasLikeMetacharacters(TStringBuf value) {
    return value.Contains('%') || value.Contains('_') || value.Contains('\\');
}

TString FormatTemporalLiteral(TStringBuf type, TStringBuf value) {
    ui64 offset = 0;
    if (!TryFromString(value, offset)) {
        return TStringBuilder() << type << "(" << value << ")";
    }
    // Datetime must be tested before Date: both share the prefix.
    TString iso;
    if (type.StartsWith("Datetime")) {
        iso = TInstant::Seconds(offset).ToStringUpToSeconds();
    } else if (type.StartsWith("Date")) {
        iso = TInstant::Days(offset).FormatGmTime("%Y-%m-%d");
    } else if (type.StartsWith("Timestamp")) {
        iso = TInstant::MicroSeconds(offset).ToString();
    } else {
        return TStringBuilder() << type << "(" << value << ")";
    }
    return TStringBuilder() << type << "(\"" << iso << "\")";
}

std::optional<TString> TryFormatRe2Match(
    const TExprNode::TPtr& node,
    const std::function<std::optional<TString>(const TExprNode::TPtr&)>& formatValue,
    bool negated)
{
    if (!node || !node->IsCallable("Apply") || node->ChildrenSize() < 2) {
        return std::nullopt;
    }
    const TExprNode* udf = StripAssumeStrict(node->Child(0));
    if (!udf->IsCallable("Udf") || udf->ChildrenSize() < 2 || !udf->Child(0)->IsAtom()) {
        return std::nullopt;
    }
    const auto udfName = udf->Child(0)->Content();
    if (udfName != "Re2.Match" && udfName != "Re2.Grep") {
        return std::nullopt;
    }
    const TExprNode* config = udf->Child(1);
    if (!config->IsList() || config->ChildrenSize() < 1) {
        return std::nullopt;
    }

    const TExprNode* patternNode = config->Child(0);
    bool fromLike = false;
    if (patternNode->IsCallable("Apply") && patternNode->ChildrenSize() == 2) {
        const TExprNode* patternUdf = StripAssumeStrict(patternNode->Child(0));
        if (!patternUdf->IsCallable("Udf") || patternUdf->ChildrenSize() < 1 || !patternUdf->Child(0)->IsAtom() ||
            patternUdf->Child(0)->Content() != "Re2.PatternFromLike")
        {
            return std::nullopt;
        }
        fromLike = true;
        patternNode = patternNode->Child(1);
    }
    const auto pattern = GetStringLiteral(*patternNode);
    if (!pattern) {
        return std::nullopt;
    }
    const auto value = formatValue(node->ChildPtr(1));
    if (!value) {
        return std::nullopt;
    }

    const bool caseInsensitive = config->ChildrenSize() > 1 && HasCaseInsensitiveOption(*config->Child(1));
    if (!fromLike && caseInsensitive) {
        // No infix YQL form carries the option; let the caller fall back.
        return std::nullopt;
    }
    // YQL: MATCH -> Re2.Match (full match), REGEXP -> Re2.Grep (substring search).
    const TString op = fromLike ? (caseInsensitive ? "ILIKE" : "LIKE") : (udfName == "Re2.Match" ? "MATCH" : "REGEXP");
    return TStringBuilder() << *value << (negated ? " NOT " : " ") << op << ' ' << QuoteExplainString(*pattern);
}

} // namespace NKikimr::NKqp::NOpt
