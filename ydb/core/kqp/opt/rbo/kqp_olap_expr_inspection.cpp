#include "kqp_olap_expr_inspection.h"

#include <ydb/library/yql/utils/plan/plan_utils.h>

#include <yql/essentials/core/expr_nodes/yql_expr_nodes.h>
#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_opt_utils.h>

#include <util/generic/hash.h>
#include <util/string/printf.h>
#include <util/string/subst.h>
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

const THashMap<TString, TString>& SubstringFormats() {
    static const THashMap<TString, TString> formats = {
        {"string_contains", "%s LIKE \"%%%s%%\""},
        {"starts_with", "%s LIKE \"%s%%\""},
        {"ends_with", "%s LIKE \"%%%s\""}
    };
    return formats;
}

bool IsAtomListComparison(const TCoAtomList& list, TString* columnName = nullptr) {
    const auto listPtr = list.Ptr();
    const size_t listSize = listPtr->Children().size();
    if (listSize != 3 && listSize != 4) {
        return false;
    }

    const auto op = TString(listPtr->Child(0)->Content());
    if (!ComparisonSigns().contains(op) && !SubstringFormats().contains(op)) {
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

TString AtomListValue(const TExprNode& node, bool quoteString) {
    // Optional literal in the OLAP program: '('just <literal>)
    if (node.IsList() && node.ChildrenSize() == 2 && node.Child(0)->IsAtom() && node.Child(0)->Content() == "just") {
        return AtomListValue(*node.Child(1), quoteString);
    }
    if (node.ChildrenSize() >= 1) {
        auto value = TString(node.Child(0)->Content());
        const TStringBuf type = node.Content();
        if (quoteString && (type == "String" || type == "Utf8")) {
            value = TStringBuilder() << '"' << value << '"';
        } else if (type.StartsWith("Date") || type.StartsWith("Datetime") || type.StartsWith("Timestamp") || type.StartsWith("Interval")) {
            value = TStringBuilder() << type << '(' << value << ')';
        }
        return value;
    }

    if (node.ChildrenSize() == 0 && node.Content()) {
        return TString(node.Content());
    }

    return {};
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
    const TExprNode* current = &node;
    while (current->IsCallable("Just") && current->ChildrenSize() == 1) {
        current = current->Child(0);
    }
    if (current->IsCallable({"String", "Utf8"}) && current->ChildrenSize() >= 1 && current->Child(0)->IsAtom()) {
        return TString(current->Child(0)->Content());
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

std::optional<TString> FormatOlapApply(const TKqpOlapApply& apply, const TOlapFormatOptions& opts) {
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

    // std::function so the lambda can call itself recursively; captures argNames by reference (lives for this call only).
    std::function<std::optional<TString>(const TExprNode::TPtr&)> formatValue =
        [&](const TExprNode::TPtr& value) -> std::optional<TString> {
            if (value->IsCallable({"Just", "ToString", "SafeCast", "Convert", "Unwrap", "Coalesce"}) && value->ChildrenSize() >= 1) {
                return formatValue(value->ChildPtr(0));
            }
            if (const auto it = argNames.find(value.Get()); it != argNames.end()) {
                return it->second;
            }
            auto pretty = NPlanUtils::PrettyExprStr(TExprBase(value));
            return pretty.empty() ? std::nullopt : std::optional<TString>(pretty);
        };

    auto body = lambda.Body().Ptr();
    if (body->IsCallable("Coalesce") && body->ChildrenSize() == 2) {
        body = body->ChildPtr(0);
    }
    bool negated = false;
    if (body->IsCallable("Not") && body->ChildrenSize() == 1) {
        negated = true;
        body = body->ChildPtr(0);
    }
    if (auto like = TryFormatRe2Match(body, formatValue, negated)) {
        return like;
    }
    try {
        return NPlanUtils::ExtractPredicate(lambda).Body;
    } catch (...) {
        return std::nullopt;
    }
}

TString FormatOlapFilterExpr(const TExprNode::TPtr& node, const TOlapFormatOptions& opts) {
    if (!node) {
        return {};
    }

    TVector<TString> parts;
    if (auto maybeNot = TMaybeNode<TKqpOlapNot>(node)) {
        const auto value = maybeNot.Cast().Value().Ptr();
        if (auto maybeList = TMaybeNode<TCoAtomList>(value)) {
            TString columnName;
            const TString op(value->Child(0)->Content());
            if (IsAtomListComparison(maybeList.Cast(), &columnName) && SubstringFormats().contains(op)) {
                // NOT starts_with(...) -> `col NOT LIKE "p%"`
                columnName = MapColumn(columnName, opts.ColumnNames);
                const auto pattern = AtomListValue(*value->Child(2), false);
                auto text = Sprintf(SubstringFormats().at(op).c_str(), columnName.c_str(), pattern.c_str());
                SubstGlobal(text, " LIKE ", " NOT LIKE ");
                return text;
            }
        }
        const auto inner = FormatOlapFilterExpr(value, opts);
        return inner.empty() ? inner : TString(TStringBuilder() << "NOT (" << inner << ')');
    } else if (node->IsList() && node->ChildrenSize() >= 2 &&
        node->Child(0)->IsAtom() && node->Child(0)->Content() == "??")
    {
        // '('?? <pred> <default>): nullable predicate coalesced to false; filters like <pred>.
        return FormatOlapFilterExpr(node->ChildPtr(1), opts);
    } else if (auto maybeList = TMaybeNode<TCoAtomList>(node)) {
        auto listPtr = maybeList.Cast().Ptr();
        TString columnName;
        if (IsAtomListComparison(maybeList.Cast(), &columnName)) {
            columnName = MapColumn(columnName, opts.ColumnNames);
            const auto op = TString(listPtr->Child(0)->Content());

            if (ComparisonSigns().contains(op)) {
                const auto value = AtomListValue(*listPtr->Child(2), true);
                return TStringBuilder() << columnName << ComparisonSigns().at(op) << value;
            }
            if (SubstringFormats().contains(op)) {
                const auto value = AtomListValue(*listPtr->Child(2), false);
                return Sprintf(SubstringFormats().at(op).c_str(), columnName.c_str(), value.c_str());
            }
        }
    } else if (auto olapApply = TMaybeNode<TKqpOlapApply>(node)) {
        auto text = FormatOlapApply(olapApply.Cast(), opts).value_or(TString());
        if (opts.MarkApply && !text.empty()) {
            text = TStringBuilder() << "OlapApply(" << text << ')';
        }
        return text;
    } else if (auto olapUdf = TMaybeNode<TKqpOlapUdf>(node)) {
        return FormatOlapUdf(olapUdf.Cast(), opts);
    }

    const bool isLogical = TKqpOlapAnd::Match(node.Get()) || TKqpOlapOr::Match(node.Get()) || TKqpOlapXor::Match(node.Get());
    for (const auto& child : node->Children()) {
        auto childStr = FormatOlapFilterExpr(child, opts);
        if (childStr.empty()) {
            continue;
        }
        // Without parentheses `A OR (B AND C)` and `(A OR B) AND C` print identically.
        const bool childIsLogical = TKqpOlapAnd::Match(child.Get()) || TKqpOlapOr::Match(child.Get()) || TKqpOlapXor::Match(child.Get());
        if (isLogical && childIsLogical && child->ChildrenSize() > 1) {
            childStr = TStringBuilder() << '(' << childStr << ')';
        }
        parts.push_back(std::move(childStr));
    }

    TString delim = " ";
    if (TMaybeNode<TKqpOlapAnd>(node)) {
        delim = " AND ";
    } else if (TMaybeNode<TKqpOlapOr>(node)) {
        delim = " OR ";
    }
    return JoinStrings(parts, delim);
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
    auto result = FormatOlapFilterExpr(filter.Condition().Ptr(), options);
    if (auto maybeInnerFilter = TMaybeNode<TKqpOlapFilter>(filter.Input().Ptr())) {
        return TStringBuilder() << '(' << Format(maybeInnerFilter.Cast(), options) << ") AND (" << result << ')';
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
    const TString op = fromLike ? (caseInsensitive ? "ILIKE" : "LIKE") : "REGEXP";
    return TStringBuilder() << *value << (negated ? " NOT " : " ") << op << " \"" << *pattern << '"';
}

} // namespace NKikimr::NKqp::NOpt
