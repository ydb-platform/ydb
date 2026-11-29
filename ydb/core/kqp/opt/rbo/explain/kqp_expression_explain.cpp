#include "../kqp_expression.h"
#include "../kqp_olap_expr_inspection.h"

#include <yql/essentials/ast/yql_ast_escaping.h>

#include <util/stream/str.h>
#include <util/generic/algorithm.h>
#include <util/generic/hash_set.h>
#include <util/string/cast.h>

namespace NKikimr::NKqp {
namespace {

using namespace NYql::NNodes;

TString QuoteString(TStringBuf value) {
    // EscapeArbitraryAtom emits the surrounding quote characters itself.
    TStringStream out;
    EscapeArbitraryAtom(value, '"', &out);
    return out.Str();
}

std::optional<TString> FormatSimpleExpression(TExprNode::TPtr node, const TExprNode* row, const TInfoUnitRegistry& registry, ui32 depth = 0);

constexpr ui32 MaxFormatDepth = 32;
constexpr size_t MaxInListItems = 10;

void CollectColumnNames(const TExprNode::TPtr& node, const TExprNode* row, const TInfoUnitRegistry& registry,
    TVector<TString>& names, THashSet<const TExprNode*>& visited, ui32 depth = 0)
{
    // visited: expressions are DAGs, shared subtrees would otherwise be walked repeatedly.
    if (!node || depth > 64 || !visited.insert(node.Get()).second) {
        return;
    }
    if (node->IsCallable("Member") && node->ChildrenSize() == 2 && node->Child(1)->IsAtom()) {
        TString name = node->Child(0) == row ? registry.GetDisplayName(GetMemberId(*node)) : TString(node->Child(1)->Content());
        if (Find(names, name) == names.end()) {
            names.push_back(std::move(name));
        }
        return;
    }
    for (const auto& child : node->Children()) {
        CollectColumnNames(child, row, registry, names, visited, depth + 1);
    }
}

// Fallback for a sub-expression the formatter does not understand: name only the columns it reads.
TString FormatDependencies(const TExprNode::TPtr& node, const TExprNode* row, const TInfoUnitRegistry& registry) {
    TVector<TString> names;
    THashSet<const TExprNode*> visited;
    CollectColumnNames(node, row, registry, names, visited);
    if (names.empty()) {
        return "<expr>";
    }
    TStringBuilder text;
    text << "<expr on: ";
    TStringBuf separator;
    for (const auto& name : names) {
        text << separator << name;
        separator = ",";
    }
    return text << ">";
}

std::optional<TString> GetStringLiteral(const TExprNode::TPtr& node) {
    auto current = node;
    while (current->IsCallable("Just") && current->ChildrenSize() == 1) {
        current = current->ChildPtr(0);
    }
    if (current->IsCallable({"String", "Utf8"}) && current->ChildrenSize() >= 1 && current->Child(0)->IsAtom()) {
        return TString(current->Child(0)->Content());
    }
    return std::nullopt;
}

std::optional<TExprNode::TListType> GetListItems(const TExprNode::TPtr& node) {
    auto current = node;
    while (current->IsCallable({"Just", "ToDict", "ToSet", "DictKeys"}) && current->ChildrenSize() >= 1) {
        current = current->ChildPtr(0);
    }
    if (current->IsCallable({"AsList", "AsSet"})) {
        return current->ChildrenList();
    }
    if (current->IsCallable("List") && current->ChildrenSize() >= 1) {
        // List(<type>, items...)
        auto items = current->ChildrenList();
        items.erase(items.begin());
        return items;
    }
    if (current->IsList()) {
        return current->ChildrenList();
    }
    return std::nullopt;
}

std::optional<TString> FormatInList(const TExprNode::TPtr& lookup, const TExprNode::TPtr& collection,
    const TExprNode* row, const TInfoUnitRegistry& registry, ui32 depth)
{
    auto items = GetListItems(collection);
    auto value = FormatSimpleExpression(lookup, row, registry, depth + 1);
    if (!items || !value) {
        return std::nullopt;
    }
    TStringBuilder result;
    result << *value << " IN (";
    for (size_t i = 0; i < items->size() && i < MaxInListItems; ++i) {
        auto item = FormatSimpleExpression((*items)[i], row, registry, depth + 1);
        if (!item) {
            return std::nullopt;
        }
        result << (i ? ", " : "") << *item;
    }
    if (items->size() > MaxInListItems) {
        result << ", ... " << items->size() << " items";
    }
    return result << ")";
}

std::optional<TString> FormatStringPredicate(const TExprNode::TPtr& node, const TExprNode* row, const TInfoUnitRegistry& registry, ui32 depth) {
    if (node->ChildrenSize() != 2) {
        return std::nullopt;
    }
    auto value = FormatSimpleExpression(node->ChildPtr(0), row, registry, depth + 1);
    if (!value) {
        return std::nullopt;
    }
    if (auto pattern = GetStringLiteral(node->ChildPtr(1))) {
        const auto callable = node->Content();
        const TString prefix = callable == "StartsWith" ? "" : "%";
        const TString suffix = callable == "EndsWith" ? "" : "%";
        return TStringBuilder() << *value << " LIKE " << QuoteString(prefix + *pattern + suffix);
    }
    auto pattern = FormatSimpleExpression(node->ChildPtr(1), row, registry, depth + 1);
    if (!pattern) {
        return std::nullopt;
    }
    return TStringBuilder() << node->Content() << "(" << *value << ", " << *pattern << ")";
}

std::optional<TString> FormatRe2Match(const TExprNode::TPtr& node, const TExprNode* row, const TInfoUnitRegistry& registry, ui32 depth, bool negated) {
    return NOpt::TryFormatRe2Match(node, [&](const TExprNode::TPtr& value) {
        return FormatSimpleExpression(value, row, registry, depth + 1);
    }, negated);
}

// Readable rendering for callables without a dedicated case, e.g. Substring(c_phone, 0, 2).
std::optional<TString> FormatGenericCallable(const TExprNode::TPtr& node, const TExprNode* row, const TInfoUnitRegistry& registry, ui32 depth) {
    if (node->ChildrenSize() == 0) {
        return node->IsCallable("Null") ? TString("NULL") : TString(node->Content());
    }
    if (node->ChildrenSize() > 8 || node->IsCallable({"Apply", "Udf", "NamedApply", "Lambda"})) {
        return std::nullopt;
    }
    TStringBuilder result;
    result << node->Content() << "(";
    TStringBuf separator;
    for (const auto& child : node->Children()) {
        auto arg = FormatSimpleExpression(child, row, registry, depth + 1);
        if (!arg) {
            return std::nullopt;
        }
        result << separator << *arg;
        separator = ", ";
    }
    return result << ")";
}

bool IsBinaryCallable(TStringBuf callable) {
    return callable == "+" || callable == "-" || callable == "*" || callable == "/" || callable == "%" ||
        callable == "==" || callable == "!=" || callable == "<" || callable == "<=" || callable == ">" || callable == ">=" ||
        callable == "DecimalAdd" || callable == "DecimalSub" || callable == "DecimalMul" || callable == "DecimalDiv";
}

TString GetBinaryOperator(TStringBuf callable) {
    if (callable == "DecimalAdd") {
        return "+";
    }
    if (callable == "DecimalSub") {
        return "-";
    }
    if (callable == "DecimalMul") {
        return "*";
    }
    if (callable == "DecimalDiv") {
        return "/";
    }
    return TString(callable);
}

TString GetLogicOperator(TStringBuf callable) {
    if (callable == "And") {
        return "AND";
    }
    if (callable == "Or") {
        return "OR";
    }
    if (callable == "Xor") {
        return "XOR";
    }
    return TString(callable);
}

bool NeedParens(TExprNode::TPtr node) {
    return node->IsCallable() && (IsBinaryCallable(node->Content()) || node->IsCallable({"And", "Or", "Xor"}));
}

std::optional<TString> FormatAtomLiteral(TExprNode::TPtr node) {
    if (!node->IsCallable() || node->ChildrenSize() == 0 || !node->Child(0)->IsAtom()) {
        return {};
    }

    const auto callable = node->Content();
    const auto value = node->Child(0)->Content();
    if (callable == "String" || callable == "Utf8") {
        return QuoteString(value);
    }
    if (callable == "Bool") {
        return ToString(value);
    }
    if (callable == "Date" || callable == "Datetime" || callable == "Timestamp") {
        return TStringBuilder() << callable << "(" << value << ")";
    }
    if (callable == "Decimal") {
        return ToString(value);
    }
    if (callable == "Int8" || callable == "Int16" || callable == "Int32" || callable == "Int64" ||
        callable == "Uint8" || callable == "Uint16" || callable == "Uint32" || callable == "Uint64" ||
        callable == "Float" || callable == "Double")
    {
        return ToString(value);
    }

    return {};
}

std::optional<TString> FormatSimpleBinary(TExprNode::TPtr node, const TExprNode* row, const TInfoUnitRegistry& registry, ui32 depth) {
    if (node->ChildrenSize() != 2) {
        return {};
    }

    auto left = FormatSimpleExpression(node->ChildPtr(0), row, registry, depth + 1);
    auto right = FormatSimpleExpression(node->ChildPtr(1), row, registry, depth + 1);
    if (!left || !right) {
        return {};
    }

    if (NeedParens(node->ChildPtr(0))) {
        left = TStringBuilder() << "(" << *left << ")";
    }
    if (NeedParens(node->ChildPtr(1))) {
        right = TStringBuilder() << "(" << *right << ")";
    }

    return TStringBuilder() << *left << " " << GetBinaryOperator(node->Content()) << " " << *right;
}

std::optional<TString> FormatSimpleLogic(TExprNode::TPtr node, const TExprNode* row, const TInfoUnitRegistry& registry, ui32 depth) {
    TVector<TString> parts;
    for (const auto& child : node->Children()) {
        // One unreadable operand must not hide the readable ones: fall back per operand.
        auto part = FormatSimpleExpression(child, row, registry, depth + 1);
        if (part && child->IsCallable({"And", "Or", "Xor"}) && child->Content() != node->Content()) {
            part = TStringBuilder() << "(" << *part << ")";
        }
        parts.push_back(part ? *part : FormatDependencies(child, row, registry));
    }

    TStringBuilder result;
    const auto logicOp = GetLogicOperator(node->Content());
    for (size_t i = 0; i < parts.size(); ++i) {
        if (i != 0) {
            result << " " << logicOp << " ";
        }
        result << parts[i];
    }
    return result;
}

std::optional<TString> FormatSimpleExpression(TExprNode::TPtr node, const TExprNode* row, const TInfoUnitRegistry& registry, ui32 depth) {
    if (!node || depth > MaxFormatDepth) {
        return {};
    }
    if (node->IsLambda()) {
        return node->ChildrenSize() >= 2 ? FormatSimpleExpression(node->ChildPtr(1), row, registry, depth + 1) : std::optional<TString>();
    }
    if (!node->IsCallable()) {
        return {};
    }
    if (auto literal = FormatAtomLiteral(node)) {
        return literal;
    }
    if (node->IsCallable("Member")) {
        if (node->ChildrenSize() == 2 && node->Child(1)->IsAtom()) {
            if (node->Child(0) == row) {
                return registry.GetDisplayName(GetMemberId(*node));
            }
            return TString(node->Child(1)->Content());
        }
        return {};
    }
    if (node->IsCallable({"SafeCast", "Just", "Unwrap", "Convert"})) {
        return node->ChildrenSize() >= 1 ? FormatSimpleExpression(node->ChildPtr(0), row, registry, depth + 1) : std::optional<TString>();
    }
    if (node->IsCallable("Coalesce")) {
        if (node->ChildrenSize() != 2) {
            return {};
        }
        auto value = FormatSimpleExpression(node->ChildPtr(0), row, registry, depth + 1);
        if (value && node->Child(1)->IsCallable("Bool") && node->Child(1)->ChildrenSize() >= 1 &&
            node->Child(1)->Child(0)->Content() == "false")
        {
            // Coalesce(pred, false) is how a nullable predicate reaches WHERE; it filters exactly like pred.
            return value;
        }
        auto fallback = FormatSimpleExpression(node->ChildPtr(1), row, registry, depth + 1);
        if (!value || !fallback) {
            return {};
        }
        return TStringBuilder() << "Coalesce(" << *value << ", " << *fallback << ")";
    }
    if (IsBinaryCallable(node->Content())) {
        return FormatSimpleBinary(node, row, registry, depth);
    }
    if (node->IsCallable({"And", "Or", "Xor"})) {
        return FormatSimpleLogic(node, row, registry, depth);
    }
    if (node->IsCallable("Not")) {
        if (node->ChildrenSize() != 1) {
            return {};
        }
        if (auto notLike = FormatRe2Match(node->ChildPtr(0), row, registry, depth, true)) {
            return notLike;
        }
        auto value = FormatSimpleExpression(node->ChildPtr(0), row, registry, depth + 1);
        if (!value) {
            return {};
        }
        if (NeedParens(node->ChildPtr(0))) {
            return TStringBuilder() << "NOT (" << *value << ")";
        }
        return TStringBuilder() << "NOT " << *value;
    }
    if (node->IsCallable("SqlIn") && node->ChildrenSize() >= 2) {
        // SqlIn(collection, lookup, options)
        return FormatInList(node->ChildPtr(1), node->ChildPtr(0), row, registry, depth);
    }
    if (node->IsCallable({"Contains", "DictContains", "ListHas"}) && node->ChildrenSize() == 2) {
        if (auto in = FormatInList(node->ChildPtr(1), node->ChildPtr(0), row, registry, depth)) {
            return in;
        }
    }
    if (node->IsCallable({"StartsWith", "EndsWith", "StringContains"})) {
        return FormatStringPredicate(node, row, registry, depth);
    }
    if (node->IsCallable("Exists") && node->ChildrenSize() == 1) {
        auto value = FormatSimpleExpression(node->ChildPtr(0), row, registry, depth + 1);
        return value ? std::optional<TString>(TStringBuilder() << *value << " IS NOT NULL") : std::nullopt;
    }
    if (node->IsCallable("Apply")) {
        return FormatRe2Match(node, row, registry, depth, false);
    }

    return FormatGenericCallable(node, row, registry, depth);
}

TString FormatExpressionDependencies(const TExpression& expr, const TInfoUnitRegistry& registry) {
    const auto& deps = expr.GetInputIUs(true, true);
    if (deps.Empty()) {
        return "<expr>";
    }
    TStringBuilder text;
    text << "<expr depends on: ";
    TStringBuf separator;
    for (const auto id : deps) {
        text << separator << registry.GetDisplayName(id);
        separator = ",";
    }
    return text << ">";
}

} // namespace

TString TExpression::ToExplainString(const TInfoUnitRegistry& registry) const {
    const auto* row = Node && Node->IsLambda() && Node->Head().ChildrenSize() == 1 ? &Node->Head().Head() : nullptr;
    if (auto simple = FormatSimpleExpression(Node, row, registry)) {
        return *simple;
    }
    return FormatExpressionDependencies(*this, registry);
}

} // namespace NKikimr::NKqp
