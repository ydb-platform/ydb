#include "../kqp_expression.h"
#include "../kqp_olap_expr_inspection.h"

#include <util/generic/algorithm.h>
#include <util/generic/hash_set.h>
#include <util/string/cast.h>

namespace NKikimr::NKqp {
namespace {

using namespace NYql::NNodes;

constexpr ui32 MaxFormatDepth = 32;
constexpr size_t MaxInListItems = 10;
// Expressions are DAGs: a shared subtree is rendered once per path that reaches it, so depth alone
// does not bound the work. Past these limits the caller prints the dependency summary instead.
constexpr ui32 MaxFormatVisits = 2000;
constexpr size_t MaxExplainLength = 4096;

struct TFormatState {
    const TExprNode* Row;
    const TInfoUnitRegistry& Registry;
    ui32 VisitsLeft = MaxFormatVisits;
};

// predicate: the node sits where a row is kept only on TRUE (the filter root, or under AND/OR of it).
// There NULL and false reject a row alike; under NOT or XOR, or as a projected value, they differ.
std::optional<TString> FormatSimpleExpression(TExprNode::TPtr node, TFormatState& state, ui32 depth = 0, bool predicate = false);

void CollectColumnNames(const TExprNode::TPtr& node, const TFormatState& state,
    TVector<TString>& names, THashSet<const TExprNode*>& visited, ui32 depth = 0)
{
    // visited: expressions are DAGs, shared subtrees would otherwise be walked repeatedly.
    if (!node || depth > 64 || !visited.insert(node.Get()).second) {
        return;
    }
    if (node->IsCallable("Member") && node->ChildrenSize() == 2 && node->Child(1)->IsAtom()) {
        TString name = node->Child(0) == state.Row ? state.Registry.GetDisplayName(GetMemberId(*node)) : TString(node->Child(1)->Content());
        if (Find(names, name) == names.end()) {
            names.push_back(std::move(name));
        }
        return;
    }
    for (const auto& child : node->Children()) {
        CollectColumnNames(child, state, names, visited, depth + 1);
    }
}

// Fallback for a sub-expression the formatter does not understand: name only the columns it reads.
TString FormatDependencies(const TExprNode::TPtr& node, const TFormatState& state) {
    TVector<TString> names;
    THashSet<const TExprNode*> visited;
    CollectColumnNames(node, state, names, visited);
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

bool IsBoolFalse(const TExprNode& node) {
    return node.IsCallable("Bool") && node.ChildrenSize() >= 1 && node.Child(0)->IsAtom() &&
        (node.Child(0)->Content() == "false" || node.Child(0)->Content() == "0");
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

std::optional<TString> FormatInList(const TExprNode::TPtr& lookup, const TExprNode::TPtr& collection, TFormatState& state, ui32 depth) {
    auto items = GetListItems(collection);
    auto value = FormatSimpleExpression(lookup, state, depth + 1);
    if (!items || !value) {
        return std::nullopt;
    }
    TStringBuilder result;
    result << *value << " IN (";
    for (size_t i = 0; i < items->size() && i < MaxInListItems; ++i) {
        auto item = FormatSimpleExpression((*items)[i], state, depth + 1);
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

std::optional<TString> FormatStringPredicate(const TExprNode::TPtr& node, TFormatState& state, ui32 depth) {
    if (node->ChildrenSize() != 2) {
        return std::nullopt;
    }
    auto value = FormatSimpleExpression(node->ChildPtr(0), state, depth + 1);
    if (!value) {
        return std::nullopt;
    }
    // A literal `%` or `_` would read as a LIKE wildcard: such patterns keep the function form below.
    if (auto pattern = GetStringLiteral(node->ChildPtr(1)); pattern && !NOpt::HasLikeMetacharacters(*pattern)) {
        const auto callable = node->Content();
        const TString prefix = callable == "StartsWith" ? "" : "%";
        const TString suffix = callable == "EndsWith" ? "" : "%";
        return TStringBuilder() << *value << " LIKE " << NOpt::QuoteExplainString(prefix + *pattern + suffix);
    }
    auto pattern = FormatSimpleExpression(node->ChildPtr(1), state, depth + 1);
    if (!pattern) {
        return std::nullopt;
    }
    return TStringBuilder() << node->Content() << "(" << *value << ", " << *pattern << ")";
}

std::optional<TString> FormatRe2Match(const TExprNode::TPtr& node, TFormatState& state, ui32 depth, bool negated) {
    return NOpt::TryFormatRe2Match(node, [&](const TExprNode::TPtr& value) {
        return FormatSimpleExpression(value, state, depth + 1);
    }, negated);
}

// Readable rendering for callables without a dedicated case, e.g. Substring(c_phone, 0, 2).
std::optional<TString> FormatGenericCallable(const TExprNode::TPtr& node, TFormatState& state, ui32 depth) {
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
        auto arg = FormatSimpleExpression(child, state, depth + 1);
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
        return NOpt::QuoteExplainString(value);
    }
    if (callable == "Bool") {
        return ToString(value);
    }
    if (callable == "Date" || callable == "Datetime" || callable == "Timestamp") {
        return NOpt::FormatTemporalLiteral(callable, value);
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

std::optional<TString> FormatSimpleBinary(TExprNode::TPtr node, TFormatState& state, ui32 depth) {
    if (node->ChildrenSize() != 2) {
        return {};
    }

    auto left = FormatSimpleExpression(node->ChildPtr(0), state, depth + 1);
    auto right = FormatSimpleExpression(node->ChildPtr(1), state, depth + 1);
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

std::optional<TString> FormatSimpleLogic(TExprNode::TPtr node, TFormatState& state, ui32 depth, bool predicate) {
    const bool childPredicate = predicate && !node->IsCallable("Xor");
    TVector<TString> parts;
    for (const auto& child : node->Children()) {
        // One unreadable operand must not hide the readable ones: fall back per operand.
        auto part = FormatSimpleExpression(child, state, depth + 1, childPredicate);
        if (part && child->IsCallable({"And", "Or", "Xor"}) && child->Content() != node->Content()) {
            part = TStringBuilder() << "(" << *part << ")";
        }
        parts.push_back(part ? *part : FormatDependencies(child, state));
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

std::optional<TString> FormatSimpleExpression(TExprNode::TPtr node, TFormatState& state, ui32 depth, bool predicate) {
    if (!node || depth > MaxFormatDepth || state.VisitsLeft == 0) {
        return {};
    }
    --state.VisitsLeft;
    if (node->IsLambda()) {
        return node->ChildrenSize() >= 2 ? FormatSimpleExpression(node->ChildPtr(1), state, depth + 1, predicate) : std::optional<TString>();
    }
    if (!node->IsCallable()) {
        return {};
    }
    if (auto literal = FormatAtomLiteral(node)) {
        return literal;
    }
    if (node->IsCallable("Member")) {
        if (node->ChildrenSize() == 2 && node->Child(1)->IsAtom()) {
            if (node->Child(0) == state.Row) {
                return state.Registry.GetDisplayName(GetMemberId(*node));
            }
            return TString(node->Child(1)->Content());
        }
        return {};
    }
    if (node->IsCallable({"SafeCast", "Just", "Unwrap", "Convert"})) {
        return node->ChildrenSize() >= 1 ? FormatSimpleExpression(node->ChildPtr(0), state, depth + 1) : std::optional<TString>();
    }
    if (node->IsCallable("Coalesce")) {
        if (node->ChildrenSize() != 2) {
            return {};
        }
        if (predicate && IsBoolFalse(*node->Child(1))) {
            // Coalesce(pred, false) is how a nullable predicate reaches WHERE; in a filter position it filters like pred.
            return FormatSimpleExpression(node->ChildPtr(0), state, depth + 1, true);
        }
        auto value = FormatSimpleExpression(node->ChildPtr(0), state, depth + 1);
        auto fallback = FormatSimpleExpression(node->ChildPtr(1), state, depth + 1);
        if (!value || !fallback) {
            return {};
        }
        return TStringBuilder() << "Coalesce(" << *value << ", " << *fallback << ")";
    }
    if (IsBinaryCallable(node->Content())) {
        return FormatSimpleBinary(node, state, depth);
    }
    if (node->IsCallable({"And", "Or", "Xor"})) {
        return FormatSimpleLogic(node, state, depth, predicate);
    }
    if (node->IsCallable("Not")) {
        if (node->ChildrenSize() != 1) {
            return {};
        }
        if (auto notLike = FormatRe2Match(node->ChildPtr(0), state, depth, true)) {
            return notLike;
        }
        auto value = FormatSimpleExpression(node->ChildPtr(0), state, depth + 1);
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
        return FormatInList(node->ChildPtr(1), node->ChildPtr(0), state, depth);
    }
    if (node->IsCallable({"Contains", "DictContains", "ListHas"}) && node->ChildrenSize() == 2) {
        if (auto in = FormatInList(node->ChildPtr(1), node->ChildPtr(0), state, depth)) {
            return in;
        }
    }
    if (node->IsCallable({"StartsWith", "EndsWith", "StringContains"})) {
        return FormatStringPredicate(node, state, depth);
    }
    if (node->IsCallable("Exists") && node->ChildrenSize() == 1) {
        auto value = FormatSimpleExpression(node->ChildPtr(0), state, depth + 1);
        return value ? std::optional<TString>(TStringBuilder() << *value << " IS NOT NULL") : std::nullopt;
    }
    if (node->IsCallable("Apply")) {
        return FormatRe2Match(node, state, depth, false);
    }

    return FormatGenericCallable(node, state, depth);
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

TString TExpression::ToExplainString(const TInfoUnitRegistry& registry, bool predicate) const {
    const auto* row = Node && Node->IsLambda() && Node->Head().ChildrenSize() == 1 ? &Node->Head().Head() : nullptr;
    TFormatState state{.Row = row, .Registry = registry};
    if (auto simple = FormatSimpleExpression(Node, state, 0, predicate); simple && simple->size() <= MaxExplainLength) {
        return *simple;
    }
    return FormatExpressionDependencies(*this, registry);
}

} // namespace NKikimr::NKqp
