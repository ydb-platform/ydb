#include "kqp_explain_context.h"
#include "kqp_explain_format.h"
#include "../kqp_expression.h"
#include "../kqp_rbo_lookup_join.h"

#include <yql/essentials/core/expr_nodes/yql_expr_nodes.h>
#include <yql/essentials/public/udf/udf_types.h>

#include <util/generic/set.h>
#include <util/generic/yexception.h>
#include <util/string/builder.h>
#include <util/string/cast.h>

#include <limits>

namespace NKikimr::NKqp {

namespace {

using namespace NYql::NNodes;
using namespace NExplain;
using EUse = TExplainContext::EExpressionUse;

// Bound recursion independently of width. Count each use of a shared subtree,
// including work that does not reach the output (e.g. collecting dependencies).
constexpr size_t MaxPrintDepth = 32;
constexpr size_t MaxPrintedNodes = 64;
constexpr size_t MaxExpressionVisits = 4096;
constexpr size_t MaxPrintedBytes = 1024;
struct TDisplayLimit {
    TString Description;
};

void CheckTextSize(size_t bytes) {
    if (bytes > MaxPrintedBytes) {
        throw TDisplayLimit{};
    }
}

// Items of a list or a call past this are elided with a count.
constexpr size_t MaxListItems = 16;

// Binding strength, weakest first. The order follows the YQL grammar.
enum class EPrecedence {
    Or,
    And,
    Xor,
    Equality,   // =, !=, IN, IS [NOT] NULL, IS [NOT] DISTINCT FROM
    Comparison, // <, <=, >, >=
    Bitwise,
    Additive,
    Multiplicative,
    Concat,
    Unary,
    Primary,
};

struct TPrinted {
    TPrinted(TString text, EPrecedence precedence = EPrecedence::Primary, TStringBuf op = {})
        : Text(std::move(text))
        , Precedence(precedence)
        , Operator(op)
    {
    }

    TString Text;
    EPrecedence Precedence;
    // The root operator, so that a chain of the same operator needs no parentheses.
    TStringBuf Operator;
};

struct TOperator {
    TStringBuf Symbol;
    EPrecedence Precedence;
};

const THashMap<TStringBuf, TOperator>& InfixOperators() {
    static const THashMap<TStringBuf, TOperator> operators = {
        {"PgAnd", {"AND", EPrecedence::And}},
        {"PgOr", {"OR", EPrecedence::Or}},
        {"And", {"AND", EPrecedence::And}},
        {"Or", {"OR", EPrecedence::Or}},
        {"Xor", {"XOR", EPrecedence::Xor}},
        {"=", {"=", EPrecedence::Equality}},
        {"==", {"=", EPrecedence::Equality}},
        {"<>", {"<>", EPrecedence::Equality}},
        {"!=", {"!=", EPrecedence::Equality}},
        {"AggrEquals", {"IS NOT DISTINCT FROM", EPrecedence::Equality}},
        {"AggrNotEquals", {"IS DISTINCT FROM", EPrecedence::Equality}},
        {"IsNotDistinctFrom", {"IS NOT DISTINCT FROM", EPrecedence::Equality}},
        {"IsDistinctFrom", {"IS DISTINCT FROM", EPrecedence::Equality}},
        {"<", {"<", EPrecedence::Comparison}},
        {"<=", {"<=", EPrecedence::Comparison}},
        {">", {">", EPrecedence::Comparison}},
        {">=", {">=", EPrecedence::Comparison}},
        {"BitAnd", {"&", EPrecedence::Bitwise}},
        {"BitOr", {"|", EPrecedence::Bitwise}},
        {"BitXor", {"^", EPrecedence::Bitwise}},
        {"ShiftLeft", {"<<", EPrecedence::Bitwise}},
        {"ShiftRight", {">>", EPrecedence::Bitwise}},
        {"+", {"+", EPrecedence::Additive}},
        {"-", {"-", EPrecedence::Additive}},
        {"DecimalAdd", {"+", EPrecedence::Additive}},
        {"DecimalSub", {"-", EPrecedence::Additive}},
        {"*", {"*", EPrecedence::Multiplicative}},
        {"/", {"/", EPrecedence::Multiplicative}},
        {"%", {"%", EPrecedence::Multiplicative}},
        {"DecimalMul", {"*", EPrecedence::Multiplicative}},
        {"DecimalDiv", {"/", EPrecedence::Multiplicative}},
        {"DecimalMod", {"%", EPrecedence::Multiplicative}},
        {"Concat", {"||", EPrecedence::Concat}},
    };
    return operators;
}

bool IsLogical(EPrecedence precedence) {
    return precedence <= EPrecedence::Xor;
}

bool IsComparison(EPrecedence precedence) {
    return precedence == EPrecedence::Equality || precedence == EPrecedence::Comparison;
}

bool IsArithmetic(EPrecedence precedence) {
    return precedence == EPrecedence::Additive || precedence == EPrecedence::Multiplicative;
}

// Only the precedence everyone knows is relied upon: logic below comparisons below
// arithmetic, and * above +. Mixed AND/OR/XOR, chained comparisons, and bitwise or ||
// next to other operators are always parenthesized.
bool NeedsParentheses(const TPrinted& operand, EPrecedence parent, TStringBuf parentOperator, bool rightOperand) {
    const auto child = operand.Precedence;
    if (parent == EPrecedence::Unary) {
        return child < EPrecedence::Primary;
    }
    if (child >= EPrecedence::Unary) {
        return operand.Operator == "NOT" && !IsLogical(parent);
    }
    if (IsLogical(parent)) {
        return IsLogical(child) && operand.Operator != parentOperator;
    }
    if (IsComparison(parent)) {
        return IsLogical(child) || IsComparison(child) || child == EPrecedence::Bitwise;
    }
    if (IsArithmetic(parent) && IsArithmetic(child)) {
        return child < parent || (child == parent && rightOperand);
    }
    return operand.Operator != parentOperator || rightOperand;
}

TString Parenthesize(const TPrinted& operand, bool parenthesize) {
    if (!parenthesize) {
        return operand.Text;
    }
    return TStringBuilder() << "(" << operand.Text << ")";
}

bool IsCall(const TExprNode& node, TStringBuf name, ui32 arity) {
    return node.IsCallable(name) && node.ChildrenSize() == arity;
}

bool IsUnaryLambda(const TExprNode& node) {
    return node.IsLambda() && node.ChildrenSize() == 2 && node.Head().Type() == TExprNode::Arguments
        && node.Head().ChildrenSize() == 1 && node.Head().Head().IsArgument();
}

const TDataExprType* OptionalData(const TExprNode& node) {
    const auto* type = node.GetTypeAnn().Get();
    if (!type || type->GetKind() != ETypeAnnotationKind::Optional) return nullptr;
    const auto* item = type->Cast<TOptionalExprType>()->GetItemType();
    return item->GetKind() == ETypeAnnotationKind::Data ? item->Cast<TDataExprType>() : nullptr;
}

bool IsBool(const TExprNode& node, bool value) {
    if (!IsCall(node, "Bool", 1) || !node.Head().IsAtom()) return false;
    const auto& atom = node.Head();
    return atom.Flags() & TNodeFlags::BinaryContent
        ? atom.Content().size() == 1 && atom.Content().front() == value
        : atom.Content() == (value ? "true" : "false");
}

// TOpLimit::GetInputRowsLimit shares both the sum and the left operand.
// On a pushed read only the operands may have type annotations.
bool IsSaturatingAdd(const TExprNode& condition, const TExprNode& overflow, const TExprNode& sum) {
    if (!IsCall(condition, "<", 2) || !IsCall(sum, "+", 2)
        || condition.Child(0) != &sum || condition.Child(1) != sum.Child(0)
        || !IsCall(overflow, "Uint64", 1) || !overflow.Head().IsAtom(::ToString(std::numeric_limits<ui64>::max()))
        || (overflow.Head().Flags() & TNodeFlags::BinaryContent)) {
        return false;
    }
    const auto* type = sum.Head().GetTypeAnn().Get();
    return type && type == sum.Tail().GetTypeAnn().Get() && type->GetKind() == ETypeAnnotationKind::Data
        && type->Cast<TDataExprType>()->GetSlot() == EDataSlot::Uint64;
}

// ExpandSqlIn builds a set with an identity key and a void payload. The
// settings differ for literal lists and list parameters.
const TTypeAnnotationNode* SetKeyType(const TExprNode& dict) {
    if (!IsCall(dict, "ToDict", 4)) return nullptr;
    const auto* type = dict.Head().GetTypeAnn().Get();
    if (!type || type->GetKind() != ETypeAnnotationKind::List) return nullptr;
    const auto& key = *dict.Child(1);
    const auto& payload = *dict.Child(2);
    const auto& settings = dict.Tail();
    if (!IsUnaryLambda(key) || key.Child(1) != key.Head().Child(0)
        || !IsUnaryLambda(payload) || !IsCall(payload.Tail(), "Void", 0) || !settings.IsList()) {
        return nullptr;
    }
    const bool simple = settings.ChildrenSize() == 2 && settings.Head().IsAtom("One") && settings.Tail().IsAtom("Auto");
    const bool compact = settings.ChildrenSize() == 3 && settings.Head().IsAtom("Auto")
        && settings.Child(1)->IsAtom("One") && settings.Tail().IsAtom("Compact");
    return simple || compact ? type->Cast<TListExprType>()->GetItemType() : nullptr;
}

struct TMembership {
    TExprNode::TPtr Lookup;
    TExprNode::TPtr Collection;
};

// Use the list annotation to rule out nullable and compound keys in
// constant time, including for elements beyond the display limit.
std::optional<TMembership> SetLookup(const TExprNode& contains) {
    if (!IsCall(contains, "Contains", 2)) return {};
    const auto* keyType = SetKeyType(contains.Head());
    if (!keyType || keyType->GetKind() != ETypeAnnotationKind::Data || contains.Tail().GetTypeAnn().Get() != keyType) return {};
    return TMembership{contains.TailPtr(), contains.Head().HeadPtr()};
}

// ExpandCastOverOptionalData implements a strict numeric key conversion as
// If(x = cast(x), Just(cast(x)), Nothing). A bare lossy cast is different.
bool IsCheckedNumericCast(const TExprNode& input, const TDataExprType& source, const TDataExprType& target) {
    if (!(NUdf::GetDataTypeInfo(source.GetSlot()).Features & NUdf::NumericType)
        || !(NUdf::GetDataTypeInfo(target.GetSlot()).Features & NUdf::NumericType)
        || !IsCall(input, "IfPresent", 3) || !IsCall(input.Tail(), "Nothing", 1) || !IsUnaryLambda(*input.Child(1))) {
        return false;
    }
    const auto& lambda = *input.Child(1);
    const auto& test = lambda.Tail();
    if (!IsCall(test, "If", 3) || !IsCall(test.Head(), "==", 2) || !IsCall(*test.Child(1), "Just", 1)
        || !IsCall(test.Tail(), "Nothing", 1)) return false;
    const auto& cast = test.Head().Tail();
    return IsCall(cast, "SafeCast", 2) && cast.GetTypeAnn().Get() == &target
        && cast.Child(0) == lambda.Head().Child(0) && test.Head().Child(0) == cast.Child(0) && test.Child(1)->Child(0) == &cast;
}

bool IsLookupKey(const TExprNode& lookup, const TExprNode& input, const TExprNode& arg, const TExprNode& key) {
    const auto* source = OptionalData(lookup);
    const auto* target = key.GetTypeAnn().Get();
    if (!source || !target || target->GetKind() != ETypeAnnotationKind::Data || OptionalData(input) != arg.GetTypeAnn().Get()) {
        return false;
    }
    // At most one conversion, either before IfPresent or in its lambda.
    if (&input == &lookup) {
        return &key == &arg || (IsCall(key, "SafeCast", 2) && key.Child(0) == &arg && IsLookupKeyTypeCastable(source, target));
    }
    if (&key != &arg || !input.ChildrenSize() || input.Child(0) != &lookup) return false;
    return (IsCall(input, "SafeCast", 2) && IsLookupKeyTypeCastable(source, target))
        || IsCheckedNumericCast(input, *source, *target->Cast<TDataExprType>());
}

std::optional<TMembership> LoweredIn(const TExprNode& node, EUse use, bool negated) {
    if (node.IsCallable("Contains")) return SetLookup(node);
    if (!IsCall(node, "If", 3) || !IsCall(node.Head(), "Exists", 1)) return {};
    const auto& lookup = node.Head().HeadPtr();
    const auto& present = *node.Child(1);
    const auto& missing = node.Tail();
    if (!IsCall(present, "If", 3) || !IsCall(missing, "If", 3) || !IsCall(missing.Head(), "HasItems", 1)) return {};

    // A value must still return NULL for a missing lookup in a nonempty
    // set. A filter may instead reject it with false, or true under NOT.
    const bool nullable = IsCall(*missing.Child(1), "Nothing", 1);
    const auto branch = [nullable](const TExprNode& value, bool expected) {
        return nullable ? IsCall(value, "Just", 1) && IsBool(value.Head(), expected) : IsBool(value, expected);
    };
    if ((!nullable && (use != EUse::Predicate || !IsBool(*missing.Child(1), negated)))
        || !branch(*present.Child(1), true) || !branch(present.Tail(), false) || !branch(missing.Tail(), false)) {
        return {};
    }

    const auto& probe = present.Head();
    if (!IsCall(probe, "IfPresent", 3) || !IsBool(probe.Tail(), false) || !IsUnaryLambda(*probe.Child(1))) return {};
    const auto& lambda = *probe.Child(1);
    const auto& contains = lambda.Tail();
    auto membership = SetLookup(contains);
    if (!membership || contains.Child(0) != missing.Head().Child(0)
        || !IsLookupKey(*lookup, probe.Head(), lambda.Head().Head(), *membership->Lookup)) {
        return {};
    }
    membership->Lookup = lookup;
    return membership;
}

bool IsUdf(const TExprNode& node, TStringBuf method) {
    return node.IsCallable("Udf") && node.ChildrenSize() > TCoUdf::idx_TypeConfig
        && node.Head().IsAtom() && node.Head().Content() == method
        && node.Child(TCoUdf::idx_TypeConfig)->IsAtom() && node.Child(TCoUdf::idx_TypeConfig)->Content().empty();
}

// Recognize the translator's default LIKE lowering only. Explicit escapes,
// additional options and ordinary regexes must keep the actual Re2 call.
TStringBuf LikeOperator(const TExprNode& config) {
    if (!config.IsList() || config.ChildrenSize() != 2) return {};
    const auto& pattern = config.Head();
    if (!pattern.IsCallable("Apply") || pattern.ChildrenSize() != 2 || !IsUdf(pattern.Head(), "Re2.PatternFromLike")
        || !pattern.Head().Child(TCoUdf::idx_RunConfigValue)->IsCallable("Void")
        || !config.Tail().IsCallable("Just") || config.Tail().ChildrenSize() != 1) return {};
    const auto& options = config.Tail().Head();
    if (!options.IsCallable("NamedApply") || options.ChildrenSize() != 3 || !IsUdf(options.Head(), "Re2.Options")
        || !options.Head().Child(TCoUdf::idx_RunConfigValue)->IsCallable("Void")
        || !options.Child(1)->IsList() || options.Child(1)->ChildrenSize()
        || !options.Tail().IsCallable("AsStruct") || options.Tail().ChildrenSize() != 1) return {};
    const auto& field = options.Tail().Head();
    if (!field.IsList() || field.ChildrenSize() != 2 || !field.Head().IsAtom() || field.Head().Content() != "CaseSensitive"
        || !field.Tail().IsCallable("Just") || field.Tail().ChildrenSize() != 1) return {};
    if (IsBool(field.Tail().Head(), true)) return "LIKE";
    if (IsBool(field.Tail().Head(), false)) return "ILIKE";
    return {};
}

class TPrinter {
public:
    TPrinter(const TExprNode::TPtr& root, const TExprNode* row, const TInfoUnitRegistry* registry,
             const TPlanProps* props, TExplainContext& explain, size_t& planVisits)
        : Root(root)
        , Row(row)
        , Registry(registry)
        , Props(props)
        , Explain(explain)
        , PlanVisits(planVisits)
    {}

    TString Render(EUse use) {
        try {
            return Print(Root, use).Text;
        } catch (const TDisplayLimit& limit) {
            return limit.Description.empty() ? Explain.DescribeOpaqueExpression(Root) : limit.Description;
        } catch (const yexception&) {
            // A rejected value or binding must not invalidate an otherwise valid plan.
            return Explain.DescribeOpaqueExpression(Root);
        }
    }

private:
    TPrinted Print(const TExprNode::TPtr& node, EUse use = EUse::Value) {
        if (!PlanVisits) {
            throw TDisplayLimit{};
        }
        --PlanVisits;
        if (Depth == MaxPrintDepth) {
            // Stop the whole expansion. Otherwise a shared subtree at the
            // depth limit can spawn a dependency scan for each of its uses.
            throw TDisplayLimit{Dependencies(Root).Text};
        }
        if (!Budget) {
            CutSubtree = true;
            return Dependencies(node);
        }
        --Budget;
        ++Depth;
        auto result = PrintNode(node, use);
        --Depth;
        CheckTextSize(result.Text.size());
        return result;
    }

    // Only nested lambdas need a parameter scan. In particular a long IN list
    // without lambdas costs just the number of items we actually display.
    void ReserveParameters() {
        size_t bytes = 0;
        Visit(*Root, [&](const TExprNode& node) {
            if (node.IsCallable("Parameter") && node.ChildrenSize() && node.Head().IsAtom()) {
                const auto name = node.Head().Content();
                bytes += name.size();
                CheckTextSize(bytes);
                UsedArgumentNames.emplace(name.StartsWith('$') ? name.SubStr(1) : name);
            }
        });
    }

    bool TryVisit(size_t count = 1) {
        if (count > Visits || count > PlanVisits) return false;
        Visits -= count;
        PlanVisits -= count;
        return true;
    }

    // Charge edges before growing the stack, including repeated uses of a shared node.
    // The parameter scan and all dependency scans share one work allowance.
    template <class F>
    void Visit(const TExprNode& root, F&& visit) {
        TVector<const TExprNode*> pending{&root};
        THashSet<const TExprNode*> visited;
        while (!pending.empty()) {
            const auto* node = pending.back();
            pending.pop_back();
            if (!visited.insert(node).second) continue;
            if (!TryVisit(1 + static_cast<size_t>(node->ChildrenSize()))) throw TDisplayLimit{};
            visit(*node);
            for (const auto& child : node->Children()) {
                pending.push_back(child.Get());
            }
        }
    }

    TPrinted PrintNode(const TExprNode::TPtr& node, EUse use) {
        if (IsWrapper(*node) || (use == EUse::Predicate && DefaultsToFalse(*node))) {
            return Print(node->HeadPtr(), use);
        }

        switch (node->Type()) {
            case TExprNode::Atom:
                return {QuoteValue(node->Content())};
            case TExprNode::Argument:
                return {ArgumentName(*node)};
            case TExprNode::List:
                return Tuple(*node);
            case TExprNode::Lambda:
                if (node->ChildrenSize() < 2 || node->Head().Type() != TExprNode::Arguments) {
                    return Dependencies(node);
                }
                return {TStringBuilder() << "(" << Arguments(node->Head()) << ") -> (" << Items(*node, 1) << ")"};
            case TExprNode::Callable:
                CheckTextSize(node->Content().size());
                return Callable(node, use);
            default:
                return Dependencies(node);
        }
    }

    // One optional layer over a known non-null value adds no useful detail.
    // Nested optionals, conversions, and Unwrap have observable semantics.
    static bool IsWrapper(const TExprNode& node) {
        if (!node.IsCallable("Just") || node.ChildrenSize() != 1) {
            return false;
        }
        if (const auto* type = node.Head().GetTypeAnn().Get()) {
            const auto kind = type->GetKind();
            return kind != ETypeAnnotationKind::Optional && kind != ETypeAnnotationKind::Null
                && kind != ETypeAnnotationKind::Pg && kind != ETypeAnnotationKind::Universal;
        }
        return TCoDataCtor::Match(&node.Head());
    }

    static const TExprNode& SkipWrapper(const TExprNode& node) {
        return IsWrapper(node) ? node.Head() : node;
    }

    static bool DefaultsToFalse(const TExprNode& node) {
        return node.IsCallable("Coalesce") && node.ChildrenSize() == 2 && IsBool(node.Tail(), false);
    }

    TString ArgumentName(const TExprNode& argument) {
        if (const auto* name = ArgumentNames.FindPtr(&argument)) {
            return *name;
        }
        if (ArgumentNames.empty()) {
            ReserveParameters();
        }
        CheckTextSize(argument.Content().size());
        TString base(argument.Content().StartsWith('$') ? argument.Content().SubStr(1) : argument.Content());
        if (base.empty() || base.StartsWith("automap_")) {
            base = "arg";
        }
        TString name = base;
        for (size_t suffix = 2; !UsedArgumentNames.insert(name).second; ++suffix) {
            name = TStringBuilder() << base << "_" << suffix;
        }
        TString result = FormatParameter(name);
        ArgumentNames.emplace(&argument, result);
        return result;
    }

    static TInfoUnitId ColumnId(const TExprNode& member) {
        TInfoUnitId id;
        const auto name = member.Tail().Content();
        if (name.size() > 10 || !TryFromString(name, id)) {
            throw TDisplayLimit{};
        }
        return id;
    }

    TString ColumnName(TInfoUnitId id) const {
        if (id >= Registry->Size()) {
            throw TDisplayLimit{};
        }
        const auto& column = Registry->Get(id);
        CheckTextSize(column.GetAlias().size() + column.GetColumnName().size());
        return Explain.RenderColumn ? Explain.RenderColumn(*Registry, id) : FormatColumn(*Registry, id);
    }

    static const TDataExprType* OptionalMapInput(const TExprNode& node) {
        return node.IsCallable({"Map", "FlatMap"}) && node.ChildrenSize() == 2 && IsUnaryLambda(node.Tail())
            ? OptionalData(node.Head()) : nullptr;
    }

    static bool MapsToString(const TExprNode& node) {
        const auto* body = &node.Tail().Tail();
        if (node.IsCallable("FlatMap")) {
            if (!body->IsCallable("Just") || body->ChildrenSize() != 1) {
                return false;
            }
            body = &body->Head();
        }
        return body->IsCallable("ToString") && body->ChildrenSize() == 1 && &body->Head() == node.Tail().Head().Child(0);
    }

    static bool IsDataConversion(const TExprNode& node) {
        return node.IsCallable("Convert") && node.ChildrenSize() == 2 && node.Tail().IsCallable("DataType")
            && node.Tail().ChildrenSize() == 1 && node.Tail().Head().IsAtom();
    }

    // ApplyWrapper lifts a UDF over optional arguments marked AutoMap in
    // its callable type. Recover just the single-input case, with literal
    // trailing arguments. Never substitute arbitrary lambda bodies.
    std::optional<TString> AutoMapCall(const TExprNode& node) {
        const auto& call = node.Tail().Tail();
        if (!call.IsCallable("Apply") || call.ChildrenSize() < 2 || call.ChildrenSize() > MaxListItems + 1
            || !call.Head().IsCallable("Udf") || call.Head().ChildrenSize() <= TCoUdf::idx_RunConfigValue
            || !call.Head().Head().IsAtom()
            || !call.Head().Child(TCoUdf::idx_RunConfigValue)->IsCallable("Void")) {
            return {};
        }
        if (call.Head().ChildrenSize() > TCoUdf::idx_TypeConfig && !call.Head().Child(TCoUdf::idx_TypeConfig)->IsAtom()) return {};
        const auto* type = call.Head().GetTypeAnn().Get();
        if (!type || type->GetKind() != ETypeAnnotationKind::Callable) return {};
        const auto& signature = *type->Cast<TCallableExprType>();
        if (signature.GetArgumentsSize() < call.ChildrenSize() - 1
            || call.ChildrenSize() - 1 < signature.GetArgumentsSize() - signature.GetOptionalArgumentsCount()
            || signature.GetArguments().front().Type->GetKind() != ETypeAnnotationKind::Data
            || !(signature.GetArguments().front().Flags & NUdf::ICallablePayload::TArgumentFlags::AutoMap)
            || (signature.GetReturnType()->GetKind() == ETypeAnnotationKind::Optional) != node.IsCallable("FlatMap")) {
            return {};
        }
        const auto* arg = node.Tail().Head().Child(0);
        const auto& first = *call.Child(1);
        const bool convert = IsDataConversion(first) && first.Child(0) == arg;
        if (&first != arg && !convert) return {};
        for (ui32 i = 2; i < call.ChildrenSize(); ++i) {
            const auto& other = *call.Child(i);
            const auto& literal = IsDataConversion(other) ? other.Head() : other;
            if (literal.ChildrenSize() != 1 || !literal.Head().IsAtom() || !TCoDataCtor::Match(&literal)) return {};
        }
        const auto method = Print(call.HeadPtr());
        TString value = Print(node.HeadPtr()).Text;
        if (convert) {
            value = TStringBuilder() << "Convert(" << value << ", " << Print(first.TailPtr()).Text << ")";
        }
        return TStringBuilder() << method.Text << "(" << value << (call.ChildrenSize() > 2 ? ", " : "") << Items(call, 2) << ")";
    }

    TPrinted Callable(const TExprNode::TPtr& node, EUse use) {
        if (auto literal = FormatLiteral(node, Explain)) {
            const auto precedence = literal->StartsWith('-') ? EPrecedence::Unary : EPrecedence::Primary;
            return {std::move(*literal), precedence};
        }

        const auto size = node->ChildrenSize();
        if (node->IsCallable("Member") && size == 2 && node->Tail().IsAtom()) {
            if (&node->Head() == Row) {
                return {ColumnName(ColumnId(*node))};
            }
            return Field(node->HeadPtr(), Identifier(node->Tail()));
        }
        if (node->IsCallable("Nth") && size == 2 && node->Tail().IsAtom()) {
            ui32 index;
            if (node->Tail().Content().size() <= 10 && TryFromString(node->Tail().Content(), index)) {
                return Field(node->HeadPtr(), ToString(index));
            }
        }
        if (node->IsCallable("Lookup") && size == 2) {
            const auto& dict = node->Head();
            if ((dict.IsCallable("ToIndexDict") && dict.ChildrenSize() == 1) || dict.IsCallable("AsDict")) {
                const auto base = Print(dict.IsCallable("ToIndexDict") ? dict.HeadPtr() : node->HeadPtr());
                return {TStringBuilder() << Parenthesize(base, base.Precedence < EPrecedence::Primary)
                    << "[" << Print(node->TailPtr()).Text << "]"};
            }
        }
        if (node->IsCallable("Parameter") && size >= 1 && node->Head().IsAtom()) {
            return {ParameterName(node->Head().Content())};
        }
        if (const auto* op = InfixOperators().FindPtr(node->Content()); op && size >= 2) {
            if (IsLogical(op->Precedence)) {
                // Only AND and OR preserve the predicate's treatment of NULL
                // in their operands. In particular NOT and XOR do not.
                const auto operandUse = node->IsCallable({"And", "Or"}) ? use : EUse::Value;
                return Logical(op->Symbol, op->Precedence, *node, operandUse);
            }
            if (size == 2) {
                return Binary(op->Symbol, op->Precedence, node->HeadPtr(), node->TailPtr());
            }
        }
        if (node->IsCallable({"If", "Contains", "Not"})) {
            const bool negated = IsCall(*node, "Not", 1);
            if (const auto membership = LoweredIn(negated ? node->Head() : *node, use, negated)) {
                return In(*membership, negated ? "NOT IN" : "IN");
            }
        }
        if (node->IsCallable({"Not", "PgNot"}) && size == 1) {
            return Not(node->HeadPtr());
        }
        if (node->IsCallable("Exists") && size == 1) {
            return Postfix(node->HeadPtr(), "IS NOT NULL");
        }
        if (node->IsCallable("SqlIn") && size == 3 && node->Tail().IsList()) {
            return SqlIn(*node, "IN");
        }
        if (SetKeyType(*node)) {
            // Even when a cast or a NULL branch has to stay visible, the
            // identity and void lambdas add no information to the set.
            const auto& list = node->Head();
            if (list.IsCallable("List") && list.ChildrenSize() && IsCall(list.Head(), "ListType", 1)) {
                return {TStringBuilder() << "Set<" << Print(list.Head().HeadPtr()).Text << ">(" << Items(list, 1) << ")"};
            }
            return {TStringBuilder() << "ToSet(" << Print(node->HeadPtr()).Text << ")"};
        }
        if (node->IsCallable("Minus") && size == 1) {
            return Prefix("-", node->HeadPtr());
        }
        if (node->IsCallable("Plus") && size == 1) {
            return Prefix("+", node->HeadPtr());
        }
        if (node->IsCallable("BitNot") && size == 1) {
            return Prefix("~", node->HeadPtr());
        }
        if (node->IsCallable("SafeCast") && size == 2) {
            return {TStringBuilder() << "CAST(" << Print(node->HeadPtr()).Text << " AS " << Print(node->TailPtr()).Text << ")"};
        }
        if (node->IsCallable("Convert") && size == 2) {
            auto value = Print(node->HeadPtr());
            const auto target = node->Tail().IsAtom() ? Identifier(node->Tail()) : Print(node->TailPtr()).Text;
            if (IsExactIntegerConversion(node->Head(), target)) {
                return value;
            }
            return {TStringBuilder() << "Convert(" << value.Text << ", " << target << ")"};
        }
        if (node->Content().EndsWith("Type")) {
            return Type(*node);
        }
        if (node->IsCallable("If") && size == 3) {
            if (IsSaturatingAdd(node->Head(), *node->Child(1), node->Tail())) {
                return {Call("SaturatingAdd", node->Tail(), 0)};
            }
            // If treats a NULL condition as false, so Coalesce(p, false) reads as p.
            auto condition = node->HeadPtr();
            const auto& unwrapped = SkipWrapper(*condition);
            if (DefaultsToFalse(unwrapped)) {
                condition = unwrapped.HeadPtr();
            }
            // NULLIF shares the exact first operand with the ELSE branch.
            if (condition->IsCallable("==") && condition->ChildrenSize() == 2 && condition->Child(0) == node->Child(2)
                && node->Child(1)->IsCallable({"Nothing", "Null"})) {
                return {Call("NULLIF", *condition, 0)};
            }
            return {TStringBuilder() << "If(" << Print(condition, EUse::Predicate).Text << ", " << Print(node->ChildPtr(1)).Text << ", "
                << Print(node->ChildPtr(2)).Text << ")"};
        }
        if (OptionalMapInput(*node)) {
            if (MapsToString(*node)) {
                return {TStringBuilder() << "ToString(" << Print(node->HeadPtr()).Text << ")"};
            }
            if (auto call = AutoMapCall(*node)) {
                return {std::move(*call)};
            }
        }
        if (node->Content().StartsWith("Pg") && size && node->Head().IsAtom()) {
            return PgCall(*node);
        }
        if (node->IsCallable("Udf") && size && node->Head().IsAtom()) {
            return {Udf(*node)};
        }
        if (node->IsCallable("Apply") && size) {
            const auto& function = node->Head();
            if (size == 2 && function.IsCallable("AssumeStrict") && function.ChildrenSize() == 1
                && IsUdf(function.Head(), "Re2.Match")) {
                const auto& config = *function.Head().Child(TCoUdf::idx_RunConfigValue);
                if (const auto op = LikeOperator(config); !op.empty()) {
                    auto input = node->TailPtr();
                    if (const auto* type = OptionalMapInput(*input); type && type->GetSlot() == EDataSlot::Utf8 && MapsToString(*input)) {
                        input = input->HeadPtr();
                    }
                    return Binary(op, EPrecedence::Equality, input, config.Head().TailPtr());
                }
            }
            return {Call(Callee(node->HeadPtr()), *node, 1)};
        }
        if (node->IsCallable("NamedApply") && size == 3 && node->Tail().IsCallable("AsStruct")
            && (node->Child(1)->IsList() || node->Child(1)->IsCallable("AsTuple"))) {
            return {NamedApply(*node)};
        }
        if (node->IsCallable("AsTuple")) {
            return Tuple(*node);
        }
        if (node->IsCallable("AsList")) {
            return {TStringBuilder() << "[" << Items(*node, 0) << "]"};
        }
        if (node->IsCallable("AsStruct")) {
            return {TStringBuilder() << "<|" << Fields(*node) << "|>"};
        }
        return {Call(node->Content(), *node, 0)};
    }

    TPrinted Tuple(const TExprNode& node) {
        return {TStringBuilder() << "(" << Items(node, 0) << (node.ChildrenSize() == 1 ? ",)" : ")")};
    }

    static TString Identifier(const TExprNode& atom) {
        CheckTextSize(atom.Content().size());
        return QuoteIdentifier(atom.Content());
    }

    TString Fields(const TExprNode& fields, bool namedArgs = false) {
        return Items(fields, 0, [&](const TExprNode::TPtr& item) -> TString {
            if (!item->IsList() || item->ChildrenSize() != 2 || !item->Head().IsAtom()) {
                return Print(item).Text;
            }
            const auto name = Identifier(item->Head());
            const auto value = Print(item->TailPtr()).Text;
            if (namedArgs) {
                return TStringBuilder() << value << " AS " << name;
            }
            return TStringBuilder() << name << ": " << value;
        });
    }

    // Types share the expression budget, including repeated uses of a shared tuple.
    TPrinted Type(const TExprNode& node) {
        if (node.IsCallable({"DataType", "PgType"}) && node.ChildrenSize() && node.Head().IsAtom()) {
            auto name = Identifier(node.Head());
            if (node.IsCallable("PgType")) {
                name = "Pg::" + name;
            }
            if (node.ChildrenSize() == 1) {
                return {name};
            }
            const auto args = Items(node, 1, [&](const TExprNode::TPtr& arg) {
                ui32 number;
                return arg->IsAtom() && arg->Content().size() <= 10 && TryFromString(arg->Content(), number)
                    ? ToString(number) : Print(arg).Text;
            }, ",");
            return {TStringBuilder() << name << "(" << args << ")"};
        }
        if (node.IsCallable("OptionalType") && node.ChildrenSize() == 1) {
            return {Print(node.HeadPtr()).Text + "?"};
        }
        if (node.IsCallable({"TupleType", "ListType", "DictType", "StructType", "StreamType", "VariantType"})) {
            const auto name = node.Content().Chop(4);
            return {TStringBuilder() << name << "<" << (node.IsCallable("StructType") ? Fields(node) : Items(node, 0)) << ">"};
        }
        if (node.IsCallable({"VoidType", "NullType", "EmptyListType", "EmptyDictType"}) && !node.ChildrenSize()) {
            return {TString(node.Content().Chop(4))};
        }
        return {Call(node.Content(), node, 0)};
    }

    // Resolved PostgreSQL calls carry an object ID after the function or operator name.
    TPrinted PgCall(const TExprNode& node) {
        const auto size = node.ChildrenSize();
        if (node.IsCallable("PgConst") && size == 2 && node.Tail().IsCallable("PgType")) {
            return {TStringBuilder() << Print(node.TailPtr()).Text << "(" << QuoteValue(node.Head().Content()) << ")"};
        }
        if (node.IsCallable({"PgOp", "PgResolvedOp"})) {
            CheckTextSize(node.Head().Content().size());
            const ui32 first = node.IsCallable("PgOp") ? 1 : 2;
            if (size == first + 2) {
                if (const auto* op = InfixOperators().FindPtr(node.Head().Content()); op && !IsLogical(op->Precedence)) {
                    return Binary(op->Symbol, op->Precedence, node.ChildPtr(first), node.TailPtr());
                }
            }
            if (size > first) {
                return {Call("Pg::" + Identifier(node.Head()), node, first)};
            }
        }
        if (node.IsCallable({"PgCall", "PgResolvedCall"})) {
            const ui32 settings = node.IsCallable("PgCall") ? 1 : 2;
            if (size > settings && node.Child(settings)->IsList() && !node.Child(settings)->ChildrenSize()) {
                return {Call("Pg::" + Identifier(node.Head()), node, settings + 1)};
            }
        }
        return {Call(node.Content(), node, 0)};
    }

    // The UDF's cached signatures and file metadata are compiler inputs. Only
    // the method and its type and runtime configuration belong in the call.
    TString Udf(const TExprNode& node) {
        const auto method = node.Head().Content();
        CheckTextSize(method.size());
        TStringBuilder name;
        if (const auto dot = method.find('.'); dot != TStringBuf::npos) {
            name << QuoteIdentifier(method.Head(dot)) << "::" << QuoteIdentifier(method.SubStr(dot + 1));
        } else {
            name << QuoteIdentifier(method);
        }
        if (node.ChildrenSize() > TCoUdf::idx_TypeConfig) {
            const auto& config = node.ChildPtr(TCoUdf::idx_TypeConfig);
            if (!config->IsAtom() || !config->Content().empty()) {
                name << "[type = " << Print(config).Text << "]";
            }
        }
        if (node.ChildrenSize() > TCoUdf::idx_RunConfigValue) {
            const auto& config = node.ChildPtr(TCoUdf::idx_RunConfigValue);
            if (config->IsList() || config->IsCallable("AsTuple")) {
                // Re2 stores absent options as a trailing empty optional.
                if (method.StartsWith("Re2.") && config->ChildrenSize() == 2 && config->Tail().IsCallable({"Nothing", "Null"})) {
                    name << "(" << Print(config->HeadPtr()).Text << ")";
                } else {
                    name << "(" << Items(*config, 0) << ")";
                }
            } else if (!config->IsCallable("Void")) {
                name << "(" << Print(config).Text << ")";
            }
        }
        return name;
    }

    TString Callee(const TExprNode::TPtr& function) {
        if (function->IsCallable({"AssumeStrict", "AssumeNonStrict"}) && function->ChildrenSize() == 1
            && function->Head().IsCallable("Udf")) {
            return Print(function->HeadPtr()).Text;
        }
        const auto callee = Print(function);
        return Parenthesize(callee, function->IsLambda() || callee.Precedence != EPrecedence::Primary);
    }

    TString NamedApply(const TExprNode& node) {
        const auto name = Callee(node.HeadPtr());
        const auto positional = Items(*node.Child(1), 0);
        const auto named = Fields(node.Tail(), true);
        return TStringBuilder() << name << "(" << positional << (!positional.empty() && !named.empty() ? ", " : "") << named << ")";
    }

    TPrinted Field(const TExprNode::TPtr& base, TStringBuf name) {
        const auto printed = Print(base);
        return {TStringBuilder() << Parenthesize(printed, printed.Precedence < EPrecedence::Primary) << "." << name};
    }

    TPrinted Binary(TStringBuf symbol, EPrecedence precedence, const TExprNode::TPtr& left, const TExprNode::TPtr& right) {
        const auto lhs = Print(left);
        const auto rhs = Print(right);
        return {
            TStringBuilder()
                << Parenthesize(lhs, NeedsParentheses(lhs, precedence, symbol, false)) << " " << symbol << " "
                << Parenthesize(rhs, NeedsParentheses(rhs, precedence, symbol, true)),
            precedence,
            symbol,
        };
    }

    // Restrict shorthand to a repeated row column and literal bounds.
    // Never collapse evaluations of calls, nullable expressions or casts.
    bool IsColumnComparison(const TExprNode& term, TStringBuf op) const {
        if (!term.IsCallable(op) || term.ChildrenSize() != 2 || !term.Head().IsCallable("Member")
            || term.Head().ChildrenSize() != 2 || term.Head().Child(0) != Row
            || !term.Head().Tail().IsAtom() || term.Head().Tail().Content().size() > 10) {
            return false;
        }
        const auto& value = term.Tail();
        if (value.IsCallable("Decimal")) {
            return value.ChildrenSize() == 3 && value.Head().IsAtom() && value.Child(1)->IsAtom() && value.Tail().IsAtom()
                && value.Child(1)->Content().size() <= 2 && value.Tail().Content().size() <= 2;
        }
        return value.ChildrenSize() == 1 && value.Head().IsAtom()
            && (value.IsCallable({"String", "Utf8", "Bool", "Date", "Datetime", "Timestamp"}) || TCoIntegralCtor::Match(&value));
    }

    static bool SameColumnAndType(const TExprNode& a, const TExprNode& b) {
        return a.Head().Tail().Content() == b.Head().Tail().Content() && a.Tail().Content() == b.Tail().Content()
            && (!a.Tail().IsCallable("Decimal") || (a.Tail().Child(1)->Content() == b.Tail().Child(1)->Content()
                && a.Tail().Tail().Content() == b.Tail().Tail().Content()));
    }

    TPrinted Logical(TStringBuf symbol, EPrecedence precedence, const TExprNode& node, EUse use) {
        // Flatten nested and n-ary chains with one limit. Check even the
        // omitted terms before deciding whether the whole chain is an IN.
        TVector<std::pair<const TExprNode*, ui32>> stack{{&node, 0}};
        struct TTerm {
            TExprNode::TPtr Expr;
            TExprNode::TPtr Upper;
        };
        TVector<TTerm> terms;
        size_t count = 0;
        bool membership = node.IsCallable("Or");
        while (!stack.empty()) {
            auto& [current, index] = stack.back();
            if (index == current->ChildrenSize()) {
                stack.pop_back();
                continue;
            }
            if (!TryVisit()) {
                if (!count) throw TDisplayLimit{};
                break;
            }
            auto item = current->ChildPtr(index++);
            if (use == EUse::Predicate && DefaultsToFalse(*item)) {
                item = item->HeadPtr();
            }
            if (item->IsCallable(node.Content()) && item->ChildrenSize() >= 2) {
                stack.emplace_back(item.Get(), 0);
                continue;
            }
            membership = membership && IsColumnComparison(*item, "==")
                && (terms.empty() || SameColumnAndType(*terms.front().Expr, *item));
            if (node.IsCallable("And") && count && count <= MaxListItems && !terms.back().Upper
                && IsColumnComparison(*terms.back().Expr, ">=") && IsColumnComparison(*item, "<=")
                && SameColumnAndType(*terms.back().Expr, *item)) {
                terms.back().Upper = item->TailPtr();
                continue;
            }
            if (count < MaxListItems) terms.push_back({std::move(item), {}});
            ++count;
        }
        if (membership && stack.empty()) {
            const auto column = Print(terms.front().Expr->HeadPtr());
            const auto values = JoinItems(count, [&](size_t i) { return Print(terms[i].Expr->TailPtr()).Text; }, ", ");
            return Membership(column, "IN", TStringBuilder() << "(" << values << ")");
        }
        const TString separator = TStringBuilder() << " " << symbol << " ";
        const auto text = JoinItems(count, [&](size_t i) -> TString {
            const auto& [expr, upper] = terms[i];
            if (upper) {
                return TStringBuilder() << Print(expr->HeadPtr()).Text << " BETWEEN "
                    << Print(expr->TailPtr()).Text << " AND " << Print(upper).Text;
            }
            const auto operand = Print(expr, use);
            return Parenthesize(operand, NeedsParentheses(operand, precedence, symbol, false));
        }, separator, stack.empty());
        return {text, precedence, symbol};
    }

    TPrinted Not(const TExprNode::TPtr& operand) {
        const auto& unwrapped = SkipWrapper(*operand);
        if (unwrapped.IsCallable("Exists") && unwrapped.ChildrenSize() == 1) {
            return Postfix(unwrapped.HeadPtr(), "IS NULL");
        }
        // SQL IS NOT NULL is translated into a double negation.
        if (unwrapped.IsCallable("Not") && unwrapped.ChildrenSize() == 1) {
            const auto& inner = SkipWrapper(unwrapped.Head());
            if (inner.IsCallable("Exists") && inner.ChildrenSize() == 1) {
                return Postfix(inner.HeadPtr(), "IS NOT NULL");
            }
        }
        if (unwrapped.IsCallable("SqlIn") && unwrapped.ChildrenSize() == 3 && unwrapped.Tail().IsList()) {
            return SqlIn(unwrapped, "NOT IN");
        }
        return Prefix("NOT", operand);
    }

    TPrinted Prefix(TStringBuf symbol, const TExprNode::TPtr& operand) {
        const auto printed = Print(operand);
        const auto separator = symbol == "NOT" ? " " : "";
        return {
            TStringBuilder() << symbol << separator << Parenthesize(printed, NeedsParentheses(printed, EPrecedence::Unary, symbol, false)),
            EPrecedence::Unary,
            symbol,
        };
    }

    TPrinted Postfix(const TExprNode::TPtr& operand, TStringBuf suffix) {
        const auto printed = Print(operand);
        return {
            TStringBuilder() << Parenthesize(printed, NeedsParentheses(printed, EPrecedence::Equality, suffix, false)) << " " << suffix,
            EPrecedence::Equality,
            suffix,
        };
    }

    static TPrinted Membership(const TPrinted& lookup, TStringBuf symbol, TStringBuf values, bool ansi = true) {
        return {
            TStringBuilder() << Parenthesize(lookup, NeedsParentheses(lookup, EPrecedence::Equality, symbol, false))
                << " " << symbol << " " << values << (ansi ? "" : " [legacy]"),
            EPrecedence::Equality,
            symbol,
        };
    }

    TPrinted SqlIn(const TExprNode& in, TStringBuf symbol) {
        const auto& options = *in.Child(TCoSqlIn::idx_Options);
        if (options.ChildrenSize() > MaxListItems) throw TDisplayLimit{};
        bool ansi = false;
        for (const auto& option : options.Children()) {
            if (!option->IsList() || option->ChildrenSize() != 1 || !option->Head().IsAtom()) throw TDisplayLimit{};
            ansi |= option->Head().Content() == "ansi";
        }
        return In({in.ChildPtr(TCoSqlIn::idx_Lookup), in.ChildPtr(TCoSqlIn::idx_Collection)}, symbol, ansi);
    }

    TPrinted In(const TMembership& in, TStringBuf symbol, bool ansi = true) {
        const auto lookup = Print(in.Lookup);
        const auto& collection = in.Collection;
        TString values;
        if (collection->IsCallable("List") && collection->ChildrenSize() > 1 && IsCall(collection->Head(), "ListType", 1)) {
            values = TStringBuilder() << "(" << Items(*collection, 1) << ")";
        } else if (collection->IsCallable("AsList") || collection->IsList()) {
            values = TStringBuilder() << "(" << Items(*collection, 0) << ")";
        } else {
            const auto printed = Print(collection);
            values = Parenthesize(printed, printed.Precedence < EPrecedence::Primary);
        }
        return Membership(lookup, symbol, values, ansi);
    }

    TString Call(TStringBuf name, const TExprNode& node, ui32 from) {
        // Keep the existing spelling of pushed limits such as Min(3,$limit).
        const auto separator = node.IsCallable("Min") && node.ChildrenSize() == 2 ? "," : ", ";
        const auto args = Items(node, from, [&](const TExprNode::TPtr& arg) { return Print(arg).Text; }, separator);
        return TStringBuilder() << name << "(" << args << ")";
    }

    TString Arguments(const TExprNode& arguments) {
        return Items(arguments, 0, [&](const TExprNode::TPtr& argument) { return ArgumentName(*argument); });
    }

    template <typename TPrintItem>
    TString JoinItems(size_t count, TPrintItem&& printItem, TStringBuf separator, bool complete = true) {
        TStringBuilder text;
        size_t i = 0;
        for (; i < count && i < MaxListItems && (!i || Budget); ++i) {
            const auto item = printItem(i);
            // Prefer a complete prefix to a partially rendered last item.
            // Leave room for the omission count and enclosing syntax.
            if (i && (CutSubtree || text.size() + separator.size() + item.size() > MaxPrintedBytes - 64)) break;
            if (i) text << separator;
            text << item;
            CheckTextSize(text.size());
        }
        if (!complete) {
            text << separator << "...";
        } else if (i < count) {
            text << separator << "... (" << count - i << " more)";
        }
        return text;
    }

    template <typename TPrintItem>
    TString Items(const TExprNode& node, ui32 from, TPrintItem&& printItem, TStringBuf separator = ", ") {
        return JoinItems(node.ChildrenSize() - from, [&](size_t i) { return printItem(node.ChildPtr(from + i)); }, separator);
    }

    TString Items(const TExprNode& node, ui32 from) {
        return Items(node, from, [&](const TExprNode::TPtr& item) { return Print(item).Text; });
    }

    TPrinted Dependencies(const TExprNode::TPtr& node) {
        if (const auto* cached = CutDescriptions.FindPtr(node.Get())) {
            return {*cached};
        }
        constexpr size_t MaxInputs = 8;
        TSet<TString> inputs;
        bool truncated = false;
        const auto addInput = [&](TString name) {
            if (inputs.size() < MaxInputs || inputs.contains(name)) {
                inputs.insert(std::move(name));
            } else {
                truncated = true;
            }
        };
        THashSet<const TExprNode*> locals;
        TVector<const TExprNode*> arguments;
        Visit(*node, [&](const TExprNode& child) {
            if (child.IsCallable("Member") && child.ChildrenSize() == 2 && child.Tail().IsAtom() && &child.Head() == Row) {
                const auto id = ColumnId(child);
                addInput(ColumnName(id));
                if (const auto* subplan = Props ? Props->Subplans.Find(id) : nullptr) {
                    const auto addColumns = [&](const auto& columns) {
                        for (const auto column : columns) {
                            if (!TryVisit()) {
                                truncated = true;
                                break;
                            }
                            addInput(ColumnName(column));
                            if (truncated) break;
                        }
                    };
                    addColumns(subplan->Tuple.Unordered());
                    addColumns(subplan->DependentIUs);
                }
            } else if (child.IsCallable("Parameter") && child.ChildrenSize() >= 1 && child.Head().IsAtom()) {
                addInput(ParameterName(child.Head().Content()));
            } else if (child.Type() == TExprNode::Arguments) {
                for (const auto& arg : child.Children()) locals.insert(arg.Get());
            } else if (child.IsArgument() && &child != Row) {
                arguments.push_back(&child);
            }
        });
        for (const auto* argument : arguments) {
            if (!locals.contains(argument)) addInput(ArgumentName(*argument));
        }
        TStringBuilder text;
        text << Explain.UnknownExpressionName(node) << '(';
        TStringBuf separator;
        for (const auto& input : inputs) {
            text << separator << input;
            separator = ", ";
        }
        if (truncated) text << separator << "…";
        text << ')';
        CheckTextSize(text.size());
        CutDescriptions.emplace(node.Get(), text);
        return {text};
    }

    static TString ParameterName(TStringBuf name) {
        CheckTextSize(name.size());
        return FormatParameter(name);
    }

    const TExprNode::TPtr& Root;
    const TExprNode* Row;
    const TInfoUnitRegistry* Registry;
    const TPlanProps* Props;
    TExplainContext& Explain;
    size_t& PlanVisits;
    size_t Visits = MaxExpressionVisits;
    THashMap<const TExprNode*, TString> CutDescriptions;
    size_t Budget = MaxPrintedNodes;
    bool CutSubtree = false;
    size_t Depth = 0;
    THashMap<const TExprNode*, TString> ArgumentNames;
    THashSet<TString> UsedArgumentNames;
};

} // anonymous namespace

TString TExplainContext::FormatExpression(const TExpression& expression, const TInfoUnitRegistry& registry, EExpressionUse use) {
    const auto& lambda = expression.Node;
    if (!lambda || !lambda->IsLambda() || lambda->ChildrenSize() != 2 ||
        lambda->Head().Type() != TExprNode::Arguments || lambda->Head().ChildrenSize() != 1) {
        return DescribeOpaqueExpression(lambda);
    }
    return Render({lambda, &registry, expression.PlanProps, use});
}

TString TExplainContext::FormatScalar(const TExprNode::TPtr& node) {
    return node ? Render({node, nullptr, nullptr, EExpressionUse::Value}) : DescribeOpaqueExpression(node);
}

TString TExplainContext::Render(const TExpressionKey& key) {
    if (const auto* cached = RenderedExpressions_.FindPtr(key)) {
        return *cached;
    }
    if (!RemainingExpressionVisits_ || !RemainingExpressionBytes_) {
        return "…";
    }
    const auto& [node, registry, props, use] = key;
    const auto& root = registry ? node->TailPtr() : node;
    const auto* row = registry ? node->Head().Child(0) : nullptr;
    auto text = TPrinter(root, row, registry, props, *this, RemainingExpressionVisits_).Render(use);
    if (text.size() > RemainingExpressionBytes_) {
        RemainingExpressionBytes_ = 0;
        return "…";
    }
    RemainingExpressionBytes_ -= text.size();
    RenderedExpressions_.emplace(key, text);
    return text;
}

TString TExpression::ToExplainString(const TInfoUnitRegistry& registry) const {
    return TExplainContext().FormatExpression(*this, registry);
}

} // namespace NKikimr::NKqp
