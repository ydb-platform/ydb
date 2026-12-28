#include "type_ann_sql.h"

#include "type_ann_list.h"
#include "type_ann_pg.h"
#include "type_ann_yql.h"
#include "type_ann_yql_flatten.h"
#include "type_ann_yql_group_by.h"
#include "type_ann_yql_projection.h"
#include "type_ann_yql_without.h"

#include <yql/essentials/core/yql_expr_csee.h>
#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_opt_utils.h>
#include <yql/essentials/core/yql_sqlselect.h>

#include <util/generic/algorithm.h>
#include <util/string/join.h>
#include <contrib/libs/re2/re2/re2.h>
#include <algorithm>
#include <memory>

namespace NYql::NTypeAnnImpl {

using TProjectionOrders = TVector<TMaybe<std::pair<TColumnOrder, bool>>>;

struct TGroupExpr {
    TExprNode::TPtr OriginalRoot;
    TExprNode::TPtr Row;
    ui64 Hash;
    TExprNode::TPtr TypeNode;
    TStringBuf MemberName;
};

TMaybe<ui32> TInput::FindColumn(TStringBuf name, bool* isVirtual) const {
    if (!CaseSensitive) {
        return Type->FindItemI(name, isVirtual);
    }
    if (isVirtual) {
        *isVirtual = false;
    }
    if (auto index = Type->FindItem(name)) {
        return index;
    }
    if (isVirtual) {
        *isVirtual = true;
    }
    return Type->FindItem(YqlVirtualPrefix + name);
}

bool TUsingColumn::Contains(TStringBuf alias, TStringBuf physicalName) const {
    return InputColumns.empty() || InputColumns.contains(MakeAliasedColumn(alias, physicalName));
}

const TUsingColumn* FindUsingColumn(const TUsingColumns& columns, TStringBuf name, TStringBuf alias, TStringBuf physicalName) {
    const auto lower = to_lower(TString(name));
    for (const auto& [key, column] : columns) {
        if (to_lower(column.Name) == lower && column.Contains(alias, physicalName)) {
            return &column;
        }
    }
    return nullptr;
}

namespace {

TString NormalizeColumnName(TStringBuf name, bool caseSensitive) {
    return caseSensitive ? TString(name) : to_lower(TString(name));
}

bool IsRegexStar(const TExprNode& node) {
    return node.IsCallable({"YqlRegexStar", "YqlIRegexStar"});
}

std::unique_ptr<RE2> MakeStarRegex(const TExprNode& node, TExprContext& ctx) {
    if (!IsRegexStar(node)) {
        return nullptr;
    }
    if (!EnsureMinMaxArgsCount(node, 1, 2, ctx)) {
        return nullptr;
    }
    for (const auto& argument : node.Children()) {
        if (!EnsureAtom(*argument, ctx)) {
            return nullptr;
        }
    }
    RE2::Options options;
    options.set_case_sensitive(node.IsCallable("YqlRegexStar"));
    options.set_log_errors(false);
    auto regex = std::make_unique<RE2>(re2::StringPiece(node.Head().Content()), options);
    if (!regex->ok()) {
        ctx.AddError(TIssue(ctx.GetPosition(node.Pos()), TStringBuilder() << "Column regex is invalid or unsupported by RE2: " << regex->error()));
        return nullptr;
    }
    return regex;
}

bool MatchesStarRegex(const TExprNode& node, const RE2* regex, TStringBuf name, TStringBuf alias = {}) {
    return !regex || ((node.ChildrenSize() == 1 || node.Child(1)->Content() == alias) &&
        RE2::FullMatch(re2::StringPiece(name), *regex));
}

TVector<TString> UsingColumnOrder(const TUsingColumns& columns) {
    TVector<TString> names;
    for (const auto& [key, column] : columns) {
        names.push_back(key);
    }
    StableSort(names, [&](const auto& left, const auto& right) { return columns.at(left).Order < columns.at(right).Order; });
    return names;
}

void ScanSublinks(TExprNode::TPtr root, TNodeSet& sublinks, bool& isUniversal);

// A qualified star uses the first matching input at the highest visible priority.
const TInput* FindQualifiedStarInput(const TInputs& inputs, TStringBuf alias) {
    if (alias.empty()) {
        return nullptr;
    }

    const TInput* match = nullptr;
    for (const TInput& input : inputs) {
        if (input.Alias == alias && (!match || input.Priority > match->Priority)) {
            match = &input;
        }
    }
    return match;
}

enum class ESqlColumnRefStatus {
    Found,
    Row,
    NoFrom,
    UnknownAlias,
    Ambiguous,
    AmbiguousTable,
    Missing,
};

struct TSqlColumnRefCandidate {
    const TInput* Input = nullptr;
    ui32 Position = 0;
    bool IsVirtual = false;
};

struct TSqlColumnRefMatch {
    ESqlColumnRefStatus Status = ESqlColumnRefStatus::Missing;
    const TInput* Input = nullptr;
    const TInput* RowInput = nullptr;
    TMaybe<ui32> Position;
    bool IsVirtual = false;
    TVector<TSqlColumnRefCandidate> Candidates;
};

TString ColumnRefErrorMessage(const TExprNode& node, ESqlColumnRefStatus status) {
    switch (status) {
        case ESqlColumnRefStatus::NoFrom:
            return "Column reference can't be used without FROM";
        case ESqlColumnRefStatus::UnknownAlias:
            return TStringBuilder() << "Unknown alias: " << node.Head().Content();
        case ESqlColumnRefStatus::Ambiguous:
            return TStringBuilder() << "Column reference is ambiguous: " << node.Tail().Content();
        case ESqlColumnRefStatus::AmbiguousTable:
            return TStringBuilder() << "Table reference is ambiguous: " << node.Tail().Content();
        case ESqlColumnRefStatus::Missing:
            return TStringBuilder() << "No such column: " << node.Tail().Content();
        case ESqlColumnRefStatus::Found:
        case ESqlColumnRefStatus::Row:
            break;
    }

    YQL_ENSURE(false, "Unexpected successful column reference status");
    return {};
}

TSqlColumnRefMatch ResolveSqlColumnRef(
    const TExprNode& node,
    TConstArrayRef<TInput> inputs,
    const THashSet<TString>& possibleAliases,
    bool scanColumnsOnly,
    bool projectionRefsResolved = false,
    bool allowProjection = true,
    bool joinPredicate = false);

bool ScanColumns(
    TExprNode::TPtr root,
    TInputs& inputs,
    const THashSet<TString>& possibleAliases,
    bool* hasStar,
    bool& hasColumnRef,
    THashSet<TString>& refs,
    THashMap<TString, THashSet<TString>>* qualifiedRefs,
    TExtContext& ctx,
    bool scanColumnsOnly,
    bool hasEmitPgStar = false,
    TUsingColumns usedInUsing = {},
    bool projectionRefsResolved = false,
    bool allowProjection = true,
    bool joinPredicate = false);

bool ScanColumnsForSublinks(
    bool& needRebuildSubLinks,
    bool& needRebuildTestExprs,
    const TNodeSet& sublinks,
    TInputs& inputs,
    const THashSet<TString>& possibleAliases,
    bool& hasColumnRef,
    THashSet<TString>& refs,
    THashMap<TString, THashSet<TString>>* qualifiedRefs,
    TExtContext& ctx,
    bool scanColumnsOnly);

void ScanAggregations(const TExprNode::TPtr& root, bool& hasAggregations, bool& isUniversal);

TMaybe<bool> ScanExprForMatchedGroup(
    const TExprNode::TPtr& row,
    const TExprNode& root,
    const TVector<TGroupExpr>& exprs,
    TNodeOnNodeOwnedMap& replaces,
    TNodeMap<ui64>& hashVisited,
    TNodeMap<TMaybe<bool>>& nodeVisited,
    TExprContext& ctx,
    TMaybe<ui32> groupingDepth,
    bool isYql,
    const TStructExprType* projectionType = nullptr);

////////////////////////////////////////////////////////////////////////////////

TString EscapeDotsInAlias(TStringBuf alias) {
    TStringBuilder sb;
    for (auto c: alias) {
        if (c == '.' || c == '\\') {
            sb << '\\';
        }
        sb << c;
    }
    return sb;
}
////////////////////////////////////////////////////////////////////////////////

// Expressions are hashed as bodies of top level lambdas, whose arguments are registered by callers
// with MakeArgumentHash(0, index). Arguments of nested lambdas are hashed by the lambda level counted
// from its innermost nested lambda and their position, e.g. in ($x) -> (($y) -> $x + $y) the arguments
// $x and $y are (2, 0) and (1, 0). Such a level depends only on the lambda itself, so the hash doesn't
// depend on where the expression is nested.
ui64 MakeArgumentHash(ui32 level, ui32 index) {
    return (static_cast<ui64>(level) << 32) | index;
}

ui32 CalculateLambdaLevel(const TExprNode& node, TNodeMap<ui32>& levels) {
    if (const auto it = levels.find(&node); it != levels.end()) {
        return it->second;
    }

    ui32 level = 0;
    for (const auto& child : node.Children()) {
        level = Max(level, CalculateLambdaLevel(*child, levels));
    }
    if (node.IsLambda()) {
        ++level;
    }

    levels.emplace(&node, level);
    return level;
}

// Registers hashes of arguments of all lambdas nested into the root.
void RegisterArgumentHashes(const TExprNode& root, TNodeMap<ui64>& visited) {
    TNodeMap<ui32> levels;
    TNodeSet registered;
    TVector<const TExprNode*> nodes = {&root};
    while (!nodes.empty()) {
        const auto* node = nodes.back();
        nodes.pop_back();
        if (!registered.emplace(node).second) {
            continue;
        }

        if (node->IsLambda()) {
            const ui32 level = CalculateLambdaLevel(*node, levels);
            for (ui32 index = 0; index < node->Head().ChildrenSize(); ++index) {
                visited.emplace(node->Head().Child(index), MakeArgumentHash(level, index));
            }
        }

        for (const auto& child : node->Children()) {
            nodes.push_back(child.Get());
        }
    }
}

// Arguments of the top level lambda must be registered in visited and RegisterArgumentHashes must be called for the root.
ui64 CalculateExprHash(const TExprNode& root, TNodeMap<ui64>& visited) {
    auto it = visited.find(&root);
    if (it != visited.end()) {
        return it->second;
    }

    ui64 hash = 0;
    switch (root.Type()) {
        case TExprNode::EType::Callable:
            hash = CseeHash(root.Content().size(), hash);
            hash = CseeHash(root.Content().data(), root.Content().size(), hash);
            [[fallthrough]];
        case TExprNode::EType::List:
        case TExprNode::EType::Arguments:
            hash = CseeHash(root.ChildrenSize(), hash);
            for (ui32 i = 0; i < root.ChildrenSize(); ++i) {
                hash = CombineHashes(CalculateExprHash(*root.Child(i), visited), hash);
            }

            break;
        case TExprNode::EType::Atom:
            hash = CseeHash(root.Content().size(), hash);
            hash = CseeHash(root.Content().data(), root.Content().size(), hash);
            hash = CseeHash(root.GetFlagsToCompare(), hash);
            break;
        case TExprNode::EType::World:
            break;
        case TExprNode::EType::Lambda:
            hash = CseeHash(root.ChildrenSize(), hash);
            hash = CseeHash(root.Head().ChildrenSize(), hash);
            for (ui32 bodyIndex = 1; bodyIndex < root.ChildrenSize(); ++bodyIndex) {
                hash = CombineHashes(CalculateExprHash(*root.Child(bodyIndex), visited), hash);
            }
            break;
        case TExprNode::EType::Argument:
            YQL_ENSURE(false, "Unregistered lambda argument");
            break;
        default:
            YQL_ENSURE(false, "Unexpected node type");
    }

    visited.emplace(&root, hash);
    return hash;
}

////////////////////////////////////////////////////////////////////////////////

using TArgumentPairs = TNodeMap<const TExprNode*>;
using TNodePairs = THashSet<std::pair<const TExprNode*, const TExprNode*>>;

// Compares expressions up to renaming of lambda arguments: a left argument equals only the right argument
// bound at the corresponding place, i.e. by the corresponding lambda or as the corresponding top level argument.
bool ExprNodesEquals(const TExprNode& left, const TExprNode& right, TArgumentPairs& arguments, TNodePairs& visited) {
    if (!visited.emplace(&left, &right).second) {
        return true;
    }

    if (left.Type() != right.Type()) {
        return false;
    }

    switch (left.Type()) {
        case TExprNode::EType::Callable:
            if (left.Content() != right.Content()) {
                return false;
            }

            [[fallthrough]];
        case TExprNode::EType::List:
        case TExprNode::EType::Arguments:
            if (left.ChildrenSize() != right.ChildrenSize()) {
                return false;
            }

            for (ui32 i = 0; i < left.ChildrenSize(); ++i) {
                if (!ExprNodesEquals(*left.Child(i), *right.Child(i), arguments, visited)) {
                    return false;
                }
            }

            return true;
        case TExprNode::EType::Atom:
            return left.Content() == right.Content() && left.GetFlagsToCompare() == right.GetFlagsToCompare();
        case TExprNode::EType::Argument: {
            const auto it = arguments.find(&left);
            return it != arguments.end() && it->second == &right;
        }
        case TExprNode::EType::World:
            return true;
        case TExprNode::EType::Lambda:
            if (left.ChildrenSize() != right.ChildrenSize()) {
                return false;
            }

            if (left.Head().ChildrenSize() != right.Head().ChildrenSize()) {
                return false;
            }

            for (ui32 i = 0; i < left.Head().ChildrenSize(); ++i) {
                arguments[left.Head().Child(i)] = right.Head().Child(i);
            }

            for (ui32 i = 1; i < left.ChildrenSize(); ++i) {
                if (!ExprNodesEquals(*left.Child(i), *right.Child(i), arguments, visited)) {
                    return false;
                }
            }

            return true;
        default:
            YQL_ENSURE(false, "Unexpected node type");
    }
}

// Compares bodies of top level lambdas with the given arguments.
bool ExprNodesEquals(const TExprNode& left, const TExprNode& leftArgument, const TExprNode& right, const TExprNode& rightArgument) {
    TArgumentPairs arguments = {{&leftArgument, &rightArgument}};
    TNodePairs visited;
    return ExprNodesEquals(left, right, arguments, visited);
}

////////////////////////////////////////////////////////////////////////////////

void ScanSublinks(TExprNode::TPtr root, TNodeSet& sublinks, bool& isUniversal) {
    isUniversal = false;
    VisitExpr(root, [&](const TExprNode::TPtr& node) {
        // Lambda bodies may not be annotated yet, so a deferred column name has no type either.
        if ((node->IsCallable({"YqlColumnRef", "YqlColumnRefOrType"}) && node->ChildrenSize() && node->Tail().IsCallable("EvaluateAtom")) ||
            (node->IsCallable("YqlColumnOrAccess") && node->ChildrenSize() > 2 && node->Child(2)->IsCallable("EvaluateAtom"))) {
            isUniversal = true;
            return false;
        }
        if (node->IsCallable({"PgSubLink", "YqlSubLink", "YqlColumnRef", "YqlColumnRefOrType", "YqlColumnOrAccess"}) &&
            node->GetTypeAnn() && node->GetTypeAnn()->GetKind() == ETypeAnnotationKind::Universal) {
            isUniversal = true;
            return false;
        }
        if (node->IsCallable({"PgSubLink", "YqlSubLink"})) {
            sublinks.insert(node.Get());
            return false;
        }

        return true;
    });
}

bool IsVisibleSqlColumn(const TInput& input, TStringBuf name) {
    return !name.StartsWith("_yql_") || (input.AllowSystemColumns && input.Order &&
        AnyOf(*input.Order, [&](const auto& column) { return column.LogicalName == name || column.PhysicalName == name; }));
}

TMaybe<ui32> FindYqlInputColumn(const TInput& input, TStringBuf name, bool* isVirtual) {
    if (input.Order) {
        if (isVirtual) {
            *isVirtual = false;
        }
        auto column = FindIf(*input.Order, [&](const auto& item) { return name == item.LogicalName; });
        if (column == input.Order->end() && !input.CaseSensitive) {
            column = FindIf(*input.Order, [&](const auto& item) { return AsciiEqualsIgnoreCase(name, item.LogicalName); });
        }
        if (column == input.Order->end()) {
            return Nothing();
        }
        auto index = input.Type->FindItem(column->PhysicalName);
        YQL_ENSURE(index, "Column order refers to a missing field: " << column->PhysicalName);
        return index;
    }
    return input.FindColumn(name, isVirtual);
}

TMaybe<ui32> FindInputColumn(const TInput& input, const TExprNode& reference, bool* isVirtual) {
    const auto name = reference.Tail().Content();
    return reference.IsCallable({"YqlColumnRef", "YqlColumnRefOrType"})
        ? FindYqlInputColumn(input, name, isVirtual)
        : input.FindColumn(name, isVirtual);
}

bool IsAmbiguousColumn(const TInput& input, TStringBuf name) {
    if (!input.Order) {
        return false;
    }
    if (input.CaseSensitive) {
        return CountIf(*input.Order, [&](const auto& column) { return name == column.LogicalName; }) > 1;
    }
    return input.Order->IsDuplicatedIgnoreCase(TString(name));
}

TSqlColumnRefMatch ResolveSqlColumnRef(
    const TExprNode& node,
    TConstArrayRef<TInput> inputs,
    const THashSet<TString>& possibleAliases,
    bool scanColumnsOnly,
    bool projectionRefsResolved,
    bool allowProjection,
    bool joinPredicate)
{
    YQL_ENSURE(node.IsCallable({"YqlColumnRef", "YqlColumnRefOrType", "PgColumnRef"}));

    if (inputs.empty()) {
        return {.Status = ESqlColumnRefStatus::NoFrom};
    }

    // A list of aliases identifies the operands of a correlated join result.
    const bool outerJoin = node.IsCallable("YqlColumnRef") && node.ChildrenSize() == 2 && node.Head().IsList();
    // A join star has already resolved each logical name to a physical field.
    const bool bound = node.IsCallable("YqlColumnRef") && node.ChildrenSize() == 3;
    const bool qualified = bound || (node.ChildrenSize() == 2 && !outerJoin);
    if (qualified && !possibleAliases.contains(TString(node.Head().Content()))) {
        return {.Status = ESqlColumnRefStatus::UnknownAlias};
    }

    const TString columnName(node.Tail().Content());
    const TInput* matchedAliasInput = nullptr;
    const TInput* matchedAliasInputI = nullptr;
    ui32 matchedAliasICount = 0;

    for (ui32 priority : {TInput::Projection, TInput::Current, TInput::External}) {
        if (priority == TInput::Projection && !allowProjection) {
            continue;
        }
        ui32 matches = 0;
        const TInput* matchedInput = nullptr;
        TMaybe<ui32> matchedPosition;
        bool matchedIsVirtual = false;
        TVector<TSqlColumnRefCandidate> candidates;

        for (const auto& input : inputs) {
            // A semi/anti ON predicate lowered to EXISTS still sees both operands
            // in the same scope. Keep the external tag for correlation tracking.
            const auto lookupPriority = joinPredicate && input.Priority == TInput::External ? TInput::Current : input.Priority;
            if (priority != lookupPriority) {
                continue;
            }
            if (outerJoin && (input.Priority != TInput::External ||
                              !AnyOf(node.Head().Children(), [&](const auto& alias) { return alias->IsAtom(input.Alias); }))) {
                continue;
            }
            if (qualified && (input.Alias.empty() || node.Head().Content() != input.Alias)) {
                continue;
            }

            if (node.IsCallable("PgColumnRef") && !input.Alias.empty()) {
                if (columnName == input.Alias) {
                    matchedAliasInput = &input;
                } else if (AsciiEqualsIgnoreCase(columnName, input.Alias)) {
                    ++matchedAliasICount;
                    matchedAliasInputI = &input;
                }
            }

            if (!bound && !(projectionRefsResolved && input.Priority == TInput::Projection) &&
                IsAmbiguousColumn(input, columnName)) {
                return {.Status = ESqlColumnRefStatus::Ambiguous};
            }

            bool isVirtual = false;
            if (const auto position = bound ? input.Type->FindItem(node.Child(1)->Content()) : FindInputColumn(input, node, &isVirtual)) {
                ++matches;
                matchedInput = &input;
                matchedPosition = position;
                matchedIsVirtual = isVirtual;
                candidates.push_back({.Input = &input, .Position = *position, .IsVirtual = isVirtual});
            }
        }

        if (matches) {
            return {
                .Status = !scanColumnsOnly && matches > 1 ? ESqlColumnRefStatus::Ambiguous : ESqlColumnRefStatus::Found,
                .Input = matchedInput,
                .Position = matchedPosition,
                .IsVirtual = matchedIsVirtual,
                .Candidates = std::move(candidates),
            };
        }

        if (priority == TInput::External) {
            if (scanColumnsOnly) {
                return {.Status = ESqlColumnRefStatus::Missing};
            }

            const TInput* rowInput = nullptr;
            if (matchedAliasInput) {
                rowInput = matchedAliasInput;
            } else if (matchedAliasInputI) {
                rowInput = matchedAliasInputI;
            }

            if (!matchedAliasInput && matchedAliasICount > 1) {
                return {.Status = ESqlColumnRefStatus::AmbiguousTable};
            }
            if (rowInput) {
                return {.Status = ESqlColumnRefStatus::Row, .RowInput = rowInput};
            }
        }
    }

    return {.Status = ESqlColumnRefStatus::Missing};
}

bool IsUsingColumnMatch(const TSqlColumnRefMatch& match, const TUsingColumn& column) {
    if (column.InputColumns.empty()) {
        return match.Status != ESqlColumnRefStatus::NoFrom;
    }
    if ((match.Status != ESqlColumnRefStatus::Found && match.Status != ESqlColumnRefStatus::Ambiguous) ||
        match.Candidates.empty()) {
        return false;
    }
    return AllOf(match.Candidates, [&](const auto& candidate) {
        const auto* item = candidate.Input->Type->GetItems()[candidate.Position];
        return column.Contains(candidate.Input->Alias, item->GetCleanName(candidate.IsVirtual));
    });
}

const TUsingColumn* FindUniqueUsingColumn(const TUsingColumns& columns, TStringBuf name, const TSqlColumnRefMatch& match) {
    const auto lower = NormalizeColumnName(name, /*caseSensitive=*/false);
    const TUsingColumn* result = nullptr;
    // Physical input identities distinguish native keys such as Key and key.
    for (const auto& [key, column] : columns) {
        if (NormalizeColumnName(column.Name, /*caseSensitive=*/false) == lower && IsUsingColumnMatch(match, column)) {
            if (result && (column.ValueIdentity.empty() || column.ValueIdentity != result->ValueIdentity)) {
                return nullptr;
            }
            if (!result || column.Order < result->Order) {
                result = &column;
            }
        }
    }
    return result;
}

bool ScanColumns(
    TExprNode::TPtr root,
    TInputs& inputs,
    const THashSet<TString>& possibleAliases,
    bool* hasStar,
    bool& hasColumnRef,
    THashSet<TString>& refs,
    THashMap<TString, THashSet<TString>>* qualifiedRefs,
    TExtContext& ctx,
    bool scanColumnsOnly,
    bool hasEmitPgStar,
    TUsingColumns usedInUsing,
    bool projectionRefsResolved,
    bool allowProjection,
    bool joinPredicate)
{
    bool isError = false;
    VisitExpr(root, [&](const TExprNode::TPtr& input) {
        const auto node = input->IsCallable("YqlColumnOrAccess")
            ? BuildYqlColumnOrAccessRef(input, possibleAliases, ctx.Expr)
            : input;
        if (!node) {
            isError = true;
            return false;
        }

        if (node->IsCallable({"PgSubLink", "YqlSubLink"})) {
            return false;
        } else if (allowProjection && node->IsCallable({"YqlAgg", "PgAgg", "YqlGrouping", "PgGrouping"})) {
            if (!ScanColumns(node, inputs, possibleAliases, hasStar, hasColumnRef, refs, qualifiedRefs,
                             ctx, scanColumnsOnly, hasEmitPgStar, usedInUsing, projectionRefsResolved, /*allowProjection=*/false, joinPredicate)) {
                isError = true;
            }
            return false;
        } else if (node->IsCallable({"YqlStar", "PgStar"}) || (IsRegexStar(*node) && node->ChildrenSize() == 1)) {
            if (!hasStar) {
                ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(node->Pos()), "Star is not allowed here"));
                isError = true;
                return false;
            }

            if (*hasStar) {
                ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(node->Pos()), "Duplicate star"));
                isError = true;
                return false;
            }

            if (hasColumnRef) {
                ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(node->Pos()), "Star is incompatible to column reference"));
                isError = true;
                return false;
            }

            *hasStar = true;
            if (inputs.empty()) {
                ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(node->Pos()), "Star can't be used without FROM"));
                isError = true;
                return false;
            }
        } else if (node->IsCallable({"YqlQualifiedStar", "PgQualifiedStar"}) || (IsRegexStar(*node) && node->ChildrenSize() == 2)) {
            if (!hasStar || !qualifiedRefs) {
                ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(node->Pos()), "Star is not allowed here"));
                isError = true;
                return false;
            }

            if (*hasStar) {
                ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(node->Pos()), "Star is incompatible to column reference"));
                isError = true;
                return false;
            }

            hasColumnRef = true;
            if (inputs.empty()) {
                ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(node->Pos()), "Column reference can't be used without FROM"));
                isError = true;
                return false;
            }

            TString alias(node->Child(IsRegexStar(*node) ? 1 : 0)->Content());
            if (possibleAliases.find(alias) == possibleAliases.end()) {
                if (IsRegexStar(*node)) {
                    return false;
                }
                ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(node->Pos()), TStringBuilder() << "Unknown alias: " << alias));
                isError = true;
                return false;
            }

            if (const TInput* match = FindQualifiedStarInput(inputs, alias)) {
                TInput& starInput = inputs[match - inputs.data()];
                for (const auto* item : starInput.Type->GetItems()) {
                    if (IsVisibleSqlColumn(starInput, item->GetName())) {
                        (*qualifiedRefs)[alias].insert(TString(item->GetName()));
                        if (starInput.Priority == TInput::External) {
                            starInput.UsedExternalColumns.insert(TString(item->GetName()));
                        }
                    }
                }
            }
        } else if (node->IsCallable({"YqlColumnRef", "YqlColumnRefOrType", "YqlColumnRefOrDefault", "PgColumnRef"})) {
            const bool hasDefault = node->IsCallable("YqlColumnRefOrDefault");
            const auto reference = hasDefault
                                       ? ctx.Expr.NewCallable(node->Pos(), "YqlColumnRef", {node->TailPtr()})
                                       : node;
            const bool columnOrType = reference->IsCallable("YqlColumnRefOrType");
            if (hasStar && *hasStar && !hasEmitPgStar) {
                ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(reference->Pos()), "Star is incompatible to column reference"));
                isError = true;
                return false;
            }

            hasColumnRef = true;

            const auto match = ResolveSqlColumnRef(*reference, inputs, possibleAliases, scanColumnsOnly, projectionRefsResolved, allowProjection, joinPredicate);

            const auto deferred = columnOrType && match.Status != ESqlColumnRefStatus::AmbiguousTable;
            if (const auto* column = FindUniqueUsingColumn(usedInUsing, reference->Tail().Content(), match);
                reference->ChildrenSize() == 1 && column)
            {
                refs.insert(column->Name);
                return true;
            }

            switch (match.Status) {
                case ESqlColumnRefStatus::Found: {
                    const auto& input = *match.Input;
                    const TString foundColumn(reference->IsCallable({"YqlColumnRef", "YqlColumnRefOrType"})
                                                  ? input.Type->GetItems()[*match.Position]->GetCleanName(match.IsVirtual)
                                                  : reference->Tail().Content());
                    if (qualifiedRefs && !input.Alias.empty()) {
                        (*qualifiedRefs)[input.Alias].insert(foundColumn);
                    } else {
                        refs.insert(foundColumn);
                    }
                    const auto recordExternalColumn = [&](const TInput* candidateInput, ui32 position, bool isVirtual) {
                        if (candidateInput->Priority == TInput::External) {
                            const auto& candidateItem = candidateInput->Type->GetItems()[position];
                            inputs[candidateInput - inputs.data()].UsedExternalColumns.insert(TString(candidateItem->GetCleanName(isVirtual)));
                        }
                    };
                    if (match.Candidates.empty()) {
                        recordExternalColumn(match.Input, *match.Position, match.IsVirtual);
                    }
                    for (const auto& candidate : match.Candidates) {
                        recordExternalColumn(candidate.Input, candidate.Position, candidate.IsVirtual);
                    }
                    return true;
                }
                case ESqlColumnRefStatus::Row:
                    for (const auto& item : match.RowInput->Type->GetItems()) {
                        if (IsVisibleSqlColumn(*match.RowInput, item->GetName())) {
                            refs.insert(TString(item->GetName()));
                            if (match.RowInput->Priority == TInput::External) {
                                inputs[match.RowInput - inputs.data()].UsedExternalColumns.insert(TString(item->GetName()));
                            }
                        }
                    }
                    return true;
                case ESqlColumnRefStatus::NoFrom:
                    if (hasDefault) {
                        return false;
                    }
                    if (deferred) {
                        return true;
                    }
                    ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(reference->Pos()), ColumnRefErrorMessage(*reference, match.Status)));
                    break;
                case ESqlColumnRefStatus::UnknownAlias:
                    if (deferred) {
                        return true;
                    }
                    ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(reference->Pos()), ColumnRefErrorMessage(*reference, match.Status)));
                    break;
                case ESqlColumnRefStatus::Ambiguous:
                    if (deferred) {
                        return true;
                    }
                    ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(reference->Pos()), ColumnRefErrorMessage(*reference, match.Status)));
                    break;
                case ESqlColumnRefStatus::AmbiguousTable:
                    ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(reference->Pos()), ColumnRefErrorMessage(*reference, match.Status)));
                    break;
                case ESqlColumnRefStatus::Missing:
                    if (hasDefault) {
                        return false;
                    }
                    if (scanColumnsOnly || deferred) {
                        return true;
                    }
                    ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(reference->Pos()), ColumnRefErrorMessage(*reference, match.Status)));
                    break;
            }
            isError = true;
            return false;
        }
        return true;
    });

    return !isError;
}

bool ScanColumnsForSublinks(
    bool& needRebuildSubLinks,
    bool& needRebuildTestExprs,
    const TNodeSet& sublinks,
    TInputs& inputs,
    const THashSet<TString>& possibleAliases,
    bool& hasColumnRef,
    THashSet<TString>& refs,
    THashMap<TString, THashSet<TString>>* qualifiedRefs,
    TExtContext& ctx,
    bool scanColumnsOnly)
{
    needRebuildSubLinks = false;
    needRebuildTestExprs = false;
    for (const auto& s : sublinks) {
        if (s->Child(1)->IsCallable("Void")) {
            needRebuildSubLinks = true;
        }

        const auto& testRowLambda = *s->Child(3);
        if (!testRowLambda.IsCallable("Void")) {
            YQL_ENSURE(testRowLambda.IsLambda());
            if (s->Child(2)->IsCallable("Void")) {
                needRebuildTestExprs = true;

                if (!ScanColumns(testRowLambda.TailPtr(), inputs, possibleAliases, /*hasStar=*/nullptr, hasColumnRef,
                    refs, qualifiedRefs, ctx, scanColumnsOnly, /*hasEmitPgStar=*/false, {},
                    /*projectionRefsResolved=*/false, /*allowProjection=*/true)) {
                    return false;
                }
            }
        }
    }

    return true;
}

void ScanAggregations(const TExprNode::TPtr& root, bool& hasAggregations, bool& isUniversal) {
    isUniversal = false;
    VisitExpr(root, [&](const TExprNode::TPtr& node) {
        if (node->IsCallable({"PgAgg", "YqlAgg"})) {
            hasAggregations = true;
            return false;
        }

        if (node->IsCallable({"PgGrouping", "YqlGrouping"})) {
            hasAggregations = true;
            return false;
        }

        if (node->IsCallable({"PgSubLink", "YqlSubLink"})) {
            return false;
        }

        return true;
    });

    TNodeSet sublinks;
    ScanSublinks(root, sublinks, isUniversal);
    if (isUniversal) {
        return;
    }

    for (const auto& s : sublinks) {
        const auto& testRowLambda = *s->Child(3);
        if (!testRowLambda.IsCallable("Void")) {
            YQL_ENSURE(testRowLambda.IsLambda());
            ScanAggregations(testRowLambda.TailPtr(), hasAggregations, isUniversal);
            if (isUniversal) {
                return;
            }
        }
    }
}

TMaybe<bool> ScanExprForMatchedGroup(
    const TExprNode::TPtr& row,
    const TExprNode& root,
    const TVector<TGroupExpr>& exprs,
    TNodeOnNodeOwnedMap& replaces,
    TNodeMap<ui64>& hashVisited,
    TNodeMap<TMaybe<bool>>& nodeVisited,
    TExprContext& ctx,
    TMaybe<ui32> groupingDepth,
    bool isYql,
    const TStructExprType* projectionType)
{
    auto it = nodeVisited.find(&root);
    if (it != nodeVisited.end()) {
        return it->second;
    }

    // SELECT aliases referenced in ORDER BY must not be replaced with input group keys.
    if (!groupingDepth && projectionType && root.IsCallable("Member") && root.HeadPtr() == row &&
        projectionType->FindItem(root.Tail().Content())) {
        nodeVisited[&root] = false;
        return false;
    }

    if (root.IsCallable({"PgSubLink", "YqlSubLink"})) {
        const auto& testRowLambda = *root.Child(3);
        if (!testRowLambda.IsCallable("Void")) {
            hashVisited[testRowLambda.Head().Child(0)] = MakeArgumentHash(0, 0); // original row
            hashVisited[testRowLambda.Head().Child(1)] = MakeArgumentHash(0, 1); // sublink value
            // The sublink test uses input columns, not the outer SELECT projection.
            ScanExprForMatchedGroup(testRowLambda.Head().ChildPtr(0), testRowLambda.Tail(),
                                    exprs, replaces, hashVisited, nodeVisited, ctx, Nothing(), isYql, /*projectionType=*/nullptr);
        }

        nodeVisited[&root] = false;
        return false;
    }

    if (root.IsCallable({"PgAgg", "YqlAgg"})) {
        nodeVisited[&root] = false;
        return false;
    }

    if (root.IsCallable({"PgGrouping", "YqlGrouping"})) {
        groupingDepth = 0;
    }

    bool hasChanges = false;
    for (const auto& child : root.Children()) {
        auto childrenDepth = groupingDepth;
        if (childrenDepth.Defined()) {
            childrenDepth = *childrenDepth + 1;
        }

        auto ret = ScanExprForMatchedGroup(row, *child, exprs, replaces, hashVisited, nodeVisited, ctx, childrenDepth, isYql, projectionType);
        if (!ret) {
            nodeVisited[&root] = Nothing();
            return Nothing();
        }

        if (!*ret) {
            hasChanges = true;
        }
    }

    if (groupingDepth.Defined() && *groupingDepth == 0) {
        for (const auto& child : root.Children()) {
            if (child->IsCallable({"PgGroupRef", "YqlGroupRef"})) {
                continue;
            }

            if (!replaces.contains(child.Get())) {
                ctx.AddError(TIssue(ctx.GetPosition(root.Pos()),
                    "arguments to GROUPING must be grouping expressions of the associated query level"));
                return Nothing();
            }
        }
    }

    if (hasChanges) {
        nodeVisited[&root] = false;
        return false;
    }

    if (!exprs.empty() && (!groupingDepth || *groupingDepth == 1)) {
        ui64 hash = CalculateExprHash(root, hashVisited);
        for (ui32 i = 0; i < exprs.size(); ++i) {
            if (exprs[i].Hash != hash) {
                continue;
            }
            if (!ExprNodesEquals(*exprs[i].OriginalRoot, *exprs[i].Row, root, *row)) {
                continue;
            }

            // clang-format off
            replaces[&root] = ctx.Builder(root.Pos())
                .Callable(isYql ? "YqlGroupRef" : "PgGroupRef")
                    .Add(0, row)
                    .Add(1, exprs[i].TypeNode)
                    .Atom(2, ToString(i))
                    .Do([&](TExprNodeBuilder& ref) -> TExprNodeBuilder& {
                        return exprs[i].MemberName.IsInited() ? ref.Atom(3, exprs[i].MemberName) : ref;
                    })
                .Seal()
                .Build();
            // clang-format on

            nodeVisited[&root] = false;
            return false;
        }
    }

    nodeVisited[&root] = true;
    return true;
}

////////////////////////////////////////////////////////////////////////////////

TVector<TExprNode::TPtr> InferSqlGroupRefTypes(
    const TExprNode& groupExprs,
    const TExprNode& groupSets,
    TExprContext& ctx,
    bool isYql)
{
    if (isYql) {
        return InferYqlGroupRefTypes(groupExprs, groupSets, ctx);
    }

    return InferPgGroupRefTypes(groupExprs, ctx);
}

TExprNode::TPtr ReplaceGroupByExpr(
    const TExprNode::TPtr& root,
    const TExprNode& groupExprs,
    const TExprNode& groupSets,
    TExprContext& ctx,
    bool isYql,
    const TStructExprType* projectionType = nullptr)
{
    TVector<TExprNode::TPtr> types = InferSqlGroupRefTypes(groupExprs, groupSets, ctx, isYql);
    YQL_ENSURE(types.size() == groupExprs.ChildrenSize());

    const bool isAnyGroupByAliasPresent = HasAnyGroupByAlias(groupExprs);
    TVector<TGroupExpr> exprs(Reserve(groupExprs.ChildrenSize()));
    for (ui32 index = 0; index < groupExprs.ChildrenSize(); ++index) {
        const auto& group = *groupExprs.Child(index);
        // Named keys follow all unnamed keys and are resolved by name alone.
        if (HasGroupByAlias(group)) {
            break;
        }
        const auto& lambda = *group.Child(1);

        TNodeMap<ui64> visited;
        visited[&lambda.Head().Head()] = MakeArgumentHash(0, 0);
        RegisterArgumentHashes(lambda.Tail(), visited);
        ui64 hash = CalculateExprHash(lambda.Tail(), visited);

        TStringBuf memberName;
        if (!isAnyGroupByAliasPresent) {
            IsPlainMemberOverArg(lambda.Tail(), memberName);
        }
        exprs.push_back({
            .OriginalRoot = lambda.TailPtr(),
            .Row = lambda.Head().HeadPtr(),
            .Hash = hash,
            .TypeNode = std::move(types[index]),
            .MemberName = memberName,
        });
    }

    TNodeOnNodeOwnedMap replaces;
    TNodeMap<ui64> hashVisited;
    TNodeMap<TMaybe<bool>> nodeVisited;
    if (projectionType) {
        // ORDER BY output columns have priority over input grouping expressions.
        // Preserve them so projection rebinding cannot cycle back to GroupRef.
        VisitExpr(root->TailPtr(), [&](const TExprNode::TPtr& node) {
            if (node->IsCallable({"YqlAgg", "PgAgg", "YqlGrouping", "PgGrouping", "YqlSubLink", "PgSubLink"})) {
                return false;
            }
            if (node->IsCallable("Member") && node->Child(0) == root->Head().Child(0) &&
                projectionType->FindItem(node->Tail().Content())) {
                nodeVisited[node.Get()] = false;
            }
            return true;
        });
    }
    hashVisited[&root->Head().Head()] = MakeArgumentHash(0, 0);
    RegisterArgumentHashes(root->Tail(), hashVisited);
    auto scanStatus = ScanExprForMatchedGroup(root->Head().HeadPtr(), root->Tail(), exprs, replaces, hashVisited, nodeVisited, ctx, Nothing(), isYql, projectionType);
    if (!scanStatus) {
        return nullptr;
    }

    auto ret = root;
    if (replaces.empty()) {
        return ret;
    }

    TOptimizeExprSettings settings(nullptr);
    settings.VisitTuples = true;
    auto status = RemapExpr(ret, ret, replaces, ctx, settings);
    YQL_ENSURE(status != IGraphTransformer::TStatus::Error);
    return ret;
}

bool ReplaceProjectionRefs(
    TExprNode::TPtr& lambda,
    const TStringBuf& scope,
    const TProjectionOrders& projectionOrders,
    const TExprNode::TPtr& result,
    TExprContext& ctx)
{
    if (result) {
        YQL_ENSURE(result->Tail().ChildrenSize() == projectionOrders.size());
    }

    TColumnOrder outputOrder;
    if (!result) {
        for (const auto& projectionOrder : projectionOrders) {
            for (const auto& column : projectionOrder->first) {
                outputOrder.AddColumn(column.LogicalName);
            }
        }
    }

    TOptimizeExprSettings optSettings(nullptr);
    optSettings.VisitChecker = [](const TExprNode& node) {
        return !node.IsCallable({"PgSubLink", "YqlSubLink"});
    };

    auto status = OptimizeExpr(lambda, lambda, [&](const TExprNode::TPtr& node, TExprContext&) -> TExprNode::TPtr {
        if (node->IsCallable("PgProjectionRef")) {
            if (result) {
                YQL_ENSURE(projectionOrders.size() == result->Tail().ChildrenSize());
            }

            auto index = FromString<ui32>(node->Head().Content());
            ui32 current = 0;
            for (ui32 i = 0; i < projectionOrders.size(); ++i) {
                if (index >= current && index < current + projectionOrders[i]->first.Size()) {
                    TStringBuf column = result ? projectionOrders[i]->first[index - current].PhysicalName
                                               : outputOrder[index].PhysicalName;
                    TString alias;
                    column = RemoveAlias(column, alias);

                    if (result && projectionOrders[i]->second) {
                        // expression subgraph
                        const auto& lambda = result->Tail().Child(i)->Tail();
                        return lambda.TailPtr();
                    }

                    if (!result || alias.empty()) {
                        // clang-format off
                        return ctx.Builder(node->Pos())
                            .Callable("PgColumnRef")
                                .Atom(0, column)
                            .Seal()
                            .Build();
                        // clang-format on
                    }

                    // clang-format off
                    return ctx.Builder(node->Pos())
                        .Callable("PgColumnRef")
                            .Atom(0, alias)
                            .Atom(1, column)
                        .Seal()
                        .Build();
                    // clang-format on
                }

                current += projectionOrders[i]->first.Size();
            }

            ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), TStringBuilder() << scope << ": position " << (1 + index) << " is not in select list"));
            return nullptr;
        }

        return node;
    }, ctx, optSettings);

    return status != IGraphTransformer::TStatus::Error;
}

TInput BuildProjectionInput(const TProjectionOrders& projectionOrders, const THashSet<ui32>& aliases,
    TVector<ui32>& positions, bool caseSensitive, TExprContext& ctx)
{
    // Alias resolution needs names before projection expressions have been type-checked.
    TColumnOrder order;
    TVector<const TItemExprType*> items;
    ui32 position = 0;
    for (ui32 index = 0; index < projectionOrders.size(); ++index) {
        for (const auto& column : projectionOrders[index]->first) {
            if (aliases.contains(index)) {
                const auto name = order.AddColumn(column.LogicalName);
                items.push_back(ctx.MakeType<TItemExprType>(name, ctx.MakeType<TVoidExprType>()));
                positions.push_back(position);
            }
            ++position;
        }
    }
    return TInput{ .Alias="", .Type=ctx.MakeType<TStructExprType>(items), .Order=std::move(order),
        .Priority=TInput::Projection, .UsedExternalColumns={}, .CaseSensitive=caseSensitive };
}

TExprNode::TPtr MakeNamedProjectionRef(const TExprNode::TPtr& node, const TInputs& inputs,
    TArrayRef<const ui32> positions, TExprContext& ctx)
{
    if (!node->IsCallable("YqlColumnRef") || node->ChildrenSize() != 1) {
        return node;
    }
    const auto match = ResolveSqlColumnRef(*node, inputs, {}, /*scanColumnsOnly=*/false);
    if (match.Status == ESqlColumnRefStatus::Ambiguous) {
        ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), ColumnRefErrorMessage(*node, match.Status)));
        return nullptr;
    }
    if (match.Status != ESqlColumnRefStatus::Found) {
        return node;
    }
    const auto name = match.Input->Type->GetItems()[*match.Position]->GetName();
    const auto& order = *match.Input->Order;
    const auto column = FindIf(order, [&](const auto& item) { return item.PhysicalName == name; });
    YQL_ENSURE(column != order.end(), "Resolved projection column is missing from its order");
    return ctx.NewCallable(node->Pos(), "PgProjectionRef", {ctx.NewAtom(node->Pos(), ToString(positions[column - order.begin()]))});
}

TMaybe<THashSet<ui32>> ParseProjectionAliases(const TExprNode& aliasIndexes, const TProjectionOrders& projectionOrders,
    TStringBuf settingName, TExprContext& ctx)
{
    THashSet<ui32> aliases;
    for (const auto& item : aliasIndexes.Children()) {
        ui32 index;
        if (!TryFromString(item->Content(), index) || index >= projectionOrders.size()) {
            ctx.AddError(TIssue(ctx.GetPosition(item->Pos()), TStringBuilder() << "Invalid projection index in " << settingName));
            return Nothing();
        }
        aliases.insert(index);
    }
    return aliases;
}

// Resolve bare keys, including keys inside grouping sets, without substituting inside expressions.
bool ReplaceGroupByProjectionAlias(TExprNode::TPtr& lambda, const TInputs& inputs, const THashSet<TString>& possibleAliases,
    const TProjectionOrders& projectionOrders, const TExprNode& aliasIndexes, bool caseSensitive, TExprContext& ctx)
{
    const auto aliases = ParseProjectionAliases(aliasIndexes, projectionOrders, "group_by_projection_aliases", ctx);
    if (!aliases) {
        return false;
    }
    TVector<ui32> positions;
    const TInputs projectionInputs = {BuildProjectionInput(projectionOrders, *aliases, positions, caseSensitive, ctx)};
    TOptimizeExprSettings settings(nullptr);
    settings.VisitChecker = [](const TExprNode& node) {
        return node.IsList() || node.IsCallable({"YqlGroupingSet", "YqlColumnRef"});
    };
    auto body = lambda->TailPtr();
    const auto status = OptimizeExpr(body, body, [&](const TExprNode::TPtr& node, TExprContext& ctx) {
        if (!node->IsCallable("YqlColumnRef") || node->ChildrenSize() != 1 ||
            ResolveSqlColumnRef(*node, inputs, possibleAliases, /*scanColumnsOnly=*/false).Status != ESqlColumnRefStatus::Missing) {
            return node;
        }
        return MakeNamedProjectionRef(node, projectionInputs, positions, ctx);
    }, ctx, settings);
    if (status == IGraphTransformer::TStatus::Error) {
        return false;
    }
    if (body != lambda->TailPtr()) {
        lambda = ctx.ChangeChild(*lambda, 1, std::move(body));
    }
    return true;
}

bool ReplaceHavingProjectionRefs(TExprNode::TPtr& lambda, const TProjectionOrders& projectionOrders,
    const TExprNode::TPtr& result, const TExprNode& aliasIndexes, bool caseSensitive, TExprContext& ctx)
{
    const auto aliases = ParseProjectionAliases(aliasIndexes, projectionOrders, "having_projection_aliases", ctx);
    if (!aliases) {
        return false;
    }
    TVector<ui32> positions;
    const TInputs inputs = {BuildProjectionInput(projectionOrders, *aliases, positions, caseSensitive, ctx)};
    TOptimizeExprSettings settings(nullptr);
    settings.VisitChecker = [](const TExprNode& node) {
        return !node.IsCallable({"YqlAgg", "PgAgg", "YqlSubLink", "PgSubLink"});
    };
    auto status = OptimizeExpr(lambda, lambda, [&](const TExprNode::TPtr& node, TExprContext& ctx) {
        return MakeNamedProjectionRef(node, inputs, positions, ctx);
    }, ctx, settings);
    return status != IGraphTransformer::TStatus::Error &&
        ReplaceProjectionRefs(lambda, "HAVING", projectionOrders, result, ctx);
}

bool ValidateAggregates(const TExprNode::TPtr& root, bool allowAggregates, TStringBuf scope, TExprContext& ctx) {
    bool valid = true;
    VisitExpr(root, [&](const TExprNode::TPtr& node) {
        if (!valid || node->IsCallable({"YqlSubLink", "PgSubLink"})) {
            return false;
        }
        if (!node->IsCallable({"YqlAgg", "PgAgg", "YqlGrouping", "PgGrouping"})) {
            return true;
        }
        if (!allowAggregates) {
            ctx.AddError(TIssue(ctx.GetPosition(node->Pos()),
                TStringBuilder() << "Aggregate functions are not allowed in " << scope));
            valid = false;
            return false;
        }
        for (const auto& child : node->Children()) {
            if (!ValidateAggregates(child, /*allowAggregates=*/false, "aggregate arguments", ctx)) {
                valid = false;
                break;
            }
        }
        return false;
    });
    return valid;
}

bool ValidateGroupedColumns(const TExprNode& lambda, TExprContext& ctx, const TStructExprType* projectionType = nullptr) {
    bool valid = true;
    VisitExpr(lambda.TailPtr(), [&](const TExprNode::TPtr& node) {
        if (!valid || node->IsCallable({"YqlAgg", "PgAgg", "YqlGroupRef", "PgGroupRef", "YqlSubLink", "PgSubLink"})) {
            return false;
        }
        if (node->IsCallable("Member") && node->Child(0) == lambda.Head().Child(0)) {
            if (projectionType && projectionType->FindItem(node->Tail().Content())) {
                return false;
            }
            ctx.AddError(TIssue(ctx.GetPosition(node->Pos()),
                TStringBuilder() << "Column " << node->Tail().Content() << " must appear in GROUP BY or be used in an aggregate function"));
            valid = false;
            return false;
        }
        return true;
    });
    return valid;
}

const TItemExprType* RenameOnOrder(TExprContext& ctx, TColumnOrder& order, const TItemExprType* item) {
    if (auto newName = order.AddColumn(TString(item->GetName())); newName != item->GetName()) {
        return ctx.MakeType<TItemExprType>(newName, item->GetItemType());
    }
    return item;
}

bool UpdateUsingColumnTypes(
    const TItemExprType* item,
    const TInput& input,
    bool isVirtual,
    bool ansiUsing,
    TVector<const TItemExprType*>& items,
    const TUsingColumns& usedInUsing,
    THashSet<TString>& present,
    TExprContext& ctx)
{
    const TString inputPhysicalName(item->GetCleanName(isVirtual));
    const auto logicalName = ansiUsing && input.Order ? input.Order->Find(inputPhysicalName) : inputPhysicalName;
    const auto* column = FindUsingColumn(usedInUsing, logicalName, input.Alias, inputPhysicalName);
    if (!column) {
        return false;
    }

    const auto& physicalName = column->PhysicalName.empty() ? column->Name : column->PhysicalName;
    if (!present.contains(physicalName)) {
        items.push_back(ctx.MakeType<TItemExprType>(physicalName, column->Type ? column->Type : item->GetItemType()));
        present.emplace(physicalName);
        return true;
    }

    if (column->Type || item->GetItemType()->GetKind() == ETypeAnnotationKind::Optional) {
        return true;
    }

    for (auto& existing : items) {
        if (existing->GetName() != physicalName) {
            continue;
        }

        if (existing->GetItemType()->GetKind() == ETypeAnnotationKind::Optional) {
            existing = ctx.MakeType<TItemExprType>(physicalName, column->Type ? column->Type : item->GetItemType());
            break;
        }
    }

    return true;
}

void AddColumns(
    const TInputs& inputs,
    const bool* hasStar,
    const THashSet<TString>& refs,
    const THashMap<TString, THashSet<TString>>* qualifiedRefs,
    TVector<const TItemExprType*>& items,
    TExprContext& ctx,
    const TUsingColumns& usedInUsing = {})
{
    THashSet<TString> usedRefs;
    THashSet<TString> usedAliases;
    THashSet<TString> present;
    TColumnOrder order;
    const bool ansiUsing = AnyOf(usedInUsing, [](const auto& entry) { return !entry.second.InputColumns.empty(); });
    for (const auto& [key, column] : usedInUsing) {
        if (column.Type && ((hasStar && *hasStar) || refs.contains(column.Name))) {
            items.push_back(ctx.MakeType<TItemExprType>(column.PhysicalName, column.Type));
            present.insert(column.PhysicalName);
        }
    }
    for (ui32 priority : { TInput::Projection, TInput::Current, TInput::External }) {
        for (const auto& x : inputs) {
            if (priority != x.Priority) {
                continue;
            }

            if (hasStar && *hasStar) {
                if (x.Priority == TInput::External) {
                    continue;
                }

                for (ui32 i = 0; i < x.Type->GetSize(); ++i) {
                    auto item = x.Type->GetItems()[i];
                    if (IsVisibleSqlColumn(x, item->GetName())) {
                        if (UpdateUsingColumnTypes(item, x, /*isVirtual=*/false, ansiUsing, items, usedInUsing, present, ctx)) {
                            continue;
                        }

                        item = AddAlias(x.Alias, item, ctx);
                        items.push_back(item);
                    }
                }

                continue;
            }

            for (const auto& ref : refs) {
                if (usedRefs.contains(ref)) {
                    continue;
                }

                bool isVirtual;
                auto pos = x.FindColumn(ref, &isVirtual);
                if (pos) {
                    auto item = x.Type->GetItems()[*pos];
                    UpdateUsingColumnTypes(item, x, isVirtual, ansiUsing, items, usedInUsing, present, ctx);
                    item = AddAlias(x.Alias, item, ctx);
                    items.push_back(item);
                    usedRefs.insert(TString(item->GetCleanName(isVirtual)));
                }
            }

            if (qualifiedRefs && qualifiedRefs->contains(x.Alias)) {
                if (usedAliases.contains(x.Alias)) {
                    continue;
                }

                for (const auto& ref : qualifiedRefs->find(x.Alias)->second) {
                    auto pos = x.FindColumn(ref);
                    if (pos) {
                        auto item = x.Type->GetItems()[*pos];
                        item = AddAlias(x.Alias, item, ctx);
                        items.push_back(item);
                    }
                }

                usedAliases.insert(x.Alias);
            }
        }
    }
    for (auto& e: items) {
        e = RenameOnOrder(ctx, order, e);
    }
}

IGraphTransformer::TStatus RebuildLambdaColumns(
    const TExprNode::TPtr& root,
    const TExprNode::TPtr& argNode,
    TExprNode::TPtr& newRoot,
    const TInputs& inputs,
    TExprNode::TPtr* expandedColumns,
    TExtContext& ctx,
    TUsingColumns usedInUsing = {},
    bool projectionRefsResolved = false,
    const TExprNode* windows = nullptr);

TExprNode::TPtr RebuildAggregateColumns(
    const TExprNode::TPtr& root, const TExprNode::TPtr& argNode, const TInputs& inputs,
    TExtContext& ctx, const TUsingColumns& usedInUsing)
{
    TInputs aggregateInputs;
    for (const auto& input : inputs) {
        if (input.Priority != TInput::Projection) {
            aggregateInputs.push_back(input);
        }
    }
    TNodeOnNodeOwnedMap replacements;
    bool hasError = false;
    VisitExpr(root, [&](const TExprNode::TPtr& node) {
        if (node->IsCallable({"PgSubLink", "YqlSubLink"})) {
            return false;
        }
        if (node->IsCallable({"YqlAgg", "PgAgg", "YqlGrouping", "PgGrouping"})) {
            TExprNode::TPtr rebuilt;
            if (RebuildLambdaColumns(node, argNode, rebuilt, aggregateInputs, /*expandedColumns=*/nullptr, ctx, usedInUsing) == IGraphTransformer::TStatus::Error) {
                hasError = true;
            } else {
                replacements.emplace(node.Get(), std::move(rebuilt));
            }
            return false;
        }
        return true;
    });
    return hasError ? nullptr : ctx.Expr.ReplaceNodes(TExprNode::TPtr(root), replacements);
}

IGraphTransformer::TStatus RebuildLambdaColumns(
    const TExprNode::TPtr& root,
    const TExprNode::TPtr& argNode,
    TExprNode::TPtr& newRoot,
    const TInputs& inputs,
    TExprNode::TPtr* expandedColumns,
    TExtContext& ctx,
    TUsingColumns usedInUsing,
    bool projectionRefsResolved,
    const TExprNode* windows)
{
    auto resolvedRoot = root;
    if (AnyOf(inputs, [](const auto& input) { return input.Priority == TInput::Projection; })) {
        resolvedRoot = RebuildAggregateColumns(root, argNode, inputs, ctx, usedInUsing);
        if (!resolvedRoot) {
            return IGraphTransformer::TStatus::Error;
        }
    }

    bool hasExternalInput = false;
    for (const auto& i : inputs) {
        if (i.Priority == TInput::External) {
            hasExternalInput = true;
            break;
        }
    }

    THashSet<TString> possibleAliases;
    for (const auto& input : inputs) {
        if (!input.Alias.empty()) {
            possibleAliases.insert(input.Alias);
        }
    }

    TOptimizeExprSettings optSettings(nullptr);
    optSettings.VisitChanges = true;
    optSettings.VisitChecker = [](const TExprNode& node) {
        return !node.IsCallable({"PgSubLink", "YqlSubLink"});
    };

    auto status = OptimizeExpr(resolvedRoot, newRoot, [&](const TExprNode::TPtr& node, TExprContext&) -> TExprNode::TPtr {
        if (node->IsCallable("YqlGroupAliasRef")) {
            return BindYqlGroupAliasRef(*node, argNode, ctx.Expr);
        }

        if (node->IsCallable("YqlAgg") && node->ChildrenSize() > 2U && node->Child(2U)->IsCallable("Void")) {
            return ctx.Expr.ChangeChild(*node, 2U, TExprNode::TPtr(argNode));
        }

        if (node->IsCallable("YqlAggWin") && node->ChildrenSize() > 3U && node->Child(3U)->IsCallable("Void")) {
            return ctx.Expr.ChangeChild(*node, 3U, TExprNode::TPtr(argNode));
        }

        if (node->IsCallable("YqlWin") && node->ChildrenSize() > 3U && node->Child(3U)->IsCallable("Void")) {
            return RebuildLambdaYqlWin(node, argNode, windows, ctx.Expr);
        }

        if (node->IsCallable({"YqlStar", "PgStar"}) || (IsRegexStar(*node) && node->ChildrenSize() == 1)) {
            struct TStarColumn {
                TString Alias;
                TString Name;
                TString PhysicalName;
                const TUsingColumn* Using = nullptr;
            };
            TVector<TStarColumn> aliased;
            TExprNode::TListType orderAtoms;
            TColumnOrder localOrder;
            THashSet<TString> usedFromUsing;
            for (ui32 priority : { TInput::Projection, TInput::Current, TInput::External }) {
                for (const auto& x : inputs) {
                    if (priority != x.Priority) {
                        continue;
                    }

                    if (x.Priority == TInput::External) {
                        continue;
                    }

                    auto order = x.Order;
                    for (const auto& item : x.Type->GetItems()) {
                        if (IsVisibleSqlColumn(x, item->GetName())) {
                            if (!order) {
                                const auto* column = FindUsingColumn(usedInUsing, item->GetName(), x.Alias, item->GetName());
                                if (column) {
                                    const auto& physicalName = column->PhysicalName.empty() ? column->Name : column->PhysicalName;
                                    if (usedFromUsing.insert(physicalName).second) {
                                        aliased.push_back({x.Alias, column->Name, TString(item->GetName()), column});
                                    }
                                } else {
                                    aliased.push_back({x.Alias, TString(item->GetName()), TString(item->GetName())});
                                }
                            }
                        }
                    }

                    if (order) {
                        for (const auto& [o, gen_col] : *order) {
                            if (IsVisibleSqlColumn(x, o)) {
                                const auto* column = FindUsingColumn(usedInUsing, o, x.Alias, gen_col);
                                if (column) {
                                    const auto& physicalName = column->PhysicalName.empty() ? column->Name : column->PhysicalName;
                                    if (usedFromUsing.insert(physicalName).second) {
                                        aliased.push_back({x.Alias, column->Name, gen_col, column});
                                    }
                                } else {
                                    aliased.push_back({x.Alias, o, gen_col});
                                }
                            }
                        }
                    }
                }
            }

            const bool hasExplicitUsingOrder = AnyOf(usedInUsing, [](const auto& entry) { return entry.second.Order != Max<size_t>(); });
            if (hasExplicitUsingOrder) {
                EraseIf(aliased, [](const auto& column) { return column.Using != nullptr; });
                for (const auto& key : UsingColumnOrder(usedInUsing)) {
                    const auto& column = usedInUsing.at(key);
                    const auto offset = Min(column.Order, aliased.size());
                    aliased.insert(aliased.begin() + offset,
                        TStarColumn{.Alias = {}, .Name = column.Name, .PhysicalName = column.PhysicalName, .Using = &column});
                }
            } else if (node->IsCallable("PgStar")) {
                // YQL stars keep the first source position of an implicit USING key.
                std::ranges::stable_partition(aliased, [](const auto& column) { return column.Using != nullptr; });
            }

            const auto regex = MakeStarRegex(*node, ctx.Expr);
            if (IsRegexStar(*node) && !regex) {
                return nullptr;
            }
            EraseIf(aliased, [&](const TStarColumn& column) {
                return !MatchesStarRegex(*node, regex.get(), column.Name, column.Alias);
            });
            TExprNode::TListType regexMembers;
            for (const auto& [alias, name, physicalName, usingColumn] : aliased) {
                const bool useMergedMember = usingColumn && (regex || (!hasExternalInput && usingColumn->Type));
                auto memberAtom = ctx.Expr.NewAtom(node->Pos(), useMergedMember
                    ? usingColumn->PhysicalName : NTypeAnnImpl::MakeAliasedColumn(alias, physicalName));
                if (!hasExternalInput || (regex && usingColumn)) {
                    auto originalAtom = ctx.Expr.NewAtom(node->Pos(), name);
                    orderAtoms.emplace_back(ctx.Expr.NewList(node->Pos(), {originalAtom, memberAtom}));
                } else {
                    orderAtoms.push_back(memberAtom);
                }
                regexMembers.push_back(memberAtom);
            }

            if (expandedColumns) {
                *expandedColumns = ctx.Expr.NewList(node->Pos(), std::move(orderAtoms));
            }

            return regex ? ctx.Expr.NewCallable(node->Pos(), "FilterMembers", {argNode, ctx.Expr.NewList(node->Pos(), std::move(regexMembers))}) : argNode;
        }

        if (node->IsCallable({"YqlColumnRef", "YqlColumnRefOrType", "YqlColumnRefOrDefault", "YqlColumnOrAccess", "PgColumnRef"})) {
            const bool hasDefault = node->IsCallable("YqlColumnRefOrDefault");
            auto columnRef = hasDefault
                                 ? ctx.Expr.NewCallable(node->Pos(), "YqlColumnRef", {node->TailPtr()})
                                 : node;
            TExprNode::TPtr columnAccess;
            if (node->IsCallable("YqlColumnOrAccess")) {
                if (!node->Head().IsCallable("Void")) {
                    return node;
                }
                auto reference = BuildYqlColumnOrAccessRef(node, possibleAliases, ctx.Expr);
                if (!reference) {
                    return nullptr;
                }
                if (reference->ChildrenSize() == 1) {
                    columnAccess = node;
                }
                columnRef = std::move(reference);
            }

            const bool columnOrType = columnRef->IsCallable("YqlColumnRefOrType");
            const auto wrapColumn = [&](TExprNode::TPtr column) {
                if (columnAccess) {
                    return ctx.Expr.ChangeChild(*columnAccess, 0, std::move(column));
                }
                return columnOrType
                           ? ctx.Expr.NewCallable(columnRef->Pos(), "YqlColumnOrType", {std::move(column), columnRef->TailPtr()})
                           : column;
            };
            const auto columnError = [&](const TString& message) {
                const auto* type = ctx.Expr.MakeType<TErrorExprType>(TIssue(ctx.Expr.GetPosition(columnRef->Pos()), message));
                return wrapColumn(ctx.Expr.NewCallable(columnRef->Pos(), "Error", {ExpandType(columnRef->Pos(), *type, ctx.Expr)}));
            };
            const auto match = ResolveSqlColumnRef(*columnRef, inputs, possibleAliases, /*scanColumnsOnly=*/false, projectionRefsResolved);
            if (hasDefault && (match.Status == ESqlColumnRefStatus::Missing || match.Status == ESqlColumnRefStatus::NoFrom)) {
                return node->HeadPtr();
            }
            if (const auto* column = FindUniqueUsingColumn(usedInUsing, columnRef->Tail().Content(), match);
                columnRef->ChildrenSize() == 1 && column &&
                (column->Type || usedInUsing.contains(columnRef->Tail().Content()))) {
                // clang-format off
                return wrapColumn(ctx.Expr.Builder(columnRef->Pos())
                            .Callable("Member")
                                .Add(0, argNode)
                                .Atom(1, column->Type ? column->PhysicalName : TString(columnRef->Tail().Content()))
                            .Seal()
                            .Build());
                // clang-format on
            }
            if (match.Status == ESqlColumnRefStatus::Found) {
                const auto& input = *match.Input;
                const auto& item = input.Type->GetItems()[*match.Position];
                // clang-format off
                auto column = ctx.Expr.Builder(columnRef->Pos())
                    .Callable("Member")
                        .Add(0, argNode)
                        .Atom(1, MakeAliasedColumn(input.Alias, item->GetName()))
                    .Seal()
                    .Build();
                // clang-format on
                return wrapColumn(std::move(column));
            }

            if (match.Status == ESqlColumnRefStatus::Row) {
                const auto& rowInput = *match.RowInput;
                // clang-format off
                return wrapColumn(ctx.Expr.Builder(columnRef->Pos())
                    .Callable("PgToRecord")
                        .Callable(0, "DivePrefixMembers")
                            .Add(0, argNode)
                            .List(1)
                                .Atom(0, MakeAliasedColumn(rowInput.Alias, ""))
                            .Seal()
                        .Seal()
                        .List(1)
                            .Do([&](TExprNodeBuilder& parent) -> TExprNodeBuilder & {
                                ui32 pos = 0;
                                for (ui32 i = 0; i < rowInput.Type->GetSize(); ++i) {
                                    auto columnName = rowInput.Order ?
                                        rowInput.Order.GetRef()[i].PhysicalName :
                                        rowInput.Type->GetItems()[i]->GetName();
                                    if (!columnName.StartsWith("_yql_")) {
                                        parent.List(pos++)
                                            .Atom(0, columnName)
                                            .Atom(1, columnName)
                                        .Seal();
                                    }
                                }
                                return parent;
                            })
                        .Seal()
                    .Seal()
                    .Build());
                // clang-format on
            }

            return columnError(ColumnRefErrorMessage(*columnRef, match.Status));
        }

        if (node->IsCallable({"YqlQualifiedStar", "PgQualifiedStar"}) || (IsRegexStar(*node) && node->ChildrenSize() == 2)) {
            const auto regex = MakeStarRegex(*node, ctx.Expr);
            if (IsRegexStar(*node) && !regex) {
                return nullptr;
            }
            const auto alias = node->Child(regex ? 1 : 0)->Content();
            const TInput* starInput = FindQualifiedStarInput(inputs, alias);
            if (!starInput && regex) {
                YQL_ENSURE(expandedColumns);
                *expandedColumns = ctx.Expr.NewList(node->Pos(), {});
                return ctx.Expr.NewCallable(node->Pos(), "AsStruct", {});
            }
            YQL_ENSURE(starInput, "missing input");

            TExprNode::TListType members;
            TExprNode::TListType orderAtoms;
            const TStringBuf outputAlias = hasExternalInput ? TStringBuf(starInput->Alias) : TStringBuf();
            // YQL rewrites correlated star projections; PG reads the input row directly.
            const bool preserveSourceNames = hasExternalInput && !node->IsCallable("PgQualifiedStar");
            TColumnOrder memberOrder;
            const auto addColumn = [&](TStringBuf logicalName, TStringBuf physicalName) {
                if (IsVisibleSqlColumn(*starInput, logicalName) && MatchesStarRegex(*node, regex.get(), logicalName, starInput->Alias)) {
                    const auto outputName = MakeAliasedColumn(outputAlias, logicalName);
                    const auto sourceName = MakeAliasedColumn(starInput->Alias, physicalName);
                    // Projection rewriting must retain source identities after regex filtering removes duplicate names.
                    if (preserveSourceNames) {
                        orderAtoms.push_back(ctx.Expr.NewList(node->Pos(), {ctx.Expr.NewAtom(node->Pos(), logicalName), ctx.Expr.NewAtom(node->Pos(), sourceName)}));
                    } else {
                        orderAtoms.push_back(ctx.Expr.NewAtom(node->Pos(), outputName));
                    }
                    // clang-format off
                    members.push_back(ctx.Expr.Builder(node->Pos())
                        .List()
                            .Atom(0, preserveSourceNames ? sourceName : memberOrder.AddColumn(outputName))
                            .Callable(1, "Member")
                                .Add(0, argNode)
                                .Atom(1, sourceName)
                            .Seal()
                        .Seal()
                        .Build());
                    // clang-format on
                }
            };

            if (starInput->Order) {
                for (const auto& column : *starInput->Order) {
                    addColumn(column.LogicalName, column.PhysicalName);
                }
            } else {
                for (const auto* item : starInput->Type->GetItems()) {
                    addColumn(item->GetName(), item->GetName());
                }
            }

            if (expandedColumns) {
                *expandedColumns = ctx.Expr.NewList(node->Pos(), std::move(orderAtoms));
            }

            return ctx.Expr.NewCallable(node->Pos(), "AsStruct", std::move(members));
        }

        return node;
    }, ctx.Expr, optSettings);
    return status == IGraphTransformer::TStatus::Ok && resolvedRoot != root ? IGraphTransformer::TStatus::Repeat : status;
}

////////////////////////////////////////////////////////////////////////////////

bool ValidateInputTypes(TExprNode& node, TExprContext& ctx) {
    if (!EnsureTuple(node, ctx)) {
        return false;
    }

    for (auto& x : node.Children()) {
        if (!EnsureTupleSize(*x, 2, ctx)) {
            return false;
        }

        if (!EnsureAtom(*x->Child(0), ctx)) {
            return false;
        }

        if (!EnsureType(*x->Child(1), ctx)) {
            return false;
        }
    }

    return true;
}

bool ValidateByProjection(TExtContext& ctx, const TExprNodePtr lambda, const THashSet<TString>& refs,
    const TExprNodePtr projection, bool caseSensitive) {
    auto projectionItems = projection->Tail().ChildrenSize();

    // if column in order is ambigous, throw error
    // column reference is not ambigous when
    // it contains only in PgResultItem with one output (not star/qualified star)
    // it has same projection lambda for all projection outputs with that name
    THashMap<TString, ui32> nameToIndex;
    TVector<TExprNodePtr> columnProjections;
    auto emplace = [&](const TString& name) {
        if (nameToIndex.emplace(NormalizeColumnName(name, caseSensitive), nameToIndex.size()).second) {
            columnProjections.emplace_back();
        }
    };
    // case when order by function of column from projection
    if (lambda->Child(0)->Children().size() == 1) {
        auto lambdaArg = lambda->Child(0)->Child(0);
        VisitExpr(lambda->Child(1), [&](const TExprNode::TPtr& node) {
            if (node->IsCallable("Member")) {
                // Projection member
                if (node->Child(0) == lambdaArg) {
                    emplace(TString(node->Child(1)->Content()));
                }
                return false;
            }
            return true;
        });
    }
    // case when order by column (or expression with column) from input
    for (auto& name: refs) {
        emplace(name);
    }

    for (ui32 i = 0; i < projectionItems; ++i) {
        const auto lambdaPtr = projection->Tail().Child(i)->TailPtr();
        auto columnOrder = projection->Tail().Child(i)->HeadPtr();
        if (columnOrder->IsAtom()) {
            TString name = NormalizeColumnName(columnOrder->Content(), caseSensitive);
            if (auto it = nameToIndex.FindPtr(name)) {
                if (!columnProjections[*it]) {
                    columnProjections[*it] = lambdaPtr;
                } else if (const TExprNode* l = &*columnProjections[*it], *r = &*lambdaPtr; !CompareExprTrees(l, r)) {
                    ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(lambda->Pos()), TStringBuilder() << "ORDER BY column reference '" << name << "' is ambigous"));
                    return false;
                }
            }
        } else if (EnsureTuple(*columnOrder, ctx.Expr)) {
            // if has duplicates on columns used in refs, throw error
            THashSet<TString> outputProjectionNames;
            for (auto& e: columnOrder->Children()) {
                TString name;
                if (e->IsAtom()) {
                    name = NormalizeColumnName(e->Content(), caseSensitive);
                } else if (EnsureTuple(*e, ctx.Expr)) {
                    name = NormalizeColumnName(e->HeadPtr()->Content(), caseSensitive);
                } else {
                    return false;
                }
                if (nameToIndex.contains(name) && !outputProjectionNames.emplace(name).second) {
                    ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(lambda->Pos()), TStringBuilder() << "ORDER BY column refrence '" << name << "' is ambigous"));
                    return false;
                }
            }
        } else {
            return false;
        }
    }
    return true;
}

bool ValidateGroups(
    TInputs& inputs,
    const THashSet<TString>& possibleAliases,
    const TExprNode& data,
    TExtContext& ctx,
    TExprNode::TListType& newGroups,
    bool& hasNewGroups,
    bool scanColumnsOnly,
    bool allowAggregates,
    const TExprNode::TPtr& groupExprs,
    const TExprNode::TPtr& groupSets,
    const TStringBuf& scope,
    const TProjectionOrders* projectionOrders,
    const TExprNode::TPtr& projection,
    const TExprNode::TPtr& result,
    bool isYql,
    TUsingColumns usedInUsing,
    bool& isUniversal,
    const TExprNode* projectionAliases = nullptr)
{
    isUniversal = false;
    newGroups.clear();
    hasNewGroups = false;
    bool hasColumnRef = false;
    for (ui32 index = 0; index < data.ChildrenSize(); ++index) {
        const auto& group = data.Child(index);

        YQL_ENSURE(group->IsCallable({"YqlGroup", "PgGroup"}));
        const TStringBuf sqlGroup = group->Content();

        if (!group->IsCallable(sqlGroup)) {
            ctx.Expr.AddError(TIssue(
                ctx.Expr.GetPosition(group->Pos()),
                TStringBuilder() << "Expected " << sqlGroup));
            return false;
        }

        YQL_ENSURE(group->Child(1)->IsLambda());
        THashSet<TString> refs;
        THashMap<TString, THashSet<TString>> qualifiedRefs;
        if (group->Child(0)->IsCallable("Void")) {
            if (!scanColumnsOnly && projectionOrders && projectionAliases) {
                auto newLambda = group->ChildPtr(1);
                const bool caseSensitive = !inputs.empty() && inputs.front().CaseSensitive;
                if (!ReplaceGroupByProjectionAlias(newLambda, inputs, possibleAliases, *projectionOrders, *projectionAliases, caseSensitive, ctx.Expr)) {
                    return false;
                }

                if (newLambda != group->ChildPtr(1)) {
                    newGroups.push_back(ctx.Expr.ChangeChild(*group, 1, std::move(newLambda)));
                    hasNewGroups = true;
                    continue;
                }
            }

            // no effective type yet, scan lambda body
            if (!ScanColumns(group->Child(1)->TailPtr(), inputs, possibleAliases, /*hasStar=*/nullptr, hasColumnRef,
                             refs, &qualifiedRefs, ctx, scanColumnsOnly, /*hasEmitPgStar=*/false, usedInUsing)) {
                return false;
            }

            if (scanColumnsOnly) {
                continue;
            }

            bool hasNestedAggregations = false;
            ScanAggregations(group->Child(1)->TailPtr(), hasNestedAggregations, isUniversal);
            if (isUniversal) {
                return true;
            }
            if (!allowAggregates && hasNestedAggregations) {
                ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(group->Pos()), "Nested aggregations aren't allowed"));
                return false;
            }

            auto newChildren = group->ChildrenList();
            if (projectionOrders) {
                auto newLambda = newChildren[1];
                if (!ReplaceProjectionRefs(newLambda, scope, *projectionOrders, result, ctx.Expr)) {
                    return false;
                }

                if (newLambda != newChildren[1]) {
                    newChildren[1] = newLambda;
                    auto newGroup = ctx.Expr.ChangeChildren(*group, std::move(newChildren));
                    newGroups.push_back(newGroup);
                    hasNewGroups = true;
                    continue;
                }
            }

            TVector<const TItemExprType*> items;
            AddColumns(inputs, /*hasStar=*/nullptr, refs, &qualifiedRefs, items, ctx.Expr, usedInUsing);
            auto effectiveType = ctx.Expr.MakeType<TStructExprType>(items);
            if (!effectiveType->Validate(group->Pos(), ctx.Expr)) {
                return false;
            }

            if (projection && !ValidateByProjection(ctx, group->Child(1), refs, projection,
                !inputs.empty() && inputs.front().CaseSensitive)) {
                return false;
            }

            auto typeNode = ExpandType(group->Pos(), *effectiveType, ctx.Expr);

            auto argNode = ctx.Expr.NewArgument(group->Pos(), "row");
            auto arguments = ctx.Expr.NewArguments(group->Pos(), { argNode });
            TExprNode::TPtr newRoot;
            auto status = RebuildLambdaColumns(group->Child(1)->TailPtr(), argNode, newRoot, inputs, /*expandedColumns=*/nullptr, ctx, usedInUsing);
            if (status == IGraphTransformer::TStatus::Error) {
                return false;
            }

            auto newLambda = ctx.Expr.NewLambda(group->Pos(), std::move(arguments), std::move(newRoot));

            newChildren[0] = typeNode;
            newChildren[1] = newLambda;
            auto newGroup = ctx.Expr.NewCallable(group->Pos(), sqlGroup, std::move(newChildren));
            newGroups.push_back(newGroup);
            hasNewGroups = true;
            continue;
        }

        if (groupExprs) {
            auto ret = ReplaceGroupByExpr(group->ChildPtr(1), groupExprs->Tail(), groupSets->Tail(), ctx.Expr, isYql);
            if (!ret) {
                return false;
            }

            if (ret != group->ChildPtr(1)) {
                newGroups.push_back(ctx.Expr.ChangeChild(*group, 1, std::move(ret)));
                hasNewGroups = true;
                continue;
            }
        }

        newGroups.push_back(data.ChildPtr(index));
    }

    return true;
}

bool ScanColumnsAndSubLinks(
    const TExprNode::TPtr& root,
    TInputs& inputs,
    TInputs& subLinkInputs,
    const THashSet<TString>& aliases,
    const TNodeSet& sublinks,
    bool& hasColumnRef,
    THashSet<TString>& refs,
    THashMap<TString, THashSet<TString>>& qualifiedRefs,
    bool& rebuildSubLinks,
    bool& rebuildTestExprs,
    TExtContext& ctx,
    bool scanColumnsOnly,
    TUsingColumns usedInUsing = {},
    bool joinPredicate = false)
{
    if (!ScanColumns(root, inputs, aliases, /*hasStar=*/nullptr, hasColumnRef,
                     refs, &qualifiedRefs, ctx, scanColumnsOnly, /*hasEmitPgStar=*/false, usedInUsing,
                     /*projectionRefsResolved=*/false, /*allowProjection=*/true, joinPredicate)) {
        return false;
    }
    return ScanColumnsForSublinks(rebuildSubLinks, rebuildTestExprs, sublinks,
        subLinkInputs, aliases, hasColumnRef, refs, &qualifiedRefs, ctx, scanColumnsOnly);
}

bool ValidateSort(
    TInputs& inputs,
    TInputs& subLinkInputs,
    const THashSet<TString>& possibleAliases,
    const TExprNode& data,
    TExtContext& ctx,
    bool& hasNewSort,
    TExprNode::TListType& newSorts,
    bool scanColumnsOnly,
    const TExprNode::TPtr& groupExprs,
    const TExprNode::TPtr& groupSets,
    const TStringBuf& scope,
    const TProjectionOrders* projectionOrders,
    const TExprNode::TPtr& projection,
    bool isYql,
    TUsingColumns usedInUsing,
    bool& isUniversal,
    bool yqlUsing = false)
{
    // Preserve legacy ambiguity for USING keys outside the projection in non-grouped ORDER BY.
    if (yqlUsing && projection && !groupExprs) {
        usedInUsing.clear();
    }

    newSorts.clear();
    isUniversal = false;
    for (ui32 index = 0; index < data.ChildrenSize(); ++index) {
        auto oneSort = data.Child(index);
        if (!ValidateAggregates(oneSort->Child(1)->TailPtr(), /*allowAggregates=*/true, "ORDER BY", ctx.Expr)) {
            return false;
        }

        TNodeSet sublinks;
        ScanSublinks(oneSort->Child(1)->TailPtr(), sublinks, isUniversal);
        if (isUniversal) {
            return true;
        }

        bool hasColumnRef = false;
        THashSet<TString> refs;
        THashMap<TString, THashSet<TString>> qualifiedRefs;
        bool needRebuildSubLinks;
        bool needRebuildTestExprs;
        if (!ScanColumnsAndSubLinks(oneSort->Child(1)->TailPtr(),
            inputs, subLinkInputs, possibleAliases, sublinks,
            hasColumnRef, refs, qualifiedRefs, needRebuildSubLinks, needRebuildTestExprs,
            ctx, scanColumnsOnly, usedInUsing)) {
            return false;
        }

        if (scanColumnsOnly) {
            continue;
        }

        auto newLambda = oneSort->ChildPtr(1);
        auto newChildren = oneSort->ChildrenList();

        const bool explicitProjection = projectionOrders && projection &&
            AllOf(*projectionOrders, [](const auto& order) { return order->second; });
        if (explicitProjection && newLambda->Head().ChildrenSize() == 0 &&
            !ValidateByProjection(ctx, newLambda, refs, projection, !inputs.empty() && inputs.front().CaseSensitive)) {
            return false;
        }

        bool projectionRefsResolved = false;
        if (projectionOrders) {
            if (!ReplaceProjectionRefs(newLambda, scope, *projectionOrders, nullptr, ctx.Expr)) {
                return false;
            }

            projectionRefsResolved = newLambda != oneSort->ChildPtr(1);
            if (projectionRefsResolved) {
                // Bind positional references before another pass can treat them as logical names.
                if (!ScanColumns(newLambda->TailPtr(), inputs, possibleAliases, /*hasStar=*/nullptr, hasColumnRef,
                    refs, &qualifiedRefs, ctx, /*scanColumnsOnly=*/false, /*hasEmitPgStar=*/false, usedInUsing, /*projectionRefsResolved=*/true)) {
                    return false;
                }
            }
        }

        TVector<const TItemExprType*> items;
        auto sortColumns = yqlUsing ? usedInUsing : TUsingColumns{};
        EraseNodesIf(sortColumns, [&](const auto& entry) {
            return AnyOf(inputs, [&](const auto& input) {
                return input.Priority == TInput::Projection && input.FindColumn(entry.second.Name);
            });
        });
        AddColumns(needRebuildSubLinks ? subLinkInputs : inputs, /*hasStar=*/nullptr, refs, &qualifiedRefs, items, ctx.Expr,
            sortColumns);

        auto effectiveType = ctx.Expr.MakeType<TStructExprType>(items);
        if (!effectiveType->Validate(oneSort->Pos(), ctx.Expr)) {
            return false;
        }

        auto typeNode = ExpandType(oneSort->Pos(), *effectiveType, ctx.Expr);

        bool hasChanges = false;
        if (needRebuildSubLinks || needRebuildTestExprs) {
            auto arguments = ctx.Expr.NewArguments(oneSort->Pos(), { });

            TExprNode::TPtr newRoot;
            auto status = RebuildSubLinks(newLambda->TailPtr(), newRoot, sublinks, subLinkInputs, typeNode, ctx);
            if (status == IGraphTransformer::TStatus::Error) {
                return false;
            }

            newLambda = ctx.Expr.NewLambda(oneSort->Pos(), std::move(arguments), std::move(newRoot));
            newChildren[1] = newLambda;
            hasChanges = true;
        }

        if (!needRebuildSubLinks && newLambda->Head().ChildrenSize() == 0) {
            auto argNode = ctx.Expr.NewArgument(oneSort->Pos(), "row");
            auto arguments = ctx.Expr.NewArguments(oneSort->Pos(), { argNode });
            TExprNode::TPtr newRoot;
            auto status = RebuildLambdaColumns(newLambda->TailPtr(), argNode, newRoot, inputs, /*expandedColumns=*/nullptr, ctx, usedInUsing,
                projectionRefsResolved);
            if (status == IGraphTransformer::TStatus::Error) {
                return false;
            }

            newLambda = ctx.Expr.NewLambda(oneSort->Pos(), std::move(arguments), std::move(newRoot));
            newChildren[0] = typeNode;
            newChildren[1] = newLambda;
            hasChanges = true;
        }

        if (hasChanges) {
            auto newSort = ctx.Expr.ChangeChildren(*oneSort, std::move(newChildren));
            newSorts.push_back(newSort);
            hasNewSort = true;
            continue;
        }

        if (groupExprs) {
            YQL_ENSURE(groupSets);
            const TStructExprType* projectionType = nullptr;
            for (const auto& item : inputs) {
                if (item.Priority == TInput::Projection) {
                    projectionType = item.Type;
                }
            }
            auto ret = ReplaceGroupByExpr(newLambda, groupExprs->Tail(), groupSets->Tail(), ctx.Expr, isYql, projectionType);
            if (!ret) {
                return false;
            }
            if (!ValidateGroupedColumns(*ret, ctx.Expr, projectionType)) {
                return false;
            }

            if (ret != newLambda) {
                newSorts.push_back(ctx.Expr.ChangeChild(*oneSort, 1, std::move(ret)));
                hasNewSort = true;
                continue;
            }
        }

        bool canReplaceProjectionExpr = false;
        THashMap<ui64, TVector<ui32>> projectionHashes;
        if (projectionOrders && projection) {
            canReplaceProjectionExpr = true;
            THashSet<TString> projectionNames;
            for (const auto& x : *projectionOrders) {
                if (!x->second || !projectionNames.insert(x->first.front().PhysicalName).second) {
                    canReplaceProjectionExpr = false;
                    break;
                }
            }

            if (canReplaceProjectionExpr) {
                auto projectionItems = projection->Tail().ChildrenSize();
                for (ui32 i = 0; i < projectionItems; ++i) {
                    TNodeMap<ui64> hashVisited;
                    const auto& lambda = projection->Tail().Child(i)->Tail();
                    if (lambda.Head().ChildrenSize() == 1) {
                        if (lambda.Tail().IsCallable() && lambda.Tail().Content() == "Member") {
                            auto lcase = lambda.Tail().Tail().Content();
                            if (usedInUsing.contains(lcase)) {
                                // skip select ..., key, ... join ... using(key) order by key. since there is no
                                // explicit `key` like expression (but contains in the output projection, because of autogeneration)
                                // it just (Member 'row 'key). But the lambda in sort by key is absolutely the same (in non-using variants
                                // it matters since key is not just key, it has an alias: _alias_a.key, and that case wasn't broken when using a
                                // qualified reference)
                                continue;
                            }
                        }
                        hashVisited[&lambda.Head().Head()] = MakeArgumentHash(0, 0);
                        RegisterArgumentHashes(lambda.Tail(), hashVisited);
                        ui64 hash = CalculateExprHash(lambda.Tail(), hashVisited);
                        projectionHashes[hash].push_back(i);
                    }
                }
            }
        }

        if (canReplaceProjectionExpr && newLambda->Head().ChildrenSize() == 1) {
            TNodeMap<ui64> hashVisited;
            hashVisited[&newLambda->Head().Head()] = MakeArgumentHash(0, 0);
            RegisterArgumentHashes(newLambda->Tail(), hashVisited);
            ui64 hash = CalculateExprHash(newLambda->Tail(), hashVisited);
            bool changedSort = false;
            for (auto projectionIndex : projectionHashes[hash]) {
                const auto& projectionLambda = projection->Tail().Child(projectionIndex)->Tail();
                if (ExprNodesEquals(newLambda->Tail(), newLambda->Head().Head(), projectionLambda.Tail(), projectionLambda.Head().Head())) {
                    auto columnName = projectionOrders->at(projectionIndex)->first.front().PhysicalName;
                    // Rebinding this identity projection would produce the same Member on every pass.
                    if (newLambda->Tail().IsCallable("Member") &&
                        &newLambda->Tail().Head() == &newLambda->Head().Head() &&
                        newLambda->Tail().Tail().Content() == columnName) {
                        continue;
                    }
                    // clang-format off
                    newLambda = ctx.Expr.Builder(newLambda->Pos())
                        .Lambda()
                            .Callable("PgColumnRef")
                                .Atom(0, columnName)
                            .Seal()
                        .Seal()
                        .Build();
                    // clang-format on

                    newChildren[1] = newLambda;
                    changedSort = true;
                    break;
                }
            }

            if (changedSort) {
                newChildren[0] = ctx.Expr.NewCallable(newLambda->Pos(), "Void", {});
                auto newSort = ctx.Expr.ChangeChildren(*oneSort, std::move(newChildren));
                newSorts.push_back(newSort);
                hasNewSort = true;
                continue;
            }
        }

        newSorts.push_back(data.ChildPtr(index));
    }

    return true;
}

bool ValidateWindowRefs(const TExprNode::TPtr& root, const TExprNode* windows, TExprContext& ctx) {
    bool isError = false;
    VisitExpr(root, [&](const TExprNode::TPtr& node) {
        if (node->IsCallable("PgWindowCall")) {
            if (!windows) {
                ctx.AddError(TIssue(ctx.GetPosition(node->Pos()),
                    "No window definitions"));
                isError = true;
                return false;
            }

            auto ref = node->Child(1);
            if (ref->IsAtom()) {
                auto name = ref->Content();
                if (!name) {
                    ctx.AddError(TIssue(ctx.GetPosition(node->Pos()),
                        "Empty window name is not allowed"));
                    isError = true;
                    return false;
                }

                bool found = false;
                for (const auto& x : windows->Children()) {
                    if (x->Head().Content() == name) {
                        found = true;
                        break;
                    }
                }

                if (!found) {
                    ctx.AddError(TIssue(ctx.GetPosition(node->Pos()),
                        TStringBuilder() << "Not found window name: " << name));
                    isError = true;
                    return false;
                }
            } else {
                YQL_ENSURE(ref->IsCallable("PgAnonWindow"));
                auto index = FromString<ui32>(ref->Head().Content());
                if (index >= windows->ChildrenSize()) {
                    ctx.AddError(TIssue(ctx.GetPosition(node->Pos()),
                        "Wrong index of window"));
                    isError = true;
                    return false;
                }
            }
        }

        return true;
    });

    return !isError;
}

////////////////////////////////////////////////////////////////////////////////

void MakeOptionalColumns(const TStructExprType*& structType, TExprContext& ctx) {
    bool needRebuild = false;
    for (const auto& item : structType->GetItems()) {
        if (!item->GetItemType()->IsOptionalOrNull()) {
            needRebuild = true;
            break;
        }
    }

    if (!needRebuild) {
        return;
    }

    auto newItems = structType->GetItems();
    for (auto& item : newItems) {
        if (!item->GetItemType()->IsOptionalOrNull()) {
            item = ctx.MakeType<TItemExprType>(item->GetName(), ctx.MakeType<TOptionalExprType>(item->GetItemType()));
        }
    }

    structType = ctx.MakeType<TStructExprType>(newItems);
}

struct TJoinScope {
    TVector<ui32> Inputs;
    TUsingColumns Using;
    struct TColumn {
        TString Name;
        TString InputColumn; // Empty for a merged USING key.
        TString UsingKey;
        TString AliasedPhysicalName;
        ui32 InputIndex = Max<ui32>();
    };
    TVector<TColumn> Columns;
};

const TJoinScope::TColumn* FindJoinOutputColumn(const TJoinScope& scope, TStringBuf name) {
    const auto lower = NormalizeColumnName(name, /*caseSensitive=*/false);
    const auto it = FindIf(scope.Columns, [&](const auto& column) {
        return NormalizeColumnName(column.Name, /*caseSensitive=*/false) == lower;
    });
    return it == scope.Columns.end() ? nullptr : &*it;
}

// Expand before a parent join can consume this scope's USING keys. A qualified
// star per input would lose both the merged key and its position in the output.
TExprNode::TListType ExpandJoinStar(const TJoinScope& scope, const TInputs& inputs, TPositionHandle pos, TExprContext& ctx) {
    TExprNode::TListType items;
    for (const auto& column : scope.Columns) {
        TExprNode::TPtr value;
        if (column.InputColumn.empty()) {
            TExprNode::TListType values;
            for (const auto& alias : scope.Using.at(column.UsingKey).ValueAliases) {
                // clang-format off
                values.push_back(ctx.Builder(pos)
                    .Callable("YqlColumnRef")
                        .Atom(0, alias)
                        .Atom(1, column.Name)
                    .Seal().Build());
                // clang-format on
            }
            YQL_ENSURE(!values.empty());
            value = values.size() == 1 ? values.front() : ctx.NewCallable(pos, "Coalesce", std::move(values));
        } else {
            const auto& source = inputs.at(column.InputIndex);
            if (!IsVisibleSqlColumn(source, column.Name)) {
                continue;
            }
            // clang-format off
            value = ctx.Builder(pos)
                .Callable("YqlColumnRef")
                    .Atom(0, source.Alias)
                    .Atom(1, RemoveAlias(column.InputColumn))
                    .Atom(2, column.Name)
                .Seal().Build();
            // clang-format on
        }
        // clang-format off
        items.push_back(ctx.Builder(pos)
            .Callable("YqlResultItem")
                .Atom(0, column.Name)
                .Callable(1, "Void").Seal()
                .Lambda(2)
                    .Set(std::move(value))
                .Seal()
            .Seal().Build());
        // clang-format on
    }
    return items;
}

TString JoinColumnValueIdentity(const TJoinScope& scope, const TJoinScope::TColumn& column) {
    return column.InputColumn.empty() ? scope.Using.at(column.UsingKey).ValueIdentity : column.AliasedPhysicalName;
}

void ConsumeJoinColumn(const TJoinScope& scope, const TJoinScope::TColumn& column,
                      THashSet<TString>& consumedInputs, THashSet<TString>& consumedUsing) {
    if (!column.InputColumn.empty()) {
        consumedInputs.insert(column.AliasedPhysicalName);
    } else {
        const auto identity = JoinColumnValueIdentity(scope, column);
        YQL_ENSURE(!identity.empty(), "Missing identity for USING key: " << column.UsingKey);
        for (const auto& [key, usingColumn] : scope.Using) {
            if (usingColumn.ValueIdentity == identity) {
                consumedUsing.insert(key);
            }
        }
    }
}

void MakeJoinSideOptional(TJoinScope& scope, TInputs& inputs, TExprContext& ctx) {
    for (ui32 index : scope.Inputs) {
        MakeOptionalColumns(inputs[index].Type, ctx);
    }
    for (auto& [key, column] : scope.Using) {
        if (column.Type && !column.Type->IsOptionalOrNull()) {
            column.Type = ctx.MakeType<TOptionalExprType>(column.Type);
        }
    }
}

TUsingColumn ResolveUsingColumn(const TExprNode& reference, const TJoinScope& scope, const TInputs& inputs) {
    if (reference.IsList()) {
        for (const auto& [key, column] : scope.Using) {
            if (column.PhysicalName == reference.Head().Content()) {
                return column;
            }
        }
        YQL_ENSURE(false, "Unresolved merged USING column: " << reference.Head().Content());
    }
    for (ui32 index : scope.Inputs) {
        const auto& input = inputs[index];
        for (const auto* item : input.Type->GetItems()) {
            if (MakeAliasedColumn(input.Alias, item->GetName()) == reference.Content()) {
                const auto physicalName = TString(item->GetName());
                const auto logicalName = input.Order ? input.Order->Find(physicalName) : physicalName;
                return {.Name = logicalName, .Type = item->GetItemType(), .Order = Max<size_t>(),
                        .InputColumns = {MakeAliasedColumn(input.Alias, physicalName)},
                        .ValueAliases = {input.Alias}};
            }
        }
    }
    YQL_ENSURE(false, "Unresolved USING column: " << reference.Content());
}

TUsingColumn MergeUsingColumn(const TExprNode& references, TStringBuf joinType, const TJoinScope& left,
                             const TJoinScope& right, const TInputs& inputs, TExtContext& ctx,
                             bool coalesceKeys = false) {
    auto leftColumn = ResolveUsingColumn(references.Head(), left, inputs);
    auto rightColumn = ResolveUsingColumn(references.Tail(), right, inputs);
    auto column = leftColumn;
    if (joinType == "right") {
        column.ValueAliases = rightColumn.ValueAliases;
    } else if (joinType == "full") {
        column.ValueAliases.insert(column.ValueAliases.end(), rightColumn.ValueAliases.begin(), rightColumn.ValueAliases.end());
    }
    column.InputColumns.insert(rightColumn.InputColumns.begin(), rightColumn.InputColumns.end());
    // Native USING lowers its merged key to Coalesce, unlike ANSI join-side selection.
    if (coalesceKeys) {
        const auto* leftType = leftColumn.Type;
        const auto* rightType = rightColumn.Type;
        if (leftType->GetKind() == ETypeAnnotationKind::Null || rightType->GetKind() == ETypeAnnotationKind::Null) {
            column.Type = leftType->GetKind() == ETypeAnnotationKind::Null ? rightType : leftType;
        } else {
            // Match Coalesce: unwrap the left optional and keep fallback optionality only when needed.
            const auto* rightItemType = leftType->GetKind() == ETypeAnnotationKind::Optional
                ? rightType : RemoveOptionalType(rightType);
            column.Type = CommonType<false>(references.Pos(), RemoveOptionalType(leftType), rightItemType, ctx.Expr, ctx.Types);
        }
    } else if (joinType == "right") {
        column.Name = rightColumn.Name;
        column.Type = rightColumn.Type;
    } else if (joinType == "full") {
        column.Type = CommonType<false>(references.Pos(), leftColumn.Type, rightColumn.Type, ctx.Expr, ctx.Types);
    }
    return column;
}

TExprNode::TPtr ReportUsingReferenceError(TStringBuf name, const TVector<ui32>& side, const TInputs& inputs,
                                          bool isYql, TStringBuf sideName, ui32 matches, TPositionHandle pos, TExtContext& ctx) {
    TString message;
    if (isYql && !matches && side.size() == 1) {
        const auto& input = inputs[side.front()];
        message = !name.StartsWith("_yql_") && input.Type->FindItemI(name, /*isVirtual=*/nullptr)
                      ? TStringBuilder() << "No such column: " << name
                      : TStringBuilder() << "Unknown column: " << name << " in correlation name: " << input.Alias;
    } else {
        message = !matches ? TStringBuilder() << "Can't find column: " << name
                           : TStringBuilder() << " common column name \"" << name << "\" appears more than once in " << sideName << " table ";
    }
    ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(pos), message));
    return nullptr;
}

TExprNode::TPtr ResolveUsingReference(TStringBuf name, const TVector<ui32>& side,
                                      const THashMap<TString, TString>& previous, const TInputs& inputs, bool isYql,
                                      TStringBuf sideName, TPositionHandle pos, TExtContext& ctx)
{
    const auto key = NormalizeColumnName(name, isYql);
    if (const auto* merged = previous.FindPtr(key)) {
        return ctx.Expr.NewList(pos, {ctx.Expr.NewAtom(pos, *merged)});
    }
    TExprNode::TPtr reference;
    ui32 matches = 0;
    for (ui32 index : side) {
        if (isYql && name.StartsWith("_yql_")) {
            break;
        }
        const auto& input = inputs[index];
        bool isVirtual;
        const auto position = isYql ? FindYqlInputColumn(input, name, &isVirtual) : input.FindColumn(name, &isVirtual);
        if (position) {
            reference = ctx.Expr.NewAtom(pos, MakeAliasedColumn(input.Alias, input.Type->GetItems()[*position]->GetCleanName(isVirtual)));
            ++matches;
        }
    }
    return matches == 1 ? reference : ReportUsingReferenceError(name, side, inputs, isYql, sideName, matches, pos, ctx);
}

////////////////////////////////////////////////////////////////////////////////

ui32 RegisterGroupExpression(
    const TExprNode::TPtr& root,
    const TExprNode::TPtr& args,
    const TExprNode::TPtr& group,
    const TExprNode* alias,
    THashMap<ui64, TVector<ui32>>& hashes,
    TExprNode::TListType& groupExprsItems,
    TExprContext& ctx)
{
    const auto index = groupExprsItems.size();

    if (!alias) {
        TNodeMap<ui64> visitedHashes;
        visitedHashes[&args->Head()] = MakeArgumentHash(0, 0);
        RegisterArgumentHashes(*root, visitedHashes);
        const auto hash = CalculateExprHash(*root, visitedHashes);
        auto& candidates = hashes[hash];
        for (auto i : candidates) {
            const auto& groupLambda = groupExprsItems[i]->Tail();
            if (ExprNodesEquals(*root, args->Head(), groupLambda.Tail(), groupLambda.Head().Head())) {
                return i;
            }
        }

        candidates.push_back(index);
    }

    // clang-format off
    auto newLambda = ctx.Builder(group->Pos())
        .Lambda()
            .Param("row")
            .ApplyPartial(args, root)
                .With(0, "row")
            .Seal()
        .Seal()
        .Build();
    // clang-format on

    newLambda->Head().Head().SetArgIndex(0);
    // clang-format off
    groupExprsItems.push_back(ctx.Builder(group->Pos())
        .Callable(group->Content())
            .Add(0, group->HeadPtr())
            .Add(1, std::move(newLambda))
            .Do([&](TExprNodeBuilder& key) -> TExprNodeBuilder& {
                return alias ? key.Atom(2, alias->Pos(), alias->Content()) : key;
            })
        .Seal()
        .Build());
    // clang-format on
    return index;
}

bool RegisterGroupingKeys(const TExprNode& data, TVector<TSqlGroupingKeys>& elements, TExprNode::TListType& groupExprsItems,
                          THashMap<TString, ui32>& aliasIndices, TVector<const TExprNode*>& keyRoots, TExprContext& ctx) {
    elements.resize(data.ChildrenSize());
    bool isAnyGroupByAliasPresent = false;
    for (ui32 i = 0; i < elements.size(); ++i) {
        const auto& group = *data.Child(i);
        if (!ReadSqlGroupingKeys(group, elements[i], ctx)) {
            return false;
        }

        isAnyGroupByAliasPresent |= HasGroupByAlias(group);
    }

    THashMap<ui64, TVector<ui32>> hashes;
    // Structural lookup takes the first equal expression. Register unnamed keys
    // first, before expanding any sets, so that an input reference keeps its slot.
    for (ui32 pass = 0; pass < (isAnyGroupByAliasPresent ? 2U : 1U); ++pass) {
        const bool named = (pass == 1);

        for (ui32 i = 0; i < elements.size(); ++i) {
            const auto& group = data.ChildPtr(i);
            const auto& args = group->Child(1)->HeadPtr();

            for (auto& component : elements[i]) {
                for (auto& key : component) {
                    const bool hasName = (key.Alias && !key.Alias->Content().empty());
                    if (hasName != named) {
                        continue;
                    }

                    key.Index = RegisterGroupExpression(key.Expression, args, group, named ? key.Alias : nullptr, hashes, groupExprsItems, ctx);
                    if (isAnyGroupByAliasPresent && key.Index == keyRoots.size()) {
                        keyRoots.push_back(key.Expression.Get());
                    }

                    if (named) {
                        aliasIndices.emplace(key.Alias->Content(), key.Index);
                    }
                }
            }
        }
    }

    return true;
}

bool BuildGroupingSets(const TExprNode& data, TExprNode::TPtr& groupSets, TExprNode::TPtr& groupExprs,
                       THashMap<TString, ui32>& aliasIndices, TVector<const TExprNode*>& keyRoots, TExprContext& ctx) {
    TExprNode::TListType groupSetsItems;
    TExprNode::TListType groupExprsItems;
    TVector<TSqlGroupingKeys> elements;
    if (!RegisterGroupingKeys(data, elements, groupExprsItems, aliasIndices, keyRoots, ctx)) {
        return false;
    }

    for (ui32 groupIndex = 0; groupIndex < elements.size(); ++groupIndex) {
        const auto& lambda = *data.Child(groupIndex)->Child(1);
        const auto& components = elements[groupIndex];
        TExprNode::TPtr sets;
        if (lambda.Tail().IsCallable({"PgGroupingSet", "YqlGroupingSet"})) {
            const auto& gs = lambda.Tail();
            auto kind = gs.Head().Content();
            if (kind == "cube" || kind == "rollup") {
                TVector<TExprNode::TListType> indices;
                for (const auto& component : components) {
                    TExprNode::TListType group;
                    for (const auto& key : component) {
                        group.push_back(ctx.NewAtom(key.Expression->Pos(), ToString(key.Index)));
                    }
                    indices.push_back(std::move(group));
                }

                TExprNode::TListType setsItems;
                if (kind == "rollup") {
                    // generate N+1 sets
                    for (ui32 i = 0; i <= indices.size(); ++i) {
                        TExprNode::TListType oneSetItems;
                        for (ui32 j = 0; j < i; ++j) {
                            oneSetItems.insert(oneSetItems.end(), indices[j].begin(), indices[j].end());
                        }

                        setsItems.push_back(ctx.NewList(data.Pos(), std::move(oneSetItems)));
                    }
                } else {
                    // generate 2**N sets
                    YQL_ENSURE(indices.size() < 32, "Too many CUBE components");
                    ui32 count = (1U << indices.size());
                    for (ui32 i = 0; i < count; ++i) {
                        TExprNode::TListType oneSetItems;
                        for (ui32 j = 0; j < indices.size(); ++j) {
                            if ((1U << j) & i) {
                                oneSetItems.insert(oneSetItems.end(), indices[j].begin(), indices[j].end());
                            }
                        }

                        setsItems.push_back(ctx.NewList(data.Pos(), std::move(oneSetItems)));
                    }
                }

                sets = ctx.NewList(data.Pos(), std::move(setsItems));
            } else {
                YQL_ENSURE(kind == "sets" || kind == "sets_with_keys");
                TExprNode::TListType setsItems;
                // Declared keys may be absent from every set (Hive-compatible GROUPING SETS).
                for (ui32 setIndex = kind == "sets_with_keys" ? 1 : 0; setIndex < components.size(); ++setIndex) {
                    const auto& g = components[setIndex];
                    TExprNode::TListType oneSetItems;
                    for (const auto& key : g) {
                        oneSetItems.push_back(ctx.NewAtom(key.Expression->Pos(), ToString(key.Index)));
                    }

                    setsItems.push_back(ctx.NewList(data.Pos(), std::move(oneSetItems)));
                }

                sets = ctx.NewList(data.Pos(), std::move(setsItems));
            }
        } else {
            auto index = components.front().front().Index;
            // clang-format off
            sets = ctx.Builder(data.Pos())
                .List()
                    .List(0)
                        .Atom(0, ToString(index))
                    .Seal()
                .Seal()
                .Build();
            // clang-format on
        }

        groupSetsItems.push_back(sets);
    }

    groupSets = ctx.NewList(data.Pos(), std::move(groupSetsItems));
    groupExprs = ctx.NewList(data.Pos(), std::move(groupExprsItems));
    return true;
}

////////////////////////////////////////////////////////////////////////////////

TExprNode::TPtr SaveExtraColumns(TPositionHandle pos, const THashMap<ui32, TSet<TString>>& columns, ui32 inputsCount, TExprContext& ctx) {
    TExprNode::TListType groups;
    for (ui32 i = 0; i < inputsCount; ++i) {
        TExprNode::TListType columnsPerGroup;
        auto it = columns.find(i);
        if (it != columns.end()) {
            for (const auto& x : it->second) {
                columnsPerGroup.push_back(ctx.NewAtom(pos, x));
            }
        }

        auto columnsPerGroupList = ctx.NewList(pos, std::move(columnsPerGroup));
        groups.push_back(columnsPerGroupList);
    }

    return ctx.NewList(pos, std::move(groups));
}

bool GatherExtraSortColumns(
    const TExprNode& data,
    const TInputs& inputs,
    TExprNode::TPtr& extraInputColumns,
    TExprNode::TPtr& extraKeys,
    TExprContext& ctx,
    bool& isUniversal)
{
    isUniversal = false;
    ui32 inputsCount = inputs.size() - 1;
    THashMap<ui32, TSet<TString>> columns;
    TSet<TString> keys;
    extraKeys = nullptr;
    for (auto oneSort : data.Children()) {
        TNodeSet sublinks;
        ScanSublinks(oneSort->Child(1)->TailPtr(), sublinks, isUniversal);
        if (isUniversal) {
            return false;
        }

        auto scanLambda = [&](const auto& lambda) {
            auto arg = &lambda.Head().Head();
            VisitExpr(lambda.TailPtr(), [&](const TExprNode::TPtr& node) {
                if (node->IsCallable({"PgSubLink", "YqlSubLink"})) {
                    return false;
                }

                if (node->IsCallable({"PgGroupRef", "YqlGroupRef"})) {
                    if (node->ChildrenSize() == 3) {
                        keys.insert("_yql_agg_key_" + ToString(node->Tail().Content()));
                    } else {
                        keys.insert(ToString(node->Tail().Content()));
                    }
                }

                if (node->IsCallable("Member") && &node->Head() == arg) {
                    TString alias;
                    TStringBuf column = NTypeAnnImpl::RemoveAlias(node->Tail().Content(), alias);

                    TMaybe<ui32> index;
                    for (ui32 priority : {TInput::Projection, TInput::Current, TInput::External}) {
                        for (ui32 inputIndex = 0; inputIndex < inputs.size(); ++inputIndex) {
                            auto& x = inputs[inputIndex];
                            if (priority != x.Priority) {
                                continue;
                            }

                            if (!alias.empty() && (x.Alias.empty() || alias != x.Alias)) {
                                continue;
                            }

                            auto pos = x.FindColumn(column);
                            if (pos) {
                                index = inputIndex;
                                break;
                            }
                        }

                        if (index) {
                            break;
                        }
                    }

                    YQL_ENSURE(index);
                    if (inputs[*index].Priority != TInput::Projection) {
                        columns[*index].insert(TString(node->Tail().Content()));
                    }

                    return false;
                }

                return true;
            });
        };

        scanLambda(*oneSort->Child(1));
        for (const auto& s : sublinks) {
            auto c = ExtractExternalColumns(*s->Child(4));
            for (const auto&[name, index] : c) {
                YQL_ENSURE(index < inputsCount);
                columns[index].insert("_yql_extra_" + name);
            }

            if (!s->Child(3)->IsCallable("Void")) {
                scanLambda(*s->Child(3));
            }
        }
    }

    extraInputColumns = SaveExtraColumns(data.Pos(), columns, inputsCount, ctx);
    if (!keys.empty()) {
        // clang-format off
        extraKeys = ctx.Builder(data.Pos())
            .List()
                .Do([&](TExprNodeBuilder& parent) -> TExprNodeBuilder & {
                    ui32 i = 0;
                    for (const auto& k : keys) {
                        parent.Atom(i++, k);
                    }

                    return parent;
                })
            .Seal()
            .Build();
        // clang-format on
    }

    for (const auto&[index, set] : columns) {
        if (!set.empty()) {
            return true;
        }
    }

    return false;
}

////////////////////////////////////////////////////////////////////////////////

bool EnsureSqlSelectWarnings(TExprNode& option, TExprContext& ctx) {
    return EnsureTupleSize(option, 2, ctx) &&
           EnsureTupleOfAtoms(*option.Child(1), ctx);
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

TStringBuf ResolveUnqualifiedColumnSource(const TExprNode& reference, const TInputs& inputs) {
    const auto match = ResolveSqlColumnRef(reference, inputs, {}, /*scanColumnsOnly=*/false);
    return match.Status == ESqlColumnRefStatus::Found ? TStringBuf(match.Input->Alias) : TStringBuf{};
}

bool MatchesCurrentInputColumn(const TExprNode& reference, const TInputs& inputs) {
    const auto match = ResolveSqlColumnRef(reference, inputs, {}, /*scanColumnsOnly=*/true);
    return match.Status == ESqlColumnRefStatus::Found && match.Input->Priority == TInput::Current;
}

bool ScanSqlLambdaColumns(
    const TExprNode::TPtr& lambda, TInputs& inputs, const THashSet<TString>& aliases,
    TNodeSet& sublinks, bool& isUniversal, bool& rebuildSublinks, TExtContext& ctx)
{
    ScanSublinks(lambda->TailPtr(), sublinks, isUniversal);
    if (isUniversal) {
        return true;
    }
    bool hasColumnRef = false;
    THashSet<TString> refs;
    THashMap<TString, THashSet<TString>> qualifiedRefs;
    bool rebuildTests = false;
    if (!ScanColumnsAndSubLinks(lambda->TailPtr(),
        inputs, inputs, aliases, sublinks,
        hasColumnRef, refs, qualifiedRefs, rebuildSublinks, rebuildTests,
        ctx, /*scanColumnsOnly=*/false)) {
        return false;
    }
    rebuildSublinks = rebuildSublinks || rebuildTests;
    return true;
}

TExprNode::TPtr IncludeTestColumnsInType(const TExprNode::TPtr& external, const TExprNode& inputType,
                                         const THashSet<TString>& columns, TExprContext& ctx)
{
    const auto* type = external->Tail().GetTypeAnn()->Cast<TTypeExprType>()->GetType()->Cast<TStructExprType>();
    auto fields = type->GetItems();
    for (const auto* field : inputType.GetTypeAnn()->Cast<TTypeExprType>()->GetType()->Cast<TStructExprType>()->GetItems()) {
        if (!type->FindItem(field->GetName()) && columns.contains(MakeAliasedColumn(external->Head().Content(), field->GetName()))) {
            fields.push_back(field);
        }
    }
    return fields.size() == type->GetSize() ? external
                                            : ctx.ChangeChild(*external, 1, ExpandType(external->Pos(), *ctx.MakeType<TStructExprType>(fields), ctx));
}

TExprNode::TPtr IncludeSubLinkTestColumns(const TExprNode::TPtr& select, const TExprNode::TPtr& inputTypes,
                                          const TExprNode::TPtr& test, const TExprNode::TPtr& row, TExprContext& ctx)
{
    if (!select->IsCallable("YqlSelect") || ExtractExternalColumns(*select).empty()) {
        return select;
    }
    THashSet<TString> columns;
    VisitExpr(test, [&](const TExprNode::TPtr& node) {
        if (node->IsCallable("Member") && node->HeadPtr() == row) {
            columns.insert(TString(node->Tail().Content()));
        }
        return true;
    });
    auto setItems = GetSetting(select->Head(), "set_items")->Tail().ChildrenList();
    bool changed = false;
    for (auto& item : setItems) {
        const auto extTypes = GetSetting(item->Head(), "final_ext_types");
        auto types = extTypes->Tail().ChildrenList();
        for (ui32 index = 0; index < types.size(); ++index) {
            auto expanded = IncludeTestColumnsInType(types[index], inputTypes->Child(index)->Tail(), columns, ctx);
            changed |= expanded != types[index];
            types[index] = std::move(expanded);
        }
        // External inputs must stay before the sort metadata that refers to them.
        auto expandedTypes = ctx.ChangeChild(*extTypes, 1, ctx.NewList(extTypes->Tail().Pos(), std::move(types)));
        item = ctx.ReplaceNode(std::move(item), *extTypes, std::move(expandedTypes));
    }
    return changed ? ctx.ChangeChild(*select, 0, ReplaceSetting(select->Head(), select->Pos(), "set_items", ctx.NewList(select->Pos(), std::move(setItems)), ctx)) : select;
}

namespace {

TMaybe<TJoinInputRange> JoinPredicateRange(const TExprNode& option) {
    ui32 begin;
    ui32 end;
    if (option.ChildrenSize() == 3 && option.Child(1)->IsAtom() && option.Tail().IsAtom() &&
        TryFromString(option.Child(1)->Content(), begin) && TryFromString(option.Tail().Content(), end) && begin < end) {
        return TJoinInputRange{begin, end};
    }
    return Nothing();
}

// Only retain USING keys for operands referenced by a lowered semi/anti join.
TJoinUsingScopes CollectJoinUsingScopes(const TExprNode& options) {
    TJoinUsingScopes scopes;
    const auto where = GetSetting(options, "where");
    if (!where || where->ChildrenSize() != 2 || !where->Tail().IsCallable("YqlWhere")) {
        return scopes;
    }
    VisitExpr(where->TailPtr(), [&](const TExprNode::TPtr& node) {
        if (!node->IsCallable("YqlSetItem") || !node->ChildrenSize()) {
            return true;
        }
        if (const auto predicate = GetSetting(node->Head(), "join_predicate")) {
            if (const auto range = JoinPredicateRange(*predicate)) {
                scopes.try_emplace(*range);
            }
        }
        return false;
    });
    return scopes;
}

TExprNode::TPtr BindOuterUsingKeys(const TExprNode::TPtr& lambda, const TInputs& inputs,
                                   const TUsingColumns& outerColumns, const TJoinUsingScopes& joinUsingScopes, TExprContext& ctx) {
    if ((outerColumns.empty() && joinUsingScopes.empty()) || !lambda->IsLambda() || !lambda->Tail().IsCallable("YqlSelect")) {
        return lambda;
    }
    const auto setItems = GetSetting(lambda->Tail().Head(), "set_items");
    YQL_ENSURE(setItems);
    TNodeOnNodeOwnedMap replacements;
    for (const auto& item : setItems->Tail().Children()) {
        const auto predicate = GetSetting(item->Head(), "where");
        if (!predicate) {
            continue;
        }
        TConstArrayRef<TInput> visibleInputs(inputs);
        const auto* visibleColumns = &outerColumns;
        if (const auto join = GetSetting(item->Head(), "join_predicate")) {
            if (const auto range = JoinPredicateRange(*join)) {
                visibleColumns = joinUsingScopes.FindPtr(*range);
                if (!visibleColumns || visibleColumns->empty()) {
                    continue;
                }
                const auto [begin, end] = *range;
                visibleInputs = visibleInputs.Slice(begin, end - begin);
            }
        }
        const auto& columns = *visibleColumns;
        TExprNode::TListType keys;
        for (const auto& key : UsingColumnOrder(columns)) {
            const auto& column = columns.at(key);
            const auto ref = ctx.Builder(predicate->Pos()).Callable("YqlColumnRef").Atom(0, column.Name).Seal().Build();
            const auto match = ResolveSqlColumnRef(*ref, visibleInputs, {}, /*scanColumnsOnly=*/false);
            if (!column.ValueAliases.empty() && FindUniqueUsingColumn(columns, column.Name, match) == &column) {
                // clang-format off
                keys.push_back(ctx.Builder(predicate->Pos())
                    .List()
                        .Atom(0, column.Name)
                        .List(1)
                            .Do([&](TExprNodeBuilder& aliases) -> TExprNodeBuilder& {
                                for (ui32 i = 0; i < column.ValueAliases.size(); ++i) {
                                    aliases.Atom(i, column.ValueAliases[i]);
                                }
                                return aliases;
                            })
                        .Seal()
                    .Seal()
                    .Build());
                // clang-format on
            }
        }
        if (!keys.empty()) {
            replacements.emplace(&item->Head(), AddSetting(item->Head(), predicate->Pos(), "outer_using",
                                                           ctx.NewList(predicate->Pos(), std::move(keys)), ctx));
        }
    }
    return replacements.empty() ? lambda : ctx.ReplaceNodes(TExprNode::TPtr(lambda), replacements);
}

TExprNode::TPtr ResolveOuterUsingKeys(TExprNode::TPtr lambda, const TInputs& inputs,
                                      const TExprNode& keys, bool joinPredicate, TExprContext& ctx) {
    TNodeOnNodeOwnedMap replacements;
    VisitExpr(lambda, [&](const TExprNode::TPtr& ref) {
        if (!ref->IsCallable("YqlColumnRef")) {
            return !ref->IsCallable({"YqlSubLink", "PgSubLink"});
        }
        // An unqualified ON name shared by both sides must still be reported as ambiguous.
        const bool outerOnly = ref->ChildrenSize() == 2 && ref->Head().IsList();
        const bool unqualifiedJoinKey = joinPredicate && ref->ChildrenSize() == 1 && !MatchesCurrentInputColumn(*ref, inputs);
        if (!outerOnly && !unqualifiedJoinKey) {
            return false;
        }
        for (const auto& key : keys.Children()) {
            if (!AsciiEqualsIgnoreCase(key->Head().Content(), ref->Tail().Content())) {
                continue;
            }
            if (outerOnly && !AllOf(key->Tail().Children(), [&](const auto& source) {
                    return AnyOf(ref->Head().Children(), [&](const auto& alias) { return alias->IsAtom(source->Content()); });
                })) {
                continue;
            }
            TExprNode::TListType values;
            for (const auto& alias : key->Tail().Children()) {
                // clang-format off
                values.push_back(ctx.Builder(ref->Pos())
                    .Callable("YqlColumnRef")
                        .Add(0, alias)
                        .Add(1, ref->TailPtr())
                    .Seal()
                    .Build());
                // clang-format on
            }
            auto value = values.size() == 1 ? values.front() : ctx.NewCallable(ref->Pos(), "Coalesce", std::move(values));
            replacements.emplace(ref.Get(), std::move(value));
            break;
        }
        return false;
    });
    return ctx.ReplaceNodes(std::move(lambda), replacements);
}

} // namespace

IGraphTransformer::TStatus RebuildSubLinks(
    const TExprNode::TPtr& root,
    TExprNode::TPtr& newRoot,
    const TNodeSet& sublinks,
    const TInputs& inputs,
    const TExprNode::TPtr& rowType,
    TExtContext& ctx, const TUsingColumns& usingColumns, const TJoinUsingScopes& joinUsingScopes)
{
    TExprNode::TListType inputTypesItems;
    for (const auto& x : inputs) {
        // clang-format off
        inputTypesItems.push_back(ctx.Expr.Builder(root->Pos())
            .List()
                .Atom(0, x.Alias)
                .Add(1, ExpandType(root->Pos(), *x.Type, ctx.Expr))
            .Seal()
            .Build());
        // clang-format on
    }

    auto inputTypes = ctx.Expr.NewList(root->Pos(), std::move(inputTypesItems));

    return OptimizeExpr(root, newRoot, [&](const TExprNode::TPtr& node, TExprContext&) -> TExprNode::TPtr {
        if (!node->IsCallable({"PgSubLink", "YqlSubLink"})) {
            return node;
        }

        if (!sublinks.contains(node.Get())) {
            return node;
        }

        auto children = node->ChildrenList();
        if (children[1]->IsCallable("Void")) {
            children[1] = inputTypes;
            children[4] = BindOuterUsingKeys(children[4], inputs, usingColumns, joinUsingScopes, ctx.Expr);
        } else {
            if (!node->Child(3)->IsCallable("Void")) {
                if (!children[2]->IsCallable("Void")) {
                    return node;
                }

                // rebuild lambda for row test
                auto argNode = ctx.Expr.NewArgument(node->Pos(), "row");
                auto valueNode = ctx.Expr.NewArgument(node->Pos(), "value");
                auto arguments = ctx.Expr.NewArguments(node->Pos(), { argNode, valueNode });
                TExprNode::TPtr newLambdaRoot;
                auto status = RebuildLambdaColumns(node->Child(3)->TailPtr(), argNode, newLambdaRoot, inputs, /*expandedColumns=*/nullptr, ctx);
                auto oldValueNode = node->Child(3)->Head().Child(0);
                newLambdaRoot = ctx.Expr.ReplaceNode(std::move(newLambdaRoot), *oldValueNode, valueNode);
                if (status == IGraphTransformer::TStatus::Error) {
                    return nullptr;
                }

                children[2] = rowType;
                children[3] = ctx.Expr.NewLambda(node->Pos(), std::move(arguments), std::move(newLambdaRoot));
            } else {
                return node;
            }
        }

        return ctx.Expr.NewCallable(node->Pos(), node->Content(), std::move(children));
    }, ctx.Expr, TOptimizeExprSettings(nullptr));
}

TExprNode::TPtr BuildSqlColumnRefMember(
    const TExprNode::TPtr& node, const TExprNode::TPtr& argument,
    const TInputs& inputs, const THashSet<TString>& aliases, TExprContext& ctx)
{
    const auto match = ResolveSqlColumnRef(*node, inputs, aliases, /*scanColumnsOnly=*/false);
    if (match.Status == ESqlColumnRefStatus::Found) {
        // clang-format off
        return ctx.Builder(node->Pos())
            .Callable("Member")
                .Add(0, argument)
                .Atom(1, match.Input->Type->GetItems()[*match.Position]->GetName())
            .Seal()
            .Build();
        // clang-format on
    }
    auto issue = TIssue(ctx.GetPosition(node->Pos()), ColumnRefErrorMessage(*node, match.Status));
    const auto* error = ctx.MakeType<TErrorExprType>(std::move(issue));
    return ctx.NewCallable(node->Pos(), "Error", {ExpandType(node->Pos(), *error, ctx)});
}

bool IsPlainMemberOverArg(const TExprNode& expr, TStringBuf& memberName) {
    if (expr.IsCallable("Member") && expr.Head().IsArgument()) {
        memberName = expr.Tail().Content();
        return true;
    }

    return false;
}

////////////////////////////////////////////////////////////////////////////////

TString AllocateSqlColumnName(size_t position, THashSet<TString>& usedNames) {
    TString name;
    do {
        name = "column" + ToString(position++);
    } while (!usedNames.insert(name).second);
    return name;
}

TString MakeAliasedColumn(TStringBuf alias, TStringBuf column) {
    if (!alias) {
        return TString(column);
    }

    return TStringBuilder() << "_alias_" << EscapeDotsInAlias(alias) << "." << column;
}

const TItemExprType* AddAlias(const TString& alias, const TItemExprType* item, TExprContext& ctx) {
    if (!alias) {
        return item;
    }

    return ctx.MakeType<TItemExprType>(MakeAliasedColumn(alias, item->GetName()), item->GetItemType());
}

TStringBuf RemoveAlias(TStringBuf column) {
    TString tmp;
    return RemoveAlias(column, tmp);
}

TStringBuf RemoveAlias(TStringBuf column, TString& alias) {
    if (!column.StartsWith("_alias_")) {
        alias = "";
        return column;
    }
    column = column.substr(7);
    TStringBuilder aliasBuilder;
    for (size_t i = 0; i < column.size(); ++i) {
        if (column[i] == '\\') {
            YQL_ENSURE(i + 1 < column.size());
            aliasBuilder << column[++i];
            continue;
        }
        if (column[i] == '.') {
            alias = aliasBuilder;
            return column.substr(i + 1);
        }
        aliasBuilder << column[i];
    }
    YQL_ENSURE(false, "No dot ('.') found in alised column");
}

const TItemExprType* RemoveAlias(const TItemExprType* item, TExprContext& ctx) {
    auto name = item->GetName();
    if (!name.StartsWith("_alias_")) {
        return item;
    }

    return ctx.MakeType<TItemExprType>(RemoveAlias(name), item->GetItemType());
}

////////////////////////////////////////////////////////////////////////////////

TMap<TString, ui32> ExtractExternalColumns(const TExprNode& select) {
    TMap<TString, ui32> res;
    const auto& option = select.Head();
    auto setItems = GetSetting(option, "set_items");
    YQL_ENSURE(setItems);
    for (const auto& s : setItems->Tail().Children()) {
        YQL_ENSURE(s->IsCallable({"PgSetItem", "YqlSetItem"}));
        auto extTypes = GetSetting(s->Head(), "final_ext_types");
        YQL_ENSURE(extTypes);
        ui32 inputIndex = 0;
        for (const auto& input : extTypes->Tail().Children()) {
            auto type = input->Tail().GetTypeAnn()->Cast<TTypeExprType>()->GetType()->Cast<TStructExprType>();
            for (const auto& item : type->GetItems()) {
                res.insert(std::make_pair(NTypeAnnImpl::MakeAliasedColumn(input->Head().Content(), item->GetName()), inputIndex));
            }

            ++inputIndex;
        }
    }

    return res;
}

////////////////////////////////////////////////////////////////////////////////

IGraphTransformer::TStatus AddSqlSelectWarning(
    const TExprNode::TPtr& input,
    TExprNode::TPtr& output,
    TExprContext& ctx,
    TStringBuf name)
{
    YQL_ENSURE(input->IsCallable({"PgSetItem", "YqlSetItem"}));

    TExprNode::TPtr options = input->ChildPtr(0);
    TExprNode::TPtr option = GetSetting(*options, "warnings");

    if (!option) {
        // clang-format off
        option = ctx.Builder(input->Pos())
            .List()
                .Atom(0, "warnings")
                .List(1)
                .Seal()
            .Seal()
            .Build();
        // clang-format on
    }

    if (!EnsureSqlSelectWarnings(*option, ctx)) {
        return IGraphTransformer::TStatus::Error;
    }

    TExprNode::TPtr oldTuple = option->ChildPtr(1);

    for (const auto& child : oldTuple->Children()) {
        if (child->Content() == name) {
            return IGraphTransformer::TStatus::Ok;
        }
    }

    TExprNode::TListType children = oldTuple->ChildrenList();
    children.reserve(children.size() + 1);
    children.emplace_back(ctx.Builder(input->Pos()).Atom(name).Build());

    TExprNode::TPtr newTuple = ctx.ChangeChildren(*oldTuple, std::move(children));

    option = ctx.ChangeChild(*option, 1, std::move(newTuple));
    options = ReplaceSetting(*options, option, ctx);
    output = ctx.ChangeChild(*input, 0, std::move(options));
    return IGraphTransformer::TStatus::Repeat;
}

////////////////////////////////////////////////////////////////////////////////

IGraphTransformer::TStatus SqlSelfWrapper(const TExprNode::TPtr& input, TExprNode::TPtr& output, TContext& ctx) {
    Y_UNUSED(output);
    if (!EnsureArgsCount(*input, 0, ctx.Expr)) {
        return IGraphTransformer::TStatus::Error;
    }

    input->SetTypeAnn(ctx.Expr.MakeType<TUnitExprType>());
    return IGraphTransformer::TStatus::Ok;
}

IGraphTransformer::TStatus SqlIterateWrapper(const TExprNode::TPtr& input, TExprNode::TPtr& output, TContext& ctx) {
    Y_UNUSED(output);
    if (!EnsureArgsCount(*input, 2, ctx.Expr)) {
        return IGraphTransformer::TStatus::Error;
    }

    if (input->Head().GetTypeAnn() && input->Head().GetTypeAnn()->GetKind() == ETypeAnnotationKind::Universal) {
        input->SetTypeAnn(input->Head().GetTypeAnn());
        return IGraphTransformer::TStatus::Ok;
    }

    if (!EnsureListType(input->Head(), ctx.Expr)) {
        return IGraphTransformer::TStatus::Error;
    }

    auto& lambda = input->ChildRef(1);
    bool isUniversal;
    const auto status = ConvertToLambda(lambda, ctx.Expr, isUniversal, 1);
    if (status.Level != IGraphTransformer::TStatus::Ok) {
        return status;
    }

    if (isUniversal) {
        input->SetTypeAnn(ctx.Expr.MakeType<TUniversalExprType>());
        return IGraphTransformer::TStatus::Ok;
    }

    if (!UpdateLambdaAllArgumentsTypes(lambda, { input->Head().GetTypeAnn() }, ctx.Expr)) {
        return IGraphTransformer::TStatus::Error;
    }

    if (!lambda->GetTypeAnn()) {
        return IGraphTransformer::TStatus::Repeat;
    }

    if (lambda->GetTypeAnn()->HasUniversal() || input->Head().GetTypeAnn()->HasUniversal()) {
        input->SetTypeAnn(ctx.Expr.MakeType<TUniversalExprType>());
        return IGraphTransformer::TStatus::Ok;
    }

    if (!IsSameAnnotation(*lambda->GetTypeAnn(), *input->Head().GetTypeAnn())) {
        ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(lambda->Pos()), TStringBuilder() <<
            "Mismatch of transform lambda return type and input type: " <<
            *lambda->GetTypeAnn() << " != " << *input->Head().GetTypeAnn()));
        return IGraphTransformer::TStatus::Error;
    }

    input->SetTypeAnn(input->Head().GetTypeAnn());
    return IGraphTransformer::TStatus::Ok;
}

IGraphTransformer::TStatus SqlStarWrapper(const TExprNode::TPtr& input, TExprNode::TPtr& output, TContext& ctx) {
    Y_UNUSED(output);
    if (!EnsureArgsCount(*input, 0, ctx.Expr)) {
        return IGraphTransformer::TStatus::Error;
    }

    input->SetTypeAnn(ctx.Expr.MakeType<TUnitExprType>());
    return IGraphTransformer::TStatus::Ok;
}

IGraphTransformer::TStatus SqlRegexStarWrapper(const TExprNode::TPtr& input, TExprNode::TPtr& output, TContext& ctx) {
    Y_UNUSED(output);
    if (!EnsureMinMaxArgsCount(*input, 1, 2, ctx.Expr)) {
        return IGraphTransformer::TStatus::Error;
    }
    for (const auto& argument : input->Children()) {
        bool universal;
        if (!EnsureAtomOrUniversal(*argument, ctx.Expr, universal)) {
            return IGraphTransformer::TStatus::Error;
        }
        if (universal) {
            input->SetTypeAnn(ctx.Expr.MakeType<TUniversalExprType>());
            return IGraphTransformer::TStatus::Ok;
        }
    }
    const auto regex = MakeStarRegex(*input, ctx.Expr);
    if (!regex) {
        return IGraphTransformer::TStatus::Error;
    }
    input->SetTypeAnn(ctx.Expr.MakeType<TUnitExprType>());
    return IGraphTransformer::TStatus::Ok;
}

IGraphTransformer::TStatus SqlQualifiedStarWrapper(const TExprNode::TPtr& input, TExprNode::TPtr& output, TContext& ctx) {
    Y_UNUSED(output);
    if (!EnsureArgsCount(*input, 1, ctx.Expr)) {
        return IGraphTransformer::TStatus::Error;
    }

    if (input->IsCallable("YqlQualifiedStar") && input->Head().IsList()) {
        if (!EnsureTupleOfAtoms(input->Head(), ctx.Expr) || !EnsureMinArgsCount(input->Head(), 2, ctx.Expr)) {
            return IGraphTransformer::TStatus::Error;
        }
        input->SetTypeAnn(ctx.Expr.MakeType<TUnitExprType>());
        return IGraphTransformer::TStatus::Ok;
    }
    bool isUniversal;
    if (!EnsureAtomOrUniversal(input->Head(), ctx.Expr, isUniversal)) {
        return IGraphTransformer::TStatus::Error;
    }

    if (isUniversal) {
        input->SetTypeAnn(ctx.Expr.MakeType<TUniversalExprType>());
        return IGraphTransformer::TStatus::Ok;
    }

    input->SetTypeAnn(ctx.Expr.MakeType<TUnitExprType>());
    return IGraphTransformer::TStatus::Ok;
}

IGraphTransformer::TStatus SqlColumnRefWrapper(const TExprNode::TPtr& input, TExprNode::TPtr& output, TContext& ctx) {
    Y_UNUSED(output);
    if (input->IsCallable("YqlColumnRef") && input->ChildrenSize() == 2 && input->Head().IsList()) {
        if (!EnsureTupleOfAtoms(input->Head(), ctx.Expr) || !EnsureMinArgsCount(input->Head(), 1, ctx.Expr) || !EnsureAtom(input->Tail(), ctx.Expr)) {
            return IGraphTransformer::TStatus::Error;
        }
        input->SetTypeAnn(ctx.Expr.MakeType<TUnitExprType>());
        return IGraphTransformer::TStatus::Ok;
    }
    if (input->IsCallable("YqlColumnRefOrDefault")) {
        if (!EnsureArgsCount(*input, 2, ctx.Expr) || !EnsureAtom(input->Tail(), ctx.Expr)) {
            return IGraphTransformer::TStatus::Error;
        }
        input->SetTypeAnn(ctx.Expr.MakeType<TUnitExprType>());
        return IGraphTransformer::TStatus::Ok;
    }
    if (!EnsureMinArgsCount(*input, 1, ctx.Expr)) {
        return IGraphTransformer::TStatus::Error;
    }

    if (!EnsureMaxArgsCount(*input, input->IsCallable("YqlColumnRef") ? 3 : 2, ctx.Expr)) {
        return IGraphTransformer::TStatus::Error;
    }

    for (const auto& child : input->Children()) {
        bool isUniversal;
        if (!EnsureAtomOrUniversal(*child, ctx.Expr, isUniversal)) {
            return IGraphTransformer::TStatus::Error;
        }

        if (isUniversal) {
            input->SetTypeAnn(ctx.Expr.MakeType<TUniversalExprType>());
            return IGraphTransformer::TStatus::Ok;
        }
    }

    input->SetTypeAnn(ctx.Expr.MakeType<TUnitExprType>());
    return IGraphTransformer::TStatus::Ok;
}

IGraphTransformer::TStatus SqlResultItemWrapper(const TExprNode::TPtr& input, TExprNode::TPtr& output, TContext& ctx) {
    Y_UNUSED(output);

    if (!EnsureMinArgsCount(*input, 3, ctx.Expr)) {
        return IGraphTransformer::TStatus::Error;
    }
    if (!EnsureMaxArgsCount(*input, 4, ctx.Expr)) {
        return IGraphTransformer::TStatus::Error;
    }

    if (input->Head().IsList()) {
        for (const auto& x : input->Head().Children()) {
            if (x->GetTypeAnn() && x->GetTypeAnn()->GetKind() == ETypeAnnotationKind::Universal) {
                input->SetTypeAnn(x->GetTypeAnn());
                return IGraphTransformer::TStatus::Ok;
            }

            if (!x->IsList() && !x->IsAtom()) {
                ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(x->Pos()), TStringBuilder() << "Expected atom or list, but got: " << x->Type()));
                return IGraphTransformer::TStatus::Error;
            }
        }
    } else {
        bool isUniversal;
        if (!EnsureAtomOrUniversal(input->Head(), ctx.Expr, isUniversal)) {
            return IGraphTransformer::TStatus::Error;
        }

        if (isUniversal) {
            input->SetTypeAnn(ctx.Expr.MakeType<TUniversalExprType>());
            return IGraphTransformer::TStatus::Ok;
        }
    }

    bool hasType = false;
    if (input->Child(1)->GetTypeAnn() && input->Child(1)->GetTypeAnn()->GetKind() == ETypeAnnotationKind::Universal) {
        input->SetTypeAnn(input->Child(1)->GetTypeAnn());
        return IGraphTransformer::TStatus::Ok;
    }

    if (!input->Child(1)->IsCallable("Void")) {
        hasType = true;
        if (auto status = EnsureTypeRewrite(input->ChildRef(1), ctx.Expr); status != IGraphTransformer::TStatus::Ok) {
            return status;
        }
    }

    if (3 < input->ChildrenSize()) {
        auto settings = input->Child(2);

        if (settings->GetTypeAnn() && settings->GetTypeAnn()->GetKind() == ETypeAnnotationKind::Universal) {
            input->SetTypeAnn(ctx.Expr.MakeType<TUniversalExprType>());
            return IGraphTransformer::TStatus::Ok;
        }

        const auto validator = [&](TStringBuf name, TExprNode& setting, TExprContext& ctx) -> bool {
            if (name == "star") {
                return EnsureMinMaxArgsCount(setting, 1, 2, ctx) &&
                       (setting.ChildrenSize() == 1 || EnsureAtom(setting.Tail(), ctx));
            }
            if (name == "synthetic" || name == "warnShadow") {
                if (setting.ChildrenSize() != 1) {
                    ctx.AddError(TIssue(
                        ctx.GetPosition(setting.Pos()),
                        TStringBuilder() << "No extra parameters are expected by setting "
                                         << "'" << name << "'"));
                    return false;
                }

                return true;
            }

            YQL_ENSURE(false, "unreachable: unexpected setting " << name);
        };

        if (!EnsureValidSettings(*settings, {"synthetic", "warnShadow", "star"}, validator, ctx.Expr)) {
            return IGraphTransformer::TStatus::Error;
        }
    }

    auto& lambda = input->TailRef();
    bool isUniversal;
    const auto status = ConvertToLambda(lambda, ctx.Expr, isUniversal, hasType ? 1 : 0);
    if (status.Level != IGraphTransformer::TStatus::Ok) {
        return status;
    }

    if (isUniversal) {
        input->SetTypeAnn(ctx.Expr.MakeType<TUniversalExprType>());
        return IGraphTransformer::TStatus::Ok;
    }

    if (!hasType) {
        input->SetTypeAnn(ctx.Expr.MakeType<TUnitExprType>());
        return IGraphTransformer::TStatus::Ok;
    }

    if (!UpdateLambdaAllArgumentsTypes(lambda, { input->Child(1)->GetTypeAnn()->Cast<TTypeExprType>()->GetType() }, ctx.Expr)) {
        return IGraphTransformer::TStatus::Error;
    }

    if (!lambda->GetTypeAnn()) {
        return IGraphTransformer::TStatus::Repeat;
    }

    if (input->IsCallable("YqlResultItem") && input->Head().IsAtom() && !lambda->Tail().IsPersistable()) {
        // Use the same representation as the legacy projection's PersistableRepr.
        auto [body, type] = MakeRepr(lambda->TailPtr(), lambda->GetTypeAnn(), ctx.Expr);
        if (body && type != lambda->GetTypeAnn()) {
            auto resultLambda = ctx.Expr.ChangeChild(*lambda, 1, std::move(body));
            output = ctx.Expr.ChangeChild(*input, input->ChildrenSize() - 1, std::move(resultLambda));
            return IGraphTransformer::TStatus::Repeat;
        }
    }

    input->SetTypeAnn(lambda->GetTypeAnn());
    return IGraphTransformer::TStatus::Ok;
}

IGraphTransformer::TStatus SqlReplaceUnknownWrapper(const TExprNode::TPtr& input, TExprNode::TPtr& output, TContext& ctx) {
    const TStringBuf sqlReplaceUnknown = input->Content();

    if (!EnsureArgsCount(*input, 1, ctx.Expr)) {
        return IGraphTransformer::TStatus::Error;
    }

    const auto typeAnn = input->Head().GetTypeAnn();

    if (typeAnn && typeAnn->GetKind() == ETypeAnnotationKind::Pg) {
        if (typeAnn->Cast<TPgExprType>()->GetId() == NPg::UnknownOid) {
            const auto* newType = ctx.Expr.MakeType<TPgExprType>(NPg::LookupType("text").TypeId);
            // clang-format off
            output = ctx.Expr.Builder(input->Pos())
                .Callable("PgCast")
                    .Add(0, input->HeadPtr())
                    .Add(1, ExpandType(input->Pos(), *newType, ctx.Expr))
                .Seal()
                .Build();
            // clang-format on
        } else {
            output = input->HeadPtr();
        }
        return IGraphTransformer::TStatus::Repeat;
    }

    if (!EnsureListType(input->Head(), ctx.Expr)) {
        return IGraphTransformer::TStatus::Error;
    }

    auto listType = typeAnn->Cast<TListExprType>();
    if (!EnsureStructType(input->Head().Pos(), *listType->GetItemType(), ctx.Expr)) {
        return IGraphTransformer::TStatus::Error;
    }

    auto structType = listType->GetItemType()->Cast<TStructExprType>();
    auto structItemTypes = structType->GetItems();
    const bool noUnknowns = std::none_of(structItemTypes.cbegin(), structItemTypes.cend(),
        [] (const TItemExprType* item) {
                const auto* itemType = item->GetItemType();
                return itemType->GetKind() == ETypeAnnotationKind::Pg && itemType->Cast<TPgExprType>()->GetId() == NPg::UnknownOid;
        });
    if (noUnknowns)
    {
        output = input->HeadPtr();
        return IGraphTransformer::TStatus::Repeat;
    }

    // clang-format off
    output = ctx.Expr.Builder(input->Pos())
        .Callable("OrderedMap")
            .Add(0, input->HeadPtr())
            .Lambda(1)
                .Param("row")
                .Callable("StaticMap")
                    .Arg(0, "row")
                    .Lambda(1)
                        .Param("cell")
                        .Callable(sqlReplaceUnknown)
                            .Arg(0, "cell")
                        .Seal()
                    .Seal()
                .Seal()
            .Seal()
        .Seal()
        .Build();
    // clang-format on

    return IGraphTransformer::TStatus::Repeat;
}

IGraphTransformer::TStatus SqlWhereWrapper(const TExprNode::TPtr& input, TExprNode::TPtr& output, TContext& ctx) {
    Y_UNUSED(output);
    const bool hasAliases = (input->IsCallable("YqlGroup") && (input->ChildrenSize() == 3));
    if (!hasAliases && !EnsureArgsCount(*input, 2, ctx.Expr)) {
        return IGraphTransformer::TStatus::Error;
    }

    if (hasAliases && input->Tail().GetTypeAnn() && input->Tail().GetTypeAnn()->GetKind() == ETypeAnnotationKind::Universal) {
        input->SetTypeAnn(input->Tail().GetTypeAnn());
        return IGraphTransformer::TStatus::Ok;
    }

    bool hasType = false;
    if (!input->Child(0)->IsCallable("Void")) {
        hasType = true;
        if (input->Child(0)->GetTypeAnn() && input->Child(0)->GetTypeAnn()->GetKind() == ETypeAnnotationKind::Universal) {
            input->SetTypeAnn(input->Child(0)->GetTypeAnn());
            return IGraphTransformer::TStatus::Ok;
        }

        if (auto status = EnsureTypeRewrite(input->ChildRef(0), ctx.Expr); status != IGraphTransformer::TStatus::Ok) {
            return status;
        }
    }

    auto& lambda = input->ChildRef(1);
    bool isUniversal;
    const auto status = ConvertToLambda(lambda, ctx.Expr, isUniversal, hasType ? 1 : 0);
    if (status.Level != IGraphTransformer::TStatus::Ok) {
        return status;
    }

    if (isUniversal) {
        input->SetTypeAnn(ctx.Expr.MakeType<TUniversalExprType>());
        return IGraphTransformer::TStatus::Ok;
    }

    if (hasAliases) {
        TSqlGroupingKeys keys;
        if (!ReadSqlGroupingKeys(*input, keys, ctx.Expr)) {
            return IGraphTransformer::TStatus::Error;
        }
    }

    if (!hasType) {
        input->SetTypeAnn(ctx.Expr.MakeType<TUnitExprType>());
        return IGraphTransformer::TStatus::Ok;
    }

    if (!UpdateLambdaAllArgumentsTypes(lambda, { input->Child(0)->GetTypeAnn()->Cast<TTypeExprType>()->GetType() }, ctx.Expr)) {
        return IGraphTransformer::TStatus::Error;
    }

    if (!lambda->GetTypeAnn()) {
        return IGraphTransformer::TStatus::Repeat;
    }

    input->SetTypeAnn(lambda->GetTypeAnn());
    return IGraphTransformer::TStatus::Ok;
}

IGraphTransformer::TStatus SqlSortWrapper(const TExprNode::TPtr& input, TExprNode::TPtr& output, TContext& ctx) {
    Y_UNUSED(output);
    if (!EnsureArgsCount(*input, 4, ctx.Expr)) {
        return IGraphTransformer::TStatus::Error;
    }

    bool isUniversal;
    if (!EnsureAtomOrUniversal(*input->Child(2), ctx.Expr, isUniversal)) {
        return IGraphTransformer::TStatus::Error;
    }

    if (isUniversal) {
        input->SetTypeAnn(ctx.Expr.MakeType<TUniversalExprType>());
        return IGraphTransformer::TStatus::Ok;
    }

    if (input->Child(2)->Content() != "asc" && input->Child(2)->Content() != "desc") {
        ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(input->Child(2)->Pos()),
            TStringBuilder() << "Unsupported sort direction: " << input->Child(2)->Content()));
        return IGraphTransformer::TStatus::Error;
    }

    if (!EnsureAtomOrUniversal(*input->Child(3), ctx.Expr, isUniversal)) {
        return IGraphTransformer::TStatus::Error;
    }

    if (isUniversal) {
        input->SetTypeAnn(ctx.Expr.MakeType<TUniversalExprType>());
        return IGraphTransformer::TStatus::Ok;
    }

    if (input->Child(3)->Content() != "first" && input->Child(3)->Content() != "last") {
        ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(input->Child(3)->Pos()),
            TStringBuilder() << "Unsupported nulls ordering: " << input->Child(3)->Content()));
        return IGraphTransformer::TStatus::Error;
    }

    bool hasType = false;
    if (input->Child(0)->GetTypeAnn() && input->Child(0)->GetTypeAnn()->GetKind() == ETypeAnnotationKind::Universal) {
        input->SetTypeAnn(input->Child(0)->GetTypeAnn());
        return IGraphTransformer::TStatus::Ok;
    }

    if (!input->Child(0)->IsCallable("Void")) {
        hasType = true;
        if (auto status = EnsureTypeRewrite(input->ChildRef(0), ctx.Expr); status != IGraphTransformer::TStatus::Ok) {
            return status;
        }
    }

    auto& lambda = input->ChildRef(1);
    const auto status = ConvertToLambda(lambda, ctx.Expr, isUniversal, hasType ? 1 : 0);
    if (status.Level != IGraphTransformer::TStatus::Ok) {
        return status;
    }

    if (isUniversal) {
        input->SetTypeAnn(ctx.Expr.MakeType<TUniversalExprType>());
        return IGraphTransformer::TStatus::Ok;
    }

    if (!hasType) {
        input->SetTypeAnn(ctx.Expr.MakeType<TUnitExprType>());
        return IGraphTransformer::TStatus::Ok;
    }

    if (!UpdateLambdaAllArgumentsTypes(lambda, { input->Child(0)->GetTypeAnn()->Cast<TTypeExprType>()->GetType() }, ctx.Expr)) {
        return IGraphTransformer::TStatus::Error;
    }

    if (!lambda->GetTypeAnn()) {
        return IGraphTransformer::TStatus::Repeat;
    }

    input->SetTypeAnn(lambda->GetTypeAnn());
    return IGraphTransformer::TStatus::Ok;
}

IGraphTransformer::TStatus SqlSetItemWrapper(const TExprNode::TPtr& input, TExprNode::TPtr& output, TExtContext& ctx) {
    if (!EnsureArgsCount(*input, 1, ctx.Expr)) {
        return IGraphTransformer::TStatus::Error;
    }

    YQL_ENSURE(input->IsCallable({"YqlSetItem", "PgSetItem"}));
    const bool isYql = input->IsCallable("YqlSetItem");
    const TStringBuf sqlResultItem = isYql ? "YqlResultItem" : "PgResultItem";
    const TStringBuf sqlWhere = isYql ? "YqlWhere" : "PgWhere";
    const TStringBuf sqlGroup = isYql ? "YqlGroup" : "PgGroup";
    const TStringBuf sqlGroupingSet = isYql ? "YqlGroupingSet" : "PgGroupingSet";
    const TStringBuf sqlSubLink = isYql ? "YqlSubLink" : "PgSubLink";

    auto& options = input->Head();
    if (options.GetTypeAnn() && options.GetTypeAnn()->GetKind() == ETypeAnnotationKind::Universal) {
        input->SetTypeAnn(options.GetTypeAnn());
        return IGraphTransformer::TStatus::Ok;
    }

    if (!EnsureTuple(options, ctx.Expr)) {
        return IGraphTransformer::TStatus::Error;
    }

    THashSet<TStringBuf> groupAliases;

    if (isYql) {
        if (auto status = PromoteYqlAggOptions(input, output, ctx);
            status != IGraphTransformer::TStatus::Ok) {
            return status;
        }

        if (const auto status = CollectYqlGroupAliases(input, groupAliases, ctx.Expr)) {
            return *status;
        }
    }

    bool scanColumnsOnly = true;
    const bool allowDuplicateColumns = isYql && HasSetting(options, "allow_duplicate_columns");
    const bool allowEmptyNames = isYql && HasSetting(options, "allow_empty_column_names");
    const bool ansiJoins = isYql && HasSetting(options, "ansi_joins");
    const bool explicitYqlUsing = isYql && !ansiJoins;
    const bool caseSensitive = isYql && !HasSetting(options, "case_insensitive_columns");
    const bool allowSystemColumns = isYql && HasSetting(options, "allow_system_columns");
    const auto havingProjectionAliases = isYql ? GetSetting(options, "having_projection_aliases") : nullptr;
    const auto groupByProjectionAliases = isYql ? GetSetting(options, "group_by_projection_aliases") : nullptr;
    const TStructExprType* outputRowType;
    bool hasAggregations = false;
    TProjectionOrders projectionOrders;
    bool hasProjectionOrder = false;
    auto annotationOptions = options.ChildrenList();
    // External types and projection orders are processed in the same pass.
    std::stable_partition(annotationOptions.begin(), annotationOptions.end(), [](const auto& option) {
        return option->IsList() && option->ChildrenSize() && option->Head().IsAtom() &&
               (option->Head().Content() == "ext_types" || option->Head().Content() == "final_ext_types");
    });
    for (;;) {
        outputRowType = nullptr;
        TMaybe<TColumnOrder> outputColumnOrder;
        TInputs inputs;
        TInputs joinInputs;
        THashSet<TString> possibleAliases;
        bool hasResult = false;
        bool hasValues = false;
        bool hasJoinOps = false;
        bool hasExtTypes = false;
        ui32 outerBegin = 0;
        ui32 outerEnd = Max<ui32>();
        bool hasDistinctAll = false;
        bool hasDistinctOn = false;
        bool hasFinalExtraSortColumns = false;
        bool hasEmitPgStar = false;
        bool hasUnknownsAllowed = false;
        TExprNode::TPtr groupExprs;
        TExprNode::TPtr groupSets;
        TExprNode::TPtr result;
        bool isUsing = false;
        bool hasYqlUsing = false;
        TUsingColumns repeatedColumnsInUsing;
        TJoinUsingScopes joinUsingScopes;
        THashMap<TString, const TTypeAnnotationNode*> usingColumnsAnnotation;
        // pass 0 - from/values
        // pass 1 - join
        // pass 2 - ext_types/final_ext_types, final_extra_sort_columns, projection_order or result
        // pass 3 - where, group_by, group_exprs, group_sets
        // pass 4 - having, window
        // pass 5 - finalize projection and derive result type
        // pass 6 - distinct_all, distinct_on
        // pass 7 - sort
        for (ui32 pass = 0; pass < 8; ++pass) {
            if (pass == 1 && !groupAliases.empty()) {
                if (HasSetting(options, "group_by_expr_before_where")) {
                    if (auto where = GetSetting(options, "where"); where && where->ChildrenSize() == 2 &&
                        !ValidateWhereGroupAliases(where->TailPtr(), groupAliases, inputs, possibleAliases, ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }
                }
                const TStringBuf sourceAlias = inputs.size() == 1 ? TStringBuf(inputs.front().Alias) : TStringBuf{};
                if (auto resolved = ResolveYqlGroupAliases(options, groupAliases, sourceAlias, possibleAliases, ctx.Expr)) {
                    output = ctx.Expr.ChangeChild(*input, 0, std::move(resolved));
                    return IGraphTransformer::TStatus::Repeat;
                }
            }

            if (pass > 1 && !inputs.empty() && !hasJoinOps) {
                ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(input->Pos()), "Missing join_ops"));
                return IGraphTransformer::TStatus::Error;
            }

            for (auto& option : annotationOptions) {
                if (!EnsureTupleMinSize(*option, 1, ctx.Expr)) {
                    return IGraphTransformer::TStatus::Error;
                }

                if (!EnsureAtom(option->Head(), ctx.Expr)) {
                    return IGraphTransformer::TStatus::Error;
                }

                const auto optionName = option->Head().Content();
                if (optionName == "emit_pg_star") {
                    if (option->ChildrenSize() > 1) {
                        ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(option->Head().Pos()),
                            "Non-empty emit_pg_star option is not allowed"));
                        return IGraphTransformer::TStatus::Error;
                    }
                    hasEmitPgStar = true;
                }
                else if (optionName == "fill_target_columns") {
                    if (option->ChildrenSize() > 2) {
                        ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(option->Head().Pos()),
                            "Incorrect fill_target_columns option"));
                        return IGraphTransformer::TStatus::Error;
                    }
                }
                else if (optionName == "unknowns_allowed") {
                    hasUnknownsAllowed = true;
                }
                else if (optionName == "outer_using") {
                    if (!EnsureTupleSize(*option, 2, ctx.Expr) || !EnsureTuple(option->Tail(), ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }
                    for (const auto& key : option->Tail().Children()) {
                        if (!EnsureTupleSize(*key, 2, ctx.Expr) || !EnsureAtom(key->Head(), ctx.Expr) ||
                            !EnsureTupleOfAtoms(key->Tail(), ctx.Expr) || !EnsureMinArgsCount(key->Tail(), 1, ctx.Expr)) {
                            return IGraphTransformer::TStatus::Error;
                        }
                    }
                } else if (optionName == "join_predicate") {
                    if (pass != 0 || option->ChildrenSize() == 1) {
                        continue;
                    }
                    if (!EnsureTupleSize(*option, 3, ctx.Expr) || !EnsureTupleOfAtoms(*option, ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }
                    const auto range = JoinPredicateRange(*option);
                    if (!range) {
                        ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(option->Pos()), "Invalid join predicate input range"));
                        return IGraphTransformer::TStatus::Error;
                    }
                    std::tie(outerBegin, outerEnd) = *range;
                } else if ((allowEmptyNames && optionName == "allow_empty_column_names") ||
                           IsIn({"allow_duplicate_columns", "case_insensitive_columns", "ansi_joins",
                                 "explicit_star_metadata", "replace_columns", "allow_system_columns"}, optionName)) {
                    if (!EnsureTupleSize(*option, 1, ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }
                }
                else if (optionName == "rename_columns") {
                    if (!EnsureTupleSize(*option, 2, ctx.Expr) || !EnsureTuple(option->Tail(), ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }
                    for (const auto& rename : option->Tail().Children()) {
                        if (!EnsureTupleSize(*rename, 2, ctx.Expr) || !EnsureTupleOfAtoms(*rename, ctx.Expr)) {
                            return IGraphTransformer::TStatus::Error;
                        }
                    }
                }
                else if (optionName == "map_columns") {
                    if (!EnsureTupleSize(*option, 2, ctx.Expr) || !EnsureTuple(option->Tail(), ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }
                    for (const auto& mapping : option->Tail().Children()) {
                        if (!EnsureCallable(*mapping, ctx.Expr) || !EnsureMinMaxArgsCount(*mapping, 2, 3, ctx.Expr) || !EnsureTupleOfAtoms(mapping->Head(), ctx.Expr) ||
                            !EnsureLambda(*mapping->Child(1), ctx.Expr)) {
                            return IGraphTransformer::TStatus::Error;
                        }
                    }
                }
                else if (optionName == "having_projection_aliases" || optionName == "group_by_projection_aliases") {
                    if (!EnsureTupleSize(*option, 2, ctx.Expr) || !EnsureTupleOfAtoms(option->Tail(), ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }
                }
                else if (optionName == "ext_types" || optionName == "final_ext_types") {
                    if (pass != 2) {
                        continue;
                    }

                    if (hasExtTypes) {
                        ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(input->Pos()), "ext_types is already set"));
                        return IGraphTransformer::TStatus::Error;
                    }

                    hasExtTypes = true;
                    if (!EnsureTupleSize(*option, 2, ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }

                    auto& data = option->Tail();
                    if (!ValidateInputTypes(data, ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }

                    // Keep external input positions aligned with JoinOuter, hiding out-of-scope columns.
                    for (ui32 index = 0; index < data.ChildrenSize(); ++index) {
                        const auto* x = data.Child(index);
                        auto alias = x->Head().Content();
                        auto type = x->Tail().GetTypeAnn()->Cast<TTypeExprType>()->GetType()->Cast<TStructExprType>();
                        if (index < outerBegin || index >= outerEnd) {
                            type = ctx.Expr.MakeType<TStructExprType>(TVector<const TItemExprType*>{});
                        }
                        joinInputs.push_back(TInput{ .Alias=TString(alias), .Type=type, .Order=Nothing(), .Priority=TInput::External, .UsedExternalColumns={}, .CaseSensitive=caseSensitive });
                        if (!alias.empty()) {
                            possibleAliases.insert(TString(alias));
                        }
                    }
                }
                else if (optionName == "values") {
                    hasValues = true;
                    if (pass != 0) {
                        continue;
                    }

                    if (!EnsureTupleSize(*option, 3, ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }

                    auto values = option->Child(2);

                    if (!EnsureListType(*values, ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }

                    auto listType = values->GetTypeAnn()->Cast<TListExprType>();
                    if (!EnsureTupleType(values->Pos(), *listType->GetItemType(), ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }

                    auto tupleType = listType->GetItemType()->Cast<TTupleExprType>();
                    auto names = option->Child(1);
                    if (!EnsureTupleSize(*names, tupleType->GetSize(), ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }

                    TVector<const TItemExprType*> outputItems;
                    TVector<TString> columns;
                    for (ui32 i = 0; i < names->ChildrenSize(); ++i) {
                        if (!EnsureAtom(*names->Child(i), ctx.Expr)) {
                            return IGraphTransformer::TStatus::Error;
                        }
                        TStringBuf columnName = names->Child(i)->Content();
                        outputItems.push_back(ctx.Expr.MakeType<TItemExprType>(columnName, tupleType->GetItems()[i]));
                    }

                    if (!hasUnknownsAllowed) {
                        hasUnknownsAllowed = (GetSetting(options, "unknowns_allowed") != nullptr);
                    }
                    if (!hasUnknownsAllowed) {
                        AdjustPgUnknownType(outputItems, ctx.Expr);
                    }
                    outputRowType = ctx.Expr.MakeType<TStructExprType>(outputItems);
                    if (!outputRowType->Validate(names->Pos(), ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }
                }
                else if (optionName == "result") {
                    hasResult = true;
                    if (pass != 5 && pass != 2) {
                        continue;
                    }

                    result = option;
                    // Grouped projections must expand again after JOIN binding, even with cached projection order.
                    const bool canReuseProjectionOrder = scanColumnsOnly || groupAliases.empty();
                    if (pass == 2 && GetSetting(options, "projection_order") && canReuseProjectionOrder) {
                        continue;
                    }

                    if (!EnsureTupleSize(*option, 2, ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }

                    auto& data = option->Tail();
                    if (!EnsureTuple(data, ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }

                    for (ui32 index = 0; index < data.ChildrenSize(); ++index) {
                        const auto& column = data.Child(index);
                        if (!column->IsCallable(sqlResultItem)) {
                            ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(column->Pos()),
                                                        TStringBuilder() << "Expected " << sqlResultItem));
                            return IGraphTransformer::TStatus::Error;
                        }
                    }

                    const bool groupedProjection = pass == 2 && !canReuseProjectionOrder;
                    if (groupedProjection || (isYql && pass == 5 && !scanColumnsOnly)) {
                        auto settings = RewriteYqlProjection(options, data, groupedProjection ? inputs : joinInputs,
                            repeatedColumnsInUsing, ctx.Expr, groupedProjection ? &GetSetting(options, "group_by")->Tail() : nullptr);
                        if (!settings.Defined()) {
                            return IGraphTransformer::TStatus::Error;
                        }

                        if (*settings) {
                            output = ctx.Expr.ChangeChild(*input, 0, std::move(*settings));
                            return IGraphTransformer::TStatus::Repeat;
                        }
                    }

                    THashMap<TString, size_t> outputItemIndex;
                    TVector<const TItemExprType*> outputItems;
                    TExprNode::TListType newResult;
                    bool hasNewResult = false;
                    bool hasStar = false;
                    bool hasColumnRef = false;

                    projectionOrders.resize(data.ChildrenSize());

                    bool updateProjectionOrders = false;
                    for (ui32 index = 0; index < data.ChildrenSize(); ++index) {
                        const auto& column = data.Child(index);
                        YQL_ENSURE(column->Tail().IsLambda());
                        if (allowDuplicateColumns) {
                            hasStar = false;
                            hasColumnRef = false;
                        }
                        const auto& lambda = column->Tail();
                        THashSet<TString> refs;
                        THashMap<TString, THashSet<TString>> qualifiedRefs;
                        if (column->Child(1)->IsCallable("Void")) {
                            // no effective type yet, scan lambda body
                            if (scanColumnsOnly && !hasProjectionOrder) {
                                if (!projectionOrders[index].Defined()) {
                                    TColumnOrder o;
                                    bool isExpr = false;
                                    if (lambda.Tail().IsCallable({"YqlStar", "PgStar"}) || (IsRegexStar(lambda.Tail()) && lambda.Tail().ChildrenSize() == 1)) {
                                        const auto regex = MakeStarRegex(lambda.Tail(), ctx.Expr);
                                        if (IsRegexStar(lambda.Tail()) && !regex) {
                                            return IGraphTransformer::TStatus::Error;
                                        }
                                        THashSet<TString> matchingColumns;
                                        const auto addColumn = [&](const TString& name, TStringBuf logicalName) {
                                            o.AddColumn(name);
                                            if (MatchesStarRegex(lambda.Tail(), regex.get(), logicalName)) {
                                                matchingColumns.insert(name);
                                            }
                                        };
                                        const bool preserveImplicitUsingOrder = isYql && !ansiJoins;
                                        THashSet<TString> emittedUsingColumns;
                                        if (!ansiJoins && !preserveImplicitUsingOrder) {
                                            for (const auto& key : UsingColumnOrder(repeatedColumnsInUsing)) {
                                                const auto& name = repeatedColumnsInUsing.at(key).Name;
                                                addColumn(name, name);
                                            }
                                        }

                                        for (ui32 priority : { TInput::Projection, TInput::Current, TInput::External }) {
                                            for (const auto& x : joinInputs) {
                                                if (priority != x.Priority) {
                                                    continue;
                                                }

                                                if (x.Priority == TInput::External) {
                                                    continue;
                                                }

                                                if (isYql && !x.Order) {
                                                    continue;
                                                }

                                                YQL_ENSURE(x.Order);
                                                for (const auto& [col, gen_col] : *x.Order) {
                                                    if (IsVisibleSqlColumn(x, col)) {
                                                        const auto* usingColumn = FindUsingColumn(repeatedColumnsInUsing, col, x.Alias, gen_col);
                                                        if (!usingColumn) {
                                                            addColumn(MakeAliasedColumn(x.Alias, col), col);
                                                        } else if (preserveImplicitUsingOrder && emittedUsingColumns.insert(usingColumn->PhysicalName).second) {
                                                            addColumn(usingColumn->Name, usingColumn->Name);
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                        if (ansiJoins) {
                                            TVector<TString> columns;
                                            for (const auto& [name, generated] : o) {
                                                columns.push_back(name);
                                            }
                                            for (const auto& key : UsingColumnOrder(repeatedColumnsInUsing)) {
                                                const auto& column = repeatedColumnsInUsing.at(key);
                                                if (MatchesStarRegex(lambda.Tail(), regex.get(), column.Name)) {
                                                    matchingColumns.insert(column.Name);
                                                }
                                                const auto offset = Min(column.Order, columns.size());
                                                columns.insert(columns.begin() + offset, column.Name);
                                            }
                                            o = TColumnOrder();
                                            for (const auto& name : columns) {
                                                o.AddColumn(name);
                                            }
                                        }
                                        if (regex) {
                                            // USING positions refer to the full projection, before regex filtering.
                                            TColumnOrder filtered;
                                            for (const auto& column : o) {
                                                if (matchingColumns.contains(column.LogicalName)) {
                                                    filtered.AddColumn(column.LogicalName);
                                                }
                                            }
                                            o = filtered;
                                        }
                                    } else if (lambda.Tail().IsCallable({"YqlQualifiedStar", "PgQualifiedStar"}) || (IsRegexStar(lambda.Tail()) && lambda.Tail().ChildrenSize() == 2)) {
                                        const auto regex = MakeStarRegex(lambda.Tail(), ctx.Expr);
                                        if (IsRegexStar(lambda.Tail()) && !regex) {
                                            return IGraphTransformer::TStatus::Error;
                                        }
                                        const auto alias = lambda.Tail().Child(regex ? 1 : 0)->Content();
                                        const TInput* starInput = FindQualifiedStarInput(joinInputs, alias);
                                        if (!starInput) {
                                            if (regex) {
                                                projectionOrders[index] = std::make_pair(o, isExpr);
                                                updateProjectionOrders = true;
                                                continue;
                                            }
                                            const TString message = TStringBuilder() << "Alias `" << alias << "` not found.";
                                            ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(input->Pos()),
                                                message));
                                            return IGraphTransformer::TStatus::Error;
                                        }

                                        const auto addColumn = [&](TStringBuf name) {
                                            if (IsVisibleSqlColumn(*starInput, name) && MatchesStarRegex(lambda.Tail(), regex.get(), name, alias)) {
                                                o.AddColumn(MakeAliasedColumn(starInput->Alias, name));
                                            }
                                        };
                                        if (isYql && !starInput->Order) {
                                            for (const auto* item : starInput->Type->GetItems()) {
                                                addColumn(item->GetName());
                                            }
                                        } else {
                                            YQL_ENSURE(starInput->Order);
                                            for (const auto& column : *starInput->Order) {
                                                addColumn(column.LogicalName);
                                            }
                                        }
                                    } else {
                                        isExpr = true;
                                        o.AddColumn(TString(column->Head().Content()));
                                    }

                                    projectionOrders[index] = std::make_pair(o, isExpr);
                                    updateProjectionOrders = true;
                                }
                            }

                            if (pass != 5) {
                                continue;
                            }

                            TNodeSet sublinks;
                            bool isUniversal;
                            ScanSublinks(lambda.TailPtr(), sublinks, isUniversal);
                            if (isUniversal) {
                                input->SetTypeAnn(ctx.Expr.MakeType<TUniversalExprType>());
                                return IGraphTransformer::TStatus::Ok;
                            }

                            if (!ScanColumns(lambda.TailPtr(), joinInputs, possibleAliases, &hasStar, hasColumnRef,
                                refs, &qualifiedRefs, ctx, scanColumnsOnly, hasEmitPgStar, repeatedColumnsInUsing)) {
                                return IGraphTransformer::TStatus::Error;
                            }

                            bool needRebuildSubLinks;
                            bool needRebuildTestExprs;
                            if (!ScanColumnsForSublinks(needRebuildSubLinks, needRebuildTestExprs, sublinks, joinInputs, possibleAliases,
                                hasColumnRef, refs, &qualifiedRefs, ctx, scanColumnsOnly)) {
                                return IGraphTransformer::TStatus::Error;
                            }

                            if (!scanColumnsOnly) {
                                TVector<const TItemExprType*> items;
                                AddColumns(joinInputs, &hasStar, refs, &qualifiedRefs, items, ctx.Expr, repeatedColumnsInUsing);
                                auto effectiveType = ctx.Expr.MakeType<TStructExprType>(items);
                                if (!effectiveType->Validate(column->Pos(), ctx.Expr)) {
                                    return IGraphTransformer::TStatus::Error;
                                }

                                auto typeNode = ExpandType(column->Pos(), *effectiveType, ctx.Expr);

                                auto newColumnChildren = column->ChildrenList();
                                auto newLambda = column->TailPtr();
                                bool hasChanges = false;
                                if (needRebuildSubLinks || needRebuildTestExprs) {
                                    auto arguments = ctx.Expr.NewArguments(column->Pos(), { });

                                    TExprNode::TPtr newRoot;
                                    auto status = RebuildSubLinks(newLambda->TailPtr(), newRoot, sublinks, joinInputs, typeNode, ctx,
                                                                  ansiJoins ? repeatedColumnsInUsing : TUsingColumns{});
                                    if (status == IGraphTransformer::TStatus::Error) {
                                        return IGraphTransformer::TStatus::Error;
                                    }

                                    newLambda = ctx.Expr.NewLambda(column->Pos(), std::move(arguments), std::move(newRoot));
                                    newColumnChildren.back() = newLambda;
                                    hasChanges = true;
                                }

                                if (!needRebuildSubLinks && newLambda->Head().ChildrenSize() == 0) {
                                    const auto& body = newLambda->Tail();
                                    if (isYql && HasSetting(options, "explicit_star_metadata") &&
                                        (body.IsCallable({"YqlStar", "YqlQualifiedStar"}) || IsRegexStar(body))) {
                                        auto settings = newColumnChildren.size() == 4 ? newColumnChildren[2] : ctx.Expr.NewList(column->Pos(), {});
                                        TExprNode::TPtr alias;
                                        if (body.IsCallable("YqlQualifiedStar") || (IsRegexStar(body) && body.ChildrenSize() == 2)) {
                                            alias = body.TailPtr();
                                        }
                                        settings = AddSetting(*settings, body.Pos(), "star", alias, ctx.Expr);
                                        if (newColumnChildren.size() == 4) {
                                            newColumnChildren[2] = settings;
                                        } else {
                                            newColumnChildren.insert(newColumnChildren.end() - 1, settings);
                                        }
                                    }
                                    auto argNode = ctx.Expr.NewArgument(column->Pos(), "row");
                                    auto arguments = ctx.Expr.NewArguments(column->Pos(), { argNode });
                                    auto expandedColumns = column->HeadPtr();

                                    TExprNode::TPtr newRoot;
                                    const auto windows = GetSetting(options, "window");
                                    auto status = RebuildLambdaColumns(
                                        newLambda->TailPtr(), argNode, newRoot, joinInputs, &expandedColumns, ctx,
                                        repeatedColumnsInUsing, /*projectionRefsResolved=*/false,
                                        windows ? &windows->Tail() : nullptr);
                                    if (status == IGraphTransformer::TStatus::Error) {
                                        return IGraphTransformer::TStatus::Error;
                                    }

                                    newLambda = ctx.Expr.NewLambda(column->Pos(), std::move(arguments), std::move(newRoot));
                                    newColumnChildren[0] = expandedColumns;
                                    newColumnChildren[1] = typeNode;
                                    newColumnChildren.back() = newLambda;
                                    hasChanges = true;
                                }

                                if (hasChanges) {
                                    auto newColumn = ctx.Expr.NewCallable(column->Pos(), sqlResultItem, std::move(newColumnChildren));
                                    newResult.push_back(newColumn);
                                    hasNewResult = true;
                                } else {
                                    newResult.push_back(data.ChildPtr(index));
                                }
                            }
                        }
                        else {
                            if (column->Head().IsAtom()) {
                                TStringBuf columnName = column->Head().Content();
                                auto itemExpr = ctx.Expr.MakeType<TItemExprType>(columnName, column->Tail().GetTypeAnn());
                                if (hasEmitPgStar) {
                                    if (!outputItemIndex.contains(columnName)) {
                                        outputItemIndex.emplace(columnName, outputItems.size());
                                        outputItems.emplace_back();
                                    }
                                    outputItems[outputItemIndex[columnName]] = itemExpr;
                                } else {
                                    outputItems.emplace_back(itemExpr);
                                }
                            } else {
                                // star or qualified star
                                TColumnOrder localOrder;
                                for (const TSqlStarItem& starItem : GetSqlStarItems(
                                    *column->Tail().GetTypeAnn()->Cast<TStructExprType>(), column->Head(), {}, &localOrder)) {
                                    const auto* item = starItem.Field;
                                    const TStringBuf name = starItem.HasExplicitOutputName ? *starItem.OutputName : item->GetName();
                                    auto rightName = starItem.HasExplicitOutputName ? TString(name) : localOrder.Find(TString(name));

                                    auto itemType = item->GetItemType();
                                    if (isYql && !itemType->IsPersistable()) {
                                        auto value = ctx.Expr.NewArgument(column->Pos(), "value");
                                        if (const auto* reprType = MakeRepr(value, itemType, ctx.Expr).second) {
                                            itemType = reprType;
                                        }
                                    }
                                    auto itemRef = ctx.Expr.MakeType<TItemExprType>(rightName, itemType);

                                    if (hasEmitPgStar) {
                                        if (!outputItemIndex.contains(rightName)) {
                                            outputItemIndex.emplace(rightName, outputItems.size());
                                            outputItems.emplace_back();
                                        }
                                        outputItems[outputItemIndex[rightName]] = itemRef;
                                    } else {
                                        if (isUsing) {
                                            auto lcase = NormalizeColumnName(itemRef->GetName(), /*caseSensitive=*/false);
                                            if (auto it = repeatedColumnsInUsing.find(lcase); it != repeatedColumnsInUsing.end()) {
                                                usingColumnsAnnotation[lcase] = itemRef->GetItemType();
                                                outputItems.emplace_back(itemRef);
                                                repeatedColumnsInUsing.erase(it);
                                            } else if (hasStar && usingColumnsAnnotation.contains(lcase)) {
                                                if (usingColumnsAnnotation[lcase] != itemRef->GetItemType()) {
                                                    TStringStream ss;
                                                    ss << "Expected column of same type when USING: got " << *itemRef->GetItemType() << " != " << *usingColumnsAnnotation[itemRef->GetName()];
                                                    ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(input->Pos()), ss.Str()));
                                                    return IGraphTransformer::TStatus::Error;
                                                }
                                            } else {
                                                outputItems.emplace_back(itemRef);
                                            }
                                        } else {
                                            outputItems.emplace_back(itemRef);
                                        }
                                    }
                                }
                            }

                            // scan lambda for window references
                            auto windows = GetSetting(options, "window");
                            if (!ValidateWindowRefs(column->TailPtr(), windows ? &windows->Tail() : nullptr, ctx.Expr)) {
                                return IGraphTransformer::TStatus::Error;
                            }

                            newResult.push_back(data.ChildPtr(index));
                        }
                    }

                    if (updateProjectionOrders) {
                        if (isYql) {
                            THashSet<TString> starNames;
                            for (const auto& order : projectionOrders) {
                                const auto& [columns, isExpression] = *order;
                                if (!isExpression) {
                                    for (const auto& column : columns) {
                                        starNames.emplace(RemoveAlias(column.LogicalName));
                                    }
                                }
                            }
                            if (auto renamed = AssignYqlSyntheticNames(data, std::move(starNames), ctx.Expr)) {
                                auto settings = ReplaceSetting(options, {}, "result", renamed, ctx.Expr);
                                output = ctx.Expr.ChangeChild(*input, 0, std::move(settings));
                                return IGraphTransformer::TStatus::Repeat;
                            }
                        }
                        TExprNode::TListType projectionOrderItems;
                        for (const auto& x : projectionOrders) {
                            if (x->second) {
                                YQL_ENSURE(x->first.Size() == 1);
                                projectionOrderItems.push_back(ctx.Expr.NewAtom(options.Pos(), x->first[0].LogicalName));
                            } else {
                                TExprNode::TListType columns;
                                for (const auto& [col, gen_col] : x->first) {
                                    columns.push_back(ctx.Expr.NewAtom(options.Pos(), col));
                                }

                                projectionOrderItems.push_back(ctx.Expr.NewList(options.Pos(), std::move(columns)));
                            }
                        }

                        auto newSettings = AddSetting(options, {}, "projection_order", ctx.Expr.NewList(options.Pos(), std::move(projectionOrderItems)), ctx.Expr);
                        output = ctx.Expr.ChangeChild(*input, 0, std::move(newSettings));
                        return IGraphTransformer::TStatus::Repeat;
                    }

                    if (pass != 5) {
                        continue;
                    }

                    if (!scanColumnsOnly) {
                        if (hasNewResult) {
                            auto resultValue = ctx.Expr.NewList(options.Pos(), std::move(newResult));
                            auto newSettings = ReplaceSetting(options, {}, "result", resultValue, ctx.Expr);
                            output = ctx.Expr.ChangeChild(*input, 0, std::move(newSettings));
                            return IGraphTransformer::TStatus::Repeat;
                        }

                        if (!hasUnknownsAllowed) {
                            hasUnknownsAllowed = (GetSetting(options, "unknowns_allowed") != nullptr);
                        }

                        TColumnOrder order;

                        for (auto& e: outputItems) {
                            if (e->GetName().empty() && !allowEmptyNames) {
                                ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(input->Pos()), "Empty column name is not allowed"));
                                return IGraphTransformer::TStatus::Error;
                            }
                            const TItemExprType* renamed = RenameOnOrder(ctx.Expr, order, e);
                            // The first empty logical name also needs a generated physical name.
                            if (isYql && renamed != e && !allowDuplicateColumns &&
                                (!e->GetName().empty() || order.IsDuplicatedIgnoreCase(""))) {
                                ctx.Expr.AddError(
                                    TIssue(ctx.Expr.GetPosition(input->Pos()),
                                    TStringBuilder() << "Unable to use duplicate column names. "
                                                        << "Collision in name: " << e->GetName()));
                                return IGraphTransformer::TStatus::Error;
                            }
                            e = renamed;
                        }

                        if (!hasUnknownsAllowed) {
                            AdjustPgUnknownType(outputItems, ctx.Expr);
                        }

                        outputRowType = ctx.Expr.MakeType<TStructExprType>(outputItems);
                        if (!outputRowType->Validate(data.Pos(), ctx.Expr)) {
                            return IGraphTransformer::TStatus::Error;
                        }

                        if (isYql) {
                            outputColumnOrder = std::move(order);
                        }

                        for (const auto& column : data.Children()) {
                            if (!ValidateAggregates(column->TailPtr(), /*allowAggregates=*/true, "SELECT", ctx.Expr)) {
                                return IGraphTransformer::TStatus::Error;
                            }
                            bool isUniversal;
                            ScanAggregations(column->TailPtr(), hasAggregations, isUniversal);
                            if (isUniversal) {
                                input->SetTypeAnn(ctx.Expr.MakeType<TUniversalExprType>());
                                return IGraphTransformer::TStatus::Ok;
                            }
                        }

                        if (groupExprs) {
                            TExprNode::TListType newResultItems;
                            bool hasChanges = false;
                            for (ui32 index = 0; index < data.ChildrenSize(); ++index) {
                                const auto& column = *data.Child(index);
                                auto ret = ReplaceGroupByExpr(column.TailPtr(), groupExprs->Tail(), groupSets->Tail(), ctx.Expr, isYql);
                                if (!ret) {
                                    return IGraphTransformer::TStatus::Error;
                                }
                                if (!ValidateGroupedColumns(*ret, ctx.Expr)) {
                                    return IGraphTransformer::TStatus::Error;
                                }

                                if (ret != column.TailPtr()) {
                                    hasChanges = true;
                                    newResultItems.push_back(ctx.Expr.ChangeChild(column, column.ChildrenSize() - 1, std::move(ret)));
                                }
                                else {
                                    newResultItems.push_back(data.ChildPtr(index));
                                }
                            }

                            if (hasChanges) {
                                auto newResult = ctx.Expr.NewList(input->Pos(), std::move(newResultItems));
                                auto newSettings = ReplaceSetting(options, {}, "result", newResult, ctx.Expr);
                                output = ctx.Expr.ChangeChild(*input, 0, std::move(newSettings));
                                return IGraphTransformer::TStatus::Repeat;
                            }
                        }
                    }
                }
                else if (isYql && optionName == "without") {
                    if (!ValidateYqlWithoutSetting(*option, ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }
                }
                else if (optionName == "from") {
                    if (pass != 0) {
                        continue;
                    }

                    if (!EnsureTuple(*option, ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }

                    auto& data = option->Tail();
                    if (!EnsureTupleMinSize(data, 1, ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }

                    for (const auto& p : data.Children()) {
                        if (!EnsureTupleMinSize(*p, 3, ctx.Expr)) {
                            return IGraphTransformer::TStatus::Error;
                        }

                        if (!isYql && !EnsureTupleMaxSize(*p, 3, ctx.Expr)) {
                            return IGraphTransformer::TStatus::Error;
                        }
                        if (isYql && !EnsureTupleMaxSize(*p, 4, ctx.Expr)) {
                            return IGraphTransformer::TStatus::Error;
                        }

                        if (!EnsureAtom(*p->Child(1), ctx.Expr)) {
                            return IGraphTransformer::TStatus::Error;
                        }

                        if (!EnsureTuple(*p->Child(2), ctx.Expr)) {
                            return IGraphTransformer::TStatus::Error;
                        }

                        for (const auto& name : p->Child(2)->Children()) {
                            if (!EnsureAtom(*name, ctx.Expr)) {
                                return IGraphTransformer::TStatus::Error;
                            }
                        }

                        TMaybe<TYqlFromSettings> yqlFromSettings;
                        if (isYql && 3 < p->ChildrenSize()) {
                            yqlFromSettings = TYqlFromSettings::Parse(p->ChildPtr(3), ctx);
                            if (!yqlFromSettings) {
                                return IGraphTransformer::TStatus::Error;
                            }
                        }

                        auto alias = TString(p->Child(1)->Content());
                        auto columnOrder = ctx.Types.LookupColumnOrder(p->Head());
                        const bool isRangeFunction = p->Head().IsCallable("PgResolvedCall");
                        const TStructExprType* inputStructType = nullptr;
                        if (isRangeFunction) {
                            if (alias.empty()) {
                                alias = TString(p->Head().Head().Content());
                            }

                            auto itemType = p->Head().GetTypeAnn();
                            if (itemType->GetKind() == ETypeAnnotationKind::List) {
                                itemType = itemType->Cast<TListExprType>()->GetItemType();
                            }

                            if (itemType->GetKind() == ETypeAnnotationKind::Struct) {
                                inputStructType = itemType->Cast<TStructExprType>();
                                if (p->Child(2)->ChildrenSize() > 0) {
                                    if (p->Child(2)->ChildrenSize() != inputStructType->GetSize()) {
                                        ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(option->Head().Pos()),
                                        TStringBuilder() << "Expected exactly " << inputStructType->GetSize() << " column names for range function, but got: " << p->Child(2)->ChildrenSize()));
                                        return IGraphTransformer::TStatus::Error;
                                    }

                                    TVector<const TItemExprType*> newItems;
                                    TColumnOrder newOrder;
                                    for (ui32 i = 0; i < inputStructType->GetSize(); ++i) {
                                        auto newName = TString(p->Child(2)->Child(i)->Content());
                                        newOrder.AddColumn(newName);
                                        newItems.push_back(ctx.Expr.MakeType<TItemExprType>(newName, inputStructType->GetItems()[i]->GetItemType()));
                                    }

                                    inputStructType = ctx.Expr.MakeType<TStructExprType>(newItems);
                                    if (!inputStructType->Validate(option->Head().Pos(), ctx.Expr)) {
                                        return IGraphTransformer::TStatus::Error;
                                    }

                                    columnOrder = newOrder;
                                }
                            } else {
                                if (p->Child(2)->ChildrenSize() > 0 && p->Child(2)->ChildrenSize() != 1) {
                                    ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(option->Head().Pos()),
                                        TStringBuilder() << "Expected exactly one column name for range function, but got: " << p->Child(2)->ChildrenSize()));
                                    return IGraphTransformer::TStatus::Error;
                                }

                                auto memberName = (p->Child(2)->ChildrenSize() == 1) ? p->Child(2)->Head().Content() : alias;
                                TVector<const TItemExprType*> items;
                                items.push_back(ctx.Expr.MakeType<TItemExprType>(memberName, itemType));
                                inputStructType = ctx.Expr.MakeType<TStructExprType>(items);
                                columnOrder = TColumnOrder();
                                columnOrder->AddColumn(TString(memberName));
                            }
                        } else {
                            if (p->Head().IsCallable({"PgSelf", "YqlSelf"})) {
                                input->SetTypeAnn(ctx.Expr.MakeType<TUnitExprType>());
                                return IGraphTransformer::TStatus::Ok;
                            }

                            if (p->Head().GetTypeAnn() && (p->Head().GetTypeAnn()->GetKind() == ETypeAnnotationKind::Universal ||
                                (isYql && data.ChildrenSize() == 1 && IsEmptyList(p->Head())))) {
                                input->SetTypeAnn(p->Head().GetTypeAnn());
                                return IGraphTransformer::TStatus::Ok;
                            }

                            if (!EnsureListType(p->Head(), ctx.Expr)) {
                                return IGraphTransformer::TStatus::Error;
                            }

                            auto inputRowType = p->Head().GetTypeAnn()->Cast<TListExprType>()->GetItemType();
                            if (inputRowType->GetKind() == ETypeAnnotationKind::UniversalStruct) {
                                input->SetTypeAnn(ctx.Expr.MakeType<TUniversalExprType>());
                                return IGraphTransformer::TStatus::Ok;
                            }

                            if (!EnsureStructType(p->Head().Pos(), *inputRowType, ctx.Expr)) {
                                return IGraphTransformer::TStatus::Error;
                            }

                            inputStructType = inputRowType->Cast<TStructExprType>();
                        }

                        if (!alias.empty()) {
                            if (!possibleAliases.insert(alias).second) {
                                ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(option->Head().Pos()),
                                    TStringBuilder() << "Duplicated alias: " << alias));
                                return IGraphTransformer::TStatus::Error;
                            }
                        }

                        if (p->Child(2)->ChildrenSize() > 0) {
                            // explicit columns
                            ui32 realColumns = 0;
                            const TInput sourceInput{.Type=inputStructType, .Order=columnOrder, .AllowSystemColumns=allowSystemColumns};
                            for (const auto& item : inputStructType->GetItems()) {
                                if (IsVisibleSqlColumn(sourceInput, item->GetName())) {
                                    ++realColumns;
                                }
                            }

                            if (realColumns != p->Child(2)->ChildrenSize()) {
                                ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(option->Head().Pos()),
                                    TStringBuilder() << "Wrong number of columns, expected: " << realColumns
                                    << ", got: " << p->Child(2)->ChildrenSize()));
                                return IGraphTransformer::TStatus::Error;
                            }

                            TVector<TString> expectedOrder(Reserve(p->Child(2)->ChildrenSize()));
                            for (const auto& child : p->Child(2)->Children()) {
                                expectedOrder.push_back(TString(child->Content()));
                            }

                            if (!columnOrder) {
                                ctx.Expr.AddError(TIssue(
                                    ctx.Expr.GetPosition(option->Head().Pos()),
                                    TStringBuilder()
                                    << "No column order at source to match pattern "
                                    << "(" << JoinSeq(", ", expectedOrder) << ")"));
                                return IGraphTransformer::TStatus::Error;
                            }

                            if (yqlFromSettings &&
                                yqlFromSettings->IsExplicitlyColumnOrdered &&
                                p->HeadPtr()->GetTypeAnn() &&
                                p->HeadPtr()->GetTypeAnn()->GetKind() != ETypeAnnotationKind::Universal)
                            {
                                if (auto actualOrder = InferYqlSimpleColumnOrder(p->HeadPtr())) {
                                    TVector<TPositionHandle> expectedPositions(Reserve(expectedOrder.size()));
                                    for (const auto& child : p->Child(2)->Children()) {
                                        expectedPositions.emplace_back(child->Pos());
                                    }

                                    auto status = ValidateYqlExplicitColumnOrders(
                                        input, output, ctx,
                                        p->Pos(), expectedPositions, expectedOrder, *actualOrder);
                                    if (status != IGraphTransformer::TStatus::Ok) {
                                        return status;
                                    }
                                }
                            }

                            TVector<const TItemExprType*> newStructItems;

                            TMaybe<TColumnOrder> newOrder;
                            if (columnOrder) {
                                newOrder.ConstructInPlace();
                            }

                            for (ui32 i = 0; i < p->Child(2)->ChildrenSize(); ++i) {
                                const TTypeAnnotationNode* type = nullptr;
                                if (columnOrder) {
                                    auto pos = inputStructType->FindItemI(columnOrder->at(i).PhysicalName, /*isVirtual=*/nullptr);
                                    YQL_ENSURE(pos);
                                    type = inputStructType->GetItems()[*pos]->GetItemType();
                                    newOrder->AddColumn(TString(p->Child(2)->Child(i)->Content()));
                                } else {
                                    type = inputStructType->GetItems()[i]->GetItemType();
                                }

                                const TStringBuf name = allowDuplicateColumns
                                    ? newOrder->at(i).PhysicalName
                                    : p->Child(2)->Child(i)->Content();
                                newStructItems.push_back(ctx.Expr.MakeType<TItemExprType>(name, type));
                            }

                            auto newStructType = ctx.Expr.MakeType<TStructExprType>(newStructItems);
                            if (!newStructType->Validate(p->Child(2)->Pos(), ctx.Expr)) {
                                return IGraphTransformer::TStatus::Error;
                            }

                            inputs.push_back(TInput{ .Alias=alias, .Type=newStructType, .Order=newOrder, .Priority=TInput::Current, .UsedExternalColumns={}, .CaseSensitive=caseSensitive, .AllowSystemColumns=allowSystemColumns });
                        }
                        else {
                            inputs.push_back(TInput{ .Alias=alias, .Type=inputStructType, .Order=columnOrder, .Priority=TInput::Current, .UsedExternalColumns={}, .CaseSensitive=caseSensitive, .AllowSystemColumns=allowSystemColumns });
                        }
                        if (isYql) {
                            if (auto status = AnnotateYqlFromFlatten(input, output, *option, *p, inputs.back(), ctx)) {
                                return *status;
                            }
                        }
                    }
                }
                else if (optionName == "where" || optionName == "having") {
                    if (optionName == "where" && pass != (HasSetting(options, "group_by_expr_before_where") ? 4U : 3U)) {
                        continue;
                    }

                    if (optionName == "having" && pass != 4) {
                        continue;
                    }

                    if (!EnsureTupleSize(*option, 2, ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }

                    const auto& data = option->Tail();
                    if (!data.IsCallable({"YqlWhere", "PgWhere"})) {
                        ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(option->Head().Pos()),
                                                    TStringBuilder() << "Expected " << sqlWhere));
                        return IGraphTransformer::TStatus::Error;
                    }

                    if (data.Child(0)->IsCallable("Void")) {
                        auto newLambda = data.ChildPtr(1);
                        if (const auto keys = GetSetting(options, "outer_using"); keys && optionName == "where") {
                            newLambda = ResolveOuterUsingKeys(std::move(newLambda), joinInputs, keys->Tail(), HasSetting(options, "join_predicate"), ctx.Expr);
                        }
                        if (!ValidateAggregates(newLambda->TailPtr(), optionName == "having", optionName, ctx.Expr)) {
                            return IGraphTransformer::TStatus::Error;
                        }
                        if (optionName == "having" && havingProjectionAliases &&
                            !ReplaceHavingProjectionRefs(newLambda, projectionOrders, result, havingProjectionAliases->Tail(), caseSensitive, ctx.Expr)) {
                            return IGraphTransformer::TStatus::Error;
                        }
                        // no effective type yet, scan lambda body
                        bool isUniversal;
                        TNodeSet sublinks;
                        ScanSublinks(newLambda->TailPtr(), sublinks, isUniversal);
                        if (isUniversal) {
                            input->SetTypeAnn(ctx.Expr.MakeType<TUniversalExprType>());
                            return IGraphTransformer::TStatus::Ok;
                        }

                        bool hasColumnRef = false;
                        THashSet<TString> refs;
                        THashMap<TString, THashSet<TString>> qualifiedRefs;
                        bool needRebuildSubLinks;
                        bool needRebuildTestExprs;

                        if (!ScanColumnsAndSubLinks(newLambda->TailPtr(),
                                                    joinInputs, joinInputs, possibleAliases, sublinks,
                                                    hasColumnRef, refs, qualifiedRefs, needRebuildSubLinks, needRebuildTestExprs,
                                                    ctx, scanColumnsOnly, ansiJoins || hasYqlUsing ? repeatedColumnsInUsing : TUsingColumns{},
                                                    optionName == "where" && HasSetting(options, "join_predicate"))) {
                            return IGraphTransformer::TStatus::Error;
                        }

                        if (!scanColumnsOnly) {
                            TVector<const TItemExprType*> items;
                            AddColumns(joinInputs, /*hasStar=*/nullptr, refs, &qualifiedRefs, items, ctx.Expr,
                                ansiJoins || hasYqlUsing ? repeatedColumnsInUsing : TUsingColumns{});
                            auto effectiveType = ctx.Expr.MakeType<TStructExprType>(items);
                            if (!effectiveType->Validate(data.Pos(), ctx.Expr)) {
                                return IGraphTransformer::TStatus::Error;
                            }

                            auto typeNode = ExpandType(data.Pos(), *effectiveType, ctx.Expr);
                            bool hasChanges = false;
                            auto newChildren = data.ChildrenList();

                            if (needRebuildSubLinks || needRebuildTestExprs) {
                                auto arguments = ctx.Expr.NewArguments(data.Pos(), {});
                                TExprNode::TPtr newRoot;
                                auto status = RebuildSubLinks(newLambda->TailPtr(), newRoot, sublinks, joinInputs, typeNode, ctx,
                                                              ansiJoins ? repeatedColumnsInUsing : TUsingColumns{}, joinUsingScopes);
                                if (status == IGraphTransformer::TStatus::Error) {
                                    return IGraphTransformer::TStatus::Error;
                                }

                                newLambda = ctx.Expr.NewLambda(data.Pos(), std::move(arguments), std::move(newRoot));
                                newChildren[1] = newLambda;
                                hasChanges = true;
                            }

                            if (!needRebuildSubLinks && newLambda->Head().ChildrenSize() == 0) {
                                auto argNode = ctx.Expr.NewArgument(data.Pos(), "row");
                                auto arguments = ctx.Expr.NewArguments(data.Pos(), { argNode });
                                TExprNode::TPtr newRoot;
                                auto status = RebuildLambdaColumns(newLambda->TailPtr(), argNode, newRoot, joinInputs, /*expandedColumns=*/nullptr, ctx, repeatedColumnsInUsing);
                                if (status == IGraphTransformer::TStatus::Error) {
                                    return IGraphTransformer::TStatus::Error;
                                }

                                newLambda = ctx.Expr.NewLambda(data.Pos(), std::move(arguments), std::move(newRoot));

                                newChildren[0] = typeNode;
                                newChildren[1] = newLambda;
                                hasChanges = true;
                            }

                            if (hasChanges) {
                                auto newWhere = ctx.Expr.NewCallable(data.Pos(), sqlWhere, std::move(newChildren));
                                auto newSettings = ReplaceSetting(options, {}, TString(optionName), newWhere, ctx.Expr);
                                output = ctx.Expr.ChangeChild(*input, 0, std::move(newSettings));
                                return IGraphTransformer::TStatus::Repeat;
                            }
                        }
                    }
                    else {
                        if (data.GetTypeAnn() && data.GetTypeAnn()->GetKind() == ETypeAnnotationKind::Null) {
                            // nothing to do
                        }
                        else if (data.GetTypeAnn() && data.GetTypeAnn()->GetKind() == ETypeAnnotationKind::Pg) {
                            auto name = data.GetTypeAnn()->Cast<TPgExprType>()->GetName();
                            if (name != "bool") {
                                ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(data.Pos()), TStringBuilder() <<
                                    "Expected bool type, but got: " << name));
                                return IGraphTransformer::TStatus::Error;
                            }
                        }
                        else if (isYql) {
                            if (data.GetTypeAnn()->HasUniversal()) {
                                input->SetTypeAnn(ctx.Expr.MakeType<TUniversalExprType>());
                                return IGraphTransformer::TStatus::Ok;
                            }

                            if (!IsBoolLike(*data.GetTypeAnn())) {
                                ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(data.Pos()), TStringBuilder() <<
                                    "Expected bool type, but got: " << *data.GetTypeAnn()));
                                return IGraphTransformer::TStatus::Error;
                            }
                        }
                        else {
                            ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(data.Pos()), TStringBuilder() <<
                                "Expected pg type, but got: " << data.GetTypeAnn()->GetKind()));
                            return IGraphTransformer::TStatus::Error;
                        }
                    }

                    if (!scanColumnsOnly && optionName == "having" && groupExprs) {
                        auto ret = ReplaceGroupByExpr(data.TailPtr(), groupExprs->Tail(), groupSets->Tail(), ctx.Expr, isYql);
                        if (!ret) {
                            return IGraphTransformer::TStatus::Error;
                        }
                        if (!ValidateGroupedColumns(*ret, ctx.Expr)) {
                            return IGraphTransformer::TStatus::Error;
                        }

                        if (ret != data.TailPtr()) {
                            auto newSettings = ReplaceSetting(options, {}, "having", ctx.Expr.ChangeChild(data, 1, std::move(ret)), ctx.Expr);
                            output = ctx.Expr.ChangeChild(*input, 0, std::move(newSettings));
                            return IGraphTransformer::TStatus::Repeat;
                        }
                    }
                }
                else if (optionName == "join_ops") {
                    if (pass != 1) {
                        continue;
                    }

                    hasJoinOps = true;
                    if (hasValues) {
                        ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(input->Pos()), "Join and values options are not compatible"));
                        return IGraphTransformer::TStatus::Error;
                    }

                    if (inputs.empty()) {
                        ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(input->Pos()), "At least one input expected"));
                        return IGraphTransformer::TStatus::Error;
                    }

                    if (!EnsureTupleSize(*option, 2, ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }

                    auto& data = option->Tail();
                    if (!EnsureTuple(data, ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }

                    ui32 totalTupleSizes = 0;
                    bool hasUsing = false;
                    for (auto child : data.Children()) {
                        if (!EnsureTuple(*child, ctx.Expr)) {
                            return IGraphTransformer::TStatus::Error;
                        }
                        for (const auto& e: child->Children()) {
                            if (!EnsureTupleMinSize(*e, 1, ctx.Expr)) {
                                return IGraphTransformer::TStatus::Error;
                            }
                            if (!EnsureAtom(e->Head(), ctx.Expr)) {
                                return IGraphTransformer::TStatus::Error;
                            }
                            totalTupleSizes += e->Head().Content() == "push";
                            hasUsing |= e->ChildrenSize() > 1 && e->Child(1)->IsAtom("using");
                        }
                    }

                    if (totalTupleSizes != inputs.size()) {
                        ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(option->Head().Pos()),
                            TStringBuilder() << "Unexpected number of joins, got: " << totalTupleSizes
                            << ", expected:" << inputs.size()));
                        return IGraphTransformer::TStatus::Error;
                    }

                    if (ansiJoins && hasUsing) {
                        joinUsingScopes = CollectJoinUsingScopes(options);
                    }
                    THashMap<const TExprNode*, TMaybe<TExprNode::TListType>> joinStars;
                    const auto projection = isYql && ansiJoins ? GetSetting(options, "result") : nullptr;
                    if (projection && projection->ChildrenSize() == 2) {
                        for (const auto& item : projection->Tail().Children()) {
                            if (item->IsCallable("YqlResultItem") && item->Tail().IsLambda()) {
                                const auto& body = item->Tail().Tail();
                                if (body.IsCallable("YqlQualifiedStar") && body.Head().IsList()) {
                                    joinStars.try_emplace(item.Get());
                                }
                            }
                        }
                    }
                    bool needRewrite = false;
                    bool needRewriteUsing = false;
                    ui32 inputIndex = 0;
                    THashSet<TString> usedInUsingBefore;
                    THashMap<const TExprNode*, TUsingColumns> predicateUsing;
                    THashMap<const TExprNode*, TExprNode::TListType> ansiUsingReferences;
                    for (ui32 joinGroupNo = 0; joinGroupNo < data.ChildrenSize(); ++joinGroupNo) {
                        // same names allowed in group, but not allowed in different since columns must not repeat
                        THashSet<TString> usedInUsingInThatGroup;
                        TVector<TJoinScope> scopes;
                        for (ui32 i = 0; i < data.Child(joinGroupNo)->ChildrenSize(); ++i) {
                            auto child = data.Child(joinGroupNo)->Child(i);
                            if (!EnsureTupleMinSize(*child, 1, ctx.Expr)) {
                                return IGraphTransformer::TStatus::Error;
                            }

                            if (!EnsureAtom(child->Head(), ctx.Expr)) {
                                return IGraphTransformer::TStatus::Error;
                            }

                            auto joinType = child->Head().Content();
                            if (joinType == "push") {
                                TJoinScope scope{.Inputs={inputIndex}, .Using={}, .Columns={}};
                                if (ansiJoins) {
                                    if (inputs[inputIndex].Order) {
                                        for (const auto& [name, generated] : *inputs[inputIndex].Order) {
                                            scope.Columns.push_back({name, MakeAliasedColumn(inputs[inputIndex].Alias, generated), {}, MakeAliasedColumn(inputs[inputIndex].Alias, generated), inputIndex});
                                        }
                                    } else {
                                        for (const auto* item : inputs[inputIndex].Type->GetItems()) {
                                            scope.Columns.push_back({TString(item->GetName()), MakeAliasedColumn(inputs[inputIndex].Alias, item->GetName()), {}, MakeAliasedColumn(inputs[inputIndex].Alias, item->GetName()), inputIndex});
                                        }
                                    }
                                }
                                scopes.push_back(std::move(scope));
                                joinInputs.push_back(inputs[inputIndex++]);
                                continue;
                            }

                            if (scopes.size() < 2) {
                                ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(child->Pos()), "JOIN requires two inputs"));
                                return IGraphTransformer::TStatus::Error;
                            }
                            auto rightScope = std::move(scopes.back());
                            scopes.pop_back();
                            auto leftScope = std::move(scopes.back());
                            scopes.pop_back();

                            if (ansiJoins) {
                                auto& usingColumns = predicateUsing[child];
                                usingColumns = leftScope.Using;
                                for (const auto& [key, column] : rightScope.Using) {
                                    if (!usingColumns.emplace(key, column).second) {
                                        usingColumns.emplace(column.PhysicalName, column);
                                    }
                                }
                            }
                            TVector<TJoinScope::TColumn> mergedColumns;
                            THashSet<TString> consumedLeftInputs;
                            THashSet<TString> consumedRightInputs;
                            THashSet<TString> consumedLeftUsing;
                            THashSet<TString> consumedRightUsing;

                            if (joinType != "cross" && joinType != "inner" && joinType != "left"
                                && joinType != "right" && joinType != "full") {
                                ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(option->Head().Pos()),
                                    TStringBuilder() << "Unsupported join type: " << joinType));
                                return IGraphTransformer::TStatus::Error;
                            }

                            if (joinType == "cross") {
                                if (!EnsureTupleSize(*child, 1, ctx.Expr)) {
                                    return IGraphTransformer::TStatus::Error;
                                }
                            }
                            else {
                                if (!EnsureTupleMinSize(*child, 2, ctx.Expr)) {
                                    return IGraphTransformer::TStatus::Error;
                                }

                                bool leftSideIsOptional = (joinType == "right" || joinType == "full");
                                bool rightSideIsOptional = (joinType == "left" || joinType == "full");
                                if (leftSideIsOptional) {
                                    if (ansiJoins || hasYqlUsing) {
                                        MakeJoinSideOptional(leftScope, joinInputs, ctx.Expr);
                                    } else {
                                        for (ui32 index = 0; index + 1 < inputIndex; ++index) {
                                            MakeOptionalColumns(joinInputs[index].Type, ctx.Expr);
                                        }
                                    }
                                }

                                if (rightSideIsOptional) {
                                    if (ansiJoins || hasYqlUsing) {
                                        MakeJoinSideOptional(rightScope, joinInputs, ctx.Expr);
                                    } else {
                                        MakeOptionalColumns(joinInputs.back().Type, ctx.Expr);
                                    }
                                }
                                if (child->Child(1)->Content() == "using") {
                                    if (!EnsureTupleMinSize(*child, 3, ctx.Expr)) {
                                        return IGraphTransformer::TStatus::Error;
                                    }
                                    isUsing = true;
                                    hasYqlUsing = explicitYqlUsing;
                                    auto columnNames = child->Child(2);
                                    if (AnyOf(columnNames->Children(), [](const auto& name) { return name->IsCallable("EvaluateAtom"); })) {
                                        input->SetTypeAnn(ctx.Expr.MakeType<TUniversalExprType>());
                                        return IGraphTransformer::TStatus::Ok;
                                    }
                                    if (!EnsureTupleOfAtoms(*columnNames, ctx.Expr)) {
                                        return IGraphTransformer::TStatus::Error;
                                    }
                                    needRewriteUsing = needRewriteUsing || child->ChildrenSize() == 3;
                                    for (ui32 columnIndex = 0; columnIndex < columnNames->ChildrenSize(); ++columnIndex) {
                                        auto lcase = NormalizeColumnName(columnNames->Child(columnIndex)->Content(), explicitYqlUsing);
                                        if (usedInUsingBefore.contains(lcase)) {
                                            ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(child->Pos()), TStringBuilder() << "Duplicated column in USING clause: " << columnNames->Child(columnIndex)->Content()));
                                            return IGraphTransformer::TStatus::Error;
                                        }
                                        usedInUsingInThatGroup.emplace(lcase);
                                        TString valueIdentity;
                                        if (ansiJoins) {
                                            const auto* leftOutput = FindJoinOutputColumn(leftScope, lcase);
                                            const auto* rightOutput = FindJoinOutputColumn(rightScope, lcase);
                                            if (!leftOutput || !rightOutput) {
                                                ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(child->Pos()), TStringBuilder() << "Can't find column: " << columnNames->Child(columnIndex)->Content()));
                                                return IGraphTransformer::TStatus::Error;
                                            }
                                            ConsumeJoinColumn(leftScope, *leftOutput, consumedLeftInputs, consumedLeftUsing);
                                            ConsumeJoinColumn(rightScope, *rightOutput, consumedRightInputs, consumedRightUsing);
                                            valueIdentity = joinType == "right"
                                                ? JoinColumnValueIdentity(rightScope, *rightOutput)
                                                : JoinColumnValueIdentity(leftScope, *leftOutput);
                                            if (child->ChildrenSize() == 3) {
                                                const auto makeReference = [&](const TJoinScope& scope, const TJoinScope::TColumn& output) -> TExprNode::TPtr {
                                                    if (output.InputColumn.empty()) {
                                                        return ctx.Expr.NewList(child->Pos(), {ctx.Expr.NewAtom(child->Pos(), scope.Using.at(output.UsingKey).PhysicalName)});
                                                    }
                                                    return ctx.Expr.NewAtom(child->Pos(), output.AliasedPhysicalName);
                                                };
                                                ansiUsingReferences[child].push_back(ctx.Expr.NewList(child->Pos(), {
                                                    makeReference(leftScope, *leftOutput),
                                                    makeReference(rightScope, *rightOutput),
                                                }));
                                            }
                                        }
                                        TUsingColumn column{.Name=TString(columnNames->Child(columnIndex)->Content())};
                                        if ((ansiJoins || explicitYqlUsing) && child->ChildrenSize() > 3) {
                                            column = MergeUsingColumn(*child->Child(3)->Child(columnIndex), joinType, leftScope, rightScope, joinInputs, ctx,
                                                explicitYqlUsing);
                                            if (!column.Type) {
                                                return IGraphTransformer::TStatus::Error;
                                            }
                                        }
                                        if (explicitYqlUsing) {
                                            // Keep the USING spelling even when lookup resolves a differently cased input.
                                            column.Name = columnNames->Child(columnIndex)->Content();
                                        }
                                        column.PhysicalName = isYql
                                            ? child->ChildrenSize() > 4
                                                ? TString(child->Child(4)->Child(columnIndex)->Content())
                                                : TString(TStringBuilder() << "_yql_using_" << joinGroupNo << "_" << i << "_" << columnIndex)
                                            : column.Name;
                                        column.Order = ansiJoins ? columnIndex : Max<size_t>();
                                        if (ansiJoins) {
                                            column.ValueIdentity = joinType == "full" ? column.PhysicalName : std::move(valueIdentity);
                                        }
                                        if (!ansiJoins) {
                                            repeatedColumnsInUsing[lcase] = column;
                                        }
                                        const auto usingKey = ansiJoins ? column.PhysicalName : lcase;
                                        leftScope.Using[usingKey] = column;
                                        mergedColumns.push_back({column.Name, {}, usingKey, {}});
                                    }
                                } else {
                                    const auto quals = child->ChildPtr(1);
                                    if (!quals->IsCallable({"YqlWhere", "PgWhere"})) {
                                        ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(quals->Pos()),
                                                                    TStringBuilder() << "Expected " << sqlWhere));
                                        return IGraphTransformer::TStatus::Error;
                                    }

                                    needRewrite = needRewrite || quals->Child(0)->IsCallable("Void");

                                    if (3 <= child->ChildrenSize()) {
                                        YQL_ENSURE(child->ChildrenSize() <= 3);
                                        YQL_ENSURE(isYql);

                                        auto implicitUsing = child->Child(2);
                                        if (!EnsureTuple(*implicitUsing, ctx.Expr)) {
                                            return IGraphTransformer::TStatus::Error;
                                        }

                                        for (const auto& entry : implicitUsing->Children()) {
                                            if (!EnsureTupleSize(*entry, 2, ctx.Expr)) {
                                                return IGraphTransformer::TStatus::Error;
                                            }
                                            if (!EnsureTupleOfAtoms(*entry, ctx.Expr)) {
                                                return IGraphTransformer::TStatus::Error;
                                            }

                                            TStringBuf name = RemoveAlias(entry->Child(0)->Content());
                                            if (usedInUsingBefore.contains(name)) {
                                                ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(child->Pos()),
                                                    TStringBuilder() << "Duplicated column in USING clause: " << name));
                                                return IGraphTransformer::TStatus::Error;
                                            }

                                            isUsing = true;
                                            usedInUsingInThatGroup.emplace(name);
                                            auto& column = repeatedColumnsInUsing.try_emplace(name, TUsingColumn{.Name=TString(name), .PhysicalName=TString(name)}).first->second;
                                            for (const auto& reference : entry->Children()) {
                                                TString alias;
                                                const auto columnName = RemoveAlias(reference->Content(), alias);
                                                // Join inference has already resolved the physical member spelling.
                                                column.InputColumns.insert(MakeAliasedColumn(alias, columnName));
                                            }
                                        }
                                    }
                                }
                            }
                            if (ansiJoins) {
                                for (const auto& key : consumedLeftUsing) {
                                    if (!AnyOf(mergedColumns, [&](const auto& merged) { return merged.UsingKey == key; })) {
                                        leftScope.Using.erase(key);
                                    }
                                }
                            }
                            leftScope.Inputs.insert(leftScope.Inputs.end(), rightScope.Inputs.begin(), rightScope.Inputs.end());
                            for (const auto& [key, column] : rightScope.Using) {
                                if (ansiJoins && consumedRightUsing.contains(key)) {
                                    continue;
                                }
                                if (!leftScope.Using.emplace(key, column).second && ansiJoins) {
                                    YQL_ENSURE(!column.PhysicalName.empty());
                                    YQL_ENSURE(leftScope.Using.emplace(column.PhysicalName, column).second);
                                    for (auto& rightColumn : rightScope.Columns) {
                                        if (rightColumn.UsingKey == key) {
                                            rightColumn.UsingKey = column.PhysicalName;
                                        }
                                    }
                                }
                            }
                            if (ansiJoins) {
                                THashSet<TString> mergedNames;
                                for (const auto& column : mergedColumns) {
                                    mergedNames.insert(NormalizeColumnName(column.Name, /*caseSensitive=*/false));
                                }
                                for (const auto* columns : {&leftScope.Columns, &rightScope.Columns}) {
                                    const auto& consumedInputs = columns == &leftScope.Columns ? consumedLeftInputs : consumedRightInputs;
                                    const auto& consumedUsing = columns == &leftScope.Columns ? consumedLeftUsing : consumedRightUsing;
                                    for (const auto& column : *columns) {
                                        const auto key = NormalizeColumnName(column.Name, /*caseSensitive=*/false);
                                        if (mergedNames.contains(key) &&
                                            (column.InputColumn.empty()
                                                ? consumedUsing.contains(column.UsingKey)
                                                : consumedInputs.contains(column.AliasedPhysicalName))) {
                                            continue;
                                        }
                                        mergedColumns.push_back(column);
                                    }
                                }
                                leftScope.Columns = std::move(mergedColumns);
                                for (size_t index = 0; index < leftScope.Columns.size(); ++index) {
                                    const auto& column = leftScope.Columns[index];
                                    if (column.InputColumn.empty()) {
                                        leftScope.Using.at(column.UsingKey).Order = index;
                                    }
                                }
                            }
                            // A later USING may replace the merged key seen by a semi/anti ON predicate.
                            if (auto* keys = joinUsingScopes.FindPtr(TJoinInputRange{leftScope.Inputs.front(), inputIndex})) {
                                *keys = leftScope.Using;
                            }
                            if (!needRewriteUsing) {
                                for (auto& [item, expansion] : joinStars) {
                                    const auto aliases = item->Tail().Tail().Head().Children();
                                    if (aliases.size() == leftScope.Inputs.size() &&
                                        Equal(aliases.begin(), aliases.end(), leftScope.Inputs.begin(),
                                              [&](const auto& alias, ui32 index) { return alias->Content() == inputs[index].Alias; })) {
                                        expansion = ExpandJoinStar(leftScope, inputs, item->Pos(), ctx.Expr);
                                    }
                                }
                            }
                            scopes.push_back(std::move(leftScope));
                        }
                        if (scopes.size() != 1) {
                            ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(option->Pos()), "JOIN must produce one result per group"));
                            return IGraphTransformer::TStatus::Error;
                        }
                        for (const auto& [key, column] : scopes.back().Using) {
                            repeatedColumnsInUsing[key] = column;
                        }
                        for (const auto& e: usedInUsingInThatGroup) {
                            usedInUsingBefore.emplace(e);
                        }
                    }

                    if (needRewrite || needRewriteUsing) {
                        TExprNode::TListType newJoinGroups;
                        inputIndex = 0;
                        for (ui32 joinGroupNo = 0; joinGroupNo < data.ChildrenSize(); ++joinGroupNo) {
                            TExprNode::TListType newGroupItems;
                            TInputs groupInputs;
                            THashSet<TString> usedInUsingBefore;
                            THashSet<TString> groupPossibleAliases;
                            TVector<TVector<ui32>> indexes;
                            TVector<THashMap<TString, TString>> usingNames;

                            for (ui32 i = 0; i < data.Child(joinGroupNo)->ChildrenSize(); ++i) {

                                auto child = data.Child(joinGroupNo)->Child(i);
                                auto joinType = child->Head().Content();
                                if (joinType == "push") {
                                    indexes.push_back(TVector{(ui32)groupInputs.size()});
                                    usingNames.emplace_back();
                                    groupInputs.push_back(inputs[inputIndex]);
                                    auto alias = inputs[inputIndex].Alias;
                                    if (!alias.empty()) {
                                        groupPossibleAliases.insert(alias);
                                    }
                                    ++inputIndex;
                                    newGroupItems.push_back(data.Child(joinGroupNo)->ChildPtr(i));
                                    continue;
                                }

                                auto rightSide = indexes.back();
                                indexes.pop_back();
                                auto leftSide = indexes.back();
                                indexes.pop_back();
                                auto newVal = leftSide;
                                for (auto& e: rightSide) {
                                    newVal.push_back(e);
                                }

                                auto rightSideUsing = usingNames.back();
                                usingNames.pop_back();
                                auto leftSideUsing = usingNames.back();
                                usingNames.pop_back();

                                indexes.emplace_back(std::move(newVal));

                                auto sideUsing = leftSideUsing;
                                for (auto& e: rightSideUsing) {
                                    sideUsing[e.first] = e.second;
                                }

                                usingNames.emplace_back(std::move(sideUsing));

                                if (joinType == "cross") {
                                    newGroupItems.push_back(data.Child(joinGroupNo)->ChildPtr(i));
                                } else if (needRewrite && child->ChildrenSize() > 1 && child->Child(1)->Content() != "using") {
                                    const auto& quals = child->Tail();

                                    const auto& expr = quals.Child(1)->TailPtr();
                                    if (auto sublink = FindNode(expr, [&](const auto& x) { return x->IsCallable(sqlSubLink); })) {
                                        ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(sublink->Pos()), TStringBuilder()
                                            << "Subqueries are not supported in JOIN ON predicate yet"));
                                        return IGraphTransformer::TStatus::Error;
                                    }

                                    TInputs predicateInputs;
                                    THashSet<TString> predicateAliases;
                                    if (ansiJoins) {
                                        for (ui32 index : indexes.back()) {
                                            predicateInputs.push_back(groupInputs[index]);
                                            if (!groupInputs[index].Alias.empty()) {
                                                predicateAliases.insert(groupInputs[index].Alias);
                                            }
                                        }
                                    }
                                    auto& effectiveInputs = ansiJoins ? predicateInputs : groupInputs;
                                    const auto& effectiveAliases = ansiJoins ? predicateAliases : groupPossibleAliases;
                                    const auto& usingColumns = predicateUsing[child];
                                    bool hasColumnRef = false;
                                    THashSet<TString> refs;
                                    THashMap<TString, THashSet<TString>> qualifiedRefs;
                                    if (!ScanColumns(expr, effectiveInputs, effectiveAliases, /*hasStar=*/nullptr, hasColumnRef,
                                        refs, &qualifiedRefs, ctx, scanColumnsOnly, /*hasEmitPgStar=*/false, usingColumns)) {
                                        return IGraphTransformer::TStatus::Error;
                                    }

                                    TVector<std::pair<TString, TString>> implicitUsing;

                                    if (isYql) {
                                        TVector<std::pair<TString, TString>> implicitUsingAll;
                                        if (auto status = InferYqlImplicitUsingJoinColumns(
                                            child->Tail().Child(1)->TailPtr(),
                                            groupInputs, leftSide, rightSide,
                                            implicitUsingAll, ctx);
                                            status != IGraphTransformer::TStatus::Ok)
                                        {
                                            return status;
                                        }

                                        for (auto& [lhs, rhs] : implicitUsingAll) {
                                            auto lhsName = RemoveAlias(lhs);
                                            usingNames.back()[lhsName] = lhsName;
                                            implicitUsing.emplace_back(std::move(lhs), std::move(rhs));
                                        }
                                    }

                                    if (!scanColumnsOnly) {
                                        TVector<const TItemExprType*> items;
                                        AddColumns(effectiveInputs, /*hasStar=*/nullptr, refs, &qualifiedRefs, items, ctx.Expr, usingColumns);
                                        auto effectiveType = ctx.Expr.MakeType<TStructExprType>(items);
                                        if (!effectiveType->Validate(quals.Pos(), ctx.Expr)) {
                                            return IGraphTransformer::TStatus::Error;
                                        }

                                        auto typeNode = ExpandType(quals.Pos(), *effectiveType, ctx.Expr);

                                        auto argNode = ctx.Expr.NewArgument(quals.Pos(), "row");
                                        auto arguments = ctx.Expr.NewArguments(quals.Pos(), { argNode });
                                        TExprNode::TPtr newRoot;
                                        auto status = RebuildLambdaColumns(quals.Child(1)->TailPtr(), argNode, newRoot, effectiveInputs, /*expandedColumns=*/nullptr, ctx, usingColumns);
                                        if (status == IGraphTransformer::TStatus::Error) {
                                            return IGraphTransformer::TStatus::Error;
                                        }

                                        auto newLambda = ctx.Expr.NewLambda(quals.Pos(), std::move(arguments), std::move(newRoot));

                                        auto newChildren = quals.ChildrenList();
                                        newChildren[0] = typeNode;
                                        newChildren[1] = newLambda;
                                        auto newWhere = ctx.Expr.NewCallable(quals.Pos(), sqlWhere, std::move(newChildren));

                                        TExprNode::TListType newGroupItem = child->ChildrenList();
                                        newGroupItem[1] = std::move(newWhere);

                                        if (!implicitUsing.empty()) {
                                            TExprNode::TListType entries;
                                            entries.reserve(implicitUsing.size());
                                            for (auto [lhs, rhs] : implicitUsing) {
                                                entries.push_back(ctx.Expr.NewList(child->Pos(), {
                                                    ctx.Expr.NewAtom(child->Pos(), lhs),
                                                    ctx.Expr.NewAtom(child->Pos(), rhs),
                                                }));
                                            }

                                            if (newGroupItem.size() == 2) {
                                                newGroupItem.emplace_back();
                                            }

                                            newGroupItem[2] = ctx.Expr.NewList(child->Pos(), std::move(entries));
                                        }

                                        newGroupItems.push_back(ctx.Expr.NewList(child->Pos(), std::move(newGroupItem)));
                                    } else if (needRewriteUsing) {
                                        newGroupItems.push_back(data.Child(joinGroupNo)->ChildPtr(i));
                                    }
                                } else if (needRewriteUsing) {
                                    auto join = data.Child(joinGroupNo)->ChildPtr(i);
                                    auto inp = join->Child(2);
                                    TExprNode::TListType nodes;
                                    TExprNode::TListType usingColumnNames;
                                    TExprNode::TListType usingPhysicalNames;
                                    THashSet<TStringBuf> uniqueYqlKeys;
                                    for (ui32 colIdx = 0; colIdx < inp->ChildrenSize(); ++colIdx) {
                                        auto name = inp->Child(colIdx)->Content();
                                        if (explicitYqlUsing && !uniqueYqlKeys.insert(name).second) {
                                            continue;
                                        }
                                        TExprNode::TListType lrNames(2);
                                        auto lcase = NormalizeColumnName(name, explicitYqlUsing);

                                        if (ansiJoins) {
                                            lrNames = join->ChildrenSize() > 3
                                                ? join->Child(3)->Child(colIdx)->ChildrenList()
                                                : ansiUsingReferences.at(join.Get())[colIdx]->ChildrenList();
                                        } else {
                                            lrNames[0] = ResolveUsingReference(name, leftSide, leftSideUsing, groupInputs, explicitYqlUsing, "left", child->Pos(), ctx);
                                            if (lrNames[0]) {
                                                lrNames[1] = ResolveUsingReference(name, rightSide, rightSideUsing, groupInputs, explicitYqlUsing, "right", child->Pos(), ctx);
                                            }
                                            if (!lrNames[0] || !lrNames[1]) {
                                                return IGraphTransformer::TStatus::Error;
                                            }
                                        }

                                        const TString physicalName = isYql
                                            ? TString(TStringBuilder() << "_yql_using_" << joinGroupNo << "_" << i << "_" << colIdx)
                                            : TString(name);
                                        usingNames.back()[lcase] = physicalName;
                                        usingColumnNames.push_back(inp->ChildPtr(colIdx));
                                        if (isYql) {
                                            usingPhysicalNames.push_back(ctx.Expr.NewAtom(inp->Pos(), physicalName));
                                        }
                                        nodes.push_back(ctx.Expr.NewList(inp->Pos(), std::move(lrNames)));
                                    }
                                    TExprNode::TListType newJoin(isYql ? 5 : 4);
                                    newJoin[0] = join->Child(0);
                                    newJoin[1] = join->Child(1);
                                    newJoin[2] = ctx.Expr.NewList(inp->Pos(), std::move(usingColumnNames));
                                    newJoin[3] = ctx.Expr.NewList(inp->Pos(), std::move(nodes));
                                    if (isYql) {
                                        newJoin[4] = ctx.Expr.NewList(inp->Pos(), std::move(usingPhysicalNames));
                                    }
                                    newGroupItems.push_back(ctx.Expr.NewList(data.Pos(), std::move(newJoin)));
                                } else {
                                    newGroupItems.push_back(data.Child(joinGroupNo)->ChildPtr(i));
                                }

                                // after left,right,full join type of inputs in current group may be changed for next predicates
                                bool leftSideIsOptional = (joinType == "right" || joinType == "full");
                                bool rightSideIsOptional = (joinType == "left" || joinType == "full");
                                if (leftSideIsOptional) {
                                    if (ansiJoins) {
                                        for (ui32 index : leftSide) {
                                            MakeOptionalColumns(groupInputs[index].Type, ctx.Expr);
                                        }
                                    } else {
                                        for (ui32 index = 0; index + 1 < groupInputs.size(); ++index) {
                                            MakeOptionalColumns(groupInputs[index].Type, ctx.Expr);
                                        }
                                    }
                                }

                                if (rightSideIsOptional) {
                                    if (ansiJoins) {
                                        for (ui32 index : rightSide) {
                                            MakeOptionalColumns(groupInputs[index].Type, ctx.Expr);
                                        }
                                    } else {
                                        MakeOptionalColumns(groupInputs.back().Type, ctx.Expr);
                                    }
                                }
                            }

                            auto newGroup = ctx.Expr.NewList(option->Pos(), std::move(newGroupItems));
                            newJoinGroups.push_back(newGroup);
                        }

                        if (!scanColumnsOnly || needRewriteUsing) {
                            auto newJoinGroupsNode = ctx.Expr.NewList(option->Pos(), std::move(newJoinGroups));
                            auto newSettings = ReplaceSetting(options, {}, TString(optionName), newJoinGroupsNode, ctx.Expr);
                            output = ctx.Expr.ChangeChild(*input, 0, std::move(newSettings));
                            return IGraphTransformer::TStatus::Repeat;
                        }
                    }
                    if (!joinStars.empty()) {
                        TExprNode::TListType items;
                        for (const auto& item : projection->Tail().Children()) {
                            if (const auto it = joinStars.find(item.Get()); it != joinStars.end()) {
                                const auto& expanded = it->second;
                                if (!expanded) {
                                    ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(item->Pos()), "Unknown join inputs for star"));
                                    return IGraphTransformer::TStatus::Error;
                                }
                                items.insert(items.end(), expanded->begin(), expanded->end());
                            } else {
                                items.push_back(item);
                            }
                        }
                        auto settings = ReplaceSetting(options, {}, "result", ctx.Expr.NewList(option->Pos(), std::move(items)), ctx.Expr);
                        output = ctx.Expr.ChangeChild(*input, 0, std::move(settings));
                        return IGraphTransformer::TStatus::Repeat;
                    }
                }
                else if (optionName == "group_by") {
                    if (pass != 3) {
                        continue;
                    }

                    if (!EnsureTupleSize(*option, 2, ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }

                    auto& data = option->Tail();
                    if (!EnsureTuple(data, ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }

                    TExprNode::TListType newGroups;
                    bool hasNewGroups = false;
                    bool isUniversal;
                    if (!ValidateGroups(
                        joinInputs,
                        possibleAliases,
                        data,
                        ctx,
                        newGroups,
                        hasNewGroups,
                        scanColumnsOnly,
                        /*allowAggregates=*/false,
                        /*groupExprs=*/nullptr,
                        /*groupSets=*/nullptr,
                        "GROUP BY",
                        &projectionOrders,
                        GetSetting(options, "result"),
                        result,
                        isYql,
                        repeatedColumnsInUsing,
                        isUniversal,
                        groupByProjectionAliases ? &groupByProjectionAliases->Tail() : nullptr))
                    {
                        return IGraphTransformer::TStatus::Error;
                    }

                    if (isUniversal) {
                        input->SetTypeAnn(ctx.Expr.MakeType<TUniversalExprType>());
                        return IGraphTransformer::TStatus::Ok;
                    }

                    if (!scanColumnsOnly && hasNewGroups) {
                        auto resultValue = ctx.Expr.NewList(options.Pos(), std::move(newGroups));
                        auto newSettings = ReplaceSetting(options, {}, "group_by", resultValue, ctx.Expr);
                        output = ctx.Expr.ChangeChild(*input, 0, std::move(newSettings));
                        return IGraphTransformer::TStatus::Repeat;
                    }

                    if (!scanColumnsOnly) {
                        TExprNode::TPtr groupSets;
                        TExprNode::TPtr groupExprs;
                        THashMap<TString, ui32> aliasIndices;
                        TVector<const TExprNode*> keyRoots;
                        if (!BuildGroupingSets(data, groupSets, groupExprs, aliasIndices, keyRoots, ctx.Expr)) {
                            return IGraphTransformer::TStatus::Error;
                        }

                        auto newSettings = RemoveSetting(options, "group_by", ctx.Expr);
                        newSettings = AddSetting(*newSettings, {}, "group_sets", groupSets, ctx.Expr);
                        newSettings = AddSetting(*newSettings, {}, "group_exprs", groupExprs, ctx.Expr);
                        if (!AnnotateYqlGroupAliasRefs(newSettings, *groupSets, aliasIndices, keyRoots, ctx.Expr)) {
                            return IGraphTransformer::TStatus::Error;
                        }

                        output = ctx.Expr.ChangeChild(*input, 0, std::move(newSettings));
                        return IGraphTransformer::TStatus::Repeat;
                    }
                }
                else if (optionName == "group_exprs") {
                    if (pass != 3) {
                        continue;
                    }

                    groupExprs = option;
                    if (!EnsureTupleSize(*option, 2, ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }

                    auto& data = option->Tail();
                    if (!EnsureTuple(data, ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }

                    for (const auto& child : data.Children()) {
                        if (!child->IsCallable(sqlGroup)) {
                            ctx.Expr.AddError(TIssue(
                                ctx.Expr.GetPosition(child->Pos()),
                                TStringBuilder() << "Expected " << sqlGroup));
                            return IGraphTransformer::TStatus::Error;
                        }

                        if (child->Child(1)->Tail().IsCallable(sqlGroupingSet)) {
                            ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(child->Pos()), "Grouping sets aren't expanded"));
                            return IGraphTransformer::TStatus::Error;
                        }
                    }
                }
                else if (optionName == "group_sets") {
                    if (pass != 3) {
                        continue;
                    }

                    groupSets = option;
                    if (!EnsureTupleSize(*option, 2, ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }

                    auto& data = option->Tail();
                    if (!EnsureTuple(data, ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }

                    for (const auto& child : data.Children()) {
                        // child - one GROUP BY item - list of lists
                        if (!EnsureTuple(*child, ctx.Expr)) {
                            return IGraphTransformer::TStatus::Error;
                        }

                        for (const auto& child2 : child->Children()) {
                            if (!EnsureTuple(*child2, ctx.Expr)) {
                                return IGraphTransformer::TStatus::Error;
                            }

                            for (const auto& atom : child2->Children()) {
                                if (!EnsureAtom(*atom, ctx.Expr)) {
                                    return IGraphTransformer::TStatus::Error;
                                }
                            }
                        }
                    }
                }
                else if (optionName == "window") {
                    if (pass != 4) {
                        continue;
                    }

                    if (!EnsureTupleSize(*option, 2, ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }

                    auto& data = option->Tail();
                    if (!EnsureTupleMinSize(data, 1, ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }

                    THashSet<TStringBuf> windowNames;
                    TExprNode::TListType newWindow;
                    bool hasChanges = false;
                    for (ui32 i = 0; i < data.ChildrenSize(); ++i) {
                        auto x = data.ChildPtr(i);
                        if (!x->IsCallable({"PgWindow", "YqlWindow"})) {
                            ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(x->Pos()), "Expected PgWindow"));
                            return IGraphTransformer::TStatus::Error;
                        }

                        if (x->Head().Content() && !windowNames.insert(x->Head().Content()).second) {
                            ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(x->Pos()),
                                TStringBuilder() << "Duplicated window name: " << x->Head().Content()));
                            return IGraphTransformer::TStatus::Error;
                        }

                        auto partitions = x->Child(2);
                        auto sort = x->Child(3);

                        auto newChildren = x->ChildrenList();
                        TExprNode::TListType newGroups;
                        bool hasNewGroups = false;
                        bool isUniversal;
                        if (!ValidateGroups(
                            joinInputs,
                            possibleAliases,
                            *partitions,
                            ctx,
                            newGroups,
                            hasNewGroups,
                            scanColumnsOnly,
                            /*allowAggregates=*/true,
                            groupExprs,
                            groupSets,
                            /*scope=*/"",
                            /*projectionOrders=*/nullptr,
                            /*projection=*/nullptr,
                            /*result=*/nullptr,
                            isYql,
                            repeatedColumnsInUsing,
                            isUniversal))
                        {
                            return IGraphTransformer::TStatus::Error;
                        }

                        if (isUniversal) {
                            input->SetTypeAnn(ctx.Expr.MakeType<TUniversalExprType>());
                            return IGraphTransformer::TStatus::Ok;
                        }

                        newChildren[2] = ctx.Expr.NewList(x->Pos(), std::move(newGroups));

                        bool hasNewSort = false;
                        TExprNode::TListType newSorts;
                        if (!ValidateSort(
                            joinInputs,
                            joinInputs,
                            possibleAliases,
                            *sort,
                            ctx,
                            hasNewSort,
                            newSorts,
                            scanColumnsOnly,
                            groupExprs,
                            groupSets,
                            /*scope=*/"",
                            /*projectionOrders=*/nullptr,
                            /*projection=*/nullptr,
                            isYql,
                            repeatedColumnsInUsing,
                            isUniversal,
                            hasYqlUsing))
                        {
                            return IGraphTransformer::TStatus::Error;
                        }

                        if (isUniversal) {
                            input->SetTypeAnn(ctx.Expr.MakeType<TUniversalExprType>());
                            return IGraphTransformer::TStatus::Ok;
                        }

                        if (hasNewSort) {
                            newChildren[3] = ctx.Expr.NewList(x->Pos(), std::move(newSorts));
                        }

                        if (hasNewGroups || hasNewSort) {
                            hasChanges = true;
                            newWindow.push_back(ctx.Expr.ChangeChildren(*x, std::move(newChildren)));
                        } else {
                            newWindow.push_back(x);
                        }
                    }

                    if (!scanColumnsOnly && hasChanges) {
                        auto windowValue = ctx.Expr.NewList(options.Pos(), std::move(newWindow));
                        auto newSettings = ReplaceSetting(options, {}, "window", windowValue, ctx.Expr);
                        output = ctx.Expr.ChangeChild(*input, 0, std::move(newSettings));
                        return IGraphTransformer::TStatus::Repeat;
                    }
                }
                else if (optionName == "distinct_all") {
                    hasDistinctAll = true;
                    if (pass != 6) {
                        continue;
                    }

                    if (!EnsureTupleSize(*option, 1, ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }
                }
                else if (optionName == "distinct_on") {
                    hasDistinctOn = true;
                    if (pass != 6) {
                        continue;
                    }

                    if (scanColumnsOnly) {
                        continue;
                    }

                    if (!EnsureTupleSize(*option, 2, ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }

                    auto& data = option->Tail();
                    if (!EnsureTuple(data, ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }

                    bool hasNewGroups = false;
                    bool isUniversal;
                    TExprNode::TListType newGroups;
                    TInputs projectionInputs;
                    projectionInputs.push_back(TInput{ .Alias="", .Type=outputRowType, .Order=outputColumnOrder, .Priority=TInput::Projection, .UsedExternalColumns={}, .CaseSensitive=caseSensitive, .AllowSystemColumns=allowSystemColumns });
                    if (!ValidateGroups(
                        projectionInputs,
                        /*possibleAliases=*/{},
                        data,
                        ctx,
                        newGroups,
                        hasNewGroups,
                        scanColumnsOnly,
                        /*allowAggregates=*/false,
                        /*groupExprs=*/nullptr,
                        /*groupSets=*/nullptr,
                        "DISTINCT ON",
                        &projectionOrders,
                        GetSetting(options, "result"),
                        /*result=*/nullptr,
                        isYql,
                        repeatedColumnsInUsing,
                        isUniversal))
                    {
                        return IGraphTransformer::TStatus::Error;
                    }

                    if (isUniversal) {
                        input->SetTypeAnn(ctx.Expr.MakeType<TUniversalExprType>());
                        return IGraphTransformer::TStatus::Ok;
                    }

                    if (hasNewGroups) {
                        auto resultValue = ctx.Expr.NewList(options.Pos(), std::move(newGroups));
                        auto newSettings = ReplaceSetting(options, {}, "distinct_on", resultValue, ctx.Expr);
                        output = ctx.Expr.ChangeChild(*input, 0, std::move(newSettings));
                        return IGraphTransformer::TStatus::Repeat;
                    }
                }
                else if (optionName == "sort") {
                    if (pass != 7) {
                        continue;
                    }

                    if ((hasDistinctAll || hasDistinctOn) && scanColumnsOnly) {
                        // for SELECT DISTINCT, ORDER BY expressions must appear in select list
                        continue;
                    }

                    if (!EnsureTupleSize(*option, 2, ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }

                    auto& data = option->Tail();
                    if (!EnsureTuple(data, ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }

                    TInputs projectionInputs = joinInputs;
                    // all row columns are visible too, but projection's columns have more priority
                    if (!scanColumnsOnly) {
                        projectionInputs.push_back(TInput{ .Alias="", .Type=outputRowType, .Order=outputColumnOrder, .Priority=TInput::Projection, .UsedExternalColumns={}, .CaseSensitive=caseSensitive });
                    }

                    bool hasNewSort = false;
                    bool isUniversal;
                    TExprNode::TListType newSortTupleItems;
                    // no effective types yet, scan lambda bodies
                    if (!ValidateSort(
                        projectionInputs,
                        joinInputs,
                        possibleAliases,
                        data,
                        ctx,
                        hasNewSort,
                        newSortTupleItems,
                        scanColumnsOnly,
                        groupExprs,
                        groupSets,
                        "ORDER BY",
                        &projectionOrders,
                        GetSetting(options, "result"),
                        isYql,
                        repeatedColumnsInUsing,
                        isUniversal,
                        hasYqlUsing))
                    {
                        return IGraphTransformer::TStatus::Error;
                    }

                    if (isUniversal) {
                        input->SetTypeAnn(ctx.Expr.MakeType<TUniversalExprType>());
                        return IGraphTransformer::TStatus::Ok;
                    }

                    if (hasNewSort && !scanColumnsOnly) {
                        auto newSortTuple = ctx.Expr.NewList(data.Pos(), std::move(newSortTupleItems));
                        auto newSettings = ReplaceSetting(options, {}, "sort", newSortTuple, ctx.Expr);

                        output = ctx.Expr.ChangeChild(*input, 0, std::move(newSettings));
                        return IGraphTransformer::TStatus::Repeat;
                    }

                    if (!scanColumnsOnly) {
                        if (!GetSetting(options, "final_extra_sort_columns") && !GetSetting(options, "final_extra_sort_keys")) {
                            TExprNode::TPtr extraColumns;
                            TExprNode::TPtr extraKeys;
                            bool isUniversal;
                            auto hasExtraColumns = GatherExtraSortColumns(data, projectionInputs, extraColumns, extraKeys, ctx.Expr, isUniversal);
                            if (isUniversal) {
                                input->SetTypeAnn(ctx.Expr.MakeType<TUniversalExprType>());
                                return IGraphTransformer::TStatus::Ok;
                            }

                            if (hasExtraColumns || extraKeys) {
                                TExprNode::TPtr newSettings;
                                if (hasExtraColumns) {
                                    newSettings = AddSetting(newSettings ? *newSettings : options, {}, "final_extra_sort_columns", extraColumns, ctx.Expr);
                                }

                                if (extraKeys) {
                                    newSettings = AddSetting(newSettings ? *newSettings : options, {}, "final_extra_sort_keys", extraKeys, ctx.Expr);
                                }

                                output = ctx.Expr.ChangeChild(*input, 0, std::move(newSettings));
                                return IGraphTransformer::TStatus::Repeat;
                            }
                        }
                    }
                }
                else if (optionName == "final_extra_sort_columns") {
                    if (pass != 2) {
                        continue;
                    }

                    hasFinalExtraSortColumns = true;

                    if (!EnsureTupleSize(*option, 2, ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }

                    if (!EnsureTupleSize(option->Tail(), joinInputs.size(), ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }

                    for (const auto& x : option->Tail().Children()) {
                        if (!EnsureTuple(*x, ctx.Expr)) {
                            return IGraphTransformer::TStatus::Error;
                        }

                        for (const auto& y : x->Children()) {
                            if (!EnsureAtom(*y, ctx.Expr)) {
                                return IGraphTransformer::TStatus::Error;
                            }
                        }
                    }
                }
                else if (optionName == "final_extra_sort_keys") {
                    if (pass != 2) {
                        continue;
                    }

                    if (!EnsureTupleSize(*option, 2, ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }

                    if (!EnsureTuple(option->Tail(), ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }

                    for (const auto& x : option->Tail().Children()) {
                        if (!EnsureAtom(*x, ctx.Expr)) {
                            return IGraphTransformer::TStatus::Error;
                        }
                    }
                }
                else if (optionName == "projection_order") {
                    if (pass != 2) {
                        continue;
                    }

                    if (!EnsureTupleSize(*option, 2, ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }

                    if (!EnsureTuple(option->Tail(), ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }

                    projectionOrders.clear();
                    for (const auto& x : option->Tail().Children()) {
                        if (x->IsAtom()) {
                            TColumnOrder o;
                            o.AddColumn(TString(x->Content()));
                            projectionOrders.push_back(std::make_pair(o, true));
                        } else if (x->IsList()) {
                            TColumnOrder o;
                            for (const auto& y : x->Children()) {
                                if (!EnsureAtom(*y, ctx.Expr)) {
                                    return IGraphTransformer::TStatus::Error;
                                }

                                o.AddColumn(TString(y->Content()));
                            }

                            projectionOrders.push_back(std::make_pair(o, false));
                        } else {
                            ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(input->Pos()), "malformed projection_order"));
                        }
                    }
                    hasProjectionOrder = true;
                }
                else if (optionName == "target_columns") {
                    if (!EnsureTupleSize(*option, 2, ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }
                }
                else if (isYql && (optionName == "group_by_compact" || optionName == "group_by_expr_before_where")) {
                    if (!EnsureTupleSize(*option, 1, ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }
                }
                else if (optionName == "yql_agg_promoted") {
                    if (!EnsureTupleSize(*option, 1, ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }
                }
                else if (optionName == "warnings") {
                    if (!EnsureSqlSelectWarnings(*option, ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }
                }
                else {
                    ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(option->Head().Pos()),
                        TStringBuilder() << "Unsupported option: " << optionName));
                    return IGraphTransformer::TStatus::Error;
                }
            }

            if (isYql && pass == 2) {
                if (auto status = ValidateYqlWarnShadow(input, output, ctx, joinInputs);
                    status != IGraphTransformer::TStatus::Ok)
                {
                    return status;
                }
            }
        }

        if (!hasResult && !hasValues) {
            ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(input->Pos()), "Missing result and values"));
            return IGraphTransformer::TStatus::Error;
        }

        if (hasResult && hasValues) {
            ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(input->Pos()), "Either result or values should be specified"));
            return IGraphTransformer::TStatus::Error;
        }

        if (hasDistinctAll && hasDistinctOn) {
            ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(input->Pos()), "Distinct ON isn't compatible with distinct over all columns"));
            return IGraphTransformer::TStatus::Error;
        }

        if ((hasDistinctAll || hasDistinctOn) && hasFinalExtraSortColumns) {
            ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(input->Pos()), "for SELECT DISTINCT, ORDER BY expressions must appear in select list"));
            return IGraphTransformer::TStatus::Error;
        }

        auto extTypes = GetSetting(options, "ext_types");
        if (extTypes && scanColumnsOnly) {
            const auto& data = extTypes->Tail();
            bool needRebuild = false;
            for (ui32 i = joinInputs.size() - data.ChildrenSize(), j = 0; i < joinInputs.size(); ++i, ++j) {
                const auto& x = joinInputs[i];
                YQL_ENSURE(x.Priority == TInput::External);
                for (const auto& t : data.Child(j)->Tail().GetTypeAnn()->Cast<TTypeExprType>()->
                    GetType()->Cast<TStructExprType>()->GetItems()) {
                    if (!x.UsedExternalColumns.contains(t->GetName())) {
                        needRebuild = true;
                        break;
                    }
                }

                if (needRebuild) {
                    break;
                }
            }

            TExprNode::TPtr newValue = extTypes->TailPtr();
            if (needRebuild) {
                TExprNode::TListType aliases;
                for (ui32 i = joinInputs.size() - data.ChildrenSize(), j = 0; i < joinInputs.size(); ++i, ++j) {
                    const auto& x = joinInputs[i];
                    YQL_ENSURE(x.Priority == TInput::External);

                    const auto child = data.Child(j);
                    TVector<const TItemExprType*> items;
                    const auto type = data.Child(j)->Tail().GetTypeAnn()->Cast<TTypeExprType>()->
                        GetType()->Cast<TStructExprType>();
                    for (const auto& col : x.UsedExternalColumns) {
                        bool isVirtual;
                        auto pos = type->FindItemI(col, &isVirtual);
                        YQL_ENSURE(pos);
                        items.push_back(type->GetItems()[*pos]->GetCleanItem(isVirtual, ctx.Expr));
                    }

                    auto effectiveType = ctx.Expr.MakeType<TStructExprType>(items);
                    if (!effectiveType->Validate(child->Pos(), ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }

                    auto typeNode = ExpandType(child->Pos(), *effectiveType, ctx.Expr);
                    aliases.push_back(ctx.Expr.NewList(child->Pos(), { child->HeadPtr(), typeNode }));
                }

                newValue = ctx.Expr.NewList(extTypes->Pos(), std::move(aliases));
            }

            auto newSettings = AddSetting(options, {}, "final_ext_types", newValue, ctx.Expr);
            newSettings = RemoveSetting(*newSettings, "ext_types", ctx.Expr);
            output = ctx.Expr.ChangeChild(*input, 0, std::move(newSettings));
            return IGraphTransformer::TStatus::Repeat;
        }

        scanColumnsOnly = !scanColumnsOnly;
        if (scanColumnsOnly) {
            break;
        }
    }

    if ((hasAggregations || GetSetting(options, "having")) && !GetSetting(options, "group_by") && !GetSetting(options, "group_sets")) {
        // add empty group by section
        auto newSettings = AddSetting(options, {}, "group_by", ctx.Expr.NewList(input->Pos(), {}), ctx.Expr);
        output = ctx.Expr.ChangeChild(*input, 0, std::move(newSettings));
        return IGraphTransformer::TStatus::Repeat;
    }

    if (!GetSetting(options, "group_exprs")) {
        if (auto sort = GetSetting(options, "sort"); sort && !ValidateAggregates(sort->TailPtr(), /*allowAggregates=*/false, "ORDER BY of a non-aggregate query", ctx.Expr)) {
            return IGraphTransformer::TStatus::Error;
        }
    }

    if (HasSetting(options, "distinct_all") && !EnsureDistinctRowType(input->Pos(), *outputRowType, ctx)) {
        return IGraphTransformer::TStatus::Error;
    }

    input->SetTypeAnn(ctx.Expr.MakeType<TListExprType>(outputRowType));
    return IGraphTransformer::TStatus::Ok;
}

IGraphTransformer::TStatus SqlValuesListWrapper(const TExprNode::TPtr& input, TExprNode::TPtr& output, TExtContext& ctx) {
    YQL_ENSURE(input->IsCallable({"YqlValuesList", "PgValuesList"}));
    const bool isYql = input->IsCallable("YqlValuesList");

    if (!EnsureMinArgsCount(*input, 1, ctx.Expr)) {
        return IGraphTransformer::TStatus::Error;
    }

    auto& firstValue = input->Head();
    if (firstValue.GetTypeAnn() && firstValue.GetTypeAnn()->GetKind() == ETypeAnnotationKind::Universal) {
        input->SetTypeAnn(firstValue.GetTypeAnn());
        return IGraphTransformer::TStatus::Ok;
    }

    if (!EnsureTuple(firstValue, ctx.Expr)) {
        return IGraphTransformer::TStatus::Error;
    }
    if (!EnsureTupleMinSize(firstValue, 1, ctx.Expr)) {
        return IGraphTransformer::TStatus::Error;
    }
    const size_t tupleSize = firstValue.ChildrenSize();
    TVector<TVector<ui32>> types(tupleSize);
    for (size_t j = 0; j < tupleSize; ++j) {
        types[j].reserve(input->ChildrenSize());
    }

    bool needRetype = false;
    for (size_t i = 0; i < input->ChildrenSize(); ++i) {
        auto* value = input->Child(i);
        if (value->GetTypeAnn() && value->GetTypeAnn()->GetKind() == ETypeAnnotationKind::Universal) {
            input->SetTypeAnn(value->GetTypeAnn());
            return IGraphTransformer::TStatus::Ok;
        }

        if (!EnsureTuple(*value, ctx.Expr)) {
            return IGraphTransformer::TStatus::Error;
        }
        // Can't use EnsureTupleSize here since we need the same error message PG produces
        if (value->ChildrenSize() != tupleSize) {
            ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(value->Pos()),
                TStringBuilder() << "VALUES lists must all be the same length"));
            return IGraphTransformer::TStatus::Error;
        }
    }

    if (isYql) {
        output = ctx.Expr.NewCallable(input->Pos(), "AsList", std::move(input->ChildrenList()));
        return IGraphTransformer::TStatus::Repeat;
    }

    for (size_t i = 0; i < input->ChildrenSize(); ++i) {
        auto* value = input->Child(i);
        for (size_t j = 0; j < tupleSize; ++j) {
            auto* item = value->Child(j);
            auto type = item->GetTypeAnn();
            ui32 argType;
            bool convertToPg;
            bool isUniversal;
            const auto pos = item->Pos();
            if (!ExtractPgType(type, argType, convertToPg, pos, ctx.Expr, isUniversal)) {
                return IGraphTransformer::TStatus::Error;
            }
            if (isUniversal) {
                input->SetTypeAnn(ctx.Expr.MakeType<TUniversalExprType>());
                return IGraphTransformer::TStatus::Ok;
            }
            if (convertToPg) {
                value->ChildRef(j) = ctx.Expr.NewCallable(pos, "ToPg", { value->ChildPtr(j) });
                needRetype = true;
            }
            if (!needRetype) {
                types[j].push_back(argType);
            }
        }
    }
    if (needRetype) {
        return IGraphTransformer::TStatus::Repeat;
    }

    TVector<ui32> commonTypes(tupleSize);
    for (size_t j = 0; j < tupleSize; ++j) {
        bool castRequired = false;
        const NPg::TTypeDesc* commonType;
        if (const auto issue = NPg::LookupCommonType(types[j],
            [j, &input, &ctx](size_t i) {
                return ctx.Expr.GetPosition(input->Child(i)->Child(j)->Pos());
            }, commonType, castRequired))
        {
            ctx.Expr.AddError(*issue);
            return IGraphTransformer::TStatus::Error;
        }
        needRetype |= castRequired;
        commonTypes[j] = commonType->TypeId;
    }
    if (!needRetype) {
        output = ctx.Expr.NewCallable(input->Pos(), "AsListStrict", std::move(input->ChildrenList()));

        return IGraphTransformer::TStatus::Repeat;
    }
    TExprNode::TListType resultValues;
    for (size_t i = 0; i < input->ChildrenSize(); ++i) {
        auto* value = input->Child(i);
        TExprNode::TListType rowValues;

        for (size_t j = 0; j < tupleSize; ++j) {
            auto* item = value->Child(j);
            if (item->GetTypeAnn()->Cast<TPgExprType>()->GetId() == commonTypes[j]) {
                rowValues.emplace_back(item);
            } else {
                rowValues.push_back(WrapWithPgCast(item, commonTypes[j], ctx.Expr));
            }
        }
        resultValues.push_back(ctx.Expr.NewList(value->Pos(), std::move(rowValues)));
    }
    output = ctx.Expr.NewCallable(input->Pos(), "AsListStrict", std::move(resultValues));
    return IGraphTransformer::TStatus::Repeat;
}

IGraphTransformer::TStatus SqlSelectWrapper(const TExprNode::TPtr& input, TExprNode::TPtr& output, TExtContext& ctx) {
    if (!EnsureArgsCount(*input, 1, ctx.Expr)) {
        return IGraphTransformer::TStatus::Error;
    }

    auto& options = input->Head();
    if (options.GetTypeAnn() && options.GetTypeAnn()->GetKind() == ETypeAnnotationKind::Universal) {
        input->SetTypeAnn(options.GetTypeAnn());
        return IGraphTransformer::TStatus::Ok;
    }

    if (!EnsureTuple(options, ctx.Expr)) {
        return IGraphTransformer::TStatus::Error;
    }

    YQL_ENSURE(input->IsCallable({"YqlSelect", "PgSelect"}));
    const bool isYql = input->IsCallable("YqlSelect");
    const bool caseSensitive = isYql && !HasSetting(options, "case_insensitive_columns");
    const TStringBuf sqlSelect = isYql ? "YqlSelect" : "PgSelect";
    const TStringBuf sqlSetItem = isYql ? "YqlSetItem" : "PgSetItem";
    const TStringBuf sqlIterate = isYql ? "YqlIterate" : "PgIterate";
    const TStringBuf sqlSubLink = isYql ? "YqlSubLink" : "PgSubLink";
    YQL_ENSURE(ctx.Types.DeriveColumnOrder);

    TExprNode* setItems = nullptr;
    TExprNode* setOps = nullptr;
    bool hasSort = false;
    bool hasLimit = false;

    for (ui32 pass = 0; pass < 2; ++pass) {
        for (auto& option : options.Children()) {
            if (!EnsureTupleMinSize(*option, 1, ctx.Expr)) {
                return IGraphTransformer::TStatus::Error;
            }

            if (!EnsureAtom(option->Head(), ctx.Expr)) {
                return IGraphTransformer::TStatus::Error;
            }

            const auto optionName = option->Head().Content();
            if (optionName == "case_insensitive_columns") {
                if (!EnsureTupleSize(*option, 1, ctx.Expr)) {
                    return IGraphTransformer::TStatus::Error;
                }
            } else if (isYql && optionName == "union_by_name") {
                if (!EnsureTupleSize(*option, 2, ctx.Expr) || !EnsureTuple(option->Tail(), ctx.Expr)) {
                    return IGraphTransformer::TStatus::Error;
                }
                for (const auto& flag : option->Tail().Children()) {
                    if (!EnsureTupleSize(*flag, 1, ctx.Expr) || !EnsureAtom(flag->Head(), ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }
                    if (flag->Head().Content() != "allow_missing_columns") {
                        ctx.Expr.AddError(TIssue(flag->Pos(ctx.Expr), "Unexpected UNION BY NAME option"));
                        return IGraphTransformer::TStatus::Error;
                    }
                }
            } else if (optionName == "set_ops") {
                if (!EnsureTupleSize(*option, 2, ctx.Expr)) {
                    return IGraphTransformer::TStatus::Error;
                }

                if (pass == 0) {
                    if (!EnsureTupleMinSize(option->Tail(), 1, ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }

                    for (const auto& child : option->Tail().Children()) {
                        if (!EnsureAtom(*child, ctx.Expr)) {
                            return IGraphTransformer::TStatus::Error;
                        }

                        if (child->Content() != "push" && child->Content() != "union_all" &&
                            child->Content() != "union" && child->Content() != "except_all" &&
                            child->Content() != "except" && child->Content() != "intersect_all" &&
                            child->Content() != "intersect") {
                            ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(child->Pos()),
                                TStringBuilder() << "Unexpected operation: " << child->Content()));
                            return IGraphTransformer::TStatus::Error;
                        }
                    }

                    setOps = &option->Tail();
                }
            } else if (optionName == "set_items") {
                if (!EnsureTupleSize(*option, 2, ctx.Expr)) {
                    return IGraphTransformer::TStatus::Error;
                }

                if (pass == 0) {
                    if (!EnsureTupleMinSize(option->Tail(), 1, ctx.Expr)) {
                        return IGraphTransformer::TStatus::Error;
                    }

                    for (const auto& child : option->Tail().Children()) {
                        if (!child->IsCallable(sqlSetItem)) {
                            ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(child->Pos()),
                                                        TStringBuilder() << "Expected " << sqlSetItem));
                            return IGraphTransformer::TStatus::Error;
                        }
                    }

                    setItems = &option->Tail();
                }
            } else if (optionName == "limit" || optionName == "offset") {
                hasLimit = true;
                if (pass != 0) {
                    continue;
                }

                if (!EnsureTupleSize(*option, 2, ctx.Expr)) {
                    return IGraphTransformer::TStatus::Error;
                }

                auto& data = option->ChildRef(1);
                if (data->GetTypeAnn() && data->GetTypeAnn()->GetKind() == ETypeAnnotationKind::Null) {
                    // nothing to do
                } else if (data->GetTypeAnn() && data->GetTypeAnn()->GetKind() == ETypeAnnotationKind::Pg) {
                    auto name = data->GetTypeAnn()->Cast<TPgExprType>()->GetName();
                    if (name != "int4" && name != "int8") {
                        ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(data->Pos()), TStringBuilder() <<
                            "Expected int4/int8 type, but got: " << name));
                        return IGraphTransformer::TStatus::Error;
                    }
                } else if (data->Content() == sqlSubLink) {
                    ctx.Expr.AddError(TIssue(
                        ctx.Expr.GetPosition(data->Pos()),
                        TStringBuilder() << "Subquery expression is not supported at " << optionName));
                    return IGraphTransformer::TStatus::Error;
                } else {
                    const TTypeAnnotationNode* expectedType = ctx.Expr.MakeType<TOptionalExprType>(
                    ctx.Expr.MakeType<TDataExprType>(EDataSlot::Int64));
                    auto convertStatus = TryConvertTo(data, *expectedType, ctx.Expr, ctx.Types);
                    if (convertStatus.Level == IGraphTransformer::TStatus::Error) {
                        ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(data->Pos()), "Mismatch argument types"));
                        return IGraphTransformer::TStatus::Error;
                    }

                    if (convertStatus.Level != IGraphTransformer::TStatus::Ok) {
                        auto newSettings = ReplaceSetting(options, {}, TString(optionName), option->ChildPtr(1), ctx.Expr);
                        output = ctx.Expr.ChangeChild(*input, 0, std::move(newSettings));
                        return IGraphTransformer::TStatus::Repeat;
                    }
                }
            } else if (optionName == "sort") {
                if (pass != 1) {
                    continue;
                }

                if (!EnsureTupleSize(*option, 2, ctx.Expr)) {
                    return IGraphTransformer::TStatus::Error;
                }

                auto& data = option->Tail();
                if (!EnsureTuple(data, ctx.Expr)) {
                    return IGraphTransformer::TStatus::Error;
                }

                for (const auto& x : data.Children()) {
                    if (!x->IsCallable({"YqlSort", "PgSort"})) {
                        ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(x->Pos()), "Expected YqlSort or PgSort"));
                    }
                }

                hasSort = true;
            } else {
                ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(option->Head().Pos()),
                    TStringBuilder() << "Unsupported option: " << optionName));
                return IGraphTransformer::TStatus::Error;
            }
        }
    }

    if (!setItems) {
        ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(input->Pos()), "Missing set_items"));
        return IGraphTransformer::TStatus::Error;
    }

    if (!setOps) {
        ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(input->Pos()), "Missing set_ops"));
        return IGraphTransformer::TStatus::Error;
    }

    if (setOps->ChildrenSize() != setItems->ChildrenSize() * 2 - 1) {
        ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(input->Pos()), "Mismatched count of items in set_items and set_ops"));
        return IGraphTransformer::TStatus::Error;
    }

    ui32 balance = 0;
    for (const auto& op : setOps->Children()) {
        if (op->Content() == "push") {
            balance += 1;
        } else {
            if (balance < 2) {
                ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(input->Pos()), "Disbalanced set_ops"));
                return IGraphTransformer::TStatus::Error;
            }

            balance -= 1;
        }
    }

    if (balance != 1) {
        ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(input->Pos()), "Disbalanced set_ops"));
        return IGraphTransformer::TStatus::Error;
    }

    const bool unionByName = isYql && HasSetting(options, "union_by_name");
    if (unionByName && AnyOf(setOps->Children(), [](const auto& op) {
            return op->Content() != "push" && op->Content() != "union_all" && op->Content() != "union";
        })) {
        ctx.Expr.AddError(TIssue(input->Pos(ctx.Expr), "UNION BY NAME only supports union operations"));
        return IGraphTransformer::TStatus::Error;
    }

    const bool hasRecursive = AnyOf(setItems->Children(), [](const auto& n) {
        return n->GetTypeAnn()->GetKind() == ETypeAnnotationKind::Unit;
    });

    if (hasRecursive) {
        bool error = false;
        if (setItems->ChildrenSize() != 2) {
            error = true;
        } else if (setItems->Child(0)->GetTypeAnn()->GetKind() == ETypeAnnotationKind::Unit) {
            error = true;
        } else if (setOps->Child(2)->Content() != "union" && setOps->Child(2)->Content() != "union_all") {
            error = true;
        } else if (hasSort || hasLimit) {
            error = true;
        }

        if (error) {
            ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(input->Pos()),
                "Recursive query does not have the form non-recursive-term UNION [ALL] recursive-term"));
            return IGraphTransformer::TStatus::Error;
        }

        auto nonRecursivePart = setItems->ChildPtr(0);
        if (nonRecursivePart->GetTypeAnn() && nonRecursivePart->GetTypeAnn()->GetKind() == ETypeAnnotationKind::Universal) {
            input->SetTypeAnn(nonRecursivePart->GetTypeAnn());
            return IGraphTransformer::TStatus::Ok;
        }

        if (!EnsureListType(*nonRecursivePart, ctx.Expr)) {
            return IGraphTransformer::TStatus::Error;
        }

        auto recursivePart = setItems->ChildPtr(1);
        auto tableArg = ctx.Expr.NewArgument(input->Pos(), "table");

        auto order = ctx.Types.LookupColumnOrder(*nonRecursivePart);
        YQL_ENSURE(order, "Expected column order at non-recursive part");
        auto withColumnOrder = KeepColumnOrder(*order, tableArg, ctx.Expr);

        auto status = OptimizeExpr(recursivePart, recursivePart, [&](const TExprNode::TPtr& node, TExprContext& ctx) -> TExprNode::TPtr {
            Y_UNUSED(ctx);
            if (node->IsCallable({"PgSelf", "YqlSelf"})) {
                return withColumnOrder;
            }

            return node;
        }, ctx.Expr, TOptimizeExprSettings(&ctx.Types));

        YQL_ENSURE(status.Level != IGraphTransformer::TStatus::Error);

        // clang-format off
        auto lambdaBody = ctx.Expr.Builder(input->Pos())
            .Callable(sqlSelect)
                .List(0)
                    .List(0)
                        .Atom(0, "set_items")
                        .List(1)
                            .Add(0, recursivePart)
                        .Seal()
                    .Seal()
                    .List(1)
                        .Atom(0, "set_ops")
                        .List(1)
                            .Atom(0, "push")
                        .Seal()
                    .Seal()
                .Seal()
            .Seal()
            .Build();
        // clang-format on

        auto lambda = ctx.Expr.NewLambda(input->Pos(), ctx.Expr.NewArguments(input->Pos(), { tableArg }), std::move(lambdaBody));

        // clang-format off
        output = ctx.Expr.Builder(input->Pos())
            .Callable(ToString(sqlIterate) + (setOps->Child(2)->Content() == "union_all" ? "All" : ""))
                .Callable(0, sqlSelect)
                    .List(0)
                        .List(0)
                            .Atom(0, "set_items")
                            .List(1)
                                .Add(0, nonRecursivePart)
                            .Seal()
                        .Seal()
                        .List(1)
                            .Atom(0, "set_ops")
                            .List(1)
                                .Atom(0, "push")
                            .Seal()
                        .Seal()
                    .Seal()
                .Seal()
                .Add(1, lambda)
            .Seal()
            .Build();
        // clang-format on

        return IGraphTransformer::TStatus::Repeat;
    }

    if (isYql && AnyOf(setItems->Children(), [](const auto& item) { return IsEmptyList(*item); })) {
        struct TSetExpression {
            bool Empty;
            TExprNode::TListType Items;
            TExprNode::TListType Ops;
        };
        TVector<TSetExpression> stack;
        ui32 itemIndex = 0;
        for (const auto& op : setOps->Children()) {
            if (op->Content() == "push") {
                auto item = setItems->ChildPtr(itemIndex++);
                stack.push_back({IsEmptyList(*item), {item}, {op}});
                continue;
            }

            auto right = std::move(stack.back());
            stack.pop_back();
            auto& left = stack.back();
            if (left.Empty || right.Empty) {
                if ((op->Content().StartsWith("union") && left.Empty) ||
                    (op->Content().StartsWith("intersect") && right.Empty)) {
                    left = std::move(right);
                }
            } else {
                left.Items.insert(left.Items.end(), right.Items.begin(), right.Items.end());
                left.Ops.insert(left.Ops.end(), right.Ops.begin(), right.Ops.end());
                left.Ops.push_back(op);
            }
        }

        auto& result = stack.back();
        if (result.Empty) {
            output = ctx.Expr.NewCallable(input->Pos(), "EmptyList", {});
        } else {
            auto newSettings = ReplaceSetting(options, {}, "set_items", ctx.Expr.NewList(setItems->Pos(), std::move(result.Items)), ctx.Expr);
            newSettings = ReplaceSetting(*newSettings, {}, "set_ops", ctx.Expr.NewList(setOps->Pos(), std::move(result.Ops)), ctx.Expr);
            output = ctx.Expr.ChangeChild(*input, 0, std::move(newSettings));
        }
        return IGraphTransformer::TStatus::Repeat;
    }

    TColumnOrder resultColumnOrder;
    const TStructExprType* resultStructType = nullptr;

    IGraphTransformer::TStatus status = IGraphTransformer::TStatus::Error;
    bool areColumnsOrdered = true;
    bool isUniversal = false;
    if (unionByName) {
        status = InferYqlUnionByNameType(options, setItems->ChildrenList(), resultColumnOrder, resultStructType, ctx, isUniversal);
    } else if (isYql && !ctx.Types.PositionalUnionAll && (1 != setItems->ChildrenSize())) {
        status = InferYqlInferUnionType(
            input->Pos(), setItems->ChildrenList(),
            resultColumnOrder, resultStructType,
            ctx, areColumnsOrdered, isUniversal);
    } else if (isYql || (1 == setItems->ChildrenSize() && HasSetting(*setItems->Child(0)->Child(0), "unknowns_allowed"))) {
        status = InferPositionalUnionType(input->Pos(), setItems->ChildrenList(), resultColumnOrder, resultStructType, ctx, isUniversal);
    } else {
        status = InferPgCommonType(input->Pos(), setItems, setOps, resultColumnOrder, resultStructType, ctx, isUniversal);
    }

    if (status != IGraphTransformer::TStatus::Ok) {
        return status;
    }

    if (isUniversal) {
        input->SetTypeAnn(ctx.Expr.MakeType<TUniversalExprType>());
        return IGraphTransformer::TStatus::Ok;
    }

    if (hasSort) {
        auto option = GetSetting(options, "sort");
        YQL_ENSURE(option);
        const auto& data = option->Tail();
        TInputs projectionInputs;
        projectionInputs.push_back(TInput{ .Alias=TString(), .Type=resultStructType,
            .Order=areColumnsOrdered ? TMaybe<TColumnOrder>(resultColumnOrder) : Nothing(),
            .Priority=TInput::Projection, .UsedExternalColumns={}, .CaseSensitive=caseSensitive });
        TExprNode::TListType newSortTupleItems;

        // no effective types yet, scan lambda bodies
        bool hasNewSort = false;
        TProjectionOrders projectionOrders;
        for (const auto& [col, gen_col] : resultColumnOrder) {
            TColumnOrder clmn;
            clmn.AddColumn(col);
            projectionOrders.push_back(std::make_pair(clmn, true));
        }

        bool isUniversal;
        if (!ValidateSort(
            /*inputs=*/projectionInputs,
            /*subLinkInputs=*/projectionInputs,
            /*possibleAliases=*/{},
            /*data=*/data,
            /*ctx=*/ctx,
            /*hasNewSort=*/hasNewSort,
            /*newSorts=*/newSortTupleItems,
            /*scanColumnsOnly=*/false,
            /*groupExprs=*/nullptr,
            /*groupSets=*/nullptr,
            /*scope=*/"ORDER BY",
            /*projectionOrders=*/&projectionOrders,
            /*projection=*/nullptr,
            /*isYql=*/isYql,
            /*usedInUsing=*/{},
            /*isUniversal=*/isUniversal))
        {
            return IGraphTransformer::TStatus::Error;
        }

        if (isUniversal) {
            input->SetTypeAnn(ctx.Expr.MakeType<TUniversalExprType>());
            return IGraphTransformer::TStatus::Ok;
        }

        if (hasNewSort) {
            auto newSortTuple = ctx.Expr.NewList(data.Pos(), std::move(newSortTupleItems));
            auto newSettings = ReplaceSetting(options, {}, "sort", newSortTuple, ctx.Expr);
            output = ctx.Expr.ChangeChild(*input, 0, std::move(newSettings));
            return IGraphTransformer::TStatus::Repeat;
        }
    }

    if (isYql) {
        const auto status = FinalizeYqlColumnRefs(input, output, ctx);
        if (status != IGraphTransformer::TStatus::Ok) {
            return status;
        }
    }

    input->SetTypeAnn(ctx.Expr.MakeType<TListExprType>(resultStructType));

    if (areColumnsOrdered) {
        return ctx.Types.SetColumnOrder(*input, resultColumnOrder, ctx.Expr);
    }

    return IGraphTransformer::TStatus::Ok;
}

IGraphTransformer::TStatus SqlSubLinkWrapper(const TExprNode::TPtr& input, TExprNode::TPtr& output, TContext& ctx) {
    YQL_ENSURE(input->IsCallable({"YqlSubLink", "PgSubLink"}));
    const bool isYql = input->IsCallable("YqlSubLink");
    const TStringBuf sqlSelect = isYql ? "YqlSelect" : "PgSelect";
    const TStringBuf sqlSetItem = isYql ? "YqlSetItem" : "PgSetItem";

    if (!EnsureMinMaxArgsCount(*input, 5, 6, ctx.Expr)) {
        return IGraphTransformer::TStatus::Error;
    }

    if (!isYql && input->ChildrenSize() == 6) {
        ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(input->Child(5)->Pos()),
            "Settings are allowed only for YqlSubLink"));
        return IGraphTransformer::TStatus::Error;
    }

    bool isUniversal;
    if (!EnsureAtomOrUniversal(*input->Child(0), ctx.Expr, isUniversal)) {
        return IGraphTransformer::TStatus::Error;
    }

    if (isUniversal) {
        input->SetTypeAnn(ctx.Expr.MakeType<TUniversalExprType>());
        return IGraphTransformer::TStatus::Ok;
    }

    auto linkType = input->Child(0)->Content();
    if (linkType != "exists" && linkType != "any" && linkType != "all" && linkType != "expr" && linkType != "array") {
        ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(input->Pos()),
            TStringBuilder() << "Unknown link type: " << linkType));
        return IGraphTransformer::TStatus::Error;
    }

    if (isYql) {
        bool isUniversal;
        if (const auto status = ValidateYqlSubLinkSettings(input, ctx, isUniversal);
            status != IGraphTransformer::TStatus::Ok || isUniversal)
        {
            return status;
        }
    }

    bool hasType = false;
    if (input->Child(1)->GetTypeAnn() && input->Child(1)->GetTypeAnn()->GetKind() == ETypeAnnotationKind::Universal) {
        input->SetTypeAnn(input->Child(1)->GetTypeAnn());
        return IGraphTransformer::TStatus::Ok;
    }

    if (!input->Child(1)->IsCallable("Void")) {
        if (!ValidateInputTypes(*input->Child(1), ctx.Expr)) {
            return IGraphTransformer::TStatus::Error;
        }

        hasType = true;
    }

    if (input->Child(2)->GetTypeAnn() && input->Child(2)->GetTypeAnn()->GetKind() == ETypeAnnotationKind::Universal) {
        input->SetTypeAnn(input->Child(2)->GetTypeAnn());
        return IGraphTransformer::TStatus::Ok;
    }

    if (!input->Child(2)->IsCallable("Void")) {
        if (!EnsureType(*input->Child(2), ctx.Expr)) {
            return IGraphTransformer::TStatus::Error;
        }

        if (!hasType) {
            ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(input->Pos()), "Missing input types"));
            return IGraphTransformer::TStatus::Error;
        }
    }

    if (input->Child(3)->GetTypeAnn() && input->Child(3)->GetTypeAnn()->GetKind() == ETypeAnnotationKind::Universal) {
        input->SetTypeAnn(input->Child(3)->GetTypeAnn());
        return IGraphTransformer::TStatus::Ok;
    }

    if (!input->Child(3)->IsCallable("Void")) {
        auto& lambda = input->ChildRef(3);
        bool isUniversal;
        const auto status = ConvertToLambda(lambda, ctx.Expr, isUniversal, (!input->Child(2)->IsCallable("Void") && hasType) ? 2 : 1);
        if (status.Level != IGraphTransformer::TStatus::Ok) {
            return status;
        }

        if (isUniversal) {
            input->SetTypeAnn(ctx.Expr.MakeType<TUniversalExprType>());
            return IGraphTransformer::TStatus::Ok;
        }
    }

    if (input->Child(4)->GetTypeAnn() && input->Child(4)->GetTypeAnn()->GetKind() == ETypeAnnotationKind::Universal) {
        input->SetTypeAnn(input->Child(4)->GetTypeAnn());
        return IGraphTransformer::TStatus::Ok;
    }

    if (!input->Child(4)->IsCallable(sqlSelect)) {
        auto& lambda = input->ChildRef(4);
        bool isUniversal;
        const auto status = ConvertToLambda(lambda, ctx.Expr, isUniversal, 0);
        if (status.Level != IGraphTransformer::TStatus::Ok) {
            return status;
        }

        if (isUniversal) {
            input->SetTypeAnn(ctx.Expr.MakeType<TUniversalExprType>());
            return IGraphTransformer::TStatus::Ok;
        }

        if (hasType) {
            auto select = lambda->TailPtr();
            if (!select->IsCallable(sqlSelect) || select->ChildrenSize() == 0) {
                ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(input->Pos()),
                                            TStringBuilder() << "Expected " << sqlSelect));
                return IGraphTransformer::TStatus::Error;
            }

            const auto& settings = select->Head();
            auto setItemsSetting = GetSetting(settings, "set_items");
            if (!setItemsSetting) {
                ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(input->Pos()), "Expected set_items"));
                return IGraphTransformer::TStatus::Error;
            }

            if (!EnsureTupleSize(*setItemsSetting, 2, ctx.Expr)) {
                return IGraphTransformer::TStatus::Error;
            }

            if (!EnsureTuple(setItemsSetting->Tail(), ctx.Expr)) {
                return IGraphTransformer::TStatus::Error;
            }

            auto setItems = setItemsSetting->Tail().ChildrenList();
            for (auto& x : setItems) {
                if (!x->IsCallable(sqlSetItem) || x->ChildrenSize() == 0) {
                    ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(input->Pos()),
                                                TStringBuilder() << "Expected " << sqlSetItem));
                    return IGraphTransformer::TStatus::Error;
                }

                const auto& settings = x->Head();
                // YQL can look up an outer star while deriving the preliminary projection order.
                auto items = settings.ChildrenList();
                const auto extTypes = ctx.Expr.NewList(x->Pos(), {ctx.Expr.NewAtom(x->Pos(), "ext_types"), input->ChildPtr(1)});
                items.insert(isYql ? items.begin() : items.end(), extTypes);
                auto withTypes = ctx.Expr.ChangeChildren(settings, std::move(items));
                x = ctx.Expr.ChangeChild(*x, 0, std::move(withTypes));
            }

            auto newSetItems = ctx.Expr.NewList(setItemsSetting->Pos(), std::move(setItems));
            auto newSettings = ReplaceSetting(settings, input->Pos(), "set_items", newSetItems, ctx.Expr);
            lambda = ctx.Expr.ChangeChild(*select, 0, std::move(newSettings));
            return IGraphTransformer::TStatus::Repeat;
        }
    }

    if (!hasType) {
        input->SetTypeAnn(ctx.Expr.MakeType<TUnitExprType>());
        return IGraphTransformer::TStatus::Ok;
    }

    const TTypeAnnotationNode* collectionItemType = nullptr;
    const TTypeAnnotationNode* valueType = nullptr;
    if (isYql && !input->Child(2)->IsCallable("Void") && input->Child(3)->IsLambda()) {
        auto select = IncludeSubLinkTestColumns(input->ChildPtr(4), input->ChildPtr(1), input->Child(3)->TailPtr(),
                                                input->Child(3)->Head().HeadPtr(), ctx.Expr);
        if (select != input->ChildPtr(4)) {
            output = ctx.Expr.ChangeChild(*input, 4, std::move(select));
            return IGraphTransformer::TStatus::Repeat;
        }
    }
    if (linkType != "exists") {
        if (input->Child(4)->GetTypeAnn()->GetKind() == ETypeAnnotationKind::Universal) {
            input->SetTypeAnn(input->Child(4)->GetTypeAnn());
            return IGraphTransformer::TStatus::Ok;
        }

        auto itemType = input->Child(4)->GetTypeAnn()->Cast<TListExprType>()->GetItemType()->Cast<TStructExprType>();
        if (itemType->GetSize() != 1) {
            ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(input->Pos()),
                "Expected one column in select"));
            return IGraphTransformer::TStatus::Error;
        }

        collectionItemType = itemType->GetItems()[0]->GetItemType();
        valueType = collectionItemType;
        if (linkType == "expr" && !valueType->IsOptionalOrNull()) {
            valueType = ctx.Expr.MakeType<TOptionalExprType>(valueType);
        }
    }

    bool inResultIsOptional = false;
    if (linkType == "all" || linkType == "any") {
        if (input->Child(3)->IsCallable("Void")) {
            ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(input->Pos()), "Missing test row expression"));
            return IGraphTransformer::TStatus::Error;
        }

        if (!input->Child(2)->IsCallable("Void")) {
            auto& lambda = input->ChildRef(3);
            bool isUniversal;
            const auto status = ConvertToLambda(lambda, ctx.Expr, isUniversal, hasType ? 2 : 1);
            if (status.Level != IGraphTransformer::TStatus::Ok) {
                return status;
            }

            if (isUniversal) {
                input->SetTypeAnn(ctx.Expr.MakeType<TUniversalExprType>());
                return IGraphTransformer::TStatus::Ok;
            }

            auto rowType = input->Child(2)->GetTypeAnn()->Cast<TTypeExprType>()->GetType();
            if (!UpdateLambdaAllArgumentsTypes(lambda, { rowType, valueType }, ctx.Expr)) {
                return IGraphTransformer::TStatus::Error;
            }

            if (!lambda->GetTypeAnn()) {
                return IGraphTransformer::TStatus::Repeat;
            }

            if (isYql) {
                if (RemoveOptionalType(lambda->GetTypeAnn())->GetKind() == ETypeAnnotationKind::Universal) {
                    input->SetTypeAnn(ctx.Expr.MakeType<TUniversalExprType>());
                    return IGraphTransformer::TStatus::Ok;
                }

                if (!IsNull(*lambda) && !EnsureSpecificDataType(*lambda, EDataSlot::Bool, ctx.Expr, /*allowOptional=*/true)) {
                    return IGraphTransformer::TStatus::Error;
                }
            } else {
                ui32 testExprType;
                bool convertToPg;
                if (!ExtractPgType(lambda->GetTypeAnn(), testExprType, convertToPg, lambda->Pos(), ctx.Expr, isUniversal)) {
                    return IGraphTransformer::TStatus::Error;
                }

                if (isUniversal) {
                    input->SetTypeAnn(ctx.Expr.MakeType<TUniversalExprType>());
                    return IGraphTransformer::TStatus::Ok;
                }

                if (testExprType && testExprType != NPg::LookupType("bool").TypeId) {
                    ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(input->Pos()),
                        TStringBuilder() << "Expected pg bool, but got " << NPg::LookupType(testExprType).Name));
                    return IGraphTransformer::TStatus::Error;
                }
            }

            if (isYql) {
                inResultIsOptional = lambda->GetTypeAnn()->HasOptionalOrNull();
            }

            if (isYql && IsYqlInSubLink(*input)) {
                const auto lookupType = lambda->Tail().Head().GetTypeAnn();
                const auto comparedItemType = lambda->Tail().Tail().GetTypeAnn();
                YQL_ENSURE(lookupType);
                inResultIsOptional = lookupType->HasOptionalOrNull();

                if (input->ChildrenSize() == 6) {
                    inResultIsOptional |= HasSetting(*input->Child(5), "ansiIn") &&
                                          IsSqlInCollectionItemsNullable(lookupType, comparedItemType);
                    if (const auto status = ValidateYqlSublinkInCollectionItemsNullable(
                            input, output, ctx, lookupType, comparedItemType);
                        status != IGraphTransformer::TStatus::Ok)
                    {
                        return status;
                    }
                }
            }
        }
    } else {
        if (!input->Child(3)->IsCallable("Void")) {
            ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(input->Pos()), "Test row expression is not allowed"));
            return IGraphTransformer::TStatus::Error;
        }
    }

    if (linkType == "expr") {
        input->SetTypeAnn(valueType);
    } else if (linkType == "array") {
        if (valueType->GetKind() == ETypeAnnotationKind::Pg) {
            auto typeId = valueType->Cast<TPgExprType>()->GetId();
            const auto& desc = NPg::LookupType(typeId);
            if (desc.TypeId != desc.ArrayTypeId) {
                valueType = ctx.Expr.MakeType<TPgExprType>(desc.ArrayTypeId);
            }
        }

        input->SetTypeAnn(valueType);
    } else {
        if (isYql) {
            const TTypeAnnotationNode* resultType = ctx.Expr.MakeType<TDataExprType>(EDataSlot::Bool);
            if (inResultIsOptional) {
                resultType = ctx.Expr.MakeType<TOptionalExprType>(resultType);
            }
            input->SetTypeAnn(resultType);
        } else {
            input->SetTypeAnn(ctx.Expr.MakeType<TPgExprType>(NPg::LookupType("bool").TypeId));
        }
    }

    return IGraphTransformer::TStatus::Ok;
}

IGraphTransformer::TStatus SqlGroupRefWrapper(const TExprNode::TPtr& input, TExprNode::TPtr& output, TContext& ctx) {
    Y_UNUSED(output);
    if (!EnsureMinArgsCount(*input, 3, ctx.Expr)) {
        return IGraphTransformer::TStatus::Error;
    }

    if (!EnsureMaxArgsCount(*input, 4, ctx.Expr)) {
        return IGraphTransformer::TStatus::Error;
    }

    if (input->Child(0)->GetTypeAnn() && input->Child(0)->GetTypeAnn()->GetKind() == ETypeAnnotationKind::Universal) {
        input->SetTypeAnn(input->Child(0)->GetTypeAnn());
        return IGraphTransformer::TStatus::Ok;
    }

    if (!EnsureStructType(*input->Child(0), ctx.Expr)) {
        return IGraphTransformer::TStatus::Error;
    }

    if (input->Child(1)->GetTypeAnn() && input->Child(1)->GetTypeAnn()->GetKind() == ETypeAnnotationKind::Universal) {
        input->SetTypeAnn(input->Child(1)->GetTypeAnn());
        return IGraphTransformer::TStatus::Ok;
    }

    if (!EnsureType(*input->Child(1), ctx.Expr)) {
        return IGraphTransformer::TStatus::Error;
    }

    bool isUniversal;
    if (!EnsureAtomOrUniversal(*input->Child(2), ctx.Expr, isUniversal)) {
        return IGraphTransformer::TStatus::Error;
    }

    if (isUniversal) {
        input->SetTypeAnn(ctx.Expr.MakeType<TUniversalExprType>());
        return IGraphTransformer::TStatus::Ok;
    }

    if (input->ChildrenSize() >= 4) {
        if (!EnsureAtomOrUniversal(*input->Child(3), ctx.Expr, isUniversal)) {
            return IGraphTransformer::TStatus::Error;
        }

        if (isUniversal) {
            input->SetTypeAnn(ctx.Expr.MakeType<TUniversalExprType>());
            return IGraphTransformer::TStatus::Ok;
        }
    }

    input->SetTypeAnn(input->Child(1)->GetTypeAnn()->Cast<TTypeExprType>()->GetType());
    return IGraphTransformer::TStatus::Ok;
}

IGraphTransformer::TStatus SqlGroupingWrapper(const TExprNode::TPtr& input, TExprNode::TPtr& output, TContext& ctx) {
    YQL_ENSURE(input->IsCallable({"YqlGrouping", "PgGrouping"}));
    const bool isYql = input->IsCallable("YqlGrouping");

    Y_UNUSED(output);
    if (!EnsureMinArgsCount(*input, 1, ctx.Expr)) {
        return IGraphTransformer::TStatus::Error;
    }

    if (!EnsureMaxArgsCount(*input, 31, ctx.Expr)) {
        return IGraphTransformer::TStatus::Error;
    }

    // TODO: check types for YQL
    bool needRetype = false;
    for (ui32 i = 0; i < input->ChildrenSize() && !isYql; ++i) {
        auto type = input->Child(i)->GetTypeAnn();
        ui32 argType;
        bool convertToPg;
        bool isUniversal;
        if (!ExtractPgType(type, argType, convertToPg, input->Child(i)->Pos(), ctx.Expr, isUniversal)) {
            return IGraphTransformer::TStatus::Error;
        }

        if (isUniversal) {
            input->SetTypeAnn(ctx.Expr.MakeType<TUniversalExprType>());
            return IGraphTransformer::TStatus::Ok;
        }

        if (convertToPg) {
            input->ChildRef(i) = ctx.Expr.NewCallable(input->Child(i)->Pos(), "ToPg", { input->ChildPtr(i) });
            needRetype = true;
        }
    }

    if (needRetype) {
        return IGraphTransformer::TStatus::Repeat;
    }

    TCheckedDerefPtr<const TTypeAnnotationNode> result;
    if (isYql) {
        result = ctx.Expr.MakeType<TDataExprType>(EDataSlot::Uint64);
    } else {
        result = ctx.Expr.MakeType<TPgExprType>(NPg::LookupType("int4").TypeId);
    }

    input->SetTypeAnn(result.Get());
    return IGraphTransformer::TStatus::Ok;
}

IGraphTransformer::TStatus SqlGroupingSetWrapper(const TExprNode::TPtr& input, TExprNode::TPtr& output, TContext& ctx) {
    Y_UNUSED(output);
    if (!EnsureMinArgsCount(*input, 2, ctx.Expr)) {
        return IGraphTransformer::TStatus::Error;
    }

    bool isUniversal;
    if (!EnsureAtomOrUniversal(*input->Child(0), ctx.Expr, isUniversal)) {
        return IGraphTransformer::TStatus::Error;
    }

    if (isUniversal) {
        input->SetTypeAnn(ctx.Expr.MakeType<TUniversalExprType>());
        return IGraphTransformer::TStatus::Ok;
    }

    auto kind = input->Child(0)->Content();
    if (!(kind == "cube" || kind == "rollup" || kind == "sets" ||
          (input->IsCallable("YqlGroupingSet") && kind == "sets_with_keys"))) {
        ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(input->Pos()),
            TStringBuilder() << "Unexpected grouping set kind: " << kind));
        return IGraphTransformer::TStatus::Error;
    }

    if (kind == "sets_with_keys" && !EnsureMinArgsCount(*input, 3, ctx.Expr)) {
        return IGraphTransformer::TStatus::Error;
    }
    if (kind == "cube" || kind == "rollup") {
        if (!EnsureMaxArgsCount(*input, 2, ctx.Expr)) {
            return IGraphTransformer::TStatus::Error;
        }
    }

    for (ui32 i = 1; i < input->ChildrenSize(); ++i) {
        if (input->Child(i)->GetTypeAnn() && input->Child(i)->GetTypeAnn()->GetKind() == ETypeAnnotationKind::Universal) {
            input->SetTypeAnn(input->Child(i)->GetTypeAnn());
            return IGraphTransformer::TStatus::Ok;
        }

        if (!EnsureTuple(*input->Child(i), ctx.Expr)) {
            return IGraphTransformer::TStatus::Error;
        }
    }

    if (kind == "cube" && input->Tail().ChildrenSize() >= 32) {
        ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(input->Pos()), "CUBE must have fewer than 32 components"));
        return IGraphTransformer::TStatus::Error;
    }

    input->SetTypeAnn(ctx.Expr.MakeType<TVoidExprType>());
    return IGraphTransformer::TStatus::Ok;
}

IGraphTransformer::TStatus SqlWindowWrapper(const TExprNode::TPtr& input, TExprNode::TPtr& output, TContext& ctx) {
    Y_UNUSED(output);
    if (!EnsureArgsCount(*input, 5, ctx.Expr)) {
        return IGraphTransformer::TStatus::Error;
    }

    bool isUniversal;
    if (!EnsureAtomOrUniversal(*input->Child(0), ctx.Expr, isUniversal)) {
        return IGraphTransformer::TStatus::Error;
    }

    if (isUniversal) {
        input->SetTypeAnn(ctx.Expr.MakeType<TUniversalExprType>());
        return IGraphTransformer::TStatus::Ok;
    }

    if (!EnsureAtomOrUniversal(*input->Child(1), ctx.Expr, isUniversal)) {
        return IGraphTransformer::TStatus::Error;
    }

    if (isUniversal) {
        input->SetTypeAnn(ctx.Expr.MakeType<TUniversalExprType>());
        return IGraphTransformer::TStatus::Ok;
    }

    if (input->Child(1)->Content()) {
        ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(input->Child(1)->Pos()), "Window reference is not supported"));
        return IGraphTransformer::TStatus::Error;
    }

    if (input->Child(2)->GetTypeAnn() && input->Child(2)->GetTypeAnn()->GetKind() == ETypeAnnotationKind::Universal) {
        input->SetTypeAnn(input->Child(2)->GetTypeAnn());
        return IGraphTransformer::TStatus::Ok;
    }

    if (!EnsureTuple(*input->Child(2), ctx.Expr)) {
        return IGraphTransformer::TStatus::Error;
    }

    for (const auto& x : input->Child(2)->Children()) {
        if (!x->IsCallable({"YqlGroup", "PgGroup"})) {
            ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(x->Pos()), "Expected YqlGroup or PgGroup"));
            return IGraphTransformer::TStatus::Error;
        }
    }

    if (input->Child(3)->GetTypeAnn() && input->Child(3)->GetTypeAnn()->GetKind() == ETypeAnnotationKind::Universal) {
        input->SetTypeAnn(input->Child(3)->GetTypeAnn());
        return IGraphTransformer::TStatus::Ok;
    }

    if (!EnsureTuple(*input->Child(3), ctx.Expr)) {
        return IGraphTransformer::TStatus::Error;
    }

    for (const auto& x : input->Child(3)->Children()) {
        if (!x->IsCallable({"YqlSort", "PgSort"})) {
            ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(x->Pos()), "Expected YqlSort or PgSort"));
            return IGraphTransformer::TStatus::Error;
        }
    }

    if (input->Child(4)->GetTypeAnn() && input->Child(4)->GetTypeAnn()->GetKind() == ETypeAnnotationKind::Universal) {
        input->SetTypeAnn(input->Child(4)->GetTypeAnn());
        return IGraphTransformer::TStatus::Ok;
    }

    if (!EnsureTuple(*input->Child(4), ctx.Expr)) {
        return IGraphTransformer::TStatus::Error;
    }

    bool hasType = false;
    bool hasFrom = false;
    bool hasTo = false;
    bool hasFromValue = false;
    bool hasToValue = false;
    bool needFromValue = false;
    bool needToValue = false;

    for (const auto& x : input->Child(4)->Children()) {
        if (!EnsureTupleMinSize(*x, 1, ctx.Expr)) {
            return IGraphTransformer::TStatus::Error;
        }

        bool isUniversal;
        if (!EnsureAtomOrUniversal(x->Head(), ctx.Expr, isUniversal)) {
            return IGraphTransformer::TStatus::Error;
        }

        if (isUniversal) {
            input->SetTypeAnn(ctx.Expr.MakeType<TUniversalExprType>());
            return IGraphTransformer::TStatus::Ok;
        }

        auto optionName = x->Head().Content();
        if (optionName == "exclude") {
            ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(x->Pos()), "Excludes are not supported"));
            return IGraphTransformer::TStatus::Error;
        } else if (optionName == "from_value" || optionName == "to_value") {
            hasFromValue = hasFromValue || (optionName == "from_value");
            hasToValue = hasToValue || (optionName == "to_value");
            if (!EnsureTupleSize(*x, 2, ctx.Expr)) {
                return IGraphTransformer::TStatus::Error;
            }

            if (x->Tail().GetTypeAnn() && x->Tail().GetTypeAnn()->GetKind() == ETypeAnnotationKind::Universal) {
                input->SetTypeAnn(x->Tail().GetTypeAnn());
                return IGraphTransformer::TStatus::Ok;
            }

            if (!x->Tail().IsCallable("Int32")) {
                ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(x->Pos()), "Expected Int32 as frame offset"));
                return IGraphTransformer::TStatus::Error;
            }

            auto val = FromString<i32>(x->Tail().Head().Content());
            if (val < 0) {
                ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(x->Pos()), "Expected non-negative value as frame offset"));
                return IGraphTransformer::TStatus::Error;
            }
        } else if (optionName == "type") {
            hasType = true;
            if (!EnsureTupleSize(*x, 2, ctx.Expr)) {
                return IGraphTransformer::TStatus::Error;
            }

            if (!EnsureAtom(x->Tail(), ctx.Expr)) {
                return IGraphTransformer::TStatus::Error;
            }

            auto type = x->Tail().Content();
            if (!IsIn({"rows", "range"}, type)) {
                ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(x->Pos()), TStringBuilder() << "Unsupported frame type: " << type));
                return IGraphTransformer::TStatus::Error;
            }
        } else if (optionName == "from" || optionName == "to") {
            hasFrom = hasFrom || (optionName == "from");
            hasTo = hasTo || (optionName == "to");
            if (!EnsureTupleSize(*x, 2, ctx.Expr)) {
                return IGraphTransformer::TStatus::Error;
            }

            if (!EnsureAtom(x->Tail(), ctx.Expr)) {
                return IGraphTransformer::TStatus::Error;
            }

            auto bound = x->Tail().Content();
            if (!(bound == "up" || bound == "p" || bound == "c" || bound == "f" || bound == "uf")) {
                ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(x->Pos()), TStringBuilder() << "Unsupported frame bound: " << bound));
                return IGraphTransformer::TStatus::Error;
            }

            if (bound == "p" || bound == "f") {
                needFromValue = needFromValue || (optionName == "from");
                needToValue = needToValue || (optionName == "to");
            }

            if (optionName == "from" && bound == "uf") {
                ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(x->Pos()), "Unbounded following is unsupported as start offset"));
                return IGraphTransformer::TStatus::Error;
            }

            if (optionName == "to" && bound == "up") {
                ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(x->Pos()), "Unbounded preceding is unsupported as end offset"));
                return IGraphTransformer::TStatus::Error;
            }
        } else {
            ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(x->Pos()), TStringBuilder() << "Unknown option: " << optionName));
            return IGraphTransformer::TStatus::Error;
        }
    }

    if (hasType) {
        if (!hasFrom || !hasTo) {
            ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(input->Pos()), "Missing offset specification in the frame"));
            return IGraphTransformer::TStatus::Error;
        }
    } else {
        if (hasFrom || hasTo) {
            ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(input->Pos()), "Unexpected offset specification in the frame"));
            return IGraphTransformer::TStatus::Error;
        }
    }

    if (needFromValue != hasFromValue || needToValue != hasToValue) {
        ctx.Expr.AddError(TIssue(ctx.Expr.GetPosition(input->Pos()), "Wrong offset value in the frame"));
        return IGraphTransformer::TStatus::Error;
    }

    input->SetTypeAnn(ctx.Expr.MakeType<TUnitExprType>());
    return IGraphTransformer::TStatus::Ok;
}

}
