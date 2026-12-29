#include "kqp_opt_log_fulltext_index.h"
#include "kqp_opt_log_index_read.h"
#include "kqp_opt_log_impl.h"
#include "kqp_opt_log_rules.h"

#include <ydb/core/base/fulltext.h>
#include <ydb/core/base/fulltext_regex.h>
#include <ydb/core/base/table_index.h>
#include <ydb/core/kqp/common/kqp_expr_helpers.h>
#include <ydb/core/kqp/common/kqp_yql.h>
#include <ydb/core/kqp/common/simple/user_request_context.h>
#include <ydb/core/kqp/provider/yql_kikimr_provider_impl.h>
#include <ydb/core/kqp/provider/yql_kikimr_settings.h>

#include <yql/essentials/core/yql_expr_constraint.h>
#include <yql/essentials/core/yql_expr_type_annotation.h>
#include <yql/essentials/core/yql_opt_utils.h>

#include <util/generic/algorithm.h>

#include <algorithm>
#include <vector>

namespace NKikimr::NKqp::NOpt {

using namespace NYql;
using namespace NYql::NNodes;

namespace {

const TDataExprType* ParameterDataType(const TExprBase& exprBase) {
    const auto parameter = exprBase.Maybe<TCoParameter>();
    if (!parameter) {
        return nullptr;
    }

    const auto type = parameter.Cast().Ref().GetTypeAnn();
    if (!type || type->GetKind() != ETypeAnnotationKind::Data) {
        return nullptr;
    }

    return type->Cast<TDataExprType>();
}

bool StringOrAtomOrParameter(const TExprBase& exprBase) {
    auto expr = exprBase.Maybe<TCoJust>() ? exprBase.Maybe<TCoJust>().Cast().Input() : exprBase;
    if (expr.Maybe<TCoString>() || expr.Maybe<TCoUtf8>() || expr.Maybe<TCoAtom>()) {
        return true;
    }

    const auto* type = ParameterDataType(expr);
    return type && (type->GetSlot() == EDataSlot::String || type->GetSlot() == EDataSlot::Utf8);
}

bool FulltextQueryExpression(const TExprBase& exprBase) {
    auto expr = exprBase.Maybe<TCoJust>() ? exprBase.Cast<TCoJust>().Input() : exprBase;
    const auto type = expr.Ref().GetTypeAnn();
    if (!type || type->GetKind() != ETypeAnnotationKind::Data) {
        return false;
    }

    const auto slot = type->Cast<TDataExprType>()->GetSlot();
    return (slot == EDataSlot::String || slot == EDataSlot::Utf8)
        && !expr.Ref().HasSideEffects()
        && IsKqpCompletePureExpr(expr)
        && !FindNode(expr.Ptr(), [](const auto& node) {
            return TCoNonDeterministicBase::Match(node.Get()) && !IsQueryBoundNonDeterministic(*node);
        });
}

bool FloatingPointOrParameter(const TExprBase& exprBase) {
    auto unwrapped = exprBase.Maybe<TCoJust>() ? exprBase.Maybe<TCoJust>().Cast().Input() : exprBase;
    if (unwrapped.Maybe<TCoDouble>() || unwrapped.Maybe<TCoFloat>()) {
        return true;
    }

    const auto* type = ParameterDataType(unwrapped);
    return type && (type->GetSlot() == EDataSlot::Double || type->GetSlot() == EDataSlot::Float);
}

TExprNode::TPtr BuildRegexPostfilter(TExprContext& ctx, TPositionHandle pos, TExprNode::TPtr pattern, TExprNode::TPtr text) {
    auto config = ctx.NewList(pos, {pattern, ctx.NewCallable(pos, "Null", {})});
    auto grep = ctx.NewCallable(pos, "Udf", {ctx.NewAtom(pos, "Re2.Grep"), config});
    return ctx.NewCallable(pos, "Apply", {grep, text});
}

TExprNode::TPtr BuildWildcardPostfilter(TExprContext& ctx, TPositionHandle pos, TExprNode::TPtr pattern,
    TExprNode::TPtr column, bool caseSensitive)
{
    auto patternExpr = ctx.Builder(pos)
        .Callable("Apply")
            .Callable(0, "Udf")
                .Atom(0, "Re2.PatternFromLike")
            .Seal()
            .Add(1, pattern)
        .Seal()
        .Build();

    auto optionsExpr = ctx.Builder(pos)
        .Callable("NamedApply")
            .Callable(0, "Udf")
                .Atom(0, "Re2.Options")
            .Seal()
            .List(1)
            .Seal()
            .Callable(2, "AsStruct")
                .List(0)
                    .Atom(0, "CaseSensitive")
                    .Callable(1, "Bool")
                        .Atom(0, caseSensitive ? "true" : "false", TNodeFlags::Default)
                    .Seal()
                .Seal()
            .Seal()
        .Seal()
        .Build();

    return ctx.Builder(pos)
        .Callable("Apply")
            .Callable(0, "AssumeStrict")
                .Callable(0, "Udf")
                    .Atom(0, "Re2.Match")
                    .List(1)
                        .Add(0, patternExpr)
                        .Add(1, optionsExpr)
                    .Seal()
                .Seal()
            .Seal()
            .Add(1, column)
        .Seal()
        .Build();
}

struct TFulltextMatchContext {
    TString Column;
    const Ydb::Table::FulltextIndexSettings::Analyzers* Analyzers = nullptr;
    const TExprNode* Row = nullptr;
    bool EnableRegex = false;
    TVector<TString> PrefixColumns;
    TVector<std::pair<TString, TExprNode::TPtr>> PrefixValues;

    bool HasNgrams() const {
        return Analyzers->use_filter_ngram() || Analyzers->use_filter_edge_ngram();
    }
};

enum class EQueryPriority {
    Pattern,
    Wildcard,
    FreeText,
};

struct TFulltextQuery {
    TExprNode::TPtr Node;
    TExprNode::TPtr Column;
    TExprNode::TPtr Text;
    TExprNode::TPtr Query;
    TExprNode::TPtr NamedOptions;
    std::optional<char> Escape;
    TStringBuf PatternMode;
    // A cast to Utf8 lets regex use String index postings.
    bool ValidatesUtf8 = false;
    TExprNode::TPtr RegexGrep;

    bool IsScoreQuery() const {
        return Node->Content() == "FulltextScore";
    }

    bool IsMatchQuery() const {
        return Node->Content() == "FulltextMatch";
    }

    EQueryPriority Priority() const {
        if (PatternMode == "REGEX" || (!IsMatchQuery() && !IsScoreQuery())) {
            return EQueryPriority::Pattern;
        }

        return PatternMode.empty() ? EQueryPriority::FreeText : EQueryPriority::Wildcard;
    }

    std::optional<TString> ReadMode() const {
        if (!NamedOptions) {
            return TString();
        }

        for (const auto& child : NamedOptions->Children()) {
            auto arg = TExprBase(child).Cast<TCoNameValueTuple>();
            if (arg.Name().StringValue() == "Mode") {
                const auto literal = arg.Value().Cast();
                TString value;
                if (!ExtractLiteral(literal.Ptr(), value)) {
                    return std::nullopt;
                }
                value.to_lower();
                // Existing modes accept a plain String literal.
                if (value != "regex" && !literal.Maybe<TCoString>()) {
                    return std::nullopt;
                }
                return value;
            }
        }

        return TString();
    }

    TStringBuf RegexModeError(const TFulltextMatchContext& context) const {
        if (PatternMode != "REGEX" || !NamedOptions) {
            return {};
        }
        if (IsScoreQuery()) {
            return " FulltextScore does not support Regex mode.";
        }
        if (!context.EnableRegex) {
            return " FulltextMatch Regex mode is disabled.";
        }
        if (!context.HasNgrams()) {
            return " FulltextMatch Regex mode requires an n-gram index.";
        }
        if (NamedOptions->ChildrenSize() != 1) {
            return " FulltextMatch Regex mode accepts no other named options.";
        }

        return {};
    }

    bool IsValid(const TFulltextMatchContext* matchContext = nullptr) const {
        if (!Node || !Column || !Query || !FulltextQueryExpression(TExprBase(Query))) {
            return false;
        }

        const auto member = TExprBase(Column).Maybe<TCoMember>();
        if (!member) {
            return false;
        }

        if (matchContext && (member.Cast().Name().Value() != matchContext->Column ||
            member.Cast().Struct().Raw() != matchContext->Row ||
            (PatternMode == "ILIKE" && !matchContext->Analyzers->use_filter_lowercase())))
        {
            return false;
        }

        return HasValidNamedOptions();
    }

    operator bool() const {
        return Node != nullptr;
    }

private:
    bool HasValidNamedOptions() const {
        if (!NamedOptions) {
            return true;
        }

        for (const auto& arg : NamedOptions->Children()) {
            const auto option = TExprBase(arg).Cast<TCoNameValueTuple>();
            const auto name = option.Name().StringValue();
            // Reject internal settings (ItemsLimit, SkipLimit, PrefixColumn, AllowProbe, etc.).
            const bool supported = name == TKqpReadTableFullTextIndexSettings::ModeSettingName ||
                name == TKqpReadTableFullTextIndexSettings::BFactorSettingName ||
                name == TKqpReadTableFullTextIndexSettings::K1FactorSettingName ||
                name == TKqpReadTableFullTextIndexSettings::DefaultOperatorSettingName ||
                name == TKqpReadTableFullTextIndexSettings::MinimumShouldMatchSettingName;
            if (!supported) {
                return false;
            }

            const TExprBase value = option.Value().Cast();

            if ((name == TKqpReadTableFullTextIndexSettings::BFactorSettingName
                    || name == TKqpReadTableFullTextIndexSettings::K1FactorSettingName)
                && !FloatingPointOrParameter(value))
            {
                return false;
            }

            if ((name == TKqpReadTableFullTextIndexSettings::DefaultOperatorSettingName
                    || name == TKqpReadTableFullTextIndexSettings::MinimumShouldMatchSettingName)
                && !StringOrAtomOrParameter(value))
            {
                return false;
            }
        }

        return true;
    }
};

TFulltextQuery ParseFulltextCall(const TExprNode::TPtr& node, TExprContext& ctx) {
    if (!EnsureArgsCount(*node, 2, ctx)) {
        return {};
    }

    TExprNode::TPtr positionalArgs = node;
    TExprNode::TPtr namedOptions;
    if (node->Head().GetTypeAnn()->GetKind() == ETypeAnnotationKind::Tuple) {
        positionalArgs = node->Child(0);
        namedOptions = node->Child(1);
    }

    return {.Node = node, .Column = positionalArgs->HeadPtr(), .Text = positionalArgs->HeadPtr(),
        .Query = positionalArgs->Child(1), .NamedOptions = namedOptions};
}

TFulltextQuery ParsePatternPredicate(const TExprNode::TPtr& node, bool enableRegex) {
    if (const auto like = TryParseLikeExpression(node)) {
        return {.Node = node, .Column = like->Column, .Query = like->Pattern,
            .Escape = like->Escape, .PatternMode = like->CaseSensitive ? "LIKE" : "ILIKE"};
    }

    TStringBuf mode;
    if (node->Content() == "StartsWith") {
        mode = "STARTS_WITH";
    } else if (node->Content() == "EndsWith") {
        mode = "ENDS_WITH";
    } else if (node->Content() == "StringContains") {
        mode = "CONTAINS";
    } else if (node->Content() == "==") {
        mode = "EXACT";
    }

    if (!mode.empty()) {
        return {.Node = node, .Column = node->HeadPtr(), .Query = node->TailPtr(), .PatternMode = mode};
    }

    if (enableRegex) {
        if (const auto regex = TryParseRegexExpression(node)) {
            return {.Node = node, .Column = regex->Column, .Query = regex->Pattern,
                .PatternMode = "REGEX", .ValidatesUtf8 = regex->ValidatesUtf8, .RegexGrep = regex->Grep};
        }
    }

    return {};
}

TFulltextQuery MatchFulltextQuery(const TExprNode::TPtr& node, TExprContext& ctx,
    const TFulltextMatchContext* matchContext = nullptr)
{
    auto query = node->Content() == "FulltextMatch" || node->Content() == "FulltextScore"
        ? ParseFulltextCall(node, ctx)
        : ParsePatternPredicate(node, matchContext && matchContext->EnableRegex);
    if (!query) {
        return {};
    }

    query.Column = MemberColumn(query.Column, &query.ValidatesUtf8);
    if (!query.NamedOptions || !matchContext) {
        return query;
    }

    const auto mode = query.ReadMode();
    if (!mode) {
        return query.IsMatchQuery() && matchContext->HasNgrams() ? TFulltextQuery{} : query;
    }

    if (*mode == "regex") {
        query.PatternMode = "REGEX";
        if (query.IsMatchQuery()) {
            query.RegexGrep = node;
        }
    } else if (*mode == "wildcard" && query.IsMatchQuery() && matchContext->HasNgrams()) {
        query.PatternMode = matchContext->Analyzers->use_filter_lowercase() ? "ILIKE" : "LIKE";
    }

    return query;
}

} // anonymous namespace

std::optional<THybridFulltextScore> ParseHybridFulltextScore(const TExprNode::TPtr& node, TExprContext& ctx,
    TStringBuf branchId, TString& error)
{
    auto score = MatchFulltextQuery(node, ctx);
    if (score.NamedOptions) {
        for (const auto& arg : score.NamedOptions->Children()) {
            const auto option = TExprBase(arg).Cast<TCoNameValueTuple>();
            const auto name = option.Name().StringValue();
            const TExprBase value = option.Value().Cast();

            if (name == TKqpReadTableFullTextIndexSettings::BFactorSettingName
                || name == TKqpReadTableFullTextIndexSettings::K1FactorSettingName)
            {
                if (!FloatingPointOrParameter(value)) {
                    error = TStringBuilder() << "FullTextScore named argument '" << name << "' (" << branchId
                        << ") must be a Float or Double literal or parameter";
                    return std::nullopt;
                }
            } else if (name == TKqpReadTableFullTextIndexSettings::DefaultOperatorSettingName
                || name == TKqpReadTableFullTextIndexSettings::MinimumShouldMatchSettingName)
            {
                if (!StringOrAtomOrParameter(value)) {
                    error = TStringBuilder() << "FullTextScore named argument '" << name << "' (" << branchId
                        << ") must be a string literal or parameter";
                    return std::nullopt;
                }
            } else {
                error = TStringBuilder() << "unsupported FullTextScore named argument '" << name << "' (" << branchId
                    << "); supported arguments are DefaultOperator, MinimumShouldMatch, K1, and B";
                return std::nullopt;
            }
        }
    }

    if (!score.IsValid()) {
        error = TStringBuilder() << "the first argument of FullTextScore (" << branchId << ") must reference a table column";
        return std::nullopt;
    }

    const auto member = TExprBase(score.Column).Cast<TCoMember>();
    return THybridFulltextScore{member.Name().StringValue(), score.Query, score.NamedOptions};
}

TVector<TCoNameValueTuple> BuildFulltextNamedSettings(const TExprNode::TPtr& namedOptions, TExprContext& ctx, TPositionHandle pos) {
    TVector<TCoNameValueTuple> settings;
    if (!namedOptions) {
        return settings;
    }

    settings.reserve(namedOptions->ChildrenSize());
    for (const auto& arg : namedOptions->Children()) {
        const auto nameValueTuple = TExprBase(arg).Cast<TCoNameValueTuple>();
        const TExprBase value = nameValueTuple.Value().Cast();
        settings.push_back(Build<TCoNameValueTuple>(ctx, pos)
            .Name<TCoAtom>()
                .Value(nameValueTuple.Name().StringValue())
                .Build()
            .Value(value)
            .Done());
    }

    return settings;
}

namespace {

using TPrefixBindings = TVector<std::pair<TString, TExprNode::TPtr>>;

struct TFulltextPredicates {
    TNodeOnNodeOwnedMap Replaces;
    std::vector<TFulltextQuery> Queries;
    TPrefixBindings PrefixBindings;
    bool HasErrors = false;
    // All skipped posting terms are guaranteed to be rechecked by residual filters.
    bool AllowProbe = false;

    TVector<TCoNameValueTuple> BuildSettings(TExprContext& ctx, TPositionHandle pos) const {
        auto settings = BuildFulltextNamedSettings(Queries.front().NamedOptions, ctx, pos);

        if (AllowProbe) {
            settings.push_back(Build<TCoNameValueTuple>(ctx, pos)
                .Name().Build(TKqpReadTableFullTextIndexSettings::AllowProbeSettingName).Done());
        }

        for (const auto& [column, value] : PrefixBindings) {
            settings.push_back(Build<TCoNameValueTuple>(ctx, pos)
                .Name<TCoAtom>()
                    .Value(TKqpReadTableFullTextIndexSettings::PrefixColumnSettingName)
                    .Build()
                .Value<TExprList>()
                    .Add<TCoAtom>().Value(column).Build()
                    .Add(TExprBase(value))
                    .Build()
                .Done());
        }

        return settings;
    }
};

TExprNode::TPtr FindScore(const TExprNode::TPtr& node) {
    if (node->IsCallable("FulltextScore")) {
        return node;
    }

    if (node->IsCallable("Member") && node->Head().IsCallable("AsStruct")) {
        const auto field = GetSetting(node->Head(), node->Tail().Content());
        if (field && field->Tail().IsCallable("FulltextScore")) {
            return field->TailPtr();
        }
    }

    return nullptr;
}

void VisitRequiredPredicates(const TExprNode::TPtr& node, const TExprVisitPtrFunc& visit,
    TNodeSet& visitedNodes, TExprNode::TPtr& scoreRestriction)
{
    if (!visitedNodes.emplace(node.Get()).second || (visit && !visit(node))) {
        return;
    }

    if (node->Content() == "OptionalIf") {
        auto optionalIf = TExprBase(node).Cast<TCoOptionalIf>();
        VisitRequiredPredicates(optionalIf.Predicate().Ptr(), visit, visitedNodes, scoreRestriction);
        return;
    }

    if (node->Content() == "AsStruct") {
        auto asStruct = TExprBase(node).Cast<TCoAsStruct>();
        for (auto child : asStruct) {
            VisitRequiredPredicates(child.Item(1).Ptr(), visit, visitedNodes, scoreRestriction);
        }
        return;
    }

    if (node->Content() == ">" || node->Content() == "<") {
        auto compare = TExprBase(node).Cast<TCoCompare>();
        const bool reversed = node->Content() == "<";
        const auto zero = reversed ? compare.Left() : compare.Right();
        if (zero.Maybe<TCoIntegralCtor>() && zero.Cast<TCoIntegralCtor>().Literal().Value() == "0") {
            const auto value = reversed ? compare.Right() : compare.Left();
            if (const auto score = FindScore(value.Ptr())) {
                scoreRestriction = node;
                VisitRequiredPredicates(score, visit, visitedNodes, scoreRestriction);
            }
        }
        return;
    }

    for (const auto& child : node->Children()) {
        VisitRequiredPredicates(child, visit, visitedNodes, scoreRestriction);
    }
}

struct TFulltextUsage {
    ui64 MatchCount = 0;
    ui64 ScoreCount = 0;
    ui64 RegexMatchCount = 0;
    bool HasRegex = false;
    TStringBuf RegexError;
};

TFulltextUsage InspectFulltextUsage(const TExprBase& body, const TFulltextMatchContext& matchContext,
    const auto& matchQuery, TNodeOnNodeOwnedMap& replaces, TExprContext& ctx)
{
    TFulltextUsage usage;
    VisitExpr(body.Ptr(), [&](const TExprNode::TPtr& expr) {
        const auto* match = matchQuery(expr);
        if (!match) {
            return true;
        }

        if (usage.RegexError.empty()) {
            usage.RegexError = match->RegexModeError(matchContext);
        }

        if (match->PatternMode == "REGEX" && matchContext.HasNgrams()) {
            usage.HasRegex = true;
            if (match->IsMatchQuery()) {
                ++usage.RegexMatchCount;
                replaces.emplace(expr.Get(), BuildRegexPostfilter(ctx, body.Pos(), match->Query, match->Text));
            }
        }

        if (match->IsScoreQuery()) {
            ++usage.ScoreCount;
        } else if (match->IsMatchQuery()) {
            ++usage.MatchCount;
        }

        return false;
    });

    return usage;
}

struct TFulltextRestrictions {
    bool HasScoreRestriction = true;
    bool RegexWithoutNgrams = false;
};

TFulltextRestrictions CollectFulltextConjuncts(const TExprBase& body, const TFulltextMatchContext& matchContext,
    bool hasRegex, const THashSet<TString>& prefixColumns, const auto& matchQuery, TFulltextPredicates& result,
    TExprContext& ctx)
{
    // Regex can restrict the read only from a required filter predicate.
    if (hasRegex && !IsPredicateFlatMap(body.Ref())) {
        return {};
    }

    static const THashSet<TString> AllowedFulltextExprs = {
        "And", "Member", "OptionalIf", "Just", "AsStruct", ">", "<",
    };

    bool replacesScore = false;
    bool regexWithoutNgrams = false;
    TExprNode::TPtr scoreRestriction;
    TNodeSet visitedNodes;
    VisitRequiredPredicates(hasRegex ? body.Ref().HeadPtr() : body.Ptr(), [&](const TExprNode::TPtr& expr) {
        TryExtractPrefixValues(expr, prefixColumns, result.PrefixBindings, matchContext.Row);

        const auto* match = matchQuery(expr);
        if (!match) {
            return (hasRegex ? expr->IsCallable({"And", "Just", ">", "<"}) : AllowedFulltextExprs.contains(expr->Content()))
                || (expr->IsCallable("Coalesce") && expr->ChildrenSize() == 2 && IsFalseBool(expr->Tail()));
        }

        if (match->PatternMode == "REGEX" && !match->NamedOptions && !matchContext.HasNgrams()) {
            // Another conjunct can drive the read with regex as a postfilter.
            regexWithoutNgrams = true;
            return false;
        }

        if (match->IsScoreQuery()) {
            auto relevance = Build<TCoMember>(ctx, match->Query->Pos())
                .Name().Build(NTableIndex::NFulltext::FullTextRelevanceColumn)
                .Struct(TExprBase(match->Column).Cast<TCoMember>().Struct())
                .Done();
            result.Replaces.emplace(match->Node.Get(), relevance.Ptr());
            replacesScore = true;
        }

        if (match->IsMatchQuery() && match->PatternMode != "REGEX") {
            auto postfilter = match->PatternMode.empty()
                ? Build<TCoBool>(ctx, body.Pos()).Literal().Build("true").Done().Ptr()
                : BuildWildcardPostfilter(ctx, body.Pos(), match->Query, match->Column,
                    !matchContext.Analyzers->use_filter_lowercase());
            result.Replaces.emplace(match->Node.Get(), postfilter);
        }

        result.Queries.push_back(*match);
        return false;
    }, visitedNodes, scoreRestriction);

    if (scoreRestriction) {
        auto satisfied = Build<TCoBool>(ctx, body.Pos()).Literal().Build("true").Done().Ptr();
        result.Replaces.emplace(scoreRestriction.Get(), satisfied);
    }

    return {.HasScoreRestriction = !replacesScore || scoreRestriction != nullptr, .RegexWithoutNgrams = regexWithoutNgrams};
}

TStringBuf GetFulltextPredicateError(const TFulltextMatchContext& matchContext, const TFulltextPredicates& result,
    const TFulltextUsage& usage, const TFulltextRestrictions& restrictions, size_t prefixCount)
{
    ui64 ordinaryMatches = 0;
    bool hasNamedMatchOptions = false;
    for (const auto& query : result.Queries) {
        if (query.IsMatchQuery() && query.Priority() == EQueryPriority::FreeText) {
            ++ordinaryMatches;
            hasNamedMatchOptions |= query.NamedOptions && query.NamedOptions->ChildrenSize() != 0;
        }
    }

    if (!usage.RegexError.empty()) {
        return usage.RegexError;
    }
    if (usage.ScoreCount >= 1 && usage.MatchCount >= 1) {
        return " Multiple fulltext predicates in a single read are not supported.";
    }
    if (usage.ScoreCount > 1) {
        return " Multiple fulltext score predicates in a single read are not supported.";
    }
    if (ordinaryMatches > 1 && hasNamedMatchOptions) {
        return " Multiple fulltext match predicates with named options are not supported.";
    }
    if (ordinaryMatches > 1 && matchContext.Analyzers->tokenizer() == Ydb::Table::FulltextIndexSettings::KEYWORD) {
        return " Multiple fulltext match predicates with the keyword tokenizer are not supported.";
    }
    if (result.Queries.empty() && (!usage.HasRegex || usage.MatchCount != usage.RegexMatchCount || usage.ScoreCount)) {
        return restrictions.RegexWithoutNgrams ? " Regex index search requires an n-gram index."
            : " FulltextMatch/FulltextScore node is not reachable by conjunctions.";
    }
    if (usage.ScoreCount > 0 && !restrictions.HasScoreRestriction) {
        return " Score restriction is not found in the predicate. It's required to put FulltextScore() > 0 constraint in the where clause.";
    }
    if (result.PrefixBindings.size() < prefixCount) {
        return " Prefixed fulltext index requires an equality predicate (column = <value>) on every prefix column.";
    }

    return {};
}

void ReportFulltextPredicateError(TExprContext& ctx, TPositionHandle pos, TStringBuf indexName, TStringBuf explain) {
    auto message = TStringBuilder{} << "Unsupported index access, index name: " << indexName << ". " << explain;
    TIssue baseIssue{ctx.GetPosition(pos), message};
    SetIssueCode(EYqlIssueCode::TIssuesIds_EIssueCode_KIKIMR_BAD_REQUEST, baseIssue);

    TIssue subIssue{ctx.GetPosition(pos), TStringBuilder{} << "Unsupported predicate is used to access index: " << indexName};
    SetIssueCode(EYqlIssueCode::TIssuesIds_EIssueCode_KIKIMR_WRONG_INDEX_USAGE, subIssue);
    baseIssue.AddSubIssue(MakeIntrusive<TIssue>(std::move(subIssue)));
    ctx.AddError(baseIssue);
}

TPrefixBindings OrderPrefixBindings(const TPrefixBindings& bindings, const TVector<TString>& prefixColumns) {
    THashMap<TString, TExprNode::TPtr> byName;
    for (const auto& [name, value] : bindings) {
        byName[name] = value;
    }

    // Posting-table keys use index column order.
    TPrefixBindings ordered;
    ordered.reserve(prefixColumns.size());
    for (const auto& column : prefixColumns) {
        ordered.emplace_back(column, byName.at(column));
    }

    return ordered;
}

TFulltextPredicates MatchFulltextPredicates(const TExprBase& body, TExprContext& ctx, TStringBuf indexName,
    const TFulltextMatchContext& matchContext)
{
    TFulltextPredicates result;
    result.PrefixBindings = matchContext.PrefixValues;
    const THashSet<TString> prefixColumns{matchContext.PrefixColumns.begin(), matchContext.PrefixColumns.end()};

    THashMap<const TExprNode*, TFulltextQuery> matchedQueries;
    auto matchQuery = [&](const TExprNode::TPtr& expr) -> const TFulltextQuery* {
        auto [it, inserted] = matchedQueries.try_emplace(expr.Get());
        if (inserted) {
            auto query = MatchFulltextQuery(expr, ctx, &matchContext);
            if (query.IsValid(&matchContext)) {
                it->second = std::move(query);
            }
        }

        return it->second ? &it->second : nullptr;
    };

    const auto usage = InspectFulltextUsage(body, matchContext, matchQuery, result.Replaces, ctx);
    const auto restrictions = CollectFulltextConjuncts(body, matchContext, usage.HasRegex, prefixColumns, matchQuery, result, ctx);
    const auto explain = GetFulltextPredicateError(matchContext, result, usage, restrictions, prefixColumns.size());
    if (!explain.empty()) {
        ReportFulltextPredicateError(ctx, body.Pos(), indexName, explain);
        result.HasErrors = true;
    } else if (!prefixColumns.empty()) {
        result.PrefixBindings = OrderPrefixBindings(result.PrefixBindings, matchContext.PrefixColumns);
    }

    return result;
}

// Full-key points and short integer intervals bound the number of document reads.
bool IsSmallRegexPrimaryRange(const IPredicateRangeExtractor::TBuildResult& range,
    const TKikimrTableDescription& table, TMaybe<size_t> rangeLimit)
{
    const auto& keys = table.Metadata->KeyColumnNames;
    constexpr size_t maxKeys = 16;
    // The extractor can widen a point set to a full range when its own limit is exceeded.
    if (!range.ExpectedMaxRanges || *range.ExpectedMaxRanges > Min(maxKeys, rangeLimit.GetOrElse(maxKeys))
        || range.UsedPrefixLen != keys.size()) {
        return false;
    }

    if (range.PointPrefixLen == keys.size()) {
        return true;
    }

    if (*range.ExpectedMaxRanges != 1 || range.PointPrefixLen + 1 != keys.size() || !range.LiteralRange
        || range.LiteralRange->Left.Columns.size() != keys.size() || range.LiteralRange->Right.Columns.size() != keys.size()) {
        return false;
    }

    const auto* type = RemoveOptionalType(table.GetColumnType(keys.back()));
    if (type->GetKind() != ETypeAnnotationKind::Data) {
        return false;
    }

    const auto* keyType = type->Cast<TDataExprType>();
    const auto slot = keyType->GetSlot();
    if (slot != EDataSlot::Int32 && slot != EDataSlot::Uint32 && slot != EDataSlot::Int64 && slot != EDataSlot::Uint64) {
        return false;
    }

    const auto& from = range.LiteralRange->Left.Columns.back();
    const auto& to = range.LiteralRange->Right.Columns.back();
    if (!from || !to || !from->GetTypeAnn() || !to->GetTypeAnn()
        || !IsSameAnnotation(*from->GetTypeAnn(), *keyType) || !IsSameAnnotation(*to->GetTypeAnn(), *keyType)) {
        return false;
    }

    if (from->IsCallable(keyType->GetName()) && to->IsCallable(keyType->GetName())) {
        const auto orderedValue = [&](const TExprNode& literal) -> ui64 {
            const auto value = literal.Head().Content();
            // Flip the sign bit to compare signed bounds without overflow.
            return IsDataTypeSigned(slot) ? static_cast<ui64>(FromString<i64>(value)) ^ (ui64{1} << 63)
                : FromString<ui64>(value);
        };
        const ui64 lo = orderedValue(*from);
        const ui64 hi = orderedValue(*to);
        return hi < lo || hi - lo < maxKeys;
    }

    // BETWEEN $id AND $id + a small nonnegative offset. Overflow gives an empty interval.
    if (from->IsCallable("Parameter") && to->IsCallable("+")) {
        for (size_t i = 0; i < 2; ++i) {
            const auto* base = to->Child(i);
            const auto* offset = to->Child(1 - i);
            ui64 distance;
            if (base->IsCallable("Parameter") && base->Head().Content() == from->Head().Content()
                && offset->IsCallable(keyType->GetName()) && TryFromString(offset->Head().Content(), distance) && distance < maxKeys) {
                return true;
            }
        }
    }

    return false;
}

TExprNode::TPtr BuildPrefixFilter(TPositionHandle pos, const TPrefixBindings& bindings, TExprContext& ctx) {
    if (bindings.empty()) {
        return {};
    }

    // Restore prefix predicates from the index-key ranges.
    auto row = ctx.NewArgument(pos, "scanRow");
    TExprNode::TListType predicates;
    for (const auto& [column, value] : bindings) {
        auto member = Build<TCoMember>(ctx, pos).Struct(row).Name().Build(column).Done();
        predicates.push_back(ctx.NewCallable(pos, "==", {member.Ptr(), value}));
    }

    auto predicate = ctx.NewCallable(pos, "Coalesce", {
        ctx.NewCallable(pos, "And", std::move(predicates)),
        Build<TCoBool>(ctx, pos).Literal().Build("false").Done().Ptr()});
    return ctx.NewLambda(pos, ctx.NewArguments(pos, {row}), ctx.NewCallable(pos, "OptionalIf", {predicate, row}));
}

TExprNode::TPtr BuildFullPrimaryRange(TPositionHandle pos, const TKikimrTableDescription& tableDesc, TExprContext& ctx) {
    TExprNode::TListType boundaryItems;
    for (const auto& key : tableDesc.Metadata->KeyColumnNames) {
        const auto* type = ctx.MakeType<TOptionalExprType>(tableDesc.GetColumnType(key));
        boundaryItems.push_back(ctx.NewCallable(pos, "Nothing", {ExpandType(pos, *type, ctx)}));
    }

    boundaryItems.push_back(Build<TCoInt32>(ctx, pos).Literal().Build("0").Done().Ptr());
    auto boundary = ctx.NewList(pos, std::move(boundaryItems));
    return ctx.NewCallable(pos, "AsRange", {ctx.NewList(pos, {boundary, boundary})});
}

struct TFallbackRanges {
    TExprNode::TPtr Range;
    TKqpReadTableExplainPrompt Prompt;
    bool PreferPrimary = false;
};

TFallbackRanges BuildFallbackRanges(const TCoFlatMap& flatMap, const TKikimrTableDescription& tableDesc,
    const TExprNode::TPtr& prefixFilter, bool checkPrimaryKey, TExprContext& ctx,
    const TKqpOptimizeContext& kqpCtx, TTypeAnnotationContext& typesCtx)
{
    const auto pos = flatMap.Pos();
    TFallbackRanges result;
    result.Range = BuildFullPrimaryRange(pos, tableDesc, ctx);
    if (kqpCtx.Config->GetOptPredicateExtract() == EOptionalFlag::Disabled) {
        return result;
    }

    const auto settings = MakeKqpExtractorSettings(kqpCtx);
    auto rowFilter = flatMap.Lambda().Ptr();
    auto prefixRangeFilter = prefixFilter;
    if (checkPrimaryKey && prefixFilter && IsPredicateFlatMap(rowFilter->Tail())) {
        // Combine index-prefix and row predicates to find composite primary-key points.
        auto prefix = ctx.ReplaceNode(prefixFilter->Tail().HeadPtr(), prefixFilter->Head().Head(), rowFilter->Head().HeadPtr());
        auto predicate = ctx.NewCallable(pos, "And", {rowFilter->Tail().HeadPtr(), prefix});
        rowFilter = ctx.NewLambda(pos, rowFilter->HeadPtr(), ctx.ChangeChild(rowFilter->Tail(), 0, std::move(predicate)));
        prefixRangeFilter = nullptr;
    }

    const auto& keys = tableDesc.Metadata->KeyColumnNames;
    size_t extractedRangeCount = 0;
    for (const auto& filter : {rowFilter, prefixRangeFilter}) {
        if (!filter || !IsPredicateFlatMap(filter->Tail())) {
            continue;
        }

        auto lambda = ctx.DeepCopyLambda(*filter);
        YQL_ENSURE(UpdateLambdaAllArgumentsTypes(lambda, {tableDesc.SchemeNode}, ctx));
        YQL_ENSURE(UpdateLambdaConstraints(lambda, ctx, {TConstraintNode::TListType{}}) != IGraphTransformer::TStatus::Error);
        THashSet<TString> possibleKeys;
        auto extractor = MakePredicateRangeExtractor(settings);
        YQL_ENSURE(extractor->Prepare(lambda, *tableDesc.SchemeNode, possibleKeys, ctx, typesCtx));
        auto extracted = extractor->BuildComputeNode(keys, ctx, typesCtx);
        if (!extracted.ComputeNode) {
            continue;
        }

        if (checkPrimaryKey && IsSmallRegexPrimaryRange(extracted, tableDesc, settings.MaxRanges)) {
            result.PreferPrimary = true;
        }

        result.Range = ctx.NewCallable(pos, "RangeIntersect", {result.Range, extracted.ComputeNode->HeadPtr()});
        if (extracted.UsedPrefixLen > result.Prompt.UsedKeyColumns.size()) {
            result.Prompt.UsedKeyColumns.assign(keys.begin(), keys.begin() + extracted.UsedPrefixLen);
            result.Prompt.SetPointPrefixLen(extracted.PointPrefixLen);
        }

        // Intersecting two ranges can increase the range count.
        if (++extractedRangeCount == 1 && extracted.ExpectedMaxRanges) {
            result.Prompt.SetExpectedMaxRanges(*extracted.ExpectedMaxRanges);
        } else {
            result.Prompt.ExpectedMaxRanges.Clear();
        }
    }

    return result;
}

struct TFulltextScan {
    TExprBase Input;
    bool PreferPrimary;
};

TFulltextScan BuildFulltextFallbackScan(const TCoFlatMap& flatMap, const TReadMatch& read,
    const TVector<TString>& prefixColumns, const TPrefixBindings& prefixBindings, TExprNode::TPtr scanCondition,
    TStringBuf reason, TExprContext& ctx, const TKqpOptimizeContext& kqpCtx, TTypeAnnotationContext& typesCtx,
    bool checkPrimaryKey = false, const TExprNode::TPtr& primaryCondition = {})
{
    const auto& tableDesc = GetTableData(*kqpCtx.Tables, kqpCtx.Cluster, read.Table().Path());
    auto prefixFilter = BuildPrefixFilter(flatMap.Pos(), prefixBindings, ctx);
    auto [fullRange, prompt, usePrimary] = BuildFallbackRanges(flatMap, tableDesc, prefixFilter, checkPrimaryKey,
        ctx, kqpCtx, typesCtx);
    if (usePrimary) {
        scanCondition = primaryCondition;
        reason = "bounded primary-key read for regex search";
    }

    // Guard the ranges even when predicate extraction is disabled.
    const auto pos = flatMap.Pos();
    auto ranges = ctx.NewCallable(pos, "RangeFinalize", {
        ctx.NewCallable(pos, "If", {scanCondition, fullRange, ctx.NewCallable(pos, "RangeEmpty", {})})});

    TKqpReadTableSettings scanSettings;
    scanSettings.ForcePrimary = true;
    scanSettings.IndexSelectionInfo[read.Index().StringValue()] = reason;
    prompt.IndexSelectionInfo = scanSettings.IndexSelectionInfo;
    auto scan = Build<TKqlReadTableRanges>(ctx, read.Pos())
        .Table(read.Table())
        .Columns(MergeColumns(read.Columns(), prefixColumns, ctx))
        .Ranges(ranges)
        .Settings(scanSettings.BuildNode(ctx, read.Pos()))
        .ExplainPrompt(prompt.BuildNode(ctx, read.Pos()))
        .Done();

    if (!prefixFilter) {
        return {scan, usePrimary};
    }

    auto filtered = Build<TCoFlatMap>(ctx, pos)
        .Input(scan)
        .Lambda(prefixFilter)
        .Done();
    auto input = Build<TCoExtractMembers>(ctx, pos)
        .Input(filtered)
        .Members(read.Columns())
        .Done();
    return {input, usePrimary};
}

// Validate options even when the primary-key range finds no rows.
TExprNode::TPtr ValidateFulltextScanOptions(TPositionHandle pos, TExprContext& ctx,
    const TExprNode::TPtr& defaultOperator, const TExprNode::TPtr& minimumShouldMatch, const TExprNode::TPtr& noSearchTerms)
{
    auto valid = MakeBool<true>(pos, ctx);
    if (!defaultOperator && !minimumShouldMatch) {
        return valid;
    }
    const auto optionValue = [&](const TExprNode::TPtr& setting) {
        if (!setting) {
            return Build<TCoString>(ctx, pos).Literal().Build("").Done().Ptr();
        }
        auto value = setting->TailPtr();
        if (value->IsCallable("Just")) {
            value = value->HeadPtr();
        }
        return value->IsAtom() ? ctx.NewCallable(value->Pos(), "String", {value}) : value;
    };
    auto op = optionValue(defaultOperator);
    TString value, error;
    if (!minimumShouldMatch && ExtractLiteral(op, value) &&
        NTableIndex::NFulltext::DefaultOperatorFromString(value, error) != NTableIndex::NFulltext::EDefaultOperator::Invalid) {
        return valid;
    }
    const auto diagnostic = Build<TKqpFulltextOptionsError>(ctx, pos)
        .DefaultOperator(op)
        .MinimumShouldMatch(optionValue(minimumShouldMatch))
        .HasTerms(minimumShouldMatch ? ctx.NewCallable(pos, "Not", {noSearchTerms}) : MakeBool<false>(pos, ctx))
        .Done().Ptr();
    return Build<TKqpEnsure>(ctx, pos)
        .Value(valid)
        .Predicate(ctx.NewCallable(pos, "Not", {ctx.NewCallable(pos, "Exists", {diagnostic})}))
        .IssueCode().Build(ToString(static_cast<ui32>(EYqlIssueCode::TIssuesIds_EIssueCode_KIKIMR_BAD_REQUEST)))
        .Message(ctx.NewCallable(pos, "Coalesce", {diagnostic, Build<TCoUtf8>(ctx, pos).Literal().Build("").Done().Ptr()}))
        .Done().Ptr();
}

void SelectDrivingQuery(std::vector<TFulltextQuery>& queries) {
    // The driving query supplies the named options.
    const auto driver = MaxElementBy(queries, [](const auto& query) { return query.Priority(); });
    const auto priority = driver->Priority();
    std::iter_swap(queries.begin(), driver);

    // Keep lower-priority patterns as postfilters for free-text scoring.
    std::erase_if(queries, [priority](const auto& query) {
        return priority == EQueryPriority::FreeText && query.Priority() < priority;
    });
}

TCoString BuildEscape(const TFulltextQuery& query, TPositionHandle pos, TExprContext& ctx) {
    return Build<TCoString>(ctx, pos).Literal().Build(query.Escape ? TString(1, *query.Escape) : TString()).Done();
}

TVector<TExprBase> BuildQueryData(const std::vector<TFulltextQuery>& queries, TPositionHandle pos, TExprContext& ctx) {
    TVector<TExprBase> queryData;
    for (const auto& query : queries) {
        if (!query.PatternMode.empty()) {
            queryData.push_back(Build<TExprList>(ctx, pos)
                .Add(TExprBase(query.Query))
                .Add(BuildEscape(query, pos, ctx))
                .Add(Build<TCoAtom>(ctx, pos).Value(query.PatternMode).Done())
                .Done());
            continue;
        }

        if (!queryData.empty()) {
            queryData.push_back(Build<TCoString>(ctx, pos).Literal().Build(" ").Done());
        }

        queryData.push_back(TExprBase(query.Query));
    }

    return queryData;
}

TKqlReadTableFullTextIndex BuildFulltextIndexRead(const TReadMatch& read, const TFulltextPredicates& predicates,
    TPositionHandle pos, TExprContext& ctx)
{
    auto queryData = BuildQueryData(predicates.Queries, pos, ctx);
    const auto& driver = predicates.Queries.front();
    const auto searchColumn = TExprBase(driver.Column).Cast<TCoMember>();
    auto searchColumns = Build<TCoAtomList>(ctx, pos)
        .Add(Build<TCoAtom>(ctx, pos).Value(searchColumn.Name().StringValue()).Done())
        .Done();

    TVector<TCoAtom> resultColumnsVector;
    for (const auto& column : read.Columns()) {
        resultColumnsVector.push_back(column);
    }

    if (driver.IsScoreQuery()) {
        resultColumnsVector.push_back(Build<TCoAtom>(ctx, pos)
            .Value(NTableIndex::NFulltext::FullTextRelevanceColumn)
            .Done());
    }

    auto settings = predicates.BuildSettings(ctx, pos);
    auto resultColumns = Build<TCoAtomList>(ctx, pos)
        .Add(resultColumnsVector)
        .Done();

    return Build<TKqlReadTableFullTextIndex>(ctx, pos)
        .Table(read.Table())
        .Index(read.Index())
        .Columns(resultColumns.Ptr())
        .Query<TExprList>().Add(queryData).Build()
        .QueryColumns(searchColumns.Ptr())
        .Settings<TCoNameValueTupleList>().Add(settings).Build()
        .Done();
}

TExprBase FilterFulltextRows(const TCoFlatMap& flatMap, TExprBase input, const TNodeOnNodeOwnedMap& replaces,
    TExprContext& ctx)
{
    auto lambda = flatMap.Lambda();
    TExprBase body(ctx.ReplaceNodes(lambda.Body().Ptr(), replaces));
    TNodeOnNodeOwnedMap argReplaces;
    return Build<TCoFlatMap>(ctx, flatMap.Input().Pos())
        .Input(input)
        .Lambda(NewLambdaFrom(ctx, lambda.Pos(), argReplaces, lambda.Args().Ref(), body))
        .Done();
}

TExprNode::TPtr BuildAnalyzerSettings(const Ydb::Table::FulltextIndexSettings::Analyzers& analyzers,
    TPositionHandle pos, TExprContext& ctx)
{
    TString settings;
    YQL_ENSURE(analyzers.SerializeToString(&settings));
    return Build<TCoString>(ctx, pos).Literal().Build(settings).Done().Ptr();
}

TExprNode::TPtr BuildHasSearchTerms(const TFulltextQuery& query, TStringBuf mode, const TExprNode::TPtr& analyzerSettings,
    TPositionHandle pos, TExprContext& ctx)
{
    auto tokens = ctx.NewCallable(pos, TFulltextAnalyze::CallableName(), {
        query.Query,
        analyzerSettings,
        ctx.NewAtom(pos, ToString(static_cast<ui32>(NFulltext::EIndexMode::FulltextQuery))),
        ctx.NewAtom(pos, mode),
        BuildEscape(query, pos, ctx).Ptr()});
    return ctx.NewCallable(pos, "HasItems", {tokens});
}

TExprNode::TPtr BuildNoSearchTerms(const std::vector<TFulltextQuery>& queries, const TExprNode::TPtr& analyzerSettings,
    TPositionHandle pos, TExprContext& ctx)
{
    // Use the reader's analyzer, pattern mode, and escape.
    TExprNode::TListType emptyPatterns;
    for (const auto& query : queries) {
        emptyPatterns.push_back(ctx.NewCallable(pos, "Not", {BuildHasSearchTerms(query, query.PatternMode, analyzerSettings, pos, ctx)}));
    }

    return emptyPatterns.size() == 1 ? emptyPatterns.front() : ctx.NewCallable(pos, "And", std::move(emptyPatterns));
}

struct TRegexPostings {
    TVector<const TExprNode*> ExactMatchers;
    const TFulltextQuery* BoundRegex = nullptr;
};

TRegexPostings FindExactRegexPostings(const TReadMatch& read, const std::vector<TFulltextQuery>& queries,
    const TKikimrTableDescription& tableDesc, const TFulltextMatchContext& matchContext)
{
    TRegexPostings result;
    for (const auto& query : queries) {
        if (!query.RegexGrep) {
            continue;
        }

        TString literal;
        if (ExtractLiteral(query.Query, literal)) {
            if (!NFulltext::ExactRegexPostingTerms(literal, *matchContext.Analyzers).empty()) {
                result.ExactMatchers.push_back(query.RegexGrep.Get());
            }
        } else if (queries.size() == 1 && AllOf(read.Columns(), [&](const auto& column) {
            return column.Value() == matchContext.Column || IsIn(tableDesc.Metadata->KeyColumnNames, column.StringValue());
        })) {
            result.BoundRegex = &query;
        }
    }

    return result;
}

TStringBuf GetRegexScanReason(const std::vector<TFulltextQuery>& queries, bool binaryColumn) {
    for (const auto& query : queries) {
        if (query.PatternMode != "REGEX") {
            continue;
        }

        if (binaryColumn && !query.ValidatesUtf8) {
            return "fallback because String values can contain invalid UTF-8 without index postings";
        }

        if (FindNode(query.Node, [](const auto& node) {
            return node->IsCallable("Unwrap") && !IsKqpCompletePureExpr(TExprBase(node));
        })) {
            return "fallback to preserve Unwrap errors on NULL values";
        }
    }

    return {};
}

TExprBase BuildBoundRegexRead(const TCoFlatMap& flatMap, const TKqlReadTableFullTextIndex& indexRead, TExprBase scanInput,
    const TFulltextQuery& boundRegex, const TExprNode::TPtr& analyzerSettings, TNodeOnNodeOwnedMap& replaces,
    TExprContext& ctx)
{
    // Route the pattern to one index read. Only exact postings can omit the text column.
    const auto pos = flatMap.Pos();
    const auto pattern = boundRegex.Query->IsCallable("Just") ? boundRegex.Query->HeadPtr() : boundRegex.Query;
    const auto empty = ctx.NewCallable(pos, pattern->GetTypeAnn()->Cast<TDataExprType>()->GetName(), {ctx.NewAtom(pos, "")});
    const auto exact = BuildHasSearchTerms(boundRegex, "REGEX_EXACT", analyzerSettings, pos, ctx);
    auto guarded = [&](bool exactBranch) {
        auto selected = ctx.NewCallable(pos, "If", {exact, exactBranch ? pattern : empty, exactBranch ? empty : pattern});
        auto query = ctx.ChangeChild(indexRead.Query().Item(0).Ref(), 0, std::move(selected));
        return TExprBase(ctx.ChangeChild(indexRead.Ref(), TKqlReadTableFullTextIndex::idx_Query,
            ctx.NewList(pos, {std::move(query)})));
    };

    const auto residual = FilterFulltextRows(flatMap, guarded(false), replaces, ctx);
    const auto scan = FilterFulltextRows(flatMap, scanInput, replaces, ctx);
    replaces[boundRegex.RegexGrep.Get()] = MakeBool<true>(pos, ctx);
    return Build<TCoExtend>(ctx, pos)
        .Add(FilterFulltextRows(flatMap, guarded(true), replaces, ctx))
        .Add(residual)
        .Add(scan)
        .Done();
}

TExprBase BuildFulltextReadPlan(const TCoFlatMap& flatMap, const TReadMatch& read, const TKikimrTableDescription& tableDesc,
    bool compactIndex, const TFulltextMatchContext& matchContext, TFulltextPredicates& predicates,
    TExprContext& ctx, const TKqpOptimizeContext& kqpCtx, TTypeAnnotationContext& typesCtx)
{
    using EOp = NFulltext::TRegexCandidates::EOp;

    SelectDrivingQuery(predicates.Queries);

    const auto pos = flatMap.Pos();
    const bool hasRegex = AnyOf(predicates.Queries, [](const auto& query) { return query.PatternMode == "REGEX"; });
    const bool compactRegex = hasRegex && compactIndex;
    const auto slot = RemoveOptionalType(tableDesc.GetColumnType(matchContext.Column))->Cast<TDataExprType>()->GetSlot();
    TRegexPostings postings;
    if (compactRegex && slot == EDataSlot::Utf8 && NFulltext::SupportsExactRegexPostings(*matchContext.Analyzers)) {
        postings = FindExactRegexPostings(read, predicates.Queries, tableDesc, matchContext);
    }

    // Probe is unsafe if at least 1 query is not a LIKE/ILIKE/REGEXP.
    const bool allPatternQueries = AllOf(predicates.Queries, [](const auto& query) {
        return !query.PatternMode.empty();
    });
    // Regex alternatives/optional grams create RegexPatterns at runtime, so strictAnd is false.
    bool canBeStrictAnd = true;
    for (const auto& query : predicates.Queries) {
        if (query.PatternMode != "REGEX") {
            continue;
        }
        TString pattern;
        if (!ExtractLiteral(query.Query, pattern)) {
            continue;
        }
        const auto candidates = NFulltext::BuildRegexCandidates(pattern, *matchContext.Analyzers);
        bool required = candidates.Op == EOp::Term;
        if (candidates.Op == EOp::And) {
            required = true;
            for (const auto& child : candidates.Children) {
                if (child.Op != EOp::Term) {
                    required = false;
                    break;
                }
            }
        }
        if (candidates.Op != EOp::Any && !required) {
            canBeStrictAnd = false;
            break;
        }
    }
    const bool canProbe = allPatternQueries && canBeStrictAnd;
    // Probe is unsafe if there is only 1 query and it's an exact regexp - we remove the postfilter in that case.
    const bool keepExactPostfilters = canProbe && predicates.Queries.size() > 1;
    predicates.AllowProbe = canProbe && (predicates.Queries.size() > 1 || postings.ExactMatchers.empty());

    auto indexRead = BuildFulltextIndexRead(read, predicates, pos, ctx);

    // A fallback scan must recheck every query on the row.
    const bool canUseScanFallback = matchContext.HasNgrams() && allPatternQueries;
    const auto& lastKey = tableDesc.Metadata->KeyColumnNames.back();
    const auto& options = predicates.Queries.front().NamedOptions;
    const auto defaultOperator = options ? GetSetting(*options, TKqpReadTableFullTextIndexSettings::DefaultOperatorSettingName) : nullptr;
    const auto scanReason = GetRegexScanReason(predicates.Queries, slot == EDataSlot::String);

    // Other options may depend on the reader's term count.
    const bool checkPrimaryKey = compactRegex && (IsIn(matchContext.PrefixColumns, lastKey)
        || AnyOf(read.Columns(), [&](const auto& column) { return column.Value() == lastKey; }))
        && (!options || options->ChildrenSize() <= (defaultOperator ? 2u : 1u));

    if (scanReason || (canUseScanFallback && (postings.ExactMatchers.empty() || checkPrimaryKey))) {
        const auto analyzerSettings = BuildAnalyzerSettings(*matchContext.Analyzers, pos, ctx);
        const auto noSearchTerms = BuildNoSearchTerms(predicates.Queries, analyzerSettings, pos, ctx);

        auto primaryCondition = MakeBool<true>(pos, ctx);
        if (hasRegex && options) {
            const auto minimumShouldMatch = GetSetting(*options, TKqpReadTableFullTextIndexSettings::MinimumShouldMatchSettingName);
            primaryCondition = ValidateFulltextScanOptions(pos, ctx, defaultOperator, minimumShouldMatch, noSearchTerms);
        }

        if (scanReason) {
            auto scan = BuildFulltextFallbackScan(flatMap, read, matchContext.PrefixColumns, predicates.PrefixBindings,
                primaryCondition, scanReason, ctx, kqpCtx, typesCtx);
            return FilterFulltextRows(flatMap, scan.Input, predicates.Replaces, ctx);
        }

        auto scan = BuildFulltextFallbackScan(flatMap, read, matchContext.PrefixColumns, predicates.PrefixBindings,
            noSearchTerms, "fallback when analyzer extracts no search terms", ctx, kqpCtx, typesCtx,
            checkPrimaryKey, primaryCondition);
        if (scan.PreferPrimary) {
            return FilterFulltextRows(flatMap, scan.Input, predicates.Replaces, ctx);
        }

        if (postings.BoundRegex) {
            return BuildBoundRegexRead(flatMap, indexRead, scan.Input, *postings.BoundRegex, analyzerSettings, predicates.Replaces, ctx);
        }

        if (postings.ExactMatchers.empty()) {
            // Filter each branch so TopSortOverExtend can limit it after the row checks.
            return Build<TCoExtend>(ctx, pos)
                .Add(FilterFulltextRows(flatMap, indexRead, predicates.Replaces, ctx))
                .Add(FilterFulltextRows(flatMap, scan.Input, predicates.Replaces, ctx))
                .Done();
        }
    }

    // The primary read still checks the regex on the row.
    if (!keepExactPostfilters) {
        for (const auto* matcher : postings.ExactMatchers) {
            predicates.Replaces[matcher] = MakeBool<true>(pos, ctx);
        }
    }

    return FilterFulltextRows(flatMap, indexRead, predicates.Replaces, ctx);
}

} // anonymous namespace

TMaybeNode<TExprBase> KqpPushLimitOverFullText(const TExprBase& node, TExprContext& ctx,
    const TKqpOptimizeContext& kqpCtx)
{
    const auto maybeTop = node.Maybe<TCoTopBase>();
    if (!maybeTop) {
        return node;
    }

    const auto topSort = maybeTop.Cast();
    const auto maybeFlatMap = topSort.Input().Maybe<TCoFlatMapBase>();
    const auto inputRead = maybeFlatMap ? maybeFlatMap.Cast().Input() : topSort.Input();
    const auto read = inputRead.Maybe<TKqlReadTableFullTextIndex>();
    if (!read) {
        return node;
    }

    auto settings = TKqpReadTableFullTextIndexSettings::Parse(read.Cast().Settings());
    if (settings.ItemsLimit) {
        return node;
    }

    const auto directions = GetSortDirection(topSort.SortDirections());
    const auto sortingKeys = ExtractSortingKeys(topSort.KeySelectorLambda());
    if (sortingKeys.size() != 1) {
        return node;
    }
    if (directions == ESortDirection::Forward) {
        // Persisted streaming plans may resume on a node that ignores the sorted source setting.
        if ((kqpCtx.UserRequestContext && kqpCtx.UserRequestContext->IsStreamingQuery) ||
            (!topSort.Count().Maybe<TCoUint64>() && !topSort.Count().Maybe<TCoParameter>()) ||
            AnyOf(read.Cast().Columns(), [](const TCoAtom& column) {
                return column.Value() == NTableIndex::NFulltext::FullTextRelevanceColumn;
            })) {
            return node;
        }

        const auto& table = GetTableData(*kqpCtx.Tables, kqpCtx.Cluster, read.Cast().Table().Path());
        const auto* index = table.Metadata->GetIndex(read.Cast().Index().Value()).second;
        const auto* fulltext = index ? std::get_if<NKikimrSchemeOp::TFulltextIndexDescription>(&index->SpecializedIndexDescription) : nullptr;
        TMaybe<THashSet<TStringBuf>> passthrough;
        if (!fulltext || fulltext->GetUseRowIdAsDocId() || table.Metadata->KeyColumnNames.size() != 1 ||
            sortingKeys.front() != table.Metadata->KeyColumnNames.front() ||
            (maybeFlatMap && (!IsPassthroughFlatMap(maybeFlatMap.Cast(), &passthrough) ||
                (passthrough && !passthrough->contains(sortingKeys.front()))))) {
            return node;
        }
        // Both index formats yield document IDs in order. Apply the limit after all row filters.
        settings.SetSorting(ERequestSorting::ASC);
        TExprBase rows(ctx.ChangeChild(read.Cast().Ref(), TKqlReadTableFullTextIndex::idx_Settings,
            settings.BuildNode(ctx, read.Cast().Pos()).Ptr()));
        if (maybeFlatMap) {
            rows = Build<TCoOrderedFlatMap>(ctx, maybeFlatMap.Cast().Pos()).Input(rows).Lambda(maybeFlatMap.Cast().Lambda()).Done();
        }
        return Build<TCoTake>(ctx, topSort.Pos()).Input(rows).Count(topSort.Count()).Done();
    }

    TExprNode::TPtr structNode;
    THashMap<TString, TString> renameMap;
    if (directions != ESortDirection::Reverse || (maybeFlatMap && !IsRenameFlatMapWithMapping(maybeFlatMap.Cast(), structNode, renameMap))) {
        return node;
    }

    if (sortingKeys.front() != NTableIndex::NFulltext::FullTextRelevanceColumn) {
        const auto it = renameMap.find(sortingKeys.front());
        if (it == renameMap.end() || it->second != NTableIndex::NFulltext::FullTextRelevanceColumn) {
            return node;
        }
    }

    settings.SetItemsLimit(topSort.Count().Ptr());

    auto input = ctx.ChangeChild(
        read.Cast().Ref(), TKqlReadTableFullTextIndex::idx_Settings, settings.BuildNode(ctx, node.Pos()).Ptr());

    if (maybeFlatMap) {
        input = ctx.ChangeChild(topSort.Input().Ref(), TCoFlatMap::idx_Input, std::move(input));
    }

    return ctx.ChangeChild(node.Ref(), TCoTopSort::idx_Input, std::move(input));
}

TMaybeNode<TExprBase> KqpRewriteFlatMapOverFullTextMatch(const TExprBase& node, TExprContext& ctx,
    const TKqpOptimizeContext& kqpCtx, TTypeAnnotationContext& typesCtx)
{
    const auto maybeFlatMap = node.Maybe<TCoFlatMap>();
    if (!maybeFlatMap) {
        return node;
    }

    const auto flatMap = maybeFlatMap.Cast();
    const auto read = TReadMatch::Match(flatMap.Input());
    if (!read || read.Index().Value().empty()) {
        return node;
    }

    const auto& tableDesc = GetTableData(*kqpCtx.Tables, kqpCtx.Cluster, read.Table().Path());
    YQL_ENSURE(tableDesc.Metadata);
    const auto [implTable, indexDesc] = tableDesc.Metadata->GetIndex(read.Index().Value());
    if (indexDesc->Type != TIndexDescription::EType::GlobalFulltextPlain
        && indexDesc->Type != TIndexDescription::EType::GlobalFulltextRelevance
        && indexDesc->Type != TIndexDescription::EType::GlobalFulltextCompact
        && indexDesc->Type != TIndexDescription::EType::GlobalFulltextCompactRelevance) {
        return node;
    }

    const auto& settings = std::get<NKikimrSchemeOp::TFulltextIndexDescription>(indexDesc->SpecializedIndexDescription).GetSettings();
    YQL_ENSURE(settings.columns_size() == 1);
    const auto& textColumn = settings.columns(0);

    TFulltextMatchContext matchContext;
    matchContext.Row = flatMap.Lambda().Args().Arg(0).Raw();
    matchContext.Column = textColumn.column();
    matchContext.Analyzers = &textColumn.analyzers();
    matchContext.EnableRegex = kqpCtx.Config->FeatureFlags.GetEnableFulltextRegex();

    // The text column follows the prefix columns in the index key.
    if (indexDesc->KeyColumns.size() > 1) {
        matchContext.PrefixColumns.assign(indexDesc->KeyColumns.begin(), indexDesc->KeyColumns.end() - 1);
    }
    matchContext.PrefixValues = ExtractRangePrefix(read, matchContext.PrefixColumns);

    auto predicates = MatchFulltextPredicates(flatMap.Lambda().Body(), ctx, read.Index().Value(), matchContext);
    if (predicates.HasErrors) {
        return {};
    }

    if (predicates.Queries.empty()) {
        auto scan = BuildFulltextFallbackScan(flatMap, read, matchContext.PrefixColumns, predicates.PrefixBindings,
            MakeBool<true>(node.Pos(), ctx), "fallback because regex is not a required predicate", ctx, kqpCtx, typesCtx);
        return FilterFulltextRows(flatMap, scan.Input, predicates.Replaces, ctx);
    }

    return BuildFulltextReadPlan(flatMap, read, tableDesc, indexDesc->IsCompact(), matchContext, predicates, ctx, kqpCtx, typesCtx);
}

} // namespace NKikimr::NKqp::NOpt
