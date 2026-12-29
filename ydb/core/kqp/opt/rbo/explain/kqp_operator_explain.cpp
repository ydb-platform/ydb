#include "../kqp_operator.h"
#include "../kqp_expression.h"
#include "kqp_explain_format.h"
#include "kqp_explain_json.h"
#include "../kqp_olap_expr_inspection.h"
#include "kqp_read_ranges_explain.h"

#include <ydb/core/base/table_index.h>

#include <util/string/vector.h>

namespace NKikimr::NKqp {

using namespace NYql;
using namespace NYql::NNodes;

namespace {

// Plan renders supply a shared context. A standalone ToJson call still needs
// one namespace for all its placeholders, e.g. both LIMIT and OFFSET.
struct TOperatorExpressions {
    TOperatorExpressions(const TInfoUnitRegistry& registry, TExplainContext* explain)
        : Registry(registry)
        , Context(explain ? *explain : Local.emplace())
    {}

    TString Value(const TExpression& expr) const {
        return Context.FormatExpression(expr, Registry);
    }

    TString Predicate(const TExpression& expr) const {
        return Context.FormatExpression(expr, Registry, TExplainContext::EExpressionUse::Predicate);
    }

    const TInfoUnitRegistry& Registry;
    std::optional<TExplainContext> Local;
    TExplainContext& Context;
};

template <typename TRange>
TString FormatIds(const TRange& ids, const TInfoUnitRegistry* registry = nullptr, bool debug = false) {
    TStringBuilder result;
    TStringBuf separator;
    for (const auto id : ids) {
        result << separator << (registry ? (debug ? registry->GetDebugName(id) : registry->GetDisplayName(id)) : ::ToString(id));
        separator = ", ";
    }
    return result;
}

} // namespace

NJson::TJsonValue IOperator::ToJson(ui32 explainFlags, const TInfoUnitRegistry&, TExplainContext*)
{
    Y_UNUSED(explainFlags);
    auto res = NJson::TJsonValue(NJson::EJsonValueType::JSON_MAP);
    res["Name"] = GetExplainName();
    return res;
}

TString TOpReplicate::ToString(TExprContext& ctx, const TInfoUnitRegistry& registry, TExplainContext*) {
    Y_UNUSED(ctx);
    const auto& rebindings = GetRebindings();
    TStringBuilder result;
    result << "Replicate #" << Index_;
    if (IsPrimary()) {
        return result << " (identity)";
    }
    result << " {";
    TStringBuf separator;
    for (const auto input : InputIUs_) {
        result << separator << registry.GetDebugName(input) << " -> " << registry.GetDebugName(*rebindings.Find(input));
        separator = ", ";
    }
    return result << "}";
}

TString TOpEmptySource::ToString(TExprContext& ctx, const TInfoUnitRegistry&, TExplainContext*) {
    Y_UNUSED(ctx);
    return "EmptySource";
}

NJson::TJsonValue TOpEmptySource::ToJson(ui32 explainFlags, const TInfoUnitRegistry& registry, TExplainContext* explain) {
    auto res = IOperator::ToJson(explainFlags, registry, explain);
    if (Input && TCoParameter::Match(Input.Get())) {
        res["Parameter"] = TCoParameter(Input).Name().StringValue();
    }
    if (Input) {
        res["Columns"] = MakeColumnsJson(Columns, registry);
    }
    return res;
}

void SetRboReadTable(NJson::TJsonValue& res, const TString& path) {
    res["Path"] = path;
    auto slash = path.rfind('/');
    res["Table"] = (slash == TString::npos) ? path : path.substr(slash + 1);

    if (slash != TString::npos && TStringBuf(path).SubStr(slash + 1) == NTableIndex::ImplTable) {
        const auto indexSlash = path.rfind('/', slash - 1);
        if (indexSlash != TString::npos) {
            const auto tableSlash = path.rfind('/', indexSlash - 1);
            res["Table"] = path.substr(tableSlash == TString::npos ? 0 : tableSlash + 1);
            res["Index"] = path.substr(indexSlash + 1, slash - indexSlash - 1);
        }
    }
}

NJson::TJsonValue TOpRead::ToJson(ui32 explainFlags, const TInfoUnitRegistry& registry, TExplainContext* explain) {
    auto res = IOperator::ToJson(explainFlags, registry, explain);
    TOperatorExpressions expressions(registry, explain);

    SetRboReadTable(res, TKqpTable(TableCallable).Path().StringValue());
    res["Storage"] = StorageType == NYql::EStorageType::RowStorage ? "Row" : "Column";
    if (RequireSortedRead) {
        res["RequireSortedRead"] = true;
    }

    if (SortDir != ESortDir::None) {
        res["SortDirection"] = SortDir == ESortDir::Asc ? "asc" : "desc";
    }
    if (Limit) {
        res["Limit"] = expressions.Context.FormatScalar(Limit);
    }

    if (OriginalPredicate && !HasRanges()) {
        res["Predicate"] = expressions.Predicate(*OriginalPredicate);
    }

    // Build ReadColumns: for range scans, list ranged key columns first, then remaining columns.
    const auto& sourceColumns = GetSourceColumns();
    NJson::TJsonValue readColumns(NJson::EJsonValueType::JSON_ARRAY);
    THashSet<TString> addedColumns;
    if (HasRanges()) {
        const size_t usedLen = Min(RangeInfo->UsedPrefixLen, RangeInfo->KeyColumns.size());
        TVector<TString> rangedKeys;
        rangedKeys.reserve(usedLen);
        for (size_t i = 0; i < usedLen; ++i) {
            rangedKeys.push_back(SplitAliasedMemberName(RangeInfo->KeyColumns[i]).second);
        }

        const auto description = NOpt::DescribeReadRanges(RangeInfo->LiteralRange, RangeInfo->ComputeNode,
                                                          RangeInfo->KeyColumns, RangeInfo->ExpectedMaxRanges, &expressions.Context);
        if (description.Ranges) {
            NJson::TJsonValue readRanges(NJson::EJsonValueType::JSON_ARRAY);
            for (const auto& range : *description.Ranges) {
                readRanges.AppendValue(range);
            }
            res["ReadRanges"] = std::move(readRanges);
        } else if (description.Expression) {
            res["ReadRangesExpression"] = *description.Expression;
        }

        NJson::TJsonValue rangeKeys(NJson::EJsonValueType::JSON_ARRAY);
        for (const auto& key : rangedKeys) {
            rangeKeys.AppendValue(key);
            // Row sources can use a key as a bound without returning it.
            if (StorageType != NYql::EStorageType::RowStorage || std::ranges::any_of(sourceColumns, [&](const auto id) {
                    return registry.Get(id).GetColumnName() == key;
                })) {
                addedColumns.insert(key);
                readColumns.AppendValue(key);
            }
        }
        res["ReadRangesKeys"] = std::move(rangeKeys);

        if (RangeInfo->ExpectedMaxRanges) {
            res["ReadRangesExpectedSize"] = *RangeInfo->ExpectedMaxRanges;
        }
    }
    // Choose a deterministic presentation order, not a logical column order.
    const auto computedColumns = GetComputedColumns();
    for (const auto id : sourceColumns) {
        if (computedColumns.Contains(id)) {
            continue;
        }
        const auto column = registry.Get(id).GetColumnName();
        if (addedColumns.insert(column).second) {
            readColumns.AppendValue(column);
        }
    }
    res["ReadColumns"] = std::move(readColumns);
    // ReadColumns names storage fields; Columns names the produced row.
    res["Columns"] = MakeColumnsJson(sourceColumns, registry);

    return res;
}

TString TOpRead::ToString(TExprContext& ctx, const TInfoUnitRegistry& registry, TExplainContext* explain) {
    auto res = TStringBuilder();
    res << "Read (" << TKqpTable(TableCallable).Path().StringValue() << "," << Alias << ", [";

    TStringBuf separator;
    for (const auto id : Columns_) {
        res << separator << registry.GetDebugName(id);
        separator = ", ";
    }
    res << "])";
    const TString storageType = StorageType == NYql::EStorageType::RowStorage ? "Row" : "Column";
    res << " (StorageType: " << storageType << ")";
    if (OlapFilterLambda) {
        THashMap<TString, TString> names;
        for (const auto id : GetRequiredColumns(ctx)) {
            names.emplace(ctx.GetIndexAsString(id), registry.GetDebugName(id));
        }
        res << " OlapFilter: (" << PrintRBOExpression(NOpt::TOlapFilterInspector::RenameColumns(OlapFilterLambda, names, ctx), ctx) << ")";
    }
    if (HasRanges()) {
        const auto description = NOpt::DescribeReadRanges(RangeInfo->LiteralRange, RangeInfo->ComputeNode,
                                                          RangeInfo->KeyColumns, RangeInfo->ExpectedMaxRanges, explain);
        if (description.Ranges) {
            res << " Ranges: [" << JoinSeq(", ", *description.Ranges) << "]";
        } else if (description.Expression) {
            res << " Ranges expression: (" << *description.Expression << ")";
        }
    }
    if (SortDir != ESortDir::None) {
        res << " Sort direction: (" << ((SortDir == ESortDir::Asc) ? "ASC" : "DESC");
        res << ")";
    }
    if (OriginalPredicate.has_value()) {
        res << " Original predicate: (" << OriginalPredicate->ToString() << ")";
    }

    return res;
}

TString TOpMap::ToString(TExprContext& ctx, const TInfoUnitRegistry& registry, TExplainContext*) {
    Y_UNUSED(ctx);
    TStringBuilder text;
    text << "Map [";
    TStringBuf separator;
    for (const auto id : MapElements.Keys()) {
        const auto& element = *MapElements.Find(id);
        text << separator << registry.GetDebugName(id) << " := " << element.GetExpression().ToString();
        separator = ", ";
    }
    return text << "]";
}

NJson::TJsonValue TOpMap::ToJson(ui32 explainFlags, const TInfoUnitRegistry& registry, TExplainContext* explain) {
    auto result = IOperator::ToJson(explainFlags, registry, explain);
    if (MapElements.Keys().Empty()) {
        // A stage can still need an operator after its sort is pushed below a merge.
        result["Name"] = "Map [pass-through]";
        return result;
    }
    // The operator name is repeated in plan views. Bound its preview even
    // when thousands of assignments share the same cached expression.
    constexpr size_t MaxAssignments = 8;
    constexpr size_t MaxMapBytes = 512;
    // Reserve room for ", ... (4294967295 more)]" when more keys follow.
    constexpr size_t MaxSuffixBytes = sizeof(", ... (4294967295 more)]") - 1;
    const auto count = MapElements.Keys().Size();
    TOperatorExpressions expressions(registry, explain);
    TStringBuilder name;
    name << "Map [";
    size_t printed = 0;
    for (const auto id : MapElements.Keys()) {
        if (printed == MaxAssignments || registry.GetDisplayName(id).size() > MaxMapBytes) {
            break;
        }
        const auto column = NExplain::FormatColumn(registry, id);
        const TStringBuf separator = printed ? ", " : "";
        const size_t suffix = printed + 1 == count ? 1 : MaxSuffixBytes;
        const size_t overhead = name.size() + separator.size() + column.size() + 4 + suffix;
        if (overhead + TStringBuf("…").size() > MaxMapBytes) {
            break;
        }
        const auto value = expressions.Value(MapElements.Find(id)->GetExpression());
        if (overhead + value.size() <= MaxMapBytes) {
            name << separator << column << " := " << value;
        } else if (!printed) {
            // A large first expression can still leave room for later assignments.
            name << column << " := …";
        } else {
            break;
        }
        ++printed;
    }
    if (printed < count) {
        name << (printed ? ", " : "") << "... (" << count - printed << " more)";
    }
    result["Name"] = name << "]";
    return result;
}

TString TOpAddDependencies::ToString(TExprContext& ctx, const TInfoUnitRegistry& registry, TExplainContext*) {
    Y_UNUSED(ctx);
    TStringBuilder result;
    result << "Correlated [";
    TStringBuf separator;
    for (const auto local : Dependencies.Keys()) {
        result << separator << registry.GetDebugName(local) << " <- outer " << registry.GetDebugName(Dependencies.Find(local)->Outer);
        separator = ", ";
    }
    return result << "]";
}

TString TOpFilter::ToString(TExprContext& ctx, const TInfoUnitRegistry&, TExplainContext*) {
    Y_UNUSED(ctx);
    return TStringBuilder() << "Filter :" << FilterExpr.ToString();
}

NJson::TJsonValue TOpFilter::ToJson(ui32 explainFlags, const TInfoUnitRegistry& registry, TExplainContext* explain) {
    auto res = IOperator::ToJson(explainFlags, registry, explain);
    res["Predicate"] = TOperatorExpressions(registry, explain).Predicate(FilterExpr);
    return res;
}

TString GetJoinAlgoName(NKqp::EJoinAlgoType joinAlgo) {
    switch (joinAlgo) {
        case NKqp::EJoinAlgoType::Undefined:
            return "Undefined";
        case NKqp::EJoinAlgoType::LookupJoin:
            return "Lookup";
        case NKqp::EJoinAlgoType::LookupJoinReverse:
            return "ReverseLookup";
        case NKqp::EJoinAlgoType::MapJoin:
            return "Map";
        case NKqp::EJoinAlgoType::GraceJoin:
            return "Shuffle";
        case NKqp::EJoinAlgoType::ReverseBlockJoin:
            return "ReverseBlock";
        case NKqp::EJoinAlgoType::StreamLookupJoin:
            return "StreamLookup";
        case NKqp::EJoinAlgoType::MergeJoin:
            return "Merge";
    }
    Y_ENSURE(false, "Unknown join algo type");
    return "Unknown";
}

TString GetExplainJoinAlgoName(const TPhysicalOpProps& props) {
    Y_ENSURE(props.JoinAlgo.has_value(), "Join algorithm has not been selected");
    Y_ENSURE(props.UseBlockHashJoin.has_value(), "Physical join implementation has not been selected");

    if (*props.UseBlockHashJoin) {
        return "BlockHash";
    }

    const auto joinAlgo = *props.JoinAlgo;
    if (joinAlgo == NKqp::EJoinAlgoType::GraceJoin || joinAlgo == NKqp::EJoinAlgoType::ReverseBlockJoin) {
        return "Grace";
    }
    return GetJoinAlgoName(joinAlgo);
}

TString TOpJoin::ToString(TExprContext& ctx, const TInfoUnitRegistry& registry, TExplainContext*) {
    Y_UNUSED(ctx);
    TStringBuilder res;
    res << "Join, Kind: " << JoinKind;
    if (Props.JoinAlgo.has_value()) {
        res << ", Algo: " << GetJoinAlgoName(*Props.JoinAlgo);
    }
    res << " [";
    TStringBuf separator;
    for (const auto& [left, right, equalNulls] : JoinKeys.Items()) {
        res << separator << registry.GetDebugName(left) << (equalNulls ? " IS NOT DISTINCT FROM " : "=") << registry.GetDebugName(right);
        separator = ", ";
    }
    if (MarkOutput) {
        res << "], Mark " << registry.GetDebugName(*MarkOutput) << ": [";
        separator = "";
        for (const auto& [left, right, equalNulls] : MarkKeys.Items()) {
            res << separator << registry.GetDebugName(left) << "=" << registry.GetDebugName(right);
            separator = ", ";
        }
    }
    res << "], Filters: [";
    for (size_t i = 0; i < JoinFilters.size(); i++) {
        res << JoinFilters[i].ToString();
        if (i != JoinFilters.size() - 1) {
            res << ", ";
        }
    }
    res << "]";
    return res;
}

static TString FormatJoinKeys(const TJoinIUs& keys, const TInfoUnitRegistry& registry, bool debug = false) {
    TStringBuilder result;
    TStringBuf separator;
    const auto column = [&](TInfoUnitId id) {
        return debug ? registry.GetDebugName(id) : NExplain::FormatColumn(registry, id);
    };
    for (const auto& [left, right, equalNulls] : keys.Items()) {
        result << separator << column(left) << (equalNulls ? " IS NOT DISTINCT FROM " : " = ") << column(right);
        separator = ", ";
    }
    return result;
}

NJson::TJsonValue TOpJoin::ToJson(ui32 explainFlags, const TInfoUnitRegistry& registry, TExplainContext* explain) {
    auto res = IOperator::ToJson(explainFlags, registry, explain);
    const auto joinAlgoName = GetExplainJoinAlgoName(Props);

    if (JoinKind == "Cross") {
        res["Name"] = "CrossJoin";
    } else {
        res["Name"] = TStringBuilder() << JoinKind << "Join (" << joinAlgoName << ")";
    }
    res["JoinKind"] = JoinKind;
    res["JoinAlgo"] = joinAlgoName;
    if (!JoinKeys.Items().empty()) {
        res["Condition"] = FormatJoinKeys(JoinKeys, registry);
    }
    if (IsMarkJoin()) {
        res["MarkCondition"] = FormatJoinKeys(MarkKeys, registry);
    }
    if (!JoinFilters.empty()) {
        TOperatorExpressions expressions(registry, explain);
        NJson::TJsonValue filters(NJson::EJsonValueType::JSON_ARRAY);
        for (const auto& filter : JoinFilters) {
            filters.AppendValue(expressions.Predicate(filter));
        }
        res["Filters"] = filters;
    }

    return res;
}

TString TOpDependentJoin::ToString(TExprContext& ctx, const TInfoUnitRegistry& registry, TExplainContext*) {
    Y_UNUSED(ctx);
    return TStringBuilder() << "DependentJoin, Domain: [" << FormatIds(Dependencies, &registry, true) << "]";
}

TString TOpUnionAll::ToString(TExprContext& ctx, const TInfoUnitRegistry&, TExplainContext*) {
    Y_UNUSED(ctx);
    return "UnionAll";
}

NJson::TJsonValue TOpUnionAll::ToJson(ui32 explainFlags, const TInfoUnitRegistry& registry, TExplainContext* explain) {
    auto result = IOperator::ToJson(explainFlags, registry, explain);
    result["Ordered"] = Ordered;
    result["Columns"] = MakeColumnsJson(Columns.Keys(), registry);
    return result;
}

TString TOpLimit::ToString(TExprContext& ctx, const TInfoUnitRegistry&, TExplainContext*) {
    Y_UNUSED(ctx);
    TStringBuilder builder;
    builder << "Limit: " << LimitCond.ToString() << " ";
    if (OffsetCond.has_value()) {
        builder << "Offset: " << OffsetCond->ToString() << " ";
    }
    builder << "Phase: " << ToStringPhase(LimitPhase);
    return builder;
}

NJson::TJsonValue TOpLimit::ToJson(ui32 explainFlags, const TInfoUnitRegistry& registry, TExplainContext* explain) {
    auto res = IOperator::ToJson(explainFlags, registry, explain);
    TOperatorExpressions expressions(registry, explain);
    res["Limit"] = expressions.Value(LimitCond);
    if (OffsetCond) {
        res["Offset"] = expressions.Value(*OffsetCond);
    }
    if (LimitPhase != EOpPhase::Undefined) {
        res["Phase"] = ToStringPhase(LimitPhase);
    }
    return res;
}

TString TOpSort::ToString(TExprContext& ctx, const TInfoUnitRegistry& registry, TExplainContext*) {
    Y_UNUSED(ctx);
    TStringBuilder text;
    text << "Sort: [";
    TStringBuf separator;
    for (const auto& [id, order] : SortElements.Items()) {
        text << separator << registry.GetDebugName(id) << (order.Ascending ? " asc" : " desc");
        separator = ", ";
    }
    text << "]";
    if (LimitCond) {
        text << ", Limit: " << LimitCond->ToString();
    }
    return text << " Phase: " << ToStringPhase(SortPhase);
}

static TString FormatLookupKeys(const TOpTableLookup::TLookupKeys& keys, const TInfoUnitRegistry& registry) {
    TStringBuilder text;
    TStringBuf separator;
    for (const auto& [id, column] : keys.Items()) {
        text << separator << NExplain::FormatColumn(registry, id) << " = " << NExplain::QuoteIdentifier(column);
        separator = ", ";
    }
    return text;
}

TString TOpTableLookup::ToString(TExprContext& ctx, const TInfoUnitRegistry& registry, TExplainContext*) {
    Y_UNUSED(ctx);
    TStringBuilder res;
    res << GetExplainName() << ": " << TKqpTable(Table).Path().StringValue();
    if (IsJoin()) {
        res << ", kind: " << JoinKind;
    }
    res << ", keys: [";
    TStringBuf separator;
    for (const auto& [id, column] : LookupKeys.Items()) {
        res << separator << registry.GetDebugName(id);
        if (IsJoin()) {
            res << " = " << column;
        }
        separator = ", ";
    }
    res << "], columns: [" << FormatIds(Columns, &registry, true) << "]";
    if (Prefix) {
        res << ", key prefix: [" << JoinSeq(", ", Prefix->Columns) << "]";
        for (const auto& [id, column] : Prefix->Equalities.Items()) {
            res << ", " << column << " = " << registry.GetDebugName(id);
        }
    }
    if (FetchedRowFilter) {
        res << ", filter: " << FetchedRowFilter->ToString();
    }
    for (const auto& [left, right, equalNulls] : ResidualJoinKeys.Items()) {
        res << ", residual: " << registry.GetDebugName(left) << (equalNulls ? " IS NOT DISTINCT FROM " : " = ") << registry.GetDebugName(right);
    }
    return res;
}

NJson::TJsonValue TOpTableLookup::ToJson(ui32 explainFlags, const TInfoUnitRegistry& registry, TExplainContext* explain) {
    auto result = IOperator::ToJson(explainFlags, registry, explain);
    result["Table"] = TKqpTable(Table).Path().StringValue();
    if (IsJoin()) {
        result["JoinKind"] = JoinKind;
        TStringBuilder condition;
        condition << FormatLookupKeys(LookupKeys, registry);
        if (Prefix) {
            if (!Prefix->Equalities.Items().empty()) {
                condition << ", " << FormatLookupKeys(Prefix->Equalities, registry);
            }
            NJson::TJsonValue prefix(NJson::EJsonValueType::JSON_ARRAY);
            for (const auto& column : Prefix->Columns) {
                prefix.AppendValue(column);
            }
            result["LookupKeyPrefix"] = std::move(prefix);
        }
        if (!ResidualJoinKeys.Items().empty()) {
            condition << ", " << FormatJoinKeys(ResidualJoinKeys, registry);
        }
        result["Condition"] = condition;
    }
    if (FetchedRowFilter) {
        result["Predicate"] = TOperatorExpressions(registry, explain).Predicate(*FetchedRowFilter);
    }
    return result;
}

TString TOpIndexLookupJoin::ToString(TExprContext& ctx, const TInfoUnitRegistry& registry, TExplainContext*) {
    Y_UNUSED(ctx);
    TStringBuilder res;
    res << "IndexLookupJoin, Kind: " << JoinKind << " [" << FormatJoinKeys(JoinKeys, registry, true) << "]";
    return res;
}

NJson::TJsonValue TOpIndexLookupJoin::ToJson(ui32 explainFlags, const TInfoUnitRegistry& registry, TExplainContext* explain) {
    auto res = IOperator::ToJson(explainFlags, registry, explain);
    res["Name"] = TStringBuilder() << JoinKind << "Join (Lookup)";
    res["JoinKind"] = JoinKind;
    res["JoinAlgo"] = "Lookup";
    if (!JoinKeys.Items().empty()) {
        res["Condition"] = FormatJoinKeys(JoinKeys, registry);
    }
    return res;
}

NJson::TJsonValue TOpSort::ToJson(ui32 explainFlags, const TInfoUnitRegistry& registry, TExplainContext* explain) {
    auto res = IOperator::ToJson(explainFlags, registry, explain);
    if (IsTopSort()) {
        res["TopSortBy"] = MakeSortColumnsJson(SortElements, registry);
        if (LimitCond) {
            res["Limit"] = TOperatorExpressions(registry, explain).Value(*LimitCond);
        }
    } else {
        res["SortBy"] = MakeSortColumnsJson(SortElements, registry);
    }
    if (SortPhase != EOpPhase::Undefined) {
        res["Phase"] = ToStringPhase(SortPhase);
    }
    return res;
}

TString TOpAggregate::ToString(TExprContext& ctx, const TInfoUnitRegistry& registry, TExplainContext*) {
    Y_UNUSED(ctx);
    TStringBuilder text;
    text << "Aggregate [";
    TStringBuf separator;
    for (const auto id : Aggregations.Keys()) {
        const auto& aggregation = *Aggregations.Find(id);
        text << separator << registry.GetDebugName(id) << ": " << aggregation.AggFunction << "("
             << (aggregation.Distinct ? "distinct " : "") << registry.GetDebugName(aggregation.Input) << ")";
        separator = ", ";
    }
    return text << " [" << FormatIds(KeyColumns.Items(), &registry, true) << "]] "
                << (DistinctAll ? " (Distinct all) " : "") << ToStringPhase(AggregationPhase)
                << (PushedToOlap ? " (Pushed to OLAP)" : "");
}

NJson::TJsonValue TOpAggregate::ToJson(ui32 explainFlags, const TInfoUnitRegistry& registry, TExplainContext* explain) {
    auto result = IOperator::ToJson(explainFlags, registry, explain);
    if (!KeyColumns.Items().empty()) {
        result["GroupBy"] = MakeColumnsJson(KeyColumns.Items(), registry);
    }
    if (!Aggregations.Items().empty()) {
        NJson::TJsonValue aggregations(NJson::EJsonValueType::JSON_ARRAY);
        for (const auto id : Aggregations.Keys()) {
            const auto& traits = *Aggregations.Find(id);
            NJson::TJsonValue aggregation(NJson::EJsonValueType::JSON_MAP);
            aggregation["Output"] = registry.GetDisplayName(id);
            aggregation["Function"] = traits.AggFunction;
            aggregation["Arguments"] = MakeColumnsJson(std::views::single(traits.Input), registry);
            aggregation["Distinct"] = traits.Distinct;
            aggregations.AppendValue(std::move(aggregation));
        }
        result["Aggregation"] = std::move(aggregations);
    }
    result["Phase"] = ToStringPhase(AggregationPhase);
    if (DistinctAll) {
        result["Distinct"] = "All";
    }
    if (PushedToOlap) {
        result["Pushdown"] = true;
    }
    return result;
}

TString TOpGroupingSets::ToString(TExprContext& ctx, const TInfoUnitRegistry& registry, TExplainContext*) {
    Y_UNUSED(ctx);

    TStringBuilder result;
    result << "GroupingSets [";
    for (size_t setIndex = 0; setIndex < GroupingSets.size(); ++setIndex) {
        if (setIndex != 0) {
            result << ", ";
        }
        result << "(" << FormatIds(GroupingSets[setIndex], &registry, true) << ")";
    }
    result << "] Columns [";
    TStringBuf separator;
    for (const auto output : Columns.Keys()) {
        result << separator << registry.GetDebugName(output) << " <- " << registry.GetDebugName(*Columns.Find(output));
        separator = ", ";
    }
    for (const auto& [output, key] : GroupingIndicators.Items()) {
        result << separator << registry.GetDebugName(output) << " <- GROUPING(" << registry.GetDebugName(key) << ")";
        separator = ", ";
    }
    return result << "]";
}

static TString FormatWindowFunctions(const TWindowIUs& functions, const TInfoUnitRegistry* registry = nullptr, bool debug = false) {
    TStringBuilder text;
    TStringBuf separator;
    for (const auto id : functions.Keys()) {
        const auto& function = *functions.Find(id);
        text << separator << FormatIds(std::views::single(id), registry, debug) << ": " << function.Function
             << "(" << FormatIds(function.Arguments.Items(), registry, debug) << ")";
        separator = ", ";
    }
    return text;
}

TString TOpWindow::ToString(TExprContext& ctx, const TInfoUnitRegistry& registry, TExplainContext*) {
    Y_UNUSED(ctx);
    TStringBuilder text;
    text << "Window [" << FormatWindowFunctions(WindowFuncs, &registry, true) << "]";
    if (!PartitionKeys.Items().empty()) {
        text << " PartitionBy: [" << FormatIds(PartitionKeys.Items(), &registry, true) << "]";
    }
    if (!SortElements.Items().empty()) {
        text << " OrderBy: [";
        TStringBuf separator;
        for (const auto& [id, order] : SortElements.Items()) {
            text << separator << registry.GetDebugName(id) << (order.Ascending ? " asc" : " desc");
            separator = ", ";
        }
        text << "]";
    }
    text << " Frame: " << ToStringWindowFrameType(Frame.Type) << "[" << ToStringWindowFrameBound(Frame.BeginKind);
    if (Frame.BeginKind == EWindowFrameBound::Preceding || Frame.BeginKind == EWindowFrameBound::Following) {
        text << " " << Frame.BeginValue;
    }
    text << ", " << ToStringWindowFrameBound(Frame.EndKind);
    if (Frame.EndKind == EWindowFrameBound::Preceding || Frame.EndKind == EWindowFrameBound::Following) {
        text << " " << Frame.EndValue;
    }
    return text << "]";
}

NJson::TJsonValue TOpWindow::ToJson(ui32 explainFlags, const TInfoUnitRegistry& registry, TExplainContext* explain) {
    auto result = IOperator::ToJson(explainFlags, registry, explain);
    result["WindowFunctions"] = TStringBuilder() << "{" << FormatWindowFunctions(WindowFuncs, &registry) << "}";
    if (!PartitionKeys.Items().empty()) {
        result["PartitionBy"] = MakeColumnsJson(PartitionKeys.Items(), registry);
    }
    if (!SortElements.Items().empty()) {
        result["OrderBy"] = MakeSortColumnsJson(SortElements, registry);
    }
    auto makeBound = [](EWindowFrameBound kind, ui64 value) {
        NJson::TJsonValue bound(NJson::EJsonValueType::JSON_MAP);
        bound["Kind"] = ToStringWindowFrameBound(kind);
        if (kind == EWindowFrameBound::Preceding || kind == EWindowFrameBound::Following) {
            bound["Value"] = value;
        }
        return bound;
    };
    result["Frame"]["Type"] = ToStringWindowFrameType(Frame.Type);
    result["Frame"]["Begin"] = makeBound(Frame.BeginKind, Frame.BeginValue);
    result["Frame"]["End"] = makeBound(Frame.EndKind, Frame.EndValue);
    return result;
}

TString TOpCBOTree::ToString(TExprContext& ctx, const TInfoUnitRegistry& registry, TExplainContext* explain) {
    TExplainContext local;
    if (!explain) explain = &local;
    TStringBuilder res;
    res << "CBO Tree: [";
    for (size_t i=0; i < TreeNodes.size(); i++) {
        res << TreeNodes[i]->ToString(ctx, registry, explain);
        if (i != TreeNodes.size()-1) {
            res << ", ";
        }
    }
    res << "]";
    return res;
}

TString TOpSequencer::ToString(TExprContext& ctx, const TInfoUnitRegistry& registry, TExplainContext*) {
    Y_UNUSED(ctx);
    TStringBuilder result;
    result << "Sequencer [";
    TStringBuf separator;
    for (const auto& [id, name] : GeneratedColumns_.Items()) {
        result << separator << registry.GetDebugName(id) << " := " << name;
        separator = ", ";
    }
    return result << "]";
}

TString TOpTableEffect::GetExplainName() const {
    switch (EffectType) {
        case EEffectType::InsertRows:
        case EEffectType::InsertRowsIndex:
            return "InsertRows";
        case EEffectType::UpdateRows:
        case EEffectType::UpdateRowsIndex:
            return "UpdateRows";
        case EEffectType::UpsertRows:
        case EEffectType::UpsertRowsIndex:
            return "UpsertRows";
        case EEffectType::DeleteRows:
        case EEffectType::DeleteRowsIndex:
            return "DeleteRows";
        default:
            Y_ENSURE(false, "Uknown table effect type");
    }
}

TString TOpTableEffect::ToString(TExprContext& ctx, const TInfoUnitRegistry&, TExplainContext*) {
    Y_UNUSED(ctx);
    return GetExplainName();
}

TString TOpRoot::ToString(TExprContext& ctx, const TInfoUnitRegistry&, TExplainContext*) {
    Y_UNUSED(ctx);
    return "Root";
}

TString TOpRoot::PlanToString(TExprContext& ctx, ui32 printOptions) {
    TExplainContext explain;
    auto builder = TStringBuilder();
    for (const auto& [binding, subplan] : PlanProps.Subplans) {
        builder << "Subplan binding to " << PlanProps.InfoUnitRegistry.GetDebugName(binding) << ":\n";
        PlanToStringRec(subplan.Plan.Get(), ctx, builder, 0, printOptions, &explain);
    }
    PlanToStringRec(GetInput().Get(), ctx, builder, 0, printOptions, &explain);
    return builder;
}

void TOpRoot::PlanToStringRec(IOperator* op, TExprContext& ctx, TStringBuilder& builder, int tabs, ui32 printOptions, TExplainContext* explain) const {
    TExplainContext local;
    if (!explain) explain = &local;
    TStringBuilder tabString;
    for (int i = 0; i < tabs; i++) {
        tabString << "  ";
    }

    builder << tabString << op->ToString(ctx, PlanProps.InfoUnitRegistry, explain);
    if (op->Props.StageId.has_value()) {
        builder << " StageId: " << *op->Props.StageId;
    }
    builder << "\n";

    if (printOptions & (EPrintPlanOptions::PrintBasicMetadata | EPrintPlanOptions::PrintFullMetadata) && op->Props.Metadata.has_value()) {
        builder << tabString << " ";
        builder << op->Props.Metadata->ToString(printOptions, PlanProps.InfoUnitRegistry);
        if (printOptions & EPrintPlanOptions::PrintFullMetadata) {
            builder << ", Lineage: {";
            for (const auto id : op->GetOutputIUs()) {
                if (const auto* entry = PlanProps.ColumnLineage.Find(id)) {
                    builder << PlanProps.InfoUnitRegistry.GetDebugName(id) << ": <ColName: " << entry->ColumnName
                        << ", Alias: " << entry->SourceAlias
                        << ", Table: " << entry->TableName
                        << ", Relation: " << entry->Relation
                        << ">, ";
                }
            }
            builder << "}";
        }
        builder << "\n";
    }

    if (printOptions & (EPrintPlanOptions::PrintBasicStatistics | EPrintPlanOptions::PrintFullStatistics) && op->Props.Statistics.has_value()) {
        builder << tabString << " ";
        builder << op->Props.Statistics->ToString(printOptions);
        builder << ", Cost: " << (op->Props.Cost.has_value() ? std::to_string(*op->Props.Cost) : "None") << "\n";
    }

    for (auto c : op->GetChildren()) {
        PlanToStringRec(c, ctx, builder, tabs + 1, printOptions, explain);
    }
}

} // namespace NKikimr::NKqp
