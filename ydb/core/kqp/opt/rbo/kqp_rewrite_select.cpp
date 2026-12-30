#include "kqp_rbo_transformer.h"
#include "kqp_rbo_utils.h"

#include <ydb/core/kqp/common/kqp_yql.h>
#include <ydb/core/kqp/opt/logical/kqp_opt_log_rules.h>

#include <yql/essentials/core/type_ann/type_ann_sql.h>
#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_expr_type_annotation.h>
#include <yql/essentials/core/yql_opt_utils.h>
#include <yql/essentials/utils/log/log.h>

namespace NKikimr::NKqp {

using namespace NYql;
using namespace NYql::NNodes;
using namespace NKikimr::NKqp;
using namespace NYql::NDq;

namespace {

struct TAggregationTraits {
    TVector<TExprNode::TPtr> AggTraitsList;
    TVector<TInfoUnit> KeyColumns;

    // GROUP BY keys alone still need an Aggregate: it emits one row per distinct key, like DISTINCT.
    bool NeedsAggregate() const {
        return !AggTraitsList.empty() || !KeyColumns.empty();
    }
};

const THashSet<TString> SupportedAggregationFunctions{"sum", "min", "max", "count", "avg", "variance_1_1", "some"};

TString GetColumnNameFromGroupRef(TExprNode::TPtr groupRef,
                                  const TVector<std::pair<TInfoUnit, TExprNode::TPtr>>& groupByKeysExpressionsMap) {
    TString colName;
    if (groupRef->ChildrenSize() == 4) {
        colName = TString(groupRef->ChildPtr(3)->Content());
    } else if (groupRef->ChildrenSize() == 3) {
        // In this case we can get a column name from group expr map
        const auto groupByKeyExprId = FromString<uint32_t>(TString(groupRef->ChildPtr(2)->Content()));
        Y_ENSURE(groupByKeysExpressionsMap.size() > groupByKeyExprId, "GroupRef is out of range");
        colName = groupByKeysExpressionsMap[groupByKeyExprId].first.GetFullName();
    } else {
        Y_ENSURE(false, "Invalid children size for `GroupRef`");
    }
    return colName;
}

bool IsExpression(TExprNode::TPtr node) {
    return !node->IsCallable("Member");
}

TExprNode::TPtr GetCallable(TExprNode::TPtr input, const TString& callableName) {
    auto isCallable = [&](const TExprNode::TPtr& node) -> bool {
        if (node->IsCallable(callableName)) {
            return true;
        }
        return false;
    };

    return FindNode(input, isCallable);
}

TCoLambda ReplaceGroupRefs(TCoLambda lambda, const TVector<std::pair<TInfoUnit, TExprNode::TPtr>>& groupByKeysExpressionsMap,
                           TExprContext& ctx) {
    const auto groupRefs = FindNodes(lambda.Body().Ptr(), [](const TExprNode::TPtr& node) {
        return node->IsCallable("YqlGroupRef");
    });
    if (groupRefs.empty()) {
        return lambda;
    }

    TNodeOnNodeOwnedMap replacements;
    for (const auto& groupRef : groupRefs) {
        // clang-format off
        replacements[groupRef.Get()] = Build<TCoMember>(ctx, groupRef->Pos())
            .Struct(lambda.Args().Arg(0))
            .Name<TCoAtom>()
                .Value(GetColumnNameFromGroupRef(groupRef, groupByKeysExpressionsMap))
            .Build()
        .Done().Ptr();
        // clang-format on
    }

    return TCoLambda(ctx.ReplaceNodes(lambda.Ptr(), replacements));
}

using TGroupingIndicators = TVector<std::pair<TInfoUnit, TInfoUnit>>;

TVector<TInfoUnit> GetGroupingIndicatorColumns(const TGroupingIndicators& groupingIndicators) {
    TVector<TInfoUnit> columns;
    columns.reserve(groupingIndicators.size());
    for (const auto& [key, indicator] : groupingIndicators) {
        Y_UNUSED(key);
        columns.push_back(indicator);
    }
    return columns;
}

TExprNode::TListType CollectGroupingCalls(const TExprNode::TPtr& root) {
    return FindNodes(root, [](const TExprNode::TPtr& node) {
        return node->IsCallable("YqlGrouping");
    });
}

ui32 GetGroupingKeyIndex(const TExprNode::TPtr& groupRef) {
    Y_ENSURE(groupRef->IsCallable("YqlGroupRef"), "GROUPING() argument must be a group by key");
    Y_ENSURE(groupRef->ChildrenSize() > 2, "Invalid children size for `GroupRef`");
    return FromString<ui32>(TString(groupRef->Child(2)->Content()));
}

std::set<ui32> CollectGroupingKeyIndexes(const TExprNode::TListType& groupingCalls) {
    std::set<ui32> keyIndexes;
    for (const auto& groupingCall : groupingCalls) {
        for (const auto& groupRef : groupingCall->Children()) {
            keyIndexes.insert(GetGroupingKeyIndex(groupRef));
        }
    }
    return keyIndexes;
}

TExprNode::TPtr ReplaceGroupingCalls(TExprNode::TPtr root, const THashMap<ui32, TInfoUnit>& indicatorByKeyIndex, TExprContext& ctx) {
    TNodeOnNodeOwnedMap replacements;
    for (const auto& groupingCall : CollectGroupingCalls(root)) {
        TExprNode::TPtr mask;
        for (const auto& groupRef : groupingCall->Children()) {
            const auto indicatorIt = indicatorByKeyIndex.find(GetGroupingKeyIndex(groupRef));

            TExprNode::TPtr indicator;
            if (indicatorIt != indicatorByKeyIndex.end()) {
                // clang-format off
                indicator = Build<TCoMember>(ctx, groupingCall->Pos())
                    .Struct(groupRef->HeadPtr())
                    .Name<TCoAtom>()
                        .Value(indicatorIt->second.GetFullName())
                    .Build()
                .Done().Ptr();
                // clang-format on
            } else {
                // clang-format off
                indicator = Build<TCoUint64>(ctx, groupingCall->Pos())
                    .Literal().Build("0")
                .Done().Ptr();
                // clang-format on
            }

            if (!mask) {
                mask = indicator;
                continue;
            }

            // clang-format off
            mask = ctx.Builder(groupingCall->Pos())
                .Callable("+")
                    .Callable(0, "*")
                        .Add(0, mask)
                        .Callable(1, "Uint64")
                            .Atom(0, "2")
                        .Seal()
                    .Seal()
                    .Add(1, indicator)
                .Seal()
                .Build();
            // clang-format on
        }

        Y_ENSURE(mask, "GROUPING() must have at least one argument");
        replacements[groupingCall.Get()] = std::move(mask);
    }

    if (replacements.empty()) {
        return root;
    }
    return ctx.ReplaceNodes(std::move(root), replacements);
}

bool IsAggregation(TExprNode::TPtr node) { return node->IsCallable("YqlAgg"); }

TString GetAggregationFunction(TExprNode::TPtr node) {
    if (node->IsCallable("YqlAggFactory")) {
        return TString(node->ChildPtr(0)->Content());
    }
    return TString(node->Content());
}

bool IsNestedSelectNode(const TExprNode::TPtr& node) {
    return node->IsCallable({"YqlSelect", "KqpExprSublink", "KqpInSublink", "KqpExistsSublink"});
}

void CollectAggregationsImpl(const TExprNode::TPtr& node, TVector<TExprNode::TPtr>& aggregations,
                             THashSet<const TExprNode*>& visited) {
    if (!visited.insert(node.Get()).second || IsNestedSelectNode(node)) {
        return;
    }

    if (IsAggregation(node)) {
        if (node->ChildrenSize() == 2) {
            Y_ENSURE(node->ChildPtr(0)->Content() == "count", "Unsupported aggregation function for *");
        } else if (node->ChildrenSize() == 3) {
            Y_ENSURE(!IsAggregation(node->ChildPtr(2)), "Nested aggregation is not supported, aka f(g(a))");
        } else if (node->ChildrenSize() == 4) {
            Y_ENSURE(!IsAggregation(node->ChildPtr(3)), "Nested aggregation is not supported, aka f(g(a))");
        }

        if (!!GetSetting(*node->Child(1), "distinct")) {
            const ui32 index = node->ChildrenSize() == 3 ? 2 : 3;
            Y_ENSURE(!IsExpression(node->ChildPtr(index)), "Nested distinct on expression is not supported, aka f(distinct a x b)");
        }

        const TString aggFunction = GetAggregationFunction(node->ChildPtr(0));
        Y_ENSURE(SupportedAggregationFunctions.count(aggFunction),
                 "Aggregation function " + aggFunction + " is not supported ");

        aggregations.push_back(node);
        return;
    }

    for (ui32 i = 0; i < node->ChildrenSize(); ++i) {
        CollectAggregationsImpl(node->ChildPtr(i), aggregations, visited);
    }
}

TVector<TExprNode::TPtr> CollectAggregations(TExprNode::TPtr node) {
    TVector<TExprNode::TPtr> aggregations;
    THashSet<const TExprNode*> visited;
    CollectAggregationsImpl(node, aggregations, visited);
    return aggregations;
}

TExprNode::TPtr BuildJoinKeys(const TVector<TInfoUnit> &joinKeys, const TVector<TString> &leftSideAliases,
                              TExprContext &ctx, TPositionHandle pos) {
    Y_ENSURE(!(joinKeys.size() & 1), "Join key size is not even");
    TVector<TDqJoinKeyTuple> keys;
    for (ui32 i = 0; i < joinKeys.size(); i += 2) {
        auto leftSideKey = joinKeys[i];
        auto rightSideKey = joinKeys[i + 1];
        if (std::find(leftSideAliases.begin(), leftSideAliases.end(), rightSideKey.GetAlias()) != leftSideAliases.end()) {
            std::swap(leftSideKey, rightSideKey);
        }
        // clang-format off
        keys.push_back(Build<TDqJoinKeyTuple>(ctx, pos)
                           .LeftLabel()
                               .Value(leftSideKey.GetAlias())
                           .Build()
                           .LeftColumn()
                               .Value(leftSideKey.GetColumnName())
                           .Build()
                           .RightLabel()
                               .Value(rightSideKey.GetAlias())
                           .Build()
                           .RightColumn()
                               .Value(rightSideKey.GetColumnName())
                           .Build()
                      .Done());
        // clang-format on
    }
    return Build<TDqJoinKeyTupleList>(ctx, pos).Add(keys).Done().Ptr();
}

TExprNode::TPtr BuildAggregationTraits(const TString& originalColName, const TString& aggFunction, const TString& resultColName, TExprContext& ctx,
                                       TPositionHandle pos, bool distinct = false) {
    // clang-format off
    auto aggTraitsBuilder = Build<TKqpOpAggregationTraits>(ctx, pos)
        .OriginalColName<TCoAtom>()
            .Value(originalColName)
        .Build()
        .AggregationFunction<TCoAtom>()
            .Value(aggFunction)
        .Build()
        .ResultColName<TCoAtom>()
            .Value(resultColName)
        .Build();
    // clang-format on

    if (distinct) {
        // clang-format off
        aggTraitsBuilder
            .Distinct<TCoAtom>()
                .Value("distinct")
            .Build();
        // clang-format on
    }

    return aggTraitsBuilder.Done().Ptr();
}

TExprNode::TPtr BuildAggregate(TExprNode::TPtr resultExpr, const TVector<TExprNode::TPtr>& aggTraitsList, const TVector<TInfoUnit> &keys,
                               bool distinctAll,
                               TExprContext& ctx, TPositionHandle pos) {
    TVector<TCoAtom> keyColumns;
    for (const auto& column : keys) {
        // clang-format off
        auto keyColumn = Build<TCoAtom>(ctx, pos)
            .Value(column.GetFullName())
        .Done();
        // clang-format on
        keyColumns.push_back(keyColumn);
    }

    // clang-format off
    return Build<TKqpOpAggregate>(ctx, pos)
        .Input(resultExpr)
        .AggregationTraitsList<TKqpOpAggregationTraitsList>()
            .Add(aggTraitsList)
        .Build()
        .KeyColumns<TCoAtomList>()
            .Add(keyColumns)
        .Build()
        .DistinctAll<TCoAtom>()
            .Value(distinctAll ? "True" : "False")
        .Build()
    .Done().Ptr();
    // clang-format on
}

TExprNode::TPtr BuildGroupingSets(TExprNode::TPtr aggregate, const TVector<TVector<TInfoUnit>>& groupingSets,
                                  const TGroupingIndicators& groupingIndicators, TExprContext& ctx, TPositionHandle pos) {
    TVector<TKqpOpGroupingSet> groupingSetNodes;
    groupingSetNodes.reserve(groupingSets.size());
    for (const auto& groupingSet : groupingSets) {
        TVector<TCoAtom> keys;
        keys.reserve(groupingSet.size());
        for (const auto& key : groupingSet) {
            keys.push_back(Build<TCoAtom>(ctx, pos).Value(key.GetFullName()).Done());
        }
        groupingSetNodes.push_back(Build<TKqpOpGroupingSet>(ctx, pos).Add(keys).Done());
    }

    TVector<TKqpOpGroupingIndicator> groupingIndicatorNodes;
    groupingIndicatorNodes.reserve(groupingIndicators.size());
    for (const auto& [key, indicator] : groupingIndicators) {
        TVector<TCoAtom> pair{Build<TCoAtom>(ctx, pos).Value(key.GetFullName()).Done(),
                              Build<TCoAtom>(ctx, pos).Value(indicator.GetFullName()).Done()};
        groupingIndicatorNodes.push_back(Build<TKqpOpGroupingIndicator>(ctx, pos).Add(pair).Done());
    }

    // clang-format off
    return Build<TKqpOpGroupingSets>(ctx, pos)
        .Input(aggregate)
        .GroupingSets<TKqpOpGroupingSetList>()
            .Add(groupingSetNodes)
        .Build()
        .GroupingIndicators<TKqpOpGroupingIndicatorList>()
            .Add(groupingIndicatorNodes)
        .Build()
    .Done().Ptr();
    // clang-format on
}

TVector<std::pair<TInfoUnit, TExprNode::TPtr>> BuildExpressionsFromColumns(const TVector<TInfoUnit>& colNames, TExprContext& ctx,
                                                                           TPositionHandle pos) {
    TVector<std::pair<TInfoUnit, TExprNode::TPtr>> renameExprMap;
    for (const auto& colName : colNames) {
        // clang-format off
        auto lambda = Build<TCoLambda>(ctx, pos)
            .Args({"arg"})
            .Body<TCoMember>()
                .Struct("arg")
                .Name<TCoAtom>()
                    .Value(colName.GetFullName())
                .Build()
            .Build()
        .Done().Ptr();
        // clang-format on
        renameExprMap.push_back({colName, lambda});
    }

    return renameExprMap;
}

TExprNode::TPtr BuildAggregateExpressionMap(TExprNode::TPtr resultExpr,
                                            const TVector<std::tuple<TInfoUnit, TExprNode::TPtr, bool>>& aggFieldsExpressionsMap,
                                            const TVector<std::pair<TInfoUnit, TExprNode::TPtr>>& groupByKeysExpressionsMap,
                                            TExprContext& ctx, TPositionHandle pos, bool project = true) {
    // Add expressions
    TVector<TExprNode::TPtr> mapElements;
    for (const auto& [colName, expr, forceOptional] : aggFieldsExpressionsMap) {
        // clang-format off
        mapElements.push_back(Build<TKqpOpMapElementLambda>(ctx, pos)
            .Input(resultExpr)
            .Variable()
                .Value(colName.GetFullName())
            .Build()
            .Lambda(expr)
            .ForceOptional()
                .Value(forceOptional ? "True" : "False")
            .Build()
        .Done().Ptr());
        // clang-format on
    }

    // Add expressions for group by keys.
    for (const auto& [colName, expr] : groupByKeysExpressionsMap) {
        // clang-format off
        mapElements.push_back(Build<TKqpOpMapElementLambda>(ctx, pos)
            .Input(resultExpr)
            .Variable()
                .Value(colName.GetFullName())
            .Build()
            .Lambda(expr)
            .ForceOptional().Value("False").Build()
        .Done().Ptr());
        // clang-format on
    }

    // clang-format off
    auto builder = Build<TKqpOpMap>(ctx, pos)
        .Input(resultExpr)
        .MapElements()
            .Add(mapElements)
        .Build();

    if (!project) {
        return builder.Done().Ptr();
    }

    return builder
        .Project()
            .Value("true")
        .Build()
    .Done().Ptr();
    // clang-format on
}

TString GenerateUniqueColumnName(ui64& uniqueId, const TString& prefix, const TString& colName) {
    TStringBuilder strBuilder;
    strBuilder << "__kqp_";
    strBuilder << prefix;
    strBuilder << "_";
    strBuilder << colName;
    strBuilder << "_";
    strBuilder << ToString(uniqueId++);
    return strBuilder;
}

void ToCamelCase(std::string& s) {
    char previous = ' ';
    auto f = [&](char current) {
        char result = (std::isblank(previous) && std::isalpha(current)) ? std::toupper(current) : std::tolower(current);
        previous = current;
        return result;
    };
    std::transform(s.begin(), s.end(), s.begin(), f);
}

TVector<TInfoUnit> GetSortDependencies(TExprNode::TPtr sort,
                                       const TVector<std::pair<TInfoUnit, TExprNode::TPtr>>& groupByKeysExpressionsMap) {
    TVector<TInfoUnit> result;
    for (const auto& sortItem : sort->Child(1)->Children()) {
        auto sortLambda = TCoLambda(sortItem->ChildPtr(1));
        TVector<TInfoUnit> lambdaMembers;
        const auto groupRefs = FindNodes(sortLambda.Body().Ptr(), [](const TExprNode::TPtr& node) {
            return node->IsCallable("YqlGroupRef");
        });
        if (!groupRefs.empty()) {
            for (const auto& groupRef : groupRefs) {
                lambdaMembers.emplace_back(GetColumnNameFromGroupRef(groupRef, groupByKeysExpressionsMap));
            }
        } else {
            GetAllMembers(sortLambda.Ptr(), lambdaMembers);
        }

        for (const auto& member : lambdaMembers) {
            if (std::find(result.begin(), result.end(), member) == result.end()) {
                result.push_back(member);
            }
        }
    }
    return result;
}

// A DISTINCT row can be sorted using its projected values. Bind a grouped expression
// to its SELECT name before visiting its children, e.g. (b % 2) + 1 when b % 2 AS k is selected.
TExprNode::TPtr BindDistinctSort(TExprNode::TPtr sort, const TVector<std::pair<TString, TExprNode::TPtr>>& projectedGroups,
                                 const THashMap<TStringBuf, TExprNode::TPtr>& projectedMembers, TExprContext& ctx) {
    TNodeOnNodeOwnedMap replacements;
    for (const auto& item : sort->Tail().Children()) {
        const auto& lambda = *item->Child(1);
        const auto row = lambda.Head().HeadPtr();
        VisitExpr(lambda.TailPtr(), [&](const TExprNode::TPtr& node) {
            if (node->IsCallable({"YqlSelect", "YqlSubLink"})) {
                return false;
            }
            if (!node->IsCallable()) {
                return true;
            }
            for (const auto& [name, projection] : projectedGroups) {
                if (projection->Tail().IsCallable(node->Content()) &&
                    CompareExprTreeParts(*node, projection->Tail(), {{row.Get(), 0}, {projection->Head().Child(0), 0}})) {
                    replacements[node.Get()] = ctx.NewCallable(node->Pos(), "Member", {row, ctx.NewAtom(node->Pos(), name)});
                    return false;
                }
            }
            if (node->IsCallable("YqlGroupRef") && node->Child(0) == row.Get()) {
                // A star can project a grouping key as a Member of the input row.
                const auto* name = node->ChildrenSize() == 4 ? projectedMembers.FindPtr(node->Tail().Content()) : nullptr;
                // The legacy optimizer also rejects SELECT DISTINCT queries that order by an unselected grouping key.
                Y_ENSURE(name, "for SELECT DISTINCT, ORDER BY expressions must appear in select list");
                replacements[node.Get()] = ctx.NewCallable(node->Pos(), "Member", {row, *name});
                return false;
            }
            return true;
        });
    }
    return ctx.ReplaceNodes(std::move(sort), replacements);
}

TExprNode::TPtr BuildSort(TExprNode::TPtr input, TExprNode::TPtr sort,
                          const TVector<std::pair<TInfoUnit, TExprNode::TPtr>>& groupByKeysExpressionsMap, TExprContext& ctx) {
    TVector<TExprNode::TPtr> sortElements;

    for (auto sortItem : sort->Child(1)->Children()) {
        Y_ENSURE(sortItem->ChildPtr(1)->IsLambda());
        auto sortLambda = TCoLambda(sortItem->ChildPtr(1));
        auto direction = sortItem->Child(2);
        auto nullsFirst = sortItem->Child(3);

        sortLambda = ReplaceGroupRefs(sortLambda, groupByKeysExpressionsMap, ctx);

        // clang-format off
        sortElements.push_back(Build<TKqpOpSortElement>(ctx, input->Pos())
            .Input(input)
            .Direction(direction)
            .NullsFirst(nullsFirst)
            .Lambda(sortLambda)
            .Done().Ptr());
        // clang-format on
    }

    // clang-format off
    return Build<TKqpOpSort>(ctx, input->Pos())
        .Input(input)
        .SortExpressions().Add(sortElements).Build()
        .Done().Ptr();
    // clang-format on
}

TExprNode::TPtr GetTableSourceType(const NYql::TKikimrTableDescription& desc, TExprContext& ctx, TPositionHandle pos) {
    TString source;
    switch (desc.Metadata->Kind) {
        case NYql::EKikimrTableKind::Datashard:
        case NYql::EKikimrTableKind::SysView:
            source = "Row";
            break;
        case NYql::EKikimrTableKind::Olap:
            source = "Column";
            break;
        default:
            Y_ENSURE(false, "Unexpected table kind: " << (ui32)desc.Metadata->Kind);
            break;
    }

    // clang-format off
    return Build<TCoAtom>(ctx, pos)
        .Value(source)
    .Done().Ptr();
    // clang-format on
}

// The settings of a table read that the relational optimizer keeps: ForcePrimary, set by VIEW PRIMARY KEY or when
// automatic index selection is disabled, so that the read is not redirected to an index.
TExprNode::TPtr BuildOpReadSettings(const TKqlReadTableRangesBase& read, TExprContext& ctx, TPositionHandle pos) {
    TKqpReadTableSettings settings;
    settings.ForcePrimary = TKqpReadTableSettings::Parse(read).ForcePrimary;
    return settings.BuildNode(ctx, pos).Ptr();
}

// Imports a read of the index named by VIEW as a read of the main table which carries the index name. The rules read
// the index then, as the old optimizer does: with the ranges of the predicate and the columns the query needs, or by a
// lookup join. Null for an index which only the expansion of the read here reads.
TExprNode::TPtr BuildViewIndexOpRead(const TKqlReadTableIndexRanges& read, TStringBuf alias, const TKqpOptimizeContext& kqpCtx,
                                     ui64& uniqueSourceIdCounter, TExprContext& ctx, TPositionHandle pos) {
    const auto& tableDesc = kqpCtx.Tables->ExistingTable(kqpCtx.Cluster, read.Table().Path());
    if (tableDesc.Metadata->Kind != EKikimrTableKind::Datashard) {
        return nullptr;
    }
    const auto [indexMeta, index] = tableDesc.Metadata->GetIndex(read.Index().Value());
    if (!indexMeta || !index) {
        return nullptr;
    }
    Y_ENSURE(!TIndexDescription::IsVectorIndex(index->Type), "Vector index reads require the YQL optimizer");
    Y_ENSURE(index->Type != TIndexDescription::EType::GlobalJson && index->Type != TIndexDescription::EType::GlobalJsonCompact,
        "JSON index reads require the YQL optimizer");
    if (!read.Ranges().Maybe<TCoVoid>()) {
        return nullptr;
    }
    switch (index->Type) {
        case TIndexDescription::EType::GlobalSync:
        case TIndexDescription::EType::GlobalSyncUnique:
        case TIndexDescription::EType::GlobalAsync:
            break;
        default:
            return nullptr;
    }

    if (kqpCtx.Config->GetEnableFallbackOnRowTables()) {
        Y_ENSURE(false, "Fallback due to row table flag");
    }

    // clang-format off
    return Build<TKqpOpRead>(ctx, pos)
        .Table(read.Table())
        .Alias().Build(alias)
        .Columns(read.Columns())
        .SourceType(GetTableSourceType(tableDesc, ctx, pos))
        .UniqueId().Value(ToString(uniqueSourceIdCounter++)).Build()
        .Settings(BuildOpReadSettings(read, ctx, pos))
        .Index(read.Index())
    .Done().Ptr();
    // clang-format on
}

TExprNode::TPtr GetMember(TExprNode::TPtr node) {
    TExprNode::TPtr member = node;
    return member->IsCallable("Member") ? member : nullptr;
}

void FlattenNestedConjunctionsRec(TExprNode::TPtr node, TVector<TExprNode::TPtr> & conjuncts) {
    if (TCoAnd::Match(node.Get())) {
        for (auto c : node->Children()) {
            FlattenNestedConjunctionsRec(c, conjuncts);
        }
    } else {
        conjuncts.push_back(node);
    }
}

TExprNode::TPtr FlattenNestedConjunctions(TExprNode::TPtr node, TExprContext &ctx) {
    auto lambda = TCoLambda(node);
    auto body = lambda.Body().Ptr();

    if (TCoAnd::Match(body.Get())) {
        TVector<TExprNode::TPtr> conjuncts;
        FlattenNestedConjunctionsRec(body, conjuncts);
        if (conjuncts.size() <= 2) {
            return node;
        }
        auto newLambdaBody = Build<TCoAnd>(ctx, node->Pos()).Add(conjuncts).Done().Ptr();

        // clang-format off
        return Build<TCoLambda>(ctx, node->Pos())
            .Args(lambda.Args())
            .Body(newLambdaBody)
            .Done().Ptr();
        // clang-format on
    }

    return node;
}

TExprNode::TPtr NormalizeMemberNames(TExprNode::TPtr node, TExprContext& ctx, TPositionHandle pos) {
    auto isMember = [&](const TExprNode::TPtr& node) -> bool {
        if (node->IsCallable("Member")) {
            return true;
        }
        return false;
    };

    TNodeOnNodeOwnedMap replaces;
    const auto members = FindNodes(node, isMember);
    for (const auto& member : members) {
        const TString colName(TCoMember(member).Name().StringValue());
        if (colName.StartsWith("_alias_")) {
            const auto [alias, column] = SplitAliasedMemberName(colName);
            const TString newMemberName = alias + "." + column;
            // clang-format off
            auto newMember = Build<TCoMember>(ctx, pos)
                .Struct(member->ChildPtr(0))
                .Name<TCoAtom>()
                    .Value(newMemberName)
                .Build()
            .Done().Ptr();
            // clang-format on
            replaces[member.Get()] = newMember;
        }
    }

    if (replaces.empty()) {
        return node;
    }

    // SELECT * creates a lambda per column. ReplaceNodes copies the entire replacement
    // map at each lambda, while RemapExpr shares it across the traversal.
    TExprNode::TPtr output;
    const auto status = RemapExpr(node, output, replaces, ctx, TOptimizeExprSettings(nullptr));
    Y_ENSURE(status.Level != IGraphTransformer::TStatus::Error && output, "Failed to normalize member names");
    return output;
}

void SplitByAnd(TExprNode::TPtr node, TVector<TExprNode::TPtr>& predicates) {
    if (!TCoAnd::Match(node.Get())) {
        predicates.push_back(node);
        return;
    }

    for (ui32 i = 0; i < node->ChildrenSize(); ++i) {
        SplitByAnd(node->ChildPtr(i), predicates);
    }
}

bool IsJoinKeys(TExprNode::TPtr node, TExprNode::TPtr lambdaArg) {
    if (!TCoCmpEqual::Match(node.Get())) {
        return false;
    }

    auto equalOp = TCoCmpEqual(node);
    auto left = equalOp.Left().Ptr();
    auto right = equalOp.Right().Ptr();
    if (!left->IsCallable("Member") || !right->IsCallable("Member")) {
        return false;
    }

    return left->ChildPtr(0) == lambdaArg.Get() && right->ChildPtr(0) == lambdaArg.Get();
}

void ExtractJoinKeysAndPredicates(TExprNode::TPtr node, TVector<TInfoUnit>& joinKeys, TVector<TExprNode::TPtr>& joinPredicates) {
    Y_ENSURE(node->IsLambda());
    auto lambda = TCoLambda(node);

    // YQL select contains a bunch of these for some reason
    if (node->Child(1)->IsCallable("Bool") && node->Child(1)->Child(0)->Content() == "true") {
        return;
    }

    TVector<TExprNode::TPtr> predicates;
    SplitByAnd(lambda.Body().Ptr(), predicates);

    for (const auto& predicate : predicates) {
        if (IsJoinKeys(predicate, lambda.Args().Arg(0).Ptr())) {
            TVector<TInfoUnit> currentJoinKeys;
            GetAllMembers(predicate, currentJoinKeys);
            joinKeys.insert(joinKeys.end(), currentJoinKeys.begin(), currentJoinKeys.end());
        } else {
            joinPredicates.push_back(predicate);
        }
    }
}

TExprNode::TPtr CombineByAnd(TVector<TExprNode::TPtr> &predicates, TExprContext &ctx, TPositionHandle pos) {
    Y_ENSURE(predicates.size());
    if (predicates.size() == 1) {
        return predicates.front();
    }

    // clang-format off
    return Build<TCoAnd>(ctx, pos)
        .Add(predicates)
    .Done().Ptr();
    // clang-format on
}

[[maybe_unused]]
TExprNode::TPtr BuildFilter(TExprNode::TPtr input, TExprNode::TPtr lambdaArg, TVector<TExprNode::TPtr> &predicates, TExprContext &ctx, TPositionHandle pos) {
    auto predicate = CombineByAnd(predicates, ctx, pos);
    // clang-format off
    return Build<TKqpOpFilter>(ctx, pos)
        .Input(input)
        .Lambda<TCoLambda>()
            .Args({"_filter_arg_"})
            .Body<TExprApplier>()
                .Apply(TExprBase(predicate))
                .With(TExprBase(lambdaArg), "_filter_arg_")
            .Build()
        .Build()
    .Done().Ptr();
    // clang-format on
}

TExprNode::TPtr BuildJoinFilter(TExprNode::TPtr leftInput, TExprNode::TPtr rightInput, TExprNode::TPtr lambdaArg, TExprNode::TPtr predicate, TExprContext &ctx, TPositionHandle pos) {
    // clang-format off
    return Build<TKqpOpJoinFilter>(ctx, pos)
        .LeftInput(leftInput)
        .RightInput(rightInput)
        .Lambda<TCoLambda>()
            .Args({"_filter_arg_"})
            .Body<TExprApplier>()
                .Apply(TExprBase(predicate))
                .With(TExprBase(lambdaArg), "_filter_arg_")
            .Build()
        .Build()
    .Done().Ptr();
    // clang-format on
}

bool IsSuitableToEliminateColumn(const TString& colName, const THashMap<TString, std::pair<TString, TString>>& candidateForElimation,
                                 const THashMap<TString, std::pair<TString, TString>>& candidateForHolders) {
    const auto itElimination = candidateForElimation.find(colName);
    if (itElimination == candidateForElimation.cend()) {
        return false;
    }
    const auto itHolder = candidateForHolders.find(colName);
    if (itHolder == candidateForHolders.cend()) {
        return false;
    }
    // Aggregation functions are the same.
    return itElimination->second.second == itHolder->second.second;
}

void EliminateDuplicateAggregations(TVector<std::tuple<TInfoUnit, TExprNode::TPtr, bool>>& expressionsMapPreAgg, TAggregationTraits& aggTraits,
                                    const TVector<std::tuple<TInfoUnit, TExprNode::TPtr, bool>>& expressionsMapPostAgg, TExprNode::TPtr& havingFilterLambda,
                                    TExprContext& ctx, TPositionHandle pos) {
    if (!havingFilterLambda) {
        return;
    }

    auto membersToReplaces = FindNodes(TCoLambda(havingFilterLambda).Body().Ptr(), [](const TExprNode::TPtr& node) { return node->IsCallable("Member"); });
    if (membersToReplaces.size() == 0 || membersToReplaces.size() > 1) {
        return;
    }

    // Collect all columns which are needed after aggregations.
    THashSet<TString> aggregationResults;
    for (const auto& expression : expressionsMapPostAgg) {
        auto lambda = TCoLambda(get<1>(expression));
        const auto members = FindNodes(lambda.Body().Ptr(), [](const TExprNode::TPtr& node) { return node->IsCallable("Member"); });
        for (const auto& member : members) {
            aggregationResults.emplace(TCoMember(member).Name().StringValue());
        }
    }

    // Make a map: aggregation input col name -> aggregation output col name.
    THashMap<TString, std::pair<TString, TString>> inputToOutputAggregation;
    for (const auto& aggTraits : aggTraits.AggTraitsList) {
        const auto kqpAggTraits = TKqpOpAggregationTraits(aggTraits);
        const TString originalColName = kqpAggTraits.OriginalColName().StringValue();
        const TString resultColName = kqpAggTraits.ResultColName().StringValue();
        const TString aggFunc = kqpAggTraits.AggregationFunction().StringValue();
        inputToOutputAggregation.emplace(originalColName, std::make_pair(resultColName, aggFunc));
    }

    // Collect candidates for elimination.
    THashMap<TString, std::pair<TString, TString>> candidatesForElimination;
    THashMap<TString, std::pair<TString, TString>> candidatesForHolders;
    for (const auto& expression : expressionsMapPreAgg) {
        const TString originalColName = get<0>(expression).GetFullName();
        auto lambda = TCoLambda(get<1>(expression));
        if (auto maybeMember = lambda.Body().Maybe<TCoMember>()) {
            const auto it = inputToOutputAggregation.find(originalColName);
            Y_ENSURE(it != inputToOutputAggregation.cend());
            const auto& resultColName = it->second.first;
            const TString& aggFunc = it->second.second;
            const TString memberName = maybeMember.Cast().Name().StringValue();

            if (!aggregationResults.contains(resultColName)) {
                candidatesForElimination.emplace(memberName, std::make_pair(originalColName, aggFunc));
            } else {
                candidatesForHolders.emplace(memberName, std::make_pair(originalColName, aggFunc));
            }
        }
    }

    // Eliminate expr in pre aggregation map.
    THashMap<TString, TString> aggregationsToEliminate;
    TVector<std::tuple<TInfoUnit, TExprNode::TPtr, bool>> newExpressionsMapPreAgg;
    THashSet<TString> taken;
    for (const auto& expression : expressionsMapPreAgg) {
        auto lambda = TCoLambda(get<1>(expression));
        const TString colName = get<0>(expression).GetFullName();
        if (auto maybeMember = lambda.Body().Maybe<TCoMember>()) {
            const auto colName = maybeMember.Cast().Name().StringValue();
            if (!taken.contains(colName) && IsSuitableToEliminateColumn(colName, candidatesForElimination, candidatesForHolders)) {
                const auto& originalColName = candidatesForHolders[colName].first;
                Y_ENSURE(inputToOutputAggregation.contains(originalColName));
                aggregationsToEliminate.emplace(candidatesForElimination[colName].first, inputToOutputAggregation[originalColName].first);
                taken.insert(colName);
                continue;
            }
        }
        newExpressionsMapPreAgg.push_back(expression);
    }

    // This better to implement in rbo.
    if (aggregationsToEliminate.empty() || aggregationsToEliminate.size() > 1) {
        return;
    }

    // Eliminate agg traits.
    TVector<TExprNode::TPtr> newAggTraitsList;
    TString newHavingColName;
    for (const auto& aggTraits : aggTraits.AggTraitsList) {
        const auto kqpAggTraits = TKqpOpAggregationTraits(aggTraits);
        const TString originalColName = kqpAggTraits.OriginalColName().StringValue();
        if (!aggregationsToEliminate.contains(originalColName)) {
            newAggTraitsList.push_back(kqpAggTraits.Ptr());
        } else {
            newHavingColName = aggregationsToEliminate[originalColName];
        }
    }

    aggTraits.AggTraitsList.swap(newAggTraitsList);
    expressionsMapPreAgg.swap(newExpressionsMapPreAgg);

    // Replace name in filter.
    // clang-format off
    auto newArg = ctx.NewArgument(pos, "new_arg");
    auto newMember = Build<TCoMember>(ctx, pos)
        .Struct(newArg)
        .Name<TCoAtom>()
            .Value(newHavingColName)
        .Build()
    .Done().Ptr();
    // clang-format on

    TNodeOnNodeOwnedMap nodeReplacementMap;
    nodeReplacementMap[membersToReplaces.front().Get()] = newMember;

    // clang-format off
    havingFilterLambda = Build<TCoLambda>(ctx, pos)
        .Args({newArg})
        .Body(ctx.ReplaceNodes(TCoLambda(havingFilterLambda).Body().Ptr(), nodeReplacementMap))
    .Done().Ptr();
    // clang-format on
}

struct TWindowFuncTraits {
    TString Function;
    TString Kind;
    TVector<TString> Arguments;
    TString ResultColName;
};

struct TWindowSortKey {
    TString Column;
    TString Direction;
    TString NullsFirst;
};

struct TWindowTraits {
    TString Name;
    TVector<TString> PartitionKeys;
    TVector<TWindowSortKey> SortKeys;
    TString FrameType = "Rows";
    TString BeginKind = "UnboundedPreceding";
    ui64 BeginValue = 0;
    TString EndKind = "CurrentRow";
    ui64 EndValue = 0;
    TVector<TWindowFuncTraits> Funcs;
};

const THashSet<TString> SupportedWindowFunctions{"sum", "min", "max", "count", "avg", "rank", "denserank", "rownumber"};

TString NormalizeColumnName(const TString& colName) {
    if (!colName.StartsWith("_alias_")) {
        return colName;
    }
    const auto [alias, column] = SplitAliasedMemberName(colName);
    return alias + "." + column;
}

bool IsWindowCall(const TExprNode::TPtr& node) {
    return node->IsCallable("YqlWin") || node->IsCallable("YqlAggWin");
}

void CollectWindowCallsImpl(const TExprNode::TPtr& node, TVector<TExprNode::TPtr>& calls,
                            THashSet<const TExprNode*>& visited) {
    if (!visited.insert(node.Get()).second || IsNestedSelectNode(node)) {
        return;
    }

    if (IsWindowCall(node)) {
        calls.push_back(node);
        return;
    }
    for (ui32 i = 0; i < node->ChildrenSize(); ++i) {
        CollectWindowCallsImpl(node->ChildPtr(i), calls, visited);
    }
}

TVector<TExprNode::TPtr> CollectWindowCalls(const TExprNode::TPtr& node) {
    TVector<TExprNode::TPtr> calls;
    THashSet<const TExprNode*> visited;
    CollectWindowCallsImpl(node, calls, visited);
    return calls;
}

// YqlWin holds the name directly, YqlAggWin wraps it in a YqlWinFactory.
TString GetWindowFunctionName(const TExprNode::TPtr& call) {
    if (call->IsCallable("YqlWin")) {
        return TString(call->Child(0)->Content());
    }
    const auto factory = call->ChildPtr(0);
    Y_ENSURE(factory->IsCallable("YqlWinFactory"), "Expected YqlWinFactory, got " << factory->Content());
    return TString(factory->Child(0)->Content());
}

TString GetWindowName(const TExprNode::TPtr& call) {
    return TString(call->Child(1)->Content());
}

TString GetSettingValue(const TExprNode& settings, const TString& name) {
    for (const auto& setting : settings.Children()) {
        if (setting->ChildrenSize() >= 2 && setting->Child(0)->Content() == name) {
            return TString(setting->Child(1)->Content());
        }
    }
    return {};
}

bool HasSettingValue(const TExprNode& settings, const TString& name) {
    for (const auto& setting : settings.Children()) {
        if (setting->ChildrenSize() >= 1 && setting->Child(0)->Content() == name) {
            return true;
        }
    }
    return false;
}

ui64 GetFrameBoundValue(const TExprNode& settings, const TString& name) {
    for (const auto& setting : settings.Children()) {
        if (setting->ChildrenSize() >= 2 && setting->Child(0)->Content() == name) {
            auto value = setting->ChildPtr(1);
            // FIXME: That means this value could be evaluated at the compile time. Add more tests 1 + 2 for the frame bound.
            while (value->IsCallable("EvaluateExpr")) {
                value = value->ChildPtr(0);
            }
            Y_ENSURE(value->IsCallable() && value->ChildrenSize() >= 1, "Unsupported window frame bound expression");
            return FromString<ui64>(TString(value->Child(0)->Content()));
        }
    }
    return 0;
}

TString FrameBoundKindFromAtom(const TString& atom) {
    if (atom == "up") {
        return "UnboundedPreceding";
    } else if (atom == "p") {
        return "Preceding";
    } else if (atom == "c") {
        return "CurrentRow";
    } else if (atom == "f") {
        return "Following";
    }
    Y_ENSURE(atom == "uf", "Unknown window frame bound: " << atom);
    return "UnboundedFollowing";
}

TExprNode::TPtr BuildAggregationPipeline(TExprNode::TPtr resultExpr, TVector<std::tuple<TInfoUnit, TExprNode::TPtr, bool>>&& expressionsMapPreAgg,
                                         const TVector<std::pair<TInfoUnit, TExprNode::TPtr>>& groupByKeysExpressionsMap, TAggregationTraits&& aggTraits,
                                         TAggregationTraits&& distinctAggregationTraitsPostAggregate, TExprNode::TPtr& havingFilterLambda,
                                         TVector<std::tuple<TInfoUnit, TExprNode::TPtr, bool>>&& expressionsMapPostAgg,
                                         const TVector<TVector<TInfoUnit>>& groupingSets, const TGroupingIndicators& groupingIndicators,
                                         TExprContext& ctx, TPositionHandle pos, bool additivePostAggMap = false) {
    Y_ENSURE(groupingIndicators.empty() || (!groupingSets.empty() && aggTraits.NeedsAggregate()),
             "GROUPING() is supported only for grouping sets over an aggregation");

    // While processing aggregations and having we could have the same aggregations functions on the same column, here we want to eliminate them.
    // TODO: Make a special rule in optimizer for that and support more cases, currently we support only simple one aka:
    // select f(a) ... having f(a) > val ...;
    if (distinctAggregationTraitsPostAggregate.AggTraitsList.empty()) {
        EliminateDuplicateAggregations(expressionsMapPreAgg, aggTraits, expressionsMapPostAgg, havingFilterLambda, ctx, pos);
    }
    // In case we have an expression for aggregation - f(a + b ...) or group by.
    if (!expressionsMapPreAgg.empty() || !groupByKeysExpressionsMap.empty()) {
        resultExpr = BuildAggregateExpressionMap(resultExpr, expressionsMapPreAgg, groupByKeysExpressionsMap, ctx, pos);
    }
    // Build Aggreegate.
    if (aggTraits.NeedsAggregate()) {
        resultExpr = BuildAggregate(resultExpr, aggTraits.AggTraitsList, aggTraits.KeyColumns, /*distinct=*/false, ctx, pos);
        if (!groupingSets.empty()) {
            // Emit grouping sets.
            resultExpr = BuildGroupingSets(resultExpr, groupingSets, groupingIndicators, ctx, pos);
        }
    }
     // Build a having filter for aggregation result.
    if (havingFilterLambda) {
        // clang-format off
        resultExpr = Build<TKqpOpFilter>(ctx, pos)
            .Input(resultExpr)
            .Lambda(havingFilterLambda)
        .Done().Ptr();
        // clang-format on
    }
    // In case we have an expression on aggregation - f(...) x b.
    if (!expressionsMapPostAgg.empty()) {
        TVector<TInfoUnit> passThroughColumns = aggTraits.KeyColumns;
        const auto indicatorColumns = GetGroupingIndicatorColumns(groupingIndicators);
        passThroughColumns.insert(passThroughColumns.end(), indicatorColumns.begin(), indicatorColumns.end());

        resultExpr = BuildAggregateExpressionMap(resultExpr, expressionsMapPostAgg, BuildExpressionsFromColumns(passThroughColumns, ctx, pos), ctx, pos,
                                                 /*project=*/!additivePostAggMap);
    }
    // Build distinct aggregate post aggregate.
    if (!distinctAggregationTraitsPostAggregate.AggTraitsList.empty()) {
        resultExpr = BuildAggregate(resultExpr, distinctAggregationTraitsPostAggregate.AggTraitsList, distinctAggregationTraitsPostAggregate.KeyColumns,
                                    /*distinct=*/true, ctx, pos);
    }

    return resultExpr;
}

void ProcessAggregations(TExprNode::TPtr lambdaToProcess, TString&& resultColName, THashSet<TString>& aggregationUniqueColNames,
                         TVector<std::tuple<TInfoUnit, TExprNode::TPtr, bool>>& expressionsMapPreAgg,
                         TVector<std::pair<TInfoUnit, TExprNode::TPtr>>& groupByKeysExpressionsMap, TAggregationTraits& aggTraits,
                         TAggregationTraits& distinctAggregationTraitsPostAggregate,
                         TVector<std::tuple<TInfoUnit, TExprNode::TPtr, bool>>& expressionsMapPostAgg, ui64& uniqueAggColumnId, const bool distinctAll,
                         TExprContext& ctx, TPositionHandle pos) {
    // Here we want to process given lambda to find all aggregations and expressions.
    auto lambda = TCoLambda(ctx.DeepCopyLambda(*lambdaToProcess));
    THashMap<TExprNode::TPtr, TString> aggregationsForReplacement;
    // There are could be a tree of aggregatation and expressions.
    //     expr0
    //   /     \
    //  agg    agg
    //  |       |
    // expr1   expr2
    //
    // map (expr1 -> a, expr2 -> b) - > agg(a, b) -> map(expr(a, b) -> c)
    //
    const bool hasWindowCalls = !CollectWindowCalls(lambda.Body().Ptr()).empty();
    if (auto aggregations = CollectAggregations(lambda.Body().Ptr()); !aggregations.empty() || hasWindowCalls) {
        for (const auto& aggregation : aggregations) {
            const TString aggFuncName = GetAggregationFunction(aggregation->ChildPtr(0));
            TInfoUnit aggColName;
            TExprNode::TPtr exprBody;
            const ui32 aggInputIndex = aggregation->ChildrenSize() == 3 ? 2 : 3;
            const bool aggHasInput = aggregation->ChildrenSize() > 2;
            const bool isExpression = aggHasInput && IsExpression(aggregation->ChildPtr(aggInputIndex));

            // Aggregation with column specified.
            if (aggHasInput) {
                auto aggInput = aggregation->ChildPtr(aggInputIndex);
                if (isExpression) {
                    // Aggregation on expression f(a x b).
                    // We pull expression outside a given aggregation and rename result of a given expression with unique name
                    // to later process result with aggregate function.
                    // For example: f(a x b) => map((a x b) -> c) -> f(c)
                    exprBody = aggInput;
                    aggColName = TInfoUnit(GenerateUniqueColumnName(uniqueAggColumnId, "agg_input", "agg_expr"));
                } else {
                    // Pure aggregation f(a).
                    // Here we want to get just a column name for aggregation.
                    // For example: f(a) -> map(a -> a) -> f(a).
                    // This is needed to simplify logic for translation from YqlSelect to KqpOp.
                    exprBody = GetMember(aggInput);
                    Y_ENSURE(exprBody, "Aggregation input is not a member");
                    auto member = TCoMember(exprBody);
                    aggColName = TInfoUnit(member.Name().StringValue());
                }
            } else {
                // count(*)
                Y_ENSURE(aggFuncName == "count", "Invalid agg function for *");
                aggColName = TInfoUnit(GenerateUniqueColumnName(uniqueAggColumnId, "agg_input", "agg_asterisks"));
                // Input of aggregate is empty - count(*).
                // Here we create a new column with non optional type,
                // because aggregation for optional and non optional is different.
                // count(*) counts nulls, count(a) does not.
                // clang-format off
                exprBody = Build<TCoUint64>(ctx, pos)
                    .Literal().Build("1")
                .Done().Ptr();
                // clang-format on
            }

            // clang-format off
            auto exprLambda = Build<TCoLambda>(ctx, pos)
                .Args({"_pre_lambda_arg_"})
                .Body<TExprApplier>()
                    .Apply(TExprBase(exprBody))
                    .With(lambda.Args().Arg(0), "_pre_lambda_arg_")
                .Build()
            .Done().Ptr();
            // clang-format on

            // Adds a column into pre aggregation map in following cases:
            // 1) It's an expression: f(a + 1) => map(b : a + 1) -> f(b);
            // 2) It's a unique column name: (f(a), g(a)) => map(a) -> (f(a), g(a));
            if (isExpression || !aggregationUniqueColNames.contains(aggColName.GetFullName())) {
                expressionsMapPreAgg.push_back({aggColName, exprLambda, false});
            }
            aggregationUniqueColNames.insert(aggColName.GetFullName());

            // Distinct for column or expression f(distinct a) => (distinct a) as b -> f(b).
            const bool distinct = !!GetSetting(*aggregation->Child(1), "distinct");
            // Rename for aggregation result.
            const auto aggResultColName = TInfoUnit(GenerateUniqueColumnName(uniqueAggColumnId, "agg_result", "agg_col"));
            // Build an aggregation traits.
            const auto aggregationTraits = BuildAggregationTraits(aggColName.GetFullName(), aggFuncName, aggResultColName.GetFullName(), ctx, pos, distinct);
            aggTraits.AggTraitsList.emplace_back(aggregationTraits);
            aggregationsForReplacement[aggregation] = aggResultColName.GetFullName();
        }

        TNodeOnNodeOwnedMap nodeReplacementMap;
        auto exprLambdaArg = ctx.NewArgument(pos, "_post_lambda_arg_");
        nodeReplacementMap[lambda.Args().Arg(0).Raw()] = exprLambdaArg;
        for (const auto& [aggregation, colName] : aggregationsForReplacement) {
            // clang-format off
            auto member = Build<TCoMember>(ctx, pos)
                .Struct(exprLambdaArg)
                .Name<TCoAtom>()
                    .Value(colName)
                .Build()
            .Done().Ptr();
            // clang-format on

            nodeReplacementMap[aggregation.Get()] = member;
        }

        auto newBody = ctx.ReplaceNodes(lambda.Body().Ptr(), nodeReplacementMap);
        // clang-format off
        auto exprLambda = Build<TCoLambda>(ctx, pos)
            .Args({exprLambdaArg})
            .Body(newBody)
        .Done();
        // clang-format on

        auto colName = TInfoUnit(resultColName);
        expressionsMapPostAgg.push_back({colName, ReplaceGroupRefs(exprLambda, groupByKeysExpressionsMap, ctx).Ptr(), false});

        // Case for distinct after aggregation.
        if (distinctAll) {
            auto distinctAggTraits = BuildAggregationTraits(resultColName, "distinct", resultColName, ctx, pos);
            distinctAggregationTraitsPostAggregate.AggTraitsList.push_back(distinctAggTraits);
            distinctAggregationTraitsPostAggregate.KeyColumns.push_back(TInfoUnit(resultColName));
        }
    } else if (distinctAll) {
        const auto body = lambda.Body().Ptr();
        if (!groupByKeysExpressionsMap.empty() && GetCallable(body, "YqlGroupRef")) {
            // ProcessAggregationsInResultItems adds each GROUP BY key once.
            return;
        }

        const bool isExpression = IsExpression(body);
        const TInfoUnit key(isExpression ? resultColName : TCoMember(body).Name().StringValue());
        const auto keyName = key.GetFullName();
        // Aliases of the same column share a Map field and DISTINCT key.
        if (isExpression || aggregationUniqueColNames.insert(keyName).second) {
            expressionsMapPreAgg.emplace_back(key, lambda.Ptr(), false);
            distinctAggregationTraitsPostAggregate.KeyColumns.push_back(key);
        }

        const auto distinctAggTraits = BuildAggregationTraits(keyName, "distinct", resultColName, ctx, pos);
        distinctAggregationTraitsPostAggregate.AggTraitsList.push_back(distinctAggTraits);
    }
}

TString ResolveWindowKeyColumn(TExprNode::TPtr lambdaPtr, const TString& purpose, THashSet<TString>& aggregationUniqueColNames,
                               TVector<std::tuple<TInfoUnit, TExprNode::TPtr, bool>>& expressionsMapPreAgg,
                               TVector<std::pair<TInfoUnit, TExprNode::TPtr>>& groupByKeysExpressionsMap, TAggregationTraits& aggTraits,
                               TAggregationTraits& distinctAggregationTraitsPostAggregate,
                               TVector<std::tuple<TInfoUnit, TExprNode::TPtr, bool>>& expressionsMapPostAgg, ui64& uniqueAggColumnId,
                               TExprContext& ctx, TPositionHandle pos) {
    auto lambda = TCoLambda(ctx.DeepCopyLambda(*lambdaPtr));
    auto body = lambda.Body().Ptr();

    if (const auto groupRef = GetCallable(body, "YqlGroupRef"); groupRef && groupRef.Get() == body.Get()) {
        return NormalizeColumnName(GetColumnNameFromGroupRef(groupRef, groupByKeysExpressionsMap));
    }

    if (body->IsCallable("Member") && CollectWindowCalls(body).empty()) {
        return NormalizeColumnName(TCoMember(body).Name().StringValue());
    }

    lambda = ReplaceGroupRefs(lambda, groupByKeysExpressionsMap, ctx);

    TString colName = GenerateUniqueColumnName(uniqueAggColumnId, purpose, "win_key");
    ProcessAggregations(lambda.Ptr(), TString(colName), aggregationUniqueColNames, expressionsMapPreAgg, groupByKeysExpressionsMap, aggTraits,
                        distinctAggregationTraitsPostAggregate, expressionsMapPostAgg, uniqueAggColumnId, /*distinctAll=*/false, ctx, pos);

    const auto alreadyAdded = std::any_of(expressionsMapPostAgg.begin(), expressionsMapPostAgg.end(),
                                          [&](const auto& entry) { return std::get<0>(entry).GetFullName() == colName; });
    if (!alreadyAdded) {
        expressionsMapPostAgg.emplace_back(TInfoUnit(colName), lambda.Ptr(), false);
    }
    return colName;
}

THashMap<TString, TWindowTraits> ProcessWindowSettings(TExprNode::TPtr windowSetting, THashSet<TString>& aggregationUniqueColNames,
                                                       TVector<std::tuple<TInfoUnit, TExprNode::TPtr, bool>>& expressionsMapPreAgg,
                                                       TVector<std::pair<TInfoUnit, TExprNode::TPtr>>& groupByKeysExpressionsMap,
                                                       TAggregationTraits& aggTraits, TAggregationTraits& distinctAggregationTraitsPostAggregate,
                                                       TVector<std::tuple<TInfoUnit, TExprNode::TPtr, bool>>& expressionsMapPostAgg,
                                                       ui64& uniqueAggColumnId, TExprContext& ctx, TPositionHandle pos) {
    THashMap<TString, TWindowTraits> windows;
    for (const auto& yqlWindow : windowSetting->Child(1)->Children()) {
        Y_ENSURE(yqlWindow->IsCallable("YqlWindow"), "Expected YqlWindow, got " << yqlWindow->Content());

        TWindowTraits traits;
        traits.Name = TString(yqlWindow->Child(0)->Content());

        for (const auto& group : yqlWindow->Child(2)->Children()) {
            Y_ENSURE(group->IsCallable("YqlGroup"), "Expected YqlGroup in PARTITION BY, got " << group->Content());
            traits.PartitionKeys.push_back(ResolveWindowKeyColumn(group->ChildPtr(1), "win_partition", aggregationUniqueColNames, expressionsMapPreAgg,
                                                                  groupByKeysExpressionsMap, aggTraits, distinctAggregationTraitsPostAggregate,
                                                                  expressionsMapPostAgg, uniqueAggColumnId, ctx, pos));
        }

        for (const auto& sortItem : yqlWindow->Child(3)->Children()) {
            Y_ENSURE(sortItem->IsCallable("YqlSort"), "Expected YqlSort in the window ORDER BY, got " << sortItem->Content());
            TWindowSortKey key;
            key.Column = ResolveWindowKeyColumn(sortItem->ChildPtr(1), "win_sort", aggregationUniqueColNames, expressionsMapPreAgg,
                                                groupByKeysExpressionsMap, aggTraits, distinctAggregationTraitsPostAggregate, expressionsMapPostAgg,
                                                uniqueAggColumnId, ctx, pos);
            key.Direction = TString(sortItem->Child(2)->Content());
            key.NullsFirst = TString(sortItem->Child(3)->Content());
            traits.SortKeys.push_back(std::move(key));
        }

        const auto& frame = *yqlWindow->Child(4);
        const auto frameType = GetSettingValue(frame, "type");
        // It seems like groups are not supported even in yql.
        Y_ENSURE(frameType != "groups", "New RBO does not support GROUPS window frames");
        Y_ENSURE(!HasSettingValue(frame, "exclude"), "New RBO does not support window frame exclusion");
        traits.FrameType = frameType == "range" ? "Range" : "Rows";

        const auto fromAtom = GetSettingValue(frame, "from");
        traits.BeginKind = fromAtom ? FrameBoundKindFromAtom(fromAtom) : "UnboundedPreceding";
        traits.BeginValue = GetFrameBoundValue(frame, "from_value");

        const auto toAtom = GetSettingValue(frame, "to");
        // If no explicit end for the frame:
        // 1) If order by is not specified - unbounded following.
        // 2) If order is specified - current row.
        traits.EndKind = toAtom ? FrameBoundKindFromAtom(toAtom) : (traits.SortKeys.empty() ? "UnboundedFollowing" : "CurrentRow");
        traits.EndValue = GetFrameBoundValue(frame, "to_value");

        windows.emplace(traits.Name, std::move(traits));
    }

    return windows;
}

void ProcessWindowCalls(THashMap<TString, TWindowTraits>& windows, TVector<std::tuple<TInfoUnit, TExprNode::TPtr, bool>>& expressionsMapPostAgg,
                        TVector<std::tuple<TInfoUnit, TExprNode::TPtr, bool>>& expressionsMapPostWindow, TVector<TString>& usedWindowsInOrder,
                        ui64& uniqueAggColumnId, TExprContext& ctx, TPositionHandle pos) {
    TVector<std::tuple<TInfoUnit, TExprNode::TPtr, bool>> remainingPostAgg;
    TVector<std::tuple<TInfoUnit, TExprNode::TPtr, bool>> hoistedArguments;

    for (auto& entry : expressionsMapPostAgg) {
        auto& [colName, lambdaPtr, forceOptional] = entry;
        auto lambda = TCoLambda(lambdaPtr);
        auto calls = CollectWindowCalls(lambda.Body().Ptr());
        if (calls.empty()) {
            remainingPostAgg.push_back(entry);
            continue;
        }

        TNodeOnNodeOwnedMap replacement;
        for (const auto& call : calls) {
            const auto windowName = GetWindowName(call);
            auto it = windows.find(windowName);
            Y_ENSURE(it != windows.end(), "Unknown window " << windowName);
            auto& traits = it->second;

            TWindowFuncTraits func;
            func.Function = GetWindowFunctionName(call);
            func.Kind = call->IsCallable("YqlWin") ? "Native" : "Aggregate";
            Y_ENSURE(SupportedWindowFunctions.contains(func.Function), "Window function " << func.Function << " is not supported");

            for (ui32 i = 4; i < call->ChildrenSize(); ++i) {
                auto argument = call->ChildPtr(i);
                if (argument->IsCallable("Member")) {
                    // Strip a prefix.
                    func.Arguments.push_back(NormalizeColumnName(TCoMember(argument).Name().StringValue()));
                    continue;
                }
                const auto argColName = GenerateUniqueColumnName(uniqueAggColumnId, "win_arg", "win_col");
                // clang-format off
                auto argLambda = Build<TCoLambda>(ctx, pos)
                    .Args({"_win_arg_"})
                    .Body<TExprApplier>()
                        .Apply(TExprBase(argument))
                        .With(lambda.Args().Arg(0), "_win_arg_")
                    .Build()
                .Done().Ptr();
                // clang-format on
                hoistedArguments.emplace_back(TInfoUnit(argColName), argLambda, false);
                func.Arguments.push_back(argColName);
            }

            func.ResultColName = GenerateUniqueColumnName(uniqueAggColumnId, "win_result", "win_col");
            if (traits.Funcs.empty()) {
                usedWindowsInOrder.push_back(windowName);
            }
            traits.Funcs.push_back(func);

            // clang-format off
            replacement[call.Get()] = Build<TCoMember>(ctx, pos)
                .Struct(lambda.Args().Arg(0))
                .Name<TCoAtom>()
                    .Value(func.ResultColName)
                .Build()
            .Done().Ptr();
            // clang-format on
        }

        // clang-format off
        auto newLambda = Build<TCoLambda>(ctx, pos)
            .Args(lambda.Args())
            .Body(ctx.ReplaceNodes(lambda.Body().Ptr(), replacement))
        .Done().Ptr();
        // clang-format on
        expressionsMapPostWindow.emplace_back(colName, newLambda, forceOptional);
    }

    for (auto& hoisted : hoistedArguments) {
        remainingPostAgg.push_back(hoisted);
    }
    expressionsMapPostAgg = std::move(remainingPostAgg);
}

void KeepWindowInputsAfterAggregation(const THashMap<TString, TWindowTraits>& windows, const TVector<TString>& usedWindowsInOrder,
                                      const TVector<TInfoUnit>& aggKeyColumns,
                                      TVector<std::tuple<TInfoUnit, TExprNode::TPtr, bool>>& expressionsMapPostAgg, TExprContext& ctx,
                                      TPositionHandle pos) {
    THashSet<TString> alreadyProduced;
    for (const auto& key : aggKeyColumns) {
        alreadyProduced.insert(key.GetFullName());
    }
    for (const auto& entry : expressionsMapPostAgg) {
        alreadyProduced.insert(std::get<0>(entry).GetFullName());
    }

    auto keep = [&](const TString& colName) {
        if (colName.empty() || !alreadyProduced.insert(colName).second) {
            return;
        }
        // clang-format off
        auto passThrough = Build<TCoLambda>(ctx, pos)
            .Args({"_win_keep_arg_"})
            .Body<TCoMember>()
                .Struct("_win_keep_arg_")
                .Name<TCoAtom>().Value(colName).Build()
            .Build()
        .Done().Ptr();
        // clang-format on
        expressionsMapPostAgg.emplace_back(TInfoUnit(colName), passThrough, false);
    };

    for (const auto& windowName : usedWindowsInOrder) {
        const auto& spec = windows.at(windowName);
        for (const auto& key : spec.PartitionKeys) {
            keep(key);
        }
        for (const auto& key : spec.SortKeys) {
            keep(key.Column);
        }
        for (const auto& func : spec.Funcs) {
            for (const auto& argument : func.Arguments) {
                keep(argument);
            }
        }
    }
}

TExprNode::TPtr BuildWindowOperators(TExprNode::TPtr input, const THashMap<TString, TWindowTraits>& windows,
                                     const TVector<TString>& usedWindowsInOrder,
                                     const TVector<std::tuple<TInfoUnit, TExprNode::TPtr, bool>>& expressionsMapPostWindow, TExprContext& ctx,
                                     TPositionHandle pos) {
    for (const auto& windowName : usedWindowsInOrder) {
        const auto& spec = windows.at(windowName);

        TVector<TExprNode::TPtr> funcNodes;
        for (const auto& func : spec.Funcs) {
            TVector<TExprNode::TPtr> argumentNodes;
            for (const auto& argument : func.Arguments) {
                argumentNodes.push_back(Build<TCoAtom>(ctx, pos).Value(argument).Done().Ptr());
            }

            // clang-format off
            funcNodes.push_back(Build<TKqpOpWindowFunc>(ctx, pos)
                .Function().Value(func.Function).Build()
                .Kind().Value(func.Kind).Build()
                .ResultColName().Value(func.ResultColName).Build()
                .Arguments().Add(argumentNodes).Build()
            .Done().Ptr());
            // clang-format on
        }

        TVector<TExprNode::TPtr> partitionKeyNodes;
        for (const auto& key : spec.PartitionKeys) {
            partitionKeyNodes.push_back(Build<TCoAtom>(ctx, pos).Value(key).Done().Ptr());
        }

        TVector<TExprNode::TPtr> sortNodes;
        for (const auto& key : spec.SortKeys) {
            // clang-format off
            auto sortLambda = Build<TCoLambda>(ctx, pos)
                .Args({"_win_sort_arg_"})
                .Body<TCoMember>()
                    .Struct("_win_sort_arg_")
                    .Name<TCoAtom>().Value(key.Column).Build()
                .Build()
            .Done().Ptr();

            sortNodes.push_back(Build<TKqpOpSortElement>(ctx, pos)
                .Input(input)
                .Direction().Value(key.Direction).Build()
                .NullsFirst().Value(key.NullsFirst).Build()
                .Lambda(sortLambda)
            .Done().Ptr());
            // clang-format on
        }

        // clang-format off
        auto frameNode = Build<TKqpOpWindowFrame>(ctx, pos)
            .FrameType().Value(spec.FrameType).Build()
            .BeginKind().Value(spec.BeginKind).Build()
            .BeginValue().Value(ToString(spec.BeginValue)).Build()
            .EndKind().Value(spec.EndKind).Build()
            .EndValue().Value(ToString(spec.EndValue)).Build()
        .Done().Ptr();

        input = Build<TKqpOpWindow>(ctx, pos)
            .Input(input)
            .WindowFuncs().Add(funcNodes).Build()
            .PartitionKeys().Add(partitionKeyNodes).Build()
            .SortExpressions().Add(sortNodes).Build()
            .Frame(frameNode)
        .Done().Ptr();
        // clang-format on
    }

    if (expressionsMapPostWindow.empty()) {
        return input;
    }

    TVector<TExprNode::TPtr> mapElements;
    for (const auto& [colName, expr, forceOptional] : expressionsMapPostWindow) {
        // clang-format off
        mapElements.push_back(Build<TKqpOpMapElementLambda>(ctx, pos)
            .Input(input)
            .Variable().Value(colName.GetFullName()).Build()
            .Lambda(expr)
            .ForceOptional().Value(forceOptional ? "True" : "False").Build()
        .Done().Ptr());
        // clang-format on
    }

    // clang-format off
    return Build<TKqpOpMap>(ctx, pos)
        .Input(input)
        .MapElements().Add(mapElements).Build()
    .Done().Ptr();
    // clang-format on
}

bool CanHashDistinctProjection(const TExprNode& setItem) {
    const auto type = setItem.GetTypeAnn();
    if (!type) {
        return false;
    }
    const auto* row = type->Cast<TListExprType>()->GetItemType()->Cast<TStructExprType>();
    return AllOf(row->GetItems(), [](const TItemExprType* item) {
        return IsDataOrOptionalOfData(item->GetItemType());
    });
}

TVector<TInfoUnit> GetProjectionKeys(const TVector<TString>& projection) {
    TVector<TInfoUnit> keys;
    keys.reserve(projection.size());
    for (const auto& name : projection) {
        // A SELECT alias is a literal output name, even when it contains a dot.
        keys.emplace_back(TString{}, name);
    }
    return keys;
}

void ProcessAggregationsInHaving(TExprNode::TPtr having, THashSet<TString>& aggregationUniqueColNames,
                                 TVector<std::tuple<TInfoUnit, TExprNode::TPtr, bool>>& expressionsMapPreAgg,
                                 TVector<std::pair<TInfoUnit, TExprNode::TPtr>>& groupByKeysExpressionsMap, TAggregationTraits& aggTraits,
                                 TAggregationTraits& distinctAggregationTraitsPostAggregate, TExprNode::TPtr& havingFilterLambda, ui64& uniqueAggColumnId,
                                 const bool distinctAll, TExprContext& ctx, TPositionHandle pos) {
    Y_ENSURE(!distinctAll, "Distinct all is not supported for HAVING.");
    // For each result item, we want to process result lambda to extract aggregations and pre/post expressions.
    auto yqlWhere = having->ChildPtr(1);
    Y_ENSURE(yqlWhere->IsCallable("YqlWhere"));
    // Using to collect a lambda for having filter.
    TVector<std::tuple<TInfoUnit, TExprNode::TPtr, bool>> havingFilterHolder;
    TString resultColName = GenerateUniqueColumnName(uniqueAggColumnId, "having", "col");

    ProcessAggregations(yqlWhere->ChildPtr(1), std::move(resultColName), aggregationUniqueColNames, expressionsMapPreAgg, groupByKeysExpressionsMap, aggTraits,
                        distinctAggregationTraitsPostAggregate, havingFilterHolder, uniqueAggColumnId, distinctAll, ctx, pos);

    Y_ENSURE(havingFilterHolder.size() == 1, "Invalid number of filters for HAVING.");
    havingFilterLambda = std::get<1>(havingFilterHolder.front());
    Y_ENSURE(havingFilterLambda, "Fitler for HAVING is nullptr");
}

void ProcessAggregationsInResultItems(TExprNode::TPtr result, THashSet<TString>& aggregationUniqueColNames,
                                      TVector<std::tuple<TInfoUnit, TExprNode::TPtr, bool>>& expressionsMapPreAgg,
                                      TVector<std::pair<TInfoUnit, TExprNode::TPtr>>& groupByKeysExpressionsMap, TAggregationTraits& aggTraits,
                                      TAggregationTraits& distinctAggregationTraitsPostAggregate,
                                      TVector<std::tuple<TInfoUnit, TExprNode::TPtr, bool>>& expressionsMapPostAgg, ui64& uniqueAggColumnId,
                                      const bool distinctAll, TExprContext& ctx, TPositionHandle pos) {
    // For each result item, we want to process result lambda to extract aggregations and pre/post expressions.
    for (ui32 i = 0, e = result->Child(1)->ChildrenSize(); i < e; ++i) {
        auto resultItem = result->Child(1)->ChildPtr(i);
        ProcessAggregations(resultItem->TailPtr(), TString(resultItem->Child(0)->Content()), aggregationUniqueColNames, expressionsMapPreAgg,
                            groupByKeysExpressionsMap, aggTraits, distinctAggregationTraitsPostAggregate, expressionsMapPostAgg, uniqueAggColumnId, distinctAll,
                            ctx, pos);
    }

    // Distinct post aggregate for group by keys.
    if (distinctAll) {
        // distinct f(a), b group by b => f(a) as f, b group by b -> select f, b group by f, b.
        THashSet<TString> distinctSet;
        for (const auto& key : distinctAggregationTraitsPostAggregate.KeyColumns) {
            distinctSet.insert(key.GetFullName());
        }

        for (const auto& key : aggTraits.KeyColumns) {
            const auto colName = key.GetFullName();
            if (!distinctSet.contains(colName)) {
                const auto distinctAggTraits = BuildAggregationTraits(colName, "distinct", colName, ctx, pos);
                distinctAggregationTraitsPostAggregate.AggTraitsList.push_back(distinctAggTraits);
                distinctAggregationTraitsPostAggregate.KeyColumns.push_back(colName);
            }
        }
    }
}

TExprNode::TPtr ProcessCount(TExprNode::TPtr input, TExprContext& ctx, TPositionHandle pos) {
    Y_ENSURE(input->ChildrenSize() >= 2);
    auto count = input->ChildPtr(1);
    if (count->IsCallable("Just")) {
        count = count->ChildPtr(0);
    }

    if (count->IsCallable("Convert")) {
        count = count->ChildPtr(0);
    }

    auto maybeData = TExprBase(count).Maybe<TCoDataCtor>();
    if (maybeData) {
        // clang-format off
        count = Build<TCoUint64>(ctx, pos)
            .Literal(maybeData.Cast().Literal())
        .Done().Ptr();
        // clang-format on
    } else {
        // clang-format off
        count = Build<TCoConvert>(ctx, pos)
            .Input(count)
            .Type<TCoAtom>()
                .Value("Uint64")
            .Build()
        .Done().Ptr();
        // clang-format on
    }
    return count;
}

TExprNode::TPtr BuildLimit(TExprNode::TPtr input, TExprNode::TPtr limit, TExprNode::TPtr offset, TExprContext& ctx, TPositionHandle pos) {

    auto limitCount = ProcessCount(limit, ctx, pos);
    // clang-format off
    auto limitBuilder =  Build<TKqpOpLimit>(ctx, pos)
        .Input(input)
        .Count(limitCount);
    // clang-format on

    if (offset) {
        auto offsetCount = ProcessCount(offset, ctx, pos);
        limitBuilder.Offset(offsetCount);
    }

    return limitBuilder.Done().Ptr();
}

bool IsHiddenStarColumn(TStringBuf name, const TVector<TString>& prefixes) {
    return AnyOf(prefixes, [&](const TString& prefix) { return name.StartsWith(prefix); });
}

bool IsStarProjection(const TExprNode& projection, const TExprNode& settings) {
    // PreserveExplicitWithoutProjections gives explicit items a settings list.
    // Only items synthesized by WITHOUT lack it after star expansion.
    return projection.Head().IsList() || (projection.ChildrenSize() == 3 && HasSetting(settings, "without"));
}

bool HasMatchingSetColumns(const TExprNode& items) {
    // Set operations pair the fields of the annotated structs by index.
    // Compare field names in that order, allowing nullability to differ.
    const auto fields = [](const TExprNode& item) -> const auto& {
        return item.GetTypeAnn()->Cast<TListExprType>()->GetItemType()->Cast<TStructExprType>()->GetItems();
    };
    const auto& first = fields(items.Head());
    for (ui32 i = 1; i < items.ChildrenSize(); ++i) {
        const auto& current = fields(*items.Child(i));
        if (!std::ranges::equal(first, current, {}, &TItemExprType::GetName, &TItemExprType::GetName)) {
            return false;
        }
    }
    return true;
}

void CollectHiddenStarColumns(const TExprNode& source, TStringBuf alias, const TExprContext& ctx,
                              const TVector<TString>& prefixes, THashSet<TString>& hidden) {
    const auto* select = &source;
    while (select->IsCallable("YqlSelect")) {
        const auto& item = GetSetting(select->Head(), "set_items")->Tail().Head();
        const auto result = GetSetting(item.Tail(), "result");
        if (!result || !result->Tail().ChildrenSize()) {
            return;
        }

        // Follow the SELECT * wrappers generated for named queries to the original projection.
        const auto& projections = result->Tail();
        const auto& first = projections.Head();
        if (projections.ChildrenSize() == 1 && first.Head().IsList() && first.Pos(ctx) == first.Head().Pos(ctx)) {
            const auto from = GetSetting(item.Tail(), "from");
            if (from && from->Child(1)->ChildrenSize() == 1) {
                select = &from->Child(1)->Head().Head();
                continue;
            }
        }

        const auto collect = [&](TStringBuf name) {
            if (IsHiddenStarColumn(name, prefixes)) {
                hidden.insert(NTypeAnnImpl::MakeAliasedColumn(alias, name));
            }
        };
        for (const auto& projection : projections.Children()) {
            if (!IsStarProjection(*projection, item.Tail())) {
                continue;
            }
            if (projection->Head().IsAtom()) {
                collect(projection->Head().Content());
            } else {
                for (const auto& column : projection->Head().Children()) {
                    collect((column->IsList() ? column->Head() : *column).Content());
                }
            }
        }
        return;
    }
}

// Validate each SELECT in its own scope before RewriteSublinks turns SQL
// column references into plan bindings. A subquery can reuse an outer alias.
bool ValidateHiddenStarReferences(const TExprNode::TPtr& item, const TVector<TString>& prefixes, TExprContext& ctx) {
    const auto from = GetSetting(item->Tail(), "from");
    if (!from) {
        return true;
    }

    THashSet<TString> hidden;
    for (const auto& source : from->Child(1)->Children()) {
        CollectHiddenStarColumns(source->Head(), source->Child(1)->Content(), ctx, prefixes, hidden);
    }
    if (hidden.empty()) {
        return true;
    }

    const auto check = [&](TStringBuf name, TPositionHandle pos) {
        if (!hidden.contains(name)) {
            return true;
        }
        ctx.AddError(TIssue(ctx.GetPosition(pos), TStringBuilder() << "Member not found: " << NTypeAnnImpl::RemoveAlias(name)));
        return false;
    };
    bool valid = true;
    VisitExpr(item, [&](const TExprNode::TPtr& expr) {
        if (!valid || expr->IsCallable("YqlSelect")
            || (expr->IsCallable("YqlResultItem") && IsStarProjection(*expr, item->Tail()))) {
            return false;
        }
        if (expr->IsCallable("Member") && expr->Head().IsArgument()) {
            valid = check(expr->Tail().Content(), expr->Pos());
        } else if (expr->IsCallable("YqlSubLink")) {
            for (const auto& [name, _] : NTypeAnnImpl::ExtractExternalColumns(*expr->Child(4))) {
                if (!check(name, expr->Pos())) {
                    valid = false;
                    break;
                }
            }
        }
        return valid;
    });
    return valid;
}

bool ReadsRowTable(const TExprNode::TPtr& source, const TKqpOptimizeContext& kqpCtx) {
    return !!FindNode(source, [&](const TExprNode::TPtr& expr) {
        if (auto read = TMaybeNode<TKqlReadTableRangesBase>(expr)) {
            const auto& table = kqpCtx.Tables->ExistingTable(kqpCtx.Cluster, read.Cast().Table().Path());
            return table.Metadata->Kind == EKikimrTableKind::Datashard;
        }
        return false;
    });
}

bool JsonReadsRowTable(const TExprNode& json, const TExprNode& from, const TKqpOptimizeContext& kqpCtx) {
    // In a mixed join the JSON column can belong to the column table.
    const auto& sources = from.Child(1)->Children();
    if (sources.size() > 1 && json.IsCallable("Member") && json.Head().IsArgument()) {
        const auto alias = SplitAliasedMemberName(TString(json.Tail().Content())).first;
        for (const auto& source : sources) {
            if (source->Child(1)->Content() == alias) {
                return ReadsRowTable(source->HeadPtr(), kqpCtx);
            }
        }
    }
    return ReadsRowTable(from.ChildPtr(1), kqpCtx);
}

bool OrdersByVectorMetric(const TExprNode& item) {
    const auto sort = GetSetting(item.Tail(), "sort");
    if (!sort) {
        return false;
    }
    if (FindNode(sort, IsVectorSearchMetric)) {
        return true;
    }
    // ORDER BY may refer to a projected score by its alias.
    const auto result = GetSetting(item.Tail(), "result");
    if (!result) {
        return false;
    }
    for (const auto& key : sort->Tail().Children()) {
        const auto& body = key->Child(1)->Tail();
        if (!body.IsCallable("Member")) {
            continue;
        }
        for (const auto& projection : result->Tail().Children()) {
            if (projection->Head().IsAtom(body.Tail().Content()) && FindNode(projection->TailPtr(), IsVectorSearchMetric)) {
                return true;
            }
        }
    }
    return false;
}

// SQL translates INSERT/UPSERT ... VALUES through a generated SELECT *.
// Its identity projection must leave PG values to the write constraint checks.
bool IsValuesWrapper(const TExprNode& item, const TExprNode::TPtr& from, const TExprContext& ctx) {
    if (!from || from->Child(1)->ChildrenSize() != 1 || HasSetting(item.Tail(), "distinct_all")) {
        return false;
    }
    const auto& source = from->Child(1)->Head().Head();
    if (!source.IsCallable("YqlSelect")) {
        return false;
    }
    const auto& items = GetSetting(source.Head(), "set_items")->Tail();
    const auto result = GetSetting(item.Tail(), "result");
    if (items.ChildrenSize() != 1 || !GetSetting(items.Head().Tail(), "values") || !result || result->Tail().ChildrenSize() != 1) {
        return false;
    }
    const auto& projection = result->Tail().Head();
    return projection.Head().IsList() && projection.Pos(ctx) == projection.Head().Pos(ctx);
}

void CheckSelectSupport(const TExprNode::TPtr& item, const TExprNode::TPtr& from, bool hasLimit,
                        const TKqpOptimizeContext& kqpCtx, const TExprContext& ctx) {
    // A PG value used as a DISTINCT key can otherwise fail in MiniKQL after compilation.
    const auto isPg = [](const TTypeAnnotationNode* type) {
        return type && RemoveOptionalType(type)->GetKind() == ETypeAnnotationKind::Pg;
    };
    constexpr TStringBuf pgError = "PG types in SELECT require the YQL optimizer";
    // SELECT * can project the entire row without a Member expression for each column.
    if (const auto type = item->GetTypeAnn()) {
        const auto* row = type->Cast<TListExprType>()->GetItemType()->Cast<TStructExprType>();
        if (std::ranges::any_of(row->GetItems(), isPg, &TItemExprType::GetItemType)) {
            Y_ENSURE(IsValuesWrapper(*item, from, ctx), pgError);
        }
    }

    // Check each SELECT against its own FROM, including separate UNION arms.
    bool hasVectorMetric = false;
    VisitExpr(item, [&](const TExprNode::TPtr& expr) {
        if (IsNestedSelectNode(expr)) {
            return false;
        }
        Y_ENSURE(!isPg(expr->GetTypeAnn()), pgError);
        Y_ENSURE(!expr->IsCallable("HybridRank"), "HybridRank requires the YQL optimizer");
        if (from && TCoJsonQueryBase::Match(expr.Get())) {
            Y_ENSURE(!JsonReadsRowTable(expr->Head(), *from, kqpCtx), "JSON functions on row tables require the YQL optimizer");
        }
        hasVectorMetric |= hasLimit && IsVectorSearchMetric(expr);
        return true;
    });

    // A vector top-K can read a posting table directly, without VIEW.
    if (from && hasVectorMetric && OrdersByVectorMetric(*item)) {
        Y_ENSURE(!ReadsRowTable(from, kqpCtx), "Vector search on row tables requires the YQL optimizer");
    }
}

bool HasSplitOrderByAndLimit(const TExprNode& from, const TExprNode& projection, const TExprContext& ctx) {
    // ToTableExpression builds SELECT * at a single SQL position. In an
    // explicit SELECT * the star has its own position. The source position
    // is unreliable because identical limited inputs can be shared.
    if (from.Child(1)->ChildrenSize() != 1 || projection.Pos(ctx) != projection.Head().Pos(ctx)) {
        return false;
    }

    const auto& source = from.Child(1)->Head().Head();
    if (!source.IsCallable("YqlSelect") || !GetSetting(source.Head(), "limit")) {
        return false;
    }

    // FIXME: For a single SELECT, FinalizeOnly stores LIMIT/OFFSET on TYqlSelectNode,
    // but ExtractLimit and ExtractOffset read them from TYqlSetItemNode. As a result,
    // ToTableExpression moves only ORDER BY to the wrapper and we limit before sorting.
    // Remove this guard once SQL translation moves all three clauses together.
    const auto& items = GetSetting(source.Head(), "set_items")->Tail();
    return items.ChildrenSize() == 1 && !GetSetting(items.Head().Tail(), "sort")
        && !GetSetting(source.Head(), "sort");
}

bool HasRollup(const TVector<TVector<TVector<ui32>>>& groupingSetComponents) {
    bool hasRollup = false;
    for (const auto& component : groupingSetComponents) {
        hasRollup = hasRollup || component.size() > 1;
    }

    Y_ENSURE(!hasRollup || groupingSetComponents.size() == 1, "Unsupported grouping sets. Only rollup is supported.");
    return hasRollup;
}

// Find all sublinks and yql selects, except the original node
TExprNode::TListType FindSublinks(const TExprNode::TPtr& node) {
    return FindNodes(node, [](const TExprNode::TPtr& node) -> bool {
        return node->IsCallable("YqlSubLink");
    });
}

bool IsAsTable(const TExprNode::TPtr input) {
    return TCoParameter::Match(input.Get()) ||
           (input->IsCallable("ToList") && TCoParameter::Match(input->HeadPtr().Get()));
}

// ReplaceNodes rebuilds the path to a sublink without type annotations. The
// replacement preserves SELECT outputs, so retain the row type used to choose
// DISTINCT keys. Leave rewritten expressions for the normal annotation pass.
void PreserveSetItemTypes(const TExprNode& original, TExprNode& rewritten, const TExprNode& sublink, TNodeSet& visited) {
    if (&original == &rewritten || &original == &sublink || !visited.insert(&rewritten).second) {
        return;
    }
    YQL_ENSURE(original.ChildrenSize() == rewritten.ChildrenSize());
    if (original.IsCallable("YqlSetItem")) {
        rewritten.SetTypeAnn(original.GetTypeAnn());
    }
    for (ui32 i = 0; i < original.ChildrenSize(); ++i) {
        PreserveSetItemTypes(*original.Child(i), *rewritten.Child(i), sublink, visited);
    }
}

TExprNode::TPtr RewriteSublinks(TExprNode::TPtr& node, TExprContext& ctx, const TTypeAnnotationContext& typeCtx, const TKqpOptimizeContext& kqpCtx,
                              ui64& uniqueSourceIdCounter, ui64& uniqueColumnIdCounter, THashMap<const TExprNode*, TExprNode::TPtr>& translated) {

    auto sublinks = FindSublinks(node);
    YQL_CLOG(TRACE, ProviderKikimr) << "Sublinks size: " << sublinks.size();

    if (sublinks.empty()) {
        return node;
    }

    while (!sublinks.empty()) {
        auto& sublink = sublinks.back();

        TNodeOnNodeOwnedMap nodeReplacementMap;
        TExprNode::TPtr newNode;

        auto newSubquery = RewriteSelect(sublink->ChildPtr(4), ctx, typeCtx, kqpCtx, uniqueSourceIdCounter, uniqueColumnIdCounter, translated, false);
        if (!newSubquery) {
            return nullptr;
        }
        auto sublinkType = sublink->Child(0)->Content();

        if (sublinkType == "expr") {
            // clang-format off
            newNode = Build<TKqpExprSublink>(ctx, node->Pos())
                .Subquery(newSubquery)
                .Done().Ptr();
            // clang-format on
        } else if (sublinkType == "any") {
            TExprNode::TListType children{newSubquery, sublink->ChildPtr(2), sublink->ChildPtr(3)};
            // The YqlSubLink settings say whether IN is ANSI, which decides the type of its result.
            if (sublink->ChildrenSize() > 5) {
                children.push_back(sublink->ChildPtr(5));
            }
            newNode = ctx.NewCallable(node->Pos(), TKqpInSublink::CallableName(), std::move(children));
        } else if (sublinkType == "exists") {
            // clang-format off
            newNode = Build<TKqpExistsSublink>(ctx, node->Pos())
                .Subquery(newSubquery)
                .Done().Ptr();
            // clang-format on
        }
        else {
            Y_ENSURE(false, "Uknown sublink type in query");
        }

        nodeReplacementMap[sublink.Get()] = newNode;
        auto rewritten = ctx.ReplaceNodes(TExprNode::TPtr(node), nodeReplacementMap);
        TNodeSet visited;
        PreserveSetItemTypes(*node, *rewritten, *sublink, visited);
        node = std::move(rewritten);
        sublinks = FindSublinks(node);
    }
    return node;
}
} // anonymous namespace

namespace {

TExprNode::TPtr RewriteReadOrEffectInput(const TExprNode::TPtr& node, TExprContext& ctx,
    const TKqpOptimizeContext& kqpCtx, ui64& uniqueSourceIdCounter) {
    if (TKqpOpRoot::Match(node.Get())) {
        return TKqpOpRoot(node).Input().Ptr();
    }
    if (auto sequencer = TMaybeNode<TKqlSequencer>(node)) {
        // Import sequencing as its own operator. The surrounding row maps are
        // rewritten normally and can bind the columns this operator defines.
        return Build<TKqlSequencer>(ctx, node->Pos()).InitFrom(sequencer.Cast())
            .Input(RewriteReadOrEffectInput(sequencer.Cast().Input().Ptr(), ctx, kqpCtx, uniqueSourceIdCounter))
            .Done().Ptr();
    }
    if (TKqlReadTableIndexRanges::Match(node.Get())) {
        if (auto read = BuildViewIndexOpRead(TKqlReadTableIndexRanges(node), "", kqpCtx, uniqueSourceIdCounter, ctx, node->Pos())) {
            return read;
        }
        // Reuse index metadata/covering expansion, then import its read and
        // optional main-table lookup into the relational plan.
        auto expanded = NOpt::KqpRewriteIndexRead(TExprBase(node), ctx, kqpCtx).Ptr();
        Y_ENSURE(expanded != node, "Could not expand an explicit index read");
        return RewriteReadOrEffectInput(expanded, ctx, kqpCtx, uniqueSourceIdCounter);
    }
    if (TKqlStreamLookupTable::Match(node.Get())) {
        const auto lookup = TKqlStreamLookupTable(node);
        return Build<TKqlStreamLookupTable>(ctx, node->Pos()).InitFrom(lookup)
            .LookupKeys(RewriteReadOrEffectInput(lookup.LookupKeys().Ptr(), ctx, kqpCtx, uniqueSourceIdCounter))
            .Done().Ptr();
    }
    if (TKqlReadTableRanges::Match(node.Get())) {
        const auto read = TKqlReadTableRanges(node);
        Y_ENSURE(read.Ranges().Maybe<TCoVoid>(), "Unexpected ranges in a predicate write");
        Y_ENSURE(!TKqpReadTableSettings::Parse(read).Sampling, "Sampling in a predicate write");
        const auto& table = kqpCtx.Tables->ExistingTable(kqpCtx.Cluster, read.Table().Path());
        auto sourceType = GetTableSourceType(table, ctx, node->Pos());
        if (kqpCtx.Config->GetEnableFallbackOnRowTables() && sourceType->Content() == "Row") {
            Y_ENSURE(false, "Fallback due to row table flag");
        }
        return Build<TKqpOpRead>(ctx, node->Pos())
            .Table(read.Table())
            .Alias().Build("")
            .Columns(read.Columns())
            .SourceType(sourceType)
            .UniqueId().Value(ToString(uniqueSourceIdCounter++)).Build()
            .Settings(BuildOpReadSettings(read, ctx, node->Pos()))
            .Done().Ptr();
    }
    if (TCoFilter::Match(node.Get()) || TCoOrderedFilter::Match(node.Get())) {
        return Build<TKqpOpFilter>(ctx, node->Pos())
            .Input(RewriteReadOrEffectInput(node->HeadPtr(), ctx, kqpCtx, uniqueSourceIdCounter))
            .Lambda(node->ChildPtr(1)).Done().Ptr();
    }
    if (TCoExtractMembers::Match(node.Get())) {
        return Build<TKqpOpProject>(ctx, node->Pos())
            .Input(RewriteReadOrEffectInput(node->HeadPtr(), ctx, kqpCtx, uniqueSourceIdCounter))
            .ProjectList(node->ChildPtr(1)).Done().Ptr();
    }
    Y_ENSURE(TCoMap::Match(node.Get()) || TCoOrderedMap::Match(node.Get()),
        "Unsupported input to table effect: " << node->Content());
    const auto map = TCoMapBase(node);
    auto newInput = RewriteReadOrEffectInput(map.Input().Ptr(), ctx, kqpCtx, uniqueSourceIdCounter);
    auto lambda = map.Lambda();
    auto asStruct = lambda.Body().Maybe<TCoAsStruct>();
    Y_ENSURE(asStruct, "New RBO cannot import a table-effect Map whose body is not AsStruct");

    TVector<TExprNode::TPtr> mapElements;

    for (auto ch : asStruct.Cast()) {
        Y_ENSURE(ch.Size()==2);
        auto name = ch.Item(0);
        auto expr = ch.Item(1);

        // clang-format off
        mapElements.push_back(Build<TKqpOpMapElementLambda>(ctx, node->Pos())
            .Input(newInput)
            .Variable(name.Cast<TCoAtom>())
            .Lambda<TCoLambda>()
                .Args({"_map_arg_"})
                .Body<TExprApplier>()
                    .Apply(expr)
                    .With(TCoLambda(lambda).Args().Arg(0), "_map_arg_")
                .Build()
            .Build()
            .ForceOptional().Value("False").Build()
        .Done().Ptr());
        // clang-format on
    }

    // clang-format off
    newInput = Build<TKqpOpMap>(ctx, node->Pos())
        .Input(newInput)
        .MapElements()
            .Add(mapElements)
        .Build()
        .Project()
            .Value("true")
        .Build()
    .Done().Ptr();
    // clang-format on
    return newInput;
}

} // anonymous namespace

TExprNode::TPtr RewriteTableEffect(const TExprNode::TPtr& node, TExprContext& ctx,
    const TKqpOptimizeContext& kqpCtx, ui64& uniqueSourceIdCounter) {
    Y_ENSURE(!kqpCtx.Config->GetEnableFallbackOnDML(), "Fallback due to DML fallback flag");
    auto effectInput = node->ChildPtr(1);
    while (auto constraint = TMaybeNode<TKqpWriteConstraint>(effectInput)) {
        // The frontend also wraps ordinary writes in an empty constraint node.
        // Nonempty columns require PG runtime NOT NULL checks, which New RBO
        // does not support. Reject them before stripping the wrapper.
        Y_ENSURE(constraint.Cast().Columns().Size() == 0,
            "PG write constraints are not supported in New RBO");
        effectInput = constraint.Cast().Input().Ptr();
    }
    auto newInput = RewriteReadOrEffectInput(effectInput, ctx, kqpCtx, uniqueSourceIdCounter);

    TString effectType = TString(node->Content());

    TKqlTableEffect tableEffect(node);
    const auto& table = kqpCtx.Tables->ExistingTable(kqpCtx.Cluster, tableEffect.Table().Path());
    for (const auto& index : table.Metadata->Indexes) {
        Y_ENSURE(!index.ItUsedForWrite() || index.IsWrittenBySink(kqpCtx.Config->GetEnableIndexStreamWrite()),
            "New RBO requires sink-maintained indexes (EnableIndexStreamWrite for global secondary indexes)");
    }
    TVector<TExprNode::TPtr> emptyList;

    if (TKqlInsertRows::Match(node.Get()) || TKqlInsertRowsIndex::Match(node.Get())) {
        TKqlInsertRowsBase insert(node);

        TExprNode::TPtr settings = node->ChildPtr(TKqlInsertRows::idx_Settings);

        return Build<TKqpOpRoot>(ctx, node->Pos())
            .Input<TKqpOpTableEffect>()
                .Input(newInput)
                .GenerateColumnsIfInsert().Build()
                .Table(tableEffect.Table())
                .EffectType().Value(effectType).Build()
                .Columns(insert.Columns())
                .ReturningColumns(insert.ReturningColumns())
                .IsBatch().Build()
                .DefaultColumns().Build()
                .Settings(settings)
                .OnConflict(insert.OnConflict())
            .Build()
            .ColumnOrder(insert.ReturningColumns())
            .Done().Ptr();
    } else if (TKqlUpdateRows::Match(node.Get())){
        TKqlUpdateRows update(node);

        return Build<TKqpOpRoot>(ctx, node->Pos())
            .Input<TKqpOpTableEffect>()
                .Input(newInput)
                .GenerateColumnsIfInsert().Build()
                .Table(tableEffect.Table())
                .EffectType().Value(effectType).Build()
                .Columns(update.Columns())
                .ReturningColumns(update.ReturningColumns())
                .IsBatch().Build()
                .DefaultColumns().Build()
                .Settings().Build()
                .OnConflict().Build()
            .Build()
            .ColumnOrder(update.ReturningColumns())
            .Done().Ptr();
    } else if (TKqlUpdateRowsIndex::Match(node.Get())){
        TKqlUpdateRowsIndex update(node);

        return Build<TKqpOpRoot>(ctx, node->Pos())
            .Input<TKqpOpTableEffect>()
                .Input(newInput)
                .GenerateColumnsIfInsert().Build()
                .Table(tableEffect.Table())
                .EffectType().Value(effectType).Build()
                .Columns(update.Columns())
                .ReturningColumns(update.ReturningColumns())
                .IsBatch(update.IsBatch())
                .DefaultColumns().Build()
                .Settings(update.Settings())
                .OnConflict().Build()
            .Build()
            .ColumnOrder(update.ReturningColumns())
            .Done().Ptr();
    } else if (TKqlUpsertRows::Match(node.Get())){
        TKqlUpsertRows upsert(node);

        return Build<TKqpOpRoot>(ctx, node->Pos())
            .Input<TKqpOpTableEffect>()
                .Input(newInput)
                .GenerateColumnsIfInsert().Build()
                .Table(tableEffect.Table())
                .EffectType().Value(effectType).Build()
                .Columns(upsert.Columns())
                .ReturningColumns(upsert.ReturningColumns())
                .IsBatch(upsert.IsBatch())
                .DefaultColumns(upsert.DefaultColumns())
                .Settings(upsert.Settings())
                .OnConflict().Build()
            .Build()
            .ColumnOrder(upsert.ReturningColumns())
            .Done().Ptr();
    } else if (TKqlUpsertRowsIndex::Match(node.Get())) {
        const auto upsert = TKqlUpsertRowsIndex(node);
        return Build<TKqpOpRoot>(ctx, node->Pos())
            .Input<TKqpOpTableEffect>()
                .Input(newInput)
                .GenerateColumnsIfInsert().Build()
                .Table(tableEffect.Table())
                .EffectType().Value(effectType).Build()
                .Columns(upsert.Columns())
                .ReturningColumns(upsert.ReturningColumns())
                .IsBatch(upsert.IsBatch())
                .DefaultColumns(upsert.GenerateColumnsIfInsert())
                .Settings(upsert.Settings())
                .OnConflict().Build()
            .Build()
            .ColumnOrder(upsert.ReturningColumns())
            .Done().Ptr();
    } else if (TKqlDeleteRows::Match(node.Get())) {
        TKqlDeleteRows deleteRows(node);

        return Build<TKqpOpRoot>(ctx, node->Pos())
            .Input<TKqpOpTableEffect>()
                .Input(newInput)
                .GenerateColumnsIfInsert().Build()
                .Table(tableEffect.Table())
                .EffectType().Value(effectType).Build()
                .Columns().Add(emptyList).Build()
                .ReturningColumns(deleteRows.ReturningColumns())
                .IsBatch(deleteRows.IsBatch())
                .DefaultColumns().Add(emptyList).Build()
                .Settings(deleteRows.Settings() ? deleteRows.Settings().Cast().Ptr() : ctx.NewList(node->Pos(), {}))
                .OnConflict().Build()
            .Build()
            .ColumnOrder(deleteRows.ReturningColumns())
            .Done().Ptr();
    } else if (TKqlDeleteRowsIndex::Match(node.Get())) {
        TKqlDeleteRowsIndex deleteRows(node);

        return Build<TKqpOpRoot>(ctx, node->Pos())
            .Input<TKqpOpTableEffect>()
                .Input(newInput)
                .GenerateColumnsIfInsert().Build()
                .Table(tableEffect.Table())
                .EffectType().Value(effectType).Build()
                .Columns().Add(emptyList).Build()
                .ReturningColumns(deleteRows.ReturningColumns())
                .IsBatch(deleteRows.IsBatch())
                .DefaultColumns().Add(emptyList).Build()
                .Settings().Build()
                .OnConflict().Build()
            .Build()
            .ColumnOrder(deleteRows.ReturningColumns())
            .Done().Ptr();
    }
    else {
        Y_ENSURE(false, "Unsupported table effects operation");
    }
}

TExprNode::TPtr RewriteSelect(const TExprNode::TPtr& input, TExprContext& ctx, const TTypeAnnotationContext& typeCtx, const TKqpOptimizeContext& kqpCtx,
                              ui64& uniqueSourceIdCounter, ui64& uniqueColumnIdCounter, THashMap<const TExprNode*, TExprNode::TPtr>& translated,
                              bool generateRoot) {

    if(translated.contains(input.Get())) {
        return translated.at(input.Get());
    }
    const auto& hiddenPrefixes = kqpCtx.QueryCtx->TranslationSettings.ExtraSystemColumnPrefixes;
    TVector<TString> finalColumnOrder;
    bool starResult = false;
    // Generated column names must be unique across the whole query.
    ui64& uniqueAggColumnId = uniqueColumnIdCounter;

    TExprNode::TPtr node = input;

    if (generateRoot) {
        if (!hiddenPrefixes.empty() && FindNode(input, [&](const TExprNode::TPtr& expr) {
            return expr->IsCallable("YqlSetItem") && !ValidateHiddenStarReferences(expr, hiddenPrefixes, ctx);
        })) {
            return nullptr;
        }
        node = RewriteSublinks(node, ctx, typeCtx, kqpCtx, uniqueSourceIdCounter, uniqueColumnIdCounter, translated);
        if (!node) {
            return nullptr;
        }
    }

    const auto& originalSetItems = GetSetting(input->Head(), "set_items")->Tail();
    auto setItems = GetSetting(node->Head(), "set_items")->TailPtr();
    auto limit = GetSetting(node->Head(), "limit");
    auto offset = GetSetting(node->Head(), "offset");
    TVector<TExprNode::TPtr> setItemsResults;
    THashMap<TStringBuf, ui32> hiddenSetColumns;
    for (ui32 i = 0; i < setItems->ChildrenSize(); ++i) {
        auto setItem = setItems->ChildPtr(i);

        if (auto values = GetSetting(setItem->Tail(), "values")) {
            starResult = false;
            Y_ENSURE(!GetSetting(setItem->Tail(), "result"), "VALUES cannot have a result projection");
            // VALUES supplies rows directly. Do not silently discard SELECT clauses
            // that would need their own relational operators.
            for (const auto setting : {"from", "where", "group_exprs", "group_sets", "having", "window", "distinct_all", "distinct_on"}) {
                Y_ENSURE(!GetSetting(setItem->Tail(), setting), "Unsupported VALUES setting: " << setting);
            }

            const auto pos = setItem->Pos();
            auto row = ctx.NewArgument(pos, "row");
            TExprNode::TListType members;
            TColumnOrder order;
            finalColumnOrder.clear();
            for (ui32 column = 0; column < values->Child(1)->ChildrenSize(); ++column) {
                auto name = values->Child(1)->ChildPtr(column);
                members.push_back(ctx.NewList(pos, {name,
                    ctx.NewCallable(pos, "Nth", {row, ctx.NewAtom(pos, ToString(column))})}));
                order.AddColumn(TString(name->Content()));
                finalColumnOrder.emplace_back(name->Content());
            }

            // Match the ordinary SQL VALUES lowering: its input is a list of
            // tuples, whereas EmptySource consumes a list of named structs.
            auto rows = ctx.NewCallable(pos, "OrderedMap", {values->ChildPtr(2),
                ctx.NewLambda(pos, ctx.NewArguments(pos, {row}), ctx.NewCallable(pos, "AsStruct", std::move(members)))});
            if (!GetSetting(setItem->Tail(), "unknowns_allowed")) {
                rows = ctx.NewCallable(pos, "YqlReplaceUnknown", {rows});
            }
            rows = KeepColumnOrder(order, rows, ctx);

            auto source = Build<TKqpOpEmptySource>(ctx, pos).Input(rows).Done().Ptr();
            if (auto sort = GetSetting(setItem->Tail(), "sort")) {
                source = BuildSort(source, sort, {}, ctx);
            }
            setItemsResults.push_back(source);
            continue;
        }

        TVector<TExprNode::TPtr> resultElements;
        // In pg syntax duplicate attributes are allowed in the results, but we need to rename them
        // We use the counters for this purpose
        THashMap<TString, int> resultElementCounters;

        TExprNode::TPtr joinExpr;
        TExprNode::TPtr filterExpr;
        TExprNode::TPtr lastAlias;

        // Extract correlations from outer scopes
        auto correlatedCols = GetSetting(setItem->Tail(), "final_ext_types");

        auto from = GetSetting(setItem->Tail(), "from");
        CheckSelectSupport(setItem, from, bool(limit), kqpCtx, ctx);
        THashMap<TString, TExprNode::TPtr> aliasToInputMap;
        TVector<TExprNode::TPtr> inputsInOrder;
        TVector<TString> fromAliases;

        if (from) {
            for (auto fromItem : from->Child(1)->Children()) {
                // From item can be a table read with an alias or a subquery with an alias
                // In case of a subquery, we have already translated YqlSelect of the nested subquery
                // so we just need to remove TKqpOpRoot and plug in the translated subquery

                auto childExpr = fromItem->ChildPtr(0);
                auto alias = fromItem->Child(1);
                fromAliases.push_back(TString(alias->Content()));
                TExprNode::TPtr fromExpr;

                if (TKqlReadTableRanges::Match(childExpr.Get())) {
                    auto readExpr = TKqlReadTableRanges(childExpr);
                    YQL_ENSURE(!TKqpReadTableSettings::Parse(readExpr).Sampling,
                        "Sampling is not supported by the relational optimizer");
                    const auto& tableDesc = kqpCtx.Tables->ExistingTable(kqpCtx.Cluster, readExpr.Table().Path());
                    auto sourceType = GetTableSourceType(tableDesc, ctx, node->Pos());
                    if (kqpCtx.Config->GetEnableFallbackOnRowTables() && sourceType->Content() == "Row") {
                        Y_ENSURE(false, "Fallback due to row table flag");
                    }

                    // clang-format off
                    fromExpr = Build<TKqpOpRead>(ctx, node->Pos())
                        .Table(readExpr.Table())
                        .Alias(alias)
                        .Columns(readExpr.Columns())
                        .SourceType(sourceType)
                        .UniqueId().Value(std::to_string(uniqueSourceIdCounter++)).Build()
                        .Settings(BuildOpReadSettings(readExpr, ctx, node->Pos()))
                    .Done().Ptr();
                    // clang-format on
                }
                else if (TKqlReadTableIndexRanges::Match(childExpr.Get())) {
                    fromExpr = BuildViewIndexOpRead(TKqlReadTableIndexRanges(childExpr), alias->Content(), kqpCtx,
                                                    uniqueSourceIdCounter, ctx, node->Pos());
                    if (!fromExpr) {
                        fromExpr = Build<TKqpOpReplaceAlias>(ctx, node->Pos())
                            .Input(RewriteReadOrEffectInput(childExpr, ctx, kqpCtx, uniqueSourceIdCounter))
                            .Alias(alias).Done().Ptr();
                    }
                }
                else if (childExpr->IsCallable("YqlSelect")){
                    TExprNode::TPtr subquery;

                    if (translated.contains(childExpr.Get())) {
                        subquery = translated.at(childExpr.Get());
                    } else {
                        subquery = RewriteSelect(childExpr, ctx, typeCtx, kqpCtx, uniqueSourceIdCounter, uniqueColumnIdCounter, translated, false);
                        if (!subquery) {
                            return nullptr;
                        }
                    }

                    // The legacy frontend moves ORDER BY into its generated
                    // INSERT wrapper, but leaves a single SELECT's LIMIT/OFFSET
                    // on the source. Apply that limit after the wrapper's sort.
                    // The into_values marker identifies this wrapper; do not
                    // move limits across explicit SQL subquery boundaries.
                    if (GetSetting(fromItem->Tail(), "into_values") && setItems->ChildrenSize() == 1
                        && from->Child(1)->ChildrenSize() == 1 && GetSetting(setItem->Tail(), "sort")
                        && !limit && !offset) {
                        limit = GetSetting(childExpr->Head(), "limit");
                        offset = GetSetting(childExpr->Head(), "offset");
                        if (limit) {
                            Y_ENSURE(TKqpOpLimit::Match(subquery.Get()), "Expected limit on INSERT source");
                            // Keep the cached source intact for other consumers.
                            subquery = TKqpOpLimit(subquery).Input().Ptr();
                        }
                    }

                    // We need to rename all the IUs in the subquery to reflect the new alias
                    fromExpr = Build<TKqpOpReplaceAlias>(ctx, node->Pos())
                        .Input(subquery)
                        .Alias(alias)
                        .Done().Ptr();
                }
                else if (IsAsTable(childExpr)) {
                    auto param = childExpr->IsCallable("ToList") ? childExpr->HeadPtr() : childExpr;

                    // clang-format off
                    auto source = Build<TKqpOpEmptySource>(ctx, node->Pos())
                        .Input(param)
                    .Done();

                    fromExpr = Build<TKqpOpReplaceAlias>(ctx, node->Pos())
                        .Input(source)
                        .Alias(alias)
                    .Done().Ptr();
                    // clang-format on
                }
                else {
                    Y_ENSURE(false, TStringBuilder() << "Unsupported callable: " << childExpr->Content());
                }

                auto into_values = GetSetting(fromItem->Tail(), "into_values");
                if (into_values) {
                    auto columnList = fromItem->ChildPtr(2);
                    TVector<TExprNode::TPtr> columns;
                    for (const auto & c : columnList->Children()) {
                        TString columnName(c->Content());
                        TString fullColumnName = TString(alias->Content()) + "." + columnName;
                        columns.push_back(ctx.NewAtom(node->Pos(), fullColumnName));
                    }
                    fromExpr = Build<TKqpOpReplaceColumns>(ctx, node->Pos())
                        .Input(fromExpr)
                        .Columns()
                            .Add(columns)
                        .Build()
                        .Done().Ptr();
                }

                aliasToInputMap.insert({TString(alias->Content()), fromExpr});
                inputsInOrder.push_back(fromExpr);
                lastAlias = alias;
            }
        }

        // FIXME: Correlated subqueries may contain a correlation column in join conditions
        // We currently don't handle it

        auto joinOps = GetSetting(setItem->Tail(), "join_ops");
        ui32 ansiCrossJoinCount = 0;
        ui32 currentFromEntry = 0;
        TVector<TString> leftSideAliases;
        TString rightSideAlias;

        THashMap<TString, TExprNode::TListType> implicitUsingColumns;
        if (joinOps) {
            for (ui32 i = 0; i < joinOps->Tail().ChildrenSize(); ++i) {
                ui32 tableInputsCount = 0;
                auto tuple = joinOps->Tail().Child(i);
                for (ui32 j = 0; j < tuple->ChildrenSize(); ++j) {
                    auto join = tuple->Child(j);
                    auto joinType = join->Child(0)->Content();
                    if (joinType == "push") {
                        if (leftSideAliases.empty()) {
                            leftSideAliases.push_back(fromAliases[0]);
                        }
                        rightSideAlias = fromAliases[currentFromEntry];
                        ++tableInputsCount;
                        ++currentFromEntry;
                        continue;
                    }

                    TVector<TInfoUnit> joinKeys;
                    TVector<TExprNode::TPtr> joinPredicates;
                    TExprNode::TPtr joinLambda;
                    Y_ENSURE(join->ChildrenSize() > 1 && join->Child(1)->ChildrenSize() > 1);

                    auto yqlWhere = join->ChildPtr(1);
                    Y_ENSURE(yqlWhere->IsCallable("YqlWhere"), yqlWhere->Content());
                    Y_ENSURE(yqlWhere->ChildPtr(1)->IsLambda(), "YqlWhere invalid child type.");
                    joinLambda = TCoLambda(ctx.DeepCopyLambda(*(yqlWhere->Child(1)))).Ptr();
                    ExtractJoinKeysAndPredicates(joinLambda, joinKeys, joinPredicates);

                    TExprNode::TPtr leftInput;
                    TExprNode::TPtr rightInput;
                    TVector<TExprNode::TPtr> leftSidePredicates;
                    TVector<TExprNode::TPtr> rightSidePredicates;
                    TVector<TExprNode::TPtr> joinFilterPredicates;
                    TVector<TExprNode::TPtr> joinFilters;

                    if (tableInputsCount == 2) {
                        leftInput = aliasToInputMap[leftSideAliases[0]];
                        rightInput = aliasToInputMap[rightSideAlias];

                   } else if (tableInputsCount == 1) {
                        leftInput = joinExpr;
                        rightInput = aliasToInputMap[rightSideAlias];
                    }

                    auto joinKind = TString(joinType);
                    ToCamelCase(joinKind.MutRef());

                    if (joinLambda) {
                        auto lambdaArg = TCoLambda(joinLambda).Args().Arg(0).Ptr();

                        for (auto & joinFilter : joinPredicates) {
                            auto joinF = BuildJoinFilter(leftInput, rightInput, lambdaArg, joinFilter, ctx, node->Pos());
                            joinFilters.push_back(joinF);
                        }
                    }

                    if (joinKind == "Inner" && joinKeys.empty() && joinFilters.empty()) {
                        joinKind = "Cross";
                    }

                    // clang-format off
                    joinExpr = Build<TKqpOpJoin>(ctx, node->Pos())
                        .LeftInput(leftInput)
                        .RightInput(rightInput)
                        .JoinKind()
                            .Value(joinKind)
                        .Build()
                        .JoinKeys(BuildJoinKeys(joinKeys, leftSideAliases, ctx, node->Pos()))
                        .JoinFilters()
                            .Add(joinFilters)
                        .Build()
                    .Done().Ptr();
                    // clang-format on
                    // Typed SQL records the equal-named ON keys merged by star
                    // expansion. A later equality extends the same merged key.
                    if (join->ChildrenSize() > 2) {
                        for (const auto& pair : join->Child(2)->Children()) {
                            const auto name = SplitAliasedMemberName(TString(pair->Head().Content())).second;
                            auto& columns = implicitUsingColumns[name];
                            if (columns.empty()) {
                                columns.push_back(pair->HeadPtr());
                            }
                            columns.push_back(pair->TailPtr());
                        }
                    }
                    tableInputsCount = 0;
                    leftSideAliases.push_back(rightSideAlias);
                }
            }

            // Ansi cross joins, processing inputs in the given order.
            if (!joinExpr) {
                ui32 inputIndex = 0;
                if (inputsInOrder.size() > 1) {
                    Y_ENSURE(inputsInOrder.size() == ansiCrossJoinCount + 1, "Invalid input count for ansi cross joins.");
                    while (inputIndex < inputsInOrder.size()) {
                        auto leftTableInput = inputIndex == 0 ? inputsInOrder[inputIndex] : joinExpr;
                        auto rightTableInput = inputIndex == 0 ? inputsInOrder[inputIndex + 1] : inputsInOrder[inputIndex];
                        auto joinKeys = Build<TDqJoinKeyTupleList>(ctx, node->Pos()).Done();
                        // clang-format off
                        joinExpr = Build<TKqpOpJoin>(ctx, node->Pos())
                            .LeftInput(leftTableInput)
                            .RightInput(rightTableInput)
                            .JoinKind()
                                .Value("Cross")
                            .Build()
                            .JoinKeys(joinKeys)
                            .JoinFilters().Build()
                        .Done().Ptr();
                        // clang-format on
                        inputIndex += (inputIndex == 0 ? 2 : 1);
                    }
                } else {
                    joinExpr = inputsInOrder.front();
                }
            }
        }

        filterExpr = joinExpr;

        // Infuse correlation columns into the subplan if any
        if (correlatedCols) {
            TVector<TExprNode::TPtr> columns;
            TVector<TExprNode::TPtr> types;

            for (auto aliasColumn : correlatedCols->Child(1)->Children()) {
                auto alias = aliasColumn->Child(0);
                auto typeExpr = aliasColumn->Child(1);
                auto structType = typeExpr->GetTypeAnn()->Cast<TTypeExprType>()->GetType()->Cast<TStructExprType>();
                for (auto item : structType->GetItems()) {
                    TString fullName = TString(alias->Content()) + "." + TString(item->GetName());
                    columns.push_back(ctx.NewAtom(node->Pos(), fullName));
                    types.push_back(ExpandType(node->Pos(), *item->GetItemType(), ctx));
                }
            }

            if (!columns.empty()) {
                // clang-format off
                filterExpr = Build<TKqpInfuseDependents>(ctx, node->Pos())
                    .Input(filterExpr)
                    .Columns()
                        .Add(columns)
                    .Build()
                    .Types()
                        .Add(types)
                    .Build()
                    .Done().Ptr();
                // clang-format on
            }
        }

        auto where = GetSetting(setItem->Tail(), "where");

        if (where) {
            TExprNode::TPtr lambdaPtr = where->ChildPtr(1)->ChildPtr(1);
            lambdaPtr = ctx.DeepCopyLambda(*lambdaPtr);

            auto lambda = TCoLambda(FlattenNestedConjunctions(lambdaPtr, ctx));
            // clang-format off
            filterExpr = Build<TKqpOpFilter>(ctx, node->Pos())
                .Input(filterExpr)
                .Lambda<TCoLambda>()
                    .Args({"_filter_arg_"})
                    .Body<TExprApplier>()
                        .Apply(lambda.Body())
                        .With(lambda.Args().Arg(0), "_filter_arg_")
                    .Build()
                .Build()
            .Done().Ptr();
            // clang-format on
        }

        if (!filterExpr) {
            filterExpr = Build<TKqpOpEmptySource>(ctx, node->Pos()).Done().Ptr();
        }
        TExprNode::TPtr resultExpr = filterExpr;

        // Using for creating maps pre/post aggregations, in case we have an expressions.
        TVector<std::tuple<TInfoUnit, TExprNode::TPtr, bool>> expressionsMapPreAgg;
        TVector<std::tuple<TInfoUnit, TExprNode::TPtr, bool>> expressionsMapPostAgg;
        TExprNode::TPtr havingFilterLambda{nullptr};

        // Main aggregation traits.
        TAggregationTraits aggregationTraits;
        // Pre/Post distinct aggregations.
        TAggregationTraits distinctAggregationTraitsPreAggregate;
        TAggregationTraits distinctAggregationTraitsPostAggregate;
        // Collecting unique names.
        THashSet<TString> aggregationUniqueColNames;
        // Group by fields for renames or expressions.
        TVector<std::pair<TInfoUnit, TExprNode::TPtr>> groupByKeysExpressionsMap;
        // Grouping-set components as indexes into groupByKeysExpressionsMap.
        TVector<TVector<TVector<ui32>>> groupingSetComponents;

        // Some additional information needed to build an aggregation pipeline.
        const bool distinctAll = !!GetSetting(setItem->Tail(), "distinct_all");

        // Group sets layout:
        //            group_sets
        //            /    |
        //         set0   set1  ...
        //       /   |
        // (group index) ...
        const auto groupSetsExpr = GetSetting(setItem->Tail(), "group_sets");
        if (groupSetsExpr) {
            const auto groupSetsList = groupSetsExpr->TailPtr();
            for (ui32 i = 0; i < groupSetsList->ChildrenSize(); ++i) {
                const auto setList = groupSetsList->ChildPtr(i);
                TVector<TVector<ui32>> groupingSetComponent;
                for (ui32 j = 0; j < setList->ChildrenSize(); ++j) {
                    const auto setIndexes = setList->ChildPtr(j);
                    TVector<ui32> groupByIndexes;
                    for (ui32 k = 0; k < setIndexes->ChildrenSize(); ++k) {
                        ui32 groupIndex = 0;
                        Y_ENSURE(TryFromString<ui32>(setIndexes->ChildPtr(k)->Content(), groupIndex));
                        groupByIndexes.emplace_back(groupIndex);
                    }
                    groupingSetComponent.emplace_back(std::move(groupByIndexes));
                }
                groupingSetComponents.emplace_back(std::move(groupingSetComponent));
            }
        }
        // TODO: Add support for other combination of grouping sets, currently only rollup is supported.
        const bool hasRollup = HasRollup(groupingSetComponents);

        const auto groupExprsExpr = GetSetting(setItem->Tail(), "group_exprs");
        if (groupExprsExpr) {
            const auto groupByList = groupExprsExpr->TailPtr();
            for (ui32 i = 0; i < groupByList->ChildrenSize(); ++i) {
                auto pgGroup = groupByList->ChildPtr(i);
                auto lambda = TCoLambda(ctx.DeepCopyLambda(*(pgGroup->Child(1))));
                auto body = lambda.Body().Ptr();
                TInfoUnit groupByKeyName;
                TExprNode::TPtr newBody;

                // Expression for group by keys.
                if (IsExpression(body)) {
                    // For exression we use map.
                    // For example: f(a) group by b + c => map(a -> a, b + c -> d) -> f(a) group by d
                    newBody = body;
                    groupByKeyName = TInfoUnit(GenerateUniqueColumnName(uniqueAggColumnId, "agg_input", "group_expr"));
                } else {
                    Y_ENSURE(body->IsCallable("Member"), "Invalid callable for YqlGroup: " + TString(body->Content()));
                    auto member = TCoMember(body);
                    groupByKeyName = TInfoUnit(member.Name().StringValue());
                    Y_ENSURE(!aggregationUniqueColNames.contains(groupByKeyName.GetFullName()), "Not unique key name for group by kyes is not supported.");
                    aggregationUniqueColNames.insert(groupByKeyName.GetFullName());
                    newBody = member.Ptr();
                }

                // clang-format off
                auto groupExprLambda = Build<TCoLambda>(ctx, node->Pos())
                    .Args({"_group_arg_"})
                    .Body<TExprApplier>()
                        .Apply(TExprBase(newBody))
                        .With(lambda.Args().Arg(0), "_group_arg_")
                    .Build()
                .Done().Ptr();
                // clang-format on

                groupExprLambda->SetTypeAnn(pgGroup->GetTypeAnn());
                groupByKeysExpressionsMap.push_back(std::make_pair(groupByKeyName, groupExprLambda));
                aggregationTraits.KeyColumns.emplace_back(groupByKeyName);
            }
        }

        TGroupingIndicators groupingIndicators;
        if (const auto groupingCalls = CollectGroupingCalls(setItem); !groupingCalls.empty()) {
            THashMap<ui32, TInfoUnit> indicatorByKeyIndex;
            if (hasRollup) {
                for (const auto keyIndex : CollectGroupingKeyIndexes(groupingCalls)) {
                    Y_ENSURE(keyIndex < groupByKeysExpressionsMap.size(), "GROUPING() argument is out of range");
                    const TInfoUnit indicator(GenerateUniqueColumnName(uniqueAggColumnId, "grouping_result", "grouping_col"));
                    indicatorByKeyIndex.emplace(keyIndex, indicator);
                    groupingIndicators.emplace_back(groupByKeysExpressionsMap[keyIndex].first, indicator);
                }
            }

            setItem = ReplaceGroupingCalls(setItem, indicatorByKeyIndex, ctx);
        }

        auto having = GetSetting(setItem->Tail(), "having");
        if (having) {
            ProcessAggregationsInHaving(having, aggregationUniqueColNames, expressionsMapPreAgg, groupByKeysExpressionsMap, aggregationTraits,
                                        distinctAggregationTraitsPostAggregate, havingFilterLambda, uniqueAggColumnId, distinctAll, ctx, node->Pos());
        }

        THashMap<TString, TWindowTraits> windows;
        TVector<TString> usedWindowsInOrder;
        TVector<std::tuple<TInfoUnit, TExprNode::TPtr, bool>> expressionsMapPostWindow;
        if (auto windowSetting = GetSetting(setItem->Tail(), "window")) {
            windows = ProcessWindowSettings(windowSetting, aggregationUniqueColNames, expressionsMapPreAgg, groupByKeysExpressionsMap, aggregationTraits,
                                            distinctAggregationTraitsPostAggregate, expressionsMapPostAgg, uniqueAggColumnId, ctx, node->Pos());
        }

        auto result = GetSetting(setItem->Tail(), "result");
        Y_ENSURE(result, "New RBO expects either 'values' or 'result' at a set item");
        starResult = result->Child(1)->ChildrenSize() == 1 && result->Child(1)->Head().Head().IsList();

        auto sort = GetSetting(setItem->Tail(), "sort");
        if (starResult && sort && !limit && !offset && from && setItems->ChildrenSize() == 1) {
            Y_ENSURE(!HasSplitOrderByAndLimit(*from, result->Child(1)->Head(), ctx),
                     "New RBO cannot preserve ORDER BY before LIMIT in a named SELECT");
        }

        // Different groups can project the same row. Including unselected grouping keys would keep duplicates.
        const bool groupedDistinct = distinctAll && !hasRollup && !groupByKeysExpressionsMap.empty();
        Y_ENSURE(!groupedDistinct || CanHashDistinctProjection(*originalSetItems.Child(i)),
                 "New RBO cannot hash all projected columns for grouped SELECT DISTINCT");
        const bool bindDistinctSort = groupedDistinct && sort && GetSetting(setItem->Tail(), "final_extra_sort_keys");
        const bool distinctInAggregate = distinctAll && !groupedDistinct;

        // Process all aggregations in result item.
        ProcessAggregationsInResultItems(result, aggregationUniqueColNames, expressionsMapPreAgg, groupByKeysExpressionsMap, aggregationTraits,
                                         distinctAggregationTraitsPostAggregate, expressionsMapPostAgg, uniqueAggColumnId, distinctInAggregate, ctx, node->Pos());

        // A windowed query without an aggregate has no projection to pass columns through, so
        // its post-aggregate map keeps the input columns instead of listing them.
        bool additivePostAggMap = false;
        if (!windows.empty()) {
            ProcessWindowCalls(windows, expressionsMapPostAgg, expressionsMapPostWindow, usedWindowsInOrder, uniqueAggColumnId, ctx, node->Pos());
            additivePostAggMap = !usedWindowsInOrder.empty() && !hasRollup && !aggregationTraits.NeedsAggregate() &&
                                 distinctAggregationTraitsPostAggregate.AggTraitsList.empty();
            if (!additivePostAggMap) {
                TVector<TInfoUnit> alreadyProducedColumns = aggregationTraits.KeyColumns;
                const auto indicatorColumns = GetGroupingIndicatorColumns(groupingIndicators);
                alreadyProducedColumns.insert(alreadyProducedColumns.end(), indicatorColumns.begin(), indicatorColumns.end());

                KeepWindowInputsAfterAggregation(windows, usedWindowsInOrder, alreadyProducedColumns, expressionsMapPostAgg, ctx, node->Pos());
            }
        }

        TVector<TVector<TInfoUnit>> groupingSets;
        if (hasRollup) {
            Y_ENSURE(distinctAggregationTraitsPostAggregate.AggTraitsList.empty(), "Unsupported grouping sets with distinct all.");
            for (const auto& groupingSetIndexes : groupingSetComponents.front()) {
                THashSet<ui32> indexes(groupingSetIndexes.begin(), groupingSetIndexes.end());
                TVector<TInfoUnit> groupingSet;
                for (const auto index : groupingSetIndexes) {
                    Y_ENSURE(index < groupByKeysExpressionsMap.size(), "Grouping key index is out of range");
                }
                for (ui32 index = 0; index < groupByKeysExpressionsMap.size(); ++index) {
                    if (indexes.contains(index)) {
                        groupingSet.emplace_back(groupByKeysExpressionsMap[index].first);
                    }
                }
                groupingSets.emplace_back(std::move(groupingSet));
            }
        }

        // Build an aggregation pipeline.
        // We emit grouping sets op and will rewrite it in rbo.
        resultExpr = BuildAggregationPipeline(resultExpr, std::move(expressionsMapPreAgg), groupByKeysExpressionsMap,
                                              std::move(aggregationTraits), std::move(distinctAggregationTraitsPostAggregate), havingFilterLambda,
                                              std::move(expressionsMapPostAgg), groupingSets, groupingIndicators, ctx, node->Pos(),
                                              additivePostAggMap);

        if (!usedWindowsInOrder.empty()) {
            resultExpr = BuildWindowOperators(resultExpr, windows, usedWindowsInOrder, expressionsMapPostWindow, ctx, node->Pos());
        }

        finalColumnOrder.clear();
        TVector<TString> finalProjection;
        TVector<std::pair<TString, TExprNode::TPtr>> projectedGroups;
        THashMap<TStringBuf, TExprNode::TPtr> projectedMembers;
        auto processResultColumn = [&](TExprNode::TPtr column, TExprNode::TPtr itemLambda, bool fromStar) {
            TString columnName = TString(column->Content());
            auto lambda = TCoLambda(ctx.DeepCopyLambda(*(itemLambda)));

            auto body = lambda.Body().Ptr();
            // The post-aggregation or post-window map already computed the entire SELECT item.
            const bool materialized = !CollectAggregations(body).empty() || !CollectWindowCalls(body).empty();
            auto groupRef = materialized ? nullptr : GetCallable(body, "YqlGroupRef");
            const bool isDirectGroupRef = groupRef && groupRef.Get() == body.Get();
            auto aggColName = columnName;
            if (materialized || distinctInAggregate || isDirectGroupRef) {
                if (groupRef) {
                    aggColName = GetColumnNameFromGroupRef(groupRef, groupByKeysExpressionsMap);
                }

                // clang-format off
                lambda = Build<TCoLambda>(ctx, node->Pos())
                    .Args({"arg"})
                    .Body<TCoMember>()
                        .Struct("arg")
                        .Name<TCoAtom>()
                            .Value(aggColName)
                        .Build()
                    .Build()
                .Done();
                // clang-format on
            } else if (groupRef) {
                lambda = ReplaceGroupRefs(lambda, groupByKeysExpressionsMap, ctx);
            }

            if (resultElementCounters.contains(columnName)) {
                resultElementCounters[columnName] += 1;
                columnName = columnName + "_generated_" + std::to_string(resultElementCounters.at(columnName));
            } else {
                resultElementCounters[columnName] = 1;
            }

            // Keep the annotated row intact for internal uses such as ORDER BY.
            // Apply the configured system prefixes only to wildcard output.
            if (!fromStar || !IsHiddenStarColumn(column->Content(), hiddenPrefixes)) {
                finalColumnOrder.push_back(columnName);
            } else if (setItems->ChildrenSize() > 1) {
                ++hiddenSetColumns[column->Content()];
            }
            auto variable = Build<TCoAtom>(ctx, node->Pos()).Value(columnName).Done();

            // clang-format off
            resultElements.push_back(Build<TKqpOpMapElementLambda>(ctx, node->Pos())
                .Input(resultExpr)
                .Variable(variable)
                .Lambda<TCoLambda>()
                    .Args({"_map_arg_"})
                    .Body<TExprApplier>()
                        .Apply(TCoLambda(lambda))
                        .With(TCoLambda(lambda).Args().Arg(0), "_map_arg_")
                    .Build()
                .Build()
                .ForceOptional().Value("False").Build()
            .Done().Ptr());
            // clang-format on

            if (bindDistinctSort) {
                const auto& value = itemLambda->Tail();
                if (value.IsCallable("Member") && value.Child(0) == itemLambda->Head().Child(0)) {
                    projectedMembers.emplace(value.Tail().Content(), variable.Ptr());
                } else if (GetCallable(itemLambda->TailPtr(), "YqlGroupRef")) {
                    projectedGroups.emplace_back(columnName, itemLambda);
                }
            }
            finalProjection.push_back(columnName);
        };

        auto into_values = GetSetting(setItem->Tail(), "into_values");


        // Process result items
        for (auto resultItem : result->Child(1)->Children()) {
            auto maybeColumn = resultItem->Child(0);

            // We can have a single column or mutlitple columns in the item
            if (maybeColumn->IsAtom()) {
                processResultColumn(maybeColumn, resultItem->TailPtr(), IsStarProjection(*resultItem, setItem->Tail()));
            }
            // In case of a list of columns, we have different cases:
            // - Each column can be a list of input/output column names
            // - Each column is an atom, and the input column can be found in the struct
            // - Each column is an atom, and there is no input column (lambda return arg)

            else if (maybeColumn->IsList()) {
                for (const auto& columnSpec : maybeColumn->Children()) {
                    TExprNode::TPtr outputColumn;
                    TExprNode::TPtr inputColumn;
                    TExprNode::TPtr mapLambda;

                    // Output column is given as the second element of the list
                    if (columnSpec->IsList()) {
                        outputColumn = columnSpec->Child(0);
                        inputColumn = columnSpec->Child(1);
                        // The bound name still points to an original input,
                        // while the star row exposes the merged key. Preserve
                        // its coalescing instead of selecting only that input.
                        const auto* rowType = resultItem->Tail().GetTypeAnn()->Cast<TStructExprType>();
                        const auto* columns = implicitUsingColumns.FindPtr(TString(outputColumn->Content()));
                        if (columns && !rowType->FindItem(inputColumn->Content()) && rowType->FindItem(outputColumn->Content())) {
                            auto row = ctx.NewArgument(columnSpec->Pos(), "row");
                            TExprNode::TListType values;
                            for (const auto& column : *columns) {
                                values.push_back(ctx.NewCallable(columnSpec->Pos(), "Member", {row, column}));
                            }
                            mapLambda = ctx.NewLambda(columnSpec->Pos(), ctx.NewArguments(columnSpec->Pos(), {row}),
                                ctx.NewCallable(columnSpec->Pos(), "Coalesce", std::move(values)));
                        }
                    }
                    else {
                        outputColumn = columnSpec;
                        auto starLambda = resultItem->TailPtr();
                        Y_ENSURE(starLambda->IsLambda());
                        if (starLambda->Tail().IsCallable("AsStruct")) {
                            // The projection can follow schema order while AsStruct fields are sorted by name.
                            const auto& fields = starLambda->Tail();
                            const auto field = fields.GetTypeAnn()->Cast<TStructExprType>()->FindItem(outputColumn->Content());
                            Y_ENSURE(field, "Missing qualified star column " << outputColumn->Content());
                            const auto& value = fields.Child(*field)->Tail();
                            Y_ENSURE(value.IsCallable("Member"), "New RBO supports only direct input columns in qualified star projections");
                            inputColumn = value.TailPtr();
                        }
                        // Input is the same as output
                        else {
                            inputColumn = outputColumn;
                        }
                    }

                    if (!mapLambda) {
                        // clang-format off
                        mapLambda = Build<TCoLambda>(ctx, node->Pos())
                            .Args({"arg"})
                            .Body<TCoMember>()
                                .Struct("arg")
                                .Name(inputColumn)
                            .Build()
                            .Done().Ptr();
                        // clang-format on
                    }

                    processResultColumn(outputColumn, mapLambda, /*fromStar=*/true);
                }
            } else {
                Y_ENSURE(false, "Uknown entity in result items");
            }
        }

        if (bindDistinctSort) {
            sort = BindDistinctSort(sort, projectedGroups, projectedMembers, ctx);
        } else if (sort) {
            // Carry extra input columns through the projection for ORDER BY.
            auto sortDependencies = GetSortDependencies(sort, groupByKeysExpressionsMap);
            for (const auto& iu : sortDependencies) {
                if (std::find(finalProjection.begin(), finalProjection.end(), iu.GetFullName()) == finalProjection.end()) {
                    // clang-format off
                    resultElements.push_back(Build<TKqpOpMapElementRename>(ctx, node->Pos())
                        .Input(resultExpr)
                        .Variable().Value(iu.GetFullName()).Build()
                        .From().Value(iu.GetFullName()).Build()
                    .Done().Ptr());
                    // clang-format on
                }
            }
        }

        // clang-format off
        auto setItemPtr = Build<TKqpOpMap>(ctx, node->Pos())
            .Input(resultExpr)
            .MapElements()
                .Add(resultElements)
            .Build()
            .Project()
                .Value("true")
            .Build()
        .Done().Ptr();
        // clang-format on

        if (groupedDistinct) {
            if (finalProjection.empty()) {
                // All zero-column rows are equal. An empty input must still produce zero rows.
                setItemPtr = Build<TKqpOpLimit>(ctx, node->Pos())
                    .Input(setItemPtr)
                    .Count<TCoUint64>().Literal().Build("1").Build()
                    .Done().Ptr();
            } else {
                setItemPtr = BuildAggregate(setItemPtr, {}, GetProjectionKeys(finalProjection), /*distinctAll=*/false, ctx, node->Pos());
            }
        }
        if (sort) {
            setItemPtr = BuildSort(setItemPtr, sort, groupByKeysExpressionsMap, ctx);
        }

        if (sort || groupedDistinct) {
            TVector<TExprNode::TPtr> projectElements;

            for (const auto& column : finalProjection) {
                // clang-format off
                projectElements.push_back(Build<TKqpOpMapElementRename>(ctx, node->Pos())
                    .Input(setItemPtr)
                    .Variable().Value(column).Build()
                    .From().Value(column).Build()
                .Done().Ptr());
                // clang-format on
            }

            // clang-format off
            setItemPtr = Build<TKqpOpMap>(ctx, node->Pos())
                .Input(setItemPtr)
                .MapElements()
                    .Add(projectElements)
                .Build()
                .Project()
                    .Value("true")
                .Build()
                .Ordered()
                    .Value(sort ? "True" : "False")
                .Build()
            .Done().Ptr();
            // clang-format on
        }

        setItemsResults.push_back(setItemPtr);
    }

    auto setOps = GetSetting(node->Head(), "set_ops");
    Y_ENSURE(setOps && setItemsResults.size());

    auto setOpsList = setOps->TailPtr();
    if (!hiddenSetColumns.empty()) {
        // A hidden field must never line up with a visible field in another input.
        if (!AllOf(hiddenSetColumns, [&](const auto& entry) { return entry.second == setItems->ChildrenSize(); })
            || !HasMatchingSetColumns(originalSetItems)
            || !AllOf(setOpsList->Children(), [](const auto& op) { return op->IsAtom("push") || op->IsAtom("union_all"); })) {
            ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), "New RBO cannot preserve hidden columns in this set operation"));
            return nullptr;
        }
    }
    TExprNode::TPtr opResult = setItemsResults.front();
    for (ui32 i = 0, end = setOpsList->ChildrenSize(), setItemsIndex = 0, opsInputCount = 0; i < end; ++i) {
        if (setOpsList->ChildPtr(i)->Content() == "push") {
            ++opsInputCount;
            continue;
        }
        Y_ENSURE(opsInputCount <= 2);

        TExprNode::TPtr leftInput;
        TExprNode::TPtr rightInput;
        if (opsInputCount == 2) {
            Y_ENSURE(setItemsIndex + 1 < end);
            leftInput = setItemsResults[setItemsIndex++];
            rightInput = setItemsResults[setItemsIndex++];
        } else {
            Y_ENSURE(setItemsIndex < end);
            leftInput = opResult;
            rightInput = setItemsResults[setItemsIndex++];
        }

        // clang-format off
        opResult = Build<TKqpOpSetOp>(ctx, node->Pos())
            .LeftInput(leftInput)
            .RightInput(rightInput)
            .SetOp(setOpsList->ChildPtr(i))
        .Done().Ptr();
        // clang-format on

        // Count again.
        opsInputCount = 0;
    }

    auto sort = GetSetting(node->Head(), "sort");
    if (sort) {
        opResult = BuildSort(opResult, sort, {}, ctx);
    }

    // A plain SELECT * has no explicit result-column hints. Without
    // OrderedColumns, the old pipeline exports it in canonical struct-field
    // order (alphabetically), even though type annotation knows the source's
    // declaration order. Resolve that presentation order here, before building
    // the root, so physical export can always use the resolved root columns.
    // Keep intermediate projections intact: their order is needed by outer
    // queries and positional operations. Explicit SELECT lists and
    // OrderedColumns retain their projection order, including for UNION ALL.
    if (generateRoot && starResult && !typeCtx.OrderedColumns) {
        ::Sort(finalColumnOrder);
    }

    TVector<TCoAtom> columnAtomList;
    for (const auto& column : finalColumnOrder) {
        columnAtomList.push_back(Build<TCoAtom>(ctx, node->Pos()).Value(column).Done());
    }
    auto columnOrder = Build<TCoAtomList>(ctx, node->Pos()).Add(columnAtomList).Done().Ptr();

    if (limit) {
        opResult = BuildLimit(opResult, limit, offset, ctx, node->Pos());
    }

    if (!generateRoot) {
        auto res =  NormalizeMemberNames(opResult, ctx, node->Pos());
        translated.insert({input.Get(), res});
        return res;
    }

    // clang-format off
    auto opRoot = Build<TKqpOpRoot>(ctx, node->Pos())
        .Input(opResult)
        .ColumnOrder(columnOrder)
    .Done().Ptr();
    // clang-format on

    return NormalizeMemberNames(opRoot, ctx, node->Pos());
}

} // namespace NKikimr::NKqp
