#include "kqp_column_statistics_requester.h"
#include "kqp_column_statistics_utils.h"
#include <ydb/core/kqp/tracing/kqp_compile_trace.h>

#include <yql/essentials/core/yql_expr_optimize.h>
#include <ydb/core/statistics/service/service.h>
#include <ydb/core/statistics/events.h>
#include <ydb/core/kqp/gateway/actors/kqp_ic_gateway_actors.h>
#include <yql/essentials/core/yql_statistics.h>
#include <ydb/library/yql/providers/dq/common/yql_dq_settings.h>
#include <ydb/core/kqp/opt/cbo/solver/kqp_opt_predicate_selectivity.h>
#include <yql/essentials/utils/log/log.h>

namespace NKikimr::NKqp {

using namespace NThreading;
using namespace NYql;

void TKqpColumnStatisticsRequester::PropagateTableToLambdaArgument(const TExprNode::TPtr& input) {
    if (input->ChildrenSize() < 2) {
        return;
    }

    auto callableInput = input->ChildRef(0);


    for (size_t i = 1; i < input->ChildrenSize(); ++i) {
        auto maybeLambda = TExprBase(input->ChildRef(i));
        if (!maybeLambda.Maybe<TCoLambda>()) {
            continue;
        }

        auto lambda = maybeLambda.Cast<TCoLambda>();
        if (!lambda.Args().Size()){
            continue;
        }

        if (callableInput->IsList()){
            // Only propagate when the lambda takes exactly one argument per list element (the shape this
            // mapping assumes). Some callables pair a list child0 with a lambda of a different arity -- e.g.
            // HybridRank, whose child0 is the positional scoring tuple but whose Fuse lambda takes a single
            // rank-vector argument -- and indexing Arg(j) past the lambda's args would be out of range.
            if (lambda.Args().Size() != callableInput->ChildrenSize()) {
                continue;
            }
            for (size_t j = 0; j < callableInput->ChildrenSize(); ++j){
                KqpTableByExprNode[lambda.Args().Arg(j).Ptr()] = KqpTableByExprNode[callableInput->Child(j)];
            }
        } else {
            KqpTableByExprNode[lambda.Args().Arg(0).Ptr()] = KqpTableByExprNode[callableInput.Get()];
        }
    }
}

IGraphTransformer::TStatus TKqpColumnStatisticsRequester::DoTransform(TExprNode::TPtr input, TExprNode::TPtr& output, TExprContext& ctx) {
    Y_UNUSED(ctx);

    output = input;
    auto optLvl = Config->CostBasedOptimizationLevel.Get().GetOrElse(TDqSettings::TDefault::CostBasedOptimizationLevel);
    auto enableColumnStats = Config->FeatureFlags.GetEnableColumnStatistics();
    if (Config->ReplayInput || !(optLvl > 0 && enableColumnStats)) {
        return IGraphTransformer::TStatus::Ok;
    }

    VisitExprLambdasLast(
        input,
        [&](const TExprNode::TPtr& input) {
            BeforeLambdas(input) || BeforeLambdasUnmatched(input);

            if (input->IsCallable()) {
                PropagateTableToLambdaArgument(input);
            }

            return true;
        },
        [&](const TExprNode::TPtr& input) {
            return AfterLambdas(input) || AfterLambdasUnmatched(input);
        }
    );

    TVector<NThreading::TFuture<TColumnStatisticsResponse>> futures;
    TCompileTraceDependencies trace(GetTrace ? GetTrace() : nullptr, "Await column statistics");
    AddStatRequest(ActorSystem, futures, Tables, Cluster, Database, TypesCtx, NStat::EStatType::COUNT_MIN_SKETCH, CMColumnsByTableName,
                   [](const NYql::TColumnStatistics& stats) { return !!stats.CountMinSketch; }, &trace);
    AddStatRequest(ActorSystem, futures, Tables, Cluster, Database, TypesCtx, NStat::EStatType::EQ_WIDTH_HISTOGRAM, HistColumnsByTableName,
                   [](const NYql::TColumnStatistics& stats) { return !!stats.EqWidthHistogramEstimator; }, &trace);

    if (futures.empty()) {
        return IGraphTransformer::TStatus::Ok;
    }

    auto sharedState = std::make_shared<TColumnStatisticsSharedState>();
    AsyncReadiness = NThreading::WaitAll(futures).Apply(
            [weakSharedState=std::weak_ptr{sharedState}, futures=std::move(futures)](const TFuture<void>&) mutable {
        for (auto& fut : futures) {
            if (fut.HasException()) {
                fut.TryRethrow();
            }

            auto newStats = fut.ExtractValue();
            auto sharedState = weakSharedState.lock();
            if (!sharedState) {
                //parent already deleted, just return
                return;
            }
            if (!sharedState->Response.has_value()) {
                sharedState->Response = std::move(newStats);
            } else {
                // merge statistics
                for (const auto& [table, column2Stat] : newStats.ColumnStatisticsByTableName) {
                    auto& oldColumn2Stat = sharedState->Response->ColumnStatisticsByTableName[table];
                    for (const auto& [column, newStat] : column2Stat.Data) {
                        auto& oldStat = oldColumn2Stat.Data[column];
                        if (newStat.CountMinSketch) {
                            oldStat.CountMinSketch = newStat.CountMinSketch;
                        }
                        if (newStat.EqWidthHistogramEstimator) {
                            oldStat.EqWidthHistogramEstimator = newStat.EqWidthHistogramEstimator;
                        }
                        if (!newStat.Type.empty()) {
                            oldStat.Type = newStat.Type;
                        }
                        if (newStat.NumUniqueVals) {
                            oldStat.NumUniqueVals = newStat.NumUniqueVals;
                        }
                        if (newStat.HyperLogLog) {
                            oldStat.HyperLogLog = newStat.HyperLogLog;
                        }
                    }
                }
            }
        }
    });
    AsyncReadiness = trace.Await(AsyncReadiness);
    SharedState = sharedState;

    return TStatus::Async;
}

IGraphTransformer::TStatus TKqpColumnStatisticsRequester::DoApplyAsyncChanges(TExprNode::TPtr, TExprNode::TPtr&, TExprContext&) {
    Y_ENSURE(AsyncReadiness.IsReady() && SharedState && SharedState->Response.has_value());
    if (auto* trace = GetTrace ? GetTrace() : nullptr) {
        trace->ResumeWaits();
    }

    if (!SharedState->Response->Issues().Empty()) {
        TStringStream ss; SharedState->Response->Issues().PrintTo(ss);
        YQL_CLOG(TRACE, ProviderKikimr) << "Can't load columns statistics for request: " << ss.Str();
        return IGraphTransformer::TStatus::Ok;
    }

    for (auto&& [tableName, columnStatistics]:  SharedState->Response->ColumnStatisticsByTableName) {
        TypesCtx.ColumnStatisticsByTableName.insert(
            {std::move(tableName), new NYql::TOptimizerStatistics::TColumnStatMap(std::move(columnStatistics))}
        );
    }

    return TStatus::Ok;
}

TFuture<void> TKqpColumnStatisticsRequester::DoGetAsyncFuture(const TExprNode&) {
    return AsyncReadiness;
}

bool TKqpColumnStatisticsRequester::BeforeLambdas(const TExprNode::TPtr& input) {
    bool matched = true;

    if (TKqpTable::Match(input.Get())) {
        KqpTableByExprNode[input.Get()] = input.Get();
    } else if (auto maybeStreamLookup = TExprBase(input).Maybe<TKqpCnStreamLookup>()) {
        KqpTableByExprNode[input.Get()] = maybeStreamLookup.Cast().Table().Ptr();
    } else {
        matched = false;
    }

    return matched;
}

bool TKqpColumnStatisticsRequester::BeforeLambdasUnmatched(const TExprNode::TPtr& input) {
    for (const auto& node: input->Children()) {
        if (KqpTableByExprNode.contains(node)) {
            KqpTableByExprNode[input.Get()] = KqpTableByExprNode[node];
            return true;
        }
    }

    return true;
}

TMaybe<std::pair<TString, TString>> TKqpColumnStatisticsRequester::GetTableAndColumnNames(const TCoMember& member) {
    auto exprNode = TExprBase(member).Ptr();
    if (!KqpTableByExprNode.contains(exprNode) || KqpTableByExprNode[exprNode] == nullptr) {
        return {};
    }

    auto table = TExprBase(KqpTableByExprNode[exprNode]).Cast<TKqpTable>().Path().StringValue();
    auto column = member.Name().StringValue();
    size_t pointPos = column.find('.'); // table.column
    if (pointPos != TString::npos) {
        column = column.substr(pointPos + 1);
    }

    return std::pair{std::move(table), std::move(column)};
}

TVector<std::pair<TString, TString>> TKqpColumnStatisticsRequester::GetEquiJoinConditions(const TCoEquiJoin& equiJoin) {
    if (equiJoin.ArgCount() < 3) {
        return {};
    }

    THashMap<TString, TExprNode::TPtr> joinArgMap;

    for (size_t i = 0; i < equiJoin.ArgCount() - 2; ++i) {
        auto input = equiJoin.Arg(i).Cast<TCoEquiJoinInput>();
        auto joinArg = input.List().Ptr()->ChildPtr(0);

        auto scope = input.Scope();
        if (!scope.Maybe<TCoAtom>()){
            return {};
        }

        joinArgMap.insert({scope.Cast<TCoAtom>().StringValue(), joinArg});
    }

    TVector<std::pair<TString, TString>> result;
    auto joinTuple = equiJoin.Arg(equiJoin.ArgCount() - 2).Cast<TCoEquiJoinTuple>();
    GetEquiJoinConditions(joinTuple, joinArgMap, result);

    return result;
}

void TKqpColumnStatisticsRequester::GetEquiJoinConditions(const TCoEquiJoinTuple& joinTuple, 
        THashMap<TString, TExprNode::TPtr> & joinArgMap,
        TVector<std::pair<TString, TString>> & result) {

    if (auto left = joinTuple.LeftScope().Maybe<TCoEquiJoinTuple>()) {
        GetEquiJoinConditions(left.Cast(), joinArgMap, result);
    }
    if (auto right = joinTuple.RightScope().Maybe<TCoEquiJoinTuple>()) {
        GetEquiJoinConditions(right.Cast(), joinArgMap, result);  
    }

    size_t joinKeysCount = joinTuple.LeftKeys().Size() / 2;

    for (size_t i = 0; i < joinKeysCount; ++i) {
        size_t keyIndex = i * 2;

        auto leftScope = joinTuple.LeftKeys().Item(keyIndex).StringValue();
        auto leftColumn = joinTuple.LeftKeys().Item(keyIndex + 1).StringValue();

        auto rightScope = joinTuple.RightKeys().Item(keyIndex).StringValue();
        auto rightColumn = joinTuple.RightKeys().Item(keyIndex + 1).StringValue();

        auto leftArg = joinArgMap.at(leftScope);
        auto rightArg = joinArgMap.at(rightScope);

        YQL_CLOG(TRACE, CoreDq) << "Trying to add join stats";


        if (!KqpTableByExprNode.contains(leftArg.Get()) || KqpTableByExprNode.at(leftArg.Get()) == nullptr) {
            continue;
        }
        if (!KqpTableByExprNode.contains(rightArg.Get()) || KqpTableByExprNode.at(rightArg.Get()) == nullptr) {
            continue;
        }

        auto leftTable = TExprBase(KqpTableByExprNode.at(leftArg.Get())).Cast<TKqpTable>().Path().StringValue();
        auto rightTable = TExprBase(KqpTableByExprNode.at(rightArg.Get())).Cast<TKqpTable>().Path().StringValue();

        result.push_back(std::make_pair(leftTable, leftColumn));
        result.push_back(std::make_pair(rightTable, rightColumn));
    }
}

bool TKqpColumnStatisticsRequester::AfterLambdas(const TExprNode::TPtr& input) {
    bool matched = true;

    if (
        TCoFilterBase::Match(input.Get()) ||
        (TCoFlatMapBase::Match(input.Get()) && IsPredicateFlatMap(TExprBase(input).Cast<TCoFlatMapBase>().Lambda().Body().Ref())) ||
        TCoEquiJoin::Match(input.Get())
    ) {
        std::shared_ptr<TOptimizerStatistics> dummyStats = nullptr;
        auto computer = TPredicateSelectivityComputer(dummyStats, true);

        if (TCoFilterBase::Match(input.Get())) {
            computer.Compute(TExprBase(input).Cast<TCoFilterBase>().Lambda().Body());
        } else if (TCoFlatMapBase::Match(input.Get())) {
            computer.Compute(TExprBase(input).Cast<TCoFlatMapBase>().Lambda().Body());
        } else if (TCoEquiJoin::Match(input.Get())) {
            YQL_CLOG(TRACE, CoreDq) << "Fetching join stats";

            auto joinColumns = GetEquiJoinConditions(TCoEquiJoin(input));
            for (auto & [table, column] : joinColumns) {
                YQL_CLOG(TRACE, CoreDq) << "Adding join stats for table: " << table << ", column: " << column;
                HistColumnsByTableName[table].insert(std::move(column));
            }
        } else {
            Y_ENSURE(false);
        }

        auto columnStatsUsedMembers = computer.GetColumnStatsUsedMembers();
        for (const auto& item: columnStatsUsedMembers.Data) {
            if (auto maybeTableAndColumn = GetTableAndColumnNames(item.Member)) {
                const auto& [table, column] = *maybeTableAndColumn;
                using TColumnStatisticsUsedMember = TPredicateSelectivityComputer::TColumnStatisticsUsedMembers::TColumnStatisticsUsedMember;
                switch (item.PredicateType) {
                case TColumnStatisticsUsedMember::EEquality:
                    CMColumnsByTableName[table].insert(std::move(column));
                    break;
                case TColumnStatisticsUsedMember::EInequality:
                    HistColumnsByTableName[table].insert(std::move(column));
                    break;
                case TColumnStatisticsUsedMember::EParameterEquality:
                    break;
                }
            }
        }

        auto memberEqualities = computer.GetMemberEqualities();
        for (const auto& [lhs, rhs]: memberEqualities) {
            auto maybeLhsTableAndColumn = GetTableAndColumnNames(lhs);
            if (!maybeLhsTableAndColumn) {
                continue;
            }

            auto maybeRhsTableAndColumn = GetTableAndColumnNames(rhs);
            if (!maybeRhsTableAndColumn) {
                continue;
            }

            // const auto& [lhsTable, lhsColumn] = *maybeLhsTableAndColumn;
            // const auto& [rhsTable, rhsColumn] = *maybeRhsTableAndColumn;
        }
    } else {
        matched = false;
    }

    return matched;
}

bool TKqpColumnStatisticsRequester::AfterLambdasUnmatched(const TExprNode::TPtr& input) {
    if (KqpTableByExprNode.contains(input.Get())) {
        return true;
    }

    for (const auto& node: input->Children()) {
        if (KqpTableByExprNode.contains(node)) {
            KqpTableByExprNode[input.Get()] = KqpTableByExprNode[node];
            return true;
        }
    }

    return true;
}

TAutoPtr<IGraphTransformer> CreateKqpColumnStatisticsRequester(
    const TKikimrConfiguration::TPtr& config,
    TTypeAnnotationContext& typesCtx,
    TKikimrTablesData& tables,
    const TString& cluster,
    const TString& database,
    TActorSystem* actorSystem,
    std::function<TCompileTrace*()> getTrace
) {
    return THolder<IGraphTransformer>(new TKqpColumnStatisticsRequester(config, typesCtx, tables, cluster, database, actorSystem, std::move(getTrace)));
}

} // end of NKikimr::NKqp
