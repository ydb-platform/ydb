#include "kqp_opt_impl.h"

#include <ydb/core/kqp/common/simple/user_request_context.h>
#include <ydb/core/kqp/common/kqp_yql.h>
#include <ydb/core/kqp/common/kqp_expr_helpers.h>
#include <ydb/core/kqp/gateway/kqp_gateway.h>
#include <ydb/core/kqp/opt/physical/kqp_opt_phy.h>
#include <ydb/core/protos/table_service_config.pb.h>
#include <ydb/library/yql/dq/opt/dq_opt.h>
#include <ydb/library/yql/dq/opt/dq_opt_build.h>
#include <ydb/library/yql/dq/type_ann/dq_type_ann.h>

#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/services/yql_out_transformers.h>
#include <yql/essentials/core/services/yql_transform_pipeline.h>
#include <yql/essentials/providers/common/provider/yql_provider.h>
#include <yql/essentials/providers/common/provider/yql_provider_names.h>

namespace NKikimr::NKqp::NOpt {

using namespace NYql;
using namespace NYql::NDq;
using namespace NYql::NNodes;

namespace {

using TStatus = IGraphTransformer::TStatus;

class TKqpSinkPrecomputeTransformer : public TSyncTransformerBase {
public:
    TKqpSinkPrecomputeTransformer(const TIntrusivePtr<TKqpOptimizeContext>& kqpCtx)
        : KqpCtx(kqpCtx)
    {
    }

    TStatus DoTransform(TExprNode::TPtr inputExpr, TExprNode::TPtr& outputExpr, TExprContext& ctx) final {
        outputExpr = inputExpr;

        if (KqpCtx->Config->GetEnableStreamWrite()) {
            return TStatus::Ok;
        }

        TNodeOnNodeOwnedMap marked;

        {
            const auto [precomputeStages, sinkStages, returningStages] = GatherPrecomputeAndSinkStages(outputExpr, *KqpCtx);

            if (KqpCtx->Config->GetEnableStreamWrite()) {
                TNodeOnNodeOwnedMap sinkAndReturningStages = sinkStages;
                sinkAndReturningStages.insert(returningStages.begin(), returningStages.end());
                const auto sameTableSinkStages = GatherSameTableSinkStages(sinkAndReturningStages);
                if (!sameTableSinkStages.empty()) {
                    ctx.AddError(TIssue(ctx.GetPosition(outputExpr->Pos()),
                        "Multiple stream writes to the same table in one query block are not supported"));
                    return TStatus::Error;
                }
            }

            auto markCommonStages = [&](const TNodeOnNodeOwnedMap& left, const TNodeOnNodeOwnedMap& right, bool markNonDeterministic) {
                for (const auto& [_, exprNode] : FindStagesUsedForBothStagesSets(left, right)) {
                    YDB_LOG_ENSURE(exprNode);
                    TExprBase node(exprNode);
                    const auto stage = node.Cast<TDqStage>();
                    if ((markNonDeterministic && HasNonDeterministicFunction(stage)) || !IsKqpPureInputs(stage.Inputs())) {
                        marked.emplace(node.Raw(), node.Ptr());
                    }
                }
            };

            {
                markCommonStages(precomputeStages, sinkStages, true);
                markCommonStages(returningStages, precomputeStages, true);
                markCommonStages(sinkStages, returningStages, true);
            }

            {
                auto resultStages = GatherResultStages(outputExpr, ctx);
                if (!resultStages) {
                    return TStatus::Error;
                }

                // Make resultStages contain only SELECT results without RETURNING
                TNodeSet returningResultStages;
                for (const auto& [resultStageRaw, resultStage] : *resultStages) {
                    bool dependsOnReturning = false;
                    TNodeSet visited;

                    VisitStagesBackwards(resultStage,
                        [&](const TDqStage& stage) mutable -> bool {
                            if (dependsOnReturning || !visited.emplace(stage.Raw()).second) {
                                return false;
                            }
                            if (returningStages.contains(stage.Raw())) {
                                dependsOnReturning = true;
                                return false;
                            }
                            return true;
                        },
                        [](const TDqStage&) {});

                    if (dependsOnReturning) {
                        returningResultStages.emplace(resultStageRaw);
                    }
                }

                for (const auto* resultStage : returningResultStages) {
                    resultStages->erase(resultStage);
                }

                markCommonStages(*resultStages, sinkStages, false);
                markCommonStages(*resultStages, returningStages, false);
            }
        }

        if (marked.empty()) {
            return TStatus::Ok;
        }

        // Find all stages that depend on marked stages
        {
            auto filter = [](const TExprNode::TPtr& exprNode) {
                return !exprNode->IsLambda();
            };

            TNodeSet visited;
            auto collector = [&](const TExprNode::TPtr& exprNode) {
                if (TDqStage::Match(exprNode.Get())) {
                    bool foundMarked = false;
                    VisitStagesBackwards(exprNode,
                        [&](const TDqStage& stage) mutable -> bool {
                            if (foundMarked) {
                                return false;
                            } else if (marked.contains(stage.Raw())) {
                                foundMarked = true;
                                return false;
                            } else if (!visited.insert(stage.Raw()).second) {
                                return false;
                            }

                            return true;
                        },
                        [&](const TDqStage& stage) mutable {
                            if (foundMarked) {
                                marked.emplace(stage.Raw(), stage.Ptr());
                            }
                        });
                }
                return true;
            };

            VisitExpr(outputExpr, filter, collector);
        }

        TNodeOnNodeOwnedMap replaces;
        // Add precompute before marked stages with sink
        for (const auto& [_, exprNode] : marked) {
            TExprBase node(exprNode);
            const auto stage = node.Cast<TDqStage>();

            if (stage.Outputs()) {
                const auto outputs = stage.Outputs().Cast();
                YDB_LOG_ENSURE(outputs.Size() == 1);
                for (const auto& output : outputs) {
                    if (auto maybeSink = output.Maybe<TDqSink>()) {
                        const auto sink = maybeSink.Cast();
                        if (const auto sinkSettings = sink.Settings().Maybe<TKqpTableSinkSettings>()) {
                            const auto executedAsSingleEffect = sinkSettings.Cast().Mode() == "fill_table"
                                || (KqpCtx->Tables->ExistingTable(KqpCtx->Cluster, sinkSettings.Cast().Table().Path()).Metadata->Kind == EKikimrTableKind::Olap);
                            if (!executedAsSingleEffect) {
                                YDB_LOG_ENSURE(stage.Inputs().Size() == 1);
                                YDB_LOG_ENSURE(stage.Inputs().Item(0).Maybe<TDqCnUnionAll>());
                                YDB_LOG_ENSURE(stage.Settings().Empty());

                                YDB_LOG_ENSURE(stage.Program().Args().Size() == 1);
                                YDB_LOG_ENSURE(stage.Program().Body().Maybe<TCoArgument>());
                                YDB_LOG_ENSURE(stage.Program().Body().Cast<TCoArgument>().Name() ==
                                    stage.Program().Args().Arg(0).Cast<TCoArgument>().Name());

                                replaces[node.Raw()] = BuildNewStageWithSink(ctx, node.Pos(), stage, sink, sinkSettings.Cast());
                            }
                        }
                    } else if (auto maybeTransform = output.Maybe<TDqTransform>()) {
                        const auto transform = maybeTransform.Cast();
                        if (const auto sinkSettings = transform.Settings().Maybe<TKqpTableSinkSettings>()) {
                            YDB_LOG_ENSURE(sinkSettings.Cast().Mode() != "fill_table");
                            YDB_LOG_ENSURE(KqpCtx->Tables->ExistingTable(KqpCtx->Cluster, sinkSettings.Cast().Table().Path()).Metadata->Kind == EKikimrTableKind::Datashard);
                            YDB_LOG_ENSURE(stage.Inputs().Size() == 1);
                            YDB_LOG_ENSURE(stage.Inputs().Item(0).Maybe<TDqCnUnionAll>());
                            YDB_LOG_ENSURE(stage.Settings().Empty());

                            YDB_LOG_ENSURE(stage.Program().Args().Size() == 1);
                            YDB_LOG_ENSURE(stage.Program().Body().Maybe<TCoArgument>());
                            YDB_LOG_ENSURE(stage.Program().Body().Cast<TCoArgument>().Name() ==
                                stage.Program().Args().Arg(0).Cast<TCoArgument>().Name());

                            replaces[node.Raw()] = BuildNewStageWithTransform(ctx, node.Pos(), stage, transform, sinkSettings.Cast());
                        }
                    }
                }
            }
        }

        outputExpr = ctx.ReplaceNodes(std::move(outputExpr), replaces);

        return TStatus(TStatus::Repeat, true);
    }

    void Rewind() final {
    }

private:
    TNodeOnNodeOwnedMap FindStagesUsedForBothStagesSets(
            const TNodeOnNodeOwnedMap& leftStages,
            const TNodeOnNodeOwnedMap& rightStages) {
        TNodeSet stagesUsedForLeft;
        for (const auto& leftStage : leftStages) {
            auto visit = [&stagesUsedForLeft](const TDqStage& stage) mutable -> bool {
                return stagesUsedForLeft.emplace(stage.Raw()).second;
            };
            auto postVisit = [](const TDqStage&) {};
            VisitStagesBackwards(leftStage.second, visit, postVisit);
        }

        TNodeOnNodeOwnedMap stagesUsedForLeftAndRight;
        TNodeSet stagesUsedForRight;
        for (const auto& rightStage : rightStages) {
            auto visit = [&stagesUsedForRight, &stagesUsedForLeft, &stagesUsedForLeftAndRight](
                            const TDqStage& stage) mutable -> bool {
                if (stagesUsedForLeft.contains(stage.Raw())) {
                    stagesUsedForLeftAndRight.emplace(stage.Raw(), stage.Ptr());
                }
                return stagesUsedForRight.emplace(stage.Raw()).second;
            };
            auto postVisit = [](const TDqStage&) {};
            VisitStagesBackwards(rightStage.second, visit, postVisit);
        }

        return stagesUsedForLeftAndRight;
    }

    TNodeOnNodeOwnedMap GatherSameTableSinkStages(const TNodeOnNodeOwnedMap& sinkStages) {
        THashMap<TString, TNodeOnNodeOwnedMap> sinksByTable;

        auto processSinkSettings = [&](const TKqpTableSinkSettings& sinkSettings, const TDqStage& stage) {
            if (sinkSettings.StreamWrite().Value() == "true") {
                TString tablePath(sinkSettings.Table().Path().Value());
                sinksByTable[tablePath].emplace(stage.Raw(), stage.Ptr());
            }
        };

        for (const auto& [_, stagePtr] : sinkStages) {
            TExprBase node(stagePtr);
            const auto stage = node.Cast<TDqStage>();

            if (const auto outputs = stage.Outputs()) {
                for (const auto& output : outputs.Cast()) {
                    if (auto maybeSink = output.Maybe<TDqSink>()) {
                        if (auto sinkSettings = maybeSink.Cast().Settings().Maybe<TKqpTableSinkSettings>()) {
                            processSinkSettings(sinkSettings.Cast(), stage);
                        }
                    } else if (auto maybeTransform = output.Maybe<TDqTransform>()) {
                        if (auto sinkSettings = maybeTransform.Cast().Settings().Maybe<TKqpTableSinkSettings>()) {
                            processSinkSettings(sinkSettings.Cast(), stage);
                        }
                    }
                }
            }
        }

        TNodeOnNodeOwnedMap sameTableSinkStages;
        for (const auto& [tablePath, stages] : sinksByTable) {
            if (stages.size() > 1) {
                for (const auto& [stageRaw, stagePtr] : stages) {
                    sameTableSinkStages.emplace(stageRaw, stagePtr);
                }
            }
        }
        return sameTableSinkStages;
    }

    std::tuple<TNodeOnNodeOwnedMap, TNodeOnNodeOwnedMap, TNodeOnNodeOwnedMap> GatherPrecomputeAndSinkStages(const TExprNode::TPtr& query, const TKqpOptimizeContext& kqpCtx) {
        TNodeOnNodeOwnedMap precomputeStages;
        TNodeOnNodeOwnedMap sinkStages;
        TNodeOnNodeOwnedMap returningStages;

        auto filter = [](const TExprNode::TPtr& exprNode) {
            return !exprNode->IsLambda();
        };

        auto gather = [&precomputeStages, &sinkStages, &returningStages, &kqpCtx](const TExprNode::TPtr& exprNode) {
            TExprBase node(exprNode);

            const auto maybeStage = node.Maybe<TDqStage>();

            if (!maybeStage.IsValid()) {
                return true;
            }

            const auto stage = maybeStage.Cast();

            for (const auto& input : stage.Inputs()) {
                if (auto maybePrecompute = input.Maybe<TDqPhyPrecompute>()) {
                    const auto precomputeStage = maybePrecompute.Cast().Connection().Output().Stage();
                    YDB_LOG_ENSURE(precomputeStage.Raw() != stage.Raw());
                    precomputeStages.emplace(precomputeStage.Raw(), precomputeStage.Ptr());
                } else if (auto maybeSource = input.Maybe<TDqSource>()) {
                    VisitExpr(maybeSource.Cast().Ptr(),
                        [&] (const TExprNode::TPtr& ptr) {
                            TExprBase node(ptr);
                            if (auto maybePrecompute = node.Maybe<TDqPhyPrecompute>()) {
                                const auto precomputeStage = maybePrecompute.Cast().Connection().Output().Stage();
                                YDB_LOG_ENSURE(precomputeStage.Raw() != stage.Raw());
                                precomputeStages.emplace(precomputeStage.Raw(), precomputeStage.Ptr());
                                return false;
                            }
                            return true;
                        });
                } else if (input.Maybe<TKqpTxResultBinding>()) {
                    // This transformer must be executed before building transactions
                    YQL_ENSURE(false, "Unexpected TKqpTxResultBinding");
                }
            }

            if (const auto outputs = stage.Outputs()) {
                ui64 sinkOrTransformOutputsCount = 0;
                for (const auto& output : outputs.Cast()) {
                    if (auto maybeSink = output.Maybe<TDqSink>()) {
                        const auto sink = maybeSink.Cast();
                        if (const auto sinkSettings = sink.Settings().Maybe<TKqpTableSinkSettings>()) {
                            sinkOrTransformOutputsCount++;
                            const auto executedAsSingleEffect = sinkSettings.Cast().Mode() == "fill_table"
                                || (kqpCtx.Tables->ExistingTable(kqpCtx.Cluster, sinkSettings.Cast().Table().Path()).Metadata->Kind == EKikimrTableKind::Olap);
                            if (!executedAsSingleEffect) {
                                sinkStages.emplace(stage.Raw(), stage.Ptr());
                            }
                        }
                    } else if (auto maybeTransform = output.Maybe<TDqTransform>()) {
                        const auto transform = maybeTransform.Cast();
                        if (transform.DataSink().Cast<TCoDataSink>().Category().Value() == FunctionProviderName) {
                            continue;
                        }
                        const auto sinkSettings = transform.Settings().Maybe<TKqpTableSinkSettings>();
                        YDB_LOG_ENSURE(sinkSettings);
                        sinkOrTransformOutputsCount++;
                        YDB_LOG_ENSURE(sinkSettings.Cast().Mode() != "fill_table");
                        YDB_LOG_ENSURE(kqpCtx.Tables->ExistingTable(kqpCtx.Cluster, sinkSettings.Cast().Table().Path()).Metadata->Kind == EKikimrTableKind::Datashard);
                        returningStages.emplace(stage.Raw(), stage.Ptr());
                    }
                }

                YDB_LOG_ENSURE(sinkOrTransformOutputsCount <= 1,
                    {"sinkOrTransformOutputsCount", sinkOrTransformOutputsCount});
            }

            return true;
        };

        VisitExpr(query, filter, gather);

        return {std::move(precomputeStages), std::move(sinkStages), std::move(returningStages)};
    }

    std::optional<TNodeOnNodeOwnedMap> GatherResultStages(
            const TExprNode::TPtr& inputExpr,
            TExprContext& ctx) {
        TNodeOnNodeOwnedMap resultStages;
        TKqlQuery query(inputExpr);
        for (const auto& result : query.Results()) {
            if (auto maybeUnionAll = result.Value().Maybe<TDqCnUnionAll>()) {
                auto resultConnection = maybeUnionAll.Cast();
                auto resultStage = resultConnection.Output().Stage().Cast<TDqStage>();
                resultStages.emplace(resultStage.Raw(), resultStage.Ptr());
            } else if (!result.Value().Maybe<TDqCnValue>()) {
                ctx.AddError(TIssue(ctx.GetPosition(result.Pos()), TStringBuilder()
                    << "Unexpected node in results: " << KqpExprToPrettyString(result.Value(), ctx)));
                return std::nullopt;
            }
        }
        return resultStages;
    }

    bool HasNonDeterministicFunction(const TDqStage& stage) {
        bool hasNonDeterministicFunction = false;
        VisitExpr(stage.Program().Ptr(), [&hasNonDeterministicFunction](const TExprNode::TPtr& exprNode) mutable {
            if (auto maybeCallable = TMaybeNode<TCallable>(exprNode)) {
                auto callable = maybeCallable.Cast();
                if (GetNonDeterministicFunctions().contains(callable.CallableName())) {
                    hasNonDeterministicFunction = true;
                }
            }
            return !hasNonDeterministicFunction;
        });
        return hasNonDeterministicFunction;
    }

    TExprNode::TPtr BuildModifiedSinkSettings(TExprContext& ctx, TPositionHandle pos, const TKqpTableSinkSettings& sinkSettings) {
        return Build<TKqpTableSinkSettings>(ctx, pos)
            .Table(sinkSettings.Table())
            .InconsistentWrite(sinkSettings.InconsistentWrite())
            .StreamWrite(ctx.NewAtom(pos, "false"))
            .Mode(sinkSettings.Mode())
            .Priority(sinkSettings.Priority())
            .IsBatch(sinkSettings.IsBatch())
            .IsIndexImplTable(sinkSettings.IsIndexImplTable())
            .DefaultColumns(sinkSettings.DefaultColumns())
            .ReturningColumns(sinkSettings.ReturningColumns())
            .Settings(sinkSettings.Settings())
            .Done()
            .Ptr();
    }

    std::pair<TDqPhyPrecompute, TCoArgument> BuildPrecomputeAndRowArg(
            TExprContext& ctx,
            TPositionHandle pos,
            const TDqStage& stage) {
        auto inputRows = Build<TDqPhyPrecompute>(ctx, pos)
            .Connection(stage.Inputs().Item(0).Ptr())
            .Done();

        auto rowArg = Build<TCoArgument>(ctx, pos)
            .Name("rowArg")
            .Done();

        return {inputRows, rowArg};
    }

    TExprNode::TPtr BuildNewStageWithSink(
            TExprContext& ctx,
            TPositionHandle pos,
            const TDqStage& stage,
            const TDqSink& sink,
            const TKqpTableSinkSettings& sinkSettings) {
        auto modifiedSinkSettingsPtr = BuildModifiedSinkSettings(ctx, pos, sinkSettings);
        auto modifiedSinkSettings = TKqpTableSinkSettings(modifiedSinkSettingsPtr);

        auto modifiedSink = Build<TDqSink>(ctx, pos)
            .DataSink(sink.DataSink())
            .Index(sink.Index())
            .Settings(modifiedSinkSettings)
            .Done();

        auto [inputRows, rowArg] = BuildPrecomputeAndRowArg(ctx, pos, stage);

        return Build<TDqStage>(ctx, pos)
            .Inputs()
                .Add(inputRows)
                .Build()
            .Program()
                .Args({rowArg})
                .Body<TCoToFlow>()
                    .Input(rowArg)
                    .Build()
                .Build()
            .Outputs<TDqStageOutputsList>()
                .Add(modifiedSink)
                .Build()
            .Settings().Build()
            .Done().Ptr();
    }

    TExprNode::TPtr BuildNewStageWithTransform(
            TExprContext& ctx,
            TPositionHandle pos,
            const TDqStage& stage,
            const TDqTransform& transform,
            const TKqpTableSinkSettings& sinkSettings) {
        auto modifiedSinkSettingsPtr = BuildModifiedSinkSettings(ctx, pos, sinkSettings);
        auto modifiedSinkSettings = TKqpTableSinkSettings(modifiedSinkSettingsPtr);

        auto modifiedTransform = Build<TDqTransform>(ctx, pos)
            .Index(transform.Index())
            .DataSink(transform.DataSink())
            .Type(transform.Type())
            .InputType(transform.InputType())
            .OutputType(transform.OutputType())
            .Settings(modifiedSinkSettings)
            .Done();

        auto [inputRows, rowArg] = BuildPrecomputeAndRowArg(ctx, pos, stage);

        return Build<TDqStage>(ctx, pos)
            .Inputs()
                .Add(inputRows)
                .Build()
            .Program()
                .Args({rowArg})
                .Body<TCoToFlow>()
                    .Input(rowArg)
                    .Build()
                .Build()
            .Outputs<TDqStageOutputsList>()
                .Add(modifiedTransform)
                .Build()
            .Settings().Build()
            .Done().Ptr();
    }

    void VisitStagesBackwards(
            const TExprNode::TPtr& exprNode,
            std::function<bool(const TDqStage&)> visitor,
            std::function<void(const TDqStage&)> postVisitor) {
        TExprBase node(exprNode);
        const auto maybeStage = node.Maybe<TDqStage>();
        YDB_LOG_ENSURE(maybeStage.IsValid());

        const auto stage = maybeStage.Cast();
        if (visitor(stage)) {
            for (const auto& input : stage.Inputs()) {
                if (auto maybeConnection = input.Maybe<TDqConnection>()) {
                    const auto inputStage = maybeConnection.Cast().Output().Stage();
                    VisitStagesBackwards(inputStage.Ptr(), visitor, postVisitor);
                }
            }

            postVisitor(stage);
        }
    }

private:
    TIntrusivePtr<TKqpOptimizeContext> KqpCtx;
};

} // anonymous namespace

TAutoPtr<IGraphTransformer> CreateKqpSinkPrecomputeTransformer(const TIntrusivePtr<TKqpOptimizeContext>& kqpCtx)
{
    return new TKqpSinkPrecomputeTransformer(kqpCtx);
}

} // namespace NKikimr::NKqp::NOpt
