#include "kqp_opt_peephole.h"
#include "kqp_opt_peephole_rules.h"

#include <ydb/core/kqp/common/kqp_yql.h>
#include <ydb/core/kqp/common/kqp_expr_helpers.h>
#include <ydb/core/kqp/common/simple/user_request_context.h>
#include <ydb/core/kqp/gateway/kqp_gateway.h>
#include <ydb/core/kqp/host/kqp_transform.h>
#include <ydb/core/kqp/opt/kqp_opt_impl.h>
#include <ydb/core/protos/table_service_config.pb.h>
#include <ydb/library/naming_conventions/naming_conventions.h>

#include <yql/essentials/core/peephole_opt/yql_opt_block_rewriter.h>
#include <yql/essentials/core/peephole_opt/yql_opt_peephole_physical.h>
#include <yql/essentials/core/yql_expr_constraint.h>
#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_expr_type_annotation.h>
#include <yql/essentials/core/yql_join.h>
#include <yql/essentials/core/yql_opt_utils.h>
#include <ydb/library/yql/dq/opt/dq_opt_peephole.h>
#include <ydb/library/yql/dq/type_ann/dq_type_ann.h>
#include <yql/essentials/core/services/yql_transform_pipeline.h>
#include <yql/essentials/providers/common/transform/yql_optimize.h>

#include <library/cpp/yson/node/node_io.h>

#include <util/generic/size_literals.h>
#include <util/string/cast.h>

namespace NKikimr::NKqp::NOpt {

namespace {

using namespace NYql;
using namespace NYql::NDq;
using namespace NYql::NNodes;

using TStatus = IGraphTransformer::TStatus;

TStatus ReplaceNonDetFunctionsWithParams(TExprNode::TPtr& input, TExprContext& ctx,
    THashMap<TString, TKqpParamBinding>* paramBindings)
{
    TOptimizeExprSettings settings(nullptr);
    settings.VisitChanges = true;

    TExprNode::TPtr output;
    auto status = OptimizeExpr(input, output, [paramBindings](const TExprNode::TPtr& node, TExprContext& ctx) -> TExprNode::TPtr {
        if (auto maybeCallable = TMaybeNode<TCallable>(node)) {
            auto callable = maybeCallable.Cast();
            if (IsQueryBoundNonDeterministic(callable.Ref())) {
                const auto paramName = TStringBuilder() << ParamNamePrefix
                    << NNaming::CamelToSnakeCase(TString(callable.CallableName()));

                auto param = Build<TCoParameter>(ctx, node->Pos())
                    .Name().Build(paramName)
                    .Type(ExpandType(node->Pos(), *node->GetTypeAnn(), ctx))
                    .Done();

                if (paramBindings && !paramBindings->contains(paramName)) {
                    auto binding = Build<TKqpTxInternalBinding>(ctx, node->Pos())
                        .Type(ExpandType(node->Pos(), *node->GetTypeAnn(), ctx))
                        .Kind().Build(callable.CallableName())
                        .Done();

                    auto paramBinding = Build<TKqpParamBinding>(ctx, param.Pos())
                        .Name().Build(paramName)
                        .Binding(binding)
                        .Done();

                    paramBindings->insert({paramName, std::move(paramBinding)});
                }
                return param.Ptr();
            }
        }

        return node;
    }, ctx, settings);

    if (output) {
        input = output;
    }

    return status;
}

class TKqpPeepholeTransformer : public TOptimizeTransformerBase {
public:
    TKqpPeepholeTransformer(TTypeAnnotationContext& typesCtx, TSet<TString> disabledOpts)
        : TOptimizeTransformerBase(&typesCtx, NYql::NLog::EComponent::ProviderKqp, disabledOpts)
    {
#define HNDL(name) "KqpPeephole-"#name, Hndl(&TKqpPeepholeTransformer::name)
        AddHandler(0, &TDqReplicate::Match, HNDL(RewriteReplicate));
        AddHandler(0, &TDqPhyGraceJoin::Match, HNDL(RewriteMapJoinWithGraceCore));
        AddHandler(0, &TDqPhyMapJoin::Match, HNDL(RewriteMapJoinWithMapCore));
        AddHandler(0, &TDqPhyCrossJoin::Match, HNDL(RewriteCrossJoin));
        AddHandler(0, &TDqPhyJoinDict::Match, HNDL(RewriteDictJoin));
        AddHandler(0, &TDqJoin::Match, HNDL(RewritePureJoin));
        AddHandler(0, &TDqPhyHashJoin::Match, HNDL(ChooseHashJoin));
        AddHandler(0, &TDqPhyBlockHashJoin::Match, HNDL(RewriteBlockHashJoin));
        AddHandler(0, &TDqPhyScalarHashJoin::Match, HNDL(RewriteScalarHashJoin));
        AddHandler(0, TOptimizeTransformerBase::Any(), HNDL(BuildWideReadTable));
        AddHandler(0, &TDqPhyLength::Match, HNDL(RewriteLength));
        AddHandler(0, &TKqpWriteConstraint::Match, HNDL(RewriteKqpWriteConstraint));
        AddHandler(0, &TCoWideMap::Match, HNDL(EliminateWideMapForLargeOlapTable));
#undef HNDL
    }

protected:
    TMaybeNode<TExprBase> RewriteReplicate(TExprBase node, TExprContext& ctx) {
        TExprBase output = DqPeepholeRewriteReplicate(node, ctx);
        DumpAppliedRule("RewriteReplicate", node.Ptr(), output.Ptr(), ctx);
        return output;
    }

    TMaybeNode<TExprBase> RewriteMapJoinWithGraceCore(TExprBase node, TExprContext& ctx) {
        TExprBase output = DqPeepholeRewriteMapJoinWithGraceCore(node, ctx);
        DumpAppliedRule("RewriteMapJoinWithGraceCore", node.Ptr(), output.Ptr(), ctx);
        return output;
    }

    TMaybeNode<TExprBase> RewriteMapJoinWithMapCore(TExprBase node, TExprContext& ctx) {
        TExprBase output = DqPeepholeRewriteMapJoinWithMapCore(node, ctx);
        DumpAppliedRule("RewriteMapJoinWithMapCore", node.Ptr(), output.Ptr(), ctx);
        return output;
    }

    TMaybeNode<TExprBase> RewriteCrossJoin(TExprBase node, TExprContext& ctx) {
        TExprBase output = DqPeepholeRewriteCrossJoin(node, ctx);
        DumpAppliedRule("RewriteCrossJoin", node.Ptr(), output.Ptr(), ctx);
        return output;
    }

    TMaybeNode<TExprBase> RewriteDictJoin(TExprBase node, TExprContext& ctx) {
        TExprBase output = DqPeepholeRewriteJoinDict(node, ctx, *GetTypes());
        DumpAppliedRule("RewriteDictJoin", node.Ptr(), output.Ptr(), ctx);
        return output;
    }

    TMaybeNode<TExprBase> RewritePureJoin(TExprBase node, TExprContext& ctx) {
        TExprBase output = DqPeepholeRewritePureJoin(node, ctx);
        DumpAppliedRule("RewritePureJoin", node.Ptr(), output.Ptr(), ctx);
        return output;
    }

    TMaybeNode<TExprBase> EliminateWideMapForLargeOlapTable(TExprBase node, TExprContext& ctx) {
        TExprBase output = KqpEliminateWideMapForLargeOlapTable(node, ctx, *GetTypes());
        DumpAppliedRule("EliminateWideMapForLargeOlapTable", node.Ptr(), output.Ptr(), ctx);
        return output;
    }

    TMaybeNode<TExprBase> BuildWideReadTable(TExprBase node, TExprContext& ctx) {
        TExprBase output = KqpBuildWideReadTable(node, ctx, *GetTypes());
        DumpAppliedRule("BuildWideReadTable", node.Ptr(), output.Ptr(), ctx);
        return output;
    }

    TMaybeNode<TExprBase> RewriteLength(TExprBase node, TExprContext& ctx) {
        TExprBase output = DqPeepholeRewriteLength(node, ctx, *GetTypes());
        DumpAppliedRule("RewriteLength", node.Ptr(), output.Ptr(), ctx);
        return output;
    }

    TMaybeNode<TExprBase> ChooseHashJoin(TExprBase node, TExprContext& ctx) {
        TExprBase output = DqPeepholeChooseHashJoin(node, ctx);
        DumpAppliedRule("ChooseHashJoin", node.Ptr(), output.Ptr(), ctx);
        return output;
    }

    TMaybeNode<TExprBase> RewriteBlockHashJoin(TExprBase node, TExprContext& ctx) {
        TExprBase output = DqPeepholeRewriteBlockHashJoin(node, ctx);
        DumpAppliedRule("RewriteBlockHashJoin", node.Ptr(), output.Ptr(), ctx);
        return output;
    }

    TMaybeNode<TExprBase> RewriteScalarHashJoin(TExprBase node, TExprContext& ctx) {
        TExprBase output = DqPeepholeRewriteScalarHashJoin(node, ctx);
        DumpAppliedRule("RewriteScalarHashJoin", node.Ptr(), output.Ptr(), ctx);
        return output;
    }

    TMaybeNode<TExprBase> RewriteKqpWriteConstraint(TExprBase node, TExprContext& ctx) {
        TExprBase output = KqpRewriteWriteConstraint(node, ctx);
        DumpAppliedRule("RewriteKqpWriteConstraint", node.Ptr(), output.Ptr(), ctx);
        return output;
    }
};

struct TKqpPeepholePipelineConfigurator : IPipelineConfigurator {
    TKqpPeepholePipelineConfigurator(
        TKikimrConfiguration::TPtr config,
        TSet<TString> disabledOpts
    )
        : Config(config)
        , DisabledOpts(disabledOpts)
    {}

    void AfterCreate(TTransformationPipeline*) const override {
    }

    void AfterTypeAnnotation(TTransformationPipeline*) const override {
    }

    void AfterOptimize(TTransformationPipeline* pipeline) const override {
        pipeline->Add(new TKqpPeepholeTransformer(*pipeline->GetTypeAnnotationContext(), DisabledOpts), "KqpPeephole");
    }

private:
    TKikimrConfiguration::TPtr Config;
    TSet<TString> DisabledOpts;
};

class TKqpPeepholeNewOperatorTransformer : public TOptimizeTransformerBase {
public:
    TKqpPeepholeNewOperatorTransformer(TTypeAnnotationContext& ctx, TKikimrConfiguration::TPtr config)
        : TOptimizeTransformerBase(&ctx, NYql::NLog::EComponent::ProviderKqp, {})
        , DqHashOperatorsUseBlocks(config->GetDqHashOperatorsUseBlocks())
        , DqHashCombineExportTypeInfo(config->GetDqHashCombineExportTypeInfo())
    {
#define HNDL(name) "KqpPeepholeNewOperator-"#name, Hndl(&TKqpPeepholeNewOperatorTransformer::name)
        if (config->GetUseDqHashCombine()) {
            AddHandler(0, &TCoWideCombiner::Match, HNDL(RewriteWideCombinerToDqHashCombiner));
        }
        if (config->GetUseDqHashAggregate()) {
            AddHandler(0, &TCoWideCombiner::Match, HNDL(RewriteWideCombinerToDqHashAggregator));
        }
#undef HNDL
    }

    TMaybeNode<TExprBase> RewriteWideCombinerToDqHashCombiner(TExprBase node, TExprContext& ctx) {
        TExprBase output = DqPeepholeRewriteWideCombinerToDqHashCombiner(node, ctx, DqHashOperatorsUseBlocks, DqHashCombineExportTypeInfo);
        DumpAppliedRule(__func__, node.Ptr(), output.Ptr(), ctx);
        return output;
    }

    TMaybeNode<TExprBase> RewriteWideCombinerToDqHashAggregator(TExprBase node, TExprContext& ctx) {
        TExprBase output = DqPeepholeRewriteWideCombinerToDqHashAggregator(node, ctx, DqHashOperatorsUseBlocks, DqHashCombineExportTypeInfo);
        DumpAppliedRule(__func__, node.Ptr(), output.Ptr(), ctx);
        return output;
    }

private:
    bool DqHashOperatorsUseBlocks;
    bool DqHashCombineExportTypeInfo;
};

class TKqpPeepholeBlockPackUnpackTransformer : public TOptimizeTransformerBase {
public:
    TKqpPeepholeBlockPackUnpackTransformer(TTypeAnnotationContext& ctx)
        : TOptimizeTransformerBase(&ctx, NYql::NLog::EComponent::ProviderKqp, {})
    {
#define HNDL(name) "KqpPeepholeBlockPackUnpack-"#name, Hndl(&TKqpPeepholeBlockPackUnpackTransformer::name)
        AddHandler(0, &TCoWideMap::Match, HNDL(EliminateWideMapPackUnpack));
        AddHandler(0, &TDqBlockHashJoinCore::Match, HNDL(RewriteBlockHashJoinFilters));
#undef HNDL
    }

private:
    TMaybeNode<TExprBase> EliminateWideMapPackUnpack(TExprBase node, TExprContext& ctx) {
        TExprBase output = KqpEliminateWideMapPackUnpack(node, ctx, *GetTypes());
        DumpAppliedRule(__func__, node.Ptr(), output.Ptr(), ctx);
        return output;
    }

    TMaybeNode<TExprBase> RewriteBlockHashJoinFilters(TExprBase node, TExprContext& ctx) {
        const auto join = node.Cast<TDqBlockHashJoinCore>();
        const auto childrenSize = join.Ref().ChildrenSize();
        if (childrenSize <= TDqBlockHashJoinCore::idx_LeftFilter) {
            return node;
        }

        auto extractItemTypes = [](const TExprNode& input) -> TTypeAnnotationNode::TListType {
            const auto* multi = input.GetTypeAnn()->Cast<TStreamExprType>()->GetItemType()->Cast<TMultiExprType>();
            const auto& raw = multi->GetItems();
            TTypeAnnotationNode::TListType items;
            if (raw.empty()) {
                return items;
            }
            items.reserve(raw.size() - 1);
            for (size_t i = 0; i + 1 < raw.size(); ++i) {
                items.push_back(raw[i]->Cast<TBlockExprType>()->GetItemType());
            }
            return items;
        };

        auto makeNullable = [&](TTypeAnnotationNode::TListType& cols) {
            for (auto& col : cols) {
                if (!col->IsOptionalOrNull()) {
                    col = ctx.MakeType<TOptionalExprType>(col);
                }
            }
        };

        auto leftItemTypes = extractItemTypes(join.LeftInput().Ref());
        auto rightItemTypes = extractItemTypes(join.RightInput().Ref());
        const auto joinType = join.JoinKind().Value();
        if (joinType == "Full") {
            makeNullable(leftItemTypes);
        }
        if (joinType == "Left" || joinType == "Full") {
            makeNullable(rightItemTypes);
        }

        auto commonItemTypes = leftItemTypes;
        commonItemTypes.insert(commonItemTypes.end(), rightItemTypes.begin(), rightItemTypes.end());

        struct TFilterSlot {
            ui32 Index;
            const TTypeAnnotationNode::TListType* ArgTypes;
        };
        const std::array<TFilterSlot, 3> slots = {{
            {TDqBlockHashJoinCore::idx_LeftFilter, &leftItemTypes},
            {TDqBlockHashJoinCore::idx_RightFilter, &rightItemTypes},
            {TDqBlockHashJoinCore::idx_CommonFilter, &commonItemTypes},
        }};

        bool hasScalarFilter = false;
        TExprNode::TListType newChildren = join.Ref().ChildrenList();

        for (const auto& slot : slots) {
            if (childrenSize <= slot.Index) {
                continue;
            }
            const auto filter = join.Ref().ChildPtr(slot.Index);
            if (!filter->IsLambda() || TCoLambda(filter).Body().Maybe<TCoVoid>()) {
                continue;
            }
            if (filter->Head().ChildrenSize() == slot.ArgTypes->size() + 1) {
                continue;
            }
            if (slot.ArgTypes->empty() || filter->Head().ChildrenSize() != slot.ArgTypes->size()) {
                return node;
            }
            hasScalarFilter = true;

            ui32 newNodes = 0;
            TNodeMap<size_t> rewritePositions;
            TExprNode::TPtr blockLambda;
            TExprNode::TPtr restLambda;
            if (!CollectBlockRewrites(ctx, *GetTypes(), *slot.ArgTypes, false, filter,
                    newNodes, rewritePositions, blockLambda, restLambda))
            {
                return node;
            }
            const auto it = rewritePositions.find(filter->Child(1));
            if (it == rewritePositions.end()) {
                return node;
            }
            newChildren[slot.Index] = ctx.NewLambda(filter->Pos(), blockLambda->HeadPtr(), blockLambda->ChildPtr(1 + it->second));
        }

        if (!hasScalarFilter) {
            return node;
        }

        auto output = ctx.ChangeChildren(join.Ref(), std::move(newChildren));
        DumpAppliedRule(__func__, node.Ptr(), output, ctx);
        return TExprBase(output);
    }
};

class TKqpPeepholeFinalTransformer : public TOptimizeTransformerBase {
public:
    TKqpPeepholeFinalTransformer(TTypeAnnotationContext& ctx, TKikimrConfiguration::TPtr config)
        : TOptimizeTransformerBase(&ctx, NYql::NLog::EComponent::ProviderKqp, {}), Config(config)
    {
#define HNDL(name) "KqpPeepholeFinal-"#name, Hndl(&TKqpPeepholeFinalTransformer::name)
        AddHandler(0, &TCoWideCombiner::Match, HNDL(SetCombinerMemoryLimit));
#undef HNDL
    }
private:
    TMaybeNode<TExprBase> SetCombinerMemoryLimit(TExprBase node, TExprContext& ctx) {
        if (const auto limit = node.Ref().Child(TCoWideCombiner::idx_MemLimit); limit->IsAtom("0")) {
            if (const auto limitSetting = Config->_KqpYqlCombinerMemoryLimit.Get(); limitSetting && *limitSetting) {
                return ctx.ChangeChild(node.Ref(), TCoWideCombiner::idx_MemLimit, ctx.RenameNode(*limit, ToString(-i64(*limitSetting))));
            }
        }
        return node;
    }

    const TKikimrConfiguration::TPtr Config;
};

struct TKqpPeepholePipelineFinalConfigurator : IPipelineConfigurator {
    TKqpPeepholePipelineFinalConfigurator(TKikimrConfiguration::TPtr config, const bool withFinalStageRules)
        : Config(config)
        , WithFinalStageRules(withFinalStageRules)
    {}

    void AfterCreate(TTransformationPipeline*) const override {}

    void AfterTypeAnnotation(TTransformationPipeline* pipeline) const override {
        pipeline->Add(new TKqpPeepholeFinalTransformer(*pipeline->GetTypeAnnotationContext(), Config), "KqpPeepholeFinal");
    }

    void AfterOptimize(TTransformationPipeline* pipeline) const override {
        if (WithFinalStageRules) {
            pipeline->Add(new TKqpPeepholeNewOperatorTransformer(*pipeline->GetTypeAnnotationContext(), Config), "KqpPeepholeNewOperator");
        }
        pipeline->Add(new TKqpPeepholeBlockPackUnpackTransformer(*pipeline->GetTypeAnnotationContext()), "KqpPeepholeBlockPackUnpack");
    }

private:
    const TKikimrConfiguration::TPtr Config;
    const bool WithFinalStageRules;
};

// Sort stages in topological order by their inputs, so that we optimize the ones without inputs first.
TVector<TDqPhyStage> TopSortStages(const TDqPhyStageList& stages) {
    TVector<TDqPhyStage> topSortedStages;
    topSortedStages.reserve(stages.Size());
    std::function<void(const TDqPhyStage&)> topSort;
    THashSet<ui64 /*uniqueId*/> visitedStages;

    // Assume there is no cycles.
    topSort = [&](const TDqPhyStage& stage) {
        if (visitedStages.contains(stage.Ref().UniqueId())) {
            return;
        }

        for (const auto& input : stage.Inputs()) {
            if (auto connection = input.Maybe<TDqConnection>()) {
                // NOTE: somehow `Output()` is actually an input.
                if (auto phyStage = connection.Cast().Output().Stage().Maybe<TDqPhyStage>()) {
                    topSort(phyStage.Cast());
                }
            }
        }

        visitedStages.insert(stage.Ref().UniqueId());
        topSortedStages.push_back(stage);
    };

    for (const auto& stage : stages) {
        topSort(stage);
    }

    return topSortedStages;
}

// TODO: copy-paste from https://github.com/ydb-platform/ydb/blob/122f053354c5df4fc559bf06fe0302f92d813032/ydb/library/yql/dq/opt/dq_opt_build.cpp#L444
bool IsCompatibleWithBlocks(TPositionHandle pos, const TStructExprType& type, TExprContext& ctx, TTypeAnnotationContext& typesCtx) {
    TVector<const TTypeAnnotationNode*> types;
    for (auto& item : type.GetItems()) {
        types.emplace_back(item->GetItemType());
    }

    auto resolveStatus = typesCtx.ArrowResolver->AreTypesSupported(ctx.GetPosition(pos), types, ctx);
    YQL_ENSURE(resolveStatus != IArrowResolver::ERROR);
    return resolveStatus == IArrowResolver::OK;
}

// TODO: composite copy-paste from https://github.com/ydb-platform/ydb/blob/122f053354c5df4fc559bf06fe0302f92d813032/ydb/library/yql/dq/opt/dq_opt_build.cpp#L388
bool CanPropagateWideBlockThroughChannel(
    const TDqOutput& output,
    const THashMap<ui64, TKqpProgram>& programs,
    TExprContext& ctx,
    TTypeAnnotationContext& typesCtx)
{
    const auto& program = programs.at(output.Stage().Ref().UniqueId());

    ui32 index = FromString<ui32>(output.Index().Value());
    if (index != 0) {
        // stage has multiple outputs
        return false;
    }

    auto stageSettings = TDqStageSettings::Parse(output.Stage());

    if (!stageSettings.WideChannels) {
        return false;
    }

    YQL_ENSURE(stageSettings.OutputNarrowType);

    if (!IsCompatibleWithBlocks(program.Pos(), *stageSettings.OutputNarrowType, ctx, typesCtx)) {
        return false;
    }

    // Ensure that stage has blocks on top level (i.e. (WideFromBlocks(...))).
    if (!program.Lambda().Body().Maybe<TCoWideFromBlocks>()) {
        return false;
    }

    auto typeAnnotation = program.Lambda().Ref().GetTypeAnn();

    YQL_ENSURE(typeAnnotation, "Program for stage " << output.Stage().Ref().UniqueId() << " doesn't have type annotation");

    if (IsWideBlockType(*typeAnnotation->Cast<TStreamExprType>()->GetItemType())) {
        // output is already wide block
        return false;
    }

    return true;
}

TMaybeNode<TKqpPhysicalTx> PeepholeOptimize(const TKqpPhysicalTx& tx, TExprContext& ctx,
    TTypeAnnotationContext& typesCtx, THashSet<ui64>& optimizedStages,
    TKikimrConfiguration::TPtr config, bool withFinalStageRules, TSet<TString> disabledOpts)
{
    THashMap<ui64 /*stage uid*/, TKqpProgram> programs;
    THashMap<TString, TKqpParamBinding> nonDetParamBindings;
    const bool constraintsEnabled = config->_KqpYqlConstraintsTransformerEnabled.Get().GetOrElse(false);

    const auto topSortedStages = TopSortStages(tx.Stages());
    for (const auto& stage : topSortedStages) {
        YQL_ENSURE(!optimizedStages.contains(stage.Ref().UniqueId()));

        TCoLambda lambda = stage.Program();
        TVector<TCoArgument> newArgs;
        TNodeOnNodeOwnedMap argsMap;
        newArgs.reserve(stage.Inputs().Size());

        // Propagate "WideFromBlock" through connections.
        // TODO(ilezhankin): this peephole optimization should be implemented instead as
        //       the original whole-graph transformer |CreateDqBuildWideBlockChannelsTransformer|.
        if (config->GetBlockChannelsMode() == NKikimrConfig::TTableServiceConfig_EBlockChannelsMode_BLOCK_CHANNELS_AUTO) {
            YQL_ENSURE(stage.Inputs().Size() == stage.Program().Args().Size());

            // Workaround to mitigate https://github.com/ydb-platform/ydb/issues/20440
            //      do not mix scalar and block HashShuffle HashV1 connections,
            //      if we find any scalar connection then don't propagate blocks through other connections.
            ui32 scalarHashShuffleCount = 0;
            for (size_t i = 0; i < stage.Inputs().Size(); ++i) {
                auto connection = stage.Inputs().Item(i).Maybe<TDqCnHashShuffle>();
                if (connection) {
                    auto hashFuncType = config->GetDqDefaultHashShuffleFuncType();
                    if (connection.Cast().HashFunc().IsValid()) {
                        hashFuncType = FromString<NDq::EHashShuffleFuncType>(connection.Cast().HashFunc().Cast().StringValue());
                    }
                    scalarHashShuffleCount += (hashFuncType == NDq::EHashShuffleFuncType::HashV1);
                }
            }

            for (size_t i = 0; i < stage.Inputs().Size(); ++i) {
                auto oldArg = stage.Program().Args().Arg(i);
                auto newArg = TCoArgument(ctx.NewArgument(oldArg.Pos(), oldArg.Name()));
                newArg.MutableRef().SetTypeAnn(oldArg.Ref().GetTypeAnn());

                if (constraintsEnabled) {
                    newArg.MutableRef().SetConstraints(oldArg.Ref().GetConstraintSet());
                }

                newArgs.emplace_back(newArg);

                if (auto connection = stage.Inputs().Item(i).Maybe<TDqConnection>(); scalarHashShuffleCount <= 1 && connection &&
                    CanPropagateWideBlockThroughChannel(connection.Cast().Output(), programs, ctx, typesCtx))
                {
                    TExprNode::TPtr newArgNode = ctx.Builder(oldArg.Pos())
                        .Callable("WideFromBlocks")
                            .Add(0, newArg.Ptr())
                        .Seal()
                        .Build();

                    argsMap.emplace(oldArg.Raw(), newArgNode);

                    auto stageUid = connection.Cast().Output().Stage().Ref().UniqueId();

                    const auto& inputProgram = programs.at(stageUid);
                    const auto& body = inputProgram.Lambda().Body();
                    // Update input program with (WideFromBlocks($1)) -> ($1).
                    if (body.Maybe<TCoWideFromBlocks>()) {
                        auto newBody = body.Cast<TCoWideFromBlocks>().Input();
                        auto newInputProgram = Build<TKqpProgram>(ctx, inputProgram.Pos())
                            .Lambda()
                                .Args(inputProgram.Lambda().Args())
                                .Body(newBody)
                            .Build()
                            .ArgsType(inputProgram.ArgsType())
                            .ArgsConstraints(inputProgram.ArgsConstraints())
                            .Done();

                        // Run the peephole optimization on new program again to update type annotations.
                        // TODO(ilezhankin): refactor to run only the update of type annotations - not the whole optimization.
                        TExprNode::TPtr newInputProgramNode;

                        auto status = PeepHoleOptimize(newInputProgram, newInputProgramNode, ctx, typesCtx, config,
                            true, withFinalStageRules, disabledOpts);
                        if (status != TStatus::Ok) {
                            ctx.AddError(TIssue(ctx.GetPosition(stage.Pos()), "Peephole optimization failed for KQP transaction"));
                            return {};
                        }

                        programs.at(stageUid) = TKqpProgram(newInputProgramNode);
                    }

                    // Update the type annotation for an argument with return value of the input program.
                    newArg.MutableRef().SetTypeAnn(programs.at(stageUid).Lambda().Body().Ref().GetTypeAnn());

                    if (constraintsEnabled) {
                        newArg.MutableRef().SetConstraints(programs.at(stageUid).Lambda().Body().Ref().GetConstraintSet());
                    }
                } else {
                    argsMap.emplace(oldArg.Raw(), newArg.Ptr());
                }
            }
        } else {
            for (size_t i = 0; i < stage.Inputs().Size(); ++i) {
                auto oldArg = stage.Program().Args().Arg(i);
                auto newArg = TCoArgument(ctx.NewArgument(oldArg.Pos(), oldArg.Name()));
                YQL_ENSURE(argsMap.emplace(oldArg.Raw(), newArg.Ptr()).second);
                newArg.MutableRef().SetTypeAnn(oldArg.Ref().GetTypeAnn());

                if (constraintsEnabled) {
                    newArg.MutableRef().SetConstraints(oldArg.Ref().GetConstraintSet());
                }

                newArgs.emplace_back(newArg);
            }
        }

        // Rebuild lambda with new arguments.
        lambda = Build<TCoLambda>(ctx, lambda.Pos())
            .Args(newArgs)
            .Body(ctx.ReplaceNodes(stage.Program().Body().Ptr(), argsMap))
            .Done();

        TVector<const TTypeAnnotationNode*> argTypes;
        argTypes.reserve(newArgs.size());
        for (const auto& arg : newArgs) {
            YQL_ENSURE(arg.Ref().GetTypeAnn());
            argTypes.push_back(arg.Ref().GetTypeAnn());
        }

        TMaybeNode<TCoAtomList> argsConstraints;

        if (constraintsEnabled) {
            TExprNode::TListType argConstraints;
            argConstraints.reserve(newArgs.size());
            for (const auto& arg : newArgs) {
                argConstraints.push_back(ctx.NewAtom(
                    stage.Pos(),
                    NYT::NodeToYsonString(arg.Ref().GetConstraintSet().ToYson(), NYson::EYsonFormat::Text),
                    TNodeFlags::MultilineContent
                ));
            }

            argsConstraints = TCoAtomList(ctx.NewList(stage.Pos(), std::move(argConstraints)));
        }

        // TODO: get rid of TKqpProgram-callable (YQL-10078)
        auto program = Build<TKqpProgram>(ctx, stage.Pos())
            .Lambda(lambda)
            .ArgsType(ExpandType(stage.Pos(), *ctx.MakeType<TTupleExprType>(argTypes), ctx))
            .ArgsConstraints(argsConstraints)
            .Done();

        TExprNode::TPtr newProgram;
        auto status = PeepHoleOptimize(program, newProgram, ctx, typesCtx, config,
            true, withFinalStageRules, disabledOpts);
        if (status != TStatus::Ok) {
            ctx.AddError(TIssue(ctx.GetPosition(stage.Pos()), "Peephole optimization failed for KQP transaction"));
            return {};
        }

        {
            status = ReplaceNonDetFunctionsWithParams(newProgram, ctx, &nonDetParamBindings);

            if (status != TStatus::Ok) {
                ctx.AddError(TIssue(ctx.GetPosition(stage.Pos()),
                    "Failed to replace non deterministic functions with params for KQP transaction"));
                return {};
            }
        }

        optimizedStages.emplace(stage.Ref().UniqueId());
        YQL_ENSURE(programs.emplace(stage.Ref().UniqueId(), TKqpProgram(newProgram)).second);
    }

    TVector<TKqpParamBinding> bindings(tx.ParamBindings().begin(), tx.ParamBindings().end());

    for (const auto& [_, binding] : nonDetParamBindings) {
        bindings.emplace_back(std::move(binding));
    }

    TVector<TDqPhyStage> newStages;
    TNodeOnNodeOwnedMap stagesMap;

    // Rebuild stages only after all new programs are ready.
    for (const auto& stage : topSortedStages) {
        auto newStage = Build<TDqPhyStage>(ctx, stage.Pos())
            .InitFrom(stage)
            .Inputs(ctx.ReplaceNodes(stage.Inputs().Ptr(), stagesMap))
            .Program(ctx.DeepCopyLambda(programs.at(stage.Ref().UniqueId()).Lambda().Ref()))
            .Done();

        newStages.emplace_back(newStage);
        stagesMap.emplace(stage.Raw(), newStage.Ptr());
    }

    return Build<TKqpPhysicalTx>(ctx, tx.Pos())
        .Stages()
            .Add(newStages)
            .Build()
        .Results(ctx.ReplaceNodes(tx.Results().Ptr(), stagesMap))
        .ParamBindings().Add(bindings).Build()
        .Settings(tx.Settings())
        .Done();
}

class TKqpTxPeepholeTransformer : public TSyncTransformerBase {
public:
    TKqpTxPeepholeTransformer(
        TTypeAnnotationContext& typesCtx,
        TKikimrConfiguration::TPtr config,
        bool withFinalStageRules,
        TSet<TString> disabledOpts
    )
        : TypesCtx(typesCtx)
        , Config(config)
        , WithFinalStageRules(withFinalStageRules)
        , DisabledOpts(disabledOpts)
    {}

    TStatus DoTransform(TExprNode::TPtr inputExpr, TExprNode::TPtr& outputExpr, TExprContext& ctx) final {
        if (Optimized) {
            YQL_CLOG(DEBUG, ProviderKqp) << ">>> TKqpTxPeepholeTransformer[skip]: " << KqpExprToPrettyString(*inputExpr, ctx);
            outputExpr = inputExpr;
            return TStatus::Ok;
        }

        YQL_CLOG(DEBUG, ProviderKqp) << ">>> TKqpTxPeepholeTransformer: " << KqpExprToPrettyString(*inputExpr, ctx);

        TExprBase input(inputExpr);
        YQL_ENSURE(input.Maybe<TKqpPhysicalTx>());

        auto tx = input.Cast<TKqpPhysicalTx>();

        THashSet<ui64> optimizedStages;
        auto optimizedTx = PeepholeOptimize(tx, ctx, TypesCtx, optimizedStages, Config, WithFinalStageRules, DisabledOpts);

        if (!optimizedTx) {
            return TStatus::Error;
        }

        outputExpr = optimizedTx.Cast().Ptr();
        Optimized = true;

        return TStatus(TStatus::Repeat, true);
    }

    void Rewind() final {
        Optimized = false;
    }

private:
    TTypeAnnotationContext& TypesCtx;
    TKikimrConfiguration::TPtr Config;
    bool Optimized = false;
    bool WithFinalStageRules = true;
    TSet<TString> DisabledOpts;
};

class TKqpTxsPeepholeTransformer : public TSyncTransformerBase {
public:
    TKqpTxsPeepholeTransformer(TTypeAnnotationContext& typesCtx, TKikimrConfiguration::TPtr config, const TIntrusivePtr<TKqpOptimizeContext>& kqpCtx)
        : KqpCtx(kqpCtx)
        , ValidateConstraints(config->_KqpYqlConstraintsTransformerEnabled.Get().GetOrElse(false) && config->OptValidateStreamingConstraints.Get().GetOrElse(true))
    {
        TxTransformer = TTransformationPipeline(&typesCtx)
            .AddServiceTransformers()
            .Add(TLogExprTransformer::Sync("TxsPeephole", NYql::NLog::EComponent::ProviderKqp, NYql::NLog::ELevel::TRACE), "TxsPeephole")
            .AddTypeAnnotationTransformer()
            .AddPostTypeAnnotation(/* forSubgraph */ true)
            .Add(CreateKqpTxPeepholeTransformer(typesCtx, config), "Peephole")
            .Build(false);
    }

    TStatus DoTransform(TExprNode::TPtr input, TExprNode::TPtr& output, TExprContext& ctx) final {
        if (!TKqpPhysicalQuery::Match(input.Get())) {
            return TStatus::Error;
        }

        YQL_CLOG(DEBUG, ProviderKqp) << ">>> TKqpTxsPeepholeTransformer: " << KqpExprToPrettyString(*input, ctx);

        TKqpPhysicalQuery query(input);

        TVector<TKqpPhysicalTx> txs;
        THashSet<std::pair<ui64, ui64>> streamingTxResults; // (tx idx, result index)
        txs.reserve(query.Transactions().Size());
        for (size_t txIdx = 0; txIdx < query.Transactions().Size(); ++txIdx) {
            if (const auto expr = TransformTx(txIdx, query.Transactions().Item(txIdx), streamingTxResults, ctx)) {
                txs.push_back(expr.Cast());
            } else {
                return TStatus::Error;
            }
        }

        auto phyQuery = Build<TKqpPhysicalQuery>(ctx, query.Pos())
            .Transactions()
                .Add(txs)
                .Build()
            .Results(query.Results())
            .Settings(query.Settings())
            .Done();

        output = phyQuery.Ptr();
        return TStatus::Ok;
    }

    void Rewind() final {
        TxTransformer->Rewind();
    }

private:
    TMaybeNode<TKqpPhysicalTx> TransformTx(ui64 txIdx, const TKqpPhysicalTx& tx, THashSet<std::pair<ui64, ui64>>& streamingTxResults, TExprContext& ctx) {
        TxTransformer->Rewind();

        auto expr = tx.Ptr();
        for (IGraphTransformer::TStatus status = TStatus::Repeat; status != TStatus::Ok;) {
            status = InstantTransform(*TxTransformer, expr, ctx);

            if (ValidateConstraints && status == TStatus::Ok) {
                status = KqpBuildStreamingFlow(txIdx, TKqpPhysicalTx(expr), expr, streamingTxResults, *KqpCtx->Config, *KqpCtx->Tables, KqpCtx->Cluster, KqpCtx->UserRequestContext.Get(), ctx);

                if (status == TStatus::Repeat) {
                    TxTransformer->Rewind();
                }
            }

            if (status == TStatus::Error) {
                return {};
            }
        }

        return TKqpPhysicalTx(expr);
    }

    const TIntrusivePtr<TKqpOptimizeContext> KqpCtx;
    TAutoPtr<IGraphTransformer> TxTransformer;
    const bool ValidateConstraints = false;
};

} // anonymous namespace

TStatus PeepHoleOptimize(const TExprBase& program, TExprNode::TPtr& newProgram, TExprContext& ctx,
    TTypeAnnotationContext& typesCtx, TKikimrConfiguration::TPtr config,
    bool allowNonDeterministicFunctions, bool withFinalStageRules, TSet<TString> disabledOpts)
{
    TKqpPeepholePipelineConfigurator kqpPeephole(config, disabledOpts);
    TKqpPeepholePipelineFinalConfigurator kqpPeepholeFinal(config, withFinalStageRules);
    TPeepholeSettings peepholeSettings;
    peepholeSettings.CommonConfig = &kqpPeephole;
    peepholeSettings.FinalConfig = &kqpPeepholeFinal;
    peepholeSettings.WithFinalStageRules = withFinalStageRules;
    peepholeSettings.WithNonDeterministicRules = false;

    bool hasNonDeterministicFunctions;
    auto status = PeepHoleOptimizeNode(program.Ptr(), newProgram, ctx, typesCtx, nullptr,
        hasNonDeterministicFunctions, peepholeSettings);
    if (status == TStatus::Error) {
        return status;
    }

    if (!allowNonDeterministicFunctions && hasNonDeterministicFunctions) {
        ctx.AddError(TIssue(ctx.GetPosition(program.Pos()), "Unexpected non-deterministic functions in KQP program"));
        return TStatus::Error;
    }

    return status;
}

TAutoPtr<IGraphTransformer> CreateKqpTxPeepholeTransformer(
    TTypeAnnotationContext& typesCtx,
    const TKikimrConfiguration::TPtr& config,
    bool withFinalStageRules,
    TSet<TString> disabledOpts
)
{
    return new TKqpTxPeepholeTransformer(typesCtx, config, withFinalStageRules, disabledOpts);
}

TAutoPtr<IGraphTransformer> CreateKqpTxsPeepholeTransformer(
    TTypeAnnotationContext& typesCtx,
    const TKikimrConfiguration::TPtr& config,
    const TIntrusivePtr<TKqpOptimizeContext>& kqpCtx
)
{
    YQL_ENSURE(kqpCtx);
    YQL_ENSURE(config);
    return new TKqpTxsPeepholeTransformer(typesCtx, config, kqpCtx);
}

} // namespace NKikimr::NKqp::NOpt
