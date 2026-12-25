#pragma once

#include <ydb/core/kqp/common/kqp_yql.h>
#include <ydb/core/kqp/opt/rbo/kqp_stage_graph.h>

#include <util/generic/noncopyable.h>

namespace NKikimr::NKqp {

class TOpRoot;
class TOpTableEffect;
class TRBOContext;

class TPhysicalQueryBuilder : public NNonCopyable::TNonCopyable {
public:
    TPhysicalQueryBuilder(const TVector<TIntrusivePtr<TOpRoot>>& roots, TVector<TStageGraph>&& graph, TVector<THashMap<ui32, NYql::TExprNode::TPtr>>&& stages, TVector<THashMap<ui32, TVector<NYql::TExprNode::TPtr>>>&& stageArgs,
                          TVector<THashMap<ui32, NYql::TExprNode::TPtr>>&& stageSources, TVector<THashMap<ui32, NYql::TPositionHandle>>&& stagePos,
                          TVector<TPhysicalNames>&& names, TRBOContext& rboCtx);

    NYql::TExprNode::TPtr BuildPhysicalQuery();
    TPhysicalQueryBuilder() = delete;
    ~TPhysicalQueryBuilder() = default;

private:
    TVector<NYql::TExprNode::TPtr> BuildPhysicalStageGraph(int rootIdx);
    NYql::TExprNode::TPtr BuildRowReadStage(int rootIdx, const TStage& stage, bool singlePartition);
    TVector<NYql::TExprNode::TPtr> OptimizePhysicalStages(TVector<NYql::TExprNode::TPtr>&& physicalStages);
    TVector<NYql::TExprNode::TPtr> MaterializeRows(int rootIdx, const TStage& stage, const NYql::TExprNode::TPtr& producer);
    NYql::TExprNode::TPtr BindMaterializedResult(int rootIdx, NYql::TExprNode::TPtr result, std::optional<TStageOutput> output = std::nullopt);
    TVector<NYql::TExprNode::TPtr> LowerPhysicalStageCompatibility(TVector<NYql::TExprNode::TPtr>&& physicalStages);
    TVector<NYql::TExprNode::TPtr> PeepHoleOptimizePhysicalStages(TVector<NYql::TExprNode::TPtr>&& physicalStages);
    TVector<NYql::TExprNode::TPtr> PreparePhysicalStages(TVector<NYql::TExprNode::TPtr>&& physicalStages, bool enableWideChannels);
    NYql::TExprNode::TPtr BuildPhysicalQuery(TVector<TVector<NYql::TExprNode::TPtr>>&& physicalStages);
    NYql::TExprNode::TPtr PeepHoleOptimize(NYql::TExprNode::TPtr input, const TVector<const NYql::TTypeAnnotationNode*>& argsType) const;
    bool CanApplyPeepHole(NYql::TExprNode::TPtr input, const std::initializer_list<std::string_view>& callableNames) const;
    NYql::TExprNode::TPtr BuildDqPhyStage(const TVector<NYql::TExprNode::TPtr>& inputs, const TVector<NYql::TExprNode::TPtr>& args, NYql::TExprNode::TPtr physicalStageBody,
        NYql::NNodes::TCoNameValueTupleList&& setings, NYql::TExprContext& ctx, NYql::TPositionHandle pos) const;
    NYql::TExprNode::TPtr BuildDqPhySinkStage(const TVector<NYql::TExprNode::TPtr>& inputs, const TVector<NYql::TExprNode::TPtr>& args, NYql::TExprNode::TPtr physicalStageBody,
        NYql::NNodes::TCoNameValueTupleList&& setings, const NYql::TExprNode::TPtr& sinkSettings, const TOpTableEffect& effect,
        NYql::TExprContext& ctx, NYql::TPositionHandle pos);
    void TopologicalSort(NYql::NNodes::TDqPhyStage& dqStage, TVector<NYql::TExprNode::TPtr>& result, THashSet<const NYql::TExprNode*>& visited) const;
    void TopologicalSort(NYql::NNodes::TDqPhyStage&& dqStage, TVector<NYql::TExprNode::TPtr>& result) const;
    void KeepTypeAnnotationForStageAndFirstLevelChilds(NYql::NNodes::TDqPhyStage& newStage, const NYql::NNodes::TDqPhyStage& oldStage) const;
    TVector<const NYql::TTypeAnnotationNode*> GetArgsType(NYql::TExprNode::TPtr input) const;
    bool IsCompatibleWithBlocks(const NYql::TStructExprType& type, NYql::TPositionHandle pos) const;
    bool IsSuitableToPropagateWideBlocksThroughConnection(const NYql::NNodes::TDqOutput& output) const;
    bool IsSuitableToPropagateWideBlocksThroughHashShuffleConnections(const NYql::NNodes::TDqPhyStage& stage) const;
    NYql::TExprNode::TPtr TypeAnnotateProgram(NYql::TExprNode::TPtr input, const TVector<const NYql::TTypeAnnotationNode*>& argsType);
    void TypeAnnotate(NYql::TExprNode::TPtr& input);
    NYql::TKqpPhyQuerySettings GetPhysicalQuerySettings() const;
    NYql::TKqpPhyTxSettings GetPhysicalTxSettings(bool withEffects, const TVector<NYql::TExprNode::TPtr>& stages) const;
    NYql::TExprNode::TPtr GetFinalStage(const NYql::TExprNode::TPtr& stage) const;
    NYql::TExprNode::TPtr GatherStage(const NYql::TExprNode::TPtr& stage, ui32 outputIndex, const TString& guid = {}) const;
    bool NeedFinalNarrowing(int rootIdx);
    NYql::TExprNode::TPtr BuildFinalNarrowStage(int rootIdx, const NYql::TExprNode::TPtr& stage) const;
    TVector<NYql::NNodes::TKqpParamBinding> CollectParamBindings(int rootIdx, const NYql::TExprNode::TPtr& rootStage);

    struct TMaterializedResult {
        int RootIdx;
        NYql::TExprNode::TPtr Parameter;
        NYql::TExprNode::TPtr Result;
        std::optional<TStageOutput> Output;
    };
    using TMaterializationBatch = TVector<TMaterializedResult>;
    TVector<NYql::NNodes::TKqpParamBinding> AppendMaterializationTx(const TMaterializationBatch& batch,
        TVector<NYql::NNodes::TKqpParamBinding> inputs, TVector<NYql::TExprNode::TPtr>& transactions);
    TVector<NYql::NNodes::TKqpParamBinding> BuildMaterializationTransactions(size_t begin, size_t end,
        TVector<NYql::TExprNode::TPtr>& transactions);
    NYql::TExprNode::TPtr MaterializeReadLimit(int rootIdx, const NYql::NNodes::TCoNameValueTupleList& settings);
    // Computes `node` in a separate transaction and returns the parameter holding its result:
    // read ranges are bound as a tuple, a scalar as a plain value.
    NYql::TExprNode::TPtr BuildMaterialize(int rootIdx, NYql::TExprNode::TPtr node, bool asTuple = true);
    bool IsSingleTaskConnection(const NYql::NNodes::TExprBase& input) const;

    const TVector<TIntrusivePtr<TOpRoot>>& Roots;
    TVector<TStageGraph> Graphs;
    TVector<THashMap<ui32, NYql::TExprNode::TPtr>> Stages;
    TVector<THashMap<ui32, TVector<NYql::TExprNode::TPtr>>> StageArgs;
    // By row read stage, its source input, which the first stage argument reads.
    TVector<THashMap<ui32, NYql::TExprNode::TPtr>> StageSources;
    TVector<THashMap<ui32, NYql::TPositionHandle>> StagePos;
    TVector<TPhysicalNames> Names;
    ui32 UniqueParamsId{0};
    TVector<TMaterializationBatch> Materialize;
    THashSet<TString> ReadInputNames;
    TRBOContext& RBOCtx;
    static constexpr TStringBuf ParamBindingName = "%kqp_physical_tx_param_binding_";
};

} // namespace NKikimr::NKqp
