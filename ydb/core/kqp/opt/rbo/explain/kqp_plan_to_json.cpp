#include "kqp_explain_context.h"
#include "kqp_explain_json.h"
#include "../kqp_operator.h"

#include <yql/essentials/utils/log/log.h>


#include <cmath>

namespace NKikimr::NKqp {

namespace {

// Every collected output has its own binding. Its input still refers to the common scan.
NJson::TJsonValue MakeMaterializedOutput(const TStageEdge& edge, NJson::TJsonValue input, TPlanProps& props, ui64& nodeCounter) {
    const auto stageId = edge.Producer().Id();
    auto& cte = props.MaterializedCtes.at(TStageOutput{stageId, edge.OutputIndex()});
    auto materialize = edge.Connection().ToJson(props.InfoUnitRegistry);
    materialize["PlanNodeId"] = nodeCounter++;
    if (cte.PlanName.empty()) {
        cte.PlanName = TStringBuilder() << "Collect_" << stageId << "_" << edge.OutputIndex();
        auto& gather = materialize["Plans"].AppendValue(NJson::TJsonValue(NJson::JSON_MAP));
        gather["StageGuid"] = cte.GatherStageGuid;
        gather["Node Type"] = "Collect";
        gather["Parent Relationship"] = "InitPlan";
        gather["Subplan Name"] = "CTE " + cte.PlanName;
        gather["PlanNodeId"] = nodeCounter++;
        input["Node Type"] = "UnionAll";
        gather["Plans"].AppendValue(std::move(input));
    } else {
        materialize["CTE Name"] = cte.PlanName;
    }
    return materialize;
}

void AddOptimizerEstimates(NJson::TJsonValue& json, IOperator* op) {
    auto addEstimate = [&](TStringBuf name, double value) {
        // Non-finite estimates cannot be represented by a JSON number.
        if (std::isfinite(value)) {
            json[name] = value;
        }
    };
    addEstimate("E-Rows", op->Props.Statistics->ERows);
    addEstimate("E-Size", op->Props.Statistics->EBytes);
    addEstimate("E-Cost", *op->Props.Cost);
}

NJson::TJsonValue MakeJson(IOperator* op, ui32 explainFlags, const TInfoUnitRegistry& registry, TExplainContext& explain) {
    auto res = op->ToJson(explainFlags, registry, &explain);

    AddOptimizerEstimates(res, op);
    return res;
}

NJson::TJsonValue MakeJson(IOperator* op, ui32 operatorId, ui32 explainFlags, const TInfoUnitRegistry& registry, TExplainContext& explain) {
    auto res = MakeJson(op, explainFlags, registry, explain);
    res["OperatorId"] = operatorId;
    // Internal categories match Stats.Operator[].Type supplied by DQ. Display
    // names are not suitable for correlation (they may contain expressions).
    switch (op->Kind) {
        case EOperator::Filter:
            res["RuntimeStatsType"] = "Filter";
            break;
        case EOperator::Aggregate:
            res["RuntimeStatsType"] = "Aggregation";
            break;
        case EOperator::Join: {
            const auto& join = CastOperator<TOpJoin>(*op);
            // Scalar cross joins and MapJoin do not emit Join counters.
            if (op->Props.UseBlockHashJoin.value_or(false) ||
                (join.JoinKind != "Cross" && op->Props.JoinAlgo != EJoinAlgoType::MapJoin)) {
                res["RuntimeStatsType"] = "Join";
            }
            break;
        }
        default:
            break;
    }
    return res;
}

struct TExplainJsonContext {
    const TPlanProps& PlanProps;
    const TInfoUnitRegistry& Registry;
    ui64& NodeCounter;
    const THashMap<IOperator*, ui32>& OperatorIds;
    ui32 ExplainFlags;
    TExplainContext& Explain;

    ui64 NextNodeId() {
        return NodeCounter++;
    }
};

bool IsReplicateOperator(const IOperator& op) {
    return op.Kind == EOperator::Replicate;
}

NJson::TJsonValue MakeConnectionJson(const TStageEdge& edge, const TStageGraph& graph, const TInfoUnitRegistry& registry) {
    const auto& connection = edge.Connection();
    auto json = connection.ToJson(registry);
    const auto* map = dynamic_cast<const TMapConnection*>(&connection);
    if (map || IsConnection<TShuffleConnection>(connection)) {
        const auto& inputs = graph.IncomingEdges(edge.Consumer());
        const auto input = std::ranges::find(inputs, &edge);
        Y_ENSURE(input != inputs.end());
        json["_ConsumerStageGuid"] = edge.Consumer().Guid();
        json["_ConsumerInputIndex"] = static_cast<ui64>(input - inputs.begin());
        if (map) {
            json["_MapRepartitionKeys"] = MakeColumnsJson(map->RepartitionKeys.Items(), registry);
        }
    }
    return json;
}

// Replicate outputs only rebind IDs; explain shows the shared producer under each consumer.
IOperator* SkipReplicateOutputs(IOperator* op) {
    while (op->Kind == EOperator::Replicate) {
        op = CastOperator<TOpReplicate>(*op).GetReplicate().GetInput().Get();
    }
    return op;
}

NJson::TJsonValue GetExplainJsonRec(IOperator* op, TExplainJsonContext& ctx) {
    const bool enableCompilerOptimizations = ctx.Explain.EnableCompilerOptimizations;
    op = SkipReplicateOutputs(op);
    NJson::TJsonValue result;
    result["PlanNodeId"] = ctx.NextNodeId();
    result["Node Type"] = op->GetExplainName();
    NJson::TJsonValue operatorList = NJson::TJsonValue(NJson::EJsonValueType::JSON_ARRAY);
    auto operatorJson = MakeJson(op, ctx.ExplainFlags, ctx.Registry, ctx.Explain);
    // Synthetic operators that are absent from the execution plan cannot be correlated with runtime stats.
    if (auto operatorId = ctx.OperatorIds.find(op); operatorId != ctx.OperatorIds.end()) {
        operatorJson["OperatorId"] = operatorId->second;
    }
    operatorList.AppendValue(std::move(operatorJson));
    result["Operators"] = enableCompilerOptimizations ? std::move(operatorList) : operatorList;

    auto getChildJson = [&](const auto& child, ui32 childIndex) {
        auto childJson = GetExplainJsonRec(child, ctx);

        const auto* edge = ctx.PlanProps.GetStageInputEdge(*op, childIndex);
        if (edge) {
            // The public simplified plan hides maps that survive execution.
            auto connectionJson = MakeConnectionJson(*edge, ctx.PlanProps.StageGraph, ctx.Registry);
            connectionJson["PlanNodeId"] = ctx.NextNodeId();

            NJson::TJsonValue plans(NJson::EJsonValueType::JSON_ARRAY);
            plans.AppendValue(enableCompilerOptimizations ? std::move(childJson) : childJson);
            connectionJson["Plans"] = enableCompilerOptimizations ? std::move(plans) : plans;

            return connectionJson;
        }

        return childJson;
    };

    if (op->GetChildren().size()){
        NJson::TJsonValue plans = NJson::TJsonValue(NJson::EJsonValueType::JSON_ARRAY);
        for (ui32 i = 0; i < op->GetChildren().size(); ++ i) {
            plans.AppendValue(getChildJson(op->GetChildren()[i], i));
        }
        result["Plans"] = enableCompilerOptimizations ? std::move(plans) : plans;
    }

    return result;
}

} // anonymous namespace

NJson::TJsonValue TOpRoot::GetExecutionJson(ui64& nodeCounter, ui32& operatorIdx, THashMap<IOperator*, ui32>& operatorIds, ui32 explainFlags, TExplainContext* explain) {
    TExplainContext local;
    if (!explain) explain = &local;
    const bool enableCompilerOptimizations = explain->EnableCompilerOptimizations;

    // First construct the ResultSet
    NJson::TJsonValue result;
    result["PlanNodeId"] = nodeCounter++;
    result["PlanNodeType"] = "ResultSet";
    result["Node Type"] = "ResultSet";

    // Add the final stage
    NJson::TJsonValue finalStage;
    NJson::TJsonValue plans;

    finalStage["PlanNodeId"] = nodeCounter++;

    // We first build a map of stage_id -> operator list
    // Then iterate through stage ids and output a plan node for each stage

    THashMap<int, TVector<IOperator*>> stageOpMap;
    std::set<int> stages;

    for (const auto& it : *this) {
        auto & currOp = it.Current;
        int stageId = *currOp->Props.StageId;
        if (!stageOpMap.contains(stageId)) {
            stageOpMap.insert({stageId, {}});
        }

        auto & stageOps = stageOpMap.at(stageId);

        if (currOp->Kind != EOperator::EmptySource && !IsReplicateOperator(*currOp)) {
            // This map defines which operators can be correlated across execution and simplified plans.
            operatorIds.insert({currOp, operatorIdx++});

            YQL_CLOG(TRACE, CoreDq) << "Adding operator to explain json: " << currOp->GetExplainName() << ", stageId: " << stageId;

            stageOps.insert(stageOps.begin(), currOp);
        }

        stages.insert(stageId);
    }

    THashMap<TStageEdgeId, NJson::TJsonValue> processedStages;

    for (const auto* graphStage : PlanProps.StageGraph.TopologicalOrder()) {
        const auto stageId = graphStage->Id();
        if (!stages.contains(stageId)) {
            continue;
        }
        const auto copiedOps = enableCompilerOptimizations ? TVector<IOperator*>() : stageOpMap.at(stageId);
        const auto& ops = enableCompilerOptimizations ? stageOpMap.at(stageId) : copiedOps;
        TString stageName;

        // First, build the list of operators in the stage
        auto operatorList = NJson::TJsonValue(NJson::EJsonValueType::JSON_ARRAY);
        bool stageStatsAssigned = false;
        for (auto & op : ops) {
            if (stageName == "") {
                stageName = op->GetExplainName();
            } else {
                stageName = stageName + "-" + op->GetExplainName();
            }

            auto json = MakeJson(op, operatorIds.at(op), explainFlags, PlanProps.InfoUnitRegistry, *explain);
            // Operators are output-first. The first non-Map is the last one
            // executed in this stage; use stage output for its missing metrics,
            // including when runtime counters cannot be matched unambiguously.
            if (!stageStatsAssigned && op->Kind != EOperator::Map) {
                json["UseStageStats"] = true;
                stageStatsAssigned = true;
            }
            operatorList.AppendValue(std::move(json));
        }

        // Build a list of subplans - these are connection objects of input stages
        auto planList = NJson::TJsonValue(NJson::EJsonValueType::JSON_ARRAY);
        const auto& stageInputs = PlanProps.StageGraph.IncomingEdges(*graphStage);
        for (const auto* edge : stageInputs) {
            // Each edge has one consumer, so its subtree can be transferred.
            planList.AppendValue(enableCompilerOptimizations ? std::move(processedStages.at(edge->Id())) : processedStages.at(edge->Id()));
        }
        const auto& stageOutputs = PlanProps.StageGraph.OutgoingEdges(*graphStage);

        // If this is the final stage, add the child plans and operators to it
        if(stageOutputs.empty()) {
            finalStage["Node Type"] = stageName;
            finalStage["StageGuid"] = graphStage->Guid();
            if (ops.size()) {
                finalStage["Operators"] = enableCompilerOptimizations ? std::move(operatorList) : operatorList;
            }
            if (stageInputs.size()) {
                finalStage["Plans"] = enableCompilerOptimizations ? std::move(planList) : planList;
            }
        }

        // A stage with multiple outputs is rendered once. Other connections refer to it as a CTE.
        else {
            TString cteName;
            for (const auto* edge : stageOutputs) {
                auto connJson = MakeConnectionJson(*edge, PlanProps.StageGraph, PlanProps.InfoUnitRegistry);
                connJson["PlanNodeId"] = nodeCounter++;

                if (!cteName.empty()) {
                    connJson["CTE Name"] = cteName;
                } else {
                    auto stage = NJson::TJsonValue(NJson::EJsonValueType::JSON_MAP);
                    stage["Node Type"] = stageName;
                    stage["StageGuid"] = graphStage->Guid();

                    if (ops.size()) {
                        stage["Operators"] = enableCompilerOptimizations ? std::move(operatorList) : operatorList;
                    }
                    if (stageInputs.size()) {
                        stage["Plans"] = enableCompilerOptimizations ? std::move(planList) : planList;
                    }
                    if (stageOutputs.size() > 1) {
                        cteName = TStringBuilder() << stageName << "_" << stageId;
                        const auto* materialize = dynamic_cast<const TMaterializeConnection*>(&edge->Connection());
                        if (materialize && !materialize->InlineProjection && graphStage->OutputCount() == 1) {
                            PlanProps.MaterializedCtes[{stageId, 0}].PlanName = cteName;
                        }
                        stage["Parent Relationship"] = "InitPlan";
                        stage["Subplan Name"] = "CTE " + cteName;
                    }
                    stage["PlanNodeId"] = nodeCounter++;

                    connJson["Plans"].AppendValue(std::move(stage));
                }

                if (graphStage->OutputCount() > 1 && IsConnection<TMaterializeConnection>(edge->Connection())) {
                    connJson = MakeMaterializedOutput(*edge, std::move(connJson), PlanProps, nodeCounter);
                }
                processedStages.emplace(edge->Id(), std::move(connJson));
            }
        }
    }

    plans.AppendValue(enableCompilerOptimizations ? std::move(finalStage) : finalStage);
    result["Plans"] = enableCompilerOptimizations ? std::move(plans) : plans;

    return result;
}

// For explain JSON we recurse over the operators of the plan
NJson::TJsonValue TOpRoot::GetExplainJson(ui64& nodeCounter, const THashMap<IOperator*, ui32>& operatorIds, ui32 explainFlags, TExplainContext* explain) {
    TExplainContext local;
    if (!explain) explain = &local;
    const bool enableCompilerOptimizations = explain->EnableCompilerOptimizations;
    NJson::TJsonValue result;
    result["PlanNodeId"] = nodeCounter++;
    result["PlanNodeType"] = "ResultSet";
    result["Node Type"] = "ResultSet";

    NJson::TJsonValue plans = NJson::TJsonValue(NJson::EJsonValueType::JSON_ARRAY);
    TExplainJsonContext ctx{PlanProps, PlanProps.InfoUnitRegistry, nodeCounter, operatorIds, explainFlags, *explain};
    plans.AppendValue(GetExplainJsonRec(GetInput().Get(), ctx));
    result["Plans"] = enableCompilerOptimizations ? std::move(plans) : plans;

    return result;
}

} // namespace NKikimr::NKqp
