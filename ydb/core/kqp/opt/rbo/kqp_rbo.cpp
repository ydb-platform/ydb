#include "explain/kqp_explain_context.h"
#include "kqp_rbo.h"
#include "traces/kqp_rbo_rule_trace.h"
#include "kqp_plan_conversion_utils.h"

#include <ydb/core/kqp/tracing/kqp_compile_trace.h>
#include <ydb/core/protos/kqp_replay.pb.h>

#include <yql/essentials/utils/log/log.h>

namespace NKikimr {
namespace NKqp {

namespace {

void ResolveMaterializedCtes(NJson::TJsonValue& plan, const THashMap<TString, TString>& names) {
    for (const auto key : {"Subplan Name", "CTE Name"}) {
        if (plan.Has(key)) {
            auto& name = plan[key].GetStringSafe();
            if (const auto* binding = names.FindPtr(name)) {
                name = *binding;
            }
        }
    }
    if (plan.Has("Plans")) {
        for (auto& child : plan["Plans"].GetArraySafe()) {
            ResolveMaterializedCtes(child, names);
        }
    }
}

bool HasProperty(ui32 props, ui32 property) {
    return (props & property) == property;
}

std::pair<NJson::TJsonValue, NJson::TJsonValue> BuildPlans(const TVector<TIntrusivePtr<TOpRoot>>& roots, bool enableCompilerOptimizations) {
    TExplainContext explain(enableCompilerOptimizations);
    ui64 counter = 0;
    ui32 operatorIdx = 0;
    THashMap<IOperator*, ui32> operatorIds;
    TVector<NJson::TJsonValue> executionJsons;
    TVector<NJson::TJsonValue> explainJsons;

    for (auto & rootPtr : roots) {
        executionJsons.push_back(rootPtr->GetExecutionJson(counter, operatorIdx, operatorIds, 0, &explain));
        explainJsons.push_back(rootPtr->GetExplainJson(counter, operatorIds, 0, &explain));
    }

    if (roots.size()==1) {
        return std::make_pair(
            enableCompilerOptimizations ? std::move(executionJsons[0]) : executionJsons[0],
            enableCompilerOptimizations ? std::move(explainJsons[0]) : explainJsons[0]);
    } else {
        NJson::TJsonValue execResult;
        execResult["PlanNodeId"] = counter++;
        execResult["PlanNodeType"] = "ResultSets";
        execResult["Node Type"] = "ResultSets";

        auto execList = NJson::TJsonValue(NJson::EJsonValueType::JSON_ARRAY);
        for (auto & execJson : executionJsons) {
            execList.AppendValue(enableCompilerOptimizations ? std::move(execJson) : execJson);
        }
        execResult["Plans"] = enableCompilerOptimizations ? std::move(execList) : execList;

        NJson::TJsonValue explainResult;
        explainResult["PlanNodeId"] = counter++;
        explainResult["PlanNodeType"] = "ResultSets";
        explainResult["Node Type"] = "ResultSets";

        auto explainList = NJson::TJsonValue(NJson::EJsonValueType::JSON_ARRAY);
        for (auto & explainJson : explainJsons) {
            explainList.AppendValue(enableCompilerOptimizations ? std::move(explainJson) : explainJson);
        }
        explainResult["Plans"] = enableCompilerOptimizations ? std::move(explainList) : explainList;

        return std::make_pair(
            enableCompilerOptimizations ? std::move(execResult) : execResult,
            enableCompilerOptimizations ? std::move(explainResult) : explainResult);
    }
}
} // namespace

bool ISimplifiedRule::MatchAndApply(TIntrusivePtr<IOperator> &input, TRBOContext &ctx, TPlanProps &props) {
    if (!QuickMatch(input)) {
        return false;
    }

    const auto previous = input;
    const auto previousStage = input->Props.StageId;
    const auto previousBindings = input->Props.StageInputEdges;
    const auto parents = input->Parents;
    input = SimpleMatchAndApply(input, ctx, props);
    Y_ENSURE(input, "Rule returned a null plan");
    // A pushdown moves the physical boundary from the old operator's input
    // to its parent's input. Preserve its exact edge, including parallel outputs.
    if (previousStage && input->Props.StageId && previousStage != input->Props.StageId) {
        for (const auto& [parent, childIndex] : parents) {
            if (!parent || parent->Props.StageId != previousStage) {
                continue;
            }
            const TStageEdge* boundary = nullptr;
            for (const auto binding : previousBindings) {
                if (binding) {
                    const auto& edge = props.StageGraph.GetEdge(*binding);
                    if (edge.Producer().Id() == *input->Props.StageId) {
                        Y_ENSURE(!boundary, "Ambiguous stage boundary transfer");
                        boundary = &edge;
                    }
                }
            }
            Y_ENSURE(boundary, "Missing stage boundary to transfer");
            props.BindStageInput(*parent, childIndex, *boundary);
        }
    }
    return input.get() != previous.Get();
}

TRuleBasedStage::TRuleBasedStage(TString&& stageName, TVector<std::unique_ptr<IRule>>&& rules)
    : IRBOStage(std::move(stageName))
    , Rules(std::move(rules)) {
    for (const auto& r : Rules) {
        Props |= r->Props;
    }
}

void EnsureRequiredProps(TOpRoot& root, ui32 props, ui32& computedProps, TRBOContext& ctx, const TString& stageName) {
    auto* trace = ctx.GetCompileTrace();

    if (HasProperty(props, ERuleProperties::RequireOutputIUs) && !HasProperty(computedProps, ERuleProperties::RequireOutputIUs)) {
        TCompileTraceScope scope(trace, TCompileTraceLevels::Detail, "Compute output IUs");
        root.RecomputeOutputIUsSubtree();
        computedProps |= ERuleProperties::RequireOutputIUs;
    }

    if (HasProperty(props, ERuleProperties::RequireParents) && !HasProperty(computedProps, ERuleProperties::RequireParents)) {
        TCompileTraceScope scope(trace, TCompileTraceLevels::Detail, "Compute parents");
        root.ComputeParents();
        computedProps |= ERuleProperties::RequireParents;
    }

    if (HasProperty(props, ERuleProperties::RequireTypes) && !HasProperty(computedProps, ERuleProperties::RequireTypes)) {
        TCompileTraceScope scope(trace, TCompileTraceLevels::Detail, "Compute types");
        if (root.ComputeTypes(ctx) != IGraphTransformer::TStatus::Ok) {
            Y_ENSURE(false, TStringBuilder() << "RBO type annotation failed in stage " << stageName);
        }
        computedProps |= ERuleProperties::RequireTypes;
    }

    if (HasProperty(props, ERuleProperties::RequireMetadata) && !HasProperty(computedProps, ERuleProperties::RequireMetadata)) {
        TCompileTraceScope scope(trace, TCompileTraceLevels::Detail, "Compute metadata");
        root.ComputePlanMetadata(ctx);
        computedProps |= ERuleProperties::RequireMetadata;
    }

    if (HasProperty(props, ERuleProperties::RequireStatistics) && !HasProperty(computedProps, ERuleProperties::RequireStatistics)) {
        TCompileTraceScope scope(trace, TCompileTraceLevels::Detail, "Compute statistics");
        root.ComputePlanStatistics(ctx);
        computedProps |= ERuleProperties::RequireStatistics;
    }

    if (HasProperty(props, ERuleProperties::RequireLiveness) && !HasProperty(computedProps, ERuleProperties::RequireLiveness)) {
        TCompileTraceScope scope(trace, TCompileTraceLevels::Detail, "Compute liveness");
        ComputePlanLiveness(root);
        computedProps |= ERuleProperties::RequireLiveness;
    }

}

void ComputeRequiredProps(TOpRoot& root, ui32 props, TRBOContext& ctx, TString stageName) {
    ui32 computedProps = 0;
    EnsureRequiredProps(root, props, computedProps, ctx, stageName);
}

/**
 * Run a rule-based stage
 *
 * Currently we obtain an iterator to the operators, match the rules, and if at least one matched we
 * apply it and start again.
 *
 * TODO: Add sanity checks that can be tunred on in debug mode to immediately catch transformation problems
 */
void TRuleBasedStage::RunStage(TOpRoot& root, TRBOContext& ctx) {
    bool fired = true;
    ui32 numMatches = 0;
    const ui32 maxNumOfMatches = 1000;
    bool needToLog = NYql::NLog::YqlLogger().NeedToLog(NYql::NLog::EComponent::CoreDq, NYql::NLog::ELevel::TRACE);
    ui32 computedProps = 0;
    auto* trace = ctx.GetCompileTrace();

    while (fired && numMatches < maxNumOfMatches) {
        fired = false;

        for (const auto& iter : root) {
            // All Replicate outputs share a producer. Rewrite the producer through
            // the shared slot so that every consumer sees the change.
            for (const auto& rule : Rules) {
                if (!rule->QuickMatch(TIntrusivePtr<IOperator>(iter.Current), root.PlanProps)) {
                    continue;
                }

                EnsureRequiredProps(root, rule->Props, computedProps, ctx, StageName);

                TRuleTraceAttempt traceAttempt(ctx, rule->RuleName);
                // Borrowed traversal entries must not be dereferenced after a
                // destructive rewrite. Edit the owning slot, not a copied owner.
                auto* parent = iter.Parent;
                const auto childIndex = iter.ChildIndex;
                const auto subplanIU = iter.SubplanIU;
                auto& op = parent ? parent->MutableChild(childIndex)
                    : subplanIU ? root.PlanProps.Subplans.MutablePlan(*subplanIU)
                    : root.MutableChild(0);
                bool ruleApplied;
                {
                    TCompileTraceRuleScope ruleScope(trace, rule->RuleName);
                    ruleApplied = rule->MatchAndApply(op, ctx, root.PlanProps);
                    ruleScope.SetApplied(ruleApplied);
                }
                Y_ENSURE(op, "Rule left a null plan edge");
                traceAttempt.CloseRule();

                if (!ruleApplied) {
                    traceAttempt.SubmitIfHasInfo(root, StageName);
                    continue;
                }

                if (ruleApplied) {
                    fired = true;
                    if (const auto& replay = ctx.KqpCtx.Config->ReplayOutput) {
                        auto* firing = replay->AddNewRboRuleFirings();
                        firing->SetStageName(StageName);
                        firing->SetRuleName(rule->RuleName);
                    }

                    YQL_CLOG(TRACE, CoreDq) << "Applied rule:" << rule->RuleName;

                    if (needToLog && rule->LogRule) {
                        YQL_CLOG(TRACE, CoreDq) << "Plan after applying rule:\n" << root.PlanToString(ctx.ExprCtx);
                    }

                    traceAttempt.SubmitApplied(root, StageName);

                    // The rule has fired, therefore we invalidate ALL the properties, they will be recomputed
                    // as soon as they are needed by next rules.

                    // TODO: In the future, we probably want to be smarter here: have API which tells us
                    // what the rule changed, invalidate partially, recompute incrementally.
                    computedProps = 0;

                    ++numMatches;
                    break;
                }
            }

            if (fired) {
                break;
            }
        }
    }

    Y_ENSURE(numMatches < maxNumOfMatches);
}

TExprNode::TPtr TRuleBasedOptimizer::Optimize(TVector<TIntrusivePtr<TOpRoot>>& roots, TRBOContext& rboCtx,
                                              const TCheckpointHandler& onCheckpoint, bool restoredFromSnapshot) {
    bool needToLog = NYql::NLog::YqlLogger().NeedToLog(NYql::NLog::EComponent::CoreDq, NYql::NLog::ELevel::TRACE);
    auto& ctx = rboCtx.ExprCtx;
    auto* trace = rboCtx.GetCompileTrace();
    auto stageIds = std::make_shared<TStageIdAllocator>();
    Y_ENSURE(!restoredFromSnapshot || SnapshotCheckpoint, "A restored plan needs the snapshot checkpoint");
    const size_t firstStage = restoredFromSnapshot ? *SnapshotCheckpoint : 0;

    for (size_t rootIndex = 0; rootIndex < roots.size(); ++rootIndex) {
        roots[rootIndex]->PlanProps.StageGraph.SetIdAllocator(stageIds);
        SubmitInitialPlanTrace(*roots[rootIndex], rboCtx);

        if (needToLog) {
            YQL_CLOG(TRACE, CoreDq) << "Original plan:\n" << roots[rootIndex]->PlanToString(ctx);
        }

        {
            TCompileTraceScope rulesTraceScope(trace, TCompileTraceLevels::Phase, "Rule-based optimization");
            for (size_t stageIndex = firstStage; stageIndex < Stages.size(); ++stageIndex) {
                if (onCheckpoint && stageIndex == SnapshotCheckpoint) {
                    if (auto replacement = onCheckpoint(rootIndex, *roots[rootIndex])) {
                        replacement->PlanProps.StageGraph.SetIdAllocator(stageIds);
                        roots[rootIndex] = std::move(replacement);
                    }
                }
                auto& root = *roots[rootIndex];
                const auto& stage = Stages[stageIndex];
                TCompileTraceScope traceScope(trace, TCompileTraceLevels::Step, "RBO stage: ", stage->StageName);
                if (rboCtx.NeedToLog()) {
                    rboCtx.TraceLog.stage(std::string(stage->StageName.c_str()));
                }
                YQL_CLOG(TRACE, CoreDq) << "Running stage: " << stage->StageName;
                if (stage->NeedsInitialProps()) {
                    ComputeRequiredProps(root, stage->Props, rboCtx, stage->StageName);
                }
                if (needToLog) {
                    YQL_CLOG(TRACE, CoreDq) << "Before stage:\n" << root.PlanToString(ctx);
                }
                stage->RunStage(root, rboCtx);
                if (needToLog) {
                    YQL_CLOG(TRACE, CoreDq) << "After stage:\n" << root.PlanToString(ctx);
                }
            }
        }

        TCompileTraceScope finalizeTraceScope(trace, TCompileTraceLevels::Step, "Finalize new RBO operators");
        auto& root = *roots[rootIndex];
        auto convertProps = ERuleProperties::RequireParents | ERuleProperties::RequireStatistics
            | ERuleProperties::RequireLiveness | ERuleProperties::RequireTypes;
        ComputeRequiredProps(root, convertProps, rboCtx, "Physical plan generaion");
        TUnorderedIUs live;
        for (const auto& item : root) {
            live.UnionWith(GetLiveOut(item.Current));
        }
        root.PlanProps.InfoUnitRegistry.FinalizeDisplayNames(live);
        if (needToLog) {
            YQL_CLOG(TRACE, CoreDq) << "Final plan before generation:\n" << root.PlanToString(ctx, EPrintPlanOptions::PrintFullMetadata | EPrintPlanOptions::PrintBasicStatistics);
        }

    }

    YQL_CLOG(TRACE, CoreDq) << "New RBO finished, generating physical plan";

    {
        TCompileTraceScope traceScope(trace, TCompileTraceLevels::Step, "Build plan JSON");
        const bool enableCompilerOptimizations = rboCtx.KqpCtx.Config->GetEnableCompilerOptimizations();
        auto [execJson, explainJson] = BuildPlans(roots, enableCompilerOptimizations);
        rboCtx.ExecutionJson = enableCompilerOptimizations ? std::move(execJson) : execJson;
        rboCtx.ExplainJson = enableCompilerOptimizations ? std::move(explainJson) : explainJson;
    }

    // Render expressions before physical lowering changes them. Only the transaction result
    // names of materialized CTEs depend on the physical query.
    auto query = ConvertToPhysical(roots, rboCtx);
    THashMap<TString, TString> names;
    for (const auto& root : roots) {
        for (const auto& [id, cte] : root->PlanProps.MaterializedCtes) {
            names.emplace(cte.PlanName, cte.BindingName);
            names.emplace("CTE " + cte.PlanName, "CTE " + cte.BindingName);
        }
    }
    if (!names.empty()) {
        ResolveMaterializedCtes(*rboCtx.ExecutionJson, names);
    }
    return query;
}
} // namespace NKqp
} // namespace NKikimr
