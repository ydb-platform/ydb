#include "kqp_pipeline_scheduler.h"
#include "kqp_tasks_graph.h"

#include <ydb/library/actors/core/log.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::KQP_EXECUTER

namespace NKikimr::NKqp {

bool TKqpPipelineScheduler::Prepare(TKqpTasksGraph& graph) {
    using TStage = NKqpProto::TKqpPhyStage;
    const auto& stages = graph.GetStagesInfo();
    if (stages.empty() || graph.GetMeta().CreateSuspended) {
        return false;
    }
    const auto& first = stages.begin()->second;
    const auto& tx = first.Meta.Tx.Body;
    if (!tx->EnablePartialQueryExecution()) {
        return false;
    }
    auto fallback = [](TStringBuf reason) {
        YDB_LOG_DEBUG("Partial query execution disabled", {"reason", reason});
        return false;
    };
    if (tx->ResultsSize() != 1 || tx->StagesSize() != stages.size() || tx->GetHasEffects()) {
        return fallback("expected one result tree");
    }

    struct TVisit {
        ui32 Stage;
        size_t Pipeline;
        bool FeedsBreaker = false;
    };
    TVector<TVisit> stack{{tx->GetResults(0).GetConnection().GetStageIndex(), 0}};
    TVector<bool> visited(stages.size());
    size_t count = 0;
    Pipelines.emplace_back();
    Tasks.resize(graph.GetTasks().size() + 1);
    while (!stack.empty()) {
        const auto [index, continuation, feedsBreaker] = stack.back();
        stack.pop_back();
        if (index >= visited.size() || visited[index]) {
            return fallback("shared or invalid stage");
        }
        visited[index] = true;
        ++count;

        const NYql::NDq::TStageId id(first.Id.TxId, first.Meta.StageIdBase + index);
        auto it = stages.find(id);
        if (it == stages.end()) {
            return fallback("disconnected transactions");
        }
        const auto& stage = tx->GetStages(index);
        size_t start = continuation;
        switch (stage.GetPipelineBreaker()) {
            case TStage::NONE:
                break;
            case TStage::JOIN_BUILD:
                if (!stage.HasBuildInputIndex() || stage.InputsSize() != 2 ||
                    stage.GetInputs(0).GetInputIndex() == stage.GetInputs(1).GetInputIndex() ||
                    (stage.GetInputs(0).GetInputIndex() != stage.GetBuildInputIndex() &&
                     stage.GetInputs(1).GetInputIndex() != stage.GetBuildInputIndex())) {
                    return fallback("ambiguous build side");
                }
                [[fallthrough]];
            case TStage::FINAL_AGGREGATION:
                start = Pipelines.size();
                Pipelines.emplace_back().Continuation = continuation;
                ++Pipelines[continuation].Dependencies;
                break;
            default:
                return fallback("GraceJoin or unsupported stage");
        }

        // Only a direct input to the breaker can release its continuation.
        // A nested breaker may itself be that input.
        for (ui64 taskId : it->second.Tasks) {
            Tasks[taskId].Start = start;
            Pipelines[start].Tasks.push_back(taskId);
            if (feedsBreaker) {
                Tasks[taskId].Finish = continuation;
                Pipelines[continuation].WaitingForInputTask = true;
            }
        }
        for (const auto& input : stage.GetInputs()) {
            const bool probe = stage.GetPipelineBreaker() == TStage::JOIN_BUILD &&
                input.GetInputIndex() != stage.GetBuildInputIndex();
            stack.push_back({input.GetStageIndex(), probe ? continuation : start, start != continuation && !probe});
        }
    }
    if (count != stages.size() || Pipelines.size() == 1) {
        return fallback("disconnected graph or no breakers");
    }

    // Children have larger indices. Resolve empty prerequisites before deciding
    // which tasks should be created suspended.
    for (size_t i = Pipelines.size() - 1; i > 0; --i) {
        const auto& pipeline = Pipelines[i];
        if (!pipeline.WaitingForInputTask && !pipeline.Dependencies) {
            --Pipelines[pipeline.Continuation].Dependencies;
        }
    }
    for (auto& task : graph.GetTasks()) {
        task.Meta.CreateSuspended = !IsReady(task.Id);
    }
    YDB_LOG_DEBUG("Prepared query pipelines", {"pipelines", Pipelines.size()});
    return true;
}

bool TKqpPipelineScheduler::IsReady(ui64 taskId) const {
    return Pipelines[Tasks[taskId].Start].Dependencies == 0;
}

TVector<ui64> TKqpPipelineScheduler::OnTaskFinished(ui64 taskId) {
    TVector<ui64> ready;
    size_t index = Tasks[taskId].Finish;
    if (!index || !Pipelines[index].WaitingForInputTask) {
        return ready;
    }
    Pipelines[index].WaitingForInputTask = false;
    while (index && !Pipelines[index].WaitingForInputTask && !Pipelines[index].Dependencies) {
        YDB_LOG_DEBUG("Query pipeline finished", {"pipeline", index});
        index = Pipelines[index].Continuation;
        auto& next = Pipelines[index];
        if (--next.Dependencies == 0) {
            YDB_LOG_DEBUG("Query pipeline ready", {"pipeline", index});
            ready.insert(ready.end(), next.Tasks.begin(), next.Tasks.end());
        }
    }
    return ready;
}

} // namespace NKikimr::NKqp
