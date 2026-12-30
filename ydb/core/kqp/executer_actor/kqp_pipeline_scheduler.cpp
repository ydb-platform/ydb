#include "kqp_pipeline_scheduler.h"
#include "kqp_tasks_graph.h"

#include <ydb/core/protos/kqp_physical_types.pb.h>
#include <ydb/library/actors/core/log.h>

#include <util/generic/hash.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::KQP_EXECUTER

namespace NKikimr::NKqp {

namespace {

bool IsLeafScan(const NKqpProto::TKqpPhyStage& stage) {
    if (stage.InputsSize() || stage.SinksSize()) {
        return false;
    }
    if (stage.SourcesSize()) {
        return stage.SourcesSize() == 1 && stage.GetSources(0).HasReadRangesSource();
    }
    if (stage.TableOpsSize() != 1) {
        return false;
    }
    const auto& op = stage.GetTableOps(0);
    return op.HasReadOlapRange() || op.HasReadRange() || op.HasReadRanges();
}

} // namespace

bool TKqpPipelineScheduler::Prepare(TKqpTasksGraph& graph) {
    using TStage = NKqpProto::TKqpPhyStage;
    using TMode = NKqpProto::TPartialQueryExecution;
    const auto& stages = graph.GetStagesInfo();
    if (stages.empty() || graph.GetMeta().CreateSuspended) {
        return false;
    }
    const auto& first = stages.begin()->second;
    const auto& tx = first.Meta.Tx.Body;
    const auto mode = tx->GetPartialQueryExecutionMode();
    if (mode != TMode::PIPELINED && mode != TMode::LOOKAHEAD) {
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
        std::optional<size_t> Probe = std::nullopt;
    };
    TVector<TVisit> stack{{tx->GetResults(0).GetConnection().GetStageIndex(), 0}};
    TVector<bool> visited(stages.size());
    size_t count = 0;
    Pipelines.emplace_back();
    Tasks.resize(graph.GetTasks().size() + 1);
    while (!stack.empty()) {
        const auto [index, continuation, feedsBreaker, probe] = stack.back();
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
        const auto addPrerequisite = [&](std::optional<ui32> inputStage) {
            const size_t pipeline = Pipelines.size();
            Pipelines.emplace_back().Continuation = continuation;
            ++Pipelines[continuation].Dependencies;
            if (inputStage) {
                stack.push_back({*inputStage, pipeline, true});
            }
            return pipeline;
        };
        const auto& stage = tx->GetStages(index);
        std::optional<size_t> start = continuation;
        bool earlyScan = false;
        bool deferProbeScan = false;
        switch (stage.GetPipelineBreaker()) {
            case TStage::NONE:
                // Follow the probe through streaming stages, stopping at any
                // nested breaker. Only a leaf read can start ahead of its peers.
                earlyScan = probe && IsLeafScan(stage);
                for (const auto& input : stage.GetInputs()) {
                    stack.push_back({input.GetStageIndex(), continuation, false, probe});
                }
                break;
            case TStage::JOIN_SCAN_BUILD: {
                if (stage.InputsSize() != 1 || stage.BuildInputIndicesSize() || stage.SourcesSize() ||
                    stage.SinksSize() || stage.TableOpsSize() != 1 || !stage.GetTableOps(0).HasReadOlapRange()) {
                    return fallback("invalid embedded build scan");
                }
                // Run the join immediately to read its own build side. The
                // external probe waits for scan completion, not task completion.
                start = addPrerequisite(std::nullopt);
                auto& build = Pipelines[*start];
                build.WaitingForInputTask = !it->second.Tasks.empty();
                if (mode == TMode::LOOKAHEAD) {
                    build.Probe = ProbeScans.size();
                    ProbeScans.emplace_back();
                }
                stack.push_back({stage.GetInputs(0).GetStageIndex(), continuation, false, build.Probe});
                break;
            }
            case TStage::JOIN_BUILD: {
                THashMap<ui32, ui32> inputs;
                for (const auto& input : stage.GetInputs()) {
                    if (!inputs.emplace(input.GetInputIndex(), input.GetStageIndex()).second) {
                        return fallback("duplicate join input");
                    }
                }
                std::optional<size_t> joinProbe;
                if (mode == TMode::LOOKAHEAD && stage.BuildInputIndicesSize() < inputs.size()) {
                    joinProbe = ProbeScans.size();
                    ProbeScans.emplace_back();
                }
                for (ui32 build : stage.GetBuildInputIndices()) {
                    auto input = inputs.find(build);
                    if (input == inputs.end()) {
                        return fallback("missing or duplicate build input");
                    }
                    start = addPrerequisite(input->second);
                    Pipelines[*start].Probe = joinProbe;
                    inputs.erase(input);
                }
                if (!stage.BuildInputIndicesSize() || inputs.size() > 1) {
                    return fallback("ambiguous build inputs");
                }
                // Each build releases one dependency. The shared consumer must
                // be able to drain any build, even if another is still suspended.
                if (stage.BuildInputIndicesSize() > 1) {
                    start.reset();
                }
                if (!inputs.empty()) {
                    stack.push_back({inputs.begin()->second, continuation, false, joinProbe});
                } else {
                    // The join must drain its builds. Delay only the embedded
                    // probe scan until the join asks for the first probe row.
                    deferProbeScan = mode == TMode::PIPELINED;
                }
                break;
            }
            case TStage::FINAL_AGGREGATION:
                if (stage.InputsSize() != 1) {
                    return fallback("ambiguous aggregation input");
                }
                start = addPrerequisite(stage.GetInputs(0).GetStageIndex());
                break;
            default:
                return fallback("GraceJoin or unsupported stage");
        }

        // Only a direct input to the breaker can release its continuation.
        // A nested breaker may itself be that input.
        for (ui64 taskId : it->second.Tasks) {
            Tasks[taskId].DeferProbeScan = deferProbeScan;
            if (earlyScan) {
                ProbeScans[*probe].push_back(taskId);
            } else if (start) {
                Pipelines[*start].Tasks.push_back(taskId);
            } else {
                Tasks[taskId].Ready = true;
            }
            if (stage.GetPipelineBreaker() == TStage::JOIN_SCAN_BUILD) {
                if (!graph.GetTask(taskId).Meta.ScanTask) {
                    return fallback("embedded build has no scan actor");
                }
                Tasks[taskId].ScanFinish = *start;
            }
            if (feedsBreaker) {
                Tasks[taskId].Finish = continuation;
                Pipelines[continuation].WaitingForInputTask = true;
            }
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
    for (size_t i = 0; i < Pipelines.size(); ++i) {
        if (!Pipelines[i].Dependencies) {
            Activate(i);
        }
    }
    for (auto& task : graph.GetTasks()) {
        task.Meta.CreateSuspended = !IsReady(task.Id);
        task.Meta.NotifyScanFinished = Tasks[task.Id].ScanFinish != 0;
        task.Meta.DeferProbeScan = task.Meta.ScanTask && Tasks[task.Id].DeferProbeScan;
    }
    YDB_LOG_DEBUG("Prepared query pipelines", {"pipelines", Pipelines.size()});
    return true;
}

bool TKqpPipelineScheduler::IsReady(ui64 taskId) const {
    return Tasks[taskId].Ready;
}

void TKqpPipelineScheduler::Activate(size_t index, TVector<ui64>* newlyReady) {
    const auto release = [&](const TVector<ui64>& tasks) {
        for (ui64 taskId : tasks) {
            Tasks[taskId].Ready = true;
        }
        if (newlyReady) {
            newlyReady->insert(newlyReady->end(), tasks.begin(), tasks.end());
        }
    };
    const auto& pipeline = Pipelines[index];
    release(pipeline.Tasks);
    if (pipeline.Probe) {
        // The first runnable build starts the scans exactly once. This does
        // not release the continuation or any of its own lookahead scans.
        auto& scans = ProbeScans[*pipeline.Probe];
        release(scans);
        scans.clear();
    }
}

TVector<ui64> TKqpPipelineScheduler::OnScanFinished(ui64 taskId) {
    TVector<ui64> ready;
    FinishInput(Tasks[taskId].ScanFinish, ready);
    return ready;
}

TVector<ui64> TKqpPipelineScheduler::OnTaskFinished(ui64 taskId) {
    // A successful task may have short-circuited before the scan finished.
    auto ready = OnScanFinished(taskId);
    FinishInput(Tasks[taskId].Finish, ready);
    return ready;
}

void TKqpPipelineScheduler::FinishInput(size_t index, TVector<ui64>& ready) {
    if (!index || !Pipelines[index].WaitingForInputTask) {
        return;
    }
    Pipelines[index].WaitingForInputTask = false;
    while (index && !Pipelines[index].WaitingForInputTask && !Pipelines[index].Dependencies) {
        YDB_LOG_DEBUG("Query pipeline finished", {"pipeline", index});
        index = Pipelines[index].Continuation;
        auto& next = Pipelines[index];
        if (--next.Dependencies == 0) {
            YDB_LOG_DEBUG("Query pipeline ready", {"pipeline", index});
            Activate(index, &ready);
        }
    }
}

} // namespace NKikimr::NKqp
