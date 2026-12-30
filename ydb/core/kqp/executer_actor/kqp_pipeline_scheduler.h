#pragma once

#include <util/generic/vector.h>

#include <optional>

namespace NKikimr::NKqp {

class TKqpTasksGraph;

// Pipelines are numbered from the result towards the leaves. Each prerequisite
// has one continuation because the physical stage graph must be a tree.
class TKqpPipelineScheduler {
public:
    // Called once, before serialization. On fallback the graph is unchanged.
    bool Prepare(TKqpTasksGraph& graph);
    bool IsReady(ui64 taskId) const;
    TVector<ui64> OnScanFinished(ui64 taskId);
    TVector<ui64> OnTaskFinished(ui64 taskId);

private:
    struct TPipeline {
        size_t Continuation = 0;
        size_t Dependencies = 0;
        bool WaitingForInputTask = false;
        std::optional<size_t> Probe; // Build pipelines of the same join share the probe scans.
        TVector<ui64> Tasks;
    };

    struct TTask {
        size_t Finish = 0; // Zero means this task cannot release a continuation.
        size_t ScanFinish = 0; // A fused build scan releases the join's probe independently.
        bool DeferProbeScan = false;
        bool Ready = false;
    };

    void Activate(size_t pipeline, TVector<ui64>* newlyReady = nullptr);
    void FinishInput(size_t pipeline, TVector<ui64>& ready);

    TVector<TPipeline> Pipelines;
    TVector<TVector<ui64>> ProbeScans;
    TVector<TTask> Tasks;
};

} // namespace NKikimr::NKqp
