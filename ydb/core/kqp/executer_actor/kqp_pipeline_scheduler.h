#pragma once

#include <util/generic/vector.h>

namespace NKikimr::NKqp {

class TKqpTasksGraph;

// Pipelines are numbered from the result towards the leaves. Each prerequisite
// has one continuation because the physical stage graph must be a tree.
class TKqpPipelineScheduler {
public:
    // Called once, before serialization. On fallback the graph is unchanged.
    bool Prepare(TKqpTasksGraph& graph);
    bool IsReady(ui64 taskId) const;
    TVector<ui64> OnTaskFinished(ui64 taskId);

private:
    struct TPipeline {
        size_t Continuation = 0;
        size_t Dependencies = 0;
        bool WaitingForInputTask = false;
        TVector<ui64> Tasks;
    };

    struct TTask {
        size_t Start = 0;
        size_t Finish = 0; // Zero means this task cannot release a continuation.
    };

    TVector<TPipeline> Pipelines;
    TVector<TTask> Tasks;
};

} // namespace NKikimr::NKqp
