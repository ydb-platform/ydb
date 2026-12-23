#include "kqp_resource_estimation.h"

namespace NKikimr::NKqp {

using namespace NYql::NDqProto;
using namespace NKikimrConfig;



TTaskResourceEstimation BuildInitialTaskResources(const TDqTask& task, const TProgram& program) {
    TTaskResourceEstimation ret;
    const auto& opts = program.GetSettings();
    ret.TaskId = task.GetId();
    ret.ChannelBuffersCount += task.GetInputs().size() ? 1 : 0;
    ret.ChannelBuffersCount += task.GetOutputs().size() ? 1 : 0;
    ret.HeavyProgram = opts.GetHasMapJoin();
    return ret;
}

<<<<<<< HEAD
=======
void EstimateTaskResources(TTaskResourceEstimation& ret, const TTaskResourceEstimationParams& params, ui32 tasksCount) {
    ui64 totalChannels = std::max(tasksCount, (ui32)1) * std::max(ret.ChannelBuffersCount, (ui32)1);
    ui64 optimalChannelBufferSizeEstimation = totalChannels * params.ChannelBufferSize;

    optimalChannelBufferSizeEstimation = std::min(optimalChannelBufferSizeEstimation, params.MaxTotalChannelBuffersSize);

    ret.ChannelBufferMemoryLimit = std::max(params.MinChannelBufferSize, optimalChannelBufferSizeEstimation / totalChannels);

    if (ret.HeavyProgram) {
        ret.MkqlProgramMemoryLimit = params.MkqlHeavyProgramMemoryLimit / std::max(tasksCount, (ui32)1);
    } else {
        ret.MkqlProgramMemoryLimit = params.MkqlLightProgramMemoryLimit / std::max(tasksCount, (ui32)1);
    }

    ret.TotalMemoryLimit = ret.ChannelBuffersCount * ret.ChannelBufferMemoryLimit
        + ret.MkqlProgramMemoryLimit;
}

bool IsHeavyProgram(const TProgram& program) {
    const auto& opts = program.GetSettings();
    return opts.GetHasMapJoin() || opts.GetHasStateAggregation();
}

ui64 EstimateTaskElasticMemory(const TProgram& program, ui64 initialLimit, ui64 lightLimit, ui64 heavyLimit) {
    const ui64 expectedLimit = IsHeavyProgram(program) ? heavyLimit : lightLimit;
    return expectedLimit > initialLimit ? expectedLimit - initialLimit : 0;
}

>>>>>>> a60f40b875b ([KIKIMR-27292] Share stage programs and parameters across KQP compute tasks (#64282))
} // namespace NKikimr::NKqp
