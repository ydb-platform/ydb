#pragma once

#include <ydb/library/yql/dq/actors/compute/dq_compute_actor_async_io.h>
#include <ydb/library/yql/dq/actors/dq_events_ids.h>
#include <ydb/library/yql/dq/actors/protos/dq_events.pb.h>
#include <ydb/library/yql/dq/common/dq_common.h>
#include <ydb/library/yql/dq/actors/compute/dq_checkpoints_states.h>
#include <ydb/library/yql/dq/runtime/dq_async_stats.h>
#include <ydb/library/yql/dq/runtime/dq_channel_service.h>
#include <ydb/library/yql/dq/runtime/dq_tasks_runner.h>
#include <ydb/library/yql/dq/runtime/dq_transport.h>
#include <yql/essentials/public/issue/yql_issue.h>
#include <yql/essentials/public/issue/yql_issue_message.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/log.h>
#include <util/generic/bitops.h>

namespace NYql {
namespace NDq {

namespace TEvDqCompute {
    struct TEvState : public NActors::TEventPB<TEvState, NDqProto::TEvComputeActorState, TDqComputeEvents::EvState> {};
    struct TEvNodeState : public NActors::TEventPB<TEvNodeState, NDqProto::TEvNodeState, TDqComputeEvents::EvNodeState> {};
    struct TEvStateRequest : public NActors::TEventPB<TEvStateRequest, NDqProto::TEvComputeStateRequest, TDqComputeEvents::EvStateRequest> {};

    struct TEvChannelsInfo : public NActors::TEventPB<TEvChannelsInfo, NDqProto::TEvChannelsInfo,
        TDqComputeEvents::EvChannelsInfo> {};

    struct TEvChannelData : public NActors::TEventPB<TEvChannelData, NDqProto::TEvComputeChannelData,
        TDqComputeEvents::EvChannelData> {};

    struct TEvChannelDataAck : public NActors::TEventPB<TEvChannelDataAck, NDqProto::TEvComputeChannelDataAck,
        TDqComputeEvents::EvChannelDataAck> {};

    // todo: make it private
    struct TEvRetryChannelData : public NActors::TEventLocal<TEvRetryChannelData, TDqComputeEvents::EvRetryChannelData> {
        TEvRetryChannelData(ui64 channelId, ui64 fromSeqNo, ui64 toSeqNo)
            : ChannelId(channelId)
            , FromSeqNo(fromSeqNo)
            , ToSeqNo(toSeqNo) {}

        const ui64 ChannelId;
        const ui64 FromSeqNo;
        const ui64 ToSeqNo;
    };

    // todo: make it private
    struct TEvRetryChannelDataAck : public NActors::TEventLocal<TEvRetryChannelDataAck, TDqComputeEvents::EvRetryChannelDataAck> {
        TEvRetryChannelDataAck(ui64 channelId, ui64 fromSeqNo, ui64 toSeqNo)
            : ChannelId(channelId)
            , FromSeqNo(fromSeqNo)
            , ToSeqNo(toSeqNo) {}

        const ui64 ChannelId;
        const ui64 FromSeqNo;
        const ui64 ToSeqNo;
    };

    struct TEvRun : public NActors::TEventPB<TEvRun, NDqProto::TEvRun, TDqComputeEvents::EvRun> {};

    struct TEvNewCheckpointCoordinator : public NActors::TEventPB<TEvNewCheckpointCoordinator,
        NDqProto::TEvNewCheckpointCoordinator, TDqComputeEvents::EvNewCheckpointCoordinator> {

        TEvNewCheckpointCoordinator() = default;

        TEvNewCheckpointCoordinator(ui64 generation, TString graphId) {
            Record.SetGeneration(generation);
            Record.SetGraphId(std::move(graphId));
        }
    };

    struct TEvNewCheckpointCoordinatorAck : public NActors::TEventPB<TEvNewCheckpointCoordinatorAck,
        NDqProto::TEvNewCheckpointCoordinatorAck, TDqComputeEvents::EvNewCheckpointCoordinatorAck> {

        TEvNewCheckpointCoordinatorAck() = default;
    };

    struct TEvInjectCheckpoint : public NActors::TEventPB<TEvInjectCheckpoint,
        NDqProto::TEvInjectCheckpoint, TDqComputeEvents::EvInjectCheckpoint> {

        TEvInjectCheckpoint() = default;

        TEvInjectCheckpoint(ui64 id, ui64 generation, NDqProto::ECheckpointType type) {
            Record.MutableCheckpoint()->SetId(id);
            Record.MutableCheckpoint()->SetGeneration(generation);
            Record.MutableCheckpoint()->SetType(type);
            Record.SetGeneration(generation);
        }
    };

    struct TEvSaveTaskState : public NActors::TEventLocal<TEvSaveTaskState, TDqComputeEvents::EvSaveTaskState> {
        TEvSaveTaskState(TString graphId, ui64 taskId, NDqProto::TCheckpoint checkpoint)
            : GraphId(std::move(graphId))
            , TaskId(taskId)
            , Checkpoint(std::move(checkpoint))
        {}

        const TString GraphId;
        const ui64 TaskId;
        const NDqProto::TCheckpoint Checkpoint;
        TComputeActorState State;
    };

    struct TEvSaveTaskStateResult : public NActors::TEventPB<TEvSaveTaskStateResult,
        NDqProto::TEvSaveTaskStateResult, TDqComputeEvents::EvSaveTaskStateResult> {};

    struct TEvCommitState : public NActors::TEventPB<TEvCommitState,
        NDqProto::TEvCommitState, TDqComputeEvents::EvCommitState> {

        TEvCommitState() = default;

        TEvCommitState(ui64 checkpointId, ui64 checkpointGeneration, ui64 coordinatorGeneration) {
            Record.MutableCheckpoint()->SetId(checkpointId);
            Record.MutableCheckpoint()->SetGeneration(checkpointGeneration);
            Record.SetGeneration(coordinatorGeneration);
        }
    };

    struct TEvStateCommitted : public NActors::TEventPB<TEvStateCommitted,
        NDqProto::TEvStateCommitted, TDqComputeEvents::EvStateCommitted> {

        TEvStateCommitted() = default;

        TEvStateCommitted(ui64 id, ui64 generation, ui64 taskId) {
            Record.MutableCheckpoint()->SetId(id);
            Record.MutableCheckpoint()->SetGeneration(generation);
            Record.SetTaskId(taskId);
        }
    };

    struct TEvRestoreFromCheckpoint : public NActors::TEventPB<TEvRestoreFromCheckpoint,
        NDqProto::TEvRestoreFromCheckpoint, TDqComputeEvents::EvRestoreFromCheckpoint> {

        TEvRestoreFromCheckpoint() = default;

        TEvRestoreFromCheckpoint(ui64 checkpointId, ui64 checkpointGeneration, ui64 coordinatorGeneration) {
            Init(checkpointId, checkpointGeneration, coordinatorGeneration);
            Record.MutableStateLoadPlan()->SetStateType(NDqProto::NDqStateLoadPlan::STATE_TYPE_OWN); // default
        }

        TEvRestoreFromCheckpoint(ui64 checkpointId, ui64 checkpointGeneration, ui64 coordinatorGeneration, const NDqProto::NDqStateLoadPlan::TTaskPlan& taskPlan) {
            Init(checkpointId, checkpointGeneration, coordinatorGeneration);
            *Record.MutableStateLoadPlan() = taskPlan;
        }

    private:
        void Init(ui64 checkpointId, ui64 checkpointGeneration, ui64 coordinatorGeneration) {
            Record.MutableCheckpoint()->SetId(checkpointId);
            Record.MutableCheckpoint()->SetGeneration(checkpointGeneration);
            Record.SetGeneration(coordinatorGeneration);
        }
    };

    struct TEvRestoreFromCheckpointResult : public NActors::TEventPB<TEvRestoreFromCheckpointResult,
        NDqProto::TEvRestoreFromCheckpointResult, TDqComputeEvents::EvRestoreFromCheckpointResult> {
        using TBaseEventPB = NActors::TEventPB<TEvRestoreFromCheckpointResult, NDqProto::TEvRestoreFromCheckpointResult, TDqComputeEvents::EvRestoreFromCheckpointResult>;

        using TBaseEventPB::TBaseEventPB;

        TEvRestoreFromCheckpointResult(
            const NDqProto::TCheckpoint& checkpoint,
            ui64 taskId,
            NDqProto::TEvRestoreFromCheckpointResult::ERestoreStatus status,
            const NYql::TIssues& issues) {
            Record.MutableCheckpoint()->CopyFrom(checkpoint);
            Record.SetTaskId(taskId);
            Record.SetStatus(status);
            NYql::IssuesToMessage(issues, Record.MutableIssues());
        }
    };

    struct TEvGetTaskState : public NActors::TEventLocal<TEvGetTaskState, TDqComputeEvents::EvGetTaskState> {
        TEvGetTaskState(TString graphId, const std::vector<ui64>& taskIds, NDqProto::TCheckpoint checkpoint, ui64 generation)
            : GraphId(std::move(graphId))
            , TaskIds(taskIds)
            , Checkpoint(std::move(checkpoint))
            , Generation(generation) {}

        const TString GraphId;
        const std::vector<ui64> TaskIds;
        const NDqProto::TCheckpoint Checkpoint;
        const ui64 Generation;
    };

    struct TEvGetTaskStateResult : public NActors::TEventLocal<TEvGetTaskStateResult, TDqComputeEvents::EvGetTaskStateResult> {
        TEvGetTaskStateResult(NDqProto::TCheckpoint checkpoint, TIssues issues, ui64 generation)
            : Checkpoint(std::move(checkpoint))
            , Issues(std::move(issues))
            , Generation(generation) {}

        const NDqProto::TCheckpoint Checkpoint;
        std::vector<TComputeActorState> States;
        const TIssues Issues;
        const ui64 Generation;
    };

    struct TEvChannelDiscoveryV2 : public NActors::TEventPB<TEvChannelDiscoveryV2, NDqProto::TEvChannelDiscoveryV2,
        TDqComputeEvents::EvChannelDiscoveryV2> {};

    struct TEvChannelDataV2 : public NActors::TEventPB<TEvChannelDataV2, NDqProto::TEvChannelDataV2,
        TDqComputeEvents::EvChannelDataV2> {};

    struct TEvChannelAckV2 : public NActors::TEventPB<TEvChannelAckV2, NDqProto::TEvChannelAckV2,
        TDqComputeEvents::EvChannelAckV2> {};

    struct TEvChannelUpdateV2 : public NActors::TEventPB<TEvChannelUpdateV2, NDqProto::TEvChannelUpdateV2,
        TDqComputeEvents::EvChannelUpdateV2> {};
};

struct TDqExecutionSettings {
    struct TFlowControl {
        ui64 MaxOutputChunkSize = 2_MB;
        float InFlightBytesOvercommit = 1.5f;

        TDuration OutputChannelDeliveryInterval = TDuration::Seconds(30);
        TDuration OutputChannelRetryInterval = TDuration::MilliSeconds(500);
    };

    TFlowControl FlowControl;

    void Reset() {
        FlowControl = TFlowControl();
    }
};

const TDqExecutionSettings& GetDqExecutionSettings();
TDqExecutionSettings& GetDqExecutionSettingsForTests();

struct TReportStatsSettings {
    // Min interval between stats messages.
    TDuration MinInterval;
    // Max interval to sent stats in case of no activity.
    TDuration MaxInterval;
    // Do not send stats right after the start: the first message is sent after MinInterval.
    bool DelayFirstReport = false;
};

inline TCollectStatsLevel StatsModeToCollectStatsLevel(NDqProto::EDqStatsMode statsMode) {
         if (statsMode >= NDqProto::DQ_STATS_MODE_PROFILE) return TCollectStatsLevel::Profile;
    else if (statsMode >= NDqProto::DQ_STATS_MODE_FULL)    return TCollectStatsLevel::Full;
    else if (statsMode >= NDqProto::DQ_STATS_MODE_BASIC)   return TCollectStatsLevel::Basic;
    else                                                   return TCollectStatsLevel::None;
}

struct TComputeRuntimeSettings {
    TMaybe<TDuration> Timeout;
    NDqProto::EDqStatsMode StatsMode = NDqProto::DQ_STATS_MODE_NONE;
    TMaybe<TReportStatsSettings> ReportStatsSettings;

    bool FailOnUndelivery = true;
    bool UseSpilling = false;
    arrow::MemoryPool* BlockHashShuffleFastPathPool = nullptr;

    std::function<void(bool success, const TIssues& issues)> TerminateHandler;
    TMaybe<NDqProto::TRlPath> RlPath;

    i64 AsyncInputPushLimit = std::numeric_limits<i64>::max();

    bool WithProgressStats = false;

    inline bool CollectNone() const {
        return StatsMode <= NDqProto::DQ_STATS_MODE_NONE;
    }

    inline bool CollectBasic() const {
        return StatsMode >= NDqProto::DQ_STATS_MODE_BASIC;
    }

    inline bool CollectFull() const {
        return StatsMode >= NDqProto::DQ_STATS_MODE_FULL;
    }

    inline bool CollectProfile() const {
        return StatsMode >= NDqProto::DQ_STATS_MODE_PROFILE;
    }

    inline TCollectStatsLevel GetCollectStatsLevel() const {
        return StatsModeToCollectStatsLevel(StatsMode);
    }

    std::shared_ptr<NYql::NDq::IDqChannelService> ChannelService;
};

struct TGuaranteeQuotaManager : public IMemoryQuotaManager {

    TGuaranteeQuotaManager(ui64 limit, ui64 guarantee, ui64 step = 1_MB, ui64 quota = 0)
        : Limit(limit), Guarantee(guarantee), Step(step), Quota(quota) {
        Y_ABORT_UNLESS(Limit >= Guarantee);
        Y_ABORT_UNLESS(Limit >= Quota);
        Y_ABORT_UNLESS(IsPowerOf2(Step), "the allocation step must be a power of two"); // it is used as an alignment mask
        MaxMemorySize = Limit;
    }

    bool AllocateQuota(ui64 memorySize, bool isOptional) override {
        if (Quota + memorySize > Limit) {
            ui64 delta = Quota + memorySize - Limit;
            ui64 alignMask = Step - 1;
            delta = (delta + alignMask) & ~alignMask;

            // the parent decides on optional growth as well, it knows its target exactly
            if (!AllocateExtraQuota(delta, isOptional)) {
                return false;
            }

            Limit += delta;
            if (MaxMemorySize < Limit) {
                MaxMemorySize = Limit;
            }
        }

        Quota += memorySize;
        return true;
    }

    i64 GetMemoryAvailability() const override {
        return CombineMemoryAvailability(static_cast<i64>(Limit - Quota), GetExtraMemoryAvailability());
    }

    void FreeQuota(ui64 memorySize) override {
        Y_ABORT_UNLESS(Quota >= memorySize);
        Quota -= memorySize;
        ui64 delta = Limit - std::max(Quota, Guarantee);
        if (delta >= Step) {
            ui64 alignMask = Step - 1;
            delta &= ~alignMask;
            FreeExtraQuota(delta);
            Limit -= delta;
        }
    }

    ui64 GetCurrentQuota() const override {
        return Quota;
    }

    ui64 GetMaxMemorySize() const override {
        return MaxMemorySize;
    };

    TString MemoryConsumptionDetails() const override {
        return TString();
    }

    // isOptional: see IMemoryQuotaManager::AllocateQuota, the parent may refuse an optional delta it could grant
    virtual bool AllocateExtraQuota(ui64 /* extraSize */, bool /* isOptional */) {
        return false;
    }

    virtual void FreeExtraQuota(ui64) {
    }

    // How much more the parent could grant (same sign semantics as GetMemoryAvailability).
    // Default 0 mirrors AllocateExtraQuota() == false: never over target, nothing beyond Limit.
    virtual i64 GetExtraMemoryAvailability() const {
        return 0;
    }

    ui64 Limit;     // current consumption (Quota + leftover from allocation chunk)
    ui64 Guarantee; // do not free memory below this value even if Quota == 0
    ui64 Step;      // allocation chunk size
    ui64 Quota;     // current value
    ui64 MaxMemorySize; // usage peak for statistics
};

struct TComputeMemoryLimits {
    ui64 ChannelBufferSize = 0;
    ui64 MkqlLightProgramMemoryLimit = 0; // Limit for light program.
    ui64 MkqlHeavyProgramMemoryLimit = 0; // Limit for heavy program.
    ui64 MkqlProgramHardMemoryLimit = 0; // Limit that stops program execution if reached.

    ui64 MinMemAllocSize = 30_MB;
    ui64 MinMemFreeSize = 30_MB;
    ui64 OutputChunkMaxSize = GetDqExecutionSettings().FlowControl.MaxOutputChunkSize;
    ui64 ChunkSizeLimit = 48_MB;
    TMaybe<ui8> ArrayBufferMinFillPercentage; // Used by DqOutputHashPartitionConsumer and DqOutputChannel
    TMaybe<size_t> BufferPageAllocSize;

    IMemoryQuotaManager::TPtr MemoryQuotaManager;
    IMemoryQuotaManager::TPtr ChannelQuotaManager;
    IMemoryQuotaManager::TPtr ArrowQuotaManager; // Shared by the query's compute actors on this node.

    // Bind the compute actor memory quota to the memory hungry operators (DqHashCombine, DqHashAggregate,
    // DqBlockHashJoin), see IDqOperatorMemoryQuota. Off: operators use the allocator heuristics only.
    bool EnableOperatorMemoryQuota = false;
    bool EnableArrowQuotedAllocator = false;
};

using TTaskRunnerFactory = std::function<
    TIntrusivePtr<IDqTaskRunner>(std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> alloc, const TDqTaskSettings& task, NDqProto::EDqStatsMode statsMode, const TLogFunc& logFunc)
>;

void FillAsyncStats(NDqProto::TDqAsyncBufferStats& proto, TDqAsyncStats stats);

void FillTaskRunnerStats(ui64 taskId, ui32 stageId, const TDqTaskRunnerStats& taskStats,
    NDqProto::TDqTaskStats* protoTask, TCollectStatsLevel level);

NActors::IActor* CreateDqComputeActor(const NActors::TActorId& executerId, const TTxId& txId, NDqProto::TDqTask* task,
    IDqAsyncIoFactory::TPtr asyncIoFactory, const NKikimr::NMiniKQL::IFunctionRegistry* functionRegistry,
    const TComputeRuntimeSettings& settings, const TComputeMemoryLimits& memoryLimits,
    const TTaskRunnerFactory& taskRunnerFactory,
    ::NMonitoring::TDynamicCounterPtr taskCounters = nullptr);

} // namespace NDq
} // namespace NYql
