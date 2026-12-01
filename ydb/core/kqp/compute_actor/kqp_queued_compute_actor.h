#pragma once

#include "kqp_compute_actor.h"
#include "kqp_compute_task_queue.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/kqp/runtime/kqp_compute.h>
#include <ydb/library/yql/dq/actors/compute/dq_sync_compute_actor_base.h>

#include <deque>
#include <exception>
#include <optional>

namespace NKikimr::NKqp {

// The endpoint of a pure compute task whose TaskRunner->Run() is executed by the anonymous compute actors.
//
// It keeps everything a compute actor owns (channels, stats, memory quota, the executer protocol), only the Run()
// step leaves the actor: DoExecuteImpl() puts the run into the node queue, a worker executes it and sends
// TEvRunFinished back, the outputs are processed here. While a run is in flight the task runner belongs to the
// worker, so every other event is deferred and replayed after TEvRunFinished. The abort and the timeout don't wait
// for a run that is still in the queue: it's cancelled and the event is handled at once.
class TKqpQueuedComputeActor : public NYql::NDq::TDqSyncComputeActorBase<TKqpQueuedComputeActor> {
    using TBase = NYql::NDq::TDqSyncComputeActorBase<TKqpQueuedComputeActor>;

public:
    struct TEvRunFinished : public NActors::TEventLocal<TEvRunFinished,
        // far from the TDqComputeActorBase private events, which start at the beginning of ES_PRIVATE
        EventSpaceBegin(NActors::TEvents::ES_PRIVATE) + 512>
    {
        NYql::NDq::ERunStatus Status = NYql::NDq::ERunStatus::PendingInput;
        std::exception_ptr Error;
    };

    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::KQP_COMPUTE_ACTOR;
    }

    TKqpQueuedComputeActor(const TActorId& executerId, ui64 txId, NYql::NDqProto::TDqTask* task,
        NYql::NDq::IDqAsyncIoFactory::TPtr asyncIoFactory,
        const NYql::NDq::TComputeRuntimeSettings& settings, const NYql::NDq::TComputeMemoryLimits& memoryLimits,
        NWilson::TTraceId traceId, TIntrusivePtr<NActors::TProtoArenaHolder> arena,
        const std::optional<TKqpFederatedQuerySetup>& federatedQuerySetup, const TGUCSettings::TPtr& GUCSettings,
        NComputeActor::TKqpComputeTaskQueuePtr queue,
        TIntrusiveConstPtr<NACLib::TUserToken> userToken,
        const TString& database);

    void DoBootstrap();

    STFUNC(StateFunc);

    void FillExtraStats(NYql::NDqProto::TDqComputeActorStats* dst, bool last);

protected:
    void DoExecuteImpl() override;

    void CheckRunStatus() override;

private:
    void PassAway() override;

    void ProcessEvent(TAutoPtr<NActors::IEventHandle>& ev);

    void ProcessDeferred();

    void HandleRunFinished(TEvRunFinished::TPtr& ev);

    void SubmitRun();
    void EnqueueRun();

    static bool IsTerminationEvent(NActors::IEventHandle& ev);

    bool IsDebugLogEnabled(const NActors::TActorSystem* actorSystem);

private:
    NMiniKQL::TKqpScanComputeContext ComputeCtx;
    const std::optional<TKqpFederatedQuerySetup> FederatedQuerySetup;
    const TMaybe<ui8> ArrayBufferMinFillPercentage;
    TIntrusiveConstPtr<NACLib::TUserToken> UserToken;
    const TString Database;
    const NComputeActor::TKqpComputeTaskQueuePtr Queue;

    // DoExecuteImpl() decided to run, the run is submitted after the current event handler returns: the base
    // DoExecute() still touches the task runner after DoExecuteImpl() (memory shrink, stats)
    bool PendingSubmit = false;
    // the run is in the queue or on a worker
    bool RunInFlight = false;
    // the run in flight, to cancel it while no worker has taken it
    NComputeActor::IKqpComputeRunPtr QueuedRun;
    bool InStateFunc = false;
    bool PassedAway = false;
    TMaybe<NYql::NDq::EResumeSource> LastPollResult;
    std::deque<TAutoPtr<NActors::IEventHandle>> Deferred;
};

// Eligible tasks: pure compute (no meta, no sources/sinks/transforms, no checkpoints, no watermarks, no WASM),
// channels v2, not suspended. The factory checks the rest (HDRF accounting, the pool).
bool IsKqpQueuedComputeTask(const NYql::NDqProto::TDqTask& task);

NActors::IActor* CreateKqpQueuedComputeActor(const TActorId& executerId, ui64 txId, NYql::NDqProto::TDqTask* task,
    NYql::NDq::IDqAsyncIoFactory::TPtr asyncIoFactory,
    const NYql::NDq::TComputeRuntimeSettings& settings, const NYql::NDq::TComputeMemoryLimits& memoryLimits,
    NWilson::TTraceId traceId, TIntrusivePtr<NActors::TProtoArenaHolder> arena,
    const std::optional<TKqpFederatedQuerySetup>& federatedQuerySetup, const TGUCSettings::TPtr& GUCSettings,
    NComputeActor::TKqpComputeTaskQueuePtr queue,
    TIntrusiveConstPtr<NACLib::TUserToken> userToken,
    const TString& database);

} // namespace NKikimr::NKqp
