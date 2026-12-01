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

class TKqpQueuedComputeActor : public NYql::NDq::TDqSyncComputeActorBase<TKqpQueuedComputeActor> {
    using TBase = NYql::NDq::TDqSyncComputeActorBase<TKqpQueuedComputeActor>;

public:
    struct TEvRunFinished : public NActors::TEventLocal<TEvRunFinished,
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

    bool PendingSubmit = false;
    bool RunInFlight = false;
    NComputeActor::IKqpComputeRunPtr QueuedRun;
    bool InStateFunc = false;
    bool PassedAway = false;
    TMaybe<NYql::NDq::EResumeSource> LastPollResult;
    std::deque<TAutoPtr<NActors::IEventHandle>> Deferred;
};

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
