#include "kqp_queued_compute_actor.h"

#include "kqp_compute_actor_impl.h"

#include <ydb/core/base/feature_flags.h>
#include <ydb/core/kqp/rm_service/kqp_rm_service.h>
#include <ydb/core/kqp/tracing/kqp_query_rendering.h>
#include <ydb/core/kqp/tracing/kqp_task_rendering.h>
#include <ydb/library/yql/dq/actors/compute/dq_compute_actor_checkpoints.h>
#include <ydb/library/yql/dq/comp_nodes/operator_memory_quota/dq_operator_memory_quota.h>
#include <ydb/services/udf_store/wasm/query_compartment_scope.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::KQP_TASKS_RUNNER

namespace NKikimr::NKqp {

using namespace NYql;
using namespace NYql::NDq;

namespace {

// One TaskRunner->Run() of a queued task, executed by an anonymous compute actor. The owner doesn't touch the task
// runner, its allocator or its memory quota till TEvRunFinished, it also keeps them alive. A run that no worker has
// taken yet can be cancelled by the owner (TKqpComputeTaskQueue::Cancel()), then nobody executes it. The queue drops a
// cancelled run lazily on a worker thread, so the owner releases its references first (Release()). A run object is
// queued only once, the next Run() of the task is a new object.
class TKqpComputeRun : public NComputeActor::IKqpComputeRun {
public:
    TKqpComputeRun(TIntrusivePtr<IDqTaskRunner> taskRunner, std::shared_ptr<NMiniKQL::TScopedAlloc> alloc,
        IDqOperatorMemoryQuota* operatorQuota, TActorSystem* actorSystem, const TActorId& owner)
        : TaskRunner(std::move(taskRunner))
        , Alloc(std::move(alloc))
        , OperatorQuota(operatorQuota)
        , ActorSystem(actorSystem)
        , Owner(owner)
    {
    }

    void Execute() override {
        auto ev = MakeHolder<TKqpQueuedComputeActor::TEvRunFinished>();
        {
            auto guard = Guard(*Alloc);
            TDqOperatorMemoryQuotaScope operatorQuotaScope(OperatorQuota);
            try {
                ev->Status = TaskRunner->Run();
            } catch (...) {
                ev->Error = std::current_exception();
            }
        }
        // the owner may pass away right after TEvRunFinished, the last references must be dropped on its thread
        TaskRunner.Reset();
        Alloc.reset();
        ActorSystem->Send(Owner, ev.Release());
    }

    // only for a cancelled run, on the owner's thread
    void Release() {
        TaskRunner.Reset();
        Alloc.reset();
    }

private:
    TIntrusivePtr<IDqTaskRunner> TaskRunner;
    std::shared_ptr<NMiniKQL::TScopedAlloc> Alloc;
    IDqOperatorMemoryQuota* const OperatorQuota;
    TActorSystem* const ActorSystem;
    const TActorId Owner;
};

} // namespace

bool IsKqpQueuedComputeTask(const NDqProto::TDqTask& task) {
    if (task.HasMeta() || task.HasMetaId() || task.GetCreateSuspended() || task.GetDqChannelVersion() < 2u) {
        return false;
    }
    if (task.GetProgram().GetSettings().GetHasWatermarkGenerator()) {
        return false;
    }
    if (GetTaskCheckpointingMode(task) != NDqProto::CHECKPOINTING_MODE_DISABLED) {
        return false;
    }
    if (task.GetTaskParams().count(TString(NUdfStore::NWasm::WasmUdfModulesTaskParam))) {
        return false;
    }
    for (const auto& input : task.GetInputs()) {
        if (input.HasSource() || input.HasTransform()) {
            return false;
        }
        for (const auto& channel : input.GetChannels()) {
            if (channel.GetWatermarksMode() != NDqProto::WATERMARKS_MODE_DISABLED) {
                return false;
            }
        }
    }
    for (const auto& output : task.GetOutputs()) {
        if (output.HasSink() || output.HasEffects() || output.HasTransform()) {
            return false;
        }
        for (const auto& channel : output.GetChannels()) {
            if (channel.GetWatermarksMode() != NDqProto::WATERMARKS_MODE_DISABLED) {
                return false;
            }
        }
    }
    return true;
}

bool TKqpQueuedComputeActor::IsDebugLogEnabled(const TActorSystem* actorSystem) {
    auto* settings = actorSystem->LoggerSettings();
    return settings && settings->Satisfies(NActors::NLog::EPriority::PRI_DEBUG, NKikimrServices::KQP_TASKS_RUNNER);
}

TKqpQueuedComputeActor::TKqpQueuedComputeActor(
    const TActorId& executerId, ui64 txId, NDqProto::TDqTask* task, IDqAsyncIoFactory::TPtr asyncIoFactory,
    const TComputeRuntimeSettings& settings, const TComputeMemoryLimits& memoryLimits,
    NWilson::TTraceId traceId, TIntrusivePtr<NActors::TProtoArenaHolder> arena,
    const std::optional<TKqpFederatedQuerySetup>& federatedQuerySetup, const TGUCSettings::TPtr& GUCSettings,
    NComputeActor::TKqpComputeTaskQueuePtr queue,
    TIntrusiveConstPtr<NACLib::TUserToken> userToken,
    const TString& database
)
    : TBase(executerId, txId, task, std::move(asyncIoFactory), AppData()->FunctionRegistry, settings, memoryLimits, /* ownMemoryQuota = */ true, /* passExceptions = */ true, /*taskCounters = */ nullptr, std::move(traceId), std::move(arena), GUCSettings)
    , ComputeCtx(settings.StatsMode)
    , FederatedQuerySetup(federatedQuerySetup)
    , ArrayBufferMinFillPercentage(memoryLimits.ArrayBufferMinFillPercentage)
    , UserToken(std::move(userToken))
    , Database(database)
    , Queue(std::move(queue))
{
    Y_ABORT_UNLESS(Queue);
    ComputeCtx.SetQueryContext(Database, UserToken);
    ComputeCtx.SetCheckpointContext(CheckpointContext);
    InitializeTask();

    TTaskTraceDescription::Annotate(ComputeActorSpan, *GetTask().GetTask());
    ComputeActorSpan.Attribute("ydb.actor.type", TString("TKqpQueuedComputeActor"));
}

void TKqpQueuedComputeActor::DoBootstrap() {
    TActorSystem* actorSystem = TlsActivationContext->ActorSystem();

    TLogFunc logger;
    if (IsDebugLogEnabled(actorSystem)) {
        logger = [actorSystem, txId = this->GetTxId(), taskId = GetTask().GetId()] (const TString& message) {
            YDB_LOG_DEBUG_CTX(*actorSystem, "Task runner debug message",
                {"txId", txId},
                {"task", taskId},
                {"message", message});
        };
    }

    TDqTaskRunnerContext execCtx;

    execCtx.FuncRegistry = TBase::FunctionRegistry;
    execCtx.RandomProvider = TAppData::RandomProvider.Get();
    execCtx.TimeProvider = TAppData::TimeProvider.Get();
    execCtx.ComputeCtx = &ComputeCtx;
    execCtx.ComputationFactory = NMiniKQL::GetKqpActorComputeFactory(&ComputeCtx, FederatedQuerySetup);
    execCtx.ApplyCtx = nullptr;
    execCtx.TypeEnv = nullptr;
    execCtx.PatternCache = GetKqpResourceManager()->GetPatternCache();
    execCtx.ChannelService = RuntimeSettings.ChannelService;

    TDqTaskRunnerSettings settings;
    settings.StatsMode = RuntimeSettings.StatsMode;

    settings.OptLLVM = (GetTask().HasUseLlvm() && GetTask().GetUseLlvm()) ? "--compile-options=disable-opt" : "OFF";
    settings.UseCacheForLLVM = AppData()->FeatureFlags.GetEnableLLVMCache();

    for (const auto& [paramsName, paramsValue] : GetTask().GetTaskParams()) {
        settings.TaskParams[paramsName] = paramsValue;
    }

    for (const auto& [paramsName, paramsValue] : GetTask().GetSecureParams()) {
        settings.SecureParams[paramsName] = paramsValue;
    }

    for (const auto& readRange : GetTask().GetReadRanges()) {
        settings.ReadRanges.push_back(readRange);
    }

    if (FederatedQuerySetup && FederatedQuerySetup->DqTaskTransformFactory) {
        execCtx.FuncProvider = FederatedQuerySetup->DqTaskTransformFactory({settings.TaskParams, settings.ReadRanges}, TBase::FunctionRegistry);
    }

    auto taskRunner = MakeDqTaskRunner(TBase::GetAllocatorPtr(), execCtx, settings, logger);
    SetTaskRunner(taskRunner);

    auto selfId = this->SelfId();
    auto wakeupCallback = [actorSystem, selfId]() {
        actorSystem->Send(selfId, new TEvDqCompute::TEvResumeExecution{EResumeSource::CAWakeupCallback});
    };
    ComputeCtx.SetWakeupCallback(wakeupCallback);
    auto errorCallback = [actorSystem, selfId](const TString& error) {
        actorSystem->Send(selfId, new TEvDq::TEvAbortExecution(NYql::NDqProto::StatusIds::INTERNAL_ERROR, error));
    };
    try {
        PrepareTaskRunner(TKqpTaskRunnerExecutionContext(std::get<ui64>(TxId), RuntimeSettings.UseSpilling,
            ArrayBufferMinFillPercentage, std::move(wakeupCallback), std::move(errorCallback), ComputeCtx, selfId));
    } catch (const NMiniKQL::TKqpEnsureFail& e) {
        ErrorFromIssue((TIssuesIds::EIssueCode) e.GetCode(), e.GetMessage());
        return;
    }

    ContinueExecute();
    Become(&TKqpQueuedComputeActor::StateFunc);
}

bool TKqpQueuedComputeActor::IsTerminationEvent(NActors::IEventHandle& ev) {
    switch (ev.GetTypeRewrite()) {
        case TEvDq::TEvAbortExecution::EventType:
            return true;
        case NActors::TEvents::TEvWakeup::EventType:
            return ev.Get<NActors::TEvents::TEvWakeup>()->Tag == TBase::EEvWakeupTag::TimeoutTag;
        default:
            return false;
    }
}

STFUNC(TKqpQueuedComputeActor::StateFunc) {
    if ((RunInFlight || PendingSubmit) && ev->GetTypeRewrite() != TEvRunFinished::EventType) {
        // the task runner belongs to a worker now; the termination goes before the other deferred events
        if (IsTerminationEvent(*ev)) {
            Deferred.emplace_front(ev.Release());
        } else {
            Deferred.emplace_back(ev.Release());
        }
    } else {
        ProcessEvent(ev);
    }

    ProcessDeferred();
}

void TKqpQueuedComputeActor::ProcessDeferred() {
    while (!PassedAway && !Deferred.empty()) {
        bool cancelled = false;
        if (RunInFlight) {
            // the abort and the timeout must not wait behind a busy queue: a run that no worker has taken yet is
            // cancelled and the termination is handled now, a run that is executing finishes first
            if (!IsTerminationEvent(*Deferred.front()) || !Queue->Cancel(QueuedRun)) {
                break;
            }
            RunInFlight = false;
            cancelled = true;
            static_cast<TKqpComputeRun&>(*QueuedRun).Release();
            QueuedRun.reset();
        }

        auto deferred = std::move(Deferred.front());
        Deferred.pop_front();
        ProcessEvent(deferred);

        if (cancelled && !PassedAway && !RunInFlight) {
            // the task goes on (e.g. the timeout was re-armed), the run is queued again as a new one
            EnqueueRun();
        }
    }

    if (!RunInFlight) {
        QueuedRun.reset();
    }
}

void TKqpQueuedComputeActor::ProcessEvent(TAutoPtr<NActors::IEventHandle>& ev) {
    YDB_LOG_DEBUG_COMP(NKikimrServices::KQP_COMPUTE, "Queued CA StateFunc",
        {"logPrefix", this->LogPrefix},
        {"eventType", ev->GetTypeRewrite()});

    InStateFunc = true;
    try {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvRunFinished, HandleRunFinished);
            default:
                BaseStateFuncBody(ev);
        }
    } catch (const TMemoryLimitExceededException& e) {
        TBase::OnMemoryLimitExceptionHandler();
    } catch (const NMiniKQL::TKqpEnsureFail& e) {
        ErrorFromIssue((TIssuesIds::EIssueCode) e.GetCode(), e.GetMessage());
    } catch (const std::exception& e) {
        ErrorFromIssue(TIssuesIds::DEFAULT_ERROR, e.what());
    }
    InStateFunc = false;

    if (PendingSubmit && !PassedAway) {
        SubmitRun();
    }

    ReportEventElapsedTime();
}

void TKqpQueuedComputeActor::DoExecuteImpl() {
    if (RunInFlight || PendingSubmit) {
        return;
    }

    if (!InStateFunc) {
        // not expected: the handlers run in StateFunc, run inline to stay safe
        TBase::DoExecuteImpl();
        return;
    }

    // there are no sources here, PollSources()/GetSourcesState() of the sync base are no-ops,
    // and no checkpoints, so this is the sync DoExecuteImpl() split around Run()
    LastPollResult = TBase::PollAsyncInput();
    PendingSubmit = true;
}

void TKqpQueuedComputeActor::SubmitRun() {
    Y_ABORT_UNLESS(PendingSubmit && !RunInFlight);
    PendingSubmit = false;
    EnqueueRun();
}

void TKqpQueuedComputeActor::EnqueueRun() {
    Y_ABORT_UNLESS(!RunInFlight);
    RunInFlight = true;
    QueuedRun = std::make_shared<TKqpComputeRun>(TaskRunner, TBase::GetAllocatorPtr(),
        MemoryQuota ? MemoryQuota->GetOperatorQuota() : nullptr, TlsActivationContext->ActorSystem(), SelfId());
    Queue->Enqueue(QueuedRun);
}

void TKqpQueuedComputeActor::HandleRunFinished(TEvRunFinished::TPtr& ev) {
    Y_ABORT_UNLESS(RunInFlight);
    RunInFlight = false;
    QueuedRun.reset();

    auto* msg = ev->Get();
    if (msg->Error) {
        std::rethrow_exception(msg->Error);
    }

    // the tail of DoExecute(): the same allocator and quota binding around the outputs, the memory shrink and stats
    auto guard = BindAllocator();
    TDqOperatorMemoryQuotaScope operatorQuotaScope(MemoryQuota ? MemoryQuota->GetOperatorQuota() : nullptr);

    const auto status = msg->Status;
    TBase::ProcessOutputsImpl(status);
    if (LastPollResult && (*LastPollResult != EResumeSource::CAPollAsyncNoSpace || status == ERunStatus::PendingInput)) {
        TBase::ContinueExecute(*LastPollResult);
    }
    LastPollResult.Clear();

    if (PassedAway) {
        return;
    }

    if (MemoryQuota) {
        MemoryQuota->TryShrinkMemory();
    }

    ReportStats();
}

void TKqpQueuedComputeActor::CheckRunStatus() {
    ProcessOutputsState.LastPopReturnedNoData = !ProcessOutputsState.DataWasSent;
    TBase::CheckRunStatus();
}

void TKqpQueuedComputeActor::FillExtraStats(NDqProto::TDqComputeActorStats* dst, bool last) {
    if (last) {
        AddKqpTaskTraceAttributes(ComputeActorSpan, *dst,
            RuntimeSettings.StatsMode >= NYql::NDqProto::DQ_STATS_MODE_FULL);
    }
}

void TKqpQueuedComputeActor::PassAway() {
    // a worker may still use the task runner, the allocator and the memory quota
    Y_ABORT_UNLESS(!RunInFlight, "queued compute actor passes away with a run in flight");
    PendingSubmit = false;
    PassedAway = true;
    QueuedRun.reset();
    Deferred.clear();

    if (TaskRunner) {
        if (TaskRunner->IsAllocatorAttached()) {
            ComputeCtx.Clear();
        } else {
            auto guard = TaskRunner->BindAllocator(GetMkqlMemoryLimit());
            ComputeCtx.Clear();
        }
    }

    TBase::PassAway();
}

IActor* CreateKqpQueuedComputeActor(const TActorId& executerId, ui64 txId, NDqProto::TDqTask* task,
    IDqAsyncIoFactory::TPtr asyncIoFactory,
    const TComputeRuntimeSettings& settings, const TComputeMemoryLimits& memoryLimits,
    NWilson::TTraceId traceId, TIntrusivePtr<NActors::TProtoArenaHolder> arena,
    const std::optional<TKqpFederatedQuerySetup>& federatedQuerySetup, const TGUCSettings::TPtr& GUCSettings,
    NComputeActor::TKqpComputeTaskQueuePtr queue,
    TIntrusiveConstPtr<NACLib::TUserToken> userToken,
    const TString& database
) {
    return new TKqpQueuedComputeActor(executerId, txId, task, std::move(asyncIoFactory),
        settings, memoryLimits, std::move(traceId), std::move(arena), federatedQuerySetup, GUCSettings,
        std::move(queue), std::move(userToken), database);
}

} // namespace NKikimr::NKqp
