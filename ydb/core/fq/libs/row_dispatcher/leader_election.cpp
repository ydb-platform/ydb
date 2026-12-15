#include "leader_election.h"

#include <ydb/core/base/path.h>
#include <ydb/core/fq/libs/events/events.h>
#include <ydb/core/fq/libs/row_dispatcher/events/data_plane.h>
#include <ydb/core/fq/libs/ydb/schema.h>
#include <ydb/core/fq/libs/ydb/util.h>
#include <ydb/core/fq/libs/ydb/ydb.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/actors/protos/actors.pb.h>
#include <ydb/library/logger/actor.h>

#include <util/string/join.h>

#include <memory>

#define YDB_LOG_THIS_FILE_COMPONENT ::NKikimrServices::FQ_ROW_DISPATCHER

namespace NFq {

using namespace NActors;
using namespace NThreading;

namespace {

constexpr TDuration RestartDuration = TDuration::Seconds(3);   // Delay before next restart after fatal error
constexpr TDuration CoordinationSessionTimeout = TDuration::Seconds(30);
constexpr char SemaphoreName[] = "RowDispatcher";

struct TEvPrivate {
    // Event ids
    enum EEv: ui32 {
        EvBegin = EventSpaceBegin(NActors::TEvents::ES_PRIVATE),
        EvCreateSemaphoreResult = EvBegin,
        EvCreateSessionResult,
        EvAcquireSemaphoreResult,
        EvDescribeSemaphoreResult,
        EvSessionStopped,
        EvTimeout,
        EvOnChangedResult,
        EvEnd
    };

    static_assert(EvEnd < EventSpaceEnd(NActors::TEvents::ES_PRIVATE), "expect EvEnd < EventSpaceEnd(NActors::TEvents::ES_PRIVATE)");

    // Events
    struct TEvCreateSemaphoreResult: NActors::TEventLocal<TEvCreateSemaphoreResult, EvCreateSemaphoreResult> {
        NYdb::NCoordination::TAsyncResult<void> Result;

        explicit TEvCreateSemaphoreResult(const NYdb::NCoordination::TAsyncResult<void>& future)
            : Result(std::move(future))
        {
        }
    };

    struct TEvCreateSessionResult: NActors::TEventLocal<TEvCreateSessionResult, EvCreateSessionResult> {
        NYdb::NCoordination::TAsyncSessionResult Result;

        explicit TEvCreateSessionResult(NYdb::NCoordination::TAsyncSessionResult future)
            : Result(std::move(future))
        {
        }
    };

    struct TEvOnChangedResult: NActors::TEventLocal<TEvOnChangedResult, EvOnChangedResult> {};

    struct TEvDescribeSemaphoreResult: NActors::TEventLocal<TEvDescribeSemaphoreResult, EvDescribeSemaphoreResult> {
        NYdb::NCoordination::TAsyncDescribeSemaphoreResult Result;

        explicit TEvDescribeSemaphoreResult(NYdb::NCoordination::TAsyncDescribeSemaphoreResult future)
            : Result(std::move(future))
        {
        }
    };

    struct TEvAcquireSemaphoreResult: NActors::TEventLocal<TEvAcquireSemaphoreResult, EvAcquireSemaphoreResult> {
        NYdb::NCoordination::TAsyncResult<bool> Result;

        explicit TEvAcquireSemaphoreResult(NYdb::NCoordination::TAsyncResult<bool> future)
            : Result(std::move(future))
        {
        }
    };

    struct TEvSessionStopped: NActors::TEventLocal<TEvSessionStopped, EvSessionStopped> {};

    struct TEvRestart: NActors::TEventLocal<TEvRestart, EvTimeout> {};
};

////////////////////////////////////////////////////////////////////////////////

struct TLeaderElectionMetrics {
    explicit TLeaderElectionMetrics(const ::NMonitoring::TDynamicCounterPtr& counters)
        : Counters(counters)
    {
        Errors = Counters->GetCounter("LeaderElectionErrors", true);
        LeaderChanged = Counters->GetCounter("LeaderChanged", true);
    }

    ::NMonitoring::TDynamicCounterPtr Counters;
    ::NMonitoring::TDynamicCounters::TCounterPtr Errors;
    ::NMonitoring::TDynamicCounters::TCounterPtr LeaderChanged;
};

struct TActorSystemPtrMixin {
    NKikimr::TDeferredActorLogBackend::TSharedAtomicActorSystemPtr ActorSystemPtr =
        std::make_shared<NKikimr::TDeferredActorLogBackend::TAtomicActorSystemPtr>(nullptr);
};

template <class TEvent>
void SendToActorSystem(
    const NKikimr::TDeferredActorLogBackend::TSharedAtomicActorSystemPtr& actorSystemPtr, const TActorId& actorId, TEvent* event)
{
    std::unique_ptr<TEvent> eventHolder(event);
    if (auto* actorSystem = actorSystemPtr->load(std::memory_order_acquire)) {
        actorSystem->Send(actorId, eventHolder.release());
    }
}

class TLeaderElection: public TActorBootstrapped<TLeaderElection>, public TActorSystemPtrMixin {
    enum class EState {
        Init,
        WaitNodeCreated,
        WaitSessionCreated,
        WaitSemaphoreCreated,
        Started
    };
    TRowDispatcherSettings::TCoordinatorSettings Config;
    NKikimr::TYdbCredentialsProviderFactory CredentialsProviderFactory;
    std::unique_ptr<NYdb::TDriver> Driver;
    TYdbConnectionPtr YdbConnection;
    TString TablePathPrefix;
    const TString TenantId;
    TString CoordinationNodePath;
    TMaybe<NYdb::NCoordination::TSession> Session;
    TActorId ParentId;
    TActorId CoordinatorId;
    TString LogPrefix;
    EState State = EState::Init;
    bool CoordinationNodeCreated = false;
    bool SemaphoreCreated = false;
    bool RestartScheduled = false;
    bool PendingDescribe = false;
    bool PendingAcquire = false;

    TMaybe<TActorId> LeaderActorId;

    struct NodeInfo {
        bool Connected = false;
    };

    std::map<ui32, NodeInfo> RowDispatchersByNode;
    TLeaderElectionMetrics Metrics;

public:
    TLeaderElection(NActors::TActorId parentId, NActors::TActorId coordinatorId, const TRowDispatcherSettings::TCoordinatorSettings& config,
        const NKikimr::TYdbCredentialsProviderFactory& credentialsProviderFactory, NYdb::TDriver driver, const TString& tenant,
        const ::NMonitoring::TDynamicCounterPtr& counters);
    ~TLeaderElection() override;

    void Bootstrap();
    void PassAway() override;

    [[maybe_unused]] static constexpr char ActorName[] = "YQ_LEADER_EL";

    void Handle(NFq::TEvents::TEvSchemaCreated::TPtr& ev);
    void Handle(TEvPrivate::TEvCreateSessionResult::TPtr& ev);
    void Handle(TEvPrivate::TEvCreateSemaphoreResult::TPtr& ev);
    void Handle(TEvPrivate::TEvAcquireSemaphoreResult::TPtr& ev);
    void Handle(TEvPrivate::TEvSessionStopped::TPtr& ev);
    void Handle(TEvPrivate::TEvRestart::TPtr&);
    void Handle(TEvPrivate::TEvDescribeSemaphoreResult::TPtr& ev);
    void Handle(TEvPrivate::TEvOnChangedResult::TPtr& ev);
    void HandleException(const std::exception& e);

    STRICT_STFUNC_EXC(StateFunc,
        hFunc(NFq::TEvents::TEvSchemaCreated, Handle);
        hFunc(TEvPrivate::TEvCreateSessionResult, Handle);
        hFunc(TEvPrivate::TEvCreateSemaphoreResult, Handle);
        hFunc(TEvPrivate::TEvAcquireSemaphoreResult, Handle);
        hFunc(TEvPrivate::TEvOnChangedResult, Handle);
        hFunc(TEvPrivate::TEvSessionStopped, Handle);
        hFunc(TEvPrivate::TEvRestart, Handle);
        hFunc(TEvPrivate::TEvDescribeSemaphoreResult, Handle);
        cFunc(NActors::TEvents::TSystem::Poison, PassAway);,
        ExceptionFunc(std::exception, HandleException)
    )

private:
    void CreateSemaphore();
    void AcquireSemaphore();
    void DebugPrint();
    void StartSession();
    void DescribeSemaphore();
    void ProcessState();
    void ResetState();
    void SetTimeout();
    void StopYdb();
    NYdb::TDriverConfig GetYdbDriverConfig() const;
};

TLeaderElection::TLeaderElection(NActors::TActorId parentId, NActors::TActorId coordinatorId,
    const TRowDispatcherSettings::TCoordinatorSettings& config, const NKikimr::TYdbCredentialsProviderFactory& credentialsProviderFactory,
    NYdb::TDriver /*driver*/, const TString& tenant, const ::NMonitoring::TDynamicCounterPtr& counters)
    : Config(config)
    , CredentialsProviderFactory(credentialsProviderFactory)
    , TablePathPrefix(JoinPath(config.GetDatabase().GetDatabase(), config.GetCoordinationNodePath()))
    , TenantId(JoinSeq(":", NKikimr::SplitPath(tenant)))
    , CoordinationNodePath(JoinPath(TablePathPrefix, TenantId))
    , ParentId(parentId)
    , CoordinatorId(coordinatorId)
    , Metrics(counters)
{
}

TLeaderElection::~TLeaderElection() {
    StopYdb();
}

ERetryErrorClass RetryFunc(const NYdb::TStatus& status) {
    if (status.IsSuccess()) {
        return ERetryErrorClass::NoRetry;
    }

    if (status.IsTransportError()) {
        return ERetryErrorClass::ShortRetry;
    }

    const NYdb::EStatus st = status.GetStatus();
    if (st == NYdb::EStatus::INTERNAL_ERROR || st == NYdb::EStatus::UNAVAILABLE || st == NYdb::EStatus::TIMEOUT ||
        st == NYdb::EStatus::BAD_SESSION || st == NYdb::EStatus::SESSION_EXPIRED || st == NYdb::EStatus::SESSION_BUSY) {
        return ERetryErrorClass::ShortRetry;
    }

    if (st == NYdb::EStatus::OVERLOADED) {
        return ERetryErrorClass::LongRetry;
    }

    return ERetryErrorClass::NoRetry;
}

TYdbSdkRetryPolicy::TPtr MakeSchemaRetryPolicy() {
    static auto policy =
        TYdbSdkRetryPolicy::GetExponentialBackoffPolicy(RetryFunc, TDuration::MilliSeconds(10), TDuration::Seconds(1), TDuration::Seconds(5));
    return policy;
}

void TLeaderElection::Bootstrap() {
    Become(&TLeaderElection::StateFunc);
    Y_ABORT_UNLESS(!ActorSystemPtr->load(std::memory_order_relaxed), "Double ActorSystemPtr init");
    ActorSystemPtr->store(TActivationContext::ActorSystem(), std::memory_order_release);

    LogPrefix = "TLeaderElection " + SelfId().ToString() + " ";
    YDB_LOG_DEBUG("Successfully bootstrapped",
        {"logPrefix", LogPrefix},
        {"coordinatorId", CoordinatorId},
        {"tenantId", TenantId},
        {"localMode", Config.GetLocalMode()},
        {"coordinationNodePath", CoordinationNodePath},
        {"endpoint", Config.GetDatabase().GetEndpoint()});
    if (Config.GetLocalMode()) {
        TActivationContext::ActorSystem()->Send(ParentId, new NFq::TEvRowDispatcher::TEvCoordinatorChanged(CoordinatorId, 0));
        return;
    }

    Driver = std::make_unique<NYdb::TDriver>(GetYdbDriverConfig());
    YdbConnection = NewYdbConnection(Config.GetDatabase(), CredentialsProviderFactory, *Driver);
    ProcessState();
}

void TLeaderElection::ProcessState() {
    switch (State) {
        case EState::Init:
            if (!CoordinationNodeCreated) {
                Register(MakeCreateCoordinationNodeActor(
                    SelfId(), NKikimrServices::FQ_ROW_DISPATCHER, YdbConnection, CoordinationNodePath, MakeSchemaRetryPolicy()));
            }
            State = EState::WaitNodeCreated;
            [[fallthrough]];
        case EState::WaitNodeCreated:
            if (!CoordinationNodeCreated) {
                return;
            }
            if (!Session) {
                StartSession();
            }
            State = EState::WaitSessionCreated;
            [[fallthrough]];
        case EState::WaitSessionCreated:
            if (!Session) {
                return;
            }
            if (!SemaphoreCreated) {
                CreateSemaphore();
            }
            State = EState::WaitSemaphoreCreated;
            [[fallthrough]];
        case EState::WaitSemaphoreCreated:
            if (!SemaphoreCreated) {
                return;
            }
            State = EState::Started;
            [[fallthrough]];
        case EState::Started:
            AcquireSemaphore();
            DescribeSemaphore();
            break;
    }
}

void TLeaderElection::ResetState() {
    State = EState::Init;
    SetTimeout();
}

void TLeaderElection::CreateSemaphore() {
    Session->CreateSemaphore(SemaphoreName, 1 /* limit */)
        .Subscribe(

            [actorId = this->SelfId(), actorSystemPtr = ActorSystemPtr](const NYdb::NCoordination::TAsyncResult<void>& future) {
                SendToActorSystem(actorSystemPtr, actorId, new TEvPrivate::TEvCreateSemaphoreResult(future));
            });
}

void TLeaderElection::AcquireSemaphore() {
    if (PendingAcquire) {
        return;
    }
    YDB_LOG_DEBUG("Try to acquire semaphore",
        {"logPrefix", LogPrefix});

    NActorsProto::TActorId protoId;
    ActorIdToProto(CoordinatorId, &protoId);
    TString strActorId;
    if (!protoId.SerializeToString(&strActorId)) {
        Y_ABORT("SerializeToString");
    }
    PendingAcquire = true;
    Session->AcquireSemaphore(SemaphoreName, NYdb::NCoordination::TAcquireSemaphoreSettings().Count(1).Data(strActorId))
        .Subscribe([actorId = this->SelfId(), actorSystemPtr = ActorSystemPtr](const NYdb::NCoordination::TAsyncResult<bool>& future) {
            SendToActorSystem(actorSystemPtr, actorId, new TEvPrivate::TEvAcquireSemaphoreResult(future));
        });
}

void TLeaderElection::StartSession() {
    YDB_LOG_DEBUG("Start session",
        {"logPrefix", LogPrefix});

    YdbConnection->CoordinationClient
        .StartSession(CoordinationNodePath,
            NYdb::NCoordination::TSessionSettings().Timeout(CoordinationSessionTimeout).OnStopped([actorId = this->SelfId(),
                                                                                                      actorSystemPtr = ActorSystemPtr]() {
                SendToActorSystem(actorSystemPtr, actorId, new TEvPrivate::TEvSessionStopped());
            }))
        .Subscribe([actorId = this->SelfId(), actorSystemPtr = ActorSystemPtr](const NYdb::NCoordination::TAsyncSessionResult& future) {
            SendToActorSystem(actorSystemPtr, actorId, new TEvPrivate::TEvCreateSessionResult(future));
        });
}

void TLeaderElection::Handle(NFq::TEvents::TEvSchemaCreated::TPtr& ev) {
    if (!IsTableCreated(ev->Get()->Result)) {
        YDB_LOG_ERROR("Schema creation error",
            {"logPrefix", LogPrefix},
            {"issues", ev->Get()->Result.GetIssues()});
        Metrics.Errors->Inc();
        ResetState();
        return;
    }
    YDB_LOG_DEBUG("Coordination node successfully created",
        {"logPrefix", LogPrefix});
    CoordinationNodeCreated = true;
    ProcessState();
}

void TLeaderElection::Handle(TEvPrivate::TEvCreateSessionResult::TPtr& ev) {
    auto result = ev->Get()->Result.GetValue();
    if (!result.IsSuccess()) {
        YDB_LOG_ERROR("CreateSession failed",
            {"logPrefix", LogPrefix},
            {"issues", result.GetIssues()});
        Metrics.Errors->Inc();
        ResetState();
        return;
    }
    Session = result.GetResult();
    YDB_LOG_DEBUG("Session successfully created",
        {"logPrefix", LogPrefix});
    ProcessState();
}

void TLeaderElection::Handle(TEvPrivate::TEvCreateSemaphoreResult::TPtr& ev) {
    auto result = ev->Get()->Result.GetValue();
    if (!IsTableCreated(result)) {
        YDB_LOG_ERROR("Semaphore creating error",
            {"logPrefix", LogPrefix},
            {"issues", result.GetIssues()});
        Metrics.Errors->Inc();
        ResetState();
        return;
    }
    SemaphoreCreated = true;
    YDB_LOG_DEBUG("Semaphore successfully created",
        {"logPrefix", LogPrefix});
    ProcessState();
}

void TLeaderElection::Handle(TEvPrivate::TEvAcquireSemaphoreResult::TPtr& ev) {
    auto result = ev->Get()->Result.GetValue();
    PendingAcquire = false;

    if (!result.IsSuccess()) {
        YDB_LOG_ERROR("Failed to acquire semaphore",
            {"logPrefix", LogPrefix},
            {"issues", result.GetIssues()});
        Metrics.Errors->Inc();
        ResetState();
        return;
    }
    YDB_LOG_DEBUG("Semaphore successfully acquired",
        {"logPrefix", LogPrefix});
}

void TLeaderElection::PassAway() {
    YDB_LOG_DEBUG("PassAway",
        {"logPrefix", LogPrefix});
    StopYdb();
    TActorBootstrapped::PassAway();
}

void TLeaderElection::StopYdb() {
    ActorSystemPtr->store(nullptr, std::memory_order_release);
    // Close coordination session while the driver can still cancel/finish its
    // requests; callbacks are drained by Driver->Stop(true) and dropped above.
    Session.Clear();
    YdbConnection.Reset();
    if (Driver) {
        Driver->Stop(true);
        Driver.reset();
    }
}

void TLeaderElection::Handle(TEvPrivate::TEvSessionStopped::TPtr&) {
    YDB_LOG_DEBUG("TEvSessionStopped",
        {"logPrefix", LogPrefix});
    Session.Clear();
    PendingAcquire = false;
    PendingDescribe = false;
    ResetState();
}

void TLeaderElection::SetTimeout() {
    if (RestartScheduled) {
        return;
    }
    RestartScheduled = true;
    Schedule(RestartDuration, new TEvPrivate::TEvRestart());
}

void TLeaderElection::Handle(TEvPrivate::TEvRestart::TPtr&) {
    RestartScheduled = false;
    YDB_LOG_DEBUG("TEvRestart",
        {"logPrefix", LogPrefix});
    ProcessState();
}

void TLeaderElection::DescribeSemaphore() {
    if (PendingDescribe) {
        return;
    }
    YDB_LOG_DEBUG("Describe semaphore",
        {"logPrefix", LogPrefix});
    PendingDescribe = true;
    Session
        ->DescribeSemaphore(SemaphoreName, NYdb::NCoordination::TDescribeSemaphoreSettings().WatchData().WatchOwners().IncludeOwners().OnChanged(
                                               [actorId = this->SelfId(), actorSystemPtr = ActorSystemPtr](bool /* isChanged */) {
                                                   SendToActorSystem(actorSystemPtr, actorId, new TEvPrivate::TEvOnChangedResult());
                                               }))
        .Subscribe(
            [actorId = this->SelfId(), actorSystemPtr = ActorSystemPtr](const NYdb::NCoordination::TAsyncDescribeSemaphoreResult& future) {
                SendToActorSystem(actorSystemPtr, actorId, new TEvPrivate::TEvDescribeSemaphoreResult(future));
            });
}

void TLeaderElection::Handle(TEvPrivate::TEvOnChangedResult::TPtr& /*ev*/) {
    YDB_LOG_DEBUG("Semaphore changed",
        {"logPrefix", LogPrefix});
    PendingDescribe = false;
    ProcessState();
}

void TLeaderElection::Handle(TEvPrivate::TEvDescribeSemaphoreResult::TPtr& ev) {
    PendingDescribe = false;
    auto result = ev->Get()->Result.GetValue();
    if (!result.IsSuccess()) {
        YDB_LOG_ERROR("Semaphore describe fail",
            {"logPrefix", LogPrefix},
            {"issues", result.GetIssues()});
        Metrics.Errors->Inc();
        ResetState();
        return;
    }

    const NYdb::NCoordination::TSemaphoreDescription& description = result.GetResult();
    Y_ABORT_UNLESS(description.GetOwners().size() <= 1, "To many owners");
    if (description.GetOwners().empty()) {
        YDB_LOG_DEBUG("Empty owners",
            {"logPrefix", LogPrefix});
        // Wait OnChanged.
        return;
    }
    const auto& session = description.GetOwners()[0];
    auto data = TString{ session.GetData() };
    auto generation = session.GetOrderId();
    NActorsProto::TActorId protoId;
    if (!protoId.ParseFromString(data)) {
        Y_ABORT("ParseFromString");
    }

    NActors::TActorId id = ActorIdFromProto(protoId);
    YDB_LOG_DEBUG("Semaphore successfully described",
        {"logPrefix", LogPrefix},
        {"id", id},
        {"generation", generation});
    if (!LeaderActorId || (*LeaderActorId != id)) {
        YDB_LOG_INFO("Send TEvCoordinatorChanged to new coordinator",
            {"logPrefix", LogPrefix},
            {"parentId", ParentId},
            {"id", id},
            {"leaderActorId", LeaderActorId.GetOrElse(TActorId())});
        TActivationContext::ActorSystem()->Send(ParentId, new NFq::TEvRowDispatcher::TEvCoordinatorChanged(id, generation));
        Metrics.LeaderChanged->Inc();
    }
    LeaderActorId = id;
}

void TLeaderElection::HandleException(const std::exception& e) {
    YDB_LOG_ERROR("Internal error",
        {"logPrefix", LogPrefix},
        {"exception", e.what()});
    Metrics.Errors->Inc();
    ResetState();
}

NYdb::TDriverConfig TLeaderElection::GetYdbDriverConfig() const {
    NYdb::TDriverConfig cfg;
    cfg.SetDiscoveryMode(NYdb::EDiscoveryMode::Async);
    cfg.SetLog(std::make_unique<NKikimr::TDeferredActorLogBackend>(ActorSystemPtr, NKikimrServices::EServiceKikimr::YDB_SDK));
    return cfg;
}

}   // anonymous namespace

////////////////////////////////////////////////////////////////////////////////

std::unique_ptr<NActors::IActor> NewLeaderElection(NActors::TActorId rowDispatcherId, NActors::TActorId coordinatorId,
    const TRowDispatcherSettings::TCoordinatorSettings& config, const NKikimr::TYdbCredentialsProviderFactory& credentialsProviderFactory,
    NYdb::TDriver driver, const TString& tenant, const ::NMonitoring::TDynamicCounterPtr& counters)
{
    return std::unique_ptr<NActors::IActor>(
        new TLeaderElection(rowDispatcherId, coordinatorId, config, credentialsProviderFactory, driver, tenant, counters));
}

}   // namespace NFq
