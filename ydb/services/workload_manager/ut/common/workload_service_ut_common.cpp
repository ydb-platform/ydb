#include "workload_service_ut_common.h"

#include <ydb/core/base/backtrace.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/kqp/executer_actor/kqp_executer.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/node_whiteboard/node_whiteboard.h>

#include <ydb/library/yql/providers/common/http_gateway/ut_helpers/http_gateway_holder.h>
#include <ydb/library/yql/utils/actor_log/log.h>
#include <ydb/services/metadata/service.h>
#include <ydb/services/workload_manager/actors/actors.h>
#include <ydb/services/workload_manager/actors/workload_manager_state_actor.h>
#include <ydb/services/workload_manager/metadata_subscription/resource_pool_classifier/fetcher.h>
#include <ydb/services/workload_manager/service/service.h>
#include <ydb/services/workload_manager/tables/table_queries.h>

namespace NKikimr::NWorkloadManager {

namespace {

using namespace NActors;
using namespace NKikimrConfig;
using namespace NThreading;
using namespace NYdb;
using namespace Tests;

// Events

struct TEvQueryRunner {
    // Event ids
    enum EEv: ui32 {
        EvExecutionStarted = EventSpaceBegin(TEvents::ES_PRIVATE),
        EvContinueExecution,
        EvExecutionFinished,

        EvEnd
    };

    static_assert(EvEnd < EventSpaceEnd(TEvents::ES_PRIVATE), "expect EvEnd < EventSpaceEnd(TEvents::ES_PRIVATE)");

    // Events
    struct TEvExecutionStarted: public TEventLocal<TEvExecutionStarted, EvExecutionStarted> {};

    struct TEvContinueExecution: public TEventLocal<TEvContinueExecution, EvContinueExecution> {
        explicit TEvContinueExecution(TPromise<void> promise)
            : Promise(promise)
        {
        }

        TPromise<void> Promise;
    };

    struct TEvExecutionFinished: public TEventLocal<TEvExecutionFinished, EvExecutionFinished> {};
};

// Query runner

class TQueryRunnerActor: public TActorBootstrapped<TQueryRunnerActor> {
    using TBase = TActorBootstrapped<TQueryRunnerActor>;

public:
    TQueryRunnerActor(std::unique_ptr<NKqp::TEvKqp::TEvQueryRequest> request, TPromise<TQueryRunnerResult> promise,
        const TQueryRunnerSettings& settings, ui32 targetNodeId)
        : Request_(std::move(request))
        , Promise_(promise)
        , Settings_(settings)
        , TargetNodeId_(targetNodeId)
    {
    }

    void Registered(TActorSystem* sys, const TActorId& owner) override {
        TBase::Registered(sys, owner);
        Owner = owner;
    }

    void Bootstrap() {
        ActorIdToProto(SelfId(), Request_->Record.MutableRequestActorId());
        Send(NKqp::MakeKqpProxyID(TargetNodeId_), std::move(Request_));

        Become(&TQueryRunnerActor::StateFunc);
    }

    void Handle(NKqp::TEvKqpExecuter::TEvStreamData::TPtr& ev) {
        UNIT_ASSERT_C(
            Settings_.ExecutionExpected_ || ExecutionContinued, "Unexpected stream data, execution is not expected and was not continued");
        if (!ExecutionStartReported) {
            ExecutionStartReported = true;
            SendNotification<TEvQueryRunner::TEvExecutionStarted>();
        }

        auto response = std::make_unique<NKqp::TEvKqpExecuter::TEvStreamDataAck>(ev->Get()->Record.GetSeqNo(), ev->Get()->Record.GetChannelId());
        response->Record.SetFreeSpace(std::numeric_limits<i64>::max());

        auto resultSetIndex = ev->Get()->Record.GetQueryResultIndex();
        if (resultSetIndex >= Result_.ResultSets.size()) {
            Result_.ResultSets.resize(resultSetIndex + 1);
        }

        for (auto& row : *ev->Get()->Record.MutableResultSet()->mutable_rows()) {
            *Result_.ResultSets[resultSetIndex].add_rows() = std::move(row);
        }
        *Result_.ResultSets[resultSetIndex].mutable_columns() = ev->Get()->Record.GetResultSet().columns();

        if (!Settings_.HangUpDuringExecution_ || ExecutionContinued) {
            Send(ev->Sender, response.release());
        } else {
            DelayedAckQueue.emplace(IEventHandle::Create(ev->Sender, SelfId(), response.release()));
        }
    }

    void Handle(NKqp::TEvKqp::TEvQueryResponse::TPtr& ev) {
        SendNotification<TEvQueryRunner::TEvExecutionFinished>();

        Result_.Response = ev->Get()->Record;
        Promise_.SetValue(Result_);
        PassAway();
    }

    void Handle(TEvQueryRunner::TEvContinueExecution::TPtr& ev) {
        UNIT_ASSERT_C(!ExecutionContinued, "Got second continue execution event");
        ev->Get()->Promise.SetValue();

        ExecutionContinued = true;
        while (!DelayedAckQueue.empty()) {
            Send(DelayedAckQueue.front().release());
            DelayedAckQueue.pop();
        }
    }

    STRICT_STFUNC(StateFunc,
        hFunc(NKqp::TEvKqpExecuter::TEvStreamData, Handle);
        hFunc(NKqp::TEvKqp::TEvQueryResponse, Handle);
        hFunc(TEvQueryRunner::TEvContinueExecution, Handle);
    )

private:
    template <typename TEvent>
    void SendNotification() const {
        Send(Owner, NActors::NewEvent<TEvent>());
        if (Settings_.InFlightCoordinatorActorId_) {
            Send(*Settings_.InFlightCoordinatorActorId_, NActors::NewEvent<TEvent>());
        }
    }

private:
    std::unique_ptr<NKqp::TEvKqp::TEvQueryRequest> Request_;
    TPromise<TQueryRunnerResult> Promise_;
    const TQueryRunnerSettings Settings_;
    const ui32 TargetNodeId_;
    TActorId Owner;

    TQueryRunnerResult Result_;
    std::queue<std::unique_ptr<IEventHandle>> DelayedAckQueue;
    bool ExecutionStartReported = false;
    bool ExecutionContinued = false;
};

// In flight coordinator

class TInFlightCoordinatorActor: public TActor<TInFlightCoordinatorActor> {
    using TBase = TActor<TInFlightCoordinatorActor>;

public:
    TInFlightCoordinatorActor(ui32 numberRequests, ui32 expectedInFlight, ui32 nodeCount)
        : TBase(&TInFlightCoordinatorActor::StateFunc)
        , ExpectedInFlight(expectedInFlight)
        , NodeCount(nodeCount)
        , RequestsRemains(numberRequests)
    {
        UNIT_ASSERT_C(RequestsRemains > 0, "At least one request should be started");
        PendingRequests.reserve(expectedInFlight);
        RunningRequests.reserve(expectedInFlight);
    }

    void Handle(TEvQueryRunner::TEvExecutionStarted::TPtr& ev) {
        const auto& runnerId = ev->Sender;
        UNIT_ASSERT_C(!PendingRequests.contains(runnerId) && !RunningRequests.contains(runnerId), "Unexpected InFlightCoordinator state");

        PendingRequests.insert(runnerId);
        UNIT_ASSERT_LE_C(PendingRequests.size(), ExpectedInFlight + NodeCount - 1, "Too many in flight requests");
        TryStartNextChunk();
    }

    void Handle(TEvQueryRunner::TEvExecutionFinished::TPtr& ev) {
        const auto& runnerId = ev->Sender;
        UNIT_ASSERT_C(RunningRequests.contains(runnerId), "Unexpected InFlightCoordinator state");

        RunningRequests.erase(runnerId);
        TryStartNextChunk();

        --RequestsRemains;
        if (!RequestsRemains) {
            UNIT_ASSERT_C(PendingRequests.size() + RunningRequests.size() == 0, "To many requests started");
            PassAway();
        }
    }

    STRICT_STFUNC(StateFunc,
        hFunc(TEvQueryRunner::TEvExecutionStarted, Handle);
        hFunc(TEvQueryRunner::TEvExecutionFinished, Handle);
    )

private:
    void TryStartNextChunk() {
        if (!RunningRequests.empty() || PendingRequests.size() < std::min(ExpectedInFlight, RequestsRemains)) {
            return;
        }

        while (!PendingRequests.empty()) {
            const auto runnerId = *PendingRequests.begin();
            PendingRequests.erase(runnerId);

            Send(runnerId, NActors::NewEvent<TEvQueryRunner::TEvContinueExecution>(NewPromise()));
            RunningRequests.insert(runnerId);
        }
    }

private:
    const ui32 ExpectedInFlight;
    const ui32 NodeCount;

    ui32 RequestsRemains = 0;
    std::unordered_set<TActorId> PendingRequests;
    std::unordered_set<TActorId> RunningRequests;
};

// The only purpose is to allow BUILTIN_SYSTEM_DOMAIN users
struct TFakeTicketParserActor: public TActor<TFakeTicketParserActor> {
    TFakeTicketParserActor()
        : TActor<TFakeTicketParserActor>(&TFakeTicketParserActor::StateFunc)
    {
    }

    STRICT_STFUNC(StateFunc,
        hFunc(TEvTicketParser::TEvAuthorizeTicket, Handle);
    )

    void Handle(TEvTicketParser::TEvAuthorizeTicket::TPtr& ev) {
        Y_ABORT_UNLESS(ev->Get()->Ticket.EndsWith(BUILTIN_SYSTEM_DOMAIN));
        NACLib::TUserToken::TUserTokenInitFields args;
        args.UserSID = ev->Get()->Ticket;
        TIntrusivePtr<NACLib::TUserToken> userToken = MakeIntrusive<NACLib::TUserToken>(args);
        Send(ev->Sender, NActors::NewEvent<TEvTicketParser::TEvAuthorizeTicketResult>(ev->Get()->Ticket, userToken));
    }
};

IActor* CreateFakeTicketParser(const TTicketParserSettings&) {
    return new TFakeTicketParserActor();
}

// Ydb setup
class TWorkloadServiceYdbSetup: public IYdbSetup {
private:
    TAppConfig GetAppConfig() const {
        TAppConfig appConfig;
        *appConfig.MutableWorkloadManagerConfig() = Settings_.WorkloadManagerConfig_;

        auto& featureFlags = *appConfig.MutableFeatureFlags();
        featureFlags.SetEnableResourcePools(Settings_.EnableResourcePools_);
        featureFlags.SetEnableResourcePoolsOnServerless(Settings_.EnableResourcePoolsOnServerless_);
        featureFlags.SetEnableMetadataObjectsOnServerless(Settings_.EnableMetadataObjectsOnServerless_);
        featureFlags.SetEnableExternalDataSourcesOnServerless(Settings_.EnableExternalDataSourcesOnServerless_);
        featureFlags.SetEnableExternalDataSources(true);
        featureFlags.SetEnableResourcePoolsCounters(true);
        featureFlags.SetEnableStreamingQueries(Settings_.EnableStreamingQueries_);
        featureFlags.SetEnableResourcePoolsScheduler(Settings_.EnableResourcePoolsScheduler_);
        featureFlags.SetEnableHasPredicatesInResourcePoolClassifiers(Settings_.EnableHasPredicatesInResourcePoolClassifiers_);
        featureFlags.SetEnableRejectActionInResourcePoolClassifiers(Settings_.EnableRejectActionInResourcePoolClassifiers_);

        auto& queryServiceConfig = *appConfig.MutableQueryServiceConfig();
        queryServiceConfig.SetAllExternalDataSourcesAreAvailable(true);
        queryServiceConfig.SetProgressStatsPeriodMs(1000);

        auto& tableServiceConfig = *appConfig.MutableTableServiceConfig();
        tableServiceConfig.SetDqChannelVersion(1u);

        appConfig.MutableQueryServiceConfig()->AddAvailableExternalDataSources("ObjectStorage");
        return appConfig;
    }

    void SetLoggerSettings(TServerSettings& serverSettings) const {
        auto loggerInitializer = [](TTestActorRuntime& runtime) {
            runtime.SetLogPriority(NKikimrServices::KQP_WORKLOAD_SERVICE, NLog::EPriority::PRI_TRACE);
            runtime.SetLogPriority(NKikimrServices::KQP_COMPUTE_SCHEDULER, NLog::EPriority::PRI_TRACE);
            runtime.SetLogPriority(NKikimrServices::KQP_SESSION, NLog::EPriority::PRI_TRACE);
        };

        serverSettings.SetLoggerInitializer(loggerInitializer);
    }

    TServerSettings GetServerSettings(ui32 grpcPort) {
        ui32 msgBusPort = PortManager_.GetPort();
        TAppConfig appConfig = GetAppConfig();

        auto serverSettings = TServerSettings(msgBusPort)
                                  .SetGrpcPort(grpcPort)
                                  .SetNodeCount(Settings_.NodeCount_)
                                  .SetDomainName(Settings_.DomainName_)
                                  .SetAppConfig(appConfig)
                                  .SetFeatureFlags(appConfig.GetFeatureFlags())
                                  .SetInitializeFederatedQuerySetupFactory(true);

        if (Settings_.WorkSafeWithGlobalObjects_) {
            serverSettings.SetKqpLoggerScope(NYql::NTestHelpers::GetGlobalHttpGatewayHolder().LoggerScope);
        }

        if (Settings_.CreateSampleTenants_) {
            const auto dedicatedPoolKind = SplitPath(Settings_.GetDedicatedTenantName()).back();
            const auto sharedPoolKind = SplitPath(Settings_.GetSharedTenantName()).back();
            serverSettings.SetDynamicNodeCount(2)
                .AddStoragePool(dedicatedPoolKind, TStringBuilder() << Settings_.GetDedicatedTenantName() << ":" << dedicatedPoolKind)
                .AddStoragePool(sharedPoolKind, TStringBuilder() << Settings_.GetSharedTenantName() << ":" << sharedPoolKind);
        }

        SetLoggerSettings(serverSettings);

        serverSettings.CreateTicketParser = CreateFakeTicketParser;
        return serverSettings;
    }

    void SetupResourcesTenant(Ydb::Cms::CreateDatabaseRequest& request, Ydb::Cms::StorageUnits* storage, const TString& name) {
        request.set_path(name);
        storage->set_unit_kind(SplitPath(name).back());
        storage->set_count(1);
    }

    void CreateTenants() {
        {   // Dedicated
            Ydb::Cms::CreateDatabaseRequest request;
            SetupResourcesTenant(request, request.mutable_resources()->add_storage_units(), Settings_.GetDedicatedTenantName());

            if (Settings_.DedicatedDiskQuota_ > -1) {
                request.mutable_database_quotas()->set_data_size_hard_quota(Settings_.DedicatedDiskQuota_);
                request.mutable_database_quotas()->set_data_size_soft_quota(Settings_.DedicatedDiskQuota_);
            }

            Tenants_->CreateTenant(std::move(request));
            const auto describeResult = Client_->Describe(GetRuntime(), Settings_.GetDedicatedTenantName());
            DedicatedTenantPathId = describeResult.GetPathDescription().GetDomainDescription().GetDomainKey().GetPathId();
            Server_->EnableGRpc(
                PortManager_.GetPort(), Tenants_->List(Settings_.GetDedicatedTenantName())[0], Settings_.GetDedicatedTenantName());
        }

        {   // Shared
            Ydb::Cms::CreateDatabaseRequest request;
            SetupResourcesTenant(request, request.mutable_shared_resources()->add_storage_units(), Settings_.GetSharedTenantName());
            Tenants_->CreateTenant(std::move(request));
            const auto describeResult = Client_->Describe(GetRuntime(), Settings_.GetSharedTenantName());
            SharedTenantPathId = describeResult.GetPathDescription().GetDomainDescription().GetDomainKey().GetPathId();
            Server_->EnableGRpc(PortManager_.GetPort(), Tenants_->List(Settings_.GetSharedTenantName())[0], Settings_.GetSharedTenantName());
        }

        {   // Serverless
            Ydb::Cms::CreateDatabaseRequest request;
            request.set_path(Settings_.GetServerlessTenantName());
            request.mutable_serverless_resources()->set_shared_database_path(Settings_.GetSharedTenantName());
            Tenants_->CreateTenant(std::move(request));
            const auto describeResult = Client_->Describe(GetRuntime(), Settings_.GetServerlessTenantName());
            ServerlessTenantPathId = describeResult.GetPathDescription().GetDomainDescription().GetDomainKey().GetPathId();
        }
    }

    void InitializeServer() {
        ui32 grpcPort = PortManager_.GetPort();
        TServerSettings serverSettings = GetServerSettings(grpcPort);

        if (SettingsTweakFnc_) {
            SettingsTweakFnc_(serverSettings);
        }

        Server_ = MakeIntrusive<TServer>(serverSettings);
        Server_->EnableGRpc(grpcPort);
        GetRuntime()->SetDispatchTimeout(FUTURE_WAIT_TIMEOUT);

        Client_ = std::make_unique<TClient>(serverSettings);
        Client_->InitRootScheme();

        YdbDriver_ = std::make_unique<TDriver>(TDriverConfig()
                                                   .SetEndpoint(TStringBuilder() << "localhost:" << grpcPort)
                                                   .SetDatabase(TStringBuilder() << "/" << Settings_.DomainName_));

        TableClient_ =
            std::make_unique<NYdb::NTable::TTableClient>(*YdbDriver_, NYdb::NTable::TClientSettings().AuthToken("user@" BUILTIN_SYSTEM_DOMAIN));
        TableClientSession_ = std::make_unique<NYdb::NTable::TSession>(TableClient_->CreateSession().GetValueSync().GetSession());

        Tenants_ = std::make_unique<TTenants>(Server_);
        if (Settings_.CreateSampleTenants_) {
            CreateTenants();
        }
    }

    void CreateSamplePool() const {
        if (!Settings_.EnableResourcePools_ || Settings_.CreateSampleTenants_) {
            return;
        }

        TActorId edgeActor = GetRuntime()->AllocateEdgeActor();
        GetRuntime()->Register(
            CreatePoolCreatorActor(edgeActor, Settings_.DomainName_, Settings_.PoolId_, Settings_.GetDefaultPoolSettings(), nullptr, {}));
        auto response = GetRuntime()->GrabEdgeEvent<TEvPrivate::TEvCreatePoolResponse>(edgeActor, FUTURE_WAIT_TIMEOUT);
        UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Status, Ydb::StatusIds::SUCCESS, response->Get()->Issues.ToOneLineString());
    }

public:
    explicit TWorkloadServiceYdbSetup(const TYdbSetupSettings& settings, std::function<void(Tests::TServerSettings&)> fnc = nullptr)
        : Settings_(settings)
        , SettingsTweakFnc_(fnc)
    {
        if (Settings_.WorkSafeWithGlobalObjects_) {
            NYql::NTestHelpers::GetGlobalHttpGatewayHolder();
        }

        EnableYDBBacktraceFormat();
        InitializeServer();

        if (Settings_.CreateSamplePool_) {
            CreateSamplePool();
        }
    }

    virtual ~TWorkloadServiceYdbSetup() {
        if (YdbDriver_) {
            // Stop requests and wait for their completion
            YdbDriver_->Stop(true);
            YdbDriver_.reset();
        }
    }

    void UpdateNodeCpuInfo(double usage, ui32 threads, ui64 nodeIndex = 0) override {
        TVector<std::tuple<TString, double, ui32, ui32>> pools;
        pools.emplace_back("User", usage, threads, threads);

        auto edgeActor = GetRuntime()->AllocateEdgeActor(nodeIndex);
        GetRuntime()->Send(NNodeWhiteboard::MakeNodeWhiteboardServiceId(GetRuntime()->GetNodeId(nodeIndex)), edgeActor,
            new NNodeWhiteboard::TEvWhiteboard::TEvSystemStateUpdate(pools), nodeIndex);

        WaitFor(FUTURE_WAIT_TIMEOUT, "node cpu usage", [this, usage, threads, nodeIndex, edgeActor](TString& errorString) {
            GetRuntime()->Send(NNodeWhiteboard::MakeNodeWhiteboardServiceId(GetRuntime()->GetNodeId(nodeIndex)), edgeActor,
                new NNodeWhiteboard::TEvWhiteboard::TEvSystemStateRequest(), nodeIndex);
            auto response = GetRuntime()->GrabEdgeEvent<NNodeWhiteboard::TEvWhiteboard::TEvSystemStateResponse>(edgeActor, FUTURE_WAIT_TIMEOUT);

            if (!response->Get()->Record.SystemStateInfoSize()) {
                errorString = "empty system state info";
                return false;
            }
            const auto& systemStateInfo = response->Get()->Record.GetSystemStateInfo()[0];

            if (!systemStateInfo.PoolStatsSize()) {
                errorString = "empty pool stats";
                return false;
            }
            const auto& poolStat = systemStateInfo.GetPoolStats()[0];

            errorString = TStringBuilder() << "usage: " << poolStat.GetUsage() << ", threads: " << poolStat.GetThreads();
            return poolStat.GetUsage() == usage && threads == poolStat.GetThreads();
        });
    }

    // Scheme queries helpers
    NYdb::NScheme::TSchemeClient GetSchemeClient() const override {
        Y_ENSURE(YdbDriver_);
        return NYdb::NScheme::TSchemeClient(*YdbDriver_);
    }

    NYdb::NTable::TTableClient GetTableClient(NYdb::NTable::TClientSettings settings) const override {
        Y_ENSURE(YdbDriver_);
        return NYdb::NTable::TTableClient(*YdbDriver_, settings.UseQueryCache(false));
    }

    void ExecuteSchemeQuery(
        const TString& query, NYdb::EStatus expectedStatus = NYdb::EStatus::SUCCESS, const TString& expectedMessage = "") const override {
        TStatus status = TableClientSession_->ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(
            status.GetStatus(), expectedStatus, TStringBuilder() << "Query: " << query << Endl << status.GetIssues().ToOneLineString());
        if (expectedStatus != NYdb::EStatus::SUCCESS) {
            UNIT_ASSERT_STRING_CONTAINS(status.GetIssues().ToString(), expectedMessage);
        }
    }

    THolder<NKikimr::NSchemeCache::TSchemeCacheNavigate> Navigate(const TString& path,
        NKikimr::NSchemeCache::TSchemeCacheNavigate::EOp operation = NSchemeCache::TSchemeCacheNavigate::EOp::OpUnknown) const override {
        return NKqp::Navigate(*GetRuntime(), GetRuntime()->AllocateEdgeActor(), CanonizePath({ Settings_.DomainName_, path }), operation);
    }

    void WaitPoolAccess(const TString& userSID, ui32 access, const TString& poolId = "") const override {
        auto token = NACLib::TUserToken(userSID, {});

        WaitFor(FUTURE_WAIT_TIMEOUT, "pool acl", [this, token, access, poolId](TString& errorString) {
            auto response = Navigate(TStringBuilder() << ".metadata/workload_manager/pools/" << (poolId ? poolId : Settings_.PoolId_));
            if (!response) {
                errorString = "empty response";
                return false;
            }
            const auto& result = response->ResultSet.at(0);
            bool resourcePool = result.Kind == NSchemeCache::TSchemeCacheNavigate::EKind::KindResourcePool;
            errorString = (resourcePool ? TStringBuilder() << "access denied" : TStringBuilder() << "unexpected kind " << result.Kind);
            return resourcePool && (!result.SecurityObject || result.SecurityObject->CheckAccess(access, token));
        });
    }

    // Generic query helpers
    TQueryRunnerResult ExecuteQuery(const TString& query, TQueryRunnerSettings settings = TQueryRunnerSettings()) const override {
        SetupDefaultSettings(settings, false);

        auto event = GetQueryRequest(query, settings);
        auto promise = NewPromise<TQueryRunnerResult>();
        GetRuntime()->Register(new TQueryRunnerActor(std::move(event), promise, settings, GetRuntime()->GetNodeId(settings.NodeIndex_)));

        return promise.GetFuture().GetValue(FUTURE_WAIT_TIMEOUT);
    }

    TQueryRunnerResultAsync ExecuteQueryAsync(const TString& query, TQueryRunnerSettings settings) const override {
        SetupDefaultSettings(settings, true);

        auto event = GetQueryRequest(query, settings);
        auto promise = NewPromise<TQueryRunnerResult>();
        auto edgeActor = GetRuntime()->AllocateEdgeActor();
        auto runnerActor = GetRuntime()->Register(new TQueryRunnerActor(std::move(event), promise, settings,
                                                      GetRuntime()->GetNodeId(settings.NodeIndex_)), 0, 0, TMailboxType::Simple, 0, edgeActor);

        return { .AsyncResult = promise.GetFuture(), .QueryRunnerActor = runnerActor, .EdgeActor = edgeActor };
    }

    void ExecuteQueryRetry(const TString& retryMessage, const TString& query, TQueryRunnerSettings settings = TQueryRunnerSettings(),
        TDuration timeout = FUTURE_WAIT_TIMEOUT) const override {
        WaitFor(timeout, retryMessage, [this, query, settings](TString& errorString) {
            auto result = ExecuteQuery(query, settings);
            errorString = result.GetIssues().ToOneLineString();
            return result.GetStatus() == EStatus::SUCCESS;
        });
    }

    // Async query execution actions
    void WaitQueryExecution(const TQueryRunnerResultAsync& query, TDuration timeout = FUTURE_WAIT_TIMEOUT) const override {
        auto event = GetRuntime()->GrabEdgeEvent<TEvQueryRunner::TEvExecutionStarted>(query.EdgeActor, timeout);
        UNIT_ASSERT_C(event, "WaitQueryExecution timeout");
    }

    void ContinueQueryExecution(const TQueryRunnerResultAsync& query) const override {
        auto promise = NewPromise();
        GetRuntime()->Send(query.QueryRunnerActor, query.EdgeActor, NActors::NewEvent<TEvQueryRunner::TEvContinueExecution>(promise));
        promise.GetFuture().GetValue(FUTURE_WAIT_TIMEOUT);
    }

    TActorId CreateInFlightCoordinator(ui32 numberRequests, ui32 expectedInFlight) const override {
        return GetRuntime()->Register(new TInFlightCoordinatorActor(numberRequests, expectedInFlight, Settings_.NodeCount_));
    }

    // Pools actions
    void CreateResourcePool(const TString& databaseId, const TString& poolId, const NResourcePool::TPoolSettings& settings) const override {
        auto edgeActor = GetRuntime()->AllocateEdgeActor();
        auto actor = CreatePoolCreatorActor(edgeActor, databaseId, poolId, settings, nullptr, {});

        GetRuntime()->Register(actor);
        auto response = GetRuntime()->GrabEdgeEvent<TEvPrivate::TEvCreatePoolResponse>(edgeActor, FUTURE_WAIT_TIMEOUT);
        UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Status, Ydb::StatusIds::SUCCESS, response->Get()->Issues.ToOneLineString());
    }

    void CreateResourcePool(const TString& poolId, const NResourcePool::TPoolSettings& settings) const override {
        CreateResourcePool(Settings_.DomainName_, poolId, settings);
    }

    void CreateSamplePoolOn(const TString& databaseId) const override {
        CreateResourcePool(databaseId, Settings_.PoolId_, Settings_.GetDefaultPoolSettings());
    }

    TPoolStateDescription GetPoolDescription(TDuration leaseDuration = FUTURE_WAIT_TIMEOUT, const TString& poolId = "") const override {
        const auto& edgeActor = GetRuntime()->AllocateEdgeActor();

        TInstant startAt = TInstant::Now();
        while (true) {
            GetRuntime()->Register(CreateRefreshPoolStateActor(edgeActor, CanonizePath(Settings_.DomainName_),
                poolId ? poolId : Settings_.PoolId_, leaseDuration, GetRuntime()->GetAppData().Counters));
            auto response = GetRuntime()->GrabEdgeEvent<TEvPrivate::TEvRefreshPoolStateResponse>(
                edgeActor, FUTURE_WAIT_TIMEOUT - (TInstant::Now() - startAt));
            if (TInstant::Now() < startAt + FUTURE_WAIT_TIMEOUT && response->Get()->Status != Ydb::StatusIds::SUCCESS) {
                continue;
            }
            UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Status, Ydb::StatusIds::SUCCESS, response->Get()->Issues.ToOneLineString());

            return response->Get()->PoolState;
        }
    }

    void WaitPoolState(const TPoolStateDescription& state, const TString& poolId = "") const override {
        WaitFor(FUTURE_WAIT_TIMEOUT, "pool state", [this, state, poolId](TString& errorString) {
            auto description = GetPoolDescription(TDuration::Zero(), poolId);
            errorString = TStringBuilder() << "delayed = " << description.DelayedRequests << ", running = " << description.RunningRequests;
            return description.DelayedRequests == state.DelayedRequests && description.RunningRequests == state.RunningRequests;
        });
    }

    void WaitPoolHandlersCount(
        i64 finalCount, std::optional<i64> initialCount = std::nullopt, TDuration timeout = FUTURE_WAIT_TIMEOUT) const override {
        auto counter = GetWorkloadManagerCounters(0)->GetCounter("ActivePoolHandlers");

        if (initialCount) {
            UNIT_ASSERT_VALUES_EQUAL_C(counter->Val(), *initialCount, "Unexpected pool handlers count");
        }

        WaitFor(timeout, "pool handlers", [counter, finalCount](TString& errorString) {
            errorString = TStringBuilder() << "number handlers = " << counter->Val();
            return counter->Val() == finalCount;
        });
    }

    void WaitForClassifierPropagation() const override {
        NWorkloadManager::WaitForClassifierPropagation(*GetRuntime());
    }

    void StopWorkloadService(ui64 nodeIndex = 0) const override {
        GetRuntime()->Send(MakeServiceId(GetRuntime()->GetNodeId(nodeIndex)), GetRuntime()->AllocateEdgeActor(), new TEvents::TEvPoison());
        Sleep(TDuration::Seconds(1));
    }

    void ValidateWorkloadServiceCounters(bool checkTableCounters = true, const TString& poolId = "") const override {
        for (ui32 nodeIndex = 0; nodeIndex < Settings_.NodeCount_; ++nodeIndex) {
            auto subgroup = GetWorkloadManagerCounters(nodeIndex)->GetSubgroup(
                "pool", CanonizePath(TStringBuilder() << Settings_.DomainName_ << "/" << (poolId ? poolId : Settings_.PoolId_)));

            const TString description = TStringBuilder() << "Node id: " << GetRuntime()->GetNodeId(nodeIndex);
            CheckCommonCounters(subgroup, description);
            if (checkTableCounters) {
                CheckTableCounters(subgroup, description);
            }
        }
    }

    TEvFetchDatabaseResponse::TPtr FetchDatabase(const TString& database) const override {
        const TActorId edgeActor = GetRuntime()->AllocateEdgeActor();
        GetRuntime()->Register(CreateDatabaseFetcherActor(edgeActor, database));
        const auto response = GetRuntime()->GrabEdgeEvent<TEvFetchDatabaseResponse>(edgeActor);
        UNIT_ASSERT_C(response, "Got empty response from DatabaseFetcherActor");
        UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Status, Ydb::StatusIds::SUCCESS, response->Get()->Issues.ToOneLineString());
        return response;
    }

    // Common helpers
    ui64 GetGrpcPort() const override {
        return Server_->GetGRpcServer().GetPort();
    }

    TTestActorRuntime* GetRuntime() const override {
        return Server_->GetRuntime();
    }

    const TYdbSetupSettings& GetSettings() const override {
        return Settings_;
    }

    TTenantInfo GetDedicatedTenantInfo() const override {
        return { .PathId = DedicatedTenantPathId, .GrpcPort = Server_->GetTenantGRpcServer(Settings_.GetDedicatedTenantName()).GetPort(),
            .NodeIdx = Tenants_->List(Settings_.GetDedicatedTenantName())[0] };
    }

    TTenantInfo GetSharedTenantInfo() const override {
        return { .PathId = SharedTenantPathId, .GrpcPort = Server_->GetTenantGRpcServer(Settings_.GetSharedTenantName()).GetPort(),
            .NodeIdx = Tenants_->List(Settings_.GetSharedTenantName())[0] };
    }

    TTenantInfo GetServerlessTenantInfo() const override {
        auto sharedInfo = GetSharedTenantInfo();
        sharedInfo.PathId = ServerlessTenantPathId;
        return sharedInfo;
    }

    void CreateDedicatedTenant(const TString& path, const TString& unitKind) override {
        Ydb::Cms::CreateDatabaseRequest request;
        request.set_path(path);

        auto storage = request.mutable_resources()->add_storage_units();
        storage->set_unit_kind(unitKind);
        storage->set_count(1);

        Tenants_->CreateTenant(std::move(request));

        auto tenants = Tenants_->List(path);
        if (!tenants.empty()) {
            Server_->EnableGRpc(PortManager_.GetPort(), tenants[0], path);
        }
    }

    void DropDedicatedTenant(const TString& path) override {
        Tenants_->RemoveTenant(path);
    }

private:
    void SetupDefaultSettings(TQueryRunnerSettings& settings, bool asyncExecution) const {
        UNIT_ASSERT_C(!settings.HangUpDuringExecution_ || asyncExecution, "Hang up during execution is not supported for sync queries");

        if (!settings.PoolId_) {
            settings.PoolId(Settings_.PoolId_);
        }
    }

    std::unique_ptr<NKqp::TEvKqp::TEvQueryRequest> GetQueryRequest(const TString& query, const TQueryRunnerSettings& settings) const {
        UNIT_ASSERT_C(settings.PoolId_, "Query pool id is not specified");

        auto event = NActors::MakeEventUnique<NKqp::TEvKqp::TEvQueryRequest>();
        event->Record.SetUserToken(NACLib::TUserToken("", settings.UserSID_, settings.GroupSIDs_).SerializeAsString());

        auto request = event->Record.MutableRequest();
        request->SetQuery(query);
        request->SetType(NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY);
        request->SetAction(NKikimrKqp::QUERY_ACTION_EXECUTE);
        request->SetDatabase(settings.Database_ ? settings.Database_ : CanonizePath(Settings_.DomainName_));
        request->SetPoolId(*settings.PoolId_);
        if (!settings.ApplicationName_.empty()) {
            request->SetApplicationName(settings.ApplicationName_);
        }

        return event;
    }

    NMonitoring::TDynamicCounterPtr GetWorkloadManagerCounters(ui32 nodeIndex) const {
        return NWorkloadManager::GetWorkloadManagerCounters(GetRuntime()->GetAppData(nodeIndex).Counters);
    }

    static void CheckCommonCounters(NMonitoring::TDynamicCounterPtr subgroup, const TString& description) {
        UNIT_ASSERT_VALUES_EQUAL_C(subgroup->GetCounter("LocalInFly", false)->Val(), 0, description);
        UNIT_ASSERT_VALUES_EQUAL_C(subgroup->GetCounter("LocalDelayedRequests", false)->Val(), 0, description);
        UNIT_ASSERT_VALUES_EQUAL_C(subgroup->GetCounter("ContinueOverloaded", true)->Val(), 0, description);
        UNIT_ASSERT_VALUES_EQUAL_C(subgroup->GetCounter("ContinueError", true)->Val(), 0, description);
        UNIT_ASSERT_VALUES_EQUAL_C(subgroup->GetCounter("CleanupError", true)->Val(), 0, description);
        UNIT_ASSERT_VALUES_EQUAL_C(subgroup->GetCounter("Cancelled", true)->Val(), 0, description);
    }

    static void CheckTableCounters(NMonitoring::TDynamicCounterPtr subgroup, const TString& description) {
        UNIT_ASSERT_VALUES_EQUAL_C(subgroup->GetCounter("PendingRequestsCount", false)->Val(), 0, description);
        UNIT_ASSERT_VALUES_EQUAL_C(subgroup->GetCounter("FinishingRequestsCount", false)->Val(), 0, description);

        const std::vector<TString> tableQueries = {
            "TCleanupTablesQuery",
            "TRefreshPoolStateQuery",
            "TDelayRequestQuery",
            "TStartFirstDelayedRequestQuery",
            "TStartRequestQuery",
            "TCleanupRequestsQuery",
        };
        for (const auto& operation : tableQueries) {
            auto operationSubgroup = subgroup->GetSubgroup("operation", operation);
            UNIT_ASSERT_VALUES_EQUAL_C(operationSubgroup->GetCounter("FinishError", true)->Val(), 0,
                TStringBuilder() << description << ", unexpected vaule for operation " << operation);
        }
    }

private:
    const TYdbSetupSettings Settings_;
    std::function<void(TServerSettings&)> SettingsTweakFnc_;

    TPortManager PortManager_;
    TServer::TPtr Server_;
    std::unique_ptr<TClient> Client_;
    std::unique_ptr<TDriver> YdbDriver_;
    std::unique_ptr<TTenants> Tenants_;

    TLocalPathId DedicatedTenantPathId;
    TLocalPathId SharedTenantPathId;
    TLocalPathId ServerlessTenantPathId;

    std::unique_ptr<NYdb::NTable::TTableClient> TableClient_;
    std::unique_ptr<NYdb::NTable::TSession> TableClientSession_;
};

}   // anonymous namespace

//// TQueryRunnerResult

EStatus TQueryRunnerResult::GetStatus() const {
    return static_cast<EStatus>(Response.GetYdbStatus());
}

NYql::TIssues TQueryRunnerResult::GetIssues() const {
    NYql::TIssues issues;
    NYql::IssuesFromMessage(Response.GetResponse().GetQueryIssues(), issues);
    return issues;
}

const Ydb::ResultSet& TQueryRunnerResult::GetResultSet(size_t resultIndex) const {
    UNIT_ASSERT_C(resultIndex < ResultSets.size(), "Invalid result set index");
    return ResultSets[resultIndex];
}

const std::vector<Ydb::ResultSet>& TQueryRunnerResult::GetResultSets() const {
    return ResultSets;
}

//// TQueryRunnerResultAsync

TQueryRunnerResult TQueryRunnerResultAsync::GetResult(TDuration timeout) const {
    return AsyncResult.GetValue(timeout);
}

TFuture<void> TQueryRunnerResultAsync::GetFuture() const {
    return AsyncResult.IgnoreResult();
}

bool TQueryRunnerResultAsync::HasValue() const {
    return AsyncResult.HasValue();
}

//// TYdbSetupSettings

NResourcePool::TPoolSettings TYdbSetupSettings::GetDefaultPoolSettings() const {
    NResourcePool::TPoolSettings poolConfig;
    poolConfig.ConcurrentQueryLimit = ConcurrentQueryLimit_;
    poolConfig.QueueSize = QueueSize_;
    poolConfig.QueryCancelAfter = QueryCancelAfter_;
    poolConfig.DatabaseLoadCpuThreshold = DatabaseLoadCpuThreshold_;
    return poolConfig;
}

TIntrusivePtr<IYdbSetup> TYdbSetupSettings::Create(std::function<void(Tests::TServerSettings&)> fnc) const {
    return MakeIntrusive<TWorkloadServiceYdbSetup>(*this, fnc);
}

TString TYdbSetupSettings::GetDedicatedTenantName() const {
    return TStringBuilder() << CanonizePath(DomainName_) << "/test-dedicated";
}

TString TYdbSetupSettings::GetSharedTenantName() const {
    return TStringBuilder() << CanonizePath(DomainName_) << "/test-shared";
}

TString TYdbSetupSettings::GetServerlessTenantName() const {
    return TStringBuilder() << CanonizePath(DomainName_) << "/test-serverless";
}

//// IYdbSetup

void IYdbSetup::WaitFor(TDuration timeout, TString description, std::function<bool(TString&)> callback) {
    TInstant start = TInstant::Now();
    while (TInstant::Now() - start <= timeout) {
        TString errorString;
        if (callback(errorString)) {
            return;
        }
        Cerr << "Wait " << description << " " << TInstant::Now() - start << ": " << errorString << "\n";
        Sleep(TDuration::Seconds(1));
    }
    UNIT_ASSERT_C(false, "Waiting " << description << " timeout. Spent time " << TInstant::Now() - start << " exceeds limit " << timeout);
}

//// Classifier helpers

void WaitForClassifierFail(TIntrusivePtr<IYdbSetup> ydb, const TString& query, const TQueryRunnerSettings& settings, const TString& poolId) {
    ydb->WaitFor(TDuration::Seconds(10), "Resource pool classifier fail", [ydb, query, settings, poolId](TString& errorString) {
        auto result = ydb->ExecuteQuery(query, settings);

        errorString = result.GetIssues().ToOneLineString();
        return result.GetStatus() == NYdb::EStatus::PRECONDITION_FAILED &&
               errorString.Contains(TStringBuilder() << "Resource pool " << poolId << " was disabled due to zero concurrent query limit");
    });
}

void WaitForClassifierFail(TIntrusivePtr<IYdbSetup> ydb, const TQueryRunnerSettings& settings, const TString& poolId) {
    WaitForClassifierFail(ydb, TSampleQueries::TSelect42::Query, settings, poolId);
}

void WaitForClassifierSuccess(TIntrusivePtr<IYdbSetup> ydb, const TString& query, const TQueryRunnerSettings& settings) {
    ydb->WaitFor(TDuration::Seconds(30), "Resource pool classifier success", [ydb, query, settings](TString& errorString) {
        auto result = ydb->ExecuteQuery(query, settings);

        errorString = result.GetIssues().ToOneLineString();
        return result.GetStatus() == NYdb::EStatus::SUCCESS;
    });
}

void WaitForClassifierSuccess(TIntrusivePtr<IYdbSetup> ydb, const TQueryRunnerSettings& settings) {
    WaitForClassifierSuccess(ydb, TSampleQueries::TSelect42::Query, settings);
}

void WaitForClassifierPropagation(TTestActorRuntime& runtime, ui32 nodeIndex, const TString& poolId) {
    const ui32 nodeId = runtime.GetNodeId(nodeIndex);
    const TActorId edgeActor = runtime.AllocateEdgeActor(nodeIndex);

    runtime.Send(NMetadata::NProvider::MakeServiceId(nodeId), edgeActor,
        NActors::NewEvent<NMetadata::NProvider::TEvAskSnapshot>(std::make_shared<TResourcePoolClassifierSnapshotsFetcher>()), nodeIndex);

    const auto response = runtime.GrabEdgeEvent<NMetadata::NProvider::TEvRefreshSubscriberData>(edgeActor, FUTURE_WAIT_TIMEOUT);
    UNIT_ASSERT_C(response, "Timed out waiting for resource pool classifier snapshot refresh");

    // Classifiers and pool settings arrive independently. A query with a
    // classifier snapshot but no target pool in its pool snapshot falls back
    // to the default pool. Populate both caches before launching the query.
    if (poolId) {
        const auto snapshot = response->Get()->GetValidatedSnapshotAs<TResourcePoolClassifierSnapshot>();
        bool found = false;
        for (const auto& [databaseId, configs] : snapshot->GetResourcePoolClassifierConfigs()) {
            for (const auto& [_, classifier] : configs.ByName) {
                if (classifier.GetClassifierSettings().ResourcePool != poolId) {
                    continue;
                }
                found = true;
                runtime.Send(MakeServiceId(nodeId), edgeActor, NActors::NewEvent<TEvSubscribeOnPoolChanges>(databaseId, poolId), nodeIndex);
                const auto pool = runtime.GrabEdgeEvent<TEvUpdatePoolInfo>(edgeActor, FUTURE_WAIT_TIMEOUT);
                UNIT_ASSERT_C(pool && pool->Get()->Config, "Failed to load resource pool " << poolId);
                runtime.Send(MakeWorkloadManagerStateActorId(nodeId), edgeActor,
                    NActors::NewEvent<TEvUpdatePoolInfo>(databaseId, poolId, pool->Get()->Config, pool->Get()->SecurityObject), nodeIndex);
                break;
            }
        }
        UNIT_ASSERT_C(found, "No classifier targets resource pool " << poolId);
    }

    runtime.Send(MakeWorkloadManagerStateActorId(nodeId), edgeActor,
        NActors::NewEvent<NMetadata::NProvider::TEvRefreshSubscriberData>(response->Get()->GetSnapshot()), nodeIndex);
}

}   // namespace NKikimr::NWorkloadManager
