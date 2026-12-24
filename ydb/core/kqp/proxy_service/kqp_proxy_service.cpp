#include "kqp_proxy_service.h"
#include "kqp_proxy_service_impl.h"
#include "kqp_query_text_cache_service.h"

#include <ydb/core/actorlib_impl/long_timer.h>
#include <ydb/core/base/appdata.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/base/feature_flags.h>
#include <ydb/core/base/feature_flags_service.h>
#include <ydb/core/base/interconnect_channels.h>
#include <ydb/core/base/location.h>
#include <ydb/core/base/path.h>
#include <ydb/core/base/request_types.h>
#include <ydb/core/base/statestorage.h>
#include <ydb/core/cms/console/events/configs_dispatcher.h>
#include <ydb/core/cms/console/events/console.h>
#include <ydb/core/fq/libs/checkpoint_storage/storage_service.h>
#include <ydb/core/fq/libs/row_dispatcher/events/data_plane.h>
#include <ydb/core/fq/libs/row_dispatcher/row_dispatcher_service.h>
#include <ydb/core/kqp/common/events/script_executions.h>
#include <ydb/core/kqp/common/simple/current_query_stats.h>
#include <ydb/core/kqp/common/kqp_lwtrace_probes.h>
#include <ydb/core/kqp/common/kqp_timeouts.h>
#include <ydb/core/kqp/common/simple/session_id.h>
#include <ydb/core/kqp/compile_service/kqp_compile_service.h>
#include <ydb/core/kqp/common/warmup/warmup.h>
#include <ydb/core/kqp/compute_actor/kqp_compute_actor.h>
#include <ydb/core/kqp/counters/kqp_counters.h>
#include <ydb/core/kqp/executer_actor/kqp_executer.h>
#include <ydb/core/kqp/federated_query/actors/kqp_federated_query_actors.h>
#include <ydb/core/kqp/federated_query/actors/pq_checkpoint_provider_integration/pq_checkpoint_provider_integration.h>
#include <ydb/core/kqp/federated_query/streaming/streaming_query_controller.h>
#include <ydb/core/kqp/gateway/behaviour/streaming_query/behaviour.h>
#include <ydb/core/kqp/node_service/kqp_node_service.h>
#include <ydb/core/kqp/proxy_service/kqp_query_text_cache_service.h>
#include <ydb/core/kqp/rm_service/kqp_rm_memory_quota.h>
#include <ydb/core/kqp/rm_service/kqp_rm_service.h>
#include <ydb/core/kqp/runtime/scheduler/kqp_compute_scheduler_service.h>
#include <ydb/core/kqp/runtime/scheduler/service/service.h>
#include <ydb/core/kqp/script_executions/finalization/kqp_finalize_script_service.h>
#include <ydb/core/kqp/script_executions/table_queries/kqp_script_executions.h>
#include <ydb/library/yql/providers/common/http_gateway/yql_http_pool_cap_pusher.h>
#include <ydb/core/kqp/session_actor/kqp_worker_common.h>
#include <ydb/core/mon/mon.h>
#include <ydb/core/node_whiteboard/node_whiteboard.h>
#include <ydb/core/protos/tx_datashard.pb.h>
#include <ydb/core/protos/workload_manager_config.pb.h>
#include <ydb/core/resource_pools/resource_pool_settings.h>
#include <ydb/core/sys_view/common/registry.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/ydb_convert/ydb_convert.h>
#include <ydb/library/aclib/user_context.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/interconnect.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/actors/http/http.h>
#include <ydb/library/actors/interconnect/interconnect.h>
#include <ydb/library/security/util.h>
#include <ydb/library/ydb_issue/issue_helpers.h>
#include <ydb/library/yql/dq/actors/common/dq_schedulable.h>
#include <ydb/library/yql/dq/actors/compute/dq_checkpoints.h>
#include <ydb/library/yql/dq/actors/spilling/spilling.h>
#include <ydb/library/yql/dq/actors/spilling/spilling_file.h>
#include <ydb/library/yql/dq/runtime/dq_channel_service.h>
#include <ydb/library/yql/providers/common/http_gateway/yql_http_gateway.h>
#include <ydb/library/yql/providers/common/http_gateway/yql_http_pool_cap_pusher.h>
#include <ydb/library/yql/utils/actor_log/log.h>
#include <ydb/public/sdk/cpp/src/library/operation_id/protos/operation_id.pb.h>
#include <ydb/services/metadata/service.h>

#include <yql/essentials/core/services/mounts/yql_mounts.h>
#include <yql/essentials/providers/common/provider/yql_provider_names.h>

#include <library/cpp/lwtrace/mon/mon_lwtrace.h>
#include <library/cpp/monlib/service/pages/templates.h>
#include <library/cpp/resource/resource.h>
#include <library/cpp/string_utils/quote/quote.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::KQP_PROXY

namespace NKikimr::NKqp {

namespace {

static constexpr TDuration DEFAULT_KEEP_ALIVE_TIMEOUT = TDuration::MilliSeconds(5000);
static constexpr TDuration DEFAULT_EXTRA_TIMEOUT_WAIT = TDuration::MilliSeconds(50);
static constexpr TDuration DEFAULT_CREATE_SESSION_TIMEOUT = TDuration::MilliSeconds(5000);

using VSessions = NKikimr::NSysView::Schema::QuerySessions;
using namespace NKikimrConfig;


std::optional<ui32> TryDecodeYdbSessionId(const TString& sessionId) {
    if (sessionId.empty()) {
        return std::nullopt;
    }

    try {
        NOperationId::TOperationId opId(sessionId);
        ui32 nodeId;
        const auto& nodeIds = opId.GetValue("node_id");
        if (nodeIds.size() != 1) {
            return std::nullopt;
        }

        // TActorId keeps only the low bits of a node id, so a larger one would name another node
        if (!TryFromString(*nodeIds[0], nodeId) || nodeId == 0 || nodeId > TActorId::MaxNodeId) {
            return std::nullopt;
        }

        return nodeId;
    } catch (...) {
        return std::nullopt;
    }

    return std::nullopt;
}

// The query can't change data. Like ReplyTxStateUnknown of the data executer, a query whose outcome is unknown may be
// reported as retryable only then.
bool IsReadOnlyQuery(const TEvKqp::TEvQueryRequest& request) {
    switch (request.GetAction()) {
        case NKikimrKqp::QUERY_ACTION_EXPLAIN:
        case NKikimrKqp::QUERY_ACTION_VALIDATE:
        case NKikimrKqp::QUERY_ACTION_PREPARE:
        case NKikimrKqp::QUERY_ACTION_PARSE:
            return true;
        case NKikimrKqp::QUERY_ACTION_EXECUTE:
        case NKikimrKqp::QUERY_ACTION_EXECUTE_PREPARED:
            break;
        default:
            return false;
    }
    if (!request.HasTxControl() || !request.GetTxControl().has_begin_tx()) {
        return false; // an implicit transaction, or a statement of a transaction that may write
    }
    switch (request.GetTxControl().begin_tx().tx_mode_case()) {
        case Ydb::Table::TransactionSettings::kOnlineReadOnly:
        case Ydb::Table::TransactionSettings::kStaleReadOnly:
        case Ydb::Table::TransactionSettings::kSnapshotReadOnly:
            return true;
        default:
            return false;
    }
}

// The cookie of a subscription to the interconnect session that takes a forwarded query. Its bit keeps the cookie
// apart from those of other subscriptions of the proxy, such as the request ids of remote proxies.
constexpr ui64 ForwardSubscriptionCookieBit = 1ull << 63;

TString EncodeSessionId(ui32 nodeId, const TString& id) {
    return TStringBuilder()
        << "ydb://session/" << static_cast<int>(Ydb::TOperationId::SESSION_YQL)
        << "?node_id=" << nodeId
        << "&id=" << CGIEscapeRet(Base64Encode(id));
}

std::unique_ptr<TEvKqp::TEvKillSessionResponse> MakeKillSessionResponse(
    const TString& sessionId, Ydb::StatusIds::StatusCode status, const TString& message = {})
{
    auto response = std::make_unique<TEvKqp::TEvKillSessionResponse>();
    response->Record.SetSessionId(sessionId);
    response->Record.SetStatus(status);
    if (!message.empty()) {
        NYql::TIssues issues;
        issues.AddIssue(MakeIssue(NKikimrIssues::TIssuesIds::DEFAULT_ERROR, message));
        NYql::IssuesToMessage(issues, response->Record.MutableIssues());
    }
    return response;
}

// Keep the remote-node subscription separate from the proxy's attached sessions.
class TKqpKillSessionRelay : public TActorBootstrapped<TKqpKillSessionRelay> {
public:
    TKqpKillSessionRelay(TEvKqp::TEvKillSessionRequest::TPtr request, ui32 nodeId)
        : Request(std::move(request))
        , ReplyTo(Request->Sender)
        , ReplyCookie(Request->Cookie)
        , SessionId(Request->Get()->Record.GetSessionId())
        , NodeId(nodeId)
    {}

    void Bootstrap() {
        const auto now = TActivationContext::Now();
        const auto deadline = TInstant::MicroSeconds(Request->Get()->Record.GetDeadlineUs());
        if (deadline <= now) {
            Reply(Ydb::StatusIds::TIMEOUT, "Session termination deadline exceeded");
            return;
        }

        Become(&TKqpKillSessionRelay::StateWork);
        if (deadline != TInstant::Max()) {
            Schedule(deadline - now, new TEvents::TEvWakeup());
        }
        Send(MakeKqpProxyID(NodeId), Request->Release().Release(),
            IEventHandle::FlagTrackDelivery | IEventHandle::FlagSubscribeOnSession);
    }

private:
    void Reply(Ydb::StatusIds::StatusCode status, const TString& message) {
        Send(ReplyTo, MakeKillSessionResponse(SessionId, status, message).release(), 0, ReplyCookie);
        PassAway();
    }

    void Handle(TEvKqp::TEvKillSessionResponse::TPtr& ev) {
        Send(ReplyTo, ev->Release().Release(), 0, ReplyCookie);
        PassAway();
    }

    void PassAway() override {
        Send(TActivationContext::InterconnectProxy(NodeId), new TEvents::TEvUnsubscribe());
        TActorBootstrapped::PassAway();
    }

    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvKqp::TEvKillSessionResponse, Handle);
            cFunc(TEvents::TEvWakeup::EventType, HandleTimeout);
            cFunc(TEvents::TEvUndelivered::EventType, HandleUnavailable);
            cFunc(TEvInterconnect::TEvNodeDisconnected::EventType, HandleUnavailable);
            IgnoreFunc(TEvInterconnect::TEvNodeConnected);
        }
    }

    void HandleTimeout() {
        Reply(Ydb::StatusIds::TIMEOUT, "Session termination deadline exceeded");
    }

    void HandleUnavailable() {
        Reply(Ydb::StatusIds::UNAVAILABLE, "Session owner node is unavailable");
    }

    TEvKqp::TEvKillSessionRequest::TPtr Request;
    const TActorId ReplyTo;
    const ui64 ReplyCookie;
    const TString SessionId;
    const ui32 NodeId;
};

class TKqpTempTablesAgentActor: public TActorBootstrapped<TKqpTempTablesAgentActor> {
public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::KQP_PROXY_ACTOR;
    }

    explicit TKqpTempTablesAgentActor()
    {}

    void Bootstrap() {
        Become(&TKqpTempTablesAgentActor::StateWork);
    }

    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(NSchemeShard::TEvSchemeShard::TEvOwnerActorAck, HandleNoop)
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

private:
    template<typename T>
    void HandleNoop(T&) {
    }
};

class TKqpProxyService : public TActorBootstrapped<TKqpProxyService> {
    struct TEvPrivate {
        enum EEv {
            EvCollectPeerProxyData = EventSpaceBegin(TEvents::ES_PRIVATE),
            EvOnRequestTimeout,
            EvCloseIdleSessions,
            EvWarmupGateFallback,
            EvKillSessionTimeout,
        };

        struct TEvCollectPeerProxyData: public TEventLocal<TEvCollectPeerProxyData, EEv::EvCollectPeerProxyData> {};

        struct TEvWarmupGateFallback : public TEventLocal<TEvWarmupGateFallback, EEv::EvWarmupGateFallback> {};

        struct TEvOnRequestTimeout: public TEventLocal<TEvOnRequestTimeout, EEv::EvOnRequestTimeout> {
            ui64 RequestId;
            TDuration Timeout;
            TDuration InitialTimeout;
            NYql::NDqProto::StatusIds::StatusCode Status;
            int Round;

            TEvOnRequestTimeout(ui64 requestId, TDuration timeout, NYql::NDqProto::StatusIds::StatusCode status, int round)
                : RequestId(requestId)
                , Timeout(timeout)
                , InitialTimeout(timeout)
                , Status(status)
                , Round(round)
            {}

            void TickNextRound() {
                ++Round;
                Timeout = DEFAULT_EXTRA_TIMEOUT_WAIT;
            }
        };

        struct TEvCloseIdleSessions : public TEventLocal<TEvCloseIdleSessions, EEv::EvCloseIdleSessions> {};

        struct TEvKillSessionTimeout : public TEventLocal<TEvKillSessionTimeout, EEv::EvKillSessionTimeout> {
            explicit TEvKillSessionTimeout(ui64 requestId)
                : RequestId(requestId)
            {}

            const ui64 RequestId;
        };
    };

    enum class EDelayedRequestType {
        QueryRequest,
        ScriptRequest,
        ForgetScriptExecutionOperation,
        GetScriptExecutionOperation,
        ListScriptExecutionOperations,
        CancelScriptExecutionOperation,
        GetScriptExecutionPhysicalGraph,
        FetchScriptResults,
        EnsureScriptExecutionTables,
    };

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::KQP_PROXY_ACTOR;
    }

    TKqpProxyService(const NKikimrConfig::TLogConfig& logConfig,
        const NKikimrConfig::TTableServiceConfig& tableServiceConfig,
        const NKikimrConfig::TQueryServiceConfig& queryServiceConfig,
        const NKikimrConfig::TTliConfig& tliConfig,
        TVector<NKikimrKqp::TKqpSetting>&& settings,
        std::shared_ptr<IQueryReplayBackendFactory> queryReplayFactory,
        std::shared_ptr<TKqpProxySharedResources>&& kqpProxySharedResources,
        IKqpFederatedQuerySetupFactory::TPtr federatedQuerySetupFactory,
        std::shared_ptr<NYql::NDq::IS3ActorsFactory> s3ActorsFactory
        ): LogConfig(logConfig)
        , TableServiceConfig(tableServiceConfig)
        , QueryServiceConfig(queryServiceConfig)
        , TliConfig(tliConfig)
        , FeatureFlags()
        , KqpSettings(std::make_shared<const TKqpSettings>(std::move(settings)))
        , FederatedQuerySetupFactory(federatedQuerySetupFactory)
        , QueryReplayFactory(std::move(queryReplayFactory))
        , PendingRequests()
        , ModuleResolverState()
        , KqpProxySharedResources(std::move(kqpProxySharedResources))
        , S3ActorsFactory(std::move(s3ActorsFactory))
    {}

    void Bootstrap(const TActorContext &ctx) {
        NLwTraceMonPage::ProbeRegistry().AddProbesList(LWTRACE_GET_PROBES(KQP_PROVIDER));
        Counters = MakeIntrusive<TKqpCounters>(AppData()->Counters, &TlsActivationContext->AsActorContext());
        VectorIndexLevelsCache = MakeIntrusive<TVectorIndexLevelsCache>(
            GetServiceCounters(AppData()->Counters, "kqp"));
        ctx.Register(CreateVectorIndexLevelsCacheMaintainer(
            VectorIndexLevelsCache, GetKqpResourceManager(), TableServiceConfig.GetResourceManager()));
        FeatureFlags = AppData()->FeatureFlags;
        SecureScriptExecutions = FeatureFlags.GetEnableSecureScriptExecutions();
        Send(MakeFeatureFlagsServiceID(), new TEvFeatureFlags::TEvSubscribe("KQP script execution tables"));
        // The implementation is chosen once per node start (EnableCompileCacheV2 requires a restart).
        const bool compileCacheV2 = FeatureFlags.GetEnableCompileCacheV2();
        QueryCache = CreateKqpQueryCache(compileCacheV2,
            TableServiceConfig.GetCompileQueryCacheSize(), TDuration::Seconds(TableServiceConfig.GetCompileQueryCacheTTLSec()), Counters);
        WarmupApplicable = IsCompileCacheWarmupEnabled(TableServiceConfig, AppData()->TenantName,
            AppData()->DomainsInfo->Domain ? AppData()->DomainsInfo->Domain->Name : TString());
        WarmupGateOpen = !WarmupApplicable;
        if (WarmupApplicable) {
            const auto warmupHardDeadline = NKqp::ImportWarmupConfigFromProto(
                TableServiceConfig.GetCompileCacheWarmupConfig()).HardDeadline;
            Schedule(warmupHardDeadline, new TEvPrivate::TEvWarmupGateFallback());
        }
        // NOTE: some important actors are constructed within next call
        FederatedQuerySetup = FederatedQuerySetupFactory->Make(ctx.ActorSystem());
        if (FederatedQuerySetup) {
            FederatedQuerySetup->CheckpointProviderIntegrations.try_emplace(
                TString(NYql::PqProviderName),
                CreatePqCheckpointProviderIntegration(TActivationContext::ActorSystem(), FederatedQuerySetup->PqGatewayFactory->CreatePqGateway(), *FederatedQuerySetup->Driver, FederatedQuerySetup->CredentialsFactory)
            );
            FederatedQuerySetup->StreamingQueryControllerFactory = CreateStreamingQueryControllerFactory(
                FederatedQuerySetup->PqGatewayFactory,
                FederatedQuerySetup->CheckpointProviderIntegrations
            );
        }
        AsyncIoFactory = CreateKqpAsyncIoFactory(Counters, FederatedQuerySetup, S3ActorsFactory, VectorIndexLevelsCache);
        ModuleResolverState = MakeIntrusive<TModuleResolverState>();

        LocalSessions = std::make_unique<TLocalSessionsRegistry>(AppData()->RandomProvider);
        ExecuterConfig = MakeIntrusive<TExecuterMutableConfig>();
        ExecuterConfig->ApplyFromTableServiceConfig(TableServiceConfig);
        RebuildKqpConfig();
        RebuildSharedServiceConfigs();

        {
            auto& icb = *AppData()->Icb;
            TControlBoard::RegisterSharedControl(
                MkqlInitialMemoryLimit, icb.KQPSessionControls.MkqlInitialMemoryLimit);
            TControlBoard::RegisterSharedControl(
                MkqlMaxMemoryLimit, icb.KQPSessionControls.MkqlMaxMemoryLimit);
        }

        RandomProvider = AppData()->RandomProvider;
        if (!GetYqlDefaultModuleResolver(ModuleResolverState->ExprCtx, ModuleResolverState->ModuleResolver)) {
            TStringStream errorStream;
            ModuleResolverState->ExprCtx.IssueManager.GetIssues().PrintTo(errorStream);

            YDB_LOG_ERROR("Failed to load default YQL",
                {"libraries", errorStream.Str()});
            PassAway();
        }

        ModuleResolverState->FreezeGuardHolder =
            MakeHolder<NYql::TExprContext::TFreezeGuard>(ModuleResolverState->ExprCtx);

        UpdateYqlLogLevels();

        // Subscribe for TableService & Logger & FeatureFlags & TliConfig config changes
        ui32 tableServiceConfigKind = (ui32)NKikimrConsole::TConfigItem::TableServiceConfigItem;
        ui32 logConfigKind = (ui32)NKikimrConsole::TConfigItem::LogConfigItem;
        ui32 featureFlagsKind = (ui32)NKikimrConsole::TConfigItem::FeatureFlagsItem;
        ui32 queryServiceConfigKind = (ui32)NKikimrConsole::TConfigItem::QueryServiceConfigItem;
        ui32 tliConfigKind = (ui32)NKikimrConsole::TConfigItem::TliConfigItem;
        Send(NConsole::MakeConfigsDispatcherID(SelfId().NodeId()),
            new NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionRequest(
                {tableServiceConfigKind, logConfigKind, featureFlagsKind, queryServiceConfigKind, tliConfigKind}),
            IEventHandle::FlagTrackDelivery);

        WhiteBoardService = NNodeWhiteboard::MakeNodeWhiteboardServiceId(SelfId().NodeId());

        if (auto& cfg = TableServiceConfig.GetSpillingServiceConfig().GetLocalFileConfig(); cfg.GetEnable()) {
            SpillingService = TActivationContext::Register(NYql::NDq::CreateDqLocalFileSpillingService(
                NYql::NDq::TFileSpillingServiceConfig{
                    .Root = cfg.GetRoot(),
                    .MaxTotalSize = cfg.GetMaxTotalSize(),
                    .IoThreadPoolWorkersCount = cfg.GetIoThreadPool().GetWorkersCount(),
                    .IoThreadPoolQueueSize = cfg.GetIoThreadPool().GetQueueSize(),
                    .CleanupOnShutdown = false,
                    .RequireExistingRoot = FeatureFlags.GetEnableStrictSpillingRoot()
                },
                Counters));
            TActivationContext::ActorSystem()->RegisterLocalService(
                NYql::NDq::MakeDqLocalFileSpillingServiceID(SelfId().NodeId()), SpillingService);

            if (NActors::TMon* mon = AppData()->Mon) {
                NMonitoring::TIndexMonPage* actorsMonPage = mon->RegisterIndexPage("actors", "Actors");
                mon->RegisterActorPage(actorsMonPage, "kqp_spilling_file", "KQP Local File Spilling Service", false,
                    TActivationContext::ActorSystem(), SpillingService);
            }
        }

        // Create finalize script service
        const auto& finalizeScriptService = Register(CreateKqpFinalizeScriptService(
            QueryServiceConfig, FederatedQuerySetup, S3ActorsFactory
        ));
        TActivationContext::ActorSystem()->RegisterLocalService(MakeKqpFinalizeScriptServiceId(SelfId().NodeId()), finalizeScriptService);

        // Create compile service
        CompileService = TActivationContext::Register(CreateKqpCompileService(
            QueryCache, compileCacheV2,
            TableServiceConfig, QueryServiceConfig,
            KqpSettings, ModuleResolverState, Counters, std::move(QueryReplayFactory), FederatedQuerySetup));
        TActivationContext::ActorSystem()->RegisterLocalService(
            MakeKqpCompileServiceID(SelfId().NodeId()), CompileService);
        TActivationContext::ActorSystem()->RegisterLocalService(
            MakeKqpColumnExpressionValidationID(SelfId().NodeId()), CompileService);

        if (TableServiceConfig.GetEnableAsyncComputationPatternCompilation()) {
            IActor* ComputationPatternServiceActor = CreateKqpCompileComputationPatternService(TableServiceConfig, Counters);
            ui32 batchPoolId = AppData(ctx)->BatchPoolId;
            CompileComputationPatternService = ctx.Register(ComputationPatternServiceActor, TMailboxType::HTSwap, batchPoolId);
            TActivationContext::ActorSystem()->RegisterLocalService(
                MakeKqpCompileComputationPatternServiceID(SelfId().NodeId()), CompileComputationPatternService);
        }

        NYql::NDq::TDqChannelLimits limits;
        limits.EnableSpillingChannelBackpressure = TableServiceConfig.GetEnableSpillingChannelBackpressure();

        if (TableServiceConfig.HasDqChannelConfig()) {
            auto& config = TableServiceConfig.GetDqChannelConfig();
            limits.LocalChannelInflightBytes  = config.GetLocalChannelInflightBytes();
            limits.LocalChannelColdInflightBytes = config.GetLocalChannelColdInflightBytes();
            limits.RemoteChannelInflightBytes = config.GetRemoteChannelInflightBytes();
            limits.RemoteChannelColdInflightBytes = config.GetRemoteChannelColdInflightBytes();
            limits.RemoteSessionInflightBytes = config.GetRemoteSessionInflightBytes();
            limits.ReconciliationCount = config.GetReconciliationCount();
            limits.CleanupPeriod = TDuration::MilliSeconds(config.GetCleanupPeriodMs());
            limits.IdlePingPeriod = TDuration::MilliSeconds(config.GetIdlePingPeriodMs());
            limits.IdleDestroyPeriod = TDuration::MilliSeconds(config.GetIdleDestroyPeriodMs());
            limits.EnableChannelNotifications = config.GetEnableChannelNotifications();
            limits.UnboundWaitPeriod = TDuration::MilliSeconds(config.GetUnboundWaitPeriodMs());
        } else { // deprecated
            limits.LocalChannelInflightBytes  = TableServiceConfig.GetLocalChannelInflightBytes();
            limits.RemoteChannelInflightBytes = TableServiceConfig.GetRemoteChannelInflightBytes();
            limits.RemoteSessionInflightBytes = TableServiceConfig.GetNodeSessionIcInflightBytes();
            limits.ReconciliationCount = TableServiceConfig.GetDqChannelReconciliationCount();
        }

        ui32 channelPoolId = AppData()->UserPoolId;
        // {
        //     auto it = AppData()->ServicePools.find("Interconnect");
        //     if (it != AppData()->ServicePools.end()) {
        //         channelPoolId = it->second;
        //     }
        // }

        static_assert(NYql::NDq::DqIcChannelData == TInterconnectChannels::IC_DQ_DATA);
        static_assert(NYql::NDq::DqIcChannelControl == TInterconnectChannels::IC_DQ_CONTROL);

        auto channelServiceActorId = TActivationContext::Register(
            NYql::NDq::CreateLocalChannelServiceActor(TActivationContext::ActorSystem(), SelfId().NodeId(),
            Counters->GetChannelCounters(), limits, channelPoolId, ChannelService),
            TActorId{}, TMailboxType::HTSwap, channelPoolId);
        ChannelService->SetServiceActorId(channelServiceActorId);
        TActivationContext::ActorSystem()->RegisterLocalService(
            NYql::NDq::MakeChannelServiceActorID(SelfId().NodeId()), channelServiceActorId);

        if (NActors::TMon* mon = AppData()->Mon) {
            NMonitoring::TIndexMonPage* actorsMonPage = mon->RegisterIndexPage("actors", "Actors");
            mon->RegisterActorPage(actorsMonPage, "kqp_channels", "KQP Channels", false,
                TActivationContext::ActorSystem(), channelServiceActorId);
        }

        ResourceManager_ = GetKqpResourceManager();
        CaFactory_ = NComputeActor::MakeKqpCaFactory(
            TableServiceConfig.GetResourceManager(), ResourceManager_, AsyncIoFactory, FederatedQuerySetup, ChannelService);

        KqpNodeService = TActivationContext::Register(CreateKqpNodeService(TableServiceConfig, ResourceManager_, CaFactory_, Counters, AsyncIoFactory, FederatedQuerySetup));
        TActivationContext::ActorSystem()->RegisterLocalService(
            MakeKqpNodeServiceID(SelfId().NodeId()), KqpNodeService);

        auto updateFairSharePeriod = TDuration::MilliSeconds(TableServiceConfig.GetComputeSchedulerSettings().GetUpdateFairShareMs());
        KqpComputeSchedulerService = TActivationContext::Register(CreateKqpComputeSchedulerService(updateFairSharePeriod));
        TActivationContext::ActorSystem()->RegisterLocalService(
            NKqp::MakeKqpSchedulerServiceId(SelfId().NodeId()), KqpComputeSchedulerService);

        if (auto gateway = FederatedQuerySetup ? FederatedQuerySetup->HttpGateway : nullptr) {
            if (auto scheduler = AppData()->KqpComputeScheduler) {
                const auto& httpGatewayConfig = QueryServiceConfig.GetHttpGateway();
                const size_t maxHandlers = httpGatewayConfig.HasMaxInFlightCount()
                    ? httpGatewayConfig.GetMaxInFlightCount() : 1024;
                const auto PoolCapsPushPeriod = TDuration::MilliSeconds(500);
                const double MinDefaultPoolShare = 0.1;

                auto poolSharesProvider = [scheduler]() {
                    THashMap<NYql::NDq::TWorkScope, double> result;
                    for (const auto& [fullPoolId, share] : scheduler->GetLeafPoolFairShares()) {
                        result[NYql::NDq::TWorkScope{
                            .Namespace = fullPoolId.DatabaseId,
                            .Name = fullPoolId.PoolId,
                        }] = share;
                    }
                    return result;
                };
                auto* pusher = NYql::CreateHttpPoolCapPusher(
                    std::move(poolSharesProvider),
                    gateway,
                    PoolCapsPushPeriod,
                    maxHandlers,
                    MinDefaultPoolShare);
                TActivationContext::Register(pusher);
            }
        }

        NActors::TMon* mon = AppData()->Mon;
        if (mon) {
            NMonitoring::TIndexMonPage* actorsMonPage = mon->RegisterIndexPage("actors", "Actors");
            mon->RegisterActorPage(actorsMonPage, "kqp_proxy", "KQP Proxy", false,
                TActivationContext::ActorSystem(), SelfId());
        }

        KqpQueryTextCacheService = TActivationContext::Register(CreateKqpQueryTextCacheService());
        TActivationContext::ActorSystem()->RegisterLocalService(
            MakeKqpQueryTextCacheServiceId(SelfId().NodeId()), KqpQueryTextCacheService);

        KqpRmServiceActor = MakeKqpRmServiceID(SelfId().NodeId());

        KqpTempTablesAgentActor = Register(new TKqpTempTablesAgentActor());

        InitSharedReading();
        InitCheckpointStorage();
        InitDescribeResourceIdService();
        InitAccessServiceService();

        Become(&TKqpProxyService::MainState);
        StartCollectPeerProxyData();
        AskSelfNodeInfo();
        ScheduleIdleSessionCheck(TDuration::Seconds(2));
    }

    TDuration GetSessionIdleDuration() const {
        return TDuration::Seconds(TableServiceConfig.GetSessionIdleDurationSeconds());
    }

    void RebuildKqpConfig() {
        auto cfg = MakeIntrusive<NYql::TKikimrConfiguration>();
        cfg->Init(KqpSettings->DefaultSettings.GetDefaultSettings(),
            TString(DefaultKikimrPublicClusterName), KqpSettings->Settings, false);
        cfg->ApplyServiceConfig(TableServiceConfig);
        cfg->FreezeDefaults();
        KqpConfig = std::move(cfg);
    }

    void RebuildSharedServiceConfigs() {
        SharedTableServiceConfig = std::make_shared<const NKikimrConfig::TTableServiceConfig>(TableServiceConfig);
        SharedQueryServiceConfig = std::make_shared<const NKikimrConfig::TQueryServiceConfig>(QueryServiceConfig);
        SharedTliConfig = std::make_shared<const NKikimrConfig::TTliConfig>(TliConfig);
    }

    void ScheduleIdleSessionCheck(const TDuration& scheduleInterval) {
        if (!ShutdownState) {
            Schedule(scheduleInterval, new TEvPrivate::TEvCloseIdleSessions());
        }
    }

    void Handle(TEvPrivate::TEvCloseIdleSessions::TPtr&) {
        bool hasMoreToShutdown = CheckIdleSessions();
        if (hasMoreToShutdown) {
            // we already performed several session shutdowns, but there are many sessions to
            // be shutdowned. so we need to speadup the process.
            static const TDuration quickIdleCheckInterval = TDuration::MilliSeconds(10);
            ScheduleIdleSessionCheck(quickIdleCheckInterval);
        } else {
            static const TDuration defaultIdleCheckInterval = TDuration::Seconds(2);
            ScheduleIdleSessionCheck(defaultIdleCheckInterval);
            SendWhiteboardStats();
        }
    }

    bool CheckIdleSessions(const ui32 maxSessionsToClose = 10) {
        ui32 closedIdleSessions = 0;
        const NActors::TMonotonic now = TActivationContext::Monotonic();
        while(true) {
            const TKqpSessionInfo* sessionInfo = LocalSessions->GetIdleSession(now);
            if (sessionInfo == nullptr)
                return false;

            Counters->ReportSessionActorClosedIdle(sessionInfo->DbCounters);
            LocalSessions->StopIdleCheck(sessionInfo);
            SendSessionClose(sessionInfo);
            ++closedIdleSessions;

            if (closedIdleSessions > maxSessionsToClose) {
                return true;
            }
        }
    }

    void SendSessionClose(const TKqpSessionInfo* sessionInfo) {
        auto closeSessionEv = std::make_unique<TEvKqp::TEvCloseSessionRequest>();
        closeSessionEv->Record.MutableRequest()->SetSessionId(sessionInfo->SessionId);
        Send(sessionInfo->WorkerId, closeSessionEv.release(), IEventHandle::FlagTrackDelivery);
    }

    void AskSelfNodeInfo() {
        Send(GetNameserviceActorId(), new TEvInterconnect::TEvGetNode(SelfId().NodeId()));
    }

    void Handle(TEvInterconnect::TEvNodeInfo::TPtr& ev) {
        if (const auto& node = ev->Get()->Node) {
            SelfDataCenterId = node->Location.GetDataCenterId();
        } else {
            SelfDataCenterId = TString();
        }
    }

    void StartCollectPeerProxyData() {
        Send(SelfId(), new TEvPrivate::TEvCollectPeerProxyData());
    }

    void PassAway() override {
        Send(MakeFeatureFlagsServiceID(), new TEvFeatureFlags::TEvUnsubscribe());
        Send(CompileService, new TEvents::TEvPoisonPill());

        Send(KqpTempTablesAgentActor, new TEvents::TEvPoisonPill());

        if (TableServiceConfig.GetEnableAsyncComputationPatternCompilation()) {
            Send(CompileComputationPatternService, new TEvents::TEvPoisonPill());
        }

        Send(SpillingService, new TEvents::TEvPoison);
        Send(KqpNodeService, new TEvents::TEvPoison);

        Send(KqpComputeSchedulerService, new TEvents::TEvPoison());
        Send(KqpQueryTextCacheService, new TEvents::TEvPoison());
        if (RowDispatcherService) {
            Send(RowDispatcherService, new TEvents::TEvPoison());
        }
        if (CheckpointStorageService) {
            Send(CheckpointStorageService, new TEvents::TEvPoison());
        }
        if (DescribeResourceIdService) {
            Send(DescribeResourceIdService, new TEvents::TEvPoison());
        }
        if (AccessServiceService) {
            Send(AccessServiceService, new TEvents::TEvPoison());
        }

        LocalSessions->ForEachNode([this](TNodeId node) {
            Send(TActivationContext::InterconnectProxy(node), new TEvents::TEvUnsubscribe);
        });
        for (const auto& [node, _] : RemoteRequests) {
            if (LocalSessions->FindSessions(node).empty()) {
                Send(TActivationContext::InterconnectProxy(node), new TEvents::TEvUnsubscribe);
            }
        }

        DatabasesCache.StopSubscriberActor(ActorContext());

        return TActor::PassAway();
    }

    void Handle(NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionResponse::TPtr&) {
        YDB_LOG_DEBUG("Subscribed for config changes");
    }

    void Handle(NConsole::TEvConsole::TEvConfigNotificationRequest::TPtr& ev) {
        auto &event = ev->Get()->Record;

        TableServiceConfig.Swap(event.MutableConfig()->MutableTableServiceConfig());
        YDB_LOG_DEBUG("Updated table service config");

        ExecuterConfig->ApplyFromTableServiceConfig(TableServiceConfig);
        RebuildKqpConfig();

        LogConfig.Swap(event.MutableConfig()->MutableLogConfig());
        UpdateYqlLogLevels();

        auto* newFeatureFlags = event.MutableConfig()->MutableFeatureFlags();
        FeatureFlags.Swap(newFeatureFlags);

        if (event.GetConfig().HasQueryServiceConfig()) {
            QueryServiceConfig.Swap(event.MutableConfig()->MutableQueryServiceConfig());
        }

        if (event.GetConfig().HasTliConfig()) {
            TliConfig.Swap(event.MutableConfig()->MutableTliConfig());
        }

        RebuildSharedServiceConfigs();
        InitSharedReading();
        InitCheckpointStorage();
        InitDescribeResourceIdService();
        InitAccessServiceService();

        auto responseEv = MakeHolder<NConsole::TEvConsole::TEvConfigNotificationResponse>(event);
        Send(ev->Sender, responseEv.Release(), IEventHandle::FlagTrackDelivery, ev->Cookie);
    }

    void Handle(TEvents::TEvUndelivered::TPtr& ev) {
        switch (ev->Get()->SourceType) {
            case NConsole::TEvConfigsDispatcher::EvSetConfigSubscriptionRequest:
                YDB_LOG_CRIT("Failed to deliver subscription request to config dispatcher");
                break;

            case NConsole::TEvConsole::EvConfigNotificationResponse:
                YDB_LOG_ERROR("Failed to deliver config notification response");
                break;

            case NNodeWhiteboard::TEvWhiteboard::EvSystemStateRequest:
                YDB_LOG_DEBUG("Failed to get system details");
                break;

            case TKqpEvents::EvCreateSessionRequest: {
                YDB_LOG_DEBUG("Remote create session request failed");
                ReplyProcessError(Ydb::StatusIds::UNAVAILABLE, "Session not found.", ev->Cookie);
                break;
            }

            case TKqpEvents::EvQueryRequest:
            case TKqpEvents::EvPingSessionRequest: {
                YDB_LOG_DEBUG("Session not found",
                    {"targetId", ev->Sender},
                    {"requestId", ev->Cookie});

                ReplyProcessError(Ydb::StatusIds::BAD_SESSION, "Session not found.", ev->Cookie);
                RemoveSession("", ev->Sender);
                break;
            }

            case TKqpEvents::EvCloseSessionRequest: {
                YDB_LOG_WARN("Session close request was undelivered",
                    {"targetId", ev->Sender});
                RemoveSession("", ev->Sender);
                break;
            }

            default:
                YDB_LOG_ERROR("Undelivered event with unexpected source",
                    {"type", ev->Get()->SourceType});
                break;
        }
    }

    void Handle(TEvKqp::TEvInitiateShutdownRequest::TPtr& ev) {
        YDB_LOG_NOTICE("KQP proxy shutdown requested");
        ShutdownRequested = true;
        ShutdownState.Reset(ev->Get()->ShutdownState.Get());
        ShutdownState->Update(LocalSessions->size());
        auto& shs = TableServiceConfig.GetShutdownSettings();
        ui32 hardTimeout = shs.GetHardTimeoutMs();
        ui32 softTimeout = shs.GetSoftTimeoutMs();
        for(auto& [idx, sessionInfo] : *LocalSessions) {
            Send(sessionInfo.WorkerId, new TEvKqp::TEvInitiateSessionShutdown(softTimeout, hardTimeout));
            if (sessionInfo.AttachedRpcId) {
                auto ev = AppData()->FeatureFlags.GetEnableNodeShutdownHints()
                    ? CreateEvCloseSessionResponseWithNodeShutdown(sessionInfo.SessionId)
                    : CreateEvCloseSessionResponse(sessionInfo.SessionId);
                Send(sessionInfo.AttachedRpcId, ev.release());
            }
        }
    }

    bool CreateRemoteSession(TEvKqp::TEvCreateSessionRequest::TPtr& ev, ui64 requestId) {
        auto& event = ev->Get()->Record;
        if (!event.GetCanCreateRemoteSession() || LocalDatacenterProxies.empty()) {
            return false;
        }

        const auto& sbs = TableServiceConfig.GetSessionBalancerSettings();
        if (!sbs.GetSupportRemoteSessionCreation()) {
            return false;
        }

        ui64 randomNumber = RandomProvider->GenRand();
        ui32 nodeId = LocalDatacenterProxies[randomNumber % LocalDatacenterProxies.size()];
        if (nodeId == SelfId().NodeId()){
            return false;
        }

        std::unique_ptr<TEvKqp::TEvCreateSessionRequest> remoteRequest = std::make_unique<TEvKqp::TEvCreateSessionRequest>();
        remoteRequest->Record.CopyFrom(event);
        remoteRequest->Record.SetCanCreateRemoteSession(false);

        Send(MakeKqpProxyID(nodeId), remoteRequest.release(), IEventHandle::FlagTrackDelivery, requestId);
        TDuration timeout = DEFAULT_CREATE_SESSION_TIMEOUT;
        StartQueryTimeout(requestId, timeout);
        return true;
    }

    void Handle(TEvKqp::TEvCreateSessionRequest::TPtr& ev) {
        auto& event = ev->Get()->Record;
        auto& request = event.GetRequest();
        TKqpRequestInfo requestInfo(event.GetTraceId());
        ui64 requestId = PendingRequests.RegisterRequest(ev->Sender, ev->Cookie, event.GetTraceId(), TKqpEvents::EvCreateSessionRequest);
        if (CreateRemoteSession(ev, requestId)) {
            return;
        }

        auto responseEv = MakeHolder<TEvKqp::TEvCreateSessionResponse>();
        // If we create many sessions per second, it might be ok to check and close
        // several idle sessions
        CheckIdleSessions(3);

        TProcessResult<TKqpSessionInfo*> result;
        TKqpDbCountersPtr dbCounters;

        const auto deadline = TInstant::MicroSeconds(event.GetDeadlineUs());

        if (CheckRequestDeadline(requestInfo, deadline, result) &&
            CreateNewSessionWorker(requestInfo, TString(DefaultKikimrPublicClusterName), true, request.GetDatabase(),
                event.GetSupportsBalancing(),
                event.GetClientAddress(), event.GetUserSID(), event.GetClientUserAgent(), event.GetClientSdkBuildInfo(),
                event.GetClientPID(),
                event.GetApplicationName(), event.GetUserName(), result))
        {
            auto& response = *responseEv->Record.MutableResponse();
            response.SetSessionId(result.Value->SessionId);
            response.SetNodeId(SelfId().NodeId());
            dbCounters = result.Value->DbCounters;
        } else {
            dbCounters = Counters->GetDbCounters(request.GetDatabase());
        }

        Counters->ReportCreateSession(dbCounters, request.ByteSize());
        YDB_LOG_DEBUG("Received create session request",
            {"traceId", event.GetTraceId()});

        responseEv->Record.SetResourceExhausted(result.ResourceExhausted);
        responseEv->Record.SetYdbStatus(result.YdbStatus);
        responseEv->Record.SetError(result.Error);

        PendingRequests.Erase(requestId);
        LogResponse(event.GetTraceId(), responseEv->Record, dbCounters);
        Send(ev->Sender, responseEv.Release(), 0, ev->Cookie);
    }

    void Handle(TEvKqp::TEvProxyPingRequest::TPtr& ev) {
        Send(ev->Sender, new TEvKqp::TEvProxyPingResponse());
    }

    void Handle(TEvKqp::TEvQueryRequest::TPtr& ev) {
        if (!DatabasesCache.SetDatabaseIdOrDefer(ev, static_cast<i32>(EDelayedRequestType::QueryRequest), ActorContext())) {
            return;
        }

        const TString& database = ev->Get()->GetDatabase();
        const TString& traceId = ev->Get()->GetTraceId();
        const auto queryType = ev->Get()->GetType();
        const auto queryAction = ev->Get()->GetAction();
        TKqpRequestInfo requestInfo(traceId);
        ui64 requestId = PendingRequests.RegisterRequest(ev->Sender, ev->Cookie, traceId, TKqpEvents::EvQueryRequest);
        auto* proxyRequest = PendingRequests.FindPtr(requestId);
        YDB_LOG_ENSURE(proxyRequest);
        if (ev->InterconnectSession) {
            // The request came from another node. The response and the result parts go back only through this
            // session: if it breaks, they are lost as a whole and none of them comes later through a new session.
            proxyRequest->ReplySession = ev->InterconnectSession;
            // The session sends the parts to the request actor through it only when that actor is on the same node
            // as the sender: an interconnect session aborts on an event for an actor on another node.
            if (ev->Get()->GetRequestActorId().NodeId() == ev->Sender.NodeId()) {
                ev->Get()->SetReplySession(ev->InterconnectSession);
            }
        }
        auto& span = proxyRequest->Span;
        span = NWilson::TSpan(TComponentTracingLevels::TQueryProcessor::TopLevel,
            std::move(ev->TraceId), "Query Proxy", NWilson::EFlags::AUTO_END);
        span.Attribute("ydb.actor.type", TString("TKqpProxyService"));
        AddQueryTraceAttributes(span, queryType, queryAction,
            database ? database : ev->Get()->GetDatabaseId(), ev->Get()->GetQuery());
        span.Attribute("db.operation.name", FallbackQueryTraceName(queryType, queryAction));
        ev->TraceId = span.GetTraceId();
        // Hold external client queries until warmup finishes; warmup's own traffic (PREPARE compilations, internal calls, the Metadata-system-user sysview fetch) must pass or it self-deadlocks.
        // Only queries that would run here are held: a session missing from this node is either lost in a restart (BAD_SESSION below) or owned by another node (forwarded below).
        if (!WarmupGateOpen && !ev->Get()->GetIsWarmupCompilation() && !ev->Get()->IsInternalCall()) {
            const auto& userToken = ev->Get()->GetUserToken();
            const TString& sessionId = ev->Get()->GetSessionId();
            const bool runsHere = sessionId.empty() || LocalSessions->FindPtr(sessionId);
            if (runsHere && (!userToken || !userToken->IsSystemUser())) {
                ReplyProcessError(Ydb::StatusIds::UNAVAILABLE,
                    "Node is warming up the compile cache, retry shortly", requestId);
                return;
            }
        }

        bool explicitSession = true;
        if (ev->Get()->GetSessionId().empty()) {
            TProcessResult<TKqpSessionInfo*> result;
            const auto& userToken = ev->Get()->GetUserToken();
            if (!CreateNewSessionWorker(requestInfo, TString(DefaultKikimrPublicClusterName), false,
                database, false, "", userToken ? userToken->GetUserSID() : TString(), "", "", "",
                ev->Get()->GetApplicationName(), Nothing(), result))
            {
                ReplyProcessError(result.YdbStatus, result.Error, requestId);
                return;
            }
            explicitSession = false;
            ev->Get()->SetSessionId(result.Value->SessionId);
        }

        const TString& sessionId = ev->Get()->GetSessionId();

        if (!ev->Get()->GetUserRequestContext()) {
            ev->Get()->SetUserRequestContext(MakeIntrusive<TUserRequestContext>(traceId, database, sessionId));
        }

        const bool isChecksumTable = ev->Get()->IsInternalCall()
            && ev->Get()->GetRequestType() == NRequestTypes::ChecksumTable
            && (queryType == NKikimrKqp::QUERY_TYPE_SQL_DML
                || queryType == NKikimrKqp::QUERY_TYPE_PREPARED_DML
                || queryType == NKikimrKqp::QUERY_TYPE_AST_DML);
        ev->Get()->GetUserRequestContext()->ReadHints = isChecksumTable
            ? NKikimrTxDataShard::TEvRead::HINT_BATCH | NKikimrTxDataShard::TEvRead::HINT_LOW_PRIORITY
            : 0;
        if (isChecksumTable) {
            // This flag is local to the event. Reapply it at each proxy hop before
            // calculating deadlines, including when the session is on another node.
            ev->Get()->SetDisableDefaultTimeout(true);
        }

        const TKqpSessionInfo* sessionInfo = LocalSessions->FindPtr(sessionId);
        auto dbCounters = sessionInfo ? sessionInfo->DbCounters : nullptr;
        if (!dbCounters) {
            dbCounters = Counters->GetDbCounters(database);
        }

        if (queryType == NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY ||
            queryType == NKikimrKqp::QUERY_TYPE_SQL_GENERIC_CONCURRENT_QUERY) {

            if (explicitSession &&
                sessionInfo &&
                !sessionInfo->AttachedRpcId)
            {
                TString error = "Attempt to execute query on explicit session without attach";
                ReplyProcessError(Ydb::StatusIds::BAD_REQUEST, error, requestId);
                return;
            }
        }

        PendingRequests.SetSessionId(requestId, sessionId, dbCounters);
        Counters->ReportQueryRequest(dbCounters, ev->Get()->GetRequestSize(), ev->Get()->GetParametersSize(), ev->Get()->GetQuerySize());
        Counters->ReportQueryAction(dbCounters, queryAction);
        Counters->ReportQueryType(dbCounters, queryType);

        auto queryLimitBytes = TableServiceConfig.GetQueryLimitBytes();
        if (queryLimitBytes && IsSqlQuery(queryType) && ev->Get()->GetQuerySize() > queryLimitBytes) {
            TString error = TStringBuilder() << "Query text size exceeds limit ("
                << ev->Get()->GetQuerySize() << "b > " << queryLimitBytes << "b)";
            ReplyProcessError(Ydb::StatusIds::BAD_REQUEST, error, requestId);
            return;
        }

        auto paramsLimitBytes = TableServiceConfig.GetParametersLimitBytes();
        if (paramsLimitBytes && ev->Get()->GetParametersSize() > paramsLimitBytes) {
            TString error = TStringBuilder() << "Parameters size exceeds limit ("
                << ev->Get()->GetParametersSize() << "b > " << paramsLimitBytes << "b)";
            ReplyProcessError(Ydb::StatusIds::BAD_REQUEST, error, requestId);
            return;
        }

        if (sessionInfo) {
            if (sessionInfo->Closing) {
                if (!sessionInfo->TerminationReason.empty()) {
                    ReplyProcessError(Ydb::StatusIds::CANCELLED, sessionInfo->TerminationReason, requestId);
                } else {
                    ReplyProcessError(Ydb::StatusIds::BAD_SESSION, "Session is closing", requestId);
                }
                return;
            }
            if (sessionInfo->State != TKqpSessionInfo::EXECUTING) {
                // A concurrent request must not replace the active query's stats.
                // The session actor still decides whether to accept the request.
                LocalSessions->BeginQuery(sessionInfo, ev->Get()->GetQuery(), traceId, requestId);
                // A forwarded request's sender is a remote proxy. Local WM
                // events must never be sent over interconnect.
                if (ev->Get()->Record.GetRequest().GetReportWmStateChanges() &&
                    ev->Sender.NodeId() == SelfId().NodeId()) {
                    sessionInfo->WmState->SetStateObserver(ev->Sender, ev->Cookie);
                }
            }
            if (FeatureFlags.GetEnableKqpRuntimeStats()) {
                ev->Get()->GetUserRequestContext()->CurrentQueryStatsInterval = CurrentQueryStatsReportInterval;
            }

            // Pass WmState from session to the event
            Y_ABORT_UNLESS(sessionInfo->WmState, "WmState must be initialized in session constructor");
            ev->Get()->SetWmSessionUpdater(sessionInfo->WmState);
        }

        TActorId targetId;
        if (sessionInfo) {
            targetId = sessionInfo->WorkerId;
            LocalSessions->StopIdleCheck(sessionInfo);
        } else {
            targetId = TryGetSessionTargetActor(sessionId, requestInfo, requestId);
            if (!targetId) {
                return;
            }
        }

        auto cancelAfter = ev->Get()->GetCancelAfter();
        auto timeout = ev->Get()->GetOperationTimeout();
        auto timerDuration = GetQueryTimeout(queryType, timeout.MilliSeconds(), TableServiceConfig, QueryServiceConfig, ev->Get()->GetDisableDefaultTimeout());
        if (cancelAfter) {
            timerDuration = Min(timerDuration, cancelAfter);
        }
        YDB_LOG_DEBUG("TEvQueryRequest, set timer Send request to target",
            {"ctx", *ev->Get()->GetUserRequestContext()},
            {"for", timerDuration},
            {"timeout", timeout},
            {"cancelAfter", cancelAfter},
            {"requestId", requestId},
            {"targetId", targetId});
        auto status = timerDuration == cancelAfter ? NYql::NDqProto::StatusIds::CANCELLED : NYql::NDqProto::StatusIds::TIMEOUT;
        StartQueryTimeout(requestId, timerDuration, status);
        span.Attribute("ydb.target_node_id", static_cast<i64>(targetId.NodeId()));
        span.Attribute("ydb.forwarded", targetId.NodeId() != SelfId().NodeId());
        if (targetId.NodeId() != SelfId().NodeId()) {
            proxyRequest->RedirectSpan = MakeQueryRedirectTraceSpan(
                span, SelfId().NodeId(), targetId.NodeId());
        }
        proxyRequest->QueryDispatched = true;
        if (targetId.NodeId() != SelfId().NodeId()) {
            // The remote node sends the result parts and the response only through the interconnect session the
            // request came through, so after that session breaks nothing more comes for this query. Fail it at once
            // instead of waiting for the query timeout. The subscription goes right before the query, so the session
            // that answers it takes the query too; if that session breaks in between, the query fails needlessly, but
            // with a status that doesn't claim it was not executed. FlagSubscribeOnSession is not used: the wrapper
            // it puts the query in would come back undelivered instead of the query itself.
            proxyRequest->RemoteNodeId = targetId.NodeId();
            proxyRequest->RemoteReadOnly = IsReadOnlyQuery(*ev->Get());
            RemoteRequests[targetId.NodeId()].insert(requestId);
            // a node in a gap of the static node table has no interconnect proxy; the query then comes back
            // undelivered and gets BAD_SESSION
            if (const TActorId icProxy = TActivationContext::InterconnectProxy(targetId.NodeId())) {
                Send(icProxy, new TEvents::TEvSubscribe, 0, requestId | ForwardSubscriptionCookieBit);
            }
        }
        Send(targetId, ev->Release().Release(), IEventHandle::FlagTrackDelivery, requestId, std::move(ev->TraceId));
    }

    void Handle(TEvKqp::TEvScriptRequest::TPtr& ev) {
        if (CheckScriptExecutionsTablesReady(ev, EDelayedRequestType::ScriptRequest)) {
            auto req = ev->Get()->Record.MutableRequest();
            auto maxRunTime = GetQueryTimeout(req->GetType(), req->GetTimeoutMs(), TableServiceConfig, QueryServiceConfig, ev->Get()->DisableDefaultTimeout);
            req->SetTimeoutMs(maxRunTime.MilliSeconds());
            if (req->GetCancelAfterMs()) {
                maxRunTime = TDuration::MilliSeconds(Min(req->GetCancelAfterMs(), maxRunTime.MilliSeconds()));
            }
            Register(CreateScriptExecutionCreatorActor(std::move(ev), QueryServiceConfig, Counters, maxRunTime), TMailboxType::HTSwap, AppData()->SystemPoolId);
        }
    }

    void Handle(TEvKqp::TEvCloseSessionRequest::TPtr& ev) {
        auto& event = ev->Get()->Record;
        auto& request = event.GetRequest();

        TKqpRequestInfo requestInfo(event.GetTraceId());

        TString sessionId = request.GetSessionId();
        const TKqpSessionInfo* sessionInfo = LocalSessions->FindPtr(sessionId);
        auto dbCounters = sessionInfo ? sessionInfo->DbCounters : nullptr;

        Counters->ReportCloseSession(dbCounters, request.ByteSize());

        if (LocalSessions->IsPendingShutdown(sessionId) && dbCounters) {
            Counters->ReportSessionGracefulShutdownHit(dbCounters);
        }

        if (sessionInfo) {
            LocalSessions->SetSessionClosing(sessionInfo);
            Send(sessionInfo->WorkerId, ev->Release().Release());
        } else {
            if (!sessionId.empty()) {
                TActorId targetId = TryGetSessionTargetActor(sessionId, requestInfo, 0);
                if (targetId) {
                    Send(targetId, ev->Release().Release());
                }
            }
        }
    }

    void Handle(TEvKqp::TEvKillSessionRequest::TPtr& ev) {
        const auto& request = ev->Get()->Record;
        const auto& sessionId = request.GetSessionId();
        const auto reply = [&](Ydb::StatusIds::StatusCode status, const TString& message) {
            Send(ev->Sender, MakeKillSessionResponse(sessionId, status, message).release(), 0, ev->Cookie);
        };

        TString initiatorSid;
        if (!request.GetUserToken().empty()) {
            NACLibProto::TUserToken token;
            if (!token.ParseFromString(request.GetUserToken())) {
                reply(Ydb::StatusIds::UNAUTHORIZED, "Session not found or access denied");
                return;
            }
            initiatorSid = token.GetUserSID();
        }

        // Empty identities never confer ownership, including sessions created
        // before the creator identity was recorded.
        if (!request.GetCanKillAnySession() && initiatorSid.empty()) {
            reply(Ydb::StatusIds::UNAUTHORIZED, "Session not found or access denied");
            return;
        }

        const auto nodeId = ValidateSessionId(sessionId);
        if (!nodeId) {
            reply(Ydb::StatusIds::BAD_REQUEST, "Invalid session ID");
            return;
        }
        if (request.GetDatabase().empty()) {
            reply(Ydb::StatusIds::BAD_REQUEST, "Database is not specified");
            return;
        }
        if (sessionId == request.GetSourceSessionId()) {
            reply(Ydb::StatusIds::PRECONDITION_FAILED, "KILL SESSION cannot terminate the session executing this command");
            return;
        }

        const auto now = TActivationContext::Now();
        const auto deadline = TInstant::MicroSeconds(request.GetDeadlineUs());
        if (deadline <= now) {
            reply(Ydb::StatusIds::TIMEOUT, "Session termination deadline exceeded");
            return;
        }
        if (*nodeId != SelfId().NodeId()) {
            Register(new TKqpKillSessionRelay(std::move(ev), *nodeId));
            return;
        }

        const auto* sessionInfo = LocalSessions->FindPtr(sessionId);
        if (!sessionInfo) {
            if (request.GetCanKillAnySession()) {
                reply(Ydb::StatusIds::PRECONDITION_FAILED, "Session not found");
            } else {
                reply(Ydb::StatusIds::UNAUTHORIZED, "Session not found or access denied");
            }
            return;
        }
        if (CanonizePath(sessionInfo->Database) != CanonizePath(request.GetDatabase())
            || (!request.GetCanKillAnySession() && (sessionInfo->ClientSID.empty() || sessionInfo->ClientSID != initiatorSid)))
        {
            reply(Ydb::StatusIds::UNAUTHORIZED, "Session not found or access denied");
            return;
        }

        const ui64 requestId = ++NextKillSessionRequestId;
        KillSessionWaiters.emplace(requestId, TKillSessionWaiter{ev->Sender, ev->Cookie, sessionId});
        KillSessionWaitersBySession[sessionId].insert(requestId);
        if (deadline != TInstant::Max()) {
            Schedule(deadline - now, new TEvPrivate::TEvKillSessionTimeout(requestId));
        }

        if (sessionInfo->TerminationReason.empty()) {
            TString reason = "Query execution was cancelled by KILL SESSION";
            if (!initiatorSid.empty()) {
                reason += TStringBuilder() << " (initiator: " << initiatorSid << ")";
            }
            LocalSessions->SetSessionTerminating(sessionInfo, reason);

            YDB_LOG_INFO("Administrative session termination requested",
                {"sessionId", sessionId},
                {"database", sessionInfo->Database},
                {"initiatorSid", initiatorSid},
                {"traceId", request.GetTraceId()});

            auto close = std::make_unique<TEvKqp::TEvCloseSessionRequest>();
            auto* closeRequest = close->Record.MutableRequest();
            closeRequest->SetSessionId(sessionId);
            closeRequest->SetAdministrative(true);
            closeRequest->SetTerminationReason(reason);
            closeRequest->SetInitiatorSid(initiatorSid);
            close->Record.SetTraceId(request.GetTraceId());
            Send(sessionInfo->WorkerId, close.release(), IEventHandle::FlagTrackDelivery);
        }
    }

    void FinishKillSessionRequest(ui64 requestId, Ydb::StatusIds::StatusCode status, const TString& message = {}) {
        const auto it = KillSessionWaiters.find(requestId);
        if (it == KillSessionWaiters.end()) {
            return;
        }
        const auto& waiter = it->second;
        Send(waiter.ReplyTo, MakeKillSessionResponse(waiter.SessionId, status, message).release(), 0, waiter.ReplyCookie);

        const auto sessionIt = KillSessionWaitersBySession.find(waiter.SessionId);
        if (sessionIt != KillSessionWaitersBySession.end()) {
            sessionIt->second.erase(requestId);
            if (sessionIt->second.empty()) {
                KillSessionWaitersBySession.erase(sessionIt);
            }
        }
        KillSessionWaiters.erase(it);
    }

    void Handle(TEvPrivate::TEvKillSessionTimeout::TPtr& ev) {
        FinishKillSessionRequest(ev->Get()->RequestId, Ydb::StatusIds::TIMEOUT, "Session termination deadline exceeded");
    }

    void Handle(TEvKqp::TEvPingSessionRequest::TPtr& ev) {
        auto& event = ev->Get()->Record;
        auto& request = event.GetRequest();

        const auto traceId = event.GetTraceId();
        TKqpRequestInfo requestInfo(traceId);
        const auto sessionId = request.GetSessionId();
        // If set rpc layer will controll session lifetime
        const TActorId ctrlActor = request.HasExtSessionCtrlActorId()
            ? ActorIdFromProto(request.GetExtSessionCtrlActorId())
            : TActorId();
        const TKqpSessionInfo* sessionInfo = LocalSessions->FindPtr(sessionId);
        auto dbCounters = sessionInfo ? sessionInfo->DbCounters : nullptr;
        Counters->ReportPingSession(dbCounters, request.ByteSize());

        // Local session
        if (sessionInfo) {
            const bool sameNode = ev->Sender.NodeId() == SelfId().NodeId();
            YDB_LOG_DEBUG("Received ping session request, has local rpc",
                {"session", sessionId},
                {"ctrl", ctrlActor},
                {"sameNode", sameNode},
                {"traceId", traceId});

            const bool isIdle = LocalSessions->IsSessionIdle(sessionInfo);
            if (isIdle) {
                LocalSessions->StopIdleCheck(sessionInfo);
                if (!ctrlActor) {
                    LocalSessions->StartIdleCheck(sessionInfo, GetSessionIdleDuration());
                }
            }

            auto result = std::make_unique<TEvKqp::TEvPingSessionResponse>();
            auto& record = result->Record;
            record.SetStatus(Ydb::StatusIds::SUCCESS);
            auto sessionStatus = isIdle
                ? Ydb::Table::KeepAliveResult::SESSION_STATUS_READY
                : Ydb::Table::KeepAliveResult::SESSION_STATUS_BUSY;
            record.MutableResponse()->SetSessionStatus(sessionStatus);
            if (ctrlActor && isIdle) {
                //TODO: fix
                ui32 flags = IEventHandle::FlagTrackDelivery;
                if (sameNode) {
                    YDB_LOG_TRACE("Attach local to on same node",
                        {"session", sessionInfo->WorkerId},
                        {"rpc", ctrlActor});

                    LocalSessions->AttachSession(sessionInfo, 0, ctrlActor);
                } else {
                    const TNodeId nodeId = ev->Sender.NodeId();
                    YDB_LOG_TRACE("Subscribe local to with",
                        {"session", sessionInfo->WorkerId},
                        {"remote", ev->Sender},
                        {"nodeId", nodeId},
                        {"rpc", ctrlActor});

                    LocalSessions->AttachSession(sessionInfo, nodeId, ctrlActor);

                    flags |= IEventHandle::FlagSubscribeOnSession;
                }
                Send(ev->Sender, result.release(), flags, ev->Cookie);
            } else {
                Send(ev->Sender, result.release(), 0, ev->Cookie);
            }
            return;
        }

        // Forward request to another proxy
        ui64 requestId = PendingRequests.RegisterRequest(ev->Sender, ev->Cookie, traceId, TKqpEvents::EvPingSessionRequest);

        YDB_LOG_DEBUG("Received ping session request",
            {"requestId", requestId},
            {"sender", ev->Sender},
            {"traceId", traceId});

        const TActorId targetId = TryGetSessionTargetActor(sessionId, requestInfo, requestId);
        if (!targetId) {
            return;
        }

        TDuration timeout = DEFAULT_KEEP_ALIVE_TIMEOUT;
        if (request.GetTimeoutMs() > 0) {
            timeout = TDuration::MilliSeconds(Min(timeout.MilliSeconds(), (ui64)request.GetTimeoutMs()));
        }

        PendingRequests.SetSessionId(requestId, sessionId, dbCounters);
        StartQueryTimeout(requestId, timeout);
        Send(targetId, ev->Release().Release(), IEventHandle::FlagTrackDelivery, requestId);
    }

    void Handle(TEvKqp::TEvCancelQueryRequest::TPtr& ev) {
        auto& event = ev->Get()->Record;
        auto& request = event.GetRequest();

        auto traceId = event.GetTraceId();
        TKqpRequestInfo requestInfo(traceId);
        auto sessionId = request.GetSessionId();
        ui64 requestId = PendingRequests.RegisterRequest(ev->Sender, ev->Cookie, traceId, TKqpEvents::EvCancelQueryRequest);
        const TKqpSessionInfo* sessionInfo = LocalSessions->FindPtr(sessionId);
        auto dbCounters = sessionInfo ? sessionInfo->DbCounters : nullptr;
        YDB_LOG_DEBUG("Received cancel query request",
            {"requestId", requestId},
            {"traceId", traceId});
        Counters->ReportCancelQuery(dbCounters, request.ByteSize());

        PendingRequests.SetSessionId(requestId, sessionId, dbCounters);

        TActorId targetId;
        if (sessionInfo) {
            targetId = sessionInfo->WorkerId;
            LocalSessions->StopIdleCheck(sessionInfo);
        } else {
            targetId = TryGetSessionTargetActor(sessionId, requestInfo, requestId);
            if (!targetId) {
                return;
            }
        }

        Send(targetId, ev->Release().Release(), IEventHandle::FlagTrackDelivery, requestId, std::move(ev->TraceId));
        YDB_LOG_DEBUG("Sent request to target",
            {"requestId", requestId},
            {"targetId", targetId},
            {"sessionId", sessionId});
    }

    template<typename TEvent>
    void ForwardEvent(TEvent ev) {
        ui64 requestId = ev->Cookie;

        StopQueryTimeout(requestId);
        auto proxyRequest = PendingRequests.FindPtr(requestId);
        if (!proxyRequest) {
            YDB_LOG_ERROR("Unknown sender for proxy response",
                {"requestId", requestId});
            return;
        }

        if (proxyRequest->RemoteNodeId) {
            if (auto it = RemoteRequests.find(proxyRequest->RemoteNodeId); it != RemoteRequests.end()) {
                it->second.erase(requestId);
                if (it->second.empty()) {
                    RemoteRequests.erase(it);
                    // no query waits for that node, and no session is attached from it
                    if (LocalSessions->FindSessions(proxyRequest->RemoteNodeId).empty()) {
                        Send(TActivationContext::InterconnectProxy(proxyRequest->RemoteNodeId), new TEvents::TEvUnsubscribe);
                    }
                }
            }
        }

        const TKqpSessionInfo* info = LocalSessions->FindPtr(proxyRequest->SessionId);
        if (info && !info->AttachedRpcId
            && (info->State != TKqpSessionInfo::EXECUTING || info->QueryRequestId == requestId)) {
            LocalSessions->StartIdleCheck(info, GetSessionIdleDuration());
        }

        if constexpr (std::is_same_v<TEvent, TEvKqp::TEvQueryResponse::TPtr>) {
            EndProxyQueryTraceSpan(proxyRequest->Span, ev->Get()->Record);
            EndQueryTraceSpan(proxyRequest->RedirectSpan, ev->Get()->Record.GetYdbStatus());
        }
        if (proxyRequest->ReplySession) {
            auto handle = std::make_unique<IEventHandle>(proxyRequest->Sender, SelfId(), ev->Release().Release(), 0,
                proxyRequest->SenderCookie);
            handle->Rewrite(TEvInterconnect::EvForward, proxyRequest->ReplySession);
            TActivationContext::Send(handle.release());
        } else {
            Send<ESendingType::Tail>(proxyRequest->Sender, ev->Release().Release(), 0, proxyRequest->SenderCookie);
        }

        if (info && proxyRequest->EventType == TKqpEvents::EvQueryRequest && info->QueryRequestId == requestId) {
            LocalSessions->EndQuery(info);
        }

        TKqpRequestInfo requestInfo(proxyRequest->TraceId);
        YDB_LOG_DEBUG("Forwarded response to sender actor",
            {"requestInfo", requestInfo},
            {"requestId", requestId},
            {"sender", proxyRequest->Sender},
            {"selfId", SelfId()},
            {"source", ev->Sender});

        PendingRequests.Erase(requestId);
    }

    void ForwardProgress(TEvKqpExecuter::TEvExecuterProgress::TPtr& ev) {
        ui64 requestId = ev->Cookie;

        auto proxyRequest = PendingRequests.FindPtr(requestId);
        if (!proxyRequest) {
            YDB_LOG_ERROR("Unknown sender for proxy response",
                {"requestId", requestId});
            return;
        }

        Send(proxyRequest->Sender, ev->Release().Release(), 0, proxyRequest->SenderCookie);

        TKqpRequestInfo requestInfo(proxyRequest->TraceId);
        YDB_LOG_DEBUG("Forwarded response to sender actor",
            {"requestInfo", requestInfo},
            {"requestId", requestId},
            {"sender", proxyRequest->Sender},
            {"selfId", SelfId()},
            {"source", ev->Sender});
    }

    void Handle(TEvPrivate::TEvCollectPeerProxyData::TPtr&) {
        if (!ShutdownRequested) {
            TDuration d;
            // Keep fast-polling until we've actually sent TEvStartWarmup (after peer resources gather), not just until the board converges.
            bool fastPoll = false;
            if (!WarmupStarted
                && WarmupApplicable
                && PeerProxyNodeResources.size() <= 1)
            {
                auto rm = TryGetKqpResourceManager(SelfId().NodeId());
                fastPoll = !rm || !rm->GetInitialBoardSyncDone()
                    || rm->GetInitialBoardNodeIds().size() > 1;
            }
            if (fastPoll) {
                d = TDuration::Seconds(2);
            } else {
                const auto& sbs = TableServiceConfig.GetSessionBalancerSettings();
                ui64 millis = sbs.GetBoardLookupIntervalMs();
                d = TDuration::MilliSeconds(millis + (RandomProvider->GenRand() % millis));
            }
            Schedule(d, new TEvPrivate::TEvCollectPeerProxyData());
        }

        if (SelfDataCenterId && !AppData()->TenantName.empty()) {
            ProcessClusterResources();
        }
    }

    void ProcessClusterResources() {
        auto snapshot = GetKqpResourceManager()->GetClusterResources();

        TVector<NKikimrKqp::TKqpProxyNodeResources> proxyResources;
        std::vector<ui64> localDatacenterProxies;
        proxyResources.reserve(snapshot.size());

        auto getDataCenterId = [](const auto& entry) {
            return entry.HasDataCenterId() ? entry.GetDataCenterId() : DataCenterToString(entry.GetDataCenterNumId());
        };

        for(auto& nodeResources : snapshot) {
            auto* proxyNodeResources = nodeResources.MutableKqpProxyNodeResources();

            if (proxyNodeResources->HasNodeId()) {
                proxyResources.push_back(std::move(*proxyNodeResources));
                if (getDataCenterId(proxyResources.back()) == *SelfDataCenterId) {
                    localDatacenterProxies.emplace_back(proxyResources.back().GetNodeId());
                }
            }
        }

        if (proxyResources.empty()) {
            PeerProxyNodeResources.clear();
            YDB_LOG_DEBUG("Received unexpected resource manager data for tenant",
                {"tenantName", AppData()->TenantName});
            return;
        }

        Y_ABORT_UNLESS(SelfDataCenterId);
        PeerProxyNodeResources = std::move(proxyResources);
        LocalDatacenterProxies = std::move(localDatacenterProxies);

        PeerStats = CalcPeerStats(PeerProxyNodeResources, *SelfDataCenterId);
        TryKickSession();
        TryStartWarmup();
    }

    void TryStartWarmup() {
        if (WarmupStarted) {
            return;
        }

        if (!WarmupApplicable) {
            return;
        }

        if (PeerProxyNodeResources.size() > 1) {
            WarmupStarted = true;
            TVector<ui32> nodeIds;
            nodeIds.reserve(PeerProxyNodeResources.size());
            for (const auto& resource : PeerProxyNodeResources) {
                nodeIds.push_back(resource.GetNodeId());
            }
            YDB_LOG_INFO("Discovered proxy nodes, starting warmup",
                {"peerProxyNodesCount", PeerProxyNodeResources.size()});
            Send(MakeKqpWarmupActorId(SelfId().NodeId()), new TEvStartWarmup(PeerProxyNodeResources.size(), std::move(nodeIds)));
        }
    }
    // Warmup done (compiled/skipped/gave up): clear pending state so fast-poll winds down and we don't send TEvStartWarmup to a dead actor.
    void Handle(NKqp::TEvKqpWarmupComplete::TPtr&) {
        WarmupGateOpen = true;
        WarmupStarted = true;
    }

    void Handle(TEvPrivate::TEvWarmupGateFallback::TPtr&) {
        if (!WarmupGateOpen) {
            YDB_LOG_WARN("Warmup gate fallback fired: opening gate (no TEvKqpWarmupComplete received, warmup actor likely died)");
            WarmupGateOpen = true;
        }
    }

    bool ShouldStartBalancing(const TSimpleResourceStats& stats, const double minResourceThreshold, const double currentResourceUsage) const {
        const auto& sbs = TableServiceConfig.GetSessionBalancerSettings();
        if (stats.CV < sbs.GetMinCVTreshold()) {
            return false;
        }

        if (stats.CV < sbs.GetMaxCVTreshold() && ServerWorkerBalancerComplete) {
            return false;
        }

        if (stats.Mean < currentResourceUsage && minResourceThreshold < currentResourceUsage) {
            return true;
        }

        return false;
    }

    std::pair<bool, ui32> GetBalancerEnableSettings() const {
        const auto& sbs = TableServiceConfig.GetSessionBalancerSettings();
        ui32 maxInFlightSize = sbs.GetMaxSessionsShutdownInFlightSize();
        bool force = false;

        auto tier = sbs.GetEnableTier();
        if (sbs.GetEnabled()) {
            // it's legacy configuration.
            tier = TTableServiceConfig_TSessionBalancerSettings::TIER_ENABLED_FOR_ALL;
        }

        switch(tier) {
            case TTableServiceConfig_TSessionBalancerSettings::TIER_DISABLED:
                return {false, 0};
            case TTableServiceConfig_TSessionBalancerSettings::TIER_ENABLED_FOR_ALL:
                return {true, maxInFlightSize};
            case TTableServiceConfig_TSessionBalancerSettings::TIER_ENABLED_FOR_SESSIONS_WITH_SUPPORT:
                return {false, maxInFlightSize};
            default:
                return {false, 0};
        }

        return {force, maxInFlightSize};
    }

    void TryKickSession() {

        const auto& sbs = TableServiceConfig.GetSessionBalancerSettings();
        const std::pair<bool, ui32> settings = GetBalancerEnableSettings();

        Y_ABORT_UNLESS(PeerStats);

        bool isReasonableToKick = false;
        if (sbs.GetLocalDatacenterPolicy()) {
            isReasonableToKick |= ShouldStartBalancing(
                PeerStats->LocalSessionCount, static_cast<double>(sbs.GetMinNodeSessions()),
                static_cast<double>(LocalSessions->size()));
        } else {
            isReasonableToKick |= ShouldStartBalancing(
                PeerStats->CrossAZSessionCount, static_cast<double>(sbs.GetMinNodeSessions()),
                static_cast<double>(LocalSessions->size()));
        }

        if (!isReasonableToKick) {
            // Start balancing
            ServerWorkerBalancerComplete = true;
            return;
        } else {
            ServerWorkerBalancerComplete = false;
        }

        while(LocalSessions->GetShutdownInFlightSize() < settings.second) {
            auto sessionInfo = LocalSessions->PickSessionToShutdown(settings.first, sbs.GetMinNodeSessions());
            if (!sessionInfo) {
                break;
            }

            StartSessionGraceShutdown(sessionInfo);
        }
    }

    void StartSessionGraceShutdown(const TKqpSessionInfo* sessionInfo) {
        if (!sessionInfo)
            return;

        const auto& sbs = TableServiceConfig.GetSessionBalancerSettings();
        YDB_LOG_DEBUG("Started grace shutdown of session, session",
            {"id", sessionInfo->SessionId});
        ui32 hardTimeout = sbs.GetHardSessionShutdownTimeoutMs();
        ui32 softTimeout = sbs.GetSoftSessionShutdownTimeoutMs();
        Counters->ReportSessionShutdownRequest(sessionInfo->DbCounters);
        Send(sessionInfo->WorkerId, new TEvKqp::TEvInitiateSessionShutdown(softTimeout, hardTimeout));
        if (sessionInfo->AttachedRpcId) {
            auto ev = AppData()->FeatureFlags.GetEnableNodeShutdownHints()
                ? CreateEvCloseSessionResponseWithSessionShutdown(sessionInfo->SessionId)
                : CreateEvCloseSessionResponse(sessionInfo->SessionId);
            Send(sessionInfo->AttachedRpcId, ev.release());
        }
    }

    void ProcessMonShutdownQueue(ui32 wantsToShutdown) {
        for(ui32 i = 0; i < wantsToShutdown; ++i) {
            const TKqpSessionInfo* candidate = LocalSessions->PickSessionToShutdown(true, 0);
            if (!candidate)
                break;

            StartSessionGraceShutdown(candidate);
        }
    }

    void Handle(NMon::TEvHttpInfo::TPtr& ev) {
        TStringStream str;

        auto& sbs = TableServiceConfig.GetSessionBalancerSettings();
        const TCgiParameters& cgi = ev->Get()->Request.GetParams();

        if (cgi.Has("force_shutdown")) {
            const TString& forceShutdown = cgi.Get("force_shutdown");
            ui32 wantsToShutdown = 0;
            if (forceShutdown == "all") {
                wantsToShutdown = LocalSessions->size();
            } else {
                wantsToShutdown = FromStringWithDefault<ui32>(forceShutdown, 0);
            }

            ProcessMonShutdownQueue(wantsToShutdown);
            str << "{\"status\": \"OK\", \"queueSize\": " << wantsToShutdown << "}";
            Send(ev->Sender, new NMon::TEvHttpInfoRes(str.Str()));
            return;
        }

        HTML(str) {
            PRE() {
                str << "Self:" << Endl;
                str << "  - NodeId: " << SelfId().NodeId() << Endl;
                if (SelfDataCenterId) {
                    str << "  - DataCenterId: " << *SelfDataCenterId << Endl;
                }

                str << "Serving tenant: " << AppData()->TenantName << Endl;

                {
                    auto cgiTmp = cgi;
                    cgiTmp.InsertUnescaped("force_shutdown", "all");
                    str << "Force shutdown all sessions: <a href=\"kqp_proxy?" << cgiTmp.Print() << "\">Execute</a>" << Endl;
                }

                const std::pair<bool, ui32> sbsSettings = GetBalancerEnableSettings();
                str << "Allow shutdown all sessions: " << (sbsSettings.first ? "true": "false") << Endl;
                str << "MaxSessionsShutdownInFlightSize: " << sbsSettings.second << Endl;
                str << "LocalDatacenterPolicy: " << (sbs.GetLocalDatacenterPolicy() ? "true" : "false") << Endl;
                str << "MaxCVTreshold: " << sbs.GetMaxCVTreshold() << Endl;
                str << "MinCVTreshold: " << sbs.GetMinCVTreshold() << Endl;
                str << "Balance strategy: " << TTableServiceConfig_TSessionBalancerSettings_EBalancingStrategy_Name(sbs.GetStrategy()) << Endl;

                str << Endl;

                str << "EnableSessionActor: always on" << Endl;
                str << "Active session_actors count on node: " << LocalSessions->size() << Endl;

                const auto& sessionsShutdownInFlight = LocalSessions->GetShutdownInFlight();
                if (!sessionsShutdownInFlight.empty()) {
                    str << Endl;
                    str << "Sessions shutdown in flight: " << Endl;
                    auto now = TAppData::TimeProvider->Now();
                    for(const auto& sessionId : sessionsShutdownInFlight) {
                        auto session = LocalSessions->FindPtr(sessionId);
                        str << "Session " << sessionId << " is under shutdown for " << (now - session->ShutdownStartedAt).SecondsFloat() << " seconds. " << Endl;
                    }

                    str << Endl;
                }

                if (!PeerStats) {
                    str << "No peer proxy data available." << Endl;
                } else {
                    str << Endl << "Peer Proxy data: " << Endl;
                    str << "Session count stats: " << Endl;
                    str << "Local: " << PeerStats->LocalSessionCount << Endl;
                    str << "Cross AZ: " << PeerStats->CrossAZSessionCount << Endl;

                    str << Endl << "CPU usage stats:" << Endl;
                    str << "Local: " << PeerStats->LocalCpu << Endl;
                    str << "Cross AZ: " << PeerStats->CrossAZCpu << Endl;

                    str << Endl;
                    for(const auto& entry : PeerProxyNodeResources) {
                        str << "Peer(NodeId: " << entry.GetNodeId() << ", DataCenter: " << entry.GetDataCenterId() << "): active workers: "
                            << entry.GetActiveWorkersCount() << "): cpu usage: " << entry.GetCpuUsage() << ", threads count: " << entry.GetThreads() << Endl;
                    }
                 }
            }
        }

        Send(ev->Sender, new NMon::TEvHttpInfoRes(str.Str()));
    }

    void StartQueryTimeout(ui64 requestId, TDuration timeout, NYql::NDqProto::StatusIds::StatusCode status = NYql::NDqProto::StatusIds::TIMEOUT) {
        TActorId timeoutTimer = CreateLongTimer(
            TlsActivationContext->AsActorContext(), timeout,
            new IEventHandle(SelfId(), SelfId(), new TEvPrivate::TEvOnRequestTimeout{requestId, timeout, status, 0})
        );

        YDB_LOG_DEBUG("Scheduled timeout timer for actor",
            {"requestId", requestId},
            {"timeout", timeout},
            {"id", timeoutTimer});
        if (timeoutTimer) {
            TimeoutTimers.emplace(requestId, timeoutTimer);
        }
   }

    void StopQueryTimeout(ui64 requestId) {
        auto it = TimeoutTimers.find(requestId);
        if (it != TimeoutTimers.end()) {
            Send(it->second, new TEvents::TEvPoison);
            TimeoutTimers.erase(it);
        }
    }

    void Handle(TEvPrivate::TEvOnRequestTimeout::TPtr& ev) {
        auto* msg = ev->Get();
        ui64 requestId = ev->Get()->RequestId;
        TimeoutTimers.erase(requestId);

        YDB_LOG_DEBUG("Handle TEvPrivate::TEvOnRequestTimeout(",
            {"requestId", requestId});
        const TKqpProxyRequest* reqInfo = PendingRequests.FindPtr(requestId);
        if (!reqInfo) {
            YDB_LOG_DEBUG("Invalid request info while on request timeout handle",
                {"requestId", requestId});
            return;
        }

        YDB_LOG_DEBUG("Reply timeout: requestId",
            {"requestId", requestId},
            {"sessionId", reqInfo->SessionId},
            {"status", NYql::NDq::DqStatusToYdbStatus(msg->Status)},
            {"round", msg->Round});

        const TKqpSessionInfo* info = LocalSessions->FindPtr(reqInfo->SessionId);
        if (msg->Round == 0 && info) {
            TString message = msg->Status == NYql::NDqProto::StatusIds::TIMEOUT
                ? (TStringBuilder() << "Request timeout " << msg->Timeout.MilliSeconds() << "ms exceeded")
                : (TStringBuilder() << "Request canceled after " << msg->Timeout.MilliSeconds() << "ms");

            Send(info->WorkerId, new TEvKqp::TEvAbortExecution(msg->Status, message));

            // We must not reply before session actor in case of CANCEL AFTER settings
            if (msg->Status != NYql::NDqProto::StatusIds::CANCELLED) {
                auto newEv = ev->Release().Release();
                newEv->TickNextRound();
                Schedule(newEv->Timeout, newEv);
            }
        } else {
            TString message = TStringBuilder()
                << "Query did not complete within specified timeout " << msg->InitialTimeout.MilliSeconds() << "ms, session id " << reqInfo->SessionId;
            ReplyProcessError(NYql::NDq::DqStatusToYdbStatus(msg->Status), message, requestId);
        }
    }

    void Handle(TEvKqp::TEvCloseSessionResponse::TPtr& ev) {
        const auto &event = ev->Get()->Record;
        if (event.GetStatus() == Ydb::StatusIds::SUCCESS && event.GetResponse().GetClosed()) {
            auto sessionId = event.GetResponse().GetSessionId();
            TActorId workerId = ev->Sender;

            RemoveSession(sessionId, workerId);

            YDB_LOG_DEBUG("Session closed, local sessions",
                {"sessionId", event.GetResponse().GetSessionId()},
                {"workerId", workerId},
                {"count", LocalSessions->size()});
        }
    }

    void Handle(TEvKqp::TEvCurrentQueryStats::TPtr& ev) {
        const auto& msg = *ev->Get();
        auto* info = LocalSessions->FindPtr(msg.SessionId);
        if (!info || info->WorkerId != ev->Sender || info->State != TKqpSessionInfo::EXECUTING
            || info->QueryRequestId != msg.RequestId || info->CurrentQueryStatsSequenceNo >= msg.SequenceNo) {
            return;
        }
        auto* mutableInfo = const_cast<TKqpSessionInfo*>(info);
        mutableInfo->CurrentQueryStats = msg.Stats;
        mutableInfo->CurrentQueryStatsSequenceNo = msg.SequenceNo;
    }

    void SendWhiteboardStats() {
        TActorId whiteboardId = NNodeWhiteboard::MakeNodeWhiteboardServiceId(SelfId().NodeId());
        Send(whiteboardId, NNodeWhiteboard::TEvWhiteboard::CreateTotalSessionsUpdateRequest(LocalSessions->size()));
    }

    STATEFN(MainState) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvInterconnect::TEvNodeInfo, Handle);
            hFunc(NMon::TEvHttpInfo, Handle);
            hFunc(TEvPrivate::TEvCollectPeerProxyData, Handle);
            hFunc(NKqp::TEvKqpWarmupComplete, Handle);
            hFunc(TEvPrivate::TEvWarmupGateFallback, Handle);
            hFunc(TEvents::TEvUndelivered, Handle);
            hFunc(NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionResponse, Handle);
            hFunc(NConsole::TEvConsole::TEvConfigNotificationRequest, Handle);
            hFunc(TEvKqp::TEvProxyPingRequest, Handle);
            hFunc(TEvKqp::TEvQueryRequest, Handle);
            hFunc(TEvKqp::TEvScriptRequest, Handle);
            hFunc(TEvKqp::TEvCloseSessionRequest, Handle);
            hFunc(TEvKqp::TEvKillSessionRequest, Handle);
            hFunc(TEvPrivate::TEvKillSessionTimeout, Handle);
            hFunc(TEvKqp::TEvQueryResponse, ForwardEvent);
            hFunc(TEvKqp::TEvCurrentQueryStats, Handle);
            hFunc(TEvKqpExecuter::TEvExecuterProgress, ForwardProgress);
            hFunc(TEvKqp::TEvCreateSessionRequest, Handle);
            hFunc(TEvKqp::TEvPingSessionRequest, Handle);
            hFunc(TEvKqp::TEvCancelQueryRequest, Handle);
            hFunc(TEvKqp::TEvCancelQueryResponse, ForwardEvent);
            hFunc(TEvKqp::TEvCloseSessionResponse, Handle);
            hFunc(TEvKqp::TEvPingSessionResponse, ForwardEvent);
            hFunc(TEvKqp::TEvInitiateShutdownRequest, Handle);
            hFunc(TEvPrivate::TEvOnRequestTimeout, Handle);
            hFunc(TEvKqp::TEvCreateSessionResponse, ForwardEvent);
            hFunc(TEvPrivate::TEvCloseIdleSessions, Handle);
            sFunc(TEvFeatureFlags::TEvChanged, HandleFeatureFlagsChanged);
            hFunc(TEvEnsureScriptExecutionTables, Handle);
            hFunc(TEvScriptExecutionsTablesCreationFinished, Handle);
            hFunc(NKqp::TEvForgetScriptExecutionOperation, Handle);
            hFunc(NKqp::TEvGetScriptExecutionOperation, Handle);
            hFunc(NKqp::TEvListScriptExecutionOperations, Handle);
            hFunc(NKqp::TEvCancelScriptExecutionOperation, Handle);
            hFunc(NKqp::TEvGetScriptExecutionPhysicalGraph, Handle);
            hFunc(NKqp::TEvFetchScriptResultsRequest, Handle);
            hFunc(TEvInterconnect::TEvNodeConnected, Handle);
            hFunc(TEvInterconnect::TEvNodeDisconnected, Handle);
            hFunc(TEvKqp::TEvListSessionsRequest, Handle);
            hFunc(TEvKqp::TEvListProxyNodesRequest, Handle);
            hFunc(TEvKqp::TEvUpdateDatabaseInfo, Handle);
            hFunc(TEvKqp::TEvDelayedRequestError, Handle);
            hFunc(TEvKqp::TEvGetVectorIndexLevelsCacheRequest, Handle)
        default:
            Y_ABORT("TKqpProxyService: unexpected event type: %" PRIx32 " event: %s",
                ev->GetTypeRewrite(), ev->ToString().data());
        }
    }

private:

    void LogResponse(const TKqpRequestInfo&,
        const NKikimrKqp::TEvCreateSessionResponse& event, TKqpDbCountersPtr dbCounters)
    {
        Counters->ReportResponseStatus(dbCounters, event.ByteSize(),
            event.GetYdbStatus());
    }

    void LogResponse(const TKqpRequestInfo&,
        const NKikimrKqp::TEvPingSessionResponse& event, TKqpDbCountersPtr dbCounters)
    {
        Counters->ReportResponseStatus(dbCounters, event.ByteSize(), event.GetStatus());
    }

    bool ReplyProcessError(Ydb::StatusIds::StatusCode ydbStatus, const TString& message, ui64 requestId)
    {
        auto issue = NKikimr::MakeIssue(NKikimrIssues::TIssuesIds::DEFAULT_ERROR, message);
        NYql::TIssues issues;
        issues.AddIssue(issue);
        const auto request = PendingRequests.FindPtr(requestId);
        if (!request) {
            return true;
        }

        YDB_LOG_WARN("Replying with process error for request",
            {"eventType", static_cast<ui64>(request->EventType)},
            {"status", ydbStatus},
            {"issues", issues.ToOneLineString()});

        if (request->EventType == TKqpEvents::EvPingSessionRequest) {
            auto response = std::make_unique<TEvKqp::TEvPingSessionResponse>();
            response->Record.SetStatus(ydbStatus);
            NYql::IssuesToMessage(issues, response->Record.MutableIssues());
            return Send(SelfId(), response.release(), 0, requestId);
        } else if (request->EventType == TKqpEvents::EvCreateSessionRequest) {
            auto response = std::make_unique<TEvKqp::TEvCreateSessionResponse>();
            response->Record.SetYdbStatus(ydbStatus);
            response->Record.SetError(message);
            return Send(SelfId(), response.release(), 0, requestId);
        }

        auto response = std::make_unique<TEvKqp::TEvQueryResponse>();
        response->Record.SetYdbStatus(ydbStatus);

        if (request->Span && !request->QueryDispatched) {
            response->Record.SetRejectionStage(NKikimrKqp::TEvQueryResponse::REJECTION_STAGE_PROXY);
        }
        NYql::IssuesToMessage(issues, response->Record.MutableResponse()->MutableQueryIssues());
        return Send(SelfId(), response.release(), 0, requestId);
    }

    bool CheckRequestDeadline(const TKqpRequestInfo& requestInfo, const TInstant deadline, TProcessResult<TKqpSessionInfo*>& result)
    {
        if (!deadline) {
            return true;
        }
        auto now = TInstant::Now();
        if (now >= deadline) {
            TString error = TStringBuilder() << "Request deadline has expired for " << now - deadline << " seconds";
            YDB_LOG_ERROR("Request deadline has expired",
                {"requestInfo", requestInfo},
                {"error", error});

            // In theory client should not see this status due to internal grpc deadline accounting.
            result.YdbStatus = Ydb::StatusIds::TIMEOUT;
            result.Error = error;
            return false;
        } else {
            YDB_LOG_DEBUG("Request deadline approaching",
                {"requestInfo", requestInfo},
                {"timeUntilDeadline", deadline - now});
            return true;
        }
    }

    bool CreateNewSessionWorker(const TKqpRequestInfo& requestInfo, const TString& cluster, bool longSession,
        const TString& database, bool supportsBalancing,
        const TString& clientHost, const TString& clientSid, const TString& userAgent,
        const TString& sdkBuildInfo,
        const TString& clientPid,
        const TString& clientApplicationName,
        const TMaybe<TString>& clientUserName,
        TProcessResult<TKqpSessionInfo*>& result)
    {
        if (!database.empty() && AppData()->TenantName.empty()) {
            TString error = TStringBuilder() << "Node isn't ready to serve database requests.";

            YDB_LOG_ERROR("Node is not ready to serve database requests",
                {"requestInfo", requestInfo},
                {"error", error});

            result.YdbStatus = Ydb::StatusIds::UNAVAILABLE;
            result.Error = error;
            return false;
        }

        if (ShutdownRequested) {
            TString error = TStringBuilder() << "Cannot create session: system shutdown requested.";

            YDB_LOG_NOTICE("Cannot create session: system shutdown requested",
                {"requestInfo", requestInfo},
                {"error", error});

            result.ResourceExhausted = true;
            result.YdbStatus = Ydb::StatusIds::OVERLOADED;
            result.Error = error;
            return false;
        }

        auto sessionsLimitPerNode = TableServiceConfig.GetSessionsLimitPerNode();
        if (sessionsLimitPerNode && !LocalSessions->CheckDatabaseLimits(database, sessionsLimitPerNode)) {
            TString error = TStringBuilder() << "Active sessions limit exceeded, maximum allowed: "
                << sessionsLimitPerNode;
            YDB_LOG_WARN("Active sessions limit exceeded",
                {"requestInfo", requestInfo},
                {"error", error});

            result.YdbStatus = Ydb::StatusIds::OVERLOADED;
            result.Error = error;
            return false;
        }

        auto sessionId = EncodeSessionId(SelfId().NodeId(), CreateGuidAsString());

        auto dbCounters = Counters->GetDbCounters(database);

        TKqpWorkerSettings workerSettings(cluster, database, clientApplicationName, clientUserName, ExecuterConfig, SharedTableServiceConfig, SharedQueryServiceConfig, SharedTliConfig, MkqlInitialMemoryLimit, MkqlMaxMemoryLimit, dbCounters);
        workerSettings.LongSession = longSession;

        IActor* sessionActor = CreateKqpSessionActor(SelfId(), QueryCache, ResourceManager_, CaFactory_, sessionId, KqpConfig,
            KqpSettings, workerSettings, FederatedQuerySetup, AsyncIoFactory, ModuleResolverState, Counters,
            KqpTempTablesAgentActor, ChannelService, NACLib::TUserContextBuilder().WithUserSID(clientSid).Build());

        auto workerId = TActivationContext::Register(sessionActor, SelfId(), TMailboxType::HTSwap, AppData()->UserPoolId);
        TKqpSessionInfo* sessionInfo = LocalSessions->Create(
            sessionId, workerId, database, dbCounters, supportsBalancing, GetSessionIdleDuration());
        KqpProxySharedResources->AtomicLocalSessionCount.store(LocalSessions->size());

        sessionInfo->ClientSID = clientSid;
        sessionInfo->ClientHost = clientHost;
        sessionInfo->UserAgent = userAgent;
        sessionInfo->SdkBuildInfo = sdkBuildInfo;
        sessionInfo->ClientPID = clientPid;
        sessionInfo->ClientApplicationName = clientApplicationName;

        YDB_LOG_DEBUG("Created new session local sessions",
            {"requestInfo", requestInfo},
            {"sessionId", sessionInfo->SessionId},
            {"workerId", sessionInfo->WorkerId},
            {"database", sessionInfo->Database},
            {"longSession", longSession},
            {"count", LocalSessions->size()});

        result.YdbStatus = Ydb::StatusIds::SUCCESS;
        result.Error.clear();
        result.Value = sessionInfo;
        return true;
    }

    TActorId TryGetSessionTargetActor(const TString& sessionId, const TKqpRequestInfo& requestInfo, ui64 requestId)
    {
        auto nodeId = TryDecodeYdbSessionId(sessionId);
        if (!nodeId) {
            TString error = TStringBuilder() << "Failed to parse session id: " << sessionId;
            YDB_LOG_WARN("Failed to parse session id",
                {"requestInfo", requestInfo},
                {"error", error});
            ReplyProcessError(Ydb::StatusIds::BAD_REQUEST, error, requestId);
            return TActorId();
        }

        if (*nodeId == SelfId().NodeId()) {
            TString error = TStringBuilder() << "Session not found: " << sessionId;
            YDB_LOG_NOTICE("Session not found on this node",
                {"requestInfo", requestInfo},
                {"error", error});
            ReplyProcessError(Ydb::StatusIds::BAD_SESSION, error, requestId);
            return TActorId();
        }

        if (!AppData()->TenantName.empty()) {
            auto counters = Counters->GetDbCounters(AppData()->TenantName);
            Counters->ReportProxyForwardedRequest(counters);
        }

        return MakeKqpProxyID(*nodeId);
    }

    void RemoveSession(TString sessionId, const TActorId& workerId) {
        if (sessionId.empty()) {
            const auto* sessionInfo = LocalSessions->FindPtr(workerId);
            if (!sessionInfo) {
                return;
            }
            // Keep the id alive after Erase removes the registry entry.
            sessionId = sessionInfo->SessionId;
        }

        auto [nodeId, rpcActor] = LocalSessions->Erase(sessionId);
        KqpProxySharedResources->AtomicLocalSessionCount.store(LocalSessions->size());
        if (ShutdownRequested) {
            ShutdownState->Update(LocalSessions->size());
        }

        // No remaining sessions are attached to an RPC actor on this node, and no query waits for that node.
        if (nodeId && !RemoteRequests.contains(nodeId)) {
            Send(TActivationContext::InterconnectProxy(nodeId), new TEvents::TEvUnsubscribe);
        }

        if (rpcActor) {
            Send(rpcActor, CreateEvCloseSessionResponse(sessionId));
        }

        if (const auto it = KillSessionWaitersBySession.find(sessionId); it != KillSessionWaitersBySession.end()) {
            const auto waiters = it->second;
            for (ui64 requestId : waiters) {
                FinishKillSessionRequest(requestId, Ydb::StatusIds::SUCCESS);
            }
        }
    }

    void UpdateYqlLogLevels() {
        const auto& kqpYqlName = NKikimrServices::EServiceKikimr_Name(NKikimrServices::KQP_YQL);
        for (auto &entry : LogConfig.GetEntry()) {
            if (entry.GetComponent() == kqpYqlName && entry.HasLevel()) {
                auto yqlPriority = static_cast<NActors::NLog::EPriority>(entry.GetLevel());
                NYql::NDq::SetYqlLogLevels(yqlPriority);
                YDB_LOG_DEBUG("Updated YQL logs",
                    {"priority", (ui32)yqlPriority});
                return;
            }
        }

        // Set log level based on current logger settings
        ui8 currentLevel = TlsActivationContext->LoggerSettings()->GetComponentSettings(NKikimrServices::KQP_YQL).Raw.X.Level;
        auto yqlPriority = static_cast<NActors::NLog::EPriority>(currentLevel);

        YDB_LOG_DEBUG("Updated YQL logs priority to current",
            {"level", (ui32)yqlPriority});
        NYql::NDq::SetYqlLogLevels(yqlPriority);
    }

    void HandleDelayedRequestError(EDelayedRequestType requestType, THolder<IEventHandle> requestEvent, Ydb::StatusIds::StatusCode status, NYql::TIssues issues) {
        switch (requestType) {
            case EDelayedRequestType::QueryRequest: {
                auto response = std::make_unique<TEvKqp::TEvQueryResponse>();
                response->Record.SetYdbStatus(status);
                NYql::IssuesToMessage(issues, response->Record.MutableResponse()->MutableQueryIssues());
                Send(requestEvent->Sender, std::move(response), 0, requestEvent->Cookie);
                break;
            }

            case EDelayedRequestType::EnsureScriptExecutionTables:
                Send(requestEvent->Sender, new TEvScriptExecutionsTablesCreationFinished(/* success */ false, std::move(issues)),
                    /* flags */ 0, requestEvent->Cookie);
                break;

            case EDelayedRequestType::ScriptRequest:
                HandleDelayedScriptRequestError<TEvKqp::TEvScriptResponse>(std::move(requestEvent), status, std::move(issues));
                break;

            case EDelayedRequestType::ForgetScriptExecutionOperation:
                HandleDelayedScriptRequestError<TEvForgetScriptExecutionOperationResponse>(std::move(requestEvent), status, std::move(issues));
                break;

            case EDelayedRequestType::GetScriptExecutionOperation:
                HandleDelayedScriptRequestError<TEvGetScriptExecutionOperationResponse>(std::move(requestEvent), status, std::move(issues));
                break;

            case EDelayedRequestType::ListScriptExecutionOperations:
                HandleDelayedScriptRequestError<TEvListScriptExecutionOperationsResponse>(std::move(requestEvent), status, std::move(issues));
                break;

            case EDelayedRequestType::CancelScriptExecutionOperation:
                HandleDelayedScriptRequestError<TEvCancelScriptExecutionOperationResponse>(std::move(requestEvent), status, std::move(issues));
                break;

            case EDelayedRequestType::GetScriptExecutionPhysicalGraph:
                HandleDelayedScriptRequestError<TEvGetScriptPhysicalGraphResponse>(std::move(requestEvent), status, std::move(issues));
                break;

            case EDelayedRequestType::FetchScriptResults:
                HandleDelayedScriptRequestError<TEvFetchScriptResultsResponse>(std::move(requestEvent), status, std::move(issues));
                break;
        }
    }

    template<typename TResponse>
    void HandleDelayedScriptRequestError(THolder<IEventHandle> requestEvent, Ydb::StatusIds::StatusCode status, NYql::TIssues issues) const {
        Send(requestEvent->Sender, new TResponse(status, std::move(issues)), 0, requestEvent->Cookie);
    }

    void HandleFeatureFlagsChanged() {
        const bool secure = AppData()->FeatureFlags.GetEnableSecureScriptExecutions();
        if (secure == SecureScriptExecutions) {
            return;
        }

        SecureScriptExecutions = secure;
        ++ScriptExecutionsTablesGeneration;

        if (ScriptExecutionsCreationStatus == EScriptExecutionsCreationStatus::Finished) {
            StartScriptExecutionsTablesCreation();
        }

        Send(NMetadata::NProvider::MakeServiceId(SelfId().NodeId()),
            new NMetadata::NProvider::TEvResetManagerRegistration(TStreamingQueryBehaviour::GetInstance()));
    }

    void StartScriptExecutionsTablesCreation() {
        ScriptExecutionsCreationStatus = EScriptExecutionsCreationStatus::Pending;
        Register(CreateScriptExecutionsTablesCreator(SecureScriptExecutions, ScriptExecutionsTablesGeneration), TMailboxType::HTSwap, AppData()->SystemPoolId);
    }

    template<typename TEvent>
    bool CheckScriptExecutionsTablesReady(TEvent& ev, EDelayedRequestType requestType) {
        if (!FeatureFlags.GetEnableScriptExecutionOperations()) {
            NYql::TIssues issues;
            issues.AddIssue("ExecuteScript feature is not enabled");
            HandleDelayedRequestError(requestType, std::move(ev), Ydb::StatusIds::UNSUPPORTED, std::move(issues));
            return false;
        }

        if (!DatabasesCache.SetDatabaseIdOrDefer(ev, static_cast<i32>(requestType), ActorContext())) {
            return false;
        }

        return EnsureScriptExecutionsTablesReady(ev, requestType);
    }

    void Handle(TEvEnsureScriptExecutionTables::TPtr& ev) {
        if (EnsureScriptExecutionsTablesReady(ev, EDelayedRequestType::EnsureScriptExecutionTables)) {
            Send(ev->Sender, new TEvScriptExecutionsTablesCreationFinished(/* success */ true, {}), /* flags */ 0, ev->Cookie);
        }
    }

    template<typename TEvent>
    bool EnsureScriptExecutionsTablesReady(TEvent& ev, EDelayedRequestType requestType) {
        switch (ScriptExecutionsCreationStatus) {
            case EScriptExecutionsCreationStatus::NotStarted:
                StartScriptExecutionsTablesCreation();
                [[fallthrough]];
            case EScriptExecutionsCreationStatus::Pending:
                if (DelayedEventsQueue.size() < 10000) {
                    DelayedEventsQueue.push_back({
                        .Event = std::move(ev),
                        .RequestType = static_cast<i32>(requestType)
                    });
                } else {
                    NYql::TIssues issues;
                    issues.AddIssue("Too many queued requests");
                    HandleDelayedRequestError(requestType, std::move(ev), Ydb::StatusIds::OVERLOADED, std::move(issues));
                }
                return false;
            case EScriptExecutionsCreationStatus::Finished:
                return true;
        }
    }

    void Handle(TEvScriptExecutionsTablesCreationFinished::TPtr& ev) {
        if (ev->Cookie != ScriptExecutionsTablesGeneration) {
            StartScriptExecutionsTablesCreation();
            return;
        }

        ScriptExecutionsCreationStatus = EScriptExecutionsCreationStatus::Finished;

        NYql::TIssue rootIssue;
        if (!ev->Get()->Success) {
            ScriptExecutionsCreationStatus = EScriptExecutionsCreationStatus::NotStarted;
            rootIssue.SetMessage("Failed to create script execution tables");
            for (const NYql::TIssue& issue : ev->Get()->Issues) {
                rootIssue.AddSubIssue(MakeIntrusive<NYql::TIssue>(issue));
            }
        }

        while (!DelayedEventsQueue.empty()) {
            auto delayedEvent = std::move(DelayedEventsQueue.front());
            if (ev->Get()->Success) {
                Send(std::move(delayedEvent.Event));
            } else {
                HandleDelayedRequestError(static_cast<EDelayedRequestType>(delayedEvent.RequestType), std::move(delayedEvent.Event), Ydb::StatusIds::INTERNAL_ERROR, {rootIssue});
            }
            DelayedEventsQueue.pop_front();
        }
    }

    void Handle(NKqp::TEvForgetScriptExecutionOperation::TPtr& ev) {
        if (CheckScriptExecutionsTablesReady(ev, EDelayedRequestType::ForgetScriptExecutionOperation)) {
            Register(CreateForgetScriptExecutionOperationActor(std::move(ev)), TMailboxType::HTSwap, AppData()->SystemPoolId);
        }
    }

    void Handle(NKqp::TEvGetScriptExecutionOperation::TPtr& ev) {
        if (CheckScriptExecutionsTablesReady(ev, EDelayedRequestType::GetScriptExecutionOperation)) {
            Register(CreateGetScriptExecutionOperationActor(std::move(ev)), TMailboxType::HTSwap, AppData()->SystemPoolId);
        }
    }

    void Handle(NKqp::TEvListScriptExecutionOperations::TPtr& ev) {
        if (CheckScriptExecutionsTablesReady(ev, EDelayedRequestType::ListScriptExecutionOperations)) {
            Register(CreateListScriptExecutionOperationsActor(std::move(ev)), TMailboxType::HTSwap, AppData()->SystemPoolId);
        }
    }

    void Handle(NKqp::TEvCancelScriptExecutionOperation::TPtr& ev) {
        if (CheckScriptExecutionsTablesReady(ev, EDelayedRequestType::CancelScriptExecutionOperation)) {
            Register(CreateCancelScriptExecutionOperationActor(std::move(ev), QueryServiceConfig, Counters), TMailboxType::HTSwap, AppData()->SystemPoolId);
        }
    }

    void Handle(TEvGetScriptExecutionPhysicalGraph::TPtr& ev) {
        if (CheckScriptExecutionsTablesReady(ev, EDelayedRequestType::GetScriptExecutionPhysicalGraph)) {
            Register(CreateGetScriptExecutionPhysicalGraphActor(ev->Sender, ev->Get()->Database, ev->Get()->ExecutionId));
        }
    }

    void Handle(TEvFetchScriptResultsRequest::TPtr& ev) {
        if (CheckScriptExecutionsTablesReady(ev, EDelayedRequestType::FetchScriptResults)) {
            auto& request = *ev->Get();
            Register(CreateGetScriptExecutionResultActor(ev->Sender, std::move(request.Database), std::move(request.ExecutionId),
                std::move(request.UserSID), request.ResultSetIndex, request.Offset, request.RowsLimit, request.SizeLimit, request.Deadline));
        }
    }

    void Handle(TEvInterconnect::TEvNodeConnected::TPtr& ev) {
        TNodeId nodeId = ev->Get()->NodeId;
        // the session that takes a query forwarded to that node answers the subscription made for the query
        if (ev->Cookie & ForwardSubscriptionCookieBit) {
            if (auto* request = PendingRequests.FindPtr(ev->Cookie & ~ForwardSubscriptionCookieBit);
                request && request->RemoteNodeId == nodeId && !request->RemoteSession)
            {
                request->RemoteSession = ev->Sender;
            }
        }
        auto sessions = LocalSessions->FindSessions(nodeId);
        if (sessions) {
            YDB_LOG_TRACE("Received node connected event with local sessions",
                {"node", nodeId},
                {"sessionsCount", sessions.size()});
        } else if (!RemoteRequests.contains(nodeId)) {
            YDB_LOG_ERROR("Got TEvNodeConnected event from node without",
                {"sessions", nodeId});
        }
    }

    void Handle(TEvInterconnect::TEvNodeDisconnected::TPtr& ev) {
        TNodeId nodeId = ev->Get()->NodeId;
        auto sessions = LocalSessions->FindSessions(nodeId);
        YDB_LOG_DEBUG("Node disconnected with active local sessions",
            {"node", nodeId},
            {"sessionsCount", sessions.size()});
        const static auto IdleDurationAfterDisconnect = TDuration::Seconds(1);
        // Just start standard idle check with small timeout
        // It allows to use common code to close and delete expired session
        for (const auto sessionInfo : sessions) {
            LocalSessions->StartIdleCheck(sessionInfo, IdleDurationAfterDisconnect);
        }

        if (auto it = RemoteRequests.find(nodeId); it != RemoteRequests.end()) {
            const TString message = TStringBuilder() << "Connection with node " << nodeId << " lost.";
            // ReplyProcessError ends a request through the mailbox, so the set doesn't change while it is walked
            for (ui64 requestId : it->second) {
                auto* request = PendingRequests.FindPtr(requestId);
                if (!request || request->RemoteNodeDisconnected) {
                    continue;
                }
                // Only the session the query went through fails it; an older one must not fail a query that went
                // through a newer one. A query no session took comes back undelivered and gets BAD_SESSION.
                if (request->RemoteSession && request->RemoteSession == ev->Sender) {
                    request->RemoteNodeDisconnected = true;
                    // the other node may have executed the query, and nothing tells it that the response is lost
                    if (request->RemoteReadOnly) {
                        ReplyProcessError(Ydb::StatusIds::UNAVAILABLE, message, requestId);
                    } else {
                        ReplyProcessError(Ydb::StatusIds::UNDETERMINED, TStringBuilder() << message
                            << " The query may have been executed.", requestId);
                    }
                }
            }
        }
    }

    void Handle(TEvKqp::TEvListSessionsRequest::TPtr& ev) {
        YDB_LOG_DEBUG("Received list sessions request",
            {"request", ev->Get()->Record.ShortUtf8DebugString()},
            {"localSessionsCount", LocalSessions->size()});

        auto result = std::make_unique<TEvKqp::TEvListSessionsResponse>();

        const auto& tenant = ev->Get()->Record.GetTenantName();
        bool checkTenant = (AppData()->TenantName != tenant);

        auto startIt = LocalSessions->GetOrderedLowerBound(tenant, ev->Get()->Record.GetSessionIdStart());
        auto endIt = LocalSessions->GetOrderedEnd();
        i64 freeSpace = ev->Get()->Record.GetFreeSpace();

        TKqpSessionInfo::TFieldsMap fieldsMap(ev->Get()->Record.GetColumns());

        const TString until = ev->Get()->Record.GetSessionIdEnd();
        bool finished = false;

        while(startIt != endIt && freeSpace > 0) {
            auto* sessionInfo = startIt->second;
            if (checkTenant && sessionInfo->Database != ev->Get()->Record.GetTenantName()) {
                finished = true;
                break;
            }

            if (!until.empty()) {
                if (sessionInfo->SessionId > until) {
                    finished = true;
                    break;
                }

                if (!ev->Get()->Record.GetSessionIdEndInclusive() && until == sessionInfo->SessionId) {
                    finished = true;
                    break;
                }
            }

            if (NKikimr::IsQueryWithSensitiveInfo(sessionInfo->QueryText)) {
                ++startIt;
                continue;
            }

            auto* sessionProto = result->Record.AddSessions();
            sessionInfo->SerializeTo(sessionProto, fieldsMap);
            freeSpace -= sessionProto->ByteSizeLong();
            ++startIt;
        }

        if (startIt == endIt) {
            finished = true;
        }

        result->Record.SetNodeId(SelfId().NodeId());
        if (finished) {
            result->Record.SetFinished(true);
        } else {
            Y_ABORT_UNLESS(startIt != endIt);
            result->Record.SetContinuationToken(startIt->first.second);
            result->Record.SetFinished(false);
        }

        Send(ev->Sender, result.release(), 0, ev->Cookie);
    }

    void Handle(TEvKqp::TEvListProxyNodesRequest::TPtr& ev) {
        auto result = std::make_unique<TEvKqp::TEvListProxyNodesResponse>();
        result->ProxyNodes.reserve(PeerProxyNodeResources.size());
        for(const auto& resource: PeerProxyNodeResources) {
            result->ProxyNodes.push_back(resource.GetNodeId());
        }

        if (result->ProxyNodes.size() < 1) {
            result->ProxyNodes.push_back(SelfId().NodeId());
        }

        Send(ev->Sender, result.release(), 0, ev->Cookie);
    }

    void Handle(TEvKqp::TEvUpdateDatabaseInfo::TPtr& ev) {
        if (ev->Get()->Status == Ydb::StatusIds::SUCCESS) {
            Send(MakeKqpSchedulerServiceId(SelfId().NodeId()), new NScheduler::TEvAddDatabase(ev->Get()->DatabaseId));
        }
        DatabasesCache.UpdateDatabaseInfo(ev, ActorContext());
    }

    void Handle(TEvKqp::TEvDelayedRequestError::TPtr& ev) {
        HandleDelayedRequestError(static_cast<EDelayedRequestType>(ev->Cookie), std::move(ev->Get()->RequestEvent), ev->Get()->Status, std::move(ev->Get()->Issues));
    }

    void Handle(TEvKqp::TEvGetVectorIndexLevelsCacheRequest::TPtr& ev) {
        auto result = std::make_unique<TEvKqp::TEvGetVectorIndexLevelsCacheResponse>();
        result->CachePtr = VectorIndexLevelsCache;
        Send(ev->Sender, result.release(), 0, ev->Cookie);
    }

    void InitSharedReading() {
        if (!FeatureFlags.GetEnableSharedReadingInStreamingQueries() || RowDispatcherService) {
            return;
        }
        YDB_LOG_VERIFY(FederatedQuerySetup);
        YDB_LOG_VERIFY(FeatureFlags.GetEnableStreamingQueries());

        const auto& pqGatewayFactory = FederatedQuerySetup->PqGatewayFactory;
        Y_VALIDATE(pqGatewayFactory, "Missing PQ gateway factory in federated query setup");

        auto counters = Counters->GetKqpCounters()->GetSubgroup("subsystem", "row_dispatcher");

        const auto& streamingQueries = QueryServiceConfig.GetStreamingQueries();
        NFq::TRowDispatcherSettings settings(
            streamingQueries.GetExternalStorage(),
            FeatureFlags.GetEnableSharedReadingStructuredJsonParsing()
        );

        if (FeatureFlags.GetEnableRowDispatcherMemoryLimiting()) {
            settings.SetMemoryQuotaManager(NRm::CreateMemoryQuotaManager(ResourceManager_));
        }

        auto rowDispatcher = NFq::NewRowDispatcherService(
            settings,
            NKikimr::CreateYdbCredentialsProviderFactory,
            FederatedQuerySetup->CredentialsFactory,
            AppData()->FunctionRegistry,
            AppData()->TenantName,
            counters,
            pqGatewayFactory->CreatePqGateway(),
            *FederatedQuerySetup->Driver,
            AppData()->Mon,
            Counters->GetRootCounters(),
            {},
            FeatureFlags.GetEnableStreamingQueriesCounters());

        RowDispatcherService = TActivationContext::Register(rowDispatcher.release());
        TActivationContext::ActorSystem()->RegisterLocalService(
            NFq::RowDispatcherServiceActorId(), RowDispatcherService);
    }

    void InitCheckpointStorage() {
        if (!FederatedQuerySetup || !FeatureFlags.GetEnableStreamingQueries() || CheckpointStorageService) {
            return;
        }

        auto service = NFq::NewCheckpointStorageService(
            {},
            "cs",
            NKikimr::CreateYdbCredentialsProviderFactory,
            *FederatedQuerySetup->Driver,
            Counters->GetKqpCounters()->GetSubgroup("subsystem", "checkpoints_storage_service"),
            FederatedQuerySetup->CheckpointProviderIntegrations
        );

        CheckpointStorageService = TActivationContext::Register(service.release());
        TActivationContext::ActorSystem()->RegisterLocalService(
            NYql::NDq::MakeCheckpointStorageID(), CheckpointStorageService);
    }

    void InitDescribeResourceIdService() {
        if (!FederatedQuerySetup || !FeatureFlags.GetEnableExternalDataSourceAuthMethodIam() || DescribeResourceIdService) {
            return;
        }
        auto actor = CreateDescribeResourceIdServiceActor(FederatedQuerySetup->Driver);
        DescribeResourceIdService = TActivationContext::Register(actor);
        TActivationContext::ActorSystem()->RegisterLocalService(
            MakeKqpDescribeResourceIdServiceId(), DescribeResourceIdService);
    }

    void InitAccessServiceService() {
        if (!FederatedQuerySetup || !FeatureFlags.GetEnableExternalDataSourceAuthMethodIam() || AccessServiceService) {
            return;
        }
        try {
            auto actor = CreateAccessServiceActor();
            AccessServiceService = TActivationContext::Register(actor);
            TActivationContext::ActorSystem()->RegisterLocalService(
                MakeKqpAccessServiceId(), AccessServiceService);
        } catch(const std::exception& ex) {
            YDB_LOG_ERROR("Failed to start AccessService service actor",
                    {"exception", ex.what()});
        }
    }

private:
    NKikimrConfig::TLogConfig LogConfig;
    NKikimrConfig::TTableServiceConfig TableServiceConfig;
    NKikimrConfig::TQueryServiceConfig QueryServiceConfig;
    NKikimrConfig::TTliConfig TliConfig;
    std::shared_ptr<const NKikimrConfig::TTableServiceConfig> SharedTableServiceConfig;
    std::shared_ptr<const NKikimrConfig::TQueryServiceConfig> SharedQueryServiceConfig;
    std::shared_ptr<const NKikimrConfig::TTliConfig> SharedTliConfig;
    NKikimrConfig::TFeatureFlags FeatureFlags;
    TKqpSettings::TConstPtr KqpSettings;
    TIntrusiveConstPtr<NYql::TKikimrConfiguration> KqpConfig;
    IKqpFederatedQuerySetupFactory::TPtr FederatedQuerySetupFactory;
    std::optional<TKqpFederatedQuerySetup> FederatedQuerySetup;
    std::shared_ptr<IQueryReplayBackendFactory> QueryReplayFactory;
    NYql::NConnector::IClient::TPtr ConnectorClient;
    std::shared_ptr<NYql::NDq::IDqChannelService> ChannelService;

    TControlWrapper MkqlInitialMemoryLimit{2097152, 1, Max<i64>()};
    TControlWrapper MkqlMaxMemoryLimit{1073741824, 1, Max<i64>()};

    std::optional<TPeerStats> PeerStats;
    TKqpProxyRequestTracker PendingRequests;
    // queries forwarded to the proxy of another node, by that node
    THashMap<ui32, THashSet<ui64>> RemoteRequests;
    bool ShutdownRequested = false;
    THashMap<ui64, NKikimrConsole::TConfigItem::EKind> ConfigSubscriptions;
    THashMap<ui64, TActorId> TimeoutTimers;

    struct TKillSessionWaiter {
        TActorId ReplyTo;
        ui64 ReplyCookie;
        TString SessionId;
    };

    ui64 NextKillSessionRequestId = 0;
    THashMap<ui64, TKillSessionWaiter> KillSessionWaiters;
    THashMap<TString, THashSet<ui64>> KillSessionWaitersBySession;

    std::shared_ptr<NRm::IKqpResourceManager> ResourceManager_;
    std::shared_ptr<NComputeActor::IKqpNodeComputeActorFactory> CaFactory_;
    TIntrusivePtr<TKqpShutdownState> ShutdownState;
    TIntrusivePtr<TModuleResolverState> ModuleResolverState;

    TIntrusivePtr<TExecuterMutableConfig> ExecuterConfig;

    TIntrusivePtr<TKqpCounters> Counters;
    TIntrusivePtr<TVectorIndexLevelsCache> VectorIndexLevelsCache;
    std::unique_ptr<TLocalSessionsRegistry> LocalSessions;
    std::shared_ptr<TKqpProxySharedResources> KqpProxySharedResources;
    std::shared_ptr<NYql::NDq::IS3ActorsFactory> S3ActorsFactory;

    TKqpQueryCachePtr QueryCache;

    bool ServerWorkerBalancerComplete = false;
    bool WarmupStarted = false;
    bool WarmupGateOpen = true;
    bool WarmupApplicable = false;  // warmup runs on this node (tenant DB with warmup enabled; not the root domain)
    std::optional<TString> SelfDataCenterId;
    TIntrusivePtr<IRandomProvider> RandomProvider;
    std::vector<ui64> LocalDatacenterProxies;
    TVector<NKikimrKqp::TKqpProxyNodeResources> PeerProxyNodeResources;

    TActorId KqpRmServiceActor;
    TActorId CompileService;
    TActorId CompileComputationPatternService;
    TActorId KqpNodeService;
    TActorId SpillingService;
    TActorId WhiteBoardService;
    TActorId KqpComputeSchedulerService;
    TActorId KqpQueryTextCacheService;
    TActorId RowDispatcherService;
    TActorId CheckpointStorageService;
    TActorId DescribeResourceIdService;
    TActorId AccessServiceService;
    NYql::NDq::IDqAsyncIoFactory::TPtr AsyncIoFactory;

    enum class EScriptExecutionsCreationStatus {
        NotStarted,
        Pending,
        Finished,
    };
    EScriptExecutionsCreationStatus ScriptExecutionsCreationStatus = EScriptExecutionsCreationStatus::NotStarted;
    std::deque<TDatabasesCache::TDelayedEvent> DelayedEventsQueue;
    ui64 ScriptExecutionsTablesGeneration = 0;
    bool SecureScriptExecutions = false;
    TActorId KqpTempTablesAgentActor;

    TDatabasesCache DatabasesCache;

    std::unique_ptr<TEvKqp::TEvCloseSessionResponse> CreateEvCloseSessionResponse(
        const TString& sessionId)
    {
        auto closeEv = std::make_unique<TEvKqp::TEvCloseSessionResponse>();
        closeEv->Record.SetStatus(Ydb::StatusIds::SUCCESS);
        closeEv->Record.MutableResponse()->SetSessionId(sessionId);
        closeEv->Record.MutableResponse()->SetClosed(true);
        return closeEv;
    }

    std::unique_ptr<TEvKqp::TEvCloseSessionResponse> CreateEvCloseSessionResponseWithNodeShutdown(
        const TString& sessionId)
    {
        auto closeEv = CreateEvCloseSessionResponse(sessionId);
        *closeEv->Record.MutableResponse()->MutableNodeShutdown() = {};
        return closeEv;
    }

    std::unique_ptr<TEvKqp::TEvCloseSessionResponse> CreateEvCloseSessionResponseWithSessionShutdown(
        const TString& sessionId)
    {
        auto closeEv = CreateEvCloseSessionResponse(sessionId);
        *closeEv->Record.MutableResponse()->MutableSessionShutdown() = {};
        return closeEv;
    }
};

} // anonymous namespace

IActor* CreateKqpProxyService(const NKikimrConfig::TLogConfig& logConfig,
    const NKikimrConfig::TTableServiceConfig& tableServiceConfig,
    const NKikimrConfig::TQueryServiceConfig& queryServiceConfig,
    const NKikimrConfig::TTliConfig& tliConfig,
    TVector<NKikimrKqp::TKqpSetting>&& settings,
    std::shared_ptr<IQueryReplayBackendFactory> queryReplayFactory,
    std::shared_ptr<TKqpProxySharedResources> kqpProxySharedResources,
    IKqpFederatedQuerySetupFactory::TPtr federatedQuerySetupFactory,
    std::shared_ptr<NYql::NDq::IS3ActorsFactory> s3ActorsFactory
    )
{
    return new TKqpProxyService(logConfig, tableServiceConfig, queryServiceConfig, tliConfig, std::move(settings),
        std::move(queryReplayFactory), std::move(kqpProxySharedResources), std::move(federatedQuerySetupFactory), std::move(s3ActorsFactory));
}

} // namespace NKikimr::NKqp
