#include "grpc_request_proxy.h"
#include "grpc_request_check_actor.h"
#include "local_rate_limiter.h"
#include "operation_helpers.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/path.h>
#include <ydb/core/base/nameservice.h>
#include <ydb/core/base/wilson_tracing_control.h>
#include <ydb/core/cms/console/configs_dispatcher.h>
#include <ydb/core/cms/console/console.h>
#include <ydb/core/discovery/discovery.h>
#include <ydb/core/grpc_services/counters/proxy_counters.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/core/tx/scheme_board/scheme_board.h>
#include <ydb/library/wilson_ids/wilson.h>
#include <ydb/core/protos/table_service_config.pb.h>

#include <util/generic/hash_set.h>
#include <util/system/mutex.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::GRPC_SERVER

namespace NKikimr {
namespace NGRpcService {

using namespace NActors;

static const ui32 MAX_DEFERRED_EVENTS_PER_DATABASE = 100;

TString DatabaseFromDomain(const TAppData* appdata = AppData()) {
    auto dinfo = appdata->DomainsInfo;
    if (!dinfo)
        ythrow yexception() << "Invalid DomainsInfo ptr";
    if (!dinfo->Domain)
        ythrow yexception() << "No Domain defined";

    return TString("/") + dinfo->GetDomain()->Name;
}

struct TDatabaseInfo {
    THolder<TSchemeBoardEvents::TEvNotifyUpdate> SchemeBoardResult;
    TIntrusivePtr<TSecurityObject> SecurityObject;

    bool IsDatabaseReady() const {
        return SchemeBoardResult != nullptr;
    }
};


struct TEventReqHolder {
    TEventReqHolder(TAutoPtr<IEventHandle> ev, IRequestProxyCtx* ctx)
        : Ev(std::move(ev))
        , Ctx(ctx)
    {}
    TAutoPtr<IEventHandle> Ev;
    IRequestProxyCtx* Ctx;
};

class TGRpcRequestProxyImpl
    : public TActorBootstrapped<TGRpcRequestProxyImpl>
    , public TGRpcRequestProxy
{
    using TBase = TActorBootstrapped<TGRpcRequestProxyImpl>;
public:
    explicit TGRpcRequestProxyImpl(const NKikimrConfig::TAppConfig& appConfig)
        : ChannelBufferSize(appConfig.GetTableServiceConfig().GetResourceManager().GetChannelBufferSize())
    { }

    void Bootstrap(const TActorContext& ctx);
    void StateFunc(TAutoPtr<IEventHandle>& ev);

    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::GRPC_PROXY;
    }

private:
    void HandleConfig(NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionResponse::TPtr& ev);
    void HandleConfig(NConsole::TEvConsole::TEvConfigNotificationRequest::TPtr& ev);
    void HandleProxyService(TEvTxUserProxy::TEvGetProxyServicesResponse::TPtr& ev);
    void HandleRediscovery(TEvDiscovery::TEvTriggerRediscovery::TPtr& ev) {
        if (DiscoveryCacheActorID) {
            TActivationContext::Send(ev->Forward(DiscoveryCacheActorID));
        } else {
            Send(ev->Sender, new TEvDiscovery::TEvRediscoveryComplete(), 0, ev->Cookie);
        }
    }
    void HandleUndelivery(TEvents::TEvUndelivered::TPtr& ev);
    void HandleSchemeBoard(TSchemeBoardEvents::TEvNotifyUpdate::TPtr& ev, const TActorContext& ctx);
    void HandleSchemeBoard(TSchemeBoardEvents::TEvNotifyDelete::TPtr& ev);
    void ReplayEvents(const TString& databaseName, const TActorContext& ctx);

    template<class TEvent>
    void MaybeStartTracing(TAutoPtr<TEventHandle<TEvent>>& event);

    static bool IsAuthStateOK(const IRequestProxyCtx& ctx);

    template <typename TEvent>
    void Handle(TAutoPtr<TEventHandle<TEvent>>& event, const TActorContext& ctx) {
        IRequestProxyCtx* requestBaseCtx = event->Get();
        if (ValidateAndReplyOnError(requestBaseCtx)) {
            TGRpcRequestProxy::Handle(event, ctx);
        }
    }

    void Handle(TEvProxyRuntimeEvent::TPtr& event, const TActorContext&) {
        IRequestProxyCtx* requestBaseCtx = event->Get();
        if (ValidateAndReplyOnError(requestBaseCtx)) {
            event->Release().Release()->Pass(*this);
        }
    }

    template <ui32 TRpcId>
    void Handle(TAutoPtr<TEventHandle<TRefreshTokenImpl<TRpcId>>>& event, const TActorContext& ctx) {
        const auto record = event->Get();
        ctx.Send(record->GetFromId(), new TGRpcRequestProxy::TEvRefreshTokenResponse {
            record->GetAuthState().State == NYdbGrpc::TAuthState::EAuthState::AS_OK,
            record->GetInternalToken(),
            record->GetAuthState().State == NYdbGrpc::TAuthState::EAuthState::AS_UNAVAILABLE,
            NYql::TIssues()});
    }

    void Handle(TEvHttpRequestAuthAndCheck::TPtr& ev, const TActorContext&) {
        ev->Get()->ReplyWithYdbStatus(Ydb::StatusIds::SUCCESS);
    }

    // returns true and defer event if no updates for given database
    // otherwice returns false and leave event untouched
    template <typename TEvent>
    bool DeferAndStartUpdate(const TString& database, TAutoPtr<TEventHandle<TEvent>>& ev, IRequestProxyCtx* reqCtx) {
        std::deque<TEventReqHolder>& queue = DeferredEvents[database];
        if (queue.size() >= MAX_DEFERRED_EVENTS_PER_DATABASE) {
            return false;
        }

        if (queue.empty()) {
            DoStartUpdate(database);
        }

        queue.push_back(TEventReqHolder(ev.Release(), reqCtx));
        return true;
    }

    template<typename TEvent>
    void HandleBootstrapClusterEvent(TAutoPtr<TEventHandle<TEvent>>& event);
    template<typename TEvent>
    static NRuntimeEvents::EType GetRuntimeEventType(TAutoPtr<TEventHandle<TEvent>>& event);

    template<class TEvent>
    void PreHandle(TAutoPtr<TEventHandle<TEvent>>& event, const TActorContext& ctx) {
        IRequestProxyCtx* requestBaseCtx = event->Get();
        requestBaseCtx->InitializePathNormalization(PathNormalizer);
        requestBaseCtx->CountRequestPaths();

        LogRequest(event);

        if (!SchemeCache) {
            const TString error = "Grpc proxy is not ready to accept request, no proxy service";
            YDB_LOG_ERROR_CTX(ctx, error);
            const auto issue = MakeIssue(NKikimrIssues::TIssuesIds::GENERIC_TXPROXY_ERROR, error);
            requestBaseCtx->RaiseIssue(issue);
            requestBaseCtx->ReplyWithYdbStatus(Ydb::StatusIds::UNAVAILABLE);
            return;
        }

        MaybeStartTracing(event);

        if (IsAuthStateOK(*requestBaseCtx)) {
            Handle(event, ctx);
            return;
        }

        auto state = requestBaseCtx->GetAuthState();

        if (state.State == NYdbGrpc::TAuthState::AS_FAIL) {
            requestBaseCtx->ReplyUnauthenticated();
            return;
        }

        if (state.State == NYdbGrpc::TAuthState::AS_UNAVAILABLE) {
            Counters->IncDatabaseUnavailableCounter();
            const TString error = "Unable to resolve token";
            const auto issue = MakeIssue(NKikimrIssues::TIssuesIds::YDB_AUTH_UNAVAILABLE, error);
            requestBaseCtx->RaiseIssue(issue);
            requestBaseCtx->ReplyWithYdbStatus(Ydb::StatusIds::UNAVAILABLE);
            return;
        }

        TString databaseName;
        const TDatabaseInfo* database = nullptr;
        bool skipResourceCheck = false;
        // do not check connect rights for the deprecated requests without database
        // remove this along with AllowYdbRequestsWithoutDatabase flag
        bool skipCheckConnectRights = false;
        const bool forbidRequestsToStaticNodesWithoutDatabase = AppData(ctx)->FeatureFlags.GetForbidRequestsToStaticNodesWithoutDatabase();
        const EEmptyDatabaseMode emptyDatabaseMode = requestBaseCtx->GetEmptyDatabaseMode();

        if (state.State == NYdbGrpc::TAuthState::AS_NOT_PERFORMED) {
            const auto eventType = GetRuntimeEventType(event);
            if (eventType == NRuntimeEvents::EType::BOOTSTRAP_CLUSTER) {
                // Allow handle bootstrap cluster event without database
                HandleBootstrapClusterEvent(event);
                return;
            }
            const auto& maybeDatabaseName = requestBaseCtx->GetDatabaseName();
            if (maybeDatabaseName && !maybeDatabaseName.GetRef().empty()) {
                databaseName = CanonizePath(maybeDatabaseName.GetRef());
                skipResourceCheck = eventType == NRuntimeEvents::EType::TRIGGER_REDISCOVERY;
            } else {
                if (!std::is_same_v<TEvent, TEvHttpRequestAuthAndCheck>) { // TEvHttpRequestAuthAndCheck is allowed to be processed without database
                    Counters->IncEmptyDatabaseNameCounter();
                    if (!AllowYdbRequestsWithoutDatabase &&
                        (DynamicNode || (forbidRequestsToStaticNodesWithoutDatabase
                            && emptyDatabaseMode == EEmptyDatabaseMode::EmptyDatabaseForbidden)
                        )
                    ) {
                        const auto issue = MakeIssue(NKikimrIssues::TIssuesIds::GENERIC_TXPROXY_ERROR, "Requests without specified database are not allowed");
                        requestBaseCtx->RaiseIssue(issue);
                        requestBaseCtx->ReplyWithYdbStatus(Ydb::StatusIds::BAD_REQUEST);
                        return;
                    }
                }

                databaseName = RootDatabase;
                skipResourceCheck = true;
                skipCheckConnectRights = true;
            }
            if (databaseName.empty()) {
                Counters->IncDatabaseUnavailableCounter();
                const auto issue = MakeIssue(NKikimrIssues::TIssuesIds::GENERIC_TXPROXY_ERROR, "Empty database name");
                requestBaseCtx->RaiseIssue(issue);
                requestBaseCtx->ReplyWithYdbStatus(Ydb::StatusIds::BAD_REQUEST);
                return;
            }
            auto it = Databases.find(databaseName);
            if (it != Databases.end() && it->second.IsDatabaseReady()) {
                database = &it->second;
            } else {
                // No given database found, start update if possible
                if (!DeferAndStartUpdate(databaseName, event, requestBaseCtx)) {
                    Counters->IncDatabaseUnavailableCounter();
                    const TString error = "Grpc proxy is not ready to accept request, database unknown";
                    YDB_LOG_ERROR_CTX(ctx, "Limit for deferred events per database reached",
                        {"databaseName", databaseName});
                    const auto issue = MakeIssue(NKikimrIssues::TIssuesIds::YDB_DB_NOT_READY, error);
                    requestBaseCtx->RaiseIssue(issue);
                    requestBaseCtx->ReplyWithYdbStatus(Ydb::StatusIds::UNAVAILABLE);
                    return;
                }
                return;
            }
        }

        if (database) {
            TVector<std::pair<TString, TString>> rootAttributes;
            auto rootIt = Databases.find(RootDatabase);
            if (rootIt == Databases.end() || !rootIt->second.IsDatabaseReady() || !rootIt->second.SchemeBoardResult) {
                Counters->IncDatabaseUnavailableCounter();
                const TString error = "Grpc proxy is not ready to accept request, root database unknown";
                YDB_LOG_ERROR_CTX(ctx, error);
                const auto issue = MakeIssue(NKikimrIssues::TIssuesIds::YDB_DB_NOT_READY, error);
                requestBaseCtx->RaiseIssue(issue);
                requestBaseCtx->ReplyWithYdbStatus(Ydb::StatusIds::UNAVAILABLE);
                return;
            }

            const auto& schemeData = rootIt->second.SchemeBoardResult->DescribeSchemeResult;
            rootAttributes.reserve(schemeData.GetPathDescription().UserAttributesSize());
            for (const auto& attr : schemeData.GetPathDescription().GetUserAttributes()) {
                rootAttributes.emplace_back(std::make_pair(attr.GetKey(), attr.GetValue()));
            }

            if (database->SchemeBoardResult) {
                const auto& domain = database->SchemeBoardResult->DescribeSchemeResult.GetPathDescription().GetDomainDescription();
                if (domain.HasResourcesDomainKey() && !skipResourceCheck && DynamicNode) {
                    const TSubDomainKey resourceDomainKey(domain.GetResourcesDomainKey());
                    const TSubDomainKey domainKey(domain.GetDomainKey());
                    if (!SubDomainKeys.contains(resourceDomainKey) && !SubDomainKeys.contains(domainKey)) {
                        TStringBuilder error;
                        error << "Unexpected node to perform query on database: " << databaseName
                              << ", domain: " << domain.GetDomainKey().ShortDebugString()
                              << ", resource domain: " << domain.GetResourcesDomainKey().ShortDebugString();
                        YDB_LOG_ERROR_CTX(ctx, error);
                        auto issue = MakeIssue(NKikimrIssues::TIssuesIds::ACCESS_DENIED, error);
                        requestBaseCtx->RaiseIssue(issue);
                        requestBaseCtx->ReplyWithYdbStatus(Ydb::StatusIds::UNAUTHORIZED);
                        return;
                    }
                }
                if (domain.GetDomainState().GetDiskQuotaExceeded()) {
                    requestBaseCtx->SetDiskQuotaExceeded(true);
                }
            } else {
                Counters->IncDatabaseUnavailableCounter();
                auto issue = MakeIssue(NKikimrIssues::TIssuesIds::YDB_DB_NOT_READY, "database unavailable");
                requestBaseCtx->RaiseIssue(issue);
                requestBaseCtx->ReplyWithYdbStatus(Ydb::StatusIds::UNAVAILABLE);
                return;
            }

            if (requestBaseCtx->IsClientLost()) {
                // Any status here
                YDB_LOG_DEBUG_CTX(*TlsActivationContext, "Client was disconnected before processing request (grpc request proxy)");
                requestBaseCtx->ReplyWithYdbStatus(Ydb::StatusIds::UNAVAILABLE);
                return;
            }

            Register(CreateGrpcRequestCheckActor<TEvent>(SelfId(),
                database->SchemeBoardResult->DescribeSchemeResult,
                database->SecurityObject,
                event.Release(),
                Counters,
                skipCheckConnectRights,
                rootAttributes,
                this));
            return;
        }

        // in case we somehow skipped all auth checks
        const auto issue = MakeIssue(NKikimrIssues::TIssuesIds::GENERIC_TXPROXY_ERROR, "Can't authenticate request");
        requestBaseCtx->RaiseIssue(issue);
        requestBaseCtx->ReplyWithYdbStatus(Ydb::StatusIds::BAD_REQUEST);
        return;
    }

    void ForgetDatabase(const TString& database);
    void SubscribeToDatabase(const TString& database);
    void DoStartUpdate(const TString& database);
    bool DeferAndStartUpdate(const TString& database, TAutoPtr<IEventHandle>& ev, IRequestProxyCtx*);

    ui64 GetChannelBufferSize() const override {
        return ChannelBufferSize.load();
    }

    TActorId RegisterActor(IActor* actor) const override {
        return TActivationContext::AsActorContext().Register(actor);
    }

    virtual void PassAway() override {
        Send(NConsole::MakeConfigsDispatcherID(SelfId().NodeId()),
             new NConsole::TEvConfigsDispatcher::TEvRemoveConfigSubscriptionRequest);
        for (auto& [_, queue] : DeferredEvents) {
            for (TEventReqHolder& req : queue) {
                req.Ctx->ReplyWithYdbStatus(Ydb::StatusIds::UNAVAILABLE);
            }
        }

        for (const auto& [_, actor] : Subscribers) {
            Send(actor, new TEvents::TEvPoisonPill());
        }

        if (DiscoveryCacheActorID) {
            Send(DiscoveryCacheActorID, new TEvents::TEvPoisonPill());
        }

        TBase::PassAway();
    }

    std::unordered_map<TString, TDatabaseInfo> Databases;
    std::unordered_map<TString, std::deque<TEventReqHolder>> DeferredEvents; // Events deferred to handle after getting database info
    std::unordered_map<TString, TActorId> Subscribers;
    THashSet<TSubDomainKey> SubDomainKeys;
    bool AllowYdbRequestsWithoutDatabase = true;
    std::atomic<ui64> ChannelBufferSize;
    TActorId SchemeCache;
    bool DynamicNode = false;
    TString RootDatabase;
    IGRpcProxyCounters::TPtr Counters;
    std::shared_ptr<const NPathAliasing::TPathNormalizer> PathNormalizer;
};

void TGRpcRequestProxyImpl::Bootstrap(const TActorContext& ctx) {
    PathNormalizer = AppData(ctx)->GetPathNormalizer();
    AllowYdbRequestsWithoutDatabase = AppData(ctx)->FeatureFlags.GetAllowYdbRequestsWithoutDatabase();

    // Subscribe for TableService config changes
    ui32 tableServiceConfigKind = (ui32) NKikimrConsole::TConfigItem::TableServiceConfigItem;
    Send(NConsole::MakeConfigsDispatcherID(SelfId().NodeId()),
         new NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionRequest({
             tableServiceConfigKind, NKikimrConsole::TConfigItem::ResourcePathPrefixMappingItem}),
         IEventHandle::FlagTrackDelivery);

    Send(MakeTxProxyID(), new TEvTxUserProxy::TEvGetProxyServicesRequest);

    auto nodeID = SelfId().NodeId();

    if (AppData()->DynamicNameserviceConfig) {
        DynamicNode = nodeID > AppData()->DynamicNameserviceConfig->MaxStaticNodeId;
        YDB_LOG_NOTICE_CTX(ctx, "Grpc request proxy started",
            {"nodeId", nodeID},
            {"nodeType", (DynamicNode ? "dynamic" : "static")});
    }

    Counters = CreateGRpcProxyCounters(AppData()->Counters);
    InitializeGRpcProxyDbCountersRegistry(ctx.ActorSystem());

    RootDatabase = DatabaseFromDomain();
    Y_ABORT_UNLESS(!RootDatabase.empty());
    Databases.try_emplace(RootDatabase);
    DoStartUpdate(RootDatabase);

    if (RootDatabase != AppData()->TenantName && !AppData()->TenantName.empty()) {
        Databases.try_emplace(AppData()->TenantName);
        DoStartUpdate(AppData()->TenantName);
    }

    Become(&TThis::StateFunc);
}

void TGRpcRequestProxyImpl::ReplayEvents(const TString& databaseName, const TActorContext&) {
    auto itDeferredEvents = DeferredEvents.find(databaseName);
    if (itDeferredEvents != DeferredEvents.end()) {
        std::deque<TEventReqHolder>& queue = itDeferredEvents->second;
        std::deque<TEventReqHolder> deferredEvents;
        std::swap(deferredEvents, queue); // we can put back event to DeferredEvents queue in StateFunc KIKIMR-12851
        while (!deferredEvents.empty()) {
            StateFunc(deferredEvents.front().Ev);
            deferredEvents.pop_front();
        }
        if (queue.empty()) {
            DeferredEvents.erase(itDeferredEvents);
        }
    }
}

void TGRpcRequestProxyImpl::HandleConfig(NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionResponse::TPtr&) {
    YDB_LOG_INFO_CTX(*TlsActivationContext, "Subscribed for config changes");
}

void TGRpcRequestProxyImpl::HandleConfig(NConsole::TEvConsole::TEvConfigNotificationRequest::TPtr& ev) {
    auto &event = ev->Get()->Record;
    if (ev->Get()->PathNormalizer.has_value()) {
        PathNormalizer = *ev->Get()->PathNormalizer;
    }

    ChannelBufferSize.store(
        event.GetConfig().GetTableServiceConfig().GetResourceManager().GetChannelBufferSize());
    YDB_LOG_INFO_CTX(*TlsActivationContext, "Updated app config");

    auto responseEv = MakeHolder<NConsole::TEvConsole::TEvConfigNotificationResponse>(event);
    Send(ev->Sender, responseEv.Release(), IEventHandle::FlagTrackDelivery, ev->Cookie);
}

void TGRpcRequestProxyImpl::HandleProxyService(TEvTxUserProxy::TEvGetProxyServicesResponse::TPtr& ev) {
    SchemeCache = ev->Get()->Services.SchemeCache;
    YDB_LOG_DEBUG_CTX(*TlsActivationContext, "Got proxy service configuration");
}

void TGRpcRequestProxyImpl::HandleUndelivery(TEvents::TEvUndelivered::TPtr& ev) {
    switch (ev->Get()->SourceType) {
        case NConsole::TEvConfigsDispatcher::EvSetConfigSubscriptionRequest:
            YDB_LOG_CRIT_CTX(*TlsActivationContext, "Failed to deliver subscription request to config dispatcher");
            break;
        case NConsole::TEvConsole::EvConfigNotificationResponse:
            YDB_LOG_ERROR_CTX(*TlsActivationContext, "Failed to deliver config notification response");
            break;
        default:
            YDB_LOG_ERROR_CTX(*TlsActivationContext, "Undelivered event with unexpected source type",
                {"type", ev->Get()->SourceType});
            break;
    }
}

namespace {

void WarnIgnoredModifyingMethod(const TString& method) {
    static TAdaptiveLock lock;
    static THashSet<TString> warned;
    bool first = false;
    {
        TGuard<TAdaptiveLock> guard(lock);
        first = warned.insert(method).second;
    }
    if (first) {
        YDB_LOG_WARN_CTX(*TlsActivationContext, "UnauthenticatedGrpcMethods entry ignored for modifying method",
            {"method", method});
    }
}

} // namespace

bool IsAnonymousGrpcMethodAllowed(const IRequestProxyCtx& ctx) {
    const TString method = ctx.GetRpcMethodName();
    if (!method) {
        return false;
    }

    const auto& allowed = AppData()->DomainsConfig.GetSecurityConfig().GetUnauthenticatedGrpcMethods();
    bool listed = false;
    for (const auto& name : allowed) {
        if (name == method) {
            listed = true;
            break;
        }
    }
    if (!listed) {
        return false;
    }

    if (ctx.GetAuditMode().IsModifying) {
        WarnIgnoredModifyingMethod(method);
        return false;
    }

    YDB_LOG_DEBUG_CTX(*TlsActivationContext, "Allow grpc method without token",
        {"method", method});
    return true;
}

bool TGRpcRequestProxyImpl::IsAuthStateOK(const IRequestProxyCtx& ctx) {
    const auto& state = ctx.GetAuthState();
    if (state.State == NYdbGrpc::TAuthState::AS_OK) {
        return true;
    }

    const bool authorizationParamsAreSet = ctx.GetYdbToken() || !ctx.FindClientCertPropertyValues().empty();
    if (!authorizationParamsAreSet && IsAnonymousGrpcMethodAllowed(ctx)) {
        return true;
    }

    if (!state.NeedAuth && !authorizationParamsAreSet) {
        return true;
    }

    if (!state.NeedAuth && state.State == NYdbGrpc::TAuthState::AS_FAIL) {
        if (AppData()->EnforceUserTokenCheckRequirement && authorizationParamsAreSet) {
            return false;
        }
        return true;
    }
    return false;
}

template<typename TEvent>
void TGRpcRequestProxyImpl::HandleBootstrapClusterEvent(TAutoPtr<TEventHandle<TEvent>>& event) {
    IRequestProxyCtx* requestProxyCtx = event->Get();
    if (requestProxyCtx->IsClientLost()) {
        // Any status here
        YDB_LOG_DEBUG_CTX(*TlsActivationContext, "Client was disconnected before processing request (grpc request proxy)");
        requestProxyCtx->ReplyWithYdbStatus(Ydb::StatusIds::UNAVAILABLE);
        return;
    }

    TSchemeBoardEvents::TDescribeSchemeResult schemeData;
    TIntrusivePtr<TSecurityObject> securityObject = nullptr; // Do not have security object, cluster is not initialized. Check rights via list administration_allowed_sids or bootstrap_allowed_sids
    static const bool skipCheckConnectRights = true; // Do not check connect rights for bootstrap cluster
    static const TVector<std::pair<TString, TString>> rootAttributes = {}; // Empty rootAttributes
    Register(CreateGrpcRequestCheckActor<TEvent>(SelfId(),
        schemeData,
        securityObject,
        event.Release(),
        Counters,
        skipCheckConnectRights,
        rootAttributes,
        this));
    return;
}

template<typename TEvent>
NRuntimeEvents::EType TGRpcRequestProxyImpl::GetRuntimeEventType(TAutoPtr<TEventHandle<TEvent>>& event) {
    if constexpr (TEvent::EventType == TRpcServices::EvGrpcRuntimeRequest) {
        return event->Get()->GetRuntimeEventType();
    }
    return NRuntimeEvents::EType::COMMON;
}

template<class TEvent>
void TGRpcRequestProxyImpl::MaybeStartTracing(TAutoPtr<TEventHandle<TEvent>>& event) {
    IRequestProxyCtx& ctx = *event->Get();
    auto isTracingDecided = ctx.IsTracingDecided();
    if (!isTracingDecided) {
        return;
    }
    if (std::exchange(*isTracingDecided, true)) {
        return;
    }

    NWilson::TTraceId traceId = NWilson::TTraceId(event->TraceId); // Can be not empty in case of internal subrequests // In this case it is part of the big request
    if (!traceId) {
        TMaybe<TString> traceparentHeader = ctx.GetPeerMetaValues(NYdb::OTEL_TRACE_HEADER);
        traceId = NJaegerTracing::HandleTracing(ctx.GetRequestDiscriminator(), traceparentHeader);
    }

    if (traceId) {
        NWilson::TSpan grpcRequestProxySpan(TWilsonGrpc::RequestProxy, std::move(traceId), "GrpcRequestProxy");
        if (auto database = ctx.GetDatabaseName()) {
            grpcRequestProxySpan.Attribute("database", std::move(*database));
        }
        grpcRequestProxySpan.Attribute("request_type", ctx.GetRequestName());
        ctx.StartTracing(std::move(grpcRequestProxySpan));
    }
}

void TGRpcRequestProxyImpl::HandleSchemeBoard(TSchemeBoardEvents::TEvNotifyUpdate::TPtr& ev, const TActorContext& ctx) {
    TString databaseName = ev->Get()->Path;
    YDB_LOG_DEBUG("SchemeBoardUpdate",
        {"databaseName", databaseName});
    auto itDatabase = Databases.try_emplace(CanonizePath(databaseName));
    TDatabaseInfo& database = itDatabase.first->second;
    database.SchemeBoardResult = ev->Release();
    const NKikimrScheme::TEvDescribeSchemeResult& describeScheme(database.SchemeBoardResult->DescribeSchemeResult);
    database.SecurityObject = new TSecurityObject(describeScheme.GetPathDescription().GetSelf().GetOwner(),
        describeScheme.GetPathDescription().GetSelf().GetEffectiveACL(), false);

    if (databaseName == AppData()->TenantName
        && describeScheme.GetPathDescription().HasDomainDescription()
        && describeScheme.GetPathDescription().GetDomainDescription().HasDomainKey())
    {
        auto& domainKey = describeScheme.GetPathDescription().GetDomainDescription().GetDomainKey();
        SubDomainKeys.insert(TSubDomainKey(domainKey));
    }

    if (describeScheme.GetPathDescription().HasDomainDescription()
        && describeScheme.GetPathDescription().GetDomainDescription().HasSecurityState())
    {
        const auto& securityState = describeScheme.GetPathDescription().GetDomainDescription().GetSecurityState();
        YDB_LOG_DEBUG("Updating SecurityState",
            {"databaseName", databaseName});
        if (securityState.PublicKeysSize() > 0) {
            Send(MakeTicketParserID(), new TEvTicketParser::TEvUpdateLoginSecurityState(securityState));
        } else {
            YDB_LOG_DEBUG("Can't update SecurityState for database - no PublicKeys",
                {"databaseName", databaseName});
        }
    } else {
        if (!describeScheme.GetPathDescription().HasDomainDescription()) {
            YDB_LOG_DEBUG("Can't update SecurityState for database - no DomainDescription",
                {"databaseName", databaseName});
        } else if (!describeScheme.GetPathDescription().GetDomainDescription().HasSecurityState()) {
            YDB_LOG_DEBUG("Can't update SecurityState for database - no SecurityState",
                {"databaseName", databaseName});
        }
    }

    if (database.IsDatabaseReady()) {
        ReplayEvents(databaseName, ctx);
    }
}

void TGRpcRequestProxyImpl::HandleSchemeBoard(TSchemeBoardEvents::TEvNotifyDelete::TPtr& ev) {
    YDB_LOG_WARN("SchemeBoardDelete",
        {"path", ev->Get()->Path},
        {"strong", ev->Get()->Strong});

    if (ev->Get()->Strong) {
        ForgetDatabase(ev->Get()->Path);
    }
}

void TGRpcRequestProxyImpl::ForgetDatabase(const TString& database) {
    auto itSubscriber = Subscribers.find(database);
    if (itSubscriber != Subscribers.end()) {
        Send(itSubscriber->second, new TEvents::TEvPoisonPill());
        Subscribers.erase(itSubscriber);
    }
    auto itDeferredEvents = DeferredEvents.find(database);
    if (itDeferredEvents != DeferredEvents.end()) {
        auto& queue(itDeferredEvents->second);
        while (!queue.empty()) {
            Counters->IncDatabaseUnavailableCounter();
            queue.front().Ctx->ReplyUnauthenticated("Unknown database");
            queue.pop_front();
        }
        DeferredEvents.erase(itDeferredEvents);
    }
    Databases.erase(database);
}

void TGRpcRequestProxyImpl::SubscribeToDatabase(const TString& database) {
    YDB_LOG_DEBUG("Subscribe",
        {"database", database});

    TActorId subscriberId = Register(CreateSchemeBoardSubscriber(SelfId(), database));
    auto itSubscriber = Subscribers.emplace(database, subscriberId);
    if (!itSubscriber.second) {
        Send(itSubscriber.first->second, new TEvents::TEvPoisonPill());
        itSubscriber.first->second = subscriberId;
    }
}

void TGRpcRequestProxyImpl::DoStartUpdate(const TString& database) {
    // we will receive update (or delete) upon sucessfull subscription
    SubscribeToDatabase(database);
}

template<typename TEvent>
void LogRequest(const TEvent& event) {
    auto getDebugString = [&event]()->TString {
        TStringStream ss;
        ss << "Got grpc request# " << event->Get()->GetRequestName();
        ss << ", traceId# " << event->Get()->GetTraceId().GetOrElse("undef");
        ss << ", sdkBuildInfo# " << event->Get()->GetSdkBuildInfo().GetOrElse("undef");
        ss << ", state# " << event->Get()->GetAuthState().State;
        ss << ", database# " << event->Get()->GetDatabaseName().GetOrElse("undef");
        ss << ", peer# " << event->Get()->GetPeerName();
        ss << ", grpcInfo# " << event->Get()->GetGrpcUserAgent().GetOrElse("undef");
        if (event->Get()->GetDeadline() == TInstant::Max()) {
            ss << ", timeout# undef";
        } else {
            ss << ", timeout# " << event->Get()->GetDeadline() - TInstant::Now();
        }
        return ss.Str();
    };

    if constexpr (std::is_same_v<TEvListEndpointsRequest::TPtr, TEvent>) {
        YDB_LOG_INFO_CTX(*TlsActivationContext, getDebugString());
    }
    else {
        YDB_LOG_DEBUG_CTX(*TlsActivationContext, getDebugString());
    }
}

void TGRpcRequestProxyImpl::StateFunc(TAutoPtr<IEventHandle>& ev) {
    bool handled = true;
    // handle internal events
    switch (ev->GetTypeRewrite()) {
        hFunc(TEvTxUserProxy::TEvGetProxyServicesResponse, HandleProxyService);
        hFunc(TEvDiscovery::TEvTriggerRediscovery, HandleRediscovery);
        hFunc(NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionResponse, HandleConfig);
        hFunc(NConsole::TEvConsole::TEvConfigNotificationRequest, HandleConfig);
        hFunc(TEvents::TEvUndelivered, HandleUndelivery);
        cFunc(TEvents::TSystem::Poison, PassAway);
        HFunc(TSchemeBoardEvents::TEvNotifyUpdate, HandleSchemeBoard);
        hFunc(TSchemeBoardEvents::TEvNotifyDelete, HandleSchemeBoard);

        default:
            handled = false;
            break;
    }

    if (handled) {
        return;
    }

    // handle external events
    switch (ev->GetTypeRewrite()) {
        HFunc(TRefreshTokenGenericRequest, PreHandle);
        HFunc(TRefreshTokenStreamWriteSpecificRequest, PreHandle);
        HFunc(TEvListEndpointsRequest, PreHandle);
        HFunc(TEvBiStreamPingRequest, PreHandle);
        HFunc(TEvStreamPQWriteRequest, PreHandle);
        HFunc(TEvStreamPQMigrationReadRequest, PreHandle);
        HFunc(TEvStreamTopicWriteRequest, PreHandle);
        HFunc(TEvStreamTopicReadRequest, PreHandle);
        HFunc(TEvStreamTopicDirectReadRequest, PreHandle);
        HFunc(TEvCoordinationSessionRequest, PreHandle);
        HFunc(TEvProxyRuntimeEvent, PreHandle);
        HFunc(TEvHttpRequestAuthAndCheck, PreHandle);

        default:
            Y_ABORT("Unknown request: %u\n", ev->GetTypeRewrite());
        break;
    }
}

IActor* CreateGRpcRequestProxy(const NKikimrConfig::TAppConfig& appConfig) {
    return new TGRpcRequestProxyImpl(appConfig);
}

} // namespace NGRpcService
} // namespace NKikimr
