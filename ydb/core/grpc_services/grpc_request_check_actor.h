#pragma once
#include "defs.h"
#include "audit_log.h"
#include "audit_dml_operations.h"
#include "service_ratelimiter_events.h"
#include "grpc_request_proxy_handle_methods.h"
#include "local_rate_limiter.h"
#include "operation_helpers.h"
#include "rpc_calls.h"

#include <ydb/library/actors/core/actor_bootstrapped.h>

#include <ydb/core/audit/audit_config/audit_config.h>
#include <ydb/core/base/auth.h>
#include <ydb/core/base/database_kind.h>
#include <ydb/core/base/path.h>
#include <ydb/core/base/feature_flags.h>
#include <ydb/core/base/subdomain.h>
#include <ydb/core/grpc_services/base/http_database_access_verdict.h>
#include <ydb/library/ydb_issue/issue_helpers.h>
#include <ydb/core/grpc_services/counters/proxy_counters.h>
#include <ydb/core/security/secure_request.h>
#include <ydb/core/tx/scheme_board/events.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/library/wilson_ids/wilson.h>
#include <ydb/library/cloud_permissions/cloud_permissions.h>

#include <util/generic/is_in.h>
#include <util/generic/serialized_enum.h>

#include <util/string/split.h>

namespace NKikimr {
namespace NGRpcService {

struct TCloudPermissionsSettings {
    bool UseAccessService = false;
    bool NeedClusterAccessResourceCheck = false;
    TString AccessServiceType;
};

// The outcome of the check of the user's right to connect to the database of the request.
// What of it counts as a denial is up to the caller: the gRPC API lets a request through
// unless the user provably has no right, while the HTTP monitoring is stricter than that.
enum class EConnectRightVerdict {
    // The user is allowed to connect to the database.
    Allowed,
    // There is no SecurityObject of the database to check the connect right against.
    NoSecurityObject,
    // The database has denied the connect right to the user.
    NoConnectRight,
};

// A connect right verdict along with a human readable explanation of it for logging.
struct TConnectRightCheckResult {
    EConnectRightVerdict Verdict = EConnectRightVerdict::Allowed;
    TStringBuf Reason;
};

template<typename TCtx>
bool TGRpcRequestProxyHandleMethods::ValidateAndReplyOnError(TCtx* ctx) {
    IRequestProxyCtx* requestProxyCtx = ctx;
    TString validationError;
    if (!requestProxyCtx->Validate(validationError)) {
        const auto issue = MakeIssue(NKikimrIssues::TIssuesIds::YDB_API_VALIDATION_ERROR, validationError);
        requestProxyCtx->RaiseIssue(issue);
        requestProxyCtx->ReplyWithYdbStatus(Ydb::StatusIds::BAD_REQUEST);
        return false;
    } else {
        return true;
    }
}

inline TVector<TEvTicketParser::TEvAuthorizeTicket::TEntry> GetEntriesForAuthAndCheckRequest(TEvHttpRequestAuthAndCheck::TPtr& ev, const TCloudPermissionsSettings& settings) {
    const bool isBearerToken = ev->Get()->YdbToken && ev->Get()->YdbToken->StartsWith("Bearer");
    if (!isBearerToken || !settings.UseAccessService || !settings.NeedClusterAccessResourceCheck) {
        return {};
    }

    if (settings.AccessServiceType == "Yandex_v2") {
        static const TVector<NKikimr::TEvTicketParser::TEvAuthorizeTicket::TEntry> entries = {
            {NKikimr::TEvTicketParser::TEvAuthorizeTicket::ToPermissions({"ydb.developerApi.get", "ydb.developerApi.update"}), {{"gizmo_id", "gizmo"}}}
        };
        return entries;
    } else {
        return {};
    }
}

inline TVector<TEvTicketParser::TEvAuthorizeTicket::TEntry> GetEntriesForClusterAccessCheck(const TVector<std::pair<TString, TString>>& rootAttributes, const TCloudPermissionsSettings& settings) {
    if (!settings.UseAccessService || !settings.NeedClusterAccessResourceCheck) {
        return {};
    }

    static const auto permissions = NKikimr::TEvTicketParser::TEvAuthorizeTicket::ToPermissions({
        "ydb.clusters.get", "ydb.clusters.monitor", "ydb.clusters.manage"
    });
    static const std::vector<TString> allowedAttributes = {"folder_id"};
    TVector<std::pair<TString, TString>> attributes;
    for (const auto& attr : rootAttributes) {
        if (std::find(allowedAttributes.begin(), allowedAttributes.end(), attr.first) != allowedAttributes.end()) {
            attributes.emplace_back(attr);
        }
    }
    if (attributes.empty()) {
        return {};
    }
    return {
        {permissions, {attributes}}
    };
}

template <typename TEvent>
class TGrpcRequestCheckActor
    : public TGRpcRequestProxyHandleMethods
    , public TActorBootstrappedSecureRequest<TGrpcRequestCheckActor<TEvent>>
    , public ICheckerIface
    , public IFacilityProvider
{
    using TSelf = TGrpcRequestCheckActor<TEvent>;
    using TBase = TActorBootstrappedSecureRequest<TGrpcRequestCheckActor>;

    static constexpr bool IsHttpRequest = std::is_same_v<TEvent, TEvHttpRequestAuthAndCheck>;
    static constexpr bool IsGrpcRequest = !IsHttpRequest;

    // Temporary: methods that may omit credentials when EnableAnonymousDiscovery is on.
    // A presented token or client certificate is still checked.
    static bool IsAnonymousDiscoveryMethod(TStringBuf method) {
        static constexpr TStringBuf methods[] = {
            "NKikimrClient.TGRpcServer/ChooseProxy",
            "Ydb.Discovery.V1.DiscoveryService/ListEndpoints",
        };
        return IsIn(methods, method);
    }

public:
    void OnAccessDenied(const TEvTicketParser::TError& error, const TActorContext& ctx) {
        YDB_LOG_INFO_CTX_COMP(ctx, NKikimrServices::GRPC_SERVER, error.ToString());
        if (error.Retryable) {
            GrpcRequestBaseCtx_->UpdateAuthState(NYdbGrpc::TAuthState::AS_UNAVAILABLE);
        } else {
            GrpcRequestBaseCtx_->UpdateAuthState(NYdbGrpc::TAuthState::AS_FAIL);
        }
        GrpcRequestBaseCtx_->RaiseIssue(NYql::TIssue{error.Message});
        ReplyBackAndDie();
    }

    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::GRPC_REQ_AUTH;
    }

    static const TVector<TString>& GetPermissions() {
        return NCloudPermissions::TCloudPermissions<NCloudPermissions::EType::DEFAULT>::Get();
    }

    void InitializeAttributesFromSchema(const TSchemeBoardEvents::TDescribeSchemeResult& schemeData, const TVector<std::pair<TString, TString>>& rootAttributes) {
        CheckedDatabaseName_ = CanonizePath(schemeData.GetPath());

        const auto& domainDescription = schemeData.GetPathDescription().GetDomainDescription();
        const auto domainKey = TPathId::FromDomainKey(domainDescription.GetDomainKey());
        const auto resourceDomainKey = TPathId::FromDomainKey(domainDescription.GetResourcesDomainKey());
        if (resourceDomainKey != domainKey) {
            ResourceDomainKey = resourceDomainKey;
        }

        if (!GrpcRequestBaseCtx_->TryCustomAttributeProcess(schemeData, this)) {
            ProcessCommonAttributes(schemeData, rootAttributes);
        }
    }

    void ProcessCommonAttributes(const TSchemeBoardEvents::TDescribeSchemeResult& schemeData, const TVector<std::pair<TString, TString>>& rootAttributes) {
        TVector<TEvTicketParser::TEvAuthorizeTicket::TEntry> entries;
        // cloud_id is not checked. Access Service has information about cloud in which the folder is located
        // In order to check cloud_id need change config in Access Service. Request to IAM service
        static std::vector<TString> allowedAttributes = {"folder_id", "service_account_id", "database_id"};
        TVector<std::pair<TString, TString>> attributes;
        attributes.reserve(schemeData.GetPathDescription().UserAttributesSize());
        for (const auto& attr : schemeData.GetPathDescription().GetUserAttributes()) {
            if (std::find(allowedAttributes.begin(), allowedAttributes.end(), attr.GetKey()) != allowedAttributes.end()) {
                attributes.emplace_back(attr.GetKey(), attr.GetValue());
            }
        }
        if (!attributes.empty()) {
            entries.emplace_back(GetPermissions(), attributes);
        }

        if constexpr (IsHttpRequest) {
            TVector<TEvTicketParser::TEvAuthorizeTicket::TEntry> authCheckRequestEntries = GetEntriesForAuthAndCheckRequest(Request_, CloudPermissionsSettings);
            entries.insert(entries.end(), authCheckRequestEntries.begin(), authCheckRequestEntries.end());
        }

        TVector<TEvTicketParser::TEvAuthorizeTicket::TEntry> clusterAccessCheckEntries = GetEntriesForClusterAccessCheck(rootAttributes, CloudPermissionsSettings);
        entries.insert(entries.end(), clusterAccessCheckEntries.begin(), clusterAccessCheckEntries.end());

        if (!entries.empty()) {
            SetEntries(entries);
        }
    }

    void SetEntries(const TVector<TEvTicketParser::TEvAuthorizeTicket::TEntry>& entries) override {
        TBase::SetEntries(entries);
    }

    void InitializeAttributes(const TSchemeBoardEvents::TDescribeSchemeResult& schemeData, const TVector<std::pair<TString, TString>>& rootAttributes);

    void Initialize(const TSchemeBoardEvents::TDescribeSchemeResult& schemeData, const TVector<std::pair<TString, TString>>& rootAttributes) {
        TString peerName = GrpcRequestBaseCtx_->GetPeerName();
        TBase::SetPeerName(peerName);
        const TMaybe<TString> traceId = GrpcRequestBaseCtx_->GetTraceId();
        TBase::SetRequestId(traceId.GetOrElse(""));
        InitializeAttributes(schemeData, rootAttributes);
        TBase::SetDatabase(CheckedDatabaseName_);
        InitializeAuditSettings(schemeData);
    }

    TGrpcRequestCheckActor(const TActorId& owner,
        const TSchemeBoardEvents::TDescribeSchemeResult& schemeData,
        TIntrusivePtr<TSecurityObject> securityObject,
        TAutoPtr<TEventHandle<TEvent>> request,
        IGRpcProxyCounters::TPtr counters,
        bool skipCheckConnectRights,
        const IFacilityProvider* facilityProvider,
        const TVector<std::pair<TString, TString>>& rootAttributes)
        : TGrpcRequestCheckActor(owner, schemeData, securityObject, request, counters, skipCheckConnectRights, facilityProvider, rootAttributes, {
            .UseAccessService = AppData()->AuthConfig.GetUseAccessService(),
            .NeedClusterAccessResourceCheck = AppData()->DomainsConfig.GetSecurityConfig().DatabaseAllowedSIDsSize() > 0 ||
                AppData()->DomainsConfig.GetSecurityConfig().ViewerAllowedSIDsSize() > 0 ||
                AppData()->DomainsConfig.GetSecurityConfig().MonitoringAllowedSIDsSize() > 0 ||
                AppData()->DomainsConfig.GetSecurityConfig().AdministrationAllowedSIDsSize() > 0,
            .AccessServiceType = AppData()->AuthConfig.GetAccessServiceType()
        })
        {}

    TGrpcRequestCheckActor(
        const TActorId& owner,
        const TSchemeBoardEvents::TDescribeSchemeResult& schemeData,
        TIntrusivePtr<TSecurityObject> securityObject,
        TAutoPtr<TEventHandle<TEvent>> request,
        IGRpcProxyCounters::TPtr counters,
        bool skipCheckConnectRights,
        const IFacilityProvider* facilityProvider,
        const TVector<std::pair<TString, TString>>& rootAttributes,
        const TCloudPermissionsSettings& cloudPermissionsSettings)
        : Owner_(owner)
        , Request_(std::move(request))
        , Counters_(counters)
        , SecurityObject_(std::move(securityObject))
        , GrpcRequestBaseCtx_(Request_->Get())
        , SkipCheckConnectRights_(skipCheckConnectRights)
        , FacilityProvider_(facilityProvider)
        , CloudPermissionsSettings(cloudPermissionsSettings)
    {
        if constexpr (IsHttpRequest) {
            RequestSchemeData_ = schemeData;
        }
        TMaybe<TString> authToken = GrpcRequestBaseCtx_->GetYdbToken();
        if (authToken) {
            TBase::SetSecurityToken(authToken.GetRef());
        } else {
            if (TlsActivationContext) {
                YDB_LOG_DEBUG_COMP(NKikimrServices::GRPC_PROXY, "Ydb token was not provided. Try to auth by certificate");
            }
            const auto& clientCertificates = GrpcRequestBaseCtx_->FindClientCertPropertyValues();
            if (!clientCertificates.empty()) {
                TBase::SetSecurityToken(TString(clientCertificates.front()));
            }
        }
        Initialize(schemeData, rootAttributes);
    }

    // Feature flags are read from AppData, which requires an actor activation.
    // The secure-request bootstrap calls this before checking the token.
    void PrepareAuthentication() {
        if (!AppData()->FeatureFlags.GetEnableAnonymousDiscovery()) {
            return;
        }

        // An empty auth header still leaves SecurityToken empty and hides a client
        // certificate. Do not treat that request as anonymous.
        const bool hasCertificate = !GrpcRequestBaseCtx_->FindClientCertPropertyValues().empty();
        if (!TBase::GetSecurityToken().empty() || hasCertificate) {
            return;
        }

        const TString method = GrpcRequestBaseCtx_->GetRpcMethodName();
        if (!IsAnonymousDiscoveryMethod(method)) {
            return;
        }

        YDB_LOG_DEBUG_COMP(NKikimrServices::GRPC_PROXY, "Allow grpc method without token",
            {"method", method});
        TBase::SetAllowMissingToken();
    }

    void Bootstrap(const TActorContext& ctx) {
        Span_ = NWilson::TSpan(
            TWilsonGrpc::RequestCheckActor,
            GrpcRequestBaseCtx_->GetWilsonTraceId(),
            "RequestCheckActor",
            NWilson::EFlags::NONE,
            ctx.ActorSystem());

        TBase::UnsafeBecome(&TSelf::DbAccessStateFunc);

        if (AppData()->FeatureFlags.GetEnableDbCounters()) {
            Counters_ = WrapGRpcProxyDbCounters(Counters_);
        }

        GrpcRequestBaseCtx_->SetCounters(Counters_);

        if constexpr (IsHttpRequest) {
            if (IsStrictDatabaseOnlyToken(AppData(), TBase::GetSerializedToken())) {
                HttpDatabaseAccessVerdict_ = EvaluateHttpDatabaseAccessVerdict();
                if (HttpDatabaseAccessVerdict_ != EHttpDatabaseAccessVerdict::Ok) {
                    const bool enforceDatabaseAccess =
                        AppData()->FeatureFlags.GetEnableDatabaseAccessCheckForHttpMonitoring();
                    LOG_INFO_S(TlsActivationContext->AsActorContext(), NKikimrServices::GRPC_PROXY_NO_CONNECT_ACCESS,
                        (enforceDatabaseAccess
                            ? "HTTP monitoring database access denied"
                            : "HTTP monitoring database access would deny")
                        << ", database: " << CheckedDatabaseName_
                        << ", verdict: " << ToString(HttpDatabaseAccessVerdict_)
                        << ", user: " << TBase::GetUserSID()
                        << ", from ip: " << GrpcRequestBaseCtx_->GetPeerName());
                    if (enforceDatabaseAccess) {
                        AuditLogConnectDbAccessDenied(
                            GrpcRequestBaseCtx_,
                            CheckedDatabaseName_,
                            TBase::GetUserSID(),
                            TBase::GetSanitizedToken(),
                            TStringBuilder() << "HTTP monitoring database access denied: " << ToString(HttpDatabaseAccessVerdict_));
                        // Actual HTTP denials never reach LogAuthorizedHttpRequest – count them here
                        Counters_->IncDatabaseHttpAccessDenyCounter();
                        Request_->Get()->DatabaseAccessVerdict = HttpDatabaseAccessVerdict_;
                        ReplyUnauthorizedAndDie(MakeIssue(NKikimrIssues::TIssuesIds::ACCESS_DENIED, "Access denied"));
                        return;
                    }
                }
            }
        }

        if (!CheckedDatabaseName_.empty()) {
            GrpcRequestBaseCtx_->UseDatabase(CheckedDatabaseName_);
            Counters_->UseDatabase(CheckedDatabaseName_);
        }

        {
            auto [error, issue] = CheckConnectRight();
            if (error) {
                AuditLogConnectDbAccessDenied(
                    GrpcRequestBaseCtx_,
                    CheckedDatabaseName_,
                    TBase::GetUserSID(),
                    TBase::GetSanitizedToken(),
                    issue->GetMessage());
                ReplyUnauthorizedAndDie(*issue);
                return;
            }
        }

        if (AppData(ctx)->FeatureFlags.GetEnableGrpcAudit()) {
            // log info about input connection (remote address, basically)
            AuditLogConn(GrpcRequestBaseCtx_, CheckedDatabaseName_, TBase::GetUserSID(), TBase::GetSanitizedToken());
        }

        if (ResourceDomainKey) {
            ResolveResourceDatabase();
        } else {
            ProcessRlconfig(ctx);
        }
    }

    void SetTokenAndDie() {
        if (GrpcRequestBaseCtx_->IsClientLost()) {
            YDB_LOG_DEBUG_CTX_COMP(*TlsActivationContext, NKikimrServices::GRPC_SERVER, "Client was disconnected before processing request (check actor)");
            const NYql::TIssues issues;
            ReplyUnavailableAndDie(issues);
        } else {
            GrpcRequestBaseCtx_->UpdateAuthState(NYdbGrpc::TAuthState::AS_OK);
            GrpcRequestBaseCtx_->SetInternalToken(TBase::GetParsedToken());
            Continue();
        }
    }

    STATEFN(DbAccessStateFunc) {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, Handle);
            hFunc(TEvents::TEvPoisonPill, HandlePoison);
        }
    }

    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev, const TActorContext& ctx) {
        auto* navigate = ev->Get()->Request.Get();

        Y_ABORT_UNLESS(navigate->ResultSet.size() == 1);
        const auto& entry = navigate->ResultSet.front();

        YDB_LOG_DEBUG_COMP(NKikimrServices::GRPC_SERVER, "Handle",
            {"ev", ev->Get()->ToString()},
            {"entry", entry});

        switch (entry.Status) {
        case NSchemeCache::TSchemeCacheNavigate::EStatus::Ok:
            break;
        case NSchemeCache::TSchemeCacheNavigate::EStatus::LookupError:
        case NSchemeCache::TSchemeCacheNavigate::EStatus::RedirectLookupError: {
            const auto issue = MakeIssue(NKikimrIssues::TIssuesIds::GENERIC_RESOLVE_ERROR, "Unknown resource database");
            return ReplyUnavailableAndDie(issue);
        }
        case NSchemeCache::TSchemeCacheNavigate::EStatus::AccessDenied:
            // ResolveResourceDatabase sends no user token, so AccessDenied is unexpected.
            // Treat it like other permanent resolution errors, not as a reason to retry.
            [[fallthrough]];
        default:
            YDB_LOG_WARN_COMP(NKikimrServices::GRPC_SERVER, "Unexpected status",
                {"entry", entry});
            return ReplyUnauthenticatedAndDie();
        }

        ResourceDatabaseName = CanonizePath(entry.Path);
        ProcessRlconfig(ctx);
    }

    void HandlePoison(TEvents::TEvPoisonPill::TPtr&) {
        GrpcRequestBaseCtx_->FinishSpan();
        PassAway();
    }

    ui64 GetChannelBufferSize() const override {
        return FacilityProvider_->GetChannelBufferSize();
    }

    TActorId RegisterActor(IActor* actor) const override {
        // CheckActor will die after creation rpc_ actor
        // so we can use same mailbox
        return this->RegisterWithSameMailbox(actor);
    }

    void PassAway() override {
        Span_.EndOk();
        TBase::PassAway();
    }

private:
    void ResolveResourceDatabase() {
        auto navigate = MakeHolder<NSchemeCache::TSchemeCacheNavigate>();
        navigate->DatabaseName = AppData()->DomainsInfo->GetDomain()->Name;

        auto& entry = navigate->ResultSet.emplace_back();
        entry.RequestType = NSchemeCache::TSchemeCacheNavigate::TEntry::ERequestType::ByTableId;
        entry.TableId = *ResourceDomainKey;
        entry.Operation = NSchemeCache::TSchemeCacheNavigate::OpPath;
        entry.RedirectRequired = false;

        TBase::Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(navigate));
    }

    void ProcessRlconfig(const TActorContext& ctx) {
        // Simple rps limitation
        static NRpcService::TRlConfig rpsRlConfig(
            "serverless_rt_coordination_node_path",
            "serverless_rt_base_resource_rps",
                {
                    NRpcService::TRlConfig::TOnReqAction {
                        1
                    }
                }
            );

        // Limitation RU for unary calls in time of response
        static NRpcService::TRlConfig ruRlConfig(
            "serverless_rt_coordination_node_path",
            "serverless_rt_base_resource_ru",
                {
                    NRpcService::TRlConfig::TOnReqAction {
                        1
                    },
                    NRpcService::TRlConfig::TOnRespAction {
                    }
                }
            );

        // Limitation ru for calls with internall rl support (read table)
        static NRpcService::TRlConfig ruRlProgressConfig(
            "serverless_rt_coordination_node_path",
            "serverless_rt_base_resource_ru",
                {
                    NRpcService::TRlConfig::TOnReqAction {
                        1
                    }
                }
            );

        // Just set RlPath
        static NRpcService::TRlConfig ruRlManualConfig(
            "serverless_rt_coordination_node_path",
            "serverless_rt_base_resource_ru",
                {
                    // no actions
                }
            );

        // Category: Topic
        static NRpcService::TRlConfig ruRlTopicConfig(
            "serverless_rt_coordination_node_path",
            "serverless_rt_topic_resource_ru",
                {
                    // no actions
                }
            );

        auto rlMode = Request_->Get()->GetRlMode();
        switch (rlMode) {
            case TRateLimiterMode::Rps:
                RlConfig = &rpsRlConfig;
                break;
            case TRateLimiterMode::Ru:
                RlConfig = &ruRlConfig;
                break;
            case TRateLimiterMode::RuOnProgress:
                RlConfig = &ruRlProgressConfig;
                break;
            case TRateLimiterMode::RuManual:
                RlConfig = &ruRlManualConfig;
                break;
            case TRateLimiterMode::RuTopic:
                RlConfig = &ruRlTopicConfig;
                break;
            case TRateLimiterMode::Off:
                break;
        }

        if (!RlConfig) {
            // No rate limit config for this request
            return SetTokenAndDie();
        } else {
            THashMap<TString, TString> attributes;
            for (const auto& [attrName, attrValue] : Attributes_) {
                attributes[attrName] = attrValue;
            }
            return ProcessRateLimit(attributes, ctx);
        }
    }

    static NYql::TIssues GetRlIssues(const Ydb::RateLimiter::AcquireResourceResponse& resp) {
        NYql::TIssues opIssues;
        NYql::IssuesFromMessage(resp.operation().issues(), opIssues);
        return opIssues;
    }

    void ProcessOnRequest(const TString& rlDatabase, Ydb::RateLimiter::AcquireResourceRequest&& req, const TActorContext& ctx) {
        auto time = TInstant::Now();
        auto cb = [this, time](Ydb::RateLimiter::AcquireResourceResponse resp) {
            TDuration delay = TInstant::Now() - time;
            switch (resp.operation().status()) {
                case Ydb::StatusIds::SUCCESS:
                    Counters_->ReportThrottleDelay(delay);
                    YDB_LOG_DEBUG_COMP(NKikimrServices::GRPC_SERVER, "Request delayed by ratelimiter",
                        {"delay", delay});
                    SetTokenAndDie();
                    break;
                case Ydb::StatusIds::TIMEOUT:
                case Ydb::StatusIds::CANCELLED:
                    Counters_->IncDatabaseRateLimitedCounter();
                    YDB_LOG_INFO_CTX_COMP(*TlsActivationContext, NKikimrServices::GRPC_SERVER, "Throughput limit exceeded");
                    ReplyOverloadedAndDie(MakeIssue(NKikimrIssues::TIssuesIds::YDB_RESOURCE_USAGE_LIMITED, "Throughput limit exceeded"));
                    break;
                default:
                    {
                        auto issues = GetRlIssues(resp);
                        const TString error = Sprintf("RateLimiter status: %d database: %s, issues: %s",
                                              resp.operation().status(),
                                              CheckedDatabaseName_.c_str(),
                                              issues.ToString().c_str());
                        YDB_LOG_ERROR_CTX_COMP(*TlsActivationContext, NKikimrServices::GRPC_SERVER, "RateLimiter error",
                            {"error", error});

                        ReplyUnavailableAndDie(issues); // same as cloud-go serverless proxy
                    }
                    break;
            }
        };

        req.mutable_operation_params()->mutable_operation_timeout()->set_seconds(10);
        req.mutable_operation_params()->mutable_cancel_after()->set_nanos(200000000); // same as cloud-go serverless proxy

        NKikimr::NRpcService::RateLimiterAcquireUseSameMailbox(
            std::move(req),
            rlDatabase,
            TBase::GetSerializedToken(),
            std::move(cb),
            ctx);
    }

    TRespHook CreateRlRespHook(const TString& rlDatabase, Ydb::RateLimiter::AcquireResourceRequest&& req) {
        const TString databasename = rlDatabase;
        auto token = TBase::GetSerializedToken();
        auto counters = Counters_;
        return [req{std::move(req)}, databasename, token, counters](TRespHookCtx::TPtr ctx) mutable {

            YDB_LOG_DEBUG_CTX_COMP(*TlsActivationContext, NKikimrServices::GRPC_SERVER, "Response hook called to report RU usage",
                {"database", databasename},
                {"request", ctx->GetRequestName()},
                {"consumed", ctx->GetConsumedRu()});

            counters->AddConsumedRequestUnits(ctx->GetConsumedRu());

            if (ctx->GetConsumedRu() >= 1) {
                // We already count '1' on start request
                req.set_used(ctx->GetConsumedRu() - 1);

                // No need to handle result of rate limiter response on the response hook
                // just report ru usage
                auto noop = [](Ydb::RateLimiter::AcquireResourceResponse) {};
                NKikimr::NRpcService::RateLimiterAcquireUseSameMailbox(
                    std::move(req),
                    databasename,
                    token,
                    std::move(noop),
                    TActivationContext::AsActorContext());
            }

            ctx->Pass();
        };
    }

    void ProcessRateLimit(const THashMap<TString, TString>& attributes, const TActorContext& ctx) {
        // Match rate limit config and database attributes
        const auto& rlDatabase = ResourceDomainKey ? ResourceDatabaseName : CheckedDatabaseName_;
        auto rlPath = NRpcService::MakeRlPath(rlDatabase, *RlConfig, attributes);
        if (!rlPath) {
            return SetTokenAndDie();
        } else {
            auto actions = NRpcService::MakeRequests(*RlConfig, rlPath.GetRef());
            GrpcRequestBaseCtx_->SetRlPath(std::move(rlPath));

            Ydb::RateLimiter::AcquireResourceRequest req;
            bool hasOnReqAction = false;
            for (auto& action : actions) {
                switch (action.first) {
                case NRpcService::Actions::OnReq:
                    req = std::move(action.second);
                    hasOnReqAction = true;
                    break;
                case NRpcService::Actions::OnResp:
                    GrpcRequestBaseCtx_->SetRespHook(CreateRlRespHook(rlDatabase, std::move(action.second)));
                    break;
                }
            }

            if (hasOnReqAction) {
                return ProcessOnRequest(rlDatabase, std::move(req), ctx);
            } else {
                return SetTokenAndDie();
            }
        }
    }

private:
    void InitializeAuditSettings(const TSchemeBoardEvents::TDescribeSchemeResult& schemeData) {
        const auto& auditSettings = schemeData.GetPathDescription().GetDomainDescription().GetAuditSettings();
        DmlAuditEnabled_ = auditSettings.GetEnableDmlAudit();
        DmlAuditExpectedSubjects_.insert(auditSettings.GetExpectedSubjects().begin(), auditSettings.GetExpectedSubjects().end());
    }

    bool IsAuditEnabledFor(const TString& userSID) const {
        return DmlAuditEnabled_ && !DmlAuditExpectedSubjects_.contains(userSID);
    }

    void AuditRequest(IRequestProxyCtx* requestBaseCtx, const TString& databaseName) const {
        const TString userSID = TBase::GetUserSID();
        // DmlAudit, specially enabled through Scheme Shard
        bool auditEnabledCompleted = requestBaseCtx->IsDmlAuditable() && IsAuditEnabledFor(userSID);
        bool auditEnabledReceived = false;

        TAuditMode auditMode = requestBaseCtx->GetAuditMode();
        if (auditMode.IsModifying && !requestBaseCtx->IsInternalCall()) {
            TIntrusiveConstPtr<NACLib::TUserToken> token = TBase::GetParsedToken();
            const NACLibProto::ESubjectType subjectType = token ? token->GetSubjectType() : NACLibProto::SUBJECT_TYPE_ANONYMOUS;
            auditEnabledCompleted |= AppData()->AuditConfig.EnableLogging(auditMode.LogClass, NKikimrConfig::TAuditConfig::TLogClassConfig::Completed, subjectType);
            auditEnabledReceived |= AppData()->AuditConfig.EnableLogging(auditMode.LogClass, NKikimrConfig::TAuditConfig::TLogClassConfig::Received, subjectType);
        }

        if (auditEnabledReceived || auditEnabledCompleted) {
            if constexpr (IsGrpcRequest) {
                if (TString grpcMethod = requestBaseCtx->GetRpcMethodName()) {
                    requestBaseCtx->AddAuditLogPart("grpc_method", requestBaseCtx->GetRpcMethodName());
                }
            }
            const TString sanitizedToken = TBase::GetSanitizedToken();
            AuditContextStart(requestBaseCtx, databaseName, userSID, sanitizedToken, Attributes_);
            if (auditEnabledReceived) {
                AuditLog(auditMode.LogClass, std::nullopt, requestBaseCtx->GetAuditLogParts());
            }

            if (auditEnabledCompleted) {
                requestBaseCtx->SetAuditLogHook([requestBaseCtx, logClass = auditMode.LogClass](ui32 status, const TAuditLogParts& parts) {
                    AuditContextEnd(requestBaseCtx);
                    AuditLog(logClass, status, parts);
                });
            }
        }
    }

private:
    void ReplyUnauthorizedAndDie(const NYql::TIssue& issue) {
        GrpcRequestBaseCtx_->RaiseIssue(issue);
        GrpcRequestBaseCtx_->ReplyWithYdbStatus(Ydb::StatusIds::UNAUTHORIZED);
        PassAway();
    }

    void ReplyUnavailableAndDie(const NYql::TIssue& issue) {
        GrpcRequestBaseCtx_->RaiseIssue(issue);
        GrpcRequestBaseCtx_->ReplyWithYdbStatus(Ydb::StatusIds::UNAVAILABLE);
        PassAway();
    }

    void ReplyUnavailableAndDie(const NYql::TIssues& issue) {
        GrpcRequestBaseCtx_->RaiseIssues(issue);
        GrpcRequestBaseCtx_->ReplyWithYdbStatus(Ydb::StatusIds::UNAVAILABLE);
        PassAway();
    }

    void ReplyUnauthenticatedAndDie() {
        GrpcRequestBaseCtx_->ReplyUnauthenticated("Unknown resource database");
        PassAway();
    }

    void ReplyOverloadedAndDie(const NYql::TIssue& issue) {
        GrpcRequestBaseCtx_->RaiseIssue(issue);
        GrpcRequestBaseCtx_->ReplyWithYdbStatus(Ydb::StatusIds::OVERLOADED);
        PassAway();
    }

    void Continue() {
        if (!ValidateAndReplyOnError(GrpcRequestBaseCtx_)) {
            PassAway();
            return;
        }
        HandleAndDie(Request_);
    }

    void HandleAndDie(TAutoPtr<TEventHandle<TEvProxyRuntimeEvent>>& event) {
        // Request audit happen after successful authentication
        // and authorization check against the database
        AuditRequest(GrpcRequestBaseCtx_, CheckedDatabaseName_);

        event->Release().Release()->Pass(*this);
        PassAway();
    }

    void HandleAndDie(TAutoPtr<TEventHandle<TEvListEndpointsRequest>>&) {
        ReplyBackAndDie();
    }

    template <ui32 TRpcId>
    void HandleAndDie(TAutoPtr<TEventHandle<TRefreshTokenImpl<TRpcId>>>&) {
        ReplyBackAndDie();
    }

    void HandleAndDie(TEvHttpRequestAuthAndCheck::TPtr& ev) {
        // Request audit happen after successful authentication
        // and authorization check against the database
        // TODO: refactor: http monitoring authentication/authorization scheme must pass the same
        // way as for grpc API
        AuditRequest(GrpcRequestBaseCtx_, CheckedDatabaseName_);

        ev->Get()->UseDatabase(CheckedDatabaseName_);
        ev->Get()->DatabaseAccessVerdict = HttpDatabaseAccessVerdict_;
        ev->Get()->ReplyWithYdbStatus(Ydb::StatusIds::SUCCESS);
        PassAway();
    }

    template <typename T>
    void HandleAndDie(T& event) {
        // Request audit happen after successful authentication
        // and authorization check against the database
        AuditRequest(GrpcRequestBaseCtx_, CheckedDatabaseName_);

        TGRpcRequestProxyHandleMethods::Handle(event, TlsActivationContext->AsActorContext());
        PassAway();
    }

    void ReplyBackAndDie() {
        TlsActivationContext->Send(Request_->Forward(Owner_));
        PassAway();
    }

    // Checks whether the user is allowed to connect to the database of the request.
    TConnectRightCheckResult CheckConnectRightOfUser() const {
        // An empty token at this point means that anonymous access is allowed by the system configuration,
        // as the EnforceUserTokenRequirement and EnforceUserTokenCheckRequirement flags have already been
        // validated earlier in the request processing pipeline.
        const auto& parsedToken = TBase::GetParsedToken();
        if (!parsedToken) {
            return {EConnectRightVerdict::Allowed, "anonymous requests allowed"};
        }

        if (!SecurityObject_) {
            return {EConnectRightVerdict::NoSecurityObject, "no SecurityObject_"};
        }

        // admins can connect to databases without having connect rights:
        // - cluster admin -- to any database
        // - database admin -- to their database
        const auto& databaseOwner = SecurityObject_->GetOwnerSID();
        const bool isAdmin = TBase::IsUserAdmin() || IsDatabaseAdministrator(parsedToken.Get(), databaseOwner);
        if (isAdmin) {
            return {EConnectRightVerdict::Allowed, "user is an admin"};
        }

        // The user-level connect right cannot limit node registration: registration is a
        // cluster-wide system action (via the discovery service), not a per-database/tenant
        // one. Requiring here the root database as a cluster alias would add no value and
        // introduce technical issues.
        if (IsTokenAllowed(parsedToken.Get(), AppData()->RegisterDynamicNodeAllowedSIDs)) {
            return {EConnectRightVerdict::Allowed, "user is a special subject for node registration"};
        }

        if (!SecurityObject_->CheckAccess(NACLib::ConnectDatabase, *parsedToken)) {
            return {EConnectRightVerdict::NoConnectRight, "user has no connect right"};
        }

        return {EConnectRightVerdict::Allowed, "user has connect right"};
    }

    std::pair<bool, std::optional<NYql::TIssue>> CheckConnectRight() {
        if (!AppData()->FeatureFlags.GetCheckDatabaseAccessPermission()) {
            return {false, std::nullopt};
        }

        if (SkipCheckConnectRights_) {
            YDB_LOG_DEBUG_COMP(
                NKikimrServices::GRPC_PROXY_NO_CONNECT_ACCESS,
                TStringBuilder()
                    << "Skip check permission connect db, AllowYdbRequestsWithoutDatabase is off, "
                    << "there is no db provided from user: " << CheckedDatabaseName_,
                {"database", CheckedDatabaseName_},
                {"user", TBase::GetUserSID()},
                {"ip", GrpcRequestBaseCtx_->GetPeerName()});
            return {false, std::nullopt};
        }

        // The gRPC API denies a request only when the database has explicitly denied the connect right
        // to the user: with no SecurityObject there is nothing to check the right against, so such
        // a request is let through.
        const auto connectRight = CheckConnectRightOfUser();
        if (connectRight.Verdict != EConnectRightVerdict::NoConnectRight) {
            YDB_LOG_DEBUG_COMP(
                NKikimrServices::GRPC_PROXY_NO_CONNECT_ACCESS,
                TStringBuilder() << "Skip check permission connect db, " << connectRight.Reason,
                {"database", CheckedDatabaseName_},
                {"user", TBase::GetUserSID()},
                {"ip", GrpcRequestBaseCtx_->GetPeerName()});
            return {false, std::nullopt};
        }

        Counters_->IncDatabaseAccessDenyCounter();

        const TString error = "No permission to connect to the database";
        YDB_LOG_INFO_COMP(NKikimrServices::GRPC_SERVER, error,
            {"checkedDatabaseName", CheckedDatabaseName_},
            {"user", TBase::GetUserSID()},
            {"ip", GrpcRequestBaseCtx_->GetPeerName()});

        return {true, MakeIssue(NKikimrIssues::TIssuesIds::ACCESS_DENIED, error)};;
    }

    EHttpDatabaseAccessVerdict EvaluateHttpDatabaseAccessVerdict() const {
        Y_DEBUG_ABORT_UNLESS(RequestSchemeData_.Defined());
        const auto rawDatabaseName = GrpcRequestBaseCtx_->GetDatabaseName();
        if (!rawDatabaseName || rawDatabaseName->empty()) {
            return EHttpDatabaseAccessVerdict::EmptyDatabase;
        }

        // We expect that object type passed in the request is a database.
        if (!IsDatabase(*RequestSchemeData_)) {
            return EHttpDatabaseAccessVerdict::NotADatabase;
        }

        switch (CheckConnectRightOfUser().Verdict) {
            case EConnectRightVerdict::Allowed:
                return EHttpDatabaseAccessVerdict::Ok;
            case EConnectRightVerdict::NoSecurityObject:
                return EHttpDatabaseAccessVerdict::NoSecurityObject;
            case EConnectRightVerdict::NoConnectRight:
                return EHttpDatabaseAccessVerdict::NoConnectRight;
        }
    }

    const TActorId Owner_;
    TAutoPtr<TEventHandle<TEvent>> Request_;
    IGRpcProxyCounters::TPtr Counters_;
    TIntrusivePtr<TSecurityObject> SecurityObject_;
    TString CheckedDatabaseName_;
    TMaybe<TPathId> ResourceDomainKey;
    TString ResourceDatabaseName;
    IRequestProxyCtx* GrpcRequestBaseCtx_;
    NRpcService::TRlConfig* RlConfig = nullptr;
    bool SkipCheckConnectRights_ = false;
    std::vector<std::pair<TString, TString>> Attributes_;
    const IFacilityProvider* FacilityProvider_;
    bool DmlAuditEnabled_ = false;
    std::unordered_set<TString> DmlAuditExpectedSubjects_;
    NWilson::TSpan Span_;
    TCloudPermissionsSettings CloudPermissionsSettings;
    EHttpDatabaseAccessVerdict HttpDatabaseAccessVerdict_ = EHttpDatabaseAccessVerdict::Ok;
    TMaybe<TSchemeBoardEvents::TDescribeSchemeResult> RequestSchemeData_;
};

// default behavior - attributes in schema
template <typename TEvent>
void TGrpcRequestCheckActor<TEvent>::InitializeAttributes(const TSchemeBoardEvents::TDescribeSchemeResult& schemeData, const TVector<std::pair<TString, TString>>& rootAttributes) {
    for (const auto& attr : schemeData.GetPathDescription().GetUserAttributes()) {
        Attributes_.emplace_back(std::make_pair(attr.GetKey(), attr.GetValue()));
    }
    InitializeAttributesFromSchema(schemeData, rootAttributes);
}

template <typename TEvent>
IActor* CreateGrpcRequestCheckActor(
    const TActorId& owner,
    const TSchemeBoardEvents::TDescribeSchemeResult& schemeData,
    TIntrusivePtr<TSecurityObject> securityObject,
    TAutoPtr<TEventHandle<TEvent>> request,
    IGRpcProxyCounters::TPtr counters,
    bool skipCheckConnectRights,
    const TVector<std::pair<TString, TString>>& rootAttributes,
    const IFacilityProvider* facilityProvider) {

    return new TGrpcRequestCheckActor<TEvent>(owner, schemeData, std::move(securityObject), std::move(request), counters, skipCheckConnectRights, facilityProvider, rootAttributes);
}

template <typename TEvent>
IActor* CreateGrpcRequestCheckActor(
    const TActorId& owner,
    const TSchemeBoardEvents::TDescribeSchemeResult& schemeData,
    TIntrusivePtr<TSecurityObject> securityObject,
    TAutoPtr<TEventHandle<TEvent>> request,
    IGRpcProxyCounters::TPtr counters,
    bool skipCheckConnectRights,
    const TVector<std::pair<TString, TString>>& rootAttributes,
    const IFacilityProvider* facilityProvider,
    const TCloudPermissionsSettings& cloudPermissionsSettings) {

    return new TGrpcRequestCheckActor<TEvent>(owner, schemeData, std::move(securityObject), std::move(request), counters, skipCheckConnectRights, facilityProvider, rootAttributes, cloudPermissionsSettings);
}

}
}
