#pragma once
#include "ticket_parser_settings.h"

#include <ydb/core/audit/audit_config/audit_config.h>
#include <ydb/core/audit/audit_log.h>
#include <ydb/core/base/appdata.h>
#include <ydb/core/base/auth.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/base/domain.h>
#include <ydb/core/base/ticket_parser.h>
#include <ydb/core/mon/audit/audit.h>
#include <ydb/core/mon/mon.h>
#include <ydb/core/security/certificate_check/cert_check.h>
#include <ydb/core/security/external_idp/external_idp_provider.h>
#include <ydb/core/security/ldap_auth_provider/ldap_auth_provider.h>
#include <ydb/core/security/token_manager/token_manager.h>
#include <ydb/core/security/util/counters.h>
#include <ydb/core/security/util/net.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/grpc/actor_client/grpc_service_cache.h>
#include <ydb/library/ncloud/impl/access_service.h>
#include <ydb/library/security/util.h>
#include <ydb/library/ycloud/api/access_service.h>
#include <ydb/library/ycloud/api/service_account_service.h>
#include <ydb/library/ycloud/api/user_account_service.h>
#include <ydb/library/ycloud/impl/access_service.h>
#include <ydb/library/ycloud/impl/service_account_service.h>
#include <ydb/library/ycloud/impl/user_account_service.h>

#include <library/cpp/digest/md5/md5.h>
#include <library/cpp/html/pcdata/pcdata.h>
#include <library/cpp/monlib/service/pages/mon_page.h>

#include <util/generic/algorithm.h>
#include <util/generic/array_ref.h>
#include <util/generic/guid.h>
#include <util/generic/queue.h>
#include <util/generic/strbuf.h>
#include <util/stream/file.h>
#include <util/string/vector.h>

#include <util/string/join.h>

#include <algorithm>
#include <map>
#include <set>

namespace NKikimr {

inline bool IsRetryableGrpcError(const NYdbGrpc::TGrpcStatus& status) {
    switch (status.GRpcStatusCode) {
    case grpc::StatusCode::UNAUTHENTICATED:
    case grpc::StatusCode::PERMISSION_DENIED:
    case grpc::StatusCode::INVALID_ARGUMENT:
    case grpc::StatusCode::NOT_FOUND:
        return false;
    }
    return true;
}


template <typename TDerived>
class TTicketParserImpl : public TActorBootstrapped<TDerived> {
private:
    using TThis = TTicketParserImpl;
    using TBase = TActorBootstrapped<TDerived>;

    struct TExternalAuthInfo {
        TString Type;
        TString Login;
    };

    struct TPermissionRecord {
        enum class TTypeCase {
            TYPE_NOT_SET,
            USER_ACCOUNT_TYPE,
            SERVICE_ACCOUNT_TYPE,
            ANONYMOUS_ACCOUNT_TYPE,
            SERVICE_ACCOUNT_IMPERSONATED_FROM_USER_ACCOUNT_TYPE, // Service account credentials got from impersonation of user account
        };

        TString Subject;
        bool Required = false;
        TTypeCase SubjectType = TTypeCase::TYPE_NOT_SET;
        TEvTicketParser::TError Error;
        TStackVec<std::pair<TString, TString>> Attributes;

        bool IsPermissionReady() const {
            return !Subject.empty() || !Error.empty();
        }

        bool IsPermissionOk() const {
            return !Subject.empty();
        }

        bool IsRequired() const {
            return Required;
        }
    };

    template <typename TRequestType>
    struct TEvRequestWithKey : TRequestType {
        TString Key;

        TEvRequestWithKey(const TString& key)
            : Key(key)
        {}
    };

    using TEvAccessServiceAuthenticateRequest = TEvRequestWithKey<NCloud::TEvAccessService::TEvAuthenticateRequest>;
    using TEvAccessServiceGetUserAccountRequest = TEvRequestWithKey<NCloud::TEvUserAccountService::TEvGetUserAccountRequest>;
    using TEvAccessServiceGetServiceAccountRequest = TEvRequestWithKey<NCloud::TEvServiceAccountService::TEvGetServiceAccountRequest>;
    using TEvNebiusAccessServiceAuthorizeRequest = TEvRequestWithKey<NNebiusCloud::TEvAccessService::TEvAuthorizeRequest>;
    using TEvNebiusAccessServiceAuthenticateRequest = TEvRequestWithKey<NNebiusCloud::TEvAccessService::TEvAuthenticateRequest>;

    struct TEvAccessServiceBulkAuthorizeRequest : TEvRequestWithKey<NCloud::TEvAccessService::TEvBulkAuthorizeRequest> {
        TEvTicketParser::TEvBulkAuthorizeTicket::TPtr OriginalRequest;

        explicit TEvAccessServiceBulkAuthorizeRequest(const TString& key)
            : TEvRequestWithKey<NCloud::TEvAccessService::TEvBulkAuthorizeRequest>(key)
        {}
    };

    struct TTokenRefreshRecord {
        TString Key;
        TInstant RefreshTime;

        bool operator <(const TTokenRefreshRecord& o) const {
            return RefreshTime > o.RefreshTime;
        }
    };

protected:
    class TTokenRecordBase {
    private:
        TIntrusiveConstPtr<NACLib::TUserToken> Token;
    public:
        TTokenRecordBase(const TTokenRecordBase&) = delete;
        TTokenRecordBase& operator =(const TTokenRecordBase&) = delete;

        static constexpr const char* UnknownAuthType = "Unknown";
        static constexpr const char* UnsupportedAuthType = "Unsupported";
        static constexpr const char* BuiltinAuthType = "Builtin";
        static constexpr const char* LoginAuthType = "Login";
        static constexpr const char* AccessServiceAuthType = "AccessService";
        static constexpr const char* NebiusAccessServiceAuthType = "NebiusAccessService";
        static constexpr const char* ApiKeyAuthType = "ApiKey";
        static constexpr const char* CertificateAuthType = "Certificate";
        static constexpr const char* ExternalIdpAuthType = "ExternalIdp";

        TString Ticket;
        typename TDerived::ETokenType TokenType = TDerived::ETokenType::Unknown;
        NKikimr::TEvTicketParser::TEvAuthorizeTicket::TAccessKeySignature Signature;
        THashMap<TString, TPermissionRecord> Permissions;
        TString Subject; // login
        typename TPermissionRecord::TTypeCase SubjectType = TPermissionRecord::TTypeCase::TYPE_NOT_SET;
        TEvTicketParser::TError Error;
        TDeque<THolder<TEventHandle<TEvTicketParser::TEvAuthorizeTicket>>> AuthorizeRequests;
        ui64 ResponsesLeft = 0;
        TInstant InitTime;
        TInstant RefreshTime;
        TInstant ExpireTime;
        TInstant AccessTime;
        TDuration CurrentDelay = TDuration::Seconds(1);
        TEvTicketParser::TEvAuthorizeTicket::TTraceContext TraceContext;
        TString Database;
        TStackVec<TString> AdditionalSIDs;
        bool RefreshRetryableErrorImmediately = false;
        bool PendingDelete = false;
        TExternalAuthInfo ExternalAuthInfo;
        bool IsLowRequestPriority = false;

        TTokenRecordBase(const TStringBuf ticket, const TString& peerName, const TString& requestId)
            : Ticket(ticket)
            , TraceContext(peerName, requestId)
        {}

        void SetToken(const TIntrusivePtr<NACLib::TUserToken>& token) {
            token->SetSanitizedToken(GetSanitizedTicket());
            // saving serialization info into the token instance.
            token->SaveSerializationInfo();
            Token = token;
        }

        const TIntrusiveConstPtr<NACLib::TUserToken> GetToken() const {
            return Token;
        }

        void UnsetToken() {
            Token = nullptr;
        }

        TString GetAttributeValue(const TString& permission, const TString& key) const {
            if (auto it = Permissions.find(permission); it != Permissions.end()) {
                return TTicketParserImpl::GetAttributeValue(it->second.Attributes, key);
            }
            return TString();
        }

        template <typename T>
        void SetErrorRefreshTime(TTicketParserImpl<T>* ticketParser, TInstant now) {
            if (Error.Retryable) {
                SetRefreshTime(now, CurrentDelay);
                if (CurrentDelay < ticketParser->MaxErrorRefreshTime - ticketParser->MinErrorRefreshTime) {
                    static const double scaleFactor = 2.0;
                    CurrentDelay = Min(CurrentDelay * scaleFactor, ticketParser->MaxErrorRefreshTime - ticketParser->MinErrorRefreshTime);
                }
            } else {
                SetRefreshTime(now, ticketParser->RefreshTime);
            }
        }

        template <typename T>
        void SetOkRefreshTime(TTicketParserImpl<T>* ticketParser, TInstant now) {
            SetRefreshTime(now, ticketParser->RefreshTime);
        }

        void SetRefreshTime(TInstant now, TDuration delay) {
            const TDuration::TValue half = delay.GetValue() / 2;
            RefreshTime = now + TDuration::FromValue(half + RandomNumber<TDuration::TValue>(half));
        }

        TString GetSubject() const {
            return Subject;
        }

        TString GetAuthType() const {
            switch (TokenType) {
                case TDerived::ETokenType::Unknown:
                    return UnknownAuthType;
                case TDerived::ETokenType::Unsupported:
                    return UnsupportedAuthType;
                case TDerived::ETokenType::Builtin:
                    return BuiltinAuthType;
                case TDerived::ETokenType::Login:
                    return LoginAuthType;
                case TDerived::ETokenType::AccessService:
                    return AccessServiceAuthType;
                case TDerived::ETokenType::NebiusAccessService:
                    return NebiusAccessServiceAuthType;
                case TDerived::ETokenType::ApiKey:
                    return ApiKeyAuthType;
                case TDerived::ETokenType::Certificate:
                    return CertificateAuthType;
                case TDerived::ETokenType::ExternalIdp:
                    return ExternalIdpAuthType;
            }
        }

        bool NeedsRefresh() const {
            switch (TokenType) {
                case TDerived::ETokenType::Builtin:
                case TDerived::ETokenType::Certificate:
                    return false;
                case TDerived::ETokenType::Login:
                case TDerived::ETokenType::ExternalIdp:
                    return true;
                default:
                    return Signature.AccessKeyId.empty();
            }
        }

        bool IsTokenReady() const {
            return Token != nullptr;
        }

        bool CanDiscardCachedError() const {
            return Error && !IsTokenReady() && AuthorizeRequests.empty();
        }

        bool IsExternalAuthEnabled() const {
            return !ExternalAuthInfo.Type.empty();
        }

        void EnableExternalAuth(const NLogin::TLoginProvider::TValidateTokenResponse& response) {
            ExternalAuthInfo.Login = response.User;
            ExternalAuthInfo.Type = response.ExternalAuth;
        }

        // Ticket for logs
        TString GetMaskedTicket() const {
            if (Signature.AccessKeyId) {
                return MaskTicket(Signature.AccessKeyId);
            }
            if (TokenType == TDerived::ETokenType::Certificate) {
                return GetCertificateFingerprint(Ticket);
            }
            if (TokenType == TDerived::ETokenType::NebiusAccessService) {
                return MaskNebiusTicket(Ticket);
            }
            return MaskTicket(Ticket);
        }

        // Ticket for audit logs
        TString GetSanitizedTicket() const {
            if (Signature.AccessKeyId) {
                return MaskTicket(Signature.AccessKeyId);
            }
            if (TokenType == TDerived::ETokenType::Certificate) {
                return GetCertificateFingerprint(Ticket);
            }
            if (TokenType == TDerived::ETokenType::NebiusAccessService) {
                return SanitizeNebiusTicket(Ticket);
            }
            if (TokenType == TDerived::ETokenType::Login) {
                return NLogin::TLoginProvider::SanitizeJwtToken(Ticket);
            }
            if (TokenType == TDerived::ETokenType::ExternalIdp) {
                return NLogin::TLoginProvider::SanitizeJwtToken(Ticket);
            }
            return MaskTicket(Ticket);
        }
    };

protected:
    using IActorOps::Register;
    using IActorOps::Send;
    using IActorOps::Schedule;

    NKikimrProto::TAuthConfig Config;
    const TCertificateChecker CertificateChecker;
    TDuration ExpireTime = TDuration::Hours(24); // after what time ticket will expired and removed from cache

    template <typename TTokenRecord>
    TInstant GetExpireTime(const TTokenRecord& record, TInstant now) const {
        if ((record.TokenType == TDerived::ETokenType::AccessService || record.TokenType == TDerived::ETokenType::NebiusAccessService || record.TokenType == TDerived::ETokenType::ApiKey) && record.Signature.AccessKeyId) {
            return GetAsSignatureExpireTime(now);
        }
        if (record.TokenType == TDerived::ETokenType::Login || record.TokenType == TDerived::ETokenType::ExternalIdp) {
            return record.ExpireTime;
        }
        return now + ExpireTime;
    }

    bool AccessServiceEnabled() const {
        return AccessServiceValidator || NebiusAccessServiceValidator;
    }

    bool ExternalIdpEnabled() const {
        return static_cast<bool>(ExternalIdpProvider);
    }

    bool ApiKeyEnabled() const {
        return AccessServiceValidator && Config.GetUseAccessServiceApiKey();
    }

    bool IsAccessKeySignatureSupported() const {
        return static_cast<bool>(AccessServiceValidator); // Signature is supported by Yandex AccessService and is not supported by Nebius AccessService
    }

private:
    TString DomainName;
    ::NMonitoring::TDynamicCounters::TCounterPtr CounterTicketsReceived;
    ::NMonitoring::TDynamicCounters::TCounterPtr CounterTicketsSuccess;
    ::NMonitoring::TDynamicCounters::TCounterPtr CounterTicketsErrors;
    ::NMonitoring::TDynamicCounters::TCounterPtr CounterTicketsErrorsRetryable;
    ::NMonitoring::TDynamicCounters::TCounterPtr CounterTicketsErrorsPermanent;
    ::NMonitoring::TDynamicCounters::TCounterPtr CounterTicketsBuiltin;
    ::NMonitoring::TDynamicCounters::TCounterPtr CounterTicketsCertificate;
    ::NMonitoring::TDynamicCounters::TCounterPtr CounterTicketsLogin;
    ::NMonitoring::TDynamicCounters::TCounterPtr CounterTicketsAS;
    ::NMonitoring::TDynamicCounters::TCounterPtr CounterTicketsExternalIdp;
    ::NMonitoring::TDynamicCounters::TCounterPtr CounterTicketsCacheHit;
    ::NMonitoring::TDynamicCounters::TCounterPtr CounterTicketsCacheMiss;
    ::NMonitoring::TDynamicCounters::TCounterPtr CounterWrongPeernameFormat;
    ::NMonitoring::THistogramPtr CounterTicketsHighPriorityBuildTime;
    ::NMonitoring::THistogramPtr CounterTicketsLowPriorityBuildTime;

    TDuration RefreshPeriod = TDuration::Seconds(1); // how often do we check for ticket freshness/expiration
    TDuration RefreshTime = TDuration::Hours(1); // within this time we will try to refresh valid ticket
    TDuration MinErrorRefreshTime = TDuration::Seconds(1); // between this and next time we will try to refresh retryable error
    TDuration MaxErrorRefreshTime = TDuration::Minutes(1);
    TDuration LifeTime = TDuration::Hours(1); // for how long ticket will remain in the cache after last access
    TDuration AsSignatureExpireTime = TDuration::Minutes(1);

    TActorId AccessServiceValidator;
    TActorId UserAccountService;
    TActorId ServiceAccountService;
    TActorId NebiusAccessServiceValidator;
    TActorId ExternalIdpProvider;
    TString UserAccountDomain;
    TString AccessServiceDomain;
    TString ServiceDomain;

    TPriorityQueue<TTokenRefreshRecord> RefreshQueue;
    std::unordered_map<TString, NLogin::TLoginProvider> LoginProviders;
    bool UseLoginProvider = false;
    std::unordered_map<TString, TString> ServiceTokens;
    std::unordered_map<TString, std::pair<TInstant, std::unordered_set<TString>>> DeferredLoginTokens;

    TDerived* GetDerived() {
        return static_cast<TDerived*>(this);
    }

protected:
    static TString GetKey(TEvTicketParser::TEvAuthorizeTicket* request) {
        TStringStream key;
        if (request->Signature.AccessKeyId) {
            const auto& sign = request->Signature;
            key << sign.AccessKeyId << "-" << sign.Signature << ":" << sign.StringToSign << ":"
                << sign.Service << ":" << sign.Region << ":" << sign.SignedAt.NanoSeconds();
        } else {
            key << request->Ticket;
        }
        key << ':';
        if (request->Database) {
            key << request->Database;
            key << ':';
        }
        for (const auto& entry : request->Entries) {
            for (auto it = entry.Attributes.begin(); it != entry.Attributes.end(); ++it) {
                if (it != entry.Attributes.begin()) {
                    key << '-';
                }
                key << it->second;
            }
            key << ':';
            for (auto it = entry.Permissions.begin(); it != entry.Permissions.end(); ++it) {
                if (it != entry.Permissions.begin()) {
                    key << '-';
                }
                key << it->Permission << "(" << it->Required << ")";
            }
        }
        return key.Str();
    }

private:
    TInstant GetAsSignatureExpireTime(TInstant now) const {
        return now + AsSignatureExpireTime;
    }

    TInstant GetRefreshTime(TInstant now) const {
        return now + RefreshTime;
    }

    TDuration GetLifeTime() const {
        return LifeTime;
    }

    template <typename TRequest, typename TTokenRecord>
    static THolder<TRequest> CreateAccessServiceRequest(const TString& key, const TTokenRecord& record) {
        auto request = MakeHolder<TRequest>(key);

        if (record.Signature.AccessKeyId) {
            const auto& sign = record.Signature;
            auto& signature = *request->Request.mutable_signature();
            signature.set_access_key_id(sign.AccessKeyId);
            signature.set_string_to_sign(sign.StringToSign);
            signature.set_signature(sign.Signature);

            auto& v4params = *signature.mutable_v4_parameters();
            v4params.set_service(sign.Service);
            v4params.set_region(sign.Region);

            v4params.mutable_signed_at()->set_seconds(sign.SignedAt.Seconds());
            v4params.mutable_signed_at()->set_nanos(sign.SignedAt.NanoSeconds() % 1000000000ull);
        } else {
            if (record.TokenType == TDerived::ETokenType::ApiKey) {
                // we use the ApiKey only if this type is explicitly specified in the token
                request->Request.set_api_key(record.Ticket);
            } else {
                request->Request.set_iam_token(record.Ticket);
            }
        }

        request->RequestId = record.TraceContext.RequestId;
        request->PeerName = record.TraceContext.PeerName;

        auto& headers = request->Headers;
        if (record.IsLowRequestPriority) {
            headers["x-ya-priority"] = "low";
        }

        return request;
    }

    static TString GetAttributeValue(TArrayRef<const std::pair<TString, TString>> attributes, const TString& key) {
        for (const auto& [name, value] : attributes) {
            if (name == key) {
                return value;
            }
        }
        return {};
    }

    template <typename TPathsContainerPtr>
    static void AddResourcePath(TPathsContainerPtr pathsContainer, const TString& id, const TString& type) {
        auto resourcePath = pathsContainer->add_resource_path();
        resourcePath->set_id(id);
        resourcePath->set_type(type);
    }

    template <typename TPathsContainerPtr>
    static void AddResourcePaths(TArrayRef<const std::pair<TString, TString>> attributes, TPathsContainerPtr pathsContainer) {
        if (const auto databaseId = GetAttributeValue(attributes, "database_id"); databaseId) {
            AddResourcePath(pathsContainer, databaseId, "ydb.database");
        } else if (const auto serviceAccountId = GetAttributeValue(attributes, "service_account_id"); serviceAccountId) {
            AddResourcePath(pathsContainer, serviceAccountId, "iam.serviceAccount");
        }

        if (const auto folderId = GetAttributeValue(attributes, "folder_id"); folderId) {
            AddResourcePath(pathsContainer, folderId, "resource-manager.folder");
        }

        if (const auto cloudId = GetAttributeValue(attributes, "cloud_id"); cloudId) {
            AddResourcePath(pathsContainer, cloudId, "resource-manager.cloud");
        }

        if (const TString gizmoId = GetAttributeValue(attributes, "gizmo_id"); gizmoId) {
            AddResourcePath(pathsContainer, gizmoId, "iam.gizmo");
        }
    }

    static std::vector<TString> GetPermissionKey(const yandex::cloud::priv::accessservice::v2::BulkAuthorizeRequest::Action& action) {
        std::vector<TString> key{action.permission()};
        for (const auto& resource : action.resource_path()) {
            key.push_back(resource.type());
            key.push_back(resource.id());
        }
        return key;
    }

    static void AddNebiusResourcePath(nebius::iam::v1::AuthorizeCheck* pathsContainer, const TString& id) {
        pathsContainer->mutable_resource_path()->add_path()->set_id(id);
    }

    static void SetNebiusContainerId(nebius::iam::v1::AuthorizeCheck* pathsContainer, const TString& id) {
        pathsContainer->set_managed_resource_id(id);
    }

    template <typename TTokenRecord>
    void AddNebiusResourcePaths(const TTokenRecord& record, const TString& permission, nebius::iam::v1::AuthorizeCheck* pathsContainer) const {
        // Use attribute "database_id" as our resource id
        // IAM can link roles for resource
        if (const auto databaseId = record.GetAttributeValue(permission, "database_id"); databaseId) {
            AddNebiusResourcePath(pathsContainer, databaseId);
        }

        // Use attribute "folder_id" as container id that contains our database
        // IAM can link roles for containers hierarchy
        if (const auto folderId = record.GetAttributeValue(permission, "folder_id"); folderId) {
            SetNebiusContainerId(pathsContainer, folderId);
        }
    }

    void SendBulkAuthorizeRequest(THolder<TEvAccessServiceBulkAuthorizeRequest> request) const {
        if (Config.HasAccessServiceTokenName() && Config.GetTokenManager().GetEnable()) {
            auto it = ServiceTokens.find(Config.GetAccessServiceTokenName());
            if (it != ServiceTokens.end()) {
                request->Token = it->second;
                YDB_LOG_TRACE_COMP(NKikimrServices::TICKET_PARSER, "Create BulkAuthorize request",
                    {"token", MaskTicket(request->Token)},
                    {"peerName", request->PeerName},
                    {"requestId", request->RequestId}
                );
            }
        }
        request->Request.set_result_filter(yandex::cloud::priv::accessservice::v2::BulkAuthorizeRequest::ALL_FAILED);
        Send(AccessServiceValidator, request.Release());
    }

    template <typename TTokenRecord>
    void AccessServiceBulkAuthorize(const TString& key, TTokenRecord& record) const {
        auto request = CreateAccessServiceRequest<TEvAccessServiceBulkAuthorizeRequest>(key, record);
        TStringBuilder requestForPermissions;
        for (const auto& [permissionName, permissionRecord] : record.Permissions) {
            auto action = request->Request.mutable_actions()->add_items();
            AddResourcePaths(permissionRecord.Attributes, action);
            action->set_permission(permissionName);
            requestForPermissions << " " << permissionName;
        }
        YDB_LOG_TRACE_COMP(NKikimrServices::TICKET_PARSER, "Ticket asking for AccessServiceBulkAuthorization",
            {"ticket", record.GetMaskedTicket()},
            {"requestForPermissions", requestForPermissions},
            {"peerName", record.TraceContext.PeerName},
            {"requestId", record.TraceContext.RequestId}
        );
        record.ResponsesLeft++;
        SendBulkAuthorizeRequest(std::move(request));
    }

    template <typename TTokenRecord>
    void NebiusAccessServiceAuthorize(const TString& key, TTokenRecord& record) const {
        auto request = MakeHolder<TEvNebiusAccessServiceAuthorizeRequest>(key);
        request->RequestId = record.TraceContext.RequestId;
        request->PeerName = record.TraceContext.PeerName;
        TStringBuilder requestForPermissions;
        i64 i = 0;
        for (const auto& [permissionName, permissionRecord] : record.Permissions) {
            auto& check = (*request->Request.mutable_checks())[i];
            check.set_iam_token(record.Ticket);
            check.mutable_permission()->set_name(permissionName);
            AddNebiusResourcePaths(record, permissionName, &check);
            requestForPermissions << " " << permissionName;
            ++i;
        }
        YDB_LOG_TRACE_COMP(NKikimrServices::TICKET_PARSER, "Ticket asking for AccessServiceAuthorizationV1(",
            {"ticket", record.GetMaskedTicket()},
            {"requestForPermissions", requestForPermissions},
            {"peerName", record.TraceContext.PeerName},
            {"requestId", record.TraceContext.RequestId}
        );
        record.ResponsesLeft++;
        Send(NebiusAccessServiceValidator, request.Release());
    }

    template <typename TTokenRecord>
    void RequestAccessServiceAuthorization(const TString& key, TTokenRecord& record) const {
        if (NebiusAccessServiceValidator) {
            NebiusAccessServiceAuthorize(key, record);
        } else {
            AccessServiceBulkAuthorize(key, record);
        }
    }

    template <typename TTokenRecord>
    void AccessServiceAuthenticate(const TString& key, TTokenRecord& record) const {
        YDB_LOG_TRACE_COMP(NKikimrServices::TICKET_PARSER, "Ticket asking for AccessServiceAuthentication",
            {"ticket", record.GetMaskedTicket()},
            {"peerName", record.TraceContext.PeerName},
            {"requestId", record.TraceContext.RequestId}
        );

        auto request = CreateAccessServiceRequest<TEvAccessServiceAuthenticateRequest>(key, record);
        Send(AccessServiceValidator, request.Release());
    }

    template <typename TTokenRecord>
    void NebiusAccessServiceAuthenticate(const TString& key, TTokenRecord& record) const {
        auto request = MakeHolder<TEvNebiusAccessServiceAuthenticateRequest>(key);
        request->RequestId = record.TraceContext.RequestId;
        request->PeerName = record.TraceContext.PeerName;
        request->Request.set_iam_token(record.Ticket);
        Send(NebiusAccessServiceValidator, request.Release());
    }

    template <typename TTokenRecord>
    void RequestAccessServiceAuthentication(const TString& key, TTokenRecord& record) const {
        const bool useNebius = static_cast<bool>(NebiusAccessServiceValidator);

        YDB_LOG_TRACE_COMP(NKikimrServices::TICKET_PARSER, "Ticket asking for AccessServiceAuthentication" << (useNebius ? " (Nebius)" : ""),
            {"ticket", record.GetMaskedTicket()},
            {"peerName", record.TraceContext.PeerName},
            {"requestId", record.TraceContext.RequestId}
        );

        record.ResponsesLeft++;

        if (useNebius) {
            NebiusAccessServiceAuthenticate(key, record);
        } else {
            AccessServiceAuthenticate(key, record);
        }
    }

    template <typename TSubject> // Yandex IAM
    bool GetSubjectId(const TSubject& subjectProto, TString& subjectId) {
        switch (subjectProto.type_case()) {
        case TSubject::TypeCase::kUserAccount:
            subjectId = subjectProto.user_account().id();
            return true;
        case TSubject::TypeCase::kServiceAccount:
            subjectId = subjectProto.service_account().id();
            return true;
        case TSubject::TypeCase::kAnonymousAccount:
            subjectId = "anonymous";
            return true;
        default:
            return false;
        }
    }

    bool GetSubjectId(const nebius::iam::v1::Account& accountProto, TString& subjectId) {
        using Account = nebius::iam::v1::Account;
        switch (accountProto.type_case()) {
        case Account::TypeCase::kUserAccount:
            subjectId = accountProto.user_account().id();
            return true;
        case Account::TypeCase::kServiceAccount:
            subjectId = accountProto.service_account().id();
            return true;
        default:
            return false;
        }
    }

    template <typename TProto>
    bool ApplySubjectName(const TProto& subjectProto, TString& subject, TString& error) {
        subject.clear();
        if (!GetSubjectId(subjectProto, subject)) {
            error = "Unknown subject type";
            return false;
        }

        if (subject.empty()) {
            error = "Empty subject id";
            return false;
        }

        subject += '@';
        subject += AccessServiceDomain;
        return true;
    }

    bool ApplySubjectName(const yandex::cloud::priv::accessservice::v2::BulkAuthorizeResponse& response, TString& subject, TString& error) {
        return ApplySubjectName(response.subject(), subject, error);
    }

    bool ApplySubjectName(const yandex::cloud::priv::accessservice::v2::AuthenticateResponse& response, TString& subject, TString& error) {
        return ApplySubjectName(response.subject(), subject, error);
    }

    bool ApplySubjectName(const nebius::iam::v1::AuthenticateResponse& response, TString& subject, TString& error) {
        if (response.resultcode() != nebius::iam::v1::AuthenticateResponse::OK) {
            error = nebius::iam::v1::AuthenticateResponse::ResultCode_Name(response.resultcode());
            return false;
        }
        return ApplySubjectName(response.account(), subject, error);
    }

    template <typename TSubjectType>
    typename TPermissionRecord::TTypeCase ConvertSubjectType(const TSubjectType& type) {
        switch (type) {
        case TSubjectType::kUserAccount:
            return TPermissionRecord::TTypeCase::USER_ACCOUNT_TYPE;
        case TSubjectType::kServiceAccount:
            return TPermissionRecord::TTypeCase::SERVICE_ACCOUNT_TYPE;
        case TSubjectType::kAnonymousAccount:
            return TPermissionRecord::TTypeCase::ANONYMOUS_ACCOUNT_TYPE;
        default:
            return TPermissionRecord::TTypeCase::TYPE_NOT_SET;
        }
    }

    template <>
    typename TPermissionRecord::TTypeCase ConvertSubjectType<yandex::cloud::priv::accessservice::v2::AuthenticateResponse>(const yandex::cloud::priv::accessservice::v2::AuthenticateResponse& response) {
        return ConvertSubjectType(response.subject().type_case());
    }

    template <>
    typename TPermissionRecord::TTypeCase ConvertSubjectType<nebius::iam::v1::Account::TypeCase>(const nebius::iam::v1::Account::TypeCase& type) {
        using Account = nebius::iam::v1::Account;
        switch (type) {
        case Account::kUserAccount:
            return TPermissionRecord::TTypeCase::USER_ACCOUNT_TYPE;
        case Account::kServiceAccount:
            return TPermissionRecord::TTypeCase::SERVICE_ACCOUNT_TYPE;
        case Account::kAnonymousAccount:
            return TPermissionRecord::TTypeCase::ANONYMOUS_ACCOUNT_TYPE;
        default:
            return TPermissionRecord::TTypeCase::TYPE_NOT_SET;
        }
    }

    typename TPermissionRecord::TTypeCase ConvertSubjectType(const nebius::iam::v1::Account::TypeCase& type, const nebius::iam::v1::ImpersonationInfo& impersonationInfo) {
        typename TPermissionRecord::TTypeCase result = ConvertSubjectType(type);
        if (result == TPermissionRecord::TTypeCase::SERVICE_ACCOUNT_TYPE) {
            for (const nebius::iam::v1::ImpersonationInfo::ImpersonationAccount& impersonationAccount : impersonationInfo.chain()) {
                for (const nebius::iam::v1::Account& account : impersonationAccount.account()) {
                    if (ConvertSubjectType(account.GetTypeCase()) == TPermissionRecord::TTypeCase::USER_ACCOUNT_TYPE) {
                        result = TPermissionRecord::TTypeCase::SERVICE_ACCOUNT_IMPERSONATED_FROM_USER_ACCOUNT_TYPE;
                        break;
                    }
                }
                if (result == TPermissionRecord::TTypeCase::SERVICE_ACCOUNT_IMPERSONATED_FROM_USER_ACCOUNT_TYPE) {
                    break;
                }
            }
        }
        return result;
    }

    template <>
    typename TPermissionRecord::TTypeCase ConvertSubjectType<nebius::iam::v1::AuthenticateResponse>(const nebius::iam::v1::AuthenticateResponse& response) {
        return ConvertSubjectType(response.account().type_case());
    }

    NACLibProto::ESubjectType ConvertSubjectTypeToProto(typename TPermissionRecord::TTypeCase type) {
        switch (type) {
        case TPermissionRecord::TTypeCase::TYPE_NOT_SET:
            return NACLibProto::SUBJECT_TYPE_UNSPECIFIED;
        case TPermissionRecord::TTypeCase::USER_ACCOUNT_TYPE:
            return NACLibProto::SUBJECT_TYPE_USER;
        case TPermissionRecord::TTypeCase::SERVICE_ACCOUNT_TYPE:
            return NACLibProto::SUBJECT_TYPE_SERVICE;
        case TPermissionRecord::TTypeCase::ANONYMOUS_ACCOUNT_TYPE:
            return NACLibProto::SUBJECT_TYPE_ANONYMOUS;
        case TPermissionRecord::TTypeCase::SERVICE_ACCOUNT_IMPERSONATED_FROM_USER_ACCOUNT_TYPE:
            return NACLibProto::SUBJECT_TYPE_SERVICE_IMPERSONATED_FROM_USER;
        }
    }

    template <typename TTokenRecord>
    bool CanInitBuiltinToken(const TString& key, TTokenRecord& record) {
        if (Config.GetUseBuiltinDomain() && (record.TokenType == TDerived::ETokenType::Unknown || record.TokenType == TDerived::ETokenType::Builtin)) {
            if(record.Ticket.EndsWith("@" BUILTIN_ACL_DOMAIN)) {
                record.TokenType = TDerived::ETokenType::Builtin;
                SetToken(key, record, new NACLib::TUserToken({
                    .OriginalUserToken = record.Ticket,
                    .UserSID = record.Ticket,
                    .AuthType = record.GetAuthType()
                }));
                CounterTicketsBuiltin->Inc();
                return true;
            }

            if (record.Ticket.EndsWith("@" BUILTIN_ERROR_DOMAIN)) {
                record.TokenType = TDerived::ETokenType::Builtin;
                SetError(key, record, { .Message = "Builtin error simulation" });
                CounterTicketsBuiltin->Inc();
                return true;
            }

            if (record.Ticket.EndsWith("@" BUILTIN_SYSTEM_DOMAIN)) {
                record.TokenType = TDerived::ETokenType::Builtin;
                SetError(key, record, { .Message = "System domain not available for user usage", .Retryable = false });
                CounterTicketsBuiltin->Inc();
                return true;
            }
        }
        return false;
    }

    template <typename TTokenRecord>
    bool CanInitTokenFromCertificate(const TString& key, TTokenRecord& record) {
        if (record.TokenType != TDerived::ETokenType::Certificate) {
            return false;
        }
        CounterTicketsCertificate->Inc();
        TCertificateChecker::TCertificateCheckResult certificateCheckResult = CertificateChecker.Check(record.Ticket);
        if (!certificateCheckResult.Error.empty()) {
            TEvTicketParser::TError error;
            error.Message = "Cannot create token from certificate. " + certificateCheckResult.Error.Message;
            error.Retryable = certificateCheckResult.Error.Retryable;
            SetError(key, record, error);
            return false;
        }
        NACLib::TUserToken::TUserTokenInitFields userTokenInitFields {
            .OriginalUserToken = record.Ticket,
            .UserSID = certificateCheckResult.UserSid,
            .AuthType = record.GetAuthType()
        };
        auto userToken = MakeIntrusive<NACLib::TUserToken>(std::move(userTokenInitFields));
        for (const auto& group : certificateCheckResult.Groups) {
            userToken->AddGroupSID(group);
        }
        SetToken(key, record, userToken);
        return true;
    }

    template <typename TTokenRecord>
    bool CanInitTokenFromExternalIdp(const TString& key, TTokenRecord& record) {
        if (record.TokenType != TDerived::ETokenType::ExternalIdp) {
            return false;
        }
        if (!ExternalIdpProvider) {
            SetError(key, record, {.Message = "ExternalIdpProvider is not initialized", .Retryable = false});
            return false;
        }

        CounterTicketsExternalIdp->Inc();

        YDB_LOG_TRACE_COMP(NKikimrServices::TICKET_PARSER, "CanInitTokenFromExternalIdp, ticket forwarded to ExternalIdpProvider",
            {"ticket", record.GetMaskedTicket()},
            {"peerName", record.TraceContext.PeerName},
            {"requestId", record.TraceContext.RequestId}
        );
        ++record.ResponsesLeft;
        Send(ExternalIdpProvider, new TEvExternalIdpProvider::TEvAuthenticateRequest(key, record.Ticket));
        return true;
    }

    template <typename TTokenRecord>
    const TVector<TString> GetLookupDatabases(const TTokenRecord& record) {
        TVector<TString> result;
        result.push_back(DomainName);
        if (!Config.GetDomainLoginOnly() && !record.Database.empty() && record.Database != DomainName) {
            result.push_back(record.Database);
        }
        std::reverse(result.begin(), result.end());
        return result;
    }

    template <typename TTokenRecord>
    bool CanInitLoginToken(const TString& key, TTokenRecord& record) {
        if (UseLoginProvider && (record.TokenType == TDerived::ETokenType::Unknown || record.TokenType == TDerived::ETokenType::Login)) {
            if (record.TokenType == TDerived::ETokenType::Unknown) {
                if (NLogin::TLoginProvider::CanDecodeToken(record.Ticket)) {
                    record.TokenType = TDerived::ETokenType::Login;
                } else {
                    return false;
                }
            }
            // Lookup the token in the login provider for the target database, with the possible fallback to the root (domain) database.
            //
            // Target database could be unspecified (some anonymous or backward-compatible mode).
            // Target database may be the same as the root database.
            //
            // In a special case, when DomainLoginOnly = false and a user from the root database attempts to
            // access a tenant database, target database must be selected between the two candidates: tenant and the root,
            // based on the database (or audience) embedded in the token itself.
            auto database = NLogin::TLoginProvider::GetTokenAudience(record.Ticket);
            YDB_LOG_TRACE_COMP(NKikimrServices::TICKET_PARSER, "CanInitLoginToken",
                {"rootDatabase", DomainName},
                {"requestDatabase", record.Database},
                {"tokenDatabase", database},
                {"domainLoginOnly", Config.GetDomainLoginOnly()},
                {"peerName", record.TraceContext.PeerName},
                {"requestId", record.TraceContext.RequestId}
            );
            if (database.empty()) {
                database = DomainName;
            }
            const auto& lookupDatabases = GetLookupDatabases(record);
            YDB_LOG_TRACE_COMP(NKikimrServices::TICKET_PARSER, "CanInitLoginToken, target database candidates",
                {"lookupDatabasesCount", lookupDatabases.size()},
                {"lookupDatabases", JoinSeq(", ", lookupDatabases)},
                {"peerName", record.TraceContext.PeerName},
                {"requestId", record.TraceContext.RequestId}
            );
            if (std::find(lookupDatabases.begin(), lookupDatabases.end(), database) == lookupDatabases.end()) {
                SetError(key, record, {.Message = "Wrong audience"});
                CounterTicketsLogin->Inc();
                YDB_LOG_TRACE_COMP(NKikimrServices::TICKET_PARSER, "CanInitLoginToken, A1 error Wrong audience",
                    {"peerName", record.TraceContext.PeerName},
                    {"requestId", record.TraceContext.RequestId}
                );
                return true;
            }
            auto itLoginProvider = LoginProviders.find(database);
            if (itLoginProvider != LoginProviders.end()) {
                NLogin::TLoginProvider& loginProvider(itLoginProvider->second);
                auto response = loginProvider.ValidateToken({.Token = record.Ticket});
                if (response.Error) {
                    if (!response.TokenUnrecognized || record.TokenType != TDerived::ETokenType::Unknown) {
                        record.TokenType = TDerived::ETokenType::Login;
                        SetError(key, record, {.Message = response.Error, .Retryable = response.ErrorRetryable});
                        CounterTicketsLogin->Inc();
                        YDB_LOG_TRACE_COMP(NKikimrServices::TICKET_PARSER, "CanInitLoginToken, A2 error",
                            {"database", database},
                            {"error", response.Error},
                            {"peerName", record.TraceContext.PeerName},
                            {"requestId", record.TraceContext.RequestId}
                        );
                        return true;
                    }
                    YDB_LOG_TRACE_COMP(NKikimrServices::TICKET_PARSER, "CanInitLoginToken, A3 error",
                        {"database", database},
                        {"peerName", record.TraceContext.PeerName},
                        {"requestId", record.TraceContext.RequestId}
                    );
                } else {
                    record.TokenType = TDerived::ETokenType::Login;
                    record.ExpireTime = ToInstant(response.ExpiresAt);
                    CounterTicketsLogin->Inc();
                    if (response.ExternalAuth) {
                        record.EnableExternalAuth(response);
                        HandleExternalAuthentication(key, record, response);
                        return true;
                    }
                    TVector<NACLib::TSID> groups;
                    if (response.Groups.has_value()) {
                        const std::vector<TString>& tokenGroups = response.Groups.value();
                        groups.assign(tokenGroups.begin(), tokenGroups.end());
                    } else {
                        const std::vector<TString> providerGroups = loginProvider.GetGroupsMembership(response.User);
                        groups.assign(providerGroups.begin(), providerGroups.end());
                    }
                    SetToken(key, record, new NACLib::TUserToken({
                        .OriginalUserToken = record.Ticket,
                        .UserSID = response.User,
                        .GroupSIDs = groups,
                        .AuthType = record.GetAuthType()
                    }));
                    YDB_LOG_TRACE_COMP(NKikimrServices::TICKET_PARSER, "CanInitLoginToken, A4 success",
                        {"database", database},
                        {"peerName", record.TraceContext.PeerName},
                        {"requestId", record.TraceContext.RequestId}
                    );
                    return true;
                }
            } else {
                if (record.TokenType == TDerived::ETokenType::Login) {
                    auto it = DeferredLoginTokens.find(database);
                    if (it != DeferredLoginTokens.end()) {
                        auto& tokenKeys = it->second.second;
                        static constexpr ui64 MAX_NUMBER_DEFERRED_TOKENS = 100'000;
                        if (tokenKeys.size() < MAX_NUMBER_DEFERRED_TOKENS) {
                            tokenKeys.insert(key);
                        } else {
                            SetError(key, record, {.Message = "Login state is not available yet", .Retryable = false});
                            CounterTicketsLogin->Inc();
                            YDB_LOG_TRACE_COMP(NKikimrServices::TICKET_PARSER, "CanInitLoginToken, login state is not available yet, cannot defer token",
                                {"database", database},
                                {"token", record.GetMaskedTicket()},
                                {"peerName", record.TraceContext.PeerName},
                                {"requestId", record.TraceContext.RequestId}
                            );
                            return true;
                        }
                    } else {
                        static const ui64 NUM_SECONDS_TO_WAIT_FOR_SECURITY_STATE_UPDATE = std::max(RefreshPeriod.Seconds(), static_cast<TDuration::TValue>(2));
                        DeferredLoginTokens.insert(std::make_pair(database, std::make_pair(TlsActivationContext->Now() + TDuration::Seconds(NUM_SECONDS_TO_WAIT_FOR_SECURITY_STATE_UPDATE), std::unordered_set<TString>({key}))));
                    }
                    YDB_LOG_TRACE_COMP(NKikimrServices::TICKET_PARSER, "CanInitLoginToken, login state is not available yet, defer token",
                        {"database", database},
                        {"token", record.GetMaskedTicket()},
                        {"peerName", record.TraceContext.PeerName},
                        {"requestId", record.TraceContext.RequestId}
                    );
                    return true;
                }
                YDB_LOG_TRACE_COMP(NKikimrServices::TICKET_PARSER, "CanInitLoginToken, A6 error",
                    {"database", database},
                    {"peerName", record.TraceContext.PeerName},
                    {"requestId", record.TraceContext.RequestId}
                );
            }
        }
        return false;
    }

    template <typename TTokenRecord>
    void HandleExternalAuthentication(const TString& key, TTokenRecord& record, const NLogin::TLoginProvider::TValidateTokenResponse& loginProviderResponse) {
        if (loginProviderResponse.ExternalAuth == Config.GetLdapAuthenticationDomain()) {
            SendRequestToLdap(key, record, loginProviderResponse.User);
        } else {
            SetError(key, record, {.Message = "Do not have suitable external auth provider"});
        }
    }

    template <typename TTokenRecord>
    void SendRequestToLdap(const TString& key, TTokenRecord& record, const TString& user) {
        if (Config.HasLdapAuthentication()) {
            ++record.ResponsesLeft;
            Send(MakeLdapAuthProviderID(), new TEvLdapAuthProvider::TEvEnrichGroupsRequest(key, user));
        } else {
            SetError(key, record, {.Message = "LdapAuthProvider is not initialized", .Retryable = false});
        }
    }

    template <typename TIterator>
    bool BeginResponse(TIterator it) {
        auto& record = it->second;
        --record.ResponsesLeft;
        if (!record.PendingDelete) {
            return true;
        }
        if (record.ResponsesLeft == 0) {
            GetDerived()->GetUserTokens().erase(it);
        }
        return false;
    }

    void Handle(TEvLdapAuthProvider::TEvEnrichGroupsResponse::TPtr& ev) {
        TEvLdapAuthProvider::TEvEnrichGroupsResponse* response = ev->Get();
        auto& userTokens = GetDerived()->GetUserTokens();
        auto it = userTokens.find(response->Key);
        if (it == userTokens.end()) {
            // Probably this is unnecessary. Record should be in storage
            YDB_LOG_ERROR_COMP(NKikimrServices::TICKET_PARSER, "Ticket has expired during build",
                {"ticket", MaskTicket(response->Key)}
            );
        } else if (BeginResponse(it)) {
            const auto& key = it->first;
            auto& record = it->second;
            if (response->Status == TEvLdapAuthProvider::EStatus::SUCCESS) {
                const TString domain {"@" + Config.GetLdapAuthenticationDomain()};
                TVector<NACLib::TSID> groups(response->Groups.cbegin(), response->Groups.cend());
                std::transform(groups.begin(), groups.end(), groups.begin(), [&domain](NACLib::TSID& group) {
                    return group.append(domain);
                });
                SetToken(key, record, new NACLib::TUserToken({
                    .OriginalUserToken = record.Ticket,
                    .UserSID = response->User + domain,
                    .GroupSIDs = groups,
                    .AuthType = record.GetAuthType()
                }));
            } else {
                SetError(key, record, response->Error);
            }
            if (record.ResponsesLeft == 0) {
                Respond(record);
            }
        }
    }

    void CrackTicket(const TString& ticketBody, TStringBuf& ticket, TStringBuf& ticketType) {
        ticket = ticketBody;
        ticketType = ticket.NextTok(' ');
        if (ticket.empty()) {
            ticket = ticketBody;
            ticketType.Clear();
        }
    }

    bool IsTicketCertificate(const TString& ticket) const {
        static const TStringBuf CertificateBeginMark = "-----BEGIN";
        static const TStringBuf CertificateEndMark = "-----END";
        size_t eolPos = ticket.find('\n');
        if (eolPos == TString::npos) {
            return false;
        }
        if (TString firstLine = ticket.substr(0, eolPos); !firstLine.Contains(CertificateBeginMark)) {
            return false;
        }
        if (ticket.rfind(CertificateEndMark) == TString::npos) {
            return false;
        }
        return true;
    }

    TEvTicketParser::TError CheckTraceContext(const TEvTicketParser::TEvAuthorizeTicket::TTraceContext& traceContext,
            const TString& ticket, const TString& database) const {
        if (!NSecurity::IsGoodPeernameFormat(traceContext.PeerName)) {
            CounterWrongPeernameFormat->Inc();
            YDB_LOG_WARN_COMP(NKikimrServices::TICKET_PARSER, "Ticket has invalid peer name format",
                {"token", MaskTicket(ticket)},
                {"database", database},
                {"peerName", traceContext.PeerName},
                {"requestId", traceContext.RequestId}
            );

            if (AppData()->FeatureFlags.GetEnableTicketParserErrorBasedOnPeernameFormat()) {
                return {.Message = "Unacceptable peername format", .Retryable = false};
            }
        }

        if (traceContext.RequestId.empty()) {
            YDB_LOG_DEBUG_COMP(NKikimrServices::TICKET_PARSER, "Ticket has empty request id",
                {"token", MaskTicket(ticket)},
                {"peerName", traceContext.PeerName},
                {"database", database});
        }
        return {};
    }

    void Handle(TEvTicketParser::TEvAuthorizeTicket::TPtr& ev) {
        if (const auto error = CheckTraceContext(ev->Get()->TraceContext, ev->Get()->Ticket, ev->Get()->Database)) {
            Send(ev->Sender, new TEvTicketParser::TEvAuthorizeTicketResult(ev->Get()->Ticket, error), 0, ev->Cookie);
            return;
        }

        const bool isClientCertificate = ev->Get()->TicketIsClientCertificate;
        TStringBuf ticket;
        TStringBuf ticketType;
        if (!isClientCertificate) {
            CrackTicket(ev->Get()->Ticket, ticket, ticketType);
        }
        // Checked before the cache lookup: certificate records are keyed by the certificate text,
        // so a certificate sent as a bearer ticket must not reach a record created for a verified peer.
        // The explicit "Certificate <PEM>" form is a certificate too, although it does not start with a PEM header.
        const bool isCertificate = IsTicketCertificate(ev->Get()->Ticket)
            || ticketType == TDerived::TTokenRecord::CertificateAuthType;
        if (isCertificate != isClientCertificate) {
            CounterTicketsReceived->Inc();
            TEvTicketParser::TError error;
            error.Message = isClientCertificate
                ? "Client certificate is not in PEM format"
                : "Certificate is not accepted as a ticket";
            error.Retryable = false;
            YDB_LOG_ERROR_COMP(NKikimrServices::TICKET_PARSER, error.Message,
                {"token", MaskTicket(ev->Get()->Ticket)},
                {"retryable", error.Retryable},
                {"peerName", ev->Get()->TraceContext.PeerName},
                {"requestId", ev->Get()->TraceContext.RequestId}
            );
            Send(ev->Sender, new TEvTicketParser::TEvAuthorizeTicketResult(ev->Get()->Ticket, error), 0, ev->Cookie);
            return;
        }
        if (isClientCertificate) {
            ticket = ev->Get()->Ticket;
            ticketType = TDerived::TTokenRecord::CertificateAuthType;
        }

        TString key = GetKey(ev->Get());
        TActorId sender = ev->Sender;
        ui64 cookie = ev->Cookie;

        CounterTicketsReceived->Inc();
        const auto& signature = ev->Get()->Signature;
        if (!IsAccessKeySignatureSupported() && (signature.AccessKeyId || signature.Signature)) {
            TEvTicketParser::TError error;
            error.Message = "Access key signature is not supported";
            error.Retryable = false;
            YDB_LOG_ERROR_COMP(NKikimrServices::TICKET_PARSER, error.Message,
                {"accessKeyId", MaskTicket(signature.AccessKeyId)},
                {"error", error.LogMessage},
                {"retryable", error.Retryable},
                {"peerName", ev->Get()->TraceContext.PeerName},
                {"requestId", ev->Get()->TraceContext.RequestId}
            );
            Send(sender, new TEvTicketParser::TEvAuthorizeTicketResult(ev->Get()->Ticket, error), 0, cookie);
            return;
        }
        if (ticket.empty() && !signature.AccessKeyId) {
            TEvTicketParser::TError error;
            error.Message = "Ticket is empty";
            error.Retryable = false;
            YDB_LOG_ERROR_COMP(NKikimrServices::TICKET_PARSER, error.Message,
                {"token", MaskTicket(ticket)},
                {"error", error.LogMessage},
                {"retryable", error.Retryable},
                {"peerName", ev->Get()->TraceContext.PeerName},
                {"requestId", ev->Get()->TraceContext.RequestId}
            );
            Send(sender, new TEvTicketParser::TEvAuthorizeTicketResult(ev->Get()->Ticket, error), 0, cookie);
            return;
        }
        auto& userTokens = GetDerived()->GetUserTokens();
        auto it = userTokens.find(key);
        if (it != userTokens.end()) {
            auto& record = it->second;
            record.TraceContext = ev->Get()->TraceContext;
            TInstant now = TlsActivationContext->Now();
            if (record.PendingDelete) {
                // Reuse the in-flight refresh and wait for its result below.
                record.PendingDelete = false;
                record.Error.clear();
                record.AccessTime = now;
            }
            // we know about token
            if (record.IsTokenReady()) {
                // token already have built
                record.AccessTime = now;
                Send(sender, new TEvTicketParser::TEvAuthorizeTicketResult(ev->Get()->Ticket, record.GetToken()), 0, cookie);
            } else if (record.Error) {
                // token stores information about previous error
                record.AccessTime = now;
                Send(sender, new TEvTicketParser::TEvAuthorizeTicketResult(ev->Get()->Ticket, record.Error), 0, cookie);
            } else {
                // token building in progress
                record.AuthorizeRequests.emplace_back(ev.Release());
            }
            CounterTicketsCacheHit->Inc();
            return;
        } else {
            it = userTokens.try_emplace(
                key,
                ticket,
                ev->Get()->TraceContext.PeerName,
                ev->Get()->TraceContext.RequestId).first;
            CounterTicketsCacheMiss->Inc();
        }

        auto& record = it->second;
        record.CurrentDelay = MinErrorRefreshTime;
        record.RefreshRetryableErrorImmediately = true;
        record.Database = std::move(ev->Get()->Database);
        record.Signature = ev->Get()->Signature;
        for (const auto& entry: ev->Get()->Entries) {
            for (const auto& permission : entry.Permissions) {
                auto& permissionRecord = record.Permissions[permission.Permission];
                permissionRecord.Attributes = entry.Attributes;
                permissionRecord.Required = permission.Required;
            }
        }

        SetTokenType(record, ticket, ticketType);

        InitTokenRecord(key, record);
        if (record.Error) {
            YDB_LOG_ERROR_COMP(NKikimrServices::TICKET_PARSER, "Ticket error",
                {"ticket", record.GetMaskedTicket()},
                {"error", record.Error},
                {"peerName", record.TraceContext.PeerName},
                {"requestId", record.TraceContext.RequestId}
            );
            Send(sender, new TEvTicketParser::TEvAuthorizeTicketResult(ev->Get()->Ticket, record.Error), 0, cookie);
            return;
        }
        if (record.IsTokenReady()) {
            // offline check ready
            Send(sender, new TEvTicketParser::TEvAuthorizeTicketResult(ev->Get()->Ticket, record.GetToken()), 0, cookie);
            return;
        }
        record.AuthorizeRequests.emplace_back(ev.Release());
    }

    void Handle(TEvTicketParser::TEvBulkAuthorizeTicket::TPtr& ev) {
        if (const auto error = CheckTraceContext(ev->Get()->TraceContext, ev->Get()->Ticket, {})) {
            Send(ev->Sender, new TEvTicketParser::TEvBulkAuthorizeTicketResult(ev->Get()->Ticket, error), 0, ev->Cookie);
            return;
        }

        const auto replyError = [&](const TString& message) {
            const TEvTicketParser::TError error{.Message = message, .Retryable = false};
            Send(ev->Sender, new TEvTicketParser::TEvBulkAuthorizeTicketResult(ev->Get()->Ticket, error), 0, ev->Cookie);
        };
        if (!AccessServiceEnabled()) {
            return replyError("Access Service is disabled");
        }
        if (ev->Get()->Ticket.empty() || ev->Get()->Entries.empty()) {
            return replyError("Ticket and entries are required");
        }

        auto request = MakeHolder<TEvAccessServiceBulkAuthorizeRequest>(TString{});
        const auto& batch = *ev->Get();
        size_t permissionCount = 0;
        std::set<std::vector<TString>> uniqueActions;
        auto* actions = request->Request.mutable_actions();
        for (const auto& entry : batch.Entries) {
            if (entry.Permissions.empty() || entry.Attributes.empty()) {
                return replyError("Permissions and resource attributes are required");
            }
            if (entry.Permissions.size() > TEvTicketParser::TEvBulkAuthorizeTicket::MaxPermissions - permissionCount) {
                return replyError("Too many permissions in the batch");
            }
            permissionCount += entry.Permissions.size();
            for (const auto& permission : entry.Permissions) {
                auto* action = actions->add_items();
                AddResourcePaths(entry.Attributes, action);
                action->set_permission(permission.Permission);
                if (permission.Permission.empty() || static_cast<size_t>(action->resource_path_size()) != entry.Attributes.size()) {
                    return replyError("Invalid permission or resource attributes");
                }
                if (!uniqueActions.insert(GetPermissionKey(*action)).second) {
                    actions->mutable_items()->RemoveLast();
                }
            }
        }
        request->Request.set_iam_token(batch.Ticket);
        request->PeerName = batch.TraceContext.PeerName;
        request->RequestId = batch.TraceContext.RequestId;
        request->OriginalRequest.Reset(ev.Release());
        SendBulkAuthorizeRequest(std::move(request));
    }

    static auto GetTokenType(TEvAccessServiceAuthenticateRequest* request) {
        return request->Request.has_api_key() ? TDerived::ETokenType::ApiKey : TDerived::ETokenType::AccessService;
    }

    static auto GetTokenType(TEvNebiusAccessServiceAuthenticateRequest*) {
        return TDerived::ETokenType::NebiusAccessService; // the only supported
    }

    static auto GetTokenType(TEvNebiusAccessServiceAuthorizeRequest*) {
        return TDerived::ETokenType::NebiusAccessService; // the only supported
    }

    template <typename TTokenRecord>
    bool ResolveAccountName(TTokenRecord& record, const TString& key) { // Returns true when resolve request is sent
        switch (record.SubjectType) {
        case TPermissionRecord::TTypeCase::USER_ACCOUNT_TYPE:
            if (UserAccountService) {
                YDB_LOG_TRACE_COMP(NKikimrServices::TICKET_PARSER, "Ticket asking for UserAccount",
                    {"ticket", record.GetMaskedTicket()},
                    {"subject", record.Subject},
                    {"peerName", record.TraceContext.PeerName},
                    {"requestId", record.TraceContext.RequestId}
                );
                THolder<TEvAccessServiceGetUserAccountRequest> request = MakeHolder<TEvAccessServiceGetUserAccountRequest>(key);
                request->Token = record.Ticket;
                request->Request.set_user_account_id(TString(TStringBuf(record.Subject).NextTok('@')));
                Send(UserAccountService, request.Release());
                record.ResponsesLeft++;
                return true;
            }
            break;
        case TPermissionRecord::TTypeCase::SERVICE_ACCOUNT_TYPE:
            if (ServiceAccountService) {
                YDB_LOG_TRACE_COMP(NKikimrServices::TICKET_PARSER, "Ticket asking for ServiceAccount",
                    {"ticket", record.GetMaskedTicket()},
                    {"subject", record.Subject},
                    {"peerName", record.TraceContext.PeerName},
                    {"requestId", record.TraceContext.RequestId}
                );
                THolder<TEvAccessServiceGetServiceAccountRequest> request = MakeHolder<TEvAccessServiceGetServiceAccountRequest>(key);
                request->Token = record.Ticket;
                request->Request.set_service_account_id(TString(TStringBuf(record.Subject).NextTok('@')));
                Send(ServiceAccountService, request.Release());
                record.ResponsesLeft++;
                return true;
            }
            break;
        default:
            break;
        }
        return false;
    }

    template <typename TEvRequest, typename TEvResponse>
    void HandleIamAuthenticateResponse(typename TEvResponse::TPtr& ev) {
        TEvResponse* response = ev->Get();
        TEvRequest* request = response->Request->template Get<TEvRequest>();
        auto& userTokens = GetDerived()->GetUserTokens();
        auto it = userTokens.find(request->Key);
        if (it == userTokens.end()) {
            // wtf? it should be there
            YDB_LOG_ERROR_COMP(NKikimrServices::TICKET_PARSER, "Ticket has expired during build",
                {"token", MaskTicket(request->Request.iam_token())}
            );
        } else if (BeginResponse(it)) {
            const auto& key = it->first;
            auto& record = it->second;
            if (response->Status.Ok()) {
                record.TokenType = GetTokenType(request);
                TString errorMessage;
                if (ApplySubjectName(response->Response, record.Subject, errorMessage)) {
                    record.SubjectType = ConvertSubjectType(response->Response);
                    if (ResolveAccountName(record, key)) {
                        return;
                    }
                    SetToken(key, record, new NACLib::TUserToken({
                        .OriginalUserToken = record.Ticket,
                        .UserSID = record.Subject,
                        .AuthType = record.GetAuthType()
                    }));
                } else {
                    SetError(key, record, {.Message = errorMessage, .Retryable = false});
                }
            } else {
                if (record.ResponsesLeft == 0 && (record.TokenType == TDerived::ETokenType::Unknown || record.TokenType == TDerived::ETokenType::AccessService || record.TokenType == TDerived::ETokenType::NebiusAccessService || record.TokenType == TDerived::ETokenType::ApiKey)) {
                    bool retryable = IsRetryableGrpcError(response->Status);
                    SetError(key, record, {.Message = TString{response->Status.Msg}, .Retryable = retryable});
                }
            }
            if (record.ResponsesLeft == 0) {
                Respond(record);
            }
        }
    }

    void Handle(NNebiusCloud::TEvAccessService::TEvAuthenticateResponse::TPtr& ev) {
        HandleIamAuthenticateResponse<TEvNebiusAccessServiceAuthenticateRequest, NNebiusCloud::TEvAccessService::TEvAuthenticateResponse>(ev);
    }

    void Handle(NCloud::TEvAccessService::TEvAuthenticateResponse::TPtr& ev) {
        HandleIamAuthenticateResponse<TEvAccessServiceAuthenticateRequest, NCloud::TEvAccessService::TEvAuthenticateResponse>(ev);
    }

    void Handle(TEvExternalIdpProvider::TEvAuthenticateResponse::TPtr& ev) {
        TEvExternalIdpProvider::TEvAuthenticateResponse* response = ev->Get();
        auto& userTokens = GetDerived()->GetUserTokens();
        auto it = userTokens.find(response->Key);
        if (it == userTokens.end()) {
            YDB_LOG_ERROR_COMP(NKikimrServices::TICKET_PARSER, "Ticket has expired during build",
                {"ticket", MaskTicket(response->Key)}
            );
            return;
        }

        if (!BeginResponse(it)) {
            return;
        }
        YDB_LOG_DEBUG_COMP(NKikimrServices::TICKET_PARSER, "Received TEvAuthenticateResponse from ExternalIdp",
            {"ticket", MaskTicket(response->Key)},
            {"status", response->Status}
        );
        const auto& key = it->first;
        auto& record = it->second;
        if (response->Status == TEvExternalIdpProvider::EStatus::SUCCESS) {
            const TString domain {"@" + Config.GetExternalIdpAuthenticationDomain()};
            TVector<NACLib::TSID> groups(::NDetail::TReserveTag(response->Groups.size()));
            for (const auto& group : response->Groups) {
                groups.emplace_back(group + domain);
            }
            record.ExpireTime = response->ExpiresAt;
            YDB_LOG_DEBUG_COMP(NKikimrServices::TICKET_PARSER, "Ticket authenticated by ExternalIdp",
                {"ticket", record.GetMaskedTicket()},
                {"sid", response->User + domain},
                {"groupCount", groups.size()},
                {"peerName", record.TraceContext.PeerName},
                {"requestId", record.TraceContext.RequestId}
            );
            SetToken(key, record, new NACLib::TUserToken({
                .OriginalUserToken = record.Ticket,
                .UserSID = response->User + domain,
                .GroupSIDs = groups,
                .AuthType = record.GetAuthType()
            }));
        } else {
            YDB_LOG_ERROR_COMP(NKikimrServices::TICKET_PARSER, "Ticket failed ExternalIdp authentication",
                {"ticket", record.GetMaskedTicket()},
                {"status", response->Status},
                {"retryable", response->Error.Retryable},
                {"error", response->Error.Message},
                {"peerName", record.TraceContext.PeerName},
                {"requestId", record.TraceContext.RequestId}
            );
            SetError(key, record, response->Error);
        }
        if (record.ResponsesLeft == 0) {
            Respond(record);
        }
    }

    void Handle(NCloud::TEvUserAccountService::TEvGetUserAccountResponse::TPtr& ev) {
        TEvAccessServiceGetUserAccountRequest* request = ev->Get()->Request->Get<TEvAccessServiceGetUserAccountRequest>();
        auto& userTokens = GetDerived()->GetUserTokens();
        auto it = userTokens.find(request->Key);
        if (it == userTokens.end()) {
            // wtf? it should be there
            YDB_LOG_ERROR_COMP(NKikimrServices::TICKET_PARSER, "Ticket has expired during build (TEvGetUserAccountResponse)");
        } else if (BeginResponse(it)) {
            const auto& key = it->first;
            auto& record = it->second;
            if (!ev->Get()->Status.Ok()) {
                SetError(key, record, {.Message = TString{ev->Get()->Status.Msg}});
            } else {
                GetDerived()->SetToken(key, record, ev);
            }
            if (record.ResponsesLeft == 0) {
                Respond(record);
            }
        }
    }

    void Handle(NCloud::TEvServiceAccountService::TEvGetServiceAccountResponse::TPtr& ev) {
        TEvAccessServiceGetServiceAccountRequest* request = ev->Get()->Request->Get<TEvAccessServiceGetServiceAccountRequest>();
        auto& userTokens = GetDerived()->GetUserTokens();
        auto it = userTokens.find(request->Key);
        if (it == userTokens.end()) {
            // wtf? it should be there
            YDB_LOG_ERROR_COMP(NKikimrServices::TICKET_PARSER, "Ticket has expired during build (TEvGetServiceAccountResponse)");
        } else if (BeginResponse(it)) {
            const auto& key = it->first;
            auto& record = it->second;
            if (!ev->Get()->Status.Ok()) {
                SetError(key, record, {.Message = TString{ev->Get()->Status.Msg}});
            } else {
                SetToken(key, record, new NACLib::TUserToken(record.Ticket, ev->Get()->Response.name() + "@" + ServiceDomain, {}));
            }
            if (record.ResponsesLeft == 0) {
                Respond(record);
            }
        }
    }

    template <class TResourcePath>
    TString GetResourcePathIdForRequiredPermissions(const TResourcePath& resourcePath) {
        if (resourcePath.type() == "resource-manager.folder") {
            return " folder_id " + resourcePath.id();
        }
        if (resourcePath.type() == "resource-manager.cloud") {
            return " cloud_id " + resourcePath.id();
        }
        if (resourcePath.type() == "iam.serviceAccount") {
            return " service_account_id " + resourcePath.id();
        }
        return "";
    };

    template <typename TTokenRecord>
    void SetAccessServiceBulkAuthorizeError(const TString& key, TTokenRecord& record, const TString& errorMessage, bool isRetryableError) {
        for (auto& [permissionName, permissionRecord] : record.Permissions) {
            permissionRecord.Subject.clear();
            permissionRecord.Error = {.Message = errorMessage, .Retryable = isRetryableError};
            YDB_LOG_TRACE_COMP(NKikimrServices::TICKET_PARSER, "Ticket now has an error",
                {"ticket", record.GetMaskedTicket()},
                {"permission", permissionName},
                {"error", errorMessage},
                {"retryable", isRetryableError},
                {"peerName", record.TraceContext.PeerName},
                {"requestId", record.TraceContext.RequestId}
            );
        }
        SetError(key, record, {.Message = errorMessage, .Retryable = isRetryableError});
    }

    static bool IsRetryableBulkAuthorizeError(const NYdbGrpc::TGrpcStatus& status);

    static TString ConcatenateErrorMessages(const std::vector<typename THashMap<TString, TPermissionRecord>::iterator>& requiredPermissions) {
        TStringBuilder errorMessage;
        auto it = requiredPermissions.cbegin();
        errorMessage << (*it)->second.Error.Message;
        ++it;
        for (; it != requiredPermissions.cend(); ++it) {
            errorMessage << ", " << (*it)->second.Error.Message;
        }
        return std::move(errorMessage);
    }

    void Handle(NNebiusCloud::TEvAccessService::TEvAuthorizeResponse::TPtr& ev) {
        NNebiusCloud::TEvAccessService::TEvAuthorizeResponse* response = ev->Get();
        TEvNebiusAccessServiceAuthorizeRequest* request = response->Request->Get<TEvNebiusAccessServiceAuthorizeRequest>();
        const TString& key(request->Key);
        auto& userTokens = GetDerived()->GetUserTokens();
        auto itToken = userTokens.find(key);
        if (itToken == userTokens.end()) {
            YDB_LOG_ERROR_COMP(NKikimrServices::TICKET_PARSER, "Ticket(key) has expired during permission check",
                {"ticket", MaskTicket(key)}
            );
        } else if (BeginResponse(itToken)) {
            auto& record = itToken->second;
            auto& examinedPermissions = record.Permissions;
            if (response->Status.Ok()) {
                if (response->Response.results_size() == 0) {
                    SetAccessServiceBulkAuthorizeError(key, record, TStringBuilder() << "Internal error: no results in authorize response", false);
                } else {
                    for (auto& [permissionName, permissionRecord] : examinedPermissions) {
                        permissionRecord.Error.clear();
                    }

                    size_t permissionDeniedCount = 0;
                    bool hasRequiredPermissionFailed = false;
                    std::vector<typename THashMap<TString, TPermissionRecord>::iterator> requiredPermissions;
                    THashSet<TString> processedPermissions;
                    bool processingError = false;
                    bool subjectIsResolved = false;
                    for (const auto& [resultKey, result] : response->Response.results()) {
                        const auto checkIt = request->Request.checks().find(resultKey);
                        if (checkIt == request->Request.checks().end()) {
                            SetAccessServiceBulkAuthorizeError(key, record, TStringBuilder() << "Internal error: unknown result key: " << resultKey, false);
                            YDB_LOG_WARN_COMP(NKikimrServices::TICKET_PARSER, "Internal error: unknown result key for ticket",
                                {"key", resultKey},
                                {"ticket", record.GetMaskedTicket()},
                                {"peerName", record.TraceContext.PeerName},
                                {"requestId", record.TraceContext.RequestId}
                            );
                            processingError = true;
                            break;
                        }
                        const auto& check = checkIt->second;

                        if (!subjectIsResolved && result.resultcode() == nebius::iam::v1::AuthorizeResult::OK) {
                            const auto& account = result.account();
                            TString errorMessage;
                            if (!ApplySubjectName(account, record.Subject, errorMessage)) {
                                SetAccessServiceBulkAuthorizeError(key, record, errorMessage, false);
                                processingError = true;
                                break;
                            }
                            record.SubjectType = ConvertSubjectType(account.type_case(), result.impersonation_info());
                            for (auto& [_, permissionRecord] : record.Permissions) {
                                if (permissionRecord.Error.empty()) {
                                    permissionRecord.Subject = record.Subject;
                                    permissionRecord.SubjectType = record.SubjectType;
                                }
                            }
                            subjectIsResolved = true;
                        }

                        const TString& permissionName = check.permission().name();
                        auto permissionIt = examinedPermissions.find(permissionName);
                        if (permissionIt != examinedPermissions.end()) {
                            processedPermissions.insert(permissionIt->first);
                            auto& permissionRecord = permissionIt->second;
                            if (result.resultcode() != nebius::iam::v1::AuthorizeResult::OK) {
                                permissionDeniedCount++;
                                permissionRecord.Subject.clear();
                                YDB_LOG_TRACE_COMP(NKikimrServices::TICKET_PARSER, "Ticket access denied for subject",
                                    {"ticket", record.GetMaskedTicket()},
                                    {"permissionName", permissionName},
                                    {"subject", (record.Subject ? record.Subject : "<not resolved>")},
                                    {"peerName", record.TraceContext.PeerName},
                                    {"requestId", record.TraceContext.RequestId}
                                );
                                TStringBuilder errorMessage;
                                if (permissionRecord.IsRequired()) {
                                    hasRequiredPermissionFailed = true;
                                    errorMessage << permissionIt->first << " for";
                                    if (check.managed_resource_id()) {
                                        errorMessage << ' ' << check.managed_resource_id();
                                    }
                                    for (const auto& resourcePath : check.resource_path().path()) {
                                        errorMessage << ' ' << resourcePath.id();
                                    }
                                    errorMessage << " - ";
                                    requiredPermissions.push_back(permissionIt);
                                }
                                errorMessage << nebius::iam::v1::AuthorizeResult::ResultCode_Name(result.resultcode());
                                permissionRecord.Error = {.Message = errorMessage, .Retryable = false};
                            }
                        } else {
                            YDB_LOG_WARN_COMP(NKikimrServices::TICKET_PARSER, "Received response for unknown permission for ticket",
                                {"permissionName", permissionName},
                                {"ticket", record.GetMaskedTicket()},
                                {"peerName", record.TraceContext.PeerName},
                                {"requestId", record.TraceContext.RequestId}
                            );
                        }
                    }
                    if (!processingError) {
                        if (processedPermissions.size() != examinedPermissions.size()) {
                            auto printAbsentPermissions = [&]() -> TString {
                                TStringBuilder b;
                                for (const auto& [name, _] : examinedPermissions) {
                                    auto it = processedPermissions.find(name);
                                    if (it != processedPermissions.end()) {
                                        continue;
                                    }
                                    if (b) {
                                        b << ", ";
                                    }
                                    b << name;
                                }
                                return std::move(b);
                            };
                            YDB_LOG_WARN_COMP(NKikimrServices::TICKET_PARSER, "Received response with absent permissions",
                                {"permissions", printAbsentPermissions()},
                                {"peerName", record.TraceContext.PeerName},
                                {"requestId", record.TraceContext.RequestId}
                            );
                            SetAccessServiceBulkAuthorizeError(key, record, TStringBuilder() << "Internal error: not all permissions in authorize response", false);
                        } else if (permissionDeniedCount < examinedPermissions.size() && !hasRequiredPermissionFailed) {
                            record.TokenType = TDerived::ETokenType::NebiusAccessService;
                            SetToken(key, record, new NACLib::TUserToken({
                                .OriginalUserToken = record.Ticket,
                                .UserSID = record.Subject,
                                .AuthType = record.GetAuthType()
                            }));
                        } else {
                            if (hasRequiredPermissionFailed) {
                                SetError(key, record, {.Message = ConcatenateErrorMessages(requiredPermissions), .Retryable = false});
                            } else {
                                SetError(key, record, {.Message = "Access Denied", .Retryable = false});
                            }
                        }
                    }
                }
            } else {
                SetAccessServiceBulkAuthorizeError(key, record, TString{response->Status.Msg}, IsRetryableGrpcError(response->Status));
            }
            if (record.ResponsesLeft == 0) {
                Respond(record);
            }
        }
    }

    void HandleBulkAuthorizeTicketResult(const TEvAccessServiceBulkAuthorizeRequest& request,
            const NCloud::TEvAccessService::TEvBulkAuthorizeResponse& result) {
        const auto& originalRequest = request.OriginalRequest;
        const auto& ticket = originalRequest->Get()->Ticket;
        const auto replyError = [&](const TString& message, const TString& logMessage, bool retryable) {
            const TEvTicketParser::TError error{.Message = message, .LogMessage = logMessage, .Retryable = retryable};
            Send(originalRequest->Sender, new TEvTicketParser::TEvBulkAuthorizeTicketResult(ticket, error), 0, originalRequest->Cookie);
        };
        if (!result.Status.Ok()) {
            return replyError("IAM authorization failed", TString{result.Status.Msg}, IsRetryableBulkAuthorizeError(result.Status));
        }
        const auto& response = result.Response;
        if (response.has_unauthenticated_error()) {
            return replyError("IAM authentication failed", response.unauthenticated_error().message(), false);
        }

        auto& entries = originalRequest->Get()->Entries;
        const auto& denials = response.results().items();
        if (!denials.empty()) {
            std::map<std::vector<TString>, std::vector<size_t>> permissionIndices;
            std::vector<bool> deniedPermissions;
            for (const auto& entry : entries) {
                yandex::cloud::priv::accessservice::v2::BulkAuthorizeRequest::Action action;
                AddResourcePaths(entry.Attributes, &action);
                for (const auto& permission : entry.Permissions) {
                    action.set_permission(permission.Permission);
                    permissionIndices[GetPermissionKey(action)].push_back(deniedPermissions.size());
                    deniedPermissions.push_back(false);
                }
            }

            // ALL_FAILED contains only denials, in arbitrary order. IAM may append parent resources.
            for (const auto& denial : denials) {
                std::vector<TString> key{denial.permission()};
                const std::vector<size_t>* indices = nullptr;
                for (const auto& resource : denial.resource_path()) {
                    key.push_back(resource.type());
                    key.push_back(resource.id());
                    if (auto it = permissionIndices.find(key); it != permissionIndices.end()) {
                        if (indices) {
                            return replyError("Invalid permission denial in the IAM response", {}, false);
                        }
                        indices = &it->second;
                    }
                }
                if (!denial.has_permission_denied_error() || !indices || deniedPermissions[indices->front()]) {
                    return replyError("Invalid permission denial in the IAM response", {}, false);
                }
                for (size_t index : *indices) {
                    deniedPermissions[index] = true;
                }
            }

            size_t index = 0;
            for (auto& entry : entries) {
                size_t kept = 0;
                bool requiredDenied = false;
                for (const auto& permission : entry.Permissions) {
                    if (deniedPermissions[index++]) {
                        requiredDenied |= permission.Required;
                    } else {
                        entry.Permissions[kept++] = permission;
                    }
                }
                entry.Permissions.resize(requiredDenied ? 0 : kept);
            }
            std::erase_if(entries, [](const auto& entry) { return entry.Permissions.empty(); });
        }
        if (denials.size() < request.Request.actions().items_size()
                && response.subject().user_account().id().empty() && response.subject().service_account().id().empty()) {
            return replyError("Missing subject in the IAM response", {}, false);
        }
        Send(originalRequest->Sender, new TEvTicketParser::TEvBulkAuthorizeTicketResult(ticket, std::move(entries)), 0, originalRequest->Cookie);
    }

    void Handle(NCloud::TEvAccessService::TEvBulkAuthorizeResponse::TPtr& ev) {
        NCloud::TEvAccessService::TEvBulkAuthorizeResponse* response = ev->Get();
        TEvAccessServiceBulkAuthorizeRequest* request = response->Request->Get<TEvAccessServiceBulkAuthorizeRequest>();
        if (request->OriginalRequest) {
            return HandleBulkAuthorizeTicketResult(*request, *response);
        }
        const TString& key(request->Key);
        auto& userTokens = GetDerived()->GetUserTokens();
        auto itToken = userTokens.find(key);
        if (itToken == userTokens.end()) {
            YDB_LOG_ERROR_COMP(NKikimrServices::TICKET_PARSER, "Ticket(key) has expired during permission check",
                {"ticket", MaskTicket(key)}
            );
        } else if (BeginResponse(itToken)) {
            auto& record = itToken->second;
            auto& examinedPermissions = record.Permissions;
            if (response->Status.Ok()) {
                if (response->Response.has_unauthenticated_error()) {
                    SetAccessServiceBulkAuthorizeError(key, record, response->Response.unauthenticated_error().message(), false);
                } else {
                    TString subjectNameErrorMessage;
                    if (ApplySubjectName(response->Response, record.Subject, subjectNameErrorMessage)) {
                        const auto& subject = response->Response.subject();
                        record.SubjectType = ConvertSubjectType(subject.type_case());
                        for (auto& [permissionName, permissionRecord] : examinedPermissions) {
                            permissionRecord.Subject = record.Subject;
                            permissionRecord.SubjectType = record.SubjectType;
                            permissionRecord.Error.clear();
                        }
                    }

                    size_t permissionDeniedCount = 0;
                    bool hasRequiredPermissionFailed = false;
                    std::vector<typename THashMap<TString, TPermissionRecord>::iterator> requiredPermissions;
                    TString permissionDeniedError;
                    const auto& results = response->Response.results();
                    for (const auto& result : results.items()) {
                        auto permissionDeniedIt = examinedPermissions.find(result.permission());
                        if (permissionDeniedIt != examinedPermissions.end()) {
                            permissionDeniedCount++;
                            auto& permissionDeniedRecord = permissionDeniedIt->second;
                            permissionDeniedRecord.Subject.clear();
                            YDB_LOG_TRACE_COMP(NKikimrServices::TICKET_PARSER, "Ticket access denied for subject",
                                {"ticket", record.GetMaskedTicket()},
                                {"permission", result.permission()},
                                {"subject", record.Subject},
                                {"peerName", record.TraceContext.PeerName},
                                {"requestId", record.TraceContext.RequestId}
                            );
                            TStringBuilder errorMessage;
                            if (permissionDeniedRecord.IsRequired()) {
                                hasRequiredPermissionFailed = true;
                                errorMessage << permissionDeniedIt->first << " for";
                                for (const auto& resourcePath : result.resource_path()) {
                                    errorMessage << GetResourcePathIdForRequiredPermissions(resourcePath);
                                }
                                errorMessage << " - ";
                                requiredPermissions.push_back(permissionDeniedIt);
                            }
                            permissionDeniedError = result.permission_denied_error().message();
                            errorMessage << permissionDeniedError;
                            permissionDeniedRecord.Error = {.Message = errorMessage, .Retryable = false};
                        } else {
                            YDB_LOG_WARN_COMP(NKikimrServices::TICKET_PARSER, "Received response for unknown permission for ticket",
                                {"permission", result.permission()},
                                {"ticket", record.GetMaskedTicket()},
                                {"peerName", record.TraceContext.PeerName},
                                {"requestId", record.TraceContext.RequestId}
                            );
                        }
                    }
                    if (permissionDeniedCount < examinedPermissions.size() && !hasRequiredPermissionFailed && subjectNameErrorMessage.empty()) {
                        record.TokenType = request->Request.has_api_key() ? TDerived::ETokenType::ApiKey : TDerived::ETokenType::AccessService;
                        if (ResolveAccountName(record, key)) {
                            return;
                        }
                        SetToken(request->Key, record, new NACLib::TUserToken(record.Ticket, record.Subject, {}));
                    } else {
                        if (hasRequiredPermissionFailed) {
                            SetError(key, record, {.Message = ConcatenateErrorMessages(requiredPermissions), .Retryable = false});
                        } else {
                            SetError(key, record, {.Message = permissionDeniedError ? permissionDeniedError : subjectNameErrorMessage, .Retryable = false});
                        }
                    }
                }
            } else {
                SetAccessServiceBulkAuthorizeError(key, record, TString{response->Status.Msg}, IsRetryableBulkAuthorizeError(response->Status));
            }
            Respond(record);
        }
    }

    void Handle(TEvTicketParser::TEvRefreshTicket::TPtr& ev) {
        const TString& ticket(ev->Get()->Ticket);
        auto& userTokens = GetDerived()->GetUserTokens();
        auto it = userTokens.find(ticket);
        if (it != userTokens.end() && !it->second.PendingDelete) {
            RefreshTicket(ticket, it->second);
        }
    }

    void Handle(TEvTicketParser::TEvUpdateLoginSecurityState::TPtr& ev) {
        auto& loginProvider = LoginProviders[ev->Get()->SecurityState.GetAudience()];
        loginProvider.UpdateSecurityState(ev->Get()->SecurityState);
        YDB_LOG_DEBUG_COMP(NKikimrServices::TICKET_PARSER, "Updated key state",
            {"database", loginProvider.Audience},
            {"loginProviderKeys", GetLoginProviderKeys(loginProvider)}
        );

        auto it = DeferredLoginTokens.find(loginProvider.Audience);
        if (it != DeferredLoginTokens.end()) {
            YDB_LOG_TRACE_COMP(NKikimrServices::TICKET_PARSER, "Handle deferred tokens for database",
                {"database", loginProvider.Audience}
            );
            for (const TString& key : it->second.second) {
                auto& userTokens = GetDerived()->GetUserTokens();
                auto tokenIt = userTokens.find(key);
                if (tokenIt == userTokens.end()) {
                    continue;
                }
                auto& record = tokenIt->second;
                CanInitLoginToken(key, record);
                if (record.ResponsesLeft == 0) {
                    Respond(record);
                }
            }
            DeferredLoginTokens.erase(it);
        }
    }

    void Handle(TEvTokenManager::TEvUpdateToken::TPtr& ev);

    void Handle(TEvTicketParser::TEvDiscardTicket::TPtr& ev) {
        auto& userTokens = GetDerived()->GetUserTokens();
        userTokens.erase(ev->Get()->Ticket);
    }

    void RefreshDeferredLoginTokens(const TInstant& now);

    void HandleRefresh() {
        TInstant now = TlsActivationContext->Now();
        while (!RefreshQueue.empty() && RefreshQueue.top().RefreshTime <= now) {
            TString key = RefreshQueue.top().Key;
            RefreshQueue.pop();
            auto& userTokens = GetDerived()->GetUserTokens();
            auto it = userTokens.find(key);
            if (it == userTokens.end() || it->second.PendingDelete) {
                continue;
            }
            auto& record = it->second;
            if ((record.ExpireTime > now) && (record.AccessTime + GetLifeTime() > now)) {
                YDB_LOG_DEBUG_COMP(NKikimrServices::TICKET_PARSER, "Refreshing ticket",
                    {"ticket", record.GetMaskedTicket()},
                    {"peerName", record.TraceContext.PeerName},
                    {"requestId", record.TraceContext.RequestId}
                );
                if (!RefreshTicket(key, record)) {
                    RefreshQueue.push({key, record.RefreshTime});
                }
            } else {
                YDB_LOG_DEBUG_COMP(NKikimrServices::TICKET_PARSER, "Expired ticket",
                    {"ticket", record.GetMaskedTicket()},
                    {"peerName", record.TraceContext.PeerName},
                    {"requestId", record.TraceContext.RequestId}
                );
                if (!record.AuthorizeRequests.empty()) {
                    record.Error = {.Message = "Timed out", .Retryable = true};
                    Respond(record);
                }
                userTokens.erase(it);
            }
        }
        RefreshDeferredLoginTokens(now);
        Schedule(RefreshPeriod, new NActors::TEvents::TEvWakeup());
    }

    bool CanClearTicketCache(const TString& userToken) const {
        return IsAdministrator(AppData(), userToken);
    }

    struct TClearCachedErrorsResult {
        size_t Removed = 0;
        size_t Marked = 0;
    };

    TClearCachedErrorsResult ClearCachedErrors(const TString& subject, const TString& remoteAddress,
            const TString& clearId) {
        auto& userTokens = GetDerived()->GetUserTokens();
        TClearCachedErrorsResult result;
        EraseNodesIf(userTokens, [&](auto& entry) {
            auto& record = entry.second;
            if (!record.CanDiscardCachedError() || record.PendingDelete) {
                return false;
            }
            if (record.ResponsesLeft == 0) {
                ++result.Removed;
            } else {
                record.PendingDelete = true;
                ++result.Marked;
            }
            if (clearId) {
                AuditLogClearCachedError(record, subject, remoteAddress, clearId);
            }
            return !record.PendingDelete;
        });

        auto& queue = RefreshQueue.Container();
        EraseIf(queue, [&userTokens](const TTokenRefreshRecord& record) {
            auto it = userTokens.find(record.Key);
            return it == userTokens.end() || it->second.PendingDelete;
        });
        MakeHeap(queue.begin(), queue.end());

        return result;
    }

private:
    void AuditLogClearCachedError(const TTokenRecordBase& record, const TString& subject,
            const TString& remoteAddress, const TString& clearId) const {
        AUDIT_LOG(
            const auto ticket = record.GetMaskedTicket();
            AUDIT_PART("component", "ticket-parser")
            AUDIT_PART("operation", "CLEAR CACHED TICKET ERROR")
            AUDIT_PART("clear_id", clearId)
            AUDIT_PART("subject", subject)
            AUDIT_PART("remote_address", remoteAddress)
            AUDIT_PART("node_id", ToString(this->SelfId().NodeId()))
            AUDIT_PART("status", "SUCCESS")
            AUDIT_PART("action", record.PendingDelete ? "MARKED_FOR_DELETION" : "REMOVED")
            AUDIT_PART("ticket", ticket)
            AUDIT_PART("auth_type", record.GetAuthType())
            AUDIT_PART("database", record.Database.empty() ? "{none}" : record.Database)
            AUDIT_PART("error_retryable", record.Error.Retryable ? "true" : "false")
            AUDIT_PART("responses_left", ToString(record.ResponsesLeft))
        );
    }

    void AuditLogClearCachedErrorsSummary(const TClearCachedErrorsResult& result, const TString& subject,
            const TString& remoteAddress, const TString& clearId, const TString& reason = {}) const {
        if (!clearId) {
            return;
        }

        AUDIT_LOG(
            AUDIT_PART("component", "ticket-parser")
            AUDIT_PART("operation", "CLEAR CACHED TICKET ERRORS SUMMARY")
            AUDIT_PART("clear_id", clearId)
            AUDIT_PART("subject", subject)
            AUDIT_PART("remote_address", remoteAddress)
            AUDIT_PART("node_id", ToString(this->SelfId().NodeId()))
            AUDIT_PART("status", reason.empty() ? "SUCCESS" : "ERROR")
            AUDIT_PART("reason", reason)
            AUDIT_PART("removed", ToString(result.Removed))
            AUDIT_PART("marked", ToString(result.Marked))
        );
    }

    void Handle(NMon::TEvHttpInfo::TPtr& ev) {
        const auto& request = ev->Get()->Request;
        const bool canClearTicketCache = CanClearTicketCache(ev->Get()->UserToken);
        if (request.GetMethod() == HTTP_METHOD_POST && request.GetPostParams().Get("action") == "clear_cache") {
            using TLogClassConfig = NKikimrConfig::TAuditConfig::TLogClassConfig;
            NACLibProto::TUserToken token;
            const bool hasSubject = token.ParseFromString(ev->Get()->UserToken) && !token.GetUserSID().empty();
            const auto subjectType = hasSubject ? token.GetSubjectType() : NACLibProto::SUBJECT_TYPE_ANONYMOUS;
            const TString subject = hasSubject ? token.GetUserSID() : "{none}";
            const TString remoteAddress = NMonitoring::NAudit::ExtractRemoteAddress(request);
            const TString clearId = AppData()->AuditConfig.EnableLogging(TLogClassConfig::ClusterAdmin, TLogClassConfig::Completed, subjectType)
                ? CreateGuidAsString() : TString();
            if (!canClearTicketCache) {
                AuditLogClearCachedErrorsSummary({}, subject, remoteAddress, clearId, "Access denied");
                Send(ev->Sender, new NMon::TEvHttpInfoRes(NMonitoring::HTTPFORBIDDEN, 0, NMon::TEvHttpInfoRes::Custom));
                return;
            }

            const auto result = ClearCachedErrors(subject, remoteAddress, clearId);
            AuditLogClearCachedErrorsSummary(result, subject, remoteAddress, clearId);
            YDB_LOG_INFO_COMP(NKikimrServices::TICKET_PARSER, "Ticket cache clear requested",
                {"remoteAddress", remoteAddress},
                {"removed", result.Removed},
                {"marked", result.Marked});
            Send(ev->Sender, new NMon::TEvHttpInfoRes("HTTP/1.1 303 See Other\r\nLocation: /actors/ticket_parser\r\n\r\n",
                0, NMon::TEvHttpInfoRes::Custom));
            return;
        }

        const auto& params = request.GetParams();
        TStringBuilder html;
        if (params.Has("token")) {
            TString token = params.Get("token");
            html << "<head>";
            html << "<style>";
            html << "table.ticket-parser-proplist > tbody > tr > td { padding: 1px 3px; } ";
            html << "table.ticket-parser-proplist > tbody > tr > td:first-child { font-weight: bold; text-align: right; } ";
            html << "</style>";
            for (const auto& [key, record] : GetDerived()->GetUserTokens()) {
                if (MD5::Calc(key) == token) {
                    html << "<div>";
                    html << "<table class='ticket-parser-proplist'>";
                    html << "<tr><td>Ticket</td><td>" << record.GetMaskedTicket() << "</td></tr>";
                    if (record.TokenType == TDerived::ETokenType::Login || record.TokenType == TDerived::ETokenType::ExternalIdp) {
                        TVector<TString> tokenData;
                        Split(record.Ticket, ".", tokenData);
                        if (tokenData.size() > 1) {
                            TString header;
                            TString payload;
                            try {
                                header = Base64DecodeUneven(tokenData[0]);
                            }
                            catch (const std::exception&) {
                                header = tokenData[0];
                            }
                            try {
                                payload = Base64DecodeUneven(tokenData[1]);
                            }
                            catch (const std::exception&) {
                                payload = tokenData[1];
                            }
                            html << "<tr><td>Header</td><td>" << EncodeHtmlPcdata(header) << "</td></tr>";
                            html << "<tr><td>Payload</td><td>" << EncodeHtmlPcdata(payload) << "</td></tr>";
                        }
                    }
                    TDerived::WriteTokenRecordInfo(html, record);
                    html << "</table>";
                    html << "</div>";
                    break;
                }
            }
            html << "</head>";
        } else {
            html << "<head>";
            html << "<script>$('.container').css('width', 'auto');</script>";
            html << "<style>";
            MakeHtmlTable(html);
            html << "</style>";
            html << "</head>";
            html << "<div style='margin-bottom: 10px; margin-left: 100px'>";
            html << "<table class='ticket-parser-proplist'>";
            html << "<tr><td>User Tokens</td><td>" << GetDerived()->GetUserTokens().size() << "</td></tr>";
            html << "<tr><td>Refresh Queue</td><td>" << RefreshQueue.size() << "</td></tr>";
            if (!RefreshQueue.empty()) {
                html << "<tr><td>Refresh Queue Time</td><td>" << RefreshQueue.top().RefreshTime << "</td></tr>";
            }
            WriteRefreshTimeValues(html);
            html << "<tr><td>Life Time</td><td>" << LifeTime << "</td></tr>";
            html << "<tr><td>Expire Time</td><td>" << ExpireTime << "</td></tr>";
            if (UseLoginProvider) {
                for (const auto& [databaseName, loginProvider] : LoginProviders) {
                    html << "<tr><td>LoginProvider Database</td><td>" << databaseName << " (" << loginProvider.Audience << ")</td></tr>";
                    html << "<tr><td>LoginProvider Keys</td><td>" << GetLoginProviderKeys(loginProvider) << "</td></tr>";
                    html << "<tr><td>LoginProvider Sids</td><td>" << loginProvider.Sids.size() << "</td></tr>";
                }
            }
            GetDerived()->WriteAuthorizeMethods(html);
            html << "</table>";
            if (canClearTicketCache) {
                html << R"html(<form method="post">
                    <button type="submit" name="action" value="clear_cache" class="btn btn-warning">Clear cached ticket errors on this node</button>
                </form>)html";
            }
            html << "</div>";

            html << "<div>";
            html << "<table class='table simple-table1 table-hover table-condensed'>";
            html << "<thead><tr>";
            html << "<th>Ticket</th>";
            html << "<th>Database</th>";
            html << "<th>Subject</th>";
            html << "<th>Error</th>";
            html << "<th>Token</th>";
            html << "<th>Requests</th>";
            html << "<th>Responses Left</th>";
            html << "<th>Refresh</th>";
            html << "<th>Expire</th>";
            html << "<th>Access</th>";
            html << "<th>Peer</th>";
            html << "<th>Request ID</th>";
            html << "</tr></thead><tbody>";
            for (const auto& [key, record] : GetDerived()->GetUserTokens()) {
                WriteTokenRecordValues(html, key, record);
            }
            html << "</tbody></table>";
            html << "</div>";
        }
        Send(ev->Sender, new NMon::TEvHttpInfoRes(html));
    }

    static void MakeHtmlTable(TStringBuilder& html) {
        html << "table.ticket-parser-proplist > tbody > tr > td { padding: 1px 3px; } ";
        html << "table.ticket-parser-proplist > tbody > tr > td:first-child { font-weight: bold; text-align: right; } ";
        html << "table.simple-table1 th { margin: 0px 3px; text-align: center; } ";
        html << "table.simple-table1 > tbody > tr > td:nth-child(2) { text-align: right; }";
        html << "table.simple-table1 > tbody > tr > td:nth-child(7) { text-align: right; }";
        html << "table.simple-table1 > tbody > tr > td:nth-child(8) { text-align: right; }";
        html << "table.simple-table1 > tbody > tr > td:nth-child(9) { white-space: nowrap; }";
        html << "table.simple-table1 > tbody > tr > td:nth-child(10) { white-space: nowrap; }";
        html << "table.simple-table1 > tbody > tr > td:nth-child(11) { white-space: nowrap; }";
        html << "table.simple-table1 > tbody > tr > td:nth-child(12) { white-space: nowrap; }";
        html << "table.table-hover tbody tr:hover > td { background-color: #9dddf2; }";
    }

    void WriteRefreshTimeValues(TStringBuilder& html) {
        html << "<tr><td>Refresh Period</td><td>" << RefreshPeriod << "</td></tr>";
        html << "<tr><td>Refresh Time</td><td>" << RefreshTime << "</td></tr>";
        html << "<tr><td>Min Error Refresh Time</td><td>" << MinErrorRefreshTime << "</td></tr>";
        html << "<tr><td>Max Error Refresh Time</td><td>" << MaxErrorRefreshTime << "</td></tr>";
    }

protected:
    // When true, Access Service is asked only to authenticate the token.
    // Request permissions are stored on the record but are not authorized.
    bool UseAccessServiceAuthenticationOnly() const {
        return false;
    }

    auto ParseTokenType(const TStringBuf tokenType) const {
        if (tokenType == "Login") {
            if (UseLoginProvider) {
                return TDerived::ETokenType::Login;
            } else {
                return TDerived::ETokenType::Unsupported;
            }
        }
        if (tokenType == "Bearer" || tokenType == "IAM") {
            if (AccessServiceEnabled()) {
                return NebiusAccessServiceValidator ? TDerived::ETokenType::NebiusAccessService : TDerived::ETokenType::AccessService;
            } else if (tokenType == "Bearer" && ExternalIdpEnabled()) {
                // Access Service has a higher priority and will intercept all requests with the Bearer token.
                // Simultaneous use of access service and external idp does not make sense
                // and should not happen in practice.
                return TDerived::ETokenType::ExternalIdp;
            } else {
                return TDerived::ETokenType::Unsupported;
            }
        } else if (tokenType == "ApiKey") {
            if (ApiKeyEnabled()) {
                return TDerived::ETokenType::ApiKey;
            } else {
                return TDerived::ETokenType::Unsupported;
            }
        }
        if (tokenType == "Certificate") {
            return TDerived::ETokenType::Certificate;
        }
        if (tokenType == "Builtin") {
            if (Config.GetUseBuiltinDomain()) {
                return TDerived::ETokenType::Builtin;
            } else {
                return TDerived::ETokenType::Unsupported;
            }
        }
        return TDerived::ETokenType::Unknown;
    }

    static TStringBuf GetTicketFromKey(const TStringBuf key) {
        return key.Before(':');
    }

    void EnrichUserTokenWithBuiltins(const TTokenRecordBase& record, TIntrusivePtr<NACLib::TUserToken>& token) {
        const TString& allAuthenticatedUsers = AppData()->AllAuthenticatedUsers;
        if (!allAuthenticatedUsers.empty()) {
            token->AddGroupSID(allAuthenticatedUsers);
        }
        for (const TString& sid : record.AdditionalSIDs) {
            token->AddGroupSID(sid);
        }
        if (!record.Permissions.empty()) {
            TString subject;
            TVector<TString> groups;
            for (const auto& [permission, rec] : record.Permissions) {
                if (rec.IsPermissionOk()) {
                    subject = rec.Subject;
                    AddPermissionSids(groups, record, permission);
                }
            }
            if (subject) {
                groups.emplace_back(subject);
            }
            if (record.Subject && record.Subject != subject) {
                groups.emplace_back(record.Subject);
            }

            for (const TString& group : groups) {
                token->AddGroupSID(group);
            }
        }
    }

    void AddPermissionSids(TVector<TString>& sids, const TTokenRecordBase& record, const TString& permission) const {
        sids.emplace_back(permission + '@' + AccessServiceDomain);
        if (const TString databaseId = record.GetAttributeValue(permission, "database_id"); databaseId) {
            sids.emplace_back(permission + '-' + databaseId + '@' + AccessServiceDomain);
        }
        if (const TString gizmoId = record.GetAttributeValue(permission, "gizmo_id"); gizmoId) {
            sids.emplace_back(permission + '-' + gizmoId + '@' + AccessServiceDomain);
        }
    }

    template <typename TTokenRecord>
    void InitTokenRecord(const TString& key, TTokenRecord& record, TInstant) {
        if (GetDerived()->CanInitAccessServiceToken(record)) {
            if (AccessServiceEnabled()) {
                if (record.Permissions && !GetDerived()->UseAccessServiceAuthenticationOnly()) {
                    RequestAccessServiceAuthorization(key, record);
                } else {
                    RequestAccessServiceAuthentication(key, record);
                }
                CounterTicketsAS->Inc();
            }
        }

        if (record.TokenType == TDerived::ETokenType::Unknown && record.ResponsesLeft == 0) {
            record.Error.Message = "Could not find correct token validator";
            record.Error.Retryable = false;
        }
    }

    template <typename TTokenRecord>
    bool CanInitAccessServiceToken(const TTokenRecord& record) {
        switch(record.TokenType) {
            case TDerived::ETokenType::Unknown:
            case TDerived::ETokenType::AccessService:
            case TDerived::ETokenType::NebiusAccessService:
                return true;
            case TDerived::ETokenType::ApiKey:
                return Config.GetUseAccessServiceApiKey();
            default:
                return false;
        }
    }

    template <typename TTokenRecord>
    void InitTokenRecord(const TString& key, TTokenRecord& record) {
        TInstant now = TlsActivationContext->Now();
        record.InitTime = now;
        record.AccessTime = now;
        record.ExpireTime = GetDerived()->GetExpireTime(record, now);
        record.RefreshTime = GetRefreshTime(now);

        if (record.Error) {
            return;
        }

        if (CanInitBuiltinToken(key, record) ||
            CanInitLoginToken(key, record) ||
            CanInitTokenFromCertificate(key, record) ||
            CanInitTokenFromExternalIdp(key, record)) {
            return;
        }

        GetDerived()->InitTokenRecord(key, record, now);
    }

    template <typename TTokenRecord>
    void SetToken(const TString& key, TTokenRecord& record, TIntrusivePtr<NACLib::TUserToken> token) {
        token->SetSubjectType(ConvertSubjectTypeToProto(record.SubjectType));
        TInstant now = TlsActivationContext->Now();
        record.Error.clear();
        EnrichUserTokenWithBuiltins(record, token);
        record.SetToken(token);
        if (!token->GetUserSID().empty()) {
            record.Subject = token->GetUserSID();
        }
        record.ExpireTime = GetDerived()->GetExpireTime(record, now);
        if (record.NeedsRefresh()) {
            record.SetOkRefreshTime(this, now);
        } else {
            record.RefreshTime = record.ExpireTime;
        }
        record.RefreshRetryableErrorImmediately = true;
        CounterTicketsSuccess->Inc();
        TDuration::TValue ticketBuildTime = (now - record.InitTime).MilliSeconds();
        if (record.IsLowRequestPriority) {
            CounterTicketsLowPriorityBuildTime->Collect(ticketBuildTime);
        } else {
            CounterTicketsHighPriorityBuildTime->Collect(ticketBuildTime);
        }
        YDB_LOG_DEBUG_COMP(NKikimrServices::TICKET_PARSER, "Ticket has now valid token for subject",
            {"ticket", record.GetMaskedTicket()},
            {"subject", record.Subject},
            {"peerName", record.TraceContext.PeerName},
            {"requestId", record.TraceContext.RequestId}
        );
        record.IsLowRequestPriority = true;
        RefreshQueue.push({.Key = key, .RefreshTime = record.RefreshTime});
    }

    template <typename TTokenRecord>
    void SetError(const TString& key, TTokenRecord& record, const TEvTicketParser::TError& error) {
        record.Error = error;
        TInstant now = TlsActivationContext->Now();
        TStringBuilder errorLogMessage;
        if (error.HasLogMessage()) {
            errorLogMessage << " (" << error.LogMessage << ")";
        }
        if (record.Error.Retryable) {
            record.ExpireTime = GetDerived()->GetExpireTime(record, now);
            record.SetErrorRefreshTime(this, now);
            CounterTicketsErrorsRetryable->Inc();
            YDB_LOG_WARN_COMP(NKikimrServices::TICKET_PARSER, "Failed to process ticket",
                {"ticket", record.GetMaskedTicket()},
                {"error", error.Message + errorLogMessage},
                {"retryable", true},
                {"peerName", record.TraceContext.PeerName},
                {"requestId", record.TraceContext.RequestId}
            );
            if (record.RefreshRetryableErrorImmediately) {
                record.RefreshRetryableErrorImmediately = false;
                GetDerived()->CanRefreshTicket(key, record);
                Respond(record);
                CounterTicketsErrors->Inc();
                return;
            }
        } else {
            record.UnsetToken();
            record.SetOkRefreshTime(this, now);
            CounterTicketsErrorsPermanent->Inc();
            YDB_LOG_WARN_COMP(NKikimrServices::TICKET_PARSER, "Failed to process ticket",
                {"ticket", record.GetMaskedTicket()},
                {"error", error.Message + errorLogMessage},
                {"retryable", false},
                {"peerName", record.TraceContext.PeerName},
                {"requestId", record.TraceContext.RequestId}
            );
        }
        CounterTicketsErrors->Inc();
        record.IsLowRequestPriority = true;
        RefreshQueue.push({.Key = key, .RefreshTime = record.RefreshTime});
    }

    void Respond(TTokenRecordBase& record) {
        if (record.IsTokenReady()) {
            for (const auto& request : record.AuthorizeRequests) {
                Send(request->Sender, new TEvTicketParser::TEvAuthorizeTicketResult(record.Ticket, record.GetToken()), 0, request->Cookie);
            }
        } else {
            for (const auto& request : record.AuthorizeRequests) {
                Send(request->Sender, new TEvTicketParser::TEvAuthorizeTicketResult(record.Ticket, record.Error), 0, request->Cookie);
            }
        }
        record.AuthorizeRequests.clear();
    }

    template <typename TTokenRecord>
    void SetTokenType(TTokenRecord& record, TStringBuf& ticket, const TStringBuf ticketType) {
        if (ticketType) {
            record.TokenType = GetDerived()->ParseTokenType(ticketType);
            switch (record.TokenType) {
                case TDerived::ETokenType::Unsupported:
                    record.Error.Message = "Token is not supported";
                    record.Error.Retryable = false;
                    break;
                case TDerived::ETokenType::Unknown:
                    record.Error.Message = "Unknown token";
                    record.Error.Retryable = false;
                    break;
                default:
                    break;
            }
        }
        if (record.Signature.AccessKeyId) {
            ticket = record.Signature.AccessKeyId;
            record.TokenType = TDerived::ETokenType::AccessService;
        }
    }

    static TString GetLoginProviderKeys(const NLogin::TLoginProvider& loginProvider) {
        TStringBuilder keys;
        for (const auto& [key, pubKey, privKey, expiresAt] : loginProvider.Keys) {
            if (!keys.empty()) {
                keys << ",";
            }
            keys << key;
        }
        return keys;
    }

    template <typename TTokenRecord>
    void SetToken(const TString& key, TTokenRecord& record, const NCloud::TEvUserAccountService::TEvGetUserAccountResponse::TPtr& ev) {
        SetToken(key, record, new NACLib::TUserToken({
                .OriginalUserToken = record.Ticket,
                .UserSID = ev->Get()->Response.yandex_passport_user_account().login() + "@" + UserAccountDomain,
                .AuthType = record.GetAuthType()
            }));
    }

    template <typename TTokenRecord>
    void ResetTokenRecord(TTokenRecord& record) {
        record.Subject.clear();
        record.InitTime = TlsActivationContext->Now();
    }

    template <typename TTokenRecord>
    bool CanRefreshAccessServiceTicket(const TTokenRecord& record) {
        if (!AccessServiceEnabled()) {
            return false;
        }
        if (record.TokenType == TDerived::ETokenType::AccessService || record.TokenType == TDerived::ETokenType::NebiusAccessService || record.TokenType == TDerived::ETokenType::ApiKey) {
            return (record.Error && record.Error.Retryable) || !record.Signature.AccessKeyId;
        }
        return record.TokenType == TDerived::ETokenType::Unknown;
    }

    template <typename TTokenRecord>
    bool CanRefreshLoginTicket(const TTokenRecord& record) {
        return record.TokenType == TDerived::ETokenType::Login && record.Error.Retryable;
    }

    template <typename TTokenRecord>
    bool CanRefreshExternalIdpTicket(const TTokenRecord& record) {
        return record.TokenType == TDerived::ETokenType::ExternalIdp && record.Error.Retryable;
    }

    template <typename TTokenRecord>
    bool RefreshExternalIdpTicket(const TString& key, TTokenRecord& record) {
        GetDerived()->ResetTokenRecord(record);
        ++record.ResponsesLeft;
        Send(ExternalIdpProvider, new TEvExternalIdpProvider::TEvAuthenticateRequest(key, record.Ticket));
        return true;
    }

    template <typename TTokenRecord>
    bool RefreshTicketViaExternalAuthProvider(const TString& key, TTokenRecord& record) {
        const TExternalAuthInfo& externalAuthInfo = record.ExternalAuthInfo;
        if (externalAuthInfo.Type == Config.GetLdapAuthenticationDomain()) {
            if (Config.HasLdapAuthentication()) {
                ++record.ResponsesLeft;
                Send(MakeLdapAuthProviderID(), new TEvLdapAuthProvider::TEvEnrichGroupsRequest(key, externalAuthInfo.Login));
                return true;
            }
            SetError(key, record, {.Message = "LdapAuthProvider is not initialized", .Retryable = false});
            return false;
        } else {
            SetError(key, record, {.Message = "Do not have suitable external auth provider"});
            return false;
        }
    }

    template <typename TTokenRecord>
    bool RefreshLoginTicket(const TString& key, TTokenRecord& record) {
        if (record.Error.empty()) {
            GetDerived()->ResetTokenRecord(record);
            const TString userSID = record.GetToken()->GetUserSID();
            if (record.IsExternalAuthEnabled()) {
                return RefreshTicketViaExternalAuthProvider(key, record);
            }
            auto database = NLogin::TLoginProvider::GetTokenAudience(record.Ticket);
            if (database.empty()) {
                database = DomainName;
            }
            const auto& lookupDatabases = GetLookupDatabases(record);
            if (std::find(lookupDatabases.begin(), lookupDatabases.end(), database) == lookupDatabases.end()) {
                return false;
            }
            auto itLoginProvider = LoginProviders.find(database);
            if (itLoginProvider == LoginProviders.end()) {
                return false;
            }
            NLogin::TLoginProvider& loginProvider(itLoginProvider->second);
            if (loginProvider.CheckUserExists(userSID)) {
                const std::vector<TString> providerGroups = loginProvider.GetGroupsMembership(userSID);
                const TVector<NACLib::TSID> groups(providerGroups.begin(), providerGroups.end());
                SetToken(key, record, new NACLib::TUserToken({
                                        .OriginalUserToken = record.Ticket,
                                        .UserSID = userSID,
                                        .GroupSIDs = groups,
                                        .AuthType = record.GetAuthType()
                                    }));
            } else {
                SetError(key, record, {.Message = "User not found", .Retryable = false});
            }
            return true;
        }
        GetDerived()->ResetTokenRecord(record);
        return CanInitLoginToken(key, record);
    }

    template <typename TTokenRecord>
    bool CanRefreshTicket(const TString& key, TTokenRecord& record) {
        if (CanRefreshLoginTicket(record)) {
            return RefreshLoginTicket(key, record);
        }
        if (CanRefreshExternalIdpTicket(record)) {
            return RefreshExternalIdpTicket(key, record);
        }
        if (CanRefreshAccessServiceTicket(record)) {
            GetDerived()->ResetTokenRecord(record);
            if (record.Permissions && !GetDerived()->UseAccessServiceAuthenticationOnly()) {
                RequestAccessServiceAuthorization(key, record);
            } else {
                RequestAccessServiceAuthentication(key, record);
            }
            return true;
        }
        return false;
    }

    template <typename TTokenRecord>
    bool RefreshTicket(const TString& key, TTokenRecord& record) {
        if (record.ResponsesLeft == 0 && record.AuthorizeRequests.empty()) {
            if (GetDerived()->CanRefreshTicket(key, record)) {
                return true;
            }
        }
        record.RefreshTime = GetRefreshTime(TlsActivationContext->Now());
        return false;
    }

    static TStringBuf HtmlBool(bool v) {
        return v ? "<span style='font-weight:bold'>&#x2611;</span>" : "<span style='font-weight:bold'>&#x2610;</span>";
    }

    template <typename TTokenRecord>
    static void WriteTokenRecordInfo(TStringBuilder& html, const TTokenRecord& record) {
        html << "<tr><td>Database</td><td>" << record.Database << "</td></tr>";
        html << "<tr><td>Subject</td><td>" << record.Subject << "</td></tr>";
        html << "<tr><td>Additional SIDs</td><td>" << JoinStrings(record.AdditionalSIDs.begin(), record.AdditionalSIDs.end(), ", ") << "</td></tr>";
        html << "<tr><td>Error</td><td>" << record.Error << "</td></tr>";
        html << "<tr><td>Requests Infly</td><td>" << record.AuthorizeRequests.size() << "</td></tr>";
        html << "<tr><td>Responses Left</td><td>" << record.ResponsesLeft << "</td></tr>";
        html << "<tr><td>Refresh Time</td><td>" << record.RefreshTime << "</td></tr>";
        html << "<tr><td>Expire Time</td><td>" << record.ExpireTime << "</td></tr>";
        html << "<tr><td>Access Time</td><td>" << record.AccessTime << "</td></tr>";
        html << "<tr><td>Peer Name</td><td>" << record.TraceContext.PeerName << "</td></tr>";
        html << "<tr><td>Request ID</td><td>" << EncodeHtmlPcdata(record.TraceContext.RequestId) << "</td></tr>";
        if (record.IsTokenReady()) {
            html << "<tr><td>User SID</td><td>" << record.GetToken()->GetUserSID() << "</td></tr>";
            for (const TString& group : record.GetToken()->GetGroupSIDs()) {
                html << "<tr><td>Group SID</td><td>" << group << "</td></tr>";
            }
        }
        for (const auto& [permissionName, perm] : record.Permissions) {
            html << "<tr><td></td><td></td></tr>";
            html << "<tr><td>Permission \"" << permissionName << (perm.Required ? " (required)" : "") << "\"</td><td>" << (perm.Error ? "Error:" + perm.Error.ToString() : perm.Subject) << "</td></tr>";
            for (const auto& [attributeName, value] : perm.Attributes) {
                html << "<tr><td>Attribute \"" << attributeName << "\"</td><td>" << value << "</td></tr>";
            }
        }
    }

    void WriteAuthorizeMethods(TStringBuilder& html) {
        html << "<tr><td>Login</td><td>" << HtmlBool(UseLoginProvider) << "</td></tr>";
        html << "<tr><td>Access Service</td><td>" << HtmlBool((bool)AccessServiceValidator) << "</td></tr>";
        html << "<tr><td>User Account Service</td><td>" << HtmlBool((bool)UserAccountService) << "</td></tr>";
        html << "<tr><td>Service Account Service</td><td>" << HtmlBool((bool)ServiceAccountService) << "</td></tr>";
        html << "<tr><td>Nebius Access Service</td><td>" << HtmlBool((bool)NebiusAccessServiceValidator) << "</td></tr>";
        if (ExternalIdpProvider) {
            html << "<tr><td><a href='external_idp_provider'>External IdP</a></td><td>" << HtmlBool(true) << "</td></tr>";
        } else {
            html << "<tr><td>External IdP</td><td>" << HtmlBool(false) << "</td></tr>";
        }
    }

    template <typename TTokenRecord>
    static void WriteTokenRecordValues(TStringBuilder& html, const TString& key, const TTokenRecord& record) {
        html << "<tr>";
        html << "<td>" << record.GetMaskedTicket() << "</td>";
        html << "<td>" << record.Database << "</td>";
        html << "<td>" << record.Subject << "</td>";
        html << "<td>" << record.Error << "</td>";
        html << "<td>" << "<a href='ticket_parser?token=" << MD5::Calc(key) << "'>" << HtmlBool(record.IsTokenReady()) << "</a>" << "</td>";
        html << "<td>" << record.AuthorizeRequests.size() << "</td>";
        html << "<td>" << record.ResponsesLeft << "</td>";
        html << "<td>" << record.RefreshTime << "</td>";
        html << "<td>" << record.ExpireTime << "</td>";
        html << "<td>" << record.AccessTime << "</td>";
        html << "<td>" << record.TraceContext.PeerName << "</td>";
        html << "<td>" << EncodeHtmlPcdata(record.TraceContext.RequestId) << "</td>";
        html << "</tr>";
    }

    void InitCounters(::NMonitoring::TDynamicCounterPtr counters) {
        CounterTicketsReceived = counters->GetCounter("TicketsReceived", true);
        CounterTicketsSuccess = counters->GetCounter("TicketsSuccess", true);
        CounterTicketsErrors = counters->GetCounter("TicketsErrors", true);
        CounterTicketsErrorsRetryable = counters->GetCounter("TicketsErrorsRetryable", true);
        CounterTicketsErrorsPermanent = counters->GetCounter("TicketsErrorsPermanent", true);
        CounterTicketsBuiltin = counters->GetCounter("TicketsBuiltin", true);
        CounterTicketsCertificate = counters->GetCounter("TicketsCertificate", true);
        CounterTicketsLogin = counters->GetCounter("TicketsLogin", true);
        CounterTicketsAS = counters->GetCounter("TicketsAS", true);
        CounterTicketsExternalIdp = counters->GetCounter("TicketsExternalIdp", true);
        CounterTicketsCacheHit = counters->GetCounter("TicketsCacheHit", true);
        CounterTicketsCacheMiss = counters->GetCounter("TicketsCacheMiss", true);
        CounterWrongPeernameFormat = counters->GetCounter("WrongPeernameFormat", true);
        CounterTicketsHighPriorityBuildTime = counters->GetSubgroup("TicketsBuildTimeMs", "HighPriority")->GetHistogram("TicketsBuildTimeMs",
            NMonitoring::ExplicitHistogram({0, 1, 5, 10, 50, 100, 500, 1000, 2000, 5000, 10000, 30000, 60000}));
        CounterTicketsLowPriorityBuildTime = counters->GetSubgroup("TicketsBuildTimeMs", "LowPriority")->GetHistogram("TicketsBuildTimeMs",
            NMonitoring::ExplicitHistogram({0, 1, 5, 10, 50, 100, 500, 1000, 2000, 5000, 10000, 30000, 60000}));
    }

    void FillAccessServiceSettings(NGrpcActorClient::TGrpcClientSettings& settings) {
        if (Config.GetUseAccessServiceTLS()) {
            settings.CertificateRootCA = TUnbufferedFileInput(Config.GetPathToRootCA()).ReadAll();
            settings.SslTargetNameOverride = Config.GetAccessServiceSslTargetNameOverride();
        }
        settings.GrpcKeepAliveTimeMs = Config.GetAccessServiceGrpcKeepAliveTimeMs();
        settings.GrpcKeepAliveTimeoutMs = Config.GetAccessServiceGrpcKeepAliveTimeoutMs();
    }

    void InitAuthProvider() {
        AccessServiceDomain = Config.GetAccessServiceDomain();
        UserAccountDomain = Config.GetUserAccountDomain();
        ServiceDomain = Config.GetServiceDomain();

        if (Config.GetUseAccessService()) {
            if (Config.GetAccessServiceType() == "Yandex_v2") {
                NCloud::TAccessServiceSettings settings(Config.GetAccessServiceEndpoint(), "ydb-ticket_parser");
                FillAccessServiceSettings(settings);

                AccessServiceValidator = Register(
                    NCloud::CreateAccessService(settings),
                    TMailboxType::HTSwap,
                    AppData()->UserPoolId);
                if (Config.GetCacheAccessServiceAuthentication()) {
                    AccessServiceValidator = Register(
                        NGrpcActorClient::CreateGrpcServiceCache<
                            NCloud::TEvAccessService::TEvAuthenticateRequest,
                            NCloud::TEvAccessService::TEvAuthenticateResponse>(
                            AccessServiceValidator,
                            Config.GetGrpcCacheSize(),
                            TDuration::MilliSeconds(Config.GetGrpcSuccessLifeTime()),
                            TDuration::MilliSeconds(Config.GetGrpcErrorLifeTime())),
                        TMailboxType::HTSwap,
                        AppData()->UserPoolId);
                }
            } else if (Config.GetAccessServiceType() == "Nebius_v1") {
                NNebiusCloud::TAccessServiceSettings settings;
                settings.Endpoint = Config.GetAccessServiceEndpoint();
                FillAccessServiceSettings(settings);
                NebiusAccessServiceValidator = Register(
                    NNebiusCloud::CreateAccessServiceV1(settings),
                    TMailboxType::HTSwap,
                    AppData()->UserPoolId);
            } else {
                Y_ABORT("Unknown AccessServiceType setting: \"%s\"", Config.GetAccessServiceType().c_str());
            }
        }

        if (Config.GetUseUserAccountService()) {
            NCloud::TUserAccountServiceSettings settings(Config.GetUserAccountServiceEndpoint(), "ydb-ticket_parser");
            if (Config.GetUseUserAccountServiceTLS()) {
                settings.CertificateRootCA = TUnbufferedFileInput(Config.GetPathToRootCA()).ReadAll();
                settings.SslTargetNameOverride = Config.GetUserAccountServiceSslTargetNameOverride();
            }
            UserAccountService = Register(CreateUserAccountService(settings), TMailboxType::HTSwap, AppData()->UserPoolId);
            if (Config.GetCacheUserAccountService()) {
                UserAccountService = Register(
                    NGrpcActorClient::CreateGrpcServiceCache<
                        NCloud::TEvUserAccountService::TEvGetUserAccountRequest,
                        NCloud::TEvUserAccountService::TEvGetUserAccountResponse>(
                        UserAccountService,
                        Config.GetGrpcCacheSize(),
                        TDuration::MilliSeconds(Config.GetGrpcSuccessLifeTime()),
                        TDuration::MilliSeconds(Config.GetGrpcErrorLifeTime())),
                    TMailboxType::HTSwap,
                    AppData()->UserPoolId);
            }
        }

        if (Config.GetUseServiceAccountService()) {
            NCloud::TServiceAccountServiceSettings settings(Config.GetServiceAccountServiceEndpoint(), "ydb-ticket_parser");
            if (Config.GetUseServiceAccountServiceTLS()) {
                settings.CertificateRootCA = TUnbufferedFileInput(Config.GetPathToRootCA()).ReadAll();
                settings.SslTargetNameOverride = Config.GetServiceAccountServiceSslTargetNameOverride();
            }
            ServiceAccountService = Register(
                NCloud::CreateServiceAccountService(settings), TMailboxType::HTSwap, AppData()->UserPoolId);
            if (Config.GetCacheServiceAccountService()) {
                ServiceAccountService = Register(
                    NGrpcActorClient::CreateGrpcServiceCache<
                        NCloud::TEvServiceAccountService::TEvGetServiceAccountRequest,
                        NCloud::TEvServiceAccountService::TEvGetServiceAccountResponse>(
                        ServiceAccountService,
                        Config.GetGrpcCacheSize(),
                        TDuration::MilliSeconds(Config.GetGrpcSuccessLifeTime()),
                        TDuration::MilliSeconds(Config.GetGrpcErrorLifeTime())),
                    TMailboxType::HTSwap,
                    AppData()->UserPoolId);
            }
        }

        if (Config.GetUseLoginProvider()) {
            UseLoginProvider = true;
        }

        if (Config.HasExternalIdpConfig()) {
            YDB_LOG_DEBUG_COMP(NKikimrServices::TICKET_PARSER, "External IdP authentication is enabled");
            ExternalIdpProvider = Register(
                CreateExternalIdpProvider(Config.GetExternalIdpConfig(), {}),
                TMailboxType::HTSwap, AppData()->UserPoolId);
        }
    }

    void InitTime() {
        RefreshPeriod = TDuration::Parse(Config.GetRefreshPeriod());
        RefreshTime = TDuration::Parse(Config.GetRefreshTime());
        MinErrorRefreshTime = TDuration::Parse(Config.GetMinErrorRefreshTime());
        MaxErrorRefreshTime = TDuration::Parse(Config.GetMaxErrorRefreshTime());
        LifeTime = TDuration::Parse(Config.GetLifeTime());
        ExpireTime = TDuration::Parse(Config.GetExpireTime());
        AsSignatureExpireTime = TDuration::Parse(Config.GetAsSignatureExpireTime());
    }

    void PassAway() override {
        if (AccessServiceValidator) {
            Send(AccessServiceValidator, new TEvents::TEvPoisonPill);
        }
        if (UserAccountService) {
            Send(UserAccountService, new TEvents::TEvPoisonPill);
        }
        if (ServiceAccountService) {
            Send(ServiceAccountService, new TEvents::TEvPoisonPill);
        }
        if (NebiusAccessServiceValidator) {
            Send(NebiusAccessServiceValidator, new TEvents::TEvPoisonPill);
        }
        if (ExternalIdpProvider) {
            Send(ExternalIdpProvider, new TEvents::TEvPoisonPill);
        }
        TBase::PassAway();
    }

    void CreateServiceTokens() const;

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() { return NKikimrServices::TActivity::TICKET_PARSER_ACTOR; }

    void Bootstrap() {
        TIntrusivePtr<NMonitoring::TDynamicCounters> ticketParserCounters = NSecurity::GetCountersForTicketParser(AppData()->Counters);
        GetDerived()->InitCounters(ticketParserCounters);

        CreateServiceTokens();

        GetDerived()->InitAuthProvider();
        if (AppData() && AppData()->DomainsInfo && AppData()->DomainsInfo->Domain) {
            DomainName = "/" + AppData()->DomainsInfo->GetDomain()->Name;
        }

        GetDerived()->InitTime();

        NActors::TMon* mon = AppData()->Mon;
        if (mon) {
            NMonitoring::TIndexMonPage* actorsMonPage = mon->RegisterIndexPage("actors", "Actors");
            mon->RegisterActorPage(actorsMonPage, "ticket_parser", "Ticket Parser", false, TActivationContext::ActorSystem(), this->SelfId());
        }

        Schedule(RefreshPeriod, new NActors::TEvents::TEvWakeup());
        TBase::Become(&TDerived::StateWork);
    }

    void StateWork(TAutoPtr<NActors::IEventHandle>& ev) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTicketParser::TEvAuthorizeTicket, Handle);
            hFunc(TEvTicketParser::TEvBulkAuthorizeTicket, Handle);
            hFunc(TEvTicketParser::TEvRefreshTicket, Handle);
            hFunc(TEvTicketParser::TEvDiscardTicket, Handle);
            hFunc(TEvTicketParser::TEvUpdateLoginSecurityState, Handle);
            hFunc(TEvTokenManager::TEvUpdateToken, Handle);
            hFunc(TEvLdapAuthProvider::TEvEnrichGroupsResponse, Handle);
            hFunc(TEvExternalIdpProvider::TEvAuthenticateResponse, Handle);
            hFunc(NCloud::TEvAccessService::TEvAuthenticateResponse, Handle);
            hFunc(NCloud::TEvAccessService::TEvBulkAuthorizeResponse, Handle);
            hFunc(NCloud::TEvUserAccountService::TEvGetUserAccountResponse, Handle);
            hFunc(NCloud::TEvServiceAccountService::TEvGetServiceAccountResponse, Handle);
            hFunc(NNebiusCloud::TEvAccessService::TEvAuthenticateResponse, Handle);
            hFunc(NNebiusCloud::TEvAccessService::TEvAuthorizeResponse, Handle);
            hFunc(NMon::TEvHttpInfo, Handle);
            cFunc(TEvents::TSystem::Wakeup, HandleRefresh);
            cFunc(TEvents::TSystem::PoisonPill, PassAway);
        }
    }

    static TString ReadFile(const TString& fileName) {
        TFileInput f(fileName);
        return f.ReadAll();
    }

    TTicketParserImpl(const TTicketParserSettings& settings)
        : Config(settings.AuthConfig)
        , CertificateChecker(settings.CertificateAuthValues)
    {}
};

template <typename TDerived>
void TTicketParserImpl<TDerived>::RefreshDeferredLoginTokens(const TInstant& now) {
    static constexpr ui32 FINISH_WAITING_FOR_LOGIN_PROVIDERS_NUM = 10;
    TVector<TString> finishWaitingForLoginProviders;
    finishWaitingForLoginProviders.reserve(FINISH_WAITING_FOR_LOGIN_PROVIDERS_NUM);
    for (const auto& [database, deferredTokens] : DeferredLoginTokens) {
        const auto& expiredTimeWaitingForLoginProvider = deferredTokens.first;
        if (expiredTimeWaitingForLoginProvider <= now) {
            finishWaitingForLoginProviders.push_back(database);
            for (const TString& key : deferredTokens.second) {
                auto& userTokens = GetDerived()->GetUserTokens();
                auto it = userTokens.find(key);
                if (it == userTokens.end()) {
                    continue;
                }
                auto& record = it->second;
                SetError(key, record, {.Message = "Login state is not available", .Retryable = false});
                CounterTicketsLogin->Inc();
                Respond(record);
            }
        }
    }
    for (size_t i = 0; i < finishWaitingForLoginProviders.size() && i < FINISH_WAITING_FOR_LOGIN_PROVIDERS_NUM; ++i) {
        const TString& key = finishWaitingForLoginProviders[i];
        DeferredLoginTokens.erase(key);
    }
    if (!finishWaitingForLoginProviders.empty()) {
        YDB_LOG_TRACE_COMP(NKikimrServices::TICKET_PARSER, "Finish waiting for login providers",
            {"databaseCount", finishWaitingForLoginProviders.size()},
            {"databases", JoinSeq(", ", finishWaitingForLoginProviders)}
        );
    }
}

template <typename TDerived>
void TTicketParserImpl<TDerived>::CreateServiceTokens() const {
    if (Config.HasAccessServiceTokenName() && Config.GetTokenManager().GetEnable()) {
        YDB_LOG_TRACE_COMP(NKikimrServices::TICKET_PARSER, "Send EvSubscribeUpdateToken to service token manager");
        Send(MakeTokenManagerID(), new TEvTokenManager::TEvSubscribeUpdateToken(Config.GetAccessServiceTokenName()));
    }
}

template <typename TDerived>
void TTicketParserImpl<TDerived>::Handle(TEvTokenManager::TEvUpdateToken::TPtr& ev) {
    constexpr auto convertStatusCode = [] (const TEvTokenManager::TStatus::ECode& code) {
        switch (code) {
        case TEvTokenManager::TStatus::ECode::SUCCESS: return "Success";
        case TEvTokenManager::TStatus::ECode::NOT_READY: return "Not ready";
        case TEvTokenManager::TStatus::ECode::ERROR: return "Error";
        }
    };

    YDB_LOG_TRACE_COMP(NKikimrServices::TICKET_PARSER, "Handle TEvTokenManager::TEvUpdateToken",
        {"id", ev->Get()->Id},
        {"statusCode", convertStatusCode(ev->Get()->Status.Code)},
        {"statusMessage", ev->Get()->Status.Message},
        {"token", MaskTicket(ev->Get()->Token)}
    );
    if (ev->Get()->Status.Code == TEvTokenManager::TStatus::ECode::SUCCESS) {
        ServiceTokens[ev->Get()->Id] = ev->Get()->Token;
    } else {
        YDB_LOG_ERROR_COMP(NKikimrServices::TICKET_PARSER, "Failed to update service token",
            {"id", ev->Get()->Id},
            {"statusCode", convertStatusCode(ev->Get()->Status.Code)},
            {"statusMessage", ev->Get()->Status.Message},
            {"token", MaskTicket(ev->Get()->Token)}
        );
    }
}

template <typename TDerived>
bool TTicketParserImpl<TDerived>::IsRetryableBulkAuthorizeError(const NYdbGrpc::TGrpcStatus& status) {
    switch (status.GRpcStatusCode) {
    case grpc::StatusCode::PERMISSION_DENIED:
    case grpc::StatusCode::INVALID_ARGUMENT:
    case grpc::StatusCode::NOT_FOUND:
        return false;
    }
    return true;
}

}
