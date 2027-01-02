#include "audit.h"
#include "audit_denylist.h"

#include <ydb/core/audit/audit_log.h>
#include <ydb/core/audit/audit_config/audit_config.h>
#include <ydb/core/base/appdata.h>
#include <ydb/core/util/address_classifier.h>
#include <ydb/library/aclib/aclib.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/net/source_address.h>

#include <library/cpp/cgiparam/cgiparam.h>
#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/writer/json.h>

#include <util/generic/hash_set.h>
#include <util/generic/size_literals.h>
#include <util/generic/string.h>
#include <util/stream/str.h>
#include <util/string/cast.h>

#include <limits>

namespace NMonitoring::NAudit {

namespace {
    const TString MONITORING_COMPONENT_NAME = "monitoring";
    const TString DEFAULT_OPERATION = "HTTP REQUEST";
    const TString EMPTY_VALUE = "{none}";
    const TString X_FORWARDED_FOR_HEADER = "X-Forwarded-For";
    const TStringBuf TRUNCATED_SUFFIX = "**TRUNCATED_BY_YDB**";
    const TString REASON_EXECUTE = "Execute";
    constexpr TStringBuf TABLET_DB_PATH = "/tablets/db";

    // audit event has limit of 4 MB, but we limit body size to 2 MB
    const size_t MAX_AUDIT_BODY_SIZE = 2_MB - TRUNCATED_SUFFIX.size();

    const NJson::TJsonReaderConfig JSON_READER_CONFIG = [] {
        NJson::TJsonReaderConfig config;
        config.MaxDepth = 3;
        return config;
    }();

    ERequestStatus GetStatus(const NHttp::THttpOutgoingResponsePtr response) {
        auto status = response.Get()->Status;
        if (status.StartsWith("2")) {
            return ERequestStatus::Success;
        } else if (status.StartsWith("3")) {
            return ERequestStatus::Process;
        }

        return ERequestStatus::Error;
    }

    TString ToString(const ERequestStatus value) {
        switch (value) {
            case ERequestStatus::Success: return "SUCCESS";
            case ERequestStatus::Process: return "IN-PROCESS";
            case ERequestStatus::Error: return "ERROR";
        }
        return EMPTY_VALUE;
    }

    TString GetReason(const NHttp::THttpOutgoingResponsePtr& response) {
        TStringBuilder reason;
        reason << response.Get()->Status << " " << response.Get()->Message;
        return reason;
    }

    TString TabletAuditParams(const TCgiParameters& cgi) {
        TStringBuilder result;
        for (TStringBuf name : {"TabletID", "TableID", "FollowerID", "KillTabletID", "RestartTabletID", "SsId"}) {
            TStringBuf value = cgi.Get(name);
            const bool hex = value.SkipPrefix("0x");
            ui64 id;
            if (!(hex ? TryIntFromString<16>(value, id) : TryFromString(value, id))) {
                continue;
            }
            // The proxy and viewer parse follower and table IDs as decimal ui32.
            if ((name == "TableID" || name == "FollowerID") && (hex || id > std::numeric_limits<ui32>::max())) {
                continue;
            }
            if (result) {
                result << '&';
            }
            result << name << '=' << id;
        }
        return result;
    }

    TString BoundedTabletAuditParams(TStringBuf body) {
        // Rejected requests need only complete fields within the existing audit byte limit.
        auto rest = body.Head(MAX_AUDIT_BODY_SIZE);
        size_t bytes = 0;
        for (size_t i = 0; i < 1024 && rest; ++i) {
            const auto field = rest.NextTok('&');
            if (!rest.IsInited()) {
                if (body.size() <= MAX_AUDIT_BODY_SIZE) {
                    bytes = body.size();
                }
                break;
            }
            bytes += field.size() + 1;
        }
        return TabletAuditParams(TCgiParameters(body.Head(bytes)));
    }

    inline TUrlMatcher CreateDenylistMatcher() {
        TUrlMatcher policy;
        for (const auto& pattern : AUDIT_DENYLIST) {
            policy.AddPattern(pattern);
        }
        return policy;
    }
}

TString ExtractAuditBody(const NHttp::THttpRequest& request) {
    TStringStream maskedBody;
    TStringBuf body = request.Body;
    // POST /login authenticates with the top-level JSON password.
    if (!body.empty() &&
        request.Method == "POST" &&
        request.GetURI() == "/login" &&
        NHttp::THeaders(request.Headers).Get("Content-Type").Before(';') == "application/json" &&
        !body.Contains('\0') // NJson treats a literal NUL as end-of-input.
    ) {
        NJson::TJsonValue json;
        const bool parsed = NJson::ReadJsonTree(body, &JSON_READER_CONFIG, &json);
        if (parsed && json.Has("password")) {
            json["password"] = "***";
            NJsonWriter::TBuf writer(NJsonWriter::HEM_UNSAFE, &maskedBody);
            try {
                writer.WriteJsonValue(&json, false, PREC_AUTO_KEEP_FLOAT);
            } catch (const NJsonWriter::TError&) {
                YDB_LOG_WARN_COMP(NActorsServices::HTTP, "Failed to serialize masked POST /login body for audit");
                // An empty result omits the body from both audit phases.
                return {};
            }
            body = maskedBody.Str();
        }
    }
    if (body.size() > MAX_AUDIT_BODY_SIZE) {
        return TStringBuilder() << body.Head(MAX_AUDIT_BODY_SIZE) << TRUNCATED_SUFFIX;
    }
    return TString(body);
}

TString ExtractRemoteAddress(const NHttp::THttpIncomingRequest* request) {
    if (!request) {
        return {};
    }
    NHttp::THeaders headers(request->Headers);

    TString remoteAddress = ToString(headers.Get(X_FORWARDED_FOR_HEADER).Before(',')); // Get the first address in the list
    if (remoteAddress.empty()) {
        remoteAddress = NKikimr::NAddressClassifier::ExtractAddress(request->Address->ToString());
    }
    return remoteAddress;
}

TString ExtractRemoteAddress(const IMonHttpRequest& request) {
    TString remoteAddress = NKikimr::NNet::ExtractFirstForwardedForAddress(request.GetHeader(X_FORWARDED_FOR_HEADER));
    if (remoteAddress.empty()) {
        remoteAddress = NKikimr::NAddressClassifier::ExtractAddress(request.GetRemoteAddr());
    }
    return remoteAddress;
}

bool TAuditCtx::AuditEnabled(NKikimrConfig::TAuditConfig::TLogClassConfig::ELogPhase logPhase, NACLibProto::ESubjectType subjectType)
{
    if (NKikimr::HasAppData()) {
        return NKikimr::AppData()->AuditConfig.EnableLogging(NKikimrConfig::TAuditConfig::TLogClassConfig::ClusterAdmin,
                                                             logPhase, subjectType);
    }
    return false;
}

bool TAuditCtx::AuditableRequest(const NHttp::THttpIncomingRequestPtr& request) const {
    // modifying methods are always audited
    const TString method(request->Method);
    static const THashSet<TString> MODIFYING_METHODS = {"POST", "PUT", "DELETE"};
    if (MODIFYING_METHODS.contains(method)) {
        return true;
    }

    // OPTIONS are not audited
    if (method == "OPTIONS") {
        return false;
    }

    // skip audit for URLs from denylist
    static auto DENYLIST_MATCHER = CreateDenylistMatcher();
    if (DENYLIST_MATCHER.Match(request->URL)) {
        return false;
    }

    return true;
}

void TAuditCtx::InitAudit(const NHttp::TEvHttpProxy::TEvHttpIncomingRequest::TPtr& ev, bool needAudit) {
    if (!(Auditable = needAudit)) {
        return;
    }

    const auto& request = ev->Get()->Request;
    if (!(Auditable = AuditableRequest(request))) {
        return;
    }

    RemoteAddress = ExtractRemoteAddress(request.Get());
    Method = TString(request->Method);
    Url = TString(request->URL.Before('?'));
    // The tablet viewer supplies the filtered fields after the authorization decision.
    if (Url != TABLET_DB_PATH) {
        Params = ToString(request->URL.After('?'));
        Body = ExtractAuditBody(*request);
    }
}

void TAuditCtx::AddAuditLogParts(const TAuditParts& parts) {
    if (!Auditable) {
        return;
    }
    for (const auto& [name, value] : parts) {
        if (name == "subject") {
            Subject = value;
        } else if (name == "sanitized_token") {
            SanitizedToken = value;
        } else if (name == "cloud_id") {
            CloudId = value;
        } else if (name == "folder_id") {
            FolderId = value;
        } else if (name == "resource_id") {
            ResourceId = value;
        }
    }
}

void TAuditCtx::SetSubjectType(NACLibProto::ESubjectType subjectType) {
    SubjectType = subjectType;
}

void TAuditCtx::LogAudit(ERequestStatus status, const TString& reason, NKikimrConfig::TAuditConfig::TLogClassConfig::ELogPhase logPhase) {
    if (!Auditable || !AuditEnabled(logPhase, SubjectType)) {
        return;
    }

    AUDIT_LOG(
        AUDIT_PART("component", MONITORING_COMPONENT_NAME);
        AUDIT_PART("remote_address", (!RemoteAddress.empty() ? RemoteAddress : EMPTY_VALUE));
        AUDIT_PART("operation", DEFAULT_OPERATION);
        AUDIT_PART("method", (!Method.empty() ? Method : EMPTY_VALUE));
        AUDIT_PART("url", (!Url.empty() ? Url : EMPTY_VALUE));
        AUDIT_PART("params", Params);
        AUDIT_PART("body", Body);
        AUDIT_PART("cloud_id", CloudId);
        AUDIT_PART("folder_id", FolderId);
        AUDIT_PART("resource_id", ResourceId);
        AUDIT_PART("subject", (!Subject.empty() ? Subject : EMPTY_VALUE));
        AUDIT_PART("sanitized_token", (!SanitizedToken.empty() ? SanitizedToken : EMPTY_VALUE));
        AUDIT_PART("status", ToString(status));
        AUDIT_PART("reason", reason, !reason.empty());
    );
}

void TAuditCtx::LogOnReceived(const IMonHttpRequest& request, bool authorized) {
    using TLogClass = NKikimrConfig::TAuditConfig::TLogClassConfig;
    if (Auditable && Url == TABLET_DB_PATH && NKikimr::NAudit::AUDIT_LOG_ENABLED.load() &&
        (AuditEnabled(TLogClass::Received, SubjectType) || AuditEnabled(TLogClass::Completed, SubjectType)))
    {
        // The proxy shares these cached parameters and handles actions beyond the viewer's field limit.
        Params = authorized ? TabletAuditParams(request.GetParams()) : BoundedTabletAuditParams(request.GetUri().After('?'));
        if (Method == "POST" && request.GetHeader("Content-Type").Before(';') == "application/x-www-form-urlencoded") {
            Body = authorized ? TabletAuditParams(request.GetPostParams()) : BoundedTabletAuditParams(request.GetPostContent());
        }
    }
    LogOnReceived();
}

void TAuditCtx::LogOnReceived() {
    LogAudit(ERequestStatus::Process, REASON_EXECUTE, NKikimrConfig::TAuditConfig::TLogClassConfig::Received);
}

void TAuditCtx::LogOnCompleted(const NHttp::THttpOutgoingResponsePtr& response) {
    auto status = GetStatus(response);
    auto reason = GetReason(response);
    LogAudit(status, reason, NKikimrConfig::TAuditConfig::TLogClassConfig::Completed);
}

}
