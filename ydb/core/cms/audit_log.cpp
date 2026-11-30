#include "audit_log.h"
#include "http_dump.h"

#include <ydb/library/services/services.pb.h>

#include <ydb/library/actors/core/log.h>

#include <util/string/builder.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::CMS

namespace NKikimr::NCms {

void AuditLog(const TString& component, const TString& message, const TActorContext& ctx) {
    YDB_LOG_NOTICE_CTX(ctx, message,
        {"marker", "AuditLog"},
        {"component", component});
}

void AuditLog(const TString& component, const IEventBase* request, const IEventBase* response, const TActorContext& ctx) {
    const TString message = TStringBuilder() << "Reply"
        << ": request# " << request->ToString()
        << ", response# " << response->ToString();

    AuditLog(component, message, ctx);
}

void AuditLog(const TString& component, NMon::TEvHttpInfo::TPtr& request, const TString& response, const TActorContext& ctx) {
    const auto& r = request->Get()->Request;

    if (IsConsoleConfigRequest(r.GetPathInfo())) {
        constexpr TStringBuf statusPrefix = "HTTP/1.1 ";
        const TStringBuf status = response.StartsWith(statusPrefix)
            ? TStringBuf(response).SubStr(statusPrefix.size(), 3)
            : TStringBuf();
        YDB_LOG_NOTICE_CTX(ctx, "Reply",
            {"marker", "AuditLog"},
            {"component", component},
            {"method", r.GetMethod()},
            {"path", r.GetPathInfo()},
            {"addr", r.GetRemoteAddr()},
            {"status", status});
        return;
    }

    const TString requestStr = TStringBuilder() << "{"
        << " method: " << r.GetMethod()
        << " path: " << r.GetPath()
        << " addr: " << r.GetRemoteAddr()
        << " body: " << r.GetPostContent()
        << " }";

    const TString message = TStringBuilder() << "Reply"
        << ": request# " << requestStr.Quote()
        << ", response# " << response.Quote();

    AuditLog(component, message, ctx);
}

} // namespace NKikimr::NCms
