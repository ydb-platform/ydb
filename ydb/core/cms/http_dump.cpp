#include "http_dump.h"

#include <library/cpp/monlib/service/mon_service_http_request.h>

#include <util/string/builder.h>

namespace NKikimr::NCms {

bool IsHiddenHeader(const TString& headerName) {
    return stricmp(headerName.data(), "Authorization") == 0
        || stricmp(headerName.data(), "X-Ya-Service-Ticket") == 0
        || stricmp(headerName.data(), "Session_id") == 0;
}

bool IsConsoleConfigRequest(TStringBuf path) {
    return path.StartsWith("/api/console/") || path == CONFIG_ITEMS_API_PATH || path == CONSOLE_LOG_API_PATH;
}

TString DumpRequest(const NMonitoring::IMonHttpRequest& request) {
    if (IsConsoleConfigRequest(request.GetPathInfo())) {
        return TStringBuilder() << "{ Method: " << request.GetMethod() << " Path: " << request.GetPathInfo() << " }";
    }

    TStringBuilder result;
    result << "{";

    result << " Method: " << request.GetMethod()
           << " Uri: " << request.GetUri();

    result << " Headers {";
    for (const auto& header : request.GetHeaders()) {
        if (IsHiddenHeader(header.Name())) {
            continue;
        }

        result << " " << header.ToString();
    }
    result << " }";

    result << " Body: " << request.GetPostContent().Head(1000);

    result << " }";
    return result;
}

} // namespace NKikimr::NCms
