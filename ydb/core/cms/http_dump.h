#pragma once

#include <util/generic/string.h>
#include <util/generic/strbuf.h>

namespace NMonitoring {
    struct IMonHttpRequest;
}

namespace NKikimr::NCms {

inline constexpr char CONSOLE_LOG_API_PATH[] = "/api/json/console/log";
inline constexpr char CONFIG_ITEMS_API_PATH[] = "/api/json/configitems";

bool IsHiddenHeader(const TString& headerName);
bool IsConsoleConfigRequest(TStringBuf path);

TString DumpRequest(const NMonitoring::IMonHttpRequest& request);

} // namespace NKikimr::NCms
