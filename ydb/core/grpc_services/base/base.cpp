#include "base.h"

#include <ydb/core/base/appdata.h>

namespace NKikimr::NGRpcService {

TString DatabaseFromDomain(const TAppData* appdata) {
    auto dinfo = appdata->DomainsInfo;
    if (!dinfo)
        ythrow yexception() << "Invalid DomainsInfo ptr";
    if (!dinfo->Domain)
        ythrow yexception() << "No Domain defined";

    return TString("/") + dinfo->GetDomain()->Name;
}

void IRequestProxyCtx::CountRequestPaths() const {
    if (const auto database = GetPeerMetaValues(NYdb::YDB_DATABASE_HEADER)) {
        CountDatabasePath(CGIUnescapeRet(*database));
    }
    CountRequestBodyPaths();
}

void IRequestProxyCtx::CountDatabasePath(TStringBuf path) const {
    if (!RelativeDatabaseCounted_ && !path.empty() && !path.StartsWith('/')) {
        if (auto* counters = GetRequestCounters()) {
            counters->CountRelativeDatabase();
            RelativeDatabaseCounted_ = true;
        }
    }
}

void IRequestProxyCtx::CountResourcePath(TStringBuf path) const {
    if (!RelativeResourceCounted_ && !path.empty() && !path.StartsWith('/')) {
        if (auto* counters = GetRequestCounters()) {
            counters->CountRelativeResource();
            RelativeResourceCounted_ = true;
        }
    }
}

} // namespace NKikimr::NGRpcService
