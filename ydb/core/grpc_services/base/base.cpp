#include "base.h"

#include <google/rpc/status.pb.h>

namespace NKikimr::NGRpcService {

std::optional<NYql::TIssue> TryGetGrpcIssue(grpc::StatusCode code, const TString& details) {
    google::rpc::Status status;
    if (details.empty() || !status.ParseFromString(details) || status.code() != code) {
        return std::nullopt;
    }
    Ydb::Issue::IssueMessage issue;
    for (const auto& detail : status.details()) {
        if (detail.UnpackTo(&issue)) {
            return NYql::IssueFromMessage(issue);
        }
    }
    return NYql::TIssue(status.message());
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
