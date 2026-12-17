#include "actions.h"

#include <ydb/core/base/path.h>
#include <ydb/core/scheme/scheme_tabledefs.h>

#include <util/string/builder.h>

namespace NKikimr::NSchemeObjectEvents::NCoro {

namespace {

bool IsTransientNavigateStatus(NSchemeCache::TSchemeCacheNavigate::EStatus status) {
    using EStatus = NSchemeCache::TSchemeCacheNavigate::EStatus;
    switch (status) {
        case EStatus::LookupError:
        case EStatus::RedirectLookupError:
        case EStatus::TableCreationNotComplete:
            return true;
        default:
            return false;
    }
}

bool IsNotFoundNavigateStatus(NSchemeCache::TSchemeCacheNavigate::EStatus status) {
    using EStatus = NSchemeCache::TSchemeCacheNavigate::EStatus;
    return status == EStatus::PathErrorUnknown || status == EStatus::RootUnknown;
}

THolder<TEvTxProxySchemeCache::TEvNavigateKeySet> MakeNavigateRequest(
    const TSchemeCache::TDescribePath::TRequest& request,
    bool forceSyncVersion)
{
    auto navigate = MakeHolder<NSchemeCache::TSchemeCacheNavigate>();
    auto& entry = navigate->ResultSet.emplace_back();
    if (request.PathId) {
        entry.TableId = TTableId(request.PathId);
        entry.RequestType = NSchemeCache::TSchemeCacheNavigate::TEntry::ERequestType::ByTableId;
    } else {
        entry.Path = SplitPath(request.Path);
        entry.RequestType = NSchemeCache::TSchemeCacheNavigate::TEntry::ERequestType::ByPath;
    }
    entry.Operation = NSchemeCache::TSchemeCacheNavigate::OpPath;
    entry.ShowPrivatePath = true;
    entry.SyncVersion = forceSyncVersion || request.SyncVersion;
    return MakeHolder<TEvTxProxySchemeCache::TEvNavigateKeySet>(navigate.Release());
}

TSchemeCache::TDescribePath::TResponse ExtractDescribeResponse(
    const NSchemeCache::TSchemeCacheNavigate::TEntry& entry,
    const TSchemeCache::TDescribePath::TRequest& request,
    ui64 generalVersion)
{
    TSchemeCache::TDescribePath::TResponse response;
    if (entry.Self) {
        response.PathId = TPathId(
            entry.Self->Info.GetSchemeshardId(),
            entry.Self->Info.GetPathId());
    } else if (entry.TableId.PathId) {
        response.PathId = entry.TableId.PathId;
    } else {
        response.PathId = request.PathId;
    }
    response.Path = !entry.Path.empty() ? CanonizePath(entry.Path) : request.Path;
    response.GeneralVersion = generalVersion;
    response.Kind = entry.Kind;
    if (entry.ResourcePoolInfo) {
        response.ResourcePool = entry.ResourcePoolInfo->Description;
    }
    if (entry.PQGroupInfo) {
        response.PersQueueGroup = entry.PQGroupInfo->Description;
    }
    return response;
}

}

TSchemeCache::TDescribePath::TResult TSchemeCache::TDescribePath::ExecuteAction(
    const TRequest& request,
    TCoroRuntime& runtime,
    const TRetryPolicy& retryPolicy)
{
    if (!request.PathId && request.Path.empty()) {
        return TError{
            .Reason = "SchemeCache::DescribePath requires PathId or Path",
            .Retriable = false,
        };
    }

    if (!retryPolicy.HasNextAttempt(0)) {
        return TError{
            .Reason = "SchemeCache::DescribePath retry policy allows zero attempts",
            .Retriable = false,
        };
    }

    const TMonotonic deadline = runtime.GetMonotonic() + retryPolicy.TotalTimeout;
    bool forceSyncVersion = false;
    TString lastRetryReason;

    for (ui32 attempt = 1; ; ++attempt) {
        if (runtime.GetMonotonic() >= deadline) {
            return TTimeout{
                .Reason = lastRetryReason.empty()
                    ? TString("Timed out before SchemeCache::DescribePath attempt")
                    : lastRetryReason,
            };
        }

        const ui64 cookie = runtime.AllocateCookie();
        runtime.SendEvent(
            MakeSchemeCacheID(),
            MakeNavigateRequest(request, forceSyncVersion),
            0,
            cookie);

        auto reply = runtime.WaitForReply<TEvTxProxySchemeCache::TEvNavigateKeySetResult>(cookie, deadline);
        if (!reply) {
            return TTimeout{.Reason = "Timed out waiting for SchemeCache::DescribePath reply"};
        }

        if (!reply->Get()->Request || reply->Get()->Request->ResultSet.empty()) {
            return TError{
                .Reason = "SchemeCache returned empty ResultSet",
                .Retriable = false,
            };
        }

        const auto& entry = reply->Get()->Request->ResultSet.front();
        if (entry.Status == NSchemeCache::TSchemeCacheNavigate::EStatus::Ok) {
            const ui64 generalVersion = entry.Self
                ? entry.Self->Info.GetVersion().GetGeneralVersion()
                : 0;
            if (request.MinVersion > 0 && generalVersion < request.MinVersion) {
                forceSyncVersion = true;
                lastRetryReason = TStringBuilder()
                    << "SchemeCache version " << generalVersion
                    << " is older than required MinVersion " << request.MinVersion;
                if (!retryPolicy.HasNextAttempt(attempt)) {
                    return TError{.Reason = lastRetryReason, .Retriable = true};
                }
                const TMonotonic wakeTime = runtime.GetMonotonic() + retryPolicy.ComputeDelay(attempt);
                if (wakeTime >= deadline) {
                    return TTimeout{.Reason = lastRetryReason};
                }
                runtime.SleepUntil(wakeTime);
                continue;
            }
            return ExtractDescribeResponse(entry, request, generalVersion);
        }

        if (IsNotFoundNavigateStatus(entry.Status)) {
            if (!forceSyncVersion && !request.SyncVersion && retryPolicy.HasNextAttempt(attempt)) {
                forceSyncVersion = true;
                lastRetryReason = TStringBuilder()
                    << "Path not found in SchemeCache before sync refresh: status=" << entry.Status;
                continue;
            }
            return TNotFound{
                .Reason = TStringBuilder() << "Path not found in SchemeCache: status=" << entry.Status,
            };
        }

        if (IsTransientNavigateStatus(entry.Status)) {
            lastRetryReason = TStringBuilder()
                << "Transient SchemeCache error: status=" << entry.Status;
            if (!retryPolicy.HasNextAttempt(attempt)) {
                return TError{.Reason = lastRetryReason, .Retriable = true};
            }
            const TMonotonic wakeTime = runtime.GetMonotonic() + retryPolicy.ComputeDelay(attempt);
            if (wakeTime >= deadline) {
                return TTimeout{.Reason = lastRetryReason};
            }
            runtime.SleepUntil(wakeTime);
            continue;
        }

        return TError{
            .Reason = TStringBuilder() << "SchemeCache::DescribePath failed: status=" << entry.Status,
            .Retriable = false,
        };
    }
}

}
