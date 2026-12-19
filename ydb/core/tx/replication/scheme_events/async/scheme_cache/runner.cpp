#include "actions.h"

#include <ydb/core/base/path.h>
#include <ydb/core/scheme/scheme_tabledefs.h>
#include <ydb/library/actors/async/sleep.h>
#include <ydb/library/actors/async/timeout.h>
#include <ydb/library/actors/async/wait_for_event.h>

#include <util/generic/ptr.h>
#include <util/string/builder.h>

namespace NKikimr::NReplication::NSchemeEvents::NAsync {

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
    entry.Operation = request.Operation;
    entry.ShowPrivatePath = true;
    entry.SyncVersion = forceSyncVersion || request.SyncVersion;
    return MakeHolder<TEvTxProxySchemeCache::TEvNavigateKeySet>(navigate.Release());
}

TSchemeCache::TDescribePath::TResponse BuildDescribeResponse(
    NSchemeCache::TSchemeCacheNavigate::TEntry entry,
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
    response.Entry = std::move(entry);
    return response;
}

NActors::async<TSchemeCache::TDescribePath::TResult> ExecuteDescribePathAttempts(
    const TSchemeCache::TDescribePath::TRequest& request,
    const TRetryPolicy& retryPolicy,
    TString& lastRetryReason)
{
    bool forceSyncVersion = false;

    for (ui32 attempt = 1; ; ++attempt) {
        auto reply = co_await NActors::ActorRequest<TEvTxProxySchemeCache::TEvNavigateKeySetResult>(
            MakeSchemeCacheID(),
            MakeNavigateRequest(request, forceSyncVersion).Release());

        if (!reply || !reply->Get()->Request || reply->Get()->Request->ResultSet.empty()) {
            co_return TError{
                .Reason = "SchemeCache returned empty ResultSet",
                .Retriable = false,
            };
        }

        auto& entry = reply->Get()->Request->ResultSet.front();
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
                    co_return TError{.Reason = lastRetryReason, .Retriable = true};
                }
                if (const TDuration delay = retryPolicy.ComputeDelay(attempt); delay > TDuration::Zero()) {
                    co_await NActors::AsyncSleepFor(delay);
                }
                continue;
            }
            co_return BuildDescribeResponse(std::move(entry), request, generalVersion);
        }

        if (IsNotFoundNavigateStatus(entry.Status)) {
            if (!forceSyncVersion && !request.SyncVersion && retryPolicy.HasNextAttempt(attempt)) {
                forceSyncVersion = true;
                lastRetryReason = TStringBuilder()
                    << "Path not found in SchemeCache before sync refresh: status=" << entry.Status;
                continue;
            }
            co_return TNotFound{
                .Reason = TStringBuilder() << "Path not found in SchemeCache: status=" << entry.Status,
            };
        }

        if (IsTransientNavigateStatus(entry.Status)) {
            lastRetryReason = TStringBuilder()
                << "Transient SchemeCache error: status=" << entry.Status;
            if (!retryPolicy.HasNextAttempt(attempt)) {
                co_return TError{.Reason = lastRetryReason, .Retriable = true};
            }
            if (const TDuration delay = retryPolicy.ComputeDelay(attempt); delay > TDuration::Zero()) {
                co_await NActors::AsyncSleepFor(delay);
            }
            continue;
        }

        co_return TError{
            .Reason = TStringBuilder() << "SchemeCache::DescribePath failed: status=" << entry.Status,
            .Retriable = false,
        };
    }
}

}

NActors::async<TSchemeCache::TDescribePath::TResult> TSchemeCache::TDescribePath::ExecuteAction(
    TRequest request,
    TRetryPolicy retryPolicy)
{
    if (!request.PathId && request.Path.empty()) {
        co_return TError{
            .Reason = "SchemeCache::DescribePath requires PathId or Path",
            .Retriable = false,
        };
    }

    if (!retryPolicy.HasNextAttempt(0)) {
        co_return TError{
            .Reason = "SchemeCache::DescribePath retry policy allows zero attempts",
            .Retriable = false,
        };
    }

    if (retryPolicy.TotalTimeout == TDuration::Zero()) {
        co_return TTimeout{
            .Reason = "Timed out before SchemeCache::DescribePath attempt",
        };
    }

    TString lastRetryReason;
    auto outcome = co_await NActors::WithTimeout(
        retryPolicy.TotalTimeout,
        ExecuteDescribePathAttempts(request, retryPolicy, lastRetryReason));
    if (!outcome) {
        co_return TTimeout{
            .Reason = lastRetryReason.empty()
                ? TString("Timed out waiting for SchemeCache::DescribePath reply")
                : lastRetryReason,
        };
    }

    co_return std::move(*outcome);
}

}
