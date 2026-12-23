#include "scheme_cache.h"

#include <ydb/core/scheme/scheme_tabledefs.h>
#include <ydb/library/actors/async/wait_for_event.h>

#include <util/string/builder.h>

namespace NKikimr::NReplication::NSchemeEvents {

namespace {

using TNavigate = NSchemeCache::TSchemeCacheNavigate;
using TPathEntry = ISchemeCacheClient::TPathEntry;

enum class EFreshness {
    Cached,
    Synced,
};

NActors::async<std::optional<TPathEntry>> NavigatePath(TPathId pathId, EFreshness freshness) {
    auto navigate = MakeHolder<TNavigate>();
    auto& entry = navigate->ResultSet.emplace_back();
    entry.TableId = TTableId(pathId);
    entry.RequestType = TPathEntry::ERequestType::ByTableId;
    entry.Operation = TNavigate::OpPath;
    entry.ShowPrivatePath = true;
    entry.SyncVersion = freshness == EFreshness::Synced;

    auto reply = co_await NActors::ActorRequest<TEvTxProxySchemeCache::TEvNavigateKeySetResult>(
        MakeSchemeCacheID(),
        new TEvTxProxySchemeCache::TEvNavigateKeySet(navigate.Release()));

    auto& resultSet = reply->Get()->Request->ResultSet;
    if (resultSet.empty()) {
        co_return std::nullopt;
    }
    co_return std::move(resultSet.front());
}

bool IsPathMissing(const TPathEntry& entry) {
    return entry.Status == TNavigate::EStatus::PathErrorUnknown
        || entry.Status == TNavigate::EStatus::RootUnknown;
}

ui64 GetGeneralVersion(const TPathEntry& entry) {
    return entry.Self ? entry.Self->Info.GetVersion().GetGeneralVersion() : 0;
}

bool IsFresh(const TPathEntry& entry, ui64 minVersion) {
    return entry.Status == TNavigate::EStatus::Ok && GetGeneralVersion(entry) >= minVersion;
}

ISchemeCacheClient::TDescribePathResult MakeDescribePathResult(std::optional<TPathEntry> entry, ui64 minVersion) {
    if (!entry) {
        return TError{Ydb::StatusIds::INTERNAL_ERROR, "SchemeCache returned no entries"};
    }
    if (IsPathMissing(*entry)) {
        return std::optional<TPathEntry>();
    }
    if (entry->Status != TNavigate::EStatus::Ok) {
        return TError{
            Ydb::StatusIds::UNAVAILABLE,
            TStringBuilder() << "SchemeCache cannot resolve the path: " << entry->Status,
        };
    }
    if (const ui64 version = GetGeneralVersion(*entry); version < minVersion) {
        return TError{
            Ydb::StatusIds::UNAVAILABLE,
            TStringBuilder() << "SchemeCache has version " << version << ", expected at least " << minVersion,
        };
    }
    return entry;
}

}

NActors::async<ISchemeCacheClient::TDescribePathResult> TSchemeCacheClient::DescribePath(
    TPathId pathId,
    ui64 minVersion) const
{
    auto entry = co_await NavigatePath(pathId, EFreshness::Cached);
    if (!entry || !IsFresh(*entry, minVersion)) {
        entry = co_await NavigatePath(pathId, EFreshness::Synced);
    }
    co_return MakeDescribePathResult(std::move(entry), minVersion);
}

}
