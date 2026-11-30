#include "global_write_txs.h"

#include <util/generic/algorithm.h>
#include <util/system/yassert.h>

#include <utility>

namespace NKikimr::NReplication::NController {

namespace {

std::optional<TOpenWriteTx> FindWriteTxForVersion(
    const TMap<TRowVersion, ui64>& versionToWriteTxId,
    const TRowVersion& version)
{
    const auto it = versionToWriteTxId.lower_bound(version);
    if (it == versionToWriteTxId.end()) {
        return std::nullopt;
    }
    return TOpenWriteTx{.WriteTxId = it->second, .Version = it->first};
}

std::optional<TOpenWriteTx> FindWriteTxEndingAt(
    const TMap<TRowVersion, ui64>& versionToWriteTxId,
    const TRowVersion& version)
{
    const auto it = versionToWriteTxId.find(version);
    if (it == versionToWriteTxId.end()) {
        return std::nullopt;
    }
    return TOpenWriteTx{.WriteTxId = it->second, .Version = it->first};
}

bool CanExtendLastWriteTx(
    const TMap<TRowVersion, ui64>& versionToWriteTxId,
    const TRowVersion& joinVersion,
    ui64 committingWriteTxId)
{
    const auto& [lastVersion, lastWriteTxId] = *versionToWriteTxId.rbegin();
    return lastVersion > joinVersion && lastWriteTxId != committingWriteTxId;
}

bool CrossesBoundary(
    const TVector<TRowVersion>& boundaryVersions,
    const TRowVersion& from,
    const TRowVersion& to)
{
    return AnyOf(boundaryVersions, [&](const TRowVersion& boundary) {
        return from <= boundary && boundary < to;
    });
}

}

TGlobalWriteTxs::TGlobalWriteTxs(
    const TGlobalWriteTxsConfig& config,
    TWriteTxIdPool::TPtr writeTxIdPool)
    : TGlobalWriteTxs(config, std::move(writeTxIdPool), {})
{
}

TGlobalWriteTxs::TGlobalWriteTxs(
    const TGlobalWriteTxsConfig& config,
    TWriteTxIdPool::TPtr writeTxIdPool,
    TMap<TRowVersion, ui64> versionToWriteTxId)
    : Config(config)
    , WriteTxIdPool(std::move(writeTxIdPool))
    , VersionToWriteTxId(std::move(versionToWriteTxId))
{
    Y_ABORT_UNLESS(Config.MaxOpenWriteTxs > 0);
}

TWriteTxAssignment TGlobalWriteTxs::AssignTableWriteTxs(
    const TPendingWriteVersions& pendingVersions,
    const TVector<TRowVersion>& boundaryVersions,
    bool matchLaterWriteTx)
{
    TWriteTxAssignment result;
    for (const auto& [version, _] : pendingVersions) {
        const auto writeTx = FindOrOpenTableWriteTx(version, matchLaterWriteTx);
        if (writeTx) {
            result.PendingVersionToWriteTxId.emplace(version, writeTx->WriteTxId);
            continue;
        }

        if (VersionToWriteTxId.size() < Config.MaxOpenWriteTxs) {
            result.StopReason = EWriteTxAssignStop::NoFreeWriteTxIds;
            return result;
        }

        result.StopReason = EWriteTxAssignStop::OpenWriteTxLimit;
        const auto overflow = AssignOverflowVersions(pendingVersions, version, boundaryVersions);
        result.PendingVersionToWriteTxId.insert(overflow.begin(), overflow.end());
        return result;
    }

    return result;
}

std::optional<TOpenWriteTx> TGlobalWriteTxs::AssignIndexWriteTx(
    const TRowVersion& version,
    const TRowVersion& joinVersion,
    ui64 committingWriteTxId)
{
    if (const auto writeTx = FindWriteTxForVersion(VersionToWriteTxId, version)) {
        return writeTx;
    }

    if (VersionToWriteTxId.size() >= Config.MaxOpenWriteTxs
        && CanExtendLastWriteTx(VersionToWriteTxId, joinVersion, committingWriteTxId))
    {
        return ExtendLastWriteTx(version);
    }

    if (VersionToWriteTxId.size() < Config.MaxOpenWriteTxs + 1) {
        return OpenWriteTx(version);
    }

    return std::nullopt;
}

bool TGlobalWriteTxs::StartIndexJoin(const TRowVersion& joinVersion) {
    return OpenWriteTx(joinVersion).has_value();
}

std::optional<TOpenWriteTx> TGlobalWriteTxs::GetWriteTxToCommit() const {
    if (VersionToWriteTxId.empty()) {
        return std::nullopt;
    }

    const auto& [version, writeTxId] = *VersionToWriteTxId.begin();
    return TOpenWriteTx{.WriteTxId = writeTxId, .Version = version};
}

void TGlobalWriteTxs::ConfirmWriteTxCommit(ui64 writeTxId) {
    Y_ABORT_UNLESS(!VersionToWriteTxId.empty());
    const auto [version, firstWriteTxId] = *VersionToWriteTxId.begin();
    Y_ABORT_UNLESS(firstWriteTxId == writeTxId);
    EraseWriteTx(version);
}

const TMap<TRowVersion, ui64>& TGlobalWriteTxs::GetOpenWriteTxs() const {
    return VersionToWriteTxId;
}

TGlobalWriteTxsDiff TGlobalWriteTxs::ExtractChanges() {
    return std::exchange(Changes, TGlobalWriteTxsDiff());
}

std::optional<TOpenWriteTx> TGlobalWriteTxs::FindOrOpenTableWriteTx(
    const TRowVersion& version,
    bool matchLaterWriteTx)
{
    const auto writeTx = matchLaterWriteTx
        ? FindWriteTxForVersion(VersionToWriteTxId, version)
        : FindWriteTxEndingAt(VersionToWriteTxId, version);
    if (writeTx || VersionToWriteTxId.size() >= Config.MaxOpenWriteTxs) {
        return writeTx;
    }
    return OpenWriteTx(version);
}

TMap<TRowVersion, ui64> TGlobalWriteTxs::AssignOverflowVersions(
    const TPendingWriteVersions& pendingVersions,
    const TRowVersion& firstOverflowVersion,
    const TVector<TRowVersion>& boundaryVersions)
{
    const auto lastVersion = VersionToWriteTxId.rbegin()->first;
    const auto& lastOverflowVersion = pendingVersions.rbegin()->first;
    if (lastVersion < lastOverflowVersion && !CrossesBoundary(boundaryVersions, lastVersion, lastOverflowVersion)) {
        ExtendLastWriteTx(lastOverflowVersion);
    }

    // C is a fixed boundary. At the open-transaction limit a
    // separate suffix is necessary instead of extending across C.
    if (VersionToWriteTxId.rbegin()->first < lastOverflowVersion && !OpenWriteTx(lastOverflowVersion)) {
        return {};
    }

    TMap<TRowVersion, ui64> assigned;
    for (auto it = pendingVersions.lower_bound(firstOverflowVersion); it != pendingVersions.end(); ++it) {
        const auto writeTx = FindWriteTxForVersion(VersionToWriteTxId, it->first);
        Y_ABORT_UNLESS(writeTx);
        assigned.emplace(it->first, writeTx->WriteTxId);
    }
    return assigned;
}

std::optional<TOpenWriteTx> TGlobalWriteTxs::OpenWriteTx(const TRowVersion& version) {
    const auto writeTxId = WriteTxIdPool->Extract();
    if (!writeTxId) {
        return std::nullopt;
    }

    InsertWriteTx(version, *writeTxId);
    return TOpenWriteTx{.WriteTxId = *writeTxId, .Version = version};
}

TOpenWriteTx TGlobalWriteTxs::ExtendLastWriteTx(const TRowVersion& version) {
    const auto [lastVersion, lastWriteTxId] = *VersionToWriteTxId.rbegin();
    EraseWriteTx(lastVersion);
    InsertWriteTx(version, lastWriteTxId);
    return TOpenWriteTx{.WriteTxId = lastWriteTxId, .Version = version};
}

void TGlobalWriteTxs::InsertWriteTx(const TRowVersion& version, ui64 writeTxId) {
    VersionToWriteTxId.emplace(version, writeTxId);
    Changes.Inserted[version] = writeTxId;
}

void TGlobalWriteTxs::EraseWriteTx(const TRowVersion& version) {
    VersionToWriteTxId.erase(version);
    Changes.Inserted.erase(version);
    if (::Find(Changes.Deleted, version) == Changes.Deleted.end()) {
        Changes.Deleted.push_back(version);
    }
}

}
