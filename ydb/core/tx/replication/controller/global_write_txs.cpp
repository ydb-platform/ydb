#include "global_write_txs.h"

#include <util/generic/algorithm.h>
#include <util/system/yassert.h>

#include <utility>

namespace NKikimr::NReplication::NController {

namespace {

std::optional<TAssignedWriteTx> FindWriteTxForVersion(
    const TMap<TRowVersion, ui64>& assignedTxIds,
    const TRowVersion& version)
{
    const auto it = assignedTxIds.lower_bound(version);
    if (it == assignedTxIds.end()) {
        return std::nullopt;
    }
    return TAssignedWriteTx{.WriteTxId = it->second, .Version = it->first};
}

std::optional<TAssignedWriteTx> FindWriteTxEndingAt(
    const TMap<TRowVersion, ui64>& assignedTxIds,
    const TRowVersion& version)
{
    const auto it = assignedTxIds.find(version);
    if (it == assignedTxIds.end()) {
        return std::nullopt;
    }
    return TAssignedWriteTx{.WriteTxId = it->second, .Version = it->first};
}

bool CanExtendLastWriteTx(
    const TMap<TRowVersion, ui64>& assignedTxIds,
    const TRowVersion& joinVersion,
    ui64 committingWriteTxId)
{
    const auto& [lastVersion, lastWriteTxId] = *assignedTxIds.rbegin();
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
    TAllocatedTxIds::TPtr allocatedTxIds)
    : TGlobalWriteTxs(config, std::move(allocatedTxIds), {})
{
}

TGlobalWriteTxs::TGlobalWriteTxs(
    const TGlobalWriteTxsConfig& config,
    TAllocatedTxIds::TPtr allocatedTxIds,
    TMap<TRowVersion, ui64> assignedTxIds)
    : Config(config)
    , AllocatedTxIds(std::move(allocatedTxIds))
    , AssignedTxIds(std::move(assignedTxIds))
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

        if (AssignedTxIds.size() < Config.MaxOpenWriteTxs) {
            result.StopReason = EWriteTxAssignStop::TxIdsExhausted;
            return result;
        }

        result.StopReason = EWriteTxAssignStop::TooManyOpenTxIds;
        const auto overflow = AssignOverflowVersions(pendingVersions, version, boundaryVersions);
        result.PendingVersionToWriteTxId.insert(overflow.begin(), overflow.end());
        return result;
    }

    return result;
}

std::optional<TAssignedWriteTx> TGlobalWriteTxs::AssignIndexWriteTx(
    const TRowVersion& version,
    const TRowVersion& joinVersion,
    ui64 committingWriteTxId)
{
    if (const auto writeTx = FindWriteTxForVersion(AssignedTxIds, version)) {
        return writeTx;
    }

    if (AssignedTxIds.size() >= Config.MaxOpenWriteTxs
        && CanExtendLastWriteTx(AssignedTxIds, joinVersion, committingWriteTxId))
    {
        return ExtendLastWriteTx(version);
    }

    if (AssignedTxIds.size() < Config.MaxOpenWriteTxs + 1) {
        return OpenWriteTx(version);
    }

    return std::nullopt;
}

bool TGlobalWriteTxs::StartIndexJoin(const TRowVersion& joinVersion) {
    return OpenWriteTx(joinVersion).has_value();
}

std::optional<TAssignedWriteTx> TGlobalWriteTxs::GetWriteTxToCommit() const {
    if (AssignedTxIds.empty()) {
        return std::nullopt;
    }

    const auto& [version, writeTxId] = *AssignedTxIds.begin();
    return TAssignedWriteTx{.WriteTxId = writeTxId, .Version = version};
}

void TGlobalWriteTxs::ConfirmWriteTxCommit(ui64 writeTxId) {
    Y_ABORT_UNLESS(!AssignedTxIds.empty());
    const auto [version, firstWriteTxId] = *AssignedTxIds.begin();
    Y_ABORT_UNLESS(firstWriteTxId == writeTxId);
    EraseWriteTx(version);
}

const TMap<TRowVersion, ui64>& TGlobalWriteTxs::GetAssignedTxIds() const {
    return AssignedTxIds;
}

TGlobalWriteTxsDiff TGlobalWriteTxs::ExtractChanges() {
    return std::exchange(Changes, TGlobalWriteTxsDiff());
}

std::optional<TAssignedWriteTx> TGlobalWriteTxs::FindOrOpenTableWriteTx(
    const TRowVersion& version,
    bool matchLaterWriteTx)
{
    const auto writeTx = matchLaterWriteTx
        ? FindWriteTxForVersion(AssignedTxIds, version)
        : FindWriteTxEndingAt(AssignedTxIds, version);
    if (writeTx || AssignedTxIds.size() >= Config.MaxOpenWriteTxs) {
        return writeTx;
    }
    return OpenWriteTx(version);
}

TMap<TRowVersion, ui64> TGlobalWriteTxs::AssignOverflowVersions(
    const TPendingWriteVersions& pendingVersions,
    const TRowVersion& firstOverflowVersion,
    const TVector<TRowVersion>& boundaryVersions)
{
    const auto lastVersion = AssignedTxIds.rbegin()->first;
    const auto& lastOverflowVersion = pendingVersions.rbegin()->first;
    if (lastVersion < lastOverflowVersion && !CrossesBoundary(boundaryVersions, lastVersion, lastOverflowVersion)) {
        ExtendLastWriteTx(lastOverflowVersion);
    }

    // C is a fixed boundary. At the open-transaction limit a
    // separate suffix is necessary instead of extending across C.
    if (AssignedTxIds.rbegin()->first < lastOverflowVersion && !OpenWriteTx(lastOverflowVersion)) {
        return {};
    }

    TMap<TRowVersion, ui64> assigned;
    for (auto it = pendingVersions.lower_bound(firstOverflowVersion); it != pendingVersions.end(); ++it) {
        const auto writeTx = FindWriteTxForVersion(AssignedTxIds, it->first);
        Y_ABORT_UNLESS(writeTx);
        assigned.emplace(it->first, writeTx->WriteTxId);
    }
    return assigned;
}

std::optional<TAssignedWriteTx> TGlobalWriteTxs::OpenWriteTx(const TRowVersion& version) {
    const auto writeTxId = AllocatedTxIds->Extract();
    if (!writeTxId) {
        return std::nullopt;
    }

    InsertWriteTx(version, *writeTxId);
    return TAssignedWriteTx{.WriteTxId = *writeTxId, .Version = version};
}

TAssignedWriteTx TGlobalWriteTxs::ExtendLastWriteTx(const TRowVersion& version) {
    const auto [lastVersion, lastWriteTxId] = *AssignedTxIds.rbegin();
    EraseWriteTx(lastVersion);
    InsertWriteTx(version, lastWriteTxId);
    return TAssignedWriteTx{.WriteTxId = lastWriteTxId, .Version = version};
}

void TGlobalWriteTxs::InsertWriteTx(const TRowVersion& version, ui64 writeTxId) {
    AssignedTxIds.emplace(version, writeTxId);
    Changes.Inserted[version] = writeTxId;
}

void TGlobalWriteTxs::EraseWriteTx(const TRowVersion& version) {
    AssignedTxIds.erase(version);
    Changes.Inserted.erase(version);
    if (::Find(Changes.Deleted, version) == Changes.Deleted.end()) {
        Changes.Deleted.push_back(version);
    }
}

}
