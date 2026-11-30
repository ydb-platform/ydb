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

bool CrossesIndexJoin(
    const TIndexBuilds& indexBuilds,
    const TRowVersion& from,
    const TRowVersion& to)
{
    return AnyOf(indexBuilds, [&](const auto& item) {
        const auto& build = item.second;
        if (!build.HasJoinVersion()) {
            return false;
        }
        const auto join = TRowVersion::FromProto(build.GetJoinVersion());
        return from <= join && join < to;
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
    const TIndexBuilds& indexBuilds)
{
    TWriteTxAssignment result;
    auto it = pendingVersions.begin();
    for (; it != pendingVersions.end(); ++it) {
        const auto writeTx = FindOrOpenTableWriteTx(it->first, !indexBuilds.empty());
        if (!writeTx) {
            break;
        }
        result.PendingWriteTxIds.push_back(writeTx->WriteTxId);
    }

    if (it == pendingVersions.end()) {
        return result;
    }

    if (AssignedTxIds.size() < Config.MaxOpenWriteTxs) {
        result.StopReason = EWriteTxAssignStop::TxIdsExhausted;
        return result;
    }

    result.StopReason = EWriteTxAssignStop::TooManyOpenTxIds;
    if (!CoverOverflowVersions(pendingVersions.rbegin()->first, indexBuilds)) {
        return result;
    }

    for (; it != pendingVersions.end(); ++it) {
        const auto writeTx = FindWriteTxForVersion(AssignedTxIds, it->first);
        Y_ABORT_UNLESS(writeTx);
        result.PendingWriteTxIds.push_back(writeTx->WriteTxId);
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

bool TGlobalWriteTxs::CoverOverflowVersions(
    const TRowVersion& lastOverflowVersion,
    const TIndexBuilds& indexBuilds)
{
    const auto lastVersion = AssignedTxIds.rbegin()->first;
    if (lastVersion < lastOverflowVersion && !CrossesIndexJoin(indexBuilds, lastVersion, lastOverflowVersion)) {
        ExtendLastWriteTx(lastOverflowVersion);
    }

    // C is a fixed boundary. At the open-transaction limit a
    // separate suffix is necessary instead of extending across C.
    if (AssignedTxIds.rbegin()->first < lastOverflowVersion && !OpenWriteTx(lastOverflowVersion)) {
        return false;
    }

    return true;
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
