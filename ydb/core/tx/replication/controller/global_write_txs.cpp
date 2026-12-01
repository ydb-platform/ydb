#include "global_write_txs.h"

#include <util/generic/algorithm.h>
#include <util/system/yassert.h>

#include <utility>

namespace NKikimr::NReplication::NController {

namespace {

std::optional<TAssignedWriteTx> FindWriteTxForVersion(
    const TAssignedTxIds& assignedTxIds,
    const TRowVersion& version)
{
    const auto it = assignedTxIds.lower_bound(version);
    if (it == assignedTxIds.end()) {
        return std::nullopt;
    }
    return TAssignedWriteTx{.WriteTxId = it->second, .Version = it->first.To};
}

std::optional<TAssignedWriteTx> FindWriteTxCoveringVersion(
    const TAssignedTxIds& assignedTxIds,
    const TRowVersion& version)
{
    const auto it = assignedTxIds.find(version);
    if (it == assignedTxIds.end()) {
        return std::nullopt;
    }
    return TAssignedWriteTx{.WriteTxId = it->second, .Version = it->first.To};
}

bool CanExtendLastWriteTx(
    const TAssignedTxIds& assignedTxIds,
    const TRowVersion& joinVersion,
    ui64 committingWriteTxId)
{
    const auto& [lastRange, lastWriteTxId] = *assignedTxIds.rbegin();
    return lastRange.To > joinVersion && lastWriteTxId != committingWriteTxId;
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
{
    Y_ABORT_UNLESS(Config.MaxOpenWriteTxs > 0);
    for (const auto& [version, writeTxId] : assignedTxIds) {
        auto from = version;
        if (!AssignedTxIds.empty() && AssignedTxIds.rbegin()->second == writeTxId) {
            from = AssignedTxIds.rbegin()->first.From;
            AssignedTxIds.erase(std::prev(AssignedTxIds.end()));
        }
        AssignedTxIds.emplace(TWriteTxRange{.From = from, .To = version}, writeTxId);
    }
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
        result.PendingWriteTxIds.push_back(ExtendWriteTx(writeTx->Version, it->first).WriteTxId);
    }

    return result;
}

std::optional<TAssignedWriteTx> TGlobalWriteTxs::AssignIndexWriteTx(
    const TRowVersion& version,
    const TRowVersion& joinVersion,
    ui64 committingWriteTxId)
{
    if (const auto writeTx = FindWriteTxForVersion(AssignedTxIds, version)) {
        return ExtendWriteTx(writeTx->Version, version);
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

    const auto& [range, writeTxId] = *AssignedTxIds.begin();
    return TAssignedWriteTx{.WriteTxId = writeTxId, .Version = range.To};
}

void TGlobalWriteTxs::ConfirmWriteTxCommit(ui64 writeTxId) {
    Y_ABORT_UNLESS(!AssignedTxIds.empty());
    Y_ABORT_UNLESS(AssignedTxIds.begin()->second == writeTxId);
    EraseWriteTx(AssignedTxIds.begin());
}

const TAssignedTxIds& TGlobalWriteTxs::GetAssignedTxIds() const {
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
        : FindWriteTxCoveringVersion(AssignedTxIds, version);
    if (writeTx) {
        return ExtendWriteTx(writeTx->Version, version);
    }
    if (AssignedTxIds.size() >= Config.MaxOpenWriteTxs) {
        return std::nullopt;
    }
    return OpenWriteTx(version);
}

bool TGlobalWriteTxs::CoverOverflowVersions(
    const TRowVersion& lastOverflowVersion,
    const TIndexBuilds& indexBuilds)
{
    const auto lastVersion = AssignedTxIds.rbegin()->first.To;
    if (lastVersion < lastOverflowVersion && !CrossesIndexJoin(indexBuilds, lastVersion, lastOverflowVersion)) {
        ExtendLastWriteTx(lastOverflowVersion);
    }

    // C is a fixed boundary. At the open-transaction limit a
    // separate suffix is necessary instead of extending across C.
    if (AssignedTxIds.rbegin()->first.To < lastOverflowVersion && !OpenWriteTx(lastOverflowVersion)) {
        return false;
    }

    return true;
}

std::optional<TAssignedWriteTx> TGlobalWriteTxs::OpenWriteTx(const TRowVersion& version) {
    const auto writeTxId = AllocatedTxIds->Extract();
    if (!writeTxId) {
        return std::nullopt;
    }

    InsertWriteTx(TWriteTxRange{.From = version, .To = version}, *writeTxId);
    return TAssignedWriteTx{.WriteTxId = *writeTxId, .Version = version};
}

TAssignedWriteTx TGlobalWriteTxs::ExtendWriteTx(const TRowVersion& to, const TRowVersion& version) {
    const auto it = AssignedTxIds.find(to);
    const auto [range, writeTxId] = *it;
    if (version < range.From || range.To < version) {
        EraseWriteTx(it);
        InsertWriteTx(TWriteTxRange{.From = Min(range.From, version), .To = Max(range.To, version)}, writeTxId);
    }
    return TAssignedWriteTx{.WriteTxId = writeTxId, .Version = version};
}

TAssignedWriteTx TGlobalWriteTxs::ExtendLastWriteTx(const TRowVersion& version) {
    return ExtendWriteTx(AssignedTxIds.rbegin()->first.To, version);
}

void TGlobalWriteTxs::InsertWriteTx(const TWriteTxRange& range, ui64 writeTxId) {
    AssignedTxIds.emplace(range, writeTxId);
    for (const auto& end : {range.From, range.To}) {
        Changes.Inserted[end] = writeTxId;
        ::Erase(Changes.Deleted, end);
    }
}

void TGlobalWriteTxs::EraseWriteTx(TAssignedTxIds::iterator it) {
    for (const auto& end : {it->first.From, it->first.To}) {
        Changes.Inserted.erase(end);
        if (::Find(Changes.Deleted, end) == Changes.Deleted.end()) {
            Changes.Deleted.push_back(end);
        }
    }
    AssignedTxIds.erase(it);
}

}
