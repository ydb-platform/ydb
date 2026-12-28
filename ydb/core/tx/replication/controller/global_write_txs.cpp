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

TAssignedTxIds::const_iterator FindWriteTxById(const TAssignedTxIds& assignedTxIds, ui64 writeTxId) {
    return FindIf(assignedTxIds, [writeTxId](const auto& item) {
        return item.second == writeTxId;
    });
}

bool CanExtendLastWriteTx(
    const TAssignedTxIds& assignedTxIds,
    const TRowVersion& joinVersion,
    ui64 committingWriteTxId)
{
    const auto& [lastRange, lastWriteTxId] = *assignedTxIds.rbegin();
    return lastRange.To > joinVersion && lastWriteTxId != committingWriteTxId;
}

bool IsLastWriteTxCommitting(const TAssignedTxIds& assignedTxIds, ui64 committingWriteTxId) {
    return assignedTxIds.rbegin()->second == committingWriteTxId;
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
    TAssignedTxIds assignedTxIds)
    : Config(config)
    , AllocatedTxIds(std::move(allocatedTxIds))
    , AssignedTxIds(std::move(assignedTxIds))
{
    Y_ABORT_UNLESS(Config.MaxOpenWriteTxs > 0);
}

void TGlobalWriteTxs::SetMaxOpenWriteTxs(ui64 maxOpenWriteTxs) {
    Y_ABORT_UNLESS(maxOpenWriteTxs > 0);
    Config.MaxOpenWriteTxs = maxOpenWriteTxs;
}

TWriteTxAssignment TGlobalWriteTxs::AssignTableWriteTxs(
    const TPendingWriteVersions& pendingVersions,
    const TIndexBuilds& indexBuilds,
    ui64 committingWriteTxId,
    const TRowVersion& alreadyCommittedVersion)
{
    TWriteTxAssignment result;
    auto it = pendingVersions.begin();
    for (const auto reusable = FindWriteTxToReuse(committingWriteTxId);
        reusable && it != pendingVersions.end() && it->first <= alreadyCommittedVersion;
        ++it)
    {
        result.PendingWriteTxIds.push_back(reusable->WriteTxId);
    }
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
    if (!CoverOverflowVersions(pendingVersions.rbegin()->first, indexBuilds, committingWriteTxId)) {
        return result;
    }

    for (; it != pendingVersions.end(); ++it) {
        const auto writeTx = FindWriteTxForVersion(AssignedTxIds, it->first);
        Y_ABORT_UNLESS(writeTx);
        result.PendingWriteTxIds.push_back(ExtendWriteTx(writeTx->Version, it->first).WriteTxId);
    }

    return result;
}

TWriteTxAssignment TGlobalWriteTxs::AssignSharedWriteTx(const TPendingWriteVersions& pendingVersions) {
    TWriteTxAssignment result;
    for (const auto& [version, _] : pendingVersions) {
        const auto writeTx = FindOrExtendSharedWriteTx(version);
        if (!writeTx) {
            result.StopReason = EWriteTxAssignStop::TxIdsExhausted;
            break;
        }
        result.PendingWriteTxIds.push_back(writeTx->WriteTxId);
    }

    return result;
}

void TGlobalWriteTxs::JoinEarliestWriteTx(const TPendingWriteVersions& pendingVersions) {
    if (AssignedTxIds.empty() || pendingVersions.empty()) {
        return;
    }

    const auto& range = AssignedTxIds.begin()->first;
    const auto& version = pendingVersions.begin()->first;
    if (version < range.From) {
        ExtendWriteTx(range.To, version);
    }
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

void TGlobalWriteTxs::DropIndexJoin(const TRowVersion& joinVersion, ui64 committingWriteTxId) {
    for (auto it = AssignedTxIds.lower_bound(joinVersion); it != AssignedTxIds.end();) {
        if (it->first.From >= joinVersion && it->second != committingWriteTxId) {
            EraseWriteTx(it++);
        } else {
            ++it;
        }
    }
}

std::optional<TAssignedWriteTx> TGlobalWriteTxs::GetWriteTxToCommit() const {
    if (AssignedTxIds.empty()) {
        return std::nullopt;
    }

    const auto& [range, writeTxId] = *AssignedTxIds.begin();
    return TAssignedWriteTx{.WriteTxId = writeTxId, .Version = range.To};
}

std::optional<TAssignedWriteTx> TGlobalWriteTxs::FindWriteTxToReuse(ui64 committingWriteTxId) const {
    const auto earliest = GetWriteTxToCommit();
    if (!earliest || earliest->WriteTxId == committingWriteTxId) {
        return std::nullopt;
    }
    return earliest;
}

std::optional<TAssignedWriteTx> TGlobalWriteTxs::FindWriteTx(ui64 writeTxId) const {
    const auto it = FindWriteTxById(AssignedTxIds, writeTxId);
    if (it == AssignedTxIds.end()) {
        return std::nullopt;
    }

    return TAssignedWriteTx{.WriteTxId = it->second, .Version = it->first.To};
}

void TGlobalWriteTxs::ConfirmWriteTxCommit(ui64 writeTxId) {
    const auto it = FindWriteTxById(AssignedTxIds, writeTxId);
    Y_ABORT_UNLESS(it != AssignedTxIds.end());
    EraseWriteTx(it);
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

std::optional<TAssignedWriteTx> TGlobalWriteTxs::FindOrExtendSharedWriteTx(const TRowVersion& version) {
    if (AssignedTxIds.empty()) {
        return OpenWriteTx(version);
    }
    if (const auto writeTx = FindWriteTxForVersion(AssignedTxIds, version)) {
        return ExtendWriteTx(writeTx->Version, version);
    }
    return ExtendLastWriteTx(version);
}

bool TGlobalWriteTxs::CoverOverflowVersions(
    const TRowVersion& lastOverflowVersion,
    const TIndexBuilds& indexBuilds,
    ui64 committingWriteTxId)
{
    const auto lastVersion = AssignedTxIds.rbegin()->first.To;
    if (lastVersion < lastOverflowVersion && !IsLastWriteTxCommitting(AssignedTxIds, committingWriteTxId)
        && !CrossesIndexJoin(indexBuilds, lastVersion, lastOverflowVersion))
    {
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
    const TWriteTxRange extended{.From = Min(range.From, version), .To = Max(range.To, version)};
    if (extended.From != range.From || extended.To != range.To) {
        EraseWriteTx(it);
        InsertWriteTx(extended, writeTxId);
    }
    return TAssignedWriteTx{.WriteTxId = writeTxId, .Version = extended.To};
}

TAssignedWriteTx TGlobalWriteTxs::ExtendLastWriteTx(const TRowVersion& version) {
    return ExtendWriteTx(AssignedTxIds.rbegin()->first.To, version);
}

void TGlobalWriteTxs::InsertWriteTx(const TWriteTxRange& range, ui64 writeTxId) {
    AssignedTxIds.emplace(range, writeTxId);
    Changes.Inserted[range] = writeTxId;
    ::Erase(Changes.Deleted, range.To);
}

void TGlobalWriteTxs::EraseWriteTx(TAssignedTxIds::const_iterator it) {
    const auto to = it->first.To;
    if (const auto inserted = Changes.Inserted.find(to); inserted != Changes.Inserted.end()) {
        Changes.Inserted.erase(inserted);
    }
    if (::Find(Changes.Deleted, to) == Changes.Deleted.end()) {
        Changes.Deleted.push_back(to);
    }
    AssignedTxIds.erase(it);
}

}
