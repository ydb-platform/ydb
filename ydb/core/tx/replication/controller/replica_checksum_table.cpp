#include "replica_checksum_table.h"

#include <ydb/public/api/protos/ydb_status_codes.pb.h>

#include <algorithm>
#include <utility>

namespace NKikimr::NReplication::NController {
namespace {

bool SameIssue(const NYql::TIssue& lhs, const NYql::TIssue& rhs) {
    return lhs == rhs && lhs.EndPosition == rhs.EndPosition && lhs.Severity == rhs.Severity &&
           std::ranges::equal(lhs.GetSubIssues(), rhs.GetSubIssues(), [](const auto& a, const auto& b) {
               return SameIssue(*a, *b);
           });
}

}   // namespace

bool TReplicaChecksumMetadata::SameAlgorithm(const TReplicaChecksumMetadata& other) const {
    return Algorithm == other.Algorithm && AlgorithmVersion == other.AlgorithmVersion;
}

bool TReplicaChecksumSourceResult::operator==(const TReplicaChecksumSourceResult& other) const {
    return Meta == other.Meta && Status == other.Status && Checksum == other.Checksum && std::ranges::equal(Issues, other.Issues, SameIssue);
}

TReplicaChecksumTable::TReplicaChecksumTable(TRowVersion srcVersion, TInstant deadline)
    : SrcVersion(srcVersion)
    , Deadline(deadline)
{
}

EReplicaCheckStatus TReplicaChecksumTable::GetStatus() const {
    if (FinishedAt) {
        return EReplicaCheckStatus::Finished;
    }
    if (DstChecksum) {
        return EReplicaCheckStatus::WaitingForSource;
    }
    return DstSnapshot ? EReplicaCheckStatus::Scanning : EReplicaCheckStatus::WaitingForSnapshot;
}

std::optional<EChecksumVerdict> TReplicaChecksumTable::GetVerdict() const {
    if (IsRunning()) {
        return std::nullopt;
    }
    if (LocalStatus != Ydb::StatusIds::SUCCESS) {
        return EChecksumVerdict::Fail;
    }
    return GetSrcChecksum() == GetDstChecksum() ? EChecksumVerdict::Match : EChecksumVerdict::Mismatch;
}

void TReplicaChecksumTable::RegisterCheckpoint(TReplicaChecksumMetadata meta, TInstant now) {
    if (!IsRunning()) {
        return;
    }
    if (!Checkpoint) {
        Checkpoint = std::move(meta);
        Changes.Updated = true;
    } else if (!Checkpoint->SameAlgorithm(meta)) {
        return Fail(Ydb::StatusIds::PRECONDITION_FAILED, "Conflicting checksum checkpoint metadata", now);
    }
    MaybeExpire(now);
}

void TReplicaChecksumTable::RegisterSrcResult(TReplicaChecksumSourceResult result, TInstant now) {
    if (!IsRunning()) {
        return;
    }
    if (Checkpoint && !Checkpoint->SameAlgorithm(result.Meta)) {
        return Fail(Ydb::StatusIds::PRECONDITION_FAILED, "Conflicting checksum result metadata", now);
    }
    if (!SrcResult) {
        SrcResult = std::move(result);
        Changes.Updated = true;
    } else if (*SrcResult != result) {
        return Fail(Ydb::StatusIds::PRECONDITION_FAILED, "Conflicting duplicate checksum result", now);
    }
    if (SrcResult->Status != Ydb::StatusIds::SUCCESS) {
        LocalStatus = SrcResult->Status;
        Issues = SrcResult->Issues;
        return Finish(now);
    }
    TryFinish(now);
}

void TReplicaChecksumTable::RegisterDstSnapshotVersion(TRowVersion snapshot, TInstant now) {
    if (!DstSnapshot) {
        // A late successful acquisition still owns a snapshot that must be discarded.
        DstSnapshot = snapshot;
        Changes.Updated = true;
    }
    MaybeExpire(now);
}

void TReplicaChecksumTable::RegisterDstResult(TReplicaChecksumDestinationResult result, TInstant now) {
    if (GetStatus() != EReplicaCheckStatus::Scanning) {
        return;
    }
    LocalStatus = result.Status;
    DstChecksum = std::move(result.Checksum);
    Issues = std::move(result.Issues);
    Changes.Updated = true;
    TryFinish(now);
}

void TReplicaChecksumTable::TryFinish(TInstant now) {
    MaybeExpire(now);
    if (IsRunning() && DstChecksum && (LocalStatus != Ydb::StatusIds::SUCCESS || SrcResult)) {
        Finish(now);
    }
}

void TReplicaChecksumTable::Fail(Ydb::StatusIds_StatusCode status, TStringBuf reason, TInstant now) {
    if (IsRunning()) {
        LocalStatus = status;
        // Locally generated control failures historically have the protobuf's default severity.
        Issues.AddIssue(NYql::TIssue(reason).SetCode(0, NYql::TSeverityIds::S_FATAL));
        Finish(now);
    }
}

void TReplicaChecksumTable::MaybeExpire(TInstant now) {
    if (IsRunning() && now >= Deadline) {
        Fail(Ydb::StatusIds::TIMEOUT, "CDC checksum attempt expired", now);
    }
}

void TReplicaChecksumTable::Finish(TInstant now) {
    FinishedAt = now;
    Changes.Updated = true;
    Changes.Finished = true;
}

std::optional<TRowVersion> TReplicaChecksumTable::ReleaseSnapshotIfReady() {
    if (HasRetainedSnapshot() && (!IsRunning() || DstChecksum)) {
        SnapshotReleased = true;
        Changes.Updated = true;
        return DstSnapshot;
    }
    return std::nullopt;
}

TReplicaChecksumTableDiff TReplicaChecksumTable::ExtractChanges() {
    return std::exchange(Changes, {});
}

}   // namespace NKikimr::NReplication::NController
