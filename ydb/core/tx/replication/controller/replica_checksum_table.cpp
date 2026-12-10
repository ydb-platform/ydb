#include "replica_checksum_table.h"

#include <ydb/core/protos/change_exchange.pb.h>
#include <ydb/core/tx/replication/controller/protos/checksum.pb.h>

#include <ydb/library/yql/public/ydb_issue/ydb_issue_message.h>
#include <ydb/public/api/protos/ydb_status_codes.pb.h>

#include <util/generic/yexception.h>

#include <algorithm>
#include <utility>

namespace NKikimr::NReplication::NController {
namespace {

void WriteMetadata(const TReplicaChecksumMetadata& meta, TRowVersion version, NKikimrChangeExchange::TCdcChecksumMetadata& record) {
    record.SetSnapshotStep(version.Step);
    record.SetSnapshotTxId(version.TxId);
    record.SetAlgorithm(meta.Algorithm);
    record.SetAlgorithmVersion(meta.AlgorithmVersion);
    if (meta.TableSchemaVersion) {
        record.SetTableSchemaVersion(*meta.TableSchemaVersion);
    }
    if (meta.TableId) {
        meta.TableId->ToProto(record.MutableTableId());
    }
    for (const auto& stream : meta.StreamPathIds) {
        stream.ToProto(record.AddStreamPathIds());
    }
}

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

void TReplicaChecksumTable::RegisterDstResult(
    Ydb::StatusIds_StatusCode status, NChecksum::TTableChecksum checksum, NYql::TIssues issues, TInstant now) {
    if (GetStatus() != EReplicaCheckStatus::Scanning) {
        return;
    }
    LocalStatus = status;
    DstChecksum = std::move(checksum);
    Issues = std::move(issues);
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

TReplicaChecksumMetadata TReplicaChecksumMetadata::FromProto(const NKikimrChangeExchange::TCdcChecksumMetadata& record) {
    TReplicaChecksumMetadata meta;
    meta.Algorithm = record.GetAlgorithm();
    meta.AlgorithmVersion = record.GetAlgorithmVersion();
    if (record.HasTableSchemaVersion()) {
        meta.TableSchemaVersion = record.GetTableSchemaVersion();
    }
    if (record.HasTableId()) {
        meta.TableId = TPathId::FromProto(record.GetTableId());
    }
    for (const auto& stream : record.GetStreamPathIds()) {
        meta.StreamPathIds.push_back(TPathId::FromProto(stream));
    }
    return meta;
}

TReplicaChecksumSourceResult TReplicaChecksumSourceResult::FromProto(const NKikimrChangeExchange::TCdcChecksumResult& record) {
    TReplicaChecksumSourceResult result;
    result.Meta = TReplicaChecksumMetadata::FromProto(record.GetMeta());
    result.Status = record.GetStatus();
    result.Checksum = { record.GetChecksum().GetRowCount(), record.GetChecksum().GetHash() };
    NYql::IssuesFromMessage(record.GetIssues(), result.Issues);
    return result;
}

TString TReplicaChecksumTable::SerializeAttempt() const {
    NKikimrReplicationController::TCdcChecksumAttempt record;
    if (Checkpoint) {
        WriteMetadata(*Checkpoint, SrcVersion, *record.MutableCheckpoint()->MutableMeta());
    }
    if (SrcResult) {
        auto& source = *record.MutableSourceResult();
        WriteMetadata(SrcResult->Meta, SrcVersion, *source.MutableMeta());
        source.SetStatus(SrcResult->Status);
        NYql::IssuesToMessage(SrcResult->Issues, source.MutableIssues());
        if (SrcResult->Status == Ydb::StatusIds::SUCCESS) {
            source.MutableChecksum()->SetRowCount(SrcResult->Checksum.RowCount);
            source.MutableChecksum()->SetHash(SrcResult->Checksum.Hash);
        }
    }
    if (DstSnapshot) {
        DstSnapshot->ToProto(record.MutableDestinationSnapshot());
    }
    if (DstChecksum) {
        record.MutableDestinationChecksum()->SetRowCount(DstChecksum->RowCount);
        record.MutableDestinationChecksum()->SetHash(DstChecksum->Hash);
    }
    record.SetLocalStatus(LocalStatus);
    NYql::IssuesToMessage(Issues, record.MutableIssues());
    record.SetDeadlineUs(Deadline.MicroSeconds());
    if (FinishedAt) {
        record.SetFinishedAtUs(FinishedAt->MicroSeconds());
    }
    record.SetDestinationSnapshotReleased(SnapshotReleased);
    return record.SerializeAsString();
}

TReplicaChecksumTable TReplicaChecksumTable::RestoreAttempt(TRowVersion version, const TString& data) {
    NKikimrReplicationController::TCdcChecksumAttempt record;
    Y_ENSURE(record.ParseFromString(data));
    TReplicaChecksumTable check(version, TInstant::MicroSeconds(record.GetDeadlineUs()));
    if (record.HasCheckpoint()) {
        check.Checkpoint = TReplicaChecksumMetadata::FromProto(record.GetCheckpoint().GetMeta());
    }
    if (record.HasSourceResult()) {
        check.SrcResult = TReplicaChecksumSourceResult::FromProto(record.GetSourceResult());
    }
    if (record.HasDestinationSnapshot()) {
        check.DstSnapshot = TRowVersion::FromProto(record.GetDestinationSnapshot());
    }
    if (record.HasDestinationChecksum()) {
        const auto& checksum = record.GetDestinationChecksum();
        check.DstChecksum = NChecksum::TTableChecksum{ checksum.GetRowCount(), checksum.GetHash() };
    }
    check.LocalStatus = record.GetLocalStatus();
    NYql::IssuesFromMessage(record.GetIssues(), check.Issues);
    if (record.HasFinishedAtUs()) {
        check.FinishedAt = TInstant::MicroSeconds(record.GetFinishedAtUs());
    }
    check.SnapshotReleased = record.GetDestinationSnapshotReleased();
    return check;
}

TString TReplicaChecksumTable::SerializeComparison() const {
    NKikimrReplicationController::TChecksumComparison record;
    record.SetSourceRowCount(GetSrcChecksum().RowCount);
    record.SetSourceHash(GetSrcChecksum().Hash);
    record.SetDestinationRowCount(GetDstChecksum().RowCount);
    record.SetDestinationHash(GetDstChecksum().Hash);
    record.SetDestinationStep(DstSnapshot.value().Step);
    record.SetDestinationTxId(DstSnapshot.value().TxId);
    record.SetFinishedAtUs(FinishedAt.value().MicroSeconds());
    record.SetAlgorithm(GetAlgorithm());
    return record.SerializeAsString();
}

TReplicaChecksumTable TReplicaChecksumTable::RestoreComparison(TRowVersion version, const TString& data) {
    NKikimrReplicationController::TChecksumComparison record;
    Y_ENSURE(record.ParseFromString(data));
    TReplicaChecksumTable check(version, TInstant::Zero());
    check.Checkpoint.emplace().Algorithm = record.GetAlgorithm();
    auto& source = check.SrcResult.emplace();
    source.Status = Ydb::StatusIds::SUCCESS;
    source.Checksum = { record.GetSourceRowCount(), record.GetSourceHash() };
    check.DstChecksum = NChecksum::TTableChecksum{ record.GetDestinationRowCount(), record.GetDestinationHash() };
    check.DstSnapshot = TRowVersion(record.GetDestinationStep(), record.GetDestinationTxId());
    check.LocalStatus = Ydb::StatusIds::SUCCESS;
    check.FinishedAt = TInstant::MicroSeconds(record.GetFinishedAtUs());
    check.SnapshotReleased = true;
    return check;
}

}   // namespace NKikimr::NReplication::NController
