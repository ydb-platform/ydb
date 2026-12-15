#include "replica_checksum_table_proto.h"

#include <ydb/core/protos/change_exchange.pb.h>
#include <ydb/core/tx/replication/controller/protos/checksum.pb.h>

#include <ydb/library/yql/public/ydb_issue/ydb_issue_message.h>
#include <ydb/public/api/protos/ydb_status_codes.pb.h>

#include <util/generic/yexception.h>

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

}   // namespace

TReplicaChecksumMetadata TReplicaChecksumTableProtoConverter::ParseMetadata(const NKikimrChangeExchange::TCdcChecksumMetadata& record) {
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

TReplicaChecksumSourceResult TReplicaChecksumTableProtoConverter::ParseSourceResult(const NKikimrChangeExchange::TCdcChecksumResult& record) {
    TReplicaChecksumSourceResult result;
    result.Meta = ParseMetadata(record.GetMeta());
    result.Status = record.GetStatus();
    result.Checksum = { record.GetChecksum().GetRowCount(), record.GetChecksum().GetHash() };
    NYql::IssuesFromMessage(record.GetIssues(), result.Issues);
    return result;
}

TString TReplicaChecksumTableProtoConverter::SerializeCheck(const TReplicaChecksumTable& check) {
    NKikimrReplicationController::TReplicaChecksumTable record;
    if (check.Checkpoint) {
        WriteMetadata(*check.Checkpoint, check.SrcVersion, *record.MutableCheckpoint()->MutableMeta());
    }
    if (check.SrcResult) {
        auto& source = *record.MutableSourceResult();
        WriteMetadata(check.SrcResult->Meta, check.SrcVersion, *source.MutableMeta());
        source.SetStatus(check.SrcResult->Status);
        NYql::IssuesToMessage(check.SrcResult->Issues, source.MutableIssues());
        if (check.SrcResult->Status == Ydb::StatusIds::SUCCESS) {
            source.MutableChecksum()->SetRowCount(check.SrcResult->Checksum.RowCount);
            source.MutableChecksum()->SetHash(check.SrcResult->Checksum.Hash);
        }
    }
    if (check.DstSnapshot) {
        check.DstSnapshot->ToProto(record.MutableDestinationSnapshot());
    }
    if (check.DstChecksum) {
        record.MutableDestinationChecksum()->SetRowCount(check.DstChecksum->RowCount);
        record.MutableDestinationChecksum()->SetHash(check.DstChecksum->Hash);
    }
    record.SetLocalStatus(check.LocalStatus);
    NYql::IssuesToMessage(check.Issues, record.MutableIssues());
    record.SetDeadlineUs(check.Deadline.MicroSeconds());
    if (check.FinishedAt) {
        record.SetFinishedAtUs(check.FinishedAt->MicroSeconds());
    }
    record.SetDestinationSnapshotReleased(check.SnapshotReleased);
    return record.SerializeAsString();
}

TReplicaChecksumTable TReplicaChecksumTableProtoConverter::RestoreCheck(TRowVersion version, const TString& data) {
    NKikimrReplicationController::TReplicaChecksumTable record;
    Y_ENSURE(record.ParseFromString(data));
    TReplicaChecksumTable check(version, TInstant::MicroSeconds(record.GetDeadlineUs()));
    if (record.HasCheckpoint()) {
        check.Checkpoint = ParseMetadata(record.GetCheckpoint().GetMeta());
    }
    if (record.HasSourceResult()) {
        check.SrcResult = ParseSourceResult(record.GetSourceResult());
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

TString TReplicaChecksumTableProtoConverter::SerializeComparison(const TReplicaChecksumTable& check) {
    NKikimrReplicationController::TChecksumComparison record;
    record.SetSourceRowCount(check.GetSrcChecksum().RowCount);
    record.SetSourceHash(check.GetSrcChecksum().Hash);
    record.SetDestinationRowCount(check.GetDstChecksum().RowCount);
    record.SetDestinationHash(check.GetDstChecksum().Hash);
    record.SetDestinationStep(check.GetDstSnapshotVersion().value().Step);
    record.SetDestinationTxId(check.GetDstSnapshotVersion().value().TxId);
    record.SetFinishedAtUs(check.GetFinishedAt().value().MicroSeconds());
    record.SetAlgorithm(check.GetAlgorithm());
    return record.SerializeAsString();
}

TReplicaChecksumTable TReplicaChecksumTableProtoConverter::RestoreComparison(TRowVersion version, const TString& data) {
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
