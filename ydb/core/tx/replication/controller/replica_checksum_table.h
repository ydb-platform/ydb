#pragma once

#include <ydb/core/base/row_version.h>
#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/tx/replication/checksum/table_checksum.h>

#include <util/datetime/base.h>
#include <util/generic/vector.h>
#include <yql/essentials/public/issue/yql_issue.h>

#include <optional>

namespace NKikimrChangeExchange {
    class TCdcChecksumMetadata;
    class TCdcChecksumResult;
}   // namespace NKikimrChangeExchange

namespace Ydb {
    enum StatusIds_StatusCode : int;
}

namespace NKikimr::NReplication::NController {

struct TReplicaChecksumMetadata {
    TString Algorithm = "CityHash64";
    ui32 AlgorithmVersion = 1;
    std::optional<ui64> TableSchemaVersion;
    std::optional<TPathId> TableId;
    TVector<TPathId> StreamPathIds;

    static TReplicaChecksumMetadata FromProto(const NKikimrChangeExchange::TCdcChecksumMetadata& record);
    bool SameAlgorithm(const TReplicaChecksumMetadata& other) const;
    bool operator==(const TReplicaChecksumMetadata&) const = default;
};

struct TReplicaChecksumSourceResult {
    TReplicaChecksumMetadata Meta;
    Ydb::StatusIds_StatusCode Status{};
    NChecksum::TTableChecksum Checksum;
    NYql::TIssues Issues;

    static TReplicaChecksumSourceResult FromProto(const NKikimrChangeExchange::TCdcChecksumResult& record);
    bool operator==(const TReplicaChecksumSourceResult& other) const;
};

enum class EReplicaCheckStatus {
    WaitingForSnapshot,
    Scanning,
    WaitingForSource,
    Finished,
};

enum class EChecksumVerdict {
    Match,
    Mismatch,
    Fail,
};

struct TReplicaChecksumTableDiff {
    bool Updated = false;
    bool Finished = false;
};

// One destination check at a source MVCC version. The worker barrier can advance
// once DstSnapshot is durable, and its retention can end before SrcResult arrives.
class TReplicaChecksumTable {
public:
    TReplicaChecksumTable(TRowVersion srcVersion, TInstant deadline);

    void RegisterCheckpoint(TReplicaChecksumMetadata meta, TInstant now);
    void RegisterSrcResult(TReplicaChecksumSourceResult result, TInstant now);
    void RegisterDstSnapshotVersion(TRowVersion snapshot, TInstant now);
    void RegisterDstResult(Ydb::StatusIds_StatusCode status, NChecksum::TTableChecksum checksum, NYql::TIssues issues, TInstant now);
    void Fail(Ydb::StatusIds_StatusCode status, TStringBuf reason, TInstant now);
    void MaybeExpire(TInstant now);
    std::optional<TRowVersion> ReleaseSnapshotIfReady();

    bool IsRunning() const {
        return !FinishedAt;
    }

    bool HasCheckpoint() const {
        return Checkpoint.has_value();
    }

    bool HasRetainedSnapshot() const {
        return DstSnapshot && !SnapshotReleased;
    }

    EReplicaCheckStatus GetStatus() const;
    std::optional<EChecksumVerdict> GetVerdict() const;

    TRowVersion GetSrcVersion() const {
        return SrcVersion;
    }

    const std::optional<TRowVersion>& GetDstSnapshotVersion() const {
        return DstSnapshot;
    }

    TInstant GetDeadline() const {
        return Deadline;
    }

    const std::optional<TInstant>& GetFinishedAt() const {
        return FinishedAt;
    }

    const TString& GetAlgorithm() const {
        return Checkpoint.value().Algorithm;
    }

    const NChecksum::TTableChecksum& GetSrcChecksum() const {
        return SrcResult.value().Checksum;
    }

    const NChecksum::TTableChecksum& GetDstChecksum() const {
        return DstChecksum.value();
    }

    Ydb::StatusIds_StatusCode GetStatusCode() const {
        return LocalStatus;
    }

    const NYql::TIssues& GetIssues() const {
        return Issues;
    }

    TReplicaChecksumTableDiff ExtractChanges();

    TString SerializeAttempt() const;
    TString SerializeComparison() const;
    static TReplicaChecksumTable RestoreAttempt(TRowVersion version, const TString& data);
    static TReplicaChecksumTable RestoreComparison(TRowVersion version, const TString& data);

private:
    void TryFinish(TInstant now);
    void Finish(TInstant now);

    TRowVersion SrcVersion;
    TInstant Deadline;
    std::optional<TReplicaChecksumMetadata> Checkpoint;
    std::optional<TReplicaChecksumSourceResult> SrcResult;
    std::optional<TRowVersion> DstSnapshot;
    std::optional<NChecksum::TTableChecksum> DstChecksum;
    Ydb::StatusIds_StatusCode LocalStatus{};
    NYql::TIssues Issues;
    std::optional<TInstant> FinishedAt;
    bool SnapshotReleased = false;
    TReplicaChecksumTableDiff Changes;
};

}   // namespace NKikimr::NReplication::NController
