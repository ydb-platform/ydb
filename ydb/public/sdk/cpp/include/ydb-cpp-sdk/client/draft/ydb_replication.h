#pragma once

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/scheme/scheme.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/driver/driver.h>

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/virtual_timestamp.h>

#include <optional>
#include <vector>

#include <util/datetime/base.h>

namespace Ydb::Replication {
    class ConnectionParams;
    class ConsistencyLevelGlobal;
    class DescribeReplicationResult;
    class DescribeReplicationResult_Stats;
    class DescribeTransferResult;
    class DescribeTransferResult_Stats;
    class DescribeReplicationResult_Item_ChecksumStatus;
}

namespace NYdb::inline Dev::NDraft {
    class TProtoAccessor;
}

namespace NYdb::inline Dev::NReplication {

class TDescribeReplicationResult;
using TAsyncDescribeReplicationResult = NThreading::TFuture<TDescribeReplicationResult>;

struct TDescribeReplicationSettings: public TOperationRequestSettings<TDescribeReplicationSettings> {
    using TSelf = TDescribeReplicationSettings;
    FLUENT_SETTING_DEFAULT(bool, IncludeStats, false);
};

struct TDescribeTransferSettings: public TDescribeReplicationSettings {};

struct TTableChecksum {
    uint64_t RowCount = 0;
    // Uppercase hexadecimal hash with 16 (CityHash64), 32 (CityHash128), or 64 (Sha256) digits.
    // An empty table has a zero in every digit.
    std::string Hash;
};

struct TChecksumStatus {
    struct TResult {
        TTableChecksum Source;
        TTableChecksum Destination;
        bool Matches = false;
        TInstant FinishedAt;
        std::optional<NScheme::TVirtualTimestamp> SourceSnapshot;
        std::optional<NScheme::TVirtualTimestamp> DestinationSnapshot;
        // CityHash64, CityHash128, or Sha256, when reported by the server.
        std::optional<std::string> Algorithm;
    };

    EStatus Status;
    NYdb::NIssue::TIssues Issues;
    TInstant FinishedAt;
    // Completed comparisons, newest source snapshot first.
    std::vector<TResult> LastResults;

    explicit TChecksumStatus(const Ydb::Replication::DescribeReplicationResult_Item_ChecksumStatus& proto);
};

struct TStaticCredentials {
    std::string User;
    std::string PasswordSecretName;
};

struct TOAuthCredentials {
    std::string TokenSecretName;
};

class TConnectionParams: private TCommonClientSettings {
public:
    enum class ECredentials {
        Static,
        OAuth,
    };

    explicit TConnectionParams(const Ydb::Replication::ConnectionParams& params);

    const std::string& GetDiscoveryEndpoint() const;
    const std::string& GetDatabase() const;
    bool GetEnableSsl() const;

    ECredentials GetCredentials() const;
    const TStaticCredentials& GetStaticCredentials() const;
    const TOAuthCredentials& GetOAuthCredentials() const;

private:
    std::variant<
        TStaticCredentials,
        TOAuthCredentials
    > Credentials_;
};

struct TRowConsistency {
};

class TGlobalConsistency {
public:
    explicit TGlobalConsistency(const Ydb::Replication::ConsistencyLevelGlobal& proto);

    const TDuration& GetCommitInterval() const;

private:
    TDuration CommitInterval_;
};

class TStats {
public:
    TStats() = default;
    TStats(const Ydb::Replication::DescribeReplicationResult_Stats& stats);

    const std::optional<TDuration>& GetLag() const;
    const std::optional<float>& GetInitialScanProgress() const;

private:
    std::optional<TDuration> Lag_;
    std::optional<float> InitialScanProgress_;
};

class TRunningState {
public:
    TRunningState() = default;
    explicit TRunningState(const TStats& stats, NYdb::NIssue::TIssues&& issues = {});

    const TStats& GetStats() const;
    // Warnings: running, but degraded.
    const NYdb::NIssue::TIssues& GetIssues() const;

private:
    TStats Stats_;
    NYdb::NIssue::TIssues Issues_;
};

struct TDoneState {};

struct TPausedState {};

class TErrorState {
    class TImpl;

public:
    explicit TErrorState(NYdb::NIssue::TIssues&& issues);

    const NYdb::NIssue::TIssues& GetIssues() const;

private:
    std::shared_ptr<TImpl> Impl_;
};

class TReplicationDescription {
public:
    struct TAssignedTransaction {
        // Exclusive upper source version of the commit interval.
        NScheme::TVirtualTimestamp UpperBoundBarrier;
        // Write transaction ID on the destination.
        uint64_t WriteTxId = 0;
    };

    struct TTransactions {
        // Both lists are ordered by interval version.
        std::vector<TAssignedTransaction> Assigned;
        // Versions queued for assignment; reconstructed from worker requests after restart.
        std::vector<NScheme::TVirtualTimestamp> Pending;
    };

    struct TSchemaSyncObject {
        enum class EState {
            Unspecified,
            Pending,
            Active,
            Blocked,
            Dropping,
        };

        enum class EKind {
            Unspecified,
            Table,
            Topic,
        };

        std::string SrcPath;
        std::string DstPath;
        EState State = EState::Unspecified;
        NYdb::NIssue::TIssues Issues;
        EKind Kind = EKind::Unspecified;
    };

    struct TSchemaSync {
        bool InitialRoundDone = false;
        std::optional<TInstant> LastRoundTime;
        std::optional<TInstant> LastWalkTime;
        NYdb::NIssue::TIssues RoundIssues;
        uint64_t ObjectCount = 0;
        // Tracked objects that are not active, and active ones kept at DONE with not replicated indexes or an issue.
        std::vector<TSchemaSyncObject> Objects;
        // Paths of NotReplicatedDetails; kept for compatibility.
        std::vector<std::string> NotReplicated;

        struct TNotReplicatedPath {
            std::string Path;
            std::string Reason;
        };
        // Source paths in scope that are not replicated, with reasons; reasons are empty from an older server.
        std::vector<TNotReplicatedPath> NotReplicatedDetails;
    };

    struct TItem {
        uint64_t Id;
        std::string SrcPath;
        std::string DstPath;
        TStats Stats;
        std::optional<std::string> SrcChangefeedName;
        // Issues reported for this item.
        NYdb::NIssue::TIssues Issues;
        std::optional<TChecksumStatus> ChecksumStatus;
    };

    enum class EConsistencyLevel {
        Row,
        Global,
    };

    enum class EState {
        Running,
        Error,
        Done,
        Paused,
    };

    enum class EAvailabilityPeriodKind {
        Unknown, // Absent in an older server response or legacy configuration.
        Finite,
        Unlimited,
        Invalid, // Present policy with an empty or malformed value.
    };

    explicit TReplicationDescription(const Ydb::Replication::DescribeReplicationResult& desc);

    const TConnectionParams& GetConnectionParams() const;
    const std::vector<TItem> GetItems() const;

    EAvailabilityPeriodKind GetAvailabilityPeriodKind() const;
    // Contains the effective duration only for Finite.
    const std::optional<TDuration>& GetAvailabilityPeriod() const;

    EConsistencyLevel GetConsistencyLevel() const;
    const TGlobalConsistency& GetGlobalConsistency() const;

    // Current assigned global transactions and versions queued for assignment.
    // Missing means unavailable; empty lists do not imply that replication caught up.
    const std::optional<TTransactions>& GetTransactions() const;

    // Present only for a replication that follows the set of tables under its source paths.
    const std::optional<TSchemaSync>& GetSchemaSync() const;

    EState GetState() const;
    const TRunningState& GetRunningState() const;
    const TErrorState& GetErrorState() const;
    const TDoneState& GetDoneState() const;
    const TPausedState& GetPausedState() const;

private:
    TConnectionParams ConnectionParams_;
    std::vector<TItem> Items_;
    EAvailabilityPeriodKind AvailabilityPeriodKind_ = EAvailabilityPeriodKind::Unknown;
    std::optional<TDuration> AvailabilityPeriod_;
    std::optional<TTransactions> Transactions_;
    std::optional<TSchemaSync> SchemaSync_;

    std::variant<
        TRowConsistency,
        TGlobalConsistency
    > ConsistencyLevel_;

    std::variant<
        TRunningState,
        TErrorState,
        TDoneState,
        TPausedState
    > State_;
};

class TDescribeReplicationResult: public NScheme::TDescribePathResult {
    friend class NYdb::NDraft::TProtoAccessor;
    const Ydb::Replication::DescribeReplicationResult& GetProto() const;

public:
    TDescribeReplicationResult(TStatus&& status, Ydb::Replication::DescribeReplicationResult&& desc);
    const TReplicationDescription& GetReplicationDescription() const;

private:
    TReplicationDescription ReplicationDescription_;
    std::unique_ptr<Ydb::Replication::DescribeReplicationResult> Proto_;
};



struct TBatchingSettings {
    TDuration FlushInterval;
    std::uint64_t SizeBytes;
};

struct TTransferStats {
    enum class EWorkOperation {
        Unspecified = 0,
        Read = 1,
        Decompress = 2,
        Process = 3,
        Write = 4,
    };

    EWorkOperation Operation;
    ui64 MinWorkerUptime;
};

class TTransferDescription {
public:
    enum class EState {
        Running,
        Error,
        Done,
        Paused,
    };

    explicit TTransferDescription(const Ydb::Replication::DescribeTransferResult& desc);

    const TConnectionParams& GetConnectionParams() const;
    const std::string& GetSrcPath() const;
    const std::string& GetDstPath() const;
    const std::string& GetTransformationLambda() const;
    const std::string& GetConsumerName() const;
    const TBatchingSettings& GetBatchingSettings() const;

    EState GetState() const;
    const TRunningState& GetRunningState() const;
    const TErrorState& GetErrorState() const;
    const TDoneState& GetDoneState() const;
    const TPausedState& GetPausedState() const;

private:
    TConnectionParams ConnectionParams_;

    std::string SrcPath_;
    std::string DstPath_;
    std::string TransformationLambda_;
    std::string ConsumerName_;
    TBatchingSettings BatchingSettings_;

    std::variant<
        TRunningState,
        TErrorState,
        TDoneState,
        TPausedState
    > State_;
};

class TDescribeTransferResult: public NScheme::TDescribePathResult {
    friend class NYdb::NDraft::TProtoAccessor;
    const Ydb::Replication::DescribeTransferResult& GetProto() const;

public:
    TDescribeTransferResult(TStatus&& status, Ydb::Replication::DescribeTransferResult&& desc);
    const TTransferDescription& GetTransferDescription() const;
    const Ydb::Replication::DescribeTransferResult_Stats& GetStats() const;

private:
    TTransferDescription TransferDescription_;
    std::unique_ptr<Ydb::Replication::DescribeTransferResult> Proto_;
};

using TAsyncDescribeTransferResult = NThreading::TFuture<TDescribeTransferResult>;

class TReplicationClient {
    class TImpl;

public:
    TReplicationClient(const TDriver& driver, const TCommonClientSettings& settings = TCommonClientSettings());

    TAsyncDescribeReplicationResult DescribeReplication(const std::string& path,
        const TDescribeReplicationSettings& settings = TDescribeReplicationSettings());

    TAsyncDescribeTransferResult DescribeTransfer(const std::string& path, const TDescribeTransferSettings& settings = TDescribeTransferSettings());

private:
    std::shared_ptr<TImpl> Impl_;
};

} // namespace NYdb::NReplication
