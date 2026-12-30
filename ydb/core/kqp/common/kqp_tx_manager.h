#pragma once

#include <ydb/core/kqp/common/kqp_yql.h>
#include <ydb/core/kqp/common/simple/reattach.h>
#include <ydb/core/kqp/gateway/kqp_gateway.h>
#include <ydb/core/kqp/provider/yql_kikimr_provider.h>
#include <ydb/core/scheme/scheme_tabledefs.h>
#include <ydb/core/util/ulid.h>
#include <ydb/library/mkql_proto/protos/minikql.pb.h>
#include <ydb/core/protos/data_events.pb.h>
#include <ydb/public/api/protos/ydb_status_codes.pb.h>


namespace NKikimr {
namespace NKqp {

class TShardPartitionIndex;

struct TTableInfo {
    bool IsOlap = false;
    THashSet<TStringBuf> Pathes;
};

// Known metadata of a tx participant datashard: which table it belongs to and
// which key range the shard covered at the moment it was first registered in
// the transaction. Borders always come from a scheme-cache-resolved partitioning
// whose version is recorded alongside.
// A writer supplies PathId before its first resolved range. Plain reads may omit it.
// Borders default-constructed (undefined From/To) means "unknown" — e.g. for
// shards that never were a part of any resolved partitioning in this process.
struct TShardMeta {
    TPathId PathId;
    TOwnedTableRange Borders;
    ui64 PartitioningVersion = 0;

    bool IsKnown() const {
        return PartitioningVersion != 0;
    }
};

// True when both ranges carry the same key borders: same From/To cells (compared
// byte-wise; borders always come from the same SchemeShard serialization), plus
// matching inclusivity and point flags.
bool SameBorders(const TTableRange& lhs, const TTableRange& rhs);

class IKqpTransactionManager {
public:
    virtual ~IKqpTransactionManager() = default;

    enum EShardState {
        PROCESSING,
        PREPARING,
        PREPARED,
        EXECUTING,
        FINISHED,
        ERROR,
    };

    enum EAction {
        READ = 1,
        WRITE = 2,
        // Shards pessimistically locked via EvLock (TEvLockRows).
        PESSIMISTIC_LOCK = 4,
    };

    using TActionFlags = ui8;

    virtual void AddShard(ui64 shardId, bool isOlap, const TString& path, const TPathId& pathId = {}, const TShardMeta& meta = {}) = 0;
    virtual void AddAction(ui64 shardId, ui8 action) = 0;
    virtual void AddAction(ui64 shardId, ui8 action, ui64 querySpanId) = 0;
    virtual void AddTopic(ui64 topicId, const TString& path) = 0;
    virtual void AddTopicsToShards() = 0;
    virtual bool AddLock(ui64 shardId, const NKikimrDataEvents::TLock& lock, ui64 querySpanId = 0, ui64 deferredVictimQuerySpanId = 0) = 0;

    // Latest partitioning observed by a participant or writer for this table.
    virtual ui64 GetTablePartitioningVersion(const TPathId& pathId) const = 0;

    // After every ReadCommittedRW writer resolve, move retired participants' roles
    // to their physical successors and place each logical lock on its full creation
    // range. This includes lock-only shards and late echoes on unchanged partitions.
    // Inconsistent lock copies return false before placement. Retired shards with
    // roles must have a registered range and precede the resolved partitioning when both versions are known.
    virtual bool UpdateTableParticipants(const TPathId& pathId, const TShardPartitionIndex& index,
        const TVector<NScheme::TTypeInfo>& keyTypes) = 0;

    virtual void BreakLock(ui64 shardId) = 0;
    virtual TVector<NKikimrDataEvents::TLock> GetLocks() const = 0;
    virtual TVector<NKikimrDataEvents::TLock> GetLocks(ui64 shardId) const = 0;

    virtual TTableInfo GetShardTableInfo(ui64 shardId) const = 0;

    virtual const TShardMeta& GetShardMeta(ui64 shardId) const = 0;

    virtual bool ShouldReattach(ui64 shardId, TInstant now, bool notDelivered) = 0;
    virtual void Reattached(ui64 shardId) = 0;
    virtual void SetRestarting(ui64 shardId) = 0;

    struct TReattachState {
        TReattachInfo ReattachInfo;
        ui64 Cookie = 0;
    };

    virtual TReattachState& GetReattachState(ui64 shardId) = 0;

    virtual EShardState GetState(ui64 shardId) const = 0;

    virtual bool HasShard(ui64 shardId) const = 0;

    virtual void SetError(ui64 shardId) = 0;
    virtual void SetError() = 0;

    // Metadata of a table participating in the transaction: the partitioning the
    // table was resolved with when it first joined the transaction (the "initial"
    // partitioning — it does not track later split/merges) and the table's key
    // schema for interpreting its borders.
    struct TTableMeta {
        TPartitioning::TCPtr InitialPartitioning;
        TVector<NScheme::TTypeInfo> KeyColumnTypes;
    };

    // Overwrites any previously stored metadata of the table.
    virtual void SetTableMeta(const TTableId tableId, TTableMeta tableMeta) = 0;
    // Empty (null InitialPartitioning) when the table's metadata was never stored.
    virtual TTableMeta GetTableMeta(const TTableId tableId) const = 0;

    virtual void SetTopicOperations(NTopic::TTopicOperations&& topicOperations) = 0;
    virtual const NTopic::TTopicOperations& GetTopicOperations() const = 0;
    virtual void BuildTopicTxs(NTopic::TTopicOperationTransactions& txs) = 0;
    virtual bool HasTopics() const = 0;
    virtual void SetSkipTopicsConflictCheck(bool skipConflictCheck) = 0;

    virtual void AddParticipantNode(const ui32 nodeId) = 0;
    virtual const THashSet<ui32>& GetParticipantNodes() const = 0;

    virtual bool IsTxPrepared() const = 0;
    virtual bool IsTxFinished() const = 0;

    virtual bool IsReadOnly() const = 0;
    virtual bool IsSingleShard() const = 0;
    virtual bool HasOlapTable() const = 0;

    virtual bool IsEmpty() const = 0;
    virtual bool HasLocks() const = 0;

    virtual void SetAllowVolatile(bool allowVolatile) = 0;
    virtual bool IsVolatile() const = 0;

    virtual bool HasSnapshot() const = 0;
    virtual void SetHasSnapshot(bool hasSnapshot) = 0;

    virtual void SetIsolationLevel(NKqpProto::EIsolationLevel level) = 0;
    virtual NKqpProto::EIsolationLevel GetIsolationLevel() const = 0;

    virtual bool CanUseImmediateCommit() const = 0;

    virtual bool BrokenLocks() const = 0;
    virtual ui64 GetBrokenLocksCount() const = 0;
    virtual const std::optional<NYql::TIssue>& GetLockIssue() const = 0;
    virtual void SetVictimQuerySpanId(ui64 querySpanId) = 0;
    virtual std::optional<ui64> GetVictimQuerySpanId() const = 0;
    virtual std::optional<ui64> LookupVictimQuerySpanId(ui64 shardId, const NKikimrDataEvents::TLock& lock) const = 0;
    virtual void SetShardBreakerQuerySpanId(ui64 shardId, ui64 querySpanId) = 0;
    virtual TVector<ui64> GetShardBreakerQuerySpanIds(ui64 shardId) const = 0;

    virtual const THashSet<ui64>& GetShards() const = 0;
    virtual THashSet<ui64> GetParticipatingShards() const = 0;
    virtual ui64 GetShardsCount() const = 0;

    virtual bool NeedCommit() const = 0;

    virtual ui64 GetCoordinator() const = 0;

    virtual void StartPrepare(bool retryableCommit = false) = 0;
    // Allow re-resolving participants without losing earlier attempts.
    virtual void ResetForCommitRetry() = 0;

    struct TPrepareInfo {
        const THashSet<ui64>& SendingShards;
        const THashSet<ui64>& ReceivingShards;
        std::optional<ui64> Arbiter;
        std::optional<ui64> ArbiterColumnShard;
    };

    virtual TPrepareInfo GetPrepareTransactionInfo() = 0;

    struct TPrepareResult {
        ui64 ShardId;
        ui64 MinStep;
        ui64 MaxStep;
        ui64 Coordinator;
    };

    virtual bool ConsumePrepareTransactionResult(TPrepareResult&& result) = 0;

    virtual void StartExecute() = 0;

    struct TCommitShardInfo {
        ui64 ShardId;
        ui32 AffectedFlags;
    };

    struct TCommitInfo {
        ui64 MinStep;
        ui64 MaxStep;
        ui64 Coordinator;

        TVector<TCommitShardInfo> ShardsInfo;
    };

    virtual TCommitInfo GetCommitInfo() = 0;

    virtual bool ConsumeCommitResult(ui64 shardId) = 0;

    enum class ECommitRetryState {
        NOT_COMMITTED,
        UNDETERMINED,
        COMMITTED,
        FATAL_ABORTED,
    };

    struct TCommitRetryResult {
        ECommitRetryState State;
        ui64 CommittedTxId = 0;
        const NKikimrDataEvents::TEvWriteResult* FatalError = nullptr;
    };

    // Register the original participants and return MayHaveCommittedBefore.
    // IMMEDIATE (txId = 0) may commit as soon as it is sent, without a proposal.
    virtual bool StartCommitAttempt(ui64 txId, THashSet<ui64> participants) = 0;
    virtual void MarkCommitAttemptProposed(ui64 txId) = 0;
    // Only when the proposal could not reach planning or IMMEDIATE could not execute.
    virtual void MarkCommitAttemptNotPlanned(ui64 txId) = 0;
    // The caller filters obsolete cookies. Accepts IMMEDIATE replies, PREPARE
    // errors and results after proposal. Any current shard may replay history.
    // Returns true for the first completion, non-fatal abort or fatal error
    // per attempt and origin so the caller collects its statistics only once.
    virtual bool ConsumeCommitAttemptResult(const NKikimrDataEvents::TEvWriteResult& result) = 0;
    // Choose the final result after the caller has collected all available responses.
    virtual TCommitRetryResult GetCommitRetryResult() const = 0;
    // Choose the client status when another attempt is needed but cannot be started.
    virtual Ydb::StatusIds::StatusCode GetCommitRetryLimitStatus() const = 0;

    virtual const THashSet<ui64>& StartRollback() = 0;
    virtual bool ConsumeRollbackResult(ui64 shardId) = 0;
    virtual bool IsRollBack() const = 0;
};

using IKqpTransactionManagerPtr = std::shared_ptr<IKqpTransactionManager>;

IKqpTransactionManagerPtr CreateKqpTransactionManager(bool collectOnly = false);

}
}
