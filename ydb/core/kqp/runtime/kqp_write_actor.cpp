#include "kqp_write_actor.h"

#include <ydb/core/kqp/tracing/kqp_query_rendering.h>
#include "kqp_buffer_lock_actor.h"
#include "kqp_buffer_lookup_actor.h"
#include "kqp_lock_logging.h"
#include "kqp_write_actor_settings.h"
#include "kqp_write_table.h"
#include "kqp_write_stats.h"
#include "kqp_write_tasks_planner.h"

#include <util/generic/bitmap.h>
#include <util/generic/singleton.h>
#include <ydb/core/actorlib_impl/long_timer.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/engine/minikql/minikql_engine_host.h>
#include <ydb/core/formats/arrow/arrow_batch_builder.h>
#include <ydb/core/kqp/common/buffer/buffer.h>
#include <ydb/core/kqp/common/kqp_data_integrity_trails.h>
#include <ydb/core/kqp/common/kqp_locks_tli_helpers.h>
#include <ydb/core/kqp/common/kqp_shard_meta.h>
#include <ydb/core/kqp/common/kqp_tx_manager.h>
#include <ydb/core/kqp/common/kqp_yql.h>
#include <ydb/core/kqp/common/simple/kqp_event_ids.h>
#include <ydb/core/persqueue/events/global.h>
#include <ydb/core/persqueue/public/write_id.h>
#include <ydb/core/protos/kqp_physical.pb.h>
#include <ydb/core/protos/kqp_physical_types.pb.h>
#include <ydb/core/protos/kqp_stats.pb.h>
#include <ydb/core/protos/kqp_table_sink.pb.h>
#include <ydb/core/protos/query_stats.pb.h>
#include <ydb/core/scheme/scheme_types_proto.h>
#include <ydb/core/tx/data_events/common/error_codes.h>
#include <ydb/core/tx/data_events/events.h>
#include <ydb/core/tx/data_events/payload_helper.h>
#include <ydb/core/tx/data_events/shards_splitter.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/tx/sequenceproxy/public/events.h>
#include <ydb/core/tx/long_tx_service/public/lock_handle.h>
#include <ydb/core/tx/tx.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/library/aclib/user_context.h>
#include <ydb/library/actors/core/actorsystem.h>
#include <ydb/library/actors/core/interconnect.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/wilson_ids/wilson.h>
#include <ydb/library/yql/dq/actors/compute/dq_compute_actor_impl.h>
#include <ydb/library/yql/dq/actors/dq.h>
#include <yql/essentials/public/issue/yql_issue_message.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::KQP_COMPUTE


namespace {
    TDuration CalculateNextAttemptDelay(const NKikimr::NKqp::TWriteActorSettings& settings, ui64 attempt) {
        auto delay = settings.StartRetryDelay;
        for (ui64 index = 0; index < attempt && delay * (1 - settings.UnsertaintyRatio) <= settings.MaxRetryDelay; ++index) {
            delay *= settings.Multiplier;
        }

        delay *= 1 + settings.UnsertaintyRatio * (1 - 2 * RandomNumber<double>());
        delay = Min(delay, settings.MaxRetryDelay);

        return delay;
    }

    NKikimrDataEvents::TEvWrite::TOperation::EOperationType GetOperation(NKikimrKqp::TKqpTableSinkSettings::EType type) {
        switch (type) {
        case NKikimrKqp::TKqpTableSinkSettings::MODE_FILL:
        case NKikimrKqp::TKqpTableSinkSettings::MODE_REPLACE:
            return NKikimrDataEvents::TEvWrite::TOperation::OPERATION_REPLACE;
        case NKikimrKqp::TKqpTableSinkSettings::MODE_UPSERT:
            return NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT;
        case NKikimrKqp::TKqpTableSinkSettings::MODE_UPSERT_INCREMENT:
            return NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT_INCREMENT;
        case NKikimrKqp::TKqpTableSinkSettings::MODE_INSERT:
            return NKikimrDataEvents::TEvWrite::TOperation::OPERATION_INSERT;
        case NKikimrKqp::TKqpTableSinkSettings::MODE_DELETE:
            return NKikimrDataEvents::TEvWrite::TOperation::OPERATION_DELETE;
        case NKikimrKqp::TKqpTableSinkSettings::MODE_UPDATE:
            return NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPDATE;
        default:
            return NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UNSPECIFIED;
        }
    }

    void FillEvWritePrepare(NKikimr::NEvents::TDataEvents::TEvWrite* evWrite,
        ui64 shardId, ui64 txId, const NKikimr::NKqp::IKqpTransactionManagerPtr& txManager)
    {
        evWrite->Record.SetTxId(txId);
        auto* protoLocks = evWrite->Record.MutableLocks();
        protoLocks->SetOp(NKikimrDataEvents::TKqpLocks::Commit);

        const auto prepareSettings = txManager->GetPrepareTransactionInfo();
        if (!prepareSettings.ArbiterColumnShard) {
            for (const ui64 sendingShardId : prepareSettings.SendingShards) {
                protoLocks->AddSendingShards(sendingShardId);
            }
            for (const ui64 receivingShardId : prepareSettings.ReceivingShards) {
                protoLocks->AddReceivingShards(receivingShardId);
            }
            if (prepareSettings.Arbiter) {
                protoLocks->SetArbiterShard(*prepareSettings.Arbiter);
            }
        } else if (prepareSettings.ArbiterColumnShard == shardId
                    && !prepareSettings.SendingShards.empty()
                    && !prepareSettings.ReceivingShards.empty()) {
            protoLocks->SetArbiterColumnShard(*prepareSettings.ArbiterColumnShard);
            for (const ui64 sendingShardId : prepareSettings.SendingShards) {
                protoLocks->AddSendingShards(sendingShardId);
            }
            for (const ui64 receivingShardId : prepareSettings.ReceivingShards) {
                protoLocks->AddReceivingShards(receivingShardId);
            }
        } else if (!prepareSettings.SendingShards.empty()
                    && !prepareSettings.ReceivingShards.empty()) {
            protoLocks->SetArbiterColumnShard(*prepareSettings.ArbiterColumnShard);
            protoLocks->AddSendingShards(*prepareSettings.ArbiterColumnShard);
            protoLocks->AddReceivingShards(*prepareSettings.ArbiterColumnShard);
            if (prepareSettings.SendingShards.contains(shardId)) {
                protoLocks->AddSendingShards(shardId);
            }
            if (prepareSettings.ReceivingShards.contains(shardId)) {
                protoLocks->AddReceivingShards(shardId);
            }
            std::sort(
                std::begin(*protoLocks->MutableSendingShards()),
                std::end(*protoLocks->MutableSendingShards()));
            std::sort(
                std::begin(*protoLocks->MutableReceivingShards()),
                std::end(*protoLocks->MutableReceivingShards()));
        }

        const auto locks = txManager->GetLocks(shardId);
        for (const auto& lock : locks) {
            *protoLocks->AddLocks() = lock;
        }
    }

    void FillEvWriteImmediate(NKikimr::NEvents::TDataEvents::TEvWrite* evWrite,
        ui64 shardId, const NKikimr::NKqp::IKqpTransactionManagerPtr& txManager)
    {
        const auto locks = txManager->GetLocks(shardId);
        if (!locks.empty()) {
            auto* protoLocks = evWrite->Record.MutableLocks();
            protoLocks->SetOp(NKikimrDataEvents::TKqpLocks::Commit);
            protoLocks->AddSendingShards(shardId);
            protoLocks->AddReceivingShards(shardId);
            for (const auto& lock : locks) {
                *protoLocks->AddLocks() = lock;
            }
        }
    }

    void FillEvWriteRollback(NKikimr::NEvents::TDataEvents::TEvWrite* evWrite, ui64 shardId, const NKikimr::NKqp::IKqpTransactionManagerPtr& txManager) {
        auto* protoLocks = evWrite->Record.MutableLocks();
        protoLocks->SetOp(NKikimrDataEvents::TKqpLocks::Rollback);

        const auto locks = txManager->GetLocks(shardId);
        for (const auto& lock : locks) {
            *protoLocks->AddLocks() = lock;
        }
    }

    struct TTopicCommitParticipants {
        NKikimrPQ::TDataTransaction Common;
        THashSet<ui64> SelfSenders;
        THashSet<ui64> SelfReceivers;
    };

    TTopicCommitParticipants GetTopicCommitParticipants(bool immediate, const NKikimr::NKqp::IKqpTransactionManagerPtr& txManager) {
        TTopicCommitParticipants result;
        auto& common = result.Common;
        common.SetOp(NKikimrPQ::TDataTransaction::Commit);
        const auto& topics = txManager->GetTopicOperations();
        if (immediate) {
            for (ui64 id : topics.GetSendingTabletIds()) {
                common.AddSendingShards(id);
            }
            for (ui64 id : topics.GetReceivingTabletIds()) {
                common.AddReceivingShards(id);
            }
            YDB_LOG_ENSURE(common.GetSendingShards().size() <= 1 && common.GetReceivingShards().size() == 1);
            return result;
        }

        const auto prepare = txManager->GetPrepareTransactionInfo();
        if (prepare.ArbiterColumnShard) {
            common.AddSendingShards(*prepare.ArbiterColumnShard);
            common.AddReceivingShards(*prepare.ArbiterColumnShard);
            return result;
        }

        // Without peer exchange a topic tablet needs only its own entry and the
        // non-topic participants. Partition the lists once for the whole proposal.
        THashSet<ui64> peers;
        if (topics.ShouldOmitPeerTopicTabletsForPredicateExchange()) {
            for (ui64 id : topics.GetSendingTabletIds()) {
                peers.insert(id);
            }
            for (ui64 id : topics.GetReceivingTabletIds()) {
                peers.insert(id);
            }
        }
        for (ui64 id : prepare.SendingShards) {
            if (peers.contains(id)) {
                result.SelfSenders.insert(id);
            } else {
                common.AddSendingShards(id);
            }
        }
        for (ui64 id : prepare.ReceivingShards) {
            if (peers.contains(id)) {
                result.SelfReceivers.insert(id);
            } else {
                common.AddReceivingShards(id);
            }
        }
        return result;
    }

    std::optional<NKikimrDataEvents::TMvccSnapshot> GetOptionalMvccSnapshot(const NKikimrKqp::TKqpTableSinkSettings& settings) {
        if (settings.HasMvccSnapshot()) {
            return settings.GetMvccSnapshot();
        } else {
            return std::nullopt;
        }
    }

    std::optional<NKikimr::NKqp::TCommitTimestamp> ExtractCommitTimestamp(const NKikimrDataEvents::TEvWriteResult& record) {
        if (!record.HasStep()) {
            return std::nullopt;
        }
        return NKikimr::NKqp::TCommitTimestamp{record.GetStep(), record.GetTxId()};
    }

    std::optional<bool> HandleAttachResult(NKikimr::NKqp::IKqpTransactionManagerPtr& txManager, NKikimr::TEvDataShard::TEvProposeTransactionAttachResult::TPtr& ev) {
        const auto& record = ev->Get()->Record;
        const ui64 shardId = record.GetTabletId();

        YDB_LOG_ENSURE(txManager->HasShard(shardId));
        const auto& reattachState = txManager->GetReattachState(shardId);
        if (reattachState.Cookie != ev->Cookie) {
            return std::nullopt;
        }

        const auto shardState = txManager->GetState(shardId);
        switch (shardState) {
            case NKikimr::NKqp::IKqpTransactionManager::EXECUTING:
            case NKikimr::NKqp::IKqpTransactionManager::PREPARED:
                break;
            case NKikimr::NKqp::IKqpTransactionManager::FINISHED:
            case NKikimr::NKqp::IKqpTransactionManager::ERROR:
                return std::nullopt;
            case NKikimr::NKqp::IKqpTransactionManager::PREPARING:
            case NKikimr::NKqp::IKqpTransactionManager::PROCESSING:
                YQL_ENSURE(false);
        }

        if (record.GetStatus() == NKikimrProto::OK) {
            // Transaction still exists at this shard
            txManager->Reattached(shardId);
        }
        return record.GetStatus() == NKikimrProto::OK;
    }

    bool HandleTransactionRestart(NKikimr::NKqp::IKqpTransactionManagerPtr& txManager, NKikimr::TEvDataShard::TEvProposeTransactionRestart::TPtr& ev) {
        const auto& record = ev->Get()->Record;
        const ui64 shardId = record.GetTabletId();

        // Restarts are only signaled after PREPARE started, so the shard must
        // still be registered: a reroute (which erases the shard) cannot happen
        // past that point.
        YDB_LOG_ENSURE(txManager->HasShard(shardId));
        switch (txManager->GetState(shardId)) {
            case NKikimr::NKqp::IKqpTransactionManager::PREPARED:
            case NKikimr::NKqp::IKqpTransactionManager::EXECUTING: {
                txManager->SetRestarting(shardId);
                return true;
            }
            case NKikimr::NKqp::IKqpTransactionManager::PREPARING: {
                return false;
            }
            case NKikimr::NKqp::IKqpTransactionManager::FINISHED:
            case NKikimr::NKqp::IKqpTransactionManager::ERROR: {
                return true;
            }
            case NKikimr::NKqp::IKqpTransactionManager::PROCESSING: {
                YQL_ENSURE(false);
            }
        }
        return true;
    }

    const TStringBuf ConflictWithExistingKeyErrorText = "Conflict with existing key.";
    const TStringBuf DuplicateKeyErrorText = "Duplicated keys found.";
    constexpr ui64 RollbackMessageCookie = 1;
}


namespace NKikimr {
namespace NKqp {

class TKqpTableWriteActor;

struct IKqpTableWriterCallbacks {
    virtual ~IKqpTableWriterCallbacks() = default;

    // False if processing a ready writer failed and the owner stopped it.
    virtual bool OnReady(TKqpTableWriteActor& writer) = 0;

    // Called after writes, token close, buffer flushes, shard ACKs and successful partition resolution.
    // The buffer actor accounts for the writer's memory delta on every call. If needsFlush is true,
    // it also marks the writer for the next flush under memory pressure.
    virtual void OnWriterChanged(TKqpTableWriteActor&, bool /*needsFlush*/) {}

    // EvWrite statuses
    virtual void OnPrepared(IKqpTransactionManager::TPrepareResult&& preparedInfo, ui64 dataSize) = 0;
    virtual void OnCommitted(ui64 shardId, ui64 dataSize, std::optional<TCommitTimestamp> writeResultTimestamp = {}) = 0;
    virtual void OnMessageAcknowledged(TKqpTableWriteActor& writer, ui64 shardId,
        const IShardedWriteController::TMessageAcknowledgedResult& result) = 0;

    virtual void OnError(NYql::NDqProto::StatusIds::StatusCode statusCode, NYql::EYqlIssueCode id, const TString& message, const NYql::TIssues& subIssues) = 0;
    virtual void OnError(NYql::NDqProto::StatusIds::StatusCode statusCode, NYql::TIssues&& issues) = 0;

    virtual void OnLocksBrokenError(ui64 shardId, NYql::NDqProto::StatusIds::StatusCode statusCode, NYql::TIssues&& issues) {
        Y_UNUSED(shardId);
        OnError(statusCode, std::move(issues));
    }

    // ONLY FOR READ COMMITTED!
    // A RefreshPartitioning() round (pre-prepare re-resolve) has finished for this
    // actor: the resolve completed and all in-flight (re-routed) batches were
    // acknowledged, so it is safe to switch the actor to PREPARE mode.
    virtual bool OnResolveCompleted() { return false; }
};

struct TKqpTableWriterStatistics {
    ui64 ReadRows = 0;
    ui64 ReadBytes = 0;
    ui64 WriteRows = 0;
    ui64 WriteBytes = 0;
    ui64 EraseRows = 0;
    ui64 EraseBytes = 0;
    std::optional<ui64> AffectedRows;
    ui64 LocksBrokenAsBreaker = 0;
    ui64 LocksBrokenAsVictim = 0;
    TVector<ui64> BreakerQuerySpanIds;
    TVector<ui64> DeferredBreakerQuerySpanIds;
    TVector<ui32> DeferredBreakerNodeIds;

    THashSet<ui64> AffectedPartitions;


    void UpdateStats(const NKikimrQueryStats::TTxStats& txStats, const TTableId& tableId) {
        for (const auto& tableAccessStats : txStats.GetTableAccessStats()) {
            YQL_ENSURE(tableAccessStats.GetTableInfo().GetPathId() == tableId.PathId.LocalPathId);
            ReadRows += tableAccessStats.GetSelectRow().GetRows();
            ReadRows += tableAccessStats.GetSelectRange().GetRows();
            ReadBytes += tableAccessStats.GetSelectRow().GetBytes();
            ReadBytes += tableAccessStats.GetSelectRange().GetBytes();
            WriteRows += tableAccessStats.GetUpdateRow().GetRows();
            WriteBytes += tableAccessStats.GetUpdateRow().GetBytes();
            EraseRows += tableAccessStats.GetEraseRow().GetRows();
            EraseBytes += tableAccessStats.GetEraseRow().GetBytes();
            if (tableAccessStats.HasAffectedRows()) {
                AffectedRows = AffectedRows.value_or(0) + tableAccessStats.GetAffectedRows();
            }
        }

        for (const auto& perShardStats : txStats.GetPerShardStats()) {
            AffectedPartitions.insert(perShardStats.GetShardId());
        }

        LocksBrokenAsBreaker += txStats.GetLocksBrokenAsBreaker();
        LocksBrokenAsVictim += txStats.GetLocksBrokenAsVictim();
        if (txStats.GetLocksBrokenAsBreaker() > 0 && txStats.BreakerQuerySpanIdsSize() > 0) {
            for (ui64 id : txStats.GetBreakerQuerySpanIds()) {
                BreakerQuerySpanIds.push_back(id);
            }
        }
        if (txStats.DeferredBreakerQuerySpanIdsSize() > 0) {
            for (size_t i = 0; i < static_cast<size_t>(txStats.DeferredBreakerQuerySpanIdsSize()); ++i) {
                DeferredBreakerQuerySpanIds.push_back(txStats.GetDeferredBreakerQuerySpanIds(i));
                DeferredBreakerNodeIds.push_back(
                    i < static_cast<size_t>(txStats.DeferredBreakerNodeIdsSize()) ? txStats.GetDeferredBreakerNodeIds(i) : 0u);
            }
        }
    }

    static void AddLockStats(TWriteStatsAccumulator& stats, ui64 brokenAsBreaker, ui64 brokenAsVictim,
        const TVector<ui64>& breakerQuerySpanIds = {},
        const TVector<ui64>& deferredBreakerQuerySpanIds = {},
        const TVector<ui32>& deferredBreakerNodeIds = {})
    {
        auto& locks = stats.LockStats();
        locks.SetBrokenAsBreaker(
            locks.GetBrokenAsBreaker() + brokenAsBreaker);
        locks.SetBrokenAsVictim(
            locks.GetBrokenAsVictim() + brokenAsVictim);
        for (ui64 id : breakerQuerySpanIds) {
            locks.AddBreakerQuerySpanIds(id);
        }
        for (size_t i = 0; i < deferredBreakerQuerySpanIds.size(); ++i) {
            locks.AddDeferredBreakerQuerySpanIds(deferredBreakerQuerySpanIds[i]);
            locks.AddDeferredBreakerNodeIds(
                i < deferredBreakerNodeIds.size() ? deferredBreakerNodeIds[i] : 0u);
        }
    }

    void FillStats(TWriteStatsAccumulator& stats, const TString& tablePath) {
        AddLockStats(stats, LocksBrokenAsBreaker, LocksBrokenAsVictim, BreakerQuerySpanIds,
                     DeferredBreakerQuerySpanIds, DeferredBreakerNodeIds);
        LocksBrokenAsBreaker = 0;
        LocksBrokenAsVictim = 0;
        BreakerQuerySpanIds.clear();
        DeferredBreakerQuerySpanIds.clear();
        DeferredBreakerNodeIds.clear();

        if (ReadRows + WriteRows + EraseRows == 0) {
            // Avoid empty table_access stats
            return;
        }
        auto& tableStats = stats.Table(tablePath);
        tableStats.SetReadRows(tableStats.GetReadRows() + ReadRows);
        tableStats.SetReadBytes(tableStats.GetReadBytes() + ReadBytes);
        tableStats.SetWriteRows(tableStats.GetWriteRows() + WriteRows);
        tableStats.SetWriteBytes(tableStats.GetWriteBytes() + WriteBytes);
        tableStats.SetEraseRows(tableStats.GetEraseRows() + EraseRows);
        tableStats.SetEraseBytes(tableStats.GetEraseBytes() + EraseBytes);
        if (AffectedRows) {
            tableStats.SetAffectedRows(tableStats.GetAffectedRows() + *AffectedRows);
        }

        ReadRows = 0;
        ReadBytes = 0;
        WriteRows = 0;
        WriteBytes = 0;
        EraseRows = 0;
        EraseBytes = 0;
        AffectedRows.reset();

        tableStats.SetAffectedPartitions(
            tableStats.GetAffectedPartitions() + AffectedPartitions.size());
        AffectedPartitions.clear();
    }
};

// Whether writes of this transaction participate in the WriteSeqNum protocol —
// the only user of the split/merge partitioning metadata
// for write ordering and commit participants, so shard metas are collected only then.
// Shared by the table write actor (its AttachWriteSeqNum member) and the buffer
// write actor (which serves tables with different schemas and becomes
// InconsistentTx only with the first write task).
bool ShouldAttachWriteSeqNum(bool inconsistentTx, bool isOlap) {
    return AppData()->FeatureFlags.GetEnableDataShardUncommittedWriteSeqNum()
        && !inconsistentTx
        && !isOlap;
}

static void CountShardWrite(TKqpCounters& counters, bool isPrepare, ui64 dataSize, ui64 operations) {
    (isPrepare ? counters.WriteActorPrepareWrites : counters.WriteActorImmediateWrites)->Inc();
    counters.WriteActorWritesSizeHistogram->Collect(dataSize);
    counters.WriteActorWritesOperationsHistogram->Collect(operations);
}

static void CountShardWriteResult(TKqpCounters& counters, bool local) {
    (local ? counters.WriteActorLocalShardWrites : counters.WriteActorRemoteShardWrites)->Inc();
}

class TKqpTableWriteActor : public TActorBootstrapped<TKqpTableWriteActor> {
    using TBase = TActorBootstrapped<TKqpTableWriteActor>;

    struct TEvPrivate {
        enum EEv {
            EvShardRetry = EventSpaceBegin(TKikimrEvents::ES_PRIVATE),
            EvResolveRequestPlanned,
            EvReattachToShard,
        };

        struct TEvShardRetry : public TEventLocal<TEvShardRetry, EvShardRetry> {
            ui64 ShardId;
            ui64 Cookie;

            TEvShardRetry(ui64 shardId, ui64 cookie)
                : ShardId(shardId)
                , Cookie(cookie) {
            }
        };

        struct TEvResolveRequestPlanned : public TEventLocal<TEvResolveRequestPlanned, EvResolveRequestPlanned> {
        };

        struct TEvReattachToShard : public TEventLocal<TEvReattachToShard, EvReattachToShard> {
            const ui64 TabletId;

            explicit TEvReattachToShard(ui64 tabletId)
                : TabletId(tabletId) {}
        };
    };

    enum class EMode {
        WRITE,
        PREPARE,
        COMMIT,
        IMMEDIATE_COMMIT,
    };

public:
    TKqpTableWriteActor(
        IKqpTableWriterCallbacks* callbacks,
        const TString& database,
        const TTableId& tableId,
        const TStringBuf tablePath,
        const ui64 lockTxId,
        const ui64 lockNodeId,
        const bool inconsistentTx,
        const bool isOlap,
        TVector<NScheme::TTypeInfo> keyColumnTypes,
        std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> alloc,
        const std::optional<NKikimrDataEvents::TMvccSnapshot>& mvccSnapshot,
        const NKikimrDataEvents::ELockMode lockMode,
        const bool collectAffectedRows,
        const IKqpTransactionManagerPtr& txManager,
        const ui64 dataShardMaxWritePayloadBytes,
        const TActorId sessionActorId,
        TIntrusivePtr<TKqpCounters> counters,
        TIntrusivePtr<NACLib::TUserContext> userCtx)
        : MessageSettings(GetWriteActorSettings())
        , Alloc(alloc)
        , CommitMvccSnapshot(mvccSnapshot)
        , LockMode(lockMode)
        , CollectAffectedRows(collectAffectedRows)
        , Database(database)
        , TableId(tableId)
        , TablePath(tablePath)
        , LockTxId(lockTxId)
        , LockNodeId(lockNodeId)
        , InconsistentTx(inconsistentTx)
        , IsOlap(isOlap)
        , AttachWriteSeqNum(ShouldAttachWriteSeqNum(inconsistentTx, isOlap))
        , KeyColumnTypes(std::move(keyColumnTypes))
        , Callbacks(callbacks)
        , TxManager(txManager ? txManager : CreateKqpTransactionManager(/* collectOnly= */ true))
        , Counters(counters)
        , UserCtx(userCtx)
    {
        YDB_LOG_ENSURE(lockMode == NKikimrDataEvents::OPTIMISTIC_SNAPSHOT_ISOLATION || !CommitMvccSnapshot);
        // A non-inconsistent write always has a lock id (assigned by the executer).
        YDB_LOG_ENSURE(inconsistentTx || lockTxId != 0);
        LogPrefix = TStringBuilder() << "Table: `" << TablePath << "` (" << TableId << "), " << "SessionActorId: " << sessionActorId;
        ShardedWriteController = CreateShardedWriteController(
            TShardedWriteControllerSettings {
                .MemoryLimitTotal = MessageSettings.InFlightMemoryLimitPerActorBytes,
                .ColumnShardMaxOperationBytes = MessageSettings.ColumnShardMaxOperationBytes,
                .DataShardMaxWritePayloadBytes = dataShardMaxWritePayloadBytes,
                .Inconsistent = InconsistentTx,
                .EnableWriteSeqNum = AttachWriteSeqNum,
                .WriterIndex = WriterIndex,
            },
            Alloc);

        Counters->WriteActorsCount->Inc();
    }

    ~TKqpTableWriteActor() {
        ClearMkqlData();
    }

    // Set the current query's SpanId before processing each batch.
    // This ensures UpdateShards/AddAction passes the correct per-query SpanId to TxManager.
    void SetCurrentQuerySpanId(ui64 querySpanId) {
        CurrentQuerySpanId = querySpanId;
    }

    // Set collect_affected_rows for the current batch. The write actor may be
    // reused across statements of an interactive tx (via the buffer actor),
    // where each statement may have its own CollectAffectedRows setting.
    void SetCollectAffectedRows(bool collectAffectedRows) {
        CollectAffectedRows = collectAffectedRows;
    }

    void Bootstrap() {
        LogPrefix = TStringBuilder() << "SelfId: " << this->SelfId() << ", " << LogPrefix;
        Become(&TKqpTableWriteActor::StateProcessing);
        // Rollback may start between registration and delivery of the bootstrap event.
        // The buffer still owns this writer, but its rollback targets are already fixed.
        if (TxManager->IsRollBack()) {
            return;
        }
        try {
            const auto partitioning = TxManager->GetTableMeta(TableId).InitialPartitioning;
            if (!partitioning) {
                StartResolve();
            } else {
                Partitioning = partitioning;
                Prepare();
            }
        } catch (const TMemoryLimitExceededException&) {
            RuntimeError(
                NYql::NDqProto::StatusIds::PRECONDITION_FAILED,
                NYql::TIssuesIds::KIKIMR_PRECONDITION_FAILED,
                TStringBuilder() << "Memory limit exception"
                    << ", current limit is " << Alloc->GetLimit() << " bytes.");
        } catch (...) {
            RuntimeError(
                NYql::NDqProto::StatusIds::INTERNAL_ERROR,
                NYql::TIssuesIds::KIKIMR_INTERNAL_ERROR,
                CurrentExceptionMessage());
        }
    }

    static constexpr char ActorName[] = "KQP_TABLE_WRITE_ACTOR";

    i64 GetMemory() const {
        return IsReady()
            ? ShardedWriteController->GetMemory()
            : 0;
    }

    i64 TakeMemoryDelta() {
        const i64 memory = GetMemory();
        return memory - std::exchange(ReportedMemory, memory);
    }

    bool IsReady() const {
        return ShardedWriteController->IsReady();
    }

    bool IsEmpty() const {
        return ShardedWriteController->IsEmpty();
    }

    bool IsFlushComplete() const {
        return !ResolvePending && IsReady() && IsEmpty();
    }

    const TTableId& GetTableId() const {
        return TableId;
    }

    TVector<NKikimrDataEvents::TLock> GetLocks() const {
        return TxManager->GetLocks();
    }

    TVector<ui64> GetShardsIds() const {
        return ShardedWriteController->GetShardsIds();
    }

    std::optional<size_t> GetShardsCount() const {
        return InconsistentTx
            ? std::nullopt
            : std::optional<size_t>(ShardedWriteController->GetShardsCount());
    }

    using TWriteToken = IShardedWriteController::TWriteToken;

    // FIXME: Why keyColumnsMetadata is passed both here and in constructor keyColumnTypes?
    void Open(
        const TWriteToken token,
        const NKikimrDataEvents::TEvWrite::TOperation::EOperationType operationType,
        TVector<NKikimrKqp::TKqpColumnMetadataProto> keyColumnsMetadata,
        TVector<NKikimrKqp::TKqpColumnMetadataProto> columnsMetadata,
        ui32 defaultColumnsCount,
        const std::optional<NKikimrDataEvents::TMvccSnapshot>& mvccSnapshot) {
        YQL_ENSURE(!Closed);
        ShardedWriteController->Open(
            token,
            TableId,
            operationType,
            std::move(keyColumnsMetadata),
            std::move(columnsMetadata),
            defaultColumnsCount,
            mvccSnapshot);

        // At current time only insert operation can fail.
        NeedToFlushBeforeCommit |= (operationType == NKikimrDataEvents::TEvWrite::TOperation::OPERATION_INSERT);

        // Associate this token with the current query's SpanId for TLI lock-break attribution.
        // This ensures each batch created from this token carries the correct QuerySpanId,
        // even when batches from multiple queries are later combined into a single EvWrite.
        ShardedWriteController->SetTokenQuerySpanId(token, CurrentQuerySpanId);

        YDB_LOG_DEBUG("Open",
            {"logPrefix", this->LogPrefix},
            {"token", token});
    }

    void Write(
            const TWriteToken token,
            IDataBatchPtr data) {
        YQL_ENSURE(!Closed);
        YQL_ENSURE(ShardedWriteController);
        YDB_LOG_DEBUG("Write",
            {"logPrefix", this->LogPrefix},
            {"token", token});
        ShardedWriteController->Write(token, std::move(data));
        // Switching tokens can queue the previous token's batches for shards. Register those participants now.
        UpdateShards();
        Callbacks->OnWriterChanged(*this, /*needsFlush=*/true);
    }

    void Close(TWriteToken token) {
        YQL_ENSURE(!Closed);
        YQL_ENSURE(ShardedWriteController);
        YDB_LOG_DEBUG("Close",
            {"logPrefix", this->LogPrefix},
            {"token", token});

        ShardedWriteController->Close(token);
        Callbacks->OnWriterChanged(*this, /*needsFlush=*/true);
    }

    void Close() {
        YQL_ENSURE(!Closed);
        YQL_ENSURE(ShardedWriteController);
        YQL_ENSURE(ShardedWriteController->IsAllWritesClosed());
        Closed = true;
        ShardedWriteController->Close();
    }

    void CleanupClosedTokens() {
        YQL_ENSURE(ShardedWriteController);
        ShardedWriteController->CleanupClosedTokens();
        NeedToFlushBeforeCommit = false;
    }

    void SetParentTraceId(NWilson::TTraceId traceId) {
        ParentTraceId = std::move(traceId);
    }

    bool IsClosed() const {
        return Closed;
    }

    bool IsFinished() const {
        return IsClosed() && ShardedWriteController->IsAllWritesFinished();
    }

    STFUNC(StateProcessing) {
        // The buffer may start rollback while this writer awaits SchemeCache.
        // A late reply would reroute writes after the rollback targets were chosen.
        // The buffer receives the rollback replies and keeps the writer for stats.
        if (TxManager->IsRollBack()) {
            return;
        }
        try {
            switch (ev->GetTypeRewrite()) {
                hFunc(NKikimr::NEvents::TDataEvents::TEvWriteResult, Handle);
                hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, Handle);
                hFunc(TEvTxProxySchemeCache::TEvResolveKeySetResult, Handle);
                hFunc(TEvDataShard::TEvProposeTransactionAttachResult, Handle);
                hFunc(TEvPrivate::TEvReattachToShard, Handle);
                hFunc(TEvDataShard::TEvProposeTransactionRestart, Handle);
                hFunc(TEvPipeCache::TEvDeliveryProblem, Handle);
                hFunc(TEvPrivate::TEvShardRetry, Handle);
                hFunc(TEvPrivate::TEvResolveRequestPlanned, Handle);
                hFunc(TEvDataShard::TEvOverloadReady, Handle);
                hFunc(TEvColumnShard::TEvOverloadReady, Handle);
                IgnoreFunc(TEvInterconnect::TEvNodeConnected);
                IgnoreFunc(TEvTxProxySchemeCache::TEvInvalidateTableResult);
            default:
                YDB_LOG_ENSURE(false,
                    {"unknownMessage", ev->GetTypeRewrite()});
            }
        } catch (const TMemoryLimitExceededException&) {
            RuntimeError(
                NYql::NDqProto::StatusIds::PRECONDITION_FAILED,
                NYql::TIssuesIds::KIKIMR_PRECONDITION_FAILED,
                TStringBuilder() << "Memory limit exception"
                    << ", current limit is " << Alloc->GetLimit() << " bytes.");
            return;
        } catch (...) {
            RuntimeError(
                NYql::NDqProto::StatusIds::INTERNAL_ERROR,
                NYql::TIssuesIds::KIKIMR_INTERNAL_ERROR,
                CurrentExceptionMessage());
            return;
        }
    }

    void StartResolve() {
        if (!ResolvePending) {
            ResolvePending = true;
            SendResolveRequest();
        }
    }

    void SendResolveRequest() {
        YDB_LOG_ENSURE(ResolvePending);
        TableWriteActorSpan = NWilson::TSpan(TWilsonKqp::TableWriteActor, NWilson::TTraceId(ParentTraceId),
            "Resolve table", NWilson::EFlags::AUTO_END);

        if (IsOlap) {
            ResolveTable();
        } else {
            ResolveShards();
        }
    }

    void PlanResolve() {
        YDB_LOG_DEBUG("Scheduling table resolve retry with delay.",
            {"logPrefix", this->LogPrefix},
            {"nextAttemptDelay", CalculateNextAttemptDelay(MessageSettings, ResolveAttempts)});
        TlsActivationContext->Schedule(
            CalculateNextAttemptDelay(MessageSettings, ResolveAttempts),
            IEventHandle::Create(SelfId(), SelfId(), NActors::NewEvent<TEvPrivate::TEvResolveRequestPlanned>(), 0, 0));
    }

    void Handle(TEvPrivate::TEvResolveRequestPlanned::TPtr&) {
        SendResolveRequest();
    }

    void ResolveTable() {
        Counters->WriteActorsShardResolve->Inc();
        SchemeEntry.reset();
        Partitioning.reset();

        if (ResolveAttempts++ >= MessageSettings.MaxResolveAttempts) {
            YDB_LOG_ERROR("Too many table resolve attempts exceeded.",
                {"logPrefix", this->LogPrefix},
                {"tablePath", TablePath},
                {"tableId", TableId});
            RuntimeError(
                NYql::NDqProto::StatusIds::SCHEME_ERROR,
                NYql::TIssuesIds::KIKIMR_SCHEME_ERROR,
                TStringBuilder()
                << "Too many table resolve attempts for table `" << TablePath << "`.");
            return;
        }

        YDB_LOG_DEBUG("Resolve",
            {"logPrefix", this->LogPrefix},
            {"tableId", TableId});
        TAutoPtr<NSchemeCache::TSchemeCacheNavigate> request(new NSchemeCache::TSchemeCacheNavigate());
        request->DatabaseName = Database;
        NSchemeCache::TSchemeCacheNavigate::TEntry entry;
        entry.TableId = TableId;
        entry.RequestType = NSchemeCache::TSchemeCacheNavigate::TEntry::ERequestType::ByTableId;
        entry.Operation = NSchemeCache::TSchemeCacheNavigate::OpTable;
        entry.SyncVersion = false;
        entry.ShowPrivatePath = true;
        request->ResultSet.emplace_back(entry);

        Send(MakeSchemeCacheID(), NActors::NewEvent<TEvTxProxySchemeCache::TEvNavigateKeySet>(request), 0, 0, TableWriteActorSpan.GetTraceId());
    }

    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        auto& resultSet = ev->Get()->Request->ResultSet;
        YQL_ENSURE(resultSet.size() == 1);

        if (ev->Get()->Request->ErrorCount > 0) {
            YDB_LOG_ERROR("Failed to resolve table from scheme cache.",
                {"logPrefix", this->LogPrefix},
                {"table", TableId},
                {"entry", resultSet[0]});
            PlanResolve();
            return;
        }

        SchemeEntry = resultSet[0];

        YDB_LOG_DEBUG("Table resolved from scheme cache.",
            {"logPrefix", this->LogPrefix},
            {"tableId", TableId},
            {"tablePath", TablePath},
            {"schemaVersion", TableId.SchemaVersion});

        if (TableId.SchemaVersion != SchemeEntry->TableId.SchemaVersion) {
            RuntimeError(
                NYql::NDqProto::StatusIds::SCHEME_ERROR,
                NYql::TIssuesIds::KIKIMR_SCHEME_ERROR,
                TStringBuilder() << "Schema was updated.");
            return;
        }

        YQL_ENSURE(IsOlap && (SchemeEntry->Kind == NSchemeCache::TSchemeCacheNavigate::KindColumnTable));

        Prepare();
    }

    void ResolveShards() {
        YQL_ENSURE(!KeyColumnTypes.empty());
        YDB_LOG_DEBUG("Resolve shards",
            {"logPrefix", this->LogPrefix},
            {"tableId", TableId});

        // CTAS (inconsistent) may stream to either row or column tables, and the
        // consistent row-table move-retry resolves this way too.
        YDB_LOG_ENSURE(InconsistentTx || !IsOlap);

        const TVector<TCell> minKey(KeyColumnTypes.size());
        const TTableRange range(minKey, true, {}, false, false);
        YQL_ENSURE(range.IsFullRange(KeyColumnTypes.size()));
        auto keyRange = MakeHolder<TKeyDesc>(
            TableId,
            range,
            TKeyDesc::ERowOperation::Update, // Only for CTAS
            KeyColumnTypes,
            TVector<TKeyDesc::TColumnOp>{});

        TAutoPtr<NSchemeCache::TSchemeCacheRequest> request(new NSchemeCache::TSchemeCacheRequest());
        request->DatabaseName = Database;
        request->ResultSet.emplace_back(std::move(keyRange));

        TAutoPtr<TEvTxProxySchemeCache::TEvResolveKeySet> resolveReq(NActors::NewEvent<TEvTxProxySchemeCache::TEvResolveKeySet>(request));
        Send(MakeSchemeCacheID(), resolveReq.Release(), 0, 0, TableWriteActorSpan.GetTraceId());
    }

    void Handle(TEvTxProxySchemeCache::TEvResolveKeySetResult::TPtr& ev) {
        auto* request = ev->Get()->Request.Get();

        if (request->ErrorCount > 0) {
            YDB_LOG_ERROR("Failed to resolve table shards from scheme cache.",
                {"logPrefix", this->LogPrefix},
                {"table", TableId});
            // For inconsistent-tx (streaming) row-table writes there was no attempt
            // counter here, so a deleted table caused an infinite internal retry loop
            // inside the actor.  Mirror the OLAP path: after MaxResolveAttempts give
            // up and surface a SCHEME_ERROR so the session actor can propagate it to
            // the streaming-query retry policy (which will restart the whole execution).
            if (ResolveAttempts++ >= MessageSettings.MaxResolveAttempts) {
                RuntimeError(
                    NYql::NDqProto::StatusIds::SCHEME_ERROR,
                    NYql::TIssuesIds::KIKIMR_SCHEME_ERROR,
                    TStringBuilder()
                        << "Too many table resolve attempts for table `" << TablePath << "`.");
                return;
            }
            PlanResolve();
            return;
        }

        YQL_ENSURE(request->ResultSet.size() == 1);
        Partitioning = std::move(request->ResultSet[0].KeyDescription->Partitioning);

        YDB_LOG_DEBUG("Table shards resolved from scheme cache.",
            {"logPrefix", this->LogPrefix},
            {"tableId", TableId},
            {"partitionsCount", Partitioning->Size()});

        const bool repeatResolve = bool(ShardedWriteController->GetPartitioning());
        if (!Prepare()) {
            return;
        }

        UpdateShards();
        // OnReady handles flush triggers, including on the first resolve. Only a
        // routing refresh can leave an earlier flush waiting to resume.
        if (repeatResolve) {
            SendToShards(ShardedWriteController->GetPendingFlushShards());
        }
    }

    void OnOverloadReady(const ui64 shardId, const ui64 seqNo) {
        if (!ShardedWriteController->HasShard(shardId)) {
            // The shard was removed by a reroute after a split/merge: a late
            // TEvOverloadReady for the dead tablet (sent after an overload wait that
            // outlived the reroute) is stale.
            YDB_LOG_INFO("Ignoring TEvOverloadReady for a shard removed by a reroute.",
                {"logPrefix", this->LogPrefix},
                {"shardID", shardId});
            return;
        }
        const auto metadata = ShardedWriteController->GetMessageMetadata(shardId);
        if (metadata && seqNo + 1 == metadata->NextOverloadSeqNo) {
            YDB_LOG_DEBUG("Retry Overloaded",
                {"logPrefix", this->LogPrefix},
                {"shardID", shardId});
            ShardedWriteController->ResetRetries(shardId, metadata->Cookie);
            SendDataToShard(shardId);
        }
    }

    void Handle(TEvDataShard::TEvOverloadReady::TPtr& ev) {
        auto& record = ev->Get()->Record;
        const ui64 shardId = record.GetTabletID();
        const ui64 seqNo = record.GetSeqNo();

        OnOverloadReady(shardId, seqNo);
    }

    void Handle(TEvColumnShard::TEvOverloadReady::TPtr& ev) {

        auto& record = ev->Get()->Record;
        const ui64 shardId = record.GetTabletID();
        const ui64 seqNo = record.GetSeqNo();

        OnOverloadReady(shardId, seqNo);
    }

    void Handle(NKikimr::NEvents::TDataEvents::TEvWriteResult::TPtr& ev) {
        auto getIssues = [&ev]() {
            NYql::TIssues issues;
            NYql::IssuesFromMessage(ev->Get()->Record.GetIssues(), issues);
            return issues;
        };

        YDB_LOG_DEBUG("Recv EvWriteResult",
            {"logPrefix", this->LogPrefix},
            {"shardID", ev->Get()->Record.GetOrigin()},
            {"status", NKikimrDataEvents::TEvWriteResult::EStatus_Name(ev->Get()->GetStatus())},
            {"txId", ev->Get()->Record.GetTxId()},
            {"locks", FormatLocksForLog(ev->Get()->Record.GetTxLocks())},
            {"cookie", ev->Cookie});

        // All EvWrites in TKqpTableWriteActor are sent with Cookie >= 1
        YDB_LOG_ENSURE(ev->Cookie != 0);

        if (!ShardedWriteController->HasShard(ev->Get()->Record.GetOrigin())) {
            // TODO: in future don't ignore non-retryable errors and fail immediately
            YDB_LOG_INFO("Ignoring a late TEvWriteResult for a shard removed by a reroute.",
                {"logPrefix", this->LogPrefix},
                {"tabletId", ev->Get()->Record.GetOrigin()},
                {"status", NKikimrDataEvents::TEvWriteResult::EStatus_Name(ev->Get()->GetStatus())});
            return;
        }

        // Only results of the last sent message are processed (see IsSupersededWriteResult).

        const auto metadata = ShardedWriteController->GetMessageMetadata(ev->Get()->Record.GetOrigin());

        TxManager->AddParticipantNode(ev->Sender.NodeId());

        CountShardWriteResult(*Counters, ev->Sender.NodeId() == SelfId().NodeId());

        if (!(Mode == EMode::COMMIT && ev->Get()->Record.GetTxId() == *TxId) // not commit response
                && IsSupersededWriteResult(ev->Cookie, metadata)
                && IsIgnorableSupersededStatus(ev->Get()->GetStatus())) {
            YDB_LOG_DEBUG("Ignored a result of a superseded or unknown message.",
                {"logPrefix", this->LogPrefix},
                {"shardID", ev->Get()->Record.GetOrigin()},
                {"status", NKikimrDataEvents::TEvWriteResult::EStatus_Name(ev->Get()->GetStatus())},
                {"cookie", ev->Cookie});
            return;
        }
        // A superseded WRITE can report its old transaction id after PREPARE starts.
        YDB_LOG_ENSURE(!TxId || !ev->Get()->Record.HasTxId() || ev->Get()->Record.GetTxId() == *TxId);

        const bool handleOverload = ev->Get()->GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_DISK_GROUP_OUT_OF_SPACE
                    || ev->Get()->GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_OVERLOADED;

        if (ev->Get()->Record.HasOverloadSubscribed() && handleOverload) {
            YDB_LOG_DEBUG("Received EvWriteResult with overload subscription.",
                {"logPrefix", this->LogPrefix},
                {"tablePath", TablePath},
                {"shardID", ev->Get()->Record.GetOrigin()},
                {"sink", this->SelfId()},
                {"issues", getIssues().ToOneLineString()});

            if (metadata && ev->Get()->Record.GetOverloadSubscribed() + 1 == metadata->NextOverloadSeqNo) {
                YDB_LOG_INFO("Waiting for overloaded shard.",
                    {"logPrefix", this->LogPrefix},
                    {"tablePath", TablePath},
                    {"shardID", ev->Get()->Record.GetOrigin()},
                    {"sink", this->SelfId()});
                // The shard acknowledged the wait. Don't reset the retry counter here:
                // the batch is still unacknowledged, and zeroing the accumulated attempts
                // would re-baseline the exponential backoff and the bounded resend budget
                // on every subscribed rejection (pacing would collapse to the initial retry
                // delay under sustained overload). No sends happen while we wait, so the
                // attempts are merely frozen; OnOverloadReady resets them right before the
                // resend, once the shard reports it is ready.
            }
            return;
        }

        switch (ev->Get()->GetStatus()) {
        case NKikimrDataEvents::TEvWriteResult::STATUS_UNSPECIFIED: {
            YDB_LOG_ERROR("Received EvWriteResult with unspecified status.",
                {"logPrefix", this->LogPrefix},
                {"tablePath", TablePath},
                {"shardID", ev->Get()->Record.GetOrigin()},
                {"sink", this->SelfId()},
                {"issues", getIssues().ToOneLineString()});
            UpdateStats(ev->Get()->Record.GetTxStats());
            TxManager->SetError(ev->Get()->Record.GetOrigin());
            RuntimeError(
                NYql::NDqProto::StatusIds::UNSPECIFIED,
                NYql::TIssuesIds::DEFAULT_ERROR,
                TStringBuilder() << "Unspecified error. Table `"
                    << TablePath << "`.",
                getIssues());
            return;
        }
        case NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED: {
            ProcessWritePreparedShard(ev);
            return;
        }
        case NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED: {
            ProcessWriteCompletedShard(ev);
            return;
        }
        case NKikimrDataEvents::TEvWriteResult::STATUS_ABORTED_NOT_FATAL:
        case NKikimrDataEvents::TEvWriteResult::STATUS_UNDETERMINED: {
            const auto status = NEvWrite::NErrorCodes::TOperator::GetStatusInfo(ev->Get()->GetStatus());
            YDB_LOG_ENSURE(status.IsSuccess());
            UpdateStats(ev->Get()->Record.GetTxStats());
            TxManager->SetError(ev->Get()->Record.GetOrigin());
            RuntimeError(NYql::NDq::YdbStatusToDqStatus(status->GetYdbStatusCode()),
                status->GetIssueCode(), status->GetIssueGeneralText(), getIssues());
            return;
        }
        case NKikimrDataEvents::TEvWriteResult::STATUS_ABORTED: {
            YDB_LOG_ERROR("Received EvWriteResult with aborted status.",
                {"logPrefix", this->LogPrefix},
                {"tablePath", TablePath},
                {"shardID", ev->Get()->Record.GetOrigin()},
                {"sink", this->SelfId()},
                {"issues", getIssues().ToOneLineString()});
            UpdateStats(ev->Get()->Record.GetTxStats());
            TxManager->SetError(ev->Get()->Record.GetOrigin());
            RuntimeError(
                NYql::NDqProto::StatusIds::ABORTED,
                NYql::TIssuesIds::KIKIMR_OPERATION_ABORTED,
                TStringBuilder() << "Operation aborted.",
                getIssues());
            return;
        }
        case NKikimrDataEvents::TEvWriteResult::STATUS_WRONG_SHARD_STATE:
            YDB_LOG_ERROR("Received EvWriteResult with wrong shard state.",
                {"logPrefix", this->LogPrefix},
                {"tablePath", TablePath},
                {"shardID", ev->Get()->Record.GetOrigin()},
                {"sink", this->SelfId()},
                {"issues", getIssues().ToOneLineString()});

            if (InconsistentTx) {
                ShardedWriteController->DeferRetryUntilResolve(ev->Get()->Record.GetOrigin());
                StartResolve();
            } else if (AttachWriteSeqNum && Mode == EMode::WRITE) {
                // TODO: Mode == EMode::WRITE can miss some cases in case of not Read Committed txs.
                // Retries are bounded in RetryShard before the write re-resolves and then fails.
                RetryShard(ev->Get()->Record.GetOrigin(), metadata);
            } else {
                UpdateStats(ev->Get()->Record.GetTxStats());
                TxManager->SetError(ev->Get()->Record.GetOrigin());
                RuntimeError(
                    NYql::NDqProto::StatusIds::UNAVAILABLE,
                    NYql::TIssuesIds::KIKIMR_TEMPORARILY_UNAVAILABLE,
                    TStringBuilder() << "Wrong shard state. Table `"
                        << TablePath << "`.",
                    getIssues());
            }
            return;
        case NKikimrDataEvents::TEvWriteResult::STATUS_INTERNAL_ERROR: {
            YDB_LOG_ERROR("Received EvWriteResult with internal error.",
                {"logPrefix", this->LogPrefix},
                {"tablePath", TablePath},
                {"shardID", ev->Get()->Record.GetOrigin()},
                {"sink", this->SelfId()},
                {"issues", getIssues().ToOneLineString()});
            UpdateStats(ev->Get()->Record.GetTxStats());
            TxManager->SetError(ev->Get()->Record.GetOrigin());
            RuntimeError(
                NYql::NDqProto::StatusIds::INTERNAL_ERROR,
                NYql::TIssuesIds::KIKIMR_INTERNAL_ERROR,
                TStringBuilder() << "Internal error while executing transaction.",
                getIssues());
            return;
        }
        case NKikimrDataEvents::TEvWriteResult::STATUS_DATABASE_DISK_SPACE_QUOTA_EXCEEDED:
        case NKikimrDataEvents::TEvWriteResult::STATUS_DATABASE_STORAGE_SPACE_EXHAUSTED: {
            const auto statusInfo = NEvWrite::NErrorCodes::TOperator::GetStatusInfo(ev->Get()->GetStatus()).DetachResult();
            YDB_LOG_ERROR("Received EvWriteResult with a database space error.",
                {"logPrefix", this->LogPrefix},
                {"tablePath", TablePath},
                {"shardID", ev->Get()->Record.GetOrigin()},
                {"sink", this->SelfId()},
                {"issues", getIssues().ToOneLineString()});
            UpdateStats(ev->Get()->Record.GetTxStats());
            TxManager->SetError(ev->Get()->Record.GetOrigin());
            RuntimeError(
                NYql::NDqProto::StatusIds::UNAVAILABLE,
                statusInfo.GetIssueCode(),
                TStringBuilder() << statusInfo.GetIssueGeneralText() << ". Table `"
                    << TablePath << "`.",
                getIssues());
            return;
        }
        case NKikimrDataEvents::TEvWriteResult::STATUS_DISK_GROUP_OUT_OF_SPACE: {
            YDB_LOG_WARN("Received EvWriteResult with disk group out of space status.",
                {"logPrefix", this->LogPrefix},
                {"tablePath", TablePath},
                {"shardID", ev->Get()->Record.GetOrigin()},
                {"sink", this->SelfId()},
                {"issues", getIssues().ToOneLineString()});
            if (!InconsistentTx) {
                UpdateStats(ev->Get()->Record.GetTxStats());
                TxManager->SetError(ev->Get()->Record.GetOrigin());
                RuntimeError(
                    NYql::NDqProto::StatusIds::UNAVAILABLE,
                    NYql::TIssuesIds::KIKIMR_DISK_GROUP_OUT_OF_SPACE,
                    TStringBuilder() << "Tablet " << ev->Get()->Record.GetOrigin() << " is out of space. Table `"
                        << TablePath << "`.",
                    getIssues());
            } else {
                RetryShard(ev->Get()->Record.GetOrigin(), metadata);
            }
            return;
        }
        case NKikimrDataEvents::TEvWriteResult::STATUS_OVERLOADED: {
            const auto& record = ev->Get()->Record;
            YDB_LOG_WARN("Received EvWriteResult with overloaded status.",
                {"logPrefix", this->LogPrefix},
                {"tablePath", TablePath},
                {"shardID", record.GetOrigin()},
                {"sink", this->SelfId()},
                {"issues", getIssues().ToOneLineString()});
            if (AttachWriteSeqNum && Mode == EMode::WRITE) {
                // Without a subscription, a sequenced write can safely retry the same batch.
                RetryShard(record.GetOrigin(), metadata, &record);
            } else if (InconsistentTx) {
                RetryShard(record.GetOrigin(), metadata);
            } else {
                ReportWriteOverload(record);
            }
            return;
        }
        case NKikimrDataEvents::TEvWriteResult::STATUS_CANCELLED: {
            YDB_LOG_ERROR("Received EvWriteResult with cancelled status.",
                {"logPrefix", this->LogPrefix},
                {"tablePath", TablePath},
                {"shardID", ev->Get()->Record.GetOrigin()},
                {"sink", this->SelfId()},
                {"issues", getIssues().ToOneLineString()});
            UpdateStats(ev->Get()->Record.GetTxStats());
            TxManager->SetError(ev->Get()->Record.GetOrigin());
            RuntimeError(
                NYql::NDqProto::StatusIds::CANCELLED,
                NYql::TIssuesIds::KIKIMR_OPERATION_CANCELLED,
                TStringBuilder() << "Operation cancelled.",
                getIssues());
            return;
        }
        case NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST: {
            YDB_LOG_ERROR("Received EvWriteResult with bad request status.",
                {"logPrefix", this->LogPrefix},
                {"tablePath", TablePath},
                {"shardID", ev->Get()->Record.GetOrigin()},
                {"sink", this->SelfId()},
                {"issues", getIssues().ToOneLineString()});
            UpdateStats(ev->Get()->Record.GetTxStats());
            TxManager->SetError(ev->Get()->Record.GetOrigin());
            RuntimeError(
                NYql::NDqProto::StatusIds::BAD_REQUEST,
                NYql::TIssuesIds::KIKIMR_BAD_REQUEST,
                TStringBuilder() << "Bad request. Table: `"
                    << TablePath << "`.",
                getIssues());
            return;
        }
        case NKikimrDataEvents::TEvWriteResult::STATUS_SCHEME_CHANGED: {
            YDB_LOG_ERROR("Received EvWriteResult with scheme changed status.",
                {"logPrefix", this->LogPrefix},
                {"tablePath", TablePath},
                {"shardID", ev->Get()->Record.GetOrigin()},
                {"sink", this->SelfId()},
                {"issues", getIssues().ToOneLineString()});
            UpdateStats(ev->Get()->Record.GetTxStats());
            TxManager->SetError(ev->Get()->Record.GetOrigin());
            RuntimeError(
                NYql::NDqProto::StatusIds::SCHEME_ERROR,
                NYql::TIssuesIds::KIKIMR_SCHEME_MISMATCH,
                TStringBuilder() << "Scheme changed. Table: `"
                    << TablePath << "`.",
                getIssues());
            return;
        }
        case NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN: {
            YDB_LOG_ERROR("Received EvWriteResult with locks broken status.",
                {"logPrefix", this->LogPrefix},
                {"tablePath", TablePath},
                {"shardID", ev->Get()->Record.GetOrigin()},
                {"sink", this->SelfId()},
                {"issues", getIssues().ToOneLineString()});

            const ui64 brokenShardId = ev->Get()->Record.GetOrigin();

            UpdateStats(ev->Get()->Record.GetTxStats());
            TxManager->BreakLock(brokenShardId);
            YQL_ENSURE(TxManager->BrokenLocks());

            SetVictimQuerySpanIdFromBrokenLocks(brokenShardId, ev->Get()->Record.GetTxLocks(), TxManager);
            if (TableWriteActorSpan) {
                TableWriteActorSpan.EndError("LOCKS_BROKEN");
            }
            Callbacks->OnLocksBrokenError(brokenShardId, NYql::NDqProto::StatusIds::ABORTED, MakeLockIssues(TxManager, getIssues()));
            return;
        }
        case NKikimrDataEvents::TEvWriteResult::STATUS_CONSTRAINT_VIOLATION: {
            YDB_LOG_ERROR("Received EvWriteResult with constraint violation.",
                {"logPrefix", this->LogPrefix},
                {"tablePath", TablePath},
                {"shardID", ev->Get()->Record.GetOrigin()},
                {"sink", this->SelfId()},
                {"issues", getIssues().ToOneLineString()});
            UpdateStats(ev->Get()->Record.GetTxStats());
            TxManager->SetError(ev->Get()->Record.GetOrigin());
            RuntimeError(
                NYql::NDqProto::StatusIds::PRECONDITION_FAILED,
                NYql::TIssuesIds::KIKIMR_CONSTRAINT_VIOLATION,
                TStringBuilder() << "Constraint violated. Table: `"
                    << TablePath << "`.",
                getIssues());
            return;
        }
        }
    }

    void ProcessWritePreparedShard(NKikimr::NEvents::TDataEvents::TEvWriteResult::TPtr& ev) {
        YQL_ENSURE(Mode == EMode::PREPARE);
        const auto& record = ev->Get()->Record;
        YDB_LOG_ENSURE(record.GetTxLocks().empty());

        UpdateStats(record.GetTxStats());

        IKqpTransactionManager::TPrepareResult preparedInfo;
        preparedInfo.ShardId = record.GetOrigin();
        preparedInfo.MinStep = record.GetMinStep();
        preparedInfo.MaxStep = record.GetMaxStep();

        preparedInfo.Coordinator = 0;
        if (record.DomainCoordinatorsSize()) {
            auto domainCoordinators = TCoordinators(TVector<ui64>(record.GetDomainCoordinators().begin(),
                                                                  record.GetDomainCoordinators().end()));
            preparedInfo.Coordinator = domainCoordinators.Select(*TxId);
        }

        OnMessageReceived(ev->Get()->Record.GetOrigin());
        const auto result = ShardedWriteController->OnMessageAcknowledged(
                ev->Get()->Record.GetOrigin(), ev->Cookie);
        YDB_LOG_ENSURE(result.IsShardEmpty);
        Callbacks->OnWriterChanged(*this, /*needsFlush=*/false);
        RetryResolveByShard.erase(ev->Get()->Record.GetOrigin());
        Callbacks->OnPrepared(std::move(preparedInfo), result.DataSize);
    }

    void ProcessWriteCompletedShard(NKikimr::NEvents::TDataEvents::TEvWriteResult::TPtr& ev) {

        YDB_LOG_DEBUG("Got completed result",
            {"logPrefix", this->LogPrefix},
            {"txId", ev->Get()->Record.GetTxId()},
            {"tabletId", ev->Get()->Record.GetOrigin()},
            {"cookie", ev->Cookie},
            {"mode", static_cast<int>(Mode)},
            {"locks", FormatLocksForLog(ev->Get()->Record.GetTxLocks())});

        if (Mode == EMode::COMMIT) {
            UpdateStats(ev->Get()->Record.GetTxStats());
            RetryResolveByShard.erase(ev->Get()->Record.GetOrigin());
            Callbacks->OnCommitted(ev->Get()->Record.GetOrigin(), 0, ExtractCommitTimestamp(ev->Get()->Record));
            return;
        }

        OnMessageReceived(ev->Get()->Record.GetOrigin());
        const auto result = ShardedWriteController->OnMessageAcknowledged(
                ev->Get()->Record.GetOrigin(), ev->Cookie);

        Callbacks->OnWriterChanged(*this, !result.IsShardEmpty);
        RetryResolveByShard.erase(ev->Get()->Record.GetOrigin());

        // Only collect locks in WRITE mode (COLLECTING state required by AddLock)
        if (Mode == EMode::WRITE) {
            for (const auto& lock : ev->Get()->Record.GetTxLocks()) {
                if (!TxManager->AddLock(ev->Get()->Record.GetOrigin(), lock, CurrentQuerySpanId)) {
                    UpdateStats(ev->Get()->Record.GetTxStats());
                    Stats.LocksBrokenAsVictim += 1;
                    YQL_ENSURE(TxManager->BrokenLocks());
                    RuntimeError(NYql::NDqProto::StatusIds::ABORTED, MakeLockIssues(TxManager, {}));
                    return;
                }
            }
        }

        if (result.IsShardEmpty && Mode == EMode::IMMEDIATE_COMMIT) {
            UpdateStats(ev->Get()->Record.GetTxStats());
            Callbacks->OnCommitted(ev->Get()->Record.GetOrigin(), result.DataSize, ExtractCommitTimestamp(ev->Get()->Record));
        } else {
            YDB_LOG_ENSURE(Mode == EMode::WRITE);
            UpdateStats(ev->Get()->Record.GetTxStats());
            Callbacks->OnMessageAcknowledged(*this, ev->Get()->Record.GetOrigin(), result);
        }
    }

    void OnMessageReceived(const ui64 shardId) {
        if (auto it = SendTime.find(shardId); it != std::end(SendTime)) {
            Counters->WriteActorWritesLatencyHistogram->Collect((TInstant::Now() - it->second).MicroSeconds());
            SendTime.erase(it);
        }
    }

    void SetPrepare(ui64 txId) {
        YDB_LOG_DEBUG("Switching to prepare mode.",
            {"logPrefix", this->LogPrefix},
            {"txId", txId});
        YQL_ENSURE(Mode == EMode::WRITE);
        YDB_LOG_ENSURE(!ResolvePending);
        Mode = EMode::PREPARE;
        TxId = txId;
        ShardedWriteController->AddCoveringMessages();
    }

    void SetDistributedCommit() {
        YDB_LOG_DEBUG("Switching to distributed commit mode.",
            {"logPrefix", this->LogPrefix},
            {"txId", *TxId});
        YQL_ENSURE(Mode == EMode::PREPARE);
        Mode = EMode::COMMIT;
    }

    void SetImmediateCommit() {
        YDB_LOG_DEBUG("Switching to immediate commit mode.",
            {"logPrefix", this->LogPrefix});
        YQL_ENSURE(Mode == EMode::WRITE);
        YDB_LOG_ENSURE(!ResolvePending);
        Mode = EMode::IMMEDIATE_COMMIT;

        if (ShardedWriteController->GetShardsCount() == 1) {
            ShardedWriteController->AddCoveringMessages();
        } else {
            YQL_ENSURE(ShardedWriteController->GetShardsCount() == 0);
        }
    }

    void UpdateShards() {
        for (const auto& shardInfo : ShardedWriteController->ExtractShardUpdates()) {
            IKqpTransactionManager::TActionFlags flags = IKqpTransactionManager::EAction::WRITE;
            if (shardInfo.HasRead) {
                flags |= IKqpTransactionManager::EAction::READ;
            }
            // Use per-batch QuerySpanId when available; fall back to CurrentQuerySpanId.
            // This ensures TxManager tracks the correct per-query SpanId even when
            // FlushBuffers() flushes batches from multiple queries at once.
            const ui64 spanId = shardInfo.QuerySpanId != 0 ? shardInfo.QuerySpanId : CurrentQuerySpanId;

            // TxManager must know all shards that will participate in commit
            // before Prepare/Commit is sent to them.
            // Record table identity independently of partitioning. The first
            // EvWrite to this tablet registers its creation range before send.
            TxManager->AddShard(shardInfo.ShardId, IsOlap, TablePath, TableId.PathId);
            TxManager->AddAction(shardInfo.ShardId, flags, spanId);
        }
    }

    // Borders/version of the shard in the partitioning this actor currently works
    // with. Called only under the WriteSeqNum protocol (SendDataToShard gates on
    // AttachWriteSeqNum): row tables only, where the resolved partitioning always
    // has representable per-shard key ranges.
    TShardMeta MakeShardMeta(const ui64 shardId) const {
        YDB_LOG_ENSURE(AttachWriteSeqNum);
        return NKqp::MakeShardMeta(TableId.PathId, ShardedWriteController->GetShardPartitionIndex(), shardId, KeyColumnTypes.size());
    }

    void FlushBuffer(const TWriteToken token) {
        ShardedWriteController->FlushBuffer(token);
        Callbacks->OnWriterChanged(*this, /*needsFlush=*/true);
        UpdateShards();
    }

    void FlushBuffers() {
        ShardedWriteController->FlushBuffers();
        Callbacks->OnWriterChanged(*this, /*needsFlush=*/false);
        UpdateShards();
    }

    bool FlushToShards(bool limitPayload) {
        try {
            return SendToShards(ShardedWriteController->StartFlush(limitPayload));
        } catch (const TDataShardRowTooLarge& e) {
            RuntimeError(NYql::NDqProto::StatusIds::PRECONDITION_FAILED,
                NYql::TIssuesIds::KIKIMR_PRECONDITION_FAILED, e.what());
            return false;
        }
    }

    bool SendToShards(TVector<ui64> shards) {
        // A synchronous error may destroy the controller. Own the candidate IDs
        // and return before touching any more writer state in that case.
        for (const auto shardId : shards) {
            if (!SendDataToShard(shardId)) {
                return false;
            }
        }
        return true;
    }

    bool SendDataToShard(const ui64 shardId) {
        YQL_ENSURE(Mode != EMode::COMMIT);

        const auto metadata = ShardedWriteController->PrepareMessageMetadata(shardId);
        if (metadata.WaitingForResolve) {
            // A retry timer, overload notification or ACK may reach this shard during resolve.
            // ResumeDeferredRetries() makes any remaining batches eligible to send once routing is known.
            return true;
        }
        // A resend is safe when the shard deduplicates by uncommitted write seq num
        // (AttachWriteSeqNum) or when the write is inconsistent: for a consistent tx
        // without the flag a resend would break the write order, so fail loudly.
        YDB_LOG_ENSURE(metadata.SendAttempts == 0 || InconsistentTx || AttachWriteSeqNum);
        if (metadata.SendAttempts >= MessageSettings.MaxWriteAttempts) {
            // The resend budget for this shard is exhausted: re-resolve through RetryShard
            // so the number of consecutive re-resolves per shard stays bounded before
            // failing with UNAVAILABLE (the per-shard counter is cleared on a successful ack).
            YDB_LOG_WARN("Write retry limit exceeded for table.",
                {"logPrefix", this->LogPrefix},
                {"shardId", shardId},
                {"tablePath", TablePath},
                {"sink", this->SelfId()});
            if (Mode == EMode::WRITE && !InconsistentTx && !AttachWriteSeqNum) {
                // A zero attempt budget can reject even the first consistent write.
                RuntimeError(NYql::NDqProto::StatusIds::UNAVAILABLE,
                    NYql::TIssuesIds::KIKIMR_TEMPORARILY_UNAVAILABLE,
                    TStringBuilder() << "Write attempt limit reached for shard " << shardId);
                return false;
            }
            RetryShard(shardId, metadata);
            return false;
        }

        // BreakerQuerySpanId is set in AddAction during write phase, not here

        const bool isPrepare = metadata.IsFinal && Mode == EMode::PREPARE;
        const bool isImmediateCommit = metadata.IsFinal && Mode == EMode::IMMEDIATE_COMMIT;

        // In-flight data batches carry the snapshot of the operation that produced
        // them, and all batches of one message must share it (enforced by
        // GetMessageMvccSnapshot). A covering-only message contains no data batches
        // and thus no batch snapshot; for it, fall back to CommitMvccSnapshot
        // (set only for snapshot isolation).
        const std::optional<NKikimrDataEvents::TMvccSnapshot> messageMvccSnapshot = [&]() {
            if (auto batchSnapshot = ShardedWriteController->GetMessageMvccSnapshot(shardId)) {
                return batchSnapshot;
            }
            YDB_LOG_ENSURE(!CommitMvccSnapshot || LockMode == NKikimrDataEvents::OPTIMISTIC_SNAPSHOT_ISOLATION);
            return CommitMvccSnapshot;
        }();

        auto evWrite = std::make_unique<NKikimr::NEvents::TDataEvents::TEvWrite>();

        evWrite->Record.SetTxMode(isPrepare
            ? (TxManager->IsVolatile()
                ? NKikimrDataEvents::TEvWrite::MODE_VOLATILE_PREPARE
                : NKikimrDataEvents::TEvWrite::MODE_PREPARE)
            : NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);

        if (UserCtx != nullptr) {
            UserCtx->SerializeToEvent(evWrite->Record);
        }

        if (isImmediateCommit) {
            FillEvWriteImmediate(evWrite.get(), shardId, TxManager);
        } else if (isPrepare) {
            YQL_ENSURE(TxId);
            FillEvWritePrepare(evWrite.get(), shardId, *TxId, TxManager);
        } else if (!InconsistentTx) {
            evWrite->SetLockId(LockTxId, LockNodeId);

            if (messageMvccSnapshot && LockMode != NKikimrDataEvents::PESSIMISTIC_NONE) {
                *evWrite->Record.MutableMvccSnapshot() = *messageMvccSnapshot;
            }
        }

        if (LockMode != NKikimrDataEvents::OPTIMISTIC) {
            evWrite->Record.SetLockMode(LockMode);
        }

        evWrite->Record.SetCollectAffectedRows(CollectAffectedRows);

        evWrite->Record.SetOverloadSubscribe(metadata.NextOverloadSeqNo);

        const auto serializationResult = ShardedWriteController->SerializeMessageToPayload(shardId, *evWrite, isPrepare || isImmediateCommit);
        YQL_ENSURE(isPrepare || isImmediateCommit || evWrite->Record.OperationsSize() > 0);

        if (metadata.SendAttempts == 0) {
            CountShardWrite(*Counters, isPrepare, serializationResult.TotalDataSize, metadata.OperationsCount);

            for (const auto& operation : evWrite->Record.GetOperations()) {
                if (operation.GetType() == NKikimrDataEvents::TEvWrite::TOperation::OPERATION_INSERT
                       || operation.GetType() == NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPDATE) {
                    Counters->WriteActorReadWriteOperations->Inc();
                } else {
                    Counters->WriteActorWriteOnlyOperations->Inc();
                }
            }

            SendTime[shardId] = TInstant::Now();
        } else {
            YQL_ENSURE(!isPrepare);
            Counters->WriteActorImmediateWritesRetries->Inc();
        }

        if (messageMvccSnapshot && (isPrepare || isImmediateCommit)) {
            // Commit in snapshot isolation must validate writes against a snapshot
            bool needMvccSnapshot = LockMode == NKikimrDataEvents::OPTIMISTIC_SNAPSHOT_ISOLATION;
            if (!needMvccSnapshot && isPrepare && LockMode != NKikimrDataEvents::PESSIMISTIC_NONE) {
                for (const auto& operation : evWrite->Record.GetOperations()) {
                    if (operation.GetType() == NKikimrDataEvents::TEvWrite::TOperation::OPERATION_INSERT) {
                        // This operation may fail with an incorrect unique constraint violation otherwise
                        needMvccSnapshot = true;
                        break;
                    }
                }
            }
            if (needMvccSnapshot) {
                YDB_LOG_ENSURE(LockMode != NKikimrDataEvents::PESSIMISTIC_NONE);
                *evWrite->Record.MutableMvccSnapshot() = *messageMvccSnapshot;
            }
        }

        NDataIntegrity::LogIntegrityTrails("EvWriteTx", evWrite->Record.GetTxId(), shardId, TlsActivationContext->AsActorContext(), "WriteActor");

        const ui64 cookie = ShardedWriteController->AllocateMessageCookie(shardId);

        YDB_LOG_DEBUG("Send EvWrite",
            {"logPrefix", this->LogPrefix},
            {"shardID", shardId},
            {"isPrepare", isPrepare},
            {"isImmediateCommit", isImmediateCommit},
            {"txId", evWrite->Record.GetTxId()},
            {"lockTxId", evWrite->Record.GetLockTxId()},
            {"lockNodeId", evWrite->Record.GetLockNodeId()},
            {"locks", FormatLocksForLog(evWrite->Record.GetLocks().GetLocks())},
            {"size", serializationResult.TotalDataSize},
            {"cookie", cookie},
            {"operationsCount", evWrite->Record.OperationsSize()},
            {"isFinal", metadata.IsFinal},
            {"attempts", metadata.SendAttempts},
            {"mode", static_cast<int>(Mode)},
            {"bufferMemory", GetMemory()});

        YDB_LOG_ENSURE(Mode == EMode::WRITE || metadata.IsFinal);

        if (AttachWriteSeqNum && Mode == EMode::WRITE
                && TxManager->GetShardMeta(shardId).Borders.From.empty()) {
            // Save the range before delivery. A lost ACK followed by split
            // may first expose this tablet's logical lock on a successor.
            TxManager->AddShard(shardId, IsOlap, TablePath, TableId.PathId, MakeShardMeta(shardId));
        }
        LinkedPipeCache = true;
        Send(
            PipeCacheId,
            new TEvPipeCache::TEvForward(evWrite.release(), shardId, /* subscribe */ true),
            0,
            cookie,
            NWilson::TTraceId(ParentTraceId));

        ShardedWriteController->OnMessageSent(shardId, cookie);

        return true;
    }

    void ReportWriteOverload(const NKikimrDataEvents::TEvWriteResult& record) {
        YDB_LOG_ENSURE(record.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_OVERLOADED);
        NYql::TIssues issues;
        NYql::IssuesFromMessage(record.GetIssues(), issues);
        UpdateStats(record.GetTxStats());
        TxManager->SetError(record.GetOrigin());
        RuntimeError(
            NYql::NDqProto::StatusIds::OVERLOADED,
            NYql::TIssuesIds::KIKIMR_OVERLOADED,
            TStringBuilder() << "Kikimr cluster or one of its subsystems is overloaded."
                << " Tablet " << record.GetOrigin() << " is overloaded. Table `" << TablePath << "`.",
            issues);
    }

    void RetryShard(ui64 shardId, const std::optional<IShardedWriteController::TMessageMetadata>& metadata,
            const NKikimrDataEvents::TEvWriteResult* overloadResult = nullptr) {
        if (Mode != EMode::WRITE) {
            // At current time retries are only supported for WRITE mode.
            RuntimeError(
                NYql::NDqProto::StatusIds::UNAVAILABLE,
                NYql::TIssuesIds::KIKIMR_TEMPORARILY_UNAVAILABLE,
                TStringBuilder()
                    << "Can't retry sending data to tablet during commit."
                    << "Tablet: " << shardId);
            return;
        }

        YDB_LOG_ENSURE(InconsistentTx || AttachWriteSeqNum);
        if (!metadata) {
            YDB_LOG_INFO("Shard retry skipped because there is no write in flight.",
                {"logPrefix", this->LogPrefix},
                {"shardID", shardId});
            return;
        }
        if (metadata->WaitingForResolve) {
            return;
        }

        if (metadata->SendAttempts >= MessageSettings.MaxWriteAttempts) {
            // The resend budget for this shard is exhausted. Re-resolve to pick up the new shard
            // map after a split/merge; do it at most MaxRetryResolvesPerShard consecutive times per
            // shard, then report a terminal failure.
            YDB_LOG_WARN("Shard write retry limit exceeded; re-resolving the table.",
                {"logPrefix", this->LogPrefix},
                {"shardID", shardId},
                {"attempts", metadata->SendAttempts},
                {"tablePath", TablePath});

            auto& resolveCount = RetryResolveByShard[shardId];
            if (resolveCount >= MessageSettings.MaxRetryResolvesPerShard) {
                YDB_LOG_ERROR("Too many consecutive re-resolves caused by a shard; failing the write.",
                    {"logPrefix", this->LogPrefix},
                    {"shardID", shardId},
                    {"resolves", resolveCount},
                    {"tablePath", TablePath});
                if (overloadResult) {
                    // This attempt was rejected. Preserve the shard's issue and the
                    // overload status that controls client backoff.
                    ReportWriteOverload(*overloadResult);
                    return;
                }
                TxManager->SetError(shardId);
                RuntimeError(
                    NYql::NDqProto::StatusIds::UNAVAILABLE,
                    NYql::TIssuesIds::KIKIMR_TEMPORARILY_UNAVAILABLE,
                    TStringBuilder()
                        << "Failed to deliver write to shard " << shardId
                        << " after " << resolveCount << " retry resolves and " << metadata->SendAttempts
                        << " attempts in the last round. Table `" << TablePath << "`.");
                return;
            }
            ++resolveCount;
            ShardedWriteController->DeferRetryUntilResolve(shardId);
            // Re-resolve immediately; the per-shard counter bounds the total number of rounds.
            StartResolve();
            return;
        }

        YDB_LOG_DEBUG("Retry Next",
            {"logPrefix", this->LogPrefix},
            {"shardID", shardId},
            {"cookie", metadata->Cookie},
            {"attempt", metadata->SendAttempts},
            {"delay", CalculateNextAttemptDelay(MessageSettings, metadata->SendAttempts)});

        Schedule(CalculateNextAttemptDelay(MessageSettings, metadata->SendAttempts),
            NActors::NewEvent<TEvPrivate::TEvShardRetry>(shardId, metadata->Cookie));
    }

    void Handle(TEvPrivate::TEvShardRetry::TPtr& ev) {
        const auto& msg = ev->Get();

        if (!ShardedWriteController->HasShard(msg->ShardId)) {
            // The shard was removed by a reroute after a split/merge (its batches were
            // re-sent to the covering shards): a late retry for the dead tablet is
            // expected and harmless.
            YDB_LOG_INFO("Ignoring TEvShardRetry for a shard removed by a reroute.",
                {"logPrefix", this->LogPrefix},
                {"tabletId", msg->ShardId});
            return;
        }

        const auto metadata = ShardedWriteController->GetMessageMetadata(msg->ShardId);
        if (!metadata || metadata->Cookie != msg->Cookie) {
            // The batch was acknowledged (its cookie advanced) or is no longer
            // pending: nothing to resend.
            return;
        }
        YDB_LOG_ENSURE(InconsistentTx || AttachWriteSeqNum);
        // The resend budget is enforced in SendDataToShard: once the attempts are
        // exhausted it routes to the re-resolve path instead of sending again.
        SendDataToShard(msg->ShardId);
    }

    void Handle(TEvPipeCache::TEvDeliveryProblem::TPtr& ev) {
        YDB_LOG_WARN("TEvDeliveryProblem was received",
            {"logPrefix", this->LogPrefix},
            {"tablet", ev->Get()->TabletId});

        if (!LinkedPipeCache) {
            YDB_LOG_WARN("Ignoring TEvDeliveryProblem from tablet after pipe unlink.",
                {"logPrefix", this->LogPrefix},
                {"tabletId", ev->Get()->TabletId});
            return;
        }

        if (!ShardedWriteController->HasShard(ev->Get()->TabletId)) {
            // The shard was removed by a reroute after a split/merge (its batches were
            // re-sent to the covering shards): a late delivery problem for the dead
            // tablet is expected and harmless.
            YDB_LOG_INFO("Ignoring TEvDeliveryProblem for a shard removed by a reroute.",
                {"logPrefix", this->LogPrefix},
                {"tabletId", ev->Get()->TabletId});
            return;
        }

        if (InconsistentTx) {
            const auto shardId = ev->Get()->TabletId;
            RetryShard(shardId, ShardedWriteController->GetMessageMetadata(shardId));
            return;
        }

        const auto state = TxManager->GetState(ev->Get()->TabletId);

        // A moved/restarted tablet keeps its id. During WRITE mode the in-flight
        // batch is resent; retries are bounded by MaxWriteAttempts in RetryShard,
        // which then re-resolves and eventually fails with UNAVAILABLE. The new
        // tablet generation restores the writer chain and answers once.
        if (AttachWriteSeqNum && Mode == EMode::WRITE) {
            // TODO: Mode == EMode::WRITE can miss some cases in case of not Read Committed txs
            const auto shardId = ev->Get()->TabletId;
            const auto metadata = ShardedWriteController->GetMessageMetadata(shardId);
            // Retry only already-sent messages so a late delivery problem from an earlier
            // attempt cannot trigger the first send of the next batch.
            if (metadata && metadata->SendAttempts > 0) {
                RetryShard(shardId, metadata);
            }
            return;
        }

        const auto& reattachState = TxManager->GetReattachState(ev->Get()->TabletId);

        if ((state == IKqpTransactionManager::PREPARED
                    || state == IKqpTransactionManager::EXECUTING)
                && TxId
                && TxManager->ShouldReattach(ev->Get()->TabletId, TlsActivationContext->Now(), ev->Get()->NotDelivered)) {
            YDB_LOG_NOTICE("Shard delivery problem detected; scheduling reattach to shard.",
                {"logPrefix", this->LogPrefix},
                {"tabletId", ev->Get()->TabletId},
                {"reattachDelay", reattachState.ReattachInfo.Delay});

            Schedule(reattachState.ReattachInfo.Delay, NActors::NewEvent<TEvPrivate::TEvReattachToShard>(ev->Get()->TabletId));
        } else if (state == IKqpTransactionManager::EXECUTING && (!ev->Get()->NotDelivered || reattachState.Cookie != 0)) {
            TxManager->SetError(ev->Get()->TabletId);
            RuntimeError(
                NYql::NDqProto::StatusIds::UNDETERMINED,
                NYql::TIssuesIds::KIKIMR_OPERATION_STATE_UNKNOWN,
                TStringBuilder()
                    << "State of operation is unknown. "
                    << "Error writing to table `" << TablePath << "`"
                    << ". Transaction state unknown for tablet " << ev->Get()->TabletId << ".");
            return;
        } else if (state == IKqpTransactionManager::PROCESSING
                || state == IKqpTransactionManager::PREPARING
                || state == IKqpTransactionManager::PREPARED
                || (state == IKqpTransactionManager::EXECUTING && (ev->Get()->NotDelivered && reattachState.Cookie == 0))) {
            TxManager->SetError(ev->Get()->TabletId);
            RuntimeError(
                NYql::NDqProto::StatusIds::UNAVAILABLE,
                NYql::TIssuesIds::KIKIMR_TEMPORARILY_UNAVAILABLE,
                TStringBuilder()
                    << "Kikimr cluster or one of its subsystems was unavailable. "
                    << "Error writing to table `" << TablePath << "`"
                    << ": can't deliver message to tablet " << ev->Get()->TabletId << ".");
            return;
        } else {
            YDB_LOG_ENSURE(state == IKqpTransactionManager::FINISHED || state == IKqpTransactionManager::ERROR);
        }
    }

    void Handle(TEvDataShard::TEvProposeTransactionAttachResult::TPtr& ev) {
        const auto result = HandleAttachResult(TxManager, ev);
        if (!result) {
            return;
        }
        if (*result) {
            YDB_LOG_DEBUG("Reattached to shard.",
                {"logPrefix", this->LogPrefix},
                {"tabletId", ev->Get()->Record.GetTabletId()});
            return;
        }

        if (Mode == EMode::PREPARE) {
            RuntimeError(
                NYql::NDqProto::StatusIds::UNAVAILABLE,
                NYql::TIssuesIds::KIKIMR_TEMPORARILY_UNAVAILABLE,
                TStringBuilder()
                    << "Disconnected from shard " << ev->Get()->Record.GetTabletId() << "."
                    << "Table: `" << TablePath << "`.");
            return;
        } else {
            RuntimeError(
                NYql::NDqProto::StatusIds::UNDETERMINED,
                NYql::TIssuesIds::KIKIMR_OPERATION_STATE_UNKNOWN,
                TStringBuilder()
                    << "Disconnected from shard " << ev->Get()->Record.GetTabletId() << "."
                    << "Table: `" << TablePath << "`.");
            return;
        }
    }

    void Handle(TEvDataShard::TEvProposeTransactionRestart::TPtr& ev) {
        YDB_LOG_DEBUG("Got transaction restart event",
            {"logPrefix", this->LogPrefix},
            {"tabletId", ev->Get()->Record.GetTabletId()});
        if (!HandleTransactionRestart(TxManager, ev)) {
            RuntimeError(
                NYql::NDqProto::StatusIds::UNAVAILABLE,
                NYql::TIssuesIds::KIKIMR_TEMPORARILY_UNAVAILABLE,
                TStringBuilder()
                    << "Disconnected from shard " << ev->Get()->Record.GetTabletId() << "."
                    << "Table: `" << TablePath << "`.");
        }
    }

    void Handle(TEvPrivate::TEvReattachToShard::TPtr& ev) {
        const ui64 tabletId = ev->Get()->TabletId;

        YDB_LOG_ENSURE(TxManager->HasShard(tabletId));
        const auto& state = TxManager->GetReattachState(tabletId);

        YDB_LOG_DEBUG("Reattach to shard",
            {"logPrefix", this->LogPrefix},
            {"tabletId", tabletId});

        YQL_ENSURE(TxId);
        Send(MakePipePerNodeCacheID(false), new TEvPipeCache::TEvForward(
            new TEvDataShard::TEvProposeTransactionAttach(tabletId, *TxId),
            tabletId, /* subscribe */ true), 0, state.Cookie, NWilson::TTraceId(ParentTraceId));
    }

    // Callers may flush only after accepting the resolve. A retry defers
    // the flush, and owner callbacks may synchronously terminate this writer.
    bool Prepare() {
        // A partitioning is now available. If it is stale, start another resolve
        // before any callback can complete the flush.
        ResolvePending = false;
        if (TableWriteActorSpan) {
            TableWriteActorSpan.EndOk(); // Resolve finished
        }

        if (Mode != EMode::WRITE) {
            // TODO: allow resolve during PREPARE/COMMIT,
            // when data rerouting will be fully supported.
            RuntimeError(
                NYql::NDqProto::StatusIds::UNAVAILABLE,
                NYql::TIssuesIds::KIKIMR_TEMPORARILY_UNAVAILABLE,
                TStringBuilder()
                    << "Can't resolve shards during commit. "
                    << (RetryResolveByShard.empty()
                        ? TString{}
                        : TStringBuilder() << "Tablet: " << RetryResolveByShard.begin()->first));
            return false;
        }

        if (IsOlap) {
            YQL_ENSURE(SchemeEntry);
            ShardedWriteController->OnPartitioningChanged(*SchemeEntry);
        } else {
            YQL_ENSURE(Partitioning);
            const bool readCommitted = TxManager->GetIsolationLevel() == NKqpProto::ISOLATION_LEVEL_READ_COMMITTED_RW;
            const bool updateTableParticipants = readCommitted && AttachWriteSeqNum
                && AppData()->FeatureFlags.GetEnableDataShardLocksTransferOnSplit();
            // This also covers bootstrap from InitialPartitioning. A newer lock
            // echo can arrive before this reply, even if the writer has no batches.
            // Retry before replacing the controller's routing or moving any locks.
            if (updateTableParticipants) {
                const ui64 knownVersion = TxManager->GetTablePartitioningVersion(TableId.PathId);
                if (Partitioning->GetVersion() < knownVersion) {
                    if (ResolveAttempts++ >= MessageSettings.MaxResolveAttempts) {
                        RuntimeError(NYql::NDqProto::StatusIds::UNAVAILABLE,
                            NYql::TIssuesIds::KIKIMR_TEMPORARILY_UNAVAILABLE,
                            TStringBuilder() << "Could not resolve partitioning version " << knownVersion
                                << " or newer for table `" << TablePath << "`.");
                    } else {
                        Partitioning.reset();
                        StartResolve();
                    }
                    return false;
                }
            }
            // The controller's Partitioning member is overwritten by
            // OnPartitioningChanged: it still holds the pre-update partitioning here,
            // needed to register the partitioning metadata of the shards removed by
            // the split/merge. Captured by value (with its shard index) so it
            // survives the update below.
            const TShardPartitionIndex oldPartitioning = ShardedWriteController->GetShardPartitionIndex();
            ShardedWriteController->OnPartitioningChanged(Partitioning);

            const auto deletedShards = ShardedWriteController->GetDeletedShards();
            // Serializable read locks remain on the original participant. Rerouting
            // its pending writes would leave those reads outside commit validation.
            if (!deletedShards.empty() && !InconsistentTx && !readCommitted) {
                RuntimeError(NYql::NDqProto::StatusIds::UNAVAILABLE,
                    NYql::TIssuesIds::KIKIMR_TEMPORARILY_UNAVAILABLE,
                    "A write shard disappeared. Lock transfer requires ReadCommittedRW.");
                return false;
            }
            if (!deletedShards.empty() && (InconsistentTx || AttachWriteSeqNum)) {
                if (AttachWriteSeqNum && !AppData()->FeatureFlags.GetEnableDataShardLocksTransferOnSplit()) {
                    // Successors cannot validate the old lock when transfer is
                    // disabled. Keep this transaction from committing unchecked.
                    RuntimeError(NYql::NDqProto::StatusIds::UNAVAILABLE,
                        NYql::TIssuesIds::KIKIMR_TEMPORARILY_UNAVAILABLE,
                        "Table partitioning changed while lock transfer is disabled.");
                    return false;
                }
                // A split/merge removed shards while this table had pending writes:
                // re-route their batches to the shards now covering their key ranges
                // (preserving WriteSeqNum and extending Ancestors) and transfer the removed shards'
                // TxManager participant state (locks, flags) to those shards so the
                // commit survives. Row tables only: column tables can't change sharding.
                YDB_LOG_ENSURE(!IsOlap);
                YDB_LOG_ENSURE(oldPartitioning);
                if (AttachWriteSeqNum) {
                    // The inconsistent-tx TxManager is collect-only: nothing to transfer.
                    // The removed shards' partitioning metadata must be registered from
                    // the pre-update partitioning before updating commit participants: a
                    // shard whose first batches were flushed by OnPartitioningChanged
                    // above has no TxManager metadata yet (its shard update is only
                    // consumed by the UpdateShards pass below, which runs against the
                    // new partitioning). Removed shards are always a part of the
                    // pre-update partitioning.
                    for (const ui64 shardId : deletedShards) {
                        TxManager->AddShard(shardId, IsOlap, TablePath, TableId.PathId,
                            NKqp::MakeShardMeta(TableId.PathId, oldPartitioning, shardId, KeyColumnTypes.size()));
                    }
                }
                // On merge the controller keeps each source's FIFO. For WSN writes,
                // it sends the source tablet in Ancestors so the destination can
                // deduplicate its retry without skipping another source's writes.
                ShardedWriteController->ReRouteShards(TVector<ui64>(deletedShards));
                UpdateShards();
            }

            // Resolve even if the writer lost no shards: the first ancestor echo
            // may have arrived since the previous resolve of the same partitioning.
            if (updateTableParticipants && !TxManager->UpdateTableParticipants(
                    TableId.PathId, ShardedWriteController->GetShardPartitionIndex(), KeyColumnTypes)) {
                RuntimeError(NYql::NDqProto::StatusIds::ABORTED, MakeLockIssues(TxManager));
                return false;
            }
            Partitioning.reset();
        }

        ResolveAttempts = 0;

        if (InconsistentTx && Closed) {
            FlushBuffers();
            YQL_ENSURE(ShardedWriteController);
            YQL_ENSURE(ShardedWriteController->IsAllWritesClosed());
            ShardedWriteController->Close();
        }

        // Repartitioning can split queued batches and change their accounted size.
        // Publish it before either callback can re-enter the owner or terminate this writer.
        Callbacks->OnWriterChanged(*this, /*needsFlush=*/true);
        if (std::exchange(PrePrepareResolve, false)) {
            // A pre-prepare re-resolve round was requested for this actor. The round
            // always starts with an empty controller (the Read Committed data executer
            // flushes all its changes before the commit executer runs), and the
            // round's reroute can only push fragments for dead shards with pending
            // batches — none exist at commit time — so emptiness is preserved and the
            // completion is immediate.
            YDB_LOG_ENSURE(ShardedWriteController->IsEmpty());
            YDB_LOG_ENSURE(ShardedWriteController->ExtractShardUpdates().empty());
            if (!Callbacks->OnResolveCompleted()) {
                return false;
            }
            YDB_LOG_ENSURE(ShardedWriteController);
        }

        if (!Callbacks->OnReady(*this)) {
            return false;
        }
        YDB_LOG_ENSURE(ShardedWriteController);
        return true;
    }

    void RuntimeError(NYql::NDqProto::StatusIds::StatusCode statusCode, NYql::EYqlIssueCode id, const TString& message, const NYql::TIssues& subIssues = {}) {
        if (TableWriteActorSpan) {
            TableWriteActorSpan.EndError(message);
        }

        Callbacks->OnError(statusCode, id, message, subIssues);
    }

    void RuntimeError(NYql::NDqProto::StatusIds::StatusCode statusCode, NYql::TIssues&& issues) {
        if (TableWriteActorSpan) {
            TableWriteActorSpan.EndError(issues.ToOneLineString());
        }

        Callbacks->OnError(statusCode, std::move(issues));
    }

    void Unlink() {
        if (LinkedPipeCache) {
            Send(PipeCacheId, NActors::NewEvent<TEvPipeCache::TEvUnlink>(0));
            LinkedPipeCache = false;
        }
    }

    void PassAway() override {
        Y_ABORT_UNLESS(Alloc);
        ClearMkqlData();
        Counters->WriteActorsCount->Dec();
        Unlink();
        TActorBootstrapped<TKqpTableWriteActor>::PassAway();
    }

    void Terminate() {
        PassAway();
    }

    void UpdateStats(const NKikimrQueryStats::TTxStats& txStats) {
        Stats.UpdateStats(txStats, TableId);
    }

    void FillStats(TWriteStatsAccumulator& stats) {
        Stats.FillStats(stats, TablePath);
    }

    bool FlushBeforeCommit() const {
        return NeedToFlushBeforeCommit;
    }

    bool SelectForCommitFlush(bool immediateCommit) {
        // Both the last write ACK and a retry resolve can change commit participants,
        // even if the ACK has already drained the queue against the old partitioning.
        if (ResolvePending || ShardedWriteController->HasInFlightBatches()) {
            NeedToFlushBeforeCommit = true;
            return true;
        }
        return !immediateCommit && NeedToFlushBeforeCommit;
    }

    bool AttachesWriteSeqNum() const {
        return AttachWriteSeqNum;
    }

    // ONLY READ COMMITTED!
    // Entry of the pre-prepare re-resolve round (Read Committed): re-resolve the
    // table's partitioning before the distributed commit starts, so a quiet
    // split/merge that happened after all writes were acknowledged is observed and
    // the table participants are updated before prepare.
    // Runs in the same reroute window (EMode::WRITE) as the regular resolve; if a
    // resolve is already in flight (retry path), the completion fires after it.
    void RefreshPartitioning() {
        YDB_LOG_ENSURE(Mode == EMode::WRITE);
        YDB_LOG_ENSURE(AttachWriteSeqNum && !IsOlap);
        // All write data of the transaction is flushed and acknowledged by the time
        // the round starts: the Read Committed data executer flushes per statement
        // (sent and acknowledged before its result is returned), and the commit's
        // Flush path drains the rest before OnFlushed. Otherwise echo locks could be
        // lost on the mode switch to PREPARE.
        YDB_LOG_ENSURE(ShardedWriteController->IsEmpty());
        PrePrepareResolve = true;
        StartResolve();
    }

private:
    void ClearMkqlData() {
        if (Alloc && ShardedWriteController) {
            TGuard<NMiniKQL::TScopedAlloc> allocGuard(*Alloc);
            ShardedWriteController.Reset();
        }
    }

    NActors::TActorId PipeCacheId = NKikimr::MakePipePerNodeCacheID(false);
    bool LinkedPipeCache = false;

    TString LogPrefix;
    TWriteActorSettings MessageSettings;
    std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> Alloc;

    // Snapshot used as a fallback for covering-only commit/prepare messages,
    // which carry no data batches and thus no per-batch snapshot. Set only for
    // snapshot isolation (SnapshotRW): its commit must validate the writes
    // against the operation's snapshot. Nullopt for all other tx modes.
    const std::optional<NKikimrDataEvents::TMvccSnapshot> CommitMvccSnapshot;

    const NKikimrDataEvents::ELockMode LockMode;
    bool CollectAffectedRows;

    const TString Database;
    const TTableId TableId;
    const TString TablePath;

    std::optional<ui64> TxId;
    const ui64 LockTxId;
    const ui64 LockNodeId;
    const bool InconsistentTx;
    const bool IsOlap;
    const bool AttachWriteSeqNum;
    // This writer's id in the uncommitted write chain; one write actor per table today.
    const ui64 WriterIndex = 0;
    const TVector<NScheme::TTypeInfo> KeyColumnTypes;

    IKqpTableWriterCallbacks* Callbacks;

    std::optional<NSchemeCache::TSchemeCacheNavigate::TEntry> SchemeEntry;
    TPartitioning::TCPtr Partitioning;
    ui64 ResolveAttempts = 0;
    // Covers the entire resolve, including backoff. Only its timer may send the next
    // request during backoff, so a flush cannot leave an old retry queued after commit.
    bool ResolvePending = false;
    THashMap<ui64, ui32> RetryResolveByShard;

    // ONLY READ COMMITTED!
    // Pre-prepare re-resolve round: requested but not finished yet.
    bool PrePrepareResolve = false;

    IKqpTransactionManagerPtr TxManager;
    bool Closed = false;
    bool NeedToFlushBeforeCommit = false;
    EMode Mode = EMode::WRITE;
    THashMap<ui64, TInstant> SendTime;

    IShardedWriteControllerPtr ShardedWriteController = nullptr;
    // Last byte count reported to the buffer actor, used to charge only the delta.
    i64 ReportedMemory = 0;

    TIntrusivePtr<TKqpCounters> Counters;
    TIntrusivePtr<NACLib::TUserContext> UserCtx;

    TKqpTableWriterStatistics Stats;

    NWilson::TTraceId ParentTraceId;
    NWilson::TSpan TableWriteActorSpan;
    // Current query's SpanId, set before each batch via SetCurrentQuerySpanId.
    ui64 CurrentQuerySpanId = 0;
};


class TKqpWriteTask {
public:
    enum EPathWriteType {
        MainTable = 0,
        SecondaryIndex = 1,
        JsonCompact = 2,
        FulltextCompact = 3,
        FulltextCompactRelevance = 4,
        FulltextDocs = 5,
        FulltextDict = 6,
        FulltextStats = 7,
    };

    struct TPathWriteInfo {
        std::vector<ui32> DeleteKeysIndexes;
        std::vector<ui32> NewColumnsIndexes;
        std::vector<ui32> OldColumnsIndexes;
        TKqpTableWriteActor* WriteActor = nullptr;
        std::vector<NScheme::TTypeInfo> ColumnTypes;
        ui32 DataColumnCount = 0;
        bool NeedWriteProjection = true;
        EPathWriteType PathType = EPathWriteType::MainTable;
        Ydb::Table::FulltextIndexSettings FulltextSettings;
        TPathId FulltextDocsTableId;
        TPathId FulltextDictTableId;
        TPathId FulltextStatsTableId;
        TString GenSequencePath;
        std::vector<i64> AllocatedGenValues;
    };

    struct TPathLookupInfo {
        std::vector<ui32> KeyIndexes; // Secondary key
        std::vector<ui32> FullKeyIndexes; // Secondary table key (includes primary key columns)
        std::vector<ui32> PrimaryInFullKeyIndexes; // Primary key in secondary table key
        std::vector<ui32> OldKeyIndexes; // Old secondary key

        IKqpBufferTableLookup* Lookup = nullptr;

        bool SkipMissingRows = false;
    };

    struct TReturningInfo {
        TActorId ForwardActorId;
        std::vector<ui32> ColumnsIndexes;
        // Handed to the forward actor after each Process() that produces rows.
        std::vector<IDataBatchPtr> Rows;
        // Once the closing ACK is sent, the task can mark its last RETURNING result as final.
        bool ClosingAckSent = false;
    };

    struct TPathLockInfo {
        IKqpBufferTableLock* LockActor = nullptr;
    };

private:
    enum class EState {
        BLOCKED,
        BUFFERING,
        LOCK_MAIN_TABLE,
        LOOKUP_MAIN_TABLE,
        LOCK_UNIQUE_INDEX,
        LOOKUP_UNIQUE_INDEX,
        WRITING,
        CLOSING,
        FINISHED,
    };

public:
    TKqpWriteTask(
            const ui64 cookie,
            const ui64 deleteCookie,
            const TPathId pathId,
            const NKikimrKqp::TKqpTableSinkSettings::EType operationType,
            std::vector<TPathWriteInfo> writes,
            std::vector<TPathLookupInfo> lookups,
            std::optional<TReturningInfo> returning,
            TConstArrayRef<NKikimrKqp::TKqpColumnMetadataProto> keyColumns,
            std::vector<ui32> defaultMap,
            TDynBitMap sequenceDefaultColumns,
            std::vector<TPathLockInfo> locks,
            std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> alloc,
            TString database = {})
        : Cookie(cookie)
        , DeleteCookie(deleteCookie)
        , PathId(pathId)
        , OperationType(operationType)
        , DefaultMap(std::move(defaultMap))
        , Alloc(std::move(alloc))
        , Database(std::move(database)) {

        SequenceDefaultColumns.Swap(sequenceDefaultColumns);
        YDB_LOG_ENSURE(!keyColumns.empty());
        for (const auto& keyColumn : keyColumns) {
            NScheme::TTypeInfo typeInfo = NScheme::TypeInfoFromProto(keyColumn.GetTypeId(), keyColumn.GetTypeInfo());
            KeyColumnTypes.push_back(typeInfo);
        }

        for (const auto& write : writes) {
            YDB_LOG_ENSURE(write.NewColumnsIndexes.size() == write.OldColumnsIndexes.size());
            YDB_LOG_ENSURE(write.NewColumnsIndexes.empty() || write.NewColumnsIndexes.size() == write.ColumnTypes.size());
            YDB_LOG_ENSURE(write.OldColumnsIndexes.empty() || write.OldColumnsIndexes.size() == write.ColumnTypes.size());
            const auto path = write.WriteActor->GetTableId().PathId;
            PathWriteInfo[path] = write;
            if (!write.GenSequencePath.empty()) {
                GenSequencePaths.push_back(path);
            }
        }
        for (const auto& lookup : lookups) {
            const auto lookupPath = lookup.Lookup->GetTableId().PathId;
            // Sink lookups read the main table or an index that this task also writes.
            YDB_LOG_ENSURE(PathWriteInfo.contains(lookupPath), {"lookupPath", lookupPath});
            PathLookupInfo[lookupPath] = lookup;

            if (lookupPath == PathId) {
                YDB_LOG_ENSURE(lookup.Lookup->GetKeyColumnTypes().size() == KeyColumnTypes.size());
                YDB_LOG_ENSURE(lookup.KeyIndexes.empty());
                YDB_LOG_ENSURE(lookup.OldKeyIndexes.empty());
                YDB_LOG_ENSURE(lookup.FullKeyIndexes.empty());
                YDB_LOG_ENSURE(lookup.PrimaryInFullKeyIndexes.empty());
            } else {
                YDB_LOG_ENSURE(lookup.OldKeyIndexes.size() == lookup.KeyIndexes.size());
                YDB_LOG_ENSURE(lookup.PrimaryInFullKeyIndexes.size() == KeyColumnTypes.size());
                YDB_LOG_ENSURE(lookup.FullKeyIndexes.size() >= KeyColumnTypes.size());
                YDB_LOG_ENSURE(!lookup.SkipMissingRows);
            }
        }

        for (const auto& lock : locks) {
            YDB_LOG_ENSURE(PathLookupInfo.contains(lock.LockActor->GetTableId().PathId)
                    || PathWriteInfo.contains(lock.LockActor->GetTableId().PathId));
            PathLockInfo[lock.LockActor->GetTableId().PathId] = lock;
        }

        ReturningInfo = std::move(returning);
    }

    void Write(IDataBatchPtr data) {
        YDB_LOG_ENSURE(!Closed);
        YDB_LOG_ENSURE(!IsError());

        if (!data->IsEmpty()) {
            Memory += data->GetMemory();
            BufferedBatches.push_back(std::move(data));
        }
    }

    void Close() {
        Closed = true;
    }

    void Start() {
        YDB_LOG_ENSURE(IsBlocked());
        for (const auto& [pathId, info] : PathWriteInfo) {
            if (!info.WriteActor->IsReady()) {
                UnresolvedWriters.insert(info.WriteActor);
            }
        }
        State = EState::BUFFERING;
    }

    void OnWriterReady(TKqpTableWriteActor& writer) {
        UnresolvedWriters.erase(&writer);
    }

    void OnLookupFinished(const TPathId& pathId) {
        // The main-table lock and lookup are sequential. Secondary paths form a barrier.
        if (pathId != PathId) {
            YDB_LOG_ENSURE(PendingIndexPaths.erase(pathId) == 1);
        }
    }

    void Process(bool forceFlush) {
        YDB_LOG_ENSURE(!IsFinished());

        auto stateIteration = [&]() -> bool {
            switch (State) {
                case EState::BLOCKED:
                    // The planner starts each active task before its first Process() call.
                    YDB_LOG_ENSURE(false, {"blockedTaskCookie", Cookie});
                case EState::BUFFERING:
                    return ProcessBuffering(forceFlush);
                case EState::LOCK_MAIN_TABLE:
                    return ProcessLockingMainTable();
                case EState::LOOKUP_MAIN_TABLE:
                    return ProcessLookupMainTable();
                case EState::LOCK_UNIQUE_INDEX:
                    return ProcessLockingUniqueIndex();
                case EState::LOOKUP_UNIQUE_INDEX:
                    return ProcessLookupUniqueIndex();
                case EState::WRITING:
                    return ProcessWriting();
                case EState::CLOSING:
                    return ProcessClosing();
                case EState::FINISHED:
                    return false;
            }
        };

        while (stateIteration());
    }

    i64 GetMemory() const {
        return Memory;
    }

    bool IsEmpty() const {
        return BufferedBatches.empty() && ProcessBatches.empty() && Writes.empty();
    }

    bool IsClosed() const {
        return Closed;
    }

    bool IsFinished() const {
        return State == EState::FINISHED;
    }

    bool IsBlocked() const {
        return State == EState::BLOCKED;
    }

    bool CanFlushBufferedInput() const {
        return State == EState::BUFFERING && !BufferedBatches.empty();
    }

    std::optional<TReturningInfo>& GetReturningInfo() {
        return ReturningInfo;
    }

    const TPathId& GetPathId() const {
        return PathId;
    }

    bool NeedLock() const {
        return PathLockInfo.contains(PathId);
    }

    bool NeedLookup() const {
        return PathLookupInfo.contains(PathId);
    }

    TWriteTasksPlanner::TPaths GetLockPaths() const {
        TWriteTasksPlanner::TPaths paths;
        YDB_LOG_ENSURE(PathWriteInfo.contains(PathId));
        paths.reserve(PathWriteInfo.size());
        paths.push_back(PathId);
        for (const auto& [path, _] : PathWriteInfo) {
            if (path != PathId) {
                paths.push_back(path);
            }
        }
        return paths;
    }

    bool IsError() const {
        return Error.has_value();
    }

    TString GetError() const {
        YDB_LOG_ENSURE(Error);
        return *Error;
    }

    const TString& GetDatabase() const {
        return Database;
    }

    void OnGenSequenceAllocated(TPathId pathId, i64 value) {
        YDB_LOG_ENSURE(State == EState::WRITING && PendingGenValues > 0);
        PathWriteInfo.at(pathId).AllocatedGenValues.push_back(value);
        --PendingGenValues;
    }

    std::vector<std::pair<TPathId, TString>> TakeGenSequenceRequests() {
        return std::exchange(GenSequenceRequests, {});
    }

private:
    bool StartWriting() {
        YDB_LOG_ENSURE(PendingGenValues == 0 && GenSequenceRequests.empty());
        // Reserve generations once per batch. A reply satisfies exactly one reservation.
        for (const auto& pathId : GenSequencePaths) {
            const auto& info = PathWriteInfo.at(pathId);
            const size_t required = info.DeleteKeysIndexes.empty() ? 1 : 2;
            for (size_t i = info.AllocatedGenValues.size(); i < required; ++i) {
                GenSequenceRequests.emplace_back(pathId, info.GenSequencePath);
                ++PendingGenValues;
            }
        }
        State = EState::WRITING;
        return true;
    }

    bool ProcessBuffering(bool forceFlush) {
        YDB_LOG_ENSURE(!IsError());
        YDB_LOG_ENSURE(ProcessBatches.empty());
        YDB_LOG_ENSURE(ProcessCells.empty());
        YDB_LOG_ENSURE(Writes.empty());

        if (IsClosed()) {
            if (BufferedBatches.empty()) {
                YDB_LOG_ENSURE(IsEmpty());
                YDB_LOG_ENSURE(!IsError());
                YDB_LOG_ENSURE(GetMemory() == 0);
                State = EState::CLOSING;
                return true;
            }
        } else {
            if (!forceFlush || BufferedBatches.empty()) {
                return false;
            }
        }

        std::swap(BufferedBatches, ProcessBatches);

        if (NeedLock()) {
            return StartMainTableLock();
        }
        if (NeedLookup()) {
            return StartMainTableLookup();
        }
        return StartPrepareWrite();
    }

    bool ProcessLockingMainTable() {
        YDB_LOG_ENSURE(!IsError());
        YDB_LOG_ENSURE(!ProcessBatches.empty());
        YDB_LOG_ENSURE(!ProcessCells.empty());

        auto& lockInfo = PathLockInfo.at(PathId);

        if (!lockInfo.LockActor->IsFinished(Cookie)) {
            return false;
        }

        // Filter out absent rows based on lock result (SkipAbsent).
        std::vector<TOwnedCellVec> lockedKeyStorage;
        lockInfo.LockActor->ExtractResult(Cookie, [&](const TOwnedCellVec& row, bool /*modified*/) {
            lockedKeyStorage.emplace_back(row);
        });

        TPrimaryKeysSet lockedKeys;
        for (const auto& key : lockedKeyStorage) {
            lockedKeys.insert(TConstArrayRef<TCell>(key));
        }

        auto rowsBatcher = CreateRowsBatcher(ProcessCells[0].size(), Alloc);
        for (const auto& processCells : ProcessCells) {
            const auto key = processCells.first(KeyColumnTypes.size());
            if (lockedKeys.contains(key)) {
                for (const auto& cell : processCells) {
                    rowsBatcher->AddCell(cell);
                }
                rowsBatcher->AddRow();
            } else {
                Memory -= EstimateSize(processCells);
            }
        }

        ProcessBatches.clear();
        auto filteredBatch = rowsBatcher->Flush();
        ProcessBatches.push_back(std::move(filteredBatch));
        ProcessCells.clear();
        KeyToFirstIndex.clear();

        if (ProcessBatches.back()->GetRowsCount() == 0) {
            ProcessBatches.clear();
            return StartWriting();
        }

        if (NeedLookup()) {
            return StartMainTableLookup();
        }
        return StartPrepareWrite();
    }

    using TPrimaryKeysSet = THashSet<TConstArrayRef<TCell>, NKikimr::TCellVectorsHash, NKikimr::TCellVectorsEquals>;

    std::vector<TConstArrayRef<TCell>> PrepareProcessCellsAndKeys() {
        std::vector<TConstArrayRef<TCell>> primaryKeys;
        ProcessCells.clear();
        KeyToFirstIndex.clear();
        for (const auto& batch : ProcessBatches) {
            for (const auto& row : GetRows(batch)) {
                const auto& key = row.first(KeyColumnTypes.size());
                if (KeyToFirstIndex.try_emplace(key, ProcessCells.size()).second) {
                    primaryKeys.push_back(key);
                }
                ProcessCells.push_back(row);
            }
        }
        return primaryKeys;
    }

    bool StartMainTableLock() {
        YDB_LOG_ENSURE(NeedLock());
        YDB_LOG_ENSURE(ProcessCells.empty());
        YDB_LOG_ENSURE(KeyToFirstIndex.empty());
        const auto primaryKeys = PrepareProcessCellsAndKeys();
        YDB_LOG_ENSURE(!ProcessCells.empty());

        auto& lockInfo = PathLockInfo.at(PathId);
        lockInfo.LockActor->AddLockTask(Cookie, primaryKeys, /*collectRows=*/true);
        State = EState::LOCK_MAIN_TABLE;
        return true;
    }

    bool StartMainTableLookup() {
        YDB_LOG_ENSURE(NeedLookup());
        YDB_LOG_ENSURE(ProcessCells.empty());
        YDB_LOG_ENSURE(KeyToFirstIndex.empty());
        YDB_LOG_ENSURE(OperationType != NKikimrKqp::TKqpTableSinkSettings::MODE_INSERT);
        YDB_LOG_ENSURE(PathLookupInfo.at(PathId).KeyIndexes.empty());

        const auto primaryKeys = PrepareProcessCellsAndKeys();
        YDB_LOG_ENSURE(!ProcessCells.empty());

        auto& lookupInfo = PathLookupInfo.at(PathId);
        lookupInfo.Lookup->AddLookupTask(Cookie, primaryKeys);
        State = EState::LOOKUP_MAIN_TABLE;
        return true;
    }

    bool CheckInsertDuplicateKeys() {
        YDB_LOG_ENSURE(OperationType == NKikimrKqp::TKqpTableSinkSettings::MODE_INSERT && PathWriteInfo.size() > 1);
        TPrimaryKeysSet primaryKeysSet;
        for (const auto& batch : ProcessBatches) {
            for (const auto& row : GetRows(batch)) {
                const auto& key = row.first(KeyColumnTypes.size());
                if (!primaryKeysSet.insert(key).second) {
                    Error = DuplicateKeyErrorText;
                    return false;
                }
            }
        }
        return true;
    }

    bool StartPrepareWrite() {
        // TODO: remove !PathLookupInfo.empty() after full error support
        if (OperationType == NKikimrKqp::TKqpTableSinkSettings::MODE_INSERT && PathWriteInfo.size() > 1) {
            if (!CheckInsertDuplicateKeys()) {
                return false;
            }
        }

        Writes.reserve(ProcessBatches.size());
        for (auto& batch : ProcessBatches) {
            const auto rowsCount = batch->GetRowsCount();
            Writes.push_back(TWrite{
                .Batch = std::move(batch),
                .ExistsMask = std::vector<bool>(rowsCount, true),
            });
        }
        ProcessBatches.clear();
        ProcessCells.clear();
        KeyToFirstIndex.clear();

        if (!PathLookupInfo.empty()) {
            // Need to lookup unique indexes.
            // In this case unique indexes keys are subsets of main table key or operation is INSERT.
            if (!PathLockInfo.empty()) {
                return StartUniqueIndexLock();
            }
            return StartUniqueIndexLookup();
        }

        return StartWriting();
    }

    using TKeyToReadCellsIndex = THashMap<TConstArrayRef<TCell>, size_t, NKikimr::TCellVectorsHash, NKikimr::TCellVectorsEquals>;

    TKeyToReadCellsIndex ExtractLookupResults(TPathLookupInfo& lookupInfo,
            std::vector<TOwnedCellVec>& readCells) {
        TKeyToReadCellsIndex keyToReadCellsIndex;
        lookupInfo.Lookup->ExtractResult(Cookie, [&](TConstArrayRef<TCell> cells) {
            YDB_LOG_ENSURE(cells.size() >= KeyColumnTypes.size());
            readCells.emplace_back(cells);
            const auto key = readCells.back().first(KeyColumnTypes.size());
            YDB_LOG_ENSURE(keyToReadCellsIndex.emplace(key, readCells.size() - 1).second);
        });
        return keyToReadCellsIndex;
    }

    void BuildLookupRowFound(const TConstArrayRef<TCell>& processCells,
            const TConstArrayRef<TCell>& newCells,
            IRowsBatcher& rowsBatcher) {
        if (DefaultMap.empty()) {
            for (const auto& cell : processCells) {
                rowsBatcher.AddCell(cell);
            }
        } else {
            Memory -= EstimateSize(processCells);
            YDB_LOG_ENSURE(DefaultMap.size() == processCells.size());
            for (size_t i = 0; i < processCells.size(); ++i) {
                YDB_LOG_ENSURE(DefaultMap[i] < processCells.size() + newCells.size());
                YDB_LOG_ENSURE(DefaultMap[i] == 0 || DefaultMap[i] >= processCells.size());

                const auto& cell = DefaultMap[i] == 0
                    ? processCells[i]
                    : newCells[DefaultMap[i] - processCells.size()];

                Memory += EstimateSize(TConstArrayRef<TCell>(&cell, 1));
                rowsBatcher.AddCell(cell);
            }
        }

        Memory += EstimateSize(newCells);
        for (const auto& cell : newCells) {
            rowsBatcher.AddCell(cell);
        }

        rowsBatcher.AddRow();
    }

    void BuildLookupRowMissing(size_t index, size_t firstKeyIndex,
            size_t lookupColumnsCount, IRowsBatcher& rowsBatcher) {
        YDB_LOG_ENSURE(firstKeyIndex <= index);
        const auto& cells = ProcessCells[index];
        const auto& firstCells = ProcessCells[firstKeyIndex];
        YDB_LOG_ENSURE(firstCells.size() == cells.size());
        for (size_t i = 0; i < cells.size(); ++i) {
            if (firstKeyIndex != index && SequenceDefaultColumns.Test(i)) {
                rowsBatcher.AddCell(firstCells[i]);
                // The input cell is already charged. Inline replacements have the same footprint.
                if (!cells[i].IsInline() || !firstCells[i].IsInline()) {
                    Memory -= EstimateSize(cells.subspan(i, 1));
                    Memory += EstimateSize(firstCells.subspan(i, 1));
                }
            } else {
                rowsBatcher.AddCell(cells[i]);
            }
        }
        for (size_t i = 0; i < lookupColumnsCount; ++i) {
            rowsBatcher.AddCell(TCell{});
            Memory += sizeof(TCell);
        }
        rowsBatcher.AddRow();
    }

    bool ProcessLookupMainTable() {
        YDB_LOG_ENSURE(!IsError());
        YDB_LOG_ENSURE(!ProcessBatches.empty());
        YDB_LOG_ENSURE(!ProcessCells.empty());
        YDB_LOG_ENSURE(OperationType != NKikimrKqp::TKqpTableSinkSettings::MODE_INSERT);

        auto& lookupInfo = PathLookupInfo.at(PathId);
        if (!lookupInfo.Lookup->HasResult(Cookie) && !lookupInfo.Lookup->IsEmpty(Cookie)) {
            return false;
        }

        const size_t lookupColumnsCount = lookupInfo.Lookup->LookupColumnsCount(Cookie);
        auto rowsBatcher = CreateRowsBatcher(ProcessCells[0].size() + lookupColumnsCount, Alloc);

        std::vector<TOwnedCellVec> readCells;
        TKeyToReadCellsIndex keyToReadCellsIndex = ExtractLookupResults(lookupInfo, readCells);

        // Fewer keys than input rows means a PK repeats. On a lookup miss, its first row supplies the omitted Serial.
        const bool reuseSequenceDefaults = KeyToFirstIndex.size() < ProcessCells.size() && !SequenceDefaultColumns.Empty();
        std::vector<bool> existsMask;
        existsMask.reserve(ProcessCells.size());
        for (size_t index = 0; index < ProcessCells.size(); ++index) {
            const auto& processCells = ProcessCells[index];
            const auto& key = processCells.first(KeyColumnTypes.size());

            const auto keyIt = keyToReadCellsIndex.find(key);
            if (keyIt != keyToReadCellsIndex.end()) {
                const auto& readCellsEntry = readCells[keyIt->second];
                const auto newCells = TConstArrayRef<TCell>(readCellsEntry).last(readCellsEntry.size() - KeyColumnTypes.size());
                YDB_LOG_ENSURE(lookupColumnsCount == newCells.size());

                BuildLookupRowFound(processCells, newCells, *rowsBatcher);
                existsMask.push_back(true);

                if (OperationType == NKikimrKqp::TKqpTableSinkSettings::MODE_DELETE) {
                    // In case of delete skip all following equal keys, because row is already erased.
                    keyToReadCellsIndex.erase(keyIt);
                }
            } else if (lookupInfo.SkipMissingRows) {
                YDB_LOG_ENSURE(OperationType == NKikimrKqp::TKqpTableSinkSettings::MODE_UPSERT
                    || OperationType == NKikimrKqp::TKqpTableSinkSettings::MODE_DELETE);
                // Skip updates and deletes for non-existing rows.
                Memory -= EstimateSize(processCells);
            } else {
                const size_t firstKeyIndex = reuseSequenceDefaults ? KeyToFirstIndex.at(key) : index;
                BuildLookupRowMissing(index, firstKeyIndex, lookupColumnsCount, *rowsBatcher);
                existsMask.push_back(false);
            }
        }

        readCells.clear();
        keyToReadCellsIndex.clear();
        KeyToFirstIndex.clear();
        ProcessBatches.clear();
        ProcessCells.clear();

        Writes.push_back(TWrite{
            .Batch = rowsBatcher->Flush(),
            .ExistsMask = std::move(existsMask),
        });
        YDB_LOG_ENSURE(rowsBatcher->IsEmpty());

        if (PathLookupInfo.size() > 1) {
            // Lookup unique indexes
            if (!PathLockInfo.empty()) {
                return StartUniqueIndexLock();
            }
            return StartUniqueIndexLookup();
        }

        return StartWriting();
    }

    TUniqueSecondaryKeyCollector MakeUniqueKeyCollector(const TPathLookupInfo& lookupInfo) const {
        return TUniqueSecondaryKeyCollector(
            KeyColumnTypes,
            lookupInfo.Lookup->GetKeyColumnTypes(),
            lookupInfo.KeyIndexes,
            lookupInfo.FullKeyIndexes,
            lookupInfo.PrimaryInFullKeyIndexes);
    }

    std::optional<TUniqueSecondaryKeyCollector::TKeysSet> CollectUniqueIndexKeys(
            TUniqueSecondaryKeyCollector& collector,
            TPathLookupInfo& lookupInfo,
            bool skipExistingKeys) {
        YDB_LOG_ENSURE(lookupInfo.KeyIndexes.size() == lookupInfo.OldKeyIndexes.size());
        YDB_LOG_ENSURE(lookupInfo.KeyIndexes.size() <= lookupInfo.Lookup->GetKeyColumnTypes().size());

        for (const auto& write : Writes) {
            const auto writeRows = GetRows(write.Batch);
            const auto& existsMask = write.ExistsMask;
            YDB_LOG_ENSURE(writeRows.size() == existsMask.size());
            for (size_t index = 0; index < writeRows.size(); ++index) {
                const auto& row = writeRows[index];
                // Only UPSERT/REPLACE/UPDATE here with skipExistingKeys
                if (skipExistingKeys
                        && existsMask[index]
                        && IsEqual(
                            row,
                            lookupInfo.KeyIndexes,
                            lookupInfo.OldKeyIndexes,
                            TConstArrayRef<NScheme::TTypeInfo>(lookupInfo.Lookup->GetKeyColumnTypes())
                                .first(lookupInfo.KeyIndexes.size()))) {
                    // skip unchanged keys
                    continue;
                }
                if (!collector.AddRow(row)) {
                    Error = DuplicateKeyErrorText;
                    return std::nullopt;
                }
            }
        }

        return std::move(collector).BuildUniqueSecondaryKeys();
    }

    bool StartUniqueIndexLock() {
        for (auto& [pathId, lockInfo] : PathLockInfo) {
            if (pathId != PathId) {
                auto& lookupInfo = PathLookupInfo.at(pathId);
                auto collector = MakeUniqueKeyCollector(lookupInfo);
                auto uniqueKeys = CollectUniqueIndexKeys(collector, lookupInfo, false);
                if (!uniqueKeys) {
                    return false;
                }
                lockInfo.LockActor->AddLockTask(
                    Cookie,
                    std::vector<TConstArrayRef<TCell>>{uniqueKeys->begin(), uniqueKeys->end()},
                    /*collectRows=*/false);
                if (!lockInfo.LockActor->IsFinished(Cookie)) {
                    PendingIndexPaths.insert(pathId);
                }
            }
        }

        State = EState::LOCK_UNIQUE_INDEX;
        return true;
    }

    bool ProcessLockingUniqueIndex() {
        YDB_LOG_ENSURE(!IsError());

        if (!PendingIndexPaths.empty()) {
            return false;
        }
        return StartUniqueIndexLookup();
    }

    bool StartUniqueIndexLookup() {
        const bool skipExistingKeys = NeedLookup(); // has main table lookup
        // skipExistingKeys=false means that unique indexes keys are subsets of main table key or operation is INSERT.

        YDB_LOG_ENSURE(OperationType != NKikimrKqp::TKqpTableSinkSettings::MODE_DELETE);
        // INSERT => !skipExistingKeys
        YDB_LOG_ENSURE(OperationType != NKikimrKqp::TKqpTableSinkSettings::MODE_INSERT || !skipExistingKeys);

        for (auto& [pathId, lookupInfo] : PathLookupInfo) {
            if (pathId == PathId) {
                YDB_LOG_ENSURE(skipExistingKeys);
                continue;
            }

            auto collector = MakeUniqueKeyCollector(lookupInfo);
            auto uniqueKeys = CollectUniqueIndexKeys(collector, lookupInfo, skipExistingKeys);
            if (!uniqueKeys) {
                return false;
            }
            lookupInfo.Lookup->AddUniqueCheckTask(
                Cookie,
                std::vector<TConstArrayRef<TCell>>{uniqueKeys->begin(), uniqueKeys->end()},
                /* fail on existing row*/
                OperationType == NKikimrKqp::TKqpTableSinkSettings::MODE_INSERT);
            if (!lookupInfo.Lookup->HasResult(Cookie) && !lookupInfo.Lookup->IsEmpty(Cookie)) {
                PendingIndexPaths.insert(pathId);
            }
        }

        State = EState::LOOKUP_UNIQUE_INDEX;
        return true;
    }

    bool ProcessLookupUniqueIndex() {
        YDB_LOG_ENSURE(!IsError());
        YDB_LOG_ENSURE(ProcessBatches.empty());
        YDB_LOG_ENSURE(ProcessCells.empty());
        YDB_LOG_ENSURE(!Writes.empty());
        YDB_LOG_ENSURE(OperationType != NKikimrKqp::TKqpTableSinkSettings::MODE_DELETE);

        if (!PendingIndexPaths.empty()) {
            return false;
        }

        for (auto& [pathId, lookupInfo] : PathLookupInfo) {
            if (pathId != PathId) {
                auto collector = MakeUniqueKeyCollector(lookupInfo);
                std::vector<TOwnedCellVec> extractedRows;
                lookupInfo.Lookup->ExtractResult(Cookie, [&](TConstArrayRef<TCell> cells) {
                    if (IsError()) {
                        return;
                    }
                    extractedRows.emplace_back(cells);
                    // An online UNIQUE index can expose duplicate keys before validation finishes.
                    if (!collector.AddSecondaryTableRow(extractedRows.back())) {
                        Error = ConflictWithExistingKeyErrorText;
                    }
                });
                if (IsError()) {
                    return false;
                }

                for (const auto& write : Writes) {
                    for (const auto& row : GetRows(write.Batch)) {
                        if (!collector.AddRow(row)) {
                            Error = ConflictWithExistingKeyErrorText;
                            return false;
                        }
                    }
                }
            }
        }

        return StartWriting();
    }

    bool ProcessWriting() {
        YDB_LOG_ENSURE(State == EState::WRITING);
        YDB_LOG_ENSURE(!IsError());

        if (!UnresolvedWriters.empty()) {
            return false;
        }

        if (PendingGenValues) {
            return false;
        }

        FlushWritesToActors();
        State = EState::BUFFERING;
        return true;
    }

    bool ProcessClosing() {
        YDB_LOG_ENSURE(State == EState::CLOSING);
        YDB_LOG_ENSURE(!IsError());
        if (!UnresolvedWriters.empty()) {
            return false;
        }
        CloseWrite();
        State = EState::FINISHED;
        return true;
    }

    using TKeyToRow = THashMap<
        TConstArrayRef<TCell>,
        std::pair<TConstArrayRef<TCell>, bool>,
        NKikimr::TCellVectorsHash,
        NKikimr::TCellVectorsEquals>;

    TKeyToRow BuildKeyToRow() {
        TKeyToRow keyToRow;
        for (int batchIndex = static_cast<int>(Writes.size()) - 1; batchIndex >= 0; --batchIndex) {
            const auto& write = Writes[batchIndex];
            const auto rows = GetRows(write.Batch);
            YDB_LOG_ENSURE(rows.size() == write.ExistsMask.size());
            for (int index = static_cast<int>(rows.size()) - 1; index >= 0; --index) {
                keyToRow.emplace(
                    rows[index].first(KeyColumnTypes.size()),
                    std::make_pair(rows[index], write.ExistsMask[index]));
            }
        }
        return keyToRow;
    }

    static bool IsCompactPathType(EPathWriteType type) {
        return type == EPathWriteType::JsonCompact
            || type == EPathWriteType::FulltextCompact
            || type == EPathWriteType::FulltextCompactRelevance;
    }

    void FlushFulltextRelevanceAuxTables(TPathWriteInfo& actorInfo,
            IFulltextTokenizeProjection* ft, bool isDelete) {
        auto& docs = PathWriteInfo.at(actorInfo.FulltextDocsTableId);
        auto& stats = PathWriteInfo.at(actorInfo.FulltextStatsTableId);
        if (isDelete) {
            docs.WriteActor->Write(DeleteCookie, ft->FlushDocs());
            docs.WriteActor->FlushBuffer(DeleteCookie);
        } else {
            docs.WriteActor->Write(Cookie, ft->FlushDocs());
            docs.WriteActor->FlushBuffer(Cookie);
        }
        stats.WriteActor->Write(Cookie, ft->FlushStats());
        stats.WriteActor->FlushBuffer(Cookie);
        if (actorInfo.FulltextDictTableId != TPathId()) {
            auto& dict = PathWriteInfo.at(actorInfo.FulltextDictTableId);
            dict.WriteActor->Write(Cookie, ft->FlushDict());
            dict.WriteActor->FlushBuffer(Cookie);
        }
    }

    IDataBatchProjectionPtr CreateWriteProjection(TPathWriteInfo& info, bool added,
            TConstArrayRef<ui32> indexes) {
        if (IsCompactPathType(info.PathType)) {
            auto projection = CreateFulltextTokenizeProjection(
                info.ColumnTypes,
                info.DataColumnCount,
                info.PathType == EPathWriteType::FulltextCompactRelevance,
                added,
                info.FulltextSettings,
                indexes,
                Alloc);
            auto ft = static_cast<IFulltextTokenizeProjection*>(projection.Get());
            YDB_LOG_ENSURE(info.AllocatedGenValues.size());
            ft->SetGen(static_cast<NTableIndex::NFulltext::TGen>(info.AllocatedGenValues.back()));
            info.AllocatedGenValues.pop_back();
            return projection;
        }
        return CreateDataBatchProjection(indexes, Alloc);
    }

    void FlushProjectionToActor(TPathWriteInfo& info, ui64 cookie,
            IDataBatchProjectionPtr projection, bool isDelete) {
        auto batch = projection->Flush();
        info.WriteActor->Write(cookie, std::move(batch));
        info.WriteActor->FlushBuffer(cookie);
        if (info.PathType == EPathWriteType::FulltextCompactRelevance) {
            auto ft = static_cast<IFulltextTokenizeProjection*>(projection.Get());
            FlushFulltextRelevanceAuxTables(info, ft, isDelete);
        }
    }

    static bool IsFulltextAuxTable(EPathWriteType type) {
        return type == EPathWriteType::FulltextDocs
            || type == EPathWriteType::FulltextDict
            || type == EPathWriteType::FulltextStats;
    }

    bool RowPossiblyChanged(const TPathWriteInfo& info, bool hasMainTableLookup,
            const TConstArrayRef<TCell> row) const {
        return OperationType == NKikimrKqp::TKqpTableSinkSettings::MODE_DELETE
            || OperationType == NKikimrKqp::TKqpTableSinkSettings::MODE_INSERT
            || !hasMainTableLookup
            || !IsEqual(
                row,
                info.NewColumnsIndexes,
                info.OldColumnsIndexes,
                info.ColumnTypes);
    }

    void FlushIndexDeleteOld(TPathWriteInfo& actorInfo, const TKeyToRow& keyToRow,
            bool hasMainTableLookup) {
        YDB_LOG_ENSURE(!actorInfo.DeleteKeysIndexes.empty());
        YDB_LOG_ENSURE(OperationType != NKikimrKqp::TKqpTableSinkSettings::MODE_DELETE
            && OperationType != NKikimrKqp::TKqpTableSinkSettings::MODE_INSERT);
        const bool isCompact = IsCompactPathType(actorInfo.PathType);
        auto deleteProjection = CreateWriteProjection(
            actorInfo, false, actorInfo.DeleteKeysIndexes);
        for (const auto& [key, rowAndExists] : keyToRow) {
            const auto& [row, exists] = rowAndExists;
            if (exists && RowPossiblyChanged(actorInfo, hasMainTableLookup, row)) {
                deleteProjection->AddRow(row);
            }
        }
        FlushProjectionToActor(
            actorInfo, isCompact ? Cookie : DeleteCookie, deleteProjection, true);
    }

    void FlushIndexWriteNew(TPathWriteInfo& actorInfo, const TKeyToRow& keyToRow,
            bool hasMainTableLookup) {
        YDB_LOG_ENSURE(!actorInfo.NewColumnsIndexes.empty());
        auto projection = CreateWriteProjection(
            actorInfo,
            OperationType != NKikimrKqp::TKqpTableSinkSettings::MODE_DELETE,
            actorInfo.NewColumnsIndexes);

        for (const auto& [key, rowAndExists] : keyToRow) {
            const auto& [row, exists] = rowAndExists;
            if (!exists || RowPossiblyChanged(actorInfo, hasMainTableLookup, row)) {
                projection->AddRow(row);
            }
        }
        FlushProjectionToActor(actorInfo, Cookie, projection, false);
    }

    void FlushIndexWrites(const TKeyToRow& keyToRow) {
        const bool hasMainTableLookup = PathLookupInfo.contains(PathId);

        for (auto& [actorPathId, actorInfo] : PathWriteInfo) {
            if (IsFulltextAuxTable(actorInfo.PathType)) {
                // Skip, additional fulltext tables are updated from the posting PathWriteInfo
                continue;
            }

            // At first, write to indexes
            if (PathId != actorPathId) {
                if (!actorInfo.DeleteKeysIndexes.empty()) {
                    FlushIndexDeleteOld(actorInfo, keyToRow, hasMainTableLookup);
                }
                FlushIndexWriteNew(actorInfo, keyToRow, hasMainTableLookup);
            }
        }
    }

    void FlushReturningWrites() {
        if (!ReturningInfo) {
            return;
        }
        for (const auto& write : Writes) {
            const auto& batch = write.Batch;
            if (batch->IsEmpty()) {
                continue; // A lookup can filter out every row in the batch.
            }
            // The forward actor accounts for these output rows on receipt. Build the projection
            // detached so it cannot exhaust the write buffer's allocator while copying the rows.
            auto projection = CreateDataBatchProjection(ReturningInfo->ColumnsIndexes, /*alloc=*/nullptr);
            for (const auto& row : GetRows(batch)) {
                projection->AddRow(row);
            }
            ReturningInfo->Rows.push_back(projection->Flush());
        }
    }

    void FlushMainTableWrites() {
        for (auto& write : Writes) {
            auto& batch = write.Batch;
            Memory -= batch->GetMemory();

            auto& actorInfo = PathWriteInfo.at(PathId);
            YDB_LOG_ENSURE(actorInfo.DeleteKeysIndexes.empty());

            if (actorInfo.NeedWriteProjection) {
                YDB_LOG_ENSURE(!actorInfo.NewColumnsIndexes.empty());
                auto projection = CreateDataBatchProjection(
                    actorInfo.NewColumnsIndexes,
                    Alloc);
                for (const auto& row : GetRows(batch)) {
                    projection->AddRow(row);
                }
                batch = projection->Flush();
            }
            PathWriteInfo.at(PathId).WriteActor->Write(
                Cookie,
                std::move(batch));
        }
    }

    void FlushWritesToActors() {
        YDB_LOG_ENSURE(!IsError());

        if (PathWriteInfo.contains(PathId) ? PathWriteInfo.size() > 1 : PathWriteInfo.size() > 0) {
            // Secondary index exists
            const auto keyToRow = BuildKeyToRow();
            FlushIndexWrites(keyToRow);
        }

        FlushReturningWrites();
        FlushMainTableWrites();

        Writes.clear();
    }

    void CloseWrite() {
        YDB_LOG_ENSURE(!IsError());
        for (const auto& [_, info] : PathLookupInfo) {
            info.Lookup->FinishTask(Cookie);
        }
        for (const auto& [_, info] : PathLockInfo) {
            info.LockActor->FinishTask(Cookie);
        }
        for (auto& [pathId, actorInfo] : PathWriteInfo) {
            actorInfo.WriteActor->Close(Cookie);
            if (!actorInfo.DeleteKeysIndexes.empty() && (
                    actorInfo.PathType == EPathWriteType::SecondaryIndex ||
                    actorInfo.PathType == EPathWriteType::FulltextDocs)) {
                YDB_LOG_ENSURE(pathId != PathId);
                actorInfo.WriteActor->Close(DeleteCookie);
            }
        }
    }

    const ui64 Cookie;
    const ui64 DeleteCookie;
    const TPathId PathId;
    const NKikimrKqp::TKqpTableSinkSettings::EType OperationType;
    std::vector<NScheme::TTypeInfo> KeyColumnTypes;
    std::vector<ui32> DefaultMap;
    TDynBitMap SequenceDefaultColumns;
    std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> Alloc;

    EState State = EState::BLOCKED;

    TString Database;
    THashMap<TPathId, TPathWriteInfo> PathWriteInfo;
    THashMap<TPathId, TPathLookupInfo> PathLookupInfo;
    THashMap<TPathId, TPathLockInfo> PathLockInfo;
    // Writers still waiting for their first partitioning when the task started.
    THashSet<TKqpTableWriteActor*> UnresolvedWriters;
    // Each pending secondary-index lock or lookup removes its path when it completes.
    THashSet<TPathId> PendingIndexPaths;
    // Only these write paths need generation values when a batch starts.
    std::vector<TPathId> GenSequencePaths;
    // Unsent requests pair a write path with the sequence that supplies its generation.
    std::vector<std::pair<TPathId, TString>> GenSequenceRequests;
    // Includes unsent reservations and requests still waiting for a sequence value.
    size_t PendingGenValues = 0;
    std::optional<TReturningInfo> ReturningInfo;

    bool Closed = false;
    i64 Memory = 0;

    std::optional<TString> Error;

    std::vector<IDataBatchPtr> BufferedBatches;
    std::vector<IDataBatchPtr> ProcessBatches;

    struct TWrite {
        IDataBatchPtr Batch;
        std::vector<bool> ExistsMask;
    };
    std::vector<TWrite> Writes;
    std::vector<TConstArrayRef<TCell>> ProcessCells;
    THashMap<TConstArrayRef<TCell>, size_t, NKikimr::TCellVectorsHash, NKikimr::TCellVectorsEquals> KeyToFirstIndex;
};

class TKqpDirectWriteActor : public TActorBootstrapped<TKqpDirectWriteActor>, public NYql::NDq::IDqComputeActorAsyncOutput, public IKqpTableWriterCallbacks {
    using TBase = TActorBootstrapped<TKqpDirectWriteActor>;

public:
    TKqpDirectWriteActor(
        NKikimrKqp::TKqpTableSinkSettings&& settings,
        NYql::NDq::TDqAsyncIoFactory::TSinkArguments&& args,
        TIntrusivePtr<TKqpCounters> counters,
        TIntrusivePtr<NACLib::TUserContext> userCtx)
        : LogPrefix(TStringBuilder() << "TxId: " << args.TxId << ", task: " << args.TaskId << ". ")
        , Settings(std::move(settings))
        , MessageSettings(GetWriteActorSettings())
        , OutputIndex(args.OutputIndex)
        , Callbacks(args.Callback)
        , Counters(counters)
        , Alloc(args.Alloc)
        , EnableStreamingQueriesCounters(AppData()->FeatureFlags.GetEnableStreamingQueriesCounters())
        , TableId(
            Settings.GetTable().GetOwnerId(),
            Settings.GetTable().GetTableId(),
            Settings.GetTable().GetVersion())
        , DirectWriteActorSpan(TWilsonKqp::DirectWriteActor, NWilson::TTraceId(args.TraceId), "Write rows", NWilson::EFlags::AUTO_END)
        , UserCtx(userCtx)
    {
        EgressStats.Level = args.StatsLevel;

        if (EnableStreamingQueriesCounters) {
            SinkCounters = MakeIntrusive<NMonitoring::TDynamicCounters>();
            if (const auto it = args.TaskParams.find("query_path"); it != args.TaskParams.end() && !it->second.empty()) {
                QueryPath = it->second;
                SinkCounters = Counters->GetKqpCounters()
                    ->GetSubgroup("subsystem", "DqSinkTracker")
                    ->GetSubgroup("sink", "TableSink");
            }
            const auto queryCounters = QueryPath.empty() ? SinkCounters : SinkCounters->GetSubgroup("path", QueryPath);
            InFlyCheckpoints = queryCounters->GetCounter("InFlyCheckpoints");
            EgressDataRate = queryCounters->GetCounter("EgressDataRate", true);
        }

        TVector<NKikimrKqp::TKqpColumnMetadataProto> columnsMetadata(
            Settings.GetColumns().begin(),
            Settings.GetColumns().end());
        std::vector<ui32> writeIndex(
            Settings.GetWriteIndexes().begin(),
            Settings.GetWriteIndexes().end());

        YDB_LOG_ENSURE(Settings.GetInputRowFormat() == NKikimrKqp::INPUT_ROW_FORMAT_FLAT);
        TGuard guard(*Alloc);
        if (Settings.GetIsOlap()) {
            Batcher = CreateColumnDataBatcher(columnsMetadata, std::move(writeIndex), Alloc);
        } else {
            Batcher = CreateRowDataBatcher(columnsMetadata, std::move(writeIndex), Alloc);
        }
    }

    void Bootstrap() {
        LogPrefix = TStringBuilder() << "SelfId: " << this->SelfId() << ", " << LogPrefix;

        try {
            TVector<NScheme::TTypeInfo> keyColumnTypes;
            keyColumnTypes.reserve(Settings.GetKeyColumns().size());
            for (const auto& column : Settings.GetKeyColumns()) {
                auto typeInfoMod = NScheme::TypeInfoModFromProtoColumnType(column.GetTypeId(),
                    column.HasTypeInfo() ? &column.GetTypeInfo() : nullptr);
                keyColumnTypes.push_back(typeInfoMod.TypeInfo);
            }

            WriteTableActor = new TKqpTableWriteActor(
                this,
                Settings.GetDatabase(),
                TableId,
                Settings.GetTable().GetPath(),
                Settings.GetLockTxId(),
                Settings.GetLockNodeId(),
                Settings.GetInconsistentTx(),
                Settings.GetIsOlap(),
                std::move(keyColumnTypes),
                Alloc,
                (Settings.GetLockMode() == NKikimrDataEvents::ELockMode::OPTIMISTIC_SNAPSHOT_ISOLATION
                    ? GetOptionalMvccSnapshot(Settings)
                    : std::nullopt),
                Settings.GetLockMode(),
                Settings.GetCollectAffectedRows(),
                nullptr,
                /* dataShardMaxWritePayloadBytes */ 0,
                TActorId{},
                Counters,
                UserCtx);
            // Set initial QuerySpanId for direct write actor
            WriteTableActor->SetCurrentQuerySpanId(Settings.GetQuerySpanId());

            WriteTableActor->SetParentTraceId(DirectWriteActorSpan.GetTraceId());
            WriteTableActorId = RegisterWithSameMailbox(WriteTableActor);

            TVector<NKikimrKqp::TKqpColumnMetadataProto> keyColumnsMetadata(
                Settings.GetKeyColumns().begin(),
                Settings.GetKeyColumns().end());
            TVector<NKikimrKqp::TKqpColumnMetadataProto> columnsMetadata(Settings.GetColumns().size());
            YDB_LOG_ENSURE(Settings.GetColumns().size() == Settings.GetWriteIndexes().size());
            for (int index = 0; index < Settings.GetColumns().size(); ++index) {
                columnsMetadata[Settings.GetWriteIndexes()[index]] = Settings.GetColumns()[index];
            }
            YQL_ENSURE(Settings.GetPriority() == 0);
            WriteTableActor->Open(
                WriteToken,
                GetOperation(Settings.GetType()),
                std::move(keyColumnsMetadata),
                std::move(columnsMetadata),
                Settings.GetDefaultColumnsIds().size(),
                GetOptionalMvccSnapshot(Settings));
            WaitingForTableActor = true;
        } catch (const TMemoryLimitExceededException&) {
            RuntimeError(
                NYql::NDqProto::StatusIds::PRECONDITION_FAILED,
                NYql::TIssuesIds::KIKIMR_PRECONDITION_FAILED,
                TStringBuilder() << "Memory limit exception"
                    << ", current limit is " << Alloc->GetLimit() << " bytes.",
                {});
            return;
        } catch (...) {
            RuntimeError(
                NYql::NDqProto::StatusIds::INTERNAL_ERROR,
                NYql::TIssuesIds::KIKIMR_INTERNAL_ERROR,
                CurrentExceptionMessage(),
                {});
            return;
        }
    }

    static constexpr char ActorName[] = "KQP_DIRECT_WRITE_ACTOR";

private:
    virtual ~TKqpDirectWriteActor() {
        if (EnableStreamingQueriesCounters) {
            SinkCounters->RemoveSubgroup("path", QueryPath);
        }
    }

    void CommitState(const NYql::NDqProto::TCheckpoint& checkpoint) final {
        Callbacks->OnAsyncOutputStateCommitted(OutputIndex, checkpoint);
    }

    void LoadState(const NYql::NDq::TSinkState&, const NYql::NDqProto::TCheckpoint&) final {}

    ui64 GetOutputIndex() const final {
        return OutputIndex;
    }

    const NYql::NDq::TDqAsyncStats& GetEgressStats() const final {
        return EgressStats;
    }

    i64 GetFreeSpace() const final {
        return (WriteTableActor && WriteTableActor->IsReady())
            ? MessageSettings.InFlightMemoryLimitPerActorBytes - GetMemory()
            : std::numeric_limits<i64>::min(); // Can't use zero here because compute can use overcommit!
    }

    i64 GetMemory() const {
        return DataBufferMemory + ((WriteTableActor && WriteTableActor->IsReady())
            ? WriteTableActor->GetMemory()
            : 0);
    }

    TMaybe<google::protobuf::Any> ExtraData() override {
        if (!WriteTableActor) {
            return {};
        }
        NKikimrKqp::TEvKqpOutputActorResultInfo resultInfo;
        for (const auto& lock : WriteTableActor->GetLocks()) {
            resultInfo.AddLocks()->CopyFrom(lock);
        }
        resultInfo.SetHasRead(
            GetOperation(Settings.GetType()) == NKikimrDataEvents::TEvWrite::TOperation::OPERATION_INSERT ||
            GetOperation(Settings.GetType()) == NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPDATE);
        google::protobuf::Any result;
        result.PackFrom(resultInfo);
        return result;
    }

    void SendData(NMiniKQL::TUnboxedValueBatch&& data, i64 size, const TMaybe<NYql::NDqProto::TCheckpoint>& checkpoint, bool finished) final {
        YQL_ENSURE(!data.IsWide(), "Wide stream is not supported yet");
        YQL_ENSURE(!Closed || data.empty());
        Closed = finished;
        EgressStats.Resume();
        Y_UNUSED(size);

        try {
            if (!data.empty()) {
                Batcher->AddData(data);
                auto batch = Batcher->Build();
                DataBufferMemory += batch->GetMemory();
                DataBuffer.emplace(std::move(batch));
            }

            if (checkpoint) {
                DataBuffer.emplace(*checkpoint);
            }
        } catch (const TMemoryLimitExceededException&) {
            RuntimeError(
                NYql::NDqProto::StatusIds::PRECONDITION_FAILED,
                NYql::TIssuesIds::KIKIMR_PRECONDITION_FAILED,
                TStringBuilder() << "Memory limit exception"
                    << ", current limit is " << Alloc->GetLimit() << " bytes.",
                {});
            return;
        } catch (...) {
            RuntimeError(
                NYql::NDqProto::StatusIds::INTERNAL_ERROR,
                NYql::TIssuesIds::KIKIMR_INTERNAL_ERROR,
                CurrentExceptionMessage(),
                {});
            return;
        }

        Process();
    }

    bool Process() {
        try {
            YQL_ENSURE(WriteTableActor);
            if (CheckpointInProgress && WriteTableActor->IsEmpty()) {
                DoCheckpoint();
            }

            while (!DataBuffer.empty() && !CheckpointInProgress) {
                auto variant = std::move(DataBuffer.front());
                DataBuffer.pop();

                if (std::holds_alternative<IDataBatchPtr>(variant)) {
                    auto data = std::get<IDataBatchPtr>(std::move(variant));
                    DataBufferMemory -= data->GetMemory();
                    WriteTableActor->Write(WriteToken, std::move(data));
                } else if (std::holds_alternative<NYql::NDqProto::TCheckpoint>(variant)) {
                    CheckpointInProgress = std::get<NYql::NDqProto::TCheckpoint>(std::move(variant));
                    if (EnableStreamingQueriesCounters) {
                        InFlyCheckpoints->Inc();
                    }
                    WriteTableActor->FlushBuffers();
                    if (WriteTableActor->IsEmpty()) {
                        DoCheckpoint();
                    }
                }
            }

            if (Closed && DataBuffer.empty() && !WriteTableActor->IsClosed()) {
                WriteTableActor->Close(WriteToken);
                WriteTableActor->FlushBuffers();
                WriteTableActor->Close();
            }

            const bool outOfMemory = GetFreeSpace() <= 0;
            if (outOfMemory && !Settings.GetEnableStreamWrite()) {
                RuntimeError(
                    NYql::NDqProto::StatusIds::PRECONDITION_FAILED,
                    NYql::TIssuesIds::KIKIMR_PRECONDITION_FAILED,
                    TStringBuilder() << "Out of buffer memory. Used " << GetMemory()
                        << " bytes of " << MessageSettings.InFlightMemoryLimitPerActorBytes << " bytes.",
                    {});
                return false;
            }

            if (!WriteTableActor->IsClosed() && (outOfMemory || CheckpointInProgress)) {
                WriteTableActor->FlushBuffers();
            }

            // Flushing column batches can increase their accounted memory.
            // Decide whether to resume only after that memory change.
            if (GetFreeSpace() <= 0) {
                WaitingForTableActor = true;
            } else if (WaitingForTableActor) {
                ResumeExecution();
            }

            if (Closed || outOfMemory || CheckpointInProgress) {
                if (!WriteTableActor->FlushToShards(/*limitPayload=*/false)) {
                    return false;
                }
            }

            if (Closed && WriteTableActor->IsFinished()) {
                YDB_LOG_DEBUG("Write actor finished",
                    {"logPrefix", this->LogPrefix});
                EndQueryTraceSpan(DirectWriteActorSpan, Ydb::StatusIds::SUCCESS);
                Callbacks->OnAsyncOutputFinished(GetOutputIndex());
                return false;
            }
            return true;
        } catch (const TMemoryLimitExceededException&) {
            RuntimeError(
                NYql::NDqProto::StatusIds::PRECONDITION_FAILED,
                NYql::TIssuesIds::KIKIMR_PRECONDITION_FAILED,
                TStringBuilder() << "Memory limit exception"
                    << ", current limit is " << Alloc->GetLimit() << " bytes.",
                {});
            return false;
        } catch (...) {
            RuntimeError(
                NYql::NDqProto::StatusIds::INTERNAL_ERROR,
                NYql::TIssuesIds::KIKIMR_INTERNAL_ERROR,
                CurrentExceptionMessage(),
                {});
            return false;
        }
    }

    void RuntimeError(NYql::NDqProto::StatusIds::StatusCode statusCode, NYql::EYqlIssueCode id, const TString& message, const NYql::TIssues& subIssues) {
        DirectWriteActorSpan.EndError(message);

        NYql::TIssue issue(message);
        SetIssueCode(id, issue);
        for (const auto& i : subIssues) {
            issue.AddSubIssue(MakeIntrusive<NYql::TIssue>(i));
        }

        NYql::TIssues issues;
        issues.AddIssue(std::move(issue));

        Callbacks->OnAsyncOutputError(OutputIndex, std::move(issues), statusCode);
    }

    void RuntimeError(NYql::NDqProto::StatusIds::StatusCode statusCode, NYql::TIssues&& issues) {
        DirectWriteActorSpan.EndError(issues.ToOneLineString());

        Callbacks->OnAsyncOutputError(OutputIndex, std::move(issues), statusCode);
    }

    void PassAway() override {
        if (CheckpointInProgress) {
            if (EnableStreamingQueriesCounters) {
                InFlyCheckpoints->Dec();
            }
            CheckpointInProgress = std::nullopt;
        }
        if (WriteTableActor) {
            WriteTableActor->Terminate();
        }
        TActorBootstrapped<TKqpDirectWriteActor>::PassAway();
    }

    void ResumeExecution() {
        YDB_LOG_DEBUG("Resuming execution",
            {"logPrefix", this->LogPrefix});
        WaitingForTableActor = false;
        Callbacks->ResumeExecution();
    }

    bool OnReady(TKqpTableWriteActor&) override {
        return Process();
    }

    void OnPrepared(IKqpTransactionManager::TPrepareResult&&, ui64) override {
        YDB_LOG_ENSURE(false);
    }

    void OnCommitted(ui64, ui64, std::optional<TCommitTimestamp>) override {
        YDB_LOG_ENSURE(false);
    }

    void OnMessageAcknowledged(TKqpTableWriteActor&, ui64,
            const IShardedWriteController::TMessageAcknowledgedResult& result) override {
        if (EnableStreamingQueriesCounters) {
            EgressDataRate->Add(result.DataSize);
        }
        EgressStats.Bytes += result.DataSize;
        EgressStats.Chunks++;
        EgressStats.Splits++;
        EgressStats.Resume();
        Process();
    }

    void OnError(NYql::NDqProto::StatusIds::StatusCode statusCode, NYql::EYqlIssueCode id, const TString& message, const NYql::TIssues& subIssues) override {
        RuntimeError(statusCode, id, message, subIssues);
    }

    void OnError(NYql::NDqProto::StatusIds::StatusCode statusCode, NYql::TIssues&& issues) override {
        RuntimeError(statusCode, std::move(issues));
    }

    void FillExtraStats(NYql::NDqProto::TDqTaskStats* stats, bool last, const NYql::NDq::TDqMeteringStats*) override {
        if (last && WriteTableActor) {
            TWriteStatsAccumulator accumulator(*stats);
            WriteTableActor->FillStats(accumulator);
            accumulator.Finish();
        }
    }

    void DoCheckpoint() {
        YQL_ENSURE(CheckpointInProgress);
        Callbacks->OnAsyncOutputStateSaved({}, OutputIndex, *CheckpointInProgress);
        CheckpointInProgress = std::nullopt;
        if (EnableStreamingQueriesCounters) {
            InFlyCheckpoints->Dec();
        }
    }

    TString LogPrefix;
    const NKikimrKqp::TKqpTableSinkSettings Settings;
    TWriteActorSettings MessageSettings;
    const ui64 OutputIndex;
    NYql::NDq::TDqAsyncStats EgressStats;
    NYql::NDq::IDqComputeActorAsyncOutput::ICallbacks * Callbacks = nullptr;
    TIntrusivePtr<TKqpCounters> Counters;
    std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> Alloc;
    IDataBatcherPtr Batcher;

    const bool EnableStreamingQueriesCounters;
    NMonitoring::TDynamicCounterPtr SinkCounters;
    TString QueryPath;
    NMonitoring::TDynamicCounters::TCounterPtr InFlyCheckpoints;
    NMonitoring::TDynamicCounters::TCounterPtr EgressDataRate;
    const TTableId TableId;
    TKqpTableWriteActor* WriteTableActor = nullptr;
    TActorId WriteTableActorId;

    TKqpTableWriteActor::TWriteToken WriteToken = 0;
    std::queue<std::variant<IDataBatchPtr, NYql::NDqProto::TCheckpoint>> DataBuffer;
    std::optional<NYql::NDqProto::TCheckpoint> CheckpointInProgress;
    i64 DataBufferMemory = 0;

    bool Closed = false;
    bool WaitingForTableActor = false;

    NWilson::TSpan DirectWriteActorSpan;
    TIntrusivePtr<NACLib::TUserContext> UserCtx;
};


namespace {

struct TWriteToken {
    TPathId PathId;
    ui64 Cookie;

    bool IsEmpty() const {
        return !PathId;
    }
};

struct TTransactionSettings {
    ui64 TxId = 0;
    ui64 LockTxId = 0;
    ui64 LockNodeId = 0;
    bool InconsistentTx = false;
    std::optional<NKikimrDataEvents::TMvccSnapshot> MvccSnapshot;
    NKikimrDataEvents::ELockMode LockMode;
    bool DisablePessimisticLocks = false;
    bool CollectAffectedRows = false;
};

struct TWriteSettings {
    TString Database;
    TTableId TableId;
    TString TablePath; // for error messages
    NKikimrKqp::TKqpTableSinkSettings::EType OperationType;
    TVector<NKikimrKqp::TKqpColumnMetadataProto> KeyColumns;
    TVector<NKikimrKqp::TKqpColumnMetadataProto> Columns;
    TVector<NKikimrKqp::TKqpColumnMetadataProto> ImplColumns;
    bool NeedLookup = false;
    TVector<NKikimrKqp::TKqpColumnMetadataProto> LookupColumns;
    TVector<NKikimrKqp::TKqpColumnMetadataProto> ReturningColumns;
    TTransactionSettings TransactionSettings;
    i64 Priority = 0;
    bool IsOlap = false;
    THashSet<TStringBuf> DefaultColumns;
    bool SkipMissingRows = false;
    enum class EInputRowFormat { Flat, StructOfRows };
    EInputRowFormat InputRowFormat = EInputRowFormat::Flat;
    bool IsIndexImplTable = false;

    struct TIndex {
        TTableId TableId;
        TString TablePath;
        TVector<NKikimrKqp::TKqpColumnMetadataProto> KeyColumns;
        ui32 KeyPrefixSize = 0;
        TVector<NKikimrKqp::TKqpColumnMetadataProto> Columns;
        TVector<NKikimrKqp::TKqpColumnMetadataProto> ImplColumns;
        bool IsUniq = false;
        NKikimrKqp::TKqpTableSinkSettings::EType OperationType;
        bool NeedDeleteOldRows = false;
        NKqpProto::EKqpFullTextIndexType IndexType;
        Ydb::Table::FulltextIndexSettings FulltextSettings;
        TTableId DocsTableId;
        TString DocsTablePath;
        TVector<NKikimrKqp::TKqpColumnMetadataProto> DocsColumns;
        TTableId DictTableId;
        TString DictTablePath;
        TVector<NKikimrKqp::TKqpColumnMetadataProto> DictColumns;
        TTableId StatsTableId;
        TString StatsTablePath;
        TVector<NKikimrKqp::TKqpColumnMetadataProto> StatsColumns;
        ui32 DataColumnCount = 0;
    };

    std::vector<TIndex> Indexes;

    bool EnableStreamWrite = false;
    ui64 QuerySpanId = 0;
};

struct TEvBufferWrite : public TEventLocal<TEvBufferWrite, TKqpEvents::EvBufferWrite> {
    bool Close = false;
    std::optional<TWriteToken> Token;
    std::optional<TWriteSettings> Settings;
    IDataBatchPtr Data;

    TInstant SendTime;
};

struct TEvBufferWriteResult : public TEventLocal<TEvBufferWriteResult, TKqpEvents::EvBufferWriteResult> {
    TWriteToken Token;
    // Acknowledge one input frame and allow the producer to continue writing.
    bool Ack = false;
    // The local mailbox is FIFO: all rows and the closing ACK arrive before or with IsFinal.
    // If both were sent before the task finished, the final message is empty.
    // Without RETURNING, the closing ACK carries IsFinal itself.
    bool IsFinal = false;
    std::vector<IDataBatchPtr> Data;
};

}


class TKqpBufferWriteActor : public TActorBootstrapped<TKqpBufferWriteActor>, public IKqpTableWriterCallbacks, public IKqpBufferTableLookupCallbacks {
    using TBase = TActorBootstrapped<TKqpBufferWriteActor>;
    using TTopicTabletTxs = NTopic::TTopicOperationTransactions;

    struct TEvPrivate {
        enum EEv {
            EvReattachToShard = EventSpaceBegin(TKikimrEvents::ES_PRIVATE),
        };

        struct TEvReattachToShard : public TEventLocal<TEvReattachToShard, EvReattachToShard> {
            const ui64 TabletId;

            explicit TEvReattachToShard(ui64 tabletId)
                : TabletId(tabletId) {}
        };
    };

public:
    TKqpBufferWriteActor(
        TKqpBufferWriterSettings&& settings)
        : SessionActorId(settings.SessionActorId)
        , MessageSettings(GetWriteActorSettings())
        , TxManager(settings.TxManager)
        , Alloc(settings.Alloc)
        , TypeEnv(std::make_shared<NKikimr::NMiniKQL::TTypeEnvironment>(*Alloc))
        , MemInfo("TKqpBufferWriteActor")
        , HolderFactory(std::make_shared<NKikimr::NMiniKQL::THolderFactory>(
            Alloc->Ref(), MemInfo, AppData()->FunctionRegistry))
        , Counters(settings.Counters)
        , TxProxyMon(settings.TxProxyMon)
        , UserCtx(settings.UserCtx)
        , QuerySpanId(settings.QuerySpanId)
    {
        Counters->BufferActorsCount->Inc();
        UpdateTracingState({"Write", "Write", "TKqpBufferWriteActor"}, std::move(settings.TraceId));
    }

    void Bootstrap() {
        LogPrefix = TStringBuilder() << "SelfId: " << this->SelfId() << ", SessionActorId: " << SessionActorId << ", " << LogPrefix;
        Become(&TThis::StateWrite);
    }

    static constexpr char ActorName[] = "KQP_BUFFER_WRITE_ACTOR";

    STFUNC(StateWrite) {
        try {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvKqpBuffer::TEvTerminate, Handle);
                hFunc(TEvKqpBuffer::TEvFlush, Handle);
                hFunc(TEvKqpBuffer::TEvCommit, Handle);
                hFunc(TEvKqpBuffer::TEvRollback, Handle);
                hFunc(TEvBufferWrite, Handle);
                hFunc(NSequenceProxy::TEvSequenceProxy::TEvNextValResult, HandleGenSequence);
            default:
                YDB_LOG_ENSURE(false,
                    {"unknownMessage", ev->GetTypeRewrite()});
            }
        } catch (const TMemoryLimitExceededException&) {
            ReplyMemoryLimitError();
        } catch (...) {
            ReplyCurrentExceptionError();
        }
    }

    STFUNC(StateWaitTasks) {
        try {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvKqpBuffer::TEvTerminate, Handle);
                hFunc(TEvKqpBuffer::TEvRollback, Handle);
                hFunc(NSequenceProxy::TEvSequenceProxy::TEvNextValResult, HandleGenSequence);
            default:
                YDB_LOG_ENSURE(false,
                    {"unknownMessage", ev->GetTypeRewrite()});
            }
        } catch (const TMemoryLimitExceededException&) {
            ReplyMemoryLimitError();
        } catch (...) {
            ReplyCurrentExceptionError();
        }
    }

    // TEMPORARY ONLY FOR READ COMMITTED!
    // The pre-prepare resolve round (Read Committed): the distributed commit decision
    // is already made, but the write actors are re-resolving partitionings (and
    // possibly re-routing/reroute-draining) before StartPrepare. The round completes
    // via OnResolveCompleted() callbacks; errors terminate the transaction through
    // OnError as usual. Note: unlike StateWaitTasks there is no task-finish branch,
    // so Process() must not re-enter OnAllTasksFinished during the round.
    STFUNC(StateResolveRound) {
        try {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvKqpBuffer::TEvTerminate, Handle);
                hFunc(TEvKqpBuffer::TEvRollback, Handle);
                hFunc(TEvTxUserProxy::TEvAllocateTxIdResult, Handle);
                case TEvents::TSystem::Wakeup:
                    // Retry IMMEDIATE after backoff without allocating a new TxId.
                    StartResolveRound();
                    break;
                // Responses to the previous attempt may arrive throughout re-resolution.
                IgnoreFunc(TEvTxProxy::TEvProposeTransactionStatus);
                IgnoreFunc(NEvents::TDataEvents::TEvWriteResult);
                IgnoreFunc(TEvDataShard::TEvOverloadReady);
                IgnoreFunc(TEvPipeCache::TEvDeliveryProblem);
                IgnoreFunc(TEvDataShard::TEvProposeTransactionRestart);
                IgnoreFunc(TEvDataShard::TEvProposeTransactionAttachResult);
                IgnoreFunc(TEvPrivate::TEvReattachToShard);
            default:
                YDB_LOG_ENSURE(false,
                    {"unknownMessage", ev->GetTypeRewrite()});
            }
        } catch (const TMemoryLimitExceededException&) {
            ReplyMemoryLimitError();
        } catch (...) {
            ReplyCurrentExceptionError();
        }
    }

    STFUNC(StateFlush) {
        try {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvKqpBuffer::TEvTerminate, Handle);
                hFunc(TEvKqpBuffer::TEvRollback, Handle);
                hFunc(NSequenceProxy::TEvSequenceProxy::TEvNextValResult, HandleGenSequence);
            default:
                YDB_LOG_ENSURE(false,
                    {"unknownMessage", ev->GetTypeRewrite()});
            }
        } catch (const TMemoryLimitExceededException&) {
            ReplyMemoryLimitError();
        } catch (...) {
            ReplyCurrentExceptionError();
        }
    }

    STFUNC(StatePrepare) {
        try {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvKqpBuffer::TEvTerminate, Handle);
                hFunc(TEvKqpBuffer::TEvRollback, Handle);
                hFunc(TEvPersQueue::TEvProposeTransactionResult, HandlePrepare);
                hFunc(NKikimr::NEvents::TDataEvents::TEvWriteResult, HandlePrepare);
                hFunc(TEvPipeCache::TEvDeliveryProblem, HandlePrepare);
                hFunc(TEvDataShard::TEvOverloadReady, Handle);
                hFunc(TEvColumnShard::TEvOverloadReady, HandlePrepare);

                // A coordinator reply before proposal can only belong to an earlier attempt.
                IgnoreFunc(TEvTxProxy::TEvProposeTransactionStatus);
                hFunc(TEvDataShard::TEvProposeTransactionAttachResult, HandlePrepare);
                hFunc(TEvPrivate::TEvReattachToShard, Handle);
                hFunc(TEvDataShard::TEvProposeTransactionRestart, Handle);
            default:
                YDB_LOG_ENSURE(false,
                    {"unknownMessage", ev->GetTypeRewrite()});
            }
        } catch (const TMemoryLimitExceededException&) {
            ReplyMemoryLimitError();
        } catch (...) {
            ReplyCurrentExceptionError();
        }
    }

    STFUNC(StateCommit) {
        try {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvKqpBuffer::TEvTerminate, Handle);
                hFunc(TEvKqpBuffer::TEvRollback, Handle);
                hFunc(TEvTxProxy::TEvProposeTransactionStatus, Handle);
                hFunc(TEvPersQueue::TEvProposeTransactionResult, HandleCommit);
                hFunc(NKikimr::NEvents::TDataEvents::TEvWriteResult, HandleCommit);
                hFunc(TEvPipeCache::TEvDeliveryProblem, HandleCommit);
                hFunc(TEvDataShard::TEvOverloadReady, Handle);

                hFunc(TEvDataShard::TEvProposeTransactionAttachResult, HandleCommit);
                hFunc(TEvPrivate::TEvReattachToShard, Handle);
                hFunc(TEvDataShard::TEvProposeTransactionRestart, Handle);
            default:
                YDB_LOG_ENSURE(false,
                    {"unknownMessage", ev->GetTypeRewrite()});
            }
        } catch (const TMemoryLimitExceededException&) {
            ReplyMemoryLimitError();
        } catch (...) {
            ReplyCurrentExceptionError();
        }
    }

    STFUNC(StateRollback) {
        try {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvKqpBuffer::TEvTerminate, Handle);
                hFunc(TEvKqpBuffer::TEvRollback, HandleRollback);
                hFunc(NKikimr::NEvents::TDataEvents::TEvWriteResult, HandleRollback);
                hFunc(TEvPipeCache::TEvDeliveryProblem, HandleRollback);

            default:
                YDB_LOG_WARN("StateRollback: received unknown message.",
                    {"logPrefix", this->LogPrefix},
                    {"eventType", ev->GetTypeRewrite()});
            }
        } catch (const TMemoryLimitExceededException&) {
            ReplyMemoryLimitError();
        } catch (...) {
            ReplyCurrentExceptionError();
        }
    }

    STFUNC(StateError) {
        try {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvKqpBuffer::TEvTerminate, Handle);
                hFunc(TEvKqpBuffer::TEvRollback, Handle);

            default:
                YDB_LOG_WARN("StateError: received unknown message.",
                    {"logPrefix", this->LogPrefix},
                    {"eventType", ev->GetTypeRewrite()});
            }
        } catch (...) {
            ReplyCurrentExceptionError();
        }
    }

    void ReplyMemoryLimitError() {
        ReplyError(
            NYql::NDqProto::StatusIds::PRECONDITION_FAILED,
            NYql::TIssuesIds::KIKIMR_PRECONDITION_FAILED,
            TStringBuilder() << "Memory limit exception"
                << ", current limit is " << Alloc->GetLimit() << " bytes.",
            {});
    }

    void ReplyCurrentExceptionError() {
        ReplyError(
            NYql::NDqProto::StatusIds::INTERNAL_ERROR,
            NYql::TIssuesIds::KIKIMR_INTERNAL_ERROR,
            CurrentExceptionMessage(),
            {});
    }

    struct TWriteInfo {
        struct TActorInfo {
            TKqpTableWriteActor* WriteActor = nullptr;
            TActorId Id;
        };

        THashMap<TPathId, TActorInfo> Actors;
    };

    struct TLookupInfo {
        struct TActorInfo {
            IKqpBufferTableLookup* LookupActor = nullptr;
            TActorId Id;
        };

        THashMap<TPathId, TActorInfo> Actors;
    };

    struct TLockInfo {
        struct TActorInfo {
            IKqpBufferTableLock* LockActor = nullptr;
            TActorId Id;
        };

        THashMap<TPathId, TActorInfo> Actors;
    };

    static std::vector<NScheme::TTypeInfo> BuildColumnTypes(
            const TConstArrayRef<NKikimrKqp::TKqpColumnMetadataProto> columns) {
        std::vector<NScheme::TTypeInfo> result(columns.size());
        for (ui32 index = 0; index < columns.size(); ++index) {
            const auto& column = columns[index];
            result[index] = NScheme::TypeInfoFromProto(
                column.GetTypeId(), column.GetTypeInfo());
        }
        return result;
    }

    static TVector<NScheme::TTypeInfo> BuildKeyColumnTypes(
            const TConstArrayRef<NKikimrKqp::TKqpColumnMetadataProto> keyColumns) {
        TVector<NScheme::TTypeInfo> keyColumnTypes;
        keyColumnTypes.reserve(keyColumns.size());
        for (const auto& column : keyColumns) {
            auto typeInfoMod = NScheme::TypeInfoModFromProtoColumnType(column.GetTypeId(),
                column.HasTypeInfo() ? &column.GetTypeInfo() : nullptr);
            keyColumnTypes.push_back(typeInfoMod.TypeInfo);
        }
        return keyColumnTypes;
    }

    TKqpTableWriteActor* EnsureWriteActor(const TWriteSettings& settings, TWriteInfo& writeInfo,
            const TTableId& tableId, const TString& tablePath,
            const TConstArrayRef<NKikimrKqp::TKqpColumnMetadataProto> keyColumns) {
        // A stream write creates index writers from the same sink settings as the user table.
        const bool collectAffectedRows = settings.TransactionSettings.CollectAffectedRows
            && tableId.PathId == settings.TableId.PathId && !settings.IsIndexImplTable;
        auto& actors = writeInfo.Actors;
        if (actors.contains(tableId.PathId)) {
            auto* actor = actors.at(tableId.PathId).WriteActor;
            if (!CheckSchemaVersion(actor, tableId, tablePath)) {
                return nullptr;
            }
            actor->SetCollectAffectedRows(collectAffectedRows);
            actor->SetParentTraceId(BufferWriteActorStateSpan.GetTraceId());
            actor->SetCurrentQuerySpanId(settings.QuerySpanId);
            WritersSinceLastFlush.insert(actor);
            return actor;
        }

        auto keyColumnTypes = BuildKeyColumnTypes(keyColumns);
        const ui64 payloadLimit = MessageSettings.EnableDataShardWritePayloadLimit
            ? MessageSettings.DataShardMaxWritePayloadBytes : 0;
        TKqpTableWriteActor* ptr = new TKqpTableWriteActor(
            this,
            settings.Database,
            tableId,
            tablePath,
            LockTxId,
            LockNodeId,
            InconsistentTx,
            settings.IsOlap,
            std::move(keyColumnTypes),
            Alloc,
            (settings.TransactionSettings.LockMode == NKikimrDataEvents::ELockMode::OPTIMISTIC_SNAPSHOT_ISOLATION
                ? settings.TransactionSettings.MvccSnapshot
                : std::nullopt),
            settings.TransactionSettings.LockMode,
            collectAffectedRows,
            TxManager,
            payloadLimit,
            SessionActorId,
            Counters,
            UserCtx);
        ptr->SetCurrentQuerySpanId(settings.QuerySpanId);
        WritersSinceLastFlush.insert(ptr);
        ptr->SetParentTraceId(BufferWriteActorStateSpan.GetTraceId());
        TActorId id = RegisterWithSameMailbox(ptr);
        YDB_LOG_DEBUG("Created new TableWriteActor.",
            {"logPrefix", this->LogPrefix},
            {"tablePath", tablePath},
            {"tableId", tableId},
            {"lockId", LockTxId},
            {"actorId", id});

        actors.emplace(tableId.PathId, TWriteInfo::TActorInfo{
            .WriteActor = ptr,
            .Id = id,
        });
        return ptr;
    }

    IKqpBufferTableLookup* EnsureLookupActor(const TWriteSettings& settings, TLookupInfo& lookupInfo,
            const TTableId& tableId, const TString& tablePath) {
        auto& actors = lookupInfo.Actors;
        if (actors.contains(tableId.PathId)) {
            auto* actor = actors.at(tableId.PathId).LookupActor;
            if (!CheckSchemaVersion(actor, tableId, tablePath)) {
                return nullptr;
            }
            return actor;
        }

        auto [ptr, actor] = CreateKqpBufferTableLookup(TKqpBufferTableLookupSettings{
            .Callbacks = this,

            .TableId = tableId,
            .TablePath = tablePath,

            .LockTxId = LockTxId,
            .LockNodeId = LockNodeId,
            .LockMode = settings.TransactionSettings.LockMode,
            .QuerySpanId = QuerySpanId,

            .TxManager = TxManager,
            .Alloc = Alloc,
            .TypeEnv = *TypeEnv,
            .HolderFactory = *HolderFactory,
            .SessionActorId = SessionActorId,
            .Counters = Counters,

            .Database = settings.Database,
        });

        TActorId id = RegisterWithSameMailbox(actor);
        YDB_LOG_DEBUG("Created new KqpBufferTableLookup actor.",
            {"logPrefix", this->LogPrefix},
            {"tablePath", tablePath},
            {"tableId", tableId},
            {"lockId", LockTxId},
            {"actorId", id});

        YDB_LOG_ENSURE(actors.emplace(tableId.PathId, TLookupInfo::TActorInfo{
            .LookupActor = ptr,
            .Id = id,
        }).second);
        return ptr;
    }

    IKqpBufferTableLock* EnsureLockActor(const TWriteSettings& settings, TLockInfo& lockInfo,
            const TTableId& tableId, const TString& tablePath) {
        auto& actors = lockInfo.Actors;
        if (actors.contains(tableId.PathId)) {
            auto* actor = actors.at(tableId.PathId).LockActor;
            if (!CheckSchemaVersion(actor, tableId, tablePath)) {
                return nullptr;
            }
            return actor;
        }

        auto [ptr, actor] = CreateKqpBufferTableLock(TKqpBufferLockSettings{
            .Callbacks = this,

            .TableId = tableId,
            .TablePath = tablePath,
            .Database = settings.Database,

            .LockTxId = LockTxId,
            .LockNodeId = LockNodeId,
            .LockMode = NKikimrDataEvents::ELockMode::PESSIMISTIC_EXCLUSIVE, // Writes always need EXCLUSIVE lock
            .QuerySpanId = QuerySpanId,

            .CollectShardMetas = ShouldAttachWriteSeqNum(
                settings.TransactionSettings.InconsistentTx, settings.IsOlap),

            .TxManager = TxManager,
            .Alloc = Alloc,
            .TypeEnv = *TypeEnv,
            .HolderFactory = *HolderFactory,
            .SessionActorId = SessionActorId,
            .Counters = Counters,

        });

        TActorId id = RegisterWithSameMailbox(actor);
        YDB_LOG_DEBUG("Created new KqpBufferTableLock actor.",
            {"logPrefix", this->LogPrefix},
            {"tablePath", tablePath},
            {"tableId", tableId},
            {"lockId", LockTxId},
            {"actorId", id});

        YDB_LOG_ENSURE(actors.emplace(tableId.PathId, TLockInfo::TActorInfo{
            .LockActor = ptr,
            .Id = id,
        }).second);
        return ptr;
    }

    bool CheckSchemaVersion(auto* actor, const TTableId& tableId, const TString& tablePath) {
        if (actor->GetTableId().SchemaVersion != tableId.SchemaVersion) {
            YDB_LOG_ERROR("Table schema version mismatch detected.",
                {"logPrefix", this->LogPrefix},
                {"tablePath", tablePath});
            ReplyError(
                NYql::NDqProto::StatusIds::SCHEME_ERROR,
                NYql::TIssuesIds::KIKIMR_SCHEME_MISMATCH,
                TStringBuilder() << "Scheme changed. Table: `"
                    << tablePath << "`.",
                {});
            return false;
        }
        YDB_LOG_ENSURE(actor->GetTableId() == tableId);
        return true;
    }

    bool BuildIndexWriteTasks(const TWriteSettings& settings, const TWriteColumnMapping& columns, const TWriteToken& token,
            TWriteInfo& writeInfo,
            std::vector<TKqpWriteTask::TPathWriteInfo>& writes,
            std::vector<TKqpWriteTask::TPathLookupInfo>& lookups,
            std::vector<TKqpWriteTask::TPathLockInfo>& locks) {
        const auto writeCookie = token.Cookie;
        const auto deleteCookie = token.Cookie + 1;

        for (const auto& indexSettings : settings.Indexes) {
            YDB_LOG_ENSURE(!settings.IsOlap);

            const bool isCompact = (indexSettings.IndexType == NKqpProto::EKqpFullTextIndexType::EKqpFullTextCompact ||
                indexSettings.IndexType == NKqpProto::EKqpFullTextIndexType::EKqpFullTextCompactRelevance ||
                indexSettings.IndexType == NKqpProto::EKqpFullTextIndexType::EKqpFullTextJsonCompact);
            const bool isRelevance = (indexSettings.IndexType == NKqpProto::EKqpFullTextIndexType::EKqpFullTextCompactRelevance);

            // Ensure write actor exists for this index table
            if (!EnsureWriteActor(settings, writeInfo, indexSettings.TableId, indexSettings.TablePath, indexSettings.KeyColumns)) {
                return false;
            }

            // Fulltext relevance: ensure docs/dict/stats tables
            if (indexSettings.IndexType == NKqpProto::EKqpFullTextIndexType::EKqpFullTextCompactRelevance) {
                if (!EnsureWriteActor(settings, writeInfo, indexSettings.DocsTableId,
                        indexSettings.DocsTablePath, {indexSettings.DocsColumns.at(0)})) {
                    return false;
                }
                if (indexSettings.DictTableId.PathId != TPathId()) {
                    if (!EnsureWriteActor(settings, writeInfo, indexSettings.DictTableId,
                            indexSettings.DictTablePath, {indexSettings.DictColumns.at(0)})) {
                        return false;
                    }
                }
                if (!EnsureWriteActor(settings, writeInfo, indexSettings.StatsTableId,
                        indexSettings.StatsTablePath, {indexSettings.StatsColumns.at(0)})) {
                    return false;
                }
            }

            // Ensure lookup actor for unique indexes
            if (indexSettings.IsUniq) {
                auto& lookupInfo = LookupInfos[indexSettings.TableId.PathId];
                if (!lookupInfo.Actors.contains(indexSettings.TableId.PathId)) {
                    if (!EnsureLookupActor(settings, lookupInfo, indexSettings.TableId, indexSettings.TablePath)) {
                        return false;
                    }
                } else {
                    if (!CheckSchemaVersion(
                            lookupInfo.Actors.at(indexSettings.TableId.PathId).LookupActor,
                            indexSettings.TableId,
                            indexSettings.TablePath)) {
                        return false;
                    }
                }
            }

            // Ensure lock actor for unique indexes with pessimistic_none
            if (indexSettings.IsUniq &&
                    (settings.TransactionSettings.LockMode == NKikimrDataEvents::ELockMode::PESSIMISTIC_NONE)
                    && !settings.TransactionSettings.DisablePessimisticLocks) {
                auto& lockInfo = LockInfos[indexSettings.TableId.PathId];
                if (!lockInfo.Actors.contains(indexSettings.TableId.PathId)) {
                    if (!EnsureLockActor(settings, lockInfo, indexSettings.TableId, indexSettings.TablePath)) {
                        return false;
                    }
                } else {
                    if (!CheckSchemaVersion(
                            lockInfo.Actors.at(indexSettings.TableId.PathId).LockActor,
                            indexSettings.TableId,
                            indexSettings.TablePath)) {
                        return false;
                    }
                }
            }

            // Open write sessions for compact index types
            if (isCompact) {
                // Columns are totally different
                writeInfo.Actors.at(indexSettings.TableId.PathId).WriteActor->Open(
                    writeCookie,
                    NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
                    indexSettings.KeyColumns,
                    indexSettings.ImplColumns,
                    0,
                    settings.TransactionSettings.MvccSnapshot);
                if (isRelevance) {
                    // Fulltext index with relevance requires writing to 3 additional tables
                    auto docsActor = writeInfo.Actors.at(indexSettings.DocsTableId.PathId).WriteActor;
                    writes.emplace_back(TKqpWriteTask::TPathWriteInfo{
                        // DeleteKeysIndexes is used to pass NeedDeleteOldRows. FIXME: Pass it explicitly.
                        .DeleteKeysIndexes = (indexSettings.NeedDeleteOldRows ? std::vector<ui32>{1} : std::vector<ui32>()),
                        .WriteActor = docsActor,
                        .PathType = TKqpWriteTask::EPathWriteType::FulltextDocs,
                    });
                    docsActor->Open(
                        writeCookie,
                        GetOperation(indexSettings.OperationType),
                        {indexSettings.DocsColumns.at(0)},
                        (settings.OperationType == NKikimrKqp::TKqpTableSinkSettings::MODE_DELETE
                            ? TVector<NKikimrKqp::TKqpColumnMetadataProto>{indexSettings.DocsColumns.at(0)}
                            : indexSettings.DocsColumns),
                        0,
                        settings.TransactionSettings.MvccSnapshot);
                    if (indexSettings.NeedDeleteOldRows) {
                        docsActor->Open(
                            deleteCookie,
                            NKikimrDataEvents::TEvWrite::TOperation::OPERATION_DELETE,
                            {indexSettings.DocsColumns.at(0)},
                            {indexSettings.DocsColumns.at(0)},
                            0,
                            settings.TransactionSettings.MvccSnapshot);
                    }

                    if (indexSettings.DictTableId.PathId != TPathId()) {
                        writes.emplace_back(TKqpWriteTask::TPathWriteInfo{
                            .WriteActor = writeInfo.Actors.at(indexSettings.DictTableId.PathId).WriteActor,
                            .PathType = TKqpWriteTask::EPathWriteType::FulltextDict,
                        });
                        writeInfo.Actors.at(indexSettings.DictTableId.PathId).WriteActor->Open(
                            writeCookie,
                            NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT_INCREMENT,
                            {indexSettings.DictColumns.at(0)},
                            indexSettings.DictColumns,
                            0,
                            settings.TransactionSettings.MvccSnapshot);
                    }

                    writes.emplace_back(TKqpWriteTask::TPathWriteInfo{
                        .WriteActor = writeInfo.Actors.at(indexSettings.StatsTableId.PathId).WriteActor,
                        .PathType = TKqpWriteTask::EPathWriteType::FulltextStats,
                    });
                    writeInfo.Actors.at(indexSettings.StatsTableId.PathId).WriteActor->Open(
                        writeCookie,
                        NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT_INCREMENT,
                        // key is zero id or prefix, 2 data columns
                        TVector<NKikimrKqp::TKqpColumnMetadataProto>(indexSettings.StatsColumns.begin(),
                            indexSettings.StatsColumns.end() - 2),
                        indexSettings.StatsColumns,
                        0,
                        settings.TransactionSettings.MvccSnapshot);
                }
            } else {
                writeInfo.Actors.at(indexSettings.TableId.PathId).WriteActor->Open(
                    writeCookie,
                    GetOperation(indexSettings.OperationType),
                    indexSettings.KeyColumns,
                    indexSettings.Columns,
                    columns.CountLocalDefaults(settings.DefaultColumns, indexSettings.Columns),
                    settings.TransactionSettings.MvccSnapshot);
            }

            if (indexSettings.NeedDeleteOldRows && !isCompact) {
                writeInfo.Actors.at(indexSettings.TableId.PathId).WriteActor->Open(
                    deleteCookie,
                    NKikimrDataEvents::TEvWrite::TOperation::OPERATION_DELETE,
                    indexSettings.KeyColumns,
                    indexSettings.KeyColumns,
                    0, // DELETE doesn't need DEFAULT values
                    settings.TransactionSettings.MvccSnapshot);
            }

            writes.emplace_back(TKqpWriteTask::TPathWriteInfo{
                .DeleteKeysIndexes = indexSettings.NeedDeleteOldRows
                            ? columns.GetIndexes(
                                isCompact ? indexSettings.Columns : indexSettings.KeyColumns,
                                /*preferLookup=*/true)
                            : std::vector<ui32>{},
                .NewColumnsIndexes = columns.GetIndexes(
                            indexSettings.Columns,
                            /*preferLookup=*/false),
                .OldColumnsIndexes = columns.GetIndexes(
                            indexSettings.Columns,
                            /*preferLookup=*/true),
                .WriteActor = writeInfo.Actors.at(indexSettings.TableId.PathId).WriteActor,
                .ColumnTypes = BuildColumnTypes(indexSettings.Columns),
                .DataColumnCount = indexSettings.DataColumnCount,
                .NeedWriteProjection = true,
                .PathType = TKqpWriteTask::EPathWriteType::SecondaryIndex,
                .FulltextSettings = indexSettings.FulltextSettings,
            });
            if (isRelevance) {
                writes.back().PathType = TKqpWriteTask::EPathWriteType::FulltextCompactRelevance;
                writes.back().FulltextDocsTableId = indexSettings.DocsTableId.PathId;
                writes.back().FulltextDictTableId = indexSettings.DictTableId.PathId;
                writes.back().FulltextStatsTableId = indexSettings.StatsTableId.PathId;
                writes.back().GenSequencePath = indexSettings.TablePath + "/" + NTableIndex::NFulltext::GenSequence;
            } else if (indexSettings.IndexType == NKqpProto::EKqpFullTextIndexType::EKqpFullTextCompact) {
                writes.back().PathType = TKqpWriteTask::EPathWriteType::FulltextCompact;
                writes.back().GenSequencePath = indexSettings.TablePath + "/" + NTableIndex::NFulltext::GenSequence;
            } else if (indexSettings.IndexType == NKqpProto::EKqpFullTextIndexType::EKqpFullTextJsonCompact) {
                writes.back().PathType = TKqpWriteTask::EPathWriteType::JsonCompact;
                writes.back().GenSequencePath = indexSettings.TablePath + "/" + NTableIndex::NFulltext::GenSequence;
            }

            if (indexSettings.IsUniq) {
                if (settings.TransactionSettings.LockMode == NKikimrDataEvents::ELockMode::PESSIMISTIC_NONE
                        && !settings.TransactionSettings.DisablePessimisticLocks) {
                    // Lock Unique Index
                    auto& indexLockInfo = LockInfos.at(indexSettings.TableId.PathId);
                    auto& lockActor = indexLockInfo.Actors.at(indexSettings.TableId.PathId).LockActor;

                    locks.emplace_back(TKqpWriteTask::TPathLockInfo{
                        .LockActor = lockActor,
                    });

                    YDB_LOG_ENSURE(settings.TransactionSettings.MvccSnapshot);
                    lockActor->SetLockSettings(
                        token.Cookie,
                        indexSettings.KeyColumns,
                        /* skipAbsent */ false,
                        *settings.TransactionSettings.MvccSnapshot, BufferWriteActorStateSpan.GetTraceId());
                }

                {
                    // Lookup Unique Index
                    auto& lookupInfo = LookupInfos.at(indexSettings.TableId.PathId);
                    auto lookupActor = lookupInfo.Actors.at(indexSettings.TableId.PathId).LookupActor;
                    lookups.emplace_back(TKqpWriteTask::TPathLookupInfo{
                        .KeyIndexes = columns.GetIndexes( // inserted secondary keys
                            TConstArrayRef{
                                indexSettings.KeyColumns.data(),
                                indexSettings.KeyPrefixSize},
                            /*preferLookup=*/false),
                        .FullKeyIndexes = columns.GetIndexes( // full secondary table keys
                            indexSettings.KeyColumns,
                            /*preferLookup=*/false),
                        .PrimaryInFullKeyIndexes = [&](){ // primary key in full secondary table keys
                            THashMap<TStringBuf, ui32> ColumnNameToIndex;
                            for (ui32 index = 0; index < indexSettings.KeyColumns.size(); ++index) {
                                ColumnNameToIndex[indexSettings.KeyColumns[index].GetName()] = index;
                            }
                            std::vector<ui32> result(settings.KeyColumns.size());
                            for (ui32 index = 0; index < settings.KeyColumns.size(); ++index) {
                                result[index] = ColumnNameToIndex[settings.KeyColumns[index].GetName()];
                            }
                            return result;
                        }(),
                        .OldKeyIndexes = columns.GetIndexes( // old secondary keys
                                TConstArrayRef{
                                    indexSettings.KeyColumns.data(),
                                    indexSettings.KeyPrefixSize},
                                /*preferLookup=*/true),
                        .Lookup = lookupActor,
                        .SkipMissingRows = false,
                    });

                    lookupActor->SetLookupSettings(
                        token.Cookie,
                        indexSettings.KeyPrefixSize,
                        indexSettings.KeyColumns,
                        {},
                        settings.TransactionSettings.LockMode == NKikimrDataEvents::ELockMode::PESSIMISTIC_NONE
                            ? std::nullopt // Locked (pessimistic) rows must be read using last version, not snapshot.
                            : settings.TransactionSettings.MvccSnapshot, BufferWriteActorStateSpan.GetTraceId());
                }
            }
        }
        return true;
    }

    bool BuildMainTableWriteTask(const TWriteSettings& settings, const TWriteColumnMapping& columns, const TWriteToken& token,
            TActorId forwardActorId, TWriteInfo& writeInfo,
            std::vector<TKqpWriteTask::TPathWriteInfo>& writes,
            std::vector<TKqpWriteTask::TPathLookupInfo>& lookups,
            std::vector<TKqpWriteTask::TPathLockInfo>& locks) {
        const auto writeCookie = token.Cookie;

        YDB_LOG_ENSURE(!settings.SkipMissingRows
            || settings.OperationType == NKikimrKqp::TKqpTableSinkSettings::MODE_UPSERT
            || settings.OperationType == NKikimrKqp::TKqpTableSinkSettings::MODE_DELETE);

        writeInfo.Actors.at(settings.TableId.PathId).WriteActor->Open(
            token.Cookie,
            GetOperation(settings.OperationType),
            settings.KeyColumns,
            settings.Columns,
            columns.CountLocalDefaults(settings.DefaultColumns, settings.Columns),
            settings.TransactionSettings.MvccSnapshot);

        YDB_LOG_ENSURE(settings.KeyColumns.size() <= settings.Columns.size());
        writes.emplace_back(TKqpWriteTask::TPathWriteInfo{
            .DeleteKeysIndexes = {},
            .NewColumnsIndexes = columns.GetIndexes(
                        settings.Columns,
                        /*preferLookup=*/false),
            .OldColumnsIndexes = columns.GetIndexes(
                        settings.Columns,
                        /*preferLookup=*/true),
            .WriteActor = writeInfo.Actors.at(settings.TableId.PathId).WriteActor,
            .ColumnTypes = BuildColumnTypes(settings.Columns),
            .NeedWriteProjection = !settings.LookupColumns.empty(),
        });

        // Main table lock
        if (settings.TransactionSettings.LockMode == NKikimrDataEvents::ELockMode::PESSIMISTIC_NONE
                && !settings.TransactionSettings.DisablePessimisticLocks) {
            auto& lockInfo = LockInfos.at(settings.TableId.PathId);
            auto& lockActor = lockInfo.Actors.at(settings.TableId.PathId).LockActor;

            locks.emplace_back(TKqpWriteTask::TPathLockInfo{
                .LockActor = lockActor,
            });

            const bool skipAbsent = settings.OperationType == NKikimrKqp::TKqpTableSinkSettings::MODE_UPDATE
                || settings.OperationType == NKikimrKqp::TKqpTableSinkSettings::MODE_DELETE;

            YDB_LOG_ENSURE(settings.TransactionSettings.MvccSnapshot);
            lockActor->SetLockSettings(
                token.Cookie,
                settings.KeyColumns,
                skipAbsent,
                *settings.TransactionSettings.MvccSnapshot, BufferWriteActorStateSpan.GetTraceId());
        }

        // Main table lookup
        if (settings.NeedLookup) {
            YDB_LOG_ENSURE(!settings.IsOlap);
            auto& lookupInfo = LookupInfos.at(settings.TableId.PathId);
            auto& lookupActor = lookupInfo.Actors.at(settings.TableId.PathId).LookupActor;
            lookups.emplace_back(TKqpWriteTask::TPathLookupInfo{
                .KeyIndexes = {},
                .FullKeyIndexes = {},
                .PrimaryInFullKeyIndexes = {},
                .OldKeyIndexes = {},
                .Lookup = lookupActor,
                .SkipMissingRows = settings.SkipMissingRows,
            });

            lookupActor->SetLookupSettings(
                token.Cookie,
                settings.KeyColumns.size(),
                settings.KeyColumns,
                settings.LookupColumns,
                settings.TransactionSettings.LockMode == NKikimrDataEvents::ELockMode::PESSIMISTIC_NONE
                    ? std::nullopt // Locked (pessimistic) rows must be read using last version, not snapshot.
                    : settings.TransactionSettings.MvccSnapshot, BufferWriteActorStateSpan.GetTraceId());
        }

        // Returning info
        std::optional<TKqpWriteTask::TReturningInfo> returningInfo;
        if (!settings.ReturningColumns.empty()) {
            returningInfo.emplace();
            returningInfo->ForwardActorId = forwardActorId;
            returningInfo->ColumnsIndexes = columns.GetIndexes(
                settings.ReturningColumns,
                /*preferLookup=*/false);
        }

        for (const auto& lock : locks) {
            LockActorsSinceLastFlush.insert(lock.LockActor);
        }
        for (const auto& lookup : lookups) {
            LookupActorsSinceLastFlush.insert(lookup.Lookup);
        }

        std::vector<ui32> defaultMap;
        TDynBitMap sequenceDefaultColumns;
        if (!settings.LookupColumns.empty() && !settings.DefaultColumns.empty()) {
            defaultMap = BuildDefaultMap(settings.DefaultColumns, settings.Columns, settings.LookupColumns);
            YDB_LOG_ENSURE(defaultMap.size() == settings.Columns.size());
            for (size_t i = settings.KeyColumns.size(); i < settings.Columns.size(); ++i) {
                // Only omitted defaults have a lookup position in defaultMap.
                if (defaultMap[i] != 0
                        && settings.Columns[i].GetDefaultKind() == NKikimrKqp::TKqpColumnMetadataProto::DEFAULT_KIND_SEQUENCE) {
                    sequenceDefaultColumns.Set(i);
                }
            }
        }

        const auto deleteCookie = token.Cookie + 1;
        auto [taskIter, inserted] = WriteTasks.emplace(
            token.Cookie,
            TKqpWriteTask{
                writeCookie,
                deleteCookie,
                settings.TableId.PathId,
                settings.OperationType,
                std::move(writes),
                std::move(lookups),
                std::move(returningInfo),
                settings.KeyColumns,
                std::move(defaultMap),
                std::move(sequenceDefaultColumns),
                std::move(locks),
                Alloc,
                settings.Database
            });

        YDB_LOG_ENSURE(inserted);
        ++OpenInputTasks;
        TasksPlanner.AddTask(token.Cookie, settings.TransactionSettings.TxId, settings.Priority, taskIter->second.GetLockPaths());
        return true;
    }

    std::optional<TWriteToken> InitializeWriteActors(const TWriteSettings& settings, TActorId forwardActorId) {
        YDB_LOG_ENSURE(!settings.IsOlap);
        // Can't have CTAS here
        YDB_LOG_ENSURE(settings.OperationType != NKikimrKqp::TKqpTableSinkSettings::MODE_FILL);

        // Indexes of a table may be maintained in two ways: through the table sink
        // (index stream write, used for GlobalSync/GlobalSyncUnique when index stream
        // write is enabled and always for compact indexes), or through direct writes
        // to the index implementation tables (used for the remaining index types, and
        // for GlobalSync/GlobalSyncUnique when index stream write is disabled).
        //
        // Both modes are valid and may legitimately coexist in one transaction --
        // even within a single statement a table may mix sink-written and directly
        // written indexes. The only incompatible case is maintaining the same index
        // implementation table both ways, which makes its contents ambiguous. That
        // can happen if EnableIndexStreamWrite is changed between statements of the
        // transaction. Track the maintenance mode per implementation table instead
        // of per statement.
        auto replyIndexMaintenanceConflict = [this](const TString& implTablePath) {
            ReplyError(
                NYql::NDqProto::StatusIds::ABORTED,
                NYql::TIssuesIds::KIKIMR_OPERATION_ABORTED,
                TStringBuilder()
                    << "Cannot maintain index implementation table `" << implTablePath
                    << "` both through the index stream write and through direct writes "
                       "in a single transaction",
                {});
        };

        if (settings.IsIndexImplTable
                && StreamWrittenIndexImplTables.contains(settings.TableId.PathId)) {
            replyIndexMaintenanceConflict(settings.TablePath);
            return std::nullopt;
        }
        for (const auto& index : settings.Indexes) {
            if (DirectWrittenIndexImplTables.contains(index.TableId.PathId)) {
                replyIndexMaintenanceConflict(index.TablePath);
                return std::nullopt;
            }
        }

        if (settings.IsIndexImplTable) {
            DirectWrittenIndexImplTables.insert(settings.TableId.PathId);
        }
        for (const auto& index : settings.Indexes) {
            StreamWrittenIndexImplTables.insert(index.TableId.PathId);
        }

        auto& writeInfo = WriteInfos[settings.TableId.PathId];

        // The main table writer is always registered before its index writers.
        YDB_LOG_ENSURE(writeInfo.Actors.empty() || writeInfo.Actors.contains(settings.TableId.PathId));
        if (!EnsureWriteActor(settings, writeInfo, settings.TableId, settings.TablePath, settings.KeyColumns)) {
            return std::nullopt;
        }

        // Ensure lock actor for main table (pessimistic_none only)
        if (settings.TransactionSettings.LockMode == NKikimrDataEvents::ELockMode::PESSIMISTIC_NONE
                && !settings.TransactionSettings.DisablePessimisticLocks) {
            auto& lockInfo = LockInfos[settings.TableId.PathId];
            if (!lockInfo.Actors.contains(settings.TableId.PathId)) {
                if (!EnsureLockActor(settings, lockInfo, settings.TableId, settings.TablePath)) {
                    return std::nullopt;
                }
            }
        }

        // Ensure lookup actor for main table
        if (settings.NeedLookup) {
            YDB_LOG_ENSURE(settings.InputRowFormat == TWriteSettings::EInputRowFormat::Flat);
            YDB_LOG_ENSURE(!settings.IsOlap);
            auto& lookupInfo = LookupInfos[settings.TableId.PathId];
            if (!lookupInfo.Actors.contains(settings.TableId.PathId)) {
                if (!EnsureLookupActor(settings, lookupInfo, settings.TableId, settings.TablePath)) {
                    return std::nullopt;
                }
            } else {
                if (!CheckSchemaVersion(
                        lookupInfo.Actors.at(settings.TableId.PathId).LookupActor,
                        settings.TableId,
                        settings.TablePath)) {
                    return std::nullopt;
                }
            }
        }

        EnableStreamWrite &= settings.EnableStreamWrite;

        TWriteToken token{settings.TableId.PathId, CurrentWriteToken};
        CurrentWriteToken += 2;
        // Cookie -- for operations with main table and writes to indexes
        // Cookie+1 -- for deletes from indexes

        // Build per-index write tasks (ensures actors, opens sessions, builds TPathWriteInfo/LookupInfo/LockInfo)
        std::vector<TKqpWriteTask::TPathWriteInfo> writes;
        std::vector<TKqpWriteTask::TPathLookupInfo> lookups;
        std::vector<TKqpWriteTask::TPathLockInfo> locks;

        const TWriteColumnMapping columns(settings.Columns, settings.LookupColumns);
        if (!BuildIndexWriteTasks(settings, columns, token, writeInfo, writes, lookups, locks)) {
            return std::nullopt;
        }

        if (!BuildMainTableWriteTask(settings, columns, token, forwardActorId, writeInfo, writes, lookups, locks)) {
            return std::nullopt;
        }

        if (settings.TransactionSettings.CollectAffectedRows) {
            AffectedRowsTargets.insert(settings.TablePath);
        }

        return token;
    }

    void Handle(TEvBufferWrite::TPtr& ev) {
        if (ev->TraceId && !BufferWriteActorStateSpan.GetTraceId()) {
            UpdateTracingState({"Write", "Write", "TKqpBufferWriteActor"}, NWilson::TTraceId(ev->TraceId));
        }
        Counters->ForwardActorWritesLatencyHistogram->Collect((TInstant::Now() - ev->Get()->SendTime).MicroSeconds());
        TWriteToken token;
        if (!ev->Get()->Token) {
            YDB_LOG_ENSURE(ev->Get()->Settings);
            auto& settings = *ev->Get()->Settings;
            if (!WriteInfos.empty()) {
                YDB_LOG_ENSURE(LockTxId == settings.TransactionSettings.LockTxId);
                YDB_LOG_ENSURE(LockNodeId == settings.TransactionSettings.LockNodeId);
                YDB_LOG_ENSURE(InconsistentTx == settings.TransactionSettings.InconsistentTx);
            } else {
                LockTxId = settings.TransactionSettings.LockTxId;
                LockNodeId = settings.TransactionSettings.LockNodeId;
                InconsistentTx = settings.TransactionSettings.InconsistentTx;
            }

            auto initialized = InitializeWriteActors(settings, ev->Sender);
            if (!initialized) {
                return;
            }
            token = *initialized;
        } else {
            token = *ev->Get()->Token;
        }

        auto& task = WriteTasks.at(token.Cookie);
        const i64 before = task.GetMemory();
        task.Write(std::move(ev->Get()->Data));
        const i64 added = task.GetMemory() - before;
        WriteTaskMemory += added;
        if (task.IsBlocked()) {
            BlockedTaskMemory += added;
        }
        if (ev->Get()->Close) {
            YDB_LOG_ENSURE(OpenInputTasks > 0 && !task.IsClosed());
            --OpenInputTasks;
            task.Close();
        }
        TQueuedWriteAck ack{.ForwardActorId = ev->Sender, .Token = token, .Close = ev->Get()->Close};
        if (task.IsBlocked()) {
            // Each forward actor can have only one unacknowledged frame.
            YDB_LOG_ENSURE(BlockedAcks.emplace(token.Cookie, std::move(ack)).second);
        } else {
            AckQueue.push(std::move(ack));
        }

        Process(token.Cookie);
    }

    bool IsFlushParticipant(const TKqpTableWriteActor& actor) const {
        return CurrentStateFunc() != &TThis::StateFlush || !TxId || actor.FlushBeforeCommit();
    }

    void HandleGenSequence(NSequenceProxy::TEvSequenceProxy::TEvNextValResult::TPtr& ev) {
        ui64 cookie = ev->Cookie;
        auto it = SeqCookies.find(cookie);
        if (it == SeqCookies.end()) {
            return;
        }
        auto [taskCookie, pathId] = it->second;
        SeqCookies.erase(it);
        auto taskIt = WriteTasks.find(taskCookie);
        // A task may be cancelled by an error/rollback after its asynchronous request was sent. Sequence
        // values may have gaps, so any late response has no state left to update and is safe to discard.
        if (taskIt == WriteTasks.end()) {
            YDB_LOG_DEBUG("Ignoring generation sequence result for a finished write task",
                {"taskCookie", taskCookie},
                {"pathId", pathId});
            return;
        }
        if (ev->Get()->Status != Ydb::StatusIds::SUCCESS) {
            ReplyError(
                NYql::NDqProto::StatusIds::INTERNAL_ERROR,
                NYql::TIssuesIds::DEFAULT_ERROR,
                TStringBuilder() << "Failed to allocate gen sequence value: " << ev->Get()->Issues.ToOneLineString(),
                ev->Get()->Issues);
            return;
        }
        taskIt->second.OnGenSequenceAllocated(pathId, ev->Get()->Value);
        Process(taskCookie);
    }

    void SendGenSequenceRequests(ui64 cookie, TKqpWriteTask& task) {
        for (auto& [pathId, seqPath] : task.TakeGenSequenceRequests()) {
            NextSeqCookie++;
            SeqCookies[NextSeqCookie] = std::make_pair(cookie, pathId);
            Send(NSequenceProxy::MakeSequenceProxyServiceID(),
                NActors::NewEvent<NSequenceProxy::TEvSequenceProxy::TEvNextVal>(task.GetDatabase(), seqPath),
                0, NextSeqCookie);
        }
    }

    bool Process(std::optional<ui64> signalled = std::nullopt) {
        if (CurrentStateFunc() == &TThis::StateError || CurrentStateFunc() == &TThis::StateRollback) {
            return false;
        }

        if (!WriteTasks.empty() && !ProcessTasks(signalled, EnableStreamWrite && GetTotalFreeSpace() <= 0)) {
            return false;
        }
        if (!ProcessFlush()) {
            return false;
        }
        ProcessAckQueue();

        if (CurrentStateFunc() == &TThis::StateWaitTasks && WriteTasks.empty()) {
            return OnAllTasksFinished();
        } else if (CurrentStateFunc() == &TThis::StateFlush) {
            // All write tasks have finished. Only a writer ACK or a new partitioning can
            // change an eligible writer from here until OnFlushed().
            PendingFlushWriters.emplace();
            for (const auto* actor : WritersSinceLastFlush) {
                if (IsFlushParticipant(*actor) && !actor->IsFlushComplete()) {
                    PendingFlushWriters->insert(actor);
                }
            }
            if (PendingFlushWriters->empty()) {
                return OnFlushed();
            }
        }
        return true;
    }

    bool ProcessTasks(std::optional<ui64> signalled, bool forceFlush) {
        TWriteTasksPlanner::TCookies cookies;
        TasksPlanner.TakeReadyTasks(signalled, forceFlush, cookies);
        do {
            for (const auto cookie : cookies) {
                auto& writeTask = WriteTasks.at(cookie);
                const i64 before = writeTask.GetMemory();
                writeTask.Process(forceFlush);
                WriteTaskMemory += writeTask.GetMemory() - before;
                if (writeTask.IsError()) {
                    ReplyError(
                        NYql::NDqProto::StatusIds::PRECONDITION_FAILED,
                        NYql::TIssuesIds::KIKIMR_PRECONDITION_FAILED,
                        TStringBuilder() << writeTask.GetError(),
                        {});
                    return false;
                }
                SendGenSequenceRequests(cookie, writeTask);
                if (auto& returning = writeTask.GetReturningInfo()) {
                    const bool isFinal = writeTask.IsFinished() && returning->ClosingAckSent;
                    if (isFinal || !returning->Rows.empty()) {
                        auto result = NActors::MakeEventUnique<TEvBufferWriteResult>();
                        result->Token = {writeTask.GetPathId(), cookie};
                        result->IsFinal = isFinal;
                        result->Data.swap(returning->Rows);
                        Send(returning->ForwardActorId, result.release());
                    }
                }
                if (writeTask.IsFinished()) {
                    YDB_LOG_ENSURE(writeTask.GetMemory() == 0);
                    TasksPlanner.ReleaseTask(cookie);
                    WriteTasks.erase(cookie);
                } else if (writeTask.CanFlushBufferedInput()) {
                    // This open task also becomes runnable when another producer fills the buffer.
                    YDB_LOG_ENSURE(!forceFlush);
                    TasksPlanner.MarkTaskBuffered(cookie);
                }
            }

            TasksPlanner.StartUnblockedTasks(cookies);
            for (const auto cookie : cookies) {
                auto& task = WriteTasks.at(cookie);
                BlockedTaskMemory -= task.GetMemory();
                YDB_LOG_ENSURE(BlockedTaskMemory >= 0);
                task.Start();
                if (auto it = BlockedAcks.find(cookie); it != BlockedAcks.end()) {
                    AckQueue.push(std::move(it->second));
                    BlockedAcks.erase(it);
                }
            }
            if (cookies.empty() && !forceFlush && EnableStreamWrite && GetTotalFreeSpace() <= 0) {
                forceFlush = true;
                TasksPlanner.TakeReadyTasks(std::nullopt, true, cookies);
            }
        } while (!cookies.empty());

        return true;
    }

    void ProcessAckQueue() {
        const i64 freeSpace = GetTotalFreeSpace();
        if (freeSpace >= 0 && !BlockedAcks.empty()) {
            for (auto& [_, ack] : std::exchange(BlockedAcks, {})) {
                AckQueue.push(std::move(ack));
            }
        }
        // Waiting tasks can drain only after the path owner closes. Exclude their bytes
        // from this check so the owner can continue writing and eventually send Close.
        if (freeSpace + BlockedTaskMemory < 0) {
            return;
        }
        while (!AckQueue.empty()) {
            const auto& item = AckQueue.front();
            auto result = NActors::MakeEventUnique<TEvBufferWriteResult>();
            result->Token = item.Token;
            result->Ack = true;
            if (item.Close) {
                if (auto* task = WriteTasks.FindPtr(item.Token.Cookie); task && task->GetReturningInfo()) {
                    auto& returning = *task->GetReturningInfo();
                    YDB_LOG_ENSURE(task->IsClosed() && !returning.ClosingAckSent);
                    returning.ClosingAckSent = true;
                } else {
                    // A finished RETURNING task was erased after sending its rows. A plain sink only needs this ACK.
                    result->IsFinal = true;
                }
            }
            Send(item.ForwardActorId, result.release());
            AckQueue.pop();
        }
    }

    bool CheckBufferLimit(i64 freeSpace) {
        if (!EnableStreamWrite && freeSpace <= 0) {
            ReplyError(
                NYql::NDqProto::StatusIds::PRECONDITION_FAILED,
                NYql::TIssuesIds::KIKIMR_PRECONDITION_FAILED,
                TStringBuilder() << "Out of buffer memory. Used " << MessageSettings.InFlightMemoryLimitPerActorBytes - freeSpace
                        << " bytes of " << MessageSettings.InFlightMemoryLimitPerActorBytes << " bytes.",
                {});
            return false;
        }

        return true;
    }

    bool ProcessFlush() {
        const bool forced = CurrentStateFunc() == &TThis::StateFlush
            || CurrentStateFunc() == &TThis::StatePrepare
            || CurrentStateFunc() == &TThis::StateCommit;
        // Forced stream writes need no pressure check. Non-stream writes must still enforce the limit.
        const i64 freeSpace = forced && EnableStreamWrite ? 0 : GetTotalFreeSpace();
        if (!CheckBufferLimit(freeSpace)) {
            return false;
        }
        if (!forced && freeSpace > 0) {
            return true;
        }

        YDB_LOG_DEBUG("Flush data", {"logPrefix", this->LogPrefix});
        auto flushWriter = [&](TKqpTableWriteActor* actor, bool limitPayload) {
            if (IsFlushParticipant(*actor) && actor->IsReady()) {
                actor->FlushBuffers();
                return actor->FlushToShards(limitPayload);
            }
            return true;
        };
        if (CurrentStateFunc() == &TThis::StateFlush) {
            WritersToFlush.clear();
            for (auto* actor : WritersSinceLastFlush) {
                // TxId is set for a flush required by commit.
                if (!flushWriter(actor, /*limitPayload=*/!TxId)) {
                    return false;
                }
            }
            return true;
        }
        if (forced) {
            // Prepare/commit can send covering messages even for writers without row data.
            WritersToFlush.clear();
            for (const auto& [_, info] : WriteInfos) {
                for (const auto& [pathId, actor] : info.Actors) {
                    if (!flushWriter(actor.WriteActor, /*limitPayload=*/false)) {
                        // A synchronous error may already have cleared WriteInfos.
                        return false;
                    }
                }
            }
            return true;
        }
        // Under sustained pressure, revisit a writer only after new input, an ACK
        // opening its shard queue, or a resolve that makes it ready to send.
        auto writers = std::exchange(WritersToFlush, {});
        for (auto* writer : writers) {
            if (!flushWriter(writer, /*limitPayload=*/true)) {
                return false;
            }
        }
        return true;
    }

    bool Flush(NWilson::TTraceId traceId) {
        YDB_LOG_ENSURE(WriteTasks.empty());
        YQL_ENSURE(CurrentStateFunc() == &TThis::StateWaitTasks);
        Become(&TThis::StateFlush);

        Counters->BufferActorFlushes->Inc();
        if (TxId) {
            StartCommitPhase({"Flush effects", "FlushEffects", "TKqpBufferWriteActor"});
        } else {
            UpdateTracingState({"Flush effects", "FlushEffects", "TKqpBufferWriteActor"}, std::move(traceId), TComponentTracingLevels::TQueryProcessor::Basic);
        }
        OperationStartTime = TInstant::Now();

        YDB_LOG_DEBUG("Start flush",
            {"logPrefix", this->LogPrefix});
        return Process();
    }

    bool Commit(ui64 txId, NWilson::TTraceId traceId) {
        YDB_LOG_ENSURE(WriteTasks.empty());
        ForEachWriteActor([](TKqpTableWriteActor* actor, const TActorId) {
            actor->FlushBuffers();
        });

        if (!TxManager->NeedCommit()) {
            ForEachWriteActor([](TKqpTableWriteActor* actor, const TActorId) {
                YDB_LOG_ENSURE(actor->IsEmpty());
            });
            Rollback(std::move(traceId), /* waitForResult */ true);
            // The writer must stop processing even when rollback has no shards to wait for.
            return false;
        }
        UpdateTracingState({"Commit", "Commit", "TKqpBufferWriteActor"}, std::move(traceId), TComponentTracingLevels::TQueryProcessor::Basic, /*allWriters=*/true);
        if (TxManager->BrokenLocks()) {
            NYql::TIssues issues;
            issues.AddIssue(*TxManager->GetLockIssue());
            ReplyError(
                NYql::NDqProto::StatusIds::ABORTED,
                std::move(issues));
            return false;
        }

        const bool immediate = CanCommitImmediately();
        bool needFlush = false;
        // Writers from earlier explicit flushes have already drained their shard queues.
        for (auto* actor : WritersSinceLastFlush) {
            needFlush |= actor->SelectForCommitFlush(immediate);
        }
        if (needFlush) {
            TxId = txId;
            return Flush({});
        }
        return StartCommit(txId, immediate);
    }

    bool CanCommitImmediately() const {
        return (!WriteInfos.empty() || TxManager->HasTopics()) && TxManager->CanUseImmediateCommit();
    }

    bool StartCommit(ui64 txId, bool immediate) {
        if (NeedResolveBeforeCommit()) {
            // A quiet split can turn an immediate commit into a distributed one.
            YDB_LOG_ENSURE(txId);
            TxId = txId;
            IsImmediateCommit = immediate;
            StartResolveRound();
            return true;
        }
        if (immediate) {
            TxId.reset();
            TxManager->StartExecute();
            return ImmediateCommit();
        }
        YDB_LOG_ENSURE(txId);
        TxId = txId;
        TxManager->StartPrepare();
        return Prepare();
    }

    // Read Committed only: survive a quiet split/merge that happened after all writes
    // were acknowledged but before the commit (no in-flight traffic would trigger the
    // regular retry/reroute path).
    //
    // TODO: read-only participants are out of scope here. Shards registered via
    // AddAction(READ) from read sets/lookups (no write-actor batches) participate in
    // the commit (ParticipatesInCommit) but are never re-resolved: their tables have
    // no write actor, so a quiet split/merge removing such a shard still fails the
    // prepare with UNAVAILABLE. Transferring them needs a buffer-actor-driven
    // re-resolve of the read tables' partitioning at commit time.
    bool NeedResolveBeforeCommit() const {
        if (TxManager->GetIsolationLevel() != NKqpProto::ISOLATION_LEVEL_READ_COMMITTED_RW
                || !AppData()->FeatureFlags.GetEnableDataShardLocksTransferOnSplit()) {
            return false;
        }
        bool hasRowWriteActors = false;
        ForEachWriteActor([&](const TKqpTableWriteActor* actor, const TActorId) {
            hasRowWriteActors |= actor->AttachesWriteSeqNum();
        });
        return hasRowWriteActors;
    }

    // Pre-prepare re-resolve round: every row write actor of the transaction
    // re-resolves its table's partitioning while still in WRITE mode, re-routes
    // batches of shards removed by a split/merge and transfers their TxManager state.
    // Completes when every actor reported OnResolveCompleted (resolve done and all
    // in-flight batches acknowledged); only then does the commit proceed — either
    // the distributed prepare, or the immediate commit if the round was started
    // from the immediate-commit branch and the transaction is still eligible.
    void StartResolveRound() {
        // ONLY READ COMMITTED
        YDB_LOG_ENSURE(TxManager->GetIsolationLevel() == NKqpProto::ISOLATION_LEVEL_READ_COMMITTED_RW);
        YDB_LOG_ENSURE(CurrentStateFunc() == &TThis::StateWaitTasks
            || CurrentStateFunc() == &TThis::StateFlush
            || (CommitRetryInfo && CurrentStateFunc() == &TThis::StateResolveRound));
        YDB_LOG_DEBUG("Start pre-prepare resolve round",
            {"logPrefix", this->LogPrefix});
        Become(&TThis::StateResolveRound);
        PendingResolveRoundActors = 0;
        ForEachWriteActor([&](TKqpTableWriteActor* actor, const TActorId) {
            if (actor->AttachesWriteSeqNum()) {
                ++PendingResolveRoundActors;
                actor->RefreshPartitioning();
            }
        });
        YDB_LOG_ENSURE(PendingResolveRoundActors > 0);
    }

    bool OnResolveCompleted() override {
        // ONLY READ COMMITTED
        YDB_LOG_ENSURE(TxManager->GetIsolationLevel() == NKqpProto::ISOLATION_LEVEL_READ_COMMITTED_RW);
        if (CurrentStateFunc() == &TThis::StateError || CurrentStateFunc() == &TThis::StateRollback) {
            YDB_LOG_WARN("Ignoring late OnResolveCompleted: the transaction has already failed.",
                {"logPrefix", this->LogPrefix});
            return false;
        }
        YDB_LOG_ENSURE(CurrentStateFunc() == &TThis::StateResolveRound);
        YDB_LOG_ENSURE(PendingResolveRoundActors > 0);
        if (--PendingResolveRoundActors == 0) {
            // Once we switch to the coordinator, never go back to IMMEDIATE.
            IsImmediateCommit = IsImmediateCommit && TxManager->CanUseImmediateCommit();
            if (CommitRetryInfo) {
                return StartCommitAttempt();
            } else if (AppData()->FeatureFlags.GetEnableCommitRetry()
                    && (IsImmediateCommit ? TxManager->HasLocks() && !TxManager->HasTopics() : TxManager->IsVolatile())) {
                YDB_LOG_ENSURE(AppData()->FeatureFlags.GetEnableDataShardUncommittedWriteSeqNum());
                YDB_LOG_ENSURE(AppData()->FeatureFlags.GetEnableDataShardLocksTransferOnSplit());
                CommitRetryInfo.emplace();
                // TODO: Avoid extra TxId allocations and round trips to the TxAllocator.
                Send(MakeTxProxyID(), NActors::NewEvent<TEvTxUserProxy::TEvAllocateTxId>());
            } else if (IsImmediateCommit) {
                TxManager->StartExecute();
                return ImmediateCommit();
            } else {
                TxManager->StartPrepare();
                return Prepare();
            }
        }
        return true;
    }

    void Handle(TEvTxUserProxy::TEvAllocateTxIdResult::TPtr& ev) {
        const ui64 id = ev->Get()->TxId;
        YDB_LOG_ENSURE(id && CommitRetryInfo);
        if (!CommitRetryInfo->Handle) {
            // The executer's TxId may already identify a lock. Allocate the cleanup handle independently.
            CommitRetryInfo->Handle = NLongTxService::TLockHandle(id, TActivationContext::ActorSystem());
            StartCommitAttempt();
        } else {
            TxId = id;
            StartResolveRound();
        }
    }

    bool StartCommitAttempt() {
        YDB_LOG_ENSURE(TxId && CommitRetryInfo->Handle);
        ++CommitRetryInfo->Attempts;
        if (IsImmediateCommit) {
            TxManager->StartExecute();
            return ImmediateCommit();
        }
        if (!TxManager->IsVolatile()) {
            ReplyCommitRetryFailure("Cannot retry an immediate commit on changed shards without volatile transactions");
            return false;
        }
        TxManager->StartPrepare(/* retryableCommit */ true);
        const auto& participants = TxManager->GetPrepareTransactionInfo().ReceivingShards;
        CommitRetryInfo->MayHaveCommittedBefore = TxManager->StartCommitAttempt(*TxId, participants);
        Become(&TThis::StatePrepare);
        StartCommitPhase({"Prepare shards", "CommitPrepareShards", "TKqpBufferWriteActor", nullptr, "DataShard"});
        OperationStartTime = TInstant::Now();

        // ReadCommittedRW has flushed all rows. Send one lock-only request per
        // participant and leave writers in WRITE mode for the next resolve.
        // TODO: Move all shard sends to the write actor and remove ExternalShards.
        for (ui64 shardId : participants) {
            SendToExternalShard(shardId, /* isImmediate */ false, /* isRollback */ false);
        }
        return true;
    }

    void ConsumeCommitAttemptResult(const NKikimrDataEvents::TEvWriteResult& record) {
        if (!TxManager->ConsumeCommitAttemptResult(record)) {
            return;
        }
        if (record.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_ABORTED_NOT_FATAL) {
            // A local vote can break other transactions' locks before the global abort.
            // Report those conflicts on failure, but keep successful commit stats separate.
            const auto& stats = record.GetTxStats();
            CommitRetryInfo->AbortedLocksBrokenAsBreaker += stats.GetLocksBrokenAsBreaker();
            for (ui64 id : stats.GetBreakerQuerySpanIds()) {
                CommitRetryInfo->AbortedBreakerQuerySpanIds.push_back(id);
            }
        } else {
            CollectTliStats(record);
        }
    }

    void HandleRetryableCommit(NEvents::TDataEvents::TEvWriteResult::TPtr& ev) {
        const auto& record = ev->Get()->Record;
        if (ev->Cookie != CommitRetryInfo->WriteCookie()) {
            return;
        }
        // A PREPARE resent after OverloadReady may already have returned PREPARED.
        // The delayed rejection shares its cookie but cannot finish the commit.
        if (!IsImmediateCommit && record.HasOverloadSubscribed()) {
            return;
        }
        YDB_LOG_ENSURE(record.GetStatus() != NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED);
        TxManager->AddParticipantNode(ev->Sender.NodeId());
        if (IsImmediateCommit) {
            CountShardWriteResult(*Counters, ev->Sender.NodeId() == SelfId().NodeId());
            YDB_LOG_ENSURE(CommitRetryInfo->PendingShardToSubscriptionCookie.size() == 1);
            const auto [shardId, subscription] = *CommitRetryInfo->PendingShardToSubscriptionCookie.begin();
            // OverloadReady may have already triggered a resend with a new subscription.
            if (record.HasOverloadSubscribed() && record.GetOverloadSubscribed() != subscription) {
                return;
            }
            OnMessageReceived(shardId);
            if (record.HasOverloadSubscribed()) {
                TxManager->MarkCommitAttemptNotPlanned(0);
                return;
            }
            using TResult = NKikimrDataEvents::TEvWriteResult;
            if (record.GetStatus() == TResult::STATUS_OVERLOADED || record.GetStatus() == TResult::STATUS_WRONG_SHARD_STATE
                    || record.GetStatus() == TResult::STATUS_DISK_GROUP_OUT_OF_SPACE) {
                TxManager->MarkCommitAttemptNotPlanned(0);
                FinishCommitAttempt(/* notPlanned */ false, /* backoff */ record.GetStatus() != TResult::STATUS_DISK_GROUP_OUT_OF_SPACE);
                return;
            }
            ConsumeCommitAttemptResult(record);
            FinishCommitShard(shardId, /* receivedReply */ true);
            return;
        }
        // A final reply after proposal proves planning even before StatusPlanned.
        // Only a non-fatal abort can also come from cleanup of an unplanned PREPARE.
        if (record.GetStatus() != NKikimrDataEvents::TEvWriteResult::STATUS_ABORTED_NOT_FATAL) {
            TxPlanned = true;
        }
        ConsumeCommitAttemptResult(record);
        if (record.GetTxId() == *TxId && CommitRetryInfo->PendingShardToSubscriptionCookie.contains(record.GetOrigin())) {
            // A late final reply may arrive after a failed reattach closed this shard's stream.
            CountShardWriteResult(*Counters, ev->Sender.NodeId() == SelfId().NodeId());
            FinishCommitShard(record.GetOrigin(), /* receivedReply */ true);
        }
    }

    void HandleRetryableCommit(TEvPipeCache::TEvDeliveryProblem::TPtr& ev) {
        const ui64 tabletId = ev->Get()->TabletId;
        if (Coordinator == tabletId) {
            if (ev->Cookie != *TxId || TxPlanned) {
                return;
            }
            FinishCommitAttempt(/* notPlanned */ ev->Get()->NotDelivered);
            return;
        }

        auto* subscription = CommitRetryInfo->PendingShardToSubscriptionCookie.FindPtr(tabletId);
        if (!subscription || *subscription != ev->Cookie) {
            return;
        }
        if (IsImmediateCommit) {
            // No coordinator or reattach. A lost reply leaves this attempt unresolved.
            if (ev->Get()->NotDelivered) {
                TxManager->MarkCommitAttemptNotPlanned(0);
            }
            FinishCommitAttempt();
            return;
        }
        auto& state = TxManager->GetReattachState(tabletId);
        if (ev->Get()->IsDeleted || !ShouldReattach(TlsActivationContext->Now(), state.ReattachInfo)) {
            FinishCommitShard(tabletId, /* receivedReply */ false);
            return;
        }
        // Invalidate both the failed subscription and any in-flight attach.
        *subscription = ++CommitRetryInfo->LastIssuedSubscriptionCookie;
        ++state.Cookie;
        TlsActivationContext->Schedule(state.ReattachInfo.Delay, IEventHandle::Create(SelfId(), SelfId(),
            NActors::NewEvent<TEvPrivate::TEvReattachToShard>(tabletId), 0, *TxId));
    }

    void FinishCommitShard(ui64 shardId, bool receivedReply) {
        if (!CommitRetryInfo->PendingShardToSubscriptionCookie.erase(shardId)) {
            return;
        }
        // This closes the current shard's stream, regardless of which attempt won.
        const bool done = TxManager->ConsumeCommitResult(shardId);
        if (receivedReply) {
            CommitPhase.Acknowledge(shardId, done);
        }
        if (done) {
            FinishCommitAttempt();
        }
    }

    void ReplyCommitError(const NKikimrDataEvents::TEvWriteResult& error) {
        NYql::TIssues issues;
        NYql::IssuesFromMessage(error.GetIssues(), issues);
        if (error.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN) {
            // A historical origin may have retired. Its lock copies and victim
            // spans now belong to the current participants of the same table.
            const ui64 origin = error.GetOrigin();
            if (TxManager->HasShard(origin)) {
                TxManager->BreakLock(origin);
                SetVictimQuerySpanIdFromBrokenLocks(origin, error.GetTxLocks(), TxManager);
            } else {
                const auto pathId = TxManager->GetShardMeta(origin).PathId;
                for (ui64 shard : TxManager->GetParticipatingShards()) {
                    if (TxManager->GetShardMeta(shard).PathId == pathId) {
                        TxManager->BreakLock(shard);
                        SetVictimQuerySpanIdFromBrokenLocks(shard, error.GetTxLocks(), TxManager);
                    }
                }
            }
            ReplyError(NYql::NDqProto::StatusIds::ABORTED, MakeLockIssues(TxManager, issues));
            return;
        }
        // Unlike lock validation, an admission error (e.g. DROP in progress)
        // can precede the history lookup and cannot resolve an earlier IMMEDIATE.
        const bool unknown = IsImmediateCommit && CommitRetryInfo->MayHaveCommittedBefore;
        const auto status = NEvWrite::NErrorCodes::TOperator::GetStatusInfo(
            unknown ? NKikimrDataEvents::TEvWriteResult::STATUS_UNDETERMINED : error.GetStatus());
        YDB_LOG_ENSURE(status.IsSuccess());
        ReplyError(NYql::NDq::YdbStatusToDqStatus(status->GetYdbStatusCode()),
            status->GetIssueCode(), status->GetIssueGeneralText(), issues);
    }

    void ReplyCommitRetryFailure(const TString& message) {
        const auto status = TxManager->GetCommitRetryLimitStatus();
        ReplyError(NYql::NDq::YdbStatusToDqStatus(status),
            status == Ydb::StatusIds::UNDETERMINED ? NYql::TIssuesIds::KIKIMR_OPERATION_STATE_UNKNOWN
                : NYql::TIssuesIds::KIKIMR_TEMPORARILY_UNAVAILABLE,
            message);
    }

    void FinishCommitAttempt(bool notPlanned = false, bool backoff = false) {
        if (notPlanned) {
            TxManager->MarkCommitAttemptNotPlanned(*TxId);
            // StartExecute already marked the prepared shards EXECUTING.
            // They won't get a plan step, even on the last allowed attempt.
            CancelProposal(/* notPlanned */ true);
        }
        using EState = IKqpTransactionManager::ECommitRetryState;
        const auto result = TxManager->GetCommitRetryResult();
        if (result.State == EState::COMMITTED) {
            TxId = result.CommittedTxId;
            // Rollback by CommitId cleans up stored CommitResults on the current shards.
            for (ui64 shardId : TxManager->GetParticipatingShards()) {
                SendToExternalShard(shardId, /* isImmediate */ true, /* isRollback */ true);
            }
            ReplyCommitted();
            return;
        }
        if (result.State == EState::FATAL_ABORTED) {
            // Session cleanup requests rollback with the same CommitId after we report the error.
            ReplyCommitError(*result.FatalError);
            return;
        }
        if (CommitRetryInfo->Attempts >= MessageSettings.MaxWriteAttempts) {
            ReplyCommitRetryFailure("Commit attempt limit reached");
            return;
        }

        if (CurrentStateFunc() == &TThis::StatePrepare) {
            CancelProposal();
        }
        CommitPhase.End(Ydb::StatusIds::UNAVAILABLE);
        TxManager->ResetForCommitRetry();
        CommitRetryInfo->PendingShardToSubscriptionCookie.clear();
        Coordinator.reset();
        TxPlanned = false;
        Become(&TThis::StateResolveRound);
        // The first PREPARE can reuse the executer's unused TxId after a split or merge.
        if (IsImmediateCommit) {
            if (backoff) {
                Schedule(CalculateNextAttemptDelay(MessageSettings, CommitRetryInfo->Attempts), NActors::NewEvent<TEvents::TEvWakeup>());
            } else {
                StartResolveRound();
            }
        } else if (backoff) {
            TlsActivationContext->Schedule(CalculateNextAttemptDelay(MessageSettings, CommitRetryInfo->Attempts),
                IEventHandle::Create(MakeTxProxyID(), SelfId(), NActors::NewEvent<TEvTxUserProxy::TEvAllocateTxId>()));
        } else {
            Send(MakeTxProxyID(), NActors::NewEvent<TEvTxUserProxy::TEvAllocateTxId>());
        }
    }

    bool Prepare() {
        StartCommitPhase({"Prepare shards", "CommitPrepareShards", "TKqpBufferWriteActor", nullptr, "DataShard"});
        OperationStartTime = TInstant::Now();

        YDB_LOG_DEBUG("Start prepare for distributed commit",
            {"logPrefix", this->LogPrefix});
        YDB_LOG_ENSURE(CurrentStateFunc() == &TThis::StateWaitTasks
            || CurrentStateFunc() == &TThis::StateFlush
            || CurrentStateFunc() == &TThis::StateResolveRound);
        // The executer requests commit after all forward writers receive their final result.
        YDB_LOG_ENSURE(AckQueue.empty());
        Become(&TThis::StatePrepare);

        PendingPrepareShards = CountParticipatingShards();

        YDB_LOG_ENSURE(TxId);
        ForEachWriteActor([&](TKqpTableWriteActor* actor, const TActorId) {
            YDB_LOG_ENSURE(!actor->FlushBeforeCommit());
            actor->SetPrepare(*TxId);
        });
        Close();
        if (!Process()) {
            return false;
        }
        SendToExternalShards(false);
        SendToTopics(false);
        return true;
    }

    bool ImmediateCommit() {
        Counters->BufferActorImmediateCommits->Inc();
        StartCommitPhase({"Apply commit", "CommitApplyShards", "TKqpBufferWriteActor", nullptr, "DataShard"});
        OperationStartTime = TInstant::Now();

        YDB_LOG_DEBUG("Start immediate commit",
            {"logPrefix", this->LogPrefix});
        YQL_ENSURE(CurrentStateFunc() == &TThis::StateWaitTasks
            || CurrentStateFunc() == &TThis::StateFlush
            || CurrentStateFunc() == &TThis::StateResolveRound);
        Become(&TThis::StateCommit);
        IsImmediateCommit = true;
        if (CommitRetryInfo) {
            const auto participants = TxManager->GetParticipatingShards();
            YDB_LOG_ENSURE(participants.size() == 1);
            SendToExternalShard(*participants.begin(), /* isImmediate */ true, /* isRollback */ false);
            return true;
        }

        PendingCommitShards = CountParticipatingShards();
        ForEachWriteActor([](TKqpTableWriteActor* actor, const TActorId) {
            actor->SetImmediateCommit();
        });
        Close();
        if (!Process()) {
            return false;
        }
        SendToExternalShards(true);
        SendToTopics(true);
        return true;
    }

    void DistributedCommit() {
        StartCommitPhase({"Coordinator", "CommitCoordinator", "TKqpBufferWriteActor", nullptr, "TxCoordinator"});
        Counters->BufferActorDistributedCommits->Inc();
        OperationStartTime = TInstant::Now();

        YDB_LOG_DEBUG("Start distributed commit with",
            {"logPrefix", this->LogPrefix},
            {"txId", *TxId});
        YQL_ENSURE(CurrentStateFunc() == &TThis::StatePrepare);
        Become(&TThis::StateCommit);
        if (CommitRetryInfo) {
            TxManager->MarkCommitAttemptProposed(*TxId);
        } else {
            PendingCommitShards = CountParticipatingShards();
            ForEachWriteActor([](TKqpTableWriteActor* actor, const TActorId) {
                actor->SetDistributedCommit();
            });
        }
        SendCommitToCoordinator();
    }

    void Rollback(NWilson::TTraceId traceId, bool waitForResult) noexcept {
        YDB_LOG_ENSURE(CurrentStateFunc() != &TThis::StateRollback);
        YDB_LOG_ENSURE(!TxManager->IsRollBack());
        Become(&TThis::StateRollback);
        try {
            Counters->BufferActorRollbacks->Inc();
            CommitPhase.End(Ydb::StatusIds::STATUS_CODE_UNSPECIFIED);
            EndQueryTraceSpan(BufferWriteActorStateSpan, Ydb::StatusIds::STATUS_CODE_UNSPECIFIED);
            UpdateTracingState({"Rollback", "Rollback", "TKqpBufferWriteActor"}, std::move(traceId), TComponentTracingLevels::TQueryProcessor::Basic, /*allWriters=*/true);

            YDB_LOG_DEBUG("Start rollback",
                {"logPrefix", this->LogPrefix});
            const auto& shardsToRollback = TxManager->StartRollback();

            if (shardsToRollback.empty() && waitForResult) {
                OnRollbackFinished();
                return;
            }

            for (const ui64 shardId : shardsToRollback) {
                SendToExternalShard(shardId, true, /* isRollback */ true);
            }
        } catch (...) {
            YDB_LOG_ERROR("Failed to rollback transaction",
                {"logPrefix", this->LogPrefix},
                {"error", CurrentExceptionMessage()});
        }
    }

    // Count shards that actually participate in prepare/commit: write-actor
    // shards, external participants and topic shards. A tracked tablet with
    // no actions or locks gets no request and cannot send a response.
    size_t CountParticipatingShards() const {
        auto shards = TxManager->GetParticipatingShards();
        if (TxManager->HasTopics()) {
            for (const ui64 shardId : TxManager->GetTopicOperations().GetReceivingTabletIds()) {
                shards.insert(shardId);
            }
        }
        return shards.size();
    }

    void SendToExternalShards(const bool isImmediateCommit) {
        auto shards = TxManager->GetParticipatingShards();
        YDB_LOG_ENSURE(!isImmediateCommit || CountParticipatingShards() == 1);

        // Exclude shards prepared by write actors. Their locks are attached
        // when the prepare/immediate write is filled (via GetLocks).
        ForEachWriteActor([&](const TKqpTableWriteActor* actor, const TActorId) {
            for (const auto& shardId : actor->GetShardsIds()) {
                shards.erase(shardId);
            }
        });
        if (TxManager->HasTopics()) {
            // SendToTopics builds and sends their payloads separately.
            for (const ui64 shardId : TxManager->GetTopicOperations().GetReceivingTabletIds()) {
                shards.erase(shardId);
            }
        }
        // Lock-only shards use the same prepare path and response accounting as
        // writers. Their requests contain Locks.Op=Commit and an empty payload.
        for (const ui64 shardId : shards) {
            SendToExternalShard(shardId, isImmediateCommit, /* isRollback */ false);
        }
    }

    void SendToExternalShard(const ui64 shardId, const bool isImmediate, const bool isRollback) {
        YDB_LOG_ENSURE(!isRollback || isImmediate);
        auto evWrite = std::make_unique<NKikimr::NEvents::TDataEvents::TEvWrite>(isImmediate
            ? NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE
            : (TxManager->IsVolatile()
                ? NKikimrDataEvents::TEvWrite::MODE_VOLATILE_PREPARE
                : NKikimrDataEvents::TEvWrite::MODE_PREPARE));
        if (UserCtx != nullptr) {
            UserCtx->SerializeToEvent(evWrite->Record);
        }

        ui64 subscribeCookie = 0;
        if (isRollback) {
            FillEvWriteRollback(evWrite.get(), shardId, TxManager);
        } else {
            if (isImmediate) {
                FillEvWriteImmediate(evWrite.get(), shardId, TxManager);
                if (CommitRetryInfo) {
                    CommitRetryInfo->MayHaveCommittedBefore = TxManager->StartCommitAttempt(0, {shardId});
                }
            } else {
                YQL_ENSURE(TxId);
                // BreakerQuerySpanId comes from TxManager (set by per-table write actors), not this actor
                FillEvWritePrepare(evWrite.get(), shardId, *TxId, TxManager);
            }
            if (CommitRetryInfo) {
                evWrite->Record.SetMayHaveCommittedBefore(CommitRetryInfo->MayHaveCommittedBefore);
                // Both notifications refer to this send. A resend supersedes both subscriptions.
                subscribeCookie = ++CommitRetryInfo->LastIssuedSubscriptionCookie;
                CommitRetryInfo->PendingShardToSubscriptionCookie[shardId] = subscribeCookie;
                evWrite->Record.SetOverloadSubscribe(subscribeCookie);
                CountShardWrite(*Counters, /* isPrepare */ !isImmediate, /* dataSize */ 0, /* operations */ 1);
            } else {
                evWrite->Record.SetOverloadSubscribe(++ExternalShardIdToOverloadSeqNo[shardId]);
            }
        }

        NDataIntegrity::LogIntegrityTrails("EvWriteTx", evWrite->Record.GetTxId(), shardId, TlsActivationContext->AsActorContext(), "BufferActor");

        const ui64 cookie = isRollback ? RollbackMessageCookie : (CommitRetryInfo ? CommitRetryInfo->WriteCookie() : 0);
        if (CommitRetryInfo) {
            evWrite->Record.SetCommitId(CommitRetryInfo->Handle.GetLockId());
        }
        if (!isRollback) {
            SendTime[shardId] = TInstant::Now();
        }

        YDB_LOG_DEBUG("Send EvWrite (external)",
            {"logPrefix", this->LogPrefix},
            {"shardID", shardId},
            {"isPrepare", !isImmediate},
            {"isRollback", isRollback},
            {"txId", evWrite->Record.GetTxId()},
            {"lockTxId", evWrite->Record.GetLockTxId()},
            {"lockNodeId", evWrite->Record.GetLockNodeId()},
            {"locks", FormatLocksForLog(evWrite->Record.GetLocks().GetLocks())},
            {"size", 0},
            {"cookie", cookie},
            {"operationsCount", 0},
            {"isFinal", 1},
            {"attempts", 0});

        Send(
            NKikimr::MakePipePerNodeCacheID(false),
            new TEvPipeCache::TEvForward(evWrite.release(), shardId, /* subscribe */ true, subscribeCookie),
            0,
            cookie,
            BufferWriteActorStateSpan.GetTraceId());
    }

    void SendToTopics(bool isImmediateCommit) {
        if (!TxManager->HasTopics()) {
            return;
        }

        TTopicTabletTxs topicTxs;
        TxManager->BuildTopicTxs(topicTxs);

        TMaybe<ui64> writeId;
        if (TxManager->GetTopicOperations().HasWriteId()) {
            writeId = TxManager->GetTopicOperations().GetWriteId();
        }
        const auto& topicOps = TxManager->GetTopicOperations();
        const bool kafkaTransaction = topicOps.HasKafkaOperations();
        const bool deferredPublication = topicOps.HasDeferredPublicationOperations();

        const auto participants = GetTopicCommitParticipants(isImmediateCommit, TxManager);
        for (auto& [tabletId, t] : topicTxs) {
            auto& transaction = t.tx;

            transaction.MergeFrom(participants.Common);
            if (participants.SelfSenders.contains(tabletId)) {
                transaction.AddSendingShards(tabletId);
            }
            if (participants.SelfReceivers.contains(tabletId)) {
                transaction.AddReceivingShards(tabletId);
            }

            if (t.hasWrite && deferredPublication) {
                NKikimrPQ::TWriteId proto;
                auto* deferred = proto.MutableDeferredPublicationApi();
                deferred->SetIntPublicationId(topicOps.GetDeferredPublicationIntId());
                const auto& extPublicationId = topicOps.GetDeferredPublicationExtId();
                if (!extPublicationId.empty()) {
                    deferred->SetExtPublicationId(extPublicationId);
                }
                NPQ::SetWriteId(transaction, NPQ::TWriteId{std::move(proto)});
            } else if (t.hasWrite && writeId.Defined() && !kafkaTransaction) {
                NPQ::SetWriteId(transaction, NPQ::TWriteId{SelfId().NodeId(), *writeId});
            } else if (t.hasWrite && kafkaTransaction) {
                NPQ::SetWriteId(transaction, NPQ::TWriteId{topicOps.GetKafkaProducerInstanceId()});
            }
            transaction.SetImmediate(isImmediateCommit);

            auto ev = std::make_unique<TEvPersQueue::TEvProposeTransactionBuilder>();

            ActorIdToProto(SelfId(), ev->Record.MutableSourceActor());
            ev->Record.MutableData()->Swap(&transaction);

            if (!isImmediateCommit) {
                YQL_ENSURE(TxId);
                ev->Record.SetTxId(*TxId);
            }

            SendTime[tabletId] = TInstant::Now();

            YDB_LOG_DEBUG("Executing KQP transaction on topic",
                {"logPrefix", this->LogPrefix},
                {"tablet", tabletId},
                {"writeId", writeId},
                {"isImmediateCommit", isImmediateCommit});

            Send(
                MakePipePerNodeCacheID(false),
                new TEvPipeCache::TEvForward(ev.release(), tabletId, /* subscribe */ true),
                0,
                0,
                BufferWriteActorStateSpan.GetTraceId());
        }
    }

    void SendCommitToCoordinator() {
        const auto commitInfo = TxManager->GetCommitInfo();

        auto ev = MakeHolder<TEvTxProxy::TEvProposeTransaction>();

        YQL_ENSURE(commitInfo.Coordinator);
        Coordinator = commitInfo.Coordinator;
        ev->Record.SetCoordinatorID(*Coordinator);

        auto& transaction = *ev->Record.MutableTransaction();
        auto& affectedSet = *transaction.MutableAffectedSet();
        affectedSet.Reserve(commitInfo.ShardsInfo.size());

        YQL_ENSURE(TxId);
        transaction.SetTxId(*TxId);
        transaction.SetMinStep(commitInfo.MinStep);
        transaction.SetMaxStep(commitInfo.MaxStep);
        if (TxManager->IsVolatile()) {
            transaction.SetFlags(TEvTxProxy::TEvProposeTransaction::FlagVolatile);
        }

        for (const auto& shardInfo : commitInfo.ShardsInfo) {
            auto& item = *affectedSet.Add();
            item.SetTabletId(shardInfo.ShardId);
            YDB_LOG_ENSURE(shardInfo.AffectedFlags != 0);
            item.SetFlags(shardInfo.AffectedFlags);
        }

        NDataIntegrity::LogIntegrityTrails("PlannedTx", *TxId, {}, TlsActivationContext->AsActorContext(), "BufferActor");

        YDB_LOG_DEBUG("Execute planned transaction",
            {"logPrefix", this->LogPrefix},
            {"coordinator", *Coordinator},
            {"volitale", ((transaction.GetFlags() & TEvTxProxy::TEvProposeTransaction::FlagVolatile) != 0)},
            {"shards", affectedSet.size()});
        Send(
            MakePipePerNodeCacheID(false),
            new TEvPipeCache::TEvForward(ev.Release(), *Coordinator, /* subscribe */ true, CommitRetryInfo ? *TxId : 0),
            0,
            0,
            BufferWriteActorStateSpan.GetTraceId());
    }

    void Close() {
        ForEachWriteActor([&](TKqpTableWriteActor* actor, const TActorId) {
            actor->Close();
        });
    }

    i64 GetTotalFreeSpace() const {
        return MessageSettings.InFlightMemoryLimitPerActorBytes - GetTotalMemory();
    }

    i64 GetTotalMemory() const {
        return WritersMemory + WriteTaskMemory;
    }

    THashSet<ui64> GetShardsIds() const {
        THashSet<ui64> shardIds;
        ForEachWriteActor([&](const TKqpTableWriteActor* actor, const TActorId) {
            for (const auto& id : actor->GetShardsIds()) {
                shardIds.insert(id);
            }
        });

        return shardIds;
    }

    void PassAway() override {
        CommitPhase.End(Ydb::StatusIds::STATUS_CODE_UNSPECIFIED);
        EndQueryTraceSpan(BufferWriteActorStateSpan, Ydb::StatusIds::STATUS_CODE_UNSPECIFIED);
        Counters->BufferActorsCount->Dec();

        Clear();

        Send(MakePipePerNodeCacheID(false), NActors::NewEvent<TEvPipeCache::TEvUnlink>(0));
        TActorBootstrapped<TKqpBufferWriteActor>::PassAway();
    }

    void Clear() {
        ForEachLockActor([](IKqpBufferTableLock* actor, const TActorId) {
            actor->Terminate();
        });

        ForEachLookupActor([](IKqpBufferTableLookup* actor, const TActorId) {
            actor->Terminate();
        });

        ForEachWriteActor([](TKqpTableWriteActor* actor, const TActorId) {
            actor->Terminate();
        });

        {
            Y_ABORT_UNLESS(Alloc);
            TGuard<NMiniKQL::TScopedAlloc> allocGuard(*Alloc);
            WritersSinceLastFlush.clear();
            LockActorsSinceLastFlush.clear();
            LookupActorsSinceLastFlush.clear();
            WriteInfos.clear();
            LookupInfos.clear();
            LockInfos.clear();
            WriteTasks.clear();
            AckQueue = {};
            BlockedAcks.clear();
            OpenInputTasks = 0;
            WriteTaskMemory = 0;
            BlockedTaskMemory = 0;
            WritersMemory = 0;
            WritersToFlush.clear();
            HolderFactory.reset();
            TypeEnv.reset();
        }
    }

    void Handle(TEvTxProxy::TEvProposeTransactionStatus::TPtr &ev) {
        TEvTxProxy::TEvProposeTransactionStatus* res = ev->Get();
        if (CommitRetryInfo && res->Record.GetTxId() != *TxId) {
            return;
        }
        YDB_LOG_DEBUG("Got transaction status",
            {"logPrefix", this->LogPrefix},
            {"status", res->GetStatus()});

        switch (res->GetStatus()) {
            case TEvTxProxy::TEvProposeTransactionStatus::EStatus::StatusAccepted:
                TxProxyMon->ClientTxStatusAccepted->Inc();
                break;
            case TEvTxProxy::TEvProposeTransactionStatus::EStatus::StatusProcessed:
                TxProxyMon->ClientTxStatusProcessed->Inc();
                break;
            case TEvTxProxy::TEvProposeTransactionStatus::EStatus::StatusConfirmed:
                TxProxyMon->ClientTxStatusConfirmed->Inc();
                break;

            case TEvTxProxy::TEvProposeTransactionStatus::EStatus::StatusPlanned:
                TxProxyMon->ClientTxStatusPlanned->Inc();
                TxPlanned = true;
                CommitPhase.End(Ydb::StatusIds::SUCCESS);
                StartCommitPhase({"Apply commit", "CommitApplyShards", "TKqpBufferWriteActor", nullptr, "DataShard"});
                if (TxManager->GetIsolationLevel() == NKqpProto::ISOLATION_LEVEL_STRICT_SERIALIZABLE) {
                    YDB_LOG_ENSURE(res->Record.HasStepId());
                    YDB_LOG_ENSURE(res->Record.HasTxId());
                    YDB_LOG_ENSURE(TxId && *TxId == res->Record.GetTxId());
                    CommitTimestamp = TCommitTimestamp{res->Record.GetStepId(), res->Record.GetTxId()};
                }
                break;

            case TEvTxProxy::TEvProposeTransactionStatus::EStatus::StatusOutdated:
            case TEvTxProxy::TEvProposeTransactionStatus::EStatus::StatusDeclined:
            case TEvTxProxy::TEvProposeTransactionStatus::EStatus::StatusDeclinedNoSpace:
            case TEvTxProxy::TEvProposeTransactionStatus::EStatus::StatusRestarting:
                TxProxyMon->ClientTxStatusCoordinatorDeclined->Inc();
                if (CommitRetryInfo) {
                    FinishCommitAttempt(/* notPlanned */ true);
                    return;
                }
                ReplyError(
                    NYql::NDqProto::StatusIds::UNAVAILABLE,
                    NYql::TIssuesIds::KIKIMR_TEMPORARILY_UNAVAILABLE,
                    TStringBuilder() << "Failed to plan transaction, status: " << res->GetStatus(),
                    {});
                break;

            case TEvTxProxy::TEvProposeTransactionStatus::EStatus::StatusUnknown:
            case TEvTxProxy::TEvProposeTransactionStatus::EStatus::StatusAborted:
                TxProxyMon->ClientTxStatusCoordinatorDeclined->Inc();
                ReplyError(
                    NYql::NDqProto::StatusIds::INTERNAL_ERROR,
                    NYql::TIssuesIds::KIKIMR_INTERNAL_ERROR,
                    TStringBuilder() << "Unexpected TEvProposeTransactionStatus status: " << res->GetStatus(),
                    {});
                break;
        }
    }

    void HandlePrepare(TEvPersQueue::TEvProposeTransactionResult::TPtr& ev) {
        auto& event = ev->Get()->Record;
        const ui64 tabletId = event.GetOrigin();

        YDB_LOG_DEBUG("Got ProposeTransactionResult PQ",
            {"logPrefix", this->LogPrefix},
            {"tablet", tabletId},
            {"status", NKikimrPQ::TEvProposeTransactionResult_EStatus_Name(event.GetStatus())});

        switch (event.GetStatus()) {
        case NKikimrPQ::TEvProposeTransactionResult::PREPARED:
            ProcessPreparedTopic(ev);
            return;
        default:
            HandleError(ev);
        }
    }

    void HandleCommit(TEvPersQueue::TEvProposeTransactionResult::TPtr& ev) {
        auto& event = ev->Get()->Record;
        const ui64 tabletId = event.GetOrigin();

        YDB_LOG_DEBUG("Got ProposeTransactionResult PQ",
            {"logPrefix", this->LogPrefix},
            {"tablet", tabletId},
            {"status", NKikimrPQ::TEvProposeTransactionResult_EStatus_Name(event.GetStatus())});

        switch (event.GetStatus()) {
        case NKikimrPQ::TEvProposeTransactionResult::COMPLETE:
            ProcessCompletedTopic(ev);
            return;
        default:
            HandleError(ev);
        }
    }

    static TString GetPQErrorMessage(const NKikimrPQ::TEvProposeTransactionResult& event, TStringBuf default_) {
        if (event.ErrorsSize()) {
            return event.GetErrors(0).GetReason();
        }
        return {default_.begin(), default_.end()};
    }

    void HandleError(TEvPersQueue::TEvProposeTransactionResult::TPtr& ev) {
        auto& event = ev->Get()->Record;
        switch (event.GetStatus()) {
        case NKikimrPQ::TEvProposeTransactionResult::PREPARED:
            YDB_LOG_ENSURE(false);
        case NKikimrPQ::TEvProposeTransactionResult::COMPLETE:
            YDB_LOG_ENSURE(false);
        case NKikimrPQ::TEvProposeTransactionResult::ABORTED:
            YDB_LOG_ERROR("Received ABORTED ProposeTransactionResult from pers queue.",
                {"logPrefix", this->LogPrefix},
                {"shardID", ev->Get()->Record.GetOrigin()},
                {"sink", this->SelfId()});
            ReplyError(
                NYql::NDqProto::StatusIds::ABORTED,
                NYql::TIssuesIds::KIKIMR_OPERATION_ABORTED,
                GetPQErrorMessage(event, "Aborted proposal status for PQ. "),
                {});
            return;
        case NKikimrPQ::TEvProposeTransactionResult::BAD_REQUEST:
            YDB_LOG_ERROR("Received BAD REQUEST ProposeTransactionResult from pers queue.",
                {"logPrefix", this->LogPrefix},
                {"shardID", ev->Get()->Record.GetOrigin()},
                {"sink", this->SelfId()});
            ReplyError(
                NYql::NDqProto::StatusIds::BAD_REQUEST,
                NYql::TIssuesIds::KIKIMR_BAD_REQUEST,
                GetPQErrorMessage(event, "Bad request proposal status for PQ. "),
                {});
            return;
        case NKikimrPQ::TEvProposeTransactionResult::OVERLOADED:
            YDB_LOG_ERROR("Received OVERLOADED ProposeTransactionResult from pers queue.",
                {"logPrefix", this->LogPrefix},
                {"shardID", ev->Get()->Record.GetOrigin()},
                {"sink", this->SelfId()});
            ReplyError(
                NYql::NDqProto::StatusIds::OVERLOADED,
                NYql::TIssuesIds::KIKIMR_OVERLOADED,
                GetPQErrorMessage(event, "Overloaded proposal status for PQ. "),
                {});
            return;
        case NKikimrPQ::TEvProposeTransactionResult::CANCELLED:
            YDB_LOG_ERROR("Received CANCELLED ProposeTransactionResult from pers queue.",
                {"logPrefix", this->LogPrefix},
                {"shardID", ev->Get()->Record.GetOrigin()},
                {"sink", this->SelfId()});
            ReplyError(
                NYql::NDqProto::StatusIds::CANCELLED,
                NYql::TIssuesIds::KIKIMR_OPERATION_CANCELLED,
                GetPQErrorMessage(event, "Cancelled proposal status for PQ. "),
                {});
            return;
        default:
            YDB_LOG_ERROR("Received undefined ProposeTransactionResult from pers queue.",
                {"logPrefix", this->LogPrefix},
                {"shardID", ev->Get()->Record.GetOrigin()},
                {"sink", this->SelfId()});
            ReplyError(
                NYql::NDqProto::StatusIds::INTERNAL_ERROR,
                NYql::TIssuesIds::KIKIMR_INTERNAL_ERROR,
                GetPQErrorMessage(event, "Undefined proposal status for PQ. "),
                {});
            return;
        }
    }

    void HandlePrepare(TEvDataShard::TEvProposeTransactionAttachResult::TPtr& ev) {
        // Retryable commits only reattach after proposal.
        if (CommitRetryInfo) {
            return;
        }
        const auto result = HandleAttachResult(TxManager, ev);
        if (!result) {
            return;
        }
        if (*result) {
            YDB_LOG_DEBUG("Reattached to shard.",
                {"logPrefix", this->LogPrefix},
                {"tabletId", ev->Get()->Record.GetTabletId()});
            return;
        }

        ReplyError(
            NYql::NDqProto::StatusIds::UNAVAILABLE,
            NYql::TIssuesIds::KIKIMR_TEMPORARILY_UNAVAILABLE,
            TStringBuilder()
                << "Disconnected from shard " << ev->Get()->Record.GetTabletId() << "."
                << GetPathes(ev->Get()->Record.GetTabletId()) << ".");
    }

    void HandleCommit(TEvDataShard::TEvProposeTransactionAttachResult::TPtr& ev) {
        const auto& record = ev->Get()->Record;
        const ui64 tabletId = record.GetTabletId();
        // Attach cookies start over on each attempt. A previous shard may also have retired.
        if (CommitRetryInfo && (record.GetTxId() != *TxId
                || !CommitRetryInfo->PendingShardToSubscriptionCookie.contains(tabletId)
                || !TxManager->GetReattachState(tabletId).ReattachInfo.Reattaching)) {
            return;
        }

        const auto result = HandleAttachResult(TxManager, ev);
        if (!result) {
            return;
        }
        if (*result) {
            YDB_LOG_DEBUG("Reattached to shard.",
                {"logPrefix", this->LogPrefix},
                {"tabletId", tabletId});
            return;
        }
        if (CommitRetryInfo) {
            FinishCommitShard(tabletId, /* receivedReply */ false);
            return;
        }

        ReplyError(
            NYql::NDqProto::StatusIds::UNDETERMINED,
            NYql::TIssuesIds::KIKIMR_OPERATION_STATE_UNKNOWN,
            TStringBuilder()
                << "Disconnected from shard " << tabletId << "."
                << GetPathes(tabletId) << ".");
    }

    void Handle(TEvDataShard::TEvProposeTransactionRestart::TPtr& ev) {
        if (CommitRetryInfo) {
            // Retryable commits reattach on pipe failure without advance notice of a restart.
            return;
        }
        YDB_LOG_DEBUG("Got transaction restart event",
            {"logPrefix", this->LogPrefix},
            {"tabletId", ev->Get()->Record.GetTabletId()});
        if (!HandleTransactionRestart(TxManager, ev)) {
            ReplyError(
                NYql::NDqProto::StatusIds::UNAVAILABLE,
                NYql::TIssuesIds::KIKIMR_TEMPORARILY_UNAVAILABLE,
                TStringBuilder()
                    << "Disconnected from shard " << ev->Get()->Record.GetTabletId() << "."
                    << GetPathes(ev->Get()->Record.GetTabletId()) << ".");
        }
    }

    void Handle(TEvPrivate::TEvReattachToShard::TPtr& ev) {
        const ui64 tabletId = ev->Get()->TabletId;
        ui64 subscribeCookie = 0;
        if (CommitRetryInfo) {
            const auto* subscription = CommitRetryInfo->PendingShardToSubscriptionCookie.FindPtr(tabletId);
            if (ev->Cookie != *TxId || !subscription) {
                return;
            }
            subscribeCookie = *subscription;
        }

        YDB_LOG_ENSURE(TxManager->HasShard(tabletId));
        const auto& state = TxManager->GetReattachState(tabletId);

        YDB_LOG_DEBUG("Reattach to shard",
            {"logPrefix", this->LogPrefix},
            {"tabletId", tabletId});

        YQL_ENSURE(TxId);
        Send(MakePipePerNodeCacheID(false), new TEvPipeCache::TEvForward(
            new TEvDataShard::TEvProposeTransactionAttach(tabletId, *TxId),
            tabletId, /* subscribe */ true, subscribeCookie), 0, state.Cookie, BufferWriteActorStateSpan.GetTraceId());
    }

    void Handle(TEvPipeCache::TEvDeliveryProblem::TPtr& ev) {
        YDB_LOG_WARN("TEvDeliveryProblem was received",
            {"logPrefix", this->LogPrefix},
            {"tablet", ev->Get()->TabletId});
        ReplyError(
            NYql::NDqProto::StatusIds::UNAVAILABLE,
            NYql::TIssuesIds::KIKIMR_TEMPORARILY_UNAVAILABLE,
            TStringBuilder()
                << "Failed to deliver message to tablet " << ev->Get()->TabletId << ". "
                << GetPathes(ev->Get()->TabletId) << ".",
            {});
    }

    bool TryReattach(const TEvPipeCache::TEvDeliveryProblem& problem) {
        const auto tabletId = problem.TabletId;
        if (!TxId || IsImmediateCommit
                || !TxManager->ShouldReattach(tabletId, TlsActivationContext->Now(), problem.NotDelivered)) {
            return false;
        }
        const auto delay = TxManager->GetReattachState(tabletId).ReattachInfo.Delay;
        YDB_LOG_NOTICE("Shard delivery problem detected; scheduling reattach to shard.",
            {"logPrefix", this->LogPrefix},
            {"tabletId", tabletId},
            {"reattachDelay", delay});

        Schedule(delay, NActors::NewEvent<TEvPrivate::TEvReattachToShard>(tabletId));
        return true;
    }

    void HandlePrepare(TEvPipeCache::TEvDeliveryProblem::TPtr& ev) {
        if (CommitRetryInfo) {
            const auto* subscription = CommitRetryInfo->PendingShardToSubscriptionCookie.FindPtr(ev->Get()->TabletId);
            if (subscription && *subscription == ev->Cookie) {
                // No proposal yet. There is no final decision to recover.
                FinishCommitAttempt();
            }
            return;
        }
        YDB_LOG_WARN("TEvDeliveryProblem was received",
            {"logPrefix", this->LogPrefix},
            {"tablet", ev->Get()->TabletId});

        if (TxManager->GetState(ev->Get()->TabletId) == IKqpTransactionManager::PREPARED && TryReattach(*ev->Get())) {
            return;
        }

        ReplyError(
            NYql::NDqProto::StatusIds::UNAVAILABLE,
            NYql::TIssuesIds::KIKIMR_TEMPORARILY_UNAVAILABLE,
            TStringBuilder()
                << "Failed to deliver message to tablet " << ev->Get()->TabletId
                << " during prepare phase. "
                << GetPathes(ev->Get()->TabletId) << ".",
            {});
    }

    void HandleCommit(TEvPipeCache::TEvDeliveryProblem::TPtr& ev) {
        if (CommitRetryInfo) {
            return HandleRetryableCommit(ev);
        }
        YDB_LOG_WARN("TEvDeliveryProblem was received",
            {"logPrefix", this->LogPrefix},
            {"tablet", ev->Get()->TabletId});

        if (Coordinator == ev->Get()->TabletId) {
            if (ev->Get()->NotDelivered) {
                ReplyError(
                    NYql::NDqProto::StatusIds::UNAVAILABLE,
                    NYql::TIssuesIds::KIKIMR_TEMPORARILY_UNAVAILABLE,
                    TStringBuilder()
                        << "Failed to deliver commit message to coordinator "
                        << ev->Get()->TabletId << ".",
                    {});
                return;
            }

            if (TxPlanned) {
                // Already planned
                return;
            }

            ReplyError(
                    NYql::NDqProto::StatusIds::UNDETERMINED,
                    NYql::TIssuesIds::KIKIMR_OPERATION_STATE_UNKNOWN,
                    TStringBuilder()
                        << "Transaction state unknown: lost connection to coordinator "
                        << ev->Get()->TabletId << ".",
                    {});
            return;
        }

        const auto state = TxManager->GetState(ev->Get()->TabletId);
        if (state == IKqpTransactionManager::FINISHED || state == IKqpTransactionManager::ERROR) {
            return;
        }
        if (state == IKqpTransactionManager::EXECUTING && TryReattach(*ev->Get())) {
            return;
        }

        ReplyError(
            NYql::NDqProto::StatusIds::UNDETERMINED,
            NYql::TIssuesIds::KIKIMR_OPERATION_STATE_UNKNOWN,
            TStringBuilder()
                << "Transaction state unknown: failed to deliver message to tablet "
                << ev->Get()->TabletId << ". "
                << GetPathes(ev->Get()->TabletId) << ".",
            {});
    }

    void HandleRollback(TEvPipeCache::TEvDeliveryProblem::TPtr& ev) {
        YDB_LOG_WARN("TEvDeliveryProblem was received",
            {"logPrefix", this->LogPrefix},
            {"tablet", ev->Get()->TabletId});
        if (Coordinator == ev->Get()->TabletId || (CommitRetryInfo && ev->Cookie != 0)) {
            return;
        }

        OnRolledback(ev->Get()->TabletId);
    }

    void Handle(TEvKqpBuffer::TEvTerminate::TPtr&) {
        if (!TxManager->IsRollBack()) {
            CancelProposal();
            NWilson::TTraceId rollbackTraceId = BufferWriteActorStateSpan
                ? NWilson::TTraceId(BufferWriteActorStateSpan.GetTraceId())
                : NWilson::TTraceId(LastTraceId_);
            Rollback(std::move(rollbackTraceId), /* waitForResult */ false);
        }
        PassAway();
    }

    void Handle(TEvKqpBuffer::TEvFlush::TPtr& ev) {
        ExecuterActorId = ev->Get()->ExecuterActorId;
        YDB_LOG_ENSURE(OpenInputTasks == 0);
        YQL_ENSURE(CurrentStateFunc() == &TThis::StateWrite);
        Become(&TThis::StateWaitTasks);
        UpdateTracingState({"Wait for writes", "WaitForWrites", "TKqpBufferWriteActor"}, NWilson::TTraceId(ev->TraceId));

        AfterWaitTasksState = TAfterWaitTasksState{
            .IsCommit = false,
            .TxId = 0,
            .TraceId = std::move(ev->TraceId),
        };
        Process();
    }

    void Handle(TEvKqpBuffer::TEvCommit::TPtr& ev) {
        ExecuterActorId = ev->Get()->ExecuterActorId;
        YDB_LOG_ENSURE(OpenInputTasks == 0);
        YQL_ENSURE(CurrentStateFunc() == &TThis::StateWrite);
        Become(&TThis::StateWaitTasks);
        UpdateTracingState({"Wait for writes", "WaitForWrites", "TKqpBufferWriteActor"}, NWilson::TTraceId(ev->TraceId));

        AfterWaitTasksState = TAfterWaitTasksState{
            .IsCommit = true,
            .TxId = ev->Get()->TxId,
            .TraceId = std::move(ev->TraceId),
        };
        Process();
    }

    void Handle(TEvKqpBuffer::TEvRollback::TPtr& ev) {
        ExecuterActorId = ev->Get()->ExecuterActorId;
        Rollback(std::move(ev->TraceId), /* waitForResult */ true);
    }

    void HandleRollback(TEvKqpBuffer::TEvRollback::TPtr& ev) {
        // A timeout can replace the executer while rollback is in progress.
        ExecuterActorId = ev->Get()->ExecuterActorId;
    }

    bool OnAllTasksFinished() {
        YDB_LOG_ENSURE(AfterWaitTasksState);
        YDB_LOG_ENSURE(BlockedTaskMemory == 0 && BlockedAcks.empty());
        auto afterWaitTasksState = std::move(*AfterWaitTasksState);
        AfterWaitTasksState = std::nullopt;

        for (auto* actor : LockActorsSinceLastFlush) {
            actor->Unlink();
        }
        for (auto* actor : LookupActorsSinceLastFlush) {
            actor->Unlink();
        }

        if (afterWaitTasksState.IsCommit) {
            return Commit(afterWaitTasksState.TxId, std::move(afterWaitTasksState.TraceId));
        }
        return Flush(std::move(afterWaitTasksState.TraceId));
    }

    void HandlePrepare(NKikimr::NEvents::TDataEvents::TEvWriteResult::TPtr& ev) {
        if (CommitRetryInfo && ev->Cookie != CommitRetryInfo->WriteCookie()) {
            return;
        }
        YDB_LOG_DEBUG("Recv EvWriteResult (external)",
            {"logPrefix", this->LogPrefix},
            {"shardID", ev->Get()->Record.GetOrigin()},
            {"status", NKikimrDataEvents::TEvWriteResult::EStatus_Name(ev->Get()->GetStatus())},
            {"txId", ev->Get()->Record.GetTxId()},
            {"locks", FormatLocksForLog(ev->Get()->Record.GetTxLocks())},
            {"cookie", ev->Cookie});

        TxManager->AddParticipantNode(ev->Sender.NodeId());
        if (CommitRetryInfo) {
            CountShardWriteResult(*Counters, ev->Sender.NodeId() == SelfId().NodeId());
        }

        switch (ev->Get()->GetStatus()) {
        case NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED: {
            ProcessWritePreparedShard(ev);
            return;
        }
        case NKikimrDataEvents::TEvWriteResult::STATUS_DISK_GROUP_OUT_OF_SPACE:
        case NKikimrDataEvents::TEvWriteResult::STATUS_OVERLOADED: {
            if (ev->Get()->Record.HasOverloadSubscribed()) {
                YDB_LOG_DEBUG("Shard is overloaded; waiting for overload ready notification.",
                    {"logPrefix", this->LogPrefix},
                    {"shardId", ev->Get()->Record.GetOrigin()});
                return;
            }
        }
        default:
            if (CommitRetryInfo) {
                const auto& record = ev->Get()->Record;
                ConsumeCommitAttemptResult(record);
                // During split a live shard may reject PREPARE before the new partitioning is visible.
                const bool backoff = !record.HasOverloadSubscribed()
                    && (record.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_OVERLOADED
                        || record.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_WRONG_SHARD_STATE);
                FinishCommitAttempt(/* notPlanned */ false, backoff);
                return;
            }
            if (HandleDeferredLocksBrokenOnPrepare(&ev->Get()->Record)) return;
            HandleError(ev);
        }
    }

    void HandleCommit(NKikimr::NEvents::TDataEvents::TEvWriteResult::TPtr& ev) {
        if (CommitRetryInfo) {
            return HandleRetryableCommit(ev);
        }
        YDB_LOG_DEBUG("Recv EvWriteResult (external)",
            {"logPrefix", this->LogPrefix},
            {"shardID", ev->Get()->Record.GetOrigin()},
            {"status", NKikimrDataEvents::TEvWriteResult::EStatus_Name(ev->Get()->GetStatus())},
            {"txId", ev->Get()->Record.GetTxId()},
            {"locks", FormatLocksForLog(ev->Get()->Record.GetTxLocks())},
            {"cookie", ev->Cookie});

        TxManager->AddParticipantNode(ev->Sender.NodeId());

        switch (ev->Get()->GetStatus()) {
        case NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED: {
            ProcessWriteCompletedShard(ev);
            return;
        }
        case NKikimrDataEvents::TEvWriteResult::STATUS_DISK_GROUP_OUT_OF_SPACE:
        case NKikimrDataEvents::TEvWriteResult::STATUS_OVERLOADED: {
            if (ev->Get()->Record.HasOverloadSubscribed()) {
                YDB_LOG_DEBUG("Shard is overloaded; waiting for overload ready notification.",
                    {"logPrefix", this->LogPrefix},
                    {"shardId", ev->Get()->Record.GetOrigin()});
                return;
            }
        }
        default:
            if (HandleDeferredLocksBrokenOnCommit(ev->Get()->Record)) return;
            HandleError(ev);
        }
    }

    void HandleRollback(NKikimr::NEvents::TDataEvents::TEvWriteResult::TPtr& ev) {
        YDB_LOG_DEBUG("Recv EvWriteResult (external)",
            {"logPrefix", this->LogPrefix},
            {"shardID", ev->Get()->Record.GetOrigin()},
            {"status", NKikimrDataEvents::TEvWriteResult::EStatus_Name(ev->Get()->GetStatus())},
            {"txId", ev->Get()->Record.GetTxId()},
            {"locks", FormatLocksForLog(ev->Get()->Record.GetTxLocks())},
            {"cookie", ev->Cookie});

        TxManager->AddParticipantNode(ev->Sender.NodeId());

        if (RollbackMessageCookie == ev->Cookie
                || (!CommitRetryInfo && ev->Get()->GetStatus() != NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED)) {
            OnRolledback(ev->Get()->Record.GetOrigin());
        }
    }

    void OnOverloadReady(const ui64 shardId, const ui64 seqNo) {
        if (CommitRetryInfo && !IsImmediateCommit && CurrentStateFunc() != &TThis::StatePrepare) {
            return;
        }
        const auto& subscriptions = CommitRetryInfo
            ? CommitRetryInfo->PendingShardToSubscriptionCookie : ExternalShardIdToOverloadSeqNo;
        if (const auto* current = subscriptions.FindPtr(shardId); current && *current == seqNo) {
            YDB_LOG_DEBUG("Retry Overloaded",
                {"logPrefix", this->LogPrefix},
                {"shardID", shardId});
            if (CommitRetryInfo && IsImmediateCommit) {
                // Ready alone proves this send was rejected, even if its reply is still in flight.
                TxManager->MarkCommitAttemptNotPlanned(0);
            }
            SendToExternalShard(shardId, IsImmediateCommit, false);
        }
    }

    void Handle(TEvDataShard::TEvOverloadReady::TPtr& ev) {
        auto& record = ev->Get()->Record;
        const ui64 shardId = record.GetTabletID();
        const ui64 seqNo = record.GetSeqNo();

        OnOverloadReady(shardId, seqNo);
    }

    void HandlePrepare(TEvColumnShard::TEvOverloadReady::TPtr& ev) {
        auto& record = ev->Get()->Record;
        const ui64 shardId = record.GetTabletID();
        const ui64 seqNo = record.GetSeqNo();

        OnOverloadReady(shardId, seqNo);
    }

    void HandleError(NKikimr::NEvents::TDataEvents::TEvWriteResult::TPtr& ev) {
        auto getIssues = [&ev]() {
            NYql::TIssues issues;
            NYql::IssuesFromMessage(ev->Get()->Record.GetIssues(), issues);
            return issues;
        };

        switch (ev->Get()->GetStatus()) {
        case NKikimrDataEvents::TEvWriteResult::STATUS_UNSPECIFIED: {
            YDB_LOG_ERROR("Received external EvWriteResult with unspecified status.",
                {"logPrefix", this->LogPrefix},
                {"shardID", ev->Get()->Record.GetOrigin()},
                {"sink", this->SelfId()},
                {"issues", getIssues().ToOneLineString()});
            TxManager->SetError(ev->Get()->Record.GetOrigin());
            ReplyError(
                NYql::NDqProto::StatusIds::UNSPECIFIED,
                NYql::TIssuesIds::DEFAULT_ERROR,
                TStringBuilder() << "Unspecified error. " << GetPathes(ev->Get()->Record.GetOrigin()) << ". "
                    << getIssues().ToOneLineString(),
                getIssues());
            return;
        }
        case NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED:
        case NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED:
            YDB_LOG_ENSURE(false);
        case NKikimrDataEvents::TEvWriteResult::STATUS_ABORTED_NOT_FATAL:
        case NKikimrDataEvents::TEvWriteResult::STATUS_UNDETERMINED: {
            const auto status = NEvWrite::NErrorCodes::TOperator::GetStatusInfo(ev->Get()->GetStatus());
            YDB_LOG_ENSURE(status.IsSuccess());
            TxManager->SetError(ev->Get()->Record.GetOrigin());
            ReplyError(NYql::NDq::YdbStatusToDqStatus(status->GetYdbStatusCode()),
                status->GetIssueCode(), status->GetIssueGeneralText(), getIssues());
            return;
        }
        case NKikimrDataEvents::TEvWriteResult::STATUS_ABORTED: {
            YDB_LOG_ERROR("Received external EvWriteResult with aborted status.",
                {"logPrefix", this->LogPrefix},
                {"shardID", ev->Get()->Record.GetOrigin()},
                {"sink", this->SelfId()},
                {"issues", getIssues().ToOneLineString()});
            TxManager->SetError(ev->Get()->Record.GetOrigin());
            ReplyError(
                NYql::NDqProto::StatusIds::ABORTED,
                NYql::TIssuesIds::KIKIMR_OPERATION_ABORTED,
                TStringBuilder() << "Operation aborted.",
                getIssues());
            return;
        }
        case NKikimrDataEvents::TEvWriteResult::STATUS_WRONG_SHARD_STATE: {
            YDB_LOG_ERROR("Received external EvWriteResult with wrong shard state.",
                {"logPrefix", this->LogPrefix},
                {"shardID", ev->Get()->Record.GetOrigin()},
                {"sink", this->SelfId()},
                {"issues", getIssues().ToOneLineString()});
            TxManager->SetError(ev->Get()->Record.GetOrigin());
            ReplyError(
                NYql::NDqProto::StatusIds::UNAVAILABLE,
                NYql::TIssuesIds::KIKIMR_TEMPORARILY_UNAVAILABLE,
                TStringBuilder() << "Wrong shard state. " << GetPathes(ev->Get()->Record.GetOrigin()) << ".",
                getIssues());
            return;
        }
        case NKikimrDataEvents::TEvWriteResult::STATUS_INTERNAL_ERROR: {
            YDB_LOG_ERROR("Received external EvWriteResult with internal error.",
                {"logPrefix", this->LogPrefix},
                {"shardID", ev->Get()->Record.GetOrigin()},
                {"sink", this->SelfId()},
                {"issues", getIssues().ToOneLineString()});
            TxManager->SetError(ev->Get()->Record.GetOrigin());
            ReplyError(
                NYql::NDqProto::StatusIds::INTERNAL_ERROR,
                NYql::TIssuesIds::KIKIMR_INTERNAL_ERROR,
                TStringBuilder() << "Internal error while executing transaction.",
                getIssues());
            return;
        }
        case NKikimrDataEvents::TEvWriteResult::STATUS_DATABASE_DISK_SPACE_QUOTA_EXCEEDED:
        case NKikimrDataEvents::TEvWriteResult::STATUS_DATABASE_STORAGE_SPACE_EXHAUSTED: {
            const auto statusInfo = NEvWrite::NErrorCodes::TOperator::GetStatusInfo(ev->Get()->GetStatus()).DetachResult();
            YDB_LOG_ERROR("Received external EvWriteResult with a database space error.",
                {"logPrefix", this->LogPrefix},
                {"shardID", ev->Get()->Record.GetOrigin()},
                {"sink", this->SelfId()},
                {"issues", getIssues().ToOneLineString()});
            TxManager->SetError(ev->Get()->Record.GetOrigin());
            ReplyError(
                NYql::NDqProto::StatusIds::UNAVAILABLE,
                statusInfo.GetIssueCode(),
                TStringBuilder() << statusInfo.GetIssueGeneralText() << ". " << GetPathes(ev->Get()->Record.GetOrigin()) << ".",
                getIssues());
            return;
        }
        case NKikimrDataEvents::TEvWriteResult::STATUS_DISK_GROUP_OUT_OF_SPACE: {
            YDB_LOG_WARN("Received external EvWriteResult with disk group out of space status.",
                {"logPrefix", this->LogPrefix},
                {"shardID", ev->Get()->Record.GetOrigin()},
                {"sink", this->SelfId()},
                {"issues", getIssues().ToOneLineString()});
            TxManager->SetError(ev->Get()->Record.GetOrigin());
            ReplyError(
                NYql::NDqProto::StatusIds::UNAVAILABLE,
                NYql::TIssuesIds::KIKIMR_DISK_GROUP_OUT_OF_SPACE,
                TStringBuilder() << "Tablet " << ev->Get()->Record.GetOrigin() << " is out of space. "
                    << GetPathes(ev->Get()->Record.GetOrigin()) << ".",
                getIssues());
            return;
        }
        case NKikimrDataEvents::TEvWriteResult::STATUS_OVERLOADED: {
            YDB_LOG_WARN("Received external EvWriteResult with overloaded status.",
                {"logPrefix", this->LogPrefix},
                {"shardID", ev->Get()->Record.GetOrigin()},
                {"sink", this->SelfId()},
                {"issues", getIssues().ToOneLineString()});
            TxManager->SetError(ev->Get()->Record.GetOrigin());
            ReplyError(
                NYql::NDqProto::StatusIds::OVERLOADED,
                NYql::TIssuesIds::KIKIMR_OVERLOADED,
                TStringBuilder() << "Kikimr cluster or one of its subsystems is overloaded."
                    << " Tablet " << ev->Get()->Record.GetOrigin() << " is overloaded."
                    << " " << GetPathes(ev->Get()->Record.GetOrigin()) << ".",
                getIssues());
            return;
        }
        case NKikimrDataEvents::TEvWriteResult::STATUS_CANCELLED: {
            YDB_LOG_ERROR("Received external EvWriteResult with cancelled status.",
                {"logPrefix", this->LogPrefix},
                {"shardID", ev->Get()->Record.GetOrigin()},
                {"sink", this->SelfId()},
                {"issues", getIssues().ToOneLineString()});
            TxManager->SetError(ev->Get()->Record.GetOrigin());
            ReplyError(
                NYql::NDqProto::StatusIds::CANCELLED,
                NYql::TIssuesIds::KIKIMR_OPERATION_CANCELLED,
                TStringBuilder() << "Operation cancelled.",
                getIssues());
            return;
        }
        case NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST: {
            YDB_LOG_ERROR("Received external EvWriteResult with bad request status.",
                {"logPrefix", this->LogPrefix},
                {"shardID", ev->Get()->Record.GetOrigin()},
                {"sink", this->SelfId()},
                {"issues", getIssues().ToOneLineString()});
            TxManager->SetError(ev->Get()->Record.GetOrigin());
            ReplyError(
                NYql::NDqProto::StatusIds::BAD_REQUEST,
                NYql::TIssuesIds::KIKIMR_BAD_REQUEST,
                TStringBuilder() << "Bad request. " << GetPathes(ev->Get()->Record.GetOrigin()) << ".",
                getIssues());
            return;
        }
        case NKikimrDataEvents::TEvWriteResult::STATUS_SCHEME_CHANGED: {
            YDB_LOG_ERROR("Received external EvWriteResult with scheme changed status.",
                {"logPrefix", this->LogPrefix},
                {"shardID", ev->Get()->Record.GetOrigin()},
                {"sink", this->SelfId()},
                {"issues", getIssues().ToOneLineString()});
            TxManager->SetError(ev->Get()->Record.GetOrigin());
            ReplyError(
                NYql::NDqProto::StatusIds::SCHEME_ERROR,
                NYql::TIssuesIds::KIKIMR_SCHEME_MISMATCH,
                TStringBuilder() << "Scheme changed. " << GetPathes(ev->Get()->Record.GetOrigin()) << ".",
                getIssues());
            return;
        }
        case NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN: {
            YDB_LOG_ERROR("Received external EvWriteResult with locks broken status.",
                {"logPrefix", this->LogPrefix},
                {"shardID", ev->Get()->Record.GetOrigin()},
                {"sink", this->SelfId()},
                {"issues", getIssues().ToOneLineString()});
            if (CurrentStateFunc() == &TThis::StateCommit && PendingCommitShards > 0) {
                --PendingCommitShards;
            }
            CollectTliStats(ev->Get()->Record);
            TxManager->BreakLock(ev->Get()->Record.GetOrigin());
            YQL_ENSURE(TxManager->BrokenLocks());
            SetVictimQuerySpanIdFromBrokenLocks(ev->Get()->Record.GetOrigin(), ev->Get()->Record.GetTxLocks(), TxManager);
            if (TryDeferLocksBrokenError(ev->Get()->Record.GetOrigin(), MakeLockIssues(TxManager, getIssues()))) {
                return;
            }
            TxManager->SetError(ev->Get()->Record.GetOrigin());
            ReplyError(NYql::NDqProto::StatusIds::ABORTED, MakeLockIssues(TxManager, getIssues()));
            return;
        }
        case NKikimrDataEvents::TEvWriteResult::STATUS_CONSTRAINT_VIOLATION: {
            YDB_LOG_ERROR("Received external EvWriteResult with constraint violation.",
                {"logPrefix", this->LogPrefix},
                {"shardID", ev->Get()->Record.GetOrigin()},
                {"sink", this->SelfId()},
                {"issues", getIssues().ToOneLineString()});
            TxManager->SetError(ev->Get()->Record.GetOrigin());
            ReplyError(
                NYql::NDqProto::StatusIds::PRECONDITION_FAILED,
                NYql::TIssuesIds::KIKIMR_CONSTRAINT_VIOLATION,
                TStringBuilder() << "Constraint violated. " << GetPathes(ev->Get()->Record.GetOrigin()) << ".",
                getIssues());
            return;
        }
        }
    }

    void OnMessageReceived(const ui64 shardId) {
        if (auto it = SendTime.find(shardId); it != std::end(SendTime)) {
            Counters->WriteActorWritesLatencyHistogram->Collect((TInstant::Now() - it->second).MicroSeconds());
            SendTime.erase(it);
        }
    }

    void OnOperationFinished(NMonitoring::THistogramPtr latencyHistogramUs) {
        latencyHistogramUs->Collect((TInstant::Now() - OperationStartTime).MicroSeconds());
    }

    void ProcessPreparedTopic(TEvPersQueue::TEvProposeTransactionResult::TPtr& ev) {
        OnMessageReceived(ev->Get()->Record.GetOrigin());
        YDB_LOG_DEBUG("Got propose prepared result",
            {"logPrefix", this->LogPrefix},
            {"txId", ev->Get()->Record.GetTxId()},
            {"tabletId", ev->Get()->Record.GetOrigin()},
            {"cookie", ev->Cookie});

        const auto& record = ev->Get()->Record;
        IKqpTransactionManager::TPrepareResult preparedInfo;
        preparedInfo.ShardId = record.GetOrigin();
        preparedInfo.MinStep = record.GetMinStep();
        preparedInfo.MaxStep = record.GetMaxStep();

        preparedInfo.Coordinator = 0;
        if (record.DomainCoordinatorsSize()) {
            auto domainCoordinators = TCoordinators(TVector<ui64>(record.GetDomainCoordinators().begin(),
                                                                  record.GetDomainCoordinators().end()));
            preparedInfo.Coordinator = domainCoordinators.Select(*TxId);
        }

        OnPrepared(std::move(preparedInfo), 0);
    }

    void ProcessCompletedTopic(TEvPersQueue::TEvProposeTransactionResult::TPtr& ev) {
        NKikimrPQ::TEvProposeTransactionResult& event = ev->Get()->Record;

        OnMessageReceived(event.GetOrigin());
        YDB_LOG_DEBUG("Got propose completed result topic",
            {"logPrefix", this->LogPrefix},
            {"tablet", event.GetOrigin()},
            {"status", NKikimrPQ::TEvProposeTransactionResult_EStatus_Name(event.GetStatus())});

        OnCommitted(event.GetOrigin(), 0, std::nullopt);
    }

    void ProcessWritePreparedShard(NKikimr::NEvents::TDataEvents::TEvWriteResult::TPtr& ev) {
        OnMessageReceived(ev->Get()->Record.GetOrigin());
        YDB_LOG_DEBUG("Got prepared result",
            {"logPrefix", this->LogPrefix},
            {"txId", ev->Get()->Record.GetTxId()},
            {"tabletId", ev->Get()->Record.GetOrigin()},
            {"cookie", ev->Cookie});

        CollectTliStats(ev->Get()->Record);

        const auto& record = ev->Get()->Record;
        IKqpTransactionManager::TPrepareResult preparedInfo;
        preparedInfo.ShardId = record.GetOrigin();
        preparedInfo.MinStep = record.GetMinStep();
        preparedInfo.MaxStep = record.GetMaxStep();

        preparedInfo.Coordinator = 0;
        if (record.DomainCoordinatorsSize()) {
            auto domainCoordinators = TCoordinators(TVector<ui64>(record.GetDomainCoordinators().begin(),
                                                                  record.GetDomainCoordinators().end()));
            preparedInfo.Coordinator = domainCoordinators.Select(*TxId);
        }

        OnPrepared(std::move(preparedInfo), 0);
    }

    void ProcessWriteCompletedShard(NKikimr::NEvents::TDataEvents::TEvWriteResult::TPtr& ev) {
        OnMessageReceived(ev->Get()->Record.GetOrigin());

        YDB_LOG_DEBUG("Got completed result",
            {"logPrefix", this->LogPrefix},
            {"txId", ev->Get()->Record.GetTxId()},
            {"tabletId", ev->Get()->Record.GetOrigin()},
            {"cookie", ev->Cookie},
            {"locks", FormatLocksForLog(ev->Get()->Record.GetTxLocks())});

        CollectTliStats(ev->Get()->Record);

        OnCommitted(ev->Get()->Record.GetOrigin(), 0, ExtractCommitTimestamp(ev->Get()->Record));
    }

    void OnWriterChanged(TKqpTableWriteActor& writer, bool needsFlush) override {
        WritersMemory += writer.TakeMemoryDelta();
        YDB_LOG_ENSURE(WritersMemory >= 0);
        if (needsFlush) {
            WritersToFlush.insert(&writer);
        }
    }

    bool OnReady(TKqpTableWriteActor& writer) override {
        if (CurrentStateFunc() == &TThis::StateError || CurrentStateFunc() == &TThis::StateRollback) {
            return false;
        }
        if (CurrentStateFunc() != &TThis::StateFlush || !PendingFlushWriters) {
            const auto owner = TasksPlanner.GetPathOwner(writer.GetTableId().PathId);
            if (owner) {
                WriteTasks.at(*owner).OnWriterReady(writer);
            }
            return Process(owner);
        }
        // Re-resolving may move data to several new shards and change its accounted size.
        if (!EnableStreamWrite && !CheckBufferLimit(GetTotalFreeSpace())) {
            return false;
        }
        YDB_LOG_ENSURE(writer.IsReady());
        if (IsFlushParticipant(writer)) {
            writer.FlushBuffers();
            if (!writer.FlushToShards(/*limitPayload=*/!TxId)) {
                return false;
            }
        }
        return UpdateFlushProgress(writer);
    }

    void OnPrepared(IKqpTransactionManager::TPrepareResult&& preparedInfo, ui64) override {
        if (HandleDeferredLocksBrokenOnPrepare()) return;
        if (!preparedInfo.Coordinator || (TxManager->GetCoordinator() && preparedInfo.Coordinator != TxManager->GetCoordinator())) {
            YDB_LOG_ERROR("Handle TEvWriteResult: unable to select coordinator. Tx canceled, previously selected coordinator selected at propose",
                {"logPrefix", this->LogPrefix},
                {"actorId", SelfId()},
                {"coordinator", TxManager->GetCoordinator()},
                {"result", preparedInfo.Coordinator});

            TxProxyMon->TxResultAborted->Inc();
            ReplyError(NYql::NDqProto::StatusIds::CANCELLED,
                NKikimrIssues::TIssuesIds::TX_DECLINED_IMPLICIT_COORDINATOR,
                "Unable to choose coordinator.");
            return;
        }
        const auto shardId = preparedInfo.ShardId;
        const bool prepared = TxManager->ConsumePrepareTransactionResult(std::move(preparedInfo));
        CommitPhase.Acknowledge(shardId, prepared);
        if (!prepared) {
            // Prepare() already submitted the final writes. Overload and reattach
            // handlers resume the affected shard independently of other replies.
            return;
        }
        OnOperationFinished(Counters->BufferActorPrepareLatencyHistogram);
        TxManager->StartExecute();
        YDB_LOG_ENSURE(GetTotalMemory() == 0);
        CommitPhase.End(Ydb::StatusIds::SUCCESS);
        DistributedCommit();
    }

    void OnCommitted(ui64 shardId, ui64, std::optional<TCommitTimestamp> writeResultTimestamp) override {
        if (CommitTimestamp && writeResultTimestamp) {
            YDB_LOG_ENSURE(CommitTimestamp->PlanStep == writeResultTimestamp->PlanStep,
                {"reason", "commit timestamp PlanStep mismatch"},
                {"coordinator", CommitTimestamp->PlanStep},
                {"writeResult", writeResultTimestamp->PlanStep},
                {"shardId", shardId});
            YDB_LOG_ENSURE(CommitTimestamp->TxId == writeResultTimestamp->TxId,
                {"reason", "commit timestamp TxId mismatch"},
                {"coordinator", CommitTimestamp->TxId},
                {"writeResult", writeResultTimestamp->TxId},
                {"shardId", shardId});
        }
        if (PendingCommitShards > 0) {
            --PendingCommitShards;
        }
        const bool committed = TxManager->ConsumeCommitResult(shardId);
        CommitPhase.Acknowledge(shardId, committed);
        if (committed) {
            if (FlushDeferredLocksBrokenIfPending()) return;
            if (TxManager->GetIsolationLevel() == NKqpProto::ISOLATION_LEVEL_STRICT_SERIALIZABLE) {
                YDB_LOG_ENSURE(CommitTimestamp.has_value());
            }
            ReplyCommitted();
            return;
        }
        // Fallback: when a shard error arrived via OnError (without shardId),
        // ConsumeCommitResult was never called for that shard, so the condition
        // above may never become true.  Flush the deferred error once all
        // expected commit responses have been received.
        if (PendingCommitShards == 0) {
            FlushDeferredLocksBrokenIfPending();
        }
    }

    void ReplyCommitted() {
        YDB_LOG_DEBUG("Committed",
            {"logPrefix", this->LogPrefix},
            {"txId", TxId.value_or(0)});
        OnOperationFinished(Counters->BufferActorCommitLatencyHistogram);
        CommitPhase.End(Ydb::StatusIds::SUCCESS);
        EndQueryTraceSpan(BufferWriteActorStateSpan, Ydb::StatusIds::SUCCESS);
        Send<ESendingType::Tail>(ExecuterActorId, NActors::NewEvent<TEvKqpBuffer::TEvResult>(
            BuildStats(),
            std::move(CommitTimestamp)
        ));
        ExecuterActorId = {};
        YDB_LOG_ENSURE(GetTotalMemory() == 0);
        PassAway();
    }

    void OnRolledback(ui64 shardId) {
        if (TxManager->ConsumeRollbackResult(shardId)) {
            OnRollbackFinished();
        }
    }

    void OnRollbackFinished() {
        YDB_LOG_DEBUG("RolledBack",
            {"logPrefix", this->LogPrefix},
            {"txId", TxId.value_or(0)});
        OnOperationFinished(Counters->BufferActorRollbackLatencyHistogram);
        EndQueryTraceSpan(BufferWriteActorStateSpan, Ydb::StatusIds::SUCCESS);
        Send<ESendingType::Tail>(ExecuterActorId, NActors::NewEvent<TEvKqpBuffer::TEvResult>(
            BuildStats()
        ));
        ExecuterActorId = {};
        PassAway();
    }

    void OnMessageAcknowledged(TKqpTableWriteActor& writer, ui64 shardId,
            const IShardedWriteController::TMessageAcknowledgedResult& result) override {
        if (CurrentStateFunc() != &TThis::StateFlush || !PendingFlushWriters) {
            // The first ACK can relieve memory pressure. Finish the previously selected
            // flush even if the buffer now has room for more incoming data.
            if (result.HasNextData && !writer.SendDataToShard(shardId)) {
                return;
            }
            Process();
            return;
        }
        // PopBatches has reset send attempts on this shard. Other shards acquired no new work.
        if (PendingFlushWriters->contains(&writer)) {
            if (result.AllShardQueuesEmpty) {
                // Check the serializers once, after the last shard ACK for this writer.
                UpdateFlushProgress(writer);
                return;
            }
            if (!result.IsShardEmpty && !writer.SendDataToShard(shardId)) {
                return;
            }
        }
        ProcessAckQueue();
    }

    bool UpdateFlushProgress(const TKqpTableWriteActor& writer) {
        if (IsFlushParticipant(writer) && !writer.IsFlushComplete()) {
            PendingFlushWriters->insert(&writer);
        } else {
            PendingFlushWriters->erase(&writer);
        }
        ProcessAckQueue();
        if (PendingFlushWriters->empty()) {
            return OnFlushed();
        }
        return true;
    }

    bool OnFlushed() {
        YQL_ENSURE(CurrentStateFunc() == &TThis::StateFlush);
        YDB_LOG_ENSURE(PendingFlushWriters && PendingFlushWriters->empty());
        PendingFlushWriters.reset();
        CommitPhase.End(Ydb::StatusIds::SUCCESS);
        if (!TxId) {
            EndQueryTraceSpan(BufferWriteActorStateSpan, Ydb::StatusIds::SUCCESS);
            BufferWriteActorStateSpan = {};
        }
        OnOperationFinished(Counters->BufferActorFlushLatencyHistogram);

        for (auto* actor : WritersSinceLastFlush) {
            YDB_LOG_ENSURE(TxId || actor->IsEmpty());
            if (actor->IsEmpty()) {
                actor->CleanupClosedTokens();
            }
            if (!TxId) {
                actor->Unlink();
                actor->SetParentTraceId({});
            }

            YDB_LOG_ENSURE(!actor->FlushBeforeCommit());
        }

        if (TxId) {
            // The final ordinary ACK may have changed the transaction's participants.
            return StartCommit(*TxId, CanCommitImmediately());
        }
        YDB_LOG_ENSURE(TasksPlanner.IsEmpty());
        Become(&TKqpBufferWriteActor::StateWrite);

        Send<ESendingType::Tail>(ExecuterActorId, NActors::NewEvent<TEvKqpBuffer::TEvResult>(
            BuildStats(/*onlySinceLastFlush=*/true)
        ));
        WritersSinceLastFlush = {};
        LockActorsSinceLastFlush = {};
        LookupActorsSinceLastFlush = {};
        ExecuterActorId = {};
        YDB_LOG_ENSURE(GetTotalMemory() == 0);
        return true;
    }

    void OnLookupTaskFinished(ui64 cookie, const TPathId& pathId) override {
        if (CurrentStateFunc() == &TThis::StateError || CurrentStateFunc() == &TThis::StateRollback) {
            return;
        }
        WriteTasks.at(cookie).OnLookupFinished(pathId);
        Process(cookie);
    }

    // --- TLI (Transaction Lineage Information) helpers ---
    // Collect lock-breaking stats from a shard response for TLI attribution.
    void CollectTliStats(const NKikimrDataEvents::TEvWriteResult& record) {
        if (record.HasTxStats()) {
            const auto& txStats = record.GetTxStats();
            LocksBrokenAsBreaker += txStats.GetLocksBrokenAsBreaker();
            LocksBrokenAsVictim += txStats.GetLocksBrokenAsVictim();
            for (ui64 id : txStats.GetBreakerQuerySpanIds()) {
                BreakerQuerySpanIds.push_back(id);
            }
            for (size_t i = 0; i < static_cast<size_t>(txStats.DeferredBreakerQuerySpanIdsSize()); ++i) {
                DeferredBreakerQuerySpanIds.push_back(txStats.GetDeferredBreakerQuerySpanIds(i));
                DeferredBreakerNodeIds.push_back(
                    i < static_cast<size_t>(txStats.DeferredBreakerNodeIdsSize()) ? txStats.GetDeferredBreakerNodeIds(i) : 0u);
            }
        }
    }

    // Defer a LOCKS_BROKEN error during distributed prepare/commit so remaining
    // shards can respond with their TxStats (breaker TLI info) before the error
    // is sent to the session actor.  Returns true if the error was deferred.
    bool TryDeferLocksBrokenError(ui64 shardId, NYql::TIssues&& issues) {
        if (IsImmediateCommit || PendingLocksBrokenError) {
            return false;
        }
        if (!IS_INFO_LOG_ENABLED(NKikimrServices::TLI)) {
            return false;
        }
        PendingLocksBrokenError.emplace(NYql::NDqProto::StatusIds::ABORTED, std::move(issues));
        if (CurrentStateFunc() == &TThis::StateCommit) {
            if (TxManager->ConsumeCommitResult(shardId)) {
                FlushPendingLocksBrokenError();
            }
            return true;
        }
        if (CurrentStateFunc() == &TThis::StatePrepare) {
            if (PendingPrepareShards == 0) {
                FlushPendingLocksBrokenError();
            }
            return true;
        }
        PendingLocksBrokenError.reset();
        return false;
    }

    // Account for a prepare-phase shard response and, when a deferred
    // LOCKS_BROKEN error exists, check whether all shards have responded.
    // The decrement is unconditional so that PREPARED responses arriving
    // before the first LOCKS_BROKEN are counted correctly (otherwise the
    // counter would never reach 0 and the actor would hang).
    bool HandleDeferredLocksBrokenOnPrepare(const NKikimrDataEvents::TEvWriteResult* record = nullptr) {
        if (PendingPrepareShards > 0) {
            --PendingPrepareShards;
        }
        if (!PendingLocksBrokenError) return false;
        if (record) CollectTliStats(*record);
        if (PendingPrepareShards == 0) {
            FlushPendingLocksBrokenError();
        }
        return true;
    }

    bool HandleDeferredLocksBrokenOnCommit(const NKikimrDataEvents::TEvWriteResult& record) {
        if (!PendingLocksBrokenError) return false;
        if (PendingCommitShards > 0) {
            --PendingCommitShards;
        }
        CollectTliStats(record);
        if (TxManager->ConsumeCommitResult(record.GetOrigin())) {
            FlushPendingLocksBrokenError();
        } else if (PendingCommitShards == 0) {
            FlushPendingLocksBrokenError();
        }
        return true;
    }

    // Flush a deferred LOCKS_BROKEN error if one is pending.
    bool FlushDeferredLocksBrokenIfPending() {
        if (!PendingLocksBrokenError) return false;
        FlushPendingLocksBrokenError();
        return true;
    }

    void FlushPendingLocksBrokenError() {
        Y_ABORT_UNLESS(PendingLocksBrokenError);
        auto error = std::move(*PendingLocksBrokenError);
        PendingLocksBrokenError.reset();
        PendingPrepareShards = 0;
        PendingCommitShards = 0;
        ReplyErrorImpl(error.first, std::move(error.second));
    }

    // Common accounting for non-success shard replies while a deferred
    // LOCKS_BROKEN error may already be pending.
    bool HandlePendingLocksBrokenErrorOnShardFailure(std::optional<ui64> commitShardId = std::nullopt) {
        if (CurrentStateFunc() == &TThis::StateCommit && PendingCommitShards > 0) {
            --PendingCommitShards;
        }
        if (!PendingLocksBrokenError) {
            return false;
        }

        if (CurrentStateFunc() == &TThis::StateCommit) {
            const bool commitConsumed = commitShardId && TxManager->ConsumeCommitResult(*commitShardId);
            if (commitConsumed || PendingCommitShards == 0) {
                FlushPendingLocksBrokenError();
            }
        } else if (CurrentStateFunc() == &TThis::StatePrepare) {
            if (PendingPrepareShards > 0) {
                --PendingPrepareShards;
            }
            if (PendingPrepareShards == 0) {
                FlushPendingLocksBrokenError();
            }
        }

        return true;
    }
    // --- End TLI helpers ---

    void OnLocksBrokenError(ui64 shardId, NYql::NDqProto::StatusIds::StatusCode statusCode, NYql::TIssues&& issues) override {
        if (HandlePendingLocksBrokenErrorOnShardFailure(shardId)) {
            return;
        }
        if (CurrentStateFunc() == &TThis::StatePrepare && PendingPrepareShards > 0) {
            --PendingPrepareShards;
        }
        if (TryDeferLocksBrokenError(shardId, std::move(issues))) return;
        TxManager->SetError(shardId);
        ReplyError(statusCode, std::move(issues));
    }

    void OnError(NYql::NDqProto::StatusIds::StatusCode statusCode, NYql::EYqlIssueCode id, const TString& message, const NYql::TIssues& subIssues) override {
        if (HandlePendingLocksBrokenErrorOnShardFailure()) {
            return;
        }
        ReplyError(statusCode, id, message, subIssues);
    }

    void OnError(NYql::NDqProto::StatusIds::StatusCode statusCode, NYql::TIssues&& issues) override {
        if (HandlePendingLocksBrokenErrorOnShardFailure()) {
            return;
        }
        ReplyError(statusCode, std::move(issues));
    }

    void OnLookupError(
            NYql::NDqProto::StatusIds::StatusCode statusCode,
            NYql::EYqlIssueCode id,
            const TString& message,
            const NYql::TIssues& subIssues) override {
        ReplyError(statusCode, id, message, subIssues);
    }

    static NYql::TIssues MakeErrorIssues(auto id, const TString& message, const NYql::TIssues& subIssues) {
        NYql::TIssue issue(message);
        SetIssueCode(id, issue);
        for (const auto& i : subIssues) {
            issue.AddSubIssue(MakeIntrusive<NYql::TIssue>(i));
        }

        NYql::TIssues issues;
        issues.AddIssue(std::move(issue));
        return issues;
    }

    void ReplyError(NYql::NDqProto::StatusIds::StatusCode statusCode, auto id, const TString& message, const NYql::TIssues& subIssues = {}) {
        BufferWriteActorStateSpan.EndError(message);
        ReplyErrorImpl(statusCode, MakeErrorIssues(id, message, subIssues));
    }

    void ReplyError(NYql::NDqProto::StatusIds::StatusCode statusCode, NYql::TIssues&& issues) {
        BufferWriteActorStateSpan.EndError(issues.ToOneLineString());
        ReplyErrorImpl(statusCode, std::move(issues));
    }

    void StartCommitPhase(const TQueryTraceSpanDescription& description) {
        CommitPhase.Start(BufferWriteActorStateSpan, description, [this] { return CountParticipatingShards(); });
    }

    void UpdateTracingState(const TQueryTraceSpanDescription& description, NWilson::TTraceId traceId,
            ui8 verbosity = TWilsonKqp::BufferWriteActorState, bool allWriters = false) {
        if (!traceId) {
            return;
        }
        CommitPhase.End(Ydb::StatusIds::SUCCESS);
        EndQueryTraceSpan(BufferWriteActorStateSpan, Ydb::StatusIds::SUCCESS);
        BufferWriteActorStateSpan = MakeQueryPhaseTraceSpan(verbosity, std::move(traceId),
            description, NWilson::EFlags::AUTO_END);
        LastTraceId_ = BufferWriteActorStateSpan.GetTraceId();
        if (allWriters) {
            ForEachWriteActor([&](TKqpTableWriteActor* actor, const TActorId) {
                actor->SetParentTraceId(NWilson::TTraceId(LastTraceId_));
            });
        } else {
            for (auto* actor : WritersSinceLastFlush) {
                actor->SetParentTraceId(NWilson::TTraceId(LastTraceId_));
            }
        }
    }

    void ReplyErrorImpl(NYql::NDqProto::StatusIds::StatusCode statusCode, NYql::TIssues&& issues) {
        if (CommitRetryInfo) {
            // A local failure (e.g. resolving a dropped table) cannot rule out a prior commit.
            if (statusCode != NYql::NDqProto::StatusIds::UNDETERMINED
                    && TxManager->GetCommitRetryResult().State == IKqpTransactionManager::ECommitRetryState::UNDETERMINED) {
                statusCode = NYql::NDqProto::StatusIds::UNDETERMINED;
                issues = MakeErrorIssues(NYql::TIssuesIds::KIKIMR_OPERATION_STATE_UNKNOWN,
                    "Transaction outcome is unknown. A previous attempt may have committed.", issues);
            }
            LocksBrokenAsBreaker += CommitRetryInfo->AbortedLocksBrokenAsBreaker;
            BreakerQuerySpanIds.insert(BreakerQuerySpanIds.end(),
                CommitRetryInfo->AbortedBreakerQuerySpanIds.begin(), CommitRetryInfo->AbortedBreakerQuerySpanIds.end());
        }
        const auto ydbStatus = NYql::NDq::DqStatusToYdbStatus(statusCode);
        CommitPhase.End(ydbStatus);
        EndQueryTraceSpan(BufferWriteActorStateSpan, ydbStatus);
        YDB_LOG_ERROR("Buffer write actor is replying with error to session.",
            {"logPrefix", this->LogPrefix},
            {"statusCode", NYql::NDqProto::StatusIds_StatusCode_Name(statusCode)},
            {"issue", issues},
            {"sessionActorId", SessionActorId});

        TxManager->SetError();
        CancelProposal();
        Become(&TKqpBufferWriteActor::StateError);

        Send<ESendingType::Tail>(SessionActorId, NActors::NewEvent<TEvKqpBuffer::TEvError>(
            statusCode,
            std::move(issues),
            BuildStats()
        ));

        Clear();
    }

    TString GetPathes(ui64 shardId) const {
        const auto tableInfo = TxManager->GetShardTableInfo(shardId);
        TStringBuilder builder;
        for (const auto& path : tableInfo.Pathes) {
            if (!builder.empty()) {
                builder << ", ";
            }
            builder << "`" << path << "`";
        }
        return (tableInfo.Pathes.size() == 1 ? "Table: " : "Tables: ")  + builder;
    }

    NYql::NDqProto::TDqTaskStats BuildStats(bool onlySinceLastFlush = false) {
        NYql::NDqProto::TDqTaskStats result;
        TWriteStatsAccumulator stats(result);
        if (onlySinceLastFlush) {
            for (auto* actor : WritersSinceLastFlush) {
                actor->FillStats(stats);
            }
            for (auto* actor : LockActorsSinceLastFlush) {
                actor->FillStats(stats);
            }
            for (auto* actor : LookupActorsSinceLastFlush) {
                actor->FillStats(stats);
            }
        } else {
            ForEachWriteActor([&](TKqpTableWriteActor* actor, const TActorId) {
                actor->FillStats(stats);
            });
            ForEachLockActor([&](IKqpBufferTableLock* actor, const TActorId) {
                actor->FillStats(stats);
            });
            ForEachLookupActor([&](IKqpBufferTableLookup* actor, const TActorId) {
                actor->FillStats(stats);
            });
        }
        TKqpTableWriterStatistics::AddLockStats(stats, LocksBrokenAsBreaker, LocksBrokenAsVictim, BreakerQuerySpanIds,
                                                DeferredBreakerQuerySpanIds, DeferredBreakerNodeIds);
        // An empty DML input can finish without any shard request that reports a table access.
        for (const auto& path : AffectedRowsTargets) {
            stats.Table(path);
        }
        AffectedRowsTargets.clear();
        stats.Finish();
        return result;
    }

    void CancelProposal(bool notPlanned = false) noexcept {
        try {
            // The TxId reserved for a possible PREPARE was never sent in IMMEDIATE.
            if (!TxId || (CommitRetryInfo && IsImmediateCommit)
                    || !(CurrentStateFunc() == &TThis::StatePrepare || CurrentStateFunc() == &TThis::StateCommit)) {
                return;
            }
            for (const auto& shardId : TxManager->GetShards()) {
                const auto state = TxManager->GetState(shardId);

                if (state == IKqpTransactionManager::EShardState::PREPARING
                        || state == IKqpTransactionManager::EShardState::PREPARED
                        || (state == IKqpTransactionManager::EShardState::EXECUTING && (IsImmediateCommit || notPlanned))) {
                    TxManager->SetError(shardId);
                    Send(MakePipePerNodeCacheID(false), new TEvPipeCache::TEvForward(
                        new TEvDataShard::TEvCancelTransactionProposal(*TxId), shardId, false));
                }
            }
        } catch (...) {
            YDB_LOG_ERROR("Failed to cancel transaction proposals.",
                {"logPrefix", this->LogPrefix},
                {"error", CurrentExceptionMessage()});
        }
    }

    void ForEachWriteActor(std::function<void(TKqpTableWriteActor*, const TActorId)>&& func) {
        for (auto& [_, writeInfo] : WriteInfos) {
            for (auto& [_, actorInfo] : writeInfo.Actors) {
                func(actorInfo.WriteActor, actorInfo.Id);
            }
        }
    }

    void ForEachWriteActor(std::function<void(const TKqpTableWriteActor*, const TActorId)>&& func) const {
        for (const auto& [_, writeInfo] : WriteInfos) {
            for (const auto& [_, actorInfo] : writeInfo.Actors) {
                func(actorInfo.WriteActor, actorInfo.Id);
            }
        }
    }

    void ForEachLookupActor(std::function<void(IKqpBufferTableLookup*, const TActorId)>&& func) {
        for (auto& [_, lookupInfo] : LookupInfos) {
            for (auto& [_, actorInfo] : lookupInfo.Actors) {
                func(actorInfo.LookupActor, actorInfo.Id);
            }
        }
    }

    void ForEachLookupActor(std::function<void(const IKqpBufferTableLookup*, const TActorId)>&& func) const {
        for (auto& [_, lookupInfo] : LookupInfos) {
            for (auto& [_, actorInfo] : lookupInfo.Actors) {
                func(actorInfo.LookupActor, actorInfo.Id);
            }
        }
    }

    void ForEachLockActor(std::function<void(IKqpBufferTableLock*, const TActorId)>&& func) {
        for (auto& [_, lockInfo] : LockInfos) {
            for (auto& [_, actorInfo] : lockInfo.Actors) {
                func(actorInfo.LockActor, actorInfo.Id);
            }
        }
    }

    void ForEachLockActor(std::function<void(const IKqpBufferTableLock*, const TActorId)>&& func) const {
        for (auto& [_, lockInfo] : LockInfos) {
            for (auto& [_, actorInfo] : lockInfo.Actors) {
                func(actorInfo.LockActor, actorInfo.Id);
            }
        }
    }

private:
    TString LogPrefix;
    const TActorId SessionActorId;
    TWriteActorSettings MessageSettings;

    TActorId ExecuterActorId;
    IKqpTransactionManagerPtr TxManager;

    std::optional<ui64> TxId;
    ui64 LockTxId = 0;
    ui64 LockNodeId = 0;
    bool InconsistentTx = false;
    bool EnableStreamWrite = true;
    // Index implementation tables maintained by the table sink (index stream write)
    // and by direct writes to the implementation tables within the current transaction.
    // The same table must not appear in both sets.
    THashSet<TPathId> StreamWrittenIndexImplTables;
    THashSet<TPathId> DirectWrittenIndexImplTables;
    // Include these DML targets in affected-row statistics even if the input was empty.
    THashSet<TString> AffectedRowsTargets;

    struct TCommitRetryInfo {
        NLongTxService::TLockHandle Handle;
        bool MayHaveCommittedBefore = false;
        ui64 Attempts = 0;
        ui64 LastIssuedSubscriptionCookie = 0;
        // A resend or reattach replaces the cookie. Remove the shard when we stop waiting for its reply.
        THashMap<ui64, ui64> PendingShardToSubscriptionCookie;
        ui64 AbortedLocksBrokenAsBreaker = 0;
        TVector<ui64> AbortedBreakerQuerySpanIds;

        // IMMEDIATE has no TxId. Keep write cookies unique across the transition to PREPARE.
        ui64 WriteCookie() const {
            return RollbackMessageCookie + Attempts;
        }
    };
    std::optional<TCommitRetryInfo> CommitRetryInfo;

    bool IsImmediateCommit = false;
    bool TxPlanned = false;
    std::optional<ui64> Coordinator;
    std::optional<TCommitTimestamp> CommitTimestamp;

    ui64 LocksBrokenAsBreaker = 0;
    ui64 LocksBrokenAsVictim = 0;
    TVector<ui64> BreakerQuerySpanIds;
    TVector<ui64> DeferredBreakerQuerySpanIds;
    TVector<ui32> DeferredBreakerNodeIds;

    // Deferred error for STATUS_LOCKS_BROKEN during distributed prepare/commit.
    // Allows remaining shards to respond (with breaker TLI stats) before
    // sending the error to the session actor.
    std::optional<std::pair<NYql::NDqProto::StatusIds::StatusCode, NYql::TIssues>> PendingLocksBrokenError;

    // Number of shard responses still pending during prepare phase.
    // Used together with PendingLocksBrokenError to know when all shards
    // have responded and the deferred error can be flushed.
    ui64 PendingPrepareShards = 0;
    ui64 PendingCommitShards = 0;

    std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> Alloc;
    std::shared_ptr<NMiniKQL::TTypeEnvironment> TypeEnv;
    NKikimr::NMiniKQL::TMemoryUsageHolder MemInfo;
    std::shared_ptr<NMiniKQL::THolderFactory> HolderFactory;

    struct TQueuedWriteAck {
        TActorId ForwardActorId;
        TWriteToken Token;
        bool Close;
    };

    // Input ACKs wait here until there is enough memory to acknowledge their frames.
    std::queue<TQueuedWriteAck> AckQueue;
    // Hold one ACK per blocked task until it starts or memory is available.
    THashMap<ui64, TQueuedWriteAck> BlockedAcks;
    // Initialized once the first send pass succeeds. A retry of an interrupted first
    // pass must still visit writers whose messages have never been submitted.
    std::optional<THashSet<const TKqpTableWriteActor*>> PendingFlushWriters;

    // Writers used since the last explicit flush. Drain them and report their stats at the next flush.
    THashSet<TKqpTableWriteActor*> WritersSinceLastFlush;
    // Lock actors used since the last explicit flush, for unlinking and statistics.
    THashSet<IKqpBufferTableLock*> LockActorsSinceLastFlush;
    // Lookup actors used since the last explicit flush, for unlinking and statistics.
    THashSet<IKqpBufferTableLookup*> LookupActorsSinceLastFlush;
    // Keep all transaction participants available for commit and rollback across explicit flushes.
    THashMap<TPathId, TWriteInfo> WriteInfos;
    THashMap<TPathId, TLookupInfo> LookupInfos;
    THashMap<TPathId, TLockInfo> LockInfos;
    THashMap<ui64, TKqpWriteTask> WriteTasks;
    // Tasks whose producer has yet to close its input. Flush and commit require this to be zero.
    size_t OpenInputTasks = 0;
    // Write() and Process() are the only operations that change a task's accounted memory.
    // Include blocked tasks in pressure checks without visiting them on each input event.
    i64 WriteTaskMemory = 0;
    // Bytes in WriteTaskMemory held by blocked tasks. Exclude them when deciding whether active producers can continue writing.
    i64 BlockedTaskMemory = 0;
    // Sum of the byte counts reported by table writers, updated by OnWriterChanged().
    i64 WritersMemory = 0;
    // Input, shard ACKs and resolve can make a writer eligible for another flush under memory pressure.
    THashSet<TKqpTableWriteActor*> WritersToFlush;
    THashMap<ui64, std::pair<ui64, TPathId>> SeqCookies;
    ui64 NextSeqCookie = 0;
    TKqpTableWriteActor::TWriteToken CurrentWriteToken = 0;

    TWriteTasksPlanner TasksPlanner;

    TIntrusivePtr<TKqpCounters> Counters;
    TIntrusivePtr<NTxProxy::TTxProxyMon> TxProxyMon;
    THashMap<ui64, TInstant> SendTime;
    TInstant OperationStartTime;

    THashMap<ui64, ui64> ExternalShardIdToOverloadSeqNo;

    struct TAfterWaitTasksState {
        bool IsCommit = false;
        ui64 TxId = 0;
        NWilson::TTraceId TraceId;
    };

    std::optional<TAfterWaitTasksState> AfterWaitTasksState;

    // ONLY READ COMMITTED
    // Pre-prepare resolve round: how many actors have not reported
    // OnResolveCompleted yet.
    ui64 PendingResolveRoundActors = 0;

    // The buffer actor owns this phase span and closes it at phase transitions, success, or error.
    NWilson::TSpan BufferWriteActorStateSpan;
    NWilson::TTraceId LastTraceId_;
    TCommitTracePhase CommitPhase;
    TIntrusivePtr<NACLib::TUserContext> UserCtx;
    ui64 QuerySpanId = 0;
};

class TKqpForwardWriteActor : public TActorBootstrapped<TKqpForwardWriteActor>, public NYql::NDq::IDqComputeActorAsyncOutput {
    using TBase = TActorBootstrapped<TKqpForwardWriteActor>;

public:
    template<typename TArgs>
    TKqpForwardWriteActor(
        NKikimrKqp::TKqpTableSinkSettings&& settings,
        TArgs&& args,
        TIntrusivePtr<TKqpCounters> counters)
        : LogPrefix(TStringBuilder() << "TxId: " << args.TxId << ", task: " << args.TaskId << ". ")
        , Settings(std::move(settings))
        , MessageSettings(GetWriteActorSettings())
        , Alloc(args.Alloc)
        , HolderFactory(args.HolderFactory)
        , OutputIndex(args.OutputIndex)
        , Callbacks(args.Callback)
        , Counters(counters)
        , BufferActorId(ActorIdFromProto(Settings.GetBufferActorId()))
        , TxId(std::get<ui64>(args.TxId))
        , TableId(
            Settings.GetTable().GetOwnerId(),
            Settings.GetTable().GetTableId(),
            Settings.GetTable().GetVersion())
        , ForwardWriteActorSpan(TWilsonKqp::ForwardWriteActor, NWilson::TTraceId(args.TraceId), "Buffer rows",
                NWilson::EFlags::AUTO_END)
        , TransformOutput(ExtractTransformOutput(args))
    {
        EgressStats.Level = args.StatsLevel;

        TVector<NKikimrKqp::TKqpColumnMetadataProto> columnsMetadata(
            Settings.GetColumns().begin(),
            Settings.GetColumns().end());
        std::vector<ui32> writeIndex(
            Settings.GetWriteIndexes().begin(),
            Settings.GetWriteIndexes().end());

        TGuard guard(*Alloc);
        if (Settings.GetInputRowFormat() == NKikimrKqp::INPUT_ROW_FORMAT_STRUCT_OF_ROWS) {
            YDB_LOG_ENSURE(!Settings.GetNeedLookup());
            YDB_LOG_ENSURE(!Settings.GetIsOlap());
            TVector<NKikimrKqp::TKqpColumnMetadataProto> lookupColumnsMetadata(
                Settings.GetLookupColumns().begin(),
                Settings.GetLookupColumns().end());

            Batcher = CreateStructOfRowsDataBatcher(columnsMetadata, lookupColumnsMetadata, std::move(writeIndex), Alloc);
        } else if (Settings.GetIsOlap()) {
            Batcher = CreateColumnDataBatcher(columnsMetadata, std::move(writeIndex), Alloc);
        } else {
            Batcher = CreateRowDataBatcher(columnsMetadata, std::move(writeIndex), Alloc);
        }

        if (TransformOutput) {
            YDB_LOG_ENSURE(!Settings.GetReturningColumns().empty());
            ReturningColumnsTypes.reserve(Settings.GetReturningColumns().size());
            for (const auto& column : Settings.GetReturningColumns()) {
                ReturningColumnsTypes.push_back(NScheme::TypeInfoFromProto(
                    column.GetTypeId(), column.GetTypeInfo()));
            }
        } else {
            YDB_LOG_ENSURE(Settings.GetReturningColumns().empty());
        }

        Counters->ForwardActorsCount->Inc();
    }

    void Bootstrap() {
        LogPrefix = TStringBuilder() << "SelfId: " << this->SelfId() << ", " << LogPrefix;
        Become(&TKqpForwardWriteActor::StateFuncFwd);
    }

    static constexpr char ActorName[] = "KQP_FORWARD_WRITE_ACTOR";

private:
    STFUNC(StateFuncFwd) {
        if (Failed) {
            return;
        }
        try {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvBufferWriteResult, Handle);
            default:
                YDB_LOG_ENSURE(false,
                    {"unknownMessage", ev->GetTypeRewrite()});
            }
        } catch (const TMemoryLimitExceededException&) {
            RuntimeError(
                TStringBuilder() << "Memory limit exceeded while receiving RETURNING rows (limit "
                    << Alloc->GetLimit() << " bytes)",
                NYql::NDqProto::StatusIds::OVERLOADED,
                NYql::TIssuesIds::KIKIMR_PRECONDITION_FAILED);
        } catch (...) {
            RuntimeError(
                CurrentExceptionMessage(),
                NYql::NDqProto::StatusIds::INTERNAL_ERROR);
            return;
        }
    }

    void Handle(TEvBufferWriteResult::TPtr& result) {
        YDB_LOG_DEBUG("TKqpForwardWriteActor receive EvBufferWriteResult",
            {"logPrefix", this->LogPrefix},
            {"bufferActorId", BufferActorId});

        auto& message = *result->Get();
        YDB_LOG_ENSURE(!FinalReceived && (message.Ack || message.IsFinal || !message.Data.empty()));
        if (message.Ack) {
            YDB_LOG_ENSURE(InFlight);
            WriteToken = message.Token;
            InFlight = false;
            EgressStats.Bytes += DataSize;
            EgressStats.Chunks++;
            EgressStats.Splits++;
            EgressStats.Resume();
            Counters->ForwardActorWritesSizeHistogram->Collect(DataSize);
            DataSize = 0;
        }
        if (message.IsFinal) {
            YDB_LOG_ENSURE(Closed && !InFlight);
            FinalReceived = true;
        }
        if (!message.Data.empty()) {
            YDB_LOG_ENSURE(TransformOutput);
            for (auto& batch : message.Data) {
                // A slow output consumer can keep these batches in the compute actor across events.
                batch->AttachAlloc(Alloc);
                PendingReturning.push(std::move(batch));
            }
        }
        AdvanceOutput();
    }

    void ConsumePendingReturning() {
        TGuard<NMiniKQL::TScopedAlloc> allocGuard(*Alloc);
        auto consumeRow = [&](TConstArrayRef<TCell> row) {
            if (TransformOutput->GetFillLevel() != NYql::NDq::EDqFillLevel::NoLimit) {
                return false;
            }
            YDB_LOG_ENSURE(row.size() == ReturningColumnsTypes.size());
            NUdf::TUnboxedValue* outputRowItems = nullptr;
            auto outputRow = HolderFactory.CreateDirectArrayHolder(ReturningColumnsTypes.size(), outputRowItems);
            for (size_t colIndex = 0; colIndex < ReturningColumnsTypes.size(); ++colIndex) {
                outputRowItems[colIndex] = NMiniKQL::GetCellValue(row[colIndex], ReturningColumnsTypes[colIndex]);
            }
            TransformOutput->Consume(std::move(outputRow));
            return true;
        };
        while (!PendingReturning.empty() && ReturningCursor.Consume(PendingReturning.front(), consumeRow)) {
            PendingReturning.pop();
        }
    }

    void OnOutputConsumerReady() final {
        if (!Failed && !PendingReturning.empty()) {
            AdvanceOutput();
        }
    }

    void AdvanceOutput() {
        const bool hadRows = !PendingReturning.empty();
        if (hadRows) {
            ConsumePendingReturning();
        }
        // The final marker can arrive while the output consumer is full.
        if (FinalReceived && PendingReturning.empty()) {
            if (TransformOutput) {
                TGuard<NMiniKQL::TScopedAlloc> allocGuard(*Alloc);
                TransformOutput->Finish();
            }
            EndQueryTraceSpan(ForwardWriteActorSpan, Ydb::StatusIds::SUCCESS);
            YDB_LOG_DEBUG("Finished",
                {"logPrefix", this->LogPrefix});
            Callbacks->OnAsyncOutputFinished(GetOutputIndex());
        } else if (hadRows || !Closed) {
            // DQ also needs to drain returned rows while an input frame is awaiting its ACK.
            Callbacks->ResumeExecution();
        }
    }

    void WriteToBuffer() {
        InFlight = true;
        auto ev = NActors::MakeEventUnique<TEvBufferWrite>();

        ev->Data = Batcher->Build();
        ev->Data->DetachAlloc();
        ev->Close = Closed;

        if (!WriteToken.IsEmpty()) {
            ev->Token = WriteToken;
        } else {
            TVector<NKikimrKqp::TKqpColumnMetadataProto> keyColumnsMetadata(
                Settings.GetKeyColumns().begin(),
                Settings.GetKeyColumns().end());
            TVector<NKikimrKqp::TKqpColumnMetadataProto> columnsMetadata(Settings.GetColumns().size());
            YDB_LOG_ENSURE(Settings.GetColumns().size() == Settings.GetWriteIndexes().size());
            for (int index = 0; index < Settings.GetColumns().size(); ++index) {
                columnsMetadata[Settings.GetWriteIndexes()[index]] = Settings.GetColumns()[index];
            }
            TVector<NKikimrKqp::TKqpColumnMetadataProto> lookupColumnsMetadata(
                Settings.GetLookupColumns().begin(),
                Settings.GetLookupColumns().end());

            THashSet<TStringBuf> defaultColumns;
            {
                THashSet<ui32> defaultColumnIds(
                    Settings.GetDefaultColumnsIds().begin(),
                    Settings.GetDefaultColumnsIds().end());
                for (const auto& column : Settings.GetColumns()) {
                    if (defaultColumnIds.contains(column.GetId())) {
                        defaultColumns.insert(column.GetName());
                    }
                }
            }

            YDB_LOG_ENSURE(Settings.GetDefaultColumnsIds().empty()
                || Settings.GetType() == NKikimrKqp::TKqpTableSinkSettings::MODE_UPSERT);

            ev->Settings = TWriteSettings{
                .Database = Settings.GetDatabase(),
                .TableId = TableId,
                .TablePath = Settings.GetTable().GetPath(),
                .OperationType = Settings.GetType(),
                .KeyColumns = std::move(keyColumnsMetadata),
                .Columns = std::move(columnsMetadata),
                .NeedLookup = Settings.GetNeedLookup(),
                .LookupColumns = std::move(lookupColumnsMetadata),
                .ReturningColumns = TVector<NKikimrKqp::TKqpColumnMetadataProto>(
                    Settings.GetReturningColumns().begin(),
                    Settings.GetReturningColumns().end()),
                .TransactionSettings = TTransactionSettings{
                    .TxId = TxId,
                    .LockTxId = Settings.GetLockTxId(),
                    .LockNodeId = Settings.GetLockNodeId(),
                    .InconsistentTx = Settings.GetInconsistentTx(),
                    .MvccSnapshot = GetOptionalMvccSnapshot(Settings),
                    .LockMode = Settings.GetLockMode(),
                    .DisablePessimisticLocks = Settings.GetDisablePessimisticLocks(),
                    .CollectAffectedRows = Settings.GetCollectAffectedRows(),
                },
                .Priority = Settings.GetPriority(),
                .IsOlap = Settings.GetIsOlap(),
                .DefaultColumns = std::move(defaultColumns),
                .SkipMissingRows = Settings.GetSkipMissingRows(),
                .InputRowFormat = Settings.GetInputRowFormat() == NKikimrKqp::INPUT_ROW_FORMAT_STRUCT_OF_ROWS
                    ? TWriteSettings::EInputRowFormat::StructOfRows
                    : TWriteSettings::EInputRowFormat::Flat,
                .IsIndexImplTable = Settings.GetIsIndexImplTable(),

                .EnableStreamWrite = Settings.GetEnableStreamWrite(),
                .QuerySpanId = Settings.GetQuerySpanId(),
            };

            for (const auto& indexSettings : Settings.GetIndexes()) {
                TVector<NKikimrKqp::TKqpColumnMetadataProto> keyColumnsMetadata(
                    indexSettings.GetKeyColumns().begin(),
                    indexSettings.GetKeyColumns().end());
                TVector<NKikimrKqp::TKqpColumnMetadataProto> columnsMetadata(indexSettings.GetColumns().size());
                YDB_LOG_ENSURE(indexSettings.GetColumns().size() == indexSettings.GetWriteIndexes().size());
                for (int index = 0; index < indexSettings.GetColumns().size(); ++index) {
                    columnsMetadata[indexSettings.GetWriteIndexes()[index]] = indexSettings.GetColumns()[index];
                }

                ev->Settings->Indexes.push_back(TWriteSettings::TIndex {
                    .TableId = TTableId(indexSettings.GetTable().GetOwnerId(),
                                        indexSettings.GetTable().GetTableId(),
                                        indexSettings.GetTable().GetVersion()),
                    .TablePath = indexSettings.GetTable().GetPath(),
                    .KeyColumns = std::move(keyColumnsMetadata),
                    .KeyPrefixSize = indexSettings.GetKeyPrefixSize(),
                    .Columns = std::move(columnsMetadata),
                    .ImplColumns = TVector<NKikimrKqp::TKqpColumnMetadataProto>(
                        indexSettings.GetImplColumns().begin(),
                        indexSettings.GetImplColumns().end()),
                    .IsUniq = indexSettings.GetIsUniq(),
                    .OperationType = indexSettings.GetOperationType(),
                    .NeedDeleteOldRows = indexSettings.GetNeedDeleteOldRows(),
                    .IndexType = indexSettings.GetIndexType(),
                    .FulltextSettings = (indexSettings.HasFulltextSettings()
                        ? indexSettings.GetFulltextSettings()
                        : Ydb::Table::FulltextIndexSettings()),
                    .DataColumnCount = indexSettings.GetDataColumnCount(),
                });
                if (indexSettings.GetIndexType() == NKqpProto::EKqpFullTextIndexType::EKqpFullTextCompactRelevance) {
                    auto& idx = ev->Settings->Indexes.back();
                    idx.DocsTableId = TTableId(indexSettings.GetDocsTable().GetOwnerId(),
                        indexSettings.GetDocsTable().GetTableId(),
                        indexSettings.GetDocsTable().GetVersion());
                    idx.DocsTablePath = indexSettings.GetDocsTable().GetPath();
                    idx.DocsColumns = TVector<NKikimrKqp::TKqpColumnMetadataProto>(
                        indexSettings.GetDocsColumns().begin(),
                        indexSettings.GetDocsColumns().end());
                    if (indexSettings.HasDictTable()) {
                        idx.DictTableId = TTableId(indexSettings.GetDictTable().GetOwnerId(),
                            indexSettings.GetDictTable().GetTableId(),
                            indexSettings.GetDictTable().GetVersion());
                        idx.DictTablePath = indexSettings.GetDictTable().GetPath();
                        idx.DictColumns = TVector<NKikimrKqp::TKqpColumnMetadataProto>(
                            indexSettings.GetDictColumns().begin(),
                            indexSettings.GetDictColumns().end());
                    }
                    idx.StatsTableId = TTableId(indexSettings.GetStatsTable().GetOwnerId(),
                        indexSettings.GetStatsTable().GetTableId(),
                        indexSettings.GetStatsTable().GetVersion());
                    idx.StatsTablePath = indexSettings.GetStatsTable().GetPath();
                    idx.StatsColumns = TVector<NKikimrKqp::TKqpColumnMetadataProto>(
                        indexSettings.GetStatsColumns().begin(),
                        indexSettings.GetStatsColumns().end());
                }
            }
        }

        ev->SendTime = TInstant::Now();

        YDB_LOG_DEBUG("Send",
            {"logPrefix", this->LogPrefix},
            {"data", DataSize},
            {"closed", Closed},
            {"bufferActorId", BufferActorId});
        YDB_LOG_ENSURE(Send(BufferActorId, ev.release(), 0, 0, ForwardWriteActorSpan.GetTraceId()));
    }

    void CommitState(const NYql::NDqProto::TCheckpoint&) final {};
    void LoadState(const NYql::NDq::TSinkState&, const NYql::NDqProto::TCheckpoint&) final {};

    ui64 GetOutputIndex() const final {
        return OutputIndex;
    }

    const NYql::NDq::TDqAsyncStats& GetEgressStats() const final {
        return EgressStats;
    }

    i64 GetFreeSpace() const final {
        // Stop accepting more input while the output consumer catches up with RETURNING.
        return Failed || InFlight || Closed || !PendingReturning.empty()
            ? std::numeric_limits<i64>::min()
            : MessageSettings.MaxForwardedSize - DataSize;
    }

    TMaybe<google::protobuf::Any> ExtraData() override {
        return {};
    }

    void SendData(NMiniKQL::TUnboxedValueBatch&& data, i64, const TMaybe<NYql::NDqProto::TCheckpoint>&, bool finished) final {
        if (Failed) {
            return;
        }
        YQL_ENSURE(!data.IsWide(), "Wide stream is not supported yet");
        YDB_LOG_ENSURE(!InFlight && !Closed);
        Closed = finished;
        Batcher->AddData(data);
        DataSize = Batcher->GetMemory();

        YDB_LOG_DEBUG("Added data to forward write actor batch.",
            {"logPrefix", this->LogPrefix},
            {"data", DataSize},
            {"dataSize", DataSize});
        if (Closed || GetFreeSpace() <= 0) {
            WriteToBuffer();
        }
    }

    void RuntimeError(const TString& message, NYql::NDqProto::StatusIds::StatusCode statusCode,
            NYql::EYqlIssueCode id = NYql::TIssuesIds::DEFAULT_ERROR) {
        // DQ handles the error asynchronously. A consumer-ready callback or final ACK may still arrive.
        Failed = true;
        ForwardWriteActorSpan.EndError(message);

        YDB_LOG_ERROR("Forward write actor reported runtime error.",
            {"logPrefix", this->LogPrefix},
            {"runtimeError", message});
        NYql::TIssue issue(message);
        SetIssueCode(id, issue);

        NYql::TIssues issues;
        issues.AddIssue(std::move(issue));

        Callbacks->OnAsyncOutputError(OutputIndex, std::move(issues), statusCode);
    }

    ~TKqpForwardWriteActor() override {
        CleanupMiniKQLObjects();
    }

    void PassAway() override {
        EndQueryTraceSpan(ForwardWriteActorSpan, Ydb::StatusIds::STATUS_CODE_UNSPECIFIED);
        Counters->ForwardActorsCount->Dec();

        CleanupMiniKQLObjects();

        TActorBootstrapped<TKqpForwardWriteActor>::PassAway();
    }

    void CleanupMiniKQLObjects() {
        if (!TransformOutput && PendingReturning.empty()) {
            return;
        }
        YDB_LOG_ENSURE(Alloc);
        TGuard<NMiniKQL::TScopedAlloc> allocGuard(*Alloc);
        PendingReturning = {};
        TransformOutput.Reset();
    }

    TString LogPrefix;
    const NKikimrKqp::TKqpTableSinkSettings Settings;
    TWriteActorSettings MessageSettings;
    std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> Alloc;
    const NMiniKQL::THolderFactory& HolderFactory;
    const ui64 OutputIndex;
    NYql::NDq::TDqAsyncStats EgressStats;
    NYql::NDq::IDqComputeActorAsyncOutput::ICallbacks * Callbacks = nullptr;
    TIntrusivePtr<TKqpCounters> Counters;

    TActorId BufferActorId;
    IDataBatcherPtr Batcher;

    i64 DataSize = 0;
    bool Closed = false;
    bool InFlight = false;
    bool Failed = false;

    const ui64 TxId;
    const TTableId TableId;
    std::vector<NScheme::TTypeInfo> ReturningColumnsTypes;

    TWriteToken WriteToken;
    NWilson::TSpan ForwardWriteActorSpan;
    NYql::NDq::IDqOutputConsumer::TPtr TransformOutput;

    // A pressure flush can send more rows while the consumer is draining an earlier result.
    std::queue<IDataBatchPtr> PendingReturning;
    bool FinalReceived = false;
    TReturningRowsCursor ReturningCursor;

private:
    template<typename TArgs>
    NYql::NDq::IDqOutputConsumer::TPtr ExtractTransformOutput(TArgs&& args) {
        if constexpr (std::is_same_v<std::decay_t<TArgs>, NYql::NDq::IDqAsyncIoFactory::TOutputTransformArguments>) {
            return args.TransformOutput;
        }
        return nullptr;
    }
};

NActors::IActor* CreateKqpBufferWriterActor(TKqpBufferWriterSettings&& settings) {
    return new TKqpBufferWriteActor(std::move(settings));
}


void RegisterKqpWriteActor(NYql::NDq::TDqAsyncIoFactory& factory, TIntrusivePtr<TKqpCounters> counters) {
    factory.RegisterSink<NKikimrKqp::TKqpTableSinkSettings>(
        TString(NYql::KqpTableSinkName),
        [counters] (NKikimrKqp::TKqpTableSinkSettings&& settings, NYql::NDq::TDqAsyncIoFactory::TSinkArguments&& args) {

            auto userCtx = NACLib::TUserContextBuilder()
                .WithUserSID(settings.GetUserSID())
                .Build();

            if (!ActorIdFromProto(settings.GetBufferActorId())) {
                auto* actor = new TKqpDirectWriteActor(std::move(settings), std::move(args), counters, userCtx);
                return std::make_pair<NYql::NDq::IDqComputeActorAsyncOutput*, NActors::IActor*>(actor, actor);
            } else {
                auto* actor = new TKqpForwardWriteActor(std::move(settings), std::move(args), counters);
                return std::make_pair<NYql::NDq::IDqComputeActorAsyncOutput*, NActors::IActor*>(actor, actor);
            }
        });

    factory.RegisterOutputTransform<NKikimrKqp::TKqpTableSinkSettings>(
        TString(NYql::KqpTableSinkName),
        [counters] (NKikimrKqp::TKqpTableSinkSettings&& settings, NYql::NDq::TDqAsyncIoFactory::TOutputTransformArguments&& args) {
            YDB_LOG_ENSURE(ActorIdFromProto(settings.GetBufferActorId()));
            auto* actor = new TKqpForwardWriteActor(std::move(settings), std::move(args), counters);
            return std::make_pair<NYql::NDq::IDqComputeActorAsyncOutput*, NActors::IActor*>(actor, actor);
        });
}

}
}
