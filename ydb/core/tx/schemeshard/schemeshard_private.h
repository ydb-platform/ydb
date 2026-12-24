#pragma once
#include "schemeshard_identificators.h"

#include <ydb/core/base/storage_pools.h>
#include <ydb/public/api/protos/ydb_rate_limiter.pb.h>
#include <ydb/public/api/protos/ydb_status_codes.pb.h>

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/hive.pb.h>
#include <ydb/core/protos/kesus.pb.h>
#include <ydb/core/tx/datashard/datashard.h>

#include <ydb/library/actors/core/event_local.h>
#include <ydb/library/actors/core/events.h>

#include <util/datetime/base.h>

namespace NKikimr {
namespace NSchemeShard {

namespace TEvPrivate {
    enum EEv {
        EvProgressOperation = EventSpaceBegin(TKikimrEvents::ES_PRIVATE),
        EvOperationPlanStep,
        EvCommitTenantUpdate,
        EvUndoTenantUpdate,
        EvRunConditionalErase,
        EvIndexBuildBilling,
        EvImportSchemeReady,
        EvImportSchemaMappingReady,
        EvImportSchemeQueryResult,
        EvExportSchemeUploadResult,
        EvExportUploadMetadataResult,
        EvServerlessStorageBilling,
        EvCleanDroppedPaths,
        EvCleanDroppedSubDomains,
        EvSubscribeToShardDeletion,
        EvNotifyShardDeleted,
        EvRunBackgroundCompaction,
        EvRunBorrowedCompaction,
        EvCompletePublication,
        EvCompleteBarrier,
        EvPersistTableStats,
        EvConsoleConfigsTimeout,
        EvRunCdcStreamScan,
        EvRunIncrementalRestore,
        EvProgressIncrementalRestore,
        EvPersistTopicStats,
        EvSendBaseStatsToSA,
        EvRunBackgroundCleaning,
        EvRetryNodeSubscribe,
        EvRunShred,
        EvRunTenantShred,
        EvAddNewShardToShred,
        EvContinuousBackupCleanerResult,
        EvTestNotifySubdomainCleanup,
        EvFlushConditionalEraseBatch,
        EvRunForcedCompaction,
        EvProgressTablePartitionsFormatSweep,
        EvFullBackupItemDone,
        EvProgressForcedCompaction,
        EvMoveShardToStoragePool,
        EvPeriodicTableStatsParsed,
        EvRevisitSplitMerge,
        EvExportCompletionUploadResult,
        EvExportKesusTimeout,
        EvKesusResourcesDescribeResult,
        EvKesusSemaphoresDescribeResult,
        EvImportKesusResult,
        EvProgressHnswIndexBuild,
        EvPreparedTabletsResult,
        EvDispatchPreparedTablets,
        EvRetryPreparedBootChecks,
        EvRetryBackupDelete,
        EvEnd
    };

    static_assert(EvEnd < EventSpaceEnd(TKikimrEvents::ES_PRIVATE), "expect EvEnd < EventSpaceEnd(TKikimrEvents::ES_PRIVATE)");

    struct TEvRetryBackupDelete : TEventLocal<TEvRetryBackupDelete, EvRetryBackupDelete> {
        const ui64 Cookie;
        explicit TEvRetryBackupDelete(ui64 cookie) : Cookie(cookie) {}
    };

    struct TEvDispatchPreparedTablets : TEventLocal<TEvDispatchPreparedTablets, EvDispatchPreparedTablets> {
        const ui64 ExportId;
        const ui32 Item;
        const ui32 Batch;
        explicit TEvDispatchPreparedTablets(ui64 id, ui32 item = Max<ui32>(), ui32 batch = 0)
            : ExportId(id), Item(item), Batch(batch) {}
    };

    struct TEvRetryPreparedBootChecks : TEventLocal<TEvRetryPreparedBootChecks, EvRetryPreparedBootChecks> {
        const ui64 Hive;
        explicit TEvRetryPreparedBootChecks(ui64 hive)
            : Hive(hive) {}
    };

    struct TEvPreparedTabletsResult : TEventLocal<TEvPreparedTabletsResult, EvPreparedTabletsResult> {
        enum class EStatus { Success, Retry, Error };
        EStatus Status = EStatus::Success;
        TString Error;
        NKikimrHive::TEvCreateTabletReply Reply;
        NKikimrHive::TEvDeleteTabletReply DeleteReply;
        bool SentDelete = false;
    };

    // This event is sent by a schemeshard to itself to signal that some tx state has changed
    // and it should run all the actions associated with this state
    struct TEvProgressOperation: public TEventLocal<TEvProgressOperation, EvProgressOperation> {
        const ui64 TxId;
        const ui32 TxPartId;

        TEvProgressOperation(ui64 txId, ui32 part)
            : TxId(txId)
            , TxPartId(part)
        {}
    };

    struct TEvOperationPlan: public TEventLocal<TEvOperationPlan, EvOperationPlanStep> {
        const ui64 StepId;
        const ui64 TxId;

        TEvOperationPlan(ui64 step, ui64 txId)
            : StepId(step)
            , TxId(txId)
        {}
    };

    struct TEvCommitTenantUpdate: public TEventLocal<TEvCommitTenantUpdate, EvCommitTenantUpdate> {
        TEvCommitTenantUpdate()
        {}
    };

    struct TEvUndoTenantUpdate: public TEventLocal<TEvUndoTenantUpdate, EvUndoTenantUpdate> {
        TEvUndoTenantUpdate()
        {}
    };

    struct TEvRunConditionalErase: public TEventLocal<TEvRunConditionalErase, EvRunConditionalErase> {
    };

    struct TEvFlushConditionalEraseBatch : public TEventLocal<TEvFlushConditionalEraseBatch, EvFlushConditionalEraseBatch> {
        TInstant BatchStartTime;

        explicit TEvFlushConditionalEraseBatch(const TInstant& batchStartTime)
            : BatchStartTime(batchStartTime)
        { }
    };

    struct TEvProgressHnswIndexBuild : TEventLocal<TEvProgressHnswIndexBuild, EvProgressHnswIndexBuild> {
        explicit TEvProgressHnswIndexBuild(ui64 buildId) : BuildId(buildId) {}
        const ui64 BuildId;
    };

    struct TEvIndexBuildingMakeABill: public TEventLocal<TEvIndexBuildingMakeABill, EvIndexBuildBilling> {
        const ui64 BuildId;
        const TInstant SendAt;

        TEvIndexBuildingMakeABill(ui64 id, TInstant sendAt)
            : BuildId(id)
            , SendAt(std::move(sendAt))
        {}
    };

    struct TEvImportSchemeReady: public TEventLocal<TEvImportSchemeReady, EvImportSchemeReady> {
        const ui64 ImportId;
        const ui32 ItemIdx;
        const bool Success;
        const TString Error;

        TEvImportSchemeReady(ui64 id, ui32 itemIdx, bool success, const TString& error)
            : ImportId(id)
            , ItemIdx(itemIdx)
            , Success(success)
            , Error(error)
        {}
    };

    struct TEvImportSchemaMappingReady: public TEventLocal<TEvImportSchemaMappingReady, EvImportSchemaMappingReady> {
        const ui64 ImportId;
        const bool Success;
        const TString Error;

        TEvImportSchemaMappingReady(ui64 id, bool success, const TString& error)
            : ImportId(id)
            , Success(success)
            , Error(error)
        {}
    };

    struct TEvImportKesusResult: public TEventLocal<TEvImportKesusResult, EvImportKesusResult> {
        const ui64 ImportId;
        const ui32 ItemIdx;
        const bool Success;
        const TString Error;

        TEvImportKesusResult(ui64 id, ui32 itemIdx, bool success, const TString& error)
            : ImportId(id)
            , ItemIdx(itemIdx)
            , Success(success)
            , Error(error)
        {}
    };

    struct TEvImportSchemeQueryResult: public TEventLocal<TEvImportSchemeQueryResult, EvImportSchemeQueryResult> {
        const ui64 ImportId;
        const ui32 ItemIdx;
        const Ydb::StatusIds::StatusCode Status;
        const std::variant<TString, NKikimrSchemeOp::TModifyScheme> Result;

        // failed query
        TEvImportSchemeQueryResult(ui64 id, ui32 itemIdx, Ydb::StatusIds::StatusCode status, TString&& error)
            : ImportId(id)
            , ItemIdx(itemIdx)
            , Status(status)
            , Result(error)
        {}

        // successful query
        TEvImportSchemeQueryResult(ui64 id, ui32 itemIdx, Ydb::StatusIds::StatusCode status, NKikimrSchemeOp::TModifyScheme&& preparedQuery)
            : ImportId(id)
            , ItemIdx(itemIdx)
            , Status(status)
            , Result(preparedQuery)
        {}
    };

    struct TEvExportSchemeUploadResult: public TEventLocal<TEvExportSchemeUploadResult, EvExportSchemeUploadResult> {
        const ui64 ExportId;
        const ui32 ItemIdx;
        const bool Success;
        const TString Error;

        TEvExportSchemeUploadResult(ui64 id, ui32 itemIdx, bool success, const TString& error)
            : ExportId(id)
            , ItemIdx(itemIdx)
            , Success(success)
            , Error(error)
        {}
    };

    struct TEvExportKesusTimeout: public TEventLocal<TEvExportKesusTimeout, EvExportKesusTimeout> {};

    struct TEvKesusResourcesDescribeResult: public TEventLocal<TEvKesusResourcesDescribeResult, EvKesusResourcesDescribeResult> {
        const bool Success;
        TVector<Ydb::RateLimiter::Resource> Resources;
        const TString Error;

        TEvKesusResourcesDescribeResult(bool success, TVector<Ydb::RateLimiter::Resource> resources, TString error)
            : Success(success)
            , Resources(std::move(resources))
            , Error(std::move(error))
        {}
    };

    struct TEvKesusSemaphoresDescribeResult: public TEventLocal<TEvKesusSemaphoresDescribeResult, EvKesusSemaphoresDescribeResult> {
        bool Success = false;
        TString Error;
        TVector<NKikimrKesus::TSemaphoreDescription> Semaphores;
    };

    struct TEvExportUploadMetadataResult: public TEventLocal<TEvExportUploadMetadataResult, EvExportUploadMetadataResult> {
        const ui64 ExportId;
        const bool Success;
        const TString Error;

        TEvExportUploadMetadataResult(ui64 id, bool success, const TString& error)
            : ExportId(id)
            , Success(success)
            , Error(error)
        {}
    };

    struct TEvExportCompletionUploadResult: public TEventLocal<TEvExportCompletionUploadResult, EvExportCompletionUploadResult> {
        const ui64 ExportId;
        const ui32 ItemIdx; // Max<ui32>() denotes the operation marker.
        const bool Success;
        const TString Error;

        TEvExportCompletionUploadResult(ui64 exportId, ui32 itemIdx, bool success, const TString& error)
            : ExportId(exportId)
            , ItemIdx(itemIdx)
            , Success(success)
            , Error(error)
        {}
    };

    struct TEvServerlessStorageBilling: public TEventLocal<TEvServerlessStorageBilling, EvServerlessStorageBilling> {
        TEvServerlessStorageBilling()
        {}
    };

    struct TEvCleanDroppedPaths : public TEventLocal<TEvCleanDroppedPaths, EvCleanDroppedPaths> {
        TEvCleanDroppedPaths() = default;
    };

    struct TEvCleanDroppedSubDomains : public TEventLocal<TEvCleanDroppedSubDomains, EvCleanDroppedSubDomains> {
        TEvCleanDroppedSubDomains() = default;
    };

    struct TEvSubscribeToShardDeletion : public TEventLocal<TEvSubscribeToShardDeletion, EvSubscribeToShardDeletion> {
        TShardIdx ShardIdx;

        explicit TEvSubscribeToShardDeletion(const TShardIdx& shardIdx)
            : ShardIdx(shardIdx)
        { }
    };

    struct TEvNotifyShardDeleted : public TEventLocal<TEvNotifyShardDeleted, EvNotifyShardDeleted> {
        TShardIdx ShardIdx;

        explicit TEvNotifyShardDeleted(const TShardIdx& shardIdx)
            : ShardIdx(shardIdx)
        { }
    };

    struct TEvTestNotifySubdomainCleanup : public TEventLocal<TEvTestNotifySubdomainCleanup, EvTestNotifySubdomainCleanup> {
        TPathId SubdomainPathId;

        explicit TEvTestNotifySubdomainCleanup(const TPathId& subdomainPathId)
            : SubdomainPathId(subdomainPathId)
        { }
    };

    struct TEvCompletePublication: public TEventLocal<TEvCompletePublication, EvCompletePublication> {
        const TOperationId OpId;
        const TPathId PathId;
        const ui64 Version;

        TEvCompletePublication(const TOperationId& opId, const TPathId& pathId, ui64 version)
            : OpId(opId)
            , PathId(pathId)
            , Version(version)
        {}

        TString ToString() const {
            return TStringBuilder() << ToStringHeader()
                                    << " {"
                                    << " OpId: " << OpId
                                    << " PathId: " << PathId
                                    << " Version: " << Version
                                    << " }";
        }
    };

    struct TEvCompleteBarrier: public TEventLocal<TEvCompleteBarrier, EvCompleteBarrier> {
        const TTxId TxId;
        const TString Name;

        TEvCompleteBarrier(const TTxId txId, const TString name)
            : TxId(txId)
            , Name(name)
        {}

        TString ToString() const {
            return TStringBuilder() << ToStringHeader()
                                    << " {"
                                    << " TxId: " << TxId
                                    << " Name: " << Name
                                    << " }";
        }
    };

    struct TEvPersistTableStats: public TEventLocal<TEvPersistTableStats, EvPersistTableStats> {
        TEvPersistTableStats() = default;
    };

    // Self-event: a split/merge slot may have freed -- re-evaluate deferred candidates fairly
    // (round-robin across tables). At most one is in flight (coalesced via SplitMergeRevisitScheduled).
    struct TEvRevisitSplitMerge: public TEventLocal<TEvRevisitSplitMerge, EvRevisitSplitMerge> {
        TEvRevisitSplitMerge() = default;
    };

    struct TEvPersistTopicStats: public TEventLocal<TEvPersistTopicStats, EvPersistTopicStats> {
        TEvPersistTopicStats() = default;
    };

    struct TEvConsoleConfigsTimeout: public TEventLocal<TEvConsoleConfigsTimeout, EvConsoleConfigsTimeout> {
    };

    struct TEvRunCdcStreamScan: public TEventLocal<TEvRunCdcStreamScan, EvRunCdcStreamScan> {
        const TPathId StreamPathId;

        TEvRunCdcStreamScan(const TPathId& streamPathId)
            : StreamPathId(streamPathId)
        {}
    };

    struct TEvRunIncrementalRestore: public TEventLocal<TEvRunIncrementalRestore, EvRunIncrementalRestore> {
        const TPathId BackupCollectionPathId;
        const TOperationId OperationId;
        const TVector<TString> IncrementalBackupNames;

        TEvRunIncrementalRestore(const TPathId& backupCollectionPathId, const TOperationId& operationId, const TVector<TString>& incrementalBackupNames)
            : BackupCollectionPathId(backupCollectionPathId)
            , OperationId(operationId)
            , IncrementalBackupNames(incrementalBackupNames)
        {}

    };

    struct TEvProgressIncrementalRestore : public TEventLocal<TEvProgressIncrementalRestore, EvProgressIncrementalRestore> {
        ui64 OperationId;

        explicit TEvProgressIncrementalRestore(ui64 operationId)
            : OperationId(operationId)
        {}
    };

    struct TEvSendBaseStatsToSA: public TEventLocal<TEvSendBaseStatsToSA, EvSendBaseStatsToSA> {
    };

    struct TEvRetryNodeSubscribe : public TEventLocal<TEvRetryNodeSubscribe, EvRetryNodeSubscribe> {
        ui32 NodeId;

        explicit TEvRetryNodeSubscribe(ui32 nodeId)
            : NodeId(nodeId)
        { }
    };

    struct TEvAddNewShardToShred : public TEventLocal<TEvAddNewShardToShred, EvAddNewShardToShred> {
        const std::vector<TShardIdx> Shards;

        TEvAddNewShardToShred(std::vector<TShardIdx>&& shards)
            : Shards(std::move(shards))
        {}
    };

    struct TEvContinuousBackupCleanerResult : public NActors::TEventLocal<TEvContinuousBackupCleanerResult, EvContinuousBackupCleanerResult> {
    public:
        TEvContinuousBackupCleanerResult(ui64 backupId, TPathId item, bool success, const TString& error = "")
            : BackupId(backupId)
            , Item(item)
            , Success(success)
            , Error(error)
        {}

        const ui64 BackupId = 0;
        const TPathId Item;
        const bool Success = false;
        const TString Error;
    };

    struct TEvProgressTablePartitionsFormatSweep
        : public TEventLocal<TEvProgressTablePartitionsFormatSweep, EvProgressTablePartitionsFormatSweep>
    {};

    // Sent self->self post-commit when a CopyTable sub-op of a tracked full backup finishes.
    struct TEvFullBackupItemDone : public NActors::TEventLocal<TEvFullBackupItemDone, EvFullBackupItemDone> {
        TEvFullBackupItemDone(ui64 fullBackupId, TPathId dstPathId, bool success)
            : FullBackupId(fullBackupId)
            , DstPathId(dstPathId)
            , Success(success)
        {}

        const ui64 FullBackupId;
        const TPathId DstPathId;
        const bool Success;
    };

    struct TEvProgressForcedCompaction : TEventLocal<TEvProgressForcedCompaction, EvProgressForcedCompaction> {
        TEvProgressForcedCompaction()
        {}
    };

    // Sent by the DevUI move-shard actor once Hive acks, to persist the shard's new channel
    // bindings in a dedicated tx. That tx also answers the HTTP request (from Complete()), so
    // success is reported only after the binding is durable. HttpSender: the request's sender;
    // HiveReply: the already-serialized Hive response to hand back.
    struct TEvMoveShardToStoragePool : public TEventLocal<TEvMoveShardToStoragePool, EvMoveShardToStoragePool> {
        TShardIdx ShardIdx;
        TChannelsBindings NewBindings;
        TActorId HttpSender;
        TString HiveReply;

        TEvMoveShardToStoragePool(const TShardIdx& shardIdx, TChannelsBindings newBindings, const TActorId& httpSender, TString hiveReply)
            : ShardIdx(shardIdx)
            , NewBindings(std::move(newBindings))
            , HttpSender(httpSender)
            , HiveReply(std::move(hiveReply))
        {}
    };

    // Sent by TStatsParserActor back to the schemeshard after it parsed a raw
    // TEvDataShard::TEvPeriodicTableStats. Carries the same handle (not just the record) so the
    // original datashard Sender survives for VerifySplitAndRequestStats, and the schemeshard's
    // Get() is a cache hit rather than a second parse.
    struct TEvPeriodicTableStatsParsed : public TEventLocal<TEvPeriodicTableStatsParsed, EvPeriodicTableStatsParsed> {
        TEvDataShard::TEvPeriodicTableStats::TPtr Ev;

        explicit TEvPeriodicTableStatsParsed(TEvDataShard::TEvPeriodicTableStats::TPtr&& ev)
            : Ev(std::move(ev))
        {}
    };

}; // TEvPrivate

} // NSchemeShard
} // NKikimr
