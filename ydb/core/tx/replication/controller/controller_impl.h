#pragma once

#include "global_write_txs.h"
#include "logging.h"
#include "nodes_manager.h"
#include "partition_split_merge_transitions.h"
#include "private_events.h"
#include "public_events.h"
#include "replica_checksum_table.h"
#include "replication.h"
#include "schema.h"
#include "schema_sync.h"
#include "session_info.h"
#include "sys_params.h"
#include "worker_lag_expiry_queue.h"

#include <ydb/core/base/blobstorage.h>
#include <ydb/core/base/defs.h>
#include <ydb/core/base/row_version.h>
#include <ydb/core/control/lib/immediate_control_board_wrapper.h>
#include <ydb/core/protos/counters_replication.pb.h>
#include <ydb/core/tablet/tablet_counters.h>
#include <ydb/core/tablet_flat/tablet_flat_executed.h>
#include <ydb/core/tx/replication/checksum/checksum.h>
#include <ydb/core/tx/replication/service/service.h>
#include <ydb/core/tx/tx_allocator_client/actor_client.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/core/util/backoff.h>

#include <ydb/library/actors/core/interconnect.h>
#include <ydb/library/yverify_stream/yverify_stream.h>

#include <util/generic/deque.h>
#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/generic/map.h>
#include <util/generic/set.h>
#include <util/stream/fwd.h>

#include <memory>
#include <optional>

namespace NKikimr::NReplication::NController {

THolder<TEvTxUserProxy::TEvProposeTransaction> MakeCommitProposal(
    ui64 writeTxId, const TVector<TString>& tables);

class TController
    : public TActor<TController>
    , public NTabletFlatExecutor::TTabletExecutedFlat
{
public:
    class TTxBase: public NTabletFlatExecutor::TTransactionBase<TController> {
    public:
        TTxBase(const TString& name, TController* self)
            : TTransactionBase(self)
            , TxLogPrefix(CreateTabletLogPrefix(self, name))
        {
        }

    protected:
        const NActors::NStructuredLog::TStructuredMessage TxLogPrefix;
    };

private:
    using Schema = TControllerSchema;

    // TODO(ilnaz): configurable
    static constexpr ui64 MaxOpenTxIds = 5;
    static constexpr ui64 MinAllocatedTxIds = 3;
    static constexpr TGlobalWriteTxsConfig GlobalWriteTxsConfig{.MaxOpenWriteTxs = MaxOpenTxIds};
    static constexpr TAllocatedTxIdsConfig AllocatedTxIdsConfig{.MinTxIds = MinAllocatedTxIds};

    enum class ESchemaBarrierPhase: ui8 {
        Collecting = 1,
        Altering = 2,
        Applied = 3,
        Error = 4,
        Verifying = 5,
    };

    struct TSchemaBarrier {
        ESchemaBarrierPhase Phase = ESchemaBarrierPhase::Collecting;
        NKikimrReplication::TSchemaChange Schema;
        THashSet<TWorkerId> ExpectedWorkers;
        THashSet<TWorkerId> ReportedWorkers;
        THashSet<TWorkerId> IndexMetadataWorkers;
        THashSet<TWorkerId> AppliedWorkers;
        THashSet<TWorkerId> CompletedWorkers;
        THashMap<TWorkerId, ui64> WorkerOffsets;
        ui64 DstAlterTxId = 0;
        TString DstAlterBuildIndex;
        TVector<ui64> WriteTxIdsBeforeSchemaChange;

        const TVector<ui64>& FreezeWriteTxIdsBeforeSchemaChange(const TAssignedTxIds& assignedTxIds);

        bool IsDestinationSchemaReady() const {
            return Phase == ESchemaBarrierPhase::Verifying || Phase == ESchemaBarrierPhase::Applied;
        }

        bool AreAllWorkersCompleted() const {
            return CompletedWorkers.size() == ExpectedWorkers.size();
        }

        void EraseWorker(const TWorkerId& id) {
            ExpectedWorkers.erase(id);
            ReportedWorkers.erase(id);
            IndexMetadataWorkers.erase(id);
            AppliedWorkers.erase(id);
            CompletedWorkers.erase(id);
            WorkerOffsets.erase(id);
        }

        // Applied and Error are terminal phases; earlier phases may still
        // need a global heartbeat quorum, even before DDL starts.
        bool IsInProgress() const {
            return Phase != ESchemaBarrierPhase::Applied && Phase != ESchemaBarrierPhase::Error;
        }

        // Lifecycle changes also wait for the worker handshake after Applied.
        bool IsActive() const {
            return IsInProgress()
                || (Phase == ESchemaBarrierPhase::Applied && !AreAllWorkersCompleted());
        }
    };

    struct TSchemaBarrierRelease {
        NKikimrReplication::TSchemaChange Change;
        TVector<std::pair<TWorkerId, ui64>> Workers;

        void Prepare(const std::pair<ui64, ui64>& key, TSchemaBarrier& barrier, ESchemaBarrierPhase phase, NIceDb::TNiceDb& db);
        void Send(TController& controller, const TActorContext& ctx) const;
    };

    struct TDoneWait {
        TMonotonic Deadline;
        bool Expired = false;
    };

    struct TChecksumCleanup {
        struct TSnapshotToDiscard {
            TString Database;
            TString Path;
            TRowVersion Version;
        };

        TVector<TSchemaBarrierRelease> Barriers;
        TVector<TSnapshotToDiscard> Snapshots;

        void Complete(TController& controller, const TActorContext& ctx) const;
    };

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::REPLICATION_CONTROLLER_ACTOR;
    }

    explicit TController(const TActorId& tablet, TTabletStorageInfo* info);

private:
    // tablet overrides
    void OnDetach(const TActorContext& ctx) override;
    void OnTabletDead(TEvTablet::TEvTabletDead::TPtr& ev, const TActorContext& ctx) override;
    void OnActivateExecutor(const TActorContext& ctx) override;
    void DefaultSignalTabletActive(const TActorContext& ctx) override;
    bool OnRenderAppHtmlPage(NMon::TEvRemoteHttpInfo::TPtr ev, const TActorContext& ctx) override;
    bool RenderMonitoring(TStringStream& out, ui64 replicationId, ui32 page) const;
    TStringBuf GetMonitoringBootStatus(const TWorkerId& id) const;

    // state functions
    STFUNC(StateInit);
    STFUNC(StateDatabaseResolve);
    STFUNC(StateWork);

    void Cleanup(const TActorContext& ctx);
    void SwitchToDatabaseResolve(const TActorContext& ctx);
    void SwitchToWork(const TActorContext& ctx);
    void Reset();

    // handlers
    void Handle(TEvController::TEvCreateReplication::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvController::TEvAlterReplication::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvController::TEvDropReplication::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvController::TEvDescribeReplication::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPrivate::TEvDropReplication::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPrivate::TEvDiscoveryTargetsResult::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPrivate::TEvSchemaRoundResult::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPrivate::TEvRunSchemaSyncRound::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPrivate::TEvAssignStreamName::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPrivate::TEvCreateStreamResult::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPrivate::TEvDropStreamResult::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPrivate::TEvCreateDstResult::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPrivate::TEvAlterDstResult::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPrivate::TEvDropDstResult::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPrivate::TEvResolveSecretResult::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPrivate::TEvResolveResourceIdResult::TPtr& ev, const TActorContext& ctx);
    void HandleDatabaseResolve(TEvPrivate::TEvResolveTenantResult::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPrivate::TEvResolveTenantResult::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPrivate::TEvUpdateTenantNodes::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPrivate::TEvProcessQueues::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPrivate::TEvRestoreSession::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPrivate::TEvBootPersistedWorkers::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPrivate::TEvRemoveWorker::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPrivate::TEvCompleteWorkerSet::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPrivate::TEvResumeDeferredAlter::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPrivate::TEvSchemaChangeDstAlterTxId::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPrivate::TEvSchemaChangeDstAlterResult::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPrivate::TEvDescribeTargetsResult::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPrivate::TEvRequestCreateStream::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPrivate::TEvRequestDropStream::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPrivate::TEvCancelCreateStream::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPrivate::TEvCancelDropStream::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvDiscovery::TEvDiscoveryData::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvDiscovery::TEvError::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvService::TEvStatus::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvService::TEvWorkerStatus::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvService::TEvRunWorker::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvService::TEvWorkerDataEnd::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvService::TEvGetTxId::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvService::TEvHeartbeat::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvService::TEvIndexBuildProgress::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvService::TEvSchemaChangeReport::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvService::TEvSourceOffsetReport::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvTxAllocatorClient::TEvAllocateResult::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvTxUserProxy::TEvProposeTransactionStatus::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPrivate::TEvRetryCommit::TPtr& ev, const TActorContext& ctx);
    std::optional<TEvPrivate::TEvRetryCommit::EKind> FindCommitKind(ui64 writeTxId) const;
    void ProcessCommitStatus(TEvTxUserProxy::TEvProposeTransactionStatus::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvInterconnect::TEvNodeDisconnected::TPtr& ev, const TActorContext& ctx);

    void CreateSession(ui32 nodeId, const TActorContext& ctx);
    void DeleteSession(ui32 nodeId, const TActorContext& ctx);
    void CloseSession(ui32 nodeId, const TActorContext& ctx);
    void ScheduleProcessQueues();
    void ProcessBootQueue(const TActorContext& ctx);
    void ProcessStopQueue(const TActorContext& ctx);
    bool CanRunTargetWorkers(ui64 replicationId, ui64 targetId) const;
    bool IsValidWorker(const TWorkerId& id) const;
    bool HasWorkerSession(const TWorkerId& id, ui32 nodeId) const;
    bool TracksSourceOffsets(const TWorkerId& id) const;
    // A ROW index build ends its fill on a heartbeat that older writers cannot read.
    bool NeedsRowIndexHeartbeats(const TWorkerId& id) const;
    void SetReplicationError(TReplication& replication, const TReplication::ITarget& target) const;
    void DeleteProcessedSourceOffsets(ui64 replicationId, ui64 targetId, NIceDb::TNiceDb&);
    void StopWorkersForMismatch(ui64 replicationId, const TActorContext& ctx);
    void StopIndexedTableWorkers(const std::pair<ui64, ui64>& key);
    TWorkerInfo* GetOrCreateWorker(const TWorkerId& id);
    void BootWorker(ui32 nodeId, const TWorkerId& id, const NKikimrReplication::TRunWorkerCommand& cmd);
    void ReplaySchemaChangeRecovery(ui32 nodeId, const TWorkerId& id);
    void SendSchemaChangeResult(const TWorkerId& id, const NKikimrReplication::TSchemaChange& schema,
        ui64 offset, bool applied, bool completed, const TActorContext& ctx);
    void StopWorker(ui32 nodeId, const TWorkerId& id);
    void RemoveWorker(const TWorkerId& id, const TActorContext& ctx);
    bool MaybeRemoveWorker(const TWorkerId& id, const TActorContext& ctx);
    void RemoveParentsWithReadyChildren(const TActorContext& ctx);
    TReplication::ITarget* FindTarget(const TWorkerId& id) const;
    bool IsHeartbeatParticipant(const TWorkerId& id) const;
    size_t CountHeartbeatParticipants() const;
    bool IsBeforeFirstInitialScanCommit(const TReplication& replication) const;
    bool ShouldShareFirstWriteTx(const TReplication& replication) const;
    bool ShouldJoinFirstWriteTx(const TReplication& replication) const;
    void AllocateTxIds(const TActorContext& ctx);
    void SaveGlobalWriteTxs(NIceDb::TNiceDb& db);
    TVector<TString> GetCommitTablePaths(const TRowVersion& version) const;
    bool CanCommitIndexBuilds(const TRowVersion& version) const;
    void UpdateLag(const TWorkerId& id, TDuration lag);
    void UpdateLagCounters();
    void UpdateSchemaSyncCounters(ui64 rid); // recounts one replication
    void UpdateSchemaSyncCounters();
    void InvalidateLag(const TWorkerId& id);
    void ScheduleLagExpiry(const TActorContext& ctx);
    void Handle(TEvPrivate::TEvExpireWorkerLag::TPtr& ev, const TActorContext& ctx);
    void UpdateStats(const TWorkerId& id, const NKikimrReplication::TWorkerStats& stats);
    void UpdateStats(const TWorkerId& id, NKikimrReplication::TEvWorkerStatus::EStatus status);
    void ProcessCreateStreamQueue(const TActorContext& ctx);
    void ProcessDropStreamQueue(const TActorContext& ctx);
    void RemoveTarget(NIceDb::TNiceDb& db, TReplication& replication, ui64 targetId);
<<<<<<< HEAD
    static void SaveNotReplicatedIndexes(NIceDb::TNiceDb& db, ui64 rid, TReplication::ITarget& target,
        const TVector<TString>& indexes, const TActorContext& ctx);
=======
    ui64 PersistNewTarget(NIceDb::TNiceDb& db, TReplication& replication,
        const TEvPrivate::TEvDiscoveryTargetsResult::TAddEntry& entry);
    static void SaveNotReplicatedIndexes(NIceDb::TNiceDb& db, ui64 rid, TReplication::ITarget& target,
        const TVector<TString>& indexes, const TActorContext& ctx);
    void StartSchemaObjectRemoval(NIceDb::TNiceDb& db, TReplication& replication, ui64 objectId);
    TSchemaObject* FindSchemaObject(TReplication& replication, const TReplication::ITarget& target) const;
    bool AwaitsAdoption(TReplication& replication, const TReplication::ITarget& target) const; // legacy, not classified yet
    TVector<ui64> CollectSchemaObjectTargets(TReplication& replication, const TSchemaObject& object) const;
    bool IsSchemaSyncRemoval(TReplication& replication, const TReplication::ITarget& target) const;
    bool IsFailedSchemaSyncRemoval(TReplication& replication, const TReplication::ITarget& target) const;
    bool RetryFailedSchemaSyncRemovals(NIceDb::TNiceDb& db, TReplication& replication); // under DONE no round retries them; true if any
    static bool HasIndexTargets(const TReplication& replication, const TReplication::ITarget& table);
    static bool IsParkedTable(const TReplication::ITarget& target);
    static void EraseSchemaSyncOnDone(NIceDb::TNiceDb& db, TReplication& replication);
    void RemoveSchemaObjectTargets(NIceDb::TNiceDb& db, TReplication& replication, ui64 objectId, bool retryFailed = true);
    void BlockSchemaObject(NIceDb::TNiceDb& db, TReplication& replication, ui64 objectId, const TString& issue, TInstant now);
<<<<<<< HEAD
    void ResumeSchemaObjectRemoval(NIceDb::TNiceDb& db, TReplication& replication, const TReplication::ITarget& target);
>>>>>>> 7c5ddc215ae (feat: follow the row tables under a directory in async replication schema sync (#61977))
=======
    // With now, a failed removal waits out the object's backoff; DONE and DROP retry it at once.
    void ResumeSchemaObjectRemoval(NIceDb::TNiceDb& db, TReplication& replication, const TReplication::ITarget& target,
        std::optional<TInstant> now);
>>>>>>> 213fefb3031 (fix: schema sync rounds survive clock steps and restarts (#63133))

    // local transactions
    class TTxInitSchema;
    class TTxInit;
    class TTxMonitoring;
    class TTxCreateReplication;
    class TTxAlterReplication;
    class TTxDropReplication;
    class TTxDescribeReplication;
    class TTxDiscoveryTargetsResult;
    class TTxSchemaSyncRoundResult;
    class TTxAssignStreamName;
    class TTxCreateStreamResult;
    class TTxDropStreamResult;
    class TTxCreateDstResult;
    class TTxAlterDstResult;
    class TTxDropDstResult;
    class TTxResolveDatabaseResult;
    class TTxResolveSecretResult;
    class TTxResolveResourceIdResult;
    class TTxWorkerError;
    class TTxSourceOffsetReport;
    class TTxAssignTxId;
    class TTxHeartbeat;
    class TTxIndexBuild;
    class TTxIndexReady;
    class TTxCommitChanges;
    class TTxRunWorker;
    class TTxRemoveWorker;
    class TTxCompleteWorkerSet;
    class TTxChecksum;
    class TTxChecksumSnapshot;
    class TTxSchemaChangeReport;
    class TTxSchemaChangeWorkerDataEnd;
    class TTxSchemaChangeDstAlterTxId;
    class TTxSchemaChangeDstAlterResult;
    class TTxResumeDeferredAlter;

    // tx runners
    void RunTxInitSchema(const TActorContext& ctx);
    void RunTxInit(const TActorContext& ctx);
    void RunTxCreateReplication(TEvController::TEvCreateReplication::TPtr& ev, const TActorContext& ctx);
    void RunTxAlterReplication(TEvController::TEvAlterReplication::TPtr& ev, const TActorContext& ctx);
    void RunTxDropReplication(TEvController::TEvDropReplication::TPtr& ev, const TActorContext& ctx);
    void RunTxDropReplication(TEvPrivate::TEvDropReplication::TPtr& ev, const TActorContext& ctx);
    struct TDescribeStatsCarry {
        TInstant Deadline;
        // The caller's own stats from earlier rounds of this source revision, newest first.
        ui64 Revision = 0;
        TVector<std::shared_ptr<const TEvPrivate::TEvDescribeTargetsResult::TResult>> Stats;
    };
    void RunTxDescribeReplication(TEvController::TEvDescribeReplication::TPtr& ev, const TActorContext& ctx,
        std::optional<TDescribeStatsCarry> carry = std::nullopt);
    void RunTxDescribeReplication(TEvPrivate::TEvDescribeTargetsResult::TPtr& ev, const TActorContext& ctx);
    void RunTxDiscoveryTargetsResult(TEvPrivate::TEvDiscoveryTargetsResult::TPtr& ev, const TActorContext& ctx);
    void RunTxSchemaSyncRoundResult(TEvPrivate::TEvSchemaRoundResult::TPtr& ev, const TActorContext& ctx);
    void RunTxAssignStreamName(TEvPrivate::TEvAssignStreamName::TPtr& ev, const TActorContext& ctx);
    void RunTxCreateStreamResult(TEvPrivate::TEvCreateStreamResult::TPtr& ev, const TActorContext& ctx);
    void RunTxDropStreamResult(TEvPrivate::TEvDropStreamResult::TPtr& ev, const TActorContext& ctx);
    void RunTxCreateDstResult(TEvPrivate::TEvCreateDstResult::TPtr& ev, const TActorContext& ctx);
    void RunTxAlterDstResult(TEvPrivate::TEvAlterDstResult::TPtr& ev, const TActorContext& ctx);
    void RunTxDropDstResult(TEvPrivate::TEvDropDstResult::TPtr& ev, const TActorContext& ctx);
    void RunTxResolveDatabaseResult(TEvPrivate::TEvResolveTenantResult::TPtr& ev, const TActorContext& ctx);
    void RunTxResolveSecretResult(TEvPrivate::TEvResolveSecretResult::TPtr& ev, const TActorContext& ctx);
    void RunTxResolveResourceIdResult(TEvPrivate::TEvResolveResourceIdResult::TPtr& ev, const TActorContext& ctx);
    void RunTxWorkerError(const TWorkerId& id, const TString& error, const TActorContext& ctx, bool sourceOffsetMismatch = false, TMaybe<ui64> sourceCommittedOffset = Nothing());
    void RunTxAssignTxId(const TActorContext& ctx);
    void RunTxHeartbeat(const TActorContext& ctx);
    void RunTxIndexBuild(const TActorContext& ctx);
    void RunTxIndexReadyTxId(TEvPrivate::TEvSchemaChangeDstAlterTxId::TPtr& ev, const TActorContext& ctx);
    void RunTxIndexReadyResult(TEvPrivate::TEvSchemaChangeDstAlterResult::TPtr& ev, const TActorContext& ctx);
    void RunTxRunWorker(TEvService::TEvRunWorker::TPtr& ev, const TActorContext& ctx);
    void RunTxRemoveWorker(const TWorkerId& id, const TActorContext& ctx);
    void RunTxCompleteWorkerSet(TEvPrivate::TEvCompleteWorkerSet::TPtr& ev, const TActorContext& ctx);
    void RunTxSchemaChangeReport(TEvService::TEvSchemaChangeReport::TPtr& ev, const TActorContext& ctx);
    void RunTxSchemaChangeWorkerDataEnd(const TWorkerId& id, const TActorContext& ctx);
    void RunTxSchemaChangeDstAlterTxId(TEvPrivate::TEvSchemaChangeDstAlterTxId::TPtr& ev, const TActorContext& ctx);
    void RunTxSchemaChangeDstAlterResult(TEvPrivate::TEvSchemaChangeDstAlterResult::TPtr& ev, const TActorContext& ctx);
    void RunTxResumeDeferredAlter(TEvPrivate::TEvResumeDeferredAlter::TPtr& ev, const TActorContext& ctx);

    void Handle(NChecksum::TEvSnapshot::TPtr& ev, const TActorContext& ctx);
    void Handle(NChecksum::TEvResult::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvents::TEvWakeup::TPtr& ev, const TActorContext& ctx);
    TReplicaChecksumTable* FindOrCreateReplicaCheck(
        const std::pair<ui64, ui64>& key, const NKikimrReplication::TSchemaChange& schema, NIceDb::TNiceDb& db, TInstant now);
    void ObserveChecksumResult(
        const std::pair<ui64, ui64>& key,
        const NKikimrReplication::TSchemaChange& schema,
        NIceDb::TNiceDb& db,
        TInstant now,
        TChecksumCleanup& cleanup);
    void StartChecksumSnapshot(
        const std::pair<ui64, ui64>& key, TRowVersion version, const TString& database, const TString& path, const TActorContext& ctx);
    TReplicaChecksumTable* FindReplicaCheck(const std::pair<ui64, ui64>& key, TRowVersion version);
    void ReleaseReplicaCheckIfNeeded(
        const std::pair<ui64, ui64>& key, TReplicaChecksumTable& check, NIceDb::TNiceDb& db, TChecksumCleanup& cleanup);
    void SaveChecksumChanges(const std::pair<ui64, ui64>& key, TReplicaChecksumTable& check, NIceDb::TNiceDb& db);
    bool HasChecksumReads(const std::pair<ui64, ui64>& key) const;
    bool AbortChecksums(const TReplication& replication, NIceDb::TNiceDb& db, TInstant now);
    void RunTxChecksum(const TActorContext& ctx);
    void ProgressChecksumsAndAlters(const TActorContext& ctx);

    void StartSchemaChangeDstAlter(const std::pair<ui64, ui64>& key, const TActorContext& ctx);
    void StopSchemaChangeDstAlter(const std::pair<ui64, ui64>& key, const TActorContext& ctx);
    void EraseSchemaBarrier(NIceDb::TNiceDb& db, const std::pair<ui64, ui64>& key);
    bool HasActiveSchemaBarrier(ui64 replicationId) const;
    bool HasWorkBeforeAlter(ui64 replicationId) const;
    bool HasPendingAlter(ui64 replicationId) const;
    bool ShouldPauseTargetsUntilDone(const TReplication& replication) const;
    void PauseAlteringTargets(NIceDb::TNiceDb& db, const TReplication& replication) const;
    void UpdateDoneWait(ui64 replicationId, NIceDb::TNiceDb& db, const TActorContext& ctx);
    bool CanProposeGlobalCommit(const TReplication& replication) const;
    std::optional<TAssignedWriteTx> FindGlobalWriteTxToCommit(const TReplication& replication) const;
    bool IsReadingWorker(const TWorkerId& id) const;
    void AddReadingSchemaBarrierWorker(TSchemaBarrier& barrier, const TWorkerId& id, NIceDb::TNiceDb& db);
    void EraseSchemaBarrier(NIceDb::TNiceDb& db, const std::pair<ui64, ui64>& key);
    void MaybeResumeDeferredAlter(ui64 replicationId, const TActorContext& ctx);
    bool EraseSchemaBarrierWorker(const TWorkerId& id, NIceDb::TNiceDb& db, const TActorContext& ctx);
    bool AdvanceCollectingSchemaBarrier(const std::pair<ui64, ui64>& key, TSchemaBarrier& barrier, NIceDb::TNiceDb& db, const TActorContext& ctx);
    void StartCollectedSchemaBarrier(const std::pair<ui64, ui64>& key, const TActorContext& ctx);
    void MaybeResumeDeferredAlter(ui64 replicationId, const TActorContext& ctx);
    bool HasFreshHeartbeatQuorum(const TSchemaBarrier& barrier) const;
    bool HasUncommittedWriteTxBeforeSchemaChange(const TSchemaBarrier& barrier) const;
    bool BlocksGlobalCommit(const TSchemaBarrier& barrier) const;
    void AdvanceVerifyingSchemaBarriers(NIceDb::TNiceDb& db);

    void StartIndexReady(const std::pair<ui64, ui64>& key, const TActorContext& ctx);
    static bool IsCancelledIndexBuild(const NKikimrReplication::TIndexBuildState& build);
    static bool IsJoinedIndexBuild(const NKikimrReplication::TIndexBuildState& build, const TRowVersion& version);
    static void SaveIndexBuild(NIceDb::TNiceDb& db, const std::pair<ui64, ui64>& key,
        const NKikimrReplication::TIndexBuildState& build);

    // other
    template <typename T>
    TReplication::TPtr Add(ui64 id, const TPathId& pathId, T&& config, const TString& database) {
        auto replication = MakeIntrusive<TReplication>(id, pathId, std::forward<T>(config), database);
        {
            const auto res = Replications.emplace(id, replication);
            Y_VERIFY_S(res.second, "Duplication replication: " << id);
        }
        {
            const auto res = ReplicationsByPathId.emplace(pathId, replication);
            Y_VERIFY_S(res.second, "Duplication replication: " << pathId);
        }

        replication->SetLagChangedCallback([this] { UpdateLagCounters(); });
        replication->SetProgressCallback([this, id] { UpdateSchemaSyncCounters(id); });
        UpdateLagCounters();
        return replication;
    }

public:
    TReplication::TPtr Find(ui64 id) const;
    TReplication::TPtr Find(const TPathId& pathId) const;

private:
    TReplication::TPtr GetSingle() const;
    void Remove(ui64 id);

private:
    const NActors::NStructuredLog::TStructuredMessage LogPrefix;
    THolder<TTabletCountersBase> TabletCountersPtr;
    TTabletCountersBase* TabletCounters;

    TSysParams SysParams;
    THashMap<ui64, TReplication::TPtr> Replications;
    THashMap<TPathId, TReplication::TPtr> ReplicationsByPathId;
<<<<<<< HEAD
    THashMap<ui64, ui8> UnresolvedDatabaseReplications;
    static constexpr ui8 ResolveDatabaseAttemptsLimit = 5;
=======
    struct TTargetDescriberInfo {
        ui64 Revision = 0;
        THashSet<ui64> Targets;
        // The describer's own sender's earlier stats.
        TDescribeStatsCarry Carry;
        // Stats requesters attached to the describer, besides its own sender, with their earlier stats.
        TVector<std::pair<TActorId, TDescribeStatsCarry>> Waiters;
        // Stats requests replayed when the describer finishes, with their callers' deadlines.
        TVector<std::pair<TEvController::TEvDescribeReplication::TPtr, TDescribeStatsCarry>> Queued;
    };
    THashMap<TActorId, TTargetDescriberInfo> TargetDescriberInfos;
>>>>>>> 785c349f59c (fix: bound replication describe --stats fan-out to the source (#63131))

    TActorId DiscoveryCache;
    TNodesManager NodesManager;
    THashMap<ui32, TSessionInfo> Sessions;
    THashMap<TWorkerId, TWorkerInfo> Workers;
    struct TProcessedSourceOffset {
        ui64 NextOffset = 0;
        TMaybe<ui64> PersistedNextOffset;
    };
    THashMap<TWorkerId, TProcessedSourceOffset> ProcessedSourceOffsets;
    THashSet<ui64> ReplicationsWithSourceOffsetMismatch;
    TWorkerLagExpiryQueue LagExpiryQueue;
    bool LagExpiryScheduled = false;

    struct TSchemaSyncCounts {
        ui64 FailedTargets = 0;
        ui64 NotReplicatedObjects = 0;
        ui64 BlockedObjects = 0;
        ui64 PendingObjects = 0;
    };
    THashMap<ui64, TSchemaSyncCounts> SchemaSyncCounts;
    THashSet<TWorkerId> StoppingWorkers;
    THashSet<std::pair<ui64, ui64>> TargetsWithStoppedIndexedTable;
<<<<<<< HEAD
<<<<<<< HEAD
    THashSet<std::pair<ui64, ui64>> TargetsWithDeferredSchemaReport;
=======
>>>>>>> be0de52ea21 (fix replication : stop an indexed ROW table when one of its targets fails (#62666))
=======
    THashSet<std::pair<ui64, ui64>> TargetsWithDeferredSchemaReport;
>>>>>>> cacfa41c52a (fix replication : cancel index builds on DONE past barriers of other tables (#63027))
    static constexpr TDuration WorkerLagTimeout = TDuration::Seconds(60);
    THashSet<std::pair<ui64, ui64>> CompleteWorkerSets;
    TMap<std::pair<ui64, ui64>, TSchemaBarrier> SchemaBarriers;
    THashMap<std::pair<ui64, ui64>, TActorId> SchemaChangeDstAlterers;

    struct TTargetChecksums {
        TMap<TRowVersion, TReplicaChecksumTable> Checks;
        // Check state and retained comparisons have independent storage lifetimes.
        TSet<TRowVersion> CheckStateVersions;
        TSet<TRowVersion> Results;

        TReplicaChecksumTable* FindOrCreateCheck(TRowVersion version, TInstant now, bool create);
        void RestoreCheck(TRowVersion version, const TString& data);
        void RestoreResult(TRowVersion version, const TString& data);
        void Remove(const std::pair<ui64, ui64>& key, NIceDb::TNiceDb& db) const;
        void PruneResults(const std::pair<ui64, ui64>& key, NIceDb::TNiceDb& db);
        void PruneCheckStates(const std::pair<ui64, ui64>& key, const TSchemaBarrier* barrier, NIceDb::TNiceDb& db);
        bool ShouldReleaseBarrier(const TSchemaBarrier& barrier) const;
    };

    THashMap<std::pair<ui64, ui64>, TTargetChecksums> ChecksumStates;
    struct TChecksumQuery {
        std::pair<ui64, ui64> Target;
        TRowVersion SourceSnapshot;
    };
    THashMap<TActorId, TChecksumQuery> ChecksumQueries;
    bool ChecksumTimerScheduled = false;

    THashSet<ui64> DeferredAlters;
    THashMap<ui64, TDoneWait> DoneWaits;
    TControlWrapper DoneCommitTimeoutSeconds{30, 0, 86400};
    THashSet<TWorkerId> BootQueue;
    // Why the last boot pass held back a queued worker.
    THashMap<TWorkerId, TStringBuf> BootSkipReasons;
    THashSet<std::pair<TWorkerId, ui32>> StopQueue;
    THashSet<TWorkerId> RemoveQueue;
    TPartitionSplitMergeTransitions SplitMergeTransitions;

    bool ProcessQueuesScheduled = false;
    static constexpr ui32 ProcessBatchLimit = 100;
    static constexpr TDuration RestoreSessionInterval = TDuration::Seconds(1);
    static constexpr TDuration BootPersistedWorkersDelay = TDuration::Seconds(10);

    // create stream limiter
    TDeque<TActorId> RequestedCreateStream;
    THashSet<TActorId> InflightCreateStream;
    // drop stream limiter
    TDeque<TActorId> RequestedDropStream;
    THashSet<TActorId> InflightDropStream;

    TActorId TxAllocatorClient;
    bool AllocateTxIdInFlight = false;
    TAllocatedTxIds::TPtr AllocatedTxIds = MakeIntrusive<TAllocatedTxIds>(AllocatedTxIdsConfig); // got from tx allocator
    TIndexBuilds IndexBuilds;
    THashMap<TWorkerId, NKikimrReplication::TIndexBuildProgress> IndexBuildProgress;
    TDeque<TEvService::TEvIndexBuildProgress::TPtr> PendingIndexBuildProgress;
    TDeque<TEvService::TEvGetTxId::TPtr> PendingIndexTxIds;
    THashMap<ui64, std::pair<ui64, ui64>> IndexCommits;
    THashSet<ui64> CompletedIndexCommits;
    THashMap<std::pair<ui64, ui64>, TActorId> IndexReadyActors;
    bool IndexBuildTxInFlight = false;
    TMap<ui64, TRowVersion> CommittedVersions; // Completed global frontier per replication.
    THashSet<ui64> ReplicationsWithProposedFirstCommit;
    TGlobalWriteTxs GlobalWriteTxs{GlobalWriteTxsConfig, AllocatedTxIds}; // tx ids assigned to version
    TMap<TRowVersion, THashSet<ui32>> PendingTxId;
    bool AssignTxIdInFlight = false;

    THashSet<TWorkerId> WorkersWithHeartbeat;
    TMap<TRowVersion, THashSet<TWorkerId>> WorkersByHeartbeat;
    THashMap<TWorkerId, TRowVersion> PendingHeartbeats;
    bool PendingRecheck = false;
    bool ProcessHeartbeatsInFlight = false;
    ui64 CommittingTxId = 0;
    bool CommitRetryScheduled = false;
    THashMap<ui64, TBackoff> WriteTxIdToCommitBackoff;
    static constexpr TDuration CommitRetryInitialDelay = TDuration::MilliSeconds(100);
    static constexpr TDuration CommitRetryMaxDelay = TDuration::Seconds(10);

}; // TController

}
