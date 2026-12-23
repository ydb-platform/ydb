#include "controller.h"
#include "controller_impl.h"
#include "event_util.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/discovery/discovery.h>
#include <ydb/core/engine/minikql/flat_local_tx_factory.h>
#include <ydb/core/tablet/tablet_counters_protobuf.h>

#include <algorithm>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication {

namespace NController {

TController::TController(const TActorId& tablet, TTabletStorageInfo* info)
    : TActor(&TThis::StateInit)
    , TTabletExecutedFlat(info, tablet, new NMiniKQL::TMiniKQLFactory)
    , LogPrefix(CreateTabletLogPrefix(this))
    , TabletCountersPtr(new TProtobufTabletCounters<
             ESimpleCounters_descriptor,
             ECumulativeCounters_descriptor,
             EPercentileCounters_descriptor,
             ETxTypes_descriptor
        >())
    , TabletCounters(TabletCountersPtr.Get())
{
}

void TController::OnDetach(const TActorContext& ctx) {
    YDB_LOG_CREATE_CONTEXT(LogPrefix);
    YDB_LOG_TRACE_CTX(ctx, "OnDetach");
    Cleanup(ctx);
    Die(ctx);
}

void TController::OnTabletDead(TEvTablet::TEvTabletDead::TPtr&, const TActorContext& ctx) {
    YDB_LOG_CREATE_CONTEXT(LogPrefix);
    YDB_LOG_TRACE_CTX(ctx, "OnTabletDead");
    Cleanup(ctx);
    Die(ctx);
}

void TController::OnActivateExecutor(const TActorContext& ctx) {
    YDB_LOG_CREATE_CONTEXT(LogPrefix);
    YDB_LOG_TRACE_CTX(ctx, "OnActivateExecutor");
    Executor()->RegisterExternalTabletCounters(TabletCountersPtr.Release());
    TControlBoard::RegisterSharedControl(DoneCommitTimeoutSeconds, AppData(ctx)->Icb->ReplicationControls.DoneCommitTimeoutSeconds);
    RunTxInitSchema(ctx);
}

void TController::DefaultSignalTabletActive(const TActorContext&) {
    // nop
}

STFUNC(TController::StateInit) {
    YDB_LOG_CREATE_CONTEXT(LogPrefix,
        {"actorState", "StateInit"});
    StateInitImpl(ev, SelfId());
}

STFUNC(TController::StateDatabaseResolve) {
    YDB_LOG_CREATE_CONTEXT(LogPrefix,
        {"actorState", "StateDatabaseResolve"});
    switch (ev->GetTypeRewrite()) {
        HFunc(TEvPrivate::TEvResolveTenantResult, HandleDatabaseResolve);
    default:
        HandleDefaultEvents(ev, SelfId());
    }
}

STFUNC(TController::StateWork) {
    YDB_LOG_CREATE_CONTEXT(LogPrefix,
        {"actorState", "StateWork"});
    switch (ev->GetTypeRewrite()) {
        HFunc(NChecksum::TEvSnapshot, Handle);
        HFunc(NChecksum::TEvResult, Handle);
        HFunc(TEvents::TEvWakeup, Handle);
        HFunc(TEvController::TEvCreateReplication, Handle);
        HFunc(TEvController::TEvAlterReplication, Handle);
        HFunc(TEvController::TEvDropReplication, Handle);
        HFunc(TEvController::TEvDescribeReplication, Handle);
        HFunc(TEvPrivate::TEvDropReplication, Handle);
        HFunc(TEvPrivate::TEvDiscoveryTargetsResult, Handle);
        HFunc(TEvPrivate::TEvSchemaRoundResult, Handle);
        HFunc(TEvPrivate::TEvRunSchemaSyncRound, Handle);
        HFunc(TEvPrivate::TEvAssignStreamName, Handle);
        HFunc(TEvPrivate::TEvCreateStreamResult, Handle);
        HFunc(TEvPrivate::TEvDropStreamResult, Handle);
        HFunc(TEvPrivate::TEvCancelCreateStream, Handle);
        HFunc(TEvPrivate::TEvCancelDropStream, Handle);
        HFunc(TEvPrivate::TEvCreateDstResult, Handle);
        HFunc(TEvPrivate::TEvAlterDstResult, Handle);
        HFunc(TEvPrivate::TEvSchemaChangeDstAlterResult, Handle);
        HFunc(TEvPrivate::TEvSchemaChangeDstAlterTxId, Handle);
        HFunc(TEvPrivate::TEvDropDstResult, Handle);
        HFunc(TEvPrivate::TEvResolveSecretResult, Handle);
        HFunc(TEvPrivate::TEvResolveResourceIdResult, Handle);
        HFunc(TEvPrivate::TEvResolveTenantResult, Handle);
        HFunc(TEvPrivate::TEvUpdateTenantNodes, Handle);
        HFunc(TEvPrivate::TEvProcessQueues, Handle);
        HFunc(TEvPrivate::TEvExpireWorkerLag, Handle);
        HFunc(TEvPrivate::TEvRestoreSession, Handle);
        HFunc(TEvPrivate::TEvBootPersistedWorkers, Handle);
        HFunc(TEvPrivate::TEvRemoveWorker, Handle);
        HFunc(TEvPrivate::TEvCompleteWorkerSet, Handle);
        HFunc(TEvPrivate::TEvResumeDeferredAlter, Handle);
        HFunc(TEvPrivate::TEvDescribeTargetsResult, Handle);
        HFunc(TEvPrivate::TEvRequestCreateStream, Handle);
        HFunc(TEvPrivate::TEvRequestDropStream, Handle);
        HFunc(TEvDiscovery::TEvDiscoveryData, Handle);
        HFunc(TEvDiscovery::TEvError, Handle);
        HFunc(TEvService::TEvStatus, Handle);
        HFunc(TEvService::TEvWorkerStatus, Handle);
        HFunc(TEvService::TEvRunWorker, Handle);
        HFunc(TEvService::TEvWorkerDataEnd, Handle);
        HFunc(TEvService::TEvGetTxId, Handle);
        HFunc(TEvService::TEvHeartbeat, Handle);
        HFunc(TEvService::TEvIndexBuildProgress, Handle);
        HFunc(TEvService::TEvSchemaChangeReport, Handle);
        HFunc(TEvService::TEvSourceOffsetReport, Handle);
        HFunc(TEvTxAllocatorClient::TEvAllocateResult, Handle);
        HFunc(TEvTxUserProxy::TEvProposeTransactionStatus, Handle);
        HFunc(TEvPrivate::TEvRetryCommit, Handle);
        HFunc(TEvInterconnect::TEvNodeDisconnected, Handle);
    default:
        HandleDefaultEvents(ev, SelfId());
    }
}

void TController::Cleanup(const TActorContext& ctx) {
    for (auto& [_, replication] : Replications) {
        replication->SetLagChangedCallback({});
        replication->SetProgressCallback({});
        replication->Shutdown(ctx);
    }

    for (const auto& [_, actorId] : SchemaChangeDstAlterers) {
        Send(actorId, new TEvents::TEvPoison());
    }
    SchemaChangeDstAlterers.clear();

    for (const auto& [actor, _] : ChecksumQueries) {
        Send(actor, new TEvents::TEvPoison());
    }
    ChecksumQueries.clear();

    for (const auto& [_, actorId] : IndexReadyActors) {
        Send(actorId, new TEvents::TEvPoison());
    }
    IndexReadyActors.clear();

    if (auto actorId = std::exchange(DiscoveryCache, {})) {
        Send(actorId, new TEvents::TEvPoison());
    }

    for (const auto& [nodeId, _] : Sessions) {
        CloseSession(nodeId, ctx);
    }

    if (auto actorId = std::exchange(TxAllocatorClient, {})) {
        Send(actorId, new TEvents::TEvPoison());
    }

    NodesManager.Shutdown(ctx);
}

void TController::SwitchToDatabaseResolve(const TActorContext& ctx) {
    YDB_LOG_TRACE_CTX(ctx, "SwitchToDatabaseResolve");

    Become(&TThis::StateDatabaseResolve);
}

void TController::SwitchToWork(const TActorContext& ctx) {
    YDB_LOG_TRACE_CTX(ctx, "SwitchToWork");

    SignalTabletActive(ctx);
    Become(&TThis::StateWork);

    if (!DiscoveryCache) {
        DiscoveryCache = ctx.Register(CreateDiscoveryCache());
    }

    if (!TxAllocatorClient) {
        TxAllocatorClient = ctx.RegisterWithSameMailbox(CreateTxAllocatorClient(AppData(ctx)));
    }

    uint64_t unresolvedDatabaseReplications = 0;
    for (auto& [_, replication] : Replications) {
        const auto& tenant = replication->GetDatabase();
        if (tenant) {
            if (!NodesManager.HasTenant(tenant)) {
                YDB_LOG_INFO_CTX(ctx, "Discover tenant nodes",
                    {"tenant", tenant});
                NodesManager.DiscoverNodes(tenant, DiscoveryCache, ctx);
            }
        } else {
            ++unresolvedDatabaseReplications;
        }

        if (replication->GetConfig().HasSchemaSync() && !IsSchemaSync(replication->GetConfig())) {
            replication->ReportSchemaSyncFallback(ctx);
        }
        replication->Progress(ctx);
    }

    // Workers are persisted once allowed to run (a root, or all parents ended),
    // but their commands are not. Otherwise a child partition that is not running
    // anywhere is never read. Boot them after a grace period, so that workers still
    // running on nodes are re-adopted from TEvStatus first instead of being doubled.
    Schedule(BootPersistedWorkersDelay, new TEvPrivate::TEvBootPersistedWorkers());

    ProgressChecksumsAndAlters(ctx);
    RunTxIndexBuild(ctx);
    if (!GlobalWriteTxs.GetAssignedTxIds().empty()) {
        RunTxHeartbeat(ctx);
    }
    TabletCounters->Simple()[COUNTER_UNRESOLVED_DATABASE_REPLICATIONS] = unresolvedDatabaseReplications;
}

void TController::Reset() {
    SysParams.Reset();
    ProcessedSourceOffsets.clear();
    ReplicationsWithSourceOffsetMismatch.clear();
    for (auto& [_, replication] : Replications) {
        replication->SetLagChangedCallback({});
        replication->SetProgressCallback({});
    }
    Replications.clear();
    ReplicationsByPathId.clear();
    UpdateLagCounters();
<<<<<<< HEAD
    UnresolvedDatabaseReplications.clear();
=======
    SchemaSyncCounts.clear();
    UpdateSchemaSyncCounters();
>>>>>>> bee8a9dda46 (feat: schema sync degradation counters and describe warning (#63169))
    GlobalWriteTxs = TGlobalWriteTxs(GlobalWriteTxsConfig, AllocatedTxIds);
    CommittedVersions.clear();
    ReplicationsWithProposedFirstCommit.clear();
    Workers.clear();
    SplitMergeTransitions.Clear();
    LagExpiryQueue.Clear();
    LagExpiryScheduled = false;
    StoppingWorkers.clear();
    TargetsWithStoppedIndexedTable.clear();
<<<<<<< HEAD
<<<<<<< HEAD
    TargetsWithDeferredSchemaReport.clear();
=======
>>>>>>> be0de52ea21 (fix replication : stop an indexed ROW table when one of its targets fails (#62666))
=======
    TargetsWithDeferredSchemaReport.clear();
>>>>>>> cacfa41c52a (fix replication : cancel index builds on DONE past barriers of other tables (#63027))
    WorkersWithHeartbeat.clear();
    WorkersByHeartbeat.clear();
    CompleteWorkerSets.clear();
    SchemaBarriers.clear();
    ChecksumStates.clear();
    DeferredAlters.clear();
    DoneWaits.clear();
    WriteTxIdToCommitBackoff.clear();
    IndexBuilds.clear();
    IndexBuildProgress.clear();
    IndexCommits.clear();
    CompletedIndexCommits.clear();
    IndexReadyActors.clear();
    PendingIndexTxIds.clear();
    PendingIndexBuildProgress.clear();
    IndexBuildTxInFlight = false;
}

bool TController::HasActiveSchemaBarrier(ui64 replicationId) const {
    return AnyOf(SchemaBarriers, [replicationId](const auto& item) {
        return item.first.first == replicationId && item.second.IsActive();
    });
}

bool TController::HasWorkBeforeAlter(ui64 replicationId) const {
    if (HasActiveSchemaBarrier(replicationId) || AnyOf(ChecksumStates, [this, replicationId](const auto& item) {
        return item.first.first == replicationId && HasChecksumReads(item.first);
    }) || AnyOf(TargetsWithDeferredSchemaReport, [this, replicationId](const auto& key) {
        if (key.first != replicationId) {
            return false;
        }
        const auto replication = Find(replicationId);
        const auto* target = replication ? replication->FindTarget(key.second) : nullptr;
        return target && target->GetDstState() != TReplication::EDstState::Error;
    })) {
        return true;
    }

    const auto replication = Find(replicationId);
    if (!replication || replication->GetDesiredState() != TReplication::EState::Done) {
        return false;
    }
    if (AnyOf(IndexBuilds, [replicationId](const auto& item) {
            return item.first.first == replicationId
                && item.second.GetPhase() != NKikimrReplication::TIndexBuildState::READY
                && item.second.GetPhase() != NKikimrReplication::TIndexBuildState::CANCELLED;
        }))
    {
        return true;
    }
    // DONE stops Progress, so a schema-sync removal must finish first.
    return AnyOf(replication->GetTargets(), [&](const auto* target) {
        return IsSchemaSyncRemoval(*replication, *target) && !IsFailedSchemaSyncRemoval(*replication, *target);
    });
}

bool TController::HasPendingAlter(ui64 replicationId) const {
    if (HasWorkBeforeAlter(replicationId)) {
        return true;
    }

    const auto replication = GetSingle();
    if (!replication || replication->GetId() != replicationId
        || replication->GetDesiredState() != TReplication::EState::Done
        || !replication->GetConfig().GetConsistencySettings().HasGlobal())
    {
        return false;
    }

    const auto* wait = DoneWaits.FindPtr(replicationId);
    if (!wait && DeferredAlters.contains(replicationId)) {
        return false;
    }
    if (CommittingTxId && !CommitRetryScheduled) {
        return true;
    }
    if ((wait && wait->Expired) || ReplicationsWithSourceOffsetMismatch.contains(replicationId)) {
        return false;
    }

    return FindGlobalWriteTxToCommit(*replication).has_value()
        || (!GlobalWriteTxs.GetAssignedTxIds().empty() && CountHeartbeatParticipants() != WorkersWithHeartbeat.size());
}

bool TController::ShouldPauseTargetsUntilDone(const TReplication& replication) const {
    return replication.GetDesiredState() == TReplication::EState::Done
        && DeferredAlters.contains(replication.GetId())
        && !HasActiveSchemaBarrier(replication.GetId())
        && !IsSchemaSync(replication.GetConfig());
}

void TController::PauseAlteringTargets(NIceDb::TNiceDb& db, const TReplication& replication) const {
    for (auto* target : replication.GetTargets()) {
        if (target->GetDstState() != TReplication::EDstState::Alter || target->HasDstCreator()) {
            continue;
        }

        target->SetDstState(TReplication::EDstState::Paused);
        db.Table<Schema::Targets>().Key(replication.GetId(), target->GetId()).Update(
            NIceDb::TUpdate<Schema::Targets::DstState>(target->GetDstState()));
    }
}

void TController::UpdateDoneWait(ui64 replicationId, NIceDb::TNiceDb& db, const TActorContext& ctx) {
    const auto replication = Find(replicationId);
    if (!replication || !DeferredAlters.contains(replicationId)
        || replication->GetDesiredState() != TReplication::EState::Done
        || !replication->GetConfig().GetConsistencySettings().HasGlobal()
        || HasWorkBeforeAlter(replicationId))
    {
        DoneWaits.erase(replicationId);
        return;
    }

    auto [it, started] = DoneWaits.try_emplace(replicationId);
    auto& wait = it->second;
    if (started) {
        PauseAlteringTargets(db, *replication);
        const auto timeout = TDuration::Seconds(DoneCommitTimeoutSeconds);
        wait.Deadline = ctx.Monotonic() + timeout;
        ctx.Schedule(timeout, new TEvPrivate::TEvResumeDeferredAlter(replicationId));
        return;
    }
    if (wait.Expired || ctx.Monotonic() < wait.Deadline) {
        return;
    }

    wait.Expired = true;
    YDB_LOG_WARN_CTX(ctx, "Stop waiting for GLOBAL commits before DONE on timeout",
        {"rid", replicationId},
        {"committingTxId", CommittingTxId},
        {"committed", CommittedVersions.Value(replicationId, TRowVersion::Min())});
}

bool TController::CanProposeGlobalCommit(const TReplication& replication) const {
    if (replication.GetDesiredState() != TReplication::EState::Done) {
        return true;
    }

    const auto* wait = DoneWaits.FindPtr(replication.GetId());
    return DeferredAlters.contains(replication.GetId()) && (!wait || !wait->Expired);
}

void TController::MaybeResumeDeferredAlter(ui64 replicationId, const TActorContext& ctx) {
    if (DeferredAlters.contains(replicationId) && !HasPendingAlter(replicationId)) {
        ctx.Send(ctx.SelfID, new TEvPrivate::TEvResumeDeferredAlter(replicationId));
    }
}

bool TController::HasPendingAlter(ui64 replicationId) const {
    if (HasWorkBeforeAlter(replicationId)) {
        return true;
    }

    const auto replication = GetSingle();
    if (!replication || replication->GetId() != replicationId
        || replication->GetDesiredState() != TReplication::EState::Done
        || !replication->GetConfig().GetConsistencySettings().HasGlobal())
    {
        return false;
    }

    const auto* wait = DoneWaits.FindPtr(replicationId);
    if (!wait && DeferredAlters.contains(replicationId)) {
        return false;
    }
    if (CommittingTxId && !CommitRetryScheduled) {
        return true;
    }
    if ((wait && wait->Expired) || ReplicationsWithSourceOffsetMismatch.contains(replicationId)) {
        return false;
    }

    return FindGlobalWriteTxToCommit(*replication).has_value()
        || (!GlobalWriteTxs.GetAssignedTxIds().empty() && CountHeartbeatParticipants() != WorkersWithHeartbeat.size());
}

bool TController::ShouldPauseTargetsUntilDone(const TReplication& replication) const {
    return replication.GetDesiredState() == TReplication::EState::Done
        && DeferredAlters.contains(replication.GetId())
        && !HasActiveSchemaBarrier(replication.GetId());
}

void TController::PauseAlteringTargets(NIceDb::TNiceDb& db, const TReplication& replication) const {
    for (auto* target : replication.GetTargets()) {
        if (target->GetDstState() != TReplication::EDstState::Alter || target->HasDstCreator()) {
            continue;
        }

        target->SetDstState(TReplication::EDstState::Paused);
        db.Table<Schema::Targets>().Key(replication.GetId(), target->GetId()).Update(
            NIceDb::TUpdate<Schema::Targets::DstState>(target->GetDstState()));
    }
}

void TController::UpdateDoneWait(ui64 replicationId, NIceDb::TNiceDb& db, const TActorContext& ctx) {
    const auto replication = Find(replicationId);
    if (!replication || !DeferredAlters.contains(replicationId)
        || replication->GetDesiredState() != TReplication::EState::Done
        || !replication->GetConfig().GetConsistencySettings().HasGlobal()
        || HasWorkBeforeAlter(replicationId))
    {
        DoneWaits.erase(replicationId);
        return;
    }

    auto [it, started] = DoneWaits.try_emplace(replicationId);
    auto& wait = it->second;
    if (started) {
        PauseAlteringTargets(db, *replication);
        const auto timeout = TDuration::Seconds(DoneCommitTimeoutSeconds);
        wait.Deadline = ctx.Monotonic() + timeout;
        ctx.Schedule(timeout, new TEvPrivate::TEvResumeDeferredAlter(replicationId));
        return;
    }
    if (wait.Expired || ctx.Monotonic() < wait.Deadline) {
        return;
    }

    wait.Expired = true;
    YDB_LOG_WARN_CTX(ctx, "Stop waiting for GLOBAL commits before DONE on timeout",
        {"rid", replicationId},
        {"committingTxId", CommittingTxId},
        {"committed", CommittedVersions.Value(replicationId, TRowVersion::Min())});
}

bool TController::CanProposeGlobalCommit(const TReplication& replication) const {
    if (replication.GetDesiredState() != TReplication::EState::Done) {
        return true;
    }

    const auto* wait = DoneWaits.FindPtr(replication.GetId());
    return DeferredAlters.contains(replication.GetId()) && (!wait || !wait->Expired);
}

void TController::MaybeResumeDeferredAlter(ui64 replicationId, const TActorContext& ctx) {
    if (DeferredAlters.contains(replicationId) && !HasPendingAlter(replicationId)) {
        ctx.Send(ctx.SelfID, new TEvPrivate::TEvResumeDeferredAlter(replicationId));
    }
}

void TController::Handle(TEvController::TEvCreateReplication::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_TRACE_CTX(ctx, "Handle",
        {"ev", ev->Get()->ToString()});
    RunTxCreateReplication(ev, ctx);
}

void TController::Handle(TEvController::TEvAlterReplication::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_TRACE_CTX(ctx, "Handle",
        {"ev", ev->Get()->ToString()});
    RunTxAlterReplication(ev, ctx);
}

void TController::Handle(TEvController::TEvDropReplication::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_TRACE_CTX(ctx, "Handle",
        {"ev", ev->Get()->ToString()});
    RunTxDropReplication(ev, ctx);
}

void TController::Handle(TEvPrivate::TEvDropReplication::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_TRACE_CTX(ctx, "Handle",
        {"ev", ev->Get()->ToString()});
    RunTxDropReplication(ev, ctx);
}

void TController::Handle(TEvController::TEvDescribeReplication::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_TRACE_CTX(ctx, "Handle",
        {"ev", ev->Get()->ToString()});
    RunTxDescribeReplication(ev, ctx);
}

void TController::Handle(TEvPrivate::TEvDescribeTargetsResult::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_TRACE_CTX(ctx, "Handle",
        {"ev", ev->Get()->ToString()});
    RunTxDescribeReplication(ev, ctx);
}

void TController::Handle(TEvPrivate::TEvDiscoveryTargetsResult::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_TRACE_CTX(ctx, "Handle",
        {"ev", ev->Get()->ToString()});
    RunTxDiscoveryTargetsResult(ev, ctx);
}

void TController::Handle(TEvPrivate::TEvSchemaRoundResult::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_TRACE_CTX(ctx, "Handle",
        {"ev", ev->Get()->ToString()});
    RunTxSchemaSyncRoundResult(ev, ctx);
}

void TController::Handle(TEvPrivate::TEvRunSchemaSyncRound::TPtr& ev, const TActorContext& ctx) {
    if (auto replication = Find(ev->Get()->ReplicationId)) {
        if (ev->Get()->Request) {
            replication->OnHeldRecheck();
            replication->RequestSchemaRound();
        } else {
            replication->OnSchemaRoundTimer();
        }
        replication->Progress(ctx);
    }
}

void TController::Handle(TEvPrivate::TEvAssignStreamName::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_TRACE_CTX(ctx, "Handle",
        {"ev", ev->Get()->ToString()});
    RunTxAssignStreamName(ev, ctx);
}

template <typename TEvent>
void ProcessLimiterQueue(TDeque<TActorId>& requested, THashSet<TActorId>& inflight, ui32 limit, const TActorContext& ctx) {
    while (!requested.empty() && inflight.size() < limit) {
        const auto& actorId = requested.front();
        ctx.Send(actorId, new TEvent());
        inflight.insert(actorId);
        requested.pop_front();
    }
}

void TController::ProcessCreateStreamQueue(const TActorContext& ctx) {
    const auto limit = AppData()->ReplicationConfig.GetSchemeOperationLimits().GetInflightCreateStreamLimit();
    ProcessLimiterQueue<TEvPrivate::TEvAllowCreateStream>(RequestedCreateStream, InflightCreateStream, limit, ctx);
}

void TController::ProcessDropStreamQueue(const TActorContext& ctx) {
    const auto limit = AppData()->ReplicationConfig.GetSchemeOperationLimits().GetInflightDropStreamLimit();
    ProcessLimiterQueue<TEvPrivate::TEvAllowDropStream>(RequestedDropStream, InflightDropStream, limit, ctx);
}

void TController::Handle(TEvPrivate::TEvRequestCreateStream::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_TRACE_CTX(ctx, "Handle",
        {"ev", ev->Get()->ToString()});

    RequestedCreateStream.push_back(ev->Sender);
    ProcessCreateStreamQueue(ctx);
}

void TController::Handle(TEvPrivate::TEvCreateStreamResult::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_TRACE_CTX(ctx, "Handle",
        {"ev", ev->Get()->ToString()});

    InflightCreateStream.erase(ev->Sender);
    ProcessCreateStreamQueue(ctx);
    RunTxCreateStreamResult(ev, ctx);
}

void TController::Handle(TEvPrivate::TEvCancelCreateStream::TPtr& ev, const TActorContext& ctx) {
    // The request and cancellation come from the same actor in that order.
    // A grant may already be in flight, so remove both queued and active entries.
    std::erase(RequestedCreateStream, ev->Sender);
    InflightCreateStream.erase(ev->Sender);
    ProcessCreateStreamQueue(ctx);
}

void TController::Handle(TEvPrivate::TEvRequestDropStream::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_TRACE_CTX(ctx, "Handle",
        {"ev", ev->Get()->ToString()});

    RequestedDropStream.push_back(ev->Sender);
    ProcessDropStreamQueue(ctx);
}

void TController::Handle(TEvPrivate::TEvDropStreamResult::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_TRACE_CTX(ctx, "Handle",
        {"ev", ev->Get()->ToString()});

    InflightDropStream.erase(ev->Sender);
    ProcessDropStreamQueue(ctx);
    RunTxDropStreamResult(ev, ctx);
}

void TController::Handle(TEvPrivate::TEvCancelDropStream::TPtr& ev, const TActorContext& ctx) {
    std::erase(RequestedDropStream, ev->Sender);
    InflightDropStream.erase(ev->Sender);
    ProcessDropStreamQueue(ctx);
}

void TController::Handle(TEvPrivate::TEvCreateDstResult::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_TRACE_CTX(ctx, "Handle",
        {"ev", ev->Get()->ToString()});
    RunTxCreateDstResult(ev, ctx);
}

void TController::Handle(TEvPrivate::TEvAlterDstResult::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_TRACE_CTX(ctx, "Handle",
        {"ev", ev->Get()->ToString()});
    RunTxAlterDstResult(ev, ctx);
}

void TController::Handle(TEvPrivate::TEvDropDstResult::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_TRACE_CTX(ctx, "Handle",
        {"ev", ev->Get()->ToString()});
    RunTxDropDstResult(ev, ctx);
}

void TController::Handle(TEvPrivate::TEvResolveSecretResult::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_TRACE_CTX(ctx, "Handle",
        {"ev", ev->Get()->ToString()});
    RunTxResolveSecretResult(ev, ctx);
}

void TController::Handle(TEvPrivate::TEvResolveResourceIdResult::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_TRACE_CTX(ctx, "Handle",
        {"ev", ev->Get()->ToString()});
    RunTxResolveResourceIdResult(ev, ctx);
}

void TController::HandleDatabaseResolve(TEvPrivate::TEvResolveTenantResult::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_TRACE_CTX(ctx, "Handle",
        {"ev", ev->Get()->ToString()});
    RunTxResolveDatabaseResult(ev, ctx);
}

void TController::Handle(TEvPrivate::TEvResolveTenantResult::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_TRACE_CTX(ctx, "Handle",
        {"ev", ev->Get()->ToString()});

    const auto rid = ev->Get()->ReplicationId;
    const auto& tenant = ev->Get()->Tenant;

    auto replication = Find(rid);
    if (!replication) {
        YDB_LOG_WARN_CTX(ctx, "Unknown replication",
            {"rid", rid});
        return;
    }

    if (ev->Get()->IsSuccess()) {
        YDB_LOG_NOTICE_CTX(ctx, "Database resolved",
            {"rid", rid},
            {"database", tenant});

        if (!NodesManager.HasTenant(tenant)) {
            YDB_LOG_INFO_CTX(ctx, "Discover tenant nodes",
                {"tenant", tenant});
            NodesManager.DiscoverNodes(tenant, DiscoveryCache, ctx);
        }
    } else {
        YDB_LOG_ERROR_CTX(ctx, "Resolve database error",
            {"rid", rid});
        Y_ABORT_UNLESS(!tenant);
    }

    replication->SetDatabase(tenant);
    replication->Progress(ctx);
}

void TController::Handle(TEvPrivate::TEvUpdateTenantNodes::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_TRACE_CTX(ctx, "Handle",
        {"ev", ev->Get()->ToString()});

    const auto& tenant = ev->Get()->Tenant;
    if (NodesManager.HasTenant(tenant)) {
        YDB_LOG_INFO_CTX(ctx, "Discover tenant nodes",
            {"tenant", tenant});
        NodesManager.DiscoverNodes(tenant, DiscoveryCache, ctx);
    }
}

void TController::Handle(TEvDiscovery::TEvDiscoveryData::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_TRACE_CTX(ctx, "Handle",
        {"ev", ev->Get()->ToString()});

    auto result = NodesManager.ProcessResponse(ev, ctx);

    for (auto nodeId : result.NewNodes) {
        if (!Sessions.contains(nodeId)) {
            CreateSession(nodeId, ctx);
        }
    }

    for (auto nodeId : result.RemovedNodes) {
        if (Sessions.contains(nodeId)) {
            DeleteSession(nodeId, ctx);
        }
    }
}

void TController::Handle(TEvDiscovery::TEvError::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_TRACE_CTX(ctx, "Handle",
        {"ev", ev->Get()->ToString()});
    NodesManager.ProcessResponse(ev, ctx);
}

void TController::CreateSession(ui32 nodeId, const TActorContext& ctx) {
    YDB_LOG_DEBUG_CTX(ctx, "Create session",
        {"nodeId", nodeId});
    TabletCounters->Cumulative()[COUNTER_CREATE_SESSION] += 1;

    Y_ABORT_UNLESS(!Sessions.contains(nodeId));
    Sessions.emplace(nodeId, TSessionInfo());
    TabletCounters->Simple()[COUNTER_SESSIONS] = Sessions.size();

    auto ev = MakeHolder<TEvService::TEvHandshake>(TabletID(), Executor()->Generation());
    ev->Record.SetSupportsIndexMetadata(true);
    ev->Record.SetSupportsSourceOffsets(true);
    ui32 flags = 0;
    if (SelfId().NodeId() != nodeId) {
        flags = IEventHandle::FlagSubscribeOnSession;
    }

    Send(MakeReplicationServiceId(nodeId), std::move(ev), flags);
}

void TController::DeleteSession(ui32 nodeId, const TActorContext& ctx) {
    YDB_LOG_DEBUG_CTX(ctx, "Delete session",
        {"nodeId", nodeId});
    TabletCounters->Cumulative()[COUNTER_DELETE_SESSION] += 1;

    Y_ABORT_UNLESS(Sessions.contains(nodeId));
    auto& session = Sessions[nodeId];

    for (const auto& id : session.GetWorkers()) {
        auto it = Workers.find(id);
        if (it == Workers.end()) {
            continue;
        }

        auto& worker = it->second;
        InvalidateLag(id);
        StoppingWorkers.erase(id);
        worker.ClearSession();

        // The stop acknowledgement is lost with the session, nothing else completes the removal
        if (RemoveQueue.contains(id)) {
            RemoveWorker(id, ctx);
        } else {
            BootQueue.insert(id);
        }
    }

    Sessions.erase(nodeId);
    TabletCounters->Simple()[COUNTER_SESSIONS] = Sessions.size();

    CloseSession(nodeId, ctx);
    ScheduleProcessQueues();
}

void TController::CloseSession(ui32 nodeId, const TActorContext& ctx) {
    YDB_LOG_TRACE_CTX(ctx, "Close session",
        {"nodeId", nodeId});

    if (SelfId().NodeId() != nodeId) {
        Send(ctx.InterconnectProxy(nodeId), new TEvents::TEvUnsubscribe());
    }
}

void TController::Handle(TEvService::TEvStatus::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_TRACE_CTX(ctx, "Handle",
        {"ev", ev->Get()->ToString()});

    const auto nodeId = ev->Sender.NodeId();
    if (!Sessions.contains(nodeId)) {
        return;
    }

    auto& session = Sessions[nodeId];
    session.SetReady();
    session.SupportsSourceOffsets = ev->Get()->Record.GetSupportsSourceOffsets();
    session.SupportsRowIndexHeartbeats = ev->Get()->Record.GetSupportsRowIndexHeartbeats();

    for (const auto& protoId : ev->Get()->Record.GetWorkers()) {
        const auto id = TWorkerId::Parse(protoId);
        // Storage rollback requires restarting destination processes.
        if (!IsValidWorker(id)
            || (ProcessedSourceOffsets.contains(id) && !session.SupportsSourceOffsets)
            || (NeedsRowIndexHeartbeats(id) && !session.SupportsRowIndexHeartbeats))
        {
            StopQueue.emplace(id, nodeId);
            continue;
        }

        auto* worker = GetOrCreateWorker(id);

        if (worker->HasSession()) {
            if (const auto sessionId = worker->GetSession(); sessionId != nodeId) {
                Y_ABORT_UNLESS(Sessions.contains(sessionId));
                Sessions[sessionId].DetachWorker(id);
                StopQueue.emplace(id, sessionId);
            }
        }

        if (!HasWorkerSession(id, nodeId)) {
            InvalidateLag(id);
            StoppingWorkers.erase(id);
        }

        session.AttachWorker(id);
        worker->AttachSession(nodeId);
        ReplaySchemaChangeRecovery(nodeId, id);
    }

    ScheduleProcessQueues();
}

void TController::Handle(TEvService::TEvWorkerStatus::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_TRACE_CTX(ctx, "Handle",
        {"ev", ev->Get()->ToString()});

    const auto nodeId = ev->Sender.NodeId();
    if (!Sessions.contains(nodeId)) {
        return;
    }

    auto& session = Sessions[nodeId];
    const auto& record = ev->Get()->Record;
    const auto id = TWorkerId::Parse(record.GetWorker());

    switch (record.GetStatus()) {
    case NKikimrReplication::TEvWorkerStatus::STATUS_RUNNING:
        if (!session.HasWorker(id) || ReplicationsWithSourceOffsetMismatch.contains(id.ReplicationId())) {
            StopQueue.emplace(id, nodeId);
        } else if (!HasWorkerSession(id, nodeId)) {
            break;
        } else if (record.GetReason() == NKikimrReplication::TEvWorkerStatus::REASON_SOURCE_OFFSET_MISMATCH) {
            RunTxWorkerError(id, record.GetErrorDescription(), ctx, true,
                record.HasSourceCommittedOffset() ? TMaybe<ui64>(record.GetSourceCommittedOffset()) : Nothing());
        } else if (record.GetReason() == NKikimrReplication::TEvWorkerStatus::REASON_INFO) {
            if (record.HasLagMilliSeconds() && !StoppingWorkers.contains(id)) {
                LagExpiryQueue.SetDeadline(id, ctx.Monotonic() + WorkerLagTimeout);
                ScheduleLagExpiry(ctx);
                UpdateLag(id, TDuration::MilliSeconds(record.GetLagMilliSeconds()));
            }
        } else if (record.GetReason() == NKikimrReplication::TEvWorkerStatus::REASON_STATS) {
            UpdateStats(id, record.GetStats());
        } else if (record.GetReason() == NKikimrReplication::TEvWorkerStatus::REASON_ACK) {
            UpdateStats(id, record.GetStatus());
            ReplaySchemaChangeRecovery(nodeId, id);
        }
        break;
    case NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED:
        if (!HasWorkerSession(id, nodeId)) {
            session.DetachWorker(id);
            break;
        }

        InvalidateLag(id);
        StoppingWorkers.insert(id);
        UpdateStats(id, record.GetStatus());
        if (!MaybeRemoveWorker(id, ctx)) {
            if (record.GetReason() == NKikimrReplication::TEvWorkerStatus::REASON_ERROR && !ReplicationsWithSourceOffsetMismatch.contains(id.ReplicationId())) {
                RunTxWorkerError(id, record.GetErrorDescription(), ctx);
            } else {
                session.DetachWorker(id);
                const auto worker = Workers.find(id);
                if (worker != Workers.end()) {
                    if (worker->second.HasSession() && worker->second.GetSession() == nodeId) {
                        worker->second.ClearSession();
                    }
                    if (IsValidWorker(id) && !worker->second.HasSession()) {
                        BootQueue.insert(id);
                    }
                }
            }
        }
        break;
    default:
        YDB_LOG_WARN_CTX(ctx, "Unknown worker status",
            {"value", static_cast<int>(record.GetStatus())});
        break;
    }

    ScheduleProcessQueues();
}

TReplication::ITarget* TController::FindTarget(const TWorkerId& id) const {
    auto replication = Find(id.ReplicationId());
    if (!replication) {
        return nullptr;
    }

    return replication->FindTarget(id.TargetId());
}

void TController::UpdateLag(const TWorkerId& id, TDuration lag) {
    auto replication = Find(id.ReplicationId());
    if (!replication) {
        return;
    }

    auto* target = replication->FindTarget(id.TargetId());
    if (!target) {
        return;
    }

    target->UpdateLag(id.WorkerId(), lag);
}

void TController::UpdateLagCounters() {
    TDuration maxLag;
    ui64 unavailable = 0;
    for (const auto& [_, replication] : Replications) {
        if (const auto lag = replication->GetLag()) {
            maxLag = std::max(maxLag, *lag);
        } else {
            ++unavailable;
        }
    }

    TabletCounters->Simple()[COUNTER_DATA_LAG] = maxLag.MilliSeconds();
    TabletCounters->Simple()[COUNTER_DATA_LAG_UNAVAILABLE_REPLICATIONS] = unavailable;
}

void TController::InvalidateLag(const TWorkerId& id) {
    LagExpiryQueue.Remove(id);
    if (auto* target = FindTarget(id)) {
        target->InvalidateLag(id.WorkerId());
    }
}

void TController::ScheduleLagExpiry(const TActorContext& ctx) {
    if (LagExpiryScheduled) {
        // Receipt times only advance, so refreshed and newly added deadlines
        // cannot precede the wakeup already pending, even if the queue was emptied.
        return;
    }

    const auto deadline = LagExpiryQueue.GetNextDeadline();
    if (!deadline) {
        return;
    }

    LagExpiryScheduled = true;
    if (*deadline <= ctx.Monotonic()) {
        // Yield the mailbox between batches when many workers expire together.
        Send(SelfId(), new TEvPrivate::TEvExpireWorkerLag());
    } else {
        ctx.Schedule(*deadline, new TEvPrivate::TEvExpireWorkerLag());
    }
}

void TController::Handle(TEvPrivate::TEvExpireWorkerLag::TPtr&, const TActorContext& ctx) {
    LagExpiryScheduled = false;
    const auto now = ctx.Monotonic();
    for (ui32 i = 0; i < ProcessBatchLimit; ++i) {
        const auto id = LagExpiryQueue.PopExpired(now);
        if (!id) {
            break;
        }

        InvalidateLag(*id);
    }

    ScheduleLagExpiry(ctx);
}

void TController::UpdateStats(const TWorkerId& id, const NKikimrReplication::TWorkerStats& stats) {
    auto* target = FindTarget(id);
    if (!target) {
        return;
    }

    target->UpdateStats(id.WorkerId(), stats);
}

void TController::UpdateStats(const TWorkerId& id, NKikimrReplication::TEvWorkerStatus::EStatus status) {
    auto* target = FindTarget(id);
    if (!target) {
        return;
    }

    target->WorkerStatusChanged(id.WorkerId(), status);
}

void TController::Handle(TEvService::TEvWorkerDataEnd::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_TRACE_CTX(ctx, "Handle",
        {"ev", ev->Get()->ToString()});

    const auto nodeId = ev->Sender.NodeId();
    if (!Sessions.contains(nodeId)) {
        return;
    }

    const auto& record = ev->Get()->Record;
    const auto id = TWorkerId::Parse(record.GetWorker());
    // DataEnd is resent on every handshake, the worker might be gone or about to be stopped
    if (!Sessions[nodeId].HasWorker(id) || !IsValidWorker(id)) {
        return;
    }

    auto* worker = GetOrCreateWorker(id);
    worker->SetDataEnded(true);

    TVector<TWorkerId> children;
    for (auto partitionId : record.GetChildPartitionsIds()) {
        children.emplace_back(id.ReplicationId(), id.TargetId(), partitionId);
    }
    worker->SetChildren(children);
    if (!children.empty() && Replications.at(id.ReplicationId())->GetConfig().GetConsistencySettings().HasGlobal()) {
        SplitMergeTransitions.StartTransition(id, children);
    }
    RunTxSchemaChangeWorkerDataEnd(id, ctx);

    auto allParentsEnded = AllOf(record.GetAdjacentPartitionsIds(), [&](auto partitionId) {
        auto it = Workers.find(TWorkerId{id.ReplicationId(), id.TargetId(), partitionId});
        if (it == Workers.end()) {
            return false;
        }
        return it->second.IsDataEnded();
    });

    if (allParentsEnded) {
        auto replication = Replications.at(id.ReplicationId());
        const auto* target = replication->FindTarget(id.TargetId());

        if (!target) {
            Y_VERIFY_DEBUG(target);
            YDB_LOG_ERROR_CTX(ctx, "Resolve target error",
                {"targetId", id.TargetId()},
                {"ev", ev->Get()->ToString()});
            return;
        }
        for (const auto& child : children) {
            auto ev = MakeHolder<TEvService::TEvRunWorker>();
            child.Serialize(*ev->Record.MutableWorker());
            Send(SelfId(), std::move(ev));
        }
    }

    RemoveParentsWithReadyChildren(ctx);
}

void TController::RemoveParentsWithReadyChildren(const TActorContext& ctx) {
    const auto isChildReady = [&](const TWorkerId& child) {
        return WorkersWithHeartbeat.contains(child) || SplitMergeTransitions.IsTransitionCompleted(child);
    };

    TVector<TWorkerId> ready;
    for (const auto& [parent, children] : SplitMergeTransitions.GetWaitingParents()) {
        if (IsValidWorker(parent) && !RemoveQueue.contains(parent) && AllOf(children, isChildReady)) {
            ready.push_back(parent);
        }
    }

    SplitMergeTransitions.RequestParentRemoval(ready);
    for (const auto& parent : ready) {
        YDB_LOG_NOTICE_CTX(ctx, "Remove parent partition worker after its children reported heartbeats",
            {"workerId", parent});
        Send(SelfId(), new TEvPrivate::TEvRemoveWorker(parent.ReplicationId(), parent.TargetId(), parent.WorkerId()));
    }
}

bool TController::CanRunTargetWorkers(ui64 replicationId, ui64 targetId) const {
    auto replication = Find(replicationId);
    if (!replication) {
        return false;
    }

    if (ReplicationsWithSourceOffsetMismatch.contains(replicationId)
        || replication->GetState() != TReplication::EState::Ready)
    {
        return false;
    }

<<<<<<< HEAD
    auto* target = replication->FindTarget(targetId);
    if (!target) {
=======
    auto* target = replication->FindTarget(id.TargetId());
    if (!target || replication->IsTargetHeld(id.TargetId())) {
>>>>>>> 7c5ddc215ae (feat: follow the row tables under a directory in async replication schema sync (#61977))
        return false;
    }

    if (target->GetDstState() != TReplication::EDstState::Ready) {
        return false;
    }

    if (target->GetStreamState() != TReplication::EStreamState::Ready) {
        return false;
    }

    return true;
}

bool TController::IsValidWorker(const TWorkerId& id) const {
    if (!CanRunTargetWorkers(id.ReplicationId(), id.TargetId())) {
        return false;
    }

    if (SplitMergeTransitions.IsParentRemovalRequested(id) || SplitMergeTransitions.IsTransitionCompleted(id)) {
        return false;
    }

    return true;
}

bool TController::HasWorkerSession(const TWorkerId& id, ui32 nodeId) const {
    const auto it = Workers.find(id);
    if (it == Workers.end()) {
        return false;
    }

    return it->second.HasSession()
        && it->second.GetSession() == nodeId;
}

TWorkerInfo* TController::GetOrCreateWorker(const TWorkerId& id) {
    auto it = Workers.find(id);
    if (it == Workers.end()) {
        it = Workers.try_emplace(id).first;
        TabletCounters->Simple()[COUNTER_WORKERS] = Workers.size();
    }

    auto replication = Find(id.ReplicationId());
    Y_ABORT_UNLESS(replication);

    auto* target = replication->FindTarget(id.TargetId());
    Y_ABORT_UNLESS(target);

    target->AddWorker(id.WorkerId());
    return &it->second;
}

void TController::ScheduleProcessQueues() {
    TabletCounters->Simple()[COUNTER_BOOT_QUEUE] = BootQueue.size();
    TabletCounters->Simple()[COUNTER_STOP_QUEUE] = StopQueue.size();

    if (ProcessQueuesScheduled || (!BootQueue && !StopQueue)) {
        return;
    }

    Schedule(TDuration::MilliSeconds(100), new TEvPrivate::TEvProcessQueues());
    ProcessQueuesScheduled = true;
}

void TController::Handle(TEvPrivate::TEvProcessQueues::TPtr&, const TActorContext& ctx) {
    YDB_LOG_DEBUG_CTX(ctx, "Process queues",
        {"boot", BootQueue.size()},
        {"stop", StopQueue.size()});

    ProcessBootQueue(ctx);
    ProcessStopQueue(ctx);

    ProcessQueuesScheduled = false;
    ScheduleProcessQueues();
}

void TController::ProcessBootQueue(const TActorContext&) {
    EraseNodesIf(BootSkipReasons, [&](const auto& item) { return !BootQueue.contains(item.first); });
    ui32 i = 0;
    for (auto iter = BootQueue.begin(); iter != BootQueue.end() && i < ProcessBatchLimit;) {
        const auto id = *iter;
        if (!IsValidWorker(id)) {
            BootSkipReasons.erase(id);
            BootQueue.erase(iter++);
            continue;
        }

        auto it = Workers.find(id);
        if (it == Workers.end()) {
            BootSkipReasons.erase(id);
            BootQueue.erase(iter++);
            continue;
        }

        auto& worker = it->second;
        if (worker.HasSession()) {
            BootSkipReasons.erase(id);
            BootQueue.erase(iter++);
            continue;
        }

        auto replication = Find(id.ReplicationId());
        Y_ABORT_UNLESS(replication);

        if (!replication->IsCredentialsReady()) {
            BootSkipReasons[id] = "skipped: waiting for credentials";
            ++iter;
            continue;
        }

        const auto* target = replication->FindTarget(id.TargetId());
        const auto* base = replication->FindBaseTableTarget(*target);
        const bool awaitingBaseStream = base && base->GetStreamState() == TReplication::EStreamState::Creating;
        const bool awaitingBaseCapabilities = base && !base->GetStreamSchemaChanges().has_value();
        if (awaitingBaseStream || awaitingBaseCapabilities) {
            // Wait for the persisted base-stream capability before starting
            // an index reader, which may encounter a concurrent source DROP.
            BootSkipReasons[id] = "skipped: waiting for base stream";
            ++iter;
            continue;
        }

        const auto& tenant = replication->GetDatabase();
        if (!tenant || !NodesManager.HasTenant(tenant) || !NodesManager.HasNodes(tenant)) {
            BootSkipReasons[id] = "skipped: waiting for tenant nodes";
            ++iter;
            continue;
        }

        const auto nodeId = NodesManager.GetRandomNode(tenant);
        if (!Sessions.contains(nodeId) || !Sessions[nodeId].IsReady()) {
            BootSkipReasons[id] = "skipped: waiting for ready session";
            ++iter;
            continue;
        }

        if (TracksSourceOffsets(id) && ProcessedSourceOffsets.contains(id) && !Sessions[nodeId].SupportsSourceOffsets) {
            BootSkipReasons[id] = "skipped: waiting for source-offset support";
            ++iter;
            continue;
        }
        if (NeedsRowIndexHeartbeats(id) && !Sessions[nodeId].SupportsRowIndexHeartbeats) {
            BootSkipReasons[id] = "skipped: waiting for ROW index heartbeat support";
            ++iter;
            continue;
        }
        // Commands are not persisted or cached: credentials may have resolved
        // since recovery, adoption, or the registrar's request.
        const auto ev = MakeRunWorkerEv(replication, *target, id.WorkerId());
        BootWorker(nodeId, id, ev->Record.GetCommand());
        InvalidateLag(id);
        StoppingWorkers.erase(id);
        worker.AttachSession(nodeId);

        BootSkipReasons.erase(id);
        BootQueue.erase(iter++);
        ++i;
    }
}

void TController::BootWorker(ui32 nodeId, const TWorkerId& id, const NKikimrReplication::TRunWorkerCommand& cmd) {
    YDB_LOG_DEBUG("Boot worker",
        {"nodeId", nodeId},
        {"workerId", id});

    Y_ABORT_UNLESS(Sessions.contains(nodeId));
    auto& session = Sessions[nodeId];

    auto ev = MakeHolder<TEvService::TEvRunWorker>();
    auto& record = ev->Record;

    auto& controller = *record.MutableController();
    controller.SetTabletId(TabletID());
    controller.SetGeneration(Executor()->Generation());
    id.Serialize(*record.MutableWorker());
    record.MutableCommand()->CopyFrom(cmd);
    record.MutableCommand()->SetTrackSourceOffsets(TracksSourceOffsets(id) && session.SupportsSourceOffsets);
    record.MutableCommand()->ClearProcessedSourceOffset();
    if (const auto* saved = ProcessedSourceOffsets.FindPtr(id); saved && saved->PersistedNextOffset) {
        record.MutableCommand()->SetProcessedSourceOffset(*saved->PersistedNextOffset);
    }

    if (const auto build = IndexBuilds.find({id.ReplicationId(), id.TargetId()}); build != IndexBuilds.end()) {
        auto& settings = *record.MutableCommand()->MutableLocalTableWriter();
        settings.SetIndexBuild(true);
        if (const auto progress = IndexBuildProgress.find(id); progress != IndexBuildProgress.end()) {
            settings.MutableIndexBuildProgress()->CopyFrom(progress->second);
        } else if (build->second.GetPhase() != NKikimrReplication::TIndexBuildState::FILLING) {
            // A new partition after the scan has joined must never resume
            // immediate writes. Existing partitions keep their checkpoint.
            settings.MutableIndexBuildProgress()->SetSwitchOffset(0);
        }
    }

    const auto replication = Find(id.ReplicationId());
    const auto* target = replication->FindTarget(id.TargetId());
    const auto* base = replication->FindBaseTableTarget(*target);
    record.MutableCommand()->MutableRemoteTopicReader()->SetRetryOnSchemeError(
        base && base->GetStreamSchemaChanges().value_or(false));

    Send(MakeReplicationServiceId(nodeId), std::move(ev));
    session.AttachWorker(id);
}

void TController::ReplaySchemaChangeRecovery(ui32 nodeId, const TWorkerId& id) {
    const auto barrier = SchemaBarriers.find({id.ReplicationId(), id.TargetId()});
    if (barrier == SchemaBarriers.end() || !barrier->second.IsDestinationSchemaReady()) {
        return;
    }

    const auto& state = barrier->second;
    if (!state.AppliedWorkers.contains(id) || state.CompletedWorkers.contains(id)) {
        return;
    }

    const auto offset = state.WorkerOffsets.find(id);
    if (offset == state.WorkerOffsets.end()) {
        YDB_LOG_ERROR("Applied schema barrier has no worker offset",
            {"workerId", id});
        return;
    }

    auto result = MakeHolder<TEvService::TEvSchemaChangeResult>();
    id.Serialize(*result->Record.MutableWorker());
    result->Record.MutableSchema()->CopyFrom(barrier->second.Schema);
    if (!barrier->second.IndexMetadataWorkers.contains(id)) {
        result->Record.MutableSchema()->ClearIndexes();
    }

    result->Record.SetOffset(offset->second);

    auto& controller = *result->Record.MutableController();
    controller.SetTabletId(TabletID());
    controller.SetGeneration(Executor()->Generation());
    result->Record.SetApplied(true);

    Send(MakeReplicationServiceId(nodeId), result.Release());
}

void TController::ProcessStopQueue(const TActorContext& ctx) {
    ui32 i = 0;
    for (auto iter = StopQueue.begin(); iter != StopQueue.end() && i < ProcessBatchLimit;) {
        const auto& id = iter->first;
        auto sessionId = iter->second;

        if (!Sessions.contains(sessionId) || !Sessions[sessionId].IsReady()) {
            MaybeRemoveWorker(id, ctx);
            StopQueue.erase(iter++);
            continue;
        }

        StopWorker(sessionId, id);

        StopQueue.erase(iter++);
        ++i;
    }
}

void TController::StopWorker(ui32 nodeId, const TWorkerId& id) {
    YDB_LOG_DEBUG("Stop worker",
        {"nodeId", nodeId},
        {"workerId", id});

    Y_ABORT_UNLESS(Sessions.contains(nodeId));

    if (HasWorkerSession(id, nodeId)) {
        InvalidateLag(id);
        StoppingWorkers.insert(id);
    }

    auto ev = MakeHolder<TEvService::TEvStopWorker>();
    auto& record = ev->Record;

    auto& controller = *record.MutableController();
    controller.SetTabletId(TabletID());
    controller.SetGeneration(Executor()->Generation());
    id.Serialize(*record.MutableWorker());

    Send(MakeReplicationServiceId(nodeId), std::move(ev));
    // Keep ownership until STATUS_STOPPED, so a disconnect before the
    // acknowledgement clears the worker's session and allows it to recover.
}

void TController::Handle(TEvPrivate::TEvRemoveWorker::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_TRACE_CTX(ctx, "Handle",
        {"ev", ev->Get()->ToString()});

    const auto& id = ev->Get()->Id;
    RemoveQueue.insert(id);

    auto it = Workers.find(id);
    if (it == Workers.end()) {
        return RemoveWorker(id, ctx);
    }

    auto& worker = it->second;
    if (!worker.HasSession()) {
        return RemoveWorker(id, ctx);
    }

    StopQueue.emplace(id, worker.GetSession());
    ScheduleProcessQueues();
}

void TController::RemoveWorker(const TWorkerId& id, const TActorContext& ctx) {
    YDB_LOG_DEBUG("Remove worker",
        {"workerId", id});

    Y_ABORT_UNLESS(RemoveQueue.contains(id));
    RunTxRemoveWorker(id, ctx);
}

bool TController::MaybeRemoveWorker(const TWorkerId& id, const TActorContext& ctx) {
    if (!RemoveQueue.contains(id)) {
        return false;
    }

    RemoveWorker(id, ctx);
    return true;
}

void TController::Handle(TEvService::TEvGetTxId::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_TRACE_CTX(ctx, "Handle",
        {"ev", ev->Get()->ToString()});

    const auto nodeId = ev->Sender.NodeId();
    if (!Sessions.contains(nodeId)) {
        return;
    }

    auto replication = GetSingle();
    if (!replication) {
        YDB_LOG_ERROR_CTX(ctx, "Cannot assign tx id",
            {"reason", "ambiguous replication instance"});
        return;
    }

    if (ReplicationsWithSourceOffsetMismatch.contains(replication->GetId())) {
        return;
    }
    const auto& config = replication->GetConfig().GetConsistencySettings();
    switch (config.GetLevelCase()) {
    case NKikimrReplication::TConsistencySettings::kGlobal:
        break;
    default:
        YDB_LOG_ERROR_CTX(ctx, "Cannot assign tx id",
            {"reason", "consistency level is not global"});
        return;
    }

    if (ev->Get()->Record.HasWorker()) {
        const auto id = TWorkerId::Parse(ev->Get()->Record.GetWorker());
        const auto* target = FindTarget(id);
        if (target && target->IsIndexBuild() && HasWorkerSession(id, nodeId)) {
            PendingIndexTxIds.push_back(std::move(ev));
            RunTxIndexBuild(ctx);
        }

        return;
    }

    const auto intervalMs = config.GetGlobal().GetCommitIntervalMilliSeconds();
    for (const auto& version : ev->Get()->Record.GetVersions()) {
        const ui64 intervalNo = version.GetStep() / intervalMs;
        const auto adjustedVersion = TRowVersion(intervalMs * (intervalNo + 1), 0);
        PendingTxId[adjustedVersion].insert(nodeId);
    }

    TabletCounters->Simple()[COUNTER_PENDING_VERSIONS] = PendingTxId.size();
    RunTxAssignTxId(ctx);
}

void TController::Handle(TEvService::TEvHeartbeat::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_TRACE_CTX(ctx, "Handle",
        {"ev", ev->Get()->ToString()});

    const auto nodeId = ev->Sender.NodeId();
    if (!Sessions.contains(nodeId)) {
        return;
    }

    const auto& record = ev->Get()->Record;
    const auto id = TWorkerId::Parse(record.GetWorker());
    if (ReplicationsWithSourceOffsetMismatch.contains(id.ReplicationId())) {
        return;
    }
    const auto version = TRowVersion::FromProto(record.GetVersion());
    PendingHeartbeats[id] = version;

    TabletCounters->Simple()[COUNTER_WORKERS_PENDING_HEARTBEAT] = PendingHeartbeats.size();
    RunTxHeartbeat(ctx);
}

void TController::Handle(TEvService::TEvSchemaChangeReport::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_TRACE_CTX(ctx, "Handle",
        {"ev", ev->Get()->ToString()});

    const auto nodeId = ev->Sender.NodeId();
    if (!Sessions.contains(nodeId)) {
        return;
    }

    const auto id = TWorkerId::Parse(ev->Get()->Record.GetWorker());
    if (!Sessions[nodeId].HasWorker(id) || !IsValidWorker(id)) {
        YDB_LOG_WARN_CTX(ctx, "Ignore schema report from unknown worker",
            {"worker", id});
        return;
    }

    RunTxSchemaChangeReport(ev, ctx);
}

void TController::Handle(TEvPrivate::TEvSchemaChangeDstAlterTxId::TPtr& ev, const TActorContext& ctx) {
    if (IndexReadyActors.contains({ev->Get()->ReplicationId, ev->Get()->TargetId})) {
        RunTxIndexReadyTxId(ev, ctx);
    } else {
        RunTxSchemaChangeDstAlterTxId(ev, ctx);
    }
}

void TController::Handle(TEvPrivate::TEvSchemaChangeDstAlterResult::TPtr& ev, const TActorContext& ctx) {
    if (IndexReadyActors.contains({ev->Get()->ReplicationId, ev->Get()->TargetId})) {
        RunTxIndexReadyResult(ev, ctx);
    } else {
        RunTxSchemaChangeDstAlterResult(ev, ctx);
    }
}

void TController::Handle(TEvInterconnect::TEvNodeDisconnected::TPtr& ev, const TActorContext& ctx) {
    const ui32 nodeId = ev->Get()->NodeId;

    YDB_LOG_INFO_CTX(ctx, "Node disconnected",
        {"nodeId", nodeId});

    if (Sessions.contains(nodeId)) {
        DeleteSession(nodeId, ctx);
        // the node is still in discovery, so it will not be reported as a new one
        Schedule(RestoreSessionInterval, new TEvPrivate::TEvRestoreSession(nodeId));
    }
}

void TController::Handle(TEvPrivate::TEvBootPersistedWorkers::TPtr&, const TActorContext&) {
    for (const auto& [id, worker] : Workers) {
        if (!worker.HasSession() && IsValidWorker(id)) {
            BootQueue.insert(id);
        }
    }

    ScheduleProcessQueues();
}

void TController::Handle(TEvPrivate::TEvRestoreSession::TPtr& ev, const TActorContext& ctx) {
    const ui32 nodeId = ev->Get()->NodeId;
    if (!Sessions.contains(nodeId) && NodesManager.HasNode(nodeId)) {
        CreateSession(nodeId, ctx);
    }
}

TReplication::TPtr TController::Find(ui64 id) const {
    auto it = Replications.find(id);
    if (it == Replications.end()) {
        return nullptr;
    }

    return it->second;
}

TReplication::TPtr TController::Find(const TPathId& pathId) const {
    auto it = ReplicationsByPathId.find(pathId);
    if (it == ReplicationsByPathId.end()) {
        return nullptr;
    }

    return it->second;
}

TReplication::TPtr TController::GetSingle() const {
    if (Replications.size() != 1) {
        return nullptr;
    }

    return Replications.begin()->second;
}

void TController::Remove(ui64 id) {
    auto it = Replications.find(id);
    if (it == Replications.end()) {
        return;
    }

    ReplicationsWithSourceOffsetMismatch.erase(id);
    ReplicationsWithProposedFirstCommit.erase(id);
    DoneWaits.erase(id);
    it->second->SetLagChangedCallback({});
    it->second->SetProgressCallback({});
    ReplicationsByPathId.erase(it->second->GetPathId());
    Replications.erase(it);
    UpdateLagCounters();
    SchemaSyncCounts.erase(id);
    UpdateSchemaSyncCounters();
}

} // NController

IActor* CreateController(const TActorId& tablet, TTabletStorageInfo* info) {
    return new NController::TController(tablet, info);
}

}
