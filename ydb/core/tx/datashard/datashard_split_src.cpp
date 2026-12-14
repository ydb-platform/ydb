#include "datashard_impl.h"
#include "datashard_integrity_trails.h"
#include "datashard_tli.h"
#include "datashard_locks_db.h"
#include "setup_sys_locks.h"

#include <ydb/core/protos/change_exchange.pb.h>
#include <ydb/core/tablet_flat/tablet_flat_executor.h>
#include <ydb/core/util/pb.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_DATASHARD

namespace NKikimr {
namespace NDataShard {


class TDataShard::TTxSplit : public NTabletFlatExecutor::TTransactionBase<TDataShard> {
private:
    TEvDataShard::TEvSplit::TPtr Ev;
    bool SplitAlreadyFinished;

    std::vector<std::unique_ptr<IEventHandle>> Replies;

public:
    TTxSplit(TDataShard* ds, TEvDataShard::TEvSplit::TPtr& ev)
        : NTabletFlatExecutor::TTransactionBase<TDataShard>(ds)
        , Ev(ev)
        , SplitAlreadyFinished(false)
    {}

    TTxType GetTxType() const override { return TXTYPE_SPLIT; }
    bool IsKeyedOperation() const override { return false; }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        ui64 opId = Ev->Get()->Record.GetOperationCookie();
        YDB_LOG_DEBUG_CTX(ctx, "Received split",
            {"tabletId", Self->TabletID()},
            {"opId", opId},
            {"state", DatashardStateName(Self->State)});

        NIceDb::TNiceDb db(txc.DB);

        if (Self->State == TShardState::Ready) {
            // SchemeShard must stabilize topology before installing a database
            // fence. TEvSplitAck has no rejection status, so fail closed on a
            // protocol violation instead of acknowledging a split we did not do.
            Y_ENSURE(!Self->IsDatabaseFrozen(),
                "Cannot start split/merge while database is frozen"
                << ": tabletId# " << Self->TabletID() << " opId# " << opId);
            Self->SrcAckSplitTo.insert(Ev->Sender);
            Self->SrcSplitOpId = opId;
            Self->SrcSplitDescription = std::make_shared<NKikimrTxDataShard::TSplitMergeDescription>(Ev->Get()->Record.GetSplitDescription());

            // Persist split description
            TString splitDescr;
            bool serilaizeOk = Self->SrcSplitDescription->SerializeToString(&splitDescr);
            Y_ENSURE(serilaizeOk, "Failed to serialize split/merge description");
            db.Table<Schema::Sys>().Key(Schema::Sys_SrcSplitDescription).Update(NIceDb::TUpdate<Schema::Sys::Bytes>(splitDescr));

            Self->PersistSys(db, Schema::Sys_SrcSplitOpId, Self->SrcSplitOpId);

            Self->State = TShardState::SplitSrcWaitForNoTxInFlight;
            Self->PersistSys(db, Schema::Sys_State, Self->State);
            Self->NotifyAllOverloadSubscribers();

            // Wake up immediate ops, so they abort as soon as possible
            for (const auto& kv : Self->Pipeline.GetImmediateOps()) {
                const auto& op = kv.second;
                Self->Pipeline.AddCandidateOp(op);
                Self->PlanQueue.Progress(ctx);
            }

            // Cancel any waiting lock rows requests
            Self->CheckLockRowsRejectAll();

            Self->Pipeline.CleanupWaitingVolatile(ctx, Replies);
        } else {
            // Check that this is the same split request
            Y_ENSURE(opId == Self->SrcSplitOpId,
                "Datashard " << Self->TabletID() << " got unexpected split request opId " << opId
                << " while already executing split request opId " << Self->SrcSplitOpId);

            Self->SrcAckSplitTo.insert(Ev->Sender);

            // Already waiting?
            if (Self->State == TShardState::SplitSrcWaitForNoTxInFlight ||
                Self->State == TShardState::SplitSrcMakeSnapshot) {
                SplitAlreadyFinished = false;
                return true;
            } else if (Self->State == TShardState::SplitSrcSendingSnapshot) {
                Y_ENSURE(!Self->SplitSrcSnapshotSender.AllAcked(), "State should have changed at the moment when last ack was recevied");
                // Do nothing because we are still waiting for acks from DSTs
            } else {
                Y_ENSURE(
                    Self->State == TShardState::SplitSrcWaitForPartitioningChanged ||
                    Self->State == TShardState::PreOffline ||
                    Self->State == TShardState::Offline);

                SplitAlreadyFinished = true;
            }
        }

        return true;
    }

    void Complete(const TActorContext &ctx) override {
        Self->SendCommittedReplies(std::move(Replies));

        if (SplitAlreadyFinished) {
            // Send the Ack
            for (const TActorId& ackTo : Self->SrcAckSplitTo) {
                YDB_LOG_DEBUG_CTX(ctx, "Ack split to schemeshard",
                    {"tabletId", Self->TabletID()},
                    {"srcSplitOpId", Self->SrcSplitOpId});
                ctx.Send(ackTo, new TEvDataShard::TEvSplitAck(Self->SrcSplitOpId, Self->TabletID()));
            }
        } else {
            Self->CheckSplitCanStart(ctx);
        }
    }
};

void TDataShard::CheckSplitCanStart(const TActorContext& ctx) {
    const bool waitingForTransactions = State == TShardState::SplitSrcWaitForNoTxInFlight;
    const bool restartingSnapshot = State == TShardState::SplitSrcMakeSnapshot && !SplitSnapshotStarted;
    if (!waitingForTransactions && !restartingSnapshot) {
        return;
    }

    const ui64 txInFly = TxInFly() + VolatileTxManager.GetTxInFlight();
    const ui64 immediateTxInFly = ImmediateInFly();
    SetCounter(COUNTER_SPLIT_SRC_WAIT_TX_IN_FLY, txInFly);
    SetCounter(COUNTER_SPLIT_SRC_WAIT_IMMEDIATE_TX_IN_FLY, immediateTxInFly);
    if (txInFly == 0 && immediateTxInFly == 0 && !Pipeline.HasWaitingSchemeOps()) {
        Execute(CreateTxStartSplit(), ctx);
    }
}


class TDataShard::TTxStartSplit : public NTabletFlatExecutor::TTransactionBase<TDataShard> {
public:
    explicit TTxStartSplit(TDataShard* ds)
        : NTabletFlatExecutor::TTransactionBase<TDataShard>(ds)
    {}

    TTxType GetTxType() const override { return TXTYPE_START_SPLIT; }
    bool IsKeyedOperation() const override { return false; }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        if (Self->State != TShardState::SplitSrcWaitForNoTxInFlight &&
            Self->State != TShardState::SplitSrcMakeSnapshot) {
            // Already initiated
            return true;
        }

        if (Self->State == TShardState::SplitSrcMakeSnapshot && Self->SplitSnapshotStarted) {
            // Already making snapshot
            return true;
        }

        Y_ENSURE(Self->TxInFly() == 0, "Currently split operation shouldn't start while there are in-flight transactions");

        bool hasCdcStreams = false;
        for (const auto& [_, table] : Self->GetUserTables()) {
            hasCdcStreams |= !table->CdcStreams.empty();
        }
        if (hasCdcStreams) {
            // The source may keep publishing persisted CDC records after the
            // snapshot is captured. A later source timecast update must not
            // expose a write that the destination can still read past.
            // Drain the future-write window before capturing the snapshot and
            // transfer a persistent read floor, not just the write edge.
            if (Self->MediatorStateWaiting) {
                return true;
            }
            const ui64 writeStep = Self->GetSnapshotManager().GetImmediateWriteEdge().Step;
            if (writeStep > Self->GetMaxObservedStep()) {
                Self->WaitPlanStep(writeStep);
                // The shared timecast entry may have advanced while subscribing.
                if (writeStep > Self->GetMaxObservedStep()) {
                    return true;
                }
            }
        }

        Self->SplitStarted = true;

        // We need to remove all locks that we won't be transferring to dst shards first,
        // making sure their uncommitted changes are not borrowed by new shards.
        if (!Self->SysLocksTable().GetLocks().empty()) {
            const bool lockTransferEnabled = AppData(ctx)
                ->FeatureFlags.GetEnableDataShardLocksTransferOnSplit();
            auto lockTransferPredicate = [lockTransferEnabled](const TLockInfo& lock) {
                if (!lockTransferEnabled || lock.IsBroken() || (!lock.IsPersistent() && !lock.IsTrackingOnly())) {
                    return false;
                }
                if (lock.IsTrackingOnly()) {
                    return true;
                }
                if (!lock.GetReadTables().empty()) {
                    return false;
                }
                // WSN mode is uniform across the transaction. Current or
                // ancestor WSN state identifies an ordinary transferable lock.
                return !lock.GetWriteSeqNumStates().empty()
                    || !lock.GetAncestorLocks().empty();
            };

            auto countBefore = Self->SysLocksTable().GetLocks().size();
            TDataShardLocksDb locksDb(*Self, txc);
            TSetupSysLocks guardLocks(*Self, &locksDb);
            for (auto& pr : Self->SysLocksTable().GetLocks()) {
                if (lockTransferPredicate(*pr.second)) {
                    continue;
                }
                Self->SysLocksTable().EraseLock(pr.first);
                if (pr.second->IsPersistent()) {
                    // Don't erase more than one persistent lock at a time
                    break;
                }
            }
            auto [_, locksBrokenBySplit] = Self->SysLocksTable().ApplyLocks();
            if (!locksBrokenBySplit.empty()) {
                auto victimQuerySpanIds = Self->SysLocksTable().ExtractVictimQuerySpanIds(locksBrokenBySplit);
                NDataIntegrity::LogLocksBroken(ctx, Self->TabletID(), "Tablet split operation invalidated locks", locksBrokenBySplit,
                                               Nothing(), victimQuerySpanIds);
            }
            auto countAfter = Self->SysLocksTable().GetLocks().size();

            if (countAfter < countBefore) {
                // Still removing locks, re-execute.
                Self->Execute(Self->CreateTxStartSplit(), ctx);
                return true;
            }

            Y_ENSURE(countAfter == countBefore);
            // All remaining locks are those that we want to transfer.
            // Collect them for the snapshot.
            Self->SrcLocksToTransfer.clear();
            for (const auto& pr : Self->SysLocksTable().GetLocks()) {
                const TLockInfo& lock = *pr.second;
                Y_ENSURE(lockTransferPredicate(lock));

                auto& srcLockInfo = Self->SrcLocksToTransfer.emplace_back();
                srcLockInfo.SetLockId(lock.GetLockId());
                srcLockInfo.SetLockNodeId(lock.GetLockNodeId());
                srcLockInfo.SetGeneration(lock.GetGeneration());
                srcLockInfo.SetCounter(lock.GetRawCounter());
                srcLockInfo.SetCreateTimestamp(lock.GetCreationTime().MicroSeconds());
                srcLockInfo.SetFlags(ui64(lock.GetFlags()));
                auto writeSeqNumStateToProto = [](const TWriteSeqNumState& state, auto* proto) {
                    proto->SetWriterIndex(state.WriterIndex);
                    proto->SetWriteSeqNum(state.WriteSeqNum);
                    if (state.GcWriteSeqNum) {
                        proto->SetGcWriteSeqNum(*state.GcWriteSeqNum);
                    }
                    if (!state.SerializedResult.empty()) {
                        proto->SetSerializedResult(state.SerializedResult);
                    }
                    for (const auto& branch : state.Branches) {
                        auto* item = proto->AddBranches();
                        for (ui64 shard : branch.ShardsPath) {
                            item->AddShardsPath(shard);
                        }
                        item->SetWriteSeqNum(branch.WriteSeqNum);
                        item->SetSerializedResult(branch.SerializedResult);
                    }
                };

                Y_ENSURE(Self->TableInfos.size() == 1);
                const auto& sourceRange = Self->TableInfos.begin()->second->Range;
                auto addAncestor = [&](const TAncestorLock& ancestor) {
                    auto& proto = *srcLockInfo.AddAncestorLocks();
                    proto.SetTabletId(ancestor.TabletId);
                    proto.SetCreatedOn(ancestor.CreatedOn);
                    proto.SetGeneration(ancestor.Generation);
                    proto.SetCounter(ancestor.Counter);
                    proto.SetCreateTimestamp(ancestor.CreationTime.MicroSeconds());
                    proto.SetFlags(ui64(ancestor.Flags));
                    if (ancestor.CreatedOnRange) {
                        ancestor.CreatedOnRange->Serialize(*proto.MutableCreatedOnRange());
                    } else {
                        Y_ENSURE(ancestor.CreatedOn == Self->TabletID());
                        sourceRange.Serialize(*proto.MutableCreatedOnRange());
                    }
                    for (const auto& [_, state] : ancestor.WriteSeqNumStates) {
                        writeSeqNumStateToProto(state, proto.AddWriteSeqNumStates());
                    }
                };

                // Only WSN-bearing local state becomes a new ancestor. Existing
                // ancestors and lifetime trackers do not create a current copy.
                if (!lock.GetWriteSeqNumStates().empty()) {
                    TAncestorLock current;
                    current.TabletId = current.CreatedOn = Self->TabletID();
                    current.Generation = lock.GetGeneration();
                    current.Counter = lock.GetRawCounter();
                    current.CreationTime = lock.GetCreationTime();
                    current.Flags = lock.GetFlags();
                    current.WriteSeqNumStates = lock.GetWriteSeqNumStates();
                    for (auto& [_, state] : current.WriteSeqNumStates) {
                        Y_ENSURE(state.Branches.empty());
                        state.Branches.push_back({{Self->TabletID()}, state.WriteSeqNum, state.SerializedResult});
                    }
                    addAncestor(current);
                }
                for (const auto& [_, ancestor] : lock.GetAncestorLocks()) {
                    addAncestor(ancestor);
                }

                for (const auto& pathId : lock.GetWriteTables()) {
                    pathId.ToProto(srcLockInfo.AddWriteTables());
                }

                lock.ForAllConflicts([&](TLockInfo* otherLock) {
                    if (Self->SysLocksTable().GetLocks().contains(otherLock->GetLockId())) {
                        srcLockInfo.AddConflicts(otherLock->GetLockId());
                    }
                }, ELockConflictFlags::BreakThemOnOurCommit);
            }
        } else {
            Self->SrcLocksToTransfer.clear();
        }

        ui64 opId = Self->SrcSplitOpId;
        YDB_LOG_DEBUG_CTX(ctx, "Starting snapshot for split OpId",
            {"tabletId", Self->TabletID()},
            {"opId", opId});

        NIceDb::TNiceDb db(txc.DB);

#define VERIFY_TABLE_IS_EMPTY(table, isStrictCheck) \
        { \
            auto rowset = db.Table<Schema::table>().Range().Select(); \
            if (!rowset.IsReady()) \
                return false; \
            TStringStream str; \
            THolder<NScheme::TTypeRegistry> tr; \
            while (!rowset.EndOfSet()) { \
                if (!tr) \
                    tr.Reset(new NScheme::TTypeRegistry()); \
                str << rowset.DbgPrint(*tr) << "\n"; \
                if (!rowset.Next()) \
                    return false; \
            } \
            if (isStrictCheck) { \
                Y_ENSURE(str.empty(), #table " table is not empty when starting Split at tablet " << Self->TabletID() << " : \n" << str.Str()); \
            } else if (!str.empty()) { \
                YDB_LOG_ERROR_CTX(ctx, "Table is not empty when starting Split at tablet", \
                    {"tableName", #table}, \
                    {"tabletId", Self->TabletID()}, \
                    {"rows", str.Str()}); \
            } \
        }

        VERIFY_TABLE_IS_EMPTY(TxMain, true);
        VERIFY_TABLE_IS_EMPTY(TxDetails, true);
        VERIFY_TABLE_IS_EMPTY(PlanQueue, true);
        VERIFY_TABLE_IS_EMPTY(DeadlineQueue, true);

        // InReadSets could contain data for already completed Tx's in case of lost Ack's and retries on readset source tablets
        // Just ignore if for now but we should only persist readsets for known TxId's
        VERIFY_TABLE_IS_EMPTY(InReadSets, false);

        TVector<ui32> tablesToSnapshot(Self->SysTablesToTransferAtSplit,
            Self->SysTablesToTransferAtSplit + Y_ARRAY_SIZE(Self->SysTablesToTransferAtSplit));

        for (const auto& ti : Self->TableInfos) {
            tablesToSnapshot.push_back(ti.second->LocalTid);
            if (ti.second->ShadowTid) {
                tablesToSnapshot.push_back(ti.second->ShadowTid);
            }
        }

        if (hasCdcStreams) {
            // All page-faulting work is finished. Persist the floor in the same
            // transaction that captures it, so a retry cannot lose the update.
            // Preserve visibility of the transferred writes without closing the
            // whole observed step to subsequent immediate writes.
            Self->GetSnapshotManager().PromoteCompleteEdge(
                Self->GetSnapshotManager().GetImmediateWriteEdge().Step, txc);
        }

        TIntrusivePtr<NTabletFlatExecutor::TTableSnapshotContext> snapContext;
        snapContext = new TSplitSnapshotContext(opId, std::move(tablesToSnapshot),
                                                Self->GetSnapshotManager().GetCompleteEdge(),
                                                Self->GetSnapshotManager().GetIncompleteEdge(),
                                                Self->GetSnapshotManager().GetImmediateWriteEdge(),
                                                Self->GetSnapshotManager().GetLowWatermark());

        txc.Env.MakeSnapshot(snapContext);

        Self->SplitSnapshotStarted = true;
        Self->State = TShardState::SplitSrcMakeSnapshot;
        Self->PersistSys(db, Schema::Sys_State, Self->State);

        for (ui32 i = 0; i < Self->SrcSplitDescription->DestinationRangesSize(); ++i) {
            ui64 dstTablet = Self->SrcSplitDescription->GetDestinationRanges(i).GetTabletID();
            Self->SplitSrcSnapshotSender.AddDst(dstTablet);
        }

        Self->CancelReadIterators(Ydb::StatusIds::OVERLOADED, "Shard splitted", ctx);

        return true;
    }

    void Complete(const TActorContext &) override {
    }
};


NTabletFlatExecutor::ITransaction* TDataShard::CreateTxStartSplit() {
    return new TTxStartSplit(this);
}

class TDataShard::TTxSplitSnapshotComplete : public NTabletFlatExecutor::TTransactionBase<TDataShard> {
private:
    TIntrusivePtr<TSplitSnapshotContext> SnapContext;
    bool ChangeExchangeSplit;
    THashSet<ui64> ActivationList;
    THashSet<ui64> SplitList;

public:
    TTxSplitSnapshotComplete(TDataShard* ds, TIntrusivePtr<TSplitSnapshotContext> snapContext)
        : NTabletFlatExecutor::TTransactionBase<TDataShard>(ds)
        , SnapContext(snapContext)
        , ChangeExchangeSplit(false)
    {}

    TTxType GetTxType() const override { return TXTYPE_SPLIT_SNASHOT_COMPLETE; }
    bool IsKeyedOperation() const override { return false; }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        ui64 opId = Self->SrcSplitOpId;
        YDB_LOG_DEBUG_CTX(ctx, "Snapshot complete for split",
            {"tabletId", Self->TabletID()},
            {"opId", opId});

        Y_ENSURE(Self->State == TShardState::SplitSrcMakeSnapshot, "Datashard in unexpected state " << DatashardStateName(Self->State));

        txc.Env.ClearSnapshot(*SnapContext);

        NIceDb::TNiceDb db(txc.DB);

        ui64 sourceOffsetsBytes = 0;
        for (const auto& kv : Self->ReplicatedTables) {
            for (const auto& kvSource : kv.second.SourceById) {
                sourceOffsetsBytes += kvSource.second.StatBytes;
            }
        }

        bool needToReadPages = false;
        ui64 totalSnapshotSize = 0;
        // Build snapshot data of all tables for each destination shard
        for (ui32 i = 0; i < Self->SrcSplitDescription->DestinationRangesSize(); ++i) {
            const auto& dstRangeDescr = Self->SrcSplitDescription->GetDestinationRanges(i);
            const ui64 dstTablet = dstRangeDescr.GetTabletID();

            TAutoPtr<NKikimrTxDataShard::TEvSplitTransferSnapshot> snapshot = new NKikimrTxDataShard::TEvSplitTransferSnapshot;
            snapshot->SetSrcTabletId(Self->TabletID());
            snapshot->SetOperationCookie(opId);

            // Fill user table scheme
            Y_ENSURE(Self->TableInfos.size() == 1, "Support for more than 1 user table in a datashard is not implemented here");
            const TUserTable& tableInfo = *Self->TableInfos.begin()->second;
            tableInfo.GetSchema(*snapshot->MutableUserTableScheme());

            for (ui32 localTableId : SnapContext->TablesToSnapshot()) {
                TString snapBody;
                if (localTableId > Schema::MinLocalTid) {
                    // Extract dst range from split/merge description to pass it to BorrowSnapshot
                    TSerializedCellVec fromCells(dstRangeDescr.GetKeyRangeBegin());
                    TSerializedCellVec toCells(dstRangeDescr.GetKeyRangeEnd());

                    auto cellsToRawValues = [&tableInfo] (const TSerializedCellVec& cells) {
                        TVector<TRawTypeValue> rawVals;
                        ui32 ki = 0;
                        for (; ki < cells.GetCells().size(); ++ki) {
                            rawVals.push_back(
                                        cells.GetCells()[ki].IsNull() ?
                                            TRawTypeValue() :
                                            TRawTypeValue(cells.GetCells()[ki].Data(), cells.GetCells()[ki].Size(), tableInfo.KeyColumnTypes[ki].GetTypeId())
                                            );
                        }
                        // Extend with NULLs if needed
                        for (; ki < tableInfo.KeyColumnTypes.size(); ++ki) {
                            rawVals.push_back(TRawTypeValue());
                        }
                        return rawVals;
                    };

                    TVector<TRawTypeValue> from = cellsToRawValues(fromCells);
                    TVector<TRawTypeValue> to;
                    if (!toCells.GetCells().empty()) { // special case: empty vec means +INF
                       to = cellsToRawValues(toCells);
                    }

                    // Apply dst range to user table
                    snapBody = Self->Executor()->BorrowSnapshot(localTableId, *SnapContext, from, to, dstTablet);
                } else {
                    // Transfer full contents of system table
                    snapBody = Self->Executor()->BorrowSnapshot(localTableId, *SnapContext, {}, {}, dstTablet);
                }

                if (snapBody.empty()) {
                    YDB_LOG_DEBUG_CTX(ctx, "BorrowSnapshot needs to load pages for table for split",
                        {"tabletId", Self->TabletID()},
                        {"localTableId", localTableId},
                        {"opId", opId});
                    needToReadPages = true;
                } else {
                    totalSnapshotSize += snapBody.size();
                    YDB_LOG_DEBUG_CTX(ctx, "BorrowSnapshot for split",
                        {"tabletId", Self->TabletID()},
                        {"localTableId", localTableId},
                        {"snapshotSize", snapBody.size()},
                        {"totalSnapshotSize", totalSnapshotSize},
                        {"opId", opId});
                }

                if (!needToReadPages) {
                    auto* tableSnapshot = snapshot->AddTableSnapshot();
                    tableSnapshot->SetTableId(localTableId);
                    TString compressedBody = NBlockCodecs::Codec("lz4fast")->Encode(snapBody);
                    tableSnapshot->SetSnapshotData(compressedBody);
                    TSnapshotManager::SerializeRemovedRowVersions(txc.DB.GetRemovedRowVersions(localTableId),
                        *tableSnapshot->MutableRemovedRowVersions());
                }
            }

            if (!needToReadPages) {
                // Send version at which data is not protected by persistent snapshots
                if (auto minVersion = Self->GetSnapshotManager().GetMinWriteVersion()) {
                    snapshot->SetMinWriteVersionStep(minVersion.Step);
                    snapshot->SetMinWriteVersionTxId(minVersion.TxId);
                }

                // Cleanup can advance while the snapshot is being flushed.
                // Transfer its current watermark together with current removals.
                const auto lowWatermark = Max(SnapContext->LowWatermark, Self->GetSnapshotManager().GetLowWatermark());
                snapshot->SetMvccLowWatermarkStep(lowWatermark.Step);
                snapshot->SetMvccLowWatermarkTxId(lowWatermark.TxId);
                snapshot->SetMvccCompleteEdgeStep(SnapContext->CompleteEdge.Step);
                snapshot->SetMvccCompleteEdgeTxId(SnapContext->CompleteEdge.TxId);
                snapshot->SetMvccIncompleteEdgeStep(SnapContext->IncompleteEdge.Step);
                snapshot->SetMvccIncompleteEdgeTxId(SnapContext->IncompleteEdge.TxId);
                snapshot->SetMvccImmediateWriteEdgeStep(SnapContext->ImmediateWriteEdge.Step);
                snapshot->SetMvccImmediateWriteEdgeTxId(SnapContext->ImmediateWriteEdge.TxId);
                snapshot->SetMvccPerformedUnprotectedReads(true);

                // Send info about existing persistent snapshots
                for (const auto& kv : Self->GetSnapshotManager().GetSnapshots()) {
                    if (kv.second.HasFlags(TSnapshot::FlagRemoved)) {
                        // Ignore removed snapshots
                        continue;
                    }
                    auto* proto = snapshot->AddPersistentSnapshots();
                    proto->SetOwnerId(kv.first.OwnerId);
                    proto->SetPathId(kv.first.PathId);
                    proto->SetStep(kv.first.Step);
                    proto->SetTxId(kv.first.TxId);
                    proto->SetName(kv.second.Name);
                    proto->SetFlags(kv.second.Flags);
                    proto->SetTimeoutMs(kv.second.Timeout.MilliSeconds());
                }

                if (tableInfo.HasAsyncIndexes() || tableInfo.HasCdcStreams()) {
                    snapshot->SetWaitForActivation(true);
                    ActivationList.insert(dstTablet);
                    if (tableInfo.HasCdcStreams()) {
                        SplitList.insert(dstTablet);
                    }
                }

                if (sourceOffsetsBytes > 0) {
                    snapshot->SetReplicationSourceOffsetsBytes(sourceOffsetsBytes);
                }
                if (tableInfo.IsReplicated() && tableInfo.HasAsyncIndexes() && !Self->LockChangeRecords.empty()) {
                    snapshot->SetTransferIndexChanges(true);
                }

                // Logical copies follow CreatedOnRange. Every other destination
                // retains only the transaction's lifetime and borrowed references.
                const TSerializedTableRange destinationRange(dstRangeDescr.GetKeyRangeBegin(),
                    dstRangeDescr.GetKeyRangeEnd(), true, false);
                THashSet<ui64> logicalIds;
                for (const auto& sourceLock : Self->SrcLocksToTransfer) {
                    auto filtered = sourceLock;
                    filtered.ClearAncestorLocks();
                    for (const auto& ancestor : sourceLock.GetAncestorLocks()) {
                        const TSerializedTableRange createdRange(ancestor.GetCreatedOnRange());
                        const auto sourceIntersection = Intersect(tableInfo.KeyColumnTypes,
                            tableInfo.GetTableRange(), createdRange.ToTableRange());
                        if (!Intersect(tableInfo.KeyColumnTypes, sourceIntersection,
                                destinationRange.ToTableRange()).IsEmptyRange(tableInfo.KeyColumnTypes)) {
                            *filtered.AddAncestorLocks() = ancestor;
                        }
                    }
                    // The range filter above selects the logical copies this
                    // source must supply here, even when they have no row deltas.
                    if (filtered.AncestorLocksSize()) {
                        logicalIds.insert(sourceLock.GetLockId());
                    } else {
                        // No logical copy is required in this destination's
                        // range. Borrowed parts may still reference the id
                        // outside its slices, so keep a lifetime tracker. Clear
                        // tables, conflicts and other logical-lock metadata
                        // belonging to the source before constructing it.
                        filtered.Clear();
                        filtered.SetLockId(sourceLock.GetLockId());
                        filtered.SetLockNodeId(sourceLock.GetLockNodeId());
                        filtered.SetFlags(ui64(ELockFlags::TrackingOnly));
                    }
                    *snapshot->AddLocks() = std::move(filtered);
                }
                for (auto& lock : *snapshot->MutableLocks()) {
                    // Each edge A -> B means A's commit must break B. Keep edges
                    // whose targets remain logical copies in this destination.
                    // A target reduced to a tracker has no local rows to protect.
                    // Tracker origins already lost their edges through Clear().
                    auto conflicts = lock.GetConflicts();
                    lock.ClearConflicts();
                    for (ui64 conflictId : conflicts) {
                        if (logicalIds.contains(conflictId)) {
                            lock.AddConflicts(conflictId);
                        }
                    }
                }

                // Persist snapshot data so that it can be sent if this datashard restarts
                TString snapshotMeta;
                Y_PROTOBUF_SUPPRESS_NODISCARD snapshot->SerializeToString(&snapshotMeta);
                db.Table<Schema::SplitSrcSnapshots>()
                        .Key(dstTablet)
                        .Update(NIceDb::TUpdate<Schema::SplitSrcSnapshots::SnapshotMeta>(snapshotMeta));

                Self->SplitSrcSnapshotSender.SaveSnapshotForSending(dstTablet, snapshot);
            }
        }

        if (needToReadPages) {
            YDB_LOG_DEBUG_CTX(ctx, "BorrowSnapshot is restarting for split",
                {"tabletId", Self->TabletID()},
                {"opId", opId});
            return false;
        } else {
            txc.Env.DropSnapshot(SnapContext);

            for (ui64 dstTabletId : ActivationList) {
                Self->ChangeSenderActivator.AddDst(dstTabletId);
                db.Table<Schema::SrcChangeSenderActivations>().Key(dstTabletId).Update();
            }

            for (ui64 dstTabletId : SplitList) {
                Self->ChangeExchangeSplitter.AddDst(dstTabletId);
            }

            ChangeExchangeSplit = !Self->ChangesQueue && !Self->ChangeExchangeSplitter.Done();

            Self->State = TShardState::SplitSrcSendingSnapshot;
            Self->PersistSys(db, Schema::Sys_State, Self->State);

            return true;
        }
    }

    void Complete(const TActorContext &ctx) override {
        YDB_LOG_DEBUG_CTX(ctx, "Sending snapshots from src for split",
            {"tabletId", Self->TabletID()},
            {"opId", Self->SrcSplitOpId});
        Self->SplitSrcSnapshotSender.DoSend(ctx);
        if (ChangeExchangeSplit) {
            Self->KillChangeSender(ctx);
            Self->ChangeExchangeSplitter.DoSplit(ctx);
        }
    }
};


NTabletFlatExecutor::ITransaction* TDataShard::CreateTxSplitSnapshotComplete(TIntrusivePtr<TSplitSnapshotContext> snapContext) {
    return new TTxSplitSnapshotComplete(this, snapContext);
}


namespace {

bool IndexChangeInRange(const TString& body, const TUserTable& table, const TTableRange& range) {
    NKikimrChangeExchange::TDataChange change;
    Y_ENSURE(change.ParseFromString(body));
    const auto& key = change.GetKey();
    const TSerializedCellVec cells(key.GetData());
    Y_ENSURE(key.TagsSize() == cells.GetCells().size());

    TVector<TCell> primaryKey(Reserve(table.KeyColumnIds.size()));
    const auto& tags = key.GetTags();
    for (ui32 tag : table.KeyColumnIds) {
        const auto it = std::find(tags.begin(), tags.end(), tag);
        Y_ENSURE(it != tags.end());
        primaryKey.push_back(cells.GetCells()[it - tags.begin()]);
    }
    return ComparePointAndRange(primaryKey, range, table.KeyColumnTypes, table.KeyColumnTypes) == 0;
}

}

class TDataShard::TTxGetSplitIndexChanges : public NTabletFlatExecutor::TTransactionBase<TDataShard> {
    TEvDataShard::TEvGetSplitIndexChanges::TPtr Ev;
    TSerializedTableRange Range;
    THolder<TEvDataShard::TEvSplitIndexChanges> Result;

    bool ReadChange(NIceDb::TNiceDb& db, const TUserTable& table, ui64 lockId, ui64 offset,
            const TPathId& indexId, ui64 schemaVersion) {
        using TDetails = Schema::LockChangeRecordDetails;
        auto details = db.Table<TDetails>().Key(lockId, offset).Select<TDetails::Kind, TDetails::Body>();
        if (!details.IsReady()) {
            return false;
        }
        Y_ENSURE(!details.EndOfSet());
        if (details.GetValue<TDetails::Kind>() != TChangeRecord::EKind::AsyncIndex) {
            return true;
        }
        auto body = details.GetValue<TDetails::Body>();
        if (IndexChangeInRange(body, table, Range.ToTableRange())) {
            auto* change = Result->Record.AddChanges();
            change->SetWriteTxId(lockId);
            indexId.ToProto(change->MutableIndexId());
            change->SetSchemaVersion(schemaVersion);
            change->SetBody(std::move(body));
        }
        return true;
    }

public:
    TTxGetSplitIndexChanges(TDataShard* ds, TEvDataShard::TEvGetSplitIndexChanges::TPtr& ev,
            const NKikimrTxDataShard::TKeyRangeToTablet& dst)
        : TTransactionBase(ds)
        , Ev(ev)
        , Range(dst.GetKeyRangeBegin(), dst.GetKeyRangeEnd(), true, false)
    {}

    TTxType GetTxType() const override { return TXTYPE_SPLIT_REPLICATION_SOURCE_OFFSETS; }
    bool IsKeyedOperation() const override { return false; }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        using TRecords = Schema::LockChangeRecords;
        const auto& request = Ev->Get()->Record;
        const auto& from = request.GetFrom();
        const auto& table = *Self->TableInfos.begin()->second;
        NIceDb::TNiceDb db(txc.DB);
        auto rows = db.Table<TRecords>().GreaterOrEqual(from.GetLockId(), from.GetLockOffset()).Select();
        if (!rows.IsReady()) {
            return false;
        }

        Result = MakeHolder<TEvDataShard::TEvSplitIndexChanges>();
        auto& page = Result->Record;
        page.SetReadId(request.GetReadId());
        constexpr ui64 maxBytes = 8 * 1024 * 1024;
        const ui64 limit = request.HasMaxBytes() ? Min(maxBytes, request.GetMaxBytes()) : maxBytes;
        ui64 bytes = 0;
        while (!rows.EndOfSet()) {
            const ui64 lockId = rows.GetValue<TRecords::LockId>();
            const ui64 offset = rows.GetValue<TRecords::LockOffset>();
            if (txc.DB.HasOpenTx(table.LocalTid, lockId)) {
                const TPathId indexId(rows.GetValue<TRecords::PathOwnerId>(), rows.GetValue<TRecords::LocalPathId>());
                if (!ReadChange(db, table, lockId, offset, indexId, rows.GetValue<TRecords::SchemaVersion>())) {
                    return false;
                }
            }
            page.MutableNext()->SetLockId(lockId);
            page.MutableNext()->SetLockOffset(offset + 1);
            bytes += rows.GetValue<TRecords::BodySize>() + sizeof(IDataShardChangeCollector::TChange);
            if (bytes >= limit) {
                break;
            }
            if (!rows.Next()) {
                return false;
            }
        }
        page.SetFinished(!page.HasNext());
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        ctx.Send(Ev->Sender, Result.Release(), 0, Ev->Cookie);
    }
};

void TDataShard::Handle(TEvDataShard::TEvGetSplitIndexChanges::TPtr& ev, const TActorContext& ctx) {
    const ui64 dst = ev->Get()->Record.GetDstTabletId();
    if (State == TShardState::SplitSrcSendingSnapshot && SplitSrcSnapshotSender.GetDstSet().contains(dst)
            && IsReplicated() && TableInfos.begin()->second->HasAsyncIndexes()) {
        for (const auto& range : SrcSplitDescription->GetDestinationRanges()) {
            if (range.GetTabletID() == dst) {
                Execute(new TTxGetSplitIndexChanges(this, ev, range), ctx);
                return;
            }
        }
    }
    auto retry = MakeHolder<TEvDataShard::TEvSplitIndexChanges>();
    retry->Record.SetReadId(ev->Get()->Record.GetReadId());
    ctx.Send(ev->Sender, retry.Release(), 0, ev->Cookie);
}

class TDataShard::TTxSplitTransferSnapshotAck : public NTabletFlatExecutor::TTransactionBase<TDataShard> {
private:
    TEvDataShard::TEvSplitTransferSnapshotAck::TPtr Ev;
    bool AllDstAcksReceived;
    ui64 ActivateTabletId;

public:
    TTxSplitTransferSnapshotAck(TDataShard* ds, TEvDataShard::TEvSplitTransferSnapshotAck::TPtr& ev)
        : NTabletFlatExecutor::TTransactionBase<TDataShard>(ds)
        , Ev(ev)
        , AllDstAcksReceived(false)
        , ActivateTabletId(0)
    {}

    TTxType GetTxType() const override { return TXTYPE_SPLIT_TRANSFER_SNAPSHOT_ACK; }
    bool IsKeyedOperation() const override { return false; }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        NIceDb::TNiceDb db(txc.DB);

        ui64 opId = Ev->Get()->Record.GetOperationCookie();
        ui64 dstTabletId = Ev->Get()->Record.GetTabletId();
        YDB_LOG_DEBUG_CTX(ctx, "Received snapshot Ack from dstTablet for split",
            {"tabletId", Self->TabletID()},
            {"dstTabletId", dstTabletId},
            {"opId", opId});

        Self->SplitSrcSnapshotSender.AckSnapshot(dstTabletId, ctx);

        if (Self->SplitSrcSnapshotSender.AllAcked()) {
            AllDstAcksReceived = true;
            Self->State = TShardState::SplitSrcWaitForPartitioningChanged;
            Self->PersistSys(db, Schema::Sys_State, Self->State);
        }

        // Remove the row for acked snapshot
        db.Table<Schema::SplitSrcSnapshots>().Key(dstTabletId).Delete();

        if (!Self->ChangesQueue && Self->ChangeExchangeSplitter.Done() && !Self->ChangeSenderActivator.Acked(dstTabletId)) {
            ActivateTabletId = dstTabletId;
        }

        return true;
    }

    void Complete(const TActorContext &ctx) override {
        if (AllDstAcksReceived) {
            for (const TActorId& ackTo : Self->SrcAckSplitTo) {
                ui64 opId = Self->SrcSplitOpId;
                YDB_LOG_DEBUG_CTX(ctx, "Ack split to schemeshard",
                    {"tabletId", Self->TabletID()},
                    {"opId", opId});
                ctx.Send(ackTo, new TEvDataShard::TEvSplitAck(opId, Self->TabletID()));
            }
        }

        if (ActivateTabletId) {
            Self->ChangeSenderActivator.DoSend(ActivateTabletId, ctx);
        }
    }
};


class TDataShard::TTxSplitPartitioningChanged : public NTabletFlatExecutor::TTransactionBase<TDataShard> {
    THashMap<TActorId, THashSet<ui64>> Waiters;

public:
    TTxSplitPartitioningChanged(TDataShard* ds, THashMap<TActorId, THashSet<ui64>>&& waiters)
        : NTabletFlatExecutor::TTransactionBase<TDataShard>(ds)
        , Waiters(std::move(waiters))
    {}

    TTxType GetTxType() const override { return TXTYPE_SPLIT_PARTITIONING_CHANGED; }
    bool IsKeyedOperation() const override { return false; }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        Y_ENSURE(!Self->ChangesQueue && Self->ChangeSenderActivator.AllAcked());

        // TODO: At this point Src should start rejecting all new Tx with SchemaChanged status
        if (Self->State != TShardState::SplitSrcWaitForPartitioningChanged) {
            Y_ENSURE(Self->State == TShardState::PreOffline || Self->State == TShardState::Offline,
                "Unexpected TEvSplitPartitioningChanged at datashard " << Self->TabletID()
                << " state " << DatashardStateName(Self->State));

            return true;
        }

        Self->DropAllUserTables(txc);

        NIceDb::TNiceDb db(txc.DB);
        Self->State = TShardState::PreOffline;
        Self->PersistSys(db, Schema::Sys_State, Self->State);

        return true;
    }

    void Complete(const TActorContext &ctx) override {
        for (const auto& [ackTo, opIds] : Waiters) {
            for (const ui64 opId : opIds) {
                YDB_LOG_DEBUG_CTX(ctx, "Ack split partitioning changed to schemeshard",
                    {"tabletId", Self->TabletID()},
                    {"opId", opId});
                ctx.Send(ackTo, new TEvDataShard::TEvSplitPartitioningChangedAck(opId, Self->TabletID()));
            }
        }

        if (!Self->MediatorDelayedReplies.empty()) {
            // We have some pending mediator replies, which must not be replied.
            // Unfortunately we may linger around for a long time, and clients
            // would keep awaiting replies for all that time. We have to make
            // sure those clients receive an appropriate disconnection error
            // instead.
            ctx.Send(Self->SelfId(), new TEvents::TEvPoison);
        }

        // TODO: properly check if there are no loans
        Self->CheckStateChange(ctx);
    }
};

void TDataShard::Handle(TEvDataShard::TEvSplit::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxSplit(this, ev), ctx);
}

void TDataShard::Handle(TEvDataShard::TEvSplitTransferSnapshotAck::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxSplitTransferSnapshotAck(this, ev), ctx);
}

void TDataShard::Handle(TEvDataShard::TEvSplitPartitioningChanged::TPtr& ev, const TActorContext& ctx) {
    const auto opId = ev->Get()->Record.GetOperationCookie();

    YDB_LOG_DEBUG_CTX(ctx, "Got TEvSplitPartitioningChanged",
        {"opId", opId},
        {"tabletId", TabletID()},
        {"state", DatashardStateName(State).data()});

    SrcAckPartitioningChangedTo[ev->Sender].insert(opId);

    if (ChangesQueue || !ChangeSenderActivator.AllAcked()) {
        YDB_LOG_NOTICE_CTX(ctx, "Delay partitioning changed ack",
            {"tabletId", TabletID()},
            {"changesQueueSize", ChangesQueue.size()},
            {"siblingsToBeActivated", ChangeSenderActivator.Dump()});
    } else {
        Execute(CreateTxSplitPartitioningChanged(std::move(SrcAckPartitioningChangedTo)), ctx);
        SrcAckPartitioningChangedTo.clear(); // to be sure
    }
}

NTabletFlatExecutor::ITransaction* TDataShard::CreateTxSplitPartitioningChanged(THashMap<TActorId, THashSet<ui64>>&& waiters) {
    return new TTxSplitPartitioningChanged(this, std::move(waiters));
}

}}


#undef YDB_LOG_THIS_FILE_COMPONENT
