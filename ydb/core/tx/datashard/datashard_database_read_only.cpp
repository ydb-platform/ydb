#include "datashard_impl.h"

namespace NKikimr::NDataShard {

using TReadOnlyState = NKikimrTxDataShard::TDatabaseReadOnlyState;

bool TDataShard::IsDatabaseWriteBlocked(const TOperation* op) const {
    if (!IsDatabaseReadOnly()) {
        return false;
    }
    // Prepared writes may already have a distributed commit decision. Keep
    // their normal plan/readset/commit protocol alive while draining.
    return !(DatabaseReadOnly.GetStage() < TReadOnlyState::DRAIN_CDC && op && !op->IsImmediate()
        && DatabaseReadOnlyAcceptedTxIds.contains(op->GetTxId())
        && TransQueue.FindTxInFly(op->GetTxId()).Get() == op);
}

bool TDataShard::HasDatabaseReadOnlyWrites() const {
    for (const auto& [_, op] : TransQueue.GetTxsInFly()) {
        if (!op->IsReadOnly() && op->GetTxId() != DatabaseReadOnly.GetModeTxId()) {
            return true;
        }
    }
    for (const auto& [_, op] : Pipeline.GetImmediateOps()) {
        if (!op->IsReadOnly() && op->GetTxId() != DatabaseReadOnly.GetModeTxId()) {
            return true;
        }
    }
    return DatabaseReadOnlyLocalWrites
        || bool(VolatileTxManager.GetTxMap())
        || Pipeline.HasCommittingOpsBelow(TRowVersion::Max())
        || !CommittingChangeRecords.empty();
}

std::pair<ui64, ui64> TDataShard::GetDatabaseReadOnlyCdcQueueUsage() const {
    if (!DatabaseReadOnlyCdcQueueStats) {
        std::pair<ui64, ui64> usage{0, 0};
        for (const auto& [_, record] : ChangesQueue) {
            if (IsDatabaseReadOnlyCdcRecord(record)) {
                ++usage.first;
                usage.second += record.BodySize;
            }
        }
        DatabaseReadOnlyCdcQueueStats = usage;
    }
    return *DatabaseReadOnlyCdcQueueStats;
}

bool TDataShard::HasDatabaseReadOnlyCdcRecords() const {
    return GetDatabaseReadOnlyCdcQueueUsage().first != 0;
}

bool TDataShard::HasDatabaseReadOnlyCdcScans() const {
    if (CdcStreamScanManager.Size()) {
        return true;
    }
    for (const auto& [_, table] : TableInfos) {
        for (const auto& [streamId, stream] : table->CdcStreams) {
            Y_UNUSED(streamId);
            if (stream.State == NKikimrSchemeOp::ECdcStreamStateScan) {
                return true;
            }
        }
    }
    return false;
}

class TDataShard::TTxDatabaseReadOnly : public NTabletFlatExecutor::TTransactionBase<TDataShard> {
    TEvDataShard::TEvDatabaseReadOnly::TPtr Request;
    THolder<TEvDataShard::TEvDatabaseReadOnlyResult> Response;
    TVector<IDataShardChangeCollector::TChange> Heartbeats;
    bool StateWritePending = false;

public:
    TTxDatabaseReadOnly(TDataShard* self, TEvDataShard::TEvDatabaseReadOnly::TPtr ev)
        : TBase(self)
        , Request(std::move(ev))
    {}

    TTxType GetTxType() const override { return TXTYPE_DATABASE_READ_ONLY; }
    bool IsKeyedOperation() const override { return false; }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        const auto& request = Request->Get()->Record;
        Response = MakeHolder<TEvDataShard::TEvDatabaseReadOnlyResult>();
        auto& result = Response->Record;
        result.SetVersion(request.GetVersion());
        result.SetTabletId(Self->TabletID());
        result.SetStage(request.GetStage());
        result.SetStatus(Ydb::StatusIds::SUCCESS);

        auto fail = [&](Ydb::StatusIds::StatusCode status, const TString& issue) {
            result.SetStatus(status);
            result.SetIssue(issue);
            result.SetReady(true);
            return true;
        };

        const bool schemeShardUnknown = !Self->CurrentSchemeShardId || Self->CurrentSchemeShardId == INVALID_TABLET_ID;
        if (!Self->SubDomainPathId || schemeShardUnknown) {
            TStringBuilder issue;
            issue << "Database read-only is waiting for shard owner metadata:";
            if (!Self->SubDomainPathId) {
                issue << " SubDomainPathId is unknown;";
            }
            if (schemeShardUnknown) {
                issue << " CurrentSchemeShardId is unknown;";
            }
            result.SetIssue(issue);
            result.SetReady(false);
            return true;
        }
        if (Self->IsFollower() || request.GetSchemeShardId() != Self->CurrentSchemeShardId
            || *Self->SubDomainPathId != TPathId(request.GetDomainOwnerId(), request.GetDomainLocalPathId()))
        {
            return fail(Ydb::StatusIds::PRECONDITION_FAILED, "Database read-only owner does not match shard owner");
        }
        if (!request.GetVersion() || !request.HasStage()
            || (request.GetStage() != TReadOnlyState::OPEN
                && request.GetStage() != TReadOnlyState::FENCE_WRITES
                && request.GetStage() != TReadOnlyState::DRAIN_CDC))
        {
            return fail(Ydb::StatusIds::BAD_REQUEST, "Invalid database read-only request");
        }
        if (request.GetVersion() < Self->DatabaseReadOnly.GetVersion()) {
            return fail(Ydb::StatusIds::ABORTED, "Stale database read-only version");
        }
        if (Self->SrcSplitDescription || Self->State == TShardState::SplitDstReceivingSnapshot) {
            // The caller must finish split/merge and refresh its participant set.
            // A replaced source shard will never become ready for this freeze.
            return fail(Ydb::StatusIds::PRECONDITION_FAILED,
                "Database read-only requires stable shard topology: shard participates in split/merge");
        }
        if (!Self->IsStateNewReadAllowed()) {
            result.SetReady(false);
            return true;
        }

        const auto stage = request.GetStage();
        if (request.GetVersion() > Self->DatabaseReadOnly.GetVersion()) {
            return fail(Ydb::StatusIds::PRECONDITION_FAILED,
                "Install database read-only through a planned scheme transaction before requesting drain");
        }
        if (stage != TReadOnlyState::OPEN && Self->DatabaseReadOnly.GetStage() == TReadOnlyState::OPEN) {
            return fail(Ydb::StatusIds::ABORTED, "Database read-only version has already been opened");
        }
        if (stage == TReadOnlyState::OPEN && Self->IsDatabaseReadOnly()) {
            return fail(Ydb::StatusIds::BAD_REQUEST, "Opening requires a new planned mode version");
        }
        NIceDb::TNiceDb db(txc.DB);
        for (const auto& [order, record] : Self->ChangesQueue) {
            if (!Self->TableInfos.contains(record.TableId.LocalPathId)) {
                result.SetIssue(TStringBuilder() << "Read-only CDC drain is waiting for a change record for an unknown table"
                    << ": order# " << order << " tableId# " << record.TableId << " pathId# " << record.PathId);
                break;
            }
        }
        if (stage > TReadOnlyState::FENCE_WRITES && Self->HasDatabaseReadOnlyWrites()) {
            result.SetReady(false);
            return true;
        }
        if (stage == TReadOnlyState::DRAIN_CDC
            && Self->HasDatabaseReadOnlyCdcScans())
        {
            result.SetReady(false);
            return true;
        }
        bool changed = false;
        if (stage == TReadOnlyState::OPEN) {
            result.SetReady(true);
        } else {
            if (Self->DatabaseReadOnly.GetStage() < stage) {
                Self->DatabaseReadOnly.SetStage(stage);
                changed = true;
            }

            bool ready = !Self->HasDatabaseReadOnlyWrites();
            if (stage == TReadOnlyState::DRAIN_CDC) {
                ready = ready && !Self->HasDatabaseReadOnlyCdcScans();
            }
            if (stage == TReadOnlyState::DRAIN_CDC && ready) {
                if (!Self->DatabaseReadOnly.GetFinalHeartbeatsEmitted()) {
                    const auto edge = Max(Self->GetMvccTxVersion(EMvccTxMode::ReadWrite),
                        Self->SnapshotManager.GetImmediateWriteEdge().Next(),
                        Self->Pipeline.GetLastCompleteTx().ToRowVersion().Next());
                    const auto heartbeats = Self->CdcStreamHeartbeatManager.EmitFinalHeartbeats(txc.DB, edge);
                    for (const auto& [streamId, info] : heartbeats) {
                        auto record = TChangeRecordBuilder(TChangeRecord::EKind::CdcHeartbeat)
                            .WithOrder(Self->AllocateChangeRecordOrder(db))
                            .WithGroup(0).WithStep(info.Last.Step).WithTxId(info.Last.TxId)
                            .WithPathId(streamId).WithTableId(info.TablePathId)
                            .WithSchemaVersion(0).Build();
                        Self->PersistChangeRecord(db, *record);
                        Heartbeats.push_back(IDataShardChangeCollector::TChange{
                            .Order = record->GetOrder(), .Group = record->GetGroup(),
                            .Step = record->GetStep(), .TxId = record->GetTxId(),
                            .PathId = streamId, .BodySize = record->GetBodySize(),
                            .TableId = record->GetTableId(), .SchemaVersion = 0,
                        });
                    }
                    Self->PromoteImmediatePostExecuteEdges(edge, EPromotePostExecuteEdges::ReadWrite, txc);
                    Self->DatabaseReadOnly.SetFinalHeartbeatsEmitted(true);
                    changed = true;
                }
                // Newly persisted heartbeats enter ChangesQueue in Complete.
                // This command cannot acknowledge them before that happens.
                ready = Heartbeats.empty() && !Self->HasDatabaseReadOnlyCdcRecords() && !Self->RemoveChangeRecordsInFly;
            }
            result.SetReady(ready);
        }

        if (changed) {
            txc.DB.NoMoreReadsForTx();
            // A second drain may Execute before this transaction's Complete.
            // Keep it pending until heartbeat records have entered ChangesQueue.
            ++Self->DatabaseReadOnlyLocalWrites;
            StateWritePending = true;
            Self->PersistSys(db, Schema::Sys_DatabaseReadOnly, Self->DatabaseReadOnly.SerializeAsString());
        }
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        if (Heartbeats) {
            Self->EnqueueChangeRecords(std::move(Heartbeats));
        }
        if (StateWritePending) {
            --Self->DatabaseReadOnlyLocalWrites;
        }
        ctx.Send(Request->Sender, Response.Release(), 0, Request->Cookie);
    }
};

void TDataShard::Handle(TEvDataShard::TEvDatabaseReadOnly::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxDatabaseReadOnly(this, ev), ctx);
}

bool TDataShard::IsDatabaseReadOnlyCdcRecord(const TEnqueuedRecord& record) const {
    const auto table = TableInfos.find(record.TableId.LocalPathId);
    if (table != TableInfos.end() && !table->second->CdcStreams.contains(record.PathId)) {
        const auto index = table->second->Indexes.find(record.PathId);
        return index == table->second->Indexes.end()
            || index->second.Type != TUserTable::TTableIndex::EType::EIndexTypeGlobalAsync;
    }
    // Unknown destinations must not be mistaken for an undelivered index.
    return true;
}

void TDataShard::AddDatabaseReadOnlyCdcQueueRecord(const TEnqueuedRecord& record) {
    if (DatabaseReadOnlyCdcQueueStats && IsDatabaseReadOnlyCdcRecord(record)) {
        ++DatabaseReadOnlyCdcQueueStats->first;
        DatabaseReadOnlyCdcQueueStats->second += record.BodySize;
    }
}

void TDataShard::RemoveDatabaseReadOnlyCdcQueueRecord(const TEnqueuedRecord& record) {
    if (DatabaseReadOnlyCdcQueueStats && IsDatabaseReadOnlyCdcRecord(record)) {
        Y_ENSURE(DatabaseReadOnlyCdcQueueStats->first > 0);
        Y_ENSURE(DatabaseReadOnlyCdcQueueStats->second >= record.BodySize);
        --DatabaseReadOnlyCdcQueueStats->first;
        DatabaseReadOnlyCdcQueueStats->second -= record.BodySize;
    }
}

} // namespace NKikimr::NDataShard
