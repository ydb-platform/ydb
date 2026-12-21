#include "tx_write_index.h"

#include <ydb/core/tx/columnshard/blobs_action/blob_manager_db.h>
#include <ydb/core/tx/columnshard/columnshard_schema.h>
#include <ydb/core/tx/columnshard/engines/changes/abstract/abstract.h>
#include <ydb/core/tx/columnshard/engines/column_engine_logs.h>
#include <ydb/core/tx/columnshard/hooks/abstract/abstract.h>

#include <ydb/library/actors/struct_log/log_stack.h>

namespace NKikimr::NColumnShard {

bool TTxWriteIndex::Execute(TTransactionContext& txc, const TActorContext& ctx) {
    auto changes = Ev->Get()->IndexChanges;
    TMemoryProfileGuard mpg("TTxWriteIndex::Execute::" + changes->TypeString());
    YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD_BLOBS,
        {"tabletId", Self->TabletID()},
        {"externalTaskId", changes->GetTaskIdentifier()});
    Y_ABORT_UNLESS(Self->TablesManager.HasPrimaryIndex());
    txc.DB.NoMoreReadsForTx();

    YDB_LOG_DEBUG_COMP(NActors::NStructuredLog::TLogStack::GetComponent(), "",
        {"event", "TTxWriteIndex::Execute"},
        {"changeType", changes->TypeString()},
        {"details", changes->DebugString()});
    if (Ev->Get()->GetPutStatus() == NKikimrProto::OK) {
        TBlobGroupSelector dsGroupSelector(Self->Info());
        NOlap::TDbWrapper dbWrap(txc.DB, &dsGroupSelector);
<<<<<<< HEAD
<<<<<<< HEAD
        AFL_VERIFY(Self->TablesManager.MutablePrimaryIndex().ApplyChangesOnExecute(dbWrap, changes, Self->GetLastTxSnapshot()));
        LOG_S_DEBUG(TxPrefix() << "(" << changes->TypeString() << ") apply" << TxSuffix());
=======
        YDB_LOG_VERIFY(Self->TablesManager.MutablePrimaryIndex().ApplyChangesOnExecute(dbWrap, changes, Self->SnapshotOrdering.GetLastPlannedSnapshot()));
=======
        CommitSnapshot = Self->SnapshotOrdering.GetSnapshotForInternalModification(Self->GetProgressTxController());
        YDB_LOG_VERIFY(Self->TablesManager.MutablePrimaryIndex().ApplyChangesOnExecute(
            dbWrap, changes, CommitSnapshot, Self->SnapshotOrdering.GetLastPlannedSnapshot()));
>>>>>>> 2fd01ff6f5b (CS: Snapshot ordering: internal operation snapshots (#62445))
        YDB_LOG_DEBUG("apply",
            {"step", "write"},
            {"tabletTxNo", TabletTxNo},
            {"changes", changes->TypeString()},
            {"tabletId", Self->TabletID()});
<<<<<<< HEAD
>>>>>>> bf65ab22f99 (CS: Snapshot ordering: refactoring, some fixes for scan snapshot selection (#62051))
        NOlap::TWriteIndexContext context(&txc.DB, dbWrap, Self->MutableIndexAs<NOlap::TColumnEngineForLogs>(), CurrentSnapshot);
=======
        NOlap::TWriteIndexContext context(&txc.DB, dbWrap, Self->MutableIndexAs<NOlap::TColumnEngineForLogs>(), CommitSnapshot);
>>>>>>> 2fd01ff6f5b (CS: Snapshot ordering: internal operation snapshots (#62445))
        changes->WriteIndexOnExecute(Self, context);
        if (Self->SnapshotOrdering.AdvanceInternalCommitSnapshot(CommitSnapshot)) {
            NIceDb::TNiceDb db(txc.DB);
            Schema::SaveMaxInternalCommitSnapshot(db, CommitSnapshot);
        }

        NOlap::TBlobManagerDb blobManagerDb(txc.DB);
        changes->MutableBlobsAction().OnExecuteTxAfterAction(*Self, blobManagerDb, true);

        Self->UpdateIndexCounters();
    } else {
        TBlobGroupSelector dsGroupSelector(Self->Info());
        NOlap::TBlobManagerDb blobsDb(txc.DB);
        changes->MutableBlobsAction().OnExecuteTxAfterAction(*Self, blobsDb, false);
        for (ui32 i = 0; i < changes->GetWritePortionsCount(); ++i) {
            const auto* portion = changes->GetWritePortionInfo(i);
            LOG_S_WARN(
                TxPrefix() << "(" << changes->TypeString() << ":" << portion->DebugString() << ") blob cannot apply changes: " << TxSuffix());
        }
        NOlap::TChangesFinishContext context(
            "cannot write index blobs: " + ::ToString(Ev->Get()->GetPutStatus()) + ", error: " + Ev->Get()->ErrorMessage);
        changes->Abort(*Self, context);
        LOG_S_ERROR(TxPrefix() << " (" << changes->TypeString() << ") cannot write index blobs" << TxSuffix());
    }

    Self->EnqueueProgressTx(ctx);
    return true;
}

void TTxWriteIndex::Complete(const TActorContext& ctx) {
    CompleteReady = true;
    auto changes = Ev->Get()->IndexChanges;
    YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD_BLOBS,
        {"tabletId", Self->TabletID()},
        {"taskId", changes->GetTaskIdentifier()});
    TMemoryProfileGuard mpg("TTxWriteIndex::Complete::" + changes->TypeString());
    YDB_LOG_DEBUG_COMP(NActors::NStructuredLog::TLogStack::GetComponent(), "",
        {"event", "TTxWriteIndex::Complete"},
        {"changeType", changes->TypeString()},
        {"details", changes->DebugString()});

    const ui64 blobsWritten = changes->GetBlobsAction().GetWritingBlobsCount();
    const ui64 bytesWritten = changes->GetBlobsAction().GetWritingTotalSize();

    if (!Ev->Get()->IndexChanges->IsAborted()) {
        NOlap::TWriteIndexCompleteContext context(
            ctx, blobsWritten, bytesWritten, Ev->Get()->Duration, Self->MutableIndexAs<NOlap::TColumnEngineForLogs>(), CommitSnapshot);
        Ev->Get()->IndexChanges->WriteIndexOnComplete(Self, context);
    }

    Self->EnqueueBackgroundActivities();
    changes->MutableBlobsAction().OnCompleteTxAfterAction(*Self, Ev->Get()->GetPutStatus() == NKikimrProto::OK);
    NYDBTest::TControllers::GetColumnShardController()->OnWriteIndexComplete(*changes, *Self);
}

TTxWriteIndex::~TTxWriteIndex() {
    if (Ev) {
        auto changes = Ev->Get()->IndexChanges;
        if (!CompleteReady && changes) {
            changes->AbortEmergency("TTxWriteIndex destructor withno CompleteReady flag");
        }
    }
}

TTxWriteIndex::TTxWriteIndex(TColumnShard* self, TEvPrivate::TEvWriteIndex::TPtr& ev)
    : TBase(self)
    , Ev(ev)
    , TabletTxNo(++Self->TabletTxCounter)
{
<<<<<<< HEAD
    AFL_VERIFY(Ev && Ev->Get()->IndexChanges);

    auto changes = Ev->Get()->IndexChanges;
    if (Ev->Get()->GetPutStatus() == NKikimrProto::OK) {
        AFL_VERIFY(Self->TablesManager.MutablePrimaryIndex().ApplyChangesOnTxCreate(changes, CurrentSnapshot));
    }
=======
    YDB_LOG_VERIFY(Ev && Ev->Get()->IndexChanges);
>>>>>>> 2fd01ff6f5b (CS: Snapshot ordering: internal operation snapshots (#62445))
}

void TTxWriteIndex::Describe(IOutputStream& out) const noexcept {
    out << TypeName(*this);
    if (Ev->Get()->IndexChanges) {
        out << ": " << Ev->Get()->IndexChanges->DebugString();
    }
}

}   // namespace NKikimr::NColumnShard
