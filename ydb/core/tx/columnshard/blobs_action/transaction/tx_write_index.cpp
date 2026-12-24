#include "tx_write_index.h"

#include <ydb/core/tx/columnshard/blobs_action/blob_manager_db.h>
#include <ydb/core/tx/columnshard/columnshard_schema.h>
#include <ydb/core/tx/columnshard/engines/changes/abstract/abstract.h>
#include <ydb/core/tx/columnshard/engines/column_engine_logs.h>
#include <ydb/core/tx/columnshard/hooks/abstract/abstract.h>

#include <ydb/library/actors/core/log.h>
#include <ydb/library/actors/struct_log/log_stack.h>

#define YDB_LOG_THIS_FILE_COMPONENT TX_COLUMNSHARD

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
<<<<<<< HEAD
    if (Ev->Get()->GetPutStatus() == NKikimrProto::OK) {
        TBlobGroupSelector dsGroupSelector(Self->Info());
        NOlap::TDbWrapper dbWrap(txc.DB, &dsGroupSelector);
        CommitSnapshot = Self->SnapshotOrdering.GetSnapshotForInternalModification(Self->GetProgressTxController());
        AFL_VERIFY(Self->TablesManager.MutablePrimaryIndex().ApplyChangesOnExecute(
            dbWrap, changes, CommitSnapshot, Self->SnapshotOrdering.GetLastPlannedSnapshot()));
        YDB_LOG_DEBUG("apply",
            {"step", "write"},
            {"tabletTxNo", TabletTxNo},
            {"changes", changes->TypeString()},
            {"tabletId", Self->TabletID()});
        NOlap::TWriteIndexContext context(&txc.DB, dbWrap, Self->MutableIndexAs<NOlap::TColumnEngineForLogs>(), CommitSnapshot);
        changes->WriteIndexOnExecute(Self, context);
        if (Self->SnapshotOrdering.AdvanceInternalCommitSnapshot(CommitSnapshot)) {
            NIceDb::TNiceDb db(txc.DB);
            Schema::SaveMaxInternalCommitSnapshot(db, CommitSnapshot);
        }
=======
    TryApplyChanges(txc);
    Self->EnqueueProgressTx(ctx);
    return true;
}
>>>>>>> 31a78fe7d3e (Implement TRUNCATE TABLE in ColumnShard (#64164))

void TTxWriteIndex::TryApplyChanges(TTransactionContext& txc) {
    const auto& changes = Ev->Get()->IndexChanges;
    const auto putStatus = Ev->Get()->GetPutStatus();
    if (putStatus != NKikimrProto::OK) {
        for (ui32 i = 0; i < changes->GetWritePortionsCount(); ++i) {
            const auto* portion = changes->GetWritePortionInfo(i);
            YDB_LOG_WARN("blob cannot apply",
                {"step", "write"},
                {"tabletTxNo", TabletTxNo},
                {"changes", changes->TypeString()},
                {"portion", portion->DebugString()},
                {"tabletId", Self->TabletID()});
        }
        YDB_LOG_ERROR("cannot write index blobs",
            {"step", "write"},
            {"tabletTxNo", TabletTxNo},
            {"changes", changes->TypeString()},
            {"tabletId", Self->TabletID()});
        AbortChanges(txc, "cannot write index blobs: " + ::ToString(putStatus) + ", error: " + Ev->Get()->ErrorMessage);
        return;
    }

    auto& engine = Self->MutableIndexAs<NOlap::TColumnEngineForLogs>();
    if (changes->ShouldCancel(engine)) {
        AbortChanges(txc, "index changes cancelled before publication");
        return;
    }

    TBlobGroupSelector dsGroupSelector(Self->Info());
    NOlap::TDbWrapper dbWrap(txc.DB, &dsGroupSelector);
    CommitSnapshot = Self->SnapshotOrdering.GetSnapshotForInternalModification(Self->GetProgressTxController());
    YDB_LOG_VERIFY(engine.ApplyChangesOnExecute(dbWrap, changes, CommitSnapshot, Self->SnapshotOrdering.GetLastPlannedSnapshot()));
    YDB_LOG_DEBUG("apply",
        {"step", "write"},
        {"tabletTxNo", TabletTxNo},
        {"changes", changes->TypeString()},
        {"tabletId", Self->TabletID()});
    NOlap::TWriteIndexContext context(&txc.DB, dbWrap, engine, CommitSnapshot);
    changes->WriteIndexOnExecute(Self, context);
    if (Self->SnapshotOrdering.AdvanceInternalCommitSnapshot(CommitSnapshot)) {
        NIceDb::TNiceDb db(txc.DB);
        Schema::SaveMaxInternalCommitSnapshot(db, CommitSnapshot);
    }

    NOlap::TBlobManagerDb blobManagerDb(txc.DB);
    changes->MutableBlobsAction().OnExecuteTxAfterAction(*Self, blobManagerDb, true);

    Self->PublishShardCounters();
}

void TTxWriteIndex::AbortChanges(TTransactionContext& txc, const TString& reason) {
    const auto& changes = Ev->Get()->IndexChanges;
    NOlap::TBlobManagerDb blobsDb(txc.DB);
    changes->MutableBlobsAction().OnExecuteTxAfterAction(*Self, blobsDb, false);
    NOlap::TChangesFinishContext context(reason);
    changes->Abort(*Self, context);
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

    const bool success = !changes->IsAborted();
    if (success) {
        NOlap::TWriteIndexCompleteContext context(
            ctx, blobsWritten, bytesWritten, Ev->Get()->Duration, Self->MutableIndexAs<NOlap::TColumnEngineForLogs>(), CommitSnapshot);
        changes->WriteIndexOnComplete(Self, context);
    }

    Self->EnqueueBackgroundActivities();
    changes->MutableBlobsAction().OnCompleteTxAfterAction(*Self, success);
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
    AFL_VERIFY(Ev && Ev->Get()->IndexChanges);
}

void TTxWriteIndex::Describe(IOutputStream& out) const noexcept {
    out << TypeName(*this);
    if (Ev->Get()->IndexChanges) {
        out << ": " << Ev->Get()->IndexChanges->DebugString();
    }
}

}   // namespace NKikimr::NColumnShard
