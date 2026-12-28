#include "datashard_impl.h"
#include "cdc_schema_change.h"
#include "datashard_locks_db.h"
#include "datashard_pipeline.h"
#include "datashard_repl_offsets.h"
#include "execution_unit_ctors.h"

#include <utility>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_DATASHARD

namespace NKikimr {
namespace NDataShard {

namespace {

constexpr size_t MaxRemovedOpenTxs = 1000;

using TFamilyKey = std::pair<TString, ui32>;

TFamilyKey FamilyKey(const TUserTable& table, ui32 id) {
    if (const auto it = table.Families.find(id); it != table.Families.end()) {
        const auto name = it->second.GetName();
        // GetName() returns "default" for every unnamed family.
        return name == "default" && id != 0 ? TFamilyKey{"", id} : TFamilyKey{name, 0};
    }

    Y_ENSURE(id == 0, "Unknown column family: " << id);
    return {"default", 0};
}

struct TFamilySettings {
    NTable::NPage::ECodec Codec = NTable::NPage::ECodec::Plain;
    ui32 CodecLevel = 1;
    NTable::NPage::ECacheMode CacheMode = NTable::NPage::ECacheMode::Regular;
    TString DataPoolKind;

    bool operator==(const TFamilySettings&) const = default;
};

TMap<TFamilyKey, TFamilySettings> FamilySettings(const TUserTable& table) {
    TMap<TFamilyKey, TFamilySettings> result;
    result.emplace(TFamilyKey{"default", 0}, TFamilySettings{});

    for (const auto& [id, family] : table.Families) {
        const auto key = FamilyKey(table, id);
        const auto& data = family.StorageConfig.GetData();
        const TFamilySettings settings{
            .Codec = family.Codec,
            .CodecLevel = family.Codec == NTable::NPage::ECodec::ZSTD ? family.GetCodecLevel() : 1,
            .CacheMode = family.CacheMode,
            .DataPoolKind = data.GetAllowOtherKinds() ? TString{} : data.GetPreferredPoolKind(),
        };

        if (key == TFamilyKey{"default", 0}) {
            result[key] = settings;
        } else {
            Y_ENSURE(result.emplace(key, settings).second, "Duplicate column family: " << key.first);
        }
    }

    return result;
}

bool FamilySchemaChanged(const TUserTable& oldTable, const TUserTable& newTable) {
    if (FamilySettings(oldTable) != FamilySettings(newTable)) {
        return true;
    }

    for (const auto& [id, column] : newTable.Columns) {
        auto it = oldTable.Columns.find(id);
        if (column.IsBuildInProgress || it == oldTable.Columns.end() || it->second.IsBuildInProgress) {
            continue;
        }

        if (FamilyKey(oldTable, it->second.Family) != FamilyKey(newTable, column.Family)) {
            return true;
        }
    }

    return false;
}

bool HasNewVisibleColumns(const TUserTable& oldTable, const TUserTable& newTable) {
    for (const auto& [tag, column] : newTable.Columns) {
        const auto it = oldTable.Columns.find(tag);
        if (!column.IsBuildInProgress && (it == oldTable.Columns.end() || it->second.IsBuildInProgress)) {
            return true;
        }
    }

    return false;
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

class TAlterMoveShadowUnit : public TExecutionUnit {
public:
    TAlterMoveShadowUnit(TDataShard& dataShard, TPipeline& pipeline)
        : TExecutionUnit(EExecutionUnitKind::AlterMoveShadow, false, dataShard, pipeline)
    { }

    bool IsReadyToExecute(TOperation::TPtr op) const override {
        if (!op->IsWaitingForSnapshot())
            return true;

        return !op->InputSnapshots().empty();
    }

    EExecutionStatus Execute(TOperation::TPtr op, TTransactionContext& txc, const TActorContext& ctx) override {
        Y_UNUSED(ctx);

        TActiveTransaction* tx = dynamic_cast<TActiveTransaction*>(op.Get());
        Y_ENSURE(tx, "cannot cast operation of kind " << op->GetKind());

        // AlterMoveShadow is only applicable when AlterTable or PrepareIndexValidation is in the transaction
        auto& schemeTx = tx->GetSchemeTx();
        bool shadowDisabled = false;
        ui64 tableId = 0;
        if (schemeTx.HasAlterTable()) {
            // Only applicable when ALTER TABLE has disabled ShadowData
            const auto& alter = schemeTx.GetAlterTable();
            shadowDisabled = (
                alter.HasPartitionConfig() &&
                alter.GetPartitionConfig().HasShadowData() &&
                !alter.GetPartitionConfig().GetShadowData());
            tableId = alter.GetId_Deprecated();
            if (alter.HasPathId()) {
                auto& pathId = alter.GetPathId();
                Y_ENSURE(DataShard.GetPathOwnerId() == pathId.GetOwnerId());
                tableId = pathId.GetLocalId();
            }
        } else if (schemeTx.HasPrepareIndexValidation()) {
            const auto& snap = schemeTx.GetPrepareIndexValidation();
            shadowDisabled = true;
            tableId = snap.GetIndexId().GetLocalId();
            Y_ENSURE(DataShard.GetPathOwnerId() == snap.GetIndexId().GetOwnerId());
        } else {
            return EExecutionStatus::Executed;
        }

        // Only applicable when tx has disabled ShadowData
        if (!shadowDisabled)
            return EExecutionStatus::Executed;

        // Only applicable when table has ShadowData enabled
        Y_ENSURE(DataShard.GetUserTables().contains(tableId));
        const TUserTable& table = *DataShard.GetUserTables().at(tableId);
        const ui32 localTid = table.LocalTid;
        const ui32 shadowTid = table.ShadowTid;
        if (!shadowTid)
            return EExecutionStatus::Executed;

        // We must create shadow table snapshot
        if (!op->IsWaitingForSnapshot()) {
            TIntrusivePtr<TTableSnapshotContext> snapContext
                = new TTxTableSnapshotContext(op->GetStep(), op->GetTxId(), { shadowTid });
            txc.Env.MakeSnapshot(snapContext);

            op->SetWaitingForSnapshotFlag();
            return EExecutionStatus::Continue;
        }

        Y_ENSURE(op->InputSnapshots().size() == 1, "Expected a single shadow snapshot");
        {
            auto& snapshot = op->InputSnapshots()[0];
            txc.Env.MoveSnapshot(*snapshot, /* src */ shadowTid, /* dst */ localTid);
            txc.Env.DropSnapshot(snapshot);
        }

        // Snapshot move cannot be mixed with other operations on shadowTid
        // We have to wait for completion before dropping shadow table
        op->InputSnapshots().clear();
        op->ResetWaitingForSnapshotFlag();
        return EExecutionStatus::WaitComplete;
    }

    void Complete(TOperation::TPtr op, const TActorContext& ctx) override {
        Y_UNUSED(op);
        Y_UNUSED(ctx);
    }
};

THolder<TExecutionUnit> CreateAlterMoveShadowUnit(TDataShard& dataShard, TPipeline& pipeline)
{
    return THolder(new TAlterMoveShadowUnit(dataShard, pipeline));
}

////////////////////////////////////////////////////////////////////////////////

class TAlterTableUnit : public TExecutionUnit {
public:
    TAlterTableUnit(TDataShard &dataShard,
                    TPipeline &pipeline);
    ~TAlterTableUnit() override;

    bool IsReadyToExecute(TOperation::TPtr op) const override;
    EExecutionStatus Execute(TOperation::TPtr op,
                             TTransactionContext &txc,
                             const TActorContext &ctx) override;
    void Complete(TOperation::TPtr op,
                  const TActorContext &ctx) override;

private:
    struct TCleanupContext {
        ui64 TxId = 0;
        TReplicationSourceOffsetsDb::TCleanupCursor Cursor;
        bool RemoveOpenTxs = false;
    };

    TCleanupContext Cleanup;
};

TAlterTableUnit::TAlterTableUnit(TDataShard &dataShard,
                                 TPipeline &pipeline)
    : TExecutionUnit(EExecutionUnitKind::AlterTable, true, dataShard, pipeline)
{
}

TAlterTableUnit::~TAlterTableUnit()
{
}

bool TAlterTableUnit::IsReadyToExecute(TOperation::TPtr) const
{
    return true;
}

EExecutionStatus TAlterTableUnit::Execute(TOperation::TPtr op,
                                          TTransactionContext &txc,
                                          const TActorContext &ctx)
{
    TActiveTransaction *tx = dynamic_cast<TActiveTransaction*>(op.Get());
    Y_ENSURE(tx, "cannot cast operation of kind " << op->GetKind());

    auto &schemeTx = tx->GetSchemeTx();
    if (!schemeTx.HasAlterTable())
        return EExecutionStatus::Executed;

    const auto& alterTableTx = schemeTx.GetAlterTable();

    const auto version = alterTableTx.GetTableSchemaVersion();
    Y_ENSURE(version);

    YDB_LOG_INFO_CTX(ctx, "TAlterTableUnit::Execute: trying to alter table",
        {"tabletId", DataShard.TabletID()},
        {"version", version});

    TPathId tableId(DataShard.GetPathOwnerId(), alterTableTx.GetId_Deprecated());
    if (alterTableTx.HasPathId()) {
        auto& pathId = alterTableTx.GetPathId();
        Y_ENSURE(DataShard.GetPathOwnerId() == pathId.GetOwnerId());
        tableId.LocalPathId = pathId.GetLocalId();
    }

    auto oldInfo = DataShard.FindUserTable(tableId);
    using TReplicationConfig = NKikimrSchemeOp::TTableReplicationConfig;
    if (alterTableTx.HasReplicationConfig()
        && (alterTableTx.GetReplicationConfig().GetMode() == TReplicationConfig::REPLICATION_MODE_NONE
            || !oldInfo->IsReplicated())
        && !oldInfo->IsIncrementalRestore()) {
        if (oldInfo->IsReplicated()) {
            // Persist NONE before deleting offsets, so delayed replication writes
            // cannot recreate them. CDC activation must commit at this same boundary.
            TUserTable::TPtr stopped = new TUserTable(*oldInfo);
            stopped->ReplicationConfig.Mode = TReplicationConfig::REPLICATION_MODE_NONE;
            if (alterTableTx.ActivateCdcStreamsSize()) {
                stopped->SetTableSchemaVersion(version);
                // SchemeShard checks that each stream is Disabled before proposing the ALTER.
                // The table ALTER excludes concurrent stream changes until all shards finish.
                for (const auto& id : alterTableTx.GetActivateCdcStreams()) {
                    const auto streamId = TPathId::FromProto(id);
                    const auto* stream = stopped->CdcStreams.FindPtr(streamId);
                    Y_ENSURE(stream);
                    Y_ENSURE(stream->State == NKikimrSchemeOp::ECdcStreamStateDisabled);
                    stopped->SwitchCdcStreamState(streamId, NKikimrSchemeOp::ECdcStreamStateReady);
                }
            }
            NKikimrSchemeOp::TTableDescription schema;
            stopped->GetSchema(schema);
            stopped->ReplicationConfig.Serialize(*schema.MutableReplicationConfig());
            stopped->SetSchema(schema);
            NIceDb::TNiceDb db(txc.DB);
            DataShard.PersistUserTable(db, tableId.LocalPathId, *stopped);
            TDataShardLocksDb locksDb(DataShard, txc);
            DataShard.ReplaceUserTable(tableId, stopped, locksDb);
            DataShard.ReplicatedTables.erase(tableId);
            if (alterTableTx.ActivateCdcStreamsSize()) {
                DataShard.AddSchemaSnapshot(tableId, version, op->GetStep(), op->GetTxId(), txc, ctx);
            }
            Cleanup = {.TxId = op->GetTxId(), .RemoveOpenTxs = true};
            return EExecutionStatus::Reschedule;
        }

        if (Cleanup.TxId == op->GetTxId() && Cleanup.RemoveOpenTxs) {
            TVector<ui64> txIds;
            for (ui64 txId : txc.DB.GetOpenTxs(oldInfo->LocalTid)) {
                if (txIds.size() == MaxRemovedOpenTxs) {
                    break;
                }
                if (!DataShard.SysLocksTable().GetLocks().contains(txId)
                    && !DataShard.GetMultiTxIdManager().FindMultiTxId(txId)
                    && !DataShard.GetVolatileTxManager().FindByCommitTxId(txId))
                {
                    txIds.push_back(txId);
                }
            }

            for (ui64 txId : txIds) {
                txc.DB.RemoveTx(oldInfo->LocalTid, txId);
                DataShard.AbortHnswIndexChanges(oldInfo->LocalTid, txId, txc.DB);
                DataShard.GetConflictsCache().GetTableCache(oldInfo->LocalTid).RemoveUncommittedWrites(txId, txc.DB);
                DataShard.ScheduleRemoveLockChanges(txId);
            }
            if (!txIds.empty()) {
                YDB_LOG_NOTICE_CTX(ctx, "TAlterTableUnit::Execute: removed uncommitted replication writes",
                    {"tabletId", DataShard.TabletID()},
                    {"tableId", tableId},
                    {"removedCount", txIds.size()});
                return EExecutionStatus::Reschedule;
            }
            Cleanup.RemoveOpenTxs = false;
        }

        // Clean offsets left by older versions before enabling replication.
        if (Cleanup.TxId != op->GetTxId()) {
            Cleanup = {.TxId = op->GetTxId()};
        }

        DataShard.ReplicatedTables.erase(tableId);
        TReplicationSourceOffsetsDb rdb(txc);
        switch (rdb.RemoveTableBatch(tableId, Cleanup.Cursor)) {
        case TReplicationSourceOffsetsDb::ECleanupStatus::NotReady:
            return EExecutionStatus::Restart;
        case TReplicationSourceOffsetsDb::ECleanupStatus::More:
            return EExecutionStatus::Reschedule;
        case TReplicationSourceOffsetsDb::ECleanupStatus::Done:
            Cleanup = {};
            break;
        }
    }
    auto newInfo = DataShard.AlterUserTable(ctx, txc, alterTableTx);
    THashSet<ui64> cleanedBuilds;
    for (const auto& dropped : alterTableTx.GetDropColumns()) {
        const auto& column = oldInfo->Columns.at(dropped.GetId());
        if (column.IsStoredGenerated && column.IsBuildInProgress && column.BuildIndexId
            && cleanedBuilds.insert(column.BuildIndexId).second)
        {
            DataShard.CleanupBuildIndexScan(oldInfo->LocalTid, column.BuildIndexId, txc);
        }
    }

    TDataShardLocksDb locksDb(DataShard, txc);
    DataShard.ReplaceUserTable(tableId, newInfo, locksDb);

    if (newInfo->NeedSchemaSnapshots()
        && !DataShard.GetSchemaSnapshotManager().FindSnapshot(TSchemaSnapshotKey(tableId, version)))
    {
        DataShard.AddSchemaSnapshot(tableId, version, op->GetStep(), op->GetTxId(), txc, ctx);
    }

    const bool schemaChanged = FamilySchemaChanged(*oldInfo, *newInfo)
        || HasNewVisibleColumns(*oldInfo, *newInfo)
        || HasNewVisibleColumns(*newInfo, *oldInfo);
    if (schemaChanged) {
        PersistCdcSchemaChange(DataShard, txc, op, tableId, *newInfo);
    }

    BuildResult(op, NKikimrTxDataShard::TEvProposeTransactionResult::COMPLETE);
    op->Result()->SetStepOrderId(op->GetStepOrder().ToPair());

    return EExecutionStatus::DelayCompleteNoMoreRestarts;
}

void TAlterTableUnit::Complete(TOperation::TPtr op,
                               const TActorContext &)
{
    DataShard.EnqueueChangeRecords(std::move(op->ChangeRecords()));
}

THolder<TExecutionUnit> CreateAlterTableUnit(TDataShard &dataShard,
                                             TPipeline &pipeline)
{
    return THolder(new TAlterTableUnit(dataShard, pipeline));
}

} // namespace NDataShard
} // namespace NKikimr


#undef YDB_LOG_THIS_FILE_COMPONENT
