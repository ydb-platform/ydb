#include "datashard_impl.h"
#include "cdc_schema_change.h"
#include "datashard_locks_db.h"
#include "datashard_pipeline.h"
#include "datashard_repl_offsets.h"
#include "datashard_user_db.h"
#include "execution_unit_ctors.h"

#include <ydb/core/engine/minikql/minikql_engine_host_counters.h>

#include <utility>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_DATASHARD

namespace NKikimr {
namespace NDataShard {

namespace {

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

class TOpenTxObserver : public NTable::ITransactionObserver {
public:
    explicit TOpenTxObserver(const absl::flat_hash_set<ui64>& txIds)
        : TxIds(txIds)
    {
    }

    void Reset() {
        SawOpenTx = false;
    }

    bool HasSeenOpenTx() const {
        return SawOpenTx;
    }

    void OnSkipUncommitted(ui64 txId) override {
        if (TxIds.contains(txId)) {
            SawOpenTx = true;
        }
    }

    void OnSkipCommitted(const TRowVersion&) override {
    }

    void OnSkipCommitted(const TRowVersion&, ui64) override {
    }

    void OnApplyCommitted(const TRowVersion&) override {
    }

    void OnApplyCommitted(const TRowVersion&, ui64) override {
    }

private:
    const absl::flat_hash_set<ui64>& TxIds;
    bool SawOpenTx = false;
};

TVector<NTable::TTag> CollectAsyncIndexTags(const TUserTable& table) {
    THashSet<NTable::TTag> seenTags;
    TVector<NTable::TTag> tags;
    table.ForEachAsyncIndex([&](const auto&, const TUserTable::TTableIndex& index) {
        for (const NTable::TTag tag : index.KeyColumnIds) {
            if (seenTags.insert(tag).second) {
                tags.push_back(tag);
            }
        }
        for (const NTable::TTag tag : index.DataColumnIds) {
            if (seenTags.insert(tag).second) {
                tags.push_back(tag);
            }
        }
    });
    return tags;
}

bool AreCellsEqual(const TCell& left, const TCell& right) {
    if (left.IsNull() != right.IsNull()) {
        return false;
    }
    return left.IsNull() || left.AsBuf() == right.AsBuf();
}

TVector<TRawTypeValue> MakeRawKey(
    TArrayRef<const TCell> cells,
    const TVector<NScheme::TTypeInfo>& keyTypes)
{
    Y_ENSURE(cells.size() == keyTypes.size());
    TVector<TRawTypeValue> rawKey(Reserve(cells.size()));
    for (size_t pos = 0; pos < cells.size(); ++pos) {
        rawKey.emplace_back(cells[pos].AsRef(), keyTypes[pos].GetTypeId());
    }
    return rawKey;
}

absl::flat_hash_set<ui64> CollectUntrackedOpenTxs(
    TDataShard& dataShard,
    const NTable::TDatabase& db,
    ui32 localTid)
{
    absl::flat_hash_set<ui64> openTxs;
    for (ui64 txId : db.GetOpenTxs(localTid)) {
        if (dataShard.SysLocksTable().GetLocks().contains(txId)) {
            continue;
        }
        if (dataShard.GetVolatileTxManager().FindByCommitTxId(txId)) {
            continue;
        }
        openTxs.insert(txId);
    }
    return openTxs;
}

void RemoveUntrackedOpenTxsBatch(
    TDataShard& dataShard,
    NTable::TDatabase& db,
    ui32 localTid,
    const absl::flat_hash_set<ui64>& openTxs)
{
    constexpr size_t maxRemovedTxs = 1000;
    size_t removed = 0;
    for (ui64 txId : openTxs) {
        if (removed >= maxRemovedTxs) {
            break;
        }
        db.RemoveTx(localTid, txId);
        dataShard.AbortHnswIndexChanges(localTid, txId, db);
        dataShard.GetConflictsCache().GetTableCache(localTid).RemoveUncommittedWrites(txId, db);
        ++removed;
    }
}

enum class EAsyncIndexRevertStatus {
    NotReady,
    More,
    Done,
};

EAsyncIndexRevertStatus RevertUncommittedAsyncIndexBatch(
    TDataShard& dataShard,
    NTabletFlatExecutor::TTransactionContext& txc,
    const TOperation::TPtr& op,
    const TPathId& tableId,
    const TUserTable& table,
    const absl::flat_hash_set<ui64>& openTxs,
    TOwnedCellVec& lastKey,
    const TActorContext& ctx)
{
    constexpr size_t maxScannedKeys = 10000;
    constexpr size_t maxRevertedKeys = 500;
    constexpr ui64 maxChangeBytes = 4 * 1024 * 1024;

    const TVector<NTable::TTag> indexTags = CollectAsyncIndexTags(table);
    TVector<TRawTypeValue> minKey;
    NTable::TKeyRange range;
    if (!lastKey.empty()) {
        minKey = MakeRawKey(lastKey, table.KeyColumnTypes);
        range.MinKey = minKey;
        range.MinInclusive = false;
    }

    auto observer = MakeIntrusive<TOpenTxObserver>(openTxs);
    auto iter = txc.DB.IterateOpenTxs(
        table.LocalTid, range, indexTags, openTxs, NTable::ITransactionObserverPtr(observer.Get()));

    const TTableId fullTableId(tableId, table.GetTableSchemaVersion());
    const TRowVersion writeVersion(op->GetStep(), op->GetTxId());
    NMiniKQL::TEngineHostCounters counters;
    TDataShardUserDb userDb(dataShard, txc.DB, 0, TRowVersion::Max(), counters, ctx.Now());
    for (ui64 txId : openTxs) {
        userDb.AddCommitTxId(fullTableId, txId);
    }

    TDataShardChangeGroupProvider groupProvider(dataShard, txc.DB, 0);
    THolder<IDataShardChangeCollector> collector(CreateAsyncIndexChangeCollector(
        dataShard, userDb, groupProvider, txc.DB, table, EAsyncIndexKeySizePolicy::SkipOversizedKeys));
    Y_ENSURE(collector);

    const NTable::ITransactionMapPtr volatileTxMap = dataShard.GetVolatileTxManager().GetTxMap();
    size_t scannedKeys = 0;
    size_t revertedKeys = 0;
    size_t collectedCount = 0;
    ui64 collectedBytes = 0;
    TOwnedCellVec batchLastKey;
    bool more = false;

    for (;;) {
        observer->Reset();
        auto ready = iter->Next(NTable::ENext::Uncommitted);
        if (ready == NTable::EReady::Page) {
            return EAsyncIndexRevertStatus::NotReady;
        }
        if (ready == NTable::EReady::Gone) {
            break;
        }

        batchLastKey = TOwnedCellVec::Make(iter->GetKey().Cells());
        ++scannedKeys;

        bool hasOpenTx = false;
        while (ready == NTable::EReady::Data && iter->IsUncommitted()) {
            if (openTxs.contains(iter->GetUncommittedTxId())) {
                hasOpenTx = true;
                break;
            }
            ready = iter->SkipUncommitted();
        }
        if (ready == NTable::EReady::Page) {
            return EAsyncIndexRevertStatus::NotReady;
        }
        if (!hasOpenTx && observer->HasSeenOpenTx()) {
            hasOpenTx = true;
        }

        if (hasOpenTx) {
            const TVector<TRawTypeValue> rawKey = MakeRawKey(batchLastKey, table.KeyColumnTypes);
            NTable::TRowState committedRow;
            const auto committedReady = txc.DB.Select(
                table.LocalTid, rawKey, indexTags, committedRow, 0, TRowVersion::Max(), volatileTxMap);
            if (committedReady == NTable::EReady::Page) {
                return EAsyncIndexRevertStatus::NotReady;
            }
            TOwnedCellVec committedCells;
            if (committedReady == NTable::EReady::Data) {
                committedCells = TOwnedCellVec::Make(*committedRow);
            }

            NTable::TRowState uncommittedRow;
            const auto uncommittedReady = userDb.SelectRow(fullTableId, rawKey, indexTags, uncommittedRow);
            if (uncommittedReady == NTable::EReady::Page) {
                return EAsyncIndexRevertStatus::NotReady;
            }

            bool same = committedReady == uncommittedReady;
            if (same && committedReady == NTable::EReady::Data) {
                for (size_t pos = 0; pos < indexTags.size(); ++pos) {
                    if (!AreCellsEqual(committedCells[pos], uncommittedRow.Get(pos))) {
                        same = false;
                        break;
                    }
                }
            }

            if (!same) {
                bool ok = true;
                if (committedReady == NTable::EReady::Gone) {
                    ok = collector->OnUpdate(
                        fullTableId, table.LocalTid, NTable::ERowOp::Erase, rawKey, {}, writeVersion, nullptr);
                } else if (uncommittedReady == NTable::EReady::Gone) {
                    TVector<NTable::TUpdateOp> updates(Reserve(indexTags.size()));
                    for (size_t pos = 0; pos < indexTags.size(); ++pos) {
                        const NTable::TTag tag = indexTags[pos];
                        const auto& column = table.Columns.at(tag);
                        updates.emplace_back(tag, NTable::ECellOp::Set,
                            TRawTypeValue(committedCells[pos].AsRef(), column.Type.GetTypeId()));
                    }
                    ok = collector->OnUpdate(
                        fullTableId, table.LocalTid, NTable::ERowOp::Reset, rawKey, updates, writeVersion, nullptr);
                } else {
                    TVector<NTable::TUpdateOp> updates;
                    for (size_t pos = 0; pos < indexTags.size(); ++pos) {
                        if (AreCellsEqual(committedCells[pos], uncommittedRow.Get(pos))) {
                            continue;
                        }
                        const NTable::TTag tag = indexTags[pos];
                        const auto& column = table.Columns.at(tag);
                        updates.emplace_back(tag, NTable::ECellOp::Set,
                            TRawTypeValue(committedCells[pos].AsRef(), column.Type.GetTypeId()));
                    }
                    ok = collector->OnUpdate(
                        fullTableId, table.LocalTid, NTable::ERowOp::Upsert, rawKey, updates, writeVersion, nullptr);
                }
                if (!ok) {
                    return EAsyncIndexRevertStatus::NotReady;
                }

                ++revertedKeys;
                const auto& collected = std::as_const(*collector).GetCollected();
                for (; collectedCount < collected.size(); ++collectedCount) {
                    collectedBytes += collected[collectedCount].BodySize;
                }
            }
        }

        if (scannedKeys >= maxScannedKeys || revertedKeys >= maxRevertedKeys || collectedBytes >= maxChangeBytes) {
            more = true;
            break;
        }
    }

    auto collected = std::move(collector->GetCollected());
    if (!collected.empty()) {
        txc.DB.OnPersistent([self = &dataShard, records = std::move(collected)]() mutable {
            self->EnqueueChangeRecords(std::move(records));
        });
    }

    if (more) {
        lastKey = std::move(batchLastKey);
        return EAsyncIndexRevertStatus::More;
    }

    lastKey = {};
    RemoveUntrackedOpenTxsBatch(dataShard, txc.DB, table.LocalTid, openTxs);
    return EAsyncIndexRevertStatus::Done;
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
        bool OffsetsDone = false;
        bool AsyncIndexRevertDone = false;
        TReplicationSourceOffsetsDb::TCleanupCursor Cursor;
        TOwnedCellVec LastAsyncIndexKey;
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
            return EExecutionStatus::Reschedule;
        }

        // Clean offsets left by older versions before enabling replication.
        if (Cleanup.TxId != op->GetTxId()) {
            Cleanup = {.TxId = op->GetTxId()};
        }

        const bool needAsyncIndexRevert =
            alterTableTx.GetReplicationConfig().GetMode() == TReplicationConfig::REPLICATION_MODE_NONE
            && oldInfo->HasAsyncIndexes();

        DataShard.ReplicatedTables.erase(tableId);
        if (!Cleanup.OffsetsDone) {
            TReplicationSourceOffsetsDb rdb(txc);
            switch (rdb.RemoveTableBatch(tableId, Cleanup.Cursor)) {
            case TReplicationSourceOffsetsDb::ECleanupStatus::NotReady:
                return EExecutionStatus::Restart;
            case TReplicationSourceOffsetsDb::ECleanupStatus::More:
                return EExecutionStatus::Reschedule;
            case TReplicationSourceOffsetsDb::ECleanupStatus::Done:
                Cleanup.OffsetsDone = true;
                if (needAsyncIndexRevert && !CollectUntrackedOpenTxs(DataShard, txc.DB, oldInfo->LocalTid).empty()) {
                    return EExecutionStatus::Reschedule;
                }
                break;
            }
        }

        if (needAsyncIndexRevert) {
            const auto openTxs = CollectUntrackedOpenTxs(DataShard, txc.DB, oldInfo->LocalTid);
            if (!openTxs.empty()) {
                if (Cleanup.AsyncIndexRevertDone) {
                    RemoveUntrackedOpenTxsBatch(DataShard, txc.DB, oldInfo->LocalTid, openTxs);
                    return EExecutionStatus::Reschedule;
                }
                switch (RevertUncommittedAsyncIndexBatch(
                    DataShard, txc, op, tableId, *oldInfo, openTxs, Cleanup.LastAsyncIndexKey, ctx))
                {
                case EAsyncIndexRevertStatus::NotReady:
                    return EExecutionStatus::Restart;
                case EAsyncIndexRevertStatus::More:
                    return EExecutionStatus::Reschedule;
                case EAsyncIndexRevertStatus::Done:
                    Cleanup.AsyncIndexRevertDone = true;
                    return EExecutionStatus::Reschedule;
                }
            }
        }

        Cleanup = {};
    }
    auto newInfo = DataShard.AlterUserTable(ctx, txc, alterTableTx);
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
