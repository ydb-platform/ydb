#include "datashard_impl.h"
#include "datashard_pipeline.h"
#include "execution_unit_ctors.h"

#include <ydb/core/base/table_index.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_DATASHARD

namespace NKikimr {
namespace NDataShard {

class TCreateTableUnit : public TExecutionUnit {
public:
    TCreateTableUnit(TDataShard &dataShard,
                     TPipeline &pipeline);
    ~TCreateTableUnit() override;

    bool IsReadyToExecute(TOperation::TPtr op) const override;
    EExecutionStatus Execute(TOperation::TPtr op,
                             TTransactionContext &txc,
                             const TActorContext &ctx) override;
    void Complete(TOperation::TPtr op,
                  const TActorContext &ctx) override;

private:
    TVector<THolder<TEvChangeExchange::TEvAddSender>> AddSenders;
};

TCreateTableUnit::TCreateTableUnit(TDataShard &dataShard,
                                   TPipeline &pipeline)
    : TExecutionUnit(EExecutionUnitKind::CreateTable, false, dataShard, pipeline)
{
}

TCreateTableUnit::~TCreateTableUnit()
{
}

bool TCreateTableUnit::IsReadyToExecute(TOperation::TPtr) const
{
    return true;
}

EExecutionStatus TCreateTableUnit::Execute(TOperation::TPtr op,
                                           TTransactionContext &txc,
                                           const TActorContext &ctx)
{
    TActiveTransaction *tx = dynamic_cast<TActiveTransaction*>(op.Get());
    Y_ENSURE(tx, "cannot cast operation of kind " << op->GetKind());

    const auto &schemeTx = tx->GetSchemeTx();
    if (!schemeTx.HasCreateTable())
        return EExecutionStatus::Executed;

    const auto &createTableTx = schemeTx.GetCreateTable();

    TPathId tableId(DataShard.GetPathOwnerId(), createTableTx.GetId_Deprecated());
    if (createTableTx.HasPathId()) {
        Y_ENSURE(DataShard.GetPathOwnerId() == createTableTx.GetPathId().GetOwnerId());
        tableId.LocalPathId = createTableTx.GetPathId().GetLocalId();
    }

    if (DataShard.HasUserTable(tableId)) {
        // Table already created, assume we restarted after a successful commit
        return EExecutionStatus::Executed;
    }

    const ui64 schemaVersion = createTableTx.HasTableSchemaVersion() ? createTableTx.GetTableSchemaVersion() : 0u;

    YDB_LOG_INFO_CTX(ctx, "TCreateTableUnit::Execute: trying to create table",
        {"tabletId", DataShard.TabletID()},
        {"tableId", tableId},
        {"version", schemaVersion});

    TUserTable::TPtr info = DataShard.CreateUserTable(txc, schemeTx.GetCreateTable());
    if (schemeTx.HasInitialHnswCentroid()) {
        using namespace NTableIndex::NKMeans;
        const TClusterId parent = 0;
        const TClusterId leaf = SetPostingParentFlag(1);
        const TRawTypeValue rawKey[] = {
            TRawTypeValue(&parent, sizeof(parent), NScheme::NTypeIds::Uint64),
            TRawTypeValue(&leaf, sizeof(leaf), NScheme::NTypeIds::Uint64),
        };
        const TCell key[] = {TCell(&rawKey[0]), TCell(&rawKey[1])};
        if (ComparePointAndRange(key, info->GetTableRange(), info->KeyColumnTypes, info->KeyColumnTypes) == 0) {
            const auto column = FindIf(info->Columns.begin(), info->Columns.end(), [](const auto& item) {
                return item.second.Name == CentroidColumn;
            });
            Y_ENSURE(column != info->Columns.end());
            const auto centroid = NScheme::TString::TInstance(schemeTx.GetInitialHnswCentroid());
            const NTable::TUpdateOp value[] = {{column->first, NTable::ECellOp::Set, centroid}};
            txc.DB.Update(info->LocalTid, NTable::ERowOp::Upsert, rawKey, value);
        }
    }
    DataShard.AddUserTable(tableId, info);

    info->ForEachAsyncIndex([&](const auto& indexPathId, const auto&) {
        AddSenders.emplace_back(new TEvChangeExchange::TEvAddSender(
            tableId, indexPathId, TEvChangeExchange::TAsyncIndexSender{}
        ));
    });

    // CopyTable tracks completion via TEvSchemaChanged on both shards.
    if (!schemeTx.HasReceiveSnapshot()) {
        BuildResult(op, NKikimrTxDataShard::TEvProposeTransactionResult::COMPLETE);
        op->Result()->SetStepOrderId(op->GetStepOrder().ToPair());
    }

    txc.DB.NoMoreReadsForTx();
    DataShard.OnTableCreated(txc, ctx);

    return EExecutionStatus::DelayCompleteNoMoreRestarts;
}

void TCreateTableUnit::Complete(TOperation::TPtr, const TActorContext &ctx)
{
    for (auto& ev : AddSenders) {
        ctx.Send(DataShard.GetChangeSender(), ev.Release());
    }

    DataShard.MaybeActivateChangeSender(ctx);
}

THolder<TExecutionUnit> CreateCreateTableUnit(TDataShard &dataShard,
                                              TPipeline &pipeline)
{
    return THolder(new TCreateTableUnit(dataShard, pipeline));
}

} // namespace NDataShard
} // namespace NKikimr


#undef YDB_LOG_THIS_FILE_COMPONENT

