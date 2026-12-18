#include "repository.h"

#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/tablet_flat/flat_cxx_database.h>
#include <ydb/core/tx/schemeshard/schemeshard_schema.h>

#include <util/generic/yexception.h>

#include <algorithm>

namespace NKikimr::NSchemeShard {

bool TTxCompletionRepository::Load(NIceDb::TNiceDb& db, TTxCompletionOutbox& outbox) {
    outbox.Clear();

    auto row = db.Table<Schema::TxCompletionLog>().Key(MetadataRowKey).Select();
    if (!row.IsReady()) {
        return false;
    }
    if (row.IsValid()) {
        outbox.LastSeqNo = row.GetValueOrDefault<Schema::TxCompletionLog::LastSeqNo>(0);
        outbox.TruncatedUpToSeqNo = std::min(
            row.GetValueOrDefault<Schema::TxCompletionLog::TruncatedUpToSeqNo>(0),
            outbox.LastSeqNo);
    }
    return true;
}

bool TTxCompletionRepository::ReadNextBatch(
    NIceDb::TNiceDb& db,
    const TTxCompletionOutbox& outbox,
    ui64 fromSeqNo,
    ui64 maxBatchSize,
    NKikimrScheme::TEvTxCompletionsBatch& batch)
{
    batch = outbox.BuildBatchHeader(fromSeqNo);
    if (batch.GetTruncated()) {
        return true;
    }

    const ui64 effectiveFromSeqNo = std::max<ui64>(1, fromSeqNo);
    if (effectiveFromSeqNo > outbox.LastSeqNo) {
        return true;
    }

    const ui64 itemLimit = std::max<ui64>(1, maxBatchSize);
    const ui64 maxOffset = std::min(outbox.LastSeqNo - effectiveFromSeqNo, itemLimit - 1);
    const ui64 endSeqNo = effectiveFromSeqNo + maxOffset;

    auto range = db.Table<Schema::TxCompletionLog>()
        .GreaterOrEqual(effectiveFromSeqNo)
        .LessOrEqual(endSeqNo);
    if (!range.Precharge()) {
        return false;
    }

    auto rowset = range.Select();
    if (!rowset.IsReady()) {
        return false;
    }

    while (!rowset.EndOfSet()) {
        const ui64 seqNo = rowset.GetValue<Schema::TxCompletionLog::SeqNo>();
        auto& item = *batch.AddItems();
        Y_ENSURE(item.ParseFromString(rowset.GetValue<Schema::TxCompletionLog::Record>()));
        item.SetSeqNo(seqNo);

        if (!rowset.Next()) {
            return false;
        }
    }

    return true;
}

void TTxCompletionRepository::Sync(NIceDb::TNiceDb& db, TTxCompletionOutbox& outbox) {
    auto& changes = outbox.PendingChanges;
    for (const auto& record : changes.Upserts) {
        if (record.GetSeqNo() > outbox.TruncatedUpToSeqNo) {
            db.Table<Schema::TxCompletionLog>().Key(record.GetSeqNo()).Update(
                NIceDb::TUpdate<Schema::TxCompletionLog::Record>(record.SerializeAsString()));
        }
    }

    if (changes.DeleteFromSeqNo > 0) {
        for (ui64 seqNo = changes.DeleteFromSeqNo; seqNo <= changes.DeleteToSeqNo; ++seqNo) {
            db.Table<Schema::TxCompletionLog>().Key(seqNo).Delete();
        }
    }

    if (changes.MetadataDirty) {
        db.Table<Schema::TxCompletionLog>().Key(MetadataRowKey).Update(
            NIceDb::TUpdate<Schema::TxCompletionLog::LastSeqNo>(outbox.LastSeqNo),
            NIceDb::TUpdate<Schema::TxCompletionLog::TruncatedUpToSeqNo>(outbox.TruncatedUpToSeqNo));
    }

    changes = {};
}

}
