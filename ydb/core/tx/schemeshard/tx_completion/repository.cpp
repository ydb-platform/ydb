#include "repository.h"

#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/tablet_flat/flat_cxx_database.h>
#include <ydb/core/tx/schemeshard/schemeshard_schema.h>

#include <util/generic/yexception.h>

#include <algorithm>

namespace NKikimr::NSchemeShard {

bool TTxCompletionRepository::Load(NIceDb::TNiceDb& db, TTxCompletionOutbox& outbox) {
    outbox.Clear();

    auto rowset = db.Table<Schema::TxCompletionLog>().Range().Select();
    if (!rowset.IsReady()) {
        return false;
    }

    while (!rowset.EndOfSet()) {
        const ui64 seqNo = rowset.GetValue<Schema::TxCompletionLog::SeqNo>();
        if (seqNo == MetadataRowKey) {
            const ui64 lastSeqNo = rowset.GetValueOrDefault<Schema::TxCompletionLog::LastSeqNo>(0);
            const ui64 truncatedUpTo = rowset.GetValueOrDefault<Schema::TxCompletionLog::TruncatedUpToSeqNo>(0);
            outbox.LastSeqNo = std::max(outbox.LastSeqNo, lastSeqNo);
            outbox.TruncatedUpToSeqNo = std::max(outbox.TruncatedUpToSeqNo, truncatedUpTo);
        } else {
            NKikimrScheme::TCompletedTx record;
            Y_ENSURE(record.ParseFromString(rowset.GetValue<Schema::TxCompletionLog::Record>()));
            record.SetSeqNo(seqNo);
            outbox.LastSeqNo = std::max(outbox.LastSeqNo, seqNo);
            outbox.SeqNoToRecord.emplace(seqNo, std::move(record));
        }

        if (!rowset.Next()) {
            return false;
        }
    }

    return true;
}

void TTxCompletionRepository::Sync(NIceDb::TNiceDb& db, TTxCompletionOutbox& outbox) {
    auto& changes = outbox.PendingChanges;
    for (const ui64 seqNo : changes.UpsertedSeqNos) {
        if (const auto found = outbox.SeqNoToRecord.find(seqNo); found != outbox.SeqNoToRecord.end()) {
            db.Table<Schema::TxCompletionLog>().Key(seqNo).Update(
                NIceDb::TUpdate<Schema::TxCompletionLog::Record>(found->second.SerializeAsString()));
        }
    }

    for (const ui64 seqNo : changes.DeletedSeqNos) {
        db.Table<Schema::TxCompletionLog>().Key(seqNo).Delete();
    }

    if (changes.MetadataDirty) {
        db.Table<Schema::TxCompletionLog>().Key(MetadataRowKey).Update(
            NIceDb::TUpdate<Schema::TxCompletionLog::LastSeqNo>(outbox.LastSeqNo),
            NIceDb::TUpdate<Schema::TxCompletionLog::TruncatedUpToSeqNo>(outbox.TruncatedUpToSeqNo));
    }

    changes = {};
}

}
