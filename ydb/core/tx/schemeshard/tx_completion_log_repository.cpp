#include "tx_completion_log_repository.h"

#include "schemeshard_schema.h"
#include "tx_completion_log_proto.h"

#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/tablet_flat/flat_cxx_database.h>

#include <util/generic/yexception.h>

namespace NKikimr::NSchemeShard {

bool TTxCompletionLogRepository::LoadCompletions(NIceDb::TNiceDb& db, TTxCompletionLog& log) {
    log.Clear();

    auto rowset = db.Table<Schema::TxCompletionLog>().Range().Select();
    if (!rowset.IsReady()) {
        return false;
    }

    while (!rowset.EndOfSet()) {
        const ui64 seqNo = rowset.GetValue<Schema::TxCompletionLog::SeqNo>();
        if (seqNo == MetadataRowKey) {
            const ui64 lastSeqNo = rowset.GetValueOrDefault<Schema::TxCompletionLog::LastSeqNo>(0);
            const ui64 truncatedUpTo = rowset.GetValueOrDefault<Schema::TxCompletionLog::TruncatedUpToSeqNo>(0);
            log.RestoreMetadata(lastSeqNo, truncatedUpTo);
        } else {
            NKikimrScheme::TCompletedTx proto;
            Y_ENSURE(proto.ParseFromString(rowset.GetValue<Schema::TxCompletionLog::Record>()));
            auto [record, error] = TTxCompletionProtoConverter::ParseRecord(proto);
            Y_ENSURE(record, error);
            log.RestoreEntry(std::move(*record));
        }

        if (!rowset.Next()) {
            return false;
        }
    }

    return true;
}

void TTxCompletionLogRepository::SaveAppendDiff(
    NIceDb::TNiceDb& db,
    const TTxCompletionLog::TAppendDiff& diff,
    ui64 lastSeqNo,
    ui64 truncatedUpToSeqNo)
{
    const auto proto = TTxCompletionProtoConverter::SerializeRecord(diff.Inserted);
    db.Table<Schema::TxCompletionLog>().Key(diff.Inserted.SeqNo).Update(
        NIceDb::TUpdate<Schema::TxCompletionLog::Record>(proto.SerializeAsString()));

    for (const ui64 evictedSeqNo : diff.EvictedSeqNos) {
        db.Table<Schema::TxCompletionLog>().Key(evictedSeqNo).Delete();
    }

    db.Table<Schema::TxCompletionLog>().Key(MetadataRowKey).Update(
        NIceDb::TUpdate<Schema::TxCompletionLog::LastSeqNo>(lastSeqNo),
        NIceDb::TUpdate<Schema::TxCompletionLog::TruncatedUpToSeqNo>(truncatedUpToSeqNo));
}

void TTxCompletionLogRepository::SaveAckDiff(
    NIceDb::TNiceDb& db,
    const TTxCompletionLog::TAckDiff& diff,
    ui64 lastSeqNo)
{
    for (const ui64 seqNo : diff.DeletedSeqNos) {
        db.Table<Schema::TxCompletionLog>().Key(seqNo).Delete();
    }

    if (diff.MetadataChanged) {
        db.Table<Schema::TxCompletionLog>().Key(MetadataRowKey).Update(
            NIceDb::TUpdate<Schema::TxCompletionLog::LastSeqNo>(lastSeqNo),
            NIceDb::TUpdate<Schema::TxCompletionLog::TruncatedUpToSeqNo>(diff.TruncatedUpToSeqNo));
    }
}

}
