#include "repository.h"

#include <ydb/core/tablet_flat/flat_cxx_database.h>
#include <ydb/core/tx/schemeshard/schemeshard_schema.h>

#include <util/generic/yexception.h>

#include <algorithm>

namespace NKikimr::NSchemeShard {

TLoadEventLogResult TTxEventLogRepository::LoadEventLogHeader(NIceDb::TNiceDb& db) const {
    auto row = db.Table<Schema::TxEventLog>().Key(HeaderRowKey).Select();
    if (!row.IsReady()) {
        return {false, TTxEventLog()};
    }
    if (!row.IsValid()) {
        return {true, TTxEventLog()};
    }
    return {
        true,
        TTxEventLog(
            row.GetValueOrDefault<Schema::TxEventLog::StartSeqNo>(1),
            row.GetValueOrDefault<Schema::TxEventLog::EndSeqNo>(1),
            row.GetValueOrDefault<Schema::TxEventLog::Overflowed>(false),
            row.GetValueOrDefault<Schema::TxEventLog::ResyncRequired>(false)),
    };
}

TReadEventBatchResult TTxEventLogRepository::ReadEventBatch(
    NIceDb::TNiceDb& db,
    ui64 fromSeqNo,
    ui64 maxBatchSize) const
{
    const ui64 effectiveFrom = std::max<ui64>(1, fromSeqNo);
    const ui64 itemLimit = std::max<ui64>(1, maxBatchSize);

    auto range = db.Table<Schema::TxEventLog>().GreaterOrEqual(effectiveFrom);
    if (!range.Precharge(itemLimit)) {
        return {false, {}};
    }

    auto rowset = range.Select();
    if (!rowset.IsReady()) {
        return {false, {}};
    }

    TVector<NKikimrScheme::TTxEvent> events;
    while (!rowset.EndOfSet() && events.size() < itemLimit) {
        const ui64 seqNo = rowset.GetValue<Schema::TxEventLog::SeqNo>();
        NKikimrScheme::TTxEvent event;
        Y_ENSURE(event.ParseFromString(rowset.GetValue<Schema::TxEventLog::Record>()));
        event.SetSeqNo(seqNo);
        events.push_back(std::move(event));

        if (events.size() < itemLimit && !rowset.Next()) {
            return {false, {}};
        }
    }

    return {true, std::move(events)};
}

void TTxEventLogRepository::SaveLogChanges(NIceDb::TNiceDb& db, TTxEventLog& log) const {
    auto& changes = log.PendingChanges;
    for (const auto& event : changes.InsertedEvents) {
        if (event.GetSeqNo() >= log.StartSeqNo) {
            db.Table<Schema::TxEventLog>().Key(event.GetSeqNo()).Update(
                NIceDb::TUpdate<Schema::TxEventLog::Record>(event.SerializeAsString()));
        }
    }

    if (changes.DeleteFromSeqNo > 0) {
        for (ui64 seqNo = changes.DeleteFromSeqNo; seqNo <= changes.DeleteToSeqNo; ++seqNo) {
            db.Table<Schema::TxEventLog>().Key(seqNo).Delete();
        }
    }

    if (changes.HeaderDirty) {
        db.Table<Schema::TxEventLog>().Key(HeaderRowKey).Update(
            NIceDb::TUpdate<Schema::TxEventLog::StartSeqNo>(log.StartSeqNo),
            NIceDb::TUpdate<Schema::TxEventLog::EndSeqNo>(log.EndSeqNo),
            NIceDb::TUpdate<Schema::TxEventLog::Overflowed>(log.Overflowed),
            NIceDb::TUpdate<Schema::TxEventLog::ResyncRequired>(log.ResyncRequired));
    }

    changes = {};
}

EDeleteBatchStatus TTxEventLogRepository::DeleteStaleEventsBatch(
    NIceDb::TNiceDb& db,
    const TTxEventLog& log,
    ui64 maxDeleteCount) const
{
    if (log.GetStartSeqNo() <= 1) {
        return EDeleteBatchStatus::Done;
    }

    const ui64 deleteLimit = std::max<ui64>(1, maxDeleteCount);
    const ui64 maxStaleSeqNo = log.GetStartSeqNo() - 1;
    auto range = db.Table<Schema::TxEventLog>()
        .GreaterOrEqual(ui64(1))
        .LessOrEqual(maxStaleSeqNo);
    if (!range.Precharge(deleteLimit)) {
        return EDeleteBatchStatus::PageFault;
    }

    auto rowset = range.Select();
    if (!rowset.IsReady()) {
        return EDeleteBatchStatus::PageFault;
    }

    TVector<ui64> staleSeqNos;
    while (!rowset.EndOfSet() && staleSeqNos.size() < deleteLimit) {
        staleSeqNos.push_back(rowset.GetValue<Schema::TxEventLog::SeqNo>());
        if (staleSeqNos.size() < deleteLimit && !rowset.Next()) {
            return EDeleteBatchStatus::PageFault;
        }
    }

    for (const ui64 seqNo : staleSeqNos) {
        db.Table<Schema::TxEventLog>().Key(seqNo).Delete();
    }

    return staleSeqNos.size() == deleteLimit
        ? EDeleteBatchStatus::HasMore
        : EDeleteBatchStatus::Done;
}

}
