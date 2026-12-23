#pragma once

#include "change_collector.h"

#include <ydb/core/change_exchange/change_exchange.h>
#include <ydb/core/scheme/scheme_pathid.h>

#include <util/generic/deque.h>
#include <util/generic/hash.h>
#include <util/generic/vector.h>

namespace NKikimr::NDataShard {

class TLockChangeRecordsBacklog {
public:
    using TChange = IDataShardChangeCollector::TChange;
    using TRecordInfo = NChangeExchange::TEvChangeExchange::TEvEnqueueRecords::TRecordInfo;

    void AddCommit(TVector<TChange>&& changes);
    TVector<TChange> ExtractPage(ui64 maxItems, ui64 maxBytes);
    void CompleteEnqueue(const TPathId& pathId, ui64 order);
    void CompleteDelivery(const TPathId& pathId, ui64 bodySize);

    bool TryPostpone(const TRecordInfo& record);
    TVector<TRecordInfo> ExtractUnblockedRecords();

    void Clear();
    ui64 GetItems() const;
    ui64 GetBytes() const;

private:
    struct TIndexQueue {
        TDeque<TChange> Waiting;
        TDeque<ui64> ExtractedOrders;
        TDeque<TRecordInfo> Postponed;
        ui64 UndeliveredItems = 0;
        ui64 UndeliveredBytes = 0;

        bool HasEarlierChange(ui64 order) const;
        bool IsEmpty() const;
    };

    void ExtractIndexPage(TIndexQueue& queue, ui64 maxItems, ui64 maxBytes, TVector<TChange>& page);

    THashMap<TPathId, TIndexQueue> PathIdToQueue;
    ui64 Items = 0;
    ui64 Bytes = 0;
};

}
