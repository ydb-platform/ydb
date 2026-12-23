#include "lock_change_records_backlog.h"

#include <util/generic/algorithm.h>
#include <util/generic/utility.h>
#include <util/generic/yexception.h>

namespace NKikimr::NDataShard {

bool TLockChangeRecordsBacklog::TIndexQueue::HasEarlierChange(ui64 order) const {
    return (ExtractedOrders && ExtractedOrders.front() < order)
        || (Waiting && Waiting.front().Order < order);
}

bool TLockChangeRecordsBacklog::TIndexQueue::IsEmpty() const {
    return !Waiting && !ExtractedOrders && !Postponed && !UndeliveredItems;
}

void TLockChangeRecordsBacklog::AddCommit(TVector<TChange>&& changes) {
    for (auto& change : changes) {
        auto& waiting = PathIdToQueue[change.PathId].Waiting;
        Y_ENSURE(!waiting || waiting.back().Order < change.Order,
            "Changes of an index must be added in their order");
        ++Items;
        Bytes += change.BodySize;
        waiting.push_back(std::move(change));
    }
    changes.clear();
}

TVector<TLockChangeRecordsBacklog::TChange> TLockChangeRecordsBacklog::ExtractPage(ui64 maxItems, ui64 maxBytes) {
    TVector<TChange> page;
    if (!Items) {
        return page;
    }

    const ui64 maxIndexItems = Max<ui64>(maxItems / PathIdToQueue.size(), 1);
    const ui64 maxIndexBytes = Max<ui64>(maxBytes / PathIdToQueue.size(), 1);
    for (auto& [_, queue] : PathIdToQueue) {
        ExtractIndexPage(queue, maxIndexItems, maxIndexBytes, page);
    }

    SortBy(page, [](const TChange& change) {
        return change.Order;
    });
    return page;
}

void TLockChangeRecordsBacklog::ExtractIndexPage(
        TIndexQueue& queue,
        ui64 maxItems,
        ui64 maxBytes,
        TVector<TChange>& page)
{
    while (queue.Waiting && queue.UndeliveredItems < maxItems) {
        const auto& change = queue.Waiting.front();
        if (queue.UndeliveredItems && queue.UndeliveredBytes + change.BodySize > maxBytes) {
            break;
        }

        --Items;
        Bytes -= change.BodySize;
        ++queue.UndeliveredItems;
        queue.UndeliveredBytes += change.BodySize;
        queue.ExtractedOrders.push_back(change.Order);
        page.push_back(change);
        queue.Waiting.pop_front();
    }
}

void TLockChangeRecordsBacklog::CompleteEnqueue(const TPathId& pathId, ui64 order) {
    auto& extractedOrders = PathIdToQueue.at(pathId).ExtractedOrders;
    Y_ENSURE(extractedOrders && extractedOrders.front() == order,
        "Extracted changes of an index must be enqueued in their order");
    extractedOrders.pop_front();
}

void TLockChangeRecordsBacklog::CompleteDelivery(const TPathId& pathId, ui64 bodySize) {
    const auto it = PathIdToQueue.find(pathId);
    Y_ENSURE(it != PathIdToQueue.end() && it->second.UndeliveredItems > 0
        && it->second.UndeliveredBytes >= bodySize, "Unexpected delivery of an index change");
    --it->second.UndeliveredItems;
    it->second.UndeliveredBytes -= bodySize;
    if (it->second.IsEmpty()) {
        PathIdToQueue.erase(it);
    }
}

bool TLockChangeRecordsBacklog::TryPostpone(const TRecordInfo& record) {
    const auto it = PathIdToQueue.find(record.PathId);
    if (it == PathIdToQueue.end()) {
        return false;
    }

    auto& queue = it->second;
    if (!queue.Postponed && !queue.HasEarlierChange(record.Order)) {
        return false;
    }

    queue.Postponed.push_back(record);
    return true;
}

TVector<TLockChangeRecordsBacklog::TRecordInfo> TLockChangeRecordsBacklog::ExtractUnblockedRecords() {
    TVector<TRecordInfo> records;
    for (auto& [_, queue] : PathIdToQueue) {
        while (queue.Postponed && !queue.HasEarlierChange(queue.Postponed.front().Order)) {
            records.push_back(queue.Postponed.front());
            queue.Postponed.pop_front();
        }
    }
    return records;
}

void TLockChangeRecordsBacklog::Clear() {
    PathIdToQueue.clear();
    Items = 0;
    Bytes = 0;
}

ui64 TLockChangeRecordsBacklog::GetItems() const {
    return Items;
}

ui64 TLockChangeRecordsBacklog::GetBytes() const {
    return Bytes;
}

}
