#include "queue.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::BS_QUEUE

namespace NKikimr::NBsQueue {

TBlobStorageQueue::TBlobStorageQueue(const TIntrusivePtr<::NMonitoring::TDynamicCounters>& counters, TString& logPrefix,
        const TBSProxyContextPtr& bspctx, const NBackpressure::TQueueClientId& clientId, ui32 interconnectChannel,
        const TBlobStorageGroupType& gType, NMonitoring::TCountableBase::EVisibility visibility, bool useActorSystemTime)
    : Queues(bspctx)
    , WindowSize(0)
    , InFlightCost(0)
    , NextMsgId(0)
    , CurrentSequenceId(1)
    , LogPrefix(logPrefix)
    , CostModel(std::make_shared<const TCostModel>(2000, 100000000, 50000000, 540000, 540000, 500000, gType)) // default cost model
    , BSProxyCtx(bspctx)
    , ClientId(clientId)
    , BytesWaiting(0)
    , InterconnectChannel(interconnectChannel)
    , UseActorSystemTime(useActorSystemTime)
    // use parent group visibility
    , QueueWaitingItems(counters->GetCounter("QueueWaitingItems", false, visibility))
    , QueueWaitingBytes(counters->GetCounter("QueueWaitingBytes", false, visibility))
    , QueueInFlightItems(counters->GetCounter("QueueInFlightItems", false, visibility))
    , QueueInFlightBytes(counters->GetCounter("QueueInFlightBytes", false, visibility))
    , QueueInFlightCost(counters->GetCounter("QueueInFlightCost", false, visibility))
    , QueueWindowSize(counters->GetCounter("QueueWindowSize", false, visibility))
    , QueueItemsPut(counters->GetCounter("QueueItemsPut", true, visibility))
    , QueueItemsPutBytes(counters->GetCounter("QueueItemsPutBytes", true, visibility))
    , QueueItemsProcessed(counters->GetCounter("QueueItemsProcessed", true, visibility))
    , QueueItemsRejected(counters->GetCounter("QueueItemsRejected", true, visibility))
    , QueueItemsPruned(counters->GetCounter("QueueItemsPruned", true, visibility))
    , QueueItemsSent(counters->GetCounter("QueueItemsSent", true, visibility))
    , QueueItemsUndelivered(counters->GetCounter("QueueItemsUndelivered", true, visibility))
    , QueueItemsIncorrectMsgId(counters->GetCounter("QueueItemsIncorrectMsgId", true, visibility))
    , QueueItemsWatermarkOverflow(counters->GetCounter("QueueItemsWatermarkOverflow", true, visibility))
    , QueueOverflow(counters->GetCounter("QueueOverflow", true, visibility))
    , QueueSerializedItems(counters->GetCounter("QueueSerializedItems", true, visibility))
    , QueueSerializedBytes(counters->GetCounter("QueueSerializedBytes", true, visibility))
    , QueueDeserializedItems(counters->GetCounter("QueueDeserializedItems", true, visibility))
    , QueueDeserializedBytes(counters->GetCounter("QueueDeserializedBytes", true, visibility))
    , QueueConnected(counters->GetCounter("QueueConnected", true, visibility))
    , QueueSize(counters->GetCounter("QueueSize", false, visibility))
{}

TBlobStorageQueue::~TBlobStorageQueue() {
    SetMaxWindowSize(0);
    for (TItemList *queue : {&Queues.Waiting, &Queues.InFlight, &Queues.Unused}) {
        for (TItem& item : *queue) {
            SetItemQueue(item, EItemQueue::NotSet);
            --*QueueSize;
        }
    }
    *QueueWindowSize -= WindowSize;
}

bool TBlobStorageQueue::UpdateCostModel(TInstant now, TCostModel newCostModel) {
    CostSettingsUpdate = now + TDuration::Minutes(1);
    if (newCostModel != *CostModel) {
        CostModel = std::make_shared<const TCostModel>(std::move(newCostModel));
        InvalidateCosts();
        return true;
    }
    return false;
}

void TBlobStorageQueue::InvalidateCosts() {
    for (TItem& item : Queues.Waiting) {
        item.DirtyCost = true;
    }
    for (TItem& item : Queues.InFlight) {
        item.DirtyCost = true;
    }
}

bool TBlobStorageQueue::SetMaxWindowSize(ui64 maxWindowSize) {
    if (WindowSize != maxWindowSize) {
        *QueueWindowSize += (i64)(maxWindowSize - WindowSize);
        WindowSize = maxWindowSize;
        return true;
    } else {
        return false;
    }
}

std::shared_ptr<const TCostModel> TBlobStorageQueue::GetCostModel() const {
    return CostModel;
}

void TBlobStorageQueue::SetItemQueue(TItem& item, EItemQueue newQueue) {
    switch (item.Queue) {
        case EItemQueue::NotSet:
            break;

        case EItemQueue::Waiting:
            --*QueueWaitingItems;
            *QueueWaitingBytes -= item.GetByteSize();
            BytesWaiting -= item.GetByteSize();
            break;

        case EItemQueue::InFlight:
            --*QueueInFlightItems;
            *QueueInFlightBytes -= item.GetByteSize();
            *QueueInFlightCost -= item.Cost;
            break;
    }

    item.Queue = newQueue;
    switch (newQueue) {
        case EItemQueue::NotSet:
            break;

        case EItemQueue::Waiting:
            ++*QueueWaitingItems;
            *QueueWaitingBytes += item.GetByteSize();
            BytesWaiting += item.GetByteSize();
            break;

        case EItemQueue::InFlight:
            ++*QueueInFlightItems;
            *QueueInFlightBytes += item.GetByteSize();
            *QueueInFlightCost += item.Cost;
            break;
    }
}

void TBlobStorageQueue::SendToVDisk(const TActorContext& ctx, const TActorId& remoteVDisk, ui32 vdiskOrderNumber) {
    const TInstant now = ctx.Now();

    const bool sendMeCostSettings = now >= CostSettingsUpdate;
    const TMonotonic costSettingsRequestedAt = sendMeCostSettings ? ctx.Monotonic() : TMonotonic::Zero();

    for (auto it = Queues.Waiting.begin(); !Paused && it != Queues.Waiting.end(); ) {
        Y_ABORT_UNLESS(it == Queues.Waiting.begin());
        TItem& item = *it;

        // check if deadline occured
        if (now >= item.Deadline) {
            ReplyWithError(item, NKikimrProto::DEADLINE, "deadline exceeded", ctx);
            it = EraseItem(Queues.Waiting, it);
            continue;
        }

        // update item parameters
        item.MsgId = NextMsgId;
        item.SequenceId = CurrentSequenceId;

        // update item's cost if it is dirty
        if (item.DirtyCost) {
            item.Cost = CostModel->CalculateCost(item.CostEssence);
            item.DirtyCost = false;
        }

        const bool postpone = InFlightCost + item.Cost > WindowSize && InFlightCount();

        auto getTypeName = [&]() -> TString {
            switch (item.Event.GetType()) {
#define TYPE_CASE(X) case X::EventType: return #X;
                TYPE_CASE(TEvBlobStorage::TEvVMovedPatch)
                TYPE_CASE(TEvBlobStorage::TEvVPut)
                TYPE_CASE(TEvBlobStorage::TEvVMultiPut)
                TYPE_CASE(TEvBlobStorage::TEvVGet)
                TYPE_CASE(TEvBlobStorage::TEvVBlock)
                TYPE_CASE(TEvBlobStorage::TEvVGetBlock)
                TYPE_CASE(TEvBlobStorage::TEvVCollectGarbage)
                TYPE_CASE(TEvBlobStorage::TEvVGetBarrier)
                TYPE_CASE(TEvBlobStorage::TEvVStatus)
                TYPE_CASE(TEvBlobStorage::TEvVAssimilate)
#undef TYPE_CASE
                default:
                    return Sprintf("0x%08" PRIx32, item.Event.GetType());
            }
        };

        YDB_LOG_DEBUG_CTX(ctx, "Sending",
            {"logPrefix", LogPrefix},
            {"func", __func__},
            {"t", getTypeName()},
            {"sequenceId", item.SequenceId},
            {"msgId", item.MsgId},
            {"cookie", item.QueueCookie},
            {"inFlightCost", InFlightCost},
            {"cost", item.Cost},
            {"windowSize", WindowSize},
            {"inFlightCount", InFlightCount()},
            {"postpone", (postpone ? "true" : "false")},
            {"sendMeCostSettings", (sendMeCostSettings ? "true" : "false")},
            {"marker", "BSQ25"});

        // check if window has enough space for such item
        if (postpone) {
            // can't send more items now
            YDB_LOG_DEBUG_CTX(ctx, "Queue overflow",
                {"logPrefix", LogPrefix},
                {"func", __func__},
                {"inFlightCost", InFlightCost},
                {"windowSize", WindowSize},
                {"itemCost", item.Cost},
                {"inFlightCount", InFlightCount()},
                {"marker", "BSQ26"});
            ++*QueueOverflow;
            break;
        }

        bool isRelevant = true;
        switch (item.Event.GetRelevanceStatus()) {
        case TMessageRelevance::EStatus::CancelledExternally:
            // signal to make DSProxy finalize event processing
            ReplyWithError(item, NKikimrProto::ERROR, "external cancellation", ctx);
            [[fallthrough]];
        case TMessageRelevance::EStatus::CancelledInternally:
            isRelevant = false;
            ++*QueueItemsPruned;
            it = EraseItem(Queues.Waiting, it);
            break;
        default:
            // event is relevant
            break;
        }

        if (!isRelevant) {
            continue;
        }

        InFlightCost += item.Cost;

        // move item to in-flight queue
        item.CostSettingsRequestedAt = costSettingsRequestedAt;
        SetItemQueue(item, EItemQueue::InFlight);
        const bool inserted = InFlightLookup.emplace(std::make_pair(item.SequenceId, item.MsgId), it).second;
        Y_ABORT_UNLESS(inserted);
        Queues.InFlight.splice(Queues.InFlight.end(), Queues.Waiting, it++);
        ++*QueueItemsSent;

        // send item

        if (NWilson::TSpan* wilsonSpan = item.Span.GetWilsonSpanPtr()) {
            wilsonSpan->Event("SendToVDisk", {
                {"VDiskOrderNumber", vdiskOrderNumber}
            });
        }
        item.Event.SendToVDisk(ctx, remoteVDisk, item.QueueCookie, item.MsgId, item.SequenceId, sendMeCostSettings,
            item.Span.GetTraceId(), ClientId, item.ProcessingTimer);

        // update counters as far as item got sent
        ++NextMsgId;
    }
}

void TBlobStorageQueue::ReplyWithError(TItem& item, NKikimrProto::EReplyStatus status, const TString& errorReason,
        const TActorContext& ctx, const TVDiskID* currentVDiskId) {
    auto [reply, replyStatus] = item.Event.MakeErrorReply(status, errorReason, currentVDiskId, QueueDeserializedItems,
            QueueDeserializedBytes);
    const TDuration processingTime = TDuration::Seconds(item.ProcessingTimer.Passed());
    YDB_LOG_INFO_CTX(ctx, "Reply error",
        {"logPrefix", LogPrefix},
        {"func", __func__},
        {"type", item.Event.GetType()},
        {"status", NKikimrProto::EReplyStatus_Name(replyStatus)},
        {"cookie", item.Event.GetCookie()},
        {"processingTime", processingTime},
        {"marker", "BSQ03"});

    if (NWilson::TSpan* wilsonSpan = item.Span.GetWilsonSpanPtr()) {
        wilsonSpan->EndError(TStringBuilder() << NKikimrProto::EReplyStatus_Name(replyStatus) << ": " << errorReason);
    } else if (TNamedSpan* retroSpan = item.Span.GetRetroSpanPtr()) {
        retroSpan->EndError();
    }
    item.Span.Reset();

    ctx.Send(item.Event.GetSender(), reply.release(), 0, item.Event.GetCookie());

    ++*QueueItemsRejected;
}

bool TBlobStorageQueue::Expecting(ui64 msgId, ui64 sequenceId, TMonotonic& costSettingsRequestedAt) const {
    const auto it = InFlightLookup.find(std::make_pair(sequenceId, msgId));
    if (it == InFlightLookup.end()) {
        return false;
    }
    costSettingsRequestedAt = it->second->CostSettingsRequestedAt;
    return true;
}

bool TBlobStorageQueue::OnResponse(ui64 msgId, ui64 sequenceId, ui64 cookie, TActorId *outSender, ui64 *outCookie,
        TDuration *processingTime) {
    const auto lookupIt = InFlightLookup.find(std::make_pair(sequenceId, msgId));
    Y_ABORT_UNLESS(lookupIt != InFlightLookup.end());
    const TItemList::iterator it = lookupIt->second;

    Y_ABORT_UNLESS(cookie == it->QueueCookie || cookie == 0);

    Y_ABORT_UNLESS(InFlightCost >= it->Cost);
    InFlightCost -= it->Cost;

    const bool dsproxyAwaitingResponse =
            it->Event.GetRelevanceStatus() == TMessageRelevance::EStatus::Relevant ||
            it->Event.GetRelevanceStatus() == TMessageRelevance::EStatus::CancelledExternally;

    *outSender = it->Event.GetSender();
    *outCookie = it->Event.GetCookie();
    *processingTime = TDuration::Seconds(it->ProcessingTimer.Passed());
    LWTRACK(DSQueueVPutResultRecieved, it->Event.GetOrbit(), processingTime->SecondsFloat() * 1e3,
            it->Event.GetByteSize(), !dsproxyAwaitingResponse);

    InFlightLookup.erase(lookupIt);
    auto span = std::exchange(it->Span, {});
    span.EndOk();
    EraseItem(Queues.InFlight, it);

    // unpause execution when InFlight queue gets empty
    if (!InFlightLookup) {
        Paused = false;
    }

    ++*QueueItemsProcessed;
    return dsproxyAwaitingResponse;
}

void TBlobStorageQueue::Unwind(ui64 failedMsgId, ui64 failedSequenceId, ui64 expectedMsgId, ui64 expectedSequenceId) {
    // find item in the InFlight queue; it MUST exist in that queue
    const auto lookupIt = InFlightLookup.find(std::make_pair(failedSequenceId, failedMsgId));
    Y_ABORT_UNLESS(lookupIt != InFlightLookup.end());
    TItemList::iterator it = lookupIt->second;

    // process items
    ui64 cost = 0;
    for (auto x = it; x != Queues.InFlight.end(); ) {
        const ui32 erased = InFlightLookup.erase(std::make_pair(x->SequenceId, x->MsgId));
        Y_ABORT_UNLESS(erased);
        cost += x->Cost; // count item's cost
        if (x->Event.GetRelevanceStatus() == TMessageRelevance::EStatus::CancelledInternally) {
            if (x == it) {
                ++it; // advance starting iterator as the item pointed to is being erased
            }
            x = EraseItem(Queues.InFlight, x);
        } else {
            SetItemQueue(*x, EItemQueue::Waiting);
            ++x;
        }
    }
    Y_ABORT_UNLESS(cost <= InFlightCost);
    InFlightCost -= cost;

    // splice items into waiting queue's front
    Queues.Waiting.splice(Queues.Waiting.begin(), Queues.InFlight, it, Queues.InFlight.end());

    // adjust correct sequence ids
    NextMsgId = expectedMsgId;
    CurrentSequenceId = expectedSequenceId;

    // pause execution if we have something unanswered
    Paused = static_cast<bool>(InFlightLookup);
}

void TBlobStorageQueue::DrainQueue(NKikimrProto::EReplyStatus status, const TString& errorReason,
        const TVDiskID& currentVDiskId, const TActorContext& ctx) {
    // remove all items from in-flight map
    InFlightCost = 0;

    // ACHTUNG: We may expect that if we drop the messages from the queue,
    //          then we can safely restart from that point

    auto flushQueue = [&](TItemList& queue) {
        for (auto it = queue.begin(); it != queue.end(); it = EraseItem(queue, it)) {
            if (it->Event.GetRelevanceStatus() != TMessageRelevance::EStatus::CancelledInternally) {
                ReplyWithError(*it, status, errorReason, ctx, &currentVDiskId);
            }
        }
    };

    flushQueue(Queues.InFlight);
    flushQueue(Queues.Waiting);
    InFlightLookup.clear();

    Paused = false;
}

void TBlobStorageQueue::OnConnect() {
    SetMaxWindowSize(1000000000); // default value is one second
    CostSettingsUpdate = TInstant::Zero(); // request cost model update in first message
    ++*QueueConnected;
}

TBlobStorageQueue::TItemList::iterator TBlobStorageQueue::EraseItem(TItemList& queue, TItemList::iterator it) {
    SetItemQueue(*it, EItemQueue::NotSet);
    if (NWilson::TSpan* wilsonSpan = it->Span.GetWilsonSpanPtr()) {
        wilsonSpan->EndError("Erase item called");
    } else if (TNamedSpan* retroSpan = it->Span.GetRetroSpanPtr()) {
        retroSpan->EndError();
    }
    TItemList::iterator nextIter = std::next(it);
    if (Queues.Unused.size() < MaxUnusedItems) {
        Queues.Unused.splice(Queues.Unused.end(), queue, it);
        it->Event.Discard();
    } else {
        queue.erase(it);
        --*QueueSize;
    }
    return nextIter;
}

TMaybe<TDuration> TBlobStorageQueue::GetWorstRequestProcessingTime() const {
    if (Queues.InFlight.size()) {
        return TDuration::Seconds(Queues.InFlight.front().ProcessingTimer.Passed());
    } else if (Queues.Waiting.size()) {
        return TDuration::Seconds(Queues.Waiting.front().ProcessingTimer.Passed());
    } else {
        return {};
    }
}

} // NKikimr::NBsQueue
