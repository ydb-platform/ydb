#include "datashard_impl.h"
#include "datashard_active_transaction.h"

namespace NKikimr::NDataShard {

void TDataShard::DeferBackgroundWrite(TEvDataShard::TEvS3UploadRowsRequest::TPtr& ev,
        const TBackgroundWriteThrottler::TResult& result, const TActorContext& ctx) {
    if (auto* delay = std::get_if<TBackgroundWriteThrottler::TDelay>(&result)) {
        auto op = Pipeline.FindOp(ev->Get()->TxId);
        auto* tx = dynamic_cast<TActiveTransaction*>(op.Get());
        if (!tx || tx->GetAsyncJobActor() != ev->Sender) {
            return;
        }
        tx->RestoreRetryQuota = delay->Quota;
        ev->Get()->QuotaRetry = true;
        TActivationContext::Schedule(delay->Delay, TAutoPtr<IEventHandle>(ev.Release()));
        return;
    }
    auto response = MakeHolder<TEvDataShard::TEvS3UploadRowsResponse>(TabletID(), NKikimrTxDataShard::TError::PROGRAM_ERROR);
    response->Record.SetErrorDescription("Zero CPU quota for background_write");
    ctx.Send(ev->Sender, response.Release(), 0, ev->Cookie);
}

void TDataShard::DeferBackgroundWrite(TEvDataShard::TEvUploadRowsRequest::TPtr& ev,
        const TBackgroundWriteThrottler::TResult& result, const TActorContext& ctx) {
    auto response = MakeHolder<TEvDataShard::TEvUploadRowsResponse>();
    auto& record = response->Record;
    record.SetTabletID(TabletID());
    if (auto* delay = std::get_if<TBackgroundWriteThrottler::TDelay>(&result)) {
        record.SetStatus(NKikimrTxDataShard::TError::SHARD_IS_BLOCKED);
        record.SetErrorDescription("Waiting for background_write CPU quota");
        const auto& request = ev->Get()->Record;
        if (request.HasOverloadSubscribe()) {
            SetOverloadSubscribed(request.GetOverloadSubscribe(), ev->Recipient, ev->Sender, ERejectReasons::BackgroundWrite, record);
        }
        if (record.HasOverloadSubscribed() && !BackgroundWriteWaitQuota &&
            OverloadSubscribersByReason[RejectReasonIndex(ERejectReason::BackgroundWrite)]) {
            BackgroundWriteWaitQuota = delay->Quota;
            ctx.Schedule(delay->Delay, new TEvPrivate::TEvBackgroundWriteWakeup(++BackgroundWriteWakeupGeneration));
        }
    } else {
        record.SetStatus(NKikimrTxDataShard::TError::PROGRAM_ERROR);
        record.SetErrorDescription("Zero CPU quota for background_write");
    }
    ctx.Send(ev->Sender, response.Release(), 0, ev->Cookie);
}

void TDataShard::Handle(TEvPrivate::TEvBackgroundWriteWakeup::TPtr& ev, const TActorContext& ctx) {
    if (!BackgroundWriteWaitQuota || ev->Get()->Generation != BackgroundWriteWakeupGeneration) {
        return;
    }
    auto result = BackgroundWriteThrottler->Check();
    if (auto* delay = std::get_if<TBackgroundWriteThrottler::TDelay>(&result)) {
        BackgroundWriteWaitQuota = delay->Quota;
        ctx.Schedule(delay->Delay, new TEvPrivate::TEvBackgroundWriteWakeup(BackgroundWriteWakeupGeneration));
        return;
    }
    NotifyOverloadSubscribers(ERejectReason::BackgroundWrite);
}

void TDataShard::OnYellowChannelsChanged() {
    if (!IsAnyChannelYellowStop()) {
        NotifyOverloadSubscribers(ERejectReason::YellowChannels);
    } else {
        AbortDirectImportsForSpace();
    }
}

void TDataShard::DelayS3UploadRows(TEvDataShard::TEvS3UploadRowsRequest::TPtr& ev) {
    DelayedS3UploadRows.emplace_back().Reset(ev.Release());
}

void TDataShard::OnRejectProbabilityRelaxed() {
    NotifyOverloadSubscribers(ERejectReason::OverloadByProbability);
    for (auto& ev : DelayedS3UploadRows) {
        TActivationContext::Send(ev.Release());
    }
    DelayedS3UploadRows.clear();
}

bool TDataShard::HasPipeServer(const TActorId& pipeServerId) {
    return PipeServers.contains(pipeServerId);
}

bool TDataShard::AddOverloadSubscriber(const TActorId& pipeServerId, const TActorId& actorId, ui64 seqNo, ERejectReasons reasons) {
    auto it = PipeServers.find(pipeServerId);
    if (it != PipeServers.end()) {
        bool wasEmpty = it->second.OverloadSubscribers.empty();
        auto& entry = it->second.OverloadSubscribers[actorId];
        if (entry.SeqNo <= seqNo) {
            entry.SeqNo = seqNo;
            // Increment counter for every new reason
            EnumerateRejectReasons(reasons - entry.Reasons, [&](ERejectReason reason) {
                OverloadSubscribersByReason[RejectReasonIndex(reason)]++;
            });
            entry.Reasons |= reasons;
        }
        if (wasEmpty) {
            PipeServersWithOverloadSubscribers.PushBack(&it->second);
        }
        return true;
    }
    return false;
}

void TDataShard::DecrementOverloadSubscribers(ERejectReason reason) {
    if (--OverloadSubscribersByReason[RejectReasonIndex(reason)] == 0 && reason == ERejectReason::BackgroundWrite) {
        BackgroundWriteWaitQuota = {};
    }
}

void TDataShard::NotifyOverloadSubscribers(ERejectReason reason) {
    if (OverloadSubscribersByReason[RejectReasonIndex(reason)] == 0) {
        // Avoid spending time when we know it is pointless
        return;
    }
    ERejectReasons reasons = MakeRejectReasons(reason);

    TPipeServersWithOverloadSubscribers left;
    while (!PipeServersWithOverloadSubscribers.Empty()) {
        TPipeServerInfo* pipeServer = PipeServersWithOverloadSubscribers.PopFront();
        for (auto it = pipeServer->OverloadSubscribers.begin(); it != pipeServer->OverloadSubscribers.end();) {
            auto current = it++;
            const TActorId& actorId = current->first;
            TOverloadSubscriber& entry = current->second;
            if ((entry.Reasons & reasons) != reasons) {
                // Reasons don't match
                continue;
            }
            entry.Reasons -= reasons;
            DecrementOverloadSubscribers(reason);
            if (entry.Reasons == ERejectReasons::None) {
                SendViaSession(
                    pipeServer->InterconnectSession,
                    actorId,
                    SelfId(),
                    new TEvDataShard::TEvOverloadReady(TabletID(), entry.SeqNo));
                pipeServer->OverloadSubscribers.erase(current);
            }
        }
        if (!pipeServer->OverloadSubscribers.empty()) {
            left.PushBack(pipeServer);
        }
    }
    PipeServersWithOverloadSubscribers.Append(left);
}

void TDataShard::NotifyAllOverloadSubscribers() {
    bool clearedSubscribers = false;
    while (!PipeServersWithOverloadSubscribers.Empty()) {
        TPipeServerInfo* pipeServer = PipeServersWithOverloadSubscribers.PopFront();
        for (auto it = pipeServer->OverloadSubscribers.begin(); it != pipeServer->OverloadSubscribers.end(); ++it) {
            const TActorId& actorId = it->first;
            TOverloadSubscriber& entry = it->second;
            SendViaSession(
                pipeServer->InterconnectSession,
                actorId,
                SelfId(),
                new TEvDataShard::TEvOverloadReady(TabletID(), entry.SeqNo));
        }
        pipeServer->OverloadSubscribers.clear();
        clearedSubscribers = true;
    }

    if (clearedSubscribers) {
        BackgroundWriteWaitQuota = {};
        for (int i = 0; i < RejectReasonCount; ++i) {
            OverloadSubscribersByReason[i] = 0;
        }
    }
}

void TDataShard::DiscardOverloadSubscribers(TPipeServerInfo& pipeServer) {
    for (auto it = pipeServer.OverloadSubscribers.begin(); it != pipeServer.OverloadSubscribers.end(); ++it) {
        TOverloadSubscriber& entry = it->second;
        EnumerateRejectReasons(entry.Reasons, [&](ERejectReason reason) {
            DecrementOverloadSubscribers(reason);
        });
    }
    pipeServer.OverloadSubscribers.clear();
    PipeServersWithOverloadSubscribers.Remove(&pipeServer);
}

void TDataShard::Handle(TEvDataShard::TEvOverloadUnsubscribe::TPtr& ev, const TActorContext& ctx) {
    Y_UNUSED(ctx);
    auto* msg = ev->Get();
    if (auto* pipeServer = PipeServers.FindPtr(ev->Recipient)) {
        auto it = pipeServer->OverloadSubscribers.find(ev->Sender);
        if (it != pipeServer->OverloadSubscribers.end()) {
            if (it->second.SeqNo == msg->Record.GetSeqNo()) {
                EnumerateRejectReasons(it->second.Reasons, [&](ERejectReason reason) {
                    DecrementOverloadSubscribers(reason);
                });
                pipeServer->OverloadSubscribers.erase(it);
                if (pipeServer->OverloadSubscribers.empty()) {
                    PipeServersWithOverloadSubscribers.Remove(pipeServer);
                }
            }
        }
    }
}

} // namespae NKikimr::NDataShard
