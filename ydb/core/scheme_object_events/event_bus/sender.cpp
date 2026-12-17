#include "sender.h"

#include <ydb/core/base/path.h>
#include <ydb/core/persqueue/writer/source_id_encoding.h>
#include <ydb/core/protos/grpc_pq_old.pb.h>
#include <ydb/core/scheme_object_events/events/events.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/events.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/services/services.pb.h>

#include <util/generic/deque.h>
#include <util/system/yassert.h>

#include <algorithm>
#include <optional>

namespace NKikimr::NSchemeObjectEvents {

namespace {

class TEventSenderActor final : public NActors::TActorBootstrapped<TEventSenderActor> {
public:
    explicit TEventSenderActor(TEventSenderConfig config)
        : Config(std::move(config))
    {
        Y_ABORT_UNLESS(Config.OwnerId);
        if (Config.InitialRetryDelay == TDuration::Zero() && Config.MaxRetryDelay > TDuration::Zero()) {
            Config.InitialRetryDelay = std::min(TDuration::MilliSeconds(10), Config.MaxRetryDelay);
        }
        if (Config.InitialRetryDelay > Config.MaxRetryDelay) {
            Config.InitialRetryDelay = Config.MaxRetryDelay;
        }
        CurrentRetryDelay = Config.InitialRetryDelay;

        if (!Config.WriterFactory) {
            Config.WriterFactory = [](
                const NActors::TActorId& client,
                ui64 tabletId,
                ui32 partitionId,
                const NPQ::TPartitionWriterOpts& opts)
            {
                return NPQ::CreatePartitionWriter(client, tabletId, partitionId, opts);
            };
        }
    }

    void Bootstrap() {
        ResolveTopic();
    }

private:
    struct TPendingEvent {
        ui64 SeqNo = 0;
        NKikimrSchemeObjectEvents::TEvent Event;
    };

    STATEFN(StateResolve) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvSchemeObjectEvents::TEvEnqueue, HandleEnqueue);
            hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, HandleResolveResult);
            sFunc(NActors::TEvents::TEvPoisonPill, HandlePoisonPill);
        }
    }

    STATEFN(StateInitWriter) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvSchemeObjectEvents::TEvEnqueue, HandleEnqueue);
            hFunc(NPQ::TEvPartitionWriter::TEvInitResult, HandleInitResult);
            hFunc(NPQ::TEvPartitionWriter::TEvDisconnected, HandleDisconnected);
            sFunc(NActors::TEvents::TEvPoisonPill, HandlePoisonPill);
        }
    }

    STATEFN(StateReady) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvSchemeObjectEvents::TEvEnqueue, HandleEnqueue);
            IgnoreFunc(NPQ::TEvPartitionWriter::TEvWriteAccepted);
            hFunc(NPQ::TEvPartitionWriter::TEvWriteResponse, HandleWriteResponse);
            hFunc(NPQ::TEvPartitionWriter::TEvDisconnected, HandleDisconnected);
            sFunc(NActors::TEvents::TEvPoisonPill, HandlePoisonPill);
        }
    }

    STATEFN(StateReconnect) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvSchemeObjectEvents::TEvEnqueue, HandleEnqueue);
            hFunc(NActors::TEvents::TEvWakeup, HandleReconnectWakeup);
            sFunc(NActors::TEvents::TEvPoisonPill, HandlePoisonPill);
        }
    }

    void ResolveTopic() {
        auto navigate = MakeHolder<NSchemeCache::TSchemeCacheNavigate>();
        auto& entry = navigate->ResultSet.emplace_back();
        entry.Path = SplitPath(Config.TopicPath);
        entry.RequestType = NSchemeCache::TSchemeCacheNavigate::TEntry::ERequestType::ByPath;
        entry.Operation = NSchemeCache::TSchemeCacheNavigate::OpPath;
        entry.ShowPrivatePath = true;

        ++ResolveCookie;
        Send(
            MakeSchemeCacheID(),
            new TEvTxProxySchemeCache::TEvNavigateKeySet(navigate.Release()),
            0,
            ResolveCookie);
        Become(&TEventSenderActor::StateResolve);
    }

    void HandleResolveResult(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        if (ev->Cookie != ResolveCookie) {
            return;
        }

        if (!ev->Get()->Request || ev->Get()->Request->ResultSet.empty()) {
            LOG_WARN_S(*NActors::TlsActivationContext, NKikimrServices::SCHEME_OBJECT_EVENTS,
                "Topic resolve returned empty ResultSet for " << Config.TopicPath);
            ScheduleReconnect();
            return;
        }

        const auto& entry = ev->Get()->Request->ResultSet.front();
        if (entry.Status != NSchemeCache::TSchemeCacheNavigate::EStatus::Ok || !entry.PQGroupInfo) {
            LOG_WARN_S(*NActors::TlsActivationContext, NKikimrServices::SCHEME_OBJECT_EVENTS,
                "Failed to resolve topic " << Config.TopicPath << ", status=" << entry.Status);
            ScheduleReconnect();
            return;
        }

        std::optional<ui64> partitionTabletId;
        for (const auto& partition : entry.PQGroupInfo->Description.GetPartitions()) {
            if (partition.GetPartitionId() == Config.PartitionId) {
                partitionTabletId = partition.GetTabletId();
                break;
            }
        }

        if (!partitionTabletId.has_value()) {
            LOG_WARN_S(*NActors::TlsActivationContext, NKikimrServices::SCHEME_OBJECT_EVENTS,
                "Partition " << Config.PartitionId << " not found in topic " << Config.TopicPath);
            ScheduleReconnect();
            return;
        }

        StartPartitionWriter(*partitionTabletId);
    }

    void StartPartitionWriter(ui64 tabletId) {
        ResetWriter();

        auto writerOpts = NPQ::TPartitionWriterOpts()
            .WithCheckState(true)
            .WithAutoRegister(true)
            .WithDeduplication(true)
            .WithTopicPath(Config.TopicPath)
            .WithSourceId(Config.SourceId);

        WriterActorId = RegisterWithSameMailbox(
            Config.WriterFactory(SelfId(), tabletId, Config.PartitionId, writerOpts));
        Become(&TEventSenderActor::StateInitWriter);
    }

    void HandleInitResult(NPQ::TEvPartitionWriter::TEvInitResult::TPtr& ev) {
        if (ev->Sender != WriterActorId) {
            return;
        }

        const auto& result = *ev->Get();
        if (!result.IsSuccess()) {
            LOG_WARN_S(*NActors::TlsActivationContext, NKikimrServices::SCHEME_OBJECT_EVENTS,
                "Partition writer init failed for " << Config.TopicPath
                << ": " << result.GetError().Reason);
            ResetWriter();
            ScheduleReconnect();
            return;
        }

        const auto& initSuccess = result.GetResult();
        OwnerCookie = initSuccess.OwnerCookie;
        if (initSuccess.SourceIdInfo.HasSeqNo() && initSuccess.SourceIdInfo.GetSeqNo() > 0) {
            const ui64 persistedSeqNo = static_cast<ui64>(initSuccess.SourceIdInfo.GetSeqNo());
            MaxConfirmedSeqNo = MaxConfirmedSeqNo.has_value()
                ? std::max(*MaxConfirmedSeqNo, persistedSeqNo)
                : persistedSeqNo;
        }

        CurrentRetryDelay = Config.InitialRetryDelay;
        IsReady = true;
        Become(&TEventSenderActor::StateReady);
        FlushPendingQueue();
    }

    void HandleEnqueue(TEvSchemeObjectEvents::TEvEnqueue::TPtr& ev) {
        const ui64 seqNo = ev->Get()->SeqNo;
        Y_ABORT_UNLESS(seqNo > 0, "Event SeqNo must be strictly positive");

        if (MaxConfirmedSeqNo.has_value() && seqNo <= *MaxConfirmedSeqNo) {
            Send(Config.OwnerId, new TEvSchemeObjectEvents::TEvDelivered(seqNo));
            return;
        }

        if (!PendingQueue.empty()) {
            const ui64 lastQueuedSeqNo = PendingQueue.back().SeqNo;
            if (seqNo == lastQueuedSeqNo) {
                return;
            }
            Y_ABORT_UNLESS(seqNo > lastQueuedSeqNo, "Event SeqNo must be monotonically increasing");
        }

        PendingQueue.push_back(TPendingEvent{
            .SeqNo = seqNo,
            .Event = std::move(ev->Get()->Event),
        });

        if (IsReady) {
            FlushPendingQueue();
        }
    }

    void FlushPendingQueue() {
        while (!PendingQueue.empty()
            && MaxConfirmedSeqNo.has_value()
            && PendingQueue.front().SeqNo <= *MaxConfirmedSeqNo)
        {
            const ui64 alreadyWrittenSeqNo = PendingQueue.front().SeqNo;
            PendingQueue.pop_front();
            Send(Config.OwnerId, new TEvSchemeObjectEvents::TEvDelivered(alreadyWrittenSeqNo));
        }

        if (PendingQueue.empty() || InFlightWriteCookie.has_value()) {
            return;
        }

        const TPendingEvent& frontEvent = PendingQueue.front();
        ++WriteCookie;
        InFlightWriteCookie = WriteCookie;

        auto writeRequest = MakeHolder<NPQ::TEvPartitionWriter::TEvWriteRequest>(WriteCookie);
        auto* partitionRequest = writeRequest->Record.MutablePartitionRequest();
        partitionRequest->SetOwnerCookie(OwnerCookie);

        auto* cmdWrite = partitionRequest->AddCmdWrite();
        cmdWrite->SetSourceId(NPQ::NSourceIdEncoding::EncodeSimple(Config.SourceId));
        cmdWrite->SetSeqNo(static_cast<i64>(frontEvent.SeqNo));
        cmdWrite->SetCreateTimeMS(static_cast<i64>(NActors::TActivationContext::Now().MilliSeconds()));
        cmdWrite->SetIgnoreQuotaDeadline(true);

        const TString serializedEvent = frontEvent.Event.SerializeAsString();
        NKikimrPQClient::TDataChunk dataChunk;
        dataChunk.SetCodec(0);
        dataChunk.SetData(serializedEvent);
        cmdWrite->SetData(dataChunk.SerializeAsString());
        cmdWrite->SetUncompressedSize(static_cast<i32>(serializedEvent.size()));

        Send(WriterActorId, writeRequest.Release());
    }

    void HandleWriteResponse(NPQ::TEvPartitionWriter::TEvWriteResponse::TPtr& ev) {
        if (ev->Sender != WriterActorId || !InFlightWriteCookie.has_value()) {
            return;
        }

        const auto& response = *ev->Get();
        if (!response.IsSuccess()) {
            LOG_WARN_S(*NActors::TlsActivationContext, NKikimrServices::SCHEME_OBJECT_EVENTS,
                "Partition write failed for " << Config.TopicPath
                << ": " << response.DumpError());
            ResetWriter();
            ScheduleReconnect();
            return;
        }

        const auto& partitionResponse = response.Record.GetPartitionResponse();
        if (partitionResponse.GetCookie() != *InFlightWriteCookie
            || partitionResponse.CmdWriteResultSize() != 1
            || PendingQueue.empty()
            || partitionResponse.GetCmdWriteResult(0).GetSeqNo() != static_cast<i64>(PendingQueue.front().SeqNo))
        {
            LOG_WARN_S(*NActors::TlsActivationContext, NKikimrServices::SCHEME_OBJECT_EVENTS,
                "Partition write response mismatch for " << Config.TopicPath);
            ResetWriter();
            ScheduleReconnect();
            return;
        }

        InFlightWriteCookie.reset();
        const ui64 deliveredSeqNo = PendingQueue.front().SeqNo;
        MaxConfirmedSeqNo = MaxConfirmedSeqNo.has_value()
            ? std::max(*MaxConfirmedSeqNo, deliveredSeqNo)
            : deliveredSeqNo;
        PendingQueue.pop_front();
        Send(Config.OwnerId, new TEvSchemeObjectEvents::TEvDelivered(deliveredSeqNo));

        FlushPendingQueue();
    }

    void HandleDisconnected(NPQ::TEvPartitionWriter::TEvDisconnected::TPtr& ev) {
        if (ev->Sender != WriterActorId) {
            return;
        }

        LOG_WARN_S(*NActors::TlsActivationContext, NKikimrServices::SCHEME_OBJECT_EVENTS,
            "Partition writer disconnected for " << Config.TopicPath);
        ResetWriter();
        ScheduleReconnect();
    }

    void ScheduleReconnect() {
        ++ReconnectCookie;
        const TDuration retryDelay = CurrentRetryDelay;
        if (CurrentRetryDelay >= Config.MaxRetryDelay / 2) {
            CurrentRetryDelay = Config.MaxRetryDelay;
        } else {
            CurrentRetryDelay = CurrentRetryDelay * 2;
        }
        Schedule(retryDelay, new NActors::TEvents::TEvWakeup(ReconnectCookie));
        Become(&TEventSenderActor::StateReconnect);
    }

    void HandleReconnectWakeup(NActors::TEvents::TEvWakeup::TPtr& ev) {
        if (ev->Get()->Tag != ReconnectCookie) {
            return;
        }
        ResolveTopic();
    }

    void ResetWriter() {
        IsReady = false;
        InFlightWriteCookie.reset();
        if (WriterActorId) {
            Send(WriterActorId, new NActors::TEvents::TEvPoisonPill());
            WriterActorId = NActors::TActorId();
        }
        OwnerCookie.clear();
    }

    void HandlePoisonPill() {
        ResetWriter();
        PassAway();
    }

    TEventSenderConfig Config;
    TDuration CurrentRetryDelay;
    bool IsReady = false;
    NActors::TActorId WriterActorId;
    TString OwnerCookie;
    std::optional<ui64> MaxConfirmedSeqNo;
    std::optional<ui64> InFlightWriteCookie;
    TDeque<TPendingEvent> PendingQueue;
    ui64 ResolveCookie = 0;
    ui64 WriteCookie = 0;
    ui64 ReconnectCookie = 0;
};

}

NActors::IActor* CreateEventSender(TEventSenderConfig config) {
    return new TEventSenderActor(std::move(config));
}

}
