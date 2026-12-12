#include "write_persistent_buffers_request_actor.h"
#include "span_utils.h"

#include <ydb/core/util/pb.h>

namespace NKikimr::NDDisk {

    TWritePersistentBuffersRequestActor::TWritePersistentBuffersRequestActor(TActorId parentId)
        : TActor(&TThis::StateFunc)
        , ParentId(parentId)
        {}

    void TWritePersistentBuffersRequestActor::Reply(ui64 cookie) {
        auto itInflight = Inflights.find(cookie);
        Y_ABORT_UNLESS(itInflight != Inflights.end());
        auto& i = itInflight->second;
        auto msg = std::make_unique<TEvWritePersistentBuffersResult>();
        for (auto& [_, inflight] : i.Inflights) {
            if (!inflight.Replied && inflight.Received) {
                inflight.Replied = true;
                auto* res = msg->Record.AddResult();
                auto* pbId = res->MutablePersistentBufferId();
                pbId->SetNodeId(inflight.NodeId);
                pbId->SetPDiskId(inflight.PDiskId);
                pbId->SetDDiskSlotId(inflight.DDiskSlotId);
                auto* res2 = res->MutableResult();
                res2->SetStatus(inflight.Status);
                res2->SetErrorReason(inflight.ErrorReason);
                res2->SetFreeSpace(inflight.FreeSpace);
                res2->SetPDiskNormalizedOccupancy(inflight.PDiskNormalizedOccupancy);
            }
        }

        Send(i.Sender, msg.release(), 0, i.Cookie);
    }

    void TWritePersistentBuffersRequestActor::ReplyAndFinish(ui64 cookie) {
        Reply(cookie);
        Inflights[cookie].Span.End();
        auto cnt = Inflights.erase(cookie);
        Y_ABORT_UNLESS(cnt == 1);
    }

    void TWritePersistentBuffersRequestActor::Timeout(TEvents::TEvWakeup::TPtr &ev) {
        ui64 cookie = ev->Get()->Tag;
        auto itInflight = Inflights.find(cookie);
        if (itInflight == Inflights.end()) {
            return;
        }
        auto& inflight = itInflight->second;

        if (inflight.Received == inflight.Inflights.size()) {
            ReplyAndFinish(cookie);
        } else {
            Reply(cookie);
        }
    }

    void TWritePersistentBuffersRequestActor::Handle(TEvInterconnect::TEvNodeDisconnected::TPtr ev) {
        const ui32 node = ev->Get()->NodeId;
        auto it = Subscriptions.find(node);
        if (it == Subscriptions.end()) {
            return;
        }
        // Interconnect echoes the last subscription cookie on session loss, or the write's own
        // cookie if the proxy dropped it. Part cookies increase in send order, so later writes
        // to the same node may still complete on a replacement session.
        const ui64 lastPartCookie = ev->Cookie;
        const auto& subscription = it->second;
        while (!subscription.PendingParts.empty() && *subscription.PendingParts.begin() <= lastPartCookie) {
            CompletePart(*subscription.PendingParts.begin(), NKikimrBlobStorage::NDDisk::TReplyStatus::ERROR,
                TStringBuilder() << "Node " << node << " disconnected", -1, -1);
        }
        if (subscription.LastPartCookie == lastPartCookie) {
            Subscriptions.erase(it);
        }
    }

    void TWritePersistentBuffersRequestActor::Handle(TEvents::TEvUndelivered::TPtr ev) {
        // Only parts are sent with delivery tracking, so the cookie identifies the part. Events aren't
        // filtered by source type: when the actor system has no Interconnect proxy for the destination
        // node, it reports the session subscription wrapper instead of TEvWritePersistentBuffer.
        const auto* msg = ev->Get();
        TStringBuf reason;
        if (msg->Reason == TEvents::TEvUndelivered::Disconnected) {
            reason = "node disconnected";
        } else if (msg->SourceType == TEvWritePersistentBuffer::EventType) {
            reason = "no such PersistentBuffer";
        } else {
            reason = "no route to the node";
        }
        CompletePart(ev->Cookie, NKikimrBlobStorage::NDDisk::TReplyStatus::ERROR,
            TStringBuilder() << "PersistentBuffer write was not delivered: " << reason, -1, -1);
    }

    void TWritePersistentBuffersRequestActor::CompletePart(
        ui64 partCookie,
        NKikimrBlobStorage::NDDisk::TReplyStatus::E status,
        TString errorReason,
        double freeSpace,
        double pdiskNormalizedOccupancy)
    {
        auto itCookie = InflightParts.find(partCookie);
        if (itCookie == InflightParts.end()) {
            // The part was already completed. A lost session reports a part through both
            // TEvUndelivered and TEvNodeDisconnected. TEvNodeDisconnected reports the end of one
            // session, while a result may come through a newer one.
            return;
        }
        auto cookie = itCookie->second;
        InflightParts.erase(itCookie);
        auto itInflight = Inflights.find(cookie);
        Y_ABORT_UNLESS(itInflight != Inflights.end());
        auto& i = itInflight->second;

        auto itInflight2 = i.Inflights.find(partCookie);
        Y_ABORT_UNLESS(itInflight2 != i.Inflights.end());
        auto& inflight = itInflight2->second;
        if (auto node = Subscriptions.find(inflight.NodeId); node != Subscriptions.end()) {
            node->second.PendingParts.erase(partCookie);
        }
        inflight.Status = status;
        inflight.ErrorReason = std::move(errorReason);
        inflight.FreeSpace = freeSpace;
        inflight.PDiskNormalizedOccupancy = pdiskNormalizedOccupancy;
        // A part leaves InflightParts when it's received.
        Y_ABORT_UNLESS(!inflight.Received);
        inflight.Received = true;
        i.Received++;
        if (i.Received == i.Inflights.size()) {
            ReplyAndFinish(cookie);
        }
    }

    void TWritePersistentBuffersRequestActor::Handle(TEvWritePersistentBufferResult::TPtr ev) {
        const auto& record = ev->Get()->Record;
        CompletePart(ev->Cookie, record.GetStatus(), record.GetErrorReason(), record.GetFreeSpace(),
            record.GetPDiskNormalizedOccupancy());
    }

    void TWritePersistentBuffersRequestActor::Handle(TEvReadPersistentBufferResult::TPtr ev) {
        auto cookie = ev->Cookie;
        auto it = ReadInflights.find(cookie);
        Y_ABORT_UNLESS(it != ReadInflights.end());
        auto& inflight = it->second;
        auto& record = ev->Get()->Record;

        if (record.GetStatus() != NKikimrBlobStorage::NDDisk::TReplyStatus::OK) {
            auto msg = std::make_unique<TEvWritePersistentBuffersResult>();
            for (auto& pb : inflight.PersistentBufferIds) {
                auto* res = msg->Record.AddResult();
                auto* pbId = res->MutablePersistentBufferId();
                pbId->SetNodeId(std::get<0>(pb));
                pbId->SetPDiskId(std::get<1>(pb));
                pbId->SetDDiskSlotId(std::get<2>(pb));
                auto* res2 = res->MutableResult();
                // A failed source read did not attempt any of these destination writes.
                using TStatus = NKikimrBlobStorage::NDDisk::TReplyStatus;
                res2->SetStatus(record.GetStatus() == TStatus::BROKEN ? TStatus::ERROR : record.GetStatus());
                res2->SetErrorReason(record.GetErrorReason());
                res2->SetFreeSpace(-1);
                res2->SetPDiskNormalizedOccupancy(-1);
            }
            Send(inflight.Sender, msg.release(), 0, inflight.Cookie);

            ReadInflights.erase(it);
            return;
        }

        const auto payloadId = record.GetReadResult().GetPayloadId();

        TRope payload = ev->Get()->GetPayload(payloadId);

        NDDisk::TQueryCredentials creds = NDDisk::TQueryCredentials::ForInternal(
            inflight.TabletId,
            inflight.TabletGeneration,
            std::nullopt,
            inflight.DirectBlockGroupIndex);
        const NDDisk::TBlockSelector selector{record.GetVChunkIndex(), record.GetOffsetInBytes(), record.GetSizeInBytes()};

        auto msg = std::make_unique<TEvWritePersistentBuffers>(creds, selector, inflight.Lsn, NDDisk::TWriteInstruction(0),
            inflight.PersistentBufferIds, inflight.Timeout);
        msg->AddPayload(TRope(payload));
        // Forward the checksums persisted on the source record. Successful writes always store them,
        // so a successful source read returns exactly one checksum per aligned block. Without this,
        // TEvReadThenWritePersistentBuffers would re-replicate a record that the destination would
        // then reject as a checksum-less write.
        msg->Record.MutableChecksums()->CopyFrom(record.GetChecksums());
        auto h = std::make_unique<IEventHandle>(SelfId(), inflight.Sender, msg.release(), 0, inflight.Cookie);
        // Keep the request represented in actor-owned state across the read-to-write
        // transition, so poison cannot overtake a queued fan-out self-message.
        Handle(TEvWritePersistentBuffers::TPtr(static_cast<TEventHandle<TEvWritePersistentBuffers>*>(h.release())));

        ReadInflights.erase(it);
    }

    void TWritePersistentBuffersRequestActor::Handle(TEvReadThenWritePersistentBuffers::TPtr ev) {
        auto cookie = NextCookie++;
        const auto& record = ev->Get()->Record;
        TQueryCredentials recordCreds(record.GetCredentials());
        TQueryCredentials creds = TQueryCredentials::ForInternal(
            recordCreds.TabletId,
            recordCreds.Generation,
            std::nullopt,
            recordCreds.DirectBlockGroupIndex);
        auto requestGeneration = record.GetGeneration();
        auto lsn = record.GetLsn();
        auto timeout = record.GetReplyTimeoutMicroseconds();

        auto [it, inserted] = ReadInflights.try_emplace(cookie, TReadInflight{
            .Sender = ev->Sender,
            .Cookie = ev->Cookie,
            .TabletId = creds.TabletId,
            .TabletGeneration = creds.Generation,
            .DirectBlockGroupIndex = creds.DirectBlockGroupIndex,
            .RequestGeneration = requestGeneration,
            .Lsn = lsn,
            .Timeout = timeout,
        });
        Y_ABORT_UNLESS(inserted);
        for (auto& pbId : record.GetPersistentBufferIds()) {
            it->second.PersistentBufferIds.emplace_back(pbId.GetNodeId(), pbId.GetPDiskId(), pbId.GetDDiskSlotId());
        }

        auto msg = std::make_unique<TEvReadPersistentBuffer>();
        creds.SerializeForRequest(msg->Record.MutableCredentials());
        msg->Record.SetLsn(lsn);
        msg->Record.SetGeneration(requestGeneration);
        NDDisk::TReadInstruction(true).Serialize(msg->Record.MutableInstruction());

        auto h = std::make_unique<IEventHandle>(ParentId, SelfId(), msg.release(), 0, cookie);
        TActivationContext::Send(h.release());
    }

    void TWritePersistentBuffersRequestActor::Handle(TEvWritePersistentBuffers::TPtr ev) {
        auto cookie = NextCookie++;
        auto span = NWilson::TSpan(TWilson::DDiskTopLevel, std::move(ev->TraceId), "DDisk.WritePersistentBuffers",
            NWilson::EFlags::NONE, TActivationContext::ActorSystem());
        NPrivate::AddMessageWaitAttributes(span);
        auto [it, inserted] = Inflights.try_emplace(cookie, TInflight{
            .Sender = ev->Sender,
            .Cookie = ev->Cookie,
            .Span = std::move(span),
        });

        Y_ABORT_UNLESS(inserted);
        const auto& record = ev->Get()->Record;
        TQueryCredentials recordCreds(record.GetCredentials());
        TQueryCredentials creds = TQueryCredentials::ForInternal(
            recordCreds.TabletId,
            recordCreds.Generation,
            std::nullopt,
            recordCreds.DirectBlockGroupIndex);
        const TBlockSelector selector(record.GetSelector());
        const ui64 lsn = record.GetLsn();
        const TWriteInstruction instr(record.GetInstruction());
        TRope payload;
        if (instr.PayloadId) {
            payload = ev->Get()->GetPayload(*instr.PayloadId);
        }

        std::vector<ui64> invalidPartCookies;
        for (auto& pbId : record.GetPersistentBufferIds()) {
            auto partCookie = NextCookie++;
            auto [_, inserted2] = InflightParts.try_emplace(partCookie, cookie);
            Y_ABORT_UNLESS(inserted2);

            auto [__, inserted3] = it->second.Inflights.try_emplace(partCookie, TInflight::TPersistentBufferInflight{
                pbId.GetNodeId(),
                pbId.GetPDiskId(),
                pbId.GetDDiskSlotId(),
                false,
                false,
                NKikimrBlobStorage::NDDisk::TReplyStatus::UNKNOWN,
                "",
                -1,
                -1,
            });
            Y_ABORT_UNLESS(inserted3);

            if (pbId.GetNodeId() > TActorId::MaxNodeId) {
                invalidPartCookies.push_back(partCookie);
                continue;
            }

            auto msg = std::make_unique<TEvWritePersistentBuffer>(creds, selector, lsn, NDDisk::TWriteInstruction(0));
            msg->AddPayload(TRope(payload));
            msg->Record.MutableChecksums()->CopyFrom(record.GetChecksums());
            auto pbServiceId = MakeBlobStoragePersistentBufferId(pbId.GetNodeId(), pbId.GetPDiskId(), pbId.GetDDiskSlotId());
            // Session subscription doesn't cover a local destination or a missing actor on a
            // connected node, so delivery is tracked too. FlagGenerateUnsureUndelivered stays
            // unset: TEvUndelivered then always means that the destination didn't get the write.
            auto h = std::make_unique<IEventHandle>(pbServiceId, SelfId(), msg.release(),
                IEventHandle::FlagSubscribeOnSession | IEventHandle::FlagTrackDelivery, partCookie);
            const bool sent = TActivationContext::Send(std::move(h));
            const ui32 node = pbServiceId.NodeId();
            if (sent && node && node != SelfId().NodeId()) {
                auto& subscription = Subscriptions[node];
                subscription.LastPartCookie = partCookie;
                subscription.PendingParts.emplace_hint(subscription.PendingParts.end(), partCookie);
            }
        }
        // Register all siblings before completing a part because the last completion erases the request.
        for (ui64 partCookie : invalidPartCookies) {
            CompletePart(partCookie, NKikimrBlobStorage::NDDisk::TReplyStatus::ERROR,
                "Invalid PersistentBuffer node id", -1, -1);
        }
        Schedule(TDuration::MicroSeconds(record.GetReplyTimeoutMicroseconds()), new TEvents::TEvWakeup(cookie));
    }

    void TWritePersistentBuffersRequestActor::PassAway() {
        static constexpr TStringBuf StoppingReason = "PersistentBuffer is stopping";
        for (const auto& [_, inflight] : ReadInflights) {
            auto msg = std::make_unique<TEvWritePersistentBuffersResult>();
            for (const auto& [nodeId, pdiskId, ddiskSlotId] : inflight.PersistentBufferIds) {
                auto* res = msg->Record.AddResult();
                auto* pbId = res->MutablePersistentBufferId();
                pbId->SetNodeId(nodeId);
                pbId->SetPDiskId(pdiskId);
                pbId->SetDDiskSlotId(ddiskSlotId);
                auto* result = res->MutableResult();
                result->SetStatus(NKikimrBlobStorage::NDDisk::TReplyStatus::SESSION_MISMATCH);
                result->SetErrorReason(TString(StoppingReason));
                result->SetFreeSpace(-1);
                result->SetPDiskNormalizedOccupancy(-1);
            }
            Send(inflight.Sender, msg.release(), 0, inflight.Cookie);
        }
        ReadInflights.clear();

        while (!Inflights.empty()) {
            auto& [cookie, i] = *Inflights.begin();
            for (auto& [partCookie, inflight] : i.Inflights) {
                if (!inflight.Received) {
                    inflight.Status = NKikimrBlobStorage::NDDisk::TReplyStatus::SESSION_MISMATCH;
                    inflight.ErrorReason = StoppingReason;
                    inflight.Received = true;
                    ++i.Received;
                    InflightParts.erase(partCookie);
                }
            }
            ReplyAndFinish(cookie);
        }
        for (const auto& [node, _] : Subscriptions) {
            Send(TActivationContext::InterconnectProxy(node), new TEvents::TEvUnsubscribe());
        }
        TActor::PassAway();
    }

    STFUNC(TWritePersistentBuffersRequestActor::StateFunc) {
        STRICT_STFUNC_BODY(
            hFunc(TEvReadPersistentBufferResult, Handle)
            hFunc(TEvWritePersistentBufferResult, Handle)
            hFunc(TEvWritePersistentBuffers, Handle)
            hFunc(TEvReadThenWritePersistentBuffers, Handle)
            hFunc(TEvents::TEvWakeup, Timeout)
            hFunc(TEvInterconnect::TEvNodeDisconnected, Handle)
            hFunc(TEvents::TEvUndelivered, Handle)

            cFunc(TEvents::TSystem::Poison, PassAway)
            IgnoreFunc(TEvInterconnect::TEvNodeConnected)
        )
    }

} // NKikimr::NDDisk
