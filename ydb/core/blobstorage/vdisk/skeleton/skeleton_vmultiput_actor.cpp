#include "skeleton_vmultiput_actor.h"

#include <ydb/core/blobstorage/vdisk/common/vdisk_response.h>
#include <ydb/core/blobstorage/base/batched_vec.h>

namespace NKikimr {

    TMultiPutReply::TMultiPutReply(TEvBlobStorage::TEvVMultiPut::TPtr& ev, TOutOfSpaceStatus oosStatus,
            TActorIDPtr skeletonFrontIDPtr, ::NMonitoring::TDynamicCounters::TCounterPtr counter, ui64 incarnationGuid)
        : Items(ev->Get()->Record.ItemsSize())
        , Event(ev)
        , OOSStatus(oosStatus)
        , SkeletonFrontIDPtr(std::move(skeletonFrontIDPtr))
        , Counter(std::move(counter))
        , IncarnationGuid(incarnationGuid)
    {}

    void TMultiPutReply::Send(const TActorContext& ctx, const TVDiskContextPtr& vCtx) {
        NKikimrBlobStorage::TEvVMultiPut &vMultiPutRecord = Event->Get()->Record;
        TVDiskID vdisk = VDiskIDFromVDiskID(vMultiPutRecord.GetVDiskID());

        ui64 cookieValue;
        ui64 *cookie = nullptr;
        if (vMultiPutRecord.HasCookie()) {
            cookieValue = vMultiPutRecord.GetCookie();
            cookie = &cookieValue;
        }

        TInstant now = TAppData::TimeProvider->Now();
        NKikimrBlobStorage::EPutHandleClass handleClass = vMultiPutRecord.GetHandleClass();
        const NVDiskMon::TLtcHistoPtr &histoPtr = vCtx->Histograms.GetHistogram(handleClass);
        ui64 bufferSizeBytes = Event->Get()->GetBufferBytes();
        std::unique_ptr<TEvBlobStorage::TEvVMultiPutResult> vMultiPutResult =
            std::make_unique<TEvBlobStorage::TEvVMultiPutResult>(NKikimrProto::OK, vdisk, cookie, now,
                Event->Get()->GetCachedByteSize(), &vMultiPutRecord, SkeletonFrontIDPtr, Counter, histoPtr,
                bufferSizeBytes, IncarnationGuid, TString());

        for (ui64 idx = 0; idx < Items.size(); ++idx) {
            const NKikimrBlobStorage::TVMultiPutItem& item = vMultiPutRecord.GetItems(idx);
            const TItem& result = Items[idx];
            ui64 itemCookie = item.GetCookie();
            vMultiPutResult->AddVPutResult(result.Status, result.ErrorReason, LogoBlobIDFromLogoBlobID(item.GetBlobID()),
                item.HasCookie() ? &itemCookie : nullptr, 0, result.WrittenBeyondBarrier);
        }

        vMultiPutResult->Record.SetStatusFlags(OOSStatus.Flags);

        SendVDiskResponse(ctx, Event->Sender, vMultiPutResult.release(), Event->Cookie, vCtx, handleClass);
    }

    namespace NPrivate {
        class TBufferVMultiPutActor : public TActorBootstrapped<TBufferVMultiPutActor> {
            TActorId LeaderId;
            std::unique_ptr<TMultiPutReply> Reply;
            TVDiskContextPtr VCtx;
            size_t ReceivedResults = 0;

        public:
            TBufferVMultiPutActor(TActorId leaderId, std::unique_ptr<TMultiPutReply> reply, TVDiskContextPtr vCtx)
                : LeaderId(leaderId)
                , Reply(std::move(reply))
                , VCtx(std::move(vCtx))
            {}

            void Bootstrap() {
                for (TMultiPutReply::TItem& item : Reply->Items) {
                    if (item.Status != NKikimrProto::OK) {
                        item.Received = true;
                        ++ReceivedResults;
                    }
                }
                Become(&TThis::StateWait);
            }

        private:
            void Handle(TEvVMultiPutItemResult::TPtr& ev, const TActorContext& ctx) {
                TEvVMultiPutItemResult& msg = *ev->Get();
                ui64 idx = msg.ItemIdx;
                Y_VERIFY_S(idx < Reply->Items.size(), VCtx->VDiskLogPrefix << " itemIdx# " << idx);
                TLogoBlobID blobId = LogoBlobIDFromLogoBlobID(Reply->Event->Get()->Record.GetItems(idx).GetBlobID());
                TMultiPutReply::TItem& item = Reply->Items[idx];
                Y_VERIFY_S(blobId == msg.BlobId && !item.Received, VCtx->VDiskLogPrefix << " itemIdx# " << idx
                    << " expected# " << blobId << " got# " << msg.BlobId << " received# " << item.Received);
                item.Received = true;
                item.Status = msg.Status;
                item.ErrorReason = std::move(msg.ErrorReason);
                item.WrittenBeyondBarrier = msg.WrittenBeyondBarrier;

                if (++ReceivedResults == Reply->Items.size()) {
                    Reply->Send(ctx, VCtx);
                    PassAway();
                }
            }

            void PassAway() override {
                TActivationContext::Send(IEventHandle::Create(TEvents::TSystem::ActorDied, 0, LeaderId, SelfId(), nullptr, 0));
                TActorBootstrapped::PassAway();
            }

            STRICT_STFUNC(StateWait,
                HFunc(TEvVMultiPutItemResult, Handle);
                cFunc(TEvents::TSystem::Poison, PassAway);
            )
        };

    } // NPrivate

    IActor* CreateSkeletonVMultiPutActor(TActorId leaderId, std::unique_ptr<TMultiPutReply> reply, TVDiskContextPtr vCtx) {
        return new NPrivate::TBufferVMultiPutActor(leaderId, std::move(reply), std::move(vCtx));
    }

} // NKikimr
