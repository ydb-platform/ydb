#pragma once

#include <ydb/core/blobstorage/vdisk/common/vdisk_query_result.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_response.h>

namespace NKikimr {

    class TDonorQueryActor : public TActorBootstrapped<TDonorQueryActor> {
        std::unique_ptr<TEvBlobStorage::TEvVGet> Query;
        const TActorId Sender;
        const ui64 Cookie;
        std::unique_ptr<TEvBlobStorage::TEvVGetResult> Result;
        TActorId ParentId;
        std::deque<std::pair<TVDiskID, TDonorQueueActors>> Donors;
        TDynBitMap UnresolvedItems;
        TIntrusivePtr<TVDiskContext> VCtx;

    public:
        TDonorQueryActor(TEvBlobStorage::TEvEnrichNotYet& msg, std::deque<std::pair<TVDiskID, TDonorQueueActors>> donors, const TIntrusivePtr<TVDiskContext>& vCtx)
            : Query(msg.Query->Release().Release())
            , Sender(msg.Query->Sender)
            , Cookie(msg.Query->Cookie)
            , Result(std::move(msg.Result))
            , Donors(std::move(donors))
            , VCtx(vCtx)
        {
            Y_ABORT_UNLESS(!Query->Record.HasRangeQuery());
        }

        void Bootstrap(const TActorId& parentId) {
            ParentId = parentId;
            Become(&TThis::StateFunc);
            YDB_LOG_DEBUG_COMP(NKikimrServices::BS_VDISK_GET, "Starting Donor-mode query",
                {"selfId", SelfId()});

            const auto& result = Result->Record;
            UnresolvedItems.Reserve(result.ResultSize());
            for (size_t i = 0; i < result.ResultSize(); ++i) {
                UnresolvedItems[i] = result.GetResult(i).GetStatus() == NKikimrProto::NOT_YET;
            }

            Step();
        }

        void Step() {
            if (Donors.empty()) {
                return PassAway();
            }

            auto [vdiskId, actors] = Donors.back();
            Donors.pop_back();

            // we use AsyncRead priority as we are going to use the replication queue for the VDisk; also this doesn't
            // matter too much as this is the only point of access to that disk
            const auto& record = Query->Record;
            const auto fun = record.GetIndexOnly()
                ? &TEvBlobStorage::TEvVGet::CreateExtremeIndexQuery
                : &TEvBlobStorage::TEvVGet::CreateExtremeDataQuery;
            const auto flags = record.GetShowInternals()
                ? TEvBlobStorage::TEvVGet::EFlags::ShowInternals
                : TEvBlobStorage::TEvVGet::EFlags::None;
            const auto handleClass = record.GetHandleClass() == NKikimrBlobStorage::EGetHandleClass::FastRead
                ? NKikimrBlobStorage::EGetHandleClass::FastRead
                : NKikimrBlobStorage::EGetHandleClass::AsyncRead;
            const auto queueActorId = record.GetHandleClass() == NKikimrBlobStorage::EGetHandleClass::FastRead
                ? actors.FastReadQueueActorId
                : actors.AsyncReadQueueActorId;
            auto query = fun(vdiskId, TInstant::Max(), handleClass, flags, {}, {}, std::nullopt);

            bool action = false;
            Y_FOR_EACH_BIT(i, UnresolvedItems) {
                const auto& r = Result->Record.GetResult(i);
                const ui64 cookie = i;
                query->AddExtremeQuery(LogoBlobIDFromLogoBlobID(r.GetBlobID()), r.GetShift(), r.GetSize(), &cookie);
                action = true;
            }

            if (action) {
                YDB_LOG_DEBUG_COMP(NKikimrServices::BS_VDISK_GET, "Sending",
                    {"selfId", SelfId()},
                    {"query", query->ToString()},
                    {"queueActorId", queueActorId});
                Send(queueActorId, query.release(), IEventHandle::FlagTrackDelivery);
            } else {
                PassAway();
            }
        }

        void Handle(TEvBlobStorage::TEvVGetResult::TPtr ev) {
            YDB_LOG_DEBUG_COMP(NKikimrServices::BS_VDISK_GET, "Received",
                {"selfId", SelfId()},
                {"event", ev->Get()->ToString()});
            auto& result = Result->Record;
            for (const auto& item : ev->Get()->Record.GetResult()) {
                const ui64 index = item.GetCookie();
                if (!item.HasCookie() || index >= result.ResultSize() || !UnresolvedItems.Get(index)) {
                    continue;
                }

                auto *res = result.MutableResult(index);
                if (LogoBlobIDFromLogoBlobID(item.GetBlobID()) != LogoBlobIDFromLogoBlobID(res->GetBlobID()) ||
                        !ev->Get()->IsPayloadIdValid(item)) {
                    continue;
                }

                if (item.GetStatus() == NKikimrProto::OK) {
                    const bool keep = res->GetKeep();
                    const bool doNotKeep = res->GetDoNotKeep();
                    std::optional<ui64> cookie = res->HasCookie() ? std::make_optional(res->GetCookie()) : std::nullopt;
                    res->CopyFrom(item);
                    MergeVGetKeepFlags(*res, keep, doNotKeep);
                    res->ClearPayload();
                    if (ev->Get()->HasBlob(item)) {
                        Result->SetBlobData(*res, ev->Get()->GetBlobData(item));
                    }
                    if (cookie) { // retain original cookie
                        res->SetCookie(*cookie);
                    } else {
                        res->ClearCookie();
                    }

                    UnresolvedItems[index] = false;
                } else {
                    MergeVGetKeepFlags(*res, item.GetKeep(), item.GetDoNotKeep());
                }
            }
            Step();
        }

        void PassAway() override {
            YDB_LOG_DEBUG_COMP(NKikimrServices::BS_VDISK_GET, "Finished query",
                {"selfId", SelfId()});
            Send(ParentId, NActors::NewEvent<TEvents::TEvGone>());
            SendVDiskResponse(TActivationContext::AsActorContext(), Sender, Result.release(), Cookie, VCtx, Query->Record.GetHandleClass());
            TActorBootstrapped::PassAway();
        }

        STRICT_STFUNC(StateFunc,
            hFunc(TEvBlobStorage::TEvVGetResult, Handle);
            cFunc(TEvents::TSystem::Undelivered, Step);
            cFunc(TEvents::TSystem::Poison, PassAway);
        )
    };

} // NKikimr
