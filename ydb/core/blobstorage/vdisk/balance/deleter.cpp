#include "defs.h"
#include "utils.h"

#include <ydb/core/blobstorage/base/vdisk_sync_common.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_queues.h>
#include <ydb/core/blobstorage/vdisk/hullop/blobstorage_hulllog.h>
#include <ydb/core/blobstorage/vdisk/synclog/blobstorage_synclog_public_events.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_private_events.h>


#define YDB_LOG_THIS_FILE_COMPONENT BS_VDISK_BALANCING

namespace NKikimr {
namespace NBalancing {

namespace {
    struct TPartOnMain {
        TLogoBlobID Key;
        bool HasOnMain;
    };

    class TPartsRequester {
    private:
        const TActorId NotifyId;
        TVector<TLogoBlobID> Parts;
        TReplQuoter::TPtr Quoter;
        NMonitoring::TDynamicCounters::TCounterPtr QuoterThrottledCounter;
        TIntrusivePtr<TBlobStorageGroupInfo> GInfo;
        TQueueActorMapPtr QueueActorMapPtr;
        NMonGroup::TBalancingGroup& MonGroup;
        TIntrusivePtr<TVDiskContext> VCtx;

        TVector<TPartOnMain> Result;
        ui32 RequestsSent = 0;
        ui32 Responses = 0;
    public:

        TPartsRequester(TActorId notifyId, TVector<TLogoBlobID>&& parts, TReplQuoter::TPtr quoter, NMonitoring::TDynamicCounters::TCounterPtr quoterThrottledCounter, TIntrusivePtr<TBlobStorageGroupInfo> gInfo, TQueueActorMapPtr queueActorMapPtr, NMonGroup::TBalancingGroup& monGroup, TIntrusivePtr<TVDiskContext> vCtx)
            : NotifyId(notifyId)
            , Parts(std::move(parts))
            , Quoter(quoter)
            , QuoterThrottledCounter(quoterThrottledCounter)
            , GInfo(gInfo)
            , QueueActorMapPtr(queueActorMapPtr)
            , MonGroup(monGroup)
            , VCtx(std::move(vCtx))
            , Result(Parts.size())
        {
        }

        void SendRequestsToCheckPartsOnMain(const TActorId& selfId) {
            THashMap<TVDiskID, std::unique_ptr<TEvBlobStorage::TEvVGet>> vDiskToQueries;

            for (ui64 i = 0; i < Parts.size(); ++i) {
                auto key = Parts[i];
                Result[i] = TPartOnMain{
                    .Key=key,
                    .HasOnMain=false
                };

                auto vDiskId = GetMainReplicaVDiskId(*GInfo, key);

                auto& ev = vDiskToQueries[vDiskId];
                if (!ev) {
                    ev = TEvBlobStorage::TEvVGet::CreateExtremeIndexQuery(
                        vDiskId, TInstant::Max(), NKikimrBlobStorage::EGetHandleClass::AsyncRead,
                        TEvBlobStorage::TEvVGet::EFlags::None, 0
                    );
                }

                ev->AddExtremeQuery(key.FullID(), 0, 0, &i);
                ++MonGroup.CandidatesToDeleteAskedFromMain();
            }

            for (auto& [vDiskId, ev]: vDiskToQueries) {
                ui32 msgSize = ev->CalculateSerializedSize();
                TReplQuoter::QuoteMessage(
                    Quoter,
                    IEventHandle::CreateUnique(QueueActorMapPtr->at(TVDiskIdShort(vDiskId)), selfId, ev.release()),
                    msgSize,
                    0,
                    QuoterThrottledCounter
                );
                ++RequestsSent;
            }
        }

        void Handle(TEvBlobStorage::TEvVGetResult::TPtr ev) {
            ++Responses;
            const auto& msg = ev->Get()->Record;
            if (msg.GetStatus() != NKikimrProto::EReplyStatus::OK) {
                return;
            }

            for (const auto& res: msg.GetResult()) {
                const ui64 i = res.GetCookie();
                const TLogoBlobID id = LogoBlobIDFromLogoBlobID(res.GetBlobID());
                if (i >= Result.size() || id != Result[i].Key.FullID()) {
                    // only an item answering the query sent with its cookie may confirm a part; otherwise the part
                    // stays on this handoff
                    YDB_LOG_ERROR(VDISKP(VCtx, "Ignoring unexpected result item from main replica"),
                        {"marker", "BSVB34"},
                        {"cookie", i},
                        {"logoBlobID", id},
                        {"parts", Result.size()});
                    continue;
                }
                for (ui32 partId: res.GetParts()) {
                    if (partId == Result[i].Key.PartId()) {
                        Result[i].HasOnMain = true;
                    }
                }
                ++MonGroup.CandidatesToDeleteAskedFromMainResponse();
            }
        }

        ui32 GetPartsSize() const {
            return Parts.size();
        }

        bool IsDone() const {
            return Responses == RequestsSent;
        }

        const TVector<TPartOnMain>& GetResult() const {
            return Result;
        }
    };

    class TPartsDeleter {
    private:
        std::shared_ptr<TBalancingCtx> Ctx;
        TIntrusivePtr<TBlobStorageGroupInfo> GInfo;
        ui32 OrderId = 0;

        ui32 RequestsSent = 0;
        ui32 Responses = 0;
    public:
        TPartsDeleter(std::shared_ptr<TBalancingCtx> ctx, TIntrusivePtr<TBlobStorageGroupInfo> gInfo)
            : Ctx(ctx)
            , GInfo(gInfo)
        {}

        void DeleteParts(TActorId selfId, const TVector<TPartOnMain>& parts) {
            for (const auto& part: parts) {
                if (part.HasOnMain) {
                    DeleteLocal(selfId, part.Key);
                }
            }
        }

        void DeleteLocal(TActorId selfId, const TLogoBlobID& key) {
            TLogoBlobID keyWithoutPartId(key, 0);

            TIngress ingress;
            ingress.DeleteHandoff(&GInfo->GetTopology(), Ctx->VCtx->ShortSelfVDisk, key);

            YDB_LOG_DEBUG(VDISKP(Ctx->VCtx, "Deleting local"),
                {"marker", "BSVB20"},
                {"logoBlobID", key},
                {"ingress", ingress.ToString(&GInfo->GetTopology(), Ctx->VCtx->ShortSelfVDisk, keyWithoutPartId)});

            TlsActivationContext->Send(
                IEventHandle::Create(Ctx->SkeletonId, selfId, NActors::NewEvent<TEvDelLogoBlobDataSyncLog>(keyWithoutPartId, ingress, OrderId++)));

            ++Ctx->MonGroup.MarkedReadyToDelete();
            Ctx->MonGroup.MarkedReadyToDeleteBytes() += GInfo->GetTopology().GType.PartSize(key);
            ++RequestsSent;
        }

        void Handle(TEvDelLogoBlobDataSyncLogResult::TPtr ev) {
            ++Responses;
            ++Ctx->MonGroup.MarkedReadyToDeleteResponse();
            Ctx->MonGroup.MarkedReadyToDeleteWithResponseBytes() += GInfo->GetTopology().GType.PartSize(ev->Get()->Id);
            YDB_LOG_INFO(VDISKP(Ctx->VCtx, "Received handoff deletion response"),
                {"marker", "BSVB21"},
                {"logoBlobID", ev->Get()->Id});
        }

        bool IsDone() const {
            return Responses == RequestsSent;
        }
    };


    class TDeleter : public TActorBootstrapped<TDeleter> {
        TActorId NotifyId;
        std::shared_ptr<TBalancingCtx> Ctx;
        TIntrusivePtr<TBlobStorageGroupInfo> GInfo;
        TPartsRequester PartsRequester;
        TPartsDeleter PartsDeleter;

        ///////////////////////////////////////////////////////////////////////////////////////////
        //  RequestState
        ///////////////////////////////////////////////////////////////////////////////////////////

        void SendRequestsToCheckPartsOnMain() {
            Become(&TThis::RequestState);

            YDB_LOG_INFO(VDISKP(Ctx->VCtx, "SendRequestsToCheckPartsOnMain"),
                {"marker", "BSVB22"},
                {"parts", PartsRequester.GetPartsSize()});

            if (PartsRequester.GetPartsSize() == 0) {
                YDB_LOG_DEBUG(VDISKP(Ctx->VCtx, "Nothing to request. PassAway"),
                    {"marker", "BSVB23"});
                PassAway();
                return;
            }

            PartsRequester.SendRequestsToCheckPartsOnMain(SelfId());

            Schedule(Ctx->Cfg.RequestBlobsOnMainTimeout, NActors::NewEvent<NActors::TEvents::TEvWakeup>(REQUEST_TIMEOUT_TAG)); // read timeout
        }

        void Handle(TEvBlobStorage::TEvVGetResult::TPtr ev) {
            PartsRequester.Handle(ev);
            if (PartsRequester.IsDone()) {
                DeleteLocalParts();
            }
        }

        void TimeoutRequest(NActors::TEvents::TEvWakeup::TPtr ev) {
            if (ev->Get()->Tag != REQUEST_TIMEOUT_TAG) {
                return;
            }
            YDB_LOG_DEBUG(VDISKP(Ctx->VCtx, "CandidatesToDeleteAskFromMainBatchTimeout"),
                {"marker", "BSVB24"});
            Ctx->MonGroup.CandidatesToDeleteAskFromMainBatchTimeout()++;
            DeleteLocalParts();
        }

        STRICT_STFUNC(RequestState,
            hFunc(TEvBlobStorage::TEvVGetResult, Handle)
            hFunc(NActors::TEvents::TEvWakeup, TimeoutRequest)

            hFunc(TEvVGenerationChange, Handle)
            cFunc(NActors::TEvents::TEvPoison::EventType, PassAway)
        );


        ///////////////////////////////////////////////////////////////////////////////////////////
        //  DeleteState
        ///////////////////////////////////////////////////////////////////////////////////////////

        ui32 CheckPartsOnMain() {
            TVector<TLogoBlobID> partsNotOnMain;
            for (const auto& part: PartsRequester.GetResult()) {
                if (!part.HasOnMain) {
                    partsNotOnMain.push_back(part.Key);
                }
            }

            if (!partsNotOnMain.empty()) {
                YDB_LOG_INFO(VDISKP(Ctx->VCtx, "Send TEvBalancingSendPartsOnMain"),
                    {"marker", "BSVB29"});
                Send(NotifyId, NActors::NewEvent<TEvBalancingSendPartsOnMain>(std::move(partsNotOnMain)));
            }

            ui32 partsOnMain = PartsRequester.GetResult().size() - partsNotOnMain.size();
            YDB_LOG_INFO(VDISKP(Ctx->VCtx, "DeleteLocalParts"),
                {"marker", "BSVB30"},
                {"parts", PartsRequester.GetResult().size()},
                {"partsOnMain", partsOnMain});

            return partsOnMain;
        }

        void DeleteLocalParts() {
            Become(&TThis::DeleteState);

            if (CheckPartsOnMain() == 0 || !GInfo->IsInNormalState()) {
                YDB_LOG_DEBUG(VDISKP(Ctx->VCtx, "Nothing to delete. PassAway"),
                    {"marker", "BSVB25"});
                PassAway();
                return;
            }

            PartsDeleter.DeleteParts(SelfId(), PartsRequester.GetResult());

            Schedule(Ctx->Cfg.DeleteBatchTimeout, NActors::NewEvent<NActors::TEvents::TEvWakeup>(DELETE_TIMEOUT_TAG)); // delete timeout
        }

        void HandleDelLogoBlobResult(TEvDelLogoBlobDataSyncLogResult::TPtr ev) {
            PartsDeleter.Handle(ev);
            if (PartsDeleter.IsDone()) {
                YDB_LOG_INFO(VDISKP(Ctx->VCtx, "DeleteLocalParts done"),
                    {"marker", "BSVB27"});
                PassAway();
            }
        }

        void TimeoutDelete(NActors::TEvents::TEvWakeup::TPtr ev) {
            if (ev->Get()->Tag != DELETE_TIMEOUT_TAG) {
                return;
            }
            YDB_LOG_INFO(VDISKP(Ctx->VCtx, "MarkReadyBatchTimeout"),
                {"marker", "BSVB31"});
            Ctx->MonGroup.MarkReadyBatchTimeout()++;
            PassAway();
        }

        void PassAway() override {
            Send(NotifyId, NActors::NewEvent<NActors::TEvents::TEvCompleted>());
            YDB_LOG_INFO(VDISKP(Ctx->VCtx, "TDeleter::PassAway"),
                {"marker", "BSVB32"});
            TActorBootstrapped::PassAway();
        }

        STRICT_STFUNC(DeleteState,
            hFunc(TEvDelLogoBlobDataSyncLogResult, HandleDelLogoBlobResult)
            hFunc(NActors::TEvents::TEvWakeup, TimeoutDelete)

            hFunc(TEvVGenerationChange, Handle)
            cFunc(NActors::TEvents::TEvPoison::EventType, PassAway)
        );

        ///////////////////////////////////////////////////////////////////////////////////////////
        //  Helper functions
        ///////////////////////////////////////////////////////////////////////////////////////////

        void Handle(TEvVGenerationChange::TPtr ev) {
            GInfo = ev->Get()->NewInfo;
        }

    public:
        TDeleter() = default;
        TDeleter(
            TActorId notifyId,
            TVector<TLogoBlobID>&& parts,
            TQueueActorMapPtr queueActorMapPtr,
            std::shared_ptr<TBalancingCtx> ctx
        )
            : NotifyId(notifyId)
            , Ctx(ctx)
            , GInfo(ctx->GInfo)
            , PartsRequester(SelfId(), std::move(parts), Ctx->VCtx->ReplNodeRequestQuoter, Ctx->ReplMonGroup.ReplNodeRequestThrottledMicrosecondsPtr(), GInfo, queueActorMapPtr, Ctx->MonGroup, Ctx->VCtx)
            , PartsDeleter(ctx, GInfo)
        {
        }

        void Bootstrap() {
            SendRequestsToCheckPartsOnMain();
        }
    };
}

IActor* CreateDeleterActor(
    TActorId notifyId,
    TVector<TLogoBlobID>&& parts,
    TQueueActorMapPtr queueActorMapPtr,
    std::shared_ptr<TBalancingCtx> ctx
) {
    return new TDeleter(notifyId, std::move(parts), queueActorMapPtr, ctx);
}

} // NBalancing
} // NKikimr
