#include "balancing_actor.h"
#include "defs.h"
#include "utils.h"

#include <ydb/core/blobstorage/vdisk/common/vdisk_queues.h>
#include <ydb/core/blobstorage/vdisk/repl/blobstorage_replbroker.h>

#define YDB_LOG_THIS_FILE_COMPONENT BS_VDISK_BALANCING


namespace NKikimr {
namespace NBalancing {

    template<class T>
    struct TBatchedQueue {
        TVector<T> Data;
        ui32 CurPos = 0;
        const ui32 BatchSize = 0;

        TBatchedQueue(ui32 batchSize)
            : BatchSize(batchSize)
        {}

        TVector<T> GetNextBatch() {
            if (Empty()) {
                return {};
            }

            ui32 begin = CurPos;
            ui32 end = Min(begin + BatchSize, static_cast<ui32>(Data.size()));
            CurPos = end;

            return TVector<T>(std::make_move_iterator(Data.begin() + begin), std::make_move_iterator(Data.begin() + end));
        }

        bool Empty() const {
            return CurPos >= Data.size();
        }

        ui32 Size() const {
            return Data.size() - CurPos;
        }
    };

    struct TBatchManager {
        TActorId SenderId;
        TActorId DeleterId;
        bool IsSendCompleted = false;
        bool IsDeleteCompleted = false;

        void Handle(NActors::TEvents::TEvCompleted::TPtr ev) {
            if (ev->Sender == SenderId) {
                IsSendCompleted = true;
            } else if (ev->Sender == DeleterId) {
                IsDeleteCompleted = true;
            } else {
                YDB_LOG_WARN("Unexpected actor id",
                    {"marker", "BSVB05"},
                    {"id", ev->Sender});
            }
        }

        bool IsBatchCompleted() const {
            return IsSendCompleted && IsDeleteCompleted;
        }

        TBatchManager() = default;
        TBatchManager(const TActorId& sender, const TActorId& deleter)
            : SenderId(sender)
            , DeleterId(deleter)
        {}
    };

    class TBalancingActor : public TActorBootstrapped<TBalancingActor> {
    private:
        std::shared_ptr<TBalancingCtx> Ctx;
        TIntrusivePtr<TBlobStorageGroupInfo> GInfo;
        TLogoBlobsSnapshot::TForwardIterator It;
        TQueueActorMapPtr QueueActorMapPtr;
        THashSet<TVDiskID> ConnectedVDisks;
        THashSet<TVDiskID> GoodStatusVDisks;

        TBatchedQueue<TPartInfo> SendOnMainParts;
        TBatchedQueue<TLogoBlobID> TryDeleteParts;
        std::unordered_map<TLogoBlobID, TVector<TPartInfo>> TryDeletePartsFullData; // if part on main by ingress, but actualy it is not, we could not delete it, so we need to send it on main

        TBatchManager BatchManager;

        TInstant StartTime;
        bool RequestedReplToken = false;
        bool AquiredReplToken = false;

        ///////////////////////////////////////////////////////////////////////////////////////////
        //  Init logic
        ///////////////////////////////////////////////////////////////////////////////////////////

        void SendCheckVDisksStatusRequests() {
            for (ui32 i = 0; i < GInfo->GetTotalVDisksNum(); ++i) {
                const auto vdiskId = GInfo->GetVDiskId(i);
                const auto actorId = GInfo->GetActorId(i);
                if (TVDiskIdShort(vdiskId) != Ctx->VCtx->ShortSelfVDisk) {
                    Send(actorId, new TEvBlobStorage::TEvVStatus(vdiskId));
                }
            }
        }

        void Handle(TEvBlobStorage::TEvVStatusResult::TPtr ev) {
            auto msg = ev->Get();
            auto vdiskId = VDiskIDFromVDiskID(msg->Record.GetVDiskID());
            auto status = msg->Record.GetStatus();
            const bool replicated = msg->Record.GetReplicated();
            const bool durabilityReplicated = !msg->Record.HasDurabilityReplicated() || msg->Record.GetDurabilityReplicated();
            bool isReadOnly = msg->Record.GetIsReadOnly();

            if (status != NKikimrProto::EReplyStatus::OK || !replicated || !durabilityReplicated || isReadOnly) {
                YDB_LOG_INFO(VDISKP(Ctx->VCtx, "VDisk is not ready. Stop balancing"),
                    {"marker", "BSVB02"},
                    {"VDiskId", vdiskId},
                    {"status", NKikimrProto::EReplyStatus_Name(status)},
                    {"replicated", replicated},
                    {"durabilityReplicated", durabilityReplicated},
                    {"readOnly", isReadOnly});
                Stop(TDuration::Seconds(10));
                return;
            }

            GoodStatusVDisks.insert(vdiskId);
        }

        bool ReadyToBalance() const {
            return (GoodStatusVDisks.size() + 1 == GInfo->GetTotalVDisksNum()) && (ConnectedVDisks.size() + 1 == GInfo->GetTotalVDisksNum());
        }

        void CollectKeys() {
            if (!ReadyToBalance()) {
                // not all vdisks are connected
                YDB_LOG_INFO(VDISKP(Ctx->VCtx, "Not all vdisks are connected, balancing should work only for full groups"),
                    {"marker", "BSVB11"},
                    {"connectedVDisks", ConnectedVDisks.size()},
                    {"goodStatusVDisks", GoodStatusVDisks.size()},
                    {"totalVDisksInGroup", GInfo->GetTotalVDisksNum()});
                Stop(TDuration::Seconds(10));
                return;
            }

            // Restricted mirror-3-dc layouts can require a second copy in the same realm as the main replica.
            const bool enableDelete = Ctx->Cfg.EnableDelete && GInfo->IsInNormalState();
            const auto& top = GInfo->GetTopology();
            TPartsCollectorMerger merger(top.GType);
            THPTimer timer;

            for (ui32 cnt = 0; It.Valid(); ++cnt) {
                if (cnt % 128 == 127 && TDuration::Seconds(timer.Passed()) > Ctx->Cfg.JobGranularity) {
                    // actor should not block the thread for a long time, so we should yield
                    YDB_LOG_DEBUG(VDISKP(Ctx->VCtx, "Collect keys"),
                        {"marker", "BSVB04"},
                        {"collected", cnt},
                        {"passed", timer.Passed()});
                    Send(SelfId(), NActors::NewEvent<NActors::TEvents::TEvWakeup>());
                    return;
                }

                const auto key = It.GetCurKey().LogoBlobID();

                if (Ctx->Cfg.BalanceOnlyHugeBlobs && !Ctx->HugeBlobCtx->IsHugeBlob(GInfo->Type, key, Ctx->MinHugeBlobInBytes)) {
                    It.Next();
                    continue;
                }

                merger.Clear();
                It.PutToMergerAndAdvance(&merger);

                auto [moveMask, delMask] = merger.Ingress.HandoffParts(&top, Ctx->VCtx->ShortSelfVDisk, key);

                // collect parts to send on main
                if (Ctx->Cfg.EnableSend && SendOnMainParts.Size() < Ctx->Cfg.MaxToSendPerEpoch) {
                    if (auto partsToSend = merger.Ingress.LocalParts(top.GType) & moveMask; !partsToSend.Empty()) {
                        for (const auto& [parts, data, isHugeBlob] : merger.Parts) {
                            if (!(partsToSend & parts).Empty()) {
                                SendOnMainParts.Data.emplace_back(TPartInfo{
                                    .Key = key,
                                    .PartsMask = parts,
                                    .PartData = data,
                                    .IsHugeBlob = isHugeBlob,
                                });
                            }
                        }
                    }
                }

                // collect parts to delete
                if (enableDelete && TryDeleteParts.Size() < Ctx->Cfg.MaxToDeletePerEpoch) {
                    if (auto partsToDelete = merger.Ingress.LocalParts(top.GType) & delMask; !partsToDelete.Empty()) {
                        for (ui8 partIdx = partsToDelete.FirstPosition(); partIdx < partsToDelete.GetSize(); partIdx = partsToDelete.NextPosition(partIdx)) {
                            TryDeleteParts.Data.emplace_back(TLogoBlobID(key, partIdx + 1));
                            YDB_LOG_DEBUG(VDISKP(Ctx->VCtx, "Delete"),
                                {"marker", "BSVB10"},
                                {"logoBlobId", TryDeleteParts.Data.back()});
                        }

                        for (const auto& [parts, data, isHugeBlob] : merger.Parts) {
                            if (!(partsToDelete & parts).Empty()) {
                                TryDeletePartsFullData[key].emplace_back(TPartInfo{
                                    .Key = key,
                                    .PartsMask = parts,
                                    .PartData = data,
                                    .IsHugeBlob = isHugeBlob,
                                });
                            }
                        }
                    }
                }

                if (SendOnMainParts.Size() >= Ctx->Cfg.MaxToSendPerEpoch && TryDeleteParts.Size() >= Ctx->Cfg.MaxToDeletePerEpoch) {
                    // reached the limit of parts to send and delete
                    break;
                }
            }

            YDB_LOG_DEBUG(VDISKP(Ctx->VCtx, "Keys collected"),
                {"marker", "BSVB08"},
                {"sendOnMainParts", SendOnMainParts.Data.size()},
                {"tryDeleteParts", TryDeleteParts.Data.size()});

            // start balancing
            ContinueBalancing();
        }

        ///////////////////////////////////////////////////////////////////////////////////////////
        //  Main logic
        ///////////////////////////////////////////////////////////////////////////////////////////

        void ContinueBalancing() {
            Ctx->MonGroup.PlannedToSendOnMain() = SendOnMainParts.Size();
            Ctx->MonGroup.CandidatesToDelete() = TryDeleteParts.Size();

            if (SendOnMainParts.Empty() && TryDeleteParts.Empty()) {
                // no more parts to send or delete
                YDB_LOG_INFO(VDISKP(Ctx->VCtx, "Balancing completed"),
                    {"marker", "BSVB03"});
                bool hasSomeWorkForNextEpoch = SendOnMainParts.Size() >= Ctx->Cfg.MaxToSendPerEpoch || TryDeleteParts.Size() >= Ctx->Cfg.MaxToDeletePerEpoch;
                Stop(hasSomeWorkForNextEpoch ? TDuration::Seconds(0) : Ctx->Cfg.TimeToSleepIfNothingToDo);
                return;
            }

            // ask for repl token to continue balancing
            YDB_LOG_INFO(VDISKP(Ctx->VCtx, "Ask repl token to continue balancing"),
                {"marker", "BSVB01"},
                {"selfId", SelfId()},
                {"PDiskId", Ctx->VDiskCfg->BaseInfo.PDiskId});
            Send(MakeBlobStorageReplBrokerID(), NActors::NewEvent<TEvQueryReplToken>(Ctx->VDiskCfg->BaseInfo.PDiskId), NActors::IEventHandle::FlagTrackDelivery);
            RequestedReplToken = true;
        }

        void ScheduleJobQuant() {
            Y_VERIFY_DEBUG_S(!AquiredReplToken, Ctx->VCtx->VDiskLogPrefix);
            RequestedReplToken = false;
            AquiredReplToken = true;
            Ctx->MonGroup.ReplTokenAquired()++;

            // once repl token received, start balancing - waking up sender and deleter
            YDB_LOG_INFO(VDISKP(Ctx->VCtx, "Schedule job quant"),
                {"marker", "BSVB02"},
                {"sendPartsLeft", SendOnMainParts.Size()},
                {"deletePartsLeft", TryDeleteParts.Size()},
                {"connectedVDisks", ConnectedVDisks.size()},
                {"totalVDisks", GInfo->GetTotalVDisksNum()});

            // register sender and deleter actors
            IActor* sender = CreateSenderActor(SelfId(), SendOnMainParts.GetNextBatch(), QueueActorMapPtr, Ctx);
            IActor* deleter = CreateDeleterActor(SelfId(), TryDeleteParts.GetNextBatch(), QueueActorMapPtr, Ctx);

            BatchManager = TBatchManager(
                RegisterWithSameMailbox(sender),
                RegisterWithSameMailbox(deleter)
            );
        }

        void Handle(NActors::TEvents::TEvCompleted::TPtr ev) {
            YDB_LOG_INFO(VDISKP(Ctx->VCtx, "TEvCompleted"),
                {"marker", "BSVB04"},
                {"type", ev->Type});
            BatchManager.Handle(ev);

            if (StartTime + Ctx->Cfg.EpochTimeout < TlsActivationContext->Now()) {
                Ctx->MonGroup.EpochTimeouts()++;
                YDB_LOG_INFO(VDISKP(Ctx->VCtx, "Epoch timeout"),
                    {"marker", "BSVB04"});
                Stop(TDuration::Seconds(0));
                return;
            }

            if (BatchManager.IsBatchCompleted()) {
                Y_VERIFY_DEBUG_S(AquiredReplToken, Ctx->VCtx->VDiskLogPrefix);
                AquiredReplToken = false;
                Send(MakeBlobStorageReplBrokerID(), NActors::NewEvent<TEvReleaseReplToken>());

                ContinueBalancing();
            }
        }

        void Handle(TEvBalancingSendPartsOnMain::TPtr ev) {
            Ctx->MonGroup.OnMainByIngressButNotRealy() += ev->Get()->Ids.size();
            YDB_LOG_INFO(VDISKP(Ctx->VCtx, "Received from deleter TEvBalancingSendPartsOnMain"),
                {"marker", "BSVB05"},
                {"parts", ev->Get()->Ids.size()});
            for (const auto& id: ev->Get()->Ids) {
                if (auto it = TryDeletePartsFullData.find(TLogoBlobID(id, 0)); it != TryDeletePartsFullData.end()) {
                    for (const auto& part: it->second) {
                        if (part.PartsMask.Get(id.PartId() - 1)) {
                            SendOnMainParts.Data.push_back(part);
                            break;
                        }
                    }
                } else {
                    Y_DEBUG_ABORT_S(Ctx->VCtx->VDiskLogPrefix << "Part not found in TryDeletePartsFullData");
                }
            }
        }

        ///////////////////////////////////////////////////////////////////////////////////////////
        //  Helper functions
        ///////////////////////////////////////////////////////////////////////////////////////////

        void CreateVDisksQueues() {
            QueueActorMapPtr = std::make_shared<TQueueActorMap>();
            auto interconnectChannel = TInterconnectChannels::EInterconnectChannels::IC_BLOBSTORAGE_ASYNC_DATA;
            const TBlobStorageGroupInfo::TTopology& topology = GInfo->GetTopology();
            NBackpressure::TQueueClientId queueClientId(
                NBackpressure::EQueueClientType::Balancing, topology.GetOrderNumber(Ctx->VCtx->ShortSelfVDisk));

            CreateQueuesForVDisks(*QueueActorMapPtr, SelfId(), GInfo, Ctx->VCtx,
                    GInfo->GetVDisks(), Ctx->MonGroup.GetGroup(),
                    queueClientId, NKikimrBlobStorage::EVDiskQueueId::GetAsyncRead,
                    "DisksBalancing", interconnectChannel, false);
        }

        void Handle(NActors::TEvents::TEvUndelivered::TPtr ev) {
            if (ev.Get()->Type == TEvReplToken::EventType) {
                YDB_LOG_ERROR(VDISKP(Ctx->VCtx, "Ask repl token msg not delivered"),
                    {"marker", "BSVB06"},
                    {"selfId", SelfId()},
                    {"PDiskId", Ctx->VDiskCfg->BaseInfo.PDiskId});
                ContinueBalancing();
            }
        }

        void Handle(TEvProxyQueueState::TPtr ev) {
            const TVDiskID& vdiskId = ev->Get()->VDiskId;
            if (ev->Get()->IsConnected) {
                YDB_LOG_DEBUG(VDISKP(Ctx->VCtx, "VDisk connected"),
                    {"marker", "BSVB07"},
                    {"VDiskId", vdiskId});
                ConnectedVDisks.insert(vdiskId);
            } else {
                YDB_LOG_DEBUG(VDISKP(Ctx->VCtx, "VDisk disconnected"),
                    {"marker", "BSVB09"},
                    {"VDiskId", vdiskId});
                ConnectedVDisks.erase(vdiskId);
            }
        }

        void Handle(TEvVGenerationChange::TPtr ev) {
            // forward message to queue actors
            TEvVGenerationChange *msg = ev->Get();
            for (const auto& kv : *QueueActorMapPtr) {
                Send(kv.second, msg->Clone());
            }
            GInfo = msg->NewInfo;
            Ctx->GInfo = GInfo; // Batches started after this event take their group info from the context.

            Send(BatchManager.SenderId, msg->Clone());
            Send(BatchManager.DeleterId, msg->Clone());
        }

        void Stop(TDuration timeoutBeforeNextLaunch) {
            YDB_LOG_INFO(VDISKP(Ctx->VCtx, "Stop balancing"),
                {"marker", "BSVB12"},
                {"sendOnMainParts", SendOnMainParts.Data.size()},
                {"tryDeleteParts", TryDeleteParts.Data.size()},
                {"secondsBeforeNextLaunch", timeoutBeforeNextLaunch.Seconds()});

            TlsActivationContext->Schedule(timeoutBeforeNextLaunch, IEventHandle::Create(Ctx->SkeletonId, SelfId(), NActors::NewEvent<TEvStartBalancing>()));
            PassAway();
        }

        void PassAway() override {
            // the broker does not track dead actors: a token granted or requested here and not released blocks
            // replication and balancing of every VDisk on this PDisk
            if (RequestedReplToken || AquiredReplToken) {
                Send(MakeBlobStorageReplBrokerID(), NActors::NewEvent<TEvReleaseReplToken>());
                RequestedReplToken = false;
                AquiredReplToken = false;
            }

            Send(BatchManager.SenderId, new NActors::TEvents::TEvPoison);
            Send(BatchManager.DeleterId, new NActors::TEvents::TEvPoison);
            for (const auto& kv : *QueueActorMapPtr) {
                Send(kv.second, new TEvents::TEvPoison);
            }
            TActorBootstrapped::PassAway();
        }

        STRICT_STFUNC(StateFunc,
            // Init events
            cFunc(NActors::TEvents::TEvWakeup::EventType, CollectKeys)
            hFunc(TEvBlobStorage::TEvVStatusResult, Handle)

            // Main logic events
            cFunc(TEvReplToken::EventType, ScheduleJobQuant)
            hFunc(NActors::TEvents::TEvCompleted, Handle)
            hFunc(TEvBalancingSendPartsOnMain, Handle)

            // System events
            hFunc(NActors::TEvents::TEvUndelivered, Handle)
            cFunc(NActors::TEvents::TEvPoison::EventType, PassAway)

            // BSQueue specific events
            hFunc(TEvProxyQueueState, Handle)
            hFunc(TEvVGenerationChange, Handle)
        );

    public:
        TBalancingActor(std::shared_ptr<TBalancingCtx> &ctx)
            : TActorBootstrapped<TBalancingActor>()
            , Ctx(ctx)
            , GInfo(ctx->GInfo)
            , It(Ctx->Snap.HullCtx, &Ctx->Snap.LogoBlobsSnap)
            , SendOnMainParts(Ctx->Cfg.BatchSize)
            , TryDeleteParts(Ctx->Cfg.BatchSize)
            , StartTime(TlsActivationContext->Now())
        {
        }

        void Bootstrap() {
            Become(&TThis::StateFunc);
            CreateVDisksQueues();
            It.SeekToFirst();
            ++Ctx->MonGroup.BalancingIterations();
            SendCheckVDisksStatusRequests();
            Schedule(TDuration::Seconds(10), NActors::NewEvent<NActors::TEvents::TEvWakeup>());
        }
    };

} // NBalancing

    IActor* CreateBalancingActor(std::shared_ptr<TBalancingCtx> ctx) {
        return new NBalancing::TBalancingActor(ctx);
    }
} // NKikimr
