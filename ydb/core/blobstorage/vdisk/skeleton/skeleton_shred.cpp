#include "skeleton_shred.h"
#include <ydb/core/blobstorage/vdisk/common/vdisk_private_events.h>
#include <ydb/core/blobstorage/vdisk/huge/blobstorage_hullhuge.h>
#include <ydb/core/blobstorage/vdisk/hulldb/generic/hullds_idxsnap.h>
#include <ydb/core/blobstorage/vdisk/skeleton/blobstorage_takedbsnap.h>

#define YDB_LOG_THIS_FILE_COMPONENT BS_SHRED

namespace NKikimr {

    class TSkeletonShredActor : public TActorBootstrapped<TSkeletonShredActor> {
        const TActorId Sender;
        const ui64 Cookie;
        const ui64 ShredGeneration;
        THashSet<TChunkIdx> ChunksToShred;
        TShredCtxPtr ShredCtx;
        NKikimrProto::EReplyStatus Status = NKikimrProto::EReplyStatus::ERROR;
        TString ErrorReason = "request aborted";

        enum class EChunkType {
            UNKNOWN,
            HUGE_CHUNK,
            SYNCLOG,
            INDEX,
            CHUNK_KEEPER,
        };

        THashMap<TChunkIdx, EChunkType> ChunkTypes;
        THashSet<TChunkIdx> ChunksShredded;
        THashSet<ui64> TablesToCompactLogoBlobs;
        THashSet<ui64> TablesToCompactBlocks;
        THashSet<ui64> TablesToCompactBarriers;
        ui32 RepliesPending = 0;
        bool SnapshotProcessed = false;
        bool DefragCompleted = false;

    public:
        TSkeletonShredActor(NPDisk::TEvShredVDisk::TPtr ev, TShredCtxPtr shredCtx)
            : Sender(ev->Sender)
            , Cookie(ev->Cookie)
            , ShredGeneration(ev->Get()->ShredGeneration)
            , ChunksToShred(ev->Get()->ChunksToShred.begin(), ev->Get()->ChunksToShred.end())
            , ShredCtx(std::move(shredCtx))
        {
            for (const TChunkIdx chunkId : ChunksToShred) {
                ChunkTypes.emplace(chunkId, EChunkType::UNKNOWN);
            }
        }

        void Bootstrap() {
            Become(&TThis::StateFunc);
            YDB_LOG_DEBUG("TSkeletonShredActor bootstrap",
                {"marker", "BSSV05"},
                {"VDiskLogPrefix", ShredCtx->VCtx->VDiskLogPrefix},
                {"actorId", SelfId()},
                {"chunksToShred", ChunksToShred},
                {"shredGeneration", ShredGeneration},
                {"lsn", ShredCtx->Lsn});
            if (!ChunksToShred.empty()) {
                Send(ShredCtx->HugeKeeperId, NActors::NewEvent<TEvHugeShredNotify>(std::vector<TChunkIdx>{ChunksToShred.begin(), ChunksToShred.end()}));
            }
            CheckIfDone();
        }

        void CheckIfDone() {
            if (ChunksToShred.empty()) {
                Status = NKikimrProto::OK;
                ErrorReason = {};
                PassAway();
            }
        }

        void HandleHugeShredNotifyResult() {
            YDB_LOG_DEBUG("EvHugeShredNotifyResult received or timer hit",
                {"marker", "BSSV06"},
                {"VDiskLogPrefix", ShredCtx->VCtx->VDiskLogPrefix},
                {"actorId", SelfId()});
            Send(ShredCtx->DefragId, NActors::NewEvent<TEvHullShredDefrag>(ChunksToShred));
            Send(ShredCtx->HugeKeeperId, NActors::NewEvent<TEvListChunks>(ChunksToShred));
            Send(ShredCtx->SyncLogId, NActors::NewEvent<TEvListChunks>(ChunksToShred));
            Send(ShredCtx->ChunkKeeperId, NActors::NewEvent<TEvListChunks>(ChunksToShred));
            RepliesPending = 3;
            SnapshotProcessed = false;
            DefragCompleted = false;
        }

        void Handle(TEvListChunksResult::TPtr ev) {
            auto *msg = ev->Get();

            YDB_LOG_DEBUG("TEvListChunksResult received",
                {"marker", "BSSV07"},
                {"VDiskLogPrefix", ShredCtx->VCtx->VDiskLogPrefix},
                {"actorId", SelfId()},
                {"chunksHuge", msg->ChunksHuge},
                {"chunksSyncLog", msg->ChunksSyncLog});

            auto update = [&](const auto& set, auto type) {
                for (const TChunkIdx chunkId : set) {
                    if (const auto it = ChunkTypes.find(chunkId); it != ChunkTypes.end()) {
                        it->second = type;
                        Y_VERIFY_DEBUG_S(ChunksToShred.contains(chunkId), ShredCtx->VCtx->VDiskLogPrefix);
                    } else {
                        Y_VERIFY_DEBUG_S(!ChunksToShred.contains(chunkId), ShredCtx->VCtx->VDiskLogPrefix);
                    }
                }
            };
            update(msg->ChunksHuge, EChunkType::HUGE_CHUNK);
            update(msg->ChunksSyncLog, EChunkType::SYNCLOG);
            update(msg->ChunksChunkKeeper, EChunkType::CHUNK_KEEPER);

            if (!--RepliesPending) {
                Send(ShredCtx->SkeletonId, NActors::NewEvent<TEvTakeHullSnapshot>(true));
            }
        }

        void Handle(TEvTakeHullSnapshotResult::TPtr ev) {
            YDB_LOG_DEBUG("TEvTakeHullSnapshotResult received",
                {"marker", "BSSV08"},
                {"VDiskLogPrefix", ShredCtx->VCtx->VDiskLogPrefix},
                {"actorId", SelfId()});

            auto& snap = ev->Get()->Snap;
            TablesToCompactLogoBlobs.clear();
            TablesToCompactBlocks.clear();
            TablesToCompactBarriers.clear();
            Scan<true>(snap.HullCtx, snap.LogoBlobsSnap, TablesToCompactLogoBlobs);
            Scan<false>(snap.HullCtx, snap.BlocksSnap, TablesToCompactBlocks);
            Scan<false>(snap.HullCtx, snap.BarriersSnap, TablesToCompactBarriers);
            SnapshotProcessed = true;
            DropUnknownChunks();
            CheckIfDone();
            CheckDefragStage();

            YDB_LOG_DEBUG("TEvTakeHullSnapshotResult processed",
                {"marker", "BSSV09"},
                {"VDiskLogPrefix", ShredCtx->VCtx->VDiskLogPrefix},
                {"actorId", SelfId()},
                {"tablesToCompactLogoBlobs", TablesToCompactLogoBlobs},
                {"tablesToCompactBlocks", TablesToCompactBlocks},
                {"tablesToCompactBarriers", TablesToCompactBarriers});
        }

        template<bool Blobs, typename TKey, typename TMemRec>
        void Scan(const TIntrusivePtr<THullCtx>& hullCtx, TLevelIndexSnapshot<TKey, TMemRec>& snap,
                THashSet<ui64>& tablesToCompact) {
            auto scanHuge = [&](const TMemRec& memRec, const TDiskPart *outbound) {
                if (memRec.GetType() == TBlobType::HugeBlob || memRec.GetType() == TBlobType::ManyHugeBlobs) {
                    TDiskDataExtractor extr;
                    memRec.GetDiskData(&extr, outbound);
                    for (const TDiskPart *p = extr.Begin; p != extr.End; ++p) {
                        if (p->Empty()) {
                            continue;
                        }
                        if (const auto it = ChunkTypes.find(p->ChunkIdx); it != ChunkTypes.end()) {
                            it->second = EChunkType::HUGE_CHUNK;
                        }
                    }
                }
            };

            auto scanFresh = [&](const auto& seg) {
                typename std::decay_t<decltype(seg)>::TIteratorWOMerge it(hullCtx, &seg);
                for (it.SeekToFirst(); it.Valid(); it.Next()) {
                    scanHuge(it.GetUnmergedMemRec(), nullptr);
                }
            };
            scanFresh(snap.FreshSnap.Cur);
            scanFresh(snap.FreshSnap.Dreg);
            scanFresh(snap.FreshSnap.Old);

            typename TLevelSliceSnapshot<TKey, TMemRec>::TSstIterator sstIt(&snap.SliceSnap);
            for (sstIt.SeekToFirst(); sstIt.Valid(); sstIt.Next()) {
                const auto& p = sstIt.Get();
                const auto& seg = *p.SstPtr;

                for (const TChunkIdx chunkId : seg.AllChunks) {
                    if (const auto it = ChunkTypes.find(chunkId); it != ChunkTypes.end()) {
                        if (seg.HeapStripe.Empty()) {
                            it->second = EChunkType::INDEX;
                        } else if (it->second == EChunkType::UNKNOWN) {
                            // Stripe-heap SSTs share the chunk with HugeKeeper.
                            it->second = EChunkType::HUGE_CHUNK;
                        }
                        tablesToCompact.insert(seg.AssignedSstId);
                        YDB_LOG_DEBUG("Going to compact SST",
                            {"marker", "BSSV13"},
                            {"VDiskLogPrefix", ShredCtx->VCtx->VDiskLogPrefix},
                            {"sstId", seg.AssignedSstId},
                            {"allChunks", seg.AllChunks});
                        Y_VERIFY_DEBUG_S(ChunksToShred.contains(chunkId), ShredCtx->VCtx->VDiskLogPrefix);
                    } else {
                        Y_VERIFY_DEBUG_S(!ChunksToShred.contains(chunkId), ShredCtx->VCtx->VDiskLogPrefix);
                    }
                }

                if constexpr (Blobs) {
                    const TDiskPart *outbound = seg.GetOutbound();
                    typename TLevelSegment<TKey, TMemRec>::TMemIterator memIt(&seg);
                    for (memIt.SeekToFirst(); memIt.Valid(); memIt.Next()) {
                        scanHuge(memIt.GetMemRec(), outbound);
                    }
                }
            }
        }

        void DropUnknownChunks() {
            for (auto it = ChunkTypes.begin(); it != ChunkTypes.end(); ) {
                if (it->second == EChunkType::UNKNOWN) {
                    const size_t num = ChunksToShred.erase(it->first);
                    Y_VERIFY_DEBUG_S(num == 1, ShredCtx->VCtx->VDiskLogPrefix);
                    ChunksShredded.insert(it->first);
                    ChunkTypes.erase(it++);
                } else {
                    ++it;
                }
            }
        }

        void HandleHullShredDefragResult() {
            YDB_LOG_DEBUG("EvHullShredDefragResult received",
                {"marker", "BSSV14"},
                {"VDiskLogPrefix", ShredCtx->VCtx->VDiskLogPrefix},
                {"actorId", SelfId()});
            DefragCompleted = true;
            CheckDefragStage();
        }

        void CheckDefragStage() {
            if (!SnapshotProcessed || !DefragCompleted) {
                return;
            }

            if (!TablesToCompactLogoBlobs.empty()) {
                Send(ShredCtx->SkeletonId, TEvCompactVDisk::Create(EHullDbType::LogoBlobs,
                    std::exchange(TablesToCompactLogoBlobs, {})));
            } else if (!TablesToCompactBlocks.empty()) {
                Send(ShredCtx->SkeletonId, TEvCompactVDisk::Create(EHullDbType::Blocks,
                    std::exchange(TablesToCompactBlocks, {})));
            } else if (!TablesToCompactBarriers.empty()) {
                Send(ShredCtx->SkeletonId, TEvCompactVDisk::Create(EHullDbType::Barriers,
                    std::exchange(TablesToCompactBarriers, {})));
            } else {
                TActivationContext::Schedule(TDuration::Minutes(1), IEventHandle::Create(TEvents::TSystem::Wakeup, 0,
                    SelfId(), TActorId(), nullptr, 0));
            }
        }

        void Handle(TEvCompactVDiskResult::TPtr /*ev*/) {
            YDB_LOG_DEBUG("TEvCompactVDiskResult received",
                {"marker", "BSSV11"},
                {"VDiskLogPrefix", ShredCtx->VCtx->VDiskLogPrefix},
                {"actorId", SelfId()});
            CheckDefragStage();
        }

        void Handle(TEvNotifyChunksDeleted::TPtr ev) {
            YDB_LOG_DEBUG("TEvNotifyChunksDeleted received",
                {"marker", "BSSV10"},
                {"VDiskLogPrefix", ShredCtx->VCtx->VDiskLogPrefix},
                {"actorId", SelfId()},
                {"lsn", ev->Get()->Lsn},
                {"chunks", ev->Get()->Chunks});

            if (ShredCtx->Lsn < ev->Get()->Lsn) { // don't accept stale queries
                for (ui32 chunkId : ev->Get()->Chunks) {
                    if (ChunksToShred.erase(chunkId)) {
                        ChunksShredded.insert(chunkId);
                        ChunkTypes.erase(chunkId);
                    }
                }
                TActivationContext::Send(IEventHandle::Forward(ev, ShredCtx->DefragId));
                CheckIfDone();
            }
        }

        void Handle(NMon::TEvHttpInfo::TPtr ev) {
            std::vector<TChunkIdx> chunksToShred(ChunksToShred.begin(), ChunksToShred.end());
            std::ranges::sort(chunksToShred);

            std::vector<TChunkIdx> chunksShredded(ChunksShredded.begin(), ChunksShredded.end());
            std::ranges::sort(chunksShredded);

            TStringStream s;
            HTML(s) {
                DIV_CLASS("panel panel-info") {
                    DIV_CLASS("panel-heading") {
                        s << "Shred State";
                    }
                    DIV_CLASS("panel-body") {
                        DIV() {
                            s << "ShredGeneration# " << ShredGeneration << "<br/>";
                        }
                        DIV() {
                            s << "ChunksToShred# [";
                            for (const char *sp = ""; TChunkIdx chunkId : ChunksToShred) {
                                const auto it = ChunkTypes.find(chunkId);
                                Y_ABORT_UNLESS(it != ChunkTypes.end());
                                const char *color = "gray";
                                switch (it->second) {
                                    case EChunkType::UNKNOWN:
                                        break;

                                    case EChunkType::HUGE_CHUNK:
                                        color = "red";
                                        break;

                                    case EChunkType::INDEX:
                                        color = "gold";
                                        break;

                                    case EChunkType::SYNCLOG:
                                        color = "blue";
                                        break;

                                    case EChunkType::CHUNK_KEEPER:
                                        color = "green";
                                        break;
                                }
                                s << std::exchange(sp, " ") << "<font color=" << color << ">" << chunkId << "</font>";
                            }
                            s << "]<br/>";
                        }
                        DIV() {
                            s << "ChunksShredded# " << FormatList(chunksShredded) << "<br/>";
                        }
                    }
                }
            }
            Send(ev->Sender, NActors::NewEvent<NMon::TEvHttpInfoRes>(s.Str(), ev->Get()->SubRequestId));
        }

        void PassAway() override {
            YDB_LOG_INFO("Shredding finished",
                {"marker", "BSSV12"},
                {"VDiskLogPrefix", ShredCtx->VCtx->VDiskLogPrefix},
                {"actorId", SelfId()},
                {"status", Status},
                {"errorReason", ErrorReason},
                {"chunksShredded", ChunksShredded});
            Send(Sender, NActors::NewEvent<NPDisk::TEvShredVDiskResult>(ShredCtx->PDiskCtx->Dsk->Owner,
                ShredCtx->PDiskCtx->Dsk->OwnerRound, ShredGeneration, Status, std::move(ErrorReason)), 0, Cookie);
            Send(ShredCtx->SkeletonId, NActors::NewEvent<TEvents::TEvGone>());
            TActorBootstrapped::PassAway();
        }

        STRICT_STFUNC(StateFunc,
            cFunc(TEvBlobStorage::EvHugeShredNotifyResult, HandleHugeShredNotifyResult)
            hFunc(TEvListChunksResult, Handle)
            hFunc(TEvTakeHullSnapshotResult, Handle)
            cFunc(TEvBlobStorage::EvHullShredDefragResult, HandleHullShredDefragResult)
            hFunc(TEvCompactVDiskResult, Handle)
            hFunc(TEvNotifyChunksDeleted, Handle)
            cFunc(TEvents::TSystem::Wakeup, HandleHugeShredNotifyResult)
            hFunc(NMon::TEvHttpInfo, Handle)
            cFunc(TEvents::TSystem::Poison, PassAway)
        )
    };

    IActor *CreateSkeletonShredActor(NPDisk::TEvShredVDisk::TPtr ev, TShredCtxPtr shredCtx) {
        return new TSkeletonShredActor(ev, std::move(shredCtx));
    }

} // NKikimr
