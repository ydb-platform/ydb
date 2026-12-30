#include "blobstorage_osiris.h"
#include <ydb/core/base/appdata.h>
#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo_partlayout.h>
#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo_sets.h>
#include <ydb/core/blobstorage/vdisk/hulldb/hull_ds_all_snap_events.h>
#include <ydb/core/protos/blobstorage.pb.h>

#include <optional>

#define YDB_LOG_THIS_FILE_COMPONENT BS_SYNCER

using namespace NKikimrServices;

namespace NKikimr {

    ////////////////////////////////////////////////////////////////////////////
    // THullOsirisActor
    ////////////////////////////////////////////////////////////////////////////
    struct TLogoBlobFilterForOsiris {
        TLogoBlobFilterForOsiris(TIntrusivePtr<THullCtx> hullCtx, NBarriers::TMemViewSnap barriersMemViewSnap)
            : HullCtx(hullCtx)
            , BarriersMemViewSnap(std::move(barriersMemViewSnap))
        {}

        void BuildBarriersEssence() {
            BarriersEssence = NGcOpt::TBarriersEssence::Create(HullCtx, std::move(BarriersMemViewSnap));
        }

        bool Check(const TKeyLogoBlob &key, const TMemRecLogoBlob &memRec, bool allowKeepFlags) const {
            return BarriersEssence->Keep(key, memRec, {}, allowKeepFlags, true).KeepData;
        }

        TIntrusivePtr<THullCtx> HullCtx;
        NBarriers::TMemViewSnap BarriersMemViewSnap;
        TIntrusivePtr<TBarriersSnapshot::TBarriersEssence> BarriersEssence;
    };


    ////////////////////////////////////////////////////////////////////////////
    // TSaviour
    ////////////////////////////////////////////////////////////////////////////
    template <class TFilter>
    class TSaviour {
    public:
        using TIndexForwardIterator = typename TLogoBlobsSnapshot::TIndexForwardIterator;

        TSaviour(const TIntrusivePtr<THullCtx> &hullCtx,
                 TIntrusivePtr<TBlobStorageGroupInfo> groupInfo,
                 TLogoBlobsSnapshot &&snapshot,
                 const std::shared_ptr<TFilter> &filter,
                 bool lostData)
            : HullCtx(hullCtx)
            , GroupInfo(std::move(groupInfo))
            , Snapshot(std::move(snapshot))
            , Filter(filter)
            , LostData(lostData)
            , CurIt(HullCtx, &Snapshot)
        {
            Snapshot.FreshSnap.ReleaseIndexRegistrations();
            CurIt.SeekToFirst();
        }

        void SeekToFirst() {
            Filter->BuildBarriersEssence();
            CurIt.SeekToFirst();
            // position ourself to the item to resurrect
            ScanUntilItemToResurrect();
        }

        bool Valid() const {
            return CurIt.Valid();
        }

        void Next() {
            CurIt.Next();
            // position ourself to the item to resurrect
            ScanUntilItemToResurrect();
        }

        TLogoBlobID LogoBlobID() const {
            return CurKey;
        }

        NMatrix::TVectorType GetPartsToResurrect() const {
            return PartsToResurrect;
        }

    private:
        TIntrusivePtr<THullCtx> HullCtx;
        const TIntrusivePtr<TBlobStorageGroupInfo> GroupInfo;
        TLogoBlobsSnapshot Snapshot;
        const std::shared_ptr<TFilter> Filter;
        const bool LostData; // may this VDisk have had copies nobody knows about?
        const bool AllowNormalOsiris22 = AppData()->FeatureFlags.GetEnableMirror3DCNormalOsirisLayout111Or22();

        // As an iterator we position at some element, below are data extracted from this element
        TIndexForwardIterator CurIt; // current iterator we have
        TLogoBlobID CurKey; // current key we have
        TIngress CurIngress; // merged ingress we have
        NMatrix::TVectorType PartsToResurrect; // parts to resurrect we have

        bool ResurrectCur() {
            auto &self = HullCtx->VCtx->ShortSelfVDisk; // VDiskId we have
            const auto& topology = *HullCtx->VCtx->Top; // topology we have
            Y_VERIFY_S(topology.BelongsToSubgroup(self, CurKey.Hash()), HullCtx->VCtx->VDiskLogPrefix); // check that blob belongs to subgroup

            if (!Filter->Check(CurKey, CurIt.GetMemRec(), HullCtx->AllowKeepFlags)) {
                // filter check returned false
                return false;
            }

            const TSubgroupPartLayout layout = TSubgroupPartLayout::CreateFromIngress(CurIngress, topology.GType);
            const ui32 idxInSubgroup = topology.GetIdxInSubgroup(self, CurKey.Hash());
            const ui32 partsMask = GroupInfo->GetPartsToResurrect(CurKey.Hash(), layout, idxInSubgroup, AllowNormalOsiris22,
                LostData);
            if (!partsMask) {
                return false;
            }

            PartsToResurrect = NMatrix::TVectorType(0, topology.GType.TotalPartCount());
            for (ui32 i = 0; i < PartsToResurrect.GetSize(); ++i) {
                if (partsMask & (1 << i)) {
                    PartsToResurrect.Set(i);
                }
            }

            return true;
        }

        void ScanUntilItemToResurrect() {
            while (CurIt.Valid()) {
                // save values at current position
                CurKey = CurIt.GetCurKey().LogoBlobID();
                CurIngress = CurIt.GetMemRec().GetIngress();

                if (ResurrectCur()) {
                    break;
                }

                CurIt.Next();
            }
        }
    };


    ////////////////////////////////////////////////////////////////////////////
    // THullOsirisActor
    ////////////////////////////////////////////////////////////////////////////
    class THullOsirisActor : public TActorBootstrapped<THullOsirisActor> {

        TIntrusivePtr<THullCtx> HullCtx;
        const ui64 ConfirmedLsn;
        const TActorId NotifyId;
        const TActorId ParentId;
        const TActorId SkeletonId;
        TIntrusivePtr<TBlobStorageGroupInfo> GroupInfo;
        std::optional<TSaviour<TLogoBlobFilterForOsiris>> Saviour;
        ui64 InFly = 0;
        ui64 BlobsResurrected = 0;
        ui64 PartsResurrected = 0;
        const ui64 MaxInFly;
        const bool LostData;


        friend class TActorBootstrapped<THullOsirisActor>;

        void Bootstrap(const TActorContext &ctx) {
            YDB_LOG_INFO_CTX(ctx, VDISKP(HullCtx->VCtx->VDiskLogPrefix, "THullOsirisActor: START"));
            Become(&TThis::StateFunc);
            StartScan(ctx);
        }

        void StartScan(const TActorContext& ctx) {
            // Report the completed pass only, excluding rejected attempts.
            BlobsResurrected = 0;
            PartsResurrected = 0;
            // position iterator to the beginning
            Saviour->SeekToFirst();
            // scan Hull database and send messages up to MaxInFly
            ScanAndSend(ctx);
            // check if we need to finish
            FinishIfRequired(ctx);
        }

        void ScanAndSend(const TActorContext& ctx) {
            // send up to MaxInFly + epsilon
            while (Saviour->Valid() && InFly < MaxInFly) {
                // find parts to resurrect
                TLogoBlobID lb = Saviour->LogoBlobID();
                NMatrix::TVectorType v = Saviour->GetPartsToResurrect();

                // for every part send a message to skeleton, we can send more than
                // MaxInFly if we need to resurrect several parts
                for (ui8 i = v.FirstPosition(); i != v.GetSize(); i = v.NextPosition(i)) {
                    auto partId = i + 1;
                    TLogoBlobID id(lb, partId);
                    YDB_LOG_ERROR_CTX(ctx, VDISKP(HullCtx->VCtx->VDiskLogPrefix, "THullOsirisActor: RESURRECT: id# %s", id.ToString().data()));
                    ctx.Send(SkeletonId, NActors::NewEvent<TEvAnubisOsirisPut>(id));
                    ++InFly;
                    ++PartsResurrected;
                }
                ++BlobsResurrected;
                Saviour->Next();
            }
        }

        void Handle(TEvAnubisOsirisPutResult::TPtr& ev, const TActorContext& ctx) {
            if (ev->Get()->Status == NKikimrProto::OUT_OF_SPACE) {
                // Release the snapshot so compaction can reclaim space while we wait.
                Saviour.reset();
            } else {
                Y_VERIFY_S(ev->Get()->Status == NKikimrProto::OK,
                    HullCtx->VCtx->VDiskLogPrefix << "Status# " << ev->Get()->Status);
            }
            --InFly;
            if (!Saviour) {
                // Drain the entire batch before taking a new snapshot of the accepted writes.
                if (!InFly) {
                    Retry(ctx);
                }
                return;
            }
            // scan and send messages up to MaxInFly
            ScanAndSend(ctx);
            // check if we need to finish
            FinishIfRequired(ctx);
        }

        void Retry(const TActorContext& ctx) {
            if (HullCtx->VCtx->GetOutOfSpaceState().GetGlobalColor() >= TSpaceColor::RED) {
                ctx.Schedule(TDuration::Seconds(1), NActors::NewEvent<TEvents::TEvWakeup>());
                return;
            }
            ctx.Send(SkeletonId, NActors::NewEvent<TEvTakeHullSnapshot>(true));
        }

        void Handle(TEvTakeHullSnapshotResult::TPtr& ev, const TActorContext& ctx) {
            THullDsSnap& snap = ev->Get()->Snap;
            Saviour.emplace(HullCtx, GroupInfo, std::move(snap.LogoBlobsSnap),
                std::make_shared<TLogoBlobFilterForOsiris>(HullCtx, snap.BarriersSnap.GetMemViewSnap()), LostData);
            StartScan(ctx);
        }

        void FinishIfRequired(const TActorContext& ctx) {
            if (InFly == 0) {
                YDB_LOG_ERROR_CTX(ctx, VDISKP(HullCtx->VCtx->VDiskLogPrefix, "THullOsirisActor: FINISH: BlobsResurrected# %" PRIu64 " PartsResurrected# %" PRIu64, BlobsResurrected, PartsResurrected));
                ctx.Send(NotifyId, NActors::NewEvent<TEvOsirisDone>(ConfirmedLsn));
                ctx.Send(ParentId, NActors::NewEvent<TEvents::TEvGone>());
                Die(ctx);
            }
        }

        void HandlePoison(const TActorContext &ctx) {
            Die(ctx);
        }

        STRICT_STFUNC(StateFunc,
            HFunc(TEvAnubisOsirisPutResult, Handle)
            CFunc(TEvents::TSystem::Wakeup, Retry)
            HFunc(TEvTakeHullSnapshotResult, Handle)
            CFunc(TEvents::TSystem::PoisonPill, HandlePoison)
        )

    public:
        static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
            return NKikimrServices::TActivity::BS_HULL_OSIRIS;
        }

        THullOsirisActor(
                const TActorId &notifyId,
                const TActorId &parentId,
                const TActorId &skeletonId,
                TIntrusivePtr<TBlobStorageGroupInfo> groupInfo,
                const THullCtxPtr& hullCtx,
                TLogoBlobsSnapshot&& logoBlobsSnap,
                NBarriers::TMemViewSnap barriersMemViewSnap,
                ui64 confirmedLsn,
                ui64 anubisOsirisMaxInFly,
                bool lostData)
            : TActorBootstrapped<THullOsirisActor>()
            , HullCtx(hullCtx)
            , ConfirmedLsn(confirmedLsn)
            , NotifyId(notifyId)
            , ParentId(parentId)
            , SkeletonId(skeletonId)
            , GroupInfo(std::move(groupInfo))
            , Saviour(std::in_place, HullCtx, GroupInfo, std::move(logoBlobsSnap),
                std::make_shared<TLogoBlobFilterForOsiris>(HullCtx, std::move(barriersMemViewSnap)), lostData)
            , MaxInFly(anubisOsirisMaxInFly)
            , LostData(lostData)
        {}
    };


    ////////////////////////////////////////////////////////////////////////////////
    // CreateHullOsiris
    ////////////////////////////////////////////////////////////////////////////////
    IActor *CreateHullOsiris(
            const TActorId &notifyId,
            const TActorId &parentId,
            const TActorId &skeletonId,
            TIntrusivePtr<TBlobStorageGroupInfo> groupInfo,
            const THullCtxPtr& hullCtx,
            TLogoBlobsSnapshot&& logoBlobsSnap,
            NBarriers::TMemViewSnap barriersMemViewSnap,
            ui64 confirmedLsn,
            ui64 maxInFly,
            bool lostData) {
        return new THullOsirisActor(notifyId, parentId, skeletonId, std::move(groupInfo), hullCtx,
            std::move(logoBlobsSnap), std::move(barriersMemViewSnap), confirmedLsn, maxInFly, lostData);
    }

} // NKikimr
