#include "barriers_public.h"
#include "barriers_tree.h"
#include "barriers_essence.h"
#include <ydb/core/blobstorage/vdisk/hulldb/generic/hullds_idxsnap_it.h>
#include <ydb/core/blobstorage/vdisk/hulldb/generic/hullds_sst_it.h>

namespace NKikimr {
    namespace NBarriers {

        /////////////////////////////////////////////////////////////////////////////////////////////
        // TBarriersDsSnapshot
        /////////////////////////////////////////////////////////////////////////////////////////////
        TIntrusivePtr<TBarriersDsSnapshot::TBarriersEssence> TBarriersDsSnapshot::CreateEssence(
                const THullCtxPtr &hullCtx) const {
            return TBarriersDsSnapshot::TBarriersEssence::Create(hullCtx, MemViewSnap);
        }

        /////////////////////////////////////////////////////////////////////////////////////////////
        // TBarriersDs
        /////////////////////////////////////////////////////////////////////////////////////////////
        TBarriersDs::TBarriersDs(const TLevelIndexSettings &settings, std::shared_ptr<TRopeArena> arena)
            : TBase(settings, std::move(arena))
            , VDiskLogPrefix(settings.HullCtx->VCtx->VDiskLogPrefix)
            , MemView(std::make_unique<TMemView>(
                TIngressCache::Create(settings.HullCtx->VCtx->Top, settings.HullCtx->VCtx->ShortSelfVDisk),
                settings.HullCtx->GCOnlySynced, settings.HullCtx->DropBarriersOnTabletDeletion))
            , SoftBarriersSuspended(settings.HullCtx->WaitForMetadataOnStartup)
        {}

        TBarriersDs::TBarriersDs(
                const TLevelIndexSettings &settings,
                const NKikimrVDiskData::TLevelIndex &pb,
                ui64 entryPointLsn,
                std::shared_ptr<TRopeArena> arena)
            : TBase(settings, pb, entryPointLsn, std::move(arena))
            , VDiskLogPrefix(settings.HullCtx->VCtx->VDiskLogPrefix)
            , MemView(std::make_unique<TMemView>(
                TIngressCache::Create(settings.HullCtx->VCtx->Top, settings.HullCtx->VCtx->ShortSelfVDisk),
                settings.HullCtx->GCOnlySynced, settings.HullCtx->DropBarriersOnTabletDeletion))
            , SoftBarriersSuspended(settings.HullCtx->WaitForMetadataOnStartup)
        {}


        void TBarriersDs::PutToFresh(ui64 lsn, const TKeyBarrier &key, const TMemRecBarrier &memRec) {
            UpdateView(key, memRec);
            TBase::PutToFresh(lsn, key, memRec);
        }

        void TBarriersDs::PutToFresh(std::shared_ptr<TBase::TFreshAppendix> &&a, ui64 firstLsn, ui64 lastLsn) {
             Y_DEBUG_ABORT_UNLESS(a);

             // update barriers cache with newly inserted elements
             TFreshAppendix::TIterator it(Settings.HullCtx, a.get());
             it.SeekToFirst();
             while (it.Valid()) {
                 UpdateView(it.GetCurKey(), it.GetMemRec());
                 it.Next();
             }

            TBase::PutToFresh(std::move(a), firstLsn, lastLsn);
        }

        void TBarriersDs::LoadCompleted() {
            TBase::LoadCompleted();
            BuildMemView();
        }

        void TBarriersDs::MarkTabletDeleted(ui64 tabletId) {
            MemView->MarkTabletDeleted(tabletId);
        }

        void TBarriersDs::MarkTabletsDeleted(const THashSet<ui64> &tabletIds) {
            MemView->MarkTabletsDeleted(tabletIds);
        }

        void TBarriersDs::UpdateMemView(const TBarriersSst &sst) {
            Y_VERIFY_S(sst.IsLoaded(), VDiskLogPrefix);
            TBarriersSst::TMemIterator it(&sst);
            for (it.SeekToFirst(); it.Valid(); it.Next()) {
                UpdateView(it.GetCurKey(), it.GetMemRec());
            }
        }

        TBarriersDsSnapshot TBarriersDs::GetSnapshot(TActorSystem *) {
            return GetIndexSnapshot();
        }

        TBarriersDsSnapshot TBarriersDs::GetIndexSnapshot() {
            return TBarriersDsSnapshot(TBase::GetIndexSnapshot(), GetMemViewSnapshot());
        }

        TMemViewSnap TBarriersDs::GetMemViewSnapshot() {
            return MemView->GetSnapshot();
        }

        void TBarriersDs::UpdateView(const TKeyBarrier& key, const TMemRecBarrier& memRec) {
            if (!key.Hard && SoftBarriersSuspended) {
                // Preserve the applied cutoff. The index still receives all ingress updates.
                DeferredSoftBarriers = true;
                return;
            }
            MemView->Update(key, memRec);
        }

        void TBarriersDs::ResumeSoftBarriers() {
            SoftBarriersSuspended = false;
            if (std::exchange(DeferredSoftBarriers, false)) {
                BuildMemView(/*softOnly=*/true);
            }
        }

        void TBarriersDs::BuildMemView(bool softOnly) {
            TBase::TLevelIndexSnapshot snap = TBase::GetIndexSnapshot();
            TBase::TLevelIndexSnapshot::TForwardIterator it(Settings.HullCtx, &snap);

            TIndexRecordMerger<TKeyBarrier, TMemRecBarrier> merger(Settings.HullCtx->VCtx->Top->GType);
            auto callback = [&] (TKeyBarrier key, auto* merger) -> bool {
                const TMemRecBarrier& memRec = merger->GetMemRec();
                if (!softOnly || !key.Hard) {
                    UpdateView(key, memRec);
                }
                return true;
            };
            it.Walk(TKeyBarrier::First(), &merger, callback);
        }

    } // NBarriers
} // NKikimr
