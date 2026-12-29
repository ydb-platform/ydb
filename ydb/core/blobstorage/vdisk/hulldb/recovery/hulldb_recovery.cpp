#include "hulldb_recovery.h"
#include <ydb/core/blobstorage/vdisk/hulldb/generic/hullds_sst_it.h>
#include <google/protobuf/messagext.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::BS_HULLRECS

namespace NKikimr {

    const char *THullDbRecovery::OpMode2Str(EOpMode mode) {
        switch (mode) {
            case RECOVERY:  return "RECOVERY";
            case NORMAL:    return "NORMAL";
            default:        return "UNKNOWN";
        }
    }

    THullDbRecovery::THullDbRecovery(TIntrusivePtr<THullCtx> hullCtx)
        : HullDs(new THullDs(hullCtx))
        , Filter(hullCtx->VCtx->Top, hullCtx->VCtx->ShortSelfVDisk)
    {}

    ///////////////// LOGOBLOBS /////////////////////////////////////////////
    void THullDbRecovery::ReplayAddLogoBlobCmd(
            const TActorContext &ctx,
            const TLogoBlobID &id,
            ui8 partId,
            const TIngress &ingress,
            TRope buffer,
            std::optional<ui64> checksum,
            ui64 lsn,
            EOpMode mode)
    {
        Y_VERIFY_S(!id.PartId(), HullDs->HullCtx->VCtx->VDiskLogPrefix);
        YDB_LOG_DEBUG_CTX(ctx, VDISKP(HullDs->HullCtx->VCtx->VDiskLogPrefix, "Db# LogoBlobs action# add_data mode# %s id# %s lsn# %" PRIu64 " bufSize# %" PRIu32, OpMode2Str(mode), id.ToString().data(), lsn, ui32(buffer.GetSize())));

        if (buffer) {
            HullDs->LogoBlobs->PutToFresh(lsn, TKeyLogoBlob(id), partId, ingress, std::move(buffer), checksum);
        } else {
            const TBlobStorageGroupType gtype = HullDs->HullCtx->VCtx->Top->GType;
            Y_DEBUG_ABORT_UNLESS(!gtype.PartSize(TLogoBlobID(id, partId)));
            HullDs->LogoBlobs->PutToFresh(lsn, TKeyLogoBlob(id), TMemRecLogoBlob(ingress));
        }
    }

    void THullDbRecovery::ReplayAddLogoBlobCmd(
            const TActorContext &ctx,
            const TLogoBlobID &id,
            const TIngress &ingress,
            ui64 lsn,
            EOpMode mode)
    {
        Y_VERIFY_S(!id.PartId(), HullDs->HullCtx->VCtx->VDiskLogPrefix);
        YDB_LOG_DEBUG_CTX(ctx, VDISKP(HullDs->HullCtx->VCtx->VDiskLogPrefix, "Db# LogoBlobs action# add_idx mode# %s id# %s lsn# %" PRIu64, OpMode2Str(mode), id.ToString().data(), lsn));

        HullDs->LogoBlobs->PutToFresh(lsn, TKeyLogoBlob(id), TMemRecLogoBlob(ingress));
    }

    void THullDbRecovery::ReplayAddHugeLogoBlobCmd(
            const TActorContext &ctx,
            const TLogoBlobID &id,
            const TIngress &ingress,
            const TDiskPart &diskAddr,
            ui64 lsn,
            EOpMode mode)
    {
        Y_VERIFY_S(!id.PartId(), HullDs->HullCtx->VCtx->VDiskLogPrefix);
        YDB_LOG_DEBUG_CTX(ctx, VDISKP(HullDs->HullCtx->VCtx->VDiskLogPrefix, "Db# LogoBlobs action# add_data_huge mode# %s id# %s lsn# %" PRIu64, OpMode2Str(mode), id.ToString().data(), lsn));

        TMemRecLogoBlob memRecLogoBlob(ingress);
        memRecLogoBlob.SetHugeBlob(diskAddr);
        HullDs->LogoBlobs->PutToFresh(lsn, TKeyLogoBlob(id), memRecLogoBlob);
    }

    void THullDbRecovery::ReplayAddBulkSst(
            const TActorContext &ctx,
            const TAddBulkSstEssence &essence,
            const TLsnSeg &seg,
            EOpMode mode)
    {
        YDB_LOG_DEBUG_CTX(ctx, VDISKP(HullDs->HullCtx->VCtx->VDiskLogPrefix, "Db# LogoBlobs Db# Blocks Db# Barriers action# bulk_sst mode# %s lsn# %" PRIu64 " essence# %s", OpMode2Str(mode), seg.Point(), essence.ToString().data()));

        // FIXME: implement
        //HullDs->LogoBlobs->ApplyUncommittedReplSegment(std::move(sst), HullDs->HullCtx);


        for (const auto &addition : essence.LogoBlobsAdditions) {
            HullDs->LogoBlobs->InsertSstAtLevel0(addition.Sst, HullDs->HullCtx);
        }
        // Unlike LogoBlobs, the Blocks and Barriers databases have in-memory state derived from them
        // (TBlocksCache and NBarriers::TMemView) that is only built at startup and then kept up to
        // date record by record. An SST inserted straight into level 0 goes around both of them, so
        // feed its records in explicitly. (Nothing currently writes such SSTs -- repl only ever adds
        // LogoBlobs -- but silently losing the blocks would mean serving unblocked writes and never
        // learning that a tablet was deleted.)
        for (const auto &addition : essence.BlocksAdditions) {
            HullDs->Blocks->InsertSstAtLevel0(addition.Sst, HullDs->HullCtx);
            UpdateBlocksCache(*addition.Sst);
        }
        for (const auto &addition : essence.BarriersAdditions) {
            HullDs->Barriers->InsertSstAtLevel0(addition.Sst, HullDs->HullCtx);
            HullDs->Barriers->UpdateMemView(*addition.Sst);
        }
    }

    ///////////////// BLOCKS ////////////////////////////////////////////////
    void THullDbRecovery::ReplayAddBlockCmd(
            const TActorContext &ctx,
            ui64 tabletId,
            ui32 gen,
            ui64 issuerGuid,
            ui64 lsn,
            EOpMode mode)
    {
        YDB_LOG_DEBUG_CTX(ctx, VDISKP(HullDs->HullCtx->VCtx->VDiskLogPrefix, "Db# Blocks action# add mode# %s tabletId# %" PRIu64 " gen# %" PRIu32 " lsn# %" PRIu64, OpMode2Str(mode), tabletId, gen, lsn));

        UpdateBlocksCache(tabletId, gen, issuerGuid, lsn, mode);
        HullDs->Blocks->PutToFresh(lsn, TKeyBlock(tabletId), TMemRecBlock(gen));
    }

    void THullDbRecovery::UpdateBlocksCache(ui64 tabletId, ui32 gen, ui64 issuerGuid, ui64 lsn, EOpMode mode) {
        switch (mode) {
            case THullDbRecovery::NORMAL:
                BlocksCache.CommitInFlight(tabletId, {gen, issuerGuid}, lsn);
                break;
            case THullDbRecovery::RECOVERY:
                // Update cache of blocks; we update it even when we replay log as we preinitialize
                // cache only with SST's
                BlocksCache.UpdatePersistent(tabletId, {gen, issuerGuid});
                break;
        }
        if (NGc::CompleteDelBlock(gen) && HullDs->Barriers) {
            HullDs->Barriers->MarkTabletDeleted(tabletId);
        }
    }

    void THullDbRecovery::UpdateBlocksCache(const TBlocksSst &sst) {
        Y_VERIFY_S(sst.IsLoaded(), HullDs->HullCtx->VCtx->VDiskLogPrefix);

        THashSet<ui64> deletedTablets;
        TBlocksSst::TMemIterator it(&sst);
        for (it.SeekToFirst(); it.Valid(); it.Next()) {
            const ui64 tabletId = it.GetCurKey().TabletId;
            const ui32 gen = it.GetMemRec().BlockedGeneration;
            BlocksCache.UpdatePersistent(tabletId, {gen, 0});
            if (NGc::CompleteDelBlock(gen)) {
                deletedTablets.insert(tabletId);
            }
        }

        if (!deletedTablets.empty() && HullDs->Barriers) {
            HullDs->Barriers->MarkTabletsDeleted(deletedTablets);
        }
    }

    void THullDbRecovery::UpdateBlocksCache(
            const std::shared_ptr<TFreshAppendixBlocks> &blocks,
            TLsnSeg seg,
            EOpMode mode)
    {
        Y_DEBUG_ABORT_UNLESS(blocks);

        // update blocks cache with newly inserted elements
        TFreshAppendixBlocks::TIterator it(HullDs->HullCtx, blocks.get());
        it.SeekToFirst();
        ui64 lsnIt = seg.First;
        while (it.Valid()) {
            // TODO(alexvru): correct handling of fresh appendix with blocks
            UpdateBlocksCache(it.GetCurKey().TabletId, it.GetMemRec().BlockedGeneration, 0, lsnIt++, mode);
            it.Next();
        }
        Y_VERIFY_S(seg.Last + 1 == lsnIt, HullDs->HullCtx->VCtx->VDiskLogPrefix);
    }

    ///////////////// GC ////////////////////////////////////////////////////
    void THullDbRecovery::ReplayAddBarrierCmd(
            const TActorContext &ctx,
            ui64 tabletID,
            ui32 channel,
            ui32 gen,
            ui32 genCounter,
            ui32 collectGen,
            ui32 collectStep,
            bool hard,
            const TBarrierIngress &ingress,
            ui64 lsn,
            EOpMode mode)
    {
        YDB_LOG_DEBUG_CTX(ctx, VDISKP(HullDs->HullCtx->VCtx->VDiskLogPrefix, "Db# Barriers action# add mode# %s tabletID# %" PRIu64 " channel# %" PRIu32 " gen# %" PRIu32 " genCounter# %" PRIu32 " collectGen# %" PRIu32 " collectStep# %" PRIu32 " hard# %s lsn# %" PRIu64, OpMode2Str(mode), tabletID, channel, gen, genCounter, collectGen, collectStep, hard ? "true" : "false", lsn));

        TKeyBarrier keyBarrier(tabletID, channel, gen, genCounter, hard);
        TMemRecBarrier memRecBarrier(collectGen, collectStep, ingress);
        HullDs->Barriers->PutToFresh(lsn, keyBarrier, memRecBarrier);

        if (HullDs->HullCtx->BarrierValidation) {
            UpdateBarrierCache(keyBarrier);
        }
    }

    void THullDbRecovery::UpdateBarrierCache(const TKeyBarrier& key) {
        if (!key.Hard && HullDs->Barriers->AreSoftBarriersSuspended()) {
            return;
        }
        // take a snapshot of the database including new record's LSN
        auto snapshot = HullDs->Barriers->GetSnapshotForLocalRead();

        // create an iterator and seek to the just added key
        TBarriersSnapshot::TForwardIterator it(HullDs->HullCtx, &snapshot);
        TIndexRecordMerger<TKeyBarrier, TMemRecBarrier> merger(HullDs->HullCtx->VCtx->Top->GType);
        Y_VERIFY_S(it.PutExactToMerger(key, &merger), HullDs->HullCtx->VCtx->VDiskLogPrefix);
        merger.Finish();
        const TMemRecBarrier& memRec = merger.GetMemRec();

        // check if the record has quorum
        if (!HullDs->HullCtx->GCOnlySynced || key.Hard || memRec.Ingress.IsQuorum(HullDs->Barriers->GetGroupInfo())) {
            // apply new record to the barrier cache
            BarrierCache.Update(key.TabletId, key.Channel, key.Hard, memRec.CollectGen, memRec.CollectStep);
        }
    }

    void THullDbRecovery::UpdateBarrierCache(const std::shared_ptr<TFreshAppendixBarriers>& barriers) {
        Y_DEBUG_ABORT_UNLESS(barriers);

        // update barriers cache with newly inserted elements
        TFreshAppendixBarriers::TIterator it(HullDs->HullCtx, barriers.get());
        it.SeekToFirst();
        while (it.Valid()) {
            UpdateBarrierCache(it.GetCurKey());
            it.Next();
        }
    }

    // function checks incoming garbage collection message for duplicates
    bool THullDbRecovery::CheckGC(const TActorContext &ctx, const NKikimrBlobStorage::TEvVCollectGarbage &record) {
        TVector<TLogoBlobID> vec;
        vec.reserve(record.KeepSize() + record.DoNotKeepSize());

        for (ui32 i = 0; i < record.KeepSize(); ++i) {
            TLogoBlobID id = LogoBlobIDFromLogoBlobID(record.GetKeep(i));
            Y_VERIFY_S(id.PartId() == 0, HullDs->HullCtx->VCtx->VDiskLogPrefix);
            vec.push_back(id);
        }

        for (ui32 i = 0; i < record.DoNotKeepSize(); ++i) {
            TLogoBlobID id = LogoBlobIDFromLogoBlobID(record.GetDoNotKeep(i));
            Y_VERIFY_S(id.PartId() == 0, HullDs->HullCtx->VCtx->VDiskLogPrefix);
            vec.push_back(id);
        }

        if (vec.size() < 2)
            return true;

        Sort(vec.begin(), vec.end());

        TLogoBlobID id(vec[0]);
        for (ui32 i = 1; i < vec.size(); ++i) {
            if (id == vec[i]) {
                YDB_LOG_CRIT_CTX(ctx, VDISKP(HullDs->HullCtx->VCtx->VDiskLogPrefix, "Duplicates blob: %s in TEvVCollectGarbage: %s", ToString(id).data(), ShortUtf8DebugString(record).data()));
                return false;
            }

            id = vec[i];
        }

        return true;
    }

    TBlocksCache::TBlockRes THullDbRecovery::IsBlocked(const NKikimrBlobStorage::TEvVCollectGarbage &record) const {
        const ui64 tabletID = record.GetTabletId();
        const ui32 recordGeneration = record.GetRecordGeneration();
        const ui32 collectGeneration = record.GetCollectGeneration();
        const ui32 collectStep = record.GetCollectStep();
        const bool completeDel = NGc::CompleteDelCmd(collectGeneration, collectStep);

        // check blocked
        ui32 actualGen = 0;
        auto res = BlocksCache.IsBlocked(tabletID, {recordGeneration, 0}, &actualGen);
        switch (res.Status) {
            case TBlocksCache::EStatus::OK:
                return res;
            case TBlocksCache::EStatus::BLOCKED_PERS:
            case TBlocksCache::EStatus::BLOCKED_INFLIGH:
                if (completeDel && actualGen == Max<ui32>()) {
                    // Complete table deletion command -> OK
                    return {TBlocksCache::EStatus::OK, 0};
                } else {
                    // BLOCKED_PERS or BLOCKED_INFLIGH, depending on res
                    return res;
                }
        }
    }

    void THullDbRecovery::ReplayAddGCCmd(
            const TActorContext &ctx,
            const NKikimrBlobStorage::TEvVCollectGarbage &record,
            const TBarrierIngress &ingress,
            ui64 lsn)
    {
        ReplayAddGCCmd_BarrierSubcommand(ctx, record, ingress, lsn, THullDbRecovery::NORMAL);
        ReplayAddGCCmd_LogoBlobsSubcommand(ctx, record, lsn, THullDbRecovery::NORMAL);
    }

    void THullDbRecovery::ReplayAddGCCmd_BarrierSubcommand(
            const TActorContext &ctx,
            const NKikimrBlobStorage::TEvVCollectGarbage &record,
            const TBarrierIngress &ingress,
            ui64 lsn,
            EOpMode mode) {

        const bool collect = record.HasCollectGeneration();
        if (collect) {
            const ui64 tabletID = record.GetTabletId();
            const ui32 channel = record.GetChannel();
            const ui32 gen = record.GetRecordGeneration();
            const ui32 genCounter = record.GetPerGenerationCounter();
            const ui32 collectGeneration = record.GetCollectGeneration();
            const ui32 collectStep = record.GetCollectStep();
            const bool hard = record.GetHard();

            ReplayAddBarrierCmd(ctx, tabletID, channel, gen, genCounter, collectGeneration, collectStep, hard,
                    ingress, lsn, mode);
        }
    }

    void THullDbRecovery::ReplayAddGCCmd_LogoBlobsSubcommand(
            const TActorContext &ctx,
            const NKikimrBlobStorage::TEvVCollectGarbage &record,
            ui64 lsn,
            EOpMode mode)
    {
        if (mode == RECOVERY) {
            // we check at RECOVERY mode only, because incoming message is being checked early
            Y_VERIFY_S(CheckGC(ctx, record), HullDs->HullCtx->VCtx->VDiskLogPrefix); // TODO: CheckGC consume resources just to be sure incoming message is good
        }

        // set up keep bits
        TIngress ingressKeep;
        ingressKeep.SetKeep(TIngress::IngressMode(HullDs->HullCtx->VCtx->Top->GType), CollectModeKeep);
        for (ui32 i = 0; i < record.KeepSize(); ++i) {
            TLogoBlobID id = LogoBlobIDFromLogoBlobID(record.GetKeep(i));
            Y_VERIFY_S(id.PartId() == 0, HullDs->HullCtx->VCtx->VDiskLogPrefix);
            // Put only those logoblobs that belong to this vdisk
            if (Filter.Check(id)) {
                TKeyLogoBlob key(id);
                TMemRecLogoBlob memRec(ingressKeep);
                HullDs->LogoBlobs->PutToFresh(lsn, key, memRec);
                YDB_LOG_DEBUG_CTX(ctx, VDISKP(HullDs->HullCtx->VCtx->VDiskLogPrefix, "Db# LogoBlobs action# set_keep mode# %s id# %s lsn# %" PRIu64, OpMode2Str(mode), id.ToString().data(), lsn));
            }
        }

        // set up do not keep bits
        TIngress ingressDontKeep;
        ingressDontKeep.SetKeep(TIngress::IngressMode(HullDs->HullCtx->VCtx->Top->GType), CollectModeDoNotKeep);
        for (ui32 i = 0; i < record.DoNotKeepSize(); ++i) {
            TLogoBlobID id = LogoBlobIDFromLogoBlobID(record.GetDoNotKeep(i));
            Y_VERIFY_S(id.PartId() == 0, HullDs->HullCtx->VCtx->VDiskLogPrefix);
            if (Filter.Check(id)) {
                TKeyLogoBlob key(id);
                TMemRecLogoBlob memRec(ingressDontKeep);
                HullDs->LogoBlobs->PutToFresh(lsn, key, memRec);
                YDB_LOG_DEBUG_CTX(ctx, VDISKP(HullDs->HullCtx->VCtx->VDiskLogPrefix, "Db# LogoBlobs action# set_dont_keep mode# %s id# %s lsn# %" PRIu64, OpMode2Str(mode), id.ToString().data(), lsn));
            }
        }
    }

    void THullDbRecovery::ReplaySyncDataCmd_LogoBlobsBatch(
            const TActorContext &ctx,
            std::shared_ptr<TFreshAppendixLogoBlobs> &&logoBlobs,
            TLsnSeg seg,
            EOpMode mode)
    {
        YDB_LOG_DEBUG_CTX(ctx, "LogoBlobs sync_data_batch",
            {"VDiskLogPrefix", HullDs->HullCtx->VCtx->VDiskLogPrefix},
            {"mode", OpMode2Str(mode)},
            {"lsn", seg});

        Y_VERIFY_S(logoBlobs && (seg.Last - seg.First + 1 == logoBlobs->GetSize()),
                HullDs->HullCtx->VCtx->VDiskLogPrefix);
        HullDs->LogoBlobs->PutToFresh(std::move(logoBlobs), seg.First, seg.Last);
    }

    void THullDbRecovery::ReplaySyncDataCmd_BlocksBatch(
            const TActorContext &ctx,
            std::shared_ptr<TFreshAppendixBlocks> &&blocks,
            TLsnSeg seg,
            EOpMode mode)
    {
        YDB_LOG_DEBUG_CTX(ctx, "Blocks sync_data_batch",
            {"VDiskLogPrefix", HullDs->HullCtx->VCtx->VDiskLogPrefix},
            {"mode", OpMode2Str(mode)},
            {"lsn", seg});

        Y_VERIFY_S(blocks && (seg.Last - seg.First + 1 == blocks->GetSize()),
                HullDs->HullCtx->VCtx->VDiskLogPrefix);
        UpdateBlocksCache(blocks, seg, mode);
        HullDs->Blocks->PutToFresh(std::move(blocks), seg.First, seg.Last);
    }

    void THullDbRecovery::ReplaySyncDataCmd_BarriersBatch(
            const TActorContext &ctx,
            std::shared_ptr<TFreshAppendixBarriers> &&barriers,
            TLsnSeg seg,
            EOpMode mode)
    {
        YDB_LOG_DEBUG_CTX(ctx, "Barriers sync_data_batch",
            {"VDiskLogPrefix", HullDs->HullCtx->VCtx->VDiskLogPrefix},
            {"mode", OpMode2Str(mode)},
            {"lsn", seg});

        Y_VERIFY_S(barriers && (seg.Last - seg.First + 1 == barriers->GetSize()),
                HullDs->HullCtx->VCtx->VDiskLogPrefix);
        if (HullDs->HullCtx->BarrierValidation) {
            UpdateBarrierCache(barriers);
        }
        HullDs->Barriers->PutToFresh(std::move(barriers), seg.First, seg.Last);
    }

    void THullDbRecovery::GetOwnedChunks(TSet<TChunkIdx>& chunks) const
    {
        HullDs->LogoBlobs->GetOwnedChunks(chunks);
        HullDs->Blocks->GetOwnedChunks(chunks);
        HullDs->Barriers->GetOwnedChunks(chunks);
    }

    void THullDbRecovery::ResolveStripeSsts(const THashSet<TChunkIdx>& stripeChunks)
    {
        HullDs->LogoBlobs->ResolveStripeSsts(stripeChunks);
        HullDs->Blocks->ResolveStripeSsts(stripeChunks);
        HullDs->Barriers->ResolveStripeSsts(stripeChunks);
    }

    void THullDbRecovery::ForEachStripeExtent(const THashSet<TChunkIdx>& stripeChunks,
            const std::function<void(const TDiskPart&)>& callback) const
    {
        HullDs->LogoBlobs->ForEachStripeExtent(stripeChunks, callback);
        HullDs->Blocks->ForEachStripeExtent(stripeChunks, callback);
        HullDs->Barriers->ForEachStripeExtent(stripeChunks, callback);
    }

    void THullDbRecovery::UpdateBarrierGroupInfo(const TIntrusivePtr<TBlobStorageGroupInfo>& info) {
        HullDs->Barriers->UpdateGroupInfo(info, [this](ui64 tabletId, ui8 channel, const NBarriers::TCurrentBarrier& barrier) {
            if (HullDs->HullCtx->BarrierValidation) {
                BarrierCache.Update(tabletId, channel, false, barrier.CollectGen, barrier.CollectStep);
            }
        });
    }

    void THullDbRecovery::ResumeSoftBarriers() {
        if (HullDs->Barriers->AreSoftBarriersSuspended()) {
            HullDs->Barriers->ResumeSoftBarriers();
            BuildBarrierCache();
        }
    }

    void THullDbRecovery::BuildBarrierCache()
    {
        if (HullDs->HullCtx->BarrierValidation) {
            BarrierCache.Build(HullDs.Get());
        }
    }

    void THullDbRecovery::BuildBlocksCache()
    {
        BlocksCache.Build(HullDs.Get());
        if (HullDs && HullDs->Barriers) {
            // Mark them in one go: the set covers every tablet ever completely deleted on this
            // group, so a per-tablet purge of the barriers index would grow without bound.
            THashSet<ui64> deletedTablets;
            BlocksCache.ForEachDeletedTablet([&deletedTablets](ui64 tabletId) {
                deletedTablets.insert(tabletId);
            });
            if (!deletedTablets.empty()) {
                HullDs->Barriers->MarkTabletsDeleted(deletedTablets);
            }
        }
    }

    TSatisfactionRank THullDbRecovery::GetSatisfactionRank(EHullDbType t, ESatisfactionRankType s) const
    {
        return HullDs->GetSatisfactionRank(t, s);
    }

    void THullDbRecovery::OutputHtmlForDb(IOutputStream &str) const
    {
        if (HullDs) {
            if (HullDs->LogoBlobs)
                HullDs->LogoBlobs->OutputHtml("LogoBlobs", str);
            if (HullDs->Blocks)
                HullDs->Blocks->OutputHtml("Blocks", str);
            if (HullDs->Barriers)
                HullDs->Barriers->OutputHtml("Barriers", str);
        }
    }

    void THullDbRecovery::OutputHtmlForHugeBlobDeleter(IOutputStream &str) const
    {
        if (HullDs && HullDs->LogoBlobs) {
            HullDs->LogoBlobs->DelayedCompactionDeleterInfo->RenderState(str);
        }
    }

    void THullDbRecovery::OutputProtoForDb(NKikimrVDisk::VDiskStat *proto) const {
        if (HullDs) {
            if (HullDs->LogoBlobs) {
                HullDs->LogoBlobs->OutputProto(proto->mutable_logoblobs());
            }
            if (HullDs->Blocks) {
                HullDs->Blocks->OutputProto(proto->mutable_blocks());
            }
            if (HullDs->Barriers) {
                HullDs->Barriers->OutputProto(proto->mutable_barriers());
            }
        }
    }

} // NKikimr
