#pragma once

#include "defs.h"
#include <ydb/core/blobstorage/vdisk/common/vdisk_context.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_mongroups.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_lsnmngr.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_pdiskctx.h>
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullbase_logoblob.h>
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullbase_block.h>
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullbase_barrier.h>
#include <ydb/core/blobstorage/vdisk/hulldb/generic/hullds_idx.h>

namespace NKikimr {

    class TSyncerContext : public TThrRefBase {
    public:
        const TIntrusivePtr<TVDiskContext> VCtx;
        const TIntrusivePtr<TLsnMngr> LsnMngr;
        const TPDiskCtxPtr PDiskCtx;
        const TActorId SkeletonId;
        const TActorId AnubisRunnerId;
        const TActorId LoggerId;
        const TActorId LogCutterId;
        const TActorId SyncLogId;
        const TIntrusivePtr<TLevelIndex<TKeyLogoBlob, TMemRecLogoBlob>> LevelIndexLogoBlob;
        const TIntrusivePtr<TLevelIndex<TKeyBlock, TMemRecBlock>> LevelIndexBlock;
        const TIntrusivePtr<TLevelIndex<TKeyBarrier, TMemRecBarrier>> LevelIndexBarrier;
        const TIntrusivePtr<TVDiskConfig> Config;
        const ui64 StartupDataSyncBlockedUntilCutLsn;
        NMonGroup::TSyncerGroup MonGroup;

        TSyncerContext(TIntrusivePtr<TVDiskContext> vctx,
                TIntrusivePtr<TLsnMngr> lsnMngr,
                TPDiskCtxPtr pdiskCtx,
                const TActorId &skeletonId,
                const TActorId &anubisRunnerId,
                const TActorId &loggerId,
                const TActorId &logCutterId,
                const TActorId &syncLogId,
                TIntrusivePtr<TLevelIndex<TKeyLogoBlob, TMemRecLogoBlob>> levelIndexLogoBlob,
                TIntrusivePtr<TLevelIndex<TKeyBlock, TMemRecBlock>> levelIndexBlock,
                TIntrusivePtr<TLevelIndex<TKeyBarrier, TMemRecBarrier>> levelIndexBarrier,
                TIntrusivePtr<TVDiskConfig> config,
                ui64 startupDataSyncBlockedUntilCutLsn = 0)
            : VCtx(std::move(vctx))
            , LsnMngr(std::move(lsnMngr))
            , PDiskCtx(std::move(pdiskCtx))
            , SkeletonId(skeletonId)
            , AnubisRunnerId(anubisRunnerId)
            , LoggerId(loggerId)
            , LogCutterId(logCutterId)
            , SyncLogId(syncLogId)
            , LevelIndexLogoBlob(levelIndexLogoBlob)
            , LevelIndexBlock(levelIndexBlock)
            , LevelIndexBarrier(levelIndexBarrier)
            , Config(std::move(config))
            , StartupDataSyncBlockedUntilCutLsn(startupDataSyncBlockedUntilCutLsn)
            , MonGroup(VCtx->GetCounterGroups(), "subsystem", "syncer")
        {
            Y_ABORT_UNLESS(VCtx && LsnMngr && PDiskCtx);
            Y_ABORT_UNLESS(SkeletonId && LoggerId && LogCutterId && SyncLogId);
        }
    };

    using TSyncerContextPtr = TIntrusivePtr<TSyncerContext>;

} // NKikimr
