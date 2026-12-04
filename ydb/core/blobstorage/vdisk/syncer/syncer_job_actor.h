#pragma once

#include "defs.h"
#include <ydb/core/base/blobstorage.h>
#include <ydb/core/blobstorage/base/blobstorage_vdiskid.h>

namespace NKikimr {

    namespace NSyncer {
        class TSyncerJobTask;
    }
    class TSyncerContext;

    struct TEvFullSyncTailCommitted : TEventLocal<TEvFullSyncTailCommitted, TEvBlobStorage::EvFullSyncTailCommitted> {
        const TVDiskIdShort VDiskId;

        explicit TEvFullSyncTailCommitted(TVDiskIdShort vdiskId)
            : VDiskId(vdiskId)
        {}
    };

    ////////////////////////////////////////////////////////////////////////////
    // TEvSyncerJobDone
    ////////////////////////////////////////////////////////////////////////////
    struct TEvSyncerJobDone :
            public TEventLocal<TEvSyncerJobDone, TEvBlobStorage::EvSyncJobDone>
    {
        std::unique_ptr<NSyncer::TSyncerJobTask> Task;

        TEvSyncerJobDone(std::unique_ptr<NSyncer::TSyncerJobTask> task)
            : Task(std::move(task))
        {}
    };

    ////////////////////////////////////////////////////////////////////////////
    // TSyncerJob CREATOR
    ////////////////////////////////////////////////////////////////////////////
    IActor* CreateSyncerJob(const TIntrusivePtr<TSyncerContext> &sc,
                            std::unique_ptr<NSyncer::TSyncerJobTask> task,
                            const TActorId &notifyId, TActorId committerId = {});

} // NKikimr
