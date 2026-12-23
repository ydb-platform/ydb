#pragma once

#include "blobstorage_syncer_data.h"
#include <ydb/core/base/blobstorage.h>
#include <ydb/core/blobstorage/base/blobstorage_vdiskid.h>

namespace NKikimr {

    namespace NSyncer {
        class TSyncerJobTask;
    }
    class TSyncerContext;

    enum class EFullSyncPurpose { Standard, LostDataRecovery };

    struct TEvFullSyncBaselineReady : TEventLocal<TEvFullSyncBaselineReady, TEvBlobStorage::EvFullSyncBaselineReady> {};
    struct TEvCancelFullSyncJob : TEventLocal<TEvCancelFullSyncJob, TEvBlobStorage::EvCancelFullSyncJob> {};
    // A quorum has copied its baselines. Replay any staged prefix and commit this peer's checkpoint.
    struct TEvDrainFullSyncTail : TEventLocal<TEvDrainFullSyncTail, TEvBlobStorage::EvDrainFullSyncTail> {};

    struct TEvFullSyncTailCommitted : TEventLocal<TEvFullSyncTailCommitted, TEvBlobStorage::EvFullSyncTailCommitted> {
        const TVDiskIdShort VDiskId;
        const NSyncer::TPeerSyncState State;

        TEvFullSyncTailCommitted(TVDiskIdShort vdiskId, const NSyncer::TPeerSyncState& state)
            : VDiskId(vdiskId)
            , State(state)
        {}
    };

    struct TEvAdoptFullSyncTail : TEventLocal<TEvAdoptFullSyncTail, TEvBlobStorage::EvAdoptFullSyncTail> {};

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
                            const TActorId &notifyId, TActorId committerId = {},
                            EFullSyncPurpose purpose = EFullSyncPurpose::Standard);

} // NKikimr
