#pragma once

#include <ydb/core/blobstorage/vdisk/common/vdisk_context.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_pdiskctx.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_mongroups.h>
#include <ydb/core/blobstorage/vdisk/hulldb/hull_ds_all_snap.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_hugeblobctx.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_hulllogctx.h>


namespace NKikimr {

    struct TBalancingCfg {
        bool EnableSend;
        bool EnableDelete;

        bool BalanceOnlyHugeBlobs;
        TDuration JobGranularity;

        ui64 BatchSize;
        ui64 MaxToSendPerEpoch;
        ui64 MaxToDeletePerEpoch;

        TDuration ReadBatchTimeout;
        TDuration SendBatchTimeout;
        TDuration RequestBlobsOnMainTimeout;
        TDuration DeleteBatchTimeout;
        TDuration EpochTimeout;

        TDuration TimeToSleepIfNothingToDo;
    };

    struct TBalancingCtx {
        const TBalancingCfg Cfg;
        TIntrusivePtr<TVDiskContext> VCtx;
        TPDiskCtxPtr PDiskCtx;
        THugeBlobCtxPtr HugeBlobCtx;
        TActorId SkeletonId;
        NMonGroup::TBalancingGroup MonGroup;
        NMonGroup::TReplGroup ReplMonGroup;

        NKikimr::THullDsSnap Snap;

        TIntrusivePtr<TVDiskConfig> VDiskCfg;
        TIntrusivePtr<TBlobStorageGroupInfo> GInfo;

        ui32 MinHugeBlobInBytes;

        TBalancingCtx(
            const TBalancingCfg& cfg,
            TIntrusivePtr<TVDiskContext> vCtx,
            TPDiskCtxPtr pDiskCtx,
            THugeBlobCtxPtr hugeBlobCtx,
            TActorId skeletonId,
            NKikimr::THullDsSnap snap,
            TIntrusivePtr<TVDiskConfig> vDiskCfg,
            TIntrusivePtr<TBlobStorageGroupInfo> gInfo,
            ui32 minHugeBlobInBytes
        )
            : Cfg(cfg)
            , VCtx(std::move(vCtx))
            , PDiskCtx(std::move(pDiskCtx))
            , HugeBlobCtx(std::move(hugeBlobCtx))
            , SkeletonId(skeletonId)
            , MonGroup(VCtx->VDiskCounters.Regular, "subsystem", "balancing")
            , ReplMonGroup(VCtx->VDiskCounters, "subsystem", "repl")
            , Snap(std::move(snap))
            , VDiskCfg(std::move(vDiskCfg))
            , GInfo(std::move(gInfo))
            , MinHugeBlobInBytes(minHugeBlobInBytes)
        {
        }
    };

    struct TEvStartBalancing : TEventLocal<TEvStartBalancing, TEvBlobStorage::EvStartBalancing> {};

namespace NBalancing {

    struct TPartInfo {
        TLogoBlobID Key;
        NMatrix::TVectorType PartsMask;
        std::variant<TDiskPart, TRope> PartData;
        bool IsHugeBlob;
    };

    static constexpr ui64 READ_TIMEOUT_TAG = 0;
    static constexpr ui64 SEND_TIMEOUT_TAG = 1;
    static constexpr ui64 REQUEST_TIMEOUT_TAG = 2;
    static constexpr ui64 DELETE_TIMEOUT_TAG = 3;

    struct TEvBalancingSendPartsOnMain : TEventLocal<TEvBalancingSendPartsOnMain, TEvBlobStorage::EvBalancingSendPartsOnMain> {
        TEvBalancingSendPartsOnMain(const TVector<TLogoBlobID>& ids)
            : Ids(ids)
        {}

        TVector<TLogoBlobID> Ids;
    };

} // NBalancing
} // NKikimr
