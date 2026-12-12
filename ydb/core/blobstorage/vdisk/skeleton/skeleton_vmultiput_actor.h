#pragma once

#include "defs.h"

#include <ydb/core/blobstorage/vdisk/common/vdisk_events.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_context.h>
#include <ydb/core/blobstorage/base/batched_vec.h>
#include <ydb/core/blobstorage/base/utility.h>

namespace NKikimr {

struct TEvVMultiPutItemResult : TEventLocal<TEvVMultiPutItemResult, TEvBlobStorage::EvVMultiPutItemResult> {
    TLogoBlobID BlobId;
    ui64 ItemIdx;
    NKikimrProto::EReplyStatus Status;
    TString ErrorReason;
    bool WrittenBeyondBarrier;

    TEvVMultiPutItemResult(TLogoBlobID id, ui64 itemIdx, NKikimrProto::EReplyStatus status, TString errorReason,
            bool writtenBeyondBarrier)
        : TEventLocal()
        , BlobId(id)
        , ItemIdx(itemIdx)
        , Status(status)
        , ErrorReason(std::move(errorReason))
        , WrittenBeyondBarrier(writtenBeyondBarrier)
    {}
};

// Owns the request until all writes needed for its reply are durable.
struct TMultiPutReply {
    struct TItem {
        NKikimrProto::EReplyStatus Status = NKikimrProto::OK;
        TString ErrorReason;
        bool WrittenBeyondBarrier = false;
        bool Received = false;
    };

    TBatchedVec<TItem> Items;
    TEvBlobStorage::TEvVMultiPut::TPtr Event;
    TOutOfSpaceStatus OOSStatus;
    TActorIDPtr SkeletonFrontIDPtr;
    ::NMonitoring::TDynamicCounters::TCounterPtr Counter;
    ui64 IncarnationGuid;

    TMultiPutReply(TEvBlobStorage::TEvVMultiPut::TPtr& ev, TOutOfSpaceStatus oosStatus,
        TActorIDPtr skeletonFrontIDPtr, ::NMonitoring::TDynamicCounters::TCounterPtr counter, ui64 incarnationGuid);
    void Send(const TActorContext& ctx, const TVDiskContextPtr& vCtx);
};

IActor* CreateSkeletonVMultiPutActor(TActorId leaderId, std::unique_ptr<TMultiPutReply> reply, TVDiskContextPtr vCtx);

} // NKikimr
