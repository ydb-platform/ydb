#pragma once

#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_context.h>

namespace NKikimr::NSyncLog {

inline bool CheckPhantomFlagRead(const TVDiskContextPtr& vctx, const NPDisk::TEvChunkReadResult& msg) {
    const auto& ctx = TActivationContext::AsActorContext();
    if (!vctx->CheckPDiskResponse(ctx, msg)) {
        return false;
    }
    // These reads cover only written pages. A gap means corruption, and the
    // VDisk cannot serve complete phantom flag snapshots until recovery.
    if (!msg.Data.IsReadable()) {
        ctx.Send(vctx->VDiskActorId, NActors::NewEvent<TEvPDiskErrorStateChange>(NKikimrProto::CORRUPTED, msg.StatusFlags,
                TStringBuilder() << "Unreadable phantom flag data in chunk " << msg.ChunkIdx << " at offset " << msg.Offset));
        return false;
    }
    return true;
}

} // namespace NKikimr::NSyncLog
