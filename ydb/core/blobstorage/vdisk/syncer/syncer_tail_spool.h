#pragma once

#include "defs.h"
#include <ydb/core/blobstorage/base/blobstorage_syncstate.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_pdiskctx.h>

namespace NKikimr::NSyncer {

    struct TEvTailAppend : TEventLocal<TEvTailAppend, TEvBlobStorage::EvSyncerTailAppend> {
        TSyncState End;
        TString Data;

        TEvTailAppend(TSyncState end, TString data)
            : End(end)
            , Data(std::move(data))
        {}
    };

    struct TEvTailAppended : TEventLocal<TEvTailAppended, TEvBlobStorage::EvSyncerTailAppended> {
        TSyncState End;

        explicit TEvTailAppended(TSyncState end)
            : End(end)
        {}
    };

    struct TEvTailRead : TEventLocal<TEvTailRead, TEvBlobStorage::EvSyncerTailRead> {};

    struct TEvTailFragment : TEventLocal<TEvTailFragment, TEvBlobStorage::EvSyncerTailFragment> {
        TSyncState End;
        TString Data;

        TEvTailFragment(TSyncState end, TString data)
            : End(end)
            , Data(std::move(data))
        {}
    };

    struct TEvTailSpoolError : TEventLocal<TEvTailSpoolError, TEvBlobStorage::EvSyncerTailSpoolError> {
        NKikimrProto::EReplyStatus Status;

        explicit TEvTailSpoolError(NKikimrProto::EReplyStatus status)
            : Status(status)
        {}
    };

    // One append and one read may be outstanding. Read consumes the oldest acknowledged fragment.
    IActor* CreateSyncerTailSpool(TPDiskCtxPtr pdiskCtx, TActorId owner);

} // namespace NKikimr::NSyncer
