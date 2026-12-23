#pragma once

#include <ydb/core/blobstorage/vdisk/common/vdisk_hulllogctx.h>
#include <ydb/core/blobstorage/base/vdisk_lsn.h>
#include <ydb/core/base/blobstorage_write_source.h>

namespace NKikimr {

    class TEvHullHugeBlobLogged;

    enum class EHullLogMode {
        Single,
        MultiLogItem,
    };

    namespace NPDisk {
        struct TEvLog;
        struct TCommitRecord;
    }

    /////////////////////////////////////////////////////////////////////////////////////////
    // These function are used for construction of NPDisk::TEvLog messages, that
    // update Hull database. Resulting TEvLog messages contains callback that
    // notifies SyncLog and Skeleton after successful commit of these records
    // to recovery log
    /////////////////////////////////////////////////////////////////////////////////////////
    std::unique_ptr<NPDisk::TEvLog> CreateHullUpdate(const std::shared_ptr<THullLogCtx> &hullLogCtx,
                                             TLogSignature signature,
                                             const TString &data,
                                             TLsnSeg seg,
                                             void *cookie,
                                             std::unique_ptr<IEventBase> syncLogMsg,
                                             std::unique_ptr<TEvHullHugeBlobLogged> hugeKeeperNotice,
                                             TWriteSource writeSource,
                                             EHullLogMode mode = EHullLogMode::Single);

    std::unique_ptr<NPDisk::TEvLog> CreateHullUpdate(const std::shared_ptr<THullLogCtx> &hullLogCtx,
                                             TLogSignature signature,
                                             const NPDisk::TCommitRecord &commitRecord,
                                             const TString &data,
                                             TLsnSeg seg,
                                             void *cookie,
                                             std::unique_ptr<IEventBase> syncLogMsg,
                                             TWriteSource writeSource);

    std::unique_ptr<NPDisk::TEvLog> CreateHullUpdate(const std::shared_ptr<THullLogCtx> &hullLogCtx,
                                             TLogSignature signature,
                                             const TRcBuf &data,
                                             TLsnSeg seg,
                                             void *cookie,
                                             std::unique_ptr<IEventBase> syncLogMsg,
                                             std::unique_ptr<TEvHullHugeBlobLogged> hugeKeeperNotice,
                                             TWriteSource writeSource,
                                             EHullLogMode mode = EHullLogMode::Single);

    std::unique_ptr<NPDisk::TEvLog> CreateHullUpdate(const std::shared_ptr<THullLogCtx> &hullLogCtx,
                                             TLogSignature signature,
                                             const NPDisk::TCommitRecord &commitRecord,
                                             const TRcBuf &data,
                                             TLsnSeg seg,
                                             void *cookie,
                                             std::unique_ptr<IEventBase> syncLogMsg,
                                             TWriteSource writeSource);


} // NKikimr
