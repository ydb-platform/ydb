#pragma once

#include <ydb/core/base/blobstorage.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_log_context.h>

#include <util/generic/maybe.h>

#include <utility>

namespace NKikimr {

struct TEvCommitVDiskMetadata : public TEventLocal<TEvCommitVDiskMetadata, TEvBlobStorage::EvCommitVDiskMetadata> {
    TMaybe<NKikimrVDiskData::TElectionState> ElectionState;

    explicit TEvCommitVDiskMetadata(TMaybe<NKikimrVDiskData::TElectionState> electionState = Nothing())
        : ElectionState(std::move(electionState))
    {}
};

struct TEvCommitVDiskMetadataDone : public TEventLocal<TEvCommitVDiskMetadataDone, TEvBlobStorage::EvCommitVDiskMetadataDone> {
    NKikimrProto::EReplyStatus Status;

    explicit TEvCommitVDiskMetadataDone(NKikimrProto::EReplyStatus status = NKikimrProto::OK)
        : Status(status)
    {}
};

IActor *CreateMetadataActor(const TIntrusivePtr<TVDiskLogContext>& logCtx,
        NKikimrVDiskData::TMetadataEntryPoint metadataEntryPoint);

} // NKikimr
