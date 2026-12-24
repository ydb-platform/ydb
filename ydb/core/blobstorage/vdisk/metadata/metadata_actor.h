#pragma once

#include <ydb/core/base/blobstorage.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_log_context.h>

#include <optional>
#include <utility>

namespace NKikimr {

class TBlobStorageGroupInfo;

using TVDiskGroupConfig = NKikimrVDiskData::TMetadataEntryPoint::TGroupConfig;

TVDiskGroupConfig MakeVDiskGroupConfig(const TBlobStorageGroupInfo& info, ui64 incarnationGuid);
bool CanStartWithGroupConfig(const TVDiskGroupConfig& stored, const TVDiskGroupConfig& current);

// Carry only progress proved by this incarnation. The result is committed before serving the group.
void PrepareMetadataSync(const TVDiskGroupConfig& stored, TVDiskGroupConfig& current);
bool NeedsTwoRealmSync(const TVDiskGroupConfig& config);
bool CanCancelSoloRecovery(const TVDiskGroupConfig& config, ui32 selfRealm);
bool CanConfirmLocalFinal(const TVDiskGroupConfig& config, ui32 selfRealm);

struct TEvCommitVDiskMetadata : public TEventLocal<TEvCommitVDiskMetadata, TEvBlobStorage::EvCommitVDiskMetadata> {
    std::optional<NKikimrVDiskData::TElectionState> ElectionState;
    std::optional<TVDiskGroupConfig> GroupConfig;

    explicit TEvCommitVDiskMetadata(std::optional<NKikimrVDiskData::TElectionState> electionState = std::nullopt)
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
