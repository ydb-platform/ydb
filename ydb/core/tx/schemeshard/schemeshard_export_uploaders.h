#pragma once

#include <ydb/core/scheme/scheme_pathid.h>

#include <ydb/library/actors/core/actor.h>

namespace NKikimrSchemeOp {
    enum EPathType : int;
    class TExportMetadata;
}

namespace NKikimr::NBackup {
    struct TEncryptionIV;
    class TMetadata;
}

namespace NKikimr::NSchemeShard {

// Waits for TEvWakeup before uploading, so the caller can commit its transaction first.
template <typename TSettings>
NActors::IActor* CreateExportCompletionUploader(
    NActors::TActorId schemeShard,
    ui64 exportId,
    ui32 itemIdx,
    const TSettings& settings,
    const TString& destinationPrefix,
    const TString& checksumJson,
    bool enableChecksums,
    const TMaybe<NBackup::TEncryptionIV>& iv);

template <typename TSettings>
NActors::IActor* CreateSchemeUploader(NActors::TActorId schemeShard, ui64 exportId, ui32 itemIdx, TPathId sourcePathId,
    NKikimrSchemeOp::EPathType sourcePathType,
    const TSettings& settings, const TString& databaseRoot, NBackup::TMetadata metadata,
    bool enablePermissions, bool enableChecksums, const TMaybe<NBackup::TEncryptionIV>& iv
);

template <typename TSettings>
NActors::IActor* CreateExportMetadataUploader(NActors::TActorId schemeShard, ui64 exportId,
    const TSettings& settings, const NKikimrSchemeOp::TExportMetadata& exportMetadata,
    bool enableChecksums
);

}
