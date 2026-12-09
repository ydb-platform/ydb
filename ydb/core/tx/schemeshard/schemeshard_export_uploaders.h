#pragma once

#include <ydb/core/scheme/scheme_pathid.h>

#include <ydb/library/actors/core/actor.h>

namespace NKikimrSchemeOp {
    class TExportMetadata;
}

namespace NKikimr::NBackup {
    struct TEncryptionIV;
    class TMetadata;
}

namespace Ydb::Export {
    class ExportToS3Settings;
}

namespace NKikimr::NSchemeShard {

struct TWorkloadVersion {
    TString Database;
    TString Version;
};

// Waits for TEvWakeup before uploading, so the caller can commit its transaction first.
NActors::IActor* CreateExportCompletionUploader(NActors::TActorId schemeShard, ui64 exportId, ui32 itemIdx,
    const Ydb::Export::ExportToS3Settings& settings, const TString& destinationPrefix);

template <typename TSettings>
NActors::IActor* CreateSchemeUploader(NActors::TActorId schemeShard, ui64 exportId, ui32 itemIdx, TPathId sourcePathId,
    const TSettings& settings, const TString& databaseRoot, NBackup::TMetadata metadata,
    bool enablePermissions, bool enableChecksums, const TMaybe<NBackup::TEncryptionIV>& iv, TWorkloadVersion workloadVersion
);

template <typename TSettings>
NActors::IActor* CreateExportMetadataUploader(NActors::TActorId schemeShard, ui64 exportId,
    const TSettings& settings, const NKikimrSchemeOp::TExportMetadata& exportMetadata,
    const TString& database, bool enableChecksums
);

}
