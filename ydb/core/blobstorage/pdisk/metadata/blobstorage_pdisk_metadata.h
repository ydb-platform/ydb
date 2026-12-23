#pragma once

#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk_defs.h>
#include <ydb/core/protos/blobstorage_distributed_config.pb.h>

#include <optional>

namespace NKikimr {
namespace NPDisk {

// reads metadata from PDisk (if available); returns std::nullopt when the PDisk has no metadata
std::optional<NKikimrBlobStorage::TPDiskMetadataRecord> ReadPDiskMetadata(const TString& path, const TMainKey& mainKey);

void WritePDiskMetadata(const TString& path, const NKikimrBlobStorage::TPDiskMetadataRecord& record, const TMainKey& mainKey,
    bool committedConfigModified = false);

enum class ERecoveryMode { Propose, Commit };

TString RecoverPDiskMetadata(const TString& path, const NKikimrBlobStorage::TPDiskMetadataRecord& source,
    const TMainKey& mainKey, const TString& yaml, ERecoveryMode mode, bool dryRun, TStringBuf confirmations);

void CleanPDiskMetadata(const TString& path, const TMainKey& mainKey);

} // NPDisk
} // NKikimr
