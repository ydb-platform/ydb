#pragma once

#include <yql/essentials/core/file_storage/file_storage.h>
#include <yql/essentials/core/file_storage/defs/downloader.h>

#include <vector>

namespace NYql {

// Will use auto-cleaned temporary directory if storagePath is empty
TFileStoragePtr CreateFileStorage(const TFileStorageConfig& params, const std::vector<NFS::IDownloaderPtr>& downloaders = {});

TFileStoragePtr WithAsync(TFileStoragePtr fs);

inline TFileStoragePtr CreateAsyncFileStorage(const TFileStorageConfig& params, const std::vector<NFS::IDownloaderPtr>& downloaders = {}) {
    return WithAsync(CreateFileStorage(params, downloaders));
}

void LoadFsConfigFromFile(TStringBuf path, TFileStorageConfig& params);
void LoadFsConfigFromResource(TStringBuf path, TFileStorageConfig& params);

} // namespace NYql
