#pragma once

#include <ydb/core/base/defs.h>
#include <ydb/core/scheme/scheme_pathid.h>

#include <util/generic/string.h>
#include <util/generic/vector.h>

namespace Ydb::Import {
    class ImportFromS3Settings;
    class ListObjectsInS3ExportSettings;
}

namespace NKikimr::NReplication::NController {

// Resolved from the external data source and its secrets; held in memory only, never persisted.
struct TBootstrapStorage {
    TString Endpoint;
    TString Bucket;
    bool UseHttps = true;
    bool UseVirtualAddressing = false;
    TString AccessKeyId;
    TString SecretAccessKey;

    // Prefix a given attempt writes under: <configured prefix>/<bootstrapId>/attempt-<n>.
    static TString AttemptPrefix(const TString& prefix, const TString& bootstrapId, ui32 attempt);
    // Where the export writes its completion marker for items at <attempt prefix>/<target id>.
    static TString CompletionPrefix(const TString& attemptPrefix, const TVector<ui64>& targetIds);

    void FillImport(Ydb::Import::ImportFromS3Settings& settings) const;
    void FillListObjects(Ydb::Import::ListObjectsInS3ExportSettings& settings) const;
};

// What SchemeShard pinned at CREATE; empty for replications created before pinning.
struct TBootstrapStoragePin {
    TPathId PathId;
    TString Endpoint;
    TString Bucket;
};

// Replies with TEvResolveBootstrapStorageResult; secret values are resolved separately.
IActor* CreateBootstrapStorageResolver(const TActorId& parent, ui64 rid, const TString& path,
    const TString& database, const TBootstrapStoragePin& pin = {});

}
