#pragma once

#include <ydb/core/base/defs.h>
#include <ydb/core/scheme/scheme_pathid.h>

#include <util/generic/string.h>
#include <util/generic/vector.h>

#include <optional>

namespace Ydb::Import {
    class ImportFromS3Settings;
}

namespace NKikimr::NReplication::NController {

// Resolved from the external data source and its secrets; held in memory only, never persisted.
struct TBootstrapStorage {
    TString Endpoint;
    TString Bucket;
    bool UseHttps = true;
    bool UseVirtualAddressing = false;
    TString Region; // the external data source's AWS_REGION; empty keeps the client default
    TString AccessKeyId;
    TString SecretAccessKey;

    // Prefix a given attempt writes under: <configured prefix>/<bootstrapId>/attempt-<n>.
    static TString AttemptPrefix(const TString& prefix, const TString& bootstrapId, ui32 attempt);

    void FillImport(Ydb::Import::ImportFromS3Settings& settings) const;
};

// What SchemeShard pinned at CREATE; empty for replications created before pinning.
struct TBootstrapStoragePin {
    TPathId PathId;
    TString Endpoint;
    TString Bucket;
    std::optional<bool> UseHttps;
    std::optional<bool> UseVirtualAddressing;
};

// Replies with TEvResolveBootstrapStorageResult; secret values are resolved separately.
IActor* CreateBootstrapStorageResolver(const TActorId& parent, ui64 rid, const TString& path,
    const TString& database, const TBootstrapStoragePin& pin = {});

}
