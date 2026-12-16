#pragma once

#include "bootstrap_storage.h"
#include "replication.h"

#include <ydb/core/base/defs.h>

#include <util/generic/vector.h>

namespace NKikimr::NReplication::NController {

struct TBootstrapItem {
    ui64 TargetId;
    TString SrcPath;
    TString DstPath;
    TPathId DstPathId = {}; // a retry demotes only this table
};

struct TExportListing {
    TVector<TString> MissingTargets; // ids of replicated tables the listing does not hold
    size_t Objects = 0;              // distinct objects found at the prefix
};

// Containment, never equality: an export carrying more than is replicated is expected.
TExportListing MatchExportListing(TStringBuf prefix, const TVector<TString>& listedPrefixes,
    const TVector<ui64>& targetIds);

// Runs the current AUTO_IMPORT phase and reports one TEvBootstrapProgress to the parent.
IActor* CreateBootstrapper(const TActorId& parent, const TActorId& ydbProxy, ui64 rid,
    const TPathId& pathId, ui64 schemeShardId, const TString& database,
    const TReplication::TBootstrap& bootstrap, const TString& storagePath, const TBootstrapStoragePin& storagePin,
    const TString& configuredPrefix, TVector<TBootstrapItem>&& items, bool includeIndexData);

// With the storage and its credentials already resolved; used by tests.
IActor* CreateBootstrapper(const TActorId& parent, const TActorId& ydbProxy, ui64 rid,
    const TPathId& pathId, ui64 schemeShardId, const TString& database,
    const TReplication::TBootstrap& bootstrap, const TBootstrapStorage& storage,
    const TString& configuredPrefix, TVector<TBootstrapItem>&& items, bool includeIndexData = false);

struct TBootstrapReleaseSettings {
    bool Cancel = false;   // cancel before forgetting
    bool Abandon = false;  // FORCE: issue the requests, do not wait for them
    ui32 MaxAttempts = 0;  // 0 retries forever
    TVector<std::pair<ui64, TString>> Destinations; // re-resolved once the import is gone: it may have replaced them
    TPathId ReplicationPathId; // a destination marked by another replication is not resolved
};

// Releases a bootstrap's import and export and replies with TEvBootstrapReleased.
IActor* CreateBootstrapReleaser(const TActorId& parent, const TActorId& ydbProxy, ui64 rid,
    ui64 schemeShardId, const TString& database, ui64 exportId, ui64 importId,
    const TBootstrapReleaseSettings& settings);

}
