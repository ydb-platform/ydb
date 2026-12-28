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

// Runs the current AUTO_IMPORT phase and reports one TEvBootstrapProgress to the parent.
IActor* CreateBootstrapper(const TActorId& parent, const TActorId& ydbProxy, ui64 rid,
    const TPathId& pathId, ui64 schemeShardId, const TString& database,
    const TReplication::TBootstrap& bootstrap, const TString& storagePath, const TPathId& storagePathId,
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
    TPathId ReplicationPathId; // a destination marked by another replication is not resolved; its owner must own an adopted import
    TString ImportUid; // without an import id: find the import a lost create left by its uid
    TString AttemptPrefix; // the snapshot that import must restore into Destinations
    std::optional<TString> ImportOwner; // the owner that create ran as; unknown: the replication's owner now
    TString ExportAttemptPrefix; // without an export id: adopt the source's export of this attempt
    TVector<std::pair<ui64, TString>> Sources; // the export's items, by target id
    TString StorageEndpoint; // an adopted export or import must use this bucket
    TString StorageBucket;
    TString StoragePath; // without StorageEndpoint: resolved from this external data source for a lookup
    TPathId StoragePathId;
};

// Label of every create of an attempt; SchemeShard returns the existing operation for a known uid.
TString BootstrapUid(const TString& bootstrapId, ui32 attempt);

// Releases a bootstrap's import and export and replies with TEvBootstrapReleased.
IActor* CreateBootstrapReleaser(const TActorId& parent, const TActorId& ydbProxy, ui64 rid,
    ui64 schemeShardId, const TString& database, ui64 exportId, ui64 importId,
    const TBootstrapReleaseSettings& settings);

}
