#pragma once

#include "replication.h"

#include <ydb/core/base/defs.h>

#include <util/datetime/base.h>
#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/generic/map.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>

#include <optional>

namespace NKikimr::NReplication::NController {

// Observer seam (MVP sec. 6): which source paths to read again; empty means the whole scope.
class ISchemaObserver {
public:
    virtual ~ISchemaObserver() = default;
    virtual TVector<TString> PathsToCheck() const = 0;
};

// The poller knows only that something may have changed.
class TPollingObserver: public ISchemaObserver {
public:
    TVector<TString> PathsToCheck() const override {
        return {};
    }
};

struct TSchemaRoundRequest {
    struct TKnown {
        TString SrcPath;
        TString Identity;
        TReplication::ETargetKind Kind = TReplication::ETargetKind::Table;
    };

    TVector<std::pair<TString, TString>> Roots; // src, dst
    TVector<TKnown> Known;
    struct TIndexCheck {
        ui64 TargetId;
        TString Name;
        TString ImplTable;
    };
    THashMap<TString, TVector<TIndexCheck>> RecheckIndexes; // ROW indexes by base path, awaiting proof of DROP
    TVector<TString> Paths; // from ISchemaObserver::PathsToCheck(); empty = whole scope
    TString SourceDatabase;
    TString SourceDatabaseIdentity; // stored on the first round that saw it (".sys:" prefix: of <db>/.sys); empty: not checked
    TMap<TString, TString> SourceRootIdentities; // by source root, those with a plan step
    TDuration RequestTimeout = TDuration::Seconds(30);
    // The version stored after the last walk, and whether the walk must run whatever the version says.
    std::optional<ui64> KnownVersion;
    bool WalkDue = true;
    bool VersionWalkAllowed = true; // false: a changed version alone does not walk yet
    bool VerifyOnly = false; // only the stored identities are checked: nothing is listed or applied
    ui32 MaxInflight = 32;
    ui32 MaxScanChecks = 64; // a round checks at most this many scans; the rest wait for later rounds
    // Topics are listed only when set (TReplicationConfig.SchemaSync.FollowTopics).
    bool FollowTopics = false;
    bool JoinNewTopics = true; // EnableTopicReplication off: keep following known topics, join no new ones
    bool RowConsistency = true;
    TString ConsumerName;
    TString TopicMirrorError; // why topics cannot be mirrored over the source connection; empty if they can
    // Targets made before the catalog: destinations described for adoption, streams Ready before the round.
    TString Database;
    TVector<TString> LegacyDstPaths;
    THashSet<ui64> LegacyReadyStreams;
    THashSet<TString> LegacyTopics; // canonical src paths: described even when not replicable or not joinable, for adoption to classify
    THashSet<TString> LegacyTables; // canonical src paths

    struct TScanCheck {
        ui64 TargetId = 0;
        TString SrcPath;
        TString StreamName;
        ui64 IndexFeedCreationStep = 0; // also check for replacement when the old ROW feed is missing
    };
    TVector<TScanCheck> ScanChecks; // unconfirmed initial scans and pending ROW index drops
    ui64 ScanCheckAfter = 0; // checks start after this target id and wrap around
};

IActor* CreateSchemaPoller(const TActorId& parent, ui64 rid, ui64 roundId, const TActorId& proxy,
    TSchemaRoundRequest request);

}
