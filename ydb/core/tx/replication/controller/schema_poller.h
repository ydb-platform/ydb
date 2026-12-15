#pragma once

#include <ydb/core/base/defs.h>
#include <ydb/core/scheme/scheme_pathid.h>

#include <util/datetime/base.h>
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
    };

    TVector<std::pair<TString, TString>> Roots; // src, dst
    TVector<TKnown> Known;
    TVector<TString> Paths; // from ISchemaObserver::PathsToCheck(); empty = whole scope
    TString SourceDatabase;
    TDuration RequestTimeout = TDuration::Seconds(30);
    // The version stored after the last walk, and whether the walk must run whatever the version says.
    std::optional<ui64> KnownVersion;
    bool WalkDue = true;
    ui32 MaxInflight = 32;
    TPathId CdcOwner;
    ui64 DiscoveryRevision = 0;
    bool HasCdcTargets = false;
    std::optional<bool> RegisteredCdc;
};

IActor* CreateSchemaPoller(const TActorId& parent, ui64 rid, ui64 roundId, const TActorId& proxy,
    TSchemaRoundRequest request);

}
