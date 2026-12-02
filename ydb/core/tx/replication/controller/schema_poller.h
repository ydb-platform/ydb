#pragma once

#include <ydb/core/base/defs.h>

#include <util/datetime/base.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>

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
    ui32 MaxInflight = 32;
};

IActor* CreateSchemaPoller(const TActorId& parent, ui64 rid, ui64 roundId, const TActorId& proxy,
    TSchemaRoundRequest request);

}
