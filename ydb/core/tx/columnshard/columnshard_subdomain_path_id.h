#pragma once

#include <ydb/core/tx/scheme_cache/scheme_cache.h>

#include <ydb/library/actors/core/actorid.h>

namespace NKikimr::NColumnShard::NLoading {
class TSpecialValuesInitializer;
};

namespace NKikimr::NColumnShard {

class TSpaceWatcher: public TActorBootstrapped<TSpaceWatcher> {
    TColumnShard* Self;
    NActors::TActorId FindSubDomainPathIdActor;
    std::optional<NKikimr::TLocalPathId> SubDomainPathId;
    std::optional<NKikimr::TLocalPathId> WatchingSubDomainPathId;
    // SubDomainOutOfSpace is stored as a ui64. Older readers block on any nonzero value.
    static constexpr ui64 LegacyOutOfSpace = 1;
    static constexpr ui64 DiskQuotaExceeded = 2;
    static constexpr ui64 StorageSpaceExhausted = 4;
    ui64 SubDomainSpaceStatus = 0;
    bool SubDomainSmallBlobsQuotaExceeded = false;

public:
    friend class TColumnShard;
    friend class TTxInit;
    friend class TTxPersistSubDomainOutOfSpace;
    friend class TTxPersistSubDomainPathId;
    friend class NKikimr::NColumnShard::NLoading::TSpecialValuesInitializer;
    friend class TTxMonitoring;

public:
    TSpaceWatcher(TColumnShard* self)
        : Self(self)
    {
    }

    bool IsSubDomainOutOfSpace() const {
        return SubDomainSpaceStatus != 0;
    }

    bool IsSubDomainDiskQuotaExceeded() const {
        return SubDomainSpaceStatus & DiskQuotaExceeded;
    }

    bool IsSubDomainStorageSpaceExhausted() const {
        return SubDomainSpaceStatus & StorageSpaceExhausted;
    }

    bool IsSubDomainSmallBlobsQuotaExceeded() const {
        return SubDomainSmallBlobsQuotaExceeded;
    }

    void PersistSubDomainPathId(ui64 localPathId, NTabletFlatExecutor::TTransactionContext& txc);
    void StopWatchingSubDomainPathId();
    void StartWatchingSubDomainPathId();
    void StartFindSubDomainPathId(bool delayFirstRequest = true);

    void Bootstrap(const TActorContext& /*ctx*/) {
        Become(&TThis::StateWork);
    }

    void Handle(TEvTxProxySchemeCache::TEvWatchNotifyUpdated::TPtr& ev, const TActorContext& ctx);
    void Handle(NSchemeShard::TEvSchemeShard::TEvSubDomainPathIdFound::TPtr& ev, const TActorContext&);
    void Handle(NActors::TEvents::TEvPoison::TPtr& ev, const TActorContext&);

    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            HFunc(NSchemeShard::TEvSchemeShard::TEvSubDomainPathIdFound, Handle);
            HFunc(NActors::TEvents::TEvPoison, Handle);
            default:
                YDB_LOG_WARN_COMP(TX_COLUMNSHARD, "TSpaceWatcher.StateWork at unhandled event",
                    {"type", ev->GetTypeName()},
                    {"event", ev->ToString()});
                break;
        }
    }
};

}   // namespace NKikimr::NColumnShard
