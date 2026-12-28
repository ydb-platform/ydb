#pragma once

#include <ydb/core/tx/datashard/hnsw/journal.h>

#include <ydb/core/tx/datashard/hnsw_index/hnsw_index.h>
#include <ydb/core/tx/datashard/hnsw_index/hnsw_memory_tracker.h>

#include <ydb/core/base/events.h>
#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/library/actors/core/actor.h>

#include <util/generic/vector.h>

namespace NKikimr::NDataShard {

struct TEvHnswCache {
    enum EEvents {
        EvRegister = EventSpaceBegin(TKikimrEvents::ES_HNSW_CACHE),
        EvUnregister,
        EvRegistered,
        EvPublish,
        EvAcquire,
        EvAcquired,
        EvForget,
        EvEvictIdleGraph,
        EvCheckReclaimable,
        EvReclaimableChecked,
        EvBorrowLeaderGraph,
        EvBorrowedLeaderGraph,
        EvEnd,
    };
    static_assert(EvEnd < EventSpaceEnd(TKikimrEvents::ES_HNSW_CACHE));

    struct TEvRegister : NActors::TEventLocal<TEvRegister, EvRegister> {};
    struct TEvUnregister : NActors::TEventLocal<TEvUnregister, EvUnregister> {};
    struct TEvRegistered : NActors::TEventLocal<TEvRegistered, EvRegistered> {
        // A disabled cache returns no tracker. The client can retry on re-enable.
        std::shared_ptr<THnswCacheMemoryTracker> Tracker;
    };
    // Keys identify an immutable generation in a tablet incarnation. Reusing a
    // key for different storage is rejected, even if settings are compatible.
    struct TEvPublish : NActors::TEventLocal<TEvPublish, EvPublish> {
        TString Key;
        std::shared_ptr<const THnswIndex> Graph;
        std::shared_ptr<const THnswJournalSnapshot> Journal;
        Ydb::Table::VectorIndexSettings Settings;
        ui64 MemoryOwner = 0;
        ui32 LocalTid = 0;
        TPathId IndexId;
    };
    struct TEvAcquire : NActors::TEventLocal<TEvAcquire, EvAcquire> {
        TString Key;
        ui64 RequestId = 0;
        bool Journal = false;
        Ydb::Table::VectorIndexSettings Settings;
    };
    struct TEvAcquired : NActors::TEventLocal<TEvAcquired, EvAcquired> {
        TString Key;
        ui64 RequestId = 0;
        std::shared_ptr<const THnswIndex> Graph;
        std::shared_ptr<const THnswJournalSnapshot> Journal;
        TString Error;
    };
    struct TEvForget : NActors::TEventLocal<TEvForget, EvForget> {
        explicit TEvForget(TString key) : Key(std::move(key)) {}
        TString Key;
    };
    struct TEvEvictIdleGraph : NActors::TEventLocal<TEvEvictIdleGraph, EvEvictIdleGraph> {
        TEvEvictIdleGraph(const TString& key, ui32 localTid, TPathId indexId)
            : Key(key), LocalTid(localTid), IndexId(indexId) {}

        TString Key;
        ui32 LocalTid;
        TPathId IndexId;
    };

    struct TEvCheckReclaimable : NActors::TEventLocal<TEvCheckReclaimable, EvCheckReclaimable> {
        struct TGraph {
            TString Key;
            ui32 LocalTid;
            TPathId IndexId;
        };

        ui64 Sample = 0;
        TVector<TGraph> Graphs;
    };

    struct TEvReclaimableChecked : NActors::TEventLocal<TEvReclaimableChecked, EvReclaimableChecked> {
        struct TGraph {
            TString Key;
            bool Reclaimable;
        };

        ui64 Sample = 0;
        TVector<TGraph> Graphs;
    };

    struct TEvBorrowLeaderGraph : NActors::TEventLocal<TEvBorrowLeaderGraph, EvBorrowLeaderGraph> {
        ui64 TabletId = 0;
        ui32 LocalTid = 0;
        TPathId IndexId;
        ui64 SchemaVersion = 0;
        ui64 RequestId = 0;
        ui64 MemoryOwner = 0;
        ui32 Generation = 0;
        ui32 AppliedStep = 0;
        Ydb::Table::VectorIndexSettings Settings;
    };

    struct TEvBorrowedLeaderGraph : NActors::TEventLocal<TEvBorrowedLeaderGraph, EvBorrowedLeaderGraph> {
        NActors::TActorId Follower;
        ui32 LocalTid = 0;
        TPathId IndexId;
        ui64 RequestId = 0;
        ui32 Generation = 0;
        ui32 CheckpointStep = 0;
        bool BelowMinRows = false;
        TString GraphKey;
        // The cache keeps the published view alive. Only active readers pin
        // graph storage, so idle followers do not prevent eviction.
        std::weak_ptr<const THnswIndex> Graph;
        std::shared_ptr<THnswIndexChanges> Changes;
        std::shared_ptr<void> JournalReservation;
    };
};

NActors::TActorId MakeHnswCacheId(ui32 nodeId = 0);
NActors::IActor* CreateHnswCache();

} // namespace NKikimr::NDataShard
