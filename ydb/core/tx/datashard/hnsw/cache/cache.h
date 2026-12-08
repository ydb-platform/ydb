#pragma once

#include <ydb/core/tx/datashard/hnsw/journal.h>

#include <ydb/core/tx/datashard/hnsw_index/hnsw_index.h>
#include <ydb/core/tx/datashard/hnsw_index/hnsw_memory_tracker.h>

#include <ydb/core/base/events.h>
#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/protos/hnsw.pb.h>
#include <ydb/library/actors/core/event_pb.h>
#include <ydb/library/actors/core/actor.h>

namespace NKikimr::NDataShard {

constexpr TStringBuf HnswGraphAuxPrefix = "HnswGraphGeneration/v1:";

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
        EvChunkRequest,
        EvChunkResponse,
        EvSnapshotRequest,
        EvSnapshotResponse,
        EvFileReady,
        EvLoaded,
        EvGraphAnnouncement,
        EvCancelAcquire,
        EvRetryChunk,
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
        bool LeaseForTransfer = false;
    };
    struct TEvAcquire : NActors::TEventLocal<TEvAcquire, EvAcquire> {
        TString Key;
        ui64 RequestId = 0;
        ui32 SourceNodeId = 0;
        ui64 MemoryBytes = 0;
        bool Journal = false;
        // A nonzero local table tracks the follower's long-lived graph borrow.
        ui32 FollowerLocalTid = 0;
        TPathId FollowerIndexId;
        Ydb::Table::VectorIndexSettings Settings;
    };
    struct TEvAcquired : NActors::TEventLocal<TEvAcquired, EvAcquired> {
        TString Key;
        ui64 RequestId = 0;
        std::shared_ptr<const THnswIndex> Graph;
        std::shared_ptr<const THnswJournalSnapshot> Journal;
        TString Error;
    };
    struct TEvCancelAcquire : NActors::TEventLocal<TEvCancelAcquire, EvCancelAcquire> {
        TEvCancelAcquire(TString key, ui64 requestId)
            : Key(std::move(key)), RequestId(requestId)
        {}
        TString Key;
        ui64 RequestId;
    };
    struct TEvForget : NActors::TEventLocal<TEvForget, EvForget> {
        explicit TEvForget(TString key, bool finishTransfers = false)
            : Key(std::move(key)), FinishTransfers(finishTransfers) {}
        TString Key;
        bool FinishTransfers;
    };
    struct TEvEvictIdleGraph : NActors::TEventLocal<TEvEvictIdleGraph, EvEvictIdleGraph> {
        TEvEvictIdleGraph(const TString& key, ui32 localTid, TPathId indexId, ui64 requestId = 0)
            : Key(key), LocalTid(localTid), IndexId(indexId), RequestId(requestId) {}

        TString Key;
        ui32 LocalTid;
        TPathId IndexId;
        ui64 RequestId;
    };
    struct TEvChunkRequest : NActors::TEventPB<TEvChunkRequest, NKikimrHnsw::TChunkRequest, EvChunkRequest> {};
    struct TEvChunkResponse : NActors::TEventPB<TEvChunkResponse, NKikimrHnsw::TChunkResponse, EvChunkResponse> {
        std::shared_ptr<void> BufferReservation;
    };
    struct TEvSnapshotRequest : NActors::TEventPB<TEvSnapshotRequest, NKikimrHnsw::TSnapshotRequest, EvSnapshotRequest> {};
    struct TEvSnapshotResponse : NActors::TEventPB<TEvSnapshotResponse, NKikimrHnsw::TSnapshotResponse, EvSnapshotResponse> {};
    struct TEvGraphAnnouncement : NActors::TEventPB<TEvGraphAnnouncement, NKikimrHnsw::TGraphAnnouncement, EvGraphAnnouncement> {};

};

NActors::TActorId MakeHnswCacheId(ui32 nodeId = 0);
NActors::IActor* CreateHnswCache();

} // namespace NKikimr::NDataShard
