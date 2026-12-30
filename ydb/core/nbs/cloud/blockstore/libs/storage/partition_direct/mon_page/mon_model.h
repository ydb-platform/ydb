#pragma once

#include <ydb/core/nbs/cloud/blockstore/libs/common/block_range/pbuffer_key.h>
#include <ydb/core/nbs/cloud/blockstore/libs/common/memory/arena_allocator.h>
#include <ydb/core/nbs/cloud/blockstore/libs/diagnostics/vchunk_stats.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/dirty_map/mon_model.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/ddisk_balance.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/host.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/host_stat.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/host_state.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/mon_model.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/vchunk_config.h>

#include <ydb/core/mind/bscontroller/types.h>

#include <util/datetime/base.h>
#include <util/generic/hash.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>
#include <util/system/types.h>

#include <optional>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

////////////////////////////////////////////////////////////////////////////////

enum class EMonPage
{
    Overview,         // Tablet summary.
    Dbg,              // Runtime state of direct block groups.
    Chaos,            // Transport failure controls.
    LocalDb,          // Persisted tablet state.
    VChunk,           // State of one vchunk.
    VChunkCounters,   // Vchunk operation counters.
    Latency,          // Per-node and per-slot latency.
    Memory,           // Memory usage by direct block group.
};

// How much per-vchunk detail GatherVChunkStats should collect.
enum class EVChunkStatsDetail
{
    // Periodic Solomon publish: only the sum, no allocation per vchunk.
    TotalOnly,
    // Mon page: one row per vchunk.
    PerVChunk,
};

// Controls how much a DBG monitoring snapshot includes.
enum class EDbgMonSnapshotDetail
{
    // Common DBG state only, used by pages that gather every DBG.
    Summary,
    // Adds every VChunk config and the remove-host verdicts, used by one
    // DBG's detail page.
    Full,
};

enum class ELatencyPercentile
{
    P50,
    P90,
    P99,
    Max,
};

// Per-vchunk row cap on the counters tab (0 = dump everything).
constexpr size_t DefaultVChunkStatsLimit = 200;

struct TTabletInfo
{
    ui64 TabletId = 0;
    ui32 Generation = 0;
    ui32 BlockSize = 0;
    ui64 BlockCount = 0;
    ui64 VChunkSize = 0;
    ui32 VolumeDirectBlockGroupCount = 0;
    size_t TouchedVChunkCount = 0;
    size_t TouchedEnabledDDiskCount = 0;
    size_t TouchedDisabledDDiskCount = 0;
    TString DiskId;
    TString State;   // "INIT" / "WORK"
    TString FolderId;
    TString CloudId;
    TString ProjectId;
    // Enum name of VolumeConfig.StorageMediaKind. Empty before load.
    TString StorageMediaKind;
    ui32 TabletVersion = 0;
    TString StoragePoolName;
    // VolumeConfig.CreationTs as microseconds. Zero: unknown.
    TInstant CreationTime;
    // Frontend MountVolume ClientId. Empty: none.
    TString MountedClientId;
    // Tablet StartTime(). Zero: unknown.
    TInstant StartTime;
};

struct TArenaMemoryUsage
{
    TArenaAllocatorStats Slots;
};

struct TFastPathServiceInfo
{
    ui64 LsnCounter = 0;
    // Number of writes currently in flight across the whole disk.
    size_t InflightWriteCount = 0;
    TArenaMemoryUsage ArenaMemoryUsage;
};

struct TConnectionSnapshot
{
    THostIndex HostIndex = InvalidHostIndex;
    NKikimr::NBsController::TDDiskId DDiskId;
    NKikimr::NBsController::TDDiskId PBufferId;
    TString DDiskSession;
    bool DDiskConnected = false;
    bool PBufferConnected = false;
};

// One VChunk's state collected for a DBG detail page.
struct TDbgVChunkSnapshot
{
    TVChunkConfig Config;
    bool Touched = false;
    ui64 FreshBytes = 0;
    ui64 RottenBytes = 0;
    ui64 PBufferBytes = 0;
};

struct TDbgSnapshot
{
    size_t Index = 0;
    TVector<TDbgVChunkSnapshot> VChunks;
    TVector<THostSnapshot> Hosts;
    TVector<TConnectionSnapshot> Connections;
    TDDiskImbalance ConfiguredDDiskImbalance;
    TDDiskImbalance TouchedDDiskImbalance;
    // Current Fresh DDisks for vchunks that have any.
    THashMap<ui32, THostMask> FreshDDisks;
    TArenaPoolStats MemoryStats;
    TArenaAllocatorStats DetailedMemoryStats;
    TDirtyMapStats DirtyMapStats;
    TCountAndSize PBuffersUsage;
    // OracleConfig.TimePredictionHistorySize for this DBG (0 => disabled).
    size_t LatencyHistoryCapacity = 0;
};

struct TVChunkSnapshot
{
    TVChunkConfig VChunkConfig;
    std::optional<TPBufferKey> SafeBarrier;
    TString DirtyMapDump;
};

// One vchunk's stats as collected on its DBG executor.
struct TVChunkStatsSnapshot
{
    ui32 VChunkIndex = 0;
    size_t DbgIndex = 0;
    TVChunkStats Stats;
};

// One DBG's aggregated vchunk stats.
struct TVChunkDbgStats
{
    size_t DbgIndex = 0;
    TVChunkStats Stats;
};

// Result of a disk-wide or per-DBG vchunk stats gather.
struct TVChunkStatsGatherResult
{
    size_t DbgIndex = 0;
    TVChunkStats Total;
    TVector<TVChunkDbgStats> PerDbg;
    TVector<TVChunkStatsSnapshot> PerVChunk;
};

// Persisted tablet state (local DB). Protos are pre-dumped to text; an absent
// value means the row was never persisted.
struct TLocalDbContents
{
    std::optional<TString> VolumeConfig;
    std::optional<TString> DirectBlockGroupsConnections;
    std::optional<TString> AddHostInProgress;
};

struct TMonPageData
{
    EMonPage Page = EMonPage::Overview;
    EDDiskBalanceStrategy SelectedDDiskBalanceStrategy =
        EDDiskBalanceStrategy::Touched;
    TTabletInfo TabletInfo;
    // When set, the page shows only the header/menu plus this message.
    std::optional<TString> RuntimeError;
    std::optional<TFastPathServiceInfo> FastPathServiceInfo;

    // DBG tab: all DBGs (list) or the selected one (detail).
    TVector<TDbgSnapshot> Dbgs;
    // DBG detail index (absent => list view).
    std::optional<ui32> SelectedDbg;

    // Local DB tab.
    std::optional<TLocalDbContents> LocalDb;
    // VChunk tab: the requested index (absent => only the input form) and the
    // snapshot (absent => no such vchunk).
    std::optional<ui32> SelectedVChunk;
    std::optional<TVChunkSnapshot> VChunk;

    // VChunk counters tab: disk / per-DBG totals, and optional per-vchunk
    // rows for SelectedDbg when ShowVChunks is set. VChunkStatsLimit
    // is the per-vchunk row cap (0 = dump everything).
    std::optional<TVChunkStatsGatherResult> VChunkStats;
    size_t VChunkStatsLimit = DefaultVChunkStatsLimit;
    bool ShowVChunks = false;

    // Latency tab: which percentile colors the heatmap / slot grid, and
    // which operation filters the slot grid (absent => worst across ops).
    ELatencyPercentile SelectedPercentile = ELatencyPercentile::P99;
    std::optional<EOperation> SelectedLatencyOperation;

    // Chaos controller state.
    TChaosConfig Chaos;
};

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
