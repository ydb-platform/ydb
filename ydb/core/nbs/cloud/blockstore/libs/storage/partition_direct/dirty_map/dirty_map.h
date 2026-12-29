#pragma once

#include "inflight_info.h"
#include "range_locker.h"

#include <ydb/core/nbs/cloud/blockstore/libs/common/block_range_map.h>
#include <ydb/core/nbs/cloud/blockstore/libs/common/pbuffer_key.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/host_mask.h>

#include <library/cpp/threading/future/core/future.h>

#include <util/datetime/base.h>
#include <util/generic/hash_set.h>
#include <util/generic/set.h>
#include <util/generic/vector.h>

#include <span>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

class TVChunkConfig;

////////////////////////////////////////////////////////////////////////////////

struct TReadRangeHint
{
    TReadRangeHint(
        THostMask hostMask,
        TPBufferKey pBufferKey,
        TBlockRange64 requestRelativeRange,
        TBlockRange64 vchunkRange,
        TRangeLock&& lock);

    TReadRangeHint(TReadRangeHint&& other) noexcept;
    TReadRangeHint& operator=(TReadRangeHint&& other) noexcept;

    THostMask HostMask;
    // 0 -> read from DDisk (HostMask is the DDisk hosts to choose from).
    // >0 -> read from a PBuffer that holds the inflight write at this key
    // (HostMask is the PBuffer hosts that confirmed the write).
    TPBufferKey PBufferKey;

    // Range relative to the request.
    TBlockRange64 RequestRelativeRange;

    // Range relative to the VChunk.
    TBlockRange64 VChunkRange;

    // Should call Lock.Arm() before reading.
    TRangeLock Lock;

    [[nodiscard]] TString DebugPrint() const;
};

struct TReadHint
{
    // If the RangeHints is empty, then you need to wait for the WaitReady
    // feature to be IsReady and repeat the request.
    TVector<TReadRangeHint> RangeHints;
    NThreading::TFuture<void> WaitReady;

    [[nodiscard]] TString DebugPrint() const;
};

////////////////////////////////////////////////////////////////////////////////

struct TPBufferSegment
{
    TPBufferKey PBufferKey;
    TBlockRange64 Range;

    static TVector<TPBufferKey> MakePBufferKeys(
        std::span<const TPBufferSegment> segments);

    [[nodiscard]] TString DebugPrint(bool brief) const;
};

struct TFlushHint
{
    TVector<TPBufferSegment> Segments;

    [[nodiscard]] TString DebugPrint(bool brief) const;
};

class TFlushHints
{
public:
    using THints = TMap<THostRoute, TFlushHint>;

    void AddHint(
        THostIndex source,
        THostIndex destination,
        TPBufferKey pBufferKey,
        TBlockRange64 range);

    [[nodiscard]] bool Empty() const;

    [[nodiscard]] const THints& GetAllHints() const;
    [[nodiscard]] THints TakeAllHints();

    [[nodiscard]] TString DebugPrint() const;

private:
    THints Hints;
};

////////////////////////////////////////////////////////////////////////////////
struct TEraseSegment
{
    TPBufferKey PBufferKey;

    [[nodiscard]] TString DebugPrint(bool brief) const;
};

using TEraseSegments = TVector<TEraseSegment>;

struct TEraseHint
{
    TEraseSegments Segments;

    [[nodiscard]] TString DebugPrint(bool brief) const;
};

class TEraseHints
{
public:
    using THints = TMap<THostIndex, TEraseHint>;

    void AddHint(THostIndex host, TPBufferKey pBufferKey);

    [[nodiscard]] bool Empty() const;

    [[nodiscard]] const THints& GetAllHints() const;
    [[nodiscard]] THints TakeAllHints();

    [[nodiscard]] TString DebugPrint() const;

private:
    THints Hints;
};

////////////////////////////////////////////////////////////////////////////////

class TDDiskState
{
public:
    enum class EState
    {
        Disabled,   // There are no DDisks with data on the host and DDisk
                    // cannot be used.

        Operational,   // The DDisk is fully functional and can be read from
                       // anywhere.
        Fresh,   // The ddisk is only partially filled, and you can only read
                 // from the blocks below the OperationalBlockCount.
    };

    // Enables the use of DDisk. If the operational blocks count less then total
    // block count, then the DDisk is only partially filled (fresh).
    void Init(ui64 totalBlockCount, ui64 operationalBlockCount);

    // Completely disables DDisk usage.
    void SwitchOffline();

    [[nodiscard]] EState GetState() const;
    [[nodiscard]] bool CanReadFromDDisk(TBlockRange64 range) const;
    [[nodiscard]] bool NeedFlushToDDisk(TBlockRange64 range) const;

    void SetReadWatermark(ui64 blockCount);
    void SetFlushWatermark(ui64 blockCount);
    [[nodiscard]] ui64 GetOperationalBlockCount() const;

    [[nodiscard]] TString DebugPrint() const;

private:
    void UpdateState();

    EState State = EState::Disabled;

    ui64 TotalBlockCount = 0;

    // If the block address below OperationalBlockCount, then it can be read
    // from DDisk.
    ui64 OperationalBlockCount = 0;

    // If the block address below FlushableBlockCount, then it should be written
    // (flushed) to DDisk.
    ui64 FlushableBlockCount = 0;
};

struct TPBufferCounters
{
    // The current count of records stored in PBuffer
    size_t CurrentRecordsCount = 0;
    // The current count of bytes stored in PBuffer
    size_t CurrentBytesCount = 0;
    // Total count of records written to PBuffer and possibly already deleted
    size_t TotalRecordsCount = 0;
    // Total count of bytes written to PBuffer and possibly already deleted
    size_t TotalBytesCount = 0;

    // The current number of records prohibited for deletion from PBuffer
    size_t CurrentLockedRecordsCount = 0;
    // The current number of bytes prohibited for deletion from PBuffer
    size_t CurrentLockedBytesCount = 0;

    // The total number of records ever prohibited for deletion from PBuffer
    size_t TotalLockedRecordsCount = 0;
    // The total number of bytes ever prohibited for deletion from PBuffer
    size_t TotalLockedBytesCount = 0;

    [[nodiscard]] TString DebugPrint() const;
};

class TBlocksDirtyMap
    : public ILockableRanges
    , public IReadyQueue
    , public TDisableCopyMove
{
public:
    enum class EEraseType
    {
        Standard,
        Belated
    };
    TBlocksDirtyMap(
        const TVChunkConfig& vChunkConfig,
        ui32 blockSize,
        ui64 blockCount);
    ~TBlocksDirtyMap() override;

    // Note. Fresh watermarks are not applying for exists DDisks.
    void UpdateConfig(const TVChunkConfig& vChunkConfig);

    void ResizeHosts(size_t newHostCount);

    void RestorePBuffer(
        TPBufferKey pBufferKey,
        TBlockRange64 range,
        THostIndex host);

    // MakeReadHint can work with multiple locations and returns multiple
    // RangeHints
    [[nodiscard]] TReadHint MakeReadHint(TBlockRange64 range);
    [[nodiscard]] TFlushHints MakeFlushHint(size_t batchSize);
    [[nodiscard]] TEraseHints MakeEraseHint(size_t batchSize);
    [[nodiscard]] TEraseHints MakeEraseBelatedHint();

    // Registers a write as pending (pBufferKey generated, data not in any
    // PBuffer yet) so that the cleanup bound covers it from the moment of
    // generation.
    void RegisterInflightWrite(TPBufferKey pBufferKey, TBlockRange64 range);

    void WriteFinished(
        TPBufferKey pBufferKey,
        TBlockRange64 range,
        THostMask requested,
        THostMask confirmed);
    void FlushFinished(
        THostRoute route,
        const TVector<TPBufferKey>& flushOk,
        const TVector<TPBufferKey>& flushFailed);
    void EraseFinished(
        THostIndex host,
        const TVector<TPBufferKey>& eraseOk,
        const TVector<TPBufferKey>& eraseFailed);

    void UpdateBelatedEraseQueue(
        THostMask completedWrites,
        TPBufferKey pBufferKey);

    // Sets a mark on the ddisk to which offset it contains data and can be read
    // from it.
    void MarkFresh(THostIndex host, ui64 bytesOffset);
    // Returns the offset to which ddisk contains the data. nullopt means that
    // the disk is completely full of data. And you can read it from anywhere.
    [[nodiscard]] std::optional<ui64> GetFreshWatermark(THostIndex host) const;
    // Sets the mark up to which the disk can be read.
    void SetReadWatermark(THostIndex host, ui64 bytesOffset);
    // Sets the mark to which writes should be flushed to the ddisk.
    void SetFlushWatermark(THostIndex host, ui64 bytesOffset);

    // Returns the number of in-flight write requests.
    [[nodiscard]] size_t GetInflightCount() const;
    [[nodiscard]] size_t GetFlushPendingCount() const;
    [[nodiscard]] size_t GetErasePendingCount() const;
    [[nodiscard]] size_t GetEraseBelatedCount() const;
    [[nodiscard]] ui64 GetMinFlushPendingLsn() const;
    [[nodiscard]] ui64 GetMinErasePendingLsn() const;
    [[nodiscard]] std::optional<TPBufferKey> GetSafeBarrierForErase() const;
    [[nodiscard]] const TPBufferCounters& GetPBufferCounters(
        THostIndex host) const;

    // ILockableRanges implementation
    void LockPBuffer(TPBufferKey pBufferKey) override;
    void UnlockPBuffer(TPBufferKey pBufferKey) override;
    TLockRangeHandle LockDDiskRange(
        TBlockRange64 range,
        THostMask mask) override;
    void UnLockDDiskRange(TLockRangeHandle handle) override;

    // IReadyQueue implementation
    void Register(TPBufferKey pBufferKey, EQueueType queueType) override;
    void UnRegister(TPBufferKey pBufferKey) override;
    void DataToPBufferAdded(
        THostIndex host,
        EPBufferCounter counter,
        size_t byteCount) override;
    void DataFromPBufferReleased(
        THostIndex host,
        EPBufferCounter counter,
        size_t byteCount) override;

    [[nodiscard]] bool NeedFlush() const;
    [[nodiscard]] bool NeedErase() const;

    // Debug purposes
    [[nodiscard]] TString DebugPrintPBuffers();
    [[nodiscard]] TString DebugPrintPBuffersUsage() const;
    [[nodiscard]] TString DebugPrintLockedDDiskRanges();
    [[nodiscard]] TString DebugPrintDDiskState() const;
    [[nodiscard]] TString DebugPrintReadyToClone() const;
    [[nodiscard]] TString DebugPrintReadyToFlush() const;
    [[nodiscard]] TString DebugPrintReadyToErase() const;

private:
    [[nodiscard]] bool HasOlderOverlap(
        TPBufferKey key,
        TBlockRange64 range,
        IReadyQueue::EQueueType queue);

    using TInflightMap = TBlockRangeMap<TPBufferKey, TInflightInfo>;
    using TInflightDDiskReadsMap =
        TBlockRangeMap<ILockableRanges::TLockRangeHandle, THostMask>;

    [[nodiscard]] THostMask FilterLocations(
        THostMask mask,
        TBlockRange64 range) const;

    // Create single readRangeHint for specified parameters
    [[nodiscard]] TReadRangeHint MakeReadRangeHint(
        THostMask mask,
        TPBufferKey pBufferKey,
        TBlockRange64 range,
        ui64 offsetBlocks);

    const ui32 BlockSize;
    const ui64 BlockCount;

    THostMask DesiredDDisks;
    THostMask DisabledHosts;

    // Inflight write requests.
    TInflightMap Inflight;

    // Ranges that need to be copied to other PBuffers in order to reach a
    // quorum.
    THashSet<TPBufferKey> ReadyToClone;

    // Ranges that are written PBuffers with quorum and ready to be flushed to
    // DDisk. Using TSet for O(1) min LSN access.
    TSet<TPBufferKey> ReadyToFlush;

    // Ranges that are fully transferred to DDisk and can be erased.
    // Using TSet for O(1) min LSN access.
    TSet<TPBufferKey> ReadyToErase;

    struct TInfoEraseBelated
    {
        TPBufferKey PBufferKey;
        THostMask Hosts;

        bool operator<(const TInfoEraseBelated& other) const;
    };

    TSet<TInfoEraseBelated> ReadyToEraseBelated;

    // In-flight reads and the locks they create.
    ILockableRanges::TLockRangeHandle InflightDDiskReadsGenerator = 0;
    TInflightDDiskReadsMap InflightDDiskReads;

    // DDisks freshness state.
    TVector<TDDiskState> DDiskStates;

    // PBuffers space usage counters.
    TVector<TPBufferCounters> PBufferCounters;
};

////////////////////////////////////////////////////////////////////////////////

TVector<TPBufferKey> MakePBufferKeys(std::span<const TPBufferSegment> segments);
TVector<TPBufferKey> MakePBufferKeys(std::span<const TEraseSegment> segments);

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
