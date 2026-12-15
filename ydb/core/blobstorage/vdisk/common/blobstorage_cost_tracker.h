#pragma once

#include "defs.h"
#include "vdisk_costmodel.h"
#include "vdisk_events.h"
#include "vdisk_handle_class.h"
#include "vdisk_mongroups.h"
#include "vdisk_performance_params.h"
#include "vdisk_resource_values.h"

#include <ydb/core/blobstorage/base/blobstorage_events.h>
#include <ydb/library/lockfree_bucket/light_bucket.h>

#include <atomic>
#include <concepts>
#include <limits>
#include <optional>
#include <type_traits>

namespace NKikimr {

class TDiskOperationCostEstimator {
    using Coefficients = std::pair<double, double>;
public:
    TDiskOperationCostEstimator(Coefficients readCoefficients,
            Coefficients writeCoefficients,
            Coefficients hugeWriteCoefficients)
        : ReadCoefficients(readCoefficients)
        , WriteCoefficients(writeCoefficients)
        , HugeWriteCoefficients(hugeWriteCoefficients)
    {}

    ui64 Read(ui64 chunkSize) const {
        return ReadCoefficients.first + ReadCoefficients.second * chunkSize;
    }

    ui64 Write(ui64 chunkSize) const {
        return WriteCoefficients.first + WriteCoefficients.second * chunkSize;
    }

    ui64 HugeWrite(ui64 chunkSize) const {
        return HugeWriteCoefficients.first + HugeWriteCoefficients.second * chunkSize;
    }

private:
    // cost = Coefficients.first + Coefficients.second * chunkSize
    Coefficients ReadCoefficients;
    Coefficients WriteCoefficients;
    Coefficients HugeWriteCoefficients;
};

class TBsCostModelBase {
public:
    TBsCostModelBase(NPDisk::EDeviceType deviceType)
        : DeviceType(deviceType)
    {}

    virtual ~TBsCostModelBase() = default;

    friend class TBsCostTracker;

protected:
    NPDisk::EDeviceType DeviceType = NPDisk::DEVICE_TYPE_UNKNOWN;

    // Disk Settings
    ui64 DeviceSeekTimeNs = 5'000'000;
    ui64 HugeBlobSize = 1'000'000; // depends on erasure

    ui64 DeviceReadSpeedBps = 500 * 1'000'000; // 500 MB/sec
    ui64 DeviceReadBlockSize = 4 * 1'000; // 4 kB

    ui64 DeviceWriteSpeedBps = 250 * 1'000'000; // 250 MB/sec
    ui64 DeviceWriteBlockSize = 4 * 1'000; // 4 kB
    ui64 PDiskWriteBlockSize = 4ull * 1'000'000; // 4MB

    static const TDiskOperationCostEstimator HDDEstimator;
    static const TDiskOperationCostEstimator SSDEstimator;
    static const TDiskOperationCostEstimator NVMEEstimator;

private:
    enum class EMemoryOperationType {
        Read = 0,
        Sync = 1,
        FullSync = 2
    };

    static ui64 MemoryOperationCost(EMemoryOperationType t = EMemoryOperationType::Read) {
        static TVector<ui64> costs = { 1000, 5000, 100000 }; // Read, Sync, FullSync
        // NOTES: for Sync we don't know the cost, but we may assume that we read from memory
        return costs.at(size_t(t));
    }

public:
    void Update(const TCostModel& costModel) {
        DeviceSeekTimeNs = costModel.SeekTimeUs * 1000;
        DeviceReadSpeedBps = costModel.ReadSpeedBps;
        DeviceWriteSpeedBps = costModel.WriteSpeedBps;
        DeviceReadBlockSize = costModel.ReadBlockSize;
        DeviceWriteBlockSize = costModel.WriteBlockSize;
        HugeBlobSize = costModel.MinHugeBlobInBytes;
    }

protected:
    ui64 BatchedWriteCost(ui64 chunkSize) const {
        ui64 seekTime = 1. * chunkSize / PDiskWriteBlockSize * DeviceSeekTimeNs;
        ui64 writeTime = chunkSize * 1'000'000'000ull / DeviceWriteSpeedBps;
        return seekTime + writeTime;
    }

    ui64 WriteCost(ui64 chunkSize) const {
        switch (DeviceType) {
            case NPDisk::DEVICE_TYPE_ROT: {
                return HDDEstimator.Write(chunkSize);
            }
            case NPDisk::DEVICE_TYPE_SSD: {
                return SSDEstimator.Write(chunkSize);
            }
            case NPDisk::DEVICE_TYPE_NVME: {
                return NVMEEstimator.Write(chunkSize);
            }
            default: {
                ui64 seekTime = DeviceSeekTimeNs / 100u;  // assume we do one seek per 100 log records
                ui64 writeTime = chunkSize * 1'000'000'000ull / DeviceWriteSpeedBps;
                return seekTime + writeTime;
            }
        }
    }

    ui64 HugeWriteCost(ui64 chunkSize) const {
        switch (DeviceType) {
            case NPDisk::DEVICE_TYPE_ROT: {
                return HDDEstimator.HugeWrite(chunkSize);
            }
            case NPDisk::DEVICE_TYPE_SSD: {
                return SSDEstimator.HugeWrite(chunkSize);
            }
            case NPDisk::DEVICE_TYPE_NVME: {
                return NVMEEstimator.HugeWrite(chunkSize);
            }
            default: {
                ui64 blocksNumber = (chunkSize + DeviceWriteBlockSize - 1) / DeviceWriteBlockSize;
                ui64 seekTime = 1. * blocksNumber * DeviceSeekTimeNs;
                ui64 writeTime = chunkSize * 1'000'000'000ull / DeviceWriteSpeedBps;
                return seekTime + writeTime;
            }
        }
    }

    ui64 ReadCost(ui64 chunkSize) const {
        switch (DeviceType) {
            case NPDisk::DEVICE_TYPE_ROT: {
                return HDDEstimator.Read(chunkSize);
            }
            case NPDisk::DEVICE_TYPE_SSD: {
                return SSDEstimator.Read(chunkSize);
            }
            case NPDisk::DEVICE_TYPE_NVME: {
                return NVMEEstimator.Read(chunkSize);
            }
            default: {
                ui64 blocksNumber = (chunkSize + DeviceReadBlockSize - 1) / DeviceReadBlockSize;
                ui64 seekTime = 1. * blocksNumber * DeviceSeekTimeNs;
                ui64 readTime = chunkSize * 1'000'000'000ull / DeviceReadSpeedBps;
                return seekTime + readTime;
            }
        }
    }

public:
    /////// DS Proxy requests
    /// READS
    virtual ui64 GetCost(const TEvBlobStorage::TEvGet&/* ev*/) const { return 0; }
    virtual ui64 GetCost(const TEvBlobStorage::TEvRange&/* ev*/) const { return 0; }

    /// WRITES
    virtual ui64 GetCost(const TEvBlobStorage::TEvBlock&/* ev*/) const { return 0; }

    virtual ui64 GetCost(const TEvBlobStorage::TEvCollectGarbage&/* ev*/) const { return 0; }

    virtual ui64 GetCost(const TEvBlobStorage::TEvPut&/* ev*/) const { return 0; }

    // PATCHES
    virtual ui64 GetCost(const TEvBlobStorage::TEvPatch&/* ev*/) const { return 0; }

    /////// VDisk requests
    /// READS
    ui64 GetCost(const TEvBlobStorage::TEvVGet& ev) const {
        const auto &record = ev.Record;
        ui64 cost = 0;

        // range query
        if (record.HasRangeQuery()) {
            if (record.GetIndexOnly()) {
                // in-memory only
                cost += MemoryOperationCost();
            } else {
                // we don't know cost of the query, it depends on number of elements and their size
                cost += DeviceSeekTimeNs + 2'000'000ull * 1'000'000'000 / DeviceReadSpeedBps;
            }
        }

        // extreme queries
        for (const auto &x : record.GetExtremeQueries()) {
            ui64 size = 0;
            if (x.HasSize())
                size = x.GetSize();
            else {
                TLogoBlobID id(LogoBlobIDFromLogoBlobID(x.GetId()));
                size = id.BlobSize();
            }

            cost += ReadCost(size);
        }

        return cost;
    }

    ui64 GetCost(const TEvBlobStorage::TEvVGetBlock&/* ev*/) const {
        return MemoryOperationCost();
    }

    ui64 GetCost(const TEvBlobStorage::TEvVGetBarrier&/* ev*/) const {
        return MemoryOperationCost();
    }

    /// WRITES
    ui64 GetCost(const TEvBlobStorage::TEvVBlock& ev) const {
        return WriteCost(ev.GetCachedByteSize());
    }

    ui64 GetCost(const TEvBlobStorage::TEvVCollectGarbage& ev) const {
        return WriteCost(ev.GetCachedByteSize());
    }

    ui64 GetCost(const TEvBlobStorage::TEvVPut& ev) const {
        const auto &record = ev.Record;
        const NKikimrBlobStorage::EPutHandleClass handleClass = record.GetHandleClass();
        const ui64 size = ev.GetBufferBytes();

        NPriPut::EHandleType handleType = NPriPut::HandleType(HugeBlobSize, handleClass, size);
        if (handleType == NPriPut::Log) {
            return WriteCost(size);
        } else {
            return HugeWriteCost(size);
        }
    }

    ui64 GetCost(const TEvBlobStorage::TEvVMultiPut& ev) const {
        const auto &record = ev.Record;
        const NKikimrBlobStorage::EPutHandleClass handleClass = record.GetHandleClass();
        ui64 cost = 0;

        for (ui64 idx = 0; idx < record.ItemsSize(); ++idx) {
            const ui64 size = ev.GetBufferBytes(idx);
            NPriPut::EHandleType handleType = NPriPut::HandleType(HugeBlobSize, handleClass, size);
            if (handleType == NPriPut::Log) {
                cost += WriteCost(size);
            } else {
                cost += HugeWriteCost(size);
            }
        }
        return cost;
    }

    // PATCHES
    ui64 GetCost(const TEvBlobStorage::TEvVPatchStart&/* ev*/) const { return 0; }
    ui64 GetCost(const TEvBlobStorage::TEvVPatchDiff&/* ev*/) const { return 0; }
    ui64 GetCost(const TEvBlobStorage::TEvVPatchXorDiff&/* ev*/) const { return 0; }
    ui64 GetCost(const TEvBlobStorage::TEvVMovedPatch&/* ev*/) const { return 0; }

    /////// PDisk requests
    // READS
    ui64 GetCost(const NPDisk::TEvChunkRead& ev) const;

    // WRITES
    ui64 GetCost(const NPDisk::TEvChunkWrite& ev) const;
};

using TBsCostModelErasureNone = TBsCostModelBase;
class TBsCostModelMirror3dc;
class TBsCostModel4Plus2Block;
class TBsCostModelMirror3of4;

template<class TEvent>
concept CReadDiskOperation =
    std::same_as<std::decay_t<TEvent>, TEvBlobStorage::TEvVGet>
    || std::same_as<std::decay_t<TEvent>, TEvBlobStorage::TEvVGetBlock>
    || std::same_as<std::decay_t<TEvent>, TEvBlobStorage::TEvVGetBarrier>
    || std::same_as<std::decay_t<TEvent>, NPDisk::TEvChunkRead>;

template<class TEvent>
concept CWriteDiskOperation =
    std::same_as<std::decay_t<TEvent>, TEvBlobStorage::TEvVBlock>
    || std::same_as<std::decay_t<TEvent>, TEvBlobStorage::TEvVCollectGarbage>
    || std::same_as<std::decay_t<TEvent>, TEvBlobStorage::TEvVPut>
    || std::same_as<std::decay_t<TEvent>, TEvBlobStorage::TEvVMultiPut>
    || std::same_as<std::decay_t<TEvent>, TEvBlobStorage::TEvVPatchStart>
    || std::same_as<std::decay_t<TEvent>, TEvBlobStorage::TEvVPatchDiff>
    || std::same_as<std::decay_t<TEvent>, TEvBlobStorage::TEvVPatchXorDiff>
    || std::same_as<std::decay_t<TEvent>, TEvBlobStorage::TEvVMovedPatch>
    || std::same_as<std::decay_t<TEvent>, NPDisk::TEvChunkWrite>;

template<class TEvent>
concept CDiskOperation = CReadDiskOperation<TEvent> || CWriteDiskOperation<TEvent>;

class TBsCostTracker {
private:
    friend class TDiskResourcePublisher;

    struct TResourceCounters {
        ui64 CostNs;
        ui64 GreenNs;
        ui64 RedNs;
    };

    template<CReadDiskOperation TEvent>
    NMonGroup::TCostTrackerGroup::TDiskCostGroup& GetDiskCostGroup() {
        return MonGroup->ReadDiskCost;
    }

    template<CWriteDiskOperation TEvent>
    NMonGroup::TCostTrackerGroup::TDiskCostGroup& GetDiskCostGroup() {
        return MonGroup->WriteDiskCost;
    }

    TBlobStorageGroupType GroupType;
    std::unique_ptr<TBsCostModelBase> CostModel;
    std::shared_ptr<NMonGroup::TCostTrackerGroup> MonGroup;

    TControlWrapper BurstThresholdNs;
    TControlWrapper DiskTimeAvailableScale;
    TLockFreeLightBucket Bucket;
    std::atomic<ui64> PendingDiskCostNs{0};

    // The space tracker publishes the effective rate only. No other state depends on observing it.
    static constexpr ui64 UnknownDiskResourceAvailable = std::numeric_limits<ui64>::max();
    std::atomic<ui64> DiskResourceAvailable{UnknownDiskResourceAvailable};

    // The report reads these gauges independently and may span publications.
    static_assert(std::atomic<ui64>::is_always_lock_free && std::atomic<bool>::is_always_lock_free);
    std::atomic<ui64> PublishedDiskResourceAvailable{0};
    std::atomic<ui64> PublishedDiskResourceConsumed{0};
    std::atomic<ui64> PublishedBurstDurationRatio{0};
    std::atomic<bool> HasPublishedResourceValues{false};

    // Only the resource publisher carries sub-millisecond remainders between samples.
    ui64 GreenRemainderNs = 0;
    ui64 RedRemainderNs = 0;

public:
    TBsCostTracker(const TBlobStorageGroupType& groupType, NPDisk::EDeviceType diskType,
            const TIntrusivePtr<::NMonitoring::TDynamicCounters>& counters,
            const TCostMetricsParameters& costMetricsParameters);

    template<class TEv>
    ui64 GetCost(const TEv& ev) const {
        ui64 cost = 0;
        if (CostModel) {
            cost = CostModel->GetCost(ev);
        } else {
            cost = 0;
        }
        return cost;
    }

public:
    void UpdateCostModel(const TCostModel& costModel) {
        if (CostModel) {
            CostModel->Update(costModel);
        }
    }

    void CountRequest(ui64 cost);
    void UpdatePDiskParameters(ui32 numOwners, ui32 expectedSlotCount);
    std::optional<ui64> GetDiskResourceAvailable() const;
    std::optional<TVDiskResourceValues> GetPublishedDiskResourceValues() const;

public:
    template<CDiskOperation TEvent>
    void CountUserRequest(const TEvent& ev) {
        ui64 cost = GetCost(ev);
        GetDiskCostGroup<TEvent>().UserDiskCost() += cost;
        CountRequest(cost);
    }

    template<CDiskOperation TEvent>
    void CountUserCost(ui64 cost) {
        GetDiskCostGroup<TEvent>().UserDiskCost() += cost;
        CountRequest(cost);
    }

    template<CDiskOperation TEvent>
    void CountCompactionRequest(const TEvent& ev) {
        ui64 cost = GetCost(ev);
        GetDiskCostGroup<TEvent>().CompactionDiskCost() += cost;
        CountRequest(cost);
    }

    template<CDiskOperation TEvent>
    void CountScrubRequest(const TEvent& ev) {
        ui64 cost = GetCost(ev);
        GetDiskCostGroup<TEvent>().ScrubDiskCost() += cost;
        CountRequest(cost);
    }

    template<CReadDiskOperation TEvent>
    void CountDefragRequest(const TEvent& ev) {
        ui64 cost = GetCost(ev);
        GetDiskCostGroup<TEvent>().DefragDiskCost() += cost;
        CountRequest(cost);
    }

    template<CDiskOperation TEvent>
    void CountInternalRequest(const TEvent& ev) {
        ui64 cost = GetCost(ev);
        GetDiskCostGroup<TEvent>().InternalDiskCost() += cost;
        CountRequest(cost);
    }

    template<CDiskOperation TEvent>
    void CountInternalCost(ui64 cost) {
        GetDiskCostGroup<TEvent>().InternalDiskCost() += cost;
        CountRequest(cost);
    }

private:
    ui64 GetBucketCapacity() const;
    TResourceCounters TakeResourceCounters();
    void PublishDiskResourceValues(const TVDiskResourceValues& values);
};

} // NKikimr
