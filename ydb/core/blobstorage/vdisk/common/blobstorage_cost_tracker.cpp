#include "blobstorage_cost_tracker.h"

#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk.h>

namespace NKikimr {

const TDiskOperationCostEstimator TBsCostModelBase::HDDEstimator{
    { 80000, 1.774 },   // ReadCoefficients
    { 6500, 11.1 },     // WriteCoefficients
    { 6.089e+06, 8.1 }, // HugeWriteCoefficients
};

const TDiskOperationCostEstimator TBsCostModelBase::SSDEstimator{
    { 180000, 3.00 },   // ReadCoefficients
    { 430, 4.2 },     // WriteCoefficients
    { 110000, 3.6 },     // HugeWriteCoefficients
};

const TDiskOperationCostEstimator TBsCostModelBase::NVMEEstimator{
    { 10000, 1.3 },   // ReadCoefficients
    { 3300, 1.5 },     // WriteCoefficients
    { 50000, 1.83 }, // HugeWriteCoefficients
};

class TBsCostModelMirror3dc : public TBsCostModelBase {
public:
    TBsCostModelMirror3dc(NPDisk::EDeviceType deviceType)
        : TBsCostModelBase(deviceType)
    {}
};

class TBsCostModel4Plus2Block : public TBsCostModelBase {
public:
    TBsCostModel4Plus2Block(NPDisk::EDeviceType deviceType)
        : TBsCostModelBase(deviceType)
    {}
};

class TBsCostModelMirror3of4 : public TBsCostModelBase {
public:
    TBsCostModelMirror3of4(NPDisk::EDeviceType deviceType)
        : TBsCostModelBase(deviceType)
    {}
};

TBsCostTracker::TBsCostTracker(const TBlobStorageGroupType& groupType, NPDisk::EDeviceType diskType,
        const TIntrusivePtr<::NMonitoring::TDynamicCounters>& counters,
        const TCostMetricsParameters& costMetricsParameters)
    : GroupType(groupType)
    , MonGroup(std::make_shared<NMonGroup::TCostTrackerGroup>(counters, "subsystem", "advancedCost"))
    , BurstThresholdNs(costMetricsParameters.BurstThresholdNs)
    , DiskTimeAvailableScale(costMetricsParameters.DiskTimeAvailableScale)
    , Bucket(GetBucketCapacity(), 1'000'000'000, costMetricsParameters.TimeProvider,
        TLockFreeLightBucket::EDebtLimit::TwiceCapacity)
{
    switch (GroupType.GetErasure()) {
    case TBlobStorageGroupType::ErasureMirror3dc:
        CostModel = std::make_unique<TBsCostModelMirror3dc>(diskType);
        break;
    case TBlobStorageGroupType::Erasure4Plus2Block:
        CostModel = std::make_unique<TBsCostModel4Plus2Block>(diskType);
        break;
    case TBlobStorageGroupType::ErasureMirror3of4:
        CostModel = std::make_unique<TBsCostModelMirror3of4>(diskType);
        break;
    default:
        CostModel = std::make_unique<TBsCostModelErasureNone>(diskType);
        break;
    }
}

ui64 TBsCostTracker::GetBucketCapacity() const {
    return static_cast<ui64>(BurstThresholdNs) * static_cast<ui64>(DiskTimeAvailableScale) / 1'000;
}

void TBsCostTracker::CountRequest(ui64 cost) {
    Bucket.Take(cost, GetBucketCapacity());
    PendingDiskCostNs.fetch_add(cost, std::memory_order_relaxed);
}

void TBsCostTracker::UpdatePDiskParameters(ui32 numOwners, ui32 expectedSlotCount) {
    const ui64 totalTime = 1'000'000 * static_cast<ui64>(DiskTimeAvailableScale);
    const ui64 diskTimeAvailable = totalTime / numOwners;
    Bucket.SetReplenishmentRate(diskTimeAvailable);
    MonGroup->DiskTimeAvailableCtr() = static_cast<i64>(diskTimeAvailable);
    ui64 available = diskTimeAvailable;
    if (expectedSlotCount > 0) {
        available = totalTime / expectedSlotCount;
        MonGroup->DiskTimeFairShareNs() = static_cast<i64>(available);
    }
    DiskResourceAvailable.store(available, std::memory_order_relaxed);
}

std::optional<ui64> TBsCostTracker::GetDiskResourceAvailable() const {
    const ui64 available = DiskResourceAvailable.load(std::memory_order_relaxed);
    if (available == UnknownDiskResourceAvailable) {
        return std::nullopt;
    }
    return available;
}

void TBsCostTracker::PublishDiskResourceValues(const TVDiskResourceValues& values) {
    PublishedDiskResourceAvailable.store(values.DiskResourceAvailable, std::memory_order_relaxed);
    PublishedDiskResourceConsumed.store(values.DiskResourceConsumed, std::memory_order_relaxed);
    PublishedBurstDurationRatio.store(values.BurstDurationRatio, std::memory_order_relaxed);
    // Publishing the time last makes the gauges visible before readers see a fresh timestamp.
    PublishedObservationTimeUs.store(values.ObservedAtUs, std::memory_order_release);
}

std::optional<TVDiskResourceValues> TBsCostTracker::GetPublishedDiskResourceValues() const {
    const ui64 observedAtUs = PublishedObservationTimeUs.load(std::memory_order_acquire);
    if (!observedAtUs) {
        return std::nullopt;
    }
    return TVDiskResourceValues{
        .DiskResourceAvailable = PublishedDiskResourceAvailable.load(std::memory_order_relaxed),
        .DiskResourceConsumed = PublishedDiskResourceConsumed.load(std::memory_order_relaxed),
        .BurstDurationRatio = PublishedBurstDurationRatio.load(std::memory_order_relaxed),
        .ObservedAtUs = observedAtUs,
    };
}

TBsCostTracker::TResourceCounters TBsCostTracker::TakeResourceCounters() {
    Bucket.SetCapacity(GetBucketCapacity());
    const auto [greenNs, redNs] = Bucket.TakeOverflowStats();
    // Producers only add counts. The single publisher can drain each counter independently.
    const ui64 costNs = PendingDiskCostNs.exchange(0, std::memory_order_relaxed);

    GreenRemainderNs += greenNs;
    RedRemainderNs += redNs;
    MonGroup->BurstDetector_greenMs() += static_cast<i64>(GreenRemainderNs / 1'000'000);
    MonGroup->BurstDetector_redMs() += static_cast<i64>(RedRemainderNs / 1'000'000);
    GreenRemainderNs %= 1'000'000;
    RedRemainderNs %= 1'000'000;
    return {costNs, greenNs, redNs};
}

ui64 TBsCostModelBase::GetCost(const NPDisk::TEvChunkRead& ev) const {
    return ReadCost(ev.Size);
}

ui64 TBsCostModelBase::GetCost(const NPDisk::TEvChunkWrite& ev) const {
    if (ev.PriorityClass == NPriPut::Log) {
        return WriteCost(ev.PartsPtr->ByteSize());
    } else {
        return HugeWriteCost(ev.PartsPtr->ByteSize());
    }
}

} // NKikimr
