#pragma once

#include "fwd.h"

#include <atomic>

namespace NKikimr::NKqp::NScheduler {

// The proxy-object between the memory consumers of a tx and the scheduler - like TSchedulableTask for the CPU.
// The usage is accounted and checked against MemoryFairShare at the leaf and every ancestor up to the root. Thread safe.

class TSchedulableMemory {
public:
    explicit TSchedulableMemory(const NHdrf::NDynamic::TQueryPtr& query);

    // Without the query - only for the cheap accounting of the default pool, which may have no query nodes.
    // Then the fair-share of the pool isn't checked, only the total limit. Passing a named pool throws.
    explicit TSchedulableMemory(const NHdrf::NDynamic::TPoolPtr& pool);
    ~TSchedulableMemory();

    // Refused when the memory doesn't fit into MemoryFairShare; optional memory is refused past the
    // elastic part of MemoryFairShare (leaving MandatoryMemoryReservePercent for mandatory allocations).
    bool TryIncreaseUsage(ui64 bytes, bool optional, bool trackPendingDemand = true);
    void DecreaseUsage(ui64 bytes);

    // Increases the usage unconditionally - may exceed any limit.
    void IncreaseUsage(ui64 bytes);

    // Expected memory of this consumer. Multiple consumers can share one leaf.
    void IncreaseDemand(ui64 bytes);
    // Transfers up to `bytes` of already-published demand from `donor` on the same leaf without
    // modifying the leaf total, and publishes only the remaining deficit (if any).
    void AcquireDemand(ui64 bytes, TSchedulableMemory* donor);
    void DecreaseDemand(ui64 bytes);

    // Additive unsatisfied optional-demand hooks for multi-task consumers (e.g. per-task TMemoryQuotaManager).
    void IncreasePendingOptionalDemand(ui64 bytes);
    void DecreasePendingOptionalDemand(ui64 bytes);
    void ClearPendingOptionalDemand();

    // The least memory left within the elastic part of MemoryFairShare across the leaf and compressed ancestors.
    // Negative on overuse, |value| is the overuse.
    i64 GetAvailability() const;

private:
    NHdrf::NDynamic::TTreeElement* NextParent(const NHdrf::NDynamic::TTreeElement* node) const;
    ui64 GetElasticLimit(ui64 budget) const;
    void SetPendingOptionalDemand(ui64 bytes);

private:
    // The query, if there is one, otherwise the default pool itself. The query keeps the pointer to its pool even
    // after it's removed from the tree, and the pools are never removed.
    const std::shared_ptr<NHdrf::NDynamic::TTreeElement> Leaf;
    NHdrf::NDynamic::TMemoryDemandLeaf* const DemandLeaf = nullptr;
    const NHdrf::NDynamic::TRoot* Root = nullptr;
    // First node whose MemoryUsage aggregates this consumer's share domain (TDefaultPool for queries
    // inside the default pool, Leaf itself otherwise).
    const NHdrf::NDynamic::TTreeElement* SubtreeLeaf = nullptr;
    // Set for default-pool consumers so their usage is accounted on the default pool and node root without
    // consuming or checking the database's named-pool memory share.
    const NHdrf::NDynamic::TTreeElement* SkippedDatabase = nullptr;
    std::atomic<ui64> MemoryDemand = 0;
    std::atomic<ui64> PendingOptionalDemand = 0;
};

// Whether the memory of the queries is taken from the scheduler, see TComputeScheduler::IsMemoryEnabled - otherwise
// it's taken from the resource manager, as before the scheduler had the memory.
bool IsMemoryScheduled();

// The memory of a tx: of its query node, if there is one, otherwise of the default pool of its database
// (an empty database means the database of the node). Without the scheduler - nullptr. Must be called from an actor.
TSchedulableMemoryPtr CreateSchedulableMemory(const NHdrf::NDynamic::TQueryPtr& query, const NHdrf::TDatabaseId& databaseId);

} // namespace NKikimr::NKqp::NScheduler
