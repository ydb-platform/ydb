#pragma once

#include "fwd.h"

#include <util/system/spinlock.h>

#include <variant>

namespace NKikimr::NKqp::NScheduler {

// The proxy-object between the memory consumers of a tx and the scheduler - like TSchedulableTask for the CPU.
// The usage is accounted for the query and all its parents. Allocations check the query and pool shares from the
// same snapshot, and atomically reserve the node budget independently of snapshots. Thread safe.

class TSchedulableMemory {
public:
    // The extended memory percent is the part of the fair-shares and the total limit
    // given for the extended growth of the tasks (X): the optional memory is given only within it, and the availability
    // is the bytes left in it. The rest is kept for the mandatory memory. The scheduler itself knows nothing about it.
    // TODO: the same extended part for every task of the tx - give each task its own budget of X instead.
    explicit TSchedulableMemory(const NHdrf::NDynamic::TQueryPtr& query, double extendedMemoryPercent = 100);

    // Without the query - for the cheap accounting of the default pool, which may have no query nodes.
    // Then the fair-share of the pool isn't checked, only the total limit.
    explicit TSchedulableMemory(const NHdrf::NDynamic::TPoolPtr& pool, double extendedMemoryPercent = 100);
    ~TSchedulableMemory();

    // Refused when the memory doesn't fit into the fair-shares or the total limit; the optional
    // memory - into their extended parts.
    bool TryIncreaseUsage(ui64 bytes, bool optional = false);
    void DecreaseUsage(ui64 bytes);

    // Increases the usage unconditionally - may exceed any limit.
    void IncreaseUsage(ui64 bytes);

    // Absolute expected memory of this consumer. Multiple consumers can share one leaf.
    void SetDemand(ui64 bytes);

    // The least memory left in the extended parts of the fair-shares and the node limit.
    // Negative on overuse, |value| is the overuse.
    i64 GetAvailability() const;

private:
    NHdrf::NDynamic::TTreeElement* GetLeaf() const;
    // nullptr without the query
    NHdrf::NDynamic::TQuery* GetQuery() const;
    struct TMemoryLimits {
        ui64 Query;
        ui64 Pool;
    };
    TMemoryLimits GetMemoryLimits() const;

private:
    // The query, if there is one, otherwise the pool itself. The query keeps the pointer to its pool even after it's
    // removed from the tree, and the pools are never removed.
    const std::variant<NHdrf::NDynamic::TQueryPtr, NHdrf::NDynamic::TPoolPtr> Leaf;
    NHdrf::NDynamic::TPool* const Pool;
    NHdrf::NDynamic::TRoot* const Root; // owned by the scheduler, which outlives any tx
    const double ExtendedMemoryPercent;
    TAdaptiveLock DemandLock;
    ui64 Demand = 0; // protected by DemandLock
};

using TSchedulableMemoryPtr = std::shared_ptr<TSchedulableMemory>;

// Whether the memory of the queries is taken from the scheduler, see TComputeScheduler::IsMemoryEnabled - otherwise
// it's taken from the resource manager, as before the scheduler had the memory.
bool IsMemoryScheduled();

// The memory of a tx: of its query node, if there is one, otherwise of its pool - an empty database means the database
// of the node, an empty pool - the default one. Without the scheduler - nullptr. Must be called from an actor.
TSchedulableMemoryPtr CreateSchedulableMemory(const NHdrf::NDynamic::TQueryPtr& query, const NHdrf::TDatabaseId& databaseId,
    const NHdrf::TPoolId& poolId, double extendedMemoryPercent);

} // namespace NKikimr::NKqp::NScheduler
