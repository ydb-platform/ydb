#pragma once

#include "fwd.h"

#include <atomic>
#include <variant>

namespace NKikimr::NKqp::NScheduler {

// The proxy-object between the memory consumers of a tx and the scheduler - like TSchedulableTask for the CPU.
// The usage is accounted and checked against AllMemoryFairShare at the leaf and every ancestor up to the root. Thread safe.

class TSchedulableMemory {
public:
    // The elastic memory percent is the part of the fair-shares and the total limit
    // given for the elastic growth of the tasks (E): the optional memory is given only within it, and the availability
    // is the bytes left in it. The rest is kept for the mandatory memory. The scheduler itself knows nothing about it.
    // TODO: the same elastic part for every task of the tx - give each task its own budget of E instead.
    explicit TSchedulableMemory(const NHdrf::NDynamic::TQueryPtr& query, double elasticMemoryPercent = 100);

    // Without the query - only for the cheap accounting of the default pool, which may have no query nodes.
    // Then the fair-share of the pool isn't checked, only the total limit. Passing a named pool throws.
    explicit TSchedulableMemory(const NHdrf::NDynamic::TPoolPtr& pool, double elasticMemoryPercent = 100);
    ~TSchedulableMemory();

    // Refused when the memory doesn't fit into the fair-shares or the total limit; the optional
    // memory - into their elastic parts.
    bool TryIncreaseUsage(ui64 bytes, bool optional);
    void DecreaseUsage(ui64 bytes, bool optional);

    // Increases the usage unconditionally - may exceed any limit.
    void IncreaseUsage(ui64 bytes);

    // Expected memory of this consumer. Multiple consumers can share one leaf.
    void IncreaseDemand(ui64 bytes);
    void DecreaseDemand(ui64 bytes);

    // The least memory left in the elastic parts of the fair-shares and the node limit.
    // Negative on overuse, |value| is the overuse.
    i64 GetAvailability() const;

private:
    NHdrf::NDynamic::TTreeElement* GetLeaf() const;
    NHdrf::NDynamic::TTreeElement* NextParent(const NHdrf::NDynamic::TTreeElement* node) const;
    void SetElasticMemoryDemand(ui64 bytes);
    void ClearElasticMemoryDemand();

private:
    // The query, if there is one, otherwise the pool itself. The query keeps the pointer to its pool even after it's
    // removed from the tree, and the pools are never removed.
    const std::variant<NHdrf::NDynamic::TQueryPtr, NHdrf::NDynamic::TPoolPtr> Leaf;
    // Set for default-pool consumers so their usage is accounted on the default pool and node root without
    // consuming or checking the database's named-pool memory share.
    const NHdrf::NDynamic::TTreeElement* SkippedDatabase = nullptr;
    const double ElasticMemoryPercent;
    std::atomic<ui64> AllMemoryDemand = 0;
    std::atomic<ui64> ElasticMemoryDemand = 0;
};

// Whether the memory of the queries is taken from the scheduler, see TComputeScheduler::IsMemoryEnabled - otherwise
// it's taken from the resource manager, as before the scheduler had the memory.
bool IsMemoryScheduled();

// The memory of a tx: of its query node, if there is one, otherwise of the default pool of its database
// (an empty database means the database of the node). Without the scheduler - nullptr. Must be called from an actor.
TSchedulableMemoryPtr CreateSchedulableMemory(const NHdrf::NDynamic::TQueryPtr& query, const NHdrf::TDatabaseId& databaseId,
    double elasticMemoryPercent);

} // namespace NKikimr::NKqp::NScheduler
