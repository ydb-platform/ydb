#include "kqp_schedulable_memory.h"

#include "kqp_compute_scheduler_service.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/path.h>
#include <ydb/core/kqp/runtime/scheduler/tree/dynamic.h>
#include <ydb/core/resource_pools/resource_pool_settings.h>

#include <algorithm>
#include <limits>

namespace NKikimr::NKqp::NScheduler {

using namespace NHdrf::NDynamic;

namespace {

TRoot* FindRoot(TTreeElement* element) {
    Y_ENSURE(element);
    while (auto* parent = element->GetParent()) {
        element = parent;
    }

    auto* root = dynamic_cast<TRoot*>(element);
    Y_ENSURE(root, "The pool is not attached to the root");
    return root;
}

// The part of the limit given for the extended growth (X), see TSchedulableMemory::ExtendedMemoryPercent.
// The infinite limit stays infinite.
ui64 GetExtendedPart(ui64 limit, double extendedMemoryPercent) {
    if (limit == NHdrf::Infinity()) {
        return limit;
    }

    // Exact for any ui64 value
    const long double extendedLimit = static_cast<long double>(limit) * extendedMemoryPercent / 100;
    return extendedLimit >= limit ? limit : static_cast<ui64>(extendedLimit);
}

bool TryIncrease(std::atomic<ui64>& usage, ui64 bytes, ui64 limit) {
    if (limit == NHdrf::Infinity()) {
        usage += bytes;
        return true;
    }
    if (bytes > limit) {
        return false;
    }

    // The usage may already exceed the limit, since memory can't be taken back.
    const ui64 maxUsage = limit - bytes;
    ui64 current = usage;
    bool increased = false;

    while (!increased && current <= maxUsage) {
        increased = usage.compare_exchange_weak(current, current + bytes);
    }

    return increased;
}

i64 CalculateAvailability(ui64 usage, ui64 limit) {
    constexpr ui64 maxAvailability = std::numeric_limits<i64>::max();

    if (limit == NHdrf::Infinity()) {
        return maxAvailability;
    }
    if (limit >= usage) {
        return static_cast<i64>(Min(limit - usage, maxAvailability));
    }
    return -static_cast<i64>(Min(usage - limit, maxAvailability));
}

} // namespace

TSchedulableMemory::TSchedulableMemory(const TQueryPtr& query, double extendedMemoryPercent)
    : Leaf(query)
    , ExtendedMemoryPercent(std::clamp(extendedMemoryPercent, 0.0, 100.0))
{
    Y_ENSURE(query);
    FindRoot(query->GetParent());
}

TSchedulableMemory::TSchedulableMemory(const TPoolPtr& pool, double extendedMemoryPercent)
    : Leaf(pool)
    , ExtendedMemoryPercent(std::clamp(extendedMemoryPercent, 0.0, 100.0))
{
    Y_ENSURE(dynamic_cast<const TDefaultPool*>(pool.get()),
        "Pool-level TSchedulableMemory without a query is only allowed for the default pool");
    FindRoot(pool.get());
}

TTreeElement* TSchedulableMemory::GetLeaf() const {
    return std::visit([](const auto& leaf) -> TTreeElement* { return leaf.get(); }, Leaf);
}

TQuery* TSchedulableMemory::GetQuery() const {
    const auto* query = std::get_if<TQueryPtr>(&Leaf);
    return query ? query->get() : nullptr;
}

bool TSchedulableMemory::TryIncreaseUsage(ui64 bytes, bool optional) {
    if (!bytes) {
        return true;
    }

    // The optional memory is given only within the extended part of the limits
    const double extendedPercent = optional ? ExtendedMemoryPercent : 100;

    TTreeElement* leaf = GetLeaf();
    TTreeElement* failed = nullptr;
    for (TTreeElement* node = leaf; node; node = node->GetParent()) {
        if (!TryIncrease(node->MemoryUsage, bytes, GetExtendedPart(node->MemoryFairShare, extendedPercent))) {
            failed = node;
            break;
        }
    }

    if (failed) {
        for (TTreeElement* node = leaf; node != failed; node = node->GetParent()) {
            node->MemoryUsage -= bytes;
        }
        return false;
    }

    return true;
}

void TSchedulableMemory::IncreaseUsage(ui64 bytes) {
    for (TTreeElement* parent = GetLeaf(); parent; parent = parent->GetParent()) {
        parent->MemoryUsage += bytes;
    }
}

TSchedulableMemory::~TSchedulableMemory() {
    SetDemand(0);
}

void TSchedulableMemory::SetDemand(ui64 bytes) {
    TGuard lock(DemandLock);
    if (bytes > Demand) {
        GetLeaf()->MemoryDemand += bytes - Demand;
    } else if (bytes < Demand) {
        GetLeaf()->MemoryDemand -= Demand - bytes;
    }
    Demand = bytes;
    // Hand over demand tracking from registration-time InitialMemoryDemand without a transient zero.
    if (auto* query = GetQuery()) {
        query->InitialMemoryDemand = 0;
    }
}

void TSchedulableMemory::DecreaseUsage(ui64 bytes) {
    for (TTreeElement* parent = GetLeaf(); parent; parent = parent->GetParent()) {
        [[maybe_unused]] const auto prevUsage = parent->MemoryUsage.fetch_sub(bytes);
        Y_DEBUG_ABORT_UNLESS(prevUsage >= bytes);
    }
}

i64 TSchedulableMemory::GetAvailability() const {
    i64 availability = std::numeric_limits<i64>::max();
    for (const TTreeElement* node = GetLeaf(); node; node = node->GetParent()) {
        availability = Min(availability, CalculateAvailability(
            node->MemoryUsage, GetExtendedPart(node->MemoryFairShare, ExtendedMemoryPercent)));
    }
    return availability;
}

bool IsMemoryScheduled() {
    const auto& scheduler = AppData()->KqpComputeScheduler;
    return scheduler && scheduler->IsMemoryEnabled();
}

TSchedulableMemoryPtr CreateSchedulableMemory(const TQueryPtr& query, const NHdrf::TDatabaseId& databaseId,
    double extendedMemoryPercent)
{
    if (query) {
        return std::make_shared<TSchedulableMemory>(query, extendedMemoryPercent);
    }
    if (const auto& scheduler = AppData()->KqpComputeScheduler) {
        return std::make_shared<TSchedulableMemory>(scheduler->GetOrCreateMemoryPool(
            databaseId.empty() ? CanonizePath(AppData()->TenantName) : databaseId,
            NResourcePool::DEFAULT_POOL_ID), extendedMemoryPercent);
    }
    return nullptr;
}

} // namespace NKikimr::NKqp::NScheduler
