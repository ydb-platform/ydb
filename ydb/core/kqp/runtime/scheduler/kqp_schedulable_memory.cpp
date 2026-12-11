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

// The part of the limit given for the elastic growth (E), see TSchedulableMemory::ElasticMemoryPercent.
// The infinite limit stays infinite.
ui64 GetElasticPart(ui64 limit, double elasticMemoryPercent) {
    if (limit == NHdrf::Infinity()) {
        return limit;
    }

    // Exact for any ui64 value
    const long double elasticLimit = static_cast<long double>(limit) * elasticMemoryPercent / 100;
    return elasticLimit >= limit ? limit : static_cast<ui64>(elasticLimit);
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

TSchedulableMemory::TSchedulableMemory(const TQueryPtr& query, double elasticMemoryPercent)
    : Leaf(query)
    , ElasticMemoryPercent(std::clamp(elasticMemoryPercent, 0.0, 100.0))
{
    Y_ENSURE(query);
    FindRoot(query->GetParent());
}

TSchedulableMemory::TSchedulableMemory(const TPoolPtr& pool, double elasticMemoryPercent)
    : Leaf(pool)
    , ElasticMemoryPercent(std::clamp(elasticMemoryPercent, 0.0, 100.0))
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

    // The optional memory is given only within the elastic part of the limits
    const double elasticPercent = optional ? ElasticMemoryPercent : 100;

    TTreeElement* leaf = GetLeaf();
    TTreeElement* failed = nullptr;
    for (TTreeElement* node = leaf; node; node = node->GetParent()) {
        if (!TryIncrease(node->MemoryUsage, bytes, GetElasticPart(node->MemoryFairShare, elasticPercent))) {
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
    DecreaseDemand(Demand);
}

void TSchedulableMemory::IncreaseDemand(ui64 bytes) {
    if (bytes) {
        GetLeaf()->MemoryDemand += bytes;
        Demand += bytes;
    }
    // Hand over demand tracking from registration-time InitialMemoryDemand without a transient zero.
    if (auto* query = GetQuery()) {
        query->InitialMemoryDemand = 0;
    }
}

void TSchedulableMemory::DecreaseDemand(ui64 bytes) {
    if (!bytes) {
        return;
    }
    [[maybe_unused]] const auto prevDemand = Demand.fetch_sub(bytes);
    Y_DEBUG_ABORT_UNLESS(prevDemand >= bytes);
    [[maybe_unused]] const auto prevLeafDemand = GetLeaf()->MemoryDemand.fetch_sub(bytes);
    Y_DEBUG_ABORT_UNLESS(prevLeafDemand >= bytes);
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
            node->MemoryUsage, GetElasticPart(node->MemoryFairShare, ElasticMemoryPercent)));
    }
    return availability;
}

bool IsMemoryScheduled() {
    const auto& scheduler = AppData()->KqpComputeScheduler;
    return scheduler && scheduler->IsMemoryEnabled();
}

TSchedulableMemoryPtr CreateSchedulableMemory(const TQueryPtr& query, const NHdrf::TDatabaseId& databaseId,
    double elasticMemoryPercent)
{
    if (query) {
        return std::make_shared<TSchedulableMemory>(query, elasticMemoryPercent);
    }
    if (const auto& scheduler = AppData()->KqpComputeScheduler) {
        return std::make_shared<TSchedulableMemory>(scheduler->GetOrCreateMemoryPool(
            databaseId.empty() ? CanonizePath(AppData()->TenantName) : databaseId,
            NResourcePool::DEFAULT_POOL_ID), elasticMemoryPercent);
    }
    return nullptr;
}

} // namespace NKikimr::NKqp::NScheduler
