#include "kqp_schedulable_memory.h"

#include "kqp_compute_scheduler_service.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/path.h>
#include <ydb/core/kqp/runtime/scheduler/tree/dynamic.h>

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

// The part of the limit given for the elastic growth, see TSchedulableMemory::ElasticMemoryPercent.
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
    , Pool(query->GetParent())
    , Root(FindRoot(Pool))
    , ElasticMemoryPercent(std::clamp(elasticMemoryPercent, 0.0, 100.0))
{
}

TSchedulableMemory::TSchedulableMemory(const TPoolPtr& pool, double elasticMemoryPercent)
    : Leaf(pool)
    , Pool(pool.get())
    , Root(FindRoot(Pool))
    , ElasticMemoryPercent(std::clamp(elasticMemoryPercent, 0.0, 100.0))
{
}

TTreeElement* TSchedulableMemory::GetLeaf() const {
    return std::visit([](const auto& leaf) -> TTreeElement* { return leaf.get(); }, Leaf);
}

TQuery* TSchedulableMemory::GetQuery() const {
    const auto* query = std::get_if<TQueryPtr>(&Leaf);
    return query ? query->get() : nullptr;
}

TSchedulableMemory::TMemoryLimits TSchedulableMemory::GetMemoryLimits() const {
    if (const auto* query = GetQuery()) {
        if (const auto snapshot = query->GetSnapshot()) {
            return {snapshot->MemoryFairShare, snapshot->MemoryPoolFairShare};
        }
    }
    return {NHdrf::Infinity(), NHdrf::Infinity()};
}

bool TSchedulableMemory::TryIncreaseUsage(ui64 bytes, bool optional) {
    if (!bytes) {
        return true;
    }

    // The optional memory is given only within the elastic part of the limits
    const double elasticPercent = optional ? ElasticMemoryPercent : 100;

    const auto limits = GetMemoryLimits();
    auto* query = GetQuery();
    if (query && !TryIncrease(query->MemoryUsage, bytes, GetElasticPart(limits.Query, elasticPercent))) {
        return false;
    }
    // Several new queries can inherit the whole pool share until their first full snapshot.
    if (!TryIncrease(Pool->MemoryUsage, bytes, GetElasticPart(limits.Pool, elasticPercent))) {
        if (query) {
            query->MemoryUsage -= bytes;
        }
        return false;
    }

    if (!TryIncrease(Root->MemoryUsage, bytes, GetElasticPart(Root->GetStaticTree()->TotalMemoryLimit, elasticPercent))) {
        Pool->MemoryUsage -= bytes;
        if (query) {
            query->MemoryUsage -= bytes;
        }
        return false;
    }

    for (TPool* parent = Pool->GetParent(); parent != Root; parent = parent->GetParent()) {
        parent->MemoryUsage += bytes;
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
    i64 availability = CalculateAvailability(
        Root->MemoryUsage, GetElasticPart(Root->GetStaticTree()->TotalMemoryLimit, ElasticMemoryPercent));

    if (const auto* query = GetQuery()) {
        const auto limits = GetMemoryLimits();
        availability = Min(availability, CalculateAvailability(
            query->MemoryUsage, GetElasticPart(limits.Query, ElasticMemoryPercent)));
        availability = Min(availability, CalculateAvailability(
            Pool->MemoryUsage, GetElasticPart(limits.Pool, ElasticMemoryPercent)));
    }

    return availability;
}

bool IsMemoryScheduled() {
    const auto& scheduler = AppData()->KqpComputeScheduler;
    return scheduler && scheduler->IsMemoryEnabled();
}

TSchedulableMemoryPtr CreateSchedulableMemory(const TQueryPtr& query, const NHdrf::TDatabaseId& databaseId,
    const NHdrf::TPoolId& poolId, double elasticMemoryPercent)
{
    if (query) {
        return std::make_shared<TSchedulableMemory>(query, elasticMemoryPercent);
    }
    if (const auto& scheduler = AppData()->KqpComputeScheduler) {
        return std::make_shared<TSchedulableMemory>(scheduler->GetOrCreateMemoryPool(
            databaseId.empty() ? CanonizePath(AppData()->TenantName) : databaseId, poolId), elasticMemoryPercent);
    }
    return nullptr;
}

} // namespace NKikimr::NKqp::NScheduler
