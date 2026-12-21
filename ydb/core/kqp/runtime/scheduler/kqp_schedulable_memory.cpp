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
    auto* pool = query->GetParent();
    FindRoot(pool);
    if (dynamic_cast<const TDefaultPool*>(pool)) {
        SkippedDatabase = pool->GetParent();
    }
}

TSchedulableMemory::TSchedulableMemory(const TPoolPtr& pool, double elasticMemoryPercent)
    : Leaf(pool)
    , SkippedDatabase(pool ? pool->GetParent() : nullptr)
    , ElasticMemoryPercent(std::clamp(elasticMemoryPercent, 0.0, 100.0))
{
    Y_ENSURE(dynamic_cast<const TDefaultPool*>(pool.get()),
        "Pool-level TSchedulableMemory without a query is only allowed for the default pool");
    FindRoot(pool.get());
}

TTreeElement* TSchedulableMemory::GetLeaf() const {
    return std::visit([](const auto& leaf) -> TTreeElement* { return leaf.get(); }, Leaf);
}

TTreeElement* TSchedulableMemory::NextParent(const TTreeElement* node) const {
    TTreeElement* parent = node->GetParent();
    return parent && parent == SkippedDatabase ? parent->GetParent() : parent;
}

bool TSchedulableMemory::TryIncreaseUsage(ui64 bytes, bool optional) {
    if (!bytes) {
        return true;
    }

    TTreeElement* leaf = GetLeaf();
    TTreeElement* failed = nullptr;
    if (optional && !SkippedDatabase) {
        // TODO: While MKQL operators still allocate elastic pages with optional = false via
        // IncreaseMemoryLimitCallback and rely on GetAvailability() < 0 to start spilling,
        // AllMemoryUsage must be compared against ElasticMemoryFairShare. Once operators switch
        // elastic allocations to optional = true, already-spent MandatoryMemoryUsage should
        // consume the mandatory reserve (AllMemoryFairShare - ElasticMemoryFairShare) first instead
        // of eating into ElasticMemoryFairShare:
        //   check ElasticMemoryUsage + bytes <= ElasticMemoryFairShare && AllMemoryUsage + bytes <= AllMemoryFairShare
        //   (see GetAvailability() TODO below).
        //
        // Check ElasticMemoryPercent on the leaf's own share and on any ancestor subtree whose
        // nominal share is compressed by sibling overshoot or an unpropagated limit shrink, while
        // keeping compliant subtrees isolated from peers using their own mandatory cushions.
        if (bytes <= static_cast<ui64>(std::numeric_limits<i64>::max()) && GetAvailability() < static_cast<i64>(bytes)) {
            SetElasticMemoryDemand(bytes);
            return false;
        }
        if (!TryIncrease(leaf->AllMemoryUsage, bytes, GetElasticPart(leaf->AllMemoryFairShare, ElasticMemoryPercent))) {
            SetElasticMemoryDemand(bytes);
            return false;
        }
        for (TTreeElement* node = NextParent(leaf); node; node = NextParent(node)) {
            if (!TryIncrease(node->AllMemoryUsage, bytes, node->AllMemoryFairShare)) {
                failed = node;
                break;
            }
        }
    } else {
        const double elasticPercent = optional ? ElasticMemoryPercent : 100;
        for (TTreeElement* node = leaf; node; node = NextParent(node)) {
            if (!TryIncrease(node->AllMemoryUsage, bytes, GetElasticPart(node->AllMemoryFairShare, elasticPercent))) {
                failed = node;
                break;
            }
        }
    }

    if (failed) {
        for (TTreeElement* node = leaf; node != failed; node = NextParent(node)) {
            node->AllMemoryUsage -= bytes;
        }
        if (optional) {
            SetElasticMemoryDemand(bytes);
        }
        return false;
    }

    if (optional && !SkippedDatabase && GetAvailability() < 0) {
        for (TTreeElement* node = leaf; node; node = NextParent(node)) {
            [[maybe_unused]] const auto prevUsage = node->AllMemoryUsage.fetch_sub(bytes);
            Y_DEBUG_ABORT_UNLESS(prevUsage >= bytes);
        }
        SetElasticMemoryDemand(bytes);
        return false;
    }

    if (optional) {
        for (TTreeElement* node = leaf; node; node = NextParent(node)) {
            node->ElasticMemoryUsage += bytes;
        }
        ClearElasticMemoryDemand();
    }

    return true;
}

void TSchedulableMemory::IncreaseUsage(ui64 bytes) {
    for (TTreeElement* parent = GetLeaf(); parent; parent = NextParent(parent)) {
        parent->AllMemoryUsage += bytes;
    }
}

TSchedulableMemory::~TSchedulableMemory() {
    ClearElasticMemoryDemand();
    DecreaseDemand(AllMemoryDemand);
}

void TSchedulableMemory::IncreaseDemand(ui64 bytes) {
    if (!bytes) {
        return;
    }
    GetLeaf()->AllMemoryDemand += bytes;
    AllMemoryDemand += bytes;
}

void TSchedulableMemory::DecreaseDemand(ui64 bytes) {
    if (!bytes) {
        return;
    }
    [[maybe_unused]] const auto prevDemand = AllMemoryDemand.fetch_sub(bytes);
    Y_DEBUG_ABORT_UNLESS(prevDemand >= bytes);
    [[maybe_unused]] const auto prevLeafDemand = GetLeaf()->AllMemoryDemand.fetch_sub(bytes);
    Y_DEBUG_ABORT_UNLESS(prevLeafDemand >= bytes);
}

void TSchedulableMemory::DecreaseUsage(ui64 bytes, bool optional) {
    if (!bytes) {
        return;
    }
    TTreeElement* leaf = GetLeaf();
    for (TTreeElement* parent = leaf; parent; parent = NextParent(parent)) {
        if (optional) {
            [[maybe_unused]] const auto prevElastic = parent->ElasticMemoryUsage.fetch_sub(bytes);
            Y_DEBUG_ABORT_UNLESS(prevElastic >= bytes);
        }
        [[maybe_unused]] const auto prevUsage = parent->AllMemoryUsage.fetch_sub(bytes);
        Y_DEBUG_ABORT_UNLESS(prevUsage >= bytes);
    }
    if (optional || leaf->AllMemoryUsage == 0) {
        ClearElasticMemoryDemand();
    }
}

void TSchedulableMemory::SetElasticMemoryDemand(ui64 bytes) {
    if (!bytes || ElasticMemoryDemand.load(std::memory_order_relaxed) == bytes) {
        return;
    }
    TTreeElement* leaf = GetLeaf();
    leaf->ElasticMemoryDemand.fetch_add(bytes);
    if (const ui64 replaced = ElasticMemoryDemand.exchange(bytes)) {
        [[maybe_unused]] const auto prevLeaf = leaf->ElasticMemoryDemand.fetch_sub(replaced);
        Y_DEBUG_ABORT_UNLESS(prevLeaf >= replaced);
    }
}

void TSchedulableMemory::ClearElasticMemoryDemand() {
    if (!ElasticMemoryDemand.load(std::memory_order_relaxed)) {
        return;
    }
    if (const ui64 claimed = ElasticMemoryDemand.exchange(0)) {
        [[maybe_unused]] const auto prevLeaf = GetLeaf()->ElasticMemoryDemand.fetch_sub(claimed);
        Y_DEBUG_ABORT_UNLESS(prevLeaf >= claimed);
    }
}

i64 TSchedulableMemory::GetAvailability() const {
    // TODO: Once MKQL operators switch elastic allocations to optional = true (and no longer rely on
    // AllMemoryUsage crossing ElasticMemoryFairShare with optional = false to trigger spilling),
    // change availability so already-spent MandatoryMemoryUsage consumes the mandatory reserve
    // (AllMemoryFairShare - ElasticMemoryFairShare) rather than ElasticMemoryFairShare:
    //   Min(CalculateAvailability(node->ElasticMemoryUsage, node->ElasticMemoryFairShare),
    //       CalculateAvailability(node->AllMemoryUsage, node->AllMemoryFairShare))
    const TTreeElement* boundedChild = GetLeaf();
    if (SkippedDatabase) {
        i64 availability = std::numeric_limits<i64>::max();
        for (const TTreeElement* node = boundedChild; node; node = NextParent(node)) {
            availability = Min(availability, CalculateAvailability(
                node->AllMemoryUsage, GetElasticPart(node->AllMemoryFairShare, ElasticMemoryPercent)));
        }
        return availability;
    }

    i64 availability = CalculateAvailability(
        boundedChild->AllMemoryUsage, GetElasticPart(boundedChild->AllMemoryFairShare, ElasticMemoryPercent));
    for (const TTreeElement* node = boundedChild; ; ) {
        const TTreeElement* parent = NextParent(node);
        if (!parent) {
            break;
        }
        const ui64 parentShare = parent->AllMemoryFairShare;
        if (parentShare != NHdrf::Infinity()) {
            const ui64 childUsage = boundedChild->AllMemoryUsage;
            const ui64 parentUsage = parent->AllMemoryUsage;
            const ui64 siblingsUsage = parentUsage > childUsage ? parentUsage - childUsage : 0;
            const ui64 childReachable = parentShare > siblingsUsage ? parentShare - siblingsUsage : 0;
            if (childReachable < boundedChild->AllMemoryFairShare) {
                availability = Min(availability, CalculateAvailability(
                    childUsage, GetElasticPart(childReachable, ElasticMemoryPercent)));
            }
            boundedChild = parent;
        }
        node = parent;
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
