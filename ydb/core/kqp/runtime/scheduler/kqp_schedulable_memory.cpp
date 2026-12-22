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

// Scales a compressed reachable budget proportionally to the leaf pool's Elastic/All share ratio
// so compressed subtrees preserve their mandatory memory cushion without carrying per-query percent state.
ui64 ScaleByElasticRatio(ui64 budget, const TTreeElement* ratioNode, const TTreeElement* fallbackNode) {
    const TTreeElement* source = (ratioNode && ratioNode->AllMemoryFairShare != NHdrf::Infinity())
        ? ratioNode
        : fallbackNode;
    const ui64 allMemoryShare = source ? source->AllMemoryFairShare.load() : NHdrf::Infinity();
    const ui64 elasticMemoryShare = source ? source->ElasticMemoryFairShare.load() : NHdrf::Infinity();
    if (budget == 0 || allMemoryShare == 0 || elasticMemoryShare == 0) {
        return 0;
    }
    if (allMemoryShare == NHdrf::Infinity() || elasticMemoryShare >= allMemoryShare) {
        return budget;
    }
    const long double scaled = static_cast<long double>(budget) * elasticMemoryShare / allMemoryShare;
    return scaled >= static_cast<long double>(budget) ? budget : static_cast<ui64>(scaled);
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

TSchedulableMemory::TSchedulableMemory(const TQueryPtr& query)
    : Leaf(query)
    , DemandLeaf(query.get())
{
    Y_ENSURE(query);
    auto* pool = query->GetParent();
    FindRoot(pool);
    if (dynamic_cast<const TDefaultPool*>(pool)) {
        SkippedDatabase = pool->GetParent();
    }
}

TSchedulableMemory::TSchedulableMemory(const TPoolPtr& pool)
    : Leaf(pool)
    , DemandLeaf(dynamic_cast<TDefaultPool*>(pool.get()))
    , SkippedDatabase(pool ? pool->GetParent() : nullptr)
{
    Y_ENSURE(DemandLeaf, "Pool-level TSchedulableMemory without a query is only allowed for the default pool");
    FindRoot(pool.get());
}

TTreeElement* TSchedulableMemory::NextParent(const TTreeElement* node) const {
    TTreeElement* parent = node->GetParent();
    return parent && parent == SkippedDatabase ? parent->GetParent() : parent;
}

bool TSchedulableMemory::TryIncreaseUsage(ui64 bytes, bool optional, bool trackPendingDemand) {
    if (!bytes) {
        return true;
    }

    TTreeElement* leaf = Leaf.get();
    TTreeElement* failed = nullptr;
    const auto recordOptionalRefusal = [&]() {
        if (optional && trackPendingDemand) {
            SetPendingOptionalDemand(bytes);
        }
    };

    if (optional && !SkippedDatabase) {
        // Check ElasticMemoryFairShare on the leaf's own share and on any ancestor subtree whose
        // nominal share is compressed by sibling overshoot or an unpropagated limit shrink, while
        // keeping compliant subtrees isolated from peers using their own mandatory cushions.
        if (bytes <= static_cast<ui64>(std::numeric_limits<i64>::max()) && GetAvailability() < static_cast<i64>(bytes)) {
            recordOptionalRefusal();
            return false;
        }
        if (!TryIncrease(leaf->AllMemoryUsage, bytes, leaf->ElasticMemoryFairShare)) {
            recordOptionalRefusal();
            return false;
        }
        for (TTreeElement* node = NextParent(leaf); node; node = NextParent(node)) {
            if (!TryIncrease(node->AllMemoryUsage, bytes, node->AllMemoryFairShare)) {
                failed = node;
                break;
            }
        }
    } else {
        for (TTreeElement* node = leaf; node; node = NextParent(node)) {
            const ui64 limit = optional ? node->ElasticMemoryFairShare.load() : node->AllMemoryFairShare.load();
            if (!TryIncrease(node->AllMemoryUsage, bytes, limit)) {
                failed = node;
                break;
            }
        }
    }

    if (failed) {
        for (TTreeElement* node = leaf; node != failed; node = NextParent(node)) {
            node->AllMemoryUsage -= bytes;
        }
        recordOptionalRefusal();
        return false;
    }

    if (optional && !SkippedDatabase && GetAvailability() < 0) {
        for (TTreeElement* node = leaf; node; node = NextParent(node)) {
            [[maybe_unused]] const auto prevUsage = node->AllMemoryUsage.fetch_sub(bytes);
            Y_DEBUG_ABORT_UNLESS(prevUsage >= bytes);
        }
        recordOptionalRefusal();
        return false;
    }

    if (optional && trackPendingDemand) {
        ClearPendingOptionalDemand();
    }

    return true;
}

void TSchedulableMemory::IncreaseUsage(ui64 bytes) {
    for (TTreeElement* parent = Leaf.get(); parent; parent = NextParent(parent)) {
        parent->AllMemoryUsage += bytes;
    }
}

TSchedulableMemory::~TSchedulableMemory() {
    ClearPendingOptionalDemand();
    DecreaseDemand(MemoryDemand);
}

void TSchedulableMemory::IncreaseDemand(ui64 bytes) {
    if (!bytes) {
        return;
    }
    DemandLeaf->MemoryDemand += bytes;
    MemoryDemand += bytes;
}

void TSchedulableMemory::DecreaseDemand(ui64 bytes) {
    if (!bytes) {
        return;
    }
    [[maybe_unused]] const auto prevDemand = MemoryDemand.fetch_sub(bytes);
    Y_DEBUG_ABORT_UNLESS(prevDemand >= bytes);
    [[maybe_unused]] const auto prevLeafDemand = DemandLeaf->MemoryDemand.fetch_sub(bytes);
    Y_DEBUG_ABORT_UNLESS(prevLeafDemand >= bytes);
}

void TSchedulableMemory::DecreaseUsage(ui64 bytes) {
    if (!bytes) {
        return;
    }
    for (TTreeElement* parent = Leaf.get(); parent; parent = NextParent(parent)) {
        [[maybe_unused]] const auto prevUsage = parent->AllMemoryUsage.fetch_sub(bytes);
        Y_DEBUG_ABORT_UNLESS(prevUsage >= bytes);
    }
    if (Leaf->AllMemoryUsage == 0) {
        ClearPendingOptionalDemand();
    }
}

void TSchedulableMemory::IncreasePendingOptionalDemand(ui64 bytes) {
    if (bytes) {
        DemandLeaf->PendingOptionalDemand.fetch_add(bytes);
    }
}

void TSchedulableMemory::DecreasePendingOptionalDemand(ui64 bytes) {
    if (bytes) {
        [[maybe_unused]] const auto prevLeaf = DemandLeaf->PendingOptionalDemand.fetch_sub(bytes);
        Y_DEBUG_ABORT_UNLESS(prevLeaf >= bytes);
    }
}

void TSchedulableMemory::SetPendingOptionalDemand(ui64 bytes) {
    if (!bytes || PendingOptionalDemand.load(std::memory_order_relaxed) == bytes) {
        return;
    }
    IncreasePendingOptionalDemand(bytes);
    DecreasePendingOptionalDemand(PendingOptionalDemand.exchange(bytes));
}

void TSchedulableMemory::ClearPendingOptionalDemand() {
    if (!PendingOptionalDemand.load(std::memory_order_relaxed)) {
        return;
    }
    DecreasePendingOptionalDemand(PendingOptionalDemand.exchange(0));
}

i64 TSchedulableMemory::GetAvailability() const {
    const TTreeElement* boundedChild = Leaf.get();
    if (SkippedDatabase) {
        i64 availability = std::numeric_limits<i64>::max();
        for (const TTreeElement* node = boundedChild; node; node = NextParent(node)) {
            availability = Min(availability, CalculateAvailability(
                node->AllMemoryUsage, node->ElasticMemoryFairShare));
        }
        return availability;
    }

    const TTreeElement* leafPool = boundedChild->GetParent();
    i64 availability = CalculateAvailability(
        boundedChild->AllMemoryUsage, boundedChild->ElasticMemoryFairShare);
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
                const ui64 elasticReachable = ScaleByElasticRatio(childReachable, leafPool, parent);
                availability = Min(availability, CalculateAvailability(childUsage, elasticReachable));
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

TSchedulableMemoryPtr CreateSchedulableMemory(const TQueryPtr& query, const NHdrf::TDatabaseId& databaseId)
{
    if (query) {
        return std::make_shared<TSchedulableMemory>(query);
    }
    if (const auto& scheduler = AppData()->KqpComputeScheduler) {
        return std::make_shared<TSchedulableMemory>(scheduler->GetOrCreateMemoryPool(
            databaseId.empty() ? CanonizePath(AppData()->TenantName) : databaseId,
            NResourcePool::DEFAULT_POOL_ID));
    }
    return nullptr;
}

} // namespace NKikimr::NKqp::NScheduler
