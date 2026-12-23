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
    , SubtreeLeaf(query.get())
{
    Y_ENSURE(query);
    auto* pool = query->GetParent();
    Root = FindRoot(pool);
    if (dynamic_cast<const TDefaultPool*>(pool)) {
        SubtreeLeaf = pool;
        SkippedDatabase = pool->GetParent();
    }
}

TSchedulableMemory::TSchedulableMemory(const TPoolPtr& pool)
    : Leaf(pool)
    , DemandLeaf(dynamic_cast<TDefaultPool*>(pool.get()))
    , SubtreeLeaf(pool.get())
    , SkippedDatabase(pool ? pool->GetParent() : nullptr)
{
    Y_ENSURE(DemandLeaf, "Pool-level TSchedulableMemory without a query is only allowed for the default pool");
    Root = FindRoot(pool.get());
}

TTreeElement* TSchedulableMemory::NextParent(const TTreeElement* node) const {
    TTreeElement* parent = node->GetParent();
    return parent && parent == SkippedDatabase ? parent->GetParent() : parent;
}

ui64 TSchedulableMemory::GetElasticLimit(ui64 budget) const {
    return NHdrf::CalculateElasticMemoryShare(budget, Root->GetMandatoryMemoryReservePercent());
}

bool TSchedulableMemory::TryIncreaseUsage(ui64 bytes, bool optional, bool trackPendingDemand) {
    if (!bytes) {
        return true;
    }

    TTreeElement* leaf = Leaf.get();
    const auto recordOptionalRefusal = [&]() {
        if (optional && trackPendingDemand) {
            SetPendingOptionalDemand(bytes);
        }
    };

    if (optional && bytes <= static_cast<ui64>(std::numeric_limits<i64>::max())
        && GetAvailability() < static_cast<i64>(bytes))
    {
        recordOptionalRefusal();
        return false;
    }

    const ui64 leafShare = leaf->MemoryFairShare;
    if (!TryIncrease(leaf->MemoryUsage, bytes, optional ? GetElasticLimit(leafShare) : leafShare)) {
        recordOptionalRefusal();
        return false;
    }

    TTreeElement* failed = nullptr;
    const TTreeElement* boundedChild = SubtreeLeaf;
    for (TTreeElement* node = NextParent(leaf); node; node = NextParent(node)) {
        const ui64 parentShare = node->MemoryFairShare;
        ui64 limit = parentShare;
        if (optional && parentShare != NHdrf::Infinity()) {
            const ui64 childUsageAfter = boundedChild->MemoryUsage;
            const ui64 childUsageBefore = childUsageAfter > bytes ? childUsageAfter - bytes : 0;
            const ui64 parentUsageBefore = node->MemoryUsage;
            const ui64 siblingsUsage = parentUsageBefore > childUsageBefore
                ? parentUsageBefore - childUsageBefore : 0;
            const ui64 childReachable = parentShare > siblingsUsage
                ? parentShare - siblingsUsage : 0;
            if (childReachable < boundedChild->MemoryFairShare) {
                limit = Min(parentShare, siblingsUsage + GetElasticLimit(childReachable));
            }
        }
        if (!TryIncrease(node->MemoryUsage, bytes, limit)) {
            failed = node;
            break;
        }
        if (parentShare != NHdrf::Infinity()) {
            boundedChild = node;
        }
    }

    if (failed) {
        for (TTreeElement* node = leaf; node != failed; node = NextParent(node)) {
            [[maybe_unused]] const auto prevUsage = node->MemoryUsage.fetch_sub(bytes);
            Y_DEBUG_ABORT_UNLESS(prevUsage >= bytes);
        }
        recordOptionalRefusal();
        return false;
    }

    if (optional && GetAvailability() < 0) {
        for (TTreeElement* node = leaf; node; node = NextParent(node)) {
            [[maybe_unused]] const auto prevUsage = node->MemoryUsage.fetch_sub(bytes);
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
        parent->MemoryUsage += bytes;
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

void TSchedulableMemory::AcquireDemand(ui64 bytes, TSchedulableMemory* donor) {
    if (!bytes) {
        return;
    }
    ui64 transferred = 0;
    if (donor && donor != this && donor->DemandLeaf == DemandLeaf) {
        ui64 donorDemand = donor->MemoryDemand;
        while (donorDemand > 0) {
            const ui64 take = Min(bytes, donorDemand);
            if (donor->MemoryDemand.compare_exchange_weak(donorDemand, donorDemand - take)) {
                transferred = take;
                MemoryDemand += transferred;
                break;
            }
        }
    }
    IncreaseDemand(bytes - transferred);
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
        [[maybe_unused]] const auto prevUsage = parent->MemoryUsage.fetch_sub(bytes);
        Y_DEBUG_ABORT_UNLESS(prevUsage >= bytes);
    }
    if (Leaf->MemoryUsage == 0) {
        ClearPendingOptionalDemand();
    }
}

void TSchedulableMemory::IncreasePendingOptionalDemand(ui64 bytes) {
    if (bytes) {
        DemandLeaf->PendingOptionalDemand += bytes;
    }
}

void TSchedulableMemory::DecreasePendingOptionalDemand(ui64 bytes) {
    if (bytes) {
        [[maybe_unused]] const auto prevLeaf = DemandLeaf->PendingOptionalDemand.fetch_sub(bytes);
        Y_DEBUG_ABORT_UNLESS(prevLeaf >= bytes);
    }
}

void TSchedulableMemory::SetPendingOptionalDemand(ui64 bytes) {
    if (!bytes || PendingOptionalDemand == bytes) {
        return;
    }
    IncreasePendingOptionalDemand(bytes);
    DecreasePendingOptionalDemand(PendingOptionalDemand.exchange(bytes));
}

void TSchedulableMemory::ClearPendingOptionalDemand() {
    if (!PendingOptionalDemand) {
        return;
    }
    DecreasePendingOptionalDemand(PendingOptionalDemand.exchange(0));
}

i64 TSchedulableMemory::GetAvailability() const {
    const TTreeElement* leaf = Leaf.get();
    i64 availability = CalculateAvailability(
        leaf->MemoryUsage, GetElasticLimit(leaf->MemoryFairShare));

    const TTreeElement* boundedChild = SubtreeLeaf;
    for (const TTreeElement* node = boundedChild; ; ) {
        const TTreeElement* parent = NextParent(node);
        if (!parent) {
            break;
        }
        const ui64 parentShare = parent->MemoryFairShare;
        if (parentShare != NHdrf::Infinity()) {
            const ui64 childUsage = boundedChild->MemoryUsage;
            const ui64 parentUsage = parent->MemoryUsage;
            const ui64 siblingsUsage = parentUsage > childUsage ? parentUsage - childUsage : 0;
            const ui64 childReachable = parentShare > siblingsUsage ? parentShare - siblingsUsage : 0;
            if (childReachable < boundedChild->MemoryFairShare) {
                availability = Min(availability, CalculateAvailability(
                    childUsage, GetElasticLimit(childReachable)));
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
