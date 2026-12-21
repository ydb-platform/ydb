#include "snapshot.h"

#include "dynamic.h" // IWYU pragma: keep

#include <iterator>

namespace NKikimr::NKqp::NScheduler::NHdrf::NSnapshot {

namespace {

constexpr ui64 MicroCoresPerCore = 1'000'000;

ui64 CeilToCpu(ui64 microCores) {
    return (microCores + MicroCoresPerCore - 1) / MicroCoresPerCore;
}

template <class T>
const TId& GetOriginId(const std::shared_ptr<T>& origin) {
    Y_ENSURE(origin, "Snapshot origin is required");
    return origin->GetId();
}

} // namespace

///////////////////////////////////////////////////////////////////////////////
// TTreeElement
///////////////////////////////////////////////////////////////////////////////

TTreeElement::TTreeElement(const std::shared_ptr<NDynamic::TTreeElement>& origin, const TStaticAttributes& attrs)
    : TTreeElementBase(GetOriginId(origin))
    , TStaticAttributes(attrs)
    , Origin(origin)
{
    AllMemoryUsage = origin->AllMemoryUsage;
    ElasticMemoryUsage = Min<ui64>(origin->ElasticMemoryUsage, AllMemoryUsage);
    MandatoryMemoryUsage = AllMemoryUsage - ElasticMemoryUsage;
}

void TTreeElement::AccountSnapshotDuration(TDuration period) {
    ForEachChild<TTreeElement>([&](TTreeElement* child, size_t) {
        child->AccountSnapshotDuration(period);
    });
}

ui64 TTreeElement::GetChildrenCpuGuarantee() const {
    ui64 reserved = 0;
    ForEachChild<TTreeElement>([&](const TTreeElement* child, size_t) {
        const auto guarantee = child->GetCpuGuarantee();
        reserved = guarantee > Infinity() - reserved ? Infinity() : reserved + guarantee;
    });
    return reserved;
}

void TTreeElement::UpdateCpuBottomUp(ui64 totalCpuLimit, TDuration) {
    CpuLimit = Min<ui64>(GetCpuLimit(), totalCpuLimit);

    CpuMaxDemand = Min<ui64>(CpuMaxDemand, GetCpuLimit());

    CpuActualDemand = Min<ui64>(CeilToCpu(PreciseCpuActualDemand), GetCpuLimit());
    PreciseCpuActualDemand = Min<ui64>(PreciseCpuActualDemand, CpuActualDemand * MicroCoresPerCore);

    // Nothing is reserved beyond CpuActualDemand - an idle guarantee is left to the others.
    CpuGuarantee = Min<ui64>(GetCpuGuarantee(), CpuActualDemand);
}

ui64 TTreeElement::UpdateMemoryBottomUp(double) {
    AllMemoryDemand = Min<ui64>(AllMemoryDemand, GetMemoryLimit());
    ElasticMemoryDemand = Min<ui64>(ElasticMemoryDemand, GetMemoryLimit());
    return AllMemoryDemand;
}

namespace {

// Progressive filling: the fair-share is split proportionally to the weights, but a child is never
// given more than its unsatisfied demand - a child whose whole demand fits into its proportion takes
// exactly the demand, and what it leaves behind is split among the rest on the next round.
// Every round satisfies at least one child, so there are at most as many rounds as children.
// Returns the fair-share which is left undistributed.
template <ui64 TTreeElement::*Share = &TTreeElement::CpuFairShare>
ui64 FillDemand(const std::vector<TTreeElement*>& children, std::vector<ui64>& unsatisfiedDemand, ui64 leftFairShare) {
    for (bool satisfied = true; satisfied && leftFairShare > 0; ) {
        satisfied = false;

        // Recalculated on every round on purpose: subtracting the weight of a satisfied child would
        // accumulate a floating point error and could leave a bogus non-zero total behind.
        double totalWeight = 0;
        for (size_t i = 0; i < children.size(); ++i) {
            if (unsatisfiedDemand.at(i) > 0) {
                totalWeight += children.at(i)->GetWeight();
            }
        }

        if (totalWeight <= 0) {
            break; // nobody is asking for more
        }

        for (size_t i = 0; i < children.size(); ++i) {
            // The proportion of the child is (weight * leftFairShare / totalWeight) - compared
            // against the demand without the division to keep the check exact.
            if (unsatisfiedDemand.at(i) > 0 &&
                children.at(i)->GetWeight() * leftFairShare >= unsatisfiedDemand.at(i) * totalWeight)
            {
                const ui64 share = Min(unsatisfiedDemand.at(i), leftFairShare);
                children.at(i)->*Share += share;
                leftFairShare -= share;
                unsatisfiedDemand.at(i) = 0;
                satisfied = true;
            }
        }

        if (!satisfied) {
            // Give everyone the whole part of their proportion. The fractional part is carried
            // across snapshots and an extra slot costs one unit of balance.
            // Every child here demands more than its proportion, so an extra CPU never exceeds its demand.
            std::vector<std::pair<double, size_t>> roundingCandidates;
            ui64 given = 0;
            for (size_t i = 0; i < children.size(); ++i) {
                if (unsatisfiedDemand.at(i) > 0) {
                    auto& child = *children.at(i);
                    const double proportion = child.GetWeight() * leftFairShare / totalWeight;
                    const ui64 cap = Min(unsatisfiedDemand.at(i), leftFairShare - given);
                    const ui64 share = proportion >= cap ? cap : static_cast<ui64>(proportion);
                    child.*Share += share;
                    unsatisfiedDemand.at(i) -= share;
                    given += share;
                    if (const double remainder = proportion - share; remainder > 0) {
                        double remains = remainder;
                        if constexpr (Share == &TTreeElement::CpuFairShare) {
                            if (const auto origin = child.Origin.lock()) {
                                origin->CpuRemains += remainder;
                                remains = origin->CpuRemains;
                            }
                        }
                        roundingCandidates.emplace_back(remains, i);
                    }
                }
            }
            leftFairShare -= given;

            // Pool ID breaks exact ties, but the winner's balance goes down for the next snapshot.
            std::ranges::stable_sort(roundingCandidates, [](const auto& left, const auto& right) {
                return left.first > right.first;
            });
            for (const auto& [_, i] : roundingCandidates) {
                if (leftFairShare == 0) {
                    break;
                }
                if (unsatisfiedDemand.at(i) > 0) {
                    ++(children.at(i)->*Share);
                    if constexpr (Share == &TTreeElement::CpuFairShare) {
                        if (const auto origin = children.at(i)->Origin.lock()) {
                            origin->CpuRemains -= 1;
                        }
                    }
                    --unsatisfiedDemand.at(i);
                    --leftFairShare;
                }
            }
        }
    }

    return leftFairShare;
}

template <ui64 TTreeElement::*Share>
void DistributeMemoryBudget(const std::vector<TTreeElement*>& children, ui64 budget, double reservePercent = 0) {
    std::vector<ui64> unsatisfiedDemand;
    unsatisfiedDemand.reserve(children.size());
    for (auto* child : children) {
        child->*Share = 0;
        const ui64 cap = Min(child->GetMemoryLimit(), budget);
        const ui64 demand = InflateDemandForMandatoryReserve(child->AllMemoryDemand, reservePercent);
        unsatisfiedDemand.push_back(Min(demand, cap));
    }
    // 1st pass: satisfy declared and live memory demand first.
    ui64 left = FillDemand<Share>(children, unsatisfiedDemand, budget);
    if (left) {
        // 2nd pass: give headroom to active consumers first so idle nodes don't lock up free memory.
        for (size_t i = 0; i < children.size(); ++i) {
            const auto* child = children[i];
            const ui64 cap = Min(child->GetMemoryLimit(), budget);
            unsatisfiedDemand[i] = child->HasActiveMemoryConsumer
                ? Min(cap - child->*Share, left)
                : 0;
        }
        left = FillDemand<Share>(children, unsatisfiedDemand, left);
    }
    if (left) {
        // 3rd pass: split any leftover budget across remaining children up to each child's limit.
        for (size_t i = 0; i < children.size(); ++i) {
            const auto* child = children[i];
            const ui64 cap = Min(child->GetMemoryLimit(), budget);
            unsatisfiedDemand[i] = Min(cap - child->*Share, left);
        }
        FillDemand<Share>(children, unsatisfiedDemand, left);
    }
}

ui64 CalculateColdStartShare(ui64 startBudget, ui64 limit, double weight, double activeWeightSum) {
    if (limit == 0 || startBudget == 0) {
        return 0;
    }
    if (startBudget == Infinity()) {
        return limit;
    }
    const ui64 cap = Min(limit, startBudget);
    const long double raw = static_cast<long double>(startBudget) * weight / (activeWeightSum + weight);
    const ui64 share = raw >= static_cast<long double>(cap) ? cap : static_cast<ui64>(raw);
    return Max<ui64>(share, 1);
}

} // namespace

void TTreeElement::DistributeFairShare() {
    const ui64 totalGuaranteedShare = GetChildrenCpuGuarantee();

    // The guarantees overflow CpuFairShare (e.g. of the databases, which are not validated) - split it by them.
    if (totalGuaranteedShare >= CpuFairShare) {
        ForEachChild<TTreeElement>([&](TTreeElement* child, size_t) {
            // TODO: distribute the resources lost cause of integer division.
            child->CpuFairShare = totalGuaranteedShare > 0 ? child->GetCpuGuarantee() * CpuFairShare / totalGuaranteedShare : 0;
        });
        return;
    }

    std::vector<TTreeElement*> children(ChildrenSize());
    std::vector<ui64> unsatisfiedDemand(ChildrenSize());

    // 1st pass: give CpuGuarantee, then split the rest by CpuActualDemand - the contested CPU goes to those who really want it.
    ForEachChild<TTreeElement>([&](TTreeElement* child, size_t i) {
        Y_ASSERT(child->CpuMaxDemand >= child->CpuActualDemand);
        Y_ASSERT(child->CpuActualDemand >= child->GetCpuGuarantee());
        children.at(i) = child;
        child->CpuFairShare = child->GetCpuGuarantee();
        unsatisfiedDemand.at(i) = child->CpuActualDemand - child->GetCpuGuarantee();
    });

    const auto leftFairShare = FillDemand(children, unsatisfiedDemand, CpuFairShare - totalGuaranteedShare);

    // 2nd pass: give leftFairShare as a headroom up to CpuMaxDemand - to grow before the next snapshot.
    for (size_t i = 0; i < children.size(); ++i) {
        unsatisfiedDemand.at(i) = children.at(i)->CpuMaxDemand - children.at(i)->CpuFairShare;
    }

    if (const ui64 idle = FillDemand(children, unsatisfiedDemand, leftFairShare)) {
        // 3rd pass: all demand fits. Split the idle CPU by weight up to each child's
        // limit so new work can start without waiting for the next snapshot.
        for (size_t i = 0; i < children.size(); ++i) {
            const auto* child = children.at(i);
            unsatisfiedDemand.at(i) = dynamic_cast<const TDefaultPool*>(child)
                ? 0 : child->GetCpuLimit() - child->CpuFairShare;
        }
        FillDemand(children, unsatisfiedDemand, idle);
    }
}

void TTreeElement::UpdateMemoryTopDown(double reservePercent) {
    PrepareMemoryFairShare(reservePercent);
    PublishMemoryFairShare();
    if (!IsPool()) {
        return;
    }

    DistributeMemoryFairShare(reservePercent);
    ForEachChild<TTreeElement>([&](TTreeElement* child, size_t) {
        child->UpdateMemoryTopDown(reservePercent);
    });
}

void TTreeElement::PublishMemoryFairShare() {
    if (const auto origin = Origin.lock()) {
        // *MemoryStartShare equals *MemoryFairShare when positive and holds the weighted cold-start share otherwise.
        origin->AllMemoryFairShare = AllMemoryStartShare;
        origin->ElasticMemoryFairShare = ElasticMemoryStartShare;
    }
}

void TTreeElement::DistributeMemoryFairShare(double) {
    std::vector<TTreeElement*> children;
    ForEachChild<TPool>([&](TPool* pool, size_t) {
        if (!dynamic_cast<const TDefaultPool*>(pool)) {
            children.push_back(pool);
        }
    });

    if (children.empty()) {
        return;
    }
    if (AllMemoryFairShare == Infinity()) {
        for (auto* child : children) {
            child->AllMemoryFairShare = child->GetMemoryLimit();
            child->AllMemoryStartShare = child->AllMemoryFairShare;
            child->ElasticMemoryFairShare = child->AllMemoryFairShare;
            child->ElasticMemoryStartShare = child->AllMemoryStartShare;
        }
        return;
    }

    DistributeMemoryBudget<&TTreeElement::AllMemoryFairShare>(children, AllMemoryFairShare);

    // Precompute a weighted cold-start share for children left with AllMemoryFairShare == 0
    // (idle or out-demanded) so newly arriving queries can start before the next snapshot
    // while still respecting weights and configured MemoryLimit.
    const ui64 allMemoryStartBudget = AllMemoryFairShare > 0 ? AllMemoryFairShare : AllMemoryStartShare;
    double activeWeightSum = 0;
    for (const auto* child : children) {
        if (child->AllMemoryFairShare > 0) {
            activeWeightSum += child->GetWeight();
        }
    }
    for (auto* child : children) {
        child->AllMemoryStartShare = child->AllMemoryFairShare > 0
            ? child->AllMemoryFairShare
            : CalculateColdStartShare(allMemoryStartBudget, child->GetMemoryLimit(), child->GetWeight(), activeWeightSum);
        child->ElasticMemoryFairShare = child->AllMemoryFairShare;
        child->ElasticMemoryStartShare = child->AllMemoryStartShare;
    }
}

void TTreeElement::UpdateCpuTopDown() {
    // At this moment we know own fair-share. Need to calibrate children.

    if (!IsPool()) {
        return;
    }

    // Fair-share variant (when children are pools and databases)
    if (!IsLeaf()) {
        DistributeFairShare();

        ForEachChild<TTreeElement>([&](TTreeElement* child, size_t) {
            child->UpdateCpuTopDown();
        });
    }
    // All-equal variant (when children are queries)
    // TODO: it's workaround mode - the queries should get their own fair-share in the future.
    else {
        ForEachChild<TQuery>([&](TQuery* query, size_t) {
            if (query->CpuMaxDemand > 0) {
                query->CpuFairShare = CpuFairShare;
            }
        });
    }
}

void TTreeElement::PublishQuerySnapshots(TQueriesToResume& queriesToResume) {
    if (!IsPool()) {
        return;
    }
    if (!IsLeaf()) {
        ForEachChild<TTreeElement>([&](TTreeElement* child, size_t) {
            child->PublishQuerySnapshots(queriesToResume);
        });
        return;
    }
    ForEachChild<TQuery>([&](TQuery* query, size_t) {
        if (auto origin = query->PublishSnapshot()) {
            queriesToResume.emplace_back(std::move(origin), query->CpuFairShare);
        }
    });
}

///////////////////////////////////////////////////////////////////////////////
// TQuery
///////////////////////////////////////////////////////////////////////////////

TQuery::TQuery(const NDynamic::TQueryPtr& origin)
    : NHdrf::TTreeElementBase<ETreeType::SNAPSHOT>(GetOriginId(origin))
    , TTreeElement(origin)
    , NHdrf::TQuery<ETreeType::SNAPSHOT>(std::get<TQueryId>(origin->GetId()))
{
}

NDynamic::TQueryPtr TQuery::GetOrigin() const {
    return std::static_pointer_cast<NDynamic::TQuery>(Origin.lock());
}

bool TQuery::IsClosing() const {
    const auto origin = GetOrigin();
    return !origin || origin->IsClosing();
}

NDynamic::TQueryPtr TQuery::PublishSnapshot() {
    if (auto origin = GetOrigin()) {
        const auto previous = origin->SetSnapshot(shared_from_this());
        if (CpuFairShare > 0 && previous && previous->CpuFairShare == 0) {
            return origin;
        }
    }
    return {};
}

void TQuery::UpdateCpuBottomUp(ui64 totalCpuLimit, TDuration period) {
    RawCpuActualDemand = CalculateRawCpuActualDemand(period);

    // The actual demand grows immediately, but falls only when it stays low for two snapshots in a row: otherwise
    // a query which just paused between the bursts of work would lose its share on every other snapshot.
    // It's smoothed only here, and summed up above - so that the actual demand of every element is the sum of its children's.
    PreciseCpuActualDemand = Max(RawCpuActualDemand, PrevRawCpuActualDemand);

    // Every task is able to use at most one CPU - and the departed tasks don't want anything anymore.
    PreciseCpuActualDemand = Min<ui64>(PreciseCpuActualDemand, CpuMaxDemand * MicroCoresPerCore);

    TTreeElement::UpdateCpuBottomUp(totalCpuLimit, period);
}

ui64 TQuery::UpdateMemoryBottomUp(double reservePercent) {
    if (IsClosing()) {
        AllMemoryDemand = AllMemoryUsage;
        ElasticMemoryDemand = ElasticMemoryUsage;
        HasActiveMemoryConsumer = false;
    } else {
        ElasticMemoryDemand = ElasticMemoryUsage + Min(ElasticMemoryDemand, Infinity() - ElasticMemoryUsage);
        const ui64 liveAllMemoryDemand = MandatoryMemoryUsage + Min(ElasticMemoryDemand, Infinity() - MandatoryMemoryUsage);
        AllMemoryDemand = Max(AllMemoryDemand, liveAllMemoryDemand);
        HasActiveMemoryConsumer = GetMemoryLimit() > 0;
    }
    const ui64 unclampedAllMemoryDemand = GetMemoryLimit() > 0 ? AllMemoryDemand : 0;

    TTreeElement::UpdateMemoryBottomUp(reservePercent);
    return unclampedAllMemoryDemand;
}

ui64 TQuery::CalculateRawCpuActualDemand(TDuration period) const {
    // The actual demand is the time the tasks wanted CPU - running or being throttled.
    // The tasks parked on external waits (e.g. network) want nothing and don't contribute.
    ui64 actualDemand = (CpuUsage + CpuThrottle) * MicroCoresPerCore;
    if (period) {
        actualDemand = Max<ui64>(actualDemand, (CpuBurstUsage + CpuBurstThrottle) * MicroCoresPerCore / period.MicroSeconds());
    }

    return actualDemand;
}

///////////////////////////////////////////////////////////////////////////////
// TPool
///////////////////////////////////////////////////////////////////////////////

TPool::TPool(const NDynamic::TPoolPtr& origin, const std::optional<TPoolCounters>& counters, const NStatic::TPoolPtr& pool)
    : NHdrf::TTreeElementBase<ETreeType::SNAPSHOT>(GetOriginId(origin))
    , TTreeElement(origin, pool ? static_cast<const TStaticAttributes&>(*pool) : TStaticAttributes{})
    , NHdrf::TPool<ETreeType::SNAPSHOT>(std::get<TPoolId>(origin->GetId()))
    , StaticPool(pool)
{
    Counters = counters;
}

bool TPool::ResumeOne(NDynamic::TQuery* preferred) const {
    const auto pool = std::static_pointer_cast<NDynamic::TPool>(Origin.lock());
    if (!pool || !pool->CpuThrottle || pool->CpuUsage >= CpuFairShare) {
        return false;
    }

    // Visit the releaser's branch first, so nearer siblings get the first chance.
    NDynamic::TTreeElement* own = preferred;
    while (own && own->GetParent() != pool.get()) {
        own = own->GetParent();
    }
    if (own && own == preferred) {
        if (preferred->ResumeTasks(1)) {
            return true;
        }
    } else if (own && !IsLeaf()) {
        const auto child = std::static_pointer_cast<TPool>(GetPool(std::get<TPoolId>(own->GetId())));
        if (child && child->Origin.lock().get() == own && child->ResumeOne(preferred)) {
            return true;
        }
    }

    const auto& children = GetChildren();
    if (children.empty()) {
        return false;
    }
    const size_t start = pool->NextWakeChild.fetch_add(1, std::memory_order_relaxed) % children.size();
    auto it = std::next(children.begin(), start);
    for (size_t left = children.size(); left; --left) {
        const auto& child = dynamic_cast<const TTreeElement&>(**it);
        if (auto live = child.Origin.lock(); live && live.get() != own) {
            if (auto* query = dynamic_cast<NDynamic::TQuery*>(live.get())) {
                if (query->ResumeTasks(1)) {
                    return true;
                }
            } else if (static_cast<const TPool&>(child).ResumeOne()) {
                return true;
            }
        }
        if (++it == children.end()) {
            it = children.begin();
        }
    }
    return false;
}

void TPool::AccountSnapshotDuration(TDuration period) {
    if (Counters) {
        const auto fairShare = CpuFairShare * period.MicroSeconds();

        Counters->Demand->Set(CpuMaxDemand * 1'000'000);
        Counters->FairShare->Add(fairShare);
        Counters->ActualDemand->Add(CpuActualDemand * period.MicroSeconds());
        Counters->EffectiveGuarantee->Add(GetCpuGuarantee() * period.MicroSeconds());

        const auto wanted = CpuBurstUsage + CpuBurstThrottle;
        float adjustedSatisfaction = 1.0; // nothing was wanted - so nothing is missing
        if (wanted > 0) {
            if (auto adjustedFairShare = std::min(fairShare, wanted)) {
                adjustedSatisfaction = CpuBurstUsage / (float)adjustedFairShare;
            } else if (CpuBurstUsage == 0) {
                adjustedSatisfaction = 0.0; // wanted but got no fair-share at all - starving
            }
        }
        Counters->AdjustedSatisfaction->Add(adjustedSatisfaction * period.MicroSeconds());

        Counters->MemoryDemand->Set(AllMemoryDemand);
        Counters->MemoryFairShare->Set(AllMemoryFairShare);
    }
    TTreeElement::AccountSnapshotDuration(period);
}

void TPool::UpdateCpuBottomUp(ui64 totalCpuLimit, TDuration period) {
    CpuMaxDemand = 0;
    PreciseCpuActualDemand = 0;
    CpuBurstUsage = 0;
    CpuBurstThrottle = 0;
    ForEachChild<TTreeElement>([&](TTreeElement* child, size_t) {
        child->UpdateCpuBottomUp(totalCpuLimit, period);
        CpuMaxDemand += child->CpuMaxDemand;
        PreciseCpuActualDemand += child->PreciseCpuActualDemand;
        CpuBurstUsage += child->CpuBurstUsage;
        CpuBurstThrottle += child->CpuBurstThrottle;
    });

    if (CpuMaxDemand > 0) {
        PreciseCpuActualDemand = Max<ui64>(PreciseCpuActualDemand, MicroCoresPerCore);
    }

    // The guarantee is configured for the leaves, an intermediate element reserves what its children reserve.
    if (!IsLeaf()) {
        CpuGuarantee = GetChildrenCpuGuarantee();
    }

    TTreeElement::UpdateCpuBottomUp(totalCpuLimit, period);
}

ui64 TPool::UpdateMemoryBottomUp(double reservePercent) {
    ui64 childrenAllMemoryDemand = 0;
    ui64 childrenElasticMemoryDemand = 0;
    ui64 unclampedAllMemoryDemand = 0;
    bool hasActiveMemoryChild = false;
    const double childReservePercent = IsLeaf() && !dynamic_cast<const TDefaultPool*>(this) ? reservePercent : 0;
    ForEachChild<TTreeElement>([&](TTreeElement* child, size_t) {
        const ui64 childUnclampedAllMemoryDemand = child->UpdateMemoryBottomUp(reservePercent);
        unclampedAllMemoryDemand += Min(childUnclampedAllMemoryDemand, Infinity() - unclampedAllMemoryDemand);
        if (!dynamic_cast<const TDefaultPool*>(child)) {
            const auto* query = dynamic_cast<const TQuery*>(child);
            const ui64 childDemand = query && !query->IsClosing()
                ? InflateDemandForMandatoryReserve(child->AllMemoryDemand, childReservePercent)
                : child->AllMemoryDemand;
            childrenAllMemoryDemand += Min(childDemand, Infinity() - childrenAllMemoryDemand);
            childrenElasticMemoryDemand += Min(child->ElasticMemoryDemand, Infinity() - childrenElasticMemoryDemand);
            hasActiveMemoryChild |= child->HasActiveMemoryConsumer;
        }
    });
    AllMemoryDemand = childrenAllMemoryDemand;
    ElasticMemoryDemand = childrenElasticMemoryDemand;
    HasActiveMemoryConsumer = hasActiveMemoryChild && GetMemoryLimit() > 0;

    TTreeElement::UpdateMemoryBottomUp(reservePercent);
    return unclampedAllMemoryDemand;
}

void TPool::PrepareMemoryFairShare(double reservePercent) {
    if (!IsLeaf() || IsRoot()) {
        return;
    }
    ElasticMemoryFairShare = CalculateElasticMemoryShare(AllMemoryFairShare, reservePercent);
    ElasticMemoryStartShare = CalculateElasticMemoryShare(AllMemoryStartShare, reservePercent);
}

void TPool::DistributeMemoryFairShare(double reservePercent) {
    if (!IsLeaf()) {
        TTreeElement::DistributeMemoryFairShare(reservePercent);
        return;
    }

    std::vector<TTreeElement*> children;
    ui64 closingAllMemoryUsage = 0;
    ForEachChild<TQuery>([&](TQuery* query, size_t) {
        if (query->IsClosing()) {
            closingAllMemoryUsage += Min(query->AllMemoryUsage, Infinity() - closingAllMemoryUsage);
        } else {
            children.push_back(query);
        }
    });

    if (children.empty()) {
        return;
    }
    if (AllMemoryFairShare == Infinity()) {
        for (auto* child : children) {
            child->AllMemoryFairShare = child->GetMemoryLimit();
            child->AllMemoryStartShare = child->AllMemoryFairShare;
            child->ElasticMemoryFairShare = CalculateElasticMemoryShare(child->AllMemoryFairShare, reservePercent);
            child->ElasticMemoryStartShare = child->ElasticMemoryFairShare;
        }
        return;
    }

    // Reserve memory still held by closing queries before splitting the remaining leaf-pool budget
    // among live child queries.
    const ui64 distributableAllMemoryShare = AllMemoryFairShare - Min(closingAllMemoryUsage, AllMemoryFairShare);
    DistributeMemoryBudget<&TTreeElement::AllMemoryFairShare>(children, distributableAllMemoryShare, reservePercent);

    ui64 allMemoryStartBudget = AllMemoryFairShare > 0 ? distributableAllMemoryShare : AllMemoryStartShare;
    if (AllMemoryFairShare == 0 && allMemoryStartBudget != Infinity()) {
        allMemoryStartBudget -= Min(closingAllMemoryUsage, allMemoryStartBudget);
    }
    double activeWeightSum = 0;
    for (const auto* child : children) {
        if (child->AllMemoryFairShare > 0) {
            activeWeightSum += child->GetWeight();
        }
    }
    for (auto* child : children) {
        child->AllMemoryStartShare = child->AllMemoryFairShare > 0
            ? child->AllMemoryFairShare
            : CalculateColdStartShare(allMemoryStartBudget, child->GetMemoryLimit(), child->GetWeight(), activeWeightSum);
        child->ElasticMemoryFairShare = CalculateElasticMemoryShare(child->AllMemoryFairShare, reservePercent);
        child->ElasticMemoryStartShare = CalculateElasticMemoryShare(child->AllMemoryStartShare, reservePercent);
    }
}

///////////////////////////////////////////////////////////////////////////////
// TDefaultPool
///////////////////////////////////////////////////////////////////////////////

TDefaultPool::TDefaultPool(const NDynamic::TPoolPtr& origin, const std::optional<TPoolCounters>& counters, const NStatic::TPoolPtr& pool)
    : NHdrf::TTreeElementBase<ETreeType::SNAPSHOT>(GetOriginId(origin))
    , TPool(origin, counters, pool)
{
}

ui64 TDefaultPool::UpdateMemoryBottomUp(double reservePercent) {
    const ui64 poolAllMemoryDemand = AllMemoryDemand;
    const ui64 poolElasticMemoryDemand = ElasticMemoryDemand;
    ui64 childrenAllMemoryUsage = 0;
    ui64 childrenElasticMemoryUsage = 0;
    ForEachChild<TQuery>([&](const TQuery* query, size_t) {
        childrenAllMemoryUsage += Min(query->AllMemoryUsage, Infinity() - childrenAllMemoryUsage);
        childrenElasticMemoryUsage += Min(query->ElasticMemoryUsage, Infinity() - childrenElasticMemoryUsage);
    });
    const ui64 directAllMemoryUsage = AllMemoryUsage > childrenAllMemoryUsage
        ? AllMemoryUsage - childrenAllMemoryUsage : 0;
    const ui64 directElasticMemoryUsage = ElasticMemoryUsage > childrenElasticMemoryUsage
        ? Min(ElasticMemoryUsage - childrenElasticMemoryUsage, directAllMemoryUsage) : 0;
    const ui64 directMandatoryMemoryUsage = directAllMemoryUsage - directElasticMemoryUsage;
    const ui64 directElasticMemoryDemand = directElasticMemoryUsage
        + Min(poolElasticMemoryDemand, Infinity() - directElasticMemoryUsage);
    const ui64 directLiveAllMemoryDemand = directMandatoryMemoryUsage
        + Min(directElasticMemoryDemand, Infinity() - directMandatoryMemoryUsage);
    const ui64 directAllMemoryDemand = Max(poolAllMemoryDemand, directLiveAllMemoryDemand);

    const ui64 childrenAllMemoryDemand = TPool::UpdateMemoryBottomUp(reservePercent);
    ElasticMemoryDemand += Min(directElasticMemoryDemand, Infinity() - ElasticMemoryDemand);
    AllMemoryDemand = directAllMemoryDemand + Min(childrenAllMemoryDemand, Infinity() - directAllMemoryDemand);
    return AllMemoryDemand;
}

void TDefaultPool::DistributeMemoryFairShare(double) {
    // Queries in the default pool are not isolated from each other by memory - each is limited
    // only by the node budget already stored in AllMemoryFairShare / ElasticMemoryFairShare.
    ForEachChild<TQuery>([&](TQuery* query, size_t) {
        if (!query->IsClosing() && query->GetMemoryLimit() > 0) {
            query->AllMemoryFairShare = AllMemoryFairShare;
            query->AllMemoryStartShare = AllMemoryFairShare;
            query->ElasticMemoryFairShare = ElasticMemoryFairShare;
            query->ElasticMemoryStartShare = ElasticMemoryFairShare;
        }
    });
}

///////////////////////////////////////////////////////////////////////////////
// TDatabase
///////////////////////////////////////////////////////////////////////////////

TDatabase::TDatabase(const NDynamic::TPoolPtr& origin, const NStatic::TPoolPtr& pool)
    : NHdrf::TTreeElementBase<ETreeType::SNAPSHOT>(GetOriginId(origin))
    , TPool(origin, {}, pool)
{
}

///////////////////////////////////////////////////////////////////////////////
// TRoot
///////////////////////////////////////////////////////////////////////////////

TRoot::TRoot(const NDynamic::TPoolPtr& origin, const NStatic::TRootPtr& tree, TMonotonic timestamp)
    : NHdrf::TTreeElementBase<ETreeType::SNAPSHOT>(GetOriginId(origin))
    , TPool(origin, {}, tree)
    , Timestamp(timestamp)
    , StaticTree(tree)
    , TotalCpuLimit(tree->TotalCpuLimit)
    , TotalMemoryLimit(tree->TotalMemoryLimit)
{
}

void TRoot::AddDatabase(const TDatabasePtr& database) {
    AddPool(database);
}

void TRoot::RemoveDatabase(const TDatabaseId& databaseId) {
    RemovePool(databaseId);
}

TDatabasePtr TRoot::GetDatabase(const TDatabaseId& databaseId) const {
    return std::static_pointer_cast<TDatabase>(GetPool(databaseId));
}

TQueriesToResume TRoot::Update(const TRootPtr& previous) {
    const auto period = previous && Timestamp > previous->Timestamp ? Timestamp - previous->Timestamp : TDuration::Zero();

    UpdateCpuBottomUp(TotalCpuLimit, period);
    // Only a finite effective limit tells us how much idle CPU is available.
    CpuFairShare = GetCpuLimit() == Infinity() ? ui64(CpuMaxDemand) : GetCpuLimit();
    UpdateCpuTopDown();

    const double reservePercent = StaticTree ? StaticTree->MandatoryMemoryReservePercent : 0;
    TotalMemoryDemand = UpdateMemoryBottomUp(reservePercent);

    // Default pools use the node budget but do not compete for a named pool's share.
    const ui64 allMemoryLimit = Min<ui64>(GetMemoryLimit(), TotalMemoryLimit);
    const ui64 elasticMemoryLimit = CalculateElasticMemoryShare(allMemoryLimit, reservePercent);
    ui64 defaultPoolsUsage = 0;
    ForEachChild<TDatabase>([&](TDatabase* database, size_t) {
        database->ForEachChild<TPool>([&](TPool* pool, size_t) {
            if (dynamic_cast<TDefaultPool*>(pool)) {
                pool->AllMemoryFairShare = allMemoryLimit;
                pool->AllMemoryStartShare = allMemoryLimit;
                pool->ElasticMemoryFairShare = elasticMemoryLimit;
                pool->ElasticMemoryStartShare = elasticMemoryLimit;
                defaultPoolsUsage += Min(pool->AllMemoryUsage, Infinity() - defaultPoolsUsage);
            }
        });
    });

    AllMemoryFairShare = allMemoryLimit == Infinity() ? Infinity() : allMemoryLimit - Min(allMemoryLimit, defaultPoolsUsage);
    AllMemoryStartShare = AllMemoryFairShare;
    ElasticMemoryFairShare = AllMemoryFairShare;
    ElasticMemoryStartShare = AllMemoryStartShare;
    UpdateMemoryTopDown(reservePercent);

    TQueriesToResume queriesToResume;
    PublishQuerySnapshots(queriesToResume);

    if (period) {
        AccountSnapshotDuration(period);
    }
    return queriesToResume;
}

} // namespace NKikimr::NKqp::NScheduler::NHdrf::NSnapshot
