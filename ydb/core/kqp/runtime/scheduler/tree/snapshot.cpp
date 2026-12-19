#include "snapshot.h"

#include "dynamic.h" // IWYU pragma: keep

namespace NKikimr::NKqp::NScheduler::NHdrf::NSnapshot {

///////////////////////////////////////////////////////////////////////////////
// TTreeElement
///////////////////////////////////////////////////////////////////////////////

TPool* TTreeElement::GetParent() const {
    return dynamic_cast<TPool*>(Parent);
}

void TTreeElement::AccountSnapshotDuration(const TDuration& period) {
    ForEachChild<TTreeElement>([&](TTreeElement* child, size_t) {
        child->AccountSnapshotDuration(period);
    });
}

void TTreeElement::UpdateBottomUp(ui64 totalLimit) {
    TotalLimit = totalLimit;
    CpuLimit = Min<ui64>(GetCpuLimit(), TotalLimit);

    if (IsPool()) {
        CpuDemand = 0;
        CpuUsage = 0;
        CpuBurstUsage = 0;
        CpuBurstThrottle = 0;
        ReadBurstUsage = 0;
        ForEachChild<TTreeElement>([&](TTreeElement* child, size_t) {
            child->UpdateBottomUp(totalLimit);
            CpuDemand += child->CpuDemand;
            CpuUsage += child->CpuUsage;
            CpuBurstUsage += child->CpuBurstUsage;
            CpuBurstThrottle += child->CpuBurstThrottle;
            ReadBurstUsage += child->ReadBurstUsage;
        });
    }

    CpuDemand = Min<ui64>(CpuDemand, GetCpuLimit());
    CpuGuarantee = Min<ui64>(GetCpuGuarantee(), CpuDemand);
}

void TTreeElement::UpdateTopDown(ELeafFairShare fairShareMode, const TPool* previous, TQueriesToResume& queriesToResume) {
    if (IsRoot()) {
        FairShare = CpuDemand;
    }

    // At this moment we know own fair-share. Need to calibrate children.

    if (FairShare) {
        Satisfaction = CpuUsage / float(FairShare);
    }

    if (!IsPool()) {
        return;
    }

    // Fair-share variant (when children are pools and databases)
    if (!IsLeaf()) {
        double totalWeightedDemand = 0;
        ForEachChild<TPool>([&](TPool* child, size_t) {
            totalWeightedDemand += child->GetWeight() * child->CpuDemand;
        });
        auto previousChild = [&](const TPool* child) -> const TPool* {
            return previous && !previous->IsLeaf()
                ? static_cast<const TPool*>(previous->GetPool(std::get<TPoolId>(child->GetId())).get())
                : nullptr;
        };
        ui64 left = FairShare;
        std::vector<TPool*> candidates;
        ForEachChild<TPool>([&](TPool* child, size_t) {
            if (child->CpuDemand > 0 && totalWeightedDemand > 0) {
                // Keep accrued credit even on ticks when the parent receives no CPU.
                if (const auto* old = previousChild(child)) {
                    child->RoundingBalance = old->RoundingBalance;
                }
                const double share = child->GetWeight() * child->CpuDemand / totalWeightedDemand * FairShare;
                child->FairShare = Min<ui64>(share, left);
                left -= child->FairShare;
                if (share > child->FairShare && child->FairShare < child->CpuDemand) {
                    child->RoundingBalance += share - child->FairShare;
                    candidates.push_back(child);
                }
            }
        });
        // Spend leftover whole cores on the largest accumulated fractional entitlements.
        std::stable_sort(candidates.begin(), candidates.end(), [](const TPool* a, const TPool* b) {
            return a->RoundingBalance > b->RoundingBalance;
        });
        for (auto* child : candidates) {
            if (!left) {
                break;
            }
            ++child->FairShare;
            child->RoundingBalance -= 1;
            --left;
        }
        ForEachChild<TPool>([&](TPool* child, size_t) {
            child->UpdateTopDown(fairShareMode, previousChild(child), queriesToResume);
        });
    }
    // All-equal variant (when children are queries)
    // TODO: it's workaround mode - should not be used in the future.
    else if (fairShareMode == ELeafFairShare::EQUAL_TO_PARENT) {
        ForEachChild<TQuery>([&](TQuery* query, size_t) {
            if (query->CpuDemand > 0) {
                query->FairShare = FairShare;
            }

            query->Publish(queriesToResume);
        });
    }
    // FIFO variant (when children are queries)
    else {
        // TODO: stable sort children by weight

        auto leftFairShare = FairShare;
        bool allowFairShareOverlimit = (fairShareMode == ELeafFairShare::ALLOW_OVERLIMIT) && (leftFairShare > 0);

        // Give at least 1 fair-share for each demanding child
        ForEachChild<TTreeElement>([&](TTreeElement* child, size_t) -> bool {
            if (!allowFairShareOverlimit && leftFairShare == 0) {
                return true;
            }

            if (child->CpuDemand > 0) {
                child->FairShare = 1;
                if (!allowFairShareOverlimit || leftFairShare > 0) {
                    --leftFairShare;
                }
            }

            return false;
        });
        ForEachChild<TQuery>([&](TQuery* query, size_t) {
            auto demand = query->CpuDemand > 0 ? query->CpuDemand - 1 : 0;
            query->FairShare += Min(leftFairShare, demand);
            leftFairShare = leftFairShare <= demand ? 0 : leftFairShare - demand;

            query->Publish(queriesToResume);
        });
    }
}

///////////////////////////////////////////////////////////////////////////////
// TQuery
///////////////////////////////////////////////////////////////////////////////

void TQuery::Publish(TQueriesToResume& queriesToResume) {
    if (auto origin = Origin.lock()) {
        auto previous = origin->SetSnapshot(shared_from_this());
        if (previous && previous->FairShare == 0 && FairShare > 0) {
            queriesToResume.emplace_back(std::move(origin), FairShare);
        }
    }
}

TQuery::TQuery(const TQueryId& id, const NDynamic::TQueryPtr& query)
    : NHdrf::TTreeElementBase<ETreeType::SNAPSHOT>(id, *query)
    , TTreeElement(id, *query)
    , NHdrf::TQuery<ETreeType::SNAPSHOT>(id, *query)
    , Origin(query)
{
}

///////////////////////////////////////////////////////////////////////////////
// TPool
///////////////////////////////////////////////////////////////////////////////

TPool::TPool(const TPoolId& id, const std::optional<TPoolCounters>& counters, const TStaticAttributes& attrs)
    : NHdrf::TTreeElementBase<ETreeType::SNAPSHOT>(id, attrs)
    , TTreeElement(id, attrs)
    , NHdrf::TPool<ETreeType::SNAPSHOT>(id, attrs)
{
    if (counters) {
        Counters = TPoolCounters();
        Counters->AdjustedSatisfaction = counters->AdjustedSatisfaction;
        Counters->Satisfaction = counters->Satisfaction;
        Counters->Demand    = counters->Demand;
        Counters->FairShare = counters->FairShare;
    }
}

void TPool::AccountSnapshotDuration(const TDuration& period) {
    if (Counters) {
        const auto fairShare = FairShare * period.MicroSeconds();

        Counters->FairShare->Add(fairShare);

        // TODO: later replace "classical" satisfaction with adjusted one
        if (Satisfaction) {
            Counters->Satisfaction->Set(Satisfaction.value_or(0) * 1'000'000);
        } else {
            Counters->Satisfaction->Set(-1);
        }

        if (auto adjustedFairShare = std::min(fairShare, CpuBurstUsage + CpuBurstThrottle)) {
            float adjustedSatisfaction = CpuBurstUsage / (float)adjustedFairShare;
            Counters->AdjustedSatisfaction->Add(adjustedSatisfaction * period.MicroSeconds());
        } else {
            // by default adjusted satisfaction is always 1.0 - no matter what
            Counters->AdjustedSatisfaction->Add(1.0 * period.MicroSeconds());
        }
    }
    TTreeElement::AccountSnapshotDuration(period);
}

void TPool::UpdateBottomUp(ui64 totalLimit) {
    TTreeElement::UpdateBottomUp(totalLimit);
    if (Counters) {
        Counters->Demand->Set(CpuDemand * 1'000'000);
    }
}

///////////////////////////////////////////////////////////////////////////////
// TDatabase
///////////////////////////////////////////////////////////////////////////////

TDatabase::TDatabase(const TDatabaseId& id, const TStaticAttributes& attrs)
    : NHdrf::TTreeElementBase<ETreeType::SNAPSHOT>(id, attrs)
    , TPool(id, {}, attrs)
{
}

///////////////////////////////////////////////////////////////////////////////
// TRoot
///////////////////////////////////////////////////////////////////////////////

TRoot::TRoot()
    : NHdrf::TTreeElementBase<ETreeType::SNAPSHOT>("(ROOT)")
    , TPool("(ROOT)", {})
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

void TRoot::AccountPreviousSnapshot(const TRootPtr& snapshot) {
    AccountSnapshotDuration(Timestamp - snapshot->Timestamp);
}

} // namespace NKikimr::NKqp::NScheduler::NHdrf::NSnapshot
