#include "aggregated_tablet_counters.h"

#include <ydb/core/protos/sys_view.pb.h>

#include <util/generic/algorithm.h>

namespace NKikimr::NPrivate {

TAggregatedTabletCounters::TAggregatedTabletCounters(
    ::NMonitoring::TDynamicCounterPtr counterGroup,
    ::NMonitoring::TCountableBase::EVisibility visibility,
    bool memOnly)
    : IsInitialized(false)
    , AggregatedSimpleCounters(counterGroup, visibility, memOnly)
    , AggregatedCumulativeCounters(counterGroup, visibility, memOnly)
    , AggregatedHistogramCounters(counterGroup, visibility, memOnly)
    , CounterGroup(counterGroup)
    , Visibility(visibility)
    , MemOnly(memOnly)
{}

void TAggregatedTabletCounters::Initialize(const TTabletCountersBase* counters, const THashSet<TString>* nameFilter) {
    Y_ABORT_UNLESS(!IsInitialized);

    const auto isPublished = [nameFilter](const char* name) {
        return name && (!nameFilter || nameFilter->empty() || nameFilter->contains(name));
    };

    if (counters) {
        THashMap<TString, THolder<THistogramCounter>> histogramAggregates;

        // percentile counters
        FullSizePercentile = counters->Percentile().Size();
        AggregatedHistogramCounters.Reserve(FullSizePercentile);
        for (ui32 i = 0; i < FullSizePercentile; ++i) {
            if (!isPublished(counters->PercentileCounterName(i))) {
                DeprecatedPercentile.insert(i);
                continue;
            }

            auto& percentileCounter = counters->Percentile()[i];
            const char* percentileCounterName = counters->PercentileCounterName(i);
            const bool isDerivative = AggregatedHistogramCounters.AddCounter(
                percentileCounterName,
                percentileCounter,
                histogramAggregates);
            if (!isDerivative) {
                NonDerivativePercentile.push_back(i);
            }
        }

        // simple counters
        FullSizeSimple = counters->Simple().Size();
        AggregatedSimpleCounters.Reserve(FullSizeSimple);
        for (ui32 i = 0; i < FullSizeSimple; ++i) {
            const char* name = counters->SimpleCounterName(i);
            if (!isPublished(name)) {
                DeprecatedSimple.insert(i);
                continue;
            }
            auto itHistogramAggregate = histogramAggregates.find(name);
            if (itHistogramAggregate != histogramAggregates.end()) {
                AggregatedSimpleCounters.AddSimpleCounter(name, std::move(itHistogramAggregate->second));
            } else {
                AggregatedSimpleCounters.AddSimpleCounter(name);
            }
        }

        // cumulative counters
        FullSizeCumulative = counters->Cumulative().Size();
        AggregatedCumulativeCounters.Reserve(FullSizeCumulative);
        for (ui32 i = 0; i < FullSizeCumulative; ++i) {
            const char* name = counters->CumulativeCounterName(i);
            if (!isPublished(name)) {
                DeprecatedCumulative.insert(i);
                continue;
            }
            auto itHistogramAggregate = histogramAggregates.find(name);
            if (itHistogramAggregate != histogramAggregates.end()) {
                AggregatedCumulativeCounters.AddCumulativeCounter(name, std::move(itHistogramAggregate->second));
            } else {
                AggregatedCumulativeCounters.AddCumulativeCounter(name);
            }
            const bool lazy = counters->IsCumulativeCounterLazy(i);
            CumulativeCounters.push_back(lazy ? CounterGroup->GetLazyRate(name, Visibility, MemOnly)
                : CounterGroup->GetCounter(name, true, Visibility, MemOnly));
        }
    }

    //
    IsInitialized = true;
}

void TAggregatedTabletCounters::Apply(
    ui64 tabletId,
    const TTabletCountersBase* counters,
    TTabletTypes::EType tabletType,
    TInstant now,
    ui32 followerId)
{
    Y_ABORT_UNLESS(counters);

    const TTabletKey key{tabletId, followerId};

    auto it = LastAggregateUpdateTime.find(key);
    TDuration diff;
    if (it != LastAggregateUpdateTime.end()) {
        diff = now - it->second;
        it->second = now;
    } else {
        LastAggregateUpdateTime.emplace(key, now);
    }

    // simple counters
    ui32 nextSimpleOffset = 0;
    TVector<ui64> simpleValues;
    simpleValues.resize(FullSizeSimple); // more than needed
    for (ui32 i = 0; i < FullSizeSimple; ++i) {
        if (DeprecatedSimple.contains(i)) {
            continue;
        }
        const ui32 offset = nextSimpleOffset++;
        const ui64 value = counters->Simple()[i].Get();
        simpleValues[offset] = value;
    }
    AggregatedSimpleCounters.SetValues(key, simpleValues, tabletType);

    // cumulative counters
    ui32 nextCumulativeOffset = 0;
    TVector<ui64> cumulativeValues;
    cumulativeValues.resize(FullSizeCumulative, 0);
    for (ui32 i = 0; i < FullSizeCumulative; ++i) {
        if (DeprecatedCumulative.contains(i)) {
            continue;
        }
        const ui32 offset = nextCumulativeOffset++;
        const ui64 valueDiff = counters->Cumulative()[i].Get();
        cumulativeValues[offset] = DifferentiateToPerSecondRate(valueDiff, diff);
        Y_ABORT_UNLESS(offset < CumulativeCounters.size(), "inconsistent counters for tablet type %s", TTabletTypes::TypeToStr(tabletType));
        CumulativeCounters[offset]->AddRate(valueDiff, now.Seconds());
    }
    AggregatedCumulativeCounters.SetValues(key, cumulativeValues, tabletType);

    // percentile counters
    ui32 nextPercentileOffset = 0;
    for (ui32 i = 0; i < FullSizePercentile; ++i) {
        if (DeprecatedPercentile.contains(i)) {
            continue;
        }

        const ui32 offset = nextPercentileOffset++;
        AggregatedHistogramCounters.SetValue(
            key,
            offset,
            counters->Percentile()[i],
            counters->PercentileCounterName(i),
            tabletType,
            now.Seconds());
    }
}

void TAggregatedTabletCounters::Forget(ui64 tabletId, ui32 followerId) {
    Y_ABORT_UNLESS(IsInitialized);

    const TTabletKey key{tabletId, followerId};

    AggregatedSimpleCounters.ForgetTablet(key);
    AggregatedCumulativeCounters.ForgetTablet(key);
    AggregatedHistogramCounters.ForgetTablet(key);
    LastAggregateUpdateTime.erase(key);
}

void TAggregatedTabletCounters::RecalcAll() {
    AggregatedSimpleCounters.RecalcAll();
    AggregatedCumulativeCounters.RecalcAll();
}

template <bool IsSaving>
void TAggregatedTabletCounters::Convert(
    NKikimrSysView::TDbCounters& sumCounters,
    NKikimrSysView::TDbCounters& maxCounters)
{
    // simple counters
    auto* simpleSum = sumCounters.MutableSimple();
    auto* simpleMax = maxCounters.MutableSimple();
    simpleSum->Resize(FullSizeSimple, 0);
    simpleMax->Resize(FullSizeSimple, 0);
    ui32 nextSimpleOffset = 0;
    for (ui32 i = 0; i < FullSizeSimple; ++i) {
        if (DeprecatedSimple.find(i) != DeprecatedSimple.end()) {
            if constexpr (IsSaving) {
                (*simpleSum)[i] = 0;
                (*simpleMax)[i] = 0;
            }
            continue;
        }
        const ui32 offset = nextSimpleOffset++;
        if constexpr (IsSaving) {
            (*simpleSum)[i] = AggregatedSimpleCounters.GetSum(offset);
            (*simpleMax)[i] = AggregatedSimpleCounters.GetMax(offset);
        } else {
            AggregatedSimpleCounters.SetSum(offset, (*simpleSum)[i]);
            AggregatedSimpleCounters.SetMax(offset, (*simpleMax)[i]);
        }
    }
    // cumulative counters
    auto* cumulativeSum = sumCounters.MutableCumulative();
    auto* cumulativeMax = maxCounters.MutableCumulative();
    cumulativeSum->Resize(FullSizeCumulative, 0);
    cumulativeMax->Resize(FullSizeCumulative, 0);
    ui32 nextCumulativeOffset = 0;
    for (ui32 i = 0; i < FullSizeCumulative; ++i) {
        if (DeprecatedCumulative.find(i) != DeprecatedCumulative.end()) {
            if constexpr (IsSaving) {
                (*cumulativeSum)[i] = 0;
                (*cumulativeMax)[i] = 0;
            }
            continue;
        }
        const ui32 offset = nextCumulativeOffset++;
        Y_ABORT_UNLESS(offset < CumulativeCounters.size(),
            "inconsistent cumulative counters %u >= %lu", offset, CumulativeCounters.size());
        if constexpr (IsSaving) {
            (*cumulativeSum)[i] = *CumulativeCounters[offset];
            (*cumulativeMax)[i] = AggregatedCumulativeCounters.GetMax(offset);
        } else {
            // The dense checkpoint also stores zero for an unpublished rate.
            if (const auto total = (*cumulativeSum)[i]) {
                CumulativeCounters[offset]->Restore(total);
            } else {
                CumulativeCounters[offset]->Reset();
            }
            AggregatedCumulativeCounters.SetMax(offset, (*cumulativeMax)[i]);
        }
    }
    // percentile counters
    auto* histogramSum = sumCounters.MutableHistogram();
    if (sumCounters.HistogramSize() < FullSizePercentile) {
        auto missing = FullSizePercentile - sumCounters.HistogramSize();
        for (; missing > 0; --missing) {
            sumCounters.AddHistogram();
        }
    }
    ui32 nextPercentileOffset = 0;
    for (ui32 i = 0; i < FullSizePercentile; ++i) {
        if (DeprecatedPercentile.find(i) != DeprecatedPercentile.end()) {
            continue;
        }
        auto* buckets = (*histogramSum)[i].MutableBuckets();
        const ui32 offset = nextPercentileOffset++;
        auto histogram = AggregatedHistogramCounters.GetHistogram(offset);
        auto snapshot = histogram->Snapshot();
        auto count = snapshot->Count();
        buckets->Resize(count, 0);
        if constexpr (IsSaving) {
            for (ui32 r = 0; r < count; ++r) {
                (*buckets)[r] = snapshot->Value(r);
            }
        } else {
            // SysView periodically refreshes the same live rates with an unknown start.
            // Apply unsigned deltas as in CalculateCountersDiff so a refresh never clears them.
            const auto start = histogram->StartTimeSeconds();
            const bool refresh = start && *start == 0 && AnyOf(*buckets, [](ui64 n) { return n != 0; });
            if (!refresh) {
                histogram->Reset();
            }
            for (ui32 r = 0; r < count; ++r) {
                const ui64 delta = (*buckets)[r] - (refresh ? snapshot->Value(r) : 0);
                if (delta) {
                    histogram->Collect(snapshot->UpperBound(r), delta, 0);
                }
            }
        }
    }
}

void TAggregatedTabletCounters::ToProto(
    NKikimrSysView::TDbCounters& sumCounters,
    NKikimrSysView::TDbCounters& maxCounters)
{
    Convert<true>(sumCounters, maxCounters);
}

void TAggregatedTabletCounters::FromProto(
    NKikimrSysView::TDbCounters& sumCounters,
    NKikimrSysView::TDbCounters& maxCounters)
{
    Convert<false>(sumCounters, maxCounters);
}

bool TAggregatedTabletCounters::Find(const TString& name, TVector<TTabletCounterValue>& results) const {
    if (!IsInitialized) {
        return false;
    }

    return AggregatedSimpleCounters.Find(name, results)
        || AggregatedCumulativeCounters.Find(name, results);
}

} // namespace NKikimr::NPrivate
