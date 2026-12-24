#include "consumer_collection.h"
#include "limit_budget.h"

namespace NKikimr::NMemory {

namespace {

// An eighth of a kind limit is split equally among its registrants regardless of demand
constexpr ui64 BootstrapLimitDivisor = 8;

}

void TRegistrantConsumer::SetReport(TConsumerReport report) {
    Used.store(report.Used);
    Demand.store(report.Demand);
    Reclaimable.store(report.Reclaimable);
    MetadataBytes.store(report.MetadataBytes);
    ActivePagesReservationPercent.store(report.ActivePagesReservationPercent);
    LimitCap.store(report.LimitCap);
}

TConsumerReport TRegistrantConsumer::GetReport() const {
    TConsumerReport report{
        .Used = Used.load(),
        .Demand = Demand.load(),
        .Reclaimable = Reclaimable.load(),
        .MetadataBytes = MetadataBytes.load(),
        .ActivePagesReservationPercent = ActivePagesReservationPercent.load(),
        .LimitCap = LimitCap.load(),
    };
    report.Demand = Max(report.Demand, report.Used);
    report.Reclaimable = Min(report.Reclaimable, report.Used);
    report.MetadataBytes = Min(report.MetadataBytes, report.Used - report.Reclaimable);
    return report;
}

TIntrusivePtr<TRegistrantConsumer> TConsumerCollection::Register(TActorId registrant, bool demandOnly) {
    // A fresh object even for the same actor: a pointer handed out earlier may outlive the registration that got it
    auto& slot = Registrants[registrant];
    Retiring.erase(registrant);
    slot = {.Consumer = MakeIntrusive<TRegistrantConsumer>(demandOnly)};
    return slot.Consumer;
}

bool TConsumerCollection::Unregister(TActorId registrant, bool retainUntilUnused) {
    const auto* consumer = Registrants.FindPtr(registrant);
    if (consumer && (retainUntilUnused || consumer->Consumer->DemandOnly) && consumer->Consumer->GetReport().Used) {
        Retiring.insert(registrant);
        return true;
    }
    Retiring.erase(registrant);
    return Registrants.erase(registrant) > 0;
}

TVector<TActorId> TConsumerCollection::CollectRetired() {
    TVector<TActorId> result;
    for (auto it = Retiring.begin(); it != Retiring.end();) {
        const auto* consumer = Registrants.FindPtr(*it);
        if (!consumer || !consumer->Consumer->GetReport().Used) {
            result.push_back(*it);
            Registrants.erase(*it);
            Retiring.erase(it++);
        } else {
            ++it;
        }
    }
    return result;
}

bool TConsumerCollection::SetDesired(TActorId registrant, std::optional<ui64> desired, ui64 requestOrder) {
    if (Retiring.contains(registrant)) {
        return false;
    }
    if (auto* entry = Registrants.FindPtr(registrant)) {
        if (entry->Desired != desired) {
            entry->Desired = desired;
            entry->RequestOrder = requestOrder;
        }
        return true;
    }
    return false;
}

TConsumerCollection::TReport TConsumerCollection::GetReport() const {
    TReport collectionReport;
    collectionReport.Entries.reserve(Registrants.size());
    for (const auto& [registrant, slot] : Registrants) {
        auto report = slot.Consumer->GetReport();
        report.LimitCap = Min(report.LimitCap, slot.Consumer->GetLimitCeiling());
        const bool retiring = Retiring.contains(registrant);
        if (retiring) {
            report.Demand = report.Used;
        }
        collectionReport.Total.Used = SaturatingAdd(collectionReport.Total.Used, report.Used);
        collectionReport.Total.Demand = SaturatingAdd(collectionReport.Total.Demand, report.Demand);
        collectionReport.Total.Reclaimable = SaturatingAdd(collectionReport.Total.Reclaimable, report.Reclaimable);
        collectionReport.Total.MetadataBytes = SaturatingAdd(collectionReport.Total.MetadataBytes, report.MetadataBytes);
        const auto desired = retiring ? std::nullopt : slot.Desired;
        if (!desired) {
            collectionReport.BootstrapConsumers += !slot.Consumer->DemandOnly;
            collectionReport.AutomaticDemand = SaturatingAdd(collectionReport.AutomaticDemand, report.Demand);
        }
        collectionReport.Entries.push_back({registrant, report, slot.Consumer->DemandOnly, retiring,
            desired, slot.RequestOrder, desired.value_or(0)});
    }
    return collectionReport;
}

class TConsumerCollection::TReport::TLimitShares {
public:
    TLimitShares(const TReport& report, ui64 kindLimit, std::optional<ui64> retentionLimit)
        : RetainUsed(retentionLimit.has_value())
        , Base{ kindLimit }
        , Retention{ retentionLimit.value_or(0) } {
        if (!kindLimit && !retentionLimit.value_or(0)) {
            return;
        }
        Base.FinalizeDemand(report.BootstrapConsumers, report.AutomaticDemand);
        Retention.FinalizeDemand(report.BootstrapConsumers, report.AutomaticDemand);

        // Redistribute only cap forfeiture. Rounding and retiring shares stay unassigned.
        if (report.Entries.size() > 1) {
            for (const auto& entry : report.Entries) {
                if (!entry.Retiring && !entry.Desired) {
                    Base.CountForfeiture(entry);
                    Retention.CountForfeiture(entry);
                }
            }
            Base.FinalizeRedistribution();
            Retention.FinalizeRedistribution();
        }
    }

    ui64 TakeShare(const TEntry& entry) {
        if (entry.Desired) {
            return entry.PlannedLimit;
        }
        ui64 share = Base.TakeShare(entry);
        if (RetainUsed) {
            share = Max(share, Min(entry.Report.Used, Retention.TakeShare(entry)));
        }
        return share;
    }

private:
    class TSplit {
    public:
        explicit TSplit(ui64 limit)
            : Limit(limit) {}

        void FinalizeDemand(size_t bootstrapConsumers, ui64 totalDemand) {
            TotalDemand = totalDemand;
            // A bootstrap share lets a cache reporting only Used grow from zero
            const ui64 bootstrap =
                bootstrapConsumers ? Limit / BootstrapLimitDivisor / bootstrapConsumers : 0;
            const ui64 rest = Limit - bootstrap * bootstrapConsumers;
            CoveredDemand = Min(TotalDemand, rest);
            const ui64 surplus =
                bootstrapConsumers ? (rest - CoveredDemand) / bootstrapConsumers : 0;
            BootstrapAndSurplus = bootstrap + surplus;
        }

        void CountForfeiture(const TEntry& entry) {
            if (Limit) {
                const ui64 nominal = GetNominalShare(entry);
                const ui64 capped = Min(nominal, entry.Report.LimitCap);
                RedistributableBytes += nominal - capped;
                UnmetDemand += GetUnmetDemand(entry, capped);
            }
        }

        void FinalizeRedistribution() {
            RedistributableBytes = Min(RedistributableBytes, UnmetDemand);
        }

        ui64 TakeShare(const TEntry& entry) {
            const ui64 capped = Min(GetNominalShare(entry), entry.Report.LimitCap);
            if (!RedistributableBytes) {
                return capped;
            }
            // Carry the fractional remainder to preserve cumulative rounding
            const auto numerator =
                static_cast<unsigned __int128>(RedistributableBytes) * GetUnmetDemand(entry, capped)
                + Remainder;
            Remainder = static_cast<ui64>(numerator % UnmetDemand);
            return capped + static_cast<ui64>(numerator / UnmetDemand);
        }

    private:
        ui64 GetNominalShare(const TEntry& entry) const {
            const ui64 demandShare = CoveredDemand
                ? static_cast<ui64>(
                      static_cast<unsigned __int128>(CoveredDemand)
                      * entry.Report.Demand
                      / TotalDemand)
                : 0;
            return demandShare + (entry.DemandOnly ? 0 : BootstrapAndSurplus);
        }

        ui64 GetUnmetDemand(const TEntry& entry, ui64 share) const {
            const ui64 demand = Min(entry.Report.Demand, entry.Report.LimitCap);
            return demand - Min(demand, share);
        }

        const ui64 Limit;
        ui64 CoveredDemand = 0;
        ui64 BootstrapAndSurplus = 0;
        ui64 RedistributableBytes = 0;
        ui64 TotalDemand = 0;
        ui64 UnmetDemand = 0;
        ui64 Remainder = 0;
    };

    const bool RetainUsed;
    TSplit Base;
    TSplit Retention;
};

template <class TVisitor>
void TConsumerCollection::TReport::ComputeLimitShares(
    ui64 kindLimit,
    std::optional<ui64> proportionalLimit,
    const TVisitor& visit) const
{
    TLimitShares shares(*this, kindLimit, proportionalLimit);
    for (const auto& entry : Entries) {
        if (!entry.Retiring) {
            visit(entry, shares.TakeShare(entry));
        }
    }
}

TConsumerLimitPlan TConsumerCollection::TReport::PlanLimits(
    ui64 kindLimit,
    std::optional<ui64> proportionalLimit,
    ui64 limitReduction) const
{
    TConsumerLimitPlan plan;
    plan.Shares.reserve(Entries.size());
    ui64 residentGrants = 0;
    ComputeLimitShares(kindLimit, proportionalLimit, [&](const TEntry& entry, ui64 share) {
        const ui64 resident = Min(share, entry.Report.Used);
        plan.Shares.push_back({ .Registrant = entry.Registrant, .Bytes = share });
        plan.LimitBytes += Min(share, Max<ui64>() - plan.LimitBytes);
        plan.ReservationBytes += share - resident;
        residentGrants += resident;
    });

    const ui64 growthGrants = plan.ReservationBytes;
    const ui64 growthReduction = Min(limitReduction, growthGrants);
    const ui64 residentReduction = Min(limitReduction - growthReduction, residentGrants);
    if (growthReduction || residentReduction) {
        // Limit reductions remove growth reservations before reducing resident grants.
        plan.ReservationBytes = 0;
        plan.LimitBytes = 0;
        auto share = plan.Shares.begin();
        for (const auto& entry : Entries) {
            if (entry.Retiring) {
                continue;
            }
            ui64 resident = Min(share->Bytes, entry.Report.Used);
            ui64 growth = share->Bytes - resident;
            if (growthReduction) {
                growth = static_cast<ui64>(
                    static_cast<unsigned __int128>(growth)
                    * (growthGrants - growthReduction)
                    / growthGrants);
            }
            if (residentReduction) {
                resident = static_cast<ui64>(
                    static_cast<unsigned __int128>(resident)
                    * (residentGrants - residentReduction)
                    / residentGrants);
            }
            share->Bytes = resident + growth;
            plan.LimitBytes += Min(share->Bytes, Max<ui64>() - plan.LimitBytes);
            plan.ReservationBytes += growth;
            ++share;
        }
    }
    return plan;
}

ui64 TConsumerCollection::TReport::GetCappedLimit(ui64 kindLimit) const {
    ui64 cappedLimit = 0;
    ComputeLimitShares(kindLimit, std::nullopt, [&](const TEntry&, ui64 share) {
        cappedLimit += share;
    });
    return cappedLimit;
}

ui64 TConsumerCollection::TReport::GetGrowthReservation(ui64 limitBytes) const {
    ui64 reservation = 0;
    ComputeLimitShares(limitBytes, std::nullopt, [&](const TEntry& entry, ui64 share) {
        reservation += share - Min(share, entry.Report.Used);
    });
    return reservation;
}

ui64 TConsumerCollection::TReport::GetUsageAfterReclaim(ui64 limitBytes) const {
    // Estimate retained usage at the proposed limits. New growth uses observed headroom separately.
    ui64 usage = Total.Used;
    ComputeLimitShares(limitBytes, std::nullopt, [&](const TEntry& entry, ui64 share) {
        const auto& report = entry.Report;
        share = Min(share, report.Used);
        const ui64 reservation =
            GetActivePagesReservationBytes(share, report.ActivePagesReservationPercent);
        const ui64 activeReserved =
            Min(report.Reclaimable, reservation - Min(reservation, report.MetadataBytes));
        usage -= report.Used;
        usage += Max(share, report.Used - report.Reclaimable + activeReserved);
    });
    return usage;
}

}
