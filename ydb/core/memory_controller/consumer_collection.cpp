#include "consumer_collection.h"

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
    slot = MakeIntrusive<TRegistrantConsumer>(demandOnly);
    return slot;
}

bool TConsumerCollection::Unregister(TActorId registrant, bool retainUntilUnused) {
    const auto* consumer = Registrants.FindPtr(registrant);
    if (consumer && (retainUntilUnused || (*consumer)->DemandOnly) && (*consumer)->GetReport().Used) {
        Retiring.insert(registrant);
        return true;
    }
    Retiring.erase(registrant);
    return Registrants.erase(registrant) > 0;
}

void TConsumerCollection::CollectRetired() {
    for (auto it = Retiring.begin(); it != Retiring.end();) {
        const auto* consumer = Registrants.FindPtr(*it);
        if (!consumer || !(*consumer)->GetReport().Used) {
            Registrants.erase(*it);
            Retiring.erase(it++);
        } else {
            ++it;
        }
    }
}

TConsumerCollection::TReport TConsumerCollection::GetReport() const {
    TReport collectionReport;
    collectionReport.Entries.reserve(Registrants.size());
    for (const auto& [registrant, consumer] : Registrants) {
        auto report = consumer->GetReport();
        const bool retiring = Retiring.contains(registrant);
        if (retiring) {
            report.Demand = report.Used;
        }
        collectionReport.Total.Used += report.Used;
        collectionReport.Total.Demand +=
            Min(report.Demand, Max<ui64>() - collectionReport.Total.Demand);
        collectionReport.Total.Reclaimable += report.Reclaimable;
        collectionReport.Total.MetadataBytes += report.MetadataBytes;
        collectionReport.BootstrapConsumers += !consumer->DemandOnly;
        collectionReport.Entries.push_back({ registrant, report, consumer->DemandOnly, retiring });
    }
    return collectionReport;
}

class TConsumerCollection::TReport::TLimitShares {
public:
    TLimitShares(
        const TReport& report,
        ui64 kindLimit,
        std::optional<ui64> proportionalLimit,
        bool reclaim,
        const std::optional<TMinimumGrowthBudget>& minimumGrowth)
        : CapShares(reclaim || minimumGrowth.has_value())
        , RetainShares(proportionalLimit.has_value())
        , MinimumGrowth(minimumGrowth)
        , Base{ kindLimit }
        , Growth{ CapShares ? kindLimit - Min(kindLimit, report.Total.Used) : 0 }
        , Proportional{ proportionalLimit.value_or(0) }
    {
        if (!kindLimit && !proportionalLimit.value_or(0)) {
            return;
        }
        for (const auto& entry : report.Entries) {
            Base.CountDemand(entry);
            Growth.CountDemand(entry);
            Proportional.CountDemand(entry);
        }
        Base.FinalizeDemand(report.BootstrapConsumers);
        Growth.FinalizeDemand(report.BootstrapConsumers);
        Proportional.FinalizeDemand(report.BootstrapConsumers);

        // Redistribute only cap forfeiture. Rounding and retiring shares stay unassigned.
        if (report.Entries.size() > 1) {
            for (const auto& entry : report.Entries) {
                if (!entry.Retiring) {
                    Base.CountForfeiture(entry);
                    Growth.CountForfeiture(entry);
                    Proportional.CountForfeiture(entry);
                }
            }
            Base.FinalizeRedistribution();
            Growth.FinalizeRedistribution();
            Proportional.FinalizeRedistribution();
        }
    }

    ui64 TakeShare(const TEntry& entry) {
        ui64 share = Base.TakeShare(entry);
        if (CapShares) {
            const ui64 capped = Min(share, entry.Report.Used + Growth.TakeShare(entry));
            ui64 extra = 0;
            if (MinimumGrowth && share > capped) {
                const auto scaled =
                    static_cast<unsigned __int128>(share - capped) * MinimumGrowth->Allowed;
                extra = static_cast<ui64>(scaled / MinimumGrowth->Requested);
            }
            share = capped + extra;
        }
        if (RetainShares) {
            share = Max(share, Min(entry.Report.Used, Proportional.TakeShare(entry)));
        }
        return share;
    }

private:
    class TSplit {
    public:
        explicit TSplit(ui64 limit)
            : Limit(limit) {}

        void CountDemand(const TEntry& entry) {
            TotalDemand += GetDemand(entry);
        }

        void FinalizeDemand(size_t bootstrapConsumers) {
            // A bootstrap share lets a cache reporting only Used grow from zero
            const ui64 bootstrap =
                bootstrapConsumers ? Limit / BootstrapLimitDivisor / bootstrapConsumers : 0;
            const ui64 rest = Limit - bootstrap * bootstrapConsumers;
            CoveredDemand = Min<unsigned __int128>(TotalDemand, rest);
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
            RedistributableBytes = Min<unsigned __int128>(RedistributableBytes, UnmetDemand);
        }

        ui64 TakeShare(const TEntry& entry) {
            const ui64 capped = Min(GetNominalShare(entry), entry.Report.LimitCap);
            if (!RedistributableBytes) {
                return capped;
            }
            // Carry the fractional remainder to preserve cumulative rounding without multiplying wide sums
            auto product = static_cast<unsigned __int128>(RedistributableBytes)
                * GetUnmetDemand(entry, capped);
            const auto gap = UnmetDemand - Remainder;
            if (product < gap) {
                Remainder += product;
                return capped;
            }
            product -= gap;
            Remainder = product % UnmetDemand;
            return capped + static_cast<ui64>(1 + product / UnmetDemand);
        }

    private:
        ui64 GetDemand(const TEntry& entry) const {
            // Demand beyond the current budget carries no extra weight
            return Min(entry.Report.Demand, Limit);
        }

        ui64 GetNominalShare(const TEntry& entry) const {
            const ui64 demandShare = CoveredDemand
                ? static_cast<ui64>(
                      static_cast<unsigned __int128>(CoveredDemand)
                      * GetDemand(entry)
                      / TotalDemand)
                : 0;
            return demandShare + (entry.DemandOnly ? 0 : BootstrapAndSurplus);
        }

        ui64 GetUnmetDemand(const TEntry& entry, ui64 share) const {
            const ui64 demand = Min(GetDemand(entry), entry.Report.LimitCap);
            return demand - Min(demand, share);
        }

        const ui64 Limit;
        ui64 CoveredDemand = 0;
        ui64 BootstrapAndSurplus = 0;
        ui64 RedistributableBytes = 0;
        unsigned __int128 TotalDemand = 0;
        unsigned __int128 UnmetDemand = 0;
        unsigned __int128 Remainder = 0;
    };

    const bool CapShares;
    const bool RetainShares;
    const std::optional<TMinimumGrowthBudget>& MinimumGrowth;
    TSplit Base;
    TSplit Growth;
    TSplit Proportional;
};

template <class TVisitor>
void TConsumerCollection::TReport::ComputeLimitShares(
    ui64 kindLimit,
    std::optional<ui64> proportionalLimit,
    bool reclaim,
    const std::optional<TMinimumGrowthBudget>& minimumGrowth,
    const TVisitor& visit) const
{
    TLimitShares shares(*this, kindLimit, proportionalLimit, reclaim, minimumGrowth);
    for (const auto& entry : Entries) {
        if (!entry.Retiring) {
            visit(entry, shares.TakeShare(entry));
        }
    }
}

TConsumerLimitPlan TConsumerCollection::TReport::PlanLimits(
    ui64 kindLimit,
    std::optional<ui64> proportionalLimit,
    ui64 limitReduction,
    bool reclaim,
    const std::optional<TMinimumGrowthBudget>& minimumGrowth) const
{
    TConsumerLimitPlan plan;
    plan.Shares.reserve(Entries.size());
    const ui64 baseLimit =
        proportionalLimit ? kindLimit : kindLimit - Min(kindLimit, limitReduction);
    unsigned __int128 total = 0;
    ui64 removed = 0;
    ui64 maxReservation = Max<ui64>();
    if (limitReduction) {
        const auto sumShares = [&](ui64 limit) {
            std::pair<unsigned __int128, ui64> sums{};
            ComputeLimitShares(
                limit, proportionalLimit, reclaim, minimumGrowth,
                [&](const TEntry& entry, ui64 share) {
                    sums.first += share;
                    sums.second += share - Min(share, entry.Report.Used);
                });
            return sums;
        };
        const auto [originalTotal, originalReservation] = sumShares(kindLimit);
        total = baseLimit == kindLimit ? originalTotal : sumShares(baseLimit).first;
        const auto target = originalTotal - Min<unsigned __int128>(originalTotal, limitReduction);
        removed = total - Min(total, target);
        maxReservation = originalReservation - Min(originalReservation, limitReduction);
    }

    ComputeLimitShares(
        baseLimit, proportionalLimit, reclaim, minimumGrowth, [&](const TEntry& entry, ui64 share) {
            if (removed) {
                // Subtract a rounded-up reduction to keep the floor of the retained share
                share -= static_cast<ui64>(
                    (static_cast<unsigned __int128>(share) * removed + total - 1) / total);
            }
            plan.Shares.push_back({ .Registrant = entry.Registrant, .Bytes = share });
            plan.LimitBytes += Min(share, Max<ui64>() - plan.LimitBytes);
            plan.ReservationBytes += share - Min(share, entry.Report.Used);
        });
    if (plan.ReservationBytes > maxReservation) {
        // A lower limit below current usage does not release memory for another consumer's growth.
        const ui64 reservation = plan.ReservationBytes;
        plan.ReservationBytes = 0;
        plan.LimitBytes = 0;
        auto share = plan.Shares.begin();
        for (const auto& entry : Entries) {
            if (entry.Retiring) {
                continue;
            }
            const ui64 kept = Min(share->Bytes, entry.Report.Used);
            const ui64 growth = share->Bytes - kept;
            const ui64 allowed = static_cast<ui64>(
                static_cast<unsigned __int128>(growth) * maxReservation / reservation);
            share->Bytes = kept + allowed;
            plan.LimitBytes += Min(share->Bytes, Max<ui64>() - plan.LimitBytes);
            plan.ReservationBytes += allowed;
            ++share;
        }
    }
    return plan;
}

ui64 TConsumerCollection::TReport::GetCappedLimit(ui64 kindLimit) const {
    ui64 cappedLimit = 0;
    ComputeLimitShares(
        kindLimit, std::nullopt, false, std::nullopt, [&](const TEntry&, ui64 share) {
            cappedLimit += share;
        });
    return cappedLimit;
}

ui64 TConsumerCollection::TReport::GetGrowthReservation(
    ui64 limitBytes,
    bool reclaim,
    const std::optional<TMinimumGrowthBudget>& minimumGrowth) const
{
    ui64 reservation = 0;
    ComputeLimitShares(
        limitBytes, std::nullopt, reclaim, minimumGrowth, [&](const TEntry& entry, ui64 share) {
            reservation += share - Min(share, entry.Report.Used);
        });
    return reservation;
}

ui64 TConsumerCollection::TReport::GetUsageAfterReclaim(ui64 limitBytes) const {
    // Reclaim only adds usage within the headroom above Total.Used
    ui64 usage = Total.Used;
    ComputeLimitShares(
        limitBytes, std::nullopt, true, std::nullopt, [&](const TEntry& entry, ui64 share) {
            const auto& report = entry.Report;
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
