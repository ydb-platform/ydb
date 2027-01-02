#pragma once

#include <ydb/core/base/memory_controller_iface.h>

#include <util/generic/map.h>
#include <util/generic/hash_set.h>
#include <util/generic/vector.h>

#include <util/system/spinlock.h>

#include <optional>

namespace NKikimr::NMemory {

// One registrant's own consumer object; SetReport is safe to call from any thread.
class TRegistrantConsumer : public IMemoryConsumer {
public:
    explicit TRegistrantConsumer(bool demandOnly = false) : DemandOnly(demandOnly) {}
    const bool DemandOnly;
    void SetReport(TConsumerReport report) override;

    // Read a coherent snapshot of the latest report
    TConsumerReport GetReport() const;

private:
    mutable TAdaptiveLock Lock;
    TConsumerReport Report;
};

// One registrant's slice of a distributed limit
struct TConsumerShare {
    TActorId Registrant;
    ui64 Bytes = 0;
};

struct TConsumerLimitPlan {
    TVector<TConsumerShare> Shares;
    ui64 LimitBytes = 0;
    ui64 ReservationBytes = 0;
};

// Per-kind set of registrants owned by the memory controller; every method runs on its thread.
class TConsumerCollection {
public:
    class TReport {
    public:
        const TConsumerReport& GetTotal() const {
            return Total;
        }

        TConsumerLimitPlan PlanLimits(
            ui64 kindLimit,
            std::optional<ui64> proportionalLimit = std::nullopt,
            ui64 limitReduction = 0) const;
        ui64 GetCappedLimit(ui64 kindLimit) const;
        ui64 GetGrowthReservation(ui64 limitBytes) const;
        ui64 GetUsageAfterReclaim(ui64 limitBytes) const;

        struct TEntry {
            TActorId Registrant;
            TConsumerReport Report;
            bool DemandOnly;
            bool Retiring;
            std::optional<ui64> Desired;
            ui64 RequestOrder;
            ui64 PlannedLimit;
        };

        TVector<TEntry> Entries;

    private:
        friend class TConsumerCollection;
        class TLimitShares;

        template <class TVisitor>
        void ComputeLimitShares(
            ui64 kindLimit,
            std::optional<ui64> proportionalLimit,
            const TVisitor& visit) const;

        ui64 AutomaticDemand = 0;
        TConsumerReport Total;
        size_t BootstrapConsumers = 0;
    };

    // Returns the sender's own consumer; a re-register by the same actor replaces it with a fresh one.
    TIntrusivePtr<TRegistrantConsumer> Register(TActorId registrant, bool demandOnly = false);

    // Drops the registrant's entry; false for an actor that holds none.
    bool Unregister(TActorId registrant, bool retainUntilUnused = false);
    TVector<TActorId> CollectRetired();

    bool IsRetiring(TActorId registrant) const {
        return Retiring.contains(registrant);
    }

    // A request belongs to this registration, independently of its usage report.
    bool SetDesired(TActorId registrant, std::optional<ui64> desired, ui64 requestOrder = 0);

    bool IsEmpty() const {
        return Registrants.empty();
    }

    // Snapshot of the clamped reports, including usage still held by retiring registrants
    // The total demand in the snapshot must be less than Max<ui64>()
    TReport GetReport() const;

private:
    struct TRegistrant {
        TIntrusivePtr<TRegistrantConsumer> Consumer;
        std::optional<ui64> Desired;
        ui64 RequestOrder = 0;
    };
    TMap<TActorId, TRegistrant> Registrants;

    THashSet<TActorId> Retiring;
};

}
