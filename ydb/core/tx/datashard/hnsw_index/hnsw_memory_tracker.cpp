#include "hnsw_memory_tracker.h"

#include <util/generic/algorithm.h>

#include <atomic>
#include <bit>
#include <utility>

namespace NKikimr::NDataShard {

    namespace {

        ui64 BuildReservationTarget(ui64 requiredBytes) {
            constexpr ui64 MaxPowerOfTwo = ui64{1} << 63;
            return requiredBytes <= MaxPowerOfTwo ? std::bit_ceil(requiredBytes) : requiredBytes;
        }

    } // namespace

    THnswCacheMemoryTracker::THnswCacheMemoryTracker(bool growthHeadroom)
        : GrowthHeadroom(growthHeadroom)
    {}

    void THnswCacheMemoryTracker::Request(ui64 bytes, ui64 owner) {
        std::lock_guard guard(Mutex);
        auto& account = Accounts[owner];
        RemoveDemand(account);
        account.RetryDemand = bytes;
        AddDemand(account);
        if (!account.GetDemand()) {
            Accounts.erase(owner);
        }
        Report();
    }

    ui64 THnswCacheMemoryTracker::GetDemand(ui64 owner) const {
        std::lock_guard guard(Mutex);
        const auto* account = Accounts.FindPtr(owner);
        return account ? CapRetryDemand(account->GetDemand(), account->GetDemandFromReservations()) : 0;
    }

    void THnswCacheMemoryTracker::SetConsumer(TIntrusivePtr<NMemory::IMemoryConsumer> consumer) {
        std::lock_guard guard(Mutex);
        Consumer = std::move(consumer);
        Report();
    }

    void THnswCacheMemoryTracker::SetLimit(ui64 limit) noexcept {
        std::lock_guard guard(Mutex);
        Limit = limit;
        LimitKnown = true;
        Report();
    }

    bool THnswCacheMemoryTracker::HasLimit() const noexcept {
        std::lock_guard guard(Mutex);
        return LimitKnown;
    }

    ui64 THnswCacheMemoryTracker::GetLimit() const noexcept {
        std::lock_guard guard(Mutex);
        return Limit;
    }

    ui64 THnswCacheMemoryTracker::GetUsed() const noexcept {
        std::lock_guard guard(Mutex);
        return Used;
    }

    bool THnswCacheMemoryTracker::CanRebuildEvicted(ui64 bytes) const {
        std::lock_guard guard(Mutex);
        if (Used > Limit || bytes > Limit - Used) {
            return false;
        }
        // Give the build that triggered admission pressure first use of the
        // released capacity, even if a new read arrives at the evicted tablet.
        return !GetAdmissionDeficit(Limit - Used - bytes, 0);
    }

    ui64 THnswCacheMemoryTracker::GetUsed(ui64 owner) const noexcept {
        std::lock_guard guard(Mutex);
        const auto* account = Accounts.FindPtr(owner);
        return account ? account->Used : 0;
    }

    THashMap<ui64, ui64> THnswCacheMemoryTracker::GetUsageByOwner() const {
        std::lock_guard guard(Mutex);
        THashMap<ui64, ui64> usage;
        for (const auto& [owner, account] : Accounts) {
            usage.emplace(owner, account.Used);
        }
        return usage;
    }

    bool THnswCacheMemoryTracker::TryAcquire(ui64 bytes, ui64 owner, bool requestOnFailure) {
        std::lock_guard guard(Mutex);
        return TryAcquireLocked(bytes, owner, requestOnFailure ? EFailureDemand::Exact : EFailureDemand::None);
    }

    bool THnswCacheMemoryTracker::TryAcquireForRebuild(ui64 bytes, ui64 owner) {
        std::lock_guard guard(Mutex);
        return TryAcquireLocked(bytes, owner, EFailureDemand::Geometric);
    }

    bool THnswCacheMemoryTracker::TryGrowColdBuildReservation(ui64 requiredBytes, ui64& reservedBytes, ui64 owner) {
        std::lock_guard guard(Mutex);
        Y_DEBUG_ABORT_UNLESS(requiredBytes > reservedBytes);
        const ui64 targetBytes = BuildReservationTarget(requiredBytes);
        const ui64 required = requiredBytes - reservedBytes;
        const ui64 preferred = targetBytes - reservedBytes;
        const ui64 available = Limit - Min(Used, Limit);

        // Fill only the available part of the chunk if it covers the current row.
        // A failed chunk reservation lets the next scan make progress past that row.
        const ui64 bytes = required <= available ? Min(preferred, available) : preferred;
        if (!TryAcquireLocked(bytes, owner, EFailureDemand::Exact)) {
            return false;
        }
        reservedBytes += bytes;
        return true;
    }

    bool THnswCacheMemoryTracker::TryAcquireOptional(ui64 bytes, ui64 owner) {
        std::lock_guard guard(Mutex);
        if (Used > Limit || bytes > Limit - Used || GetAdmissionDeficit(Limit - Used - bytes, owner)) {
            return false;
        }
        return TryAcquireLocked(bytes, owner, EFailureDemand::None);
    }

    bool THnswCacheMemoryTracker::TryAcquireLocked(ui64 bytes, ui64 owner, EFailureDemand failureDemand) {
        if (const auto* account = Accounts.FindPtr(owner); account && account->Retiring) {
            return false;
        }
        if (!Limit || Used > Limit || bytes > Limit - Used) {
            if (failureDemand != EFailureDemand::None) {
                auto& account = Accounts[owner];
                RemoveDemand(account);
                const ui64 required = SaturatingAdd(account.Used, bytes);
                const ui64 demand = failureDemand == EFailureDemand::Geometric ? BuildReservationTarget(required) : required;
                account.ReservationDemand = Max(account.ReservationDemand, demand);
                // Admission can reclaim memory even if the preferred rebuild target exceeds the grant.
                account.FailedDemand = required;
                AddDemand(account);
                Report();
            }
            return false;
        }
        if (bytes) {
            auto& account = Accounts[owner];
            RemoveDemand(account);
            account.Used += bytes;
            if (account.Used >= account.FailedDemand) {
                account.FailedDemand = 0;
            }
            AddDemand(account);
            Used += bytes;
            Report();
        }
        return true;
    }

    void THnswCacheMemoryTracker::Release(ui64 bytes, ui64 owner) noexcept {
        std::lock_guard guard(Mutex);
        if (auto* account = Accounts.FindPtr(owner)) {
            const ui64 released = Min(bytes, account->Used);
            RemoveDemand(*account);
            account->Used -= released;
            AddDemand(*account);
            Used -= released;
            if (account->Retiring) {
                RetiringBytes -= released;
            }
            if (!account->GetDemand()) {
                Accounts.erase(owner);
            }
        }
        Report();
    }

    void THnswCacheMemoryTracker::ResetDemand(ui64 owner) {
        std::lock_guard guard(Mutex);
        if (auto* account = Accounts.FindPtr(owner)) {
            RemoveDemand(*account);
            account->RetryDemand = 0;
            account->ReservationDemand = 0;
            account->FailedDemand = 0;
            AddDemand(*account);
            if (!account->Used) {
                Accounts.erase(owner);
            }
        }
        Report();
    }

    ui64 THnswCacheMemoryTracker::AllocateOwner() noexcept {
        static std::atomic<ui64> next = 0;
        return next.fetch_add(1, std::memory_order_relaxed) + 1;
    }

    ui64 THnswCacheMemoryTracker::GetAdmissionDeficit() const {
        std::lock_guard guard(Mutex);
        return GetAdmissionDeficit(Limit - Min(Used - RetiringBytes, Limit), 0);
    }

    ui64 THnswCacheMemoryTracker::GetAdmissionDeficit(ui64 available, ui64 excludedOwner) const {
        ui64 deficit = 0;
        for (const auto& [owner, account] : Accounts) {
            if (owner && owner != excludedOwner && !account.Retiring && account.FailedDemand <= Limit
                    && account.FailedDemand > account.Used) {
                const ui64 needed = account.FailedDemand - account.Used;
                deficit = Max(deficit, needed - Min(available, needed));
            }
        }
        return deficit;
    }

    ui64 THnswCacheMemoryTracker::RetireForAdmission(ui64 owner) {
        std::lock_guard guard(Mutex);
        auto* account = Accounts.FindPtr(owner);
        const ui64 available = Limit - Min(Used - RetiringBytes, Limit);
        if (!account || !account->Used || account->Retiring || !GetAdmissionDeficit(available, owner)) {
            return 0;
        }
        account->Retiring = true;
        RetiringBytes += account->Used;
        return account->Used;
    }

    void THnswCacheMemoryTracker::SetReclaimable(ui64 bytes) {
        std::lock_guard guard(Mutex);
        Reclaimable = bytes;
        Report();
    }

    ui64 THnswCacheMemoryTracker::RetireIfOverLimit(ui64 owner) {
        std::lock_guard guard(Mutex);
        if (Used - RetiringBytes > Limit) {
            if (auto* account = Accounts.FindPtr(owner); account && !account->Retiring && account->Used) {
                account->Retiring = true;
                RetiringBytes += account->Used;
                return account->Used;
            }
        }
        return 0;
    }

    void THnswCacheMemoryTracker::Retire(ui64 owner) {
        std::lock_guard guard(Mutex);
        if (auto* account = Accounts.FindPtr(owner); account && !account->Retiring) {
            account->Retiring = true;
            RetiringBytes += account->Used;
        }
    }

    ui64 THnswCacheMemoryTracker::SaturatingAdd(ui64 a, ui64 b) {
        return b > Max<ui64>() - a ? Max<ui64>() : a + b;
    }

    bool THnswCacheMemoryTracker::IsRetiring(ui64 owner) const {
        std::lock_guard guard(Mutex);
        const auto* account = Accounts.FindPtr(owner);
        return account && account->Retiring;
    }

    void THnswCacheMemoryTracker::AddDemand(const TAccount& account) {
        TotalDemand += account.GetDemand();
        TotalReservationDemand += account.GetDemandFromReservations();
    }

    void THnswCacheMemoryTracker::RemoveDemand(const TAccount& account) {
        TotalDemand -= account.GetDemand();
        TotalReservationDemand -= account.GetDemandFromReservations();
    }

    ui64 THnswCacheMemoryTracker::CapRetryDemand(unsigned __int128 demand, unsigned __int128 reservationDemand) const {
        // A single node-wide startup estimate lets cold builds request a first grant.
        const ui64 retryLimit = Limit ? Limit : InitialBuildMemoryBytes;
        const auto total = Max(reservationDemand, Min<unsigned __int128>(demand, retryLimit));
        return static_cast<ui64>(Min<unsigned __int128>(total, Max<ui64>()));
    }

    void THnswCacheMemoryTracker::Report() {
        if (Consumer) {
            ui64 demand = CapRetryDemand(TotalDemand, TotalReservationDemand);
            if (GrowthHeadroom && Used) {
                demand = Max(demand, SaturatingAdd(Used, Max<ui64>(64 * 1024, Used / 8)));
            }
            Consumer->SetReport({.Used = Used, .Demand = demand, .Reclaimable = Min(Used, Reclaimable)});
        }
    }

    std::shared_ptr<void> TryReserveHnswMemory(
        const std::shared_ptr<THnswCacheMemoryTracker>& tracker, ui64 bytes, ui64 owner, bool requestOnFailure)
    {
        struct TReservation {
            std::shared_ptr<THnswCacheMemoryTracker> Tracker;
            ui64 Owner;
            ui64 Bytes = 0;
            ~TReservation() {
                if (Bytes) {
                    Tracker->Release(Bytes, Owner);
                }
            }
        };
        auto reservation = std::make_shared<TReservation>(TReservation{tracker, owner});
        if (!tracker->TryAcquire(bytes, owner, requestOnFailure)) {
            return {};
        }
        reservation->Bytes = bytes;
        return reservation;
    }

} // namespace NKikimr::NDataShard
