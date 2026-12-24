#pragma once

#include <ydb/core/base/memory_controller_iface.h>

#include <util/generic/hash.h>

#include <memory>
#include <mutex>

namespace NKikimr::NDataShard {

    // Node-wide reservations for shared graphs, scan buffers and private journals.
    class THnswCacheMemoryTracker {
    public:
        static constexpr ui64 InitialBuildMemoryBytes = 4 * 1024 * 1024;

        explicit THnswCacheMemoryTracker(bool growthHeadroom = false);

        static ui64 AllocateOwner() noexcept;
        ui64 GetAdmissionDeficit() const;
        bool CanRebuildEvicted(ui64 bytes) const;
        ui64 RetireForAdmission(ui64 owner);
        void SetReclaimable(ui64 bytes);
        ui64 RetireIfOverLimit(ui64 owner);
        void Retire(ui64 owner);
        bool IsRetiring(ui64 owner) const;
        // Replace the owner's estimate for its next build attempt.
        void Request(ui64 bytes, ui64 owner);
        ui64 GetDemand(ui64 owner) const;
        void SetConsumer(TIntrusivePtr<NMemory::IMemoryConsumer> consumer);
        void SetLimit(ui64 limit) noexcept;
        bool HasLimit() const noexcept;
        ui64 GetLimit() const noexcept;
        ui64 GetUsed() const noexcept;
        ui64 GetUsed(ui64 owner) const noexcept;
        THashMap<ui64, ui64> GetUsageByOwner() const;
        bool TryAcquire(ui64 bytes, ui64 owner = 0, bool requestOnFailure = true);
        bool TryAcquireForRebuild(ui64 bytes, ui64 owner);
        bool TryGrowColdBuildReservation(ui64 requiredBytes, ui64& reservedBytes, ui64 owner);
        bool TryAcquireOptional(ui64 bytes, ui64 owner);
        void Release(ui64 bytes, ui64 owner = 0) noexcept;
        void ResetDemand(ui64 owner = 0);

    private:
        enum class EFailureDemand {
            None,
            Exact,
            Geometric,
        };

        static ui64 SaturatingAdd(ui64 a, ui64 b);
        bool TryAcquireLocked(ui64 bytes, ui64 owner, EFailureDemand failureDemand);
        void Report();
        ui64 CapRetryDemand(unsigned __int128 demand, unsigned __int128 reservationDemand) const;
        ui64 GetAdmissionDeficit(ui64 available, ui64 excludedOwner) const;

        struct TAccount {
            ui64 Used = 0;
            ui64 RetryDemand = 0;
            ui64 ReservationDemand = 0;
            ui64 FailedDemand = 0;
            bool Retiring = false;

            ui64 GetDemandFromReservations() const {
                return Max(Used, ReservationDemand);
            }

            ui64 GetDemand() const {
                return Max(RetryDemand, GetDemandFromReservations());
            }
        };

        void AddDemand(const TAccount& account);
        void RemoveDemand(const TAccount& account);

        THashMap<ui64, TAccount> Accounts;
        mutable std::mutex Mutex;
        const bool GrowthHeadroom;
        ui64 Limit = 0;
        bool LimitKnown = false;
        ui64 Used = 0;
        ui64 Reclaimable = 0;
        ui64 RetiringBytes = 0;
        unsigned __int128 TotalDemand = 0;
        unsigned __int128 TotalReservationDemand = 0;
        TIntrusivePtr<NMemory::IMemoryConsumer> Consumer;
    };

    std::shared_ptr<void> TryReserveHnswMemory(
        const std::shared_ptr<THnswCacheMemoryTracker>& tracker, ui64 bytes, ui64 owner = 0, bool requestOnFailure = true);

} // namespace NKikimr::NDataShard
