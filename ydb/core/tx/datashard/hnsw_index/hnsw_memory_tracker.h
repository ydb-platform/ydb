#pragma once

#include <ydb/core/base/memory_controller_iface.h>

#include <util/generic/hash.h>

#include <memory>
#include <mutex>

namespace NKikimr::NDataShard {

    // Node-wide reservations for shared graphs, scan buffers and private journals.
    class THnswCacheMemoryTracker {
    public:
        explicit THnswCacheMemoryTracker(bool growthHeadroom = false);

        static ui64 AllocateOwner() noexcept;
        ui64 GetAdmissionDeficit() const;
        bool CanRebuildEvicted(ui64 bytes) const;
        ui64 RetireForAdmission(ui64 owner);
        void SetReclaimable(ui64 bytes);
        ui64 RetireIfOverLimit(ui64 owner);
        void Retire(ui64 owner);
        bool IsRetiring(ui64 owner) const;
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
        bool TryAcquireOptional(ui64 bytes, ui64 owner);
        void Release(ui64 bytes, ui64 owner = 0) noexcept;
        void ResetDemand(ui64 owner = 0);

    private:
        static ui64 SaturatingAdd(ui64 a, ui64 b);
        bool TryAcquireLocked(ui64 bytes, ui64 owner, bool requestOnFailure);
        void Report();
        ui64 GetRequiredBytes() const;
        ui64 GetAdmissionDeficit(ui64 available, ui64 excludedOwner) const;

        struct TAccount {
            ui64 Used = 0;
            ui64 Demand = 0;
            ui64 FailedDemand = 0;
            bool Retiring = false;

            ui64 GetExcessDemand() const {
                return Demand > Used ? Demand - Used : 0;
            }
        };
        THashMap<ui64, TAccount> Accounts;
        mutable std::mutex Mutex;
        const bool GrowthHeadroom;
        ui64 Limit = 0;
        bool LimitKnown = false;
        ui64 Used = 0;
        ui64 Reclaimable = 0;
        ui64 RetiringBytes = 0;
        unsigned __int128 ExcessDemand = 0;
        TIntrusivePtr<NMemory::IMemoryConsumer> Consumer;
    };

    std::shared_ptr<void> TryReserveHnswMemory(
        const std::shared_ptr<THnswCacheMemoryTracker>& tracker, ui64 bytes, ui64 owner = 0, bool requestOnFailure = true);

} // namespace NKikimr::NDataShard
