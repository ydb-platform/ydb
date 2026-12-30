#pragma once

#include "kqp_compute_scheduler_service.h"
#include "tree/dynamic.h"
#include "tree/snapshot.h"

namespace NKikimr::NKqp::NScheduler {

// Concise setup for existing scheduling tests. Every helper publishes a complete
// configuration, and replacing attributes resets omitted fields to defaults.
class TTestComputeScheduler : public TComputeScheduler {
public:
    using TComputeScheduler::TComputeScheduler;

    NHdrf::NSnapshot::TRootPtr UpdateFairShare() {
        LastSnapshot = TComputeScheduler::UpdateFairShare();
        return LastSnapshot;
    }

    NHdrf::NSnapshot::TRootPtr GetLastSnapshot() const {
        return LastSnapshot;
    }

    NHdrf::NSnapshot::TDatabasePtr GetSnapshotDatabase(const NHdrf::TDatabaseId& databaseId) const {
        return LastSnapshot ? LastSnapshot->GetDatabase(databaseId) : nullptr;
    }

    NHdrf::NSnapshot::TDatabasePtr GetSnapshotDatabase(const NHdrf::NDynamic::TQueryPtr& query) const {
        return GetSnapshotDatabase(query->GetFullPoolId().DatabaseId);
    }

    NHdrf::NSnapshot::TPoolPtr GetSnapshotPool(const NHdrf::TDatabaseId& databaseId, const NHdrf::TPoolId& poolId) const {
        const auto db = GetSnapshotDatabase(databaseId);
        return db ? std::static_pointer_cast<NHdrf::NSnapshot::TPool>(db->GetPool(poolId)) : nullptr;
    }

    NHdrf::NSnapshot::TPoolPtr GetSnapshotPool(const NHdrf::NDynamic::TQueryPtr& query) const {
        const auto fullId = query->GetFullPoolId();
        return GetSnapshotPool(fullId.DatabaseId, fullId.PoolId);
    }

    void SetTotalCpuLimit(ui64 cpu) {
        auto config = GetStaticTree()->Clone();
        config->TotalCpuLimit = cpu;
        UpdateConfiguration(std::move(config));
    }

    void SetTotalMemoryLimit(ui64 bytes) {
        auto config = GetStaticTree()->Clone();
        config->TotalMemoryLimit = bytes;
        UpdateConfiguration(std::move(config));
    }

    void SetMandatoryMemoryReserve(double percent) {
        auto config = GetStaticTree()->Clone();
        config->MandatoryMemoryReservePercent = percent;
        UpdateConfiguration(std::move(config));
    }

    void AddOrUpdateDatabase(const NHdrf::TDatabaseId& databaseId, const NHdrf::TStaticAttributes& attrs) {
        auto config = GetStaticTree()->Clone();
        config->GetOrCreateDatabase(databaseId).SetAttributes(attrs);
        UpdateConfiguration(std::move(config));
    }

    void AddOrUpdatePool(const NHdrf::TDatabaseId& databaseId, const NHdrf::TPoolId& poolId, const NHdrf::TStaticAttributes& attrs) {
        auto config = GetStaticTree()->Clone();
        config->GetOrCreateDatabase(databaseId).GetOrCreatePool(poolId).SetAttributes(attrs);
        UpdateConfiguration(std::move(config));
    }

private:
    NHdrf::NSnapshot::TRootPtr LastSnapshot;
};

} // namespace NKikimr::NKqp::NScheduler
