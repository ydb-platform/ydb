#pragma once

#include "partition_direct_service.h"

#include <ydb/core/nbs/cloud/storage/core/libs/coroutine/executor.h>

#include <util/generic/vector.h>

namespace NYdb::NBS::NBlockStore {

////////////////////////////////////////////////////////////////////////////////

struct TPartitionDirectServiceMock: public IPartitionDirectService
{
    explicit TPartitionDirectServiceMock(bool dropScheduledCallbacks = false)
        : DropScheduledCallbacks(dropScheduledCallbacks)
    {}

    TVolumeConfigPtr VolumeConfig;
    bool DropScheduledCallbacks = false;
    TVector<size_t> AddHostRequests;
    ui64 LsnGenerator = 0;

    [[nodiscard]] TVolumeConfigPtr GetVolumeConfig() const override
    {
        return VolumeConfig;
    }

    NWilson::TSpan CreteRootSpan(TStringBuf name) override
    {
        Y_UNUSED(name);
        return {};
    }

    void ScheduleAfterDelay(
        TExecutorPtr executor,
        TDuration delay,
        TCallback callback) override
    {
        Y_UNUSED(delay);
        if (DropScheduledCallbacks) {
            return;
        }
        executor->ExecuteSimple(std::move(callback));
    }

    std::function<void(TCallback)> PersistConfigHandler;

    void UpdateVChunkConfig(
        const NStorage::NPartitionDirect::TVChunkConfig& cfg,
        TCallback onPersisted) override
    {
        Y_UNUSED(cfg);
        if (PersistConfigHandler) {
            PersistConfigHandler(std::move(onPersisted));
        } else {
            onPersisted();
        }
    }

    void RequestAddHost(size_t directBlockGroupId) override
    {
        AddHostRequests.push_back(directBlockGroupId);
    }

    ui64 GenerateLsn() override
    {
        return ++LsnGenerator;
    }
};

using TPartitionDirectServiceMockPtr =
    std::shared_ptr<TPartitionDirectServiceMock>;

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore
