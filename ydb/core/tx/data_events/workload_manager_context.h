#pragma once

#include <ydb/core/resource_pools/resource_pool_settings.h>

#include <util/generic/string.h>

namespace NKikimr {

struct TWorkloadManagerContext {
    TString DatabaseId;
    TString PoolId;

    template <typename TRecord>
    void ApplyToShardRequest(TRecord& record) const {
        if (!PoolId.empty() && PoolId != NResourcePool::DEFAULT_POOL_ID) {
            record.SetDatabaseId(DatabaseId);
            record.SetPoolId(PoolId);
        }
    }
};

} // namespace NKikimr
