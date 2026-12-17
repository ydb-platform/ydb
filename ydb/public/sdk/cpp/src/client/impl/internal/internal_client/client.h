#pragma once

#include <ydb/public/sdk/cpp/src/client/impl/internal/internal_header.h>

#include <ydb/public/sdk/cpp/src/client/impl/internal/common/types.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/ydb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/core_facility/core_facility.h>

#include <library/cpp/threading/future/future.h>
#include <library/cpp/logger/log.h>

#include <functional>

namespace NMonitoring {
    class IMetricRegistry;
    class TMetricRegistry;
}

namespace NYdb::inline Dev::NMetrics {
    class IMetricRegistry;
}

namespace NYdb::inline Dev {

class TDbDriverState;
struct TListEndpointsResult;

class IInternalClient {
public:
    virtual NYdbGrpc::IQueueClientContextPtr CreateContext() = 0;
    virtual NThreading::TFuture<TListEndpointsResult> GetEndpoints(std::shared_ptr<TDbDriverState> dbState,
        const std::string& hash, TDeadline deadline, NYdbGrpc::IQueueClientContextPtr context) = 0;
    virtual void CompleteDiscovery(NThreading::TPromise<TPlainStatus> completed,
        TPlainStatus status, NThreading::TPromise<void> ready) = 0;
    virtual TListEndpointsResult MutateDiscovery(TListEndpointsResult result, const TDbDriverState* dbState) = 0;
    virtual void AddPeriodicTask(TPeriodicCb&& cb, TDeadline::Duration period) = 0;
    virtual void PostToResponseQueue(std::function<void()>&& f) = 0;
#ifndef YDB_GRPC_BYPASS_CHANNEL_POOL
    virtual void DeleteChannels(const std::vector<std::string>& endpoints) = 0;
#endif
    virtual TDuration GetGrpcChannelCloseTimeout() const = 0;
    virtual TBalancingPolicy::TImpl GetBalancingSettings() const = 0;
    virtual bool StartStatCollecting(::NMonitoring::IMetricRegistry* sensorsRegistry) = 0;
    virtual ::NMonitoring::TMetricRegistry* GetMetricRegistry() = 0;
    virtual std::shared_ptr<NMetrics::IMetricRegistry> GetExternalMetricRegistry() const = 0;
    virtual const TLog& GetLog() const = 0;
};

} // namespace NYdb
