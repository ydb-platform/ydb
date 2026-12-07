#pragma once

#include <ydb/public/sdk/cpp/src/client/impl/internal/internal_header.h>

#include <ydb/public/api/protos/ydb_discovery.pb.h>
#include <ydb/public/sdk/cpp/src/client/impl/internal/common/balancing_policies.h>
#include <ydb/public/sdk/cpp/src/client/impl/internal/internal_client/client.h>
#include <ydb/public/sdk/cpp/src/client/impl/internal/plain_status/status.h>
#include <ydb/public/sdk/cpp/src/client/impl/endpoints/endpoints.h>

#include <library/cpp/threading/future/future.h>

#include <mutex>
#include <optional>

namespace NYdb::inline Dev {

constexpr int PESSIMIZATION_DISCOVERY_THRESHOLD = 50; // percent of endpoints pessimized by transport error to start recheck
constexpr TDuration ENDPOINT_UPDATE_PERIOD = TDuration::Minutes(1); // period to perform endpoints update in "normal" case
constexpr auto DISCOVERY_RECHECK_PERIOD = std::chrono::seconds(5);

struct TListEndpointsResult {
    Ydb::Discovery::ListEndpointsResult Result;
    TPlainStatus DiscoveryStatus;
    bool Unchanged = false;
};

using TAsyncListEndpointsResult = NThreading::TFuture<TListEndpointsResult>;
using TListEndpointsResultProvider = std::function<TAsyncListEndpointsResult()>;

struct TEndpointUpdateResult {
    std::vector<std::string> Removed;
    TPlainStatus DiscoveryStatus;
    bool Unchanged = false;
    bool RetryOnEmpty = false;
};

class TEndpointPool {
public:
    TEndpointPool(TListEndpointsResultProvider&& provider, IInternalClient* client);
    ~TEndpointPool();
    enum class EUpdate { FullRefresh, UserRequest, RenewLongPoll, RecoveryRequest };
    struct TUpdate {
        NThreading::TFuture<TEndpointUpdateResult> Future;
        bool WatchRequestContext = false;
        NYdbGrpc::IQueueClientContextPtr RefreshDone;
    };
    TUpdate UpdateAsync(
        EUpdate reason = EUpdate::FullRefresh, std::function<void(const TEndpointUpdateResult&)> onUpdate = {});
    std::string GetInFlightSnapshotHash();
    using TLongPollCallback = std::function<void(TDeadline::TimePoint)>;
    void SetLongPollCallback(TLongPollCallback callback, std::function<TDeadline::TimePoint()> now = TDeadline::Clock::now);
    void SetLongPollContext(const NYdbGrpc::IQueueClientContextPtr& context);
    void CancelLongPoll();
    TEndpointRecord GetEndpoint(const TEndpointKey& preferredEndpoint, bool onlyPreferred = false) const;
    TDuration TimeSinceLastUpdate() const;
    void BanEndpoint(const std::string& endpoint);
    void BanNodeId(std::uint64_t nodeId);
    int GetPessimizationRatio();
    bool LinkObjToEndpoint(const TEndpointKey& endpoint, TEndpointObj* obj, const void* tag);
    void ForEachEndpoint(const TEndpointElectorSafe::THandleCb& cb, const void* tag) const;
    void ForEachLocalEndpoint(const TEndpointElectorSafe::THandleCb& cb, const void* tag) const;
    void ForEachForeignEndpoint(const TEndpointElectorSafe::THandleCb& cb, const void* tag) const;
    TBalancingPolicy::TImpl::EPolicyType GetBalancingPolicyType() const;
    // TODO: Remove this mess
    void SetStatCollector(NSdkStats::TStatCollector& statCollector);
    static constexpr std::int32_t GetLocalityShift();

private:
    bool IsPreferredEndpoint(const Ydb::Discovery::EndpointInfo& endpoint,
                             const std::string& selfLocation,
                             const std::unordered_map<std::string, Ydb::Bridge::PileState>& pileStates) const;
    EPileState GetPileState(const Ydb::Bridge::PileState::State& state) const;
    bool NeedsFullRefresh();
    std::function<void()> PrepareRenewal(TDeadline::TimePoint at);

private:
    TListEndpointsResultProvider Provider_;
    IInternalClient* const Client_;
    std::mutex Mutex_;
    std::string SnapshotHash_;
    TLongPollCallback LongPollCallback_;
    std::function<TDeadline::TimePoint()> Now_ = TDeadline::Clock::now;
    std::optional<TDeadline::TimePoint> RenewalAt_;
    TDeadline::TimePoint NextPollAt_ = TDeadline::TimePoint::min();
    TDeadline::TimePoint NextProbeAt_ = TDeadline::TimePoint::min();
    TDeadline::TimePoint NextDemandRefreshAt_ = TDeadline::TimePoint::min();
    bool LongPollFailed_ = false;
    bool LongPollInFlight_ = false;
    std::weak_ptr<NYdbGrpc::IQueueClientContext> RefreshDone_;
    bool WatchRequestContext_ = false; // Late joiners inherit the in-flight refresh policy.
    bool FullRefreshRequested_ = false;
    std::weak_ptr<NYdbGrpc::IQueueClientContext> LongPollContext_;
    TEndpointElectorSafe Elector_;
    NThreading::TPromise<TEndpointUpdateResult> DiscoveryPromise_;
    std::atomic_uint64_t LastUpdateTime_;
    const TBalancingPolicy::TImpl BalancingPolicy_;

    NSdkStats::TStatCollector* StatCollector_ = nullptr;

    // Max, min load factor returned by discovery service
    static constexpr float LoadMax = 100.0;
    static constexpr float LoadMin = -100.0;
    // Is used to convert float to integer load factor
    // same integer values will be selected randomly.
    static constexpr float Multiplicator = 10.0;
};

} // namespace NYdb
