#pragma once

#include <ydb/public/sdk/cpp/src/client/impl/internal/internal_header.h>

#include <ydb/public/api/protos/ydb_discovery.pb.h>
#include <ydb/public/sdk/cpp/src/client/impl/internal/common/balancing_policies.h>
#include <ydb/public/sdk/cpp/src/client/impl/internal/internal_client/client.h>
#include <ydb/public/sdk/cpp/src/client/impl/internal/plain_status/status.h>
#include <ydb/public/sdk/cpp/src/client/impl/endpoints/endpoints.h>

#include <library/cpp/threading/future/future.h>

#include <mutex>

namespace NYdb::inline Dev {

constexpr int PESSIMIZATION_DISCOVERY_THRESHOLD = 50; // percent of endpoints pessimized by transport error to start recheck
constexpr TDuration ENDPOINT_UPDATE_PERIOD = TDuration::Minutes(1); // period to perform endpoints update in "normal" case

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
};

class TEndpointPool {
public:
    TEndpointPool(TListEndpointsResultProvider&& provider, IInternalClient* client);
    ~TEndpointPool();
    enum class EUpdate { FullRefresh, UserRequest, RenewLongPoll };
    std::pair<NThreading::TFuture<TEndpointUpdateResult>, bool> UpdateAsync(
        EUpdate reason = EUpdate::FullRefresh, std::function<void(const TEndpointUpdateResult&)> onUpdate = {});
    std::string GetInFlightSnapshotHash();
    using TLongPollCallback = std::function<void(TDeadline::TimePoint)>;
    void SetLongPollCallback(TLongPollCallback callback);
    void SetLongPollContext(const NYdbGrpc::IQueueClientContextPtr& context);
    void CancelLongPoll();
    TEndpointRecord GetEndpoint(const TEndpointKey& preferredEndpoint, bool onlyPreferred = false,
                                TSessionNodeSnapshot* sessionNodes = nullptr) const;
    std::shared_ptr<const TSessionNode> FindSessionOwner(const TSessionNodeSnapshot& snapshot, const TEndpointKey& owner) const {
        auto node = Elector_.FindSessionOwner(snapshot, owner);
        if (node || !snapshot) {
            return node;
        }
        static const auto missing = std::make_shared<const TSessionNode>(0, true);
        return missing;
    }
    void ObserveNodeRemoval(std::weak_ptr<INodeRemovalObserver> observer) { Elector_.ObserveNodeRemoval(std::move(observer)); }
    TDuration TimeSinceLastUpdate() const;
    void BanEndpoint(const std::string& endpoint, const std::stop_token& calls = {});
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
    class TEndpointCalls;
    TListEndpointsResultProvider Provider_;
    std::shared_ptr<TEndpointCalls> EndpointCalls_;
    std::mutex Mutex_;
    std::string SnapshotHash_;
    TLongPollCallback LongPollCallback_;
    bool RenewalPending_ = false;
    TDeadline::TimePoint NextPollAt_ = TDeadline::TimePoint::min();
    TDeadline::TimePoint NextProbeAt_ = TDeadline::TimePoint::min();
    bool LongPollFailed_ = false;
    bool LongPollInFlight_ = false;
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
