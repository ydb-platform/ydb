#define INCLUDE_YDB_INTERNAL_H
#include "endpoint_pool.h"

namespace NYdb::inline Dev {

namespace {
constexpr auto LONG_POLL_MIN_INTERVAL = std::chrono::milliseconds(250);
}

TEndpointPool::TEndpointPool(TListEndpointsResultProvider&& provider, const IInternalClient* client, std::function<TDeadline::TimePoint()> now)
    : Provider_(provider)
    , Now_(std::move(now))
    , LastUpdateTime_(TInstant::Zero().MicroSeconds())
    , BalancingPolicy_(client->GetBalancingSettings())
{}

TEndpointPool::~TEndpointPool() {
    try {
        NThreading::TFuture<TEndpointUpdateResult> future;
        {
            std::lock_guard guard(Mutex_);
            if (DiscoveryPromise_.Initialized()) {
               future = DiscoveryPromise_.GetFuture();
            }
        }
        if (future.Initialized()) {
            future.Wait();
        }
    } catch (...) {
        Y_ABORT("Unexpected exception from endpoint pool dtor");
    }
}

TEndpointPool::TUpdate TEndpointPool::UpdateAsync(
    EUpdate reason, std::function<void(const TEndpointUpdateResult&)> onUpdate, TDeadline::TimePoint scheduledAt) {
    const bool recovery = reason == EUpdate::RecoveryRequest;
    const bool userRequest = recovery || reason == EUpdate::UserRequest;
    TUpdate started;
    bool hadSnapshotHash;
    bool inPollBackoff;
    {
        std::unique_lock guard(Mutex_);
        const auto now = Now_();
        inPollBackoff = now < NextProbeAt_;
        const bool renewal = reason == EUpdate::RenewLongPoll;
        if (renewal) {
            if (RenewalAt_ != scheduledAt) {
                return {};
            }
            RenewalAt_.reset();
        }
        if (DiscoveryPromise_.Initialized()) {
            if (LongPollInFlight_) {
                if (reason == EUpdate::FullRefresh) {
                    FullRefreshRequested_ = true;
                    auto context = LongPollContext_.lock();
                    guard.unlock();
                    if (context) {
                        context->Cancel();
                    }
                }
                return {}; // Requests only wait for a bounded, hashless refresh.
            }
            return {DiscoveryPromise_.GetFuture(), false, WatchRequestContext_ || recovery};
        }
        const bool needsFullRefresh = FullRefreshRequested_ || NeedsFullRefresh();
        const bool longPoll = renewal && !needsFullRefresh && !SnapshotHash_.empty();
        const auto nextPoll = std::max(NextPollAt_, NextProbeAt_);
        if (longPoll && now < nextPoll) {
            auto reschedule = PrepareRenewal(nextPoll);
            guard.unlock();
            reschedule();
            return {};
        }
        if ((renewal && !longPoll && !needsFullRefresh) ||
            (userRequest && !SnapshotHash_.empty() &&
                (inPollBackoff ? now < NextDemandRefreshAt_ : RenewalAt_ && !needsFullRefresh))) {
            return {};
        }
        FullRefreshRequested_ = false;
        LongPollInFlight_ = longPoll;
        if (LongPollInFlight_) {
            NextPollAt_ = now + LONG_POLL_MIN_INTERVAL;
        }
        DiscoveryPromise_ = NThreading::NewPromise<TEndpointUpdateResult>();
        hadSnapshotHash = !SnapshotHash_.empty();
        WatchRequestContext_ = hadSnapshotHash || inPollBackoff || recovery;
        started = {DiscoveryPromise_.GetFuture(), true, WatchRequestContext_};
    }
    const bool demandProbe = userRequest && hadSnapshotHash && inPollBackoff;
    auto handler = [this, hadSnapshotHash, demandProbe, onUpdate = std::move(onUpdate)](const TAsyncListEndpointsResult& future) {
        TListEndpointsResult result = future.GetValue();
        std::vector<std::string> removed;
        if (result.DiscoveryStatus.Ok() && !result.Unchanged) {
            std::vector<TEndpointRecord> records;
            // Is used to convert float to integer load factor
            // same integer values will be selected randomly.
            const float multiplicator = 10.0;
            std::string selfLocation = result.Result.self_location();
            std::unordered_map<std::string, Ydb::Bridge::PileState> pileStates;
            for (const auto& pile : result.Result.pile_states()) {
                pileStates[pile.pile_name()] = pile;
            }

            for (const auto& endpoint : result.Result.endpoints()) {
                std::int32_t loadFactor = static_cast<std::int32_t>(multiplicator * std::min(LoadMax, std::max(LoadMin, endpoint.load_factor())));
                std::uint64_t nodeId = endpoint.node_id();
                std::string location = endpoint.location();
                if (!IsPreferredEndpoint(endpoint, selfLocation, pileStates)) {
                    // Location mismatch, shift this endpoint
                    loadFactor += GetLocalityShift();
                }

                std::string sslTargetNameOverride = endpoint.ssl_target_name_override();
                auto getIpSslTargetNameOverride = [&]() -> std::string {
                    if (!sslTargetNameOverride.empty()) {
                        return sslTargetNameOverride;
                    }
                    if (endpoint.ssl()) {
                        return endpoint.address();
                    }
                    return std::string();
                };

                bool addDefault = true;
                for (const auto& addr : endpoint.ip_v6()) {
                    if (addr.empty()) {
                        continue;
                    }
                    TStringBuilder endpointBuilder;
                    endpointBuilder << "ipv6:";
                    if (addr[0] != '[') {
                        endpointBuilder << "[";
                    }
                    endpointBuilder << addr;
                    if (addr[addr.size()-1] != ']') {
                        endpointBuilder << "]";
                    }
                    endpointBuilder << ":" << endpoint.port();
                    std::string endpointString = std::move(endpointBuilder);
                    records.emplace_back(std::move(endpointString), loadFactor, getIpSslTargetNameOverride(), nodeId, location);
                    addDefault = false;
                }
                for (const auto& addr : endpoint.ip_v4()) {
                    if (addr.empty()) {
                        continue;
                    }
                    std::string endpointString =
                        TStringBuilder()
                            << "ipv4:"
                            << addr
                            << ":"
                            << endpoint.port();
                    records.emplace_back(std::move(endpointString), loadFactor, getIpSslTargetNameOverride(), nodeId, location);
                    addDefault = false;
                }
                if (addDefault) {
                    std::string endpointString =
                        TStringBuilder()
                            << endpoint.address()
                            << ":"
                            << endpoint.port();
                    records.emplace_back(std::move(endpointString), loadFactor, std::move(sslTargetNameOverride), nodeId, std::move(location));
                }
            }
            LastUpdateTime_ = TInstant::Now().MicroSeconds();
            removed = Elector_.SetNewState(std::move(records));
        }
        // Only legacy discovery retries the same request after an empty full snapshot.
        const bool retryOnEmpty = !hadSnapshotHash && result.Result.snapshot_hash().empty();
        TEndpointUpdateResult update{std::move(removed), result.DiscoveryStatus, result.Unchanged, retryOnEmpty};
        if (onUpdate) {
            onUpdate(update);
        }
        NThreading::TPromise<TEndpointUpdateResult> promise;
        std::function<void()> renew;
        {
            std::lock_guard guard(Mutex_);
            if (result.DiscoveryStatus.Ok()) {
                SnapshotHash_ = result.Result.snapshot_hash();
                if (SnapshotHash_.empty()) {
                    RenewalAt_.reset();
                } else if (!hadSnapshotHash) {
                    // Hashless replies can still belong to the same recovery chain.
                    DispatchDiscoveryResponses_ = true;
                    LongPollFailed_ = false;
                    NextProbeAt_ = TDeadline::TimePoint::min();
                }
            }
            const auto now = Now_();
            if (demandProbe) {
                NextDemandRefreshAt_ = now + DISCOVERY_RECHECK_PERIOD;
            }
            if (LongPollInFlight_) {
                if (result.Unchanged || result.DiscoveryStatus.Ok()) {
                    if (result.DiscoveryStatus.Status != EStatus::CLIENT_CANCELLED) {
                        LongPollFailed_ = false;
                    }
                } else if (LongPollFailed_) {
                    NextProbeAt_ = now + TDeadline::SafeDurationCast(ENDPOINT_UPDATE_PERIOD);
                    NextDemandRefreshAt_ = now;
                } else {
                    LongPollFailed_ = true;
                    FullRefreshRequested_ = true;
                    LastUpdateTime_ = 0;
                }
            }
            LongPollInFlight_ = false;
            LongPollContext_.reset();
            if (FullRefreshRequested_) {
                renew = PrepareRenewal(now);
            } else if (!SnapshotHash_.empty() &&
                       (result.DiscoveryStatus.Ok() || result.Unchanged || !NeedsFullRefresh())) {
                renew = PrepareRenewal(std::max(NextPollAt_, NextProbeAt_));
            }
            DiscoveryPromise_.Swap(promise);
        }
        promise.SetValue(std::move(update));
        if (renew) {
            renew();
        }
    };

    Provider_().Subscribe(handler);
    return started;
}

std::pair<std::string, bool> TEndpointPool::GetInFlightDiscovery() {
    std::lock_guard guard(Mutex_);
    return {LongPollInFlight_ ? SnapshotHash_ : std::string(), DispatchDiscoveryResponses_};
}

bool TEndpointPool::NeedsFullRefresh() {
    // Periodic full snapshots refresh self_location and rerun the discovery mutator
    // even when the server's snapshot hash has not changed.
    return TimeSinceLastUpdate() > ENDPOINT_UPDATE_PERIOD || GetPessimizationRatio() > PESSIMIZATION_DISCOVERY_THRESHOLD;
}

std::function<void()> TEndpointPool::PrepareRenewal(TDeadline::TimePoint at) {
    // An earlier renewal supersedes the pending timer. Its deadline identifies the current timer.
    if (!LongPollCallback_ || (RenewalAt_ && *RenewalAt_ <= at)) {
        return {};
    }
    RenewalAt_ = at;
    return [callback = LongPollCallback_, at] { callback(at); };
}

void TEndpointPool::SetLongPollCallback(TLongPollCallback callback) {
    std::function<void()> renew;
    {
        std::lock_guard guard(Mutex_);
        LongPollCallback_ = std::move(callback);
        if (!SnapshotHash_.empty() && !DiscoveryPromise_.Initialized()) {
            renew = PrepareRenewal(std::max(NextPollAt_, NextProbeAt_));
        }
    }
    if (renew) {
        renew();
    }
}

void TEndpointPool::SetLongPollContext(const NYdbGrpc::IQueueClientContextPtr& context) {
    bool cancel;
    {
        std::lock_guard guard(Mutex_);
        LongPollContext_ = context;
        cancel = FullRefreshRequested_;
    }
    if (cancel && context) {
        context->Cancel();
    }
}

void TEndpointPool::CancelLongPoll() {
    NYdbGrpc::IQueueClientContextPtr context;
    {
        std::lock_guard guard(Mutex_);
        context = LongPollContext_.lock();
    }
    if (context) {
        context->Cancel();
    }
}

TEndpointRecord TEndpointPool::GetEndpoint(const TEndpointKey& preferredEndpoint, bool onlyPreferred) const {
    return Elector_.GetEndpoint(preferredEndpoint, onlyPreferred);
}

TDuration TEndpointPool::TimeSinceLastUpdate() const {
    auto now = TInstant::Now().MicroSeconds();
    return TDuration::MicroSeconds(now - LastUpdateTime_.load());
}

void TEndpointPool::BanEndpoint(const std::string& endpoint) {
    Elector_.PessimizeEndpoint(endpoint);
}

void TEndpointPool::BanNodeId(std::uint64_t nodeId) {
    Elector_.PessimizeNode(nodeId);
}

int TEndpointPool::GetPessimizationRatio() {
    return Elector_.GetPessimizationRatio();
}

bool TEndpointPool::LinkObjToEndpoint(const TEndpointKey& endpoint, TEndpointObj* obj, const void* tag) {
    return Elector_.LinkObjToEndpoint(endpoint, obj, tag);
}

void TEndpointPool::ForEachEndpoint(const TEndpointElectorSafe::THandleCb& cb, const void* tag) const {
    return Elector_.ForEachEndpoint(cb, 0, std::numeric_limits<std::int32_t>::max(), tag);
}

void TEndpointPool::ForEachLocalEndpoint(const TEndpointElectorSafe::THandleCb& cb, const void* tag) const {
    return Elector_.ForEachEndpoint(cb, 0, GetLocalityShift() - 1, tag);
}

void TEndpointPool::ForEachForeignEndpoint(const TEndpointElectorSafe::THandleCb& cb, const void* tag) const {
    return Elector_.ForEachEndpoint(cb, GetLocalityShift(), std::numeric_limits<std::int32_t>::max() - 1, tag);
}

TBalancingPolicy::TImpl::EPolicyType TEndpointPool::GetBalancingPolicyType() const {
    return BalancingPolicy_.PolicyType;
}

void TEndpointPool::SetStatCollector(NSdkStats::TStatCollector& statCollector) {
    if (!statCollector.IsCollecting())
        return;
    Elector_.SetStatCollector(statCollector.GetEndpointElectorStatCollector());
    StatCollector_ = &statCollector;
}

constexpr std::int32_t TEndpointPool::GetLocalityShift() {
    return LoadMax * Multiplicator;
}

bool TEndpointPool::IsPreferredEndpoint(const Ydb::Discovery::EndpointInfo& endpoint,
                                        const std::string& selfLocation,
                                        const std::unordered_map<std::string, Ydb::Bridge::PileState>& pileStates) const {
    switch (BalancingPolicy_.PolicyType) {
        case TBalancingPolicy::TImpl::EPolicyType::UseAllNodes:
            return true;
        case TBalancingPolicy::TImpl::EPolicyType::UsePreferableLocation:
            return endpoint.location() == BalancingPolicy_.Location.value_or(selfLocation);
        case TBalancingPolicy::TImpl::EPolicyType::UsePreferablePileState:
            if (auto it = pileStates.find(endpoint.bridge_pile_name()); it != pileStates.end()) {
                return GetPileState(it->second.state()) == BalancingPolicy_.PileState;
            }
            return true;
    }
    return true;
}

EPileState TEndpointPool::GetPileState(const Ydb::Bridge::PileState::State& state) const {
    switch (state) {
        case Ydb::Bridge::PileState::PRIMARY:
            return EPileState::PRIMARY;
        case Ydb::Bridge::PileState::PROMOTED:
            return EPileState::PROMOTED;
        case Ydb::Bridge::PileState::SYNCHRONIZED:
            return EPileState::SYNCHRONIZED;
        case Ydb::Bridge::PileState::NOT_SYNCHRONIZED:
            return EPileState::NOT_SYNCHRONIZED;
        case Ydb::Bridge::PileState::SUSPENDED:
            return EPileState::SUSPENDED;
        case Ydb::Bridge::PileState::DISCONNECTED:
            return EPileState::DISCONNECTED;
        case Ydb::Bridge::PileState::INACTIVE:
            return EPileState::INACTIVE;
        case Ydb::Bridge::PileState::HOT_STANDBY:
            return EPileState::HOT_STANDBY;
        case Ydb::Bridge::PileState::UNSPECIFIED:
        case Ydb::Bridge::PileState_State_PileState_State_INT_MIN_SENTINEL_DO_NOT_USE_:
        case Ydb::Bridge::PileState_State_PileState_State_INT_MAX_SENTINEL_DO_NOT_USE_:
            return EPileState::UNSPECIFIED;
    }
}

} // namespace NYdb
