#define INCLUDE_YDB_INTERNAL_H
#include "endpoint_pool.h"

#include <list>

namespace NYdb::inline Dev {

namespace {
constexpr auto LONG_POLL_MIN_INTERVAL = std::chrono::milliseconds(250);
}

class TEndpointPool::TClosingChannels : public std::enable_shared_from_this<TClosingChannels> {
    using TChannel = std::shared_ptr<TEndpointChannel>;
    using TDeadlines = std::list<std::pair<TDeadline, std::string>>;
    struct TEntry {
        TChannel Channel;
        std::optional<TDeadlines::iterator> Closing;
    };

public:
    TClosingChannels(IInternalClient& client, std::shared_ptr<NYdbGrpc::TChannelPool> pool)
        : Client_(client), Pool_(std::move(pool)), Timeout_(TDeadline::SafeDurationCast(client.GetGrpcChannelCloseTimeout())) {}

    ~TClosingChannels() {
        if (auto alarm = Alarm_.lock()) {
            alarm->Cancel();
        }
        for (const auto& [_, entry] : Channels_) {
            Close(entry.Channel);
        }
    }

    void Attach(std::vector<TEndpointRecord>& records) {
        std::vector<TChannel> expired;
        {
            std::lock_guard guard(Mutex_);
            const auto now = TDeadline::Now();
            for (auto& record : records) {
                auto& entry = Channels_[record.Endpoint];
                if (entry.Closing) {
                    const auto it = *entry.Closing;
                    if (it->first <= now) {
                        expired.push_back(std::move(entry.Channel));
                    }
                    Deadlines_.erase(it);
                    entry.Closing.reset();
                }
                if (!entry.Channel) {
                    static std::atomic_uint64_t nextId{0};
                    entry.Channel = std::make_shared<TEndpointChannel>(nextId.fetch_add(1, std::memory_order_relaxed));
                }
                record.Channel = entry.Channel;
            }
        }
        for (const auto& channel : expired) {
            Close(channel);
        }
    }

    void Retire(const std::vector<std::string>& removed = {}) {
        std::vector<TChannel> expired;
        std::optional<TDeadline> next;
        {
            std::lock_guard guard(Mutex_);
            const auto now = TDeadline::Now();
            for (const auto& address : removed) {
                Channels_.at(address).Closing = Deadlines_.emplace(Deadlines_.end(), now + Timeout_, address);
            }
            if (!removed.empty() && AlarmPending_) {
                return;
            }
            while (!Deadlines_.empty()) {
                const auto& [deadline, address] = Deadlines_.front();
                if (now < deadline) {
                    next = deadline;
                    break;
                }
                expired.push_back(std::move(Channels_.extract(address).mapped().Channel));
                Deadlines_.pop_front();
            }
            AlarmPending_ = next.has_value();
        }
        for (const auto& channel : expired) {
            Close(channel);
        }
        if (next) {
            if (auto context = Client_.CreateContext()) {
                Alarm_ = context;
                auto delay = std::chrono::ceil<std::chrono::microseconds>(next->GetTimePoint() - TDeadline::Clock::now());
                Client_.ScheduleCallback(TDuration::MicroSeconds(std::max(delay, delay.zero()).count()),
                    [weak = weak_from_this(), context](bool ok) {
                        if (auto self = weak.lock(); ok && self) {
                            self->Retire();
                        }
                    }, context);
            }
        }
    }

private:
    void Close(const TChannel& channel) const {
        channel->Calls.request_stop();
        if (Pool_) {
            Pool_->DeleteChannel(channel->CacheKey);
        }
    }

    IInternalClient& Client_;
    const std::shared_ptr<NYdbGrpc::TChannelPool> Pool_;
    const TDeadline::Duration Timeout_;
    std::mutex Mutex_;
    std::unordered_map<std::string, TEntry> Channels_;
    TDeadlines Deadlines_;
    bool AlarmPending_ = false;
    std::weak_ptr<NYdbGrpc::IQueueClientContext> Alarm_;
};

TEndpointPool::TEndpointPool(TListEndpointsResultProvider&& provider, IInternalClient* client)
    : Provider_(std::move(provider))
    , ChannelPool_(client->GetChannelPool())
    , ClosingChannels_(client->GetGrpcChannelCloseTimeout() == TDuration::Max()
        ? nullptr : std::make_shared<TClosingChannels>(*client, ChannelPool_))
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

std::pair<NThreading::TFuture<TEndpointUpdateResult>, bool> TEndpointPool::UpdateAsync(
    EUpdate reason, std::function<void(const TEndpointUpdateResult&)> onUpdate) {
    NThreading::TFuture<TEndpointUpdateResult> future;
    {
        std::unique_lock guard(Mutex_);
        const bool renewal = reason == EUpdate::RenewLongPoll;
        if (renewal) {
            RenewalPending_ = false;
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
            return {DiscoveryPromise_.GetFuture(), false};
        }
        const auto now = TDeadline::Clock::now();
        const bool needsFullRefresh = FullRefreshRequested_ || NeedsFullRefresh();
        const bool longPoll = renewal && !needsFullRefresh && !SnapshotHash_.empty() && now >= NextProbeAt_;
        if (longPoll && now < NextPollAt_) {
            auto reschedule = PrepareRenewal(NextPollAt_);
            guard.unlock();
            reschedule();
            return {};
        }
        if ((renewal && !longPoll && !needsFullRefresh) ||
            (reason == EUpdate::UserRequest && !SnapshotHash_.empty() && !needsFullRefresh)) {
            return {};
        }
        FullRefreshRequested_ = false;
        LongPollInFlight_ = longPoll;
        if (LongPollInFlight_) {
            NextPollAt_ = now + LONG_POLL_MIN_INTERVAL;
        }
        DiscoveryPromise_ = NThreading::NewPromise<TEndpointUpdateResult>();
        future = DiscoveryPromise_.GetFuture();
    }
    auto handler = [this, onUpdate = std::move(onUpdate)](const TAsyncListEndpointsResult& future) {
        TListEndpointsResult result = future.GetValue();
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
            if (ClosingChannels_) {
                ClosingChannels_->Attach(records);
            }
            Elector_.SetNewState(std::move(records), [this](const auto& removed) {
                if (ClosingChannels_) {
                    ClosingChannels_->Retire(removed);
                } else if (ChannelPool_) {
                    for (const auto& address : removed) {
                        ChannelPool_->DeleteChannel(address);
                    }
                }
            });
        }
        TEndpointUpdateResult update{result.DiscoveryStatus, result.Unchanged};
        if (onUpdate) {
            onUpdate(update);
        }
        NThreading::TPromise<TEndpointUpdateResult> promise;
        std::function<void()> renew;
        {
            std::lock_guard guard(Mutex_);
            if (result.DiscoveryStatus.Ok()) {
                SnapshotHash_ = result.Result.snapshot_hash();
            }
            const auto now = TDeadline::Clock::now();
            if (LongPollInFlight_) {
                if (result.Unchanged || result.DiscoveryStatus.Ok()) {
                    if (result.DiscoveryStatus.Status != EStatus::CLIENT_CANCELLED) {
                        LongPollFailed_ = false;
                    }
                } else if (LongPollFailed_) {
                    NextProbeAt_ = now + TDeadline::SafeDurationCast(ENDPOINT_UPDATE_PERIOD);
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
            } else if (!SnapshotHash_.empty() && now >= NextProbeAt_ &&
                       (result.DiscoveryStatus.Ok() || result.Unchanged || !NeedsFullRefresh())) {
                renew = PrepareRenewal(NextPollAt_);
            }
            DiscoveryPromise_.Swap(promise);
        }
        promise.SetValue(std::move(update));
        if (renew) {
            renew();
        }
    };

    Provider_().Subscribe(handler);
    return {future, true};
}

std::string TEndpointPool::GetInFlightSnapshotHash() {
    std::lock_guard guard(Mutex_);
    return LongPollInFlight_ ? SnapshotHash_ : std::string();
}

bool TEndpointPool::NeedsFullRefresh() {
    // Periodic full snapshots refresh self_location and rerun the discovery mutator
    // even when the server's snapshot hash has not changed.
    return TimeSinceLastUpdate() > ENDPOINT_UPDATE_PERIOD || GetPessimizationRatio() > PESSIMIZATION_DISCOVERY_THRESHOLD;
}

std::function<void()> TEndpointPool::PrepareRenewal(TDeadline::TimePoint at) {
    // Keep ownership with the queued timer until it fires, even across a full refresh.
    if (RenewalPending_ || !LongPollCallback_) {
        return {};
    }
    RenewalPending_ = true;
    return [callback = LongPollCallback_, at] { callback(at); };
}

void TEndpointPool::SetLongPollCallback(TLongPollCallback callback) {
    std::function<void()> renew;
    {
        std::lock_guard guard(Mutex_);
        LongPollCallback_ = std::move(callback);
        if (!SnapshotHash_.empty() && !DiscoveryPromise_.Initialized() && TDeadline::Clock::now() >= NextProbeAt_) {
            renew = PrepareRenewal(NextPollAt_);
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

void TEndpointPool::BanEndpoint(const std::string& endpoint, const std::stop_token& calls) {
    Elector_.PessimizeEndpoint(endpoint, calls);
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
