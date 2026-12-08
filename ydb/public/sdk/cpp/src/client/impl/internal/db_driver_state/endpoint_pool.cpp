#define INCLUDE_YDB_INTERNAL_H
#include "state.h"

namespace NYdb::inline Dev {

namespace {
constexpr auto LONG_POLL_MIN_INTERVAL = std::chrono::milliseconds(250);
}

TEndpointPool::TEndpointPool(const IInternalClient* client, TEndpointChannelSettings channels)
    : Channels_(std::move(channels))
    , LastUpdateTime_(TInstant::Zero().MicroSeconds())
    , BalancingPolicy_(client->GetBalancingSettings())
{}

NThreading::TFuture<TPlainStatus> TEndpointPool::TWorker::UpdateAsync(EUpdate reason) {
    std::unique_lock lock(Mutex_);
    if (Stopped_) {
        return NThreading::MakeFuture(TPlainStatus{EStatus::CLIENT_CANCELLED, "Discovery stopped"});
    }
    if (DiscoveryPromise_.Initialized()) {
        return DiscoveryPromise_.GetFuture();
    }
    if (reason == EUpdate::UserRequest && NextDemandAt_) {
        if (TDeadline::Clock::now() < *NextDemandAt_) {
            return {};
        }
        NextDemandAt_ = TDeadline::Clock::now() + DISCOVERY_RECHECK_PERIOD;
    }
    DiscoveryPromise_ = NThreading::NewPromise<TPlainStatus>();
    auto future = DiscoveryPromise_.GetFuture();
    auto poll = ActiveCall_;
    lock.unlock();
    Wake_.notify_one();
    if (poll) {
        poll->Cancel();
    }
    return future;
}

void TEndpointPool::TWorker::Stop(const std::function<void()>& forget) {
    std::unique_lock lock(Mutex_);
    Stopped_ = true;
    auto call = std::exchange(ActiveCall_, {});
    auto pending = std::move(DiscoveryPromise_);
    lock.unlock();
    Wake_.notify_one();
    if (call) {
        call->Cancel();
    }
    if (forget) {
        forget();
    }
    if (pending.Initialized()) {
        pending.SetValue({EStatus::CLIENT_CANCELLED, "Discovery stopped"});
    }
}

void TEndpointPool::TWorker::Run(const std::weak_ptr<TDbDriverState>& owner,
    const NYdbGrpc::IQueueClientContextPtr& lifetime, bool periodic, std::function<void()> ready) {
    using TClock = TDeadline::Clock;
    std::string hash;
    auto pollAt = TClock::time_point::min();
    auto checkAt = TClock::time_point::max();
    bool failedPoll = false;
    std::unique_lock lock(Mutex_);
    while (!Stopped_) {
        if (TClock::now() >= checkAt) {
            checkAt = TClock::now() + DISCOVERY_RECHECK_PERIOD;
            lock.unlock();
            if (auto state = owner.lock()) {
                state->CheckDiscovery();
            }
            lock.lock();
            continue;
        }
        const bool full = DiscoveryPromise_.Initialized();
        if (!full && (hash.empty() || TClock::now() < pollAt)) {
            Wake_.wait_until(lock, hash.empty() ? checkAt : std::min(checkAt, pollAt));
            continue;
        }
        auto call = lifetime->CreateContext();
        if (!call) {
            break;
        }
        ActiveCall_ = call;
        if (!full) {
            pollAt = TClock::now() + LONG_POLL_MIN_INTERVAL;
        }
        lock.unlock();
        auto state = owner.lock();
        if (!state) {
            lock.lock();
            break;
        }
        auto& pool = state->EndpointPool;
        TListEndpointsResult result;
        try {
            auto reply = state->Client->GetEndpoints(state, full ? std::string{} : hash, call);
            while (!full && !call->IsCancelled()) {
                auto left = std::max(checkAt - TClock::now(), TClock::duration::zero());
                if (reply.Wait(TDuration::MicroSeconds(std::chrono::ceil<std::chrono::microseconds>(left).count()))) {
                    break;
                }
                checkAt = TClock::now() + DISCOVERY_RECHECK_PERIOD;
                state->CheckDiscovery();
            }
            result = reply.ExtractValueSync();
            if (!full && result.DiscoveryStatus.Ok() && result.Result.snapshot_hash() == hash) {
                result.Unchanged = true;
            }
            if (!call->IsCancelled() && !result.Unchanged) {
                state->Client->MutateDiscovery(result, *state);
            }
        } catch (const std::exception& e) {
            result.DiscoveryStatus = TPlainStatus::Internal(e.what());
        } catch (...) {
            result.DiscoveryStatus = TPlainStatus::Internal("Discovery failed");
        }
        if (call->IsCancelled()) {
            state.reset();
            lock.lock();
            ActiveCall_.reset();
            continue;
        }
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
                if (!pool.IsPreferredEndpoint(endpoint, selfLocation, pileStates)) {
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
            pool.LastUpdateTime_ = TInstant::Now().MicroSeconds();
            [[maybe_unused]] auto removed = pool.Elector_.SetNewState(std::move(records), pool.Channels_.CloseTimeout, &pool.Channels_);
#ifndef YDB_GRPC_BYPASS_CHANNEL_POOL
            state->Client->DeleteChannels(removed);
#endif
        }
        if (state->DiscoveryMode == EDiscoveryMode::Sync && !result.Unchanged) {
            std::unique_lock guard(state->LastDiscoveryStatusRWLock);
            state->LastDiscoveryStatus = result.DiscoveryStatus;
        }
        lock.lock();
        ActiveCall_.reset();
        if (result.DiscoveryStatus.Ok() && !result.Unchanged) {
            hash = result.Result.snapshot_hash();
        }
        NThreading::TPromise<TPlainStatus> done;
        if (full) {
            done.Swap(DiscoveryPromise_);
            if (periodic && checkAt == TClock::time_point::max()) {
                checkAt = TClock::now() + DISCOVERY_RECHECK_PERIOD;
            }
            if (!hash.empty() && !result.DiscoveryStatus.Ok() &&
                (failedPoll || pool.TimeSinceLastUpdate() > ENDPOINT_UPDATE_PERIOD ||
                 pool.GetPessimizationRatio() > PESSIMIZATION_DISCOVERY_THRESHOLD)) {
                pollAt = std::max(pollAt, checkAt);
                if (NextDemandAt_ == TClock::time_point::max()) {
                    NextDemandAt_ = TClock::time_point::min();
                }
            }
        } else if (result.Unchanged || result.DiscoveryStatus.Ok()) {
            failedPoll = false;
        } else if (std::exchange(failedPoll, true)) {
            pollAt = TClock::now() + TDeadline::SafeDurationCast(ENDPOINT_UPDATE_PERIOD);
            NextDemandAt_ = TClock::time_point::min();
        } else if (!DiscoveryPromise_.Initialized()) {
            pool.LastUpdateTime_ = 0;
            DiscoveryPromise_ = NThreading::NewPromise<TPlainStatus>();
        }
        if (hash.empty()) {
            failedPoll = false;
            NextDemandAt_.reset();
        } else if (!failedPoll && result.DiscoveryStatus.Ok()) {
            NextDemandAt_ = TClock::time_point::max();
        }
        lock.unlock();
        state.reset();
        if (done.Initialized()) {
            done.SetValue(std::move(result.DiscoveryStatus));
            if (ready) {
                std::exchange(ready, {})();
            }
        }
        lock.lock();
    }
    lock.unlock();
    Stop();
    if (ready) {
        ready();
    }
}

TEndpointRecord TEndpointPool::GetEndpoint(const TEndpointKey& preferredEndpoint, bool onlyPreferred) const {
    return Elector_.GetEndpoint(preferredEndpoint, onlyPreferred);
}

TDuration TEndpointPool::TimeSinceLastUpdate() const {
    auto now = TInstant::Now().MicroSeconds();
    return TDuration::MicroSeconds(now - LastUpdateTime_.load());
}

void TEndpointPool::BanEndpoint(const TEndpointKey& endpoint) {
    if (endpoint.Transport) {
        Elector_.PessimizeEndpoint(endpoint.Endpoint, endpoint.Channel.get(), endpoint.SslTargetNameOverride, endpoint.Transport.get());
    }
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
