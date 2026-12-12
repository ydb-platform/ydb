#define INCLUDE_YDB_INTERNAL_H
#include "state.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/credentials/credentials.h>
#include <ydb/public/sdk/cpp/src/client/impl/internal/logger/log.h>
#include <ydb/public/sdk/cpp/src/library/grpc/client/grpc_common.h>

#include <library/cpp/string_utils/quote/quote.h>

#include <util/generic/scope.h>

#include <algorithm>
#include <thread>
#include <unordered_map>

namespace {
    void Quote(std::string& url, const char* safe = "/") {
        TTempBuf tempBuf(CgiEscapeBufLen(url.size()));
        char* to = tempBuf.Data();

        url.assign(to, Quote(to, TStringBuf(url), safe));
    }

}

namespace NYdb::inline Dev {

using namespace std::chrono_literals;

constexpr TDeadline::Duration DISCOVERY_RECHECK_PERIOD = 5s;
constexpr TDeadline::Duration GET_ENDPOINTS_TIMEOUT = 10s;

TDbDriverState::TDbDriverState(
    const std::string& database,
    const std::string& discoveryEndpoint,
    EDiscoveryMode discoveryMode,
    const TSslCredentials& sslCredentials,
    IInternalClient* client
)
    : Database(database)
    , DiscoveryEndpoint(discoveryEndpoint)
    , DiscoveryMode(discoveryMode)
    , SslCredentials(sslCredentials)
    , Client(client)
    , EndpointPool(client, client->GetGrpcChannelCloseTimeout())
    , StatCollector(
        database,
        client->GetMetricRegistry(),
        client->GetExternalMetricRegistry(),
        discoveryEndpoint
    )
    , Log(Client->GetLog())
    , DiscoveryCompletedPromise(NThreading::NewPromise<void>())
{
    EndpointPool.SetStatCollector(StatCollector);
    Log.SetFormatter(GetPrefixLogFormatter(GetDatabaseLogPrefix(Database)));
}

void TDbDriverState::InitCredentials(
    std::shared_ptr<ICredentialsProviderFactory> credentialsProviderFactory
) {
    Credentials.Provider = credentialsProviderFactory->CreateProvider(weak_from_this());
}

std::shared_ptr<ICredentialsProvider> TDbDriverState::GetCredentialsProvider() const {
    return Credentials.Provider;
}

bool TDbDriverState::AreClientTlsCredentialsValid() const {
    std::call_once(ClientTlsValidationOnceFlag_, [this]() {
        ClientTlsValidationDetail_.clear();
        grpc::SslCredentialsOptions sslOptions{
            .pem_root_certs = NYdb::TStringType{SslCredentials.CaCert},
            .pem_private_key = NYdb::TStringType{SslCredentials.PrivateKey},
            .pem_cert_chain = NYdb::TStringType{SslCredentials.Cert}
        };
        ClientTlsCredentialsValid_ = NYdbGrpc::ValidateTlsCredentials(sslOptions, ClientTlsValidationDetail_);
    });
    return ClientTlsCredentialsValid_;
}

const std::string& TDbDriverState::GetClientTlsValidationDetail() const {
    return ClientTlsValidationDetail_;
}

void TDbDriverState::AddCb(TCb&& cb, ENotifyType type) {
    std::lock_guard lock(NotifyCbsLock);
    NotifyCbs[static_cast<size_t>(type)].emplace_back(std::move(cb));
}

void TDbDriverState::ForEachEndpoint(const TEndpointElectorSafe::THandleCb& cb, const void* tag) const {
    EndpointPool.ForEachEndpoint(cb, tag);
}

void TDbDriverState::ForEachLocalEndpoint(const TEndpointElectorSafe::THandleCb& cb, const void* tag) const {
    EndpointPool.ForEachLocalEndpoint(cb, tag);
}

void TDbDriverState::ForEachForeignEndpoint(const TEndpointElectorSafe::THandleCb& cb, const void* tag) const {
    EndpointPool.ForEachForeignEndpoint(cb, tag);
}

TBalancingPolicy::TImpl::EPolicyType TDbDriverState::GetBalancingPolicyType() const {
    return EndpointPool.GetBalancingPolicyType();
}

std::string TDbDriverState::GetEndpoint() const {
    return EndpointPool.GetEndpoint(TEndpointKey()).Endpoint;
}

NThreading::TFuture<void> TDbDriverState::DiscoveryCompleted() const {
    return DiscoveryCompletedPromise.GetFuture();
}

void TDbDriverState::WakeDiscovery() {
    std::lock_guard lock(DiscoveryMutex_);
    DiscoveryWake_.notify_one();
}

void TDbDriverState::StartDiscovery() {
    auto lifetime = Client->CreateContext();
    if (!lifetime) {
        DiscoveryCompletedPromise.SetValue();
        return;
    }
    DiscoveryContext_ = lifetime;
    DiscoveryRequest_ = NThreading::NewPromise<TPlainStatus>();
    lifetime->SubscribeCancel([weak = weak_from_this()] {
        if (auto state = weak.lock()) {
            state->WakeDiscovery();
        }
    });
    // The driver's gRPC shutdown waits for this context after cancelling it.
    std::thread([state = shared_from_this(), lifetime = std::move(lifetime)]() mutable {
        state->RunDiscovery(lifetime);
        state.reset();
    }).detach();
}

void TDbDriverState::StopDiscovery() {
    if (auto lifetime = DiscoveryContext_.lock()) {
        lifetime->Cancel();
    }
}

NThreading::TFuture<TPlainStatus> TDbDriverState::RequestDiscovery(bool force) {
    std::lock_guard lock(DiscoveryMutex_);
    auto lifetime = DiscoveryContext_.lock();
    if (!lifetime || lifetime->IsCancelled()) {
        return NThreading::MakeFuture(TPlainStatus{EStatus::CLIENT_CANCELLED, "Client is stopped"});
    }
    if (!DiscoveryRequest_.Initialized()) {
        const auto now = TDeadline::Clock::now();
        if (!force && now < NextDemandAt_) {
            return {};
        }
        if (!force && NextDemandAt_ != TDeadline::TimePoint::min()) {
            NextDemandAt_ = now + DISCOVERY_RECHECK_PERIOD;
        }
        DiscoveryRequest_ = NThreading::NewPromise<TPlainStatus>();
        DiscoveryWake_.notify_one();
    }
    return DiscoveryRequest_.GetFuture();
}

void TDbDriverState::RefreshDiscovery() {
    if (DiscoveryMode != EDiscoveryMode::Off) {
        RequestDiscovery(true);
        return;
    }

    auto context = Client->CreateContext();
    if (!context) {
        return;
    }
    {
        std::lock_guard lock(DiscoveryMutex_);
        if (std::exchange(ExplicitDiscoveryInFlight_, true)) {
            return;
        }
    }

    // Direct topic writes can request a node lookup even with periodic discovery disabled.
    auto snapshot = Client->GetEndpoints(shared_from_this(), {}, TDeadline::AfterDuration(GET_ENDPOINTS_TIMEOUT), context);
    snapshot.Subscribe([state = shared_from_this(), context = std::move(context)](const auto& result) {
        Y_DEFER {
            std::lock_guard lock(state->DiscoveryMutex_);
            state->ExplicitDiscoveryInFlight_ = false;
        };
        auto guard = context->GetCallbackGuardFactory()();
        if (guard->IsEntered() && !context->IsCancelled()) {
            state->ApplyDiscovery(result.GetValue());
        }
    });
}

TListEndpointsResult TDbDriverState::ApplyDiscovery(TListEndpointsResult snapshot) {
    if (snapshot.DiscoveryStatus.IsTransportError()) {
        StatCollector.IncDiscoveryFailDueTransportError();
    }
    snapshot = Client->MutateDiscovery(std::move(snapshot), this);
    if (snapshot.DiscoveryStatus.Ok()) {
        [[maybe_unused]] auto removed = EndpointPool.Update(snapshot.Result);
#ifndef YDB_GRPC_BYPASS_CHANNEL_POOL
        Client->DeleteChannels(removed);
#endif
    }
    if (DiscoveryMode == EDiscoveryMode::Sync) {
        std::unique_lock lock(LastDiscoveryStatusRWLock);
        LastDiscoveryStatus = snapshot.DiscoveryStatus;
    }
    return snapshot;
}

void TDbDriverState::RunDiscovery(const NYdbGrpc::IQueueClientContextPtr& lifetime) {
    using TClock = TDeadline::Clock;
    constexpr auto minPollInterval = std::chrono::milliseconds(250);
    const auto period = TDeadline::SafeDurationCast(ENDPOINT_UPDATE_PERIOD);
    const auto guardFactory = lifetime->GetCallbackGuardFactory();
    std::string hash;
    bool pollFailed = false;
    auto checkAt = TClock::time_point::max();
    auto pollAt = TClock::time_point::min();

    std::unique_lock lock(DiscoveryMutex_);
    auto recheck = [&] {
        const auto now = TClock::now();
        if (now < checkAt) {
            return;
        }
        checkAt = now + DISCOVERY_RECHECK_PERIOD;
        const bool pessimized = EndpointPool.GetPessimizationRatio() > PESSIMIZATION_DISCOVERY_THRESHOLD;
        const bool expired = EndpointPool.TimeSinceLastUpdate() > ENDPOINT_UPDATE_PERIOD;
        if (pessimized) {
            StatCollector.IncDiscoveryDuePessimization();
        }
        if (expired) {
            StatCollector.IncDiscoveryDueExpiration();
        }
        if ((pessimized || expired) && !DiscoveryRequest_.Initialized()) {
            DiscoveryRequest_ = NThreading::NewPromise<TPlainStatus>();
        }
    };

    while (!lifetime->IsCancelled()) {
        recheck();
        const bool full = DiscoveryRequest_.Initialized();
        if (!full && (hash.empty() || TClock::now() < pollAt)) {
            DiscoveryWake_.wait_until(lock, hash.empty() ? checkAt : std::min(checkAt, pollAt));
            continue;
        }
        auto call = lifetime->CreateContext();
        if (!call) {
            break;
        }
        const auto deadline = TDeadline::AfterDuration(full ? GET_ENDPOINTS_TIMEOUT : period);
        if (!full) {
            NextDemandAt_ = TClock::time_point::max();
            pollAt = TClock::now() + minPollInterval;
        }
        lock.unlock();
        const auto result = [&] {
            auto guard = guardFactory();
            return Client->GetEndpoints(shared_from_this(), full ? std::string{} : hash, deadline, call);
        }();
        result.Subscribe([weak = weak_from_this()](const auto&) {
            if (auto state = weak.lock()) {
                state->WakeDiscovery();
            }
        });
        lock.lock();
        while (!result.IsReady() && !lifetime->IsCancelled()) {
            if (!full && !call->IsCancelled()) {
                recheck();
                if (DiscoveryRequest_.Initialized()) {
                    lock.unlock();
                    call->Cancel();
                    lock.lock();
                    continue;
                }
                DiscoveryWake_.wait_until(lock, checkAt);
            } else {
                DiscoveryWake_.wait(lock);
            }
        }
        if (lifetime->IsCancelled()) {
            break;
        }
        auto snapshot = result.GetValue();
        const bool cancelledPoll = !full && call->IsCancelled() && snapshot.DiscoveryStatus.Status == EStatus::CLIENT_CANCELLED;
        const bool expiredPoll = !full && !snapshot.DiscoveryStatus.Endpoint.empty()
            && snapshot.DiscoveryStatus.Status == EStatus::CLIENT_DEADLINE_EXCEEDED
            && snapshot.CompletedAt >= deadline.GetTimePoint();
        const bool unchanged = cancelledPoll || expiredPoll
            || (!full && snapshot.DiscoveryStatus.Ok() && snapshot.Result.snapshot_hash() == hash);
        lock.unlock();
        auto guard = guardFactory();
        if (!unchanged) {
            snapshot = ApplyDiscovery(std::move(snapshot));
            if (snapshot.DiscoveryStatus.Ok()) {
                hash = snapshot.Result.snapshot_hash();
            }
        }
        lock.lock();
        NThreading::TPromise<TPlainStatus> completed;
        if (full) {
            if (checkAt == TClock::time_point::max()) {
                checkAt = TClock::now() + DISCOVERY_RECHECK_PERIOD;
            }
            completed.Swap(DiscoveryRequest_);
            if (hash.empty()) {
                pollFailed = false;
                NextDemandAt_ = TClock::time_point::min();
            } else if (!snapshot.DiscoveryStatus.Ok()) {
                pollAt = std::max(pollAt, checkAt);
                NextDemandAt_ = std::min(NextDemandAt_, TClock::now());
            } else if (!pollFailed) {
                NextDemandAt_ = TClock::time_point::max();
            }
        } else if (snapshot.DiscoveryStatus.Ok() || expiredPoll) {
            pollFailed = false;
        } else if (!unchanged) {
            if (std::exchange(pollFailed, true)) {
                pollAt = TClock::now() + period;
                NextDemandAt_ = TClock::now();
            } else {
                EndpointPool.InvalidateSnapshot();
                if (!DiscoveryRequest_.Initialized()) {
                    DiscoveryRequest_ = NThreading::NewPromise<TPlainStatus>();
                }
            }
        }
        lock.unlock();
        if (completed.Initialized()) {
            if (DiscoveryMode == EDiscoveryMode::Sync) {
                DiscoveryCompletedPromise.TrySetValue();
            }
            Client->CompleteDiscovery(std::move(completed), std::move(snapshot.DiscoveryStatus), DiscoveryCompletedPromise);
        }
        lock.lock();
    }
    auto pending = std::move(DiscoveryRequest_);
    lock.unlock();
    auto guard = guardFactory();
    DiscoveryCompletedPromise.TrySetValue();
    if (pending.Initialized()) {
        pending.SetValue({EStatus::CLIENT_CANCELLED, "Client is stopped"});
    }
}

TDbDriverStateTracker::TDbDriverStateTracker(IInternalClient* client)
    : DiscoveryClient_(client)
{}

TDbDriverStatePtr TDbDriverStateTracker::GetDriverState(
    const std::string& database,
    const std::string& discoveryEndpoint,
    EDiscoveryMode discoveryMode,
    const TSslCredentials& sslCredentials,
    std::shared_ptr<ICredentialsProviderFactory> credentialsProviderFactory
) {
    std::string clientIdentity;
    if (credentialsProviderFactory) {
        clientIdentity = credentialsProviderFactory->GetClientIdentity();
    }
    std::string quotedDatabase = database;
    Quote(quotedDatabase);
    const TStateKey key{quotedDatabase, discoveryEndpoint, clientIdentity, discoveryMode, sslCredentials};
    {
        std::shared_lock lock(Lock_);
        auto state = States_.find(key);
        if (state != States_.end()) {
            auto strong = state->second.lock();
            if (strong) {
                return strong;
            }
            // If we can't promote to shared see bellow
        }
    }
    TDbDriverStatePtr strongState;
    {
        std::unique_lock lock(Lock_);
        Notify_.wait(lock, [&]() {
            auto state = States_.find(key);
            if (state == States_.end()) {
                return true;
            }
            strongState = state->second.lock();
            if (strongState) {
                return true;
            }
            return false;
        });
        if (strongState) {
            return strongState;
        }
        {
            auto forget = [this, key] {
                std::unique_lock lock(Lock_);
                States_.erase(key);
                Notify_.notify_all();
            };

            auto [it, inserted] = States_.try_emplace(key); // creates empty weak_ptr
            auto& weakState = it->second;
            lock.unlock(); // temporarily release lock

            TDbDriverStatePtr state;
            try {
                Y_ABORT_UNLESS(inserted);
                state = std::make_shared<TDbDriverState>(quotedDatabase, discoveryEndpoint, discoveryMode, sslCredentials, DiscoveryClient_);
                state->InitCredentials(credentialsProviderFactory
                    ? std::move(credentialsProviderFactory)
                    : CreateInsecureCredentialsProviderFactory());
                if (discoveryMode != EDiscoveryMode::Off) {
                    state->StartDiscovery();
                }
            } catch (...) {
                lock.lock();
                Y_ABORT_UNLESS(weakState.expired());
                Y_ABORT_UNLESS(States_.erase(key));
                Notify_.notify_all();
                throw;
            }

            strongState = TDbDriverStatePtr(state.get(), [state, forget](TDbDriverState*) {
                state->StopDiscovery();
                forget();
            });
            lock.lock(); // re-acquire lock
            Y_ABORT_UNLESS(weakState.expired());
            weakState = strongState; // reference remains valid
            Notify_.notify_all();
        }
    }

    if (strongState->DiscoveryMode == EDiscoveryMode::Sync) {
        strongState->DiscoveryCompleted().GetValueSync();
    }

    return strongState;
}

void TDbDriverState::AddPeriodicTask(TPeriodicCb&& cb, TDeadline::Duration period) {
    Client->AddPeriodicTask(std::move(cb), period);
}

void TDbDriverState::PostToResponseQueue(TPostTaskCb&& f) {
    Client->PostToResponseQueue(std::move(f));
}

NThreading::TFuture<void> TDbDriverStateTracker::SendNotification(
    TDbDriverState::ENotifyType type,
    TNotificationCbRunner cbRunner
) {
    std::vector<std::weak_ptr<TDbDriverState>> states;
    {
        std::shared_lock lock(Lock_);
        states.reserve(States_.size());
        for (auto& weak : States_) {
            states.push_back(weak.second);
        }
    }
    std::vector<NThreading::TFuture<void>> results;
    for (auto& state : states) {
        auto strong = state.lock();
        if (strong) {
            std::lock_guard lock(strong->NotifyCbsLock);
            for (auto& cb : strong->NotifyCbs[static_cast<size_t>(type)]) {
                if (cb) {
                    auto future = cbRunner ? cbRunner(cb) : cb();
                    if (!future.HasException()) {
                        results.push_back(future);
                    }
                    //TODO: Add loger
                }
            }
        }
    }
    if (results.empty()) {
        // MakeFuture<void>() uses a process-wide singleton that may already be
        // destroyed when driver shutdown is triggered by another singleton.
        auto promise = NThreading::NewPromise<void>();
        auto future = promise.GetFuture();
        promise.SetValue();
        return future;
    }
    return NThreading::WaitExceptionOrAll(results);
}

void TDbDriverStateTracker::SetMetricRegistry(NMonitoring::TMetricRegistry *sensorsRegistry) {
    std::vector<std::weak_ptr<TDbDriverState>> states;
    {
        std::shared_lock lock(Lock_);
        states.reserve(States_.size());
        for (auto& weak : States_) {
            states.push_back(weak.second);
        }
    }

    for (auto& weak : states) {
        if (auto strong = weak.lock()) {
            strong->StatCollector.SetMetricRegistry(sensorsRegistry);
            strong->EndpointPool.SetStatCollector(strong->StatCollector);
        }
    }
}

} // namespace NYdb
