#define INCLUDE_YDB_INTERNAL_H
#include "state.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/credentials/credentials.h>
#include <ydb/public/sdk/cpp/src/client/impl/internal/logger/log.h>
#include <ydb/public/sdk/cpp/src/library/grpc/client/grpc_common.h>

#include <library/cpp/string_utils/quote/quote.h>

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

constexpr TDeadline::Duration DISCOVERY_RECHECK_PERIOD = 5s; // period to run periodic discovery task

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
    , EndpointPool([this, client]() mutable {
        // this callback will be called just after shared_ptr initialization
        // so this call is safe
        auto self = shared_from_this();
        return client->GetEndpoints(self);
    }, client)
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
#ifndef YDB_GRPC_UNSECURE_AUTH
    Credentials.CallCredentials = grpc::MetadataCredentialsFromPlugin(
        std::unique_ptr<grpc::MetadataCredentialsPlugin>(new TYdbAuthenticator(Credentials.Provider)));
#endif
}

NThreading::TFuture<void> TDbDriverState::GetCredentialsReady() const {
    return Credentials.Provider->GetAuthInfoAsync().IgnoreResult();
}

std::shared_ptr<ICredentialsProvider> TDbDriverState::GetCredentialsProvider() const {
    return Credentials.Provider;
}

#ifndef YDB_GRPC_UNSECURE_AUTH
std::shared_ptr<grpc::CallCredentials> TDbDriverState::GetCallCredentials() const {
    return Credentials.CallCredentials;
}
#endif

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
void TDbDriverState::SignalDiscoveryCompleted() {
    DiscoveryCompletedPromise.TrySetValue();
}

static void UpdateDiscovery(TDbDriverState& state, TEndpointPool::EUpdate reason) {
    state.EndpointPool.UpdateAsync(reason, [state = state.shared_from_this()](const TEndpointUpdateResult& result) {
        if (result.Unchanged) {
            return;
        }
#ifndef YDB_GRPC_BYPASS_CHANNEL_POOL
        state->Client->DeleteChannels(result.Removed);
#endif
        if (state->DiscoveryMode == EDiscoveryMode::Sync) {
            std::unique_lock guard(state->LastDiscoveryStatusRWLock);
            state->LastDiscoveryStatus = result.DiscoveryStatus;
        }
    });
}

void TDbDriverState::RefreshDiscovery() {
    UpdateDiscovery(*this, TEndpointPool::EUpdate::FullRefresh);
}

static void SchedulePeriodicDiscovery(const TDbDriverState::TPtr& state, bool longPolling) {
    auto weak = std::weak_ptr(state);
    if (longPolling) {
        state->EndpointPool.SetLongPollCallback([weak](TDeadline::TimePoint nextPollAt) {
            if (auto state = weak.lock()) {
                const auto now = TDeadline::Clock::now();
                state->Client->AddPeriodicTask([weak](NYdb::NIssue::TIssues&&, EStatus status) {
                    if (auto state = weak.lock(); state && status == EStatus::SUCCESS) {
                        UpdateDiscovery(*state, TEndpointPool::EUpdate::RenewLongPoll);
                    }
                    return false;
                }, std::max(nextPollAt, now) - now);
            }
        });
    }

    state->Client->AddPeriodicTask([weak](NYdb::NIssue::TIssues&&, EStatus status) {
        auto state = weak.lock();
        if (!state || status != EStatus::SUCCESS) {
            return false;
        }
        const bool pessimized = state->EndpointPool.GetPessimizationRatio() > PESSIMIZATION_DISCOVERY_THRESHOLD;
        const bool expired = state->EndpointPool.TimeSinceLastUpdate() > ENDPOINT_UPDATE_PERIOD;
        if (pessimized) {
            state->StatCollector.IncDiscoveryDuePessimization();
        }
        if (expired) {
            state->StatCollector.IncDiscoveryDueExpiration();
        }
        if (pessimized || expired) {
            state->RefreshDiscovery();
        }
        return true;
    }, DISCOVERY_RECHECK_PERIOD);
}

TDbDriverStateTracker::TDbDriverStateTracker(IInternalClient* client, bool discoveryLongPolling)
    : DiscoveryClient_(client)
    , DiscoveryLongPolling_(discoveryLongPolling)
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

            try {
                Y_ABORT_UNLESS(inserted);
                auto state = std::make_unique<TDbDriverState>(quotedDatabase, discoveryEndpoint, discoveryMode, sslCredentials, DiscoveryClient_);
                if (DiscoveryLongPolling_ && discoveryMode != EDiscoveryMode::Off) {
                    // Poll RPCs use shared_from_this(). Only client handles keep the periodic task alive.
                    auto rpc = TDbDriverStatePtr(std::move(state));
                    strongState = TDbDriverStatePtr(rpc.get(), [rpc, forget](TDbDriverState*) mutable {
                        forget();
                        rpc->EndpointPool.CancelLongPoll();
                        rpc.reset();
                    });
                } else {
                    strongState = TDbDriverStatePtr(state.release(), [forget](TDbDriverState* p) { forget(); delete p; });
                }

                strongState->InitCredentials(
                    credentialsProviderFactory
                        ? std::move(credentialsProviderFactory)
                        : CreateInsecureCredentialsProviderFactory());
            } catch (...) {
                lock.lock();
                Y_ABORT_UNLESS(weakState.expired());
                Y_ABORT_UNLESS(States_.erase(key));
                Notify_.notify_all();
                throw;
            }

            lock.lock(); // re-acquire lock
            Y_ABORT_UNLESS(weakState.expired());
            weakState = strongState; // reference remains valid
            Notify_.notify_all();
        }
    }

    if (strongState->DiscoveryMode != EDiscoveryMode::Off) {
        auto updateResult = strongState->EndpointPool.UpdateAsync();
        updateResult.first.Subscribe([weak = std::weak_ptr(strongState), state = strongState->shared_from_this(),
                                      started = updateResult.second, longPolling = DiscoveryLongPolling_](const auto& future) {
            if (started && state->DiscoveryMode == EDiscoveryMode::Sync) {
                std::unique_lock guard(state->LastDiscoveryStatusRWLock);
                state->LastDiscoveryStatus = future.GetValue().DiscoveryStatus;
            }
            if (auto handle = weak.lock()) {
                SchedulePeriodicDiscovery(handle, longPolling);
            }
            state->SignalDiscoveryCompleted();
        });
        if (strongState->DiscoveryMode == EDiscoveryMode::Sync) {
            strongState->DiscoveryCompleted().GetValueSync();
        }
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
        return NThreading::MakeFuture();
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
