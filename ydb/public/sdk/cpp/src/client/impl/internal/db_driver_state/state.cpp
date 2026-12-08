#define INCLUDE_YDB_INTERNAL_H
#include "state.h"
#include <ydb/public/sdk/cpp/src/client/impl/internal/sdk_runtime/runtime.h>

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
    , EndpointPool(client, client->GetEndpointChannelSettings(sslCredentials, discoveryEndpoint))
    , StatCollector(
        database,
        client->GetMetricRegistry(),
        client->GetExternalMetricRegistry(),
        discoveryEndpoint
    )
    , Log(Client->GetLog())
    , DiscoveryCompletedPromise(NThreading::NewPromise<void>())
    , InitialDiscovery(discoveryMode == EDiscoveryMode::Sync ? EndpointPool.Worker->UpdateAsync() : NThreading::TFuture<TPlainStatus>{})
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
void TDbDriverState::SignalDiscoveryCompleted() {
    auto signal = [this] { DiscoveryCompletedPromise.TrySetValue(); };
    Client->GetDriverScope()->RunGuarded(signal, signal);
}

void TDbDriverState::RefreshDiscovery() {
    auto worker = EndpointPool.Worker;
    worker->UpdateAsync();
    std::call_once(StartDiscovery_, [&] {
        auto* scope = Client->GetDriverScope();
        auto lifetime = scope->CreateContext();
        if (!lifetime) {
            worker->Stop();
            SignalDiscoveryCompleted();
            return;
        }
        auto ready = [client = Client, promise = DiscoveryCompletedPromise, lifetime, async = DiscoveryMode == EDiscoveryMode::Async] {
            client->PublishReadiness(promise, lifetime, async);
        };
        lifetime->SubscribeCancel([weak = std::weak_ptr(worker)] {
            if (auto worker = weak.lock()) {
                worker->Stop();
            }
        });
        try {
            std::thread([owner = weak_from_this(), worker, scope, lifetime, periodic = DiscoveryMode != EDiscoveryMode::Off,
                         ready = std::move(ready)]() mutable {
                TSdkThreadScope threadScope(scope, true);
                worker->Run(owner, lifetime, periodic, std::move(ready));
            }).detach();
        } catch (...) {
            worker->Stop();
            SignalDiscoveryCompleted();
            throw;
        }
    });
}

void TDbDriverState::CheckDiscovery() {
    const bool pessimized = EndpointPool.GetPessimizationRatio() > PESSIMIZATION_DISCOVERY_THRESHOLD;
    const bool expired = EndpointPool.TimeSinceLastUpdate() > ENDPOINT_UPDATE_PERIOD;
    if (pessimized) {
        StatCollector.IncDiscoveryDuePessimization();
    }
    if (expired) {
        StatCollector.IncDiscoveryDueExpiration();
    }
    if (pessimized || expired) {
        EndpointPool.Worker->UpdateAsync();
    }
}

TDbDriverStateTracker::TDbDriverStateTracker(IInternalClient* client)
    : DiscoveryClient_(client)
{}

static TDbDriverStatePtr WaitForSyncDiscovery(TDbDriverStatePtr state) {
    // A mutator or the only gRPC completion thread may look up this state during its first RPC.
    if (state->DiscoveryMode == EDiscoveryMode::Sync && !state->DiscoveryCompleted().IsReady() && state->Client->CanWaitForDiscovery()) {
        state->DiscoveryCompleted().Wait();
    }
    return state;
}

TDbDriverStatePtr TDbDriverStateTracker::GetDriverState(
    const std::string& database,
    const std::string& discoveryEndpoint,
    EDiscoveryMode discoveryMode,
    const TSslCredentials& sslCredentials,
    std::shared_ptr<ICredentialsProviderFactory> credentialsProviderFactory
) {
    std::string quotedDatabase = database;
    Quote(quotedDatabase);
    const TStateKey key{quotedDatabase, discoveryEndpoint, credentialsProviderFactory ? credentialsProviderFactory->GetClientIdentity() : "",
                        discoveryMode, sslCredentials};
    {
        std::shared_lock lock(Lock_);
        auto it = States_.find(key);
        if (it != States_.end()) {
            if (auto state = it->second.lock()) {
                lock.unlock();
                return WaitForSyncDiscovery(std::move(state));
            }
        }
    }
    auto forget = [this, key] {
        std::unique_lock lock(Lock_);
        States_.erase(key);
        Notify_.notify_all();
    };
    TDbDriverStatePtr state;
    std::unique_lock lock(Lock_);
    Notify_.wait(lock, [&] {
        auto [it, inserted] = States_.try_emplace(key);
        return inserted || (state = it->second.lock());
    });
    lock.unlock();
    if (state) {
        return WaitForSyncDiscovery(std::move(state));
    }
    try {
        state = std::make_shared<TDbDriverState>(quotedDatabase, discoveryEndpoint, discoveryMode, sslCredentials, DiscoveryClient_);
        state->InitCredentials(credentialsProviderFactory ? std::move(credentialsProviderFactory) : CreateInsecureCredentialsProviderFactory());
    } catch (...) {
        forget();
        throw;
    }
    // Only application handles keep discovery running. The worker borrows the state for each RPC.
    TDbDriverStatePtr strongState(state.get(), [state, forget = std::move(forget)](TDbDriverState*) mutable {
        state->EndpointPool.Worker->Stop(forget);
        state.reset();
    });
    if (strongState->DiscoveryMode == EDiscoveryMode::Off) {
        strongState->SignalDiscoveryCompleted();
    } else {
        strongState->RefreshDiscovery();
    }
    lock.lock();
    States_.at(key) = strongState;
    lock.unlock();
    Notify_.notify_all();
    return WaitForSyncDiscovery(std::move(strongState));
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
