#define INCLUDE_YDB_INTERNAL_H
#include "grpc_connections.h"
#include <ydb/public/sdk/cpp/src/client/impl/executor/executor_impl.h>

#include <util/thread/pool.h>

#include <thread>

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/exceptions/exceptions.h>
#include <ydb/public/sdk/cpp/src/client/impl/observability/constants.h>

#include <string>
#include <utility>


namespace NYdb::inline Dev {

namespace {

using TCredentialsWaitResult = TGRpcConnectionsImpl::TCredentialsWaitResult;

void PostResponse(const IExecutor::TPtr& queue, const TDriverScope::TPtr& scope, std::function<void()> callback) {
    queue->Post([executor = queue.get(), scope, callback = std::move(callback)] {
        TSdkThreadScope response(scope.get(), false, executor);
        callback();
    });
}

TPlainStatus InitFailedStatus(const std::exception* e = nullptr) {
    TStringBuilder message;
    message << "Credentials provider initialization failed";
    if (e) {
        message << ". " << e->what();
    }
    return TPlainStatus(EStatus::CLIENT_UNAUTHENTICATED, message);
}

TPlainStatus InitCancelledStatus() {
    return TPlainStatus(EStatus::CLIENT_CANCELLED, "Client is stopped");
}

TCredentialsWaitResult ReadyResult(NThreading::TFuture<void> future) {
    try {
        future.GetValue();
        return {};
    } catch (const std::exception& e) {
        return InitFailedStatus(&e);
    } catch (...) {
        return InitFailedStatus();
    }
}

} // anonymous namespace

TEndpointChannelSettings TGRpcConnectionsImpl::GetEndpointChannelSettings(const TSslCredentials& ssl, const std::string& discoveryEndpoint) const {
    const bool useXds = NYdbGrpc::TGRpcClientConfig(discoveryEndpoint).UseXds;
    auto pem = ssl.IsEnabled || !ssl.CaCert.empty() ? std::make_shared<grpc::SslCredentialsOptions>(TStringType{ssl.CaCert}, TStringType{ssl.PrivateKey}, TStringType{ssl.Cert}) : nullptr;
    return {GrpcChannelCloseTimeout_, [pool = std::weak_ptr(ChannelPool_), pem, useXds](const TEndpointRecord& record, bool afterWithdrawal) {
        auto generation = NYdbGrpc::TEndpointGeneration::Get(record.Endpoint, record.SslTargetNameOverride, useXds, pem);
        return NYdbGrpc::TChannelPool::Bind(pool, std::move(generation), afterWithdrawal);
    }, NYdbGrpc::TEndpointBinding::Bootstrap(NYdbGrpc::TEndpointGeneration::Get(discoveryEndpoint, {}, useXds, std::move(pem)))};
}

NThreading::TFuture<void> TGRpcConnectionsImpl::CredentialsReadyToWaitFor(
    const TDbDriverStatePtr& dbState,
    const TRpcRequestSettings& requestSettings,
    const IQueueClientContextPtr& context,
    NThreading::TFuture<std::string>& authInfo) const
{
    if (!requestSettings.UseAuth || authInfo.Initialized()) {
        return {};
    }
    authInfo = dbState->GetCredentialsProvider()->GetAuthInfoAsync();
    return authInfo.HasValue() && !(context && context->IsCancelled())
        ? NThreading::TFuture<void>{}
        : authInfo.IgnoreResult();
}

void TGRpcConnectionsImpl::DeferUntilCredentialsReady(
    const TRpcRequestSettings& requestSettings,
    IQueueClientContextPtr& context,
    NThreading::TFuture<void> credentialsReady,
    TCredentialsCallback callback)
{
    if (!TryCreateContext(context)) {
        callback(InitCancelledStatus());
        return;
    }

    auto cancelled = NThreading::NewPromise<void>();
    if (!credentialsReady.IsReady()) {
        context->SubscribeCancel([cancelled]() mutable {
            cancelled.TrySetValue();
        });
    } else if (context->IsCancelled()) {
        cancelled.SetValue();
    }

    auto scheduleContext = context;
    auto scheduleCallback = [this, scheduleContext, driverScope = DriverScope_]
        (TDeadline deadline, std::function<void(bool)> callback) {
        // Future continuations may outlive TGRpcConnectionsImpl. Acquire the guard before
        // dereferencing this, so destruction either waits for scheduling or prevents it.
        driverScope->RunGuarded(
            [&] {
                const auto now = TDeadline::Clock::now();
                const auto timeout = deadline.GetTimePoint() <= now
                    ? TDuration::Zero()
                    : TDuration::MicroSeconds(std::chrono::duration_cast<std::chrono::microseconds>(
                        deadline.GetTimePoint() - now).count());
                // Register the callback directly on the alarm. ScheduleFuture(timeout).Subscribe(...)
                // may run the callback inline when the future becomes ready before Subscribe().
                ScheduleCallback(timeout, std::move(callback), scheduleContext);
            },
            [&] { callback(false); });
    };

    NThreading::TFuture<TCredentialsWaitResult> wait;
    if (credentialsReady.IsReady()) {
        auto status = ReadyResult(credentialsReady);
        wait = NThreading::MakeFuture(status || !cancelled.HasValue()
            ? std::move(status)
            : TCredentialsWaitResult(InitCancelledStatus()));
    } else {
        auto result = NThreading::NewPromise<TCredentialsWaitResult>();
        wait = result.GetFuture();
        credentialsReady.Subscribe([result](NThreading::TFuture<void> future) mutable {
            result.TrySetValue(ReadyResult(future));
        });
        cancelled.GetFuture().Subscribe([result](NThreading::TFuture<void>) mutable {
            result.TrySetValue(InitCancelledStatus());
        });
        if (requestSettings.Deadline != TDeadline::Max()) {
            scheduleCallback(requestSettings.Deadline,
                [result](bool scheduledSuccessfully) mutable {
                    result.TrySetValue(scheduledSuccessfully
                        ? TPlainStatus(EStatus::CLIENT_DEADLINE_EXCEEDED,
                            "Request deadline exceeded while waiting for credentials")
                        : InitCancelledStatus());
                });
        }
    }

    wait.Subscribe([callback = std::move(callback), scheduleCallback = std::move(scheduleCallback)]
        (NThreading::TFuture<TCredentialsWaitResult> future) mutable {
        scheduleCallback(TDeadline::Now(),
            [callback = std::move(callback), status = future.GetValue()]
            (bool scheduledSuccessfully) mutable {
                callback(scheduledSuccessfully
                    ? std::move(status)
                    : TCredentialsWaitResult(InitCancelledStatus()));
            });
    });
}

bool IsTokenCorrect(const std::string& in) {
    for (char c : in) {
        if (!(IsAsciiAlnum(c) || IsAsciiPunct(c) || c == ' ')) {
            return false;
        }
    }
    return true;
}

std::string GetAuthInfo(NThreading::TFuture<std::string> authInfo) {
    try {
        auto token = authInfo.GetValue();
        if (!IsTokenCorrect(token)) {
            throw TAuthenticationError("token is incorrect, illegal characters found");
        }
        return token;
    } catch (const TAuthenticationError& e) {
        throw;
    } catch (const TYdbException& e) {
        throw;
    } catch (const std::exception& e) {
        throw TAuthenticationError(TStringBuilder() << "Can't get Authentication info from CredentialsProvider. " << e.what());
    }
}

void SetDatabaseHeader(TCallMeta& meta, const std::string& database) {
    // See TDbDriverStateTracker::GetDriverState to find place where we do quote non ASCII characters
    meta.Aux.push_back({YDB_DATABASE_HEADER, database});
}

std::string CreateSDKBuildInfo() {
    return std::string("ydb-cpp-sdk/") + GetSdkSemver();
}

std::string BuildFullBuildInfo(const IConnectionsParams& params, bool includeObservability) {
    auto result = CreateSDKBuildInfo();
    if (includeObservability && params.GetTraceProvider()) {
        result += " ydb-sdk-tracing/";
        result += NObservability::kTracingChainVersion;
    }
    if (includeObservability && params.GetExternalMetricRegistry()) {
        result += " ydb-sdk-metrics/";
        result += NObservability::kMetricsChainVersion;
    }
    auto extra = params.GetBuildInfoExtra();
    if (!extra.empty()) {
        result += ';';
        result += extra;
    }
    return result;
}

class TScheduledCallback : public TThrRefBase {
public:
    TScheduledCallback(TDelayedCb callback, bool notifyClosed)
        : Callback_(std::move(callback)), NotifyClosed_(notifyClosed) {}

    void Start(TDeadline deadline, IQueueClientContextProvider& provider) {
        Guard_ = provider.GetCallbackGuardFactory();
        auto context = provider.CreateContext();
        if (!context) {
            Finish(false);
            return;
        }
        {
            std::lock_guard lock(Mutex_);
            Context_ = context;
            Alarm_.Set(context->CompletionQueue(), deadline, Tag_.Prepare());
        }
        context->SubscribeCancel([self = TIntrusivePtr<TScheduledCallback>(this)] { self->Alarm_.Cancel(); });
    }

private:
    void Finish(bool ok) {
        {
            std::lock_guard lock(Mutex_);
            Context_.reset();
        }
        auto guard = Guard_ ? Guard_() : nullptr;
        auto callback = std::move(Callback_);
        const bool entered = !guard || guard->IsEntered();
        if (entered || NotifyClosed_) {
            callback(entered && ok);
        }
    }

    TDelayedCb Callback_;
    const bool NotifyClosed_;
    TQueueClientCallbackGuardFactory Guard_;
    std::mutex Mutex_;
    IQueueClientContextPtr Context_;
    grpc::Alarm Alarm_;
    NYdbGrpc::TQueueClientFixedEvent<TScheduledCallback> Tag_{this, &TScheduledCallback::Finish};
};

TGRpcConnectionsImpl::TGRpcConnectionsImpl(std::shared_ptr<IConnectionsParams> params)
    : MetricRegistryPtr_(nullptr)
    , ClientThreadsNum_(params->GetClientThreadsNum())
    , OwnsResponseQueue_(!params->GetExecutor())
    , DefaultDiscoveryEndpoint_(params->GetEndpoint())
    , SslCredentials_(params->GetSslCredentials())
    , DefaultDatabase_(params->GetDatabase())
    , DefaultCredentialsProviderFactory_(params->GetCredentialsProviderFactory())
    , DiscoveryLongPollTimeout_(params->GetDiscoveryLongPollTimeout())
    , StateTracker_(this)
    , DefaultDiscoveryMode_(params->GetDiscoveryMode())
    , MaxQueuedRequests_(params->GetMaxQueuedRequests())
    , MaxQueuedResponses_(params->GetMaxQueuedResponses())
    , DrainOnDtors_(params->GetDrinOnDtors())
    , BalancingSettings_(params->GetBalancingSettings())
    , GRpcKeepAliveTimeout_(TDeadline::SafeDurationCast(params->GetGRpcKeepAliveTimeout()))
    , GRpcKeepAlivePermitWithoutCalls_(params->GetGRpcKeepAlivePermitWithoutCalls())
    , GRpcLoadBalancingPolicy_(params->GetGRpcLoadBalancingPolicy())
    , GRpcCompressionAlgorithm_(params->GetGRpcCompressionAlgorithm())
    , MemoryQuota_(params->GetMemoryQuota())
    , MaxInboundMessageSize_(params->GetMaxInboundMessageSize())
    , MaxOutboundMessageSize_(params->GetMaxOutboundMessageSize())
    , MaxMessageSize_(params->GetMaxMessageSize())
    , QueuedRequests_(0)
    , TcpKeepAliveSettings_(params->GetTcpKeepAliveSettings())
    , TcpNoDelay_(params->GetTcpNoDelay())
    , SocketIdleTimeout_(TDeadline::SafeDurationCast(params->GetSocketIdleTimeout()))
    , GrpcChannelCloseTimeout_(params->GetGrpcChannelCloseTimeout())
    , ChannelPool_(std::make_shared<NYdbGrpc::TChannelPool>(TcpKeepAliveSettings_, params->GetSocketIdleTimeout(), TcpNoDelay_))
    , MetricRegistry_(params->GetExternalMetricRegistry())
    , TraceProvider_(params->GetTraceProvider())
    , BuildInfoWithoutObservability_(BuildFullBuildInfo(*params, false))
    , BuildInfo_(BuildFullBuildInfo(*params, true))
    , NetworkThreadsNum_(params->GetNetworkThreadsNum())
    , UsePerChannelTcpConnection_(params->GetUsePerChannelTcpConnection())
    , GRpcClientLow_(NetworkThreadsNum_)
    , Log(params->GetLog())
    , DriverScope_(GetSdkRuntime().CreateDriverScope(GRpcClientLow_))
{
#ifndef YDB_GRPC_BYPASS_CHANNEL_POOL
    if (SocketIdleTimeout_ != TDeadline::Duration::max()) {
        auto channelPoolUpdateWrapper = [this]
            (NYdb::NIssue::TIssues&&, EStatus status) mutable
        {
            if (status != EStatus::SUCCESS) {
                return false;
            }

            ChannelPool_->DeleteExpiredStubsHolders();
            return true;
        };
        AddPeriodicTask(channelPoolUpdateWrapper, SocketIdleTimeout_ / 10);
    }
#endif
    if (params->GetExecutor()) {
        ResponseQueue_ = params->GetExecutor();
    } else {
        // TAdaptiveThreadPool ignores params
        ResponseQueue_ = CreateThreadPoolExecutor(ClientThreadsNum_, MaxQueuedRequests_);
    }

    ResponseQueue_->Start();
    DiscoveryPublisher_ = CreateThreadPoolExecutor(0);
    DiscoveryResponsePoster_ = CreateThreadPoolExecutor(1);
    if (!DefaultDatabase_.empty()) {
        DefaultState_ = StateTracker_.GetDriverState(
            DefaultDatabase_,
            DefaultDiscoveryEndpoint_,
            DefaultDiscoveryMode_,
            SslCredentials_,
            DefaultCredentialsProviderFactory_
        );
    }
}

TGRpcConnectionsImpl::~TGRpcConnectionsImpl() {
    Stop(true);
    DriverScope_->CloseCallbacksAndWait();
}

bool TGRpcConnectionsImpl::IsCurrentThreadInSdkCallback() noexcept {
    return TDriverScope::IsCurrentThreadInCallback();
}

void TGRpcConnectionsDeleter::operator()(TGRpcConnectionsImpl* connections) const noexcept {
    if (!connections) {
        return;
    }

    connections->DriverScope_->DeferOrRun([connections] {
        delete connections;
    });
}

void TGRpcConnectionsImpl::AddPeriodicTask(TPeriodicCb&& cb, TDeadline::Duration period) {
    std::shared_ptr<IQueueClientContext> context;
    if (!TryCreateContext(context)) {
        NYdb::NIssue::TIssues issues;
        DriverScope_->RunGuarded(
            [&] { cb(std::move(issues), EStatus::CLIENT_INTERNAL_ERROR); },
            [&] { cb(std::move(issues), EStatus::CLIENT_CANCELLED); });
    } else {
        SchedulePeriodic(std::move(cb), period, std::move(context));
    }
}

void TGRpcConnectionsImpl::SchedulePeriodic(TPeriodicCb cb, TDeadline::Duration period, IQueueClientContextPtr context) {
    ScheduleAlarm(TDeadline::AfterDuration(period), [this, cb = std::move(cb), period, context](bool ok) mutable {
        NYdb::NIssue::TIssues issues;
        if (!ok) {
            issues.AddIssue(NYdb::NIssue::TIssue("Deferred timer interrupted"));
            cb(std::move(issues), EStatus::CLIENT_INTERNAL_ERROR);
        } else if (cb(std::move(issues), EStatus::SUCCESS)) {
            if (auto next = CreateContext()) {
                SchedulePeriodic(std::move(cb), period, std::move(next));
            }
        }
    }, *context);
}

void TGRpcConnectionsImpl::PostToResponseQueue(std::function<void()>&& f) {
    auto context = CreateContext();
    Y_ENSURE(context, "Driver stopped");
    QueueCallback(std::move(f), std::move(context));
}

void TGRpcConnectionsImpl::QueueCallback(TSimpleCb f, IQueueClientContextPtr context) {
    if (context) {
        PostResponse(ResponseQueue_, DriverScope_, [scope = DriverScope_, f = std::move(f), context = std::move(context)]() mutable {
            scope->RunGuarded([&] { auto hold = std::move(context); auto cb = std::move(f); cb(); },
                             [&] { f = {}; context.reset(); });
        });
    }
}

void TGRpcConnectionsImpl::ScheduleDelayedTask(TSimpleCb&& fn, TDeadline deadline) {
    auto context = CreateContext();
    if (!context || deadline <= TDeadline::Now()) {
        QueueCallback(std::move(fn), std::move(context));
        return;
    }
    ScheduleAlarm(deadline, [this, fn = std::move(fn), context](bool ok) mutable {
        if (ok) {
            QueueCallback(std::move(fn), std::move(context));
        }
    }, *context);
}

void TGRpcConnectionsImpl::ScheduleDelayedTask(TSimpleCb&& fn, TDeadline::Duration delay) {
    ScheduleDelayedTask(std::move(fn), TDeadline::AfterDuration(delay));
}

NThreading::TFuture<bool> TGRpcConnectionsImpl::ScheduleFuture(
        TDuration timeout,
        IQueueClientContextPtr context)
{
    auto promise = NThreading::NewPromise<bool>();
    ScheduleCallback(timeout, [promise](bool ok) mutable { promise.SetValue(ok); }, std::move(context));
    return promise.GetFuture();
}

void TGRpcConnectionsImpl::ScheduleCallback(TDuration timeout, TDelayedCb callback, IQueueClientContextPtr context) {
    IQueueClientContextProvider& provider = context ? static_cast<IQueueClientContextProvider&>(*context) : *this;
    ScheduleAlarm(TDeadline::AfterDuration(timeout), std::move(callback), provider, true);
}

void TGRpcConnectionsImpl::ScheduleAlarm(TDeadline deadline, TDelayedCb cb, IQueueClientContextProvider& provider, bool notifyClosed) {
    MakeIntrusive<TScheduledCallback>(std::move(cb), notifyClosed)->Start(deadline, provider);
}

TDbDriverStatePtr TGRpcConnectionsImpl::GetDriverState(
    const std::optional<std::string>& database,
    const std::optional<std::string>& discoveryEndpoint,
    const std::optional<EDiscoveryMode>& discoveryMode,
    const std::optional<TSslCredentials>& sslCredentials,
    const std::optional<std::shared_ptr<ICredentialsProviderFactory>>& credentialsProviderFactory
) {
    return StateTracker_.GetDriverState(
        database.value_or(DefaultDatabase_),
        discoveryEndpoint.value_or(DefaultDiscoveryEndpoint_),
        discoveryMode.value_or(DefaultDiscoveryMode_),
        sslCredentials.value_or(SslCredentials_),
        credentialsProviderFactory.value_or(DefaultCredentialsProviderFactory_));
}

IQueueClientContextPtr TGRpcConnectionsImpl::CreateContext() {
    return DriverScope_->CreateContext();
}

TQueueClientCallbackGuardFactory TGRpcConnectionsImpl::GetCallbackGuardFactory() {
    return DriverScope_->GetCallbackGuardFactory();
}

bool TGRpcConnectionsImpl::TryCreateContext(IQueueClientContextPtr& context) {
    if (!context) {
        // Keep CQ running until the request is complete
        context = CreateContext();
        if (!context) {
            return false;
        }
    }
    return true;
}

void TGRpcConnectionsImpl::Stop(bool wait) {
    auto driverScope = DriverScope_;
    StateTracker_.SendNotification(
        TDbDriverState::ENotifyType::STOP,
        [driverScope = std::move(driverScope)](TDbDriverState::TCb& cb) {
            return driverScope->RunGuarded(
                [&] { return cb(); },
                [] { return NThreading::MakeFuture(); });
        }).Wait();
    DriverScope_->Cancel();
    GRpcClientLow_.Stop(wait);
    if (wait) {
        StopResponseQueue();
        DriverScope_->WaitCallbacksDrained();
    }
}

void TGRpcConnectionsImpl::SetGrpcKeepAlive(NYdbGrpc::TGRpcClientConfig& config, const TDeadline::Duration& timeout, bool permitWithoutCalls) {
    std::uint64_t timeoutMs = std::chrono::duration_cast<std::chrono::milliseconds>(timeout).count();
    config.IntChannelParams[GRPC_ARG_KEEPALIVE_TIME_MS] = timeoutMs;
    config.IntChannelParams[GRPC_ARG_KEEPALIVE_TIMEOUT_MS] = timeoutMs;
    config.IntChannelParams[GRPC_ARG_HTTP2_MAX_PINGS_WITHOUT_DATA] = 0;
    config.IntChannelParams[GRPC_ARG_KEEPALIVE_PERMIT_WITHOUT_CALLS] = permitWithoutCalls ? 1 : 0;
}

void TGRpcConnectionsImpl::SetGrpcCompressionAlgorithm(NYdbGrpc::TGRpcClientConfig& config, EGrpcCompressionAlgorithm algorithm) {
    switch (algorithm) {
        case EGrpcCompressionAlgorithm::None:
            config.CompressionAlgorithm = GRPC_COMPRESS_NONE;
            break;
        case EGrpcCompressionAlgorithm::Deflate:
            config.CompressionAlgorithm = GRPC_COMPRESS_DEFLATE;
            break;
        case EGrpcCompressionAlgorithm::Gzip:
            config.CompressionAlgorithm = GRPC_COMPRESS_GZIP;
            break;
    }
}

bool IsDiscoveryDeadlineExpired(std::string_view debug, TDeadline deadline) {
    const auto now = TDeadline::Clock::now();
    if (now < deadline.GetTimePoint()) {
        return false;
    }
    // The filter-stack gRPC client labels local expiry as a peer error too.
    // Its status timestamp is recorded before the completion queue delivers it.
    constexpr std::string_view timeField = "created_time:\"";
    const auto position = debug.rfind(timeField);
    if (position == std::string_view::npos) {
        return !debug.starts_with("Error received from peer");
    }
    const auto begin = position + timeField.size();
    const auto end = debug.find('"', begin);
    TInstant received;
    if (end == std::string_view::npos || !TInstant::TryParseIso8601(debug.substr(begin, end - begin), received)) {
        return true;
    }
    const auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(now - deadline.GetTimePoint());
    return received + TDuration::MilliSeconds(1) >= TInstant::Now() - TDuration::MicroSeconds(elapsed.count());
}

bool TGRpcConnectionsImpl::CanWaitForDiscovery() const {
    auto* pool = dynamic_cast<TThreadPoolExecutor*>(ResponseQueue_.get());
    return DriverScope_->CanWaitForDiscovery(pool && pool->IsAdaptive(), ResponseQueue_.get());
}

void TGRpcConnectionsImpl::DispatchDiscoveryResult(const IQueueClientContextPtr& context, std::function<void()> deliver,
    bool onResponseExecutor) {
    auto& publisher = onResponseExecutor && ResponseQueue_->IsAsync()
        ? DiscoveryResponsePoster_ : DiscoveryPublisher_;
    publisher->Start();
    publisher->Post([queue = ResponseQueue_, scope = DriverScope_, weak = std::weak_ptr(context),
                     pending = std::make_shared<std::function<void()>>(std::move(deliver)), onResponseExecutor] {
        auto run = [scope, pending] {
            auto invoke = [&] { std::exchange(*pending, {})(); };
            scope->RunGuarded(invoke, invoke);
        };
        if (onResponseExecutor) {
            for (;;) {
                try {
                    PostResponse(queue, scope, run);
                    return;
                } catch (const TThreadPoolException&) {
                    if (!*pending) {
                        return;
                    }
                    auto context = weak.lock();
                    auto* pool = dynamic_cast<TThreadPoolExecutor*>(queue.get());
                    if (!context || context->IsCancelled() || (pool && pool->IsStopped())) {
                        break;
                    }
                    std::this_thread::sleep_for(std::chrono::milliseconds(10));
                }
            }
        }
        run();
    });
}

void TGRpcConnectionsImpl::AwaitDiscovery(TDbDriverState& state, TDeadline deadline,
    IQueueClientContextPtr context, std::function<void(TPlainStatus)> resume) {
    auto fail = [&](TPlainStatus status, bool counted = false, bool onResponseExecutor = true) {
        auto deliver = [this, context, counted, resume = std::move(resume), status = std::move(status)]() mutable {
            if (counted) {
                --QueuedRequests_;
            }
            resume(context->IsCancelled() ? MakeClientStoppedStatus() : std::move(status));
        };
        if (NYdbGrpc::IsGRpcCompletionThread()) {
            DispatchDiscoveryResult(context, std::move(deliver), onResponseExecutor);
        } else {
            deliver();
        }
    };
    if (context->IsCancelled() || deadline <= TDeadline::Now()) {
        fail({EStatus::CLIENT_DEADLINE_EXCEEDED, "Request deadline exceeded during discovery"}, false, false);
        return;
    }
    const bool counted = state.DiscoveryMode == EDiscoveryMode::Async;
    if (counted) {
        auto queued = QueuedRequests_.load();
        do {
            if (queued >= MaxQueuedRequests_) {
                state.StatCollector.IncReqFailQueueOverflow();
                fail({EStatus::CLIENT_LIMITS_REACHED, "Requests queue limit reached"});
                return;
            }
        } while (!QueuedRequests_.compare_exchange_weak(queued, queued + 1));
    }
    auto refresh = counted ? state.EndpointPool.Worker->UpdateAsync(TEndpointPool::EUpdate::UserRequest) : state.InitialDiscovery;
    if (!refresh.Initialized()) {
        state.StatCollector.IncReqFailNoEndpoint();
        fail({EStatus::UNAVAILABLE, "Endpoint list is empty"}, counted);
        return;
    }
    auto timer = context->CreateContext();
    if (!timer) {
        fail(MakeClientStoppedStatus(), counted);
        return;
    }
    auto ready = NThreading::NewPromise<TPlainStatus>();
    ready.GetFuture().Subscribe([this, context, timer, deadline, counted, resume = std::move(resume)](const auto& result) mutable {
        timer->Cancel();
        if (counted) {
            --QueuedRequests_;
        }
        if (context->IsCancelled()) {
            resume(MakeClientStoppedStatus());
        } else if (deadline <= TDeadline::Now()) {
            resume({EStatus::CLIENT_DEADLINE_EXCEEDED, "Request deadline exceeded during discovery"});
        } else {
            auto status = result.GetValue();
            resume({status.Status, std::move(status.Issues)});
        }
    });

    auto subscriptions = DiscoverySubscriptions_;
    auto subscription = subscriptions->Subscribe(refresh, [this, ready, weak = std::weak_ptr(timer)](const auto& result) {
        if (auto timer = weak.lock()) {
            DispatchDiscoveryResult(timer, [ready, status = result.GetValue()]() mutable { ready.TrySetValue(std::move(status)); }, true);
        }
    });
    auto unsubscribe = [subscriptions, subscription] {
        if (subscription) {
            subscriptions->Unsubscribe(*subscription);
        }
    };
    std::shared_ptr<grpc::Alarm> alarm;
    if (deadline != TDeadline::Max()) {
        // A data RPC can block the gRPC completion queue while handing a response to the executor.
        alarm = std::make_shared<grpc::Alarm>();
        alarm->Set(deadline, [this, ready, weak = std::weak_ptr(timer), unsubscribe](bool expired) mutable {
            if (expired) {
                if (auto timer = weak.lock()) {
                    unsubscribe();
                    DispatchDiscoveryResult(timer, [ready]() mutable {
                        ready.TrySetValue({EStatus::CLIENT_DEADLINE_EXCEEDED, "Request deadline exceeded during discovery"});
                    }, false);
                }
            }
        });
    }
    timer->SubscribeCancel([this, context, ready, alarm, unsubscribe] {
        if (alarm) {
            alarm->Cancel();
        }
        unsubscribe();
        if (context->IsCancelled()) {
            DispatchDiscoveryResult(context, [ready]() mutable { ready.TrySetValue(MakeClientStoppedStatus()); }, false);
        }
    });
}

void TGRpcConnectionsImpl::PublishReadiness(NThreading::TPromise<void> ready, IQueueClientContextPtr lifetime, bool onResponseExecutor) {
    auto published = NThreading::NewPromise<void>();
    published.GetFuture().Subscribe([ready = std::move(ready), lifetime](const auto&) mutable { ready.TrySetValue(); });
    // Shutdown must finish readiness even when its configured worker is occupied.
    lifetime->SubscribeCancel([this, published, weak = std::weak_ptr(lifetime)] {
        if (auto context = weak.lock()) {
            DispatchDiscoveryResult(context, [published]() mutable { published.TrySetValue(); }, false);
        }
    });
    DispatchDiscoveryResult(lifetime, [published]() mutable { published.TrySetValue(); }, onResponseExecutor);
}

NThreading::TFuture<TListEndpointsResult> TGRpcConnectionsImpl::GetEndpoints(TDbDriverStatePtr state, const std::string& hash, IQueueClientContextPtr context) {
    using TService = Ydb::Discovery::V1::DiscoveryService;
    Ydb::Discovery::ListEndpointsRequest request;
    request.set_database(TStringType{state->Database});
    request.set_snapshot_hash(hash.data(), hash.size());
    auto promise = NThreading::NewPromise<TListEndpointsResult>();
    auto extract = [promise](google::protobuf::Any* any, TPlainStatus status) mutable {
        const bool expired = status.Ok() && !any;
        TListEndpointsResult result;
        if (any && status.Ok() && !any->UnpackTo(&result.Result)) {
            status = TPlainStatus::Internal("Invalid ListEndpoints result");
        }
        result.Unchanged = expired;
        result.DiscoveryStatus = std::move(status);
        promise.SetValue(std::move(result));
    };
    TRpcRequestSettings settings;
    settings.DiscoveryLongPoll = !hash.empty();
    settings.InternalDiscovery = true;
    settings.EndpointPolicy = TRpcRequestSettings::TEndpointPolicy::UseDiscoveryEndpoint;
    settings.Deadline = TDeadline::AfterDuration(hash.empty() ? GET_ENDPOINTS_TIMEOUT : TDeadline::SafeDurationCast(DiscoveryLongPollTimeout_));
    RunDeferred<TService, Ydb::Discovery::ListEndpointsRequest, Ydb::Discovery::ListEndpointsResponse>(
        std::move(request), std::move(extract), &TService::Stub::AsyncListEndpoints, state, INITIAL_DEFERRED_CALL_DELAY, settings, context);
    return promise.GetFuture();
}

void TGRpcConnectionsImpl::MutateDiscovery(TListEndpointsResult& result, TDbDriverState& state) {
    if (result.DiscoveryStatus.IsTransportError()) {
        state.StatCollector.IncDiscoveryFailDueTransportError();
    }
    std::lock_guard lock(MutatorLock_);
    if (auto mutator = DiscoveryMutatorCb) {
        auto endpoint = result.DiscoveryStatus.Endpoint;
        auto status = (*mutator)(&result.Result, NYdb::TStatus(std::move(result.DiscoveryStatus)),
            {.Database = state.Database, .DiscoveryEndpoint = state.DiscoveryEndpoint});
        auto issues = status.GetIssues();
        result.DiscoveryStatus = {status.GetStatus(), std::move(issues), endpoint, {}};
    }
    if (!DiscoveryLongPollTimeout_ || state.DiscoveryMode == EDiscoveryMode::Off) {
        result.Result.clear_snapshot_hash();
    }
}

bool TGRpcConnectionsImpl::GetDrainOnDtors() const {
    return DrainOnDtors_;
}

TBalancingPolicy::TImpl TGRpcConnectionsImpl::GetBalancingSettings() const {
    return BalancingSettings_;
}

bool TGRpcConnectionsImpl::StartStatCollecting(NMonitoring::IMetricRegistry* sensorsRegistry) {
    {
        std::lock_guard lock(ExtensionsLock_);
        if (MetricRegistryPtr_) {
            return false;
        }
        if (auto ptr = dynamic_cast<NMonitoring::TMetricRegistry*>(sensorsRegistry)) {
            MetricRegistryPtr_ = ptr;
        } else {
            std::cerr << "Unknown IMetricRegistry impl" << std::endl;
            return false;
        }
    }

    StateTracker_.SetMetricRegistry(MetricRegistryPtr_);
    return true;
}

NMonitoring::TMetricRegistry* TGRpcConnectionsImpl::GetMetricRegistry() {
    std::lock_guard lock(ExtensionsLock_);
    return MetricRegistryPtr_;
}

void TGRpcConnectionsImpl::RegisterExtension(IExtension* extension) {
    Extensions_.emplace_back(extension);
}

void TGRpcConnectionsImpl::RegisterExtensionApi(IExtensionApi* api) {
    ExtensionApis_.emplace_back(api);
}

std::shared_ptr<NMetrics::IMetricRegistry> TGRpcConnectionsImpl::GetExternalMetricRegistry() const {
    return MetricRegistry_;
}

std::shared_ptr<NTrace::ITraceProvider> TGRpcConnectionsImpl::GetTraceProvider() const {
    return TraceProvider_;
}

void TGRpcConnectionsImpl::SetDiscoveryMutator(IDiscoveryMutatorApi::TMutatorCb&& cb) {
    std::lock_guard lock(MutatorLock_);
    DiscoveryMutatorCb = cb ? std::make_shared<IDiscoveryMutatorApi::TMutatorCb>(std::move(cb)) : nullptr;
}

const TLog& TGRpcConnectionsImpl::GetLog() const {
    return Log;
}

void TGRpcConnectionsImpl::EnqueueResponse(TQueueResponse* action, bool onCompletionThread) {
    auto driverScope = DriverScope_;
    auto deliver = [action, driverScope = std::move(driverScope)]() {
        driverScope->RunGuarded(
            [&] { action->Process(nullptr); },
            [&] { action->Cancel(); });
    };
    if (onCompletionThread) {
        deliver();
    } else {
        PostResponse(ResponseQueue_, DriverScope_, std::move(deliver));
    }
}

void TGRpcConnectionsImpl::StopResponseQueue() {
    std::call_once(ResponseQueueStopOnce_, [this] {
        DiscoveryResponsePoster_->Stop();
        DiscoveryPublisher_->Stop();
        if (OwnsResponseQueue_) {
            ResponseQueue_->Stop();
        }
    });
}

TCallMeta TGRpcConnectionsImpl::MakeCallMeta(const TRpcRequestSettings& requestSettings, const TDbDriverStatePtr& dbState,
    NThreading::TFuture<std::string> authInfo) const {
    TCallMeta meta;
    meta.Timeout = requestSettings.Deadline;
    auto credentialsProvider = dbState->GetCredentialsProvider();
    if (requestSettings.UseAuth && credentialsProvider && credentialsProvider->IsValid()) {
        meta.Aux.push_back({YDB_AUTH_TICKET_HEADER, GetAuthInfo(authInfo)});
    }
    if (!requestSettings.TraceId.empty()) {
        meta.Aux.push_back({YDB_TRACE_ID_HEADER, requestSettings.TraceId});
    }

    if (!requestSettings.RequestType.empty()) {
        meta.Aux.push_back({YDB_REQUEST_TYPE_HEADER, requestSettings.RequestType});
    }

    if (!requestSettings.TraceParent.empty()) {
        meta.Aux.push_back({OTEL_TRACE_HEADER, requestSettings.TraceParent});
    } else if (TraceProvider_) {
        if (auto tracer = TraceProvider_->GetTracer(std::string(NObservability::Tracer::kSdkName))) {
            auto traceParent = tracer->GetCurrentTraceparent();
            if (!traceParent.empty()) {
                meta.Aux.push_back({OTEL_TRACE_HEADER, std::move(traceParent)});
            }
        }
    }

    if (!dbState->Database.empty()) {
        // See TDbDriverStateTracker::GetDriverState to find place where we do quote non ASCII characters
        meta.Aux.push_back({YDB_DATABASE_HEADER, dbState->Database});
    }

    static const std::string clientPid = GetClientPIDHeaderValue();

    meta.Aux.push_back({
        YDB_SDK_BUILD_INFO_HEADER,
        requestSettings.InternalDiscovery ? BuildInfo_ : BuildInfoWithoutObservability_});
    meta.Aux.push_back({YDB_CLIENT_PID, clientPid});
    meta.Aux.insert(meta.Aux.end(), requestSettings.Header.begin(), requestSettings.Header.end());

    return meta;
}

} // namespace NYdb
