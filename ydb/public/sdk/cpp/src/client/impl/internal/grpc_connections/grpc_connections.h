#pragma once

#include <ydb/public/sdk/cpp/src/client/impl/internal/internal_header.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/common_client/ssl_credentials.h>

#include "actions.h"
#include "params.h"

#include <ydb/public/api/grpc/ydb_discovery_v1.grpc.pb.h>
#include <ydb/public/sdk/cpp/src/client/impl/internal/common/client_pid.h>
#include <ydb/public/sdk/cpp/src/client/impl/internal/db_driver_state/state.h>
#include <ydb/public/sdk/cpp/src/client/impl/internal/rpc_request_settings/settings.h>
#include <ydb/public/sdk/cpp/src/client/impl/internal/sdk_runtime/runtime.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/resources/ydb_resources.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/extension_common/extension.h>

#include <ydb/public/sdk/cpp/src/library/issue/yql_issue_message.h>

#include <atomic>
#include <mutex>
#include <optional>

#if defined(_asan_enabled_)
#define YDB_ASAN_SIZE_ATTRIBUTES __attribute__((nodebug))
#else
#define YDB_ASAN_SIZE_ATTRIBUTES
#endif

namespace NYdb::inline Dev {

namespace NMetrics {
    class IMetricRegistry;
} // namespace NMetrics

namespace NTrace {
    class ITraceProvider;
} // namespace NTrace

constexpr TDeadline::Duration GRPC_KEEP_ALIVE_TIMEOUT_FOR_DISCOVERY = std::chrono::seconds(10);
constexpr TDeadline::Duration INITIAL_DEFERRED_CALL_DELAY = std::chrono::milliseconds(10); // The delay before first deferred service call
constexpr TDeadline::Duration GET_ENDPOINTS_TIMEOUT = std::chrono::seconds(10); // Time wait for ListEndpoints request, after this time we pass error to client

using NYdbGrpc::TCallMeta;
using NYdbGrpc::IQueueClientContextPtr;
using NYdbGrpc::IQueueClientContextProvider;
using NYdbGrpc::TQueueClientCallbackGuardFactory;

class ICredentialsProvider;

// Deferred callbacks
using TDeferredResultCb = std::function<void(google::protobuf::Any*, TPlainStatus status)>;

std::string GetAuthInfo(NThreading::TFuture<std::string> authInfo);
std::string CreateSDKBuildInfo();

class TGRpcConnectionsImpl
    : public IQueueClientContextProvider
    , public IInternalClient
{
    friend class TDeferredAction;
    friend class TDriver;
    friend struct TGRpcConnectionsDeleter;
public:
    TGRpcConnectionsImpl(std::shared_ptr<IConnectionsParams> params);
    ~TGRpcConnectionsImpl();

    static bool IsCurrentThreadInSdkCallback() noexcept;

public:
    void AddPeriodicTask(TPeriodicCb&& cb, TDeadline::Duration period) override;
    void PostToResponseQueue(std::function<void()>&& f) override;

    void ScheduleDelayedTask(TSimpleCb&& fn, TDeadline deadline);
    void ScheduleDelayedTask(TSimpleCb&& fn, TDeadline::Duration delay);

    NThreading::TFuture<bool> ScheduleFuture(
        TDuration timeout,
        IQueueClientContextPtr token = nullptr
    );
    void ScheduleCallback(
        TDuration timeout,
        std::function<void(bool)> callback,
        IQueueClientContextPtr token = nullptr
    ) override;
    // The idea is: sometimes we need to work with multiple databases simultaneously
    // This method returns DbDriverState (or just db state) for given database credentials pair
    // this state is used to keep data related to particular database.
    TDbDriverStatePtr GetDriverState(
        const std::optional<std::string>& database,
        const std::optional<std::string>& discoveryEndpoint,
        const std::optional<EDiscoveryMode>& discoveryMode,
        const std::optional<TSslCredentials>& sslCredentials,
        const std::optional<std::shared_ptr<ICredentialsProviderFactory>>& credentialsProviderFactory
    );
    IQueueClientContextPtr CreateContext() override;
    TDuration GetEndpointRemovalGracePeriod() const override { return EndpointRemovalGracePeriod_; }
    TQueueClientCallbackGuardFactory GetCallbackGuardFactory() override;
    bool TryCreateContext(IQueueClientContextPtr& context);
    void Stop(bool wait = false);

    std::uint64_t GetMaxOutboundMessageSize() const {
        if (MaxOutboundMessageSize_ > 0) {
            return MaxOutboundMessageSize_;
        }
        return MaxMessageSize_ > 0 ? MaxMessageSize_ : NGrpc::DEFAULT_GRPC_MESSAGE_SIZE_LIMIT;
    }

    template<typename TService>
    using TServiceConnection = NYdbGrpc::TServiceConnection<TService>;

    static void SetGrpcKeepAlive(NYdbGrpc::TGRpcClientConfig& config, const TDeadline::Duration& timeout, bool permitWithoutCalls);

    static void SetGrpcCompressionAlgorithm(NYdbGrpc::TGRpcClientConfig& config, EGrpcCompressionAlgorithm algorithm);

    using TCredentialsWaitResult = std::optional<TPlainStatus>;
    using TCredentialsCallback = std::function<void(TCredentialsWaitResult)>;

    NThreading::TFuture<void> CredentialsReadyToWaitFor(
        const TDbDriverStatePtr& dbState,
        const TRpcRequestSettings& requestSettings,
        const IQueueClientContextPtr& context,
        NThreading::TFuture<std::string>& authInfo) const;

    void DeferUntilCredentialsReady(
        const TRpcRequestSettings& requestSettings,
        IQueueClientContextPtr& context,
        NThreading::TFuture<void> credentialsReady,
        TCredentialsCallback callback);

    template<typename TService>
    std::pair<std::unique_ptr<TServiceConnection<TService>>, TEndpointRecord> GetServiceConnection(
        const TDbDriverStatePtr& dbState, const TRpcRequestSettings& settings)
    {
        auto clientConfig = NYdbGrpc::TGRpcClientConfig(dbState->DiscoveryEndpoint);
        TEndpointRecord endpoint;
        const auto& sslCredentials = dbState->SslCredentials;
        clientConfig.SslCredentials = {.pem_root_certs = TStringType{sslCredentials.CaCert}, .pem_private_key = TStringType{sslCredentials.PrivateKey}, .pem_cert_chain = TStringType{sslCredentials.Cert}};
        clientConfig.EnableSsl = sslCredentials.IsEnabled;

        clientConfig.MemQuota = MemoryQuota_;

        if (MaxMessageSize_ > 0) {
            clientConfig.MaxMessageSize = MaxMessageSize_;
        }
        if (MaxInboundMessageSize_ > 0) {
            clientConfig.MaxInboundMessageSize = MaxInboundMessageSize_;
        }
        clientConfig.MaxOutboundMessageSize = GetMaxOutboundMessageSize();

        clientConfig.LoadBalancingPolicy = GRpcLoadBalancingPolicy_;

        SetGrpcCompressionAlgorithm(clientConfig, GRpcCompressionAlgorithm_);

        if (dbState->DiscoveryMode != EDiscoveryMode::Off) {
            if (std::is_same<TService,Ydb::Discovery::V1::DiscoveryService>()
                || dbState->Database.empty()
                || settings.EndpointPolicy == TRpcRequestSettings::TEndpointPolicy::UseDiscoveryEndpoint)
            {
                SetGrpcKeepAlive(clientConfig, GRPC_KEEP_ALIVE_TIMEOUT_FOR_DISCOVERY, GRpcKeepAlivePermitWithoutCalls_);
            } else {
                endpoint = dbState->EndpointPool.GetEndpoint(settings.PreferredEndpoint,
                    settings.EndpointPolicy == TRpcRequestSettings::TEndpointPolicy::UsePreferredEndpointStrictly,
                    settings.CreateSessionNodes.get());
                if (!endpoint) {
                    return {};
                }
                clientConfig.Locator = endpoint.Endpoint;
                clientConfig.SslTargetNameOverride = endpoint.SslTargetNameOverride;
                if (GRpcKeepAliveTimeout_ > TDeadline::Duration::zero()) {
                    SetGrpcKeepAlive(clientConfig, GRpcKeepAliveTimeout_, GRpcKeepAlivePermitWithoutCalls_);
                }
            }
        }

        if (settings.GetSessionError()) {
            return {};
        }

        if (UsePerChannelTcpConnection_) {
            clientConfig.IntChannelParams[GRPC_ARG_USE_LOCAL_SUBCHANNEL_POOL] = 1;
        }

        std::unique_ptr<TServiceConnection<TService>> conn;
#ifndef YDB_GRPC_BYPASS_CHANNEL_POOL
        ChannelPool_.GetStubsHolderLocked(
            clientConfig.Locator, clientConfig, [&conn, this](NYdbGrpc::TStubsHolder& holder) mutable {
            conn.reset(GRpcClientLow_.CreateGRpcServiceConnection<TService>(holder).release());
        });
#else
        conn = std::move(GRpcClientLow_.CreateGRpcServiceConnection<TService>(clientConfig));
#endif
        if (!endpoint) {
            endpoint.Endpoint = std::move(clientConfig.Locator);
        }
        return {std::move(conn), std::move(endpoint)};
    }

    template<class TService, class TRequest, class TResponse>
    using TSimpleRpc =
        typename NYdbGrpc::TSimpleRequestProcessor<
            typename TService::Stub,
            TRequest,
            TResponse>::TAsyncRequest;

    template<class TCallback>
    static void FailServiceConnection(TCallback& callback, TPlainStatus status, const TDriverScope::TPtr& scope) {
        scope->RunGuarded([&] { callback(std::move(status)); }, [&] { callback(MakeClientStoppedStatus()); });
    }

    template<typename TRequest>
    class TRequestWrapper {
    public:
        // Implicit conversion from rvalue reference
        TRequestWrapper(TRequest&& request) 
            : Storage_(std::move(request))
        {}

        // Implicit conversion from pointer. Means that request is allocated on Arena
        TRequestWrapper(TRequest* request)
            : Storage_(request)
        {}

        const TRequest& Get() const {
            if (const auto* ptr = std::get_if<TRequest*>(&Storage_)) {
                return **ptr;
            }
            return std::get<TRequest>(Storage_);
        }

    private:
        std::variant<TRequest*, TRequest> Storage_;
    };

private:
    template<class TService>
    struct TPreparedCall {
        std::unique_ptr<TServiceConnection<TService>> Connection;
        std::string Address;
        IQueueClientContextPtr Context;
        TCallMeta Meta;
        TInstant Started = TInstant::Zero();
    };

    template<class TService, bool MeasureLatency, class TCallback>
    YDB_ASAN_SIZE_ATTRIBUTES
    void PrepareCall(
        const TDbDriverStatePtr& dbState,
        const TRpcRequestSettings& settings,
        IQueueClientContextPtr context,
        NThreading::TFuture<std::string> authInfo,
        TCallback callback)
    {
        Y_ABORT_UNLESS(dbState);
        if (auto ready = CredentialsReadyToWaitFor(dbState, settings, context, authInfo); ready.Initialized()) {
            DeferUntilCredentialsReady(settings, context, std::move(ready),
                [this, dbState, settings, context, authInfo, callback = std::move(callback)]
                (std::optional<TPlainStatus> error) YDB_ASAN_SIZE_ATTRIBUTES mutable {
                    if (error) {
                        callback(std::move(*error), {});
                    } else {
                        PrepareCall<TService, MeasureLatency>(dbState, settings, std::move(context),
                                              std::move(authInfo), std::move(callback));
                    }
                });
            return;
        }

        auto error = ValidateClientTlsCredentials(dbState);
        if (error || !TryCreateContext(context)) {
            DriverScope_->RunGuarded(
                [&] { callback(error ? std::move(*error) : MakeClientStoppedStatus(), {}); },
                [&] { callback(MakeClientStoppedStatus(), {}); });
            return;
        }

        const auto started = MeasureLatency && dbState->StatCollector.IsCollecting() && !settings.DiscoveryLongPoll
            ? TInstant::Now() : TInstant::Zero();
        WithServiceConnection<TService>(
            [started, context = std::move(context), callback = std::move(callback)]
            (TPlainStatus status, TPreparedCall<TService> call = {}) mutable {
                call.Started = started;
                if (status.Ok()) {
                    call.Context = std::move(context);
                } else {
                    context.reset();
                }
                callback(std::move(status), std::move(call));
            }, dbState, settings, std::move(authInfo));
    }

    template<class TResponse>
    void EnqueueResponse(
        TResponseCb<TResponse>&& callback,
        IQueueClientContextPtr context,
        NYdbGrpc::TGrpcStatus status,
        std::string address,
        TResponse* response = nullptr,
        std::multimap<std::string, std::string> metadata = {})
    {
        struct TSuccess {
            TResponse Response;
            std::multimap<std::string, std::string> Metadata;
        };
        auto post = [&]<class TPayload>(std::in_place_type_t<TPayload>, auto&&... args) {
            struct TWork : TAtomicRefCount<TWork> {
                std::optional<TPayload> Payload;
                TResponseCb<TResponse> Callback;
                IQueueClientContextPtr Context;
                std::string Address;
            };
            // Executors may copy or retain a posted function. Share the work and release it after delivery.
            auto work = MakeIntrusive<TWork>();
            work->Payload.emplace(std::forward<decltype(args)>(args)...);
            work->Callback.swap(callback);
            work->Context = std::move(context);
            work->Address = std::move(address);
            ResponseQueue_->Post([work = std::move(work), scope = DriverScope_] {
                auto address = std::move(work->Address);
                auto finish = [&](TResponse* response, TPlainStatus result) {
                    // The callback can own the last driver reference. Release it inside the guard.
                    auto callback = std::exchange(work->Callback, nullptr);
                    work->Context.reset();
                    callback(response, std::move(result));
                };
                scope->RunGuarded([&] {
                    auto& payload = *work->Payload;
                    if constexpr (std::is_same_v<TPayload, TSuccess>) {
                        finish(&payload.Response, TPlainStatus(EStatus::SUCCESS, {}, address, std::move(payload.Metadata)));
                    } else {
                        TPlainStatus result(payload, address);
                        if (!address.empty()) {
                            result.Issues.AddIssue(NIssue::TIssue("Grpc error response on endpoint " + address));
                        }
                        finish(nullptr, std::move(result));
                    }
                }, [&] { finish(nullptr, MakeClientStoppedStatus()); });
                work->Payload.reset();
            });
        };
        if (status.Ok()) {
            Y_ABORT_UNLESS(response);
            metadata.merge(status.ServerTrailingMetadata);
            post(std::in_place_type<TSuccess>, std::move(*response), std::move(metadata));
        } else {
            post(std::in_place_type<NYdbGrpc::TGrpcStatus>, std::move(status));
        }
    }

public:
    template<typename TService, typename TRequest, typename TResponse>
    YDB_ASAN_SIZE_ATTRIBUTES
    void Run(
        TRequestWrapper<TRequest>&& request,
        TResponseCb<TResponse>&& callback,
        TSimpleRpc<TService, TRequest, TResponse> rpc,
        TDbDriverStatePtr dbState,
        const TRpcRequestSettings& settings,
        IQueueClientContextPtr context = nullptr,
        NThreading::TFuture<std::string> authInfo = {})
    {
        PrepareCall<TService, true>(dbState, settings, std::move(context), std::move(authInfo),
            [this, dbState, rpc, request = std::move(request), callback = std::exchange(callback, nullptr),
             longPoll = settings.DiscoveryLongPoll]
            (TPlainStatus status, TPreparedCall<TService> call) mutable {
                if (call.Started != TInstant::Zero()) {
                    callback = [cb = std::move(callback), weak = std::weak_ptr(dbState), started = call.Started]
                        (TResponse* response, TPlainStatus status) {
                            Y_ABORT_UNLESS(!status.Ok() || response);
                            const auto size = response ? response->ByteSizeLong() : 0;
                            cb(response, std::move(status));
                            if (auto state = weak.lock()) {
                                state->StatCollector.IncRequestLatency(TInstant::Now() - started);
                                state->StatCollector.IncResultSize(size);
                            }
                        };
                }
                if (!status.Ok()) {
                    auto cb = std::exchange(callback, nullptr);
                    cb(nullptr, std::move(status));
                    return;
                }

                auto onResponse = [this, dbState, context = call.Context, address = std::move(call.Address),
                                   cb = std::exchange(callback, nullptr), endpointStop = call.Meta.EndpointStop, longPoll]
                    (const grpc::ClientContext& ctx, NYdbGrpc::TGrpcStatus&& status, TResponse&& response) mutable {
                        dbState->StatCollector.DecGRpcInFlight();
                        dbState->StatCollector.DecGRpcInFlightByHost(address);
                        std::multimap<std::string, std::string> metadata;
                        if (status.Ok()) {
                            for (const auto* headers : {&ctx.GetServerInitialMetadata(), &ctx.GetServerTrailingMetadata()}) {
                                for (const auto& [name, value] : *headers) {
                                    metadata.emplace(std::string(name.begin(), name.end()),
                                                     std::string(value.begin(), value.end()));
                                }
                            }
                        } else {
                            const bool pollEnded = longPoll && !status.InternalError &&
                                (status.GRpcStatusCode == grpc::StatusCode::DEADLINE_EXCEEDED ||
                                 (status.GRpcStatusCode == grpc::StatusCode::CANCELLED && context->IsCancelled()));
                            const bool retired = status.GRpcStatusCode == grpc::StatusCode::CANCELLED &&
                                endpointStop.stop_requested();
                            if (!pollEnded && !retired) {
                                dbState->StatCollector.IncReqFailDueTransportError();
                                dbState->StatCollector.IncTransportErrorsByHost(address);
                                dbState->EndpointPool.BanEndpoint(address);
                            }
                        }
                        EnqueueResponse(std::move(cb), std::move(context), std::move(status),
                                        std::move(address), &response, std::move(metadata));
                    };
                call.Connection->template DoAdvancedRequest<TRequest, TResponse>(
                    request.Get(), std::move(onResponse), rpc, call.Meta, call.Context.get());
            });
    }

    template<typename TService, typename TRequest, typename TResponse>
    void RunDeferred(
        TRequestWrapper<TRequest>&& requestWrapper,
        TDeferredOperationCb&& userResponseCb,
        TSimpleRpc<TService, TRequest, TResponse> rpc,
        TDbDriverStatePtr dbState,
        TDeadline::Duration delay,
        const TRpcRequestSettings& requestSettings,
        bool poll = false,
        std::shared_ptr<IQueueClientContext> context = nullptr)
    {
        if (!TryCreateContext(context)) {
            userResponseCb(nullptr, MakeClientStoppedStatus());
            return;
        }

        auto responseCb = [this, userResponseCb = std::move(userResponseCb), dbState, delay, deadline = requestSettings.Deadline, poll, context]
            (TResponse* response, TPlainStatus status) mutable
        {
            if (response) {
                Ydb::Operations::Operation* operation = response->mutable_operation();
                Y_ABORT_UNLESS(operation);
                if (!operation->ready() && poll) {
                    auto action = MakeIntrusive<TDeferredAction>(
                        operation->id(),
                        std::move(userResponseCb),
                        this,
                        std::move(context),
                        delay,
                        deadline,
                        dbState,
                        status.Endpoint);

                    action->Start();
                } else {
                    NYdb::NIssue::TIssues opIssues;
                    NYdb::NIssue::IssuesFromMessage(operation->issues(), opIssues);
                    context.reset();
                    userResponseCb(operation, TPlainStatus{static_cast<EStatus>(operation->status()), std::move(opIssues),
                        status.Endpoint, std::move(status.Metadata)});
                }
            } else {
                context.reset();
                userResponseCb(nullptr, status);
            }
        };

        Run<TService, TRequest, TResponse>(
            std::move(requestWrapper),
            responseCb,
            rpc,
            dbState,
            requestSettings,
            std::move(context));
    }

    // Run request using discovery endpoint.
    // Mostly usefull to make calls from credential provider
    template<typename TService, typename TRequest, typename TResponse>
    static void RunOnDiscoveryEndpoint(
        std::shared_ptr<ICoreFacility> facility,
        TRequest&& request,
        TResponseCb<TResponse>&& responseCb,
        TSimpleRpc<TService, TRequest, TResponse> rpc,
        TRpcRequestSettings requestSettings)
    {
        requestSettings.EndpointPolicy = TRpcRequestSettings::TEndpointPolicy::UseDiscoveryEndpoint;
        requestSettings.UseAuth = false;
        // TODO: Change implementation of Run, to use ICoreFacility and remove this cast
        auto dbState = std::dynamic_pointer_cast<TDbDriverState>(facility);
        Y_ABORT_UNLESS(dbState);
        auto self = dynamic_cast<TGRpcConnectionsImpl*>(dbState->Client);
        Y_ABORT_UNLESS(self);
        self->Run<TService, TRequest, TResponse>(
            std::move(request),
            std::move(responseCb),
            rpc,
            dbState,
            requestSettings,
            nullptr);
    }

    template<typename TService, typename TRequest, typename TResponse>
    void RunDeferred(
        TRequestWrapper<TRequest>&& requestWrapper,
        TDeferredResultCb&& userResponseCb,
        TSimpleRpc<TService, TRequest, TResponse> rpc,
        TDbDriverStatePtr dbState,
        TDeadline::Duration delay,
        const TRpcRequestSettings& requestSettings,
        std::shared_ptr<IQueueClientContext> context = nullptr)
    {
        auto operationCb = [userResponseCb = std::move(userResponseCb)](Ydb::Operations::Operation* operation, TPlainStatus status) mutable {
            if (operation) {
                status.SetCostInfo(std::move(*operation->mutable_cost_info()));
                userResponseCb(operation->mutable_result(), std::move(status));
            } else {
                userResponseCb(nullptr, std::move(status));
            }
        };

        RunDeferred<TService, TRequest, TResponse>(
            std::move(requestWrapper),
            operationCb,
            rpc,
            dbState,
            delay,
            requestSettings,
            true, // poll
            context);
    }

    template<class TService, class TRequest, class TResponse, template<typename TA, typename TB, typename TC> class TStream>
    using TStreamRpc =
        typename TStream<
            typename TService::Stub,
            TRequest,
            TResponse>::TAsyncRequest;

private:
    template<class TService, class TCallback, class TStart>
    YDB_ASAN_SIZE_ATTRIBUTES
    void StartStream(
        TDbDriverStatePtr dbState,
        const TRpcRequestSettings& settings,
        IQueueClientContextPtr context,
        NThreading::TFuture<std::string> authInfo,
        TCallback callback,
        TStart start)
    {
        PrepareCall<TService, false>(dbState, settings, std::move(context), std::move(authInfo),
            [dbState, scope = DriverScope_, callback = std::move(callback), start = std::move(start)]
            (TPlainStatus status, TPreparedCall<TService> call) mutable {
                if (!status.Ok()) {
                    callback(std::move(status), nullptr);
                    return;
                }
                auto connected = [dbState, scope, address = std::move(call.Address), cb = std::move(callback)]
                    (NYdbGrpc::TGrpcStatus status, auto processor) mutable {
                        dbState->StatCollector.DecGRpcInFlight();
                        dbState->StatCollector.DecGRpcInFlightByHost(address);
                        auto onFailure = [dbState, address](const NYdbGrpc::TGrpcStatus& status) {
                            if (!status.Ok() && status.GRpcStatusCode != grpc::StatusCode::CANCELLED) {
                                dbState->EndpointPool.BanEndpoint(address);
                            }
                        };
                        if (status.Ok()) {
                            Y_ABORT_UNLESS(processor);
                            processor->AddFinishedCallback(std::move(onFailure));
                        } else {
                            dbState->StatCollector.IncReqFailDueTransportError();
                            dbState->StatCollector.IncTransportErrorsByHost(address);
                            onFailure(status);
                            processor.Reset();
                        }
                        scope->RunGuarded(
                            [&] { cb(TPlainStatus(status, address), std::move(processor)); },
                            [&] { cb(MakeClientStoppedStatus(), nullptr); });
                    };
                start(call, std::move(connected));
            });
    }

public:
    template<class TService, class TRequest, class TResponse, class TCallback>
    void StartReadStream(
        TRequest request,
        TCallback callback,
        TStreamRpc<TService, TRequest, TResponse, NYdbGrpc::TStreamRequestReadProcessor> rpc,
        TDbDriverStatePtr dbState,
        const TRpcRequestSettings& settings,
        IQueueClientContextPtr context = nullptr,
        NThreading::TFuture<std::string> authInfo = {})
    {
        StartStream<TService>(std::move(dbState), settings, std::move(context), std::move(authInfo), std::move(callback),
            [request = std::move(request), rpc](auto& call, auto connected) {
                call.Connection->template DoStreamRequest<TRequest, TResponse>(
                    request, std::move(connected), rpc, call.Meta, call.Context.get());
            });
    }

    template<class TService, class TRequest, class TResponse, class TCallback>
    void StartBidirectionalStream(
        TCallback callback,
        TStreamRpc<TService, TRequest, TResponse, NYdbGrpc::TStreamRequestReadWriteProcessor> rpc,
        TDbDriverStatePtr dbState,
        const TRpcRequestSettings& settings,
        IQueueClientContextPtr context = nullptr,
        NThreading::TFuture<std::string> authInfo = {})
    {
        StartStream<TService>(std::move(dbState), settings, std::move(context), std::move(authInfo), std::move(callback),
            [rpc](auto& call, auto connected) {
                call.Connection->template DoStreamRequest<TRequest, TResponse>(
                    std::move(connected), rpc, call.Meta, call.Context.get());
            });
    }

    TAsyncListEndpointsResult GetEndpoints(TDbDriverStatePtr dbState) override;
    TListEndpointsResult MutateDiscovery(TListEndpointsResult result, const TDbDriverState* dbDriverState);

#ifndef YDB_GRPC_BYPASS_CHANNEL_POOL
    void DeleteChannels(const std::vector<std::string>& endpoints) override {
        for (const auto& endpoint : endpoints) {
            ChannelPool_.DeleteChannel(endpoint);
        }
    }
#endif

    bool GetDrainOnDtors() const;
    TBalancingPolicy::TImpl GetBalancingSettings() const override;
    bool StartStatCollecting(::NMonitoring::IMetricRegistry* sensorsRegistry) override;
    ::NMonitoring::TMetricRegistry* GetMetricRegistry() override;
    void RegisterExtension(IExtension* extension);
    void RegisterExtensionApi(IExtensionApi* api);
    std::shared_ptr<NMetrics::IMetricRegistry> GetExternalMetricRegistry() const override;
    std::shared_ptr<NTrace::ITraceProvider> GetTraceProvider() const;

    void SetDiscoveryMutator(IDiscoveryMutatorApi::TMutatorCb&& cb);
    const TLog& GetLog() const override;

private:
    static std::optional<TPlainStatus> ValidateClientTlsCredentials(const TDbDriverStatePtr& dbState) {
        Y_ABORT_UNLESS(dbState);
        if (dbState->AreClientTlsCredentialsValid()) {
            return std::nullopt;
        }
        std::string msg = "Client TLS credentials validation failed";
        const auto& detail = dbState->GetClientTlsValidationDetail();
        if (!detail.empty()) {
            msg += ": ";
            msg += detail;
        }
        return TPlainStatus(EStatus::TRANSPORT_UNAVAILABLE, msg);
    }

    template <typename TService, typename TCallback>
    YDB_ASAN_SIZE_ATTRIBUTES
    void WithServiceConnection(TCallback callback, const TDbDriverStatePtr& dbState,
        const TRpcRequestSettings& settings, NThreading::TFuture<std::string> authInfo)
    {
        auto selection = GetServiceConnection<TService>(dbState, settings);
        if (!selection.first) {
            if (const char* error = settings.GetSessionError()) {
                FailServiceConnection(callback,
                    TPlainStatus(EStatus::BAD_SESSION, error), DriverScope_);
                return;
            }
            if (dbState->DiscoveryMode == EDiscoveryMode::Off) {
                TStringStream errString;
                errString << "No endpoint for database " << dbState->Database;
                errString << ", cluster endpoint " << dbState->DiscoveryEndpoint;
                dbState->StatCollector.IncReqFailNoEndpoint();
                FailServiceConnection(
                    callback,
                    TPlainStatus(EStatus::UNAVAILABLE, errString.Str()),
                    DriverScope_);
            } else if (dbState->DiscoveryMode == EDiscoveryMode::Sync) {
                TStringStream errString;
                errString << "Endpoint list is empty for database " << dbState->Database;
                errString << ", cluster endpoint " << dbState->DiscoveryEndpoint;
                TPlainStatus discoveryStatus;
                {
                    std::shared_lock guard(dbState->LastDiscoveryStatusRWLock);
                    discoveryStatus = dbState->LastDiscoveryStatus;
                }

                // Discovery returns success but no serviceConnection - in this case we unable to continue processing
                if (discoveryStatus.Ok()) {
                    errString << " while last discovery returned success status. Unable to continue processing.";
                    discoveryStatus = TPlainStatus(EStatus::UNAVAILABLE, errString.Str());
                } else {
                    errString << ".";
                    discoveryStatus.Issues.AddIssues({NYdb::NIssue::TIssue(errString.Str())});
                }
                dbState->StatCollector.IncReqFailNoEndpoint();
                FailServiceConnection(
                    callback,
                    std::move(discoveryStatus),
                    DriverScope_);
            } else {
                int64_t newVal;
                int64_t val;
                do {
                    val = QueuedRequests_.load();
                    if (val >= MaxQueuedRequests_) {
                        dbState->StatCollector.IncReqFailQueueOverflow();
                        FailServiceConnection(
                            callback,
                            TPlainStatus(EStatus::CLIENT_LIMITS_REACHED, "Requests queue limit reached"),
                            DriverScope_);
                        return;
                    }
                    newVal = val + 1;
                } while (!QueuedRequests_.compare_exchange_weak(val, newVal));

                // UpdateAsync guarantees one update in progress for state.
                auto asyncResult = dbState->EndpointPool.UpdateAsync(TEndpointPool::EUpdate::UserRequest);
                if (!asyncResult.first.Initialized()) {
                    --QueuedRequests_;
                    dbState->StatCollector.IncReqFailNoEndpoint();
                    ResponseQueue_->Post([callback = std::move(callback), scope = DriverScope_]() mutable {
                        FailServiceConnection(callback, TPlainStatus(EStatus::UNAVAILABLE, "Endpoint list is empty"), scope);
                    });
                    return;
                }
                const bool needUpdateChannels = asyncResult.second;
                auto driverScope = DriverScope_;
                asyncResult.first.Subscribe([this, callback = std::move(callback), needUpdateChannels, dbState, settings, authInfo = std::move(authInfo), driverScope = std::move(driverScope)]
                    (const NThreading::TFuture<TEndpointUpdateResult>& future) mutable {
                    driverScope->RunGuarded(
                        [&] {
                            --QueuedRequests_;
                            const auto& updateResult = future.GetValue();
                            if (needUpdateChannels) {
#ifndef YDB_GRPC_BYPASS_CHANNEL_POOL
                                DeleteChannels(updateResult.Removed);
#endif
                            }
                            auto discoveryStatus = updateResult.DiscoveryStatus;
                            if (discoveryStatus.Status == EStatus::SUCCESS) {
                                WithServiceConnection<TService>(std::move(callback), dbState, settings, std::move(authInfo));
                            } else {
                                callback(TPlainStatus(discoveryStatus.Status, std::move(discoveryStatus.Issues)));
                            }
                        },
                        [&] { callback(MakeClientStoppedStatus()); });
                });
            }
            return;
        }

        DriverScope_->RunGuarded([&] {
            TPreparedCall<TService> call;
            try {
                call.Meta = MakeCallMeta(settings, dbState, std::move(authInfo));
            } catch (const TYdbException& e) {
                callback(TPlainStatus(dynamic_cast<const TAuthenticationError*>(&e)
                    ? EStatus::CLIENT_UNAUTHENTICATED : EStatus::UNAVAILABLE, e.what()));
                return;
            }
            auto& [serviceConnection, endpoint] = selection;
            call.Connection = std::move(serviceConnection);
            call.Address = std::move(endpoint.Endpoint);
            call.Meta.EndpointStop = std::move(endpoint.EndpointStop);
            dbState->StatCollector.IncGRpcInFlight();
            dbState->StatCollector.IncGRpcInFlightByHost(call.Address);
            callback(TPlainStatus{}, std::move(call));
        }, [&] { callback(MakeClientStoppedStatus()); });
    }

    void StopResponseQueue();

private:
    TCallMeta MakeCallMeta(const TRpcRequestSettings& requestSettings, const TDbDriverStatePtr& dbState,
        NThreading::TFuture<std::string> authInfo) const;

    std::mutex ExtensionsLock_;
    ::NMonitoring::TMetricRegistry* MetricRegistryPtr_ = nullptr;

    const std::size_t ClientThreadsNum_;
    std::shared_ptr<IExecutor> ResponseQueue_;
    std::once_flag ResponseQueueStopOnce_;

    const std::string DefaultDiscoveryEndpoint_;
    const TSslCredentials SslCredentials_;
    const std::string DefaultDatabase_;
    std::shared_ptr<ICredentialsProviderFactory> DefaultCredentialsProviderFactory_;
    const TDuration DiscoveryLongPollTimeout_;
    const TDuration EndpointRemovalGracePeriod_;
    TDbDriverStateTracker StateTracker_;
    const EDiscoveryMode DefaultDiscoveryMode_;
    const std::int64_t MaxQueuedRequests_;
    const std::int64_t MaxQueuedResponses_;
    const bool DrainOnDtors_;
    const TBalancingPolicy::TImpl BalancingSettings_;
    const TDeadline::Duration GRpcKeepAliveTimeout_;
    const bool GRpcKeepAlivePermitWithoutCalls_;
    const std::string GRpcLoadBalancingPolicy_;
    const EGrpcCompressionAlgorithm GRpcCompressionAlgorithm_;
    const std::uint64_t MemoryQuota_;
    const std::uint64_t MaxInboundMessageSize_;
    const std::uint64_t MaxOutboundMessageSize_;
    const std::uint64_t MaxMessageSize_;

    std::atomic_int64_t QueuedRequests_;
    const NYdbGrpc::TTcpKeepAliveSettings TcpKeepAliveSettings_;
    const bool TcpNoDelay_;
    const TDeadline::Duration SocketIdleTimeout_;
#ifndef YDB_GRPC_BYPASS_CHANNEL_POOL
    NYdbGrpc::TChannelPool ChannelPool_;
#endif
    // State for default database, token pair
    TDbDriverStatePtr DefaultState_;

    std::vector<std::unique_ptr<IExtension>> Extensions_;
    std::vector<std::unique_ptr<IExtensionApi>> ExtensionApis_;
    std::shared_ptr<NMetrics::IMetricRegistry> MetricRegistry_;
    std::shared_ptr<NTrace::ITraceProvider> TraceProvider_;

    IDiscoveryMutatorApi::TMutatorCb DiscoveryMutatorCb;

    const std::string BuildInfoWithoutObservability_;
    const std::string BuildInfo_;

    const std::size_t NetworkThreadsNum_;
    bool UsePerChannelTcpConnection_;
    NYdbGrpc::TGRpcClientLow GRpcClientLow_;
    TLog Log;
    // Must be the last member: release the driver root before GRpcClientLow_.
    TDriverScope::TPtr DriverScope_;
};

struct TGRpcConnectionsDeleter {
    void operator()(TGRpcConnectionsImpl* connections) const noexcept;
};

} // namespace NYdb

#undef YDB_ASAN_SIZE_ATTRIBUTES
