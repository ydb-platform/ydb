#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/driver/driver.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/exceptions/exceptions.h>

#define INCLUDE_YDB_INTERNAL_H
#include <ydb/public/sdk/cpp/src/client/impl/internal/driver/constants.h>
#include <ydb/public/sdk/cpp/src/client/impl/internal/grpc_connections/grpc_connections.h>
#include <ydb/public/sdk/cpp/src/client/impl/internal/logger/log.h>
#undef INCLUDE_YDB_INTERNAL_H

#include <library/cpp/logger/log.h>
#include <ydb/public/sdk/cpp/src/client/impl/internal/common/parser.h>
#include <ydb/public/sdk/cpp/src/client/impl/internal/common/getenv.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/common_client/ssl_credentials.h>
#include <util/stream/file.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/resources/ydb_ca.h>
#include <thread>
namespace NYdb::inline Dev {

using NYdbGrpc::TGRpcClientLow;
using NYdbGrpc::TServiceConnection;
using NYdbGrpc::TSimpleRequestProcessor;
using NYdbGrpc::TGRpcClientConfig;
using NYdbGrpc::TResponseCallback;
using NYdbGrpc::TGrpcStatus;
using NYdbGrpc::TTcpKeepAliveSettings;
using NYdbGrpc::IsGRpcCompletionThread;

using Ydb::StatusIds;

using namespace NThreading;

class TDriverConfig::TImpl : public IConnectionsParams {
public:
    std::string GetEndpoint() const override { return Endpoint; }
    size_t GetNetworkThreadsNum() const override { return NetworkThreadsNum; }
    size_t GetClientThreadsNum() const override { return ClientThreadsNum; }
    size_t GetMaxQueuedResponses() const override { return MaxQueuedResponses; }
    TSslCredentials GetSslCredentials() const override { return SslCredentials; }
    bool GetUsePerChannelTcpConnection() const override { return UsePerChannelTcpConnection; }
    std::string GetDatabase() const override { return Database; }
    std::shared_ptr<ICredentialsProviderFactory> GetCredentialsProviderFactory() const override { return CredentialsProviderFactory; }
    EDiscoveryMode GetDiscoveryMode() const override { return DiscoveryMode; }
    TDuration GetDiscoveryLongPollTimeout() const override { return DiscoveryLongPollTimeout; }
    TDuration GetGrpcChannelCloseTimeout() const override { return GrpcChannelCloseTimeout; }
    size_t GetMaxQueuedRequests() const override { return MaxQueuedRequests; }
    TTcpKeepAliveSettings GetTcpKeepAliveSettings() const override { return TcpKeepAliveSettings; }
    bool GetTcpNoDelay() const override { return TcpNoDelay; }
    bool GetDrinOnDtors() const override { return DrainOnDtors; }
    TBalancingPolicy::TImpl GetBalancingSettings() const override { return BalancingSettings; }
    TDuration GetGRpcKeepAliveTimeout() const override { return GRpcKeepAliveTimeout; }
    bool GetGRpcKeepAlivePermitWithoutCalls() const override { return GRpcKeepAlivePermitWithoutCalls; }
    std::string GetGRpcLoadBalancingPolicy() const override { return GRpcLoadBalancingPolicy; }
    EGrpcCompressionAlgorithm GetGRpcCompressionAlgorithm() const override { return GRpcCompressionAlgorithm; }
    TDuration GetSocketIdleTimeout() const override { return SocketIdleTimeout; }
    uint64_t GetMemoryQuota() const override { return MemoryQuota; }
    uint64_t GetMaxInboundMessageSize() const override { return MaxInboundMessageSize; }
    uint64_t GetMaxOutboundMessageSize() const override { return MaxOutboundMessageSize; }
    uint64_t GetMaxMessageSize() const override { return MaxMessageSize; }
    const TLog& GetLog() const override { return Log; }
    std::shared_ptr<IExecutor> GetExecutor() const override { return Executor; }
    std::string GetBuildInfoExtra() const override { return BuildInfoExtra; }
    std::shared_ptr<NMetrics::IMetricRegistry> GetExternalMetricRegistry() const override { return MetricRegistry; }
    std::shared_ptr<NTrace::ITraceProvider> GetTraceProvider() const override { return TraceProvider; }

    std::string Endpoint;
    size_t NetworkThreadsNum = 2;
    size_t ClientThreadsNum = 0;
    size_t MaxQueuedResponses = 0;
    TSslCredentials SslCredentials;
    bool UsePerChannelTcpConnection = false;
    std::string Database;
    std::shared_ptr<ICredentialsProviderFactory> CredentialsProviderFactory = CreateInsecureCredentialsProviderFactory();
    EDiscoveryMode DiscoveryMode = EDiscoveryMode::Sync;
    TDuration DiscoveryLongPollTimeout = ENDPOINT_UPDATE_PERIOD;
    TGrpcChannelCloseTimeout GrpcChannelCloseTimeout = TDuration::Max();
    size_t MaxQueuedRequests = 100;
    NYdbGrpc::TTcpKeepAliveSettings TcpKeepAliveSettings =
        {
            true,
            TCP_KEEPALIVE_IDLE,
            TCP_KEEPALIVE_COUNT,
            TCP_KEEPALIVE_INTERVAL
        };
    bool TcpNoDelay = true;
    bool DrainOnDtors = true;
    TBalancingPolicy::TImpl BalancingSettings = TBalancingPolicy::TImpl::UsePreferableLocation(std::nullopt);
    TDuration GRpcKeepAliveTimeout = TDuration::Seconds(10);
    bool GRpcKeepAlivePermitWithoutCalls = true;
    std::string GRpcLoadBalancingPolicy = "round_robin";
    EGrpcCompressionAlgorithm GRpcCompressionAlgorithm = EGrpcCompressionAlgorithm::None;
    TDuration SocketIdleTimeout = TDuration::Minutes(6);
    uint64_t MemoryQuota = 0;
    uint64_t MaxInboundMessageSize = 0;
    uint64_t MaxOutboundMessageSize = 0;
    uint64_t MaxMessageSize = 0;
    TLog Log; // Null by default.
    std::shared_ptr<IExecutor> Executor;
    std::string BuildInfoExtra;
    std::shared_ptr<NMetrics::IMetricRegistry> MetricRegistry;
    std::shared_ptr<NTrace::ITraceProvider> TraceProvider;
};

TDriverConfig::TDriverConfig(const std::string& connectionString)
    : Impl_(new TImpl) {
        if (connectionString != ""){
            auto connectionInfo = ParseConnectionString(connectionString);
            SetEndpoint(connectionInfo.Endpoint);
            SetDatabase(connectionInfo.Database);
            Impl_->SslCredentials.IsEnabled = connectionInfo.EnableSsl;
        }
}

TDriverConfig& TDriverConfig::SetEndpoint(const std::string& endpoint) {
    Impl_->Endpoint = endpoint;
    return *this;
}

const std::string& TDriverConfig::GetEndpoint() const {
    return Impl_->Endpoint;
}

TDriverConfig& TDriverConfig::SetNetworkThreadsNum(size_t sz) {
    Impl_->NetworkThreadsNum = sz;
    return *this;
}

TDriverConfig& TDriverConfig::SetClientThreadsNum(size_t sz) {
    Impl_->ClientThreadsNum = sz;
    return *this;
}

TDriverConfig& TDriverConfig::SetMaxClientQueueSize(size_t sz) {
    Impl_->MaxQueuedResponses = sz;
    return *this;
}

TDriverConfig& TDriverConfig::UseSecureConnection(const std::string& cert) {
    Impl_->SslCredentials.IsEnabled = true;
    Impl_->SslCredentials.CaCert = cert;
    return *this;
}

TDriverConfig& TDriverConfig::SetUsePerChannelTcpConnection(bool usePerChannel) {
    Impl_->UsePerChannelTcpConnection = usePerChannel;
    return *this;
}

TDriverConfig& TDriverConfig::UseClientCertificate(const std::string& clientCert, const std::string& clientPrivateKey) {
    Impl_->SslCredentials.Cert = clientCert;
    Impl_->SslCredentials.PrivateKey = clientPrivateKey;
    return *this;
}

TDriverConfig& TDriverConfig::SetAuthToken(const std::string& token) {
    return SetCredentialsProviderFactory(CreateOAuthCredentialsProviderFactory(token));
}

TDriverConfig& TDriverConfig::SetDatabase(const std::string& database) {
    Impl_->Database = database;
    Impl_->Log.SetFormatter(GetPrefixLogFormatter(GetDatabaseLogPrefix(Impl_->Database)));
    return *this;
}

const std::string& TDriverConfig::GetDatabase() const {
    return Impl_->Database;
}

TDriverConfig& TDriverConfig::SetCredentialsProviderFactory(std::shared_ptr<ICredentialsProviderFactory> credentialsProviderFactory) {
    Impl_->CredentialsProviderFactory = credentialsProviderFactory;
    return *this;
}

TDriverConfig& TDriverConfig::SetDiscoveryMode(EDiscoveryMode discoveryMode) {
    Impl_->DiscoveryMode = discoveryMode;
    return *this;
}

TDriverConfig& TDriverConfig::SetDiscoveryLongPolling(bool enabled, TDuration timeout) {
    Impl_->DiscoveryLongPollTimeout = enabled ? timeout : TDuration::Zero();
    return *this;
}

TDriverConfig& TDriverConfig::SetGrpcChannelCloseTimeout(TGrpcChannelCloseTimeout timeout) {
    Impl_->GrpcChannelCloseTimeout = timeout;
    return *this;
}

TDriverConfig& TDriverConfig::SetMaxQueuedRequests(size_t sz) {
    Impl_->MaxQueuedRequests = sz;
    return *this;
}

TDriverConfig& TDriverConfig::SetTcpKeepAliveSettings(bool enable, size_t idle, size_t count, size_t interval) {
    Impl_->TcpKeepAliveSettings.Enabled = enable;
    Impl_->TcpKeepAliveSettings.Idle = idle;
    Impl_->TcpKeepAliveSettings.Count = count;
    Impl_->TcpKeepAliveSettings.Interval = interval;
    return *this;
}

TDriverConfig& TDriverConfig::SetTcpNoDelay(bool enable) {
    Impl_->TcpNoDelay = enable;
    return *this;
}

TDriverConfig& TDriverConfig::SetGrpcMemoryQuota(uint64_t bytes) {
    Impl_->MemoryQuota = bytes;
    return *this;
}

TDriverConfig& TDriverConfig::SetDrainOnDtors(bool allowed) {
    Impl_->DrainOnDtors = allowed;
    return *this;
}

TDriverConfig& TDriverConfig::SetBalancingPolicy(TBalancingPolicy&& policy) {
    Impl_->BalancingSettings = std::move(*policy.Impl_);
    return *this;
}

TDriverConfig& TDriverConfig::SetBalancingPolicy(EBalancingPolicy policy, const std::string& params) {
    return SetBalancingPolicy(TBalancingPolicy(policy, params));
}

TDriverConfig& TDriverConfig::SetGRpcKeepAliveTimeout(TDuration timeout) {
    Impl_->GRpcKeepAliveTimeout = timeout;
    return *this;
}

TDriverConfig& TDriverConfig::SetGRpcKeepAlivePermitWithoutCalls(bool permitWithoutCalls) {
    Impl_->GRpcKeepAlivePermitWithoutCalls = permitWithoutCalls;
    return *this;
}

TDriverConfig& TDriverConfig::SetGRpcLoadBalancingPolicy(const std::string& policy) {
    Impl_->GRpcLoadBalancingPolicy = policy;
    return *this;
}

TDriverConfig& TDriverConfig::SetGRpcCompressionAlgorithm(EGrpcCompressionAlgorithm algorithm) {
    Impl_->GRpcCompressionAlgorithm = algorithm;
    return *this;
}

TDriverConfig& TDriverConfig::SetSocketIdleTimeout(TDuration timeout) {
    Impl_->SocketIdleTimeout = timeout;
    return *this;
}

TDriverConfig& TDriverConfig::SetMaxInboundMessageSize(uint64_t maxInboundMessageSize) {
    Impl_->MaxInboundMessageSize = maxInboundMessageSize;
    return *this;
}

TDriverConfig& TDriverConfig::SetMaxOutboundMessageSize(uint64_t maxOutboundMessageSize) {
    Impl_->MaxOutboundMessageSize = maxOutboundMessageSize;
    return *this;
}

TDriverConfig& TDriverConfig::SetMaxMessageSize(uint64_t maxMessageSize) {
    Impl_->MaxMessageSize = maxMessageSize;
    return *this;
}

TDriverConfig& TDriverConfig::SetLog(std::unique_ptr<TLogBackend>&& log) {
    Impl_->Log.ResetBackend(THolder(log.release()));
    return *this;
}

TDriverConfig& TDriverConfig::SetExecutor(std::shared_ptr<IExecutor> executor) {
    Impl_->Executor = executor;
    return *this;
}

namespace {

constexpr size_t MaxBuildInfoExtraLength = 512;

bool IsNameChar(char c) {
    return (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-';
}

bool IsVersionPartChar(char c) {
    return (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9');
}

bool IsNonEmptyAlnum(std::string_view s) {
    if (s.empty()) {
        return false;
    }
    for (char c : s) {
        if (!IsVersionPartChar(c)) {
            return false;
        }
    }
    return true;
}

// Expected format: <name>/<X>.<Y>.<Z>
// name: [a-z0-9-]+, X/Y/Z: [a-z0-9]+
bool IsValidBuildInfoSegment(std::string_view segment) {
    auto slash = segment.find('/');
    if (slash == std::string_view::npos || slash == 0) {
        return false;
    }

    auto name = segment.substr(0, slash);
    for (char c : name) {
        if (!IsNameChar(c)) {
            return false;
        }
    }

    auto version = segment.substr(slash + 1);
    auto dot1 = version.find('.');
    if (dot1 == std::string_view::npos) {
        return false;
    }
    auto dot2 = version.find('.', dot1 + 1);
    if (dot2 == std::string_view::npos) {
        return false;
    }
    if (version.find('.', dot2 + 1) != std::string_view::npos) {
        return false;
    }

    return IsNonEmptyAlnum(version.substr(0, dot1))
        && IsNonEmptyAlnum(version.substr(dot1 + 1, dot2 - dot1 - 1))
        && IsNonEmptyAlnum(version.substr(dot2 + 1));
}

} // anonymous namespace

TDriverConfig& TDriverConfig::AppendBuildInfo(std::string_view segment) {
    if (segment.empty()) {
        return *this;
    }
    if (!IsValidBuildInfoSegment(segment)) {
        throw TContractViolation(TStringBuilder() << "Invalid build info segment '" << segment
            << "'. Expected format: <name>/<X>.<Y>.<Z>"
               " (name: [a-z0-9-]+, X/Y/Z: [a-z0-9]+)");
    }
    auto& extra = Impl_->BuildInfoExtra;
    size_t newLength = extra.size() + (extra.empty() ? 0 : 1) + segment.size();
    if (newLength > MaxBuildInfoExtraLength) {
        throw TContractViolation(TStringBuilder() << "Build info extra exceeds maximum length of "
            << MaxBuildInfoExtraLength << " bytes");
    }
    if (!extra.empty()) {
        extra += ';';
    }
    extra += segment;
    return *this;
}

TDriverConfig& TDriverConfig::SetMetricRegistry(std::shared_ptr<NMetrics::IMetricRegistry> registry) {
    Impl_->MetricRegistry = std::move(registry);
    return *this;
}

TDriverConfig& TDriverConfig::SetTraceProvider(std::shared_ptr<NTrace::ITraceProvider> provider) {
    Impl_->TraceProvider = std::move(provider);
    return *this;
}

////////////////////////////////////////////////////////////////////////////////

std::shared_ptr<TGRpcConnectionsImpl> CreateInternalInterface(const TDriver connection) {
    return connection.Impl_;
}

////////////////////////////////////////////////////////////////////////////////

TDriver::TDriver(const TDriverConfig& config) {
    if (!config.Impl_) {
        ythrow yexception() << "Invalid config object";
    }

    Impl_.reset(new TGRpcConnectionsImpl(config.Impl_), TGRpcConnectionsDeleter());
}

void TDriver::Stop(bool wait) {
    auto impl = Impl_;
    impl->DriverScope_->DeferOrRun([impl, wait]() mutable {
        impl->Stop(wait);
    });
}

TDriverConfig TDriver::GetConfig() const {
    TDriverConfig config;

    config.SetEndpoint(Impl_->DefaultDiscoveryEndpoint_);
    config.SetNetworkThreadsNum(Impl_->NetworkThreadsNum_);
    config.SetClientThreadsNum(Impl_->ClientThreadsNum_);
    config.SetMaxClientQueueSize(Impl_->MaxQueuedResponses_);
    if (Impl_->SslCredentials_.IsEnabled) {
        config.UseSecureConnection(Impl_->SslCredentials_.CaCert);
    }
    config.UseClientCertificate(Impl_->SslCredentials_.Cert, Impl_->SslCredentials_.PrivateKey);
    config.SetCredentialsProviderFactory(Impl_->DefaultCredentialsProviderFactory_);
    config.SetDatabase(Impl_->DefaultDatabase_);
    config.SetDiscoveryMode(Impl_->DefaultDiscoveryMode_);
    config.SetDiscoveryLongPolling(Impl_->DiscoveryLongPollTimeout_ != TDuration::Zero(), Impl_->DiscoveryLongPollTimeout_);
    config.SetGrpcChannelCloseTimeout(Impl_->GrpcChannelCloseTimeout_);
    config.SetMaxQueuedRequests(Impl_->MaxQueuedRequests_);
    config.SetGrpcMemoryQuota(Impl_->MemoryQuota_);
    config.SetTcpKeepAliveSettings(
        Impl_->TcpKeepAliveSettings_.Enabled,
        Impl_->TcpKeepAliveSettings_.Idle,
        Impl_->TcpKeepAliveSettings_.Count,
        Impl_->TcpKeepAliveSettings_.Interval
    );
    config.SetTcpNoDelay(Impl_->TcpNoDelay_);
    config.SetDrainOnDtors(Impl_->DrainOnDtors_);
    config.SetBalancingPolicy(std::make_unique<TBalancingPolicy::TImpl>(Impl_->BalancingSettings_));
    config.SetGRpcKeepAliveTimeout(std::chrono::duration_cast<std::chrono::microseconds>(Impl_->GRpcKeepAliveTimeout_));
    config.SetGRpcKeepAlivePermitWithoutCalls(Impl_->GRpcKeepAlivePermitWithoutCalls_);
    config.SetGRpcLoadBalancingPolicy(Impl_->GRpcLoadBalancingPolicy_);
    config.SetGRpcCompressionAlgorithm(Impl_->GRpcCompressionAlgorithm_);
    config.SetSocketIdleTimeout(std::chrono::duration_cast<std::chrono::microseconds>(Impl_->SocketIdleTimeout_));
    config.SetMaxInboundMessageSize(Impl_->MaxInboundMessageSize_);
    config.SetMaxOutboundMessageSize(Impl_->MaxOutboundMessageSize_);
    config.SetMaxMessageSize(Impl_->MaxMessageSize_);
    config.Impl_->Log = Impl_->Log;
    config.SetMetricRegistry(Impl_->GetExternalMetricRegistry());
    config.SetTraceProvider(Impl_->GetTraceProvider());

    return config;
}

} // namespace NYdb
