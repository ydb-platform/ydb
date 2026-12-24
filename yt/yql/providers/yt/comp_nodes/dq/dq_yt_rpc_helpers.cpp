#include "dq_yt_rpc_helpers.h"

#include <yt/yql/providers/yt/common/yql_configuration.h>

#include <yt/yql/providers/yt/lib/yt_rpc_helpers/yt_convert_helpers.h>

#include <util/string/cast.h>
#include <util/system/env.h>

namespace NYql::NDqs {

namespace {
using NKikimr::NMiniKQL::TStatKey;

TStatKey LocalJobProxyPayloadBytes("Job_RPCReaderLocalJobProxyPayloadBytes", true);
TStatKey LocalJobProxyPayloadBlocks("Job_RPCReaderLocalJobProxyPayloadBlocks", true);
TStatKey ClusterProxyPayloadBytes("Job_RPCReaderClusterProxyPayloadBytes", true);
TStatKey ClusterProxyPayloadBlocks("Job_RPCReaderClusterProxyPayloadBlocks", true);

struct TLocalJobProxySettings {
    TString ProxyAddress;
    TString SocketPath;
};

TMaybe<TLocalJobProxySettings> ReadLocalJobProxySettingsFromEnv() {
    // A socket can also be provided for the writer. With no explicit read flag,
    // retain the legacy socket/address-based selection for existing callers.
    const auto useLocalReads = GetEnv("YQL_YT_USE_LOCAL_JOB_PROXY_FOR_TABLE_READS");
    if (!useLocalReads.empty() && !FromString<bool>(useLocalReads)) {
        return Nothing();
    }
    auto proxyAddress = GetEnv("YQL_YT_JOB_PROXY_ADDRESS");
    auto socketPath = GetEnv("YT_JOB_PROXY_SOCKET_PATH");
    if (proxyAddress.empty() || socketPath.empty()) {
        return Nothing();
    }
    return TLocalJobProxySettings{std::move(proxyAddress), std::move(socketPath)};
}
} // namespace

void TSettingsHolder::RecordReadPayload(size_t bytes) {
    if (bytes) {
        PayloadBytes_.fetch_add(bytes, std::memory_order::relaxed);
        PayloadBlocks_.fetch_add(1, std::memory_order::relaxed);
    }
}

void TSettingsHolder::ReportReadStats(NKikimr::NMiniKQL::IStatsRegistry* stats) {
    const auto bytes = PayloadBytes_.exchange(0, std::memory_order::relaxed);
    const auto blocks = PayloadBlocks_.exchange(0, std::memory_order::relaxed);
    MKQL_ADD_STAT(stats, UseLocalJobProxy_ ? LocalJobProxyPayloadBytes : ClusterProxyPayloadBytes, bytes);
    MKQL_ADD_STAT(stats, UseLocalJobProxy_ ? LocalJobProxyPayloadBlocks : ClusterProxyPayloadBlocks, blocks);
}

std::unique_ptr<TSettingsHolder> CreateInputStreams(bool isArrow, const TString& token, const TString& clusterUrl, const ui64 timeout, bool unordered, const TVector<std::pair<NYT::TRichYPath, NYT::TFormat>>& tables, NYT::TNode samplingSpec) {
    auto connectionConfig = NYT::New<NYT::NApi::NRpcProxy::TConnectionConfig>();
    connectionConfig->ClusterUrl = clusterUrl;
    connectionConfig->EnableRetries = true;
    connectionConfig->DefaultPingPeriod = TDuration::MilliSeconds(5000);
    const auto localJobProxySettings = ReadLocalJobProxySettingsFromEnv();
    if (localJobProxySettings && clusterUrl == localJobProxySettings->ProxyAddress) {
        connectionConfig->ProxyUnixDomainSocket = localJobProxySettings->SocketPath;
        connectionConfig->EnableProxyDiscovery = false;
    }

    auto connection = CreateConnection(connectionConfig);
    auto clientOptions = NYT::NApi::TClientOptions();

    if (token) {
        clientOptions.Token = token;
    }

    auto client = DynamicPointerCast<NYT::NApi::NRpcProxy::TClient>(connection->CreateClient(clientOptions));
    Y_ABORT_UNLESS(client);
    auto apiServiceProxy = client->CreateApiServiceProxy();
    const auto readerTimeout = TDuration::MilliSeconds(timeout);

    TVector<NYT::NApi::NRpcProxy::TApiServiceProxy::TReqReadTablePtr> requests;

    size_t inputIdx = 0;
    TVector<size_t> originalIndexes;

    for (auto [richYPath, format]: tables) {
        if (richYPath.GetRanges() && richYPath.GetRanges()->empty()) {
            ++inputIdx;
            continue;
        }
        originalIndexes.emplace_back(inputIdx++);

        auto request = apiServiceProxy.ReadTable();
        request->SetTimeout(DQ_RPC_TOTAL_TIMEOUT);
        request->ClientAttachmentsStreamingParameters().ReadTimeout = readerTimeout;
        request->ClientAttachmentsStreamingParameters().WriteTimeout = readerTimeout;
        request->ServerAttachmentsStreamingParameters().ReadTimeout = DQ_RPC_SERVER_STALL_TIMEOUT;
        request->ServerAttachmentsStreamingParameters().WriteTimeout = readerTimeout;

        TString ppath;
        auto tableYPath = ConvertYPathFromOld(richYPath);

        NYT::NYPath::ToProto(&ppath, tableYPath);
        request->set_path(ppath);
        request->set_desired_rowset_format(isArrow ? NYT::NApi::NRpcProxy::NProto::ERowsetFormat::RF_ARROW : NYT::NApi::NRpcProxy::NProto::ERowsetFormat::RF_FORMAT);
        if (isArrow) {
            request->set_arrow_fallback_rowset_format(NYT::NApi::NRpcProxy::NProto::ERowsetFormat::RF_FORMAT);
        }

        // TODO() Enable row indexes
        request->set_enable_row_index(!isArrow);
        request->set_enable_table_index(true);
        // TODO() Enable range indexes
        request->set_enable_range_index(!isArrow);

        request->set_unordered(unordered);

        // https://a.yandex-team.ru/arcadia/yt/yt_proto/yt/client/api/rpc_proxy/proto/api_service.proto?rev=r11519304#L2338
        if (!samplingSpec.IsUndefined()) {
            TStringStream ss;
            samplingSpec.Save(&ss);
            request->set_config(ss.Str());
        }

        ConfigureTransaction(request, richYPath);
        // Get skiff format yson string
        TStringStream fmt;
        format.Config.Save(&fmt);
        request->set_format(fmt.Str());

        requests.emplace_back(std::move(request));
    }
    return std::make_unique<TSettingsHolder>(std::move(connection), std::move(client), std::move(requests), std::move(originalIndexes), connectionConfig->ProxyUnixDomainSocket.has_value());
}

NYT::TFuture<NYT::NConcurrency::IAsyncZeroCopyInputStreamPtr> CreateInputStream(NYT::NApi::NRpcProxy::TApiServiceProxy::TReqReadTablePtr request) {
    return CreateRpcClientInputStream(std::move(request)).AsUnique().Apply(BIND([](NYT::NConcurrency::IAsyncZeroCopyInputStreamPtr&& stream) {
            // first packet contains meta, skip it
            return stream->Read().AsUnique().Apply(BIND([stream = std::move(stream)](NYT::TSharedRef&&) {
                return std::move(stream);
            }));
        }));
}


}
