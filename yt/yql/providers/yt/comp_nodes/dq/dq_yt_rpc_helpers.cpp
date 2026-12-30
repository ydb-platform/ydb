#include "dq_yt_rpc_helpers.h"

#include <yt/yql/providers/yt/common/yql_configuration.h>

#include <yt/yql/providers/yt/lib/yt_rpc_helpers/yt_convert_helpers.h>

#include <yql/essentials/utils/failure_injector/failure_injector.h>

#include <yt/yt/client/api/rpc_proxy/helpers.h>

#include <yt/yt/client/security_client/public.h>

#include <yt/yt/client/transaction_client/public.h>

#include <yt/yt/core/concurrency/delayed_executor.h>

#include <yt/yt/core/misc/jitter.h>
#include <yt/yt/core/misc/protobuf_helpers.h>

#include <yt/yt/core/rpc/stream.h>

#include <util/generic/guid.h>

#include <util/string/cast.h>

#include <util/system/env.h>
#include <util/system/getpid.h>

#include <mutex>

namespace NYql::NDqs {

using namespace NYT;
using namespace NYT::NApi::NRpcProxy;
namespace NRpcProxyProto = NYT::NApi::NRpcProxy::NProto;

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

// TDynamicChannelPool wraps each failed probe with the pool endpoint attributes.
// A nested Discover below a ReadTable error is not evidence of peer selection failure.
bool IsPeerDiscoveryFailure(const TError& error, bool useLocalJobProxy) try {
    if (error.GetCode() != NRpc::EErrorCode::Unavailable || error.InnerErrors().empty()) {
        return false;
    }
    const auto& service = TApiServiceProxy::GetDescriptor().ServiceName;
    const auto connection = error.Attributes().Get<std::string>("connection_id", "");
    auto fromPool = [&] (const TError& cause) {
        const auto& attrs = cause.Attributes();
        return attrs.Get<bool>("rpc_proxy", false) && !attrs.Contains("method") &&
            attrs.Get<std::string>("service", "") == service && attrs.Get<std::string>("connection_id", "") == connection;
    };
    if (connection.empty() || !fromPool(error)) {
        return false;
    }
    for (const auto& peer : error.InnerErrors()) {
        if (peer.GetCode() != NYT::EErrorCode::Generic || !fromPool(peer) || peer.InnerErrors().size() != 1) {
            return false;
        }
        const auto& probe = peer.InnerErrors().front();
        const auto code = probe.GetCode();
        const bool terminalCode = code == NRpc::EErrorCode::TransportError ||
            (useLocalJobProxy && code == NYT::EErrorCode::Timeout);
        if (!terminalCode ||
            probe.Attributes().Get<std::string>("service", "") != service ||
            probe.Attributes().Get<std::string>("method", "") != "Discover") {
            return false;
        }
    }
    return true;
} catch (const std::exception&) {
    // Malformed diagnostic attributes must not replace the original RPC error.
    return false;
}

const THashSet<TErrorCode> TerminalErrorCodes{
    NYT::EErrorCode::Canceled,
    NSecurityClient::EErrorCode::AuthorizationError,
    NRpc::EErrorCode::AuthenticationError,
    NRpc::EErrorCode::InvalidCredentials,
    NRpc::EErrorCode::ProtocolError,
    NRpc::EErrorCode::NoSuchMethod,
    NRpc::EErrorCode::NoSuchService,
    NRpc::EErrorCode::NoSuchRealm,
    NRpc::EErrorCode::StreamingNotSupported,
    NRpc::EErrorCode::UnsupportedClientFeature,
    NRpc::EErrorCode::UnsupportedServerFeature,
    NSecurityClient::EErrorCode::AuthenticationError,
    NTransactionClient::EErrorCode::NoSuchTransaction,
    NYTree::EErrorCode::ResolveError,
    NTableClient::EErrorCode::CorruptedNameTable,
    NTableClient::EErrorCode::SchemaViolation,
    NTableClient::EErrorCode::InvalidColumnFilter,
    NTableClient::EErrorCode::InvalidColumnRenaming,
    NTableClient::EErrorCode::InvalidSchemaValue,
    NTableClient::EErrorCode::FormatCannotRepresentRow,
    NTableClient::EErrorCode::IncompatibleSchemas,
    NTableClient::EErrorCode::InvalidTableChunkFormat,
};

bool IsTemporaryReadError(const TError& error)
{
    if (error.FindMatching(TerminalErrorCodes) || error.FindMatching([] (const TError& cause) {
        // The bus uses SslError for transient failures too. These attributes identify
        // the two encryption negotiation failures with structured evidence.
        const auto& attrs = cause.Attributes();
        return attrs.Contains("mode") && (
            (cause.GetCode() == NRpc::EErrorCode::SslError && attrs.Contains("other_mode")) ||
            (cause.GetCode() == NRpc::EErrorCode::TransportError && attrs.Contains("packet_id") && attrs.Contains("packet_type")));
    })) {
        return false;
    }
    if (IsRetriableError(error, /*retryProxyBanned*/ true)) {
        return true;
    }
    // Not all channel failures (e.g. SSL failures) are recognized by code when
    // nested. Do not retry a generic application error merely wrapping Timeout.
    const auto channelFailure = error.FindMatching([] (const TError& cause) {
        return NRpc::IsChannelFailureError(cause) && cause.FindMatching(NYT::EErrorCode::Timeout).has_value();
    });
    return channelFailure.has_value();
}

bool HasStableSelection(const TRpcInput& input, const TMkqlIOSpecs::TDecoderSpec* spec)
{
    const auto& path = input.Path;
    if (!spec || spec->Dynamic || spec->RLS || path.InputQuery_ || path.RowCountLimit_ || path.Timestamp_) {
        return false;
    }
    // Native GetRealTable attaches OriginalPath only to its snapshot binding.
    TGUID objectId;
    return path.Path_.StartsWith('#') && GetGuid(TStringBuf(path.Path_).SubStr(1), objectId) && objectId &&
        path.OriginalPath_ && !path.OriginalPath_->empty() && path.TransactionId_ && *path.TransactionId_ != TTransactionId{};
}
} // namespace

TError TRpcAttempt::WithStage(const TError& error, const char* stage) const
{
    return error.With("dq_rpc_read_stage", stage)
        .With("dq_rpc_input_index", InputIndex_)
        .With("dq_rpc_attempt", AttemptNumber_)
        .With("request_id", Request_->GetRequestId());
}

void TRpcAttempt::Cancel()
{
    Context_->Cancel(TError(NYT::EErrorCode::Canceled, "DQ RPC read attempt canceled"));
    // The timer only needs the attempt's identity.
    Request_.Reset();
    Invoke_.Reset();
}

TFuture<TSharedRef> TRpcAttempt::ReadPayload(const std::shared_ptr<TRpcAttempt>& rpc, bool first)
{
    if (rpc->Context_->IsCanceled()) {
        return MakeFuture<TSharedRef>(rpc->Context_->GetCancelationError());
    }

    bool timeout = false;
    bool hold = false;
    TFailureInjector::Reach(first ? "dq_rpc_reader_first_timeout" : "dq_rpc_reader_next_timeout", [&] { timeout = true; });
    if (first && !timeout) {
        TFailureInjector::Reach("dq_rpc_reader_hold_first", [&] { hold = true; });
    }
    auto trace = [&] (const char* stage) {
        Cerr << NYT::Format("DQ RPC reader test %v:%v %v attempt=%v id=%v\n",
            GetPID(), rpc->InputIndex_, stage, rpc->AttemptNumber_, rpc->Request_->GetRequestId());
    };
    TFuture<TSharedRef> read;
    if (timeout) {
        trace(first ? "first" : "next");
        read = MakeFuture<TSharedRef>(TError(NYT::EErrorCode::Timeout, "Injected DQ RPC reader timeout"));
    } else if (hold) {
        trace("hold");
        auto delay = NConcurrency::TDelayedExecutor::MakeDelayed(TDuration::Seconds(30));
        rpc->Context_->PropagateTo(delay);
        read = delay.Apply(BIND_NO_PROPAGATE([rpc] {
            return rpc->Request_->GetResponseAttachmentsStream()->Read();
        }));
    } else {
        if (first && rpc->AttemptNumber_ > 1) {
            bool reopened = false;
            TFailureInjector::Reach("dq_rpc_reader_reopened", [&] { reopened = true; });
            if (reopened) {
                trace("reopen");
            }
        }
        read = rpc->Request_->GetResponseAttachmentsStream()->Read();
    }
    if (!read.IsSet()) {
        rpc->Context_->PropagateTo(read);
    }
    return read.Apply(BIND_NO_PROPAGATE([rpc, first] (const TErrorOr<TSharedRef>& result) {
        if (!result.IsOK()) {
            return MakeFuture<TSharedRef>(rpc->WithStage(result, first ? "first payload" : "payload"));
        }
        if (result.Value()) {
            return MakeFuture(result.Value());
        }
        // Transport EOS closes retry even if the final RPC status is transient.
        rpc->Terminal_ = true;
        // A transport may not complete Invoke promptly when its control is canceled.
        auto finalStatus = rpc->Invoke_;
        if (!finalStatus.IsSet()) {
            finalStatus = finalStatus.ToImmediatelyCancelable(/*propagateCancelation*/ false)
                .WithTimeout(rpc->Request_->ClientAttachmentsStreamingParameters().ReadTimeout);
        }
        rpc->Context_->PropagateTo(finalStatus);
        return finalStatus.Apply(BIND_NO_PROPAGATE([rpc] (const TError& status) -> TErrorOr<TSharedRef> {
            if (!status.IsOK()) {
                return rpc->WithStage(status, "final status");
            }
            return TSharedRef{};
        }));
    }));
}

TRpcReaderSettings::TRpcReaderSettings(TApiServiceProxy proxy,
    TConnectionConfigPtr config, bool isArrow, bool unordered, TDuration readTimeout, const TNode& samplingSpec)
    : UseLocalJobProxy_(config->ProxyUnixDomainSocket.has_value())
    , ReadTimeout_(readTimeout)
    , SamplingConfig_(samplingSpec.IsUndefined() ? TString{} : NodeToYsonString(samplingSpec, ::NYson::EYsonFormat::Binary))
    , Config_(std::move(config))
    , Proxy_(std::move(proxy))
    , IsArrow_(isArrow)
    , Unordered_(unordered)
{
}

TRpcReaderSettings::TReadRequestPtr TRpcReaderSettings::CreateReadTableRequest(const TRichYPath& path, const TString& format) const
{
    auto request = Proxy_.ReadTable();
    request->SetTimeout(DQ_RPC_TOTAL_TIMEOUT);
    request->ClientAttachmentsStreamingParameters().ReadTimeout = ReadTimeout_;
    request->ClientAttachmentsStreamingParameters().WriteTimeout = ReadTimeout_;
    request->ServerAttachmentsStreamingParameters().ReadTimeout = DQ_RPC_SERVER_STALL_TIMEOUT;
    request->ServerAttachmentsStreamingParameters().WriteTimeout = ReadTimeout_;

    NYPath::ToProto(request->mutable_path(), ConvertYPathFromOld(path));
    request->set_desired_rowset_format(IsArrow_ ? NRpcProxyProto::RF_ARROW : NRpcProxyProto::RF_FORMAT);
    if (IsArrow_) {
        request->set_arrow_fallback_rowset_format(NRpcProxyProto::RF_FORMAT);
    }
    request->set_enable_row_index(!IsArrow_);
    request->set_enable_table_index(true);
    request->set_enable_range_index(!IsArrow_);
    request->set_unordered(Unordered_);
    if (!SamplingConfig_.empty()) {
        request->set_config(SamplingConfig_);
    }
    if (path.TransactionId_) {
        ConfigureTransaction(request, path.TransactionId_->dw);
    }
    request->set_format(format);
    return request;
}

TRpcReaderContext::TReadRequestPtr TRpcReaderContext::CreateRequest(size_t idx) const
{
    const auto& input = Inputs[idx];
    return CreateReadTableRequest(input.Path, input.Format);
}

std::shared_ptr<TRpcAttempt> TRpcReaderContext::Start(size_t idx)
{
    auto& input = Inputs[idx];
    input.Attempt = std::make_shared<TRpcAttempt>();
    input.Attempt->InputIndex_ = idx;
    input.Phase = ERpcPhase::First;
    return input.Attempt;
}

TFuture<TSharedRef> TRpcReaderContext::Read(const std::shared_ptr<TRpcAttempt>& rpc)
{
    if (IsStopped()) {
        return MakeFuture<TSharedRef>(TError(NYT::EErrorCode::Canceled, "DQ RPC read stopped"));
    }
    if (rpc->Request_) {
        return TRpcAttempt::ReadPayload(rpc, /*first*/ false);
    }

    try {
        const auto idx = rpc->InputIndex_;
        Context_->PropagateTo(rpc->Context_);
        rpc->Request_ = CreateRequest(idx);
        {
            std::lock_guard guard(InvokeGate_);
            if (IsStopped()) {
                return MakeFuture<TSharedRef>(TError(NYT::EErrorCode::Canceled, "DQ RPC read stopped before Invoke"));
            }
            rpc->AttemptNumber_ = ++Inputs[idx].AttemptCount;
            rpc->Invoke_ = rpc->Request_->Invoke().AsVoid();
        }
        rpc->Context_->PropagateTo(rpc->Invoke_);
        // ReadTable sends metadata before waiting for request EOS. Sending EOS before
        // peer selection can leave its pending acknowledgement holding the request.
        auto metadata = rpc->Request_->GetResponseAttachmentsStream()->Read();
        rpc->Context_->PropagateTo(metadata);
        return metadata.Apply(BIND_NO_PROPAGATE([rpc, useLocalJobProxy = UseLocalJobProxy_] (const TErrorOr<TSharedRef>& result) {
            if (!result.IsOK()) {
                rpc->Terminal_ = IsPeerDiscoveryFailure(result, useLocalJobProxy);
                return MakeFuture<TSharedRef>(rpc->WithStage(result, rpc->Terminal_ ? "handshake" : "metadata"));
            }
            NRpcProxyProto::TRspReadTableMeta meta;
            if (!result.Value() || !TryDeserializeProto(&meta, result.Value()) || !meta.IsInitialized()) {
                return MakeFuture<TSharedRef>(rpc->WithStage(
                    TError(NRpc::EErrorCode::ProtocolError, "Missing or invalid ReadTable metadata"), "metadata"));
            }
            if (rpc->Context_->IsCanceled()) {
                return MakeFuture<TSharedRef>(rpc->Context_->GetCancelationError());
            }
            auto close = rpc->Request_->GetRequestAttachmentsStream()->Close();
            rpc->Context_->PropagateTo(close);
            return close.Apply(BIND_NO_PROPAGATE([rpc] (const TError& error) {
                if (!error.IsOK()) {
                    return MakeFuture<TSharedRef>(rpc->WithStage(error, "handshake"));
                }
                return TRpcAttempt::ReadPayload(rpc, /*first*/ true);
            }));
        }));
    } catch (const std::exception& error) {
        return MakeFuture<TSharedRef>(rpc->Request_ ? rpc->WithStage(TError(error), "open") : TError(error));
    }
}

bool TRpcReaderContext::CanRetry(size_t idx, const TError& error) const
{
    const auto& input = Inputs[idx];
    if (!Config_->EnableRetries || !Specs || !SamplingConfig_.empty() || !input.Attempt ||
        input.Attempt->Terminal_ || (ReadTimeout_ == TDuration::Zero() && error.FindMatching(NYT::EErrorCode::Timeout))) {
        return false;
    }
    const auto& retry = Config_->RetryingChannel;
    const bool exhausted = retry->EnableExponentialRetryBackoffs
        ? input.AttemptCount > retry->RetryBackoff.InvocationCount
        : input.AttemptCount >= retry->RetryAttempts;
    return !exhausted && HasStableSelection(input, Specs->Inputs[OriginalIndexes[idx]]) && IsTemporaryReadError(error);
}

TDuration TRpcReaderContext::NextRetryDelay(size_t idx, const TError& error, double jitterSample)
{
    const auto& retry = *Config_->RetryingChannel;
    const bool overloaded = error.FindMatching(NRpc::EErrorCode::RequestQueueSizeLimitExceeded) ||
        error.FindMatching(NSecurityClient::EErrorCode::RequestQueueSizeLimitExceeded);
    if (retry.EnableExponentialRetryBackoffs) {
        auto& input = Inputs[idx];
        if (!input.BackoffStrategy) {
            input.BackoffStrategy.emplace(retry.RetryBackoff);
        }
        Y_ABORT_UNLESS(input.BackoffStrategy->Next());
        if (!overloaded) {
            // The SDK already applies jitter.
            return input.BackoffStrategy->GetBackoff();
        }
    }
    const auto delay = overloaded ? TDuration::Seconds(60) : retry.RetryBackoffTime;
    return ApplyJitter(delay, 0.1, [=] { return jitterSample; });
}

TFuture<void> TRpcReaderContext::Backoff(const std::shared_ptr<TRpcAttempt>& attempt, const TError& error)
{
    attempt->Cancel();
    if (IsStopped()) {
        return MakeFuture<void>(TError(NYT::EErrorCode::Canceled, "DQ RPC read stopped before backoff"));
    }
    auto duration = NextRetryDelay(attempt->InputIndex_, error, DefaultJitterRandomGenerator());
    auto delayed = NConcurrency::TDelayedExecutor::MakeDelayed(duration);
    Context_->PropagateTo(delayed);
    return delayed;
}

bool TRpcReaderContext::Stop(std::exception_ptr error, const TClosure& onInvokeGateContention)
{
    std::unique_lock guard(InvokeGate_, std::try_to_lock);
    if (!guard.owns_lock()) {
        if (onInvokeGateContention) {
            onInvokeGateContention();
        }
        guard.lock();
    }
    if (IsStopped()) {
        return false;
    }
    Error_ = std::move(error);
    Stopped_.store(true, std::memory_order::release);
    return true;
}

void TRpcReaderContext::Cancel()
{
    Context_->Cancel(TError(NYT::EErrorCode::Canceled, "DQ RPC reader stopped"));
    // Stop closed admission under the queue lock. Only in-flight stages still
    // need their own references; release the reader's references outside the lock.
    for (auto& input : Inputs) {
        input.Attempt.reset();
    }
}

bool TRpcReaderContext::IsStopped() const
{
    return Stopped_.load(std::memory_order::acquire);
}

void TRpcReaderContext::CheckError() const
{
    if (IsStopped() && Error_) {
        std::rethrow_exception(Error_);
    }
}

TRpcBlock ParseRpcBlock(const TSharedRef& block, bool arrow)
{
    try {
        if (block.Empty()) {
            THROW_ERROR_EXCEPTION("Empty raw ReadTable block");
        }
        NRpcProxyProto::TRowsetDescriptor descriptor;
        NRpcProxyProto::TRowsetStatistics statistics;
        auto payload = DeserializeRowStreamBlockEnvelope(block, &descriptor, &statistics);
        if (!statistics.IsInitialized()) {
            THROW_ERROR_EXCEPTION("Incomplete ReadTable rowset statistics");
        }
        const auto expectedFormat = arrow && descriptor.rowset_format() == NRpcProxyProto::RF_ARROW
            ? NRpcProxyProto::RF_ARROW
            : NRpcProxyProto::RF_FORMAT;
        ValidateRowsetDescriptor(descriptor, CurrentWireFormatVersion, NRpcProxyProto::RK_UNVERSIONED, expectedFormat);
        return {std::move(payload), descriptor.rowset_format()};
    } catch (const std::exception& error) {
        THROW_ERROR_EXCEPTION(NRpc::EErrorCode::ProtocolError, "Invalid ReadTable block: %v", error.what());
    }
}

void TRpcReaderSettings::RecordReadPayload(size_t bytes)
{
    if (bytes) {
        PayloadBytes_.fetch_add(bytes, std::memory_order::relaxed);
        PayloadBlocks_.fetch_add(1, std::memory_order::relaxed);
    }
}

void TRpcReaderSettings::ReportReadStats(NKikimr::NMiniKQL::IStatsRegistry* stats)
{
    const auto bytes = PayloadBytes_.exchange(0, std::memory_order::relaxed);
    const auto blocks = PayloadBlocks_.exchange(0, std::memory_order::relaxed);
    MKQL_ADD_STAT(stats, UseLocalJobProxy_ ? LocalJobProxyPayloadBytes : ClusterProxyPayloadBytes, bytes);
    MKQL_ADD_STAT(stats, UseLocalJobProxy_ ? LocalJobProxyPayloadBlocks : ClusterProxyPayloadBlocks, blocks);
}

namespace {

template <class TSettings>
std::unique_ptr<TSettings> CreateReaderSettings(bool isArrow, const TString& token, const TString& clusterUrl, ui64 timeout, bool unordered, const TVector<std::pair<NYT::TRichYPath, NYT::TFormat>>& tables, const NYT::TNode& samplingSpec)
{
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
    auto context = std::make_unique<TSettings>(
        client->CreateApiServiceProxy(),
        std::move(connectionConfig),
        isArrow,
        unordered,
        TDuration::MilliSeconds(timeout),
        samplingSpec);
    context->Connection = std::move(connection);
    context->Client = std::move(client);
    context->SetInputs(tables);
    return context;
}

} // namespace

std::unique_ptr<TSettingsHolder> CreateInputStreams(bool isArrow, const TString& token, const TString& clusterUrl, ui64 timeout, bool unordered, const TVector<std::pair<NYT::TRichYPath, NYT::TFormat>>& tables, const NYT::TNode& samplingSpec)
{
    return CreateReaderSettings<TSettingsHolder>(isArrow, token, clusterUrl, timeout, unordered, tables, samplingSpec);
}

std::unique_ptr<TRpcReaderContext> CreateRetryingInputStreams(bool isArrow, const TString& token, const TString& clusterUrl, ui64 timeout, bool unordered, const TVector<std::pair<NYT::TRichYPath, NYT::TFormat>>& tables, const NYT::TNode& samplingSpec)
{
    return CreateReaderSettings<TRpcReaderContext>(isArrow, token, clusterUrl, timeout, unordered, tables, samplingSpec);
}

TFuture<NConcurrency::IAsyncZeroCopyInputStreamPtr> CreateInputStream(TRpcReaderSettings::TReadRequestPtr request)
{
    return CreateRpcClientInputStream(std::move(request)).AsUnique().Apply(BIND([] (NConcurrency::IAsyncZeroCopyInputStreamPtr&& stream) {
        // The first packet contains metadata.
        return stream->Read().AsUnique().Apply(BIND([stream = std::move(stream)] (TSharedRef&&) mutable {
            return std::move(stream);
        }));
    }));
}

void TSettingsHolder::SetInputs(const TVector<std::pair<NYT::TRichYPath, NYT::TFormat>>& tables)
{
    for (size_t idx = 0; idx < tables.size(); ++idx) {
        const auto& [richYPath, format] = tables[idx];
        if (richYPath.GetRanges() && richYPath.GetRanges()->empty()) {
            continue;
        }
        TStringStream fmt;
        format.Config.Save(&fmt);
        OriginalIndexes.push_back(idx);
        Requests.push_back(CreateReadTableRequest(richYPath, fmt.Str()));
    }
}

void TRpcReaderContext::SetInputs(const TVector<std::pair<NYT::TRichYPath, NYT::TFormat>>& tables)
{
    for (size_t idx = 0; idx < tables.size(); ++idx) {
        const auto& [richYPath, format] = tables[idx];
        if (richYPath.GetRanges() && richYPath.GetRanges()->empty()) {
            continue;
        }
        TStringStream fmt;
        format.Config.Save(&fmt);
        OriginalIndexes.push_back(idx);
        Inputs.push_back(TRpcInput{.Path = richYPath, .Format = fmt.Str()});
    }
}

}
