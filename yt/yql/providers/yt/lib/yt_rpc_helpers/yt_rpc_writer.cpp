#include "yt_rpc_writer.h"

#include "yt_convert_helpers.h"
#include "yt_rpc_writer_test_support.h"

#include <yt/yql/providers/yt/common/yql_configuration.h>

#include <yt/cpp/mapreduce/interface/config.h>
#include <yt/cpp/mapreduce/interface/format.h>
#include <yt/cpp/mapreduce/interface/raw_io_interface/io.h>

#include <yt/yt/client/api/rpc_proxy/client_impl.h>
#include <yt/yt/client/api/rpc_proxy/config.h>
#include <yt/yt/client/api/rpc_proxy/connection.h>
#include <yt/yt/client/api/rpc_proxy/row_stream.h>

#include <yt/yt/client/ypath/rich.h>

#include <yt/yt/core/actions/bind.h>
#include <yt/yt/core/concurrency/scheduler.h>
#include <yt/yt/core/misc/protobuf_helpers.h>
#include <yt/yt/core/rpc/stream.h>

#include <yql/essentials/utils/log/log.h>

#include <library/cpp/yson/node/node_io.h>

#include <util/generic/size_literals.h>
#include <util/generic/guid.h>
#include <util/generic/yexception.h>

#include <algorithm>
#include <cstring>
#include <exception>
#include <memory>
#include <string>
#include <utility>

namespace NYql::NDqs {

NYT::NApi::TClientOptions NDetail::MakeRpcWriterClientOptions(
    const TString& queryToken,
    TFunctionRef<TString()> getDefaultToken)
{
    NYT::NApi::TClientOptions options;
    const auto token = queryToken ? queryToken : getDefaultToken();
    if (token) {
        options.Token = token;
    }
    return options;
}

NYT::NApi::NRpcProxy::TApiServiceProxy::TReqWriteTablePtr NDetail::CreateRpcWriteTableRequest(
    NYT::NApi::NRpcProxy::TClient& client,
    const NYT::TNode& dqWriterOptions)
{
    auto proxy = client.CreateApiServiceProxy();
    auto request = proxy.WriteTable();
    const auto* timeoutMs = dqWriterOptions.AsMap().FindPtr("writer_timeout_ms");
    const auto timeout = timeoutMs ? TDuration::MilliSeconds(timeoutMs->AsUint64()) : DEFAULT_RPC_WRITER_TIMEOUT;
    // The full result actor cannot process cancellation while opening the stream or writing a block.
    const auto* fullResult = dqWriterOptions.AsMap().FindPtr("full_result");
    const auto clientTimeout = fullResult && fullResult->AsBool() ? std::min(timeout, DEFAULT_RPC_WRITER_TIMEOUT) : timeout;

    request->SetTimeout(DQ_RPC_TOTAL_TIMEOUT);
    request->ClientAttachmentsStreamingParameters().ReadTimeout = clientTimeout;
    request->ClientAttachmentsStreamingParameters().WriteTimeout = clientTimeout;
    request->ServerAttachmentsStreamingParameters().ReadTimeout = timeout;
    request->ServerAttachmentsStreamingParameters().WriteTimeout = DQ_RPC_SERVER_STALL_TIMEOUT;
    return request;
}

namespace {

constexpr size_t BlockSize = 4_MB;

template <class TLog>
void LogNoThrow(TLog&& log) noexcept {
    try {
        log();
    } catch (...) {
        // Diagnostics must not change the outcome of the write.
    }
}

class TRpcTableWriter final : public NYT::TRawTableWriter {
public:
    TRpcTableWriter(
        const TString& clusterUrl,
        const TString& token,
        const NYT::TRichYPath& richPath,
        const NYT::TFormat& format,
        const NYT::TNode& writerOptions,
        const NYT::TNode& dqWriterOptions,
        NTesting::TRpcWriterStreamFactory streamFactory = {},
        TDuration closeTimeout = DQ_RPC_WRITER_CLOSE_TIMEOUT)
        : ClusterUrl_(clusterUrl)
        , Path_(richPath.Path_)
        , CloseTimeout_(closeTimeout)
    {
        try {
            Descriptor_.set_wire_format_version(NYT::NApi::NRpcProxy::CurrentWireFormatVersion);
            Descriptor_.set_rowset_kind(NYT::NApi::NRpcProxy::NProto::RK_UNVERSIONED);
            Descriptor_.set_rowset_format(NYT::NApi::NRpcProxy::NProto::RF_FORMAT);
            if (streamFactory) {
                Stream_ = streamFactory();
                Y_ENSURE(Stream_, "RPC table writer stream factory returned no stream");
                return;
            }
            SocketPath_ = GetLocalRpcWriterSocketPath(clusterUrl);
            Y_ENSURE(richPath.TransactionId_.Defined() && richPath.TransactionId_.GetRef(),
                "RPC DQ writer requires a non-null transaction");
            Buffer_.reserve(BlockSize);

            auto config = NYT::New<NYT::NApi::NRpcProxy::TConnectionConfig>();
            config->ClusterUrl = clusterUrl;
            config->EnableRetries = false;
            if (!SocketPath_.empty()) {
                config->ProxyUnixDomainSocket = SocketPath_;
                config->EnableProxyDiscovery = false;
            }
            Connection_ = NYT::NApi::NRpcProxy::CreateConnection(config);

            // Use the same default as the HTTP SDK when the query supplies no token.
            const auto clientOptions = NDetail::MakeRpcWriterClientOptions(token, [] { return NYT::TConfig::Get()->Token; });
            Client_ = NYT::DynamicPointerCast<NYT::NApi::NRpcProxy::TClient>(
                Connection_->CreateClient(clientOptions));
            Y_ENSURE(Client_);

            auto request = NDetail::CreateRpcWriteTableRequest(*Client_, dqWriterOptions);

            auto path = richPath;
            ConfigureTransaction(request, path);
            path.TransactionId_.Clear();
            NYT::NYPath::ToProto(request->mutable_path(), ConvertYPathFromOld(path));
            request->set_format(NYT::NodeToYsonString(format.Config));
            if (!writerOptions.IsUndefined()) {
                request->set_config(NYT::NodeToYsonString(writerOptions));
            }

            Stream_ = NYT::NConcurrency::WaitFor(NYT::NRpc::CreateRpcClientOutputStream(
                std::move(request),
                BIND([] (const NYT::TSharedRef& metadata) {
                    NYT::NApi::NRpcProxy::NProto::TWriteTableMeta meta;
                    Y_ENSURE(NYT::TryDeserializeProto(&meta, metadata),
                        "Invalid RPC table writer metadata");
                }),
                BIND([address = ProxyAddress_] (
                    NYT::NApi::NRpcProxy::TApiServiceProxy::TRspWriteTablePtr&& response)
                {
                    try {
                        *address = response->GetAddress();
                    } catch (...) {
                        // Endpoint diagnostics must not turn the final successful
                        // RPC response into a failed Close.
                    }
                })))
                .ValueOrThrow();

            LogNoThrow([&] {
                YQL_CLOG(DEBUG, ProviderYt) << "RPC table writer opened"
                    << " route=" << GetRoute() << " cluster=" << ClusterUrl_
                    << " socket_path=" << SocketPath_ << " path=" << Path_
                    << " transaction_id=" << GetGuidAsString(richPath.TransactionId_.GetRef());
            });
        } catch (...) {
            LogNoThrow([&] {
                YQL_CLOG(ERROR, ProviderYt) << "RPC table writer open failed"
                    << " route=" << GetRoute() << " cluster=" << ClusterUrl_
                    << " socket_path=" << SocketPath_ << " path=" << Path_;
            });
            throw;
        }
    }

    ~TRpcTableWriter() override {
        Abort();
    }

    void NotifyRowEnd() override {
        CheckOpen();
        CompleteBytes_ = Buffer_.size();
        if (CompleteBytes_ >= BlockSize) {
            DoFlush();
        }
    }

    void Abort() noexcept override {
        if (Finished_ || Aborted_) {
            return;
        }
        Aborted_ = true;
        // Dropping the RPC stream cancels its invocation, without a successful Close.
        Stream_.Reset();
        TString().swap(Buffer_);
        CompleteBytes_ = 0;
        LogNoThrow([&] {
            YQL_CLOG(DEBUG, ProviderYt) << "RPC table writer aborted"
                << " route=" << GetRoute() << " cluster=" << ClusterUrl_
                << " socket_path=" << SocketPath_ << " path=" << Path_;
        });
    }

    size_t GetBufferMemoryUsage() const override {
        return Buffer_.capacity();
    }

private:
    const char* GetRoute() const {
        return SocketPath_.empty() ? "ClusterProxy" : "LocalJobProxy";
    }

    void CheckOpen() const {
        if (Error_) {
            std::rethrow_exception(Error_);
        }
        Y_ENSURE(!Finished_ && !Aborted_, "RPC table writer is closed");
    }

    void Fail(const char* phase) noexcept {
        Error_ = std::current_exception();
        Abort();
        LogNoThrow([&] {
            YQL_CLOG(ERROR, ProviderYt) << "RPC table writer failed"
                << " phase=" << phase << " route=" << GetRoute() << " cluster=" << ClusterUrl_
                << " socket_path=" << SocketPath_ << " path=" << Path_;
        });
    }

    void DoWrite(const void* data, size_t length) override {
        CheckOpen();
        try {
            Buffer_.append(static_cast<const char*>(data), length);
        } catch (...) {
            Fail("buffer");
            throw;
        }
    }

    void DoFlush() override {
        CheckOpen();
        try {
            FlushCompleteRows();
        } catch (...) {
            Fail("write");
            throw;
        }
    }

    void DoFinish() override {
        if (Finished_) {
            return;
        }
        CheckOpen();
        try {
            Y_ENSURE(CompleteBytes_ == Buffer_.size(),
                "RPC table writer has an incomplete row at finish");
            FlushCompleteRows();
            // The attachment timeout stops at EOS acknowledgment, before the final RPC response.
            // TODO(godgiven): Make finalization asynchronous and cancelable in the writer retries PR.
            NYT::NConcurrency::WaitFor(Stream_->Close().WithTimeout(CloseTimeout_, {
                .Error = NYT::TError(NYT::EErrorCode::Timeout, "RPC table writer close timed out"),
            }))
                .ThrowOnError();
            Finished_ = true;
            TString().swap(Buffer_);
            LogNoThrow([&] {
                YQL_CLOG(DEBUG, ProviderYt) << "RPC table writer finished"
                    << " route=" << GetRoute() << " cluster=" << ClusterUrl_
                    << " socket_path=" << SocketPath_ << " path=" << Path_
                    << " proxy_address=" << *ProxyAddress_;
            });
        } catch (...) {
            Fail("finish");
            throw;
        }
    }

    void FlushCompleteRows() {
        if (!CompleteBytes_) {
            return;
        }
        auto [block, payload] = NYT::NApi::NRpcProxy::SerializeRowStreamBlockEnvelope(
            CompleteBytes_, Descriptor_, nullptr);
        std::memcpy(payload.Begin(), Buffer_.data(), CompleteBytes_);
        NYT::NConcurrency::WaitFor(Stream_->Write(block))
            .ThrowOnError();
        Buffer_.erase(0, CompleteBytes_);
        CompleteBytes_ = 0;
    }

    const TString ClusterUrl_;
    const TString Path_;
    const TDuration CloseTimeout_;
    TString SocketPath_;

    NYT::NApi::IConnectionPtr Connection_;
    NYT::NApi::NRpcProxy::TClientPtr Client_;
    NYT::NConcurrency::IAsyncZeroCopyOutputStreamPtr Stream_;
    NYT::NApi::NRpcProxy::NProto::TRowsetDescriptor Descriptor_;
    const std::shared_ptr<std::string> ProxyAddress_ = std::make_shared<std::string>();

    TString Buffer_;
    size_t CompleteBytes_ = 0;
    std::exception_ptr Error_;
    bool Finished_ = false;
    bool Aborted_ = false;
};

} // namespace

bool IsRpcWriterAvailable() {
    return true;
}

NYT::TRawTableWriterPtr NTesting::CreateRpcTableWriterWithStreamFactory(
    TRpcWriterStreamFactory streamFactory,
    TDuration closeTimeout)
{
    Y_ENSURE(streamFactory, "RPC table writer test requires a stream factory");
    return ::MakeIntrusive<TRpcTableWriter>(
        TString(), TString(), NYT::TRichYPath(), NYT::TFormat(), NYT::TNode(), NYT::TNode::CreateMap(),
        std::move(streamFactory), closeTimeout).Get();
}

NYT::TRawTableWriterPtr CreateRpcTableWriter(
    const TString& clusterUrl,
    const TString& token,
    const NYT::TRichYPath& path,
    const NYT::TFormat& format,
    const NYT::TNode& writerOptions,
    const NYT::TNode& dqWriterOptions)
{
    return ::MakeIntrusive<TRpcTableWriter>(
        clusterUrl, token, path, format, writerOptions, dqWriterOptions).Get();
}

} // namespace NYql::NDqs
