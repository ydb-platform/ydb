#include <yt/yql/providers/yt/comp_nodes/dq/dq_yt_rpc_helpers.h>
#include <yt/yql/providers/yt/comp_nodes/dq/dq_yt_retrying_rpc_reader.h>

#include <yt/cpp/mapreduce/interface/format.h>

#include <yt/yt/client/security_client/public.h>

#include <yt/yt/client/transaction_client/public.h>

#include <yt/yt/core/actions/bind.h>

#include <yt/yt/core/concurrency/delayed_executor.h>

#include <yt/yt/core/misc/protobuf_helpers.h>

#include <yt/yt/core/rpc/channel_detail.h>
#include <yt/yt/core/rpc/message.h>
#include <yt/yt/core/rpc/null_channel.h>
#include <yt/yt/core/rpc/stream.h>

#include <yql/essentials/minikql/mkql_type_builder.h>

#include <library/cpp/testing/common/scope.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/stream/str.h>

#include <future>
#include <optional>
#include <stdexcept>
#include <utility>

namespace NYql::NDqs {

using NYT::TNode;

namespace {

using namespace NYT;
namespace NProxy = NYT::NApi::NRpcProxy;
namespace NReadProto = NProxy::NProto;

class TTestControl : public NRpc::IClientRequestControl
{
public:
    std::atomic<int> CancelCount = 0;
    NYT::TWeakPtr<NRpc::IClientResponseHandler> ReplyOnClose;

    void Cancel() override
    {
        ++CancelCount;
    }

    TFuture<void> SendStreamingPayload(const NRpc::TStreamingPayload&) override
    {
        if (auto handler = ReplyOnClose.Lock()) {
            handler->HandleStreamingFeedback({1});
            handler->HandleResponse(NRpc::CreateResponseMessage(NReadProto::TRspReadTable{}), "test");
        }
        return OKFuture;
    }

    TFuture<void> SendStreamingFeedback(const NRpc::TStreamingFeedback&) override
    {
        return OKFuture;
    }
};

class TTestChannel : public NRpc::TChannelWrapper
{
public:
    TVector<NRpc::TRequestId> Ids;
    std::function<void(const NProxy::TApiServiceProxy::TReqReadTable&)> OnSend;
    NRpc::TAttachmentsInputStreamPtr ResponseStream;
    NRpc::IClientResponseHandlerPtr Handler;
    NYT::TIntrusivePtr<TTestControl> Control;
    bool PendingPeer = false;
    NYT::TWeakPtr<NRpc::IClientRequest> Request;

    TTestChannel()
        : TChannelWrapper(NRpc::CreateNullChannel("test"))
    { }

    NRpc::IClientRequestControlPtr Send(
        NRpc::IClientRequestPtr request,
        NRpc::IClientResponseHandlerPtr handler,
        const NRpc::TSendOptions&) override
    {
        Ids.push_back(request->GetRequestId());
        ResponseStream = DynamicPointerCast<NRpc::TAttachmentsInputStream>(request->GetResponseAttachmentsStream());
        Sequence_ = 0;
        Handler = std::move(handler);
        if (PendingPeer) {
            Request = MakeWeak(request);
            return New<NRpc::TClientRequestControlThunk>();
        }
        Control = New<TTestControl>();
        if (OnSend) {
            OnSend(dynamic_cast<const NProxy::TApiServiceProxy::TReqReadTable&>(*request));
        }
        return Control;
    }

    void Push(std::vector<TSharedRef> attachments)
    {
        Handler->HandleStreamingPayload({NCompression::ECodec::None, Sequence_++, std::move(attachments)});
    }

private:
    int Sequence_ = 0;
};

NProxy::TConnectionConfigPtr MakeConfig(bool useLocalJobProxy)
{
    auto config = New<NProxy::TConnectionConfig>();
    if (useLocalJobProxy) {
        config->ProxyUnixDomainSocket = "/unused/rpc.sock";
    }
    return config;
}

struct TFixture
{
    NProxy::TConnectionConfigPtr Config;
    NYT::TIntrusivePtr<TTestChannel> Channel = New<TTestChannel>();
    TMkqlIOSpecs Specs;
    TMkqlIOSpecs::TDecoderSpec DecoderSpec;
    TRpcReaderContext Context;

    TFixture(const TNode& config = {}, bool arrow = true, bool unordered = false,
        TDuration timeout = TDuration::Seconds(120), bool useLocalJobProxy = false)
        : Config(MakeConfig(useLocalJobProxy))
        , Context(NProxy::TApiServiceProxy(Channel), Config, arrow, unordered, timeout, config)
    {
        Config->EnableRetries = true;
        Config->RetryingChannel->RetryTimeout = TDuration::MilliSeconds(1);
        Context.Specs = &Specs;
        Specs.Inputs.push_back(&DecoderSpec);
        Context.OriginalIndexes.push_back(0);
        const auto tx = TGUID::Create();
        Context.Inputs.push_back(TRpcInput{.Path = TRichYPath("#" + tx.AsGuidString())
            .OriginalPath("//tmp/input").TransactionId(tx)});
    }

    ~TFixture()
    {
        Context.Stop();
        Context.Cancel();
    }

    NRetrying::TParallelFileInputState::TInnerState CreateSkiffState()
    {
        auto context = std::make_unique<TRpcReaderContext>(
            NProxy::TApiServiceProxy(Channel),
            Config,
            /*isArrow*/ false,
            /*unordered*/ false,
            TDuration::Seconds(120),
            TNode());
        context->SetInputs({{Context.Inputs.front().Path, TFormat::YsonBinary()}});
        context->Specs = &Specs;
        return {std::move(context), /*inflight*/ 1};
    }
};

TSharedRef MakeMetadata()
{
    NReadProto::TRspReadTableMeta metadata;
    metadata.set_start_row_index(0);
    metadata.mutable_schema();
    metadata.mutable_statistics()->set_total_row_count(0);
    metadata.mutable_statistics()->mutable_data_statistics();
    return SerializeProtoToRef(metadata);
}

TSharedRef MakeSkiffEof()
{
    NReadProto::TRowsetDescriptor descriptor;
    descriptor.set_wire_format_version(NProxy::CurrentWireFormatVersion);
    descriptor.set_rowset_kind(NReadProto::RK_UNVERSIONED);
    descriptor.set_rowset_format(NReadProto::RF_FORMAT);
    NReadProto::TRowsetStatistics stats;
    stats.set_total_row_count(0);
    stats.mutable_data_statistics();
    return std::get<0>(NProxy::SerializeRowStreamBlockEnvelope(0, descriptor, &stats));
}

enum class EStage { Metadata, Handshake, Payload, FinalStatus };

TFuture<TSharedRef> ReadUntil(TFixture& f, EStage stage)
{
    auto read = f.Context.Read(f.Context.Start(0));
    if (stage >= EStage::Handshake) {
        f.Channel->Push({MakeMetadata()});
    }
    if (stage >= EStage::Payload) {
        f.Channel->Handler->HandleStreamingFeedback({1});
    }
    if (stage == EStage::FinalStatus) {
        f.Channel->Push({TSharedRef{}});
    }
    UNIT_ASSERT(!read.IsSet());
    return read;
}

void AssertInjectedTimeout(const TError& error, const char* message, const char* stage)
{
    UNIT_ASSERT(error.GetCode() == NYT::EErrorCode::Timeout);
    UNIT_ASSERT_VALUES_EQUAL(error.GetMessage(), message);
    UNIT_ASSERT_VALUES_EQUAL(error.Attributes().Get<std::string>("dq_rpc_read_stage"), stage);
}

} // namespace

Y_UNIT_TEST_SUITE(TDqRpcReadRequests) {
    Y_UNIT_TEST(RowAndBlockRequestTimeouts) {
        ::NTesting::TScopedEnvironment flag("YQL_YT_USE_LOCAL_JOB_PROXY_FOR_TABLE_READS", "true");
        ::NTesting::TScopedEnvironment address("YQL_YT_JOB_PROXY_ADDRESS", "test-cluster");
        ::NTesting::TScopedEnvironment socket("YT_JOB_PROXY_SOCKET_PATH", "/unused/rpc.sock");

        const TVector<std::pair<NYT::TRichYPath, NYT::TFormat>> tables{
            {NYT::TRichYPath("//tmp/input"), NYT::TFormat::YsonBinary()},
        };
        using NYT::NApi::NRpcProxy::NProto::ERowsetFormat;
        for (bool isArrow : {false, true}) {
            for (auto timeout : {TDuration::Zero(), TDuration::MilliSeconds(1250), TDuration::Seconds(120), TDuration::Seconds(600)}) {
                auto createReader = [&] (auto create) {
                    return create(isArrow, /*token*/ "", "test-cluster", timeout.MilliSeconds(), /*unordered*/ false, tables, NYT::TNode());
                };
                const auto settings = createReader(CreateInputStreams);
                UNIT_ASSERT_VALUES_EQUAL(settings->Requests.size(), 1);
                const auto context = createReader(CreateRetryingInputStreams);
                UNIT_ASSERT_VALUES_EQUAL(context->Inputs.size(), 1);
                const auto first = context->CreateRequest(0);
                UNIT_ASSERT(first->GetRequestId() != context->CreateRequest(0)->GetRequestId());
                for (const auto& request : {settings->Requests.front(), first}) {
                    UNIT_ASSERT(request->desired_rowset_format() == (isArrow ? ERowsetFormat::RF_ARROW : ERowsetFormat::RF_FORMAT));
                    UNIT_ASSERT_VALUES_EQUAL(request->GetTimeout().value(), TDuration::Hours(24));
                    UNIT_ASSERT_VALUES_EQUAL(request->ClientAttachmentsStreamingParameters().ReadTimeout.value(), timeout);
                    UNIT_ASSERT_VALUES_EQUAL(request->ClientAttachmentsStreamingParameters().WriteTimeout.value(), timeout);
                    UNIT_ASSERT_VALUES_EQUAL(request->ServerAttachmentsStreamingParameters().ReadTimeout.value(), TDuration::Seconds(300));
                    UNIT_ASSERT_VALUES_EQUAL(request->ServerAttachmentsStreamingParameters().WriteTimeout.value(), timeout);
                }
            }
        }
    }

    Y_UNIT_TEST(ErasedRangesAreSkippedButSnapshotOptionsAreKept) {
        ::NTesting::TScopedEnvironment flag("YQL_YT_USE_LOCAL_JOB_PROXY_FOR_TABLE_READS", "true");
        ::NTesting::TScopedEnvironment address("YQL_YT_JOB_PROXY_ADDRESS", "test-cluster");
        ::NTesting::TScopedEnvironment socket("YT_JOB_PROXY_SOCKET_PATH", "/unused/rpc.sock");

        auto missingPartition = TRichYPath("//tmp/missing");
        missingPartition.MutableRanges().ConstructInPlace();
        const auto tx = TGUID::Create();
        TRichYPath snapshot("#" + tx.AsGuidString());
        snapshot.TransactionId(tx).OriginalPath("//tmp/table");
        const TVector<std::pair<TRichYPath, TFormat>> tables{
            {missingPartition, TFormat::YsonBinary()},
            {snapshot, TFormat::YsonBinary()},
        };
        TNode sampling;
        sampling["sampling_rate"] = 0.5;
        TStringStream config;
        sampling.Save(&config);
        auto legacy = CreateInputStreams(/*isArrow*/ true, "", "test-cluster", 120'000, /*unordered*/ true, tables, sampling);
        UNIT_ASSERT_VALUES_EQUAL(legacy->Requests.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(legacy->OriginalIndexes.front(), 1);
        UNIT_ASSERT_VALUES_EQUAL(legacy->Requests.front()->config(), config.Str());
        auto context = CreateRetryingInputStreams(/*isArrow*/ true, "", "test-cluster", 120'000, /*unordered*/ true, tables, TNode());

        UNIT_ASSERT_VALUES_EQUAL(context->Inputs.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(context->OriginalIndexes[0], 1);
        const auto first = context->CreateRequest(0);
        const auto retry = context->CreateRequest(0);
        UNIT_ASSERT_VALUES_EQUAL(legacy->Requests.front()->path(), first->path());
        UNIT_ASSERT_VALUES_EQUAL(legacy->Requests.front()->transactional_options().SerializeAsString(), first->transactional_options().SerializeAsString());
        UNIT_ASSERT(first->GetRequestId() != retry->GetRequestId());
        UNIT_ASSERT_VALUES_EQUAL(first->path(), retry->path());
        UNIT_ASSERT_VALUES_EQUAL(first->format(), retry->format());
        UNIT_ASSERT_VALUES_EQUAL(first->transactional_options().SerializeAsString(), retry->transactional_options().SerializeAsString());
        UNIT_ASSERT(first->transactional_options().has_transaction_id());
        UNIT_ASSERT(!first->transactional_options().ping());
        UNIT_ASSERT(first->unordered() && retry->unordered());
    }

    Y_UNIT_TEST(RetryRequiresStableSnapshotAndTemporaryError) {
        TFixture f;
        f.Context.Start(0);
        const TError timeout(NYT::EErrorCode::Timeout, "timeout");
        const TError unavailable(NRpc::EErrorCode::Unavailable, "unavailable");
        UNIT_ASSERT(f.Context.CanRetry(0, timeout));
        UNIT_ASSERT(f.Context.CanRetry(0, unavailable.With(timeout)));
        UNIT_ASSERT(f.Context.CanRetry(0, TError(NRpc::EErrorCode::TransportError, "transport")));
        UNIT_ASSERT(!f.Context.CanRetry(0, TError("not a transport error").With(timeout)));
        UNIT_ASSERT(!f.Context.CanRetry(0, TError(NYT::EErrorCode::Canceled, "canceled")));
        UNIT_ASSERT(!f.Context.CanRetry(0, unavailable.With(TError(NRpc::EErrorCode::ProtocolError, "protocol"))));
        UNIT_ASSERT(!f.Context.CanRetry(0, unavailable.With(TError(NTransactionClient::EErrorCode::NoSuchTransaction, "lost snapshot"))));
        UNIT_ASSERT(!f.Context.CanRetry(0, unavailable.With(TError(NRpc::EErrorCode::SslError, "mode mismatch")
            .With("mode", "required").With("other_mode", "disabled"))));
        UNIT_ASSERT(!f.Context.CanRetry(0, TError(NRpc::EErrorCode::TransportError, "TLS negotiation failed")
            .With("mode", "required").With("packet_id", 1).With("packet_type", "message")));

        f.DecoderSpec.Dynamic = true;
        UNIT_ASSERT(!f.Context.CanRetry(0, timeout));
        f.DecoderSpec.Dynamic = false;
        f.DecoderSpec.RLS = true;
        UNIT_ASSERT(!f.Context.CanRetry(0, timeout));
        f.DecoderSpec.RLS = false;
        auto path = f.Context.Inputs[0].Path;
        f.Context.Inputs[0].Path.InputQuery("x where x > 0");
        UNIT_ASSERT(!f.Context.CanRetry(0, timeout));
        f.Context.Inputs[0].Path = path;
        f.Context.Inputs[0].Path.TransactionId(TGUID{});
        UNIT_ASSERT(!f.Context.CanRetry(0, timeout));
        f.Context.Inputs[0].Path = path;
        f.Context.Inputs[0].Path.OriginalPath_.Clear();
        UNIT_ASSERT(!f.Context.CanRetry(0, timeout));

        TNode sampling;
        sampling["sampling_rate"] = 0.5;
        TFixture sampled(sampling);
        sampled.Context.Start(0);
        UNIT_ASSERT(!sampled.Context.CanRetry(0, timeout));
    }

    Y_UNIT_TEST(FailedPeerSelectionReleasesRequest) {
        TFixture f({}, /*arrow*/ false);
        f.Channel->PendingPeer = true;
        auto attempt = f.Context.Start(0);
        auto read = f.Context.Read(attempt);
        UNIT_ASSERT(f.Channel->Request.Lock());
        f.Channel->Handler->HandleError(TError(NRpc::EErrorCode::Unavailable, "no peer"));
        auto result = read.WithTimeout(TDuration::Seconds(3)).BlockingGet();
        UNIT_ASSERT_VALUES_EQUAL(result.GetMessage(), "no peer");
        attempt->Cancel();
        f.Channel->ResponseStream.Reset();
        f.Channel->Handler.Reset();
        UNIT_ASSERT(!f.Channel->Request.Lock());
    }

    Y_UNIT_TEST(OnlyFailedApiPeerProbesStopHandshakeRetries) {
        const auto pool = [] (TError error) {
            return error.With("rpc_proxy", true).With("connection_id", "pool-id").With("service", "ApiService");
        };
        auto unavailable = pool(TError(NRpc::EErrorCode::Unavailable, "unrelated message"));
        auto peer = pool(TError("one candidate"));
        auto transport = TError(NRpc::EErrorCode::TransportError, "broken wire").With("service", "ApiService");
        auto probe = transport.With("method", "Discover").With(TError(NRpc::EErrorCode::TransportError, "reset"));
        auto failed = peer.With(probe);
        const auto timeout = TError(NYT::EErrorCode::Timeout, "timeout").With("service", "ApiService");
        const auto discoverTimeout = timeout.With("method", "Discover");
        const auto timedOut = peer.With(discoverTimeout);
        auto check = [] (const TError& error, bool retry, EStage stage = EStage::Metadata, bool useLocalJobProxy = false) {
            TFixture f({}, /*arrow*/ true, /*unordered*/ false, TDuration::Seconds(120), useLocalJobProxy);
            auto read = ReadUntil(f, stage);
            f.Channel->Handler->HandleError(error);
            auto result = read.WithTimeout(TDuration::Seconds(3)).BlockingGet();
            UNIT_ASSERT_C(result.GetCode() == error.GetCode(), result.GetMessage());
            UNIT_ASSERT_VALUES_EQUAL(result.GetMessage(), error.GetMessage());
            UNIT_ASSERT_VALUES_EQUAL(f.Context.CanRetry(0, result), retry);
        };
        auto checkLocal = [&] (const TError& error, bool retry, EStage stage = EStage::Metadata) {
            check(error, retry, stage, /*useLocalJobProxy*/ true);
        };
        check(unavailable.With(failed), false);
        check(unavailable.With(failed).With(failed), false);
        check(unavailable, true);
        check(unavailable.With(peer), true);
        check(unavailable.With(failed).With(peer), true);
        check(unavailable.With(failed).With(TError("list refresh")), true);
        check(unavailable.With(peer.With(transport.With("method", "ReadTable").With(probe))), true);
        check(unavailable.With(peer.With(probe.With("service", "Backend"))), true);
        check(unavailable.With(failed.With("connection_id", "another pool")), true);
        check(unavailable.With("rpc_proxy", false).With(failed), true);
        check(unavailable.With("rpc_proxy", "invalid").With(failed), true);
        check(unavailable.With("method", "ReadTable").With(failed), true);
        check(unavailable.With(failed), true, EStage::Handshake);
        check(unavailable.With(failed), true, EStage::Payload);

        check(unavailable.With(timedOut), true);
        check(unavailable.With(failed).With(timedOut), true);
        checkLocal(unavailable.With(timedOut), false);
        checkLocal(unavailable.With(failed).With(timedOut), false);
        checkLocal(unavailable.With(timedOut).With(peer), true);
        checkLocal(unavailable.With(timedOut.With("connection_id", "another pool")), true);
        checkLocal(unavailable.With(peer.With(TError("wrapper").With(discoverTimeout))), true);
        const auto readTimeout = timeout.With("method", "ReadTable");
        checkLocal(readTimeout, true);
        checkLocal(unavailable.With(peer.With(readTimeout)), true);
        checkLocal(unavailable.With(timedOut), true, EStage::Handshake);
        checkLocal(unavailable.With(timedOut), true, EStage::Payload);
    }

    Y_UNIT_TEST(QueueLimitBackoffAndJitterBounds) {
        TFixture f;
        f.Context.Start(0);
        const TError unavailable(NRpc::EErrorCode::Unavailable, "unavailable");
        const auto check = [&] (const TError& error, int milliseconds) {
            UNIT_ASSERT(f.Context.CanRetry(0, error));
            UNIT_ASSERT_VALUES_EQUAL(f.Context.NextRetryDelay(0, error, -1.0), TDuration::MilliSeconds(milliseconds * 9 / 10));
            UNIT_ASSERT_VALUES_EQUAL(f.Context.NextRetryDelay(0, error, 0.0), TDuration::MilliSeconds(milliseconds));
            UNIT_ASSERT_VALUES_EQUAL(f.Context.NextRetryDelay(0, error, 1.0), TDuration::MilliSeconds(milliseconds * 11 / 10));
        };
        check(unavailable, 3000);
        check(TError(NYT::EErrorCode::Timeout, "timeout"), 3000);
        check(TError(NRpc::EErrorCode::RequestMemoryPressure, "memory pressure"), 3000);
        check(TError(NRpc::EErrorCode::RequestQueueSizeLimitExceeded, "RPC queue full"), 60'000);
        check(unavailable.With(TError(NSecurityClient::EErrorCode::RequestQueueSizeLimitExceeded, "user queue full")), 60'000);
        f.Config->RetryingChannel->RetryBackoffTime = TDuration::Zero();
        check(unavailable, 0);
    }

    Y_UNIT_TEST(ExponentialBackoffIsNotJitteredTwice) {
        TFixture f;
        auto& retry = *f.Config->RetryingChannel;
        retry.EnableExponentialRetryBackoffs = true;
        retry.RetryBackoff.MinBackoff = TDuration::Seconds(1);
        retry.RetryBackoff.MaxBackoff = TDuration::Seconds(8);
        retry.RetryBackoff.BackoffMultiplier = 2;
        retry.RetryBackoff.BackoffJitter = 0;
        const TError error(NRpc::EErrorCode::Unavailable, "unavailable");
        UNIT_ASSERT_VALUES_EQUAL(f.Context.NextRetryDelay(0, error, 1.0), TDuration::Seconds(1));
        const TError full(NRpc::EErrorCode::RequestQueueSizeLimitExceeded, "queue full");
        UNIT_ASSERT_VALUES_EQUAL(f.Context.NextRetryDelay(0, full, -1.0), TDuration::Seconds(54));
        UNIT_ASSERT_VALUES_EQUAL(f.Context.NextRetryDelay(0, error, -1.0), TDuration::Seconds(4));
    }

    Y_UNIT_TEST(ZeroTimeoutStopsAtMissingMetadata) {
        TFixture f({}, /*arrow*/ false, /*unordered*/ false, TDuration::Zero());
        auto read = f.Context.Read(f.Context.Start(0));
        const auto error = read.WithTimeout(TDuration::Seconds(5)).BlockingGet();
        UNIT_ASSERT(error.GetCode() == NYT::EErrorCode::Timeout);
        UNIT_ASSERT_VALUES_EQUAL(error.Attributes().Get<std::string>("dq_rpc_read_stage"), "metadata");
        UNIT_ASSERT(!f.Context.CanRetry(0, error));
        UNIT_ASSERT_VALUES_EQUAL(f.Channel->Ids.size(), 1);
    }

    Y_UNIT_TEST(ReopenAfterFailureBeforePayload) {
        const std::pair<EStage, const char*> stages[] = {
            {EStage::Handshake, "handshake"},
            {EStage::Metadata, "metadata"},
            {EStage::Payload, "first payload"},
        };
        for (bool arrow : {false, true}) {
            for (bool unordered : {false, true}) {
                for (const auto& [stage, name] : stages) {
                    TFixture f({}, arrow, unordered);
                    f.Config->RetryingChannel->RetryBackoffTime = TDuration::Zero();
                    auto first = ReadUntil(f, stage);
                    auto attempt = f.Context.Inputs.front().Attempt;
                    f.Channel->Handler->HandleError(TError(NYT::EErrorCode::Timeout, "transport timeout"));
                    const auto error = first.WithTimeout(TDuration::Seconds(5)).BlockingGet();
                    AssertInjectedTimeout(error, "transport timeout", name);
                    UNIT_ASSERT(f.Context.CanRetry(0, error));
                    f.Context.Backoff(attempt, error).WithTimeout(TDuration::Seconds(5)).BlockingGet()
                        .ThrowOnError();
                    auto second = f.Context.Read(f.Context.Start(0));
                    f.Channel->Push({MakeMetadata(), TSharedRef::FromString(TString("unique"))});
                    f.Channel->Handler->HandleStreamingFeedback({1});
                    UNIT_ASSERT_VALUES_EQUAL(second.WithTimeout(TDuration::Seconds(5)).BlockingGet().ValueOrThrow().ToStringBuf(), "unique");
                    UNIT_ASSERT_VALUES_EQUAL(f.Channel->Ids.size(), 2);
                    UNIT_ASSERT(f.Channel->Ids[0] != f.Channel->Ids[1]);
                }
            }
        }
    }

    Y_UNIT_TEST(ParallelSkiffReopensOnlyFailedInput) {
        TScopedAlloc alloc(__LOCATION__);
        TMemoryUsageHolder memory("DqRpcReader");
        THolderFactory holderFactory(alloc.Ref(), memory);
        TFixture f;
        f.Specs.SetUseSkiff("OFF", TMkqlIOSpecs::ESystemField::RowIndex);
        f.Specs.Inputs.push_back(&f.DecoderSpec);
        f.Config->RetryingChannel->RetryBackoffTime = TDuration::Zero();
        auto context = std::make_unique<TRpcReaderContext>(
            NProxy::TApiServiceProxy(f.Channel),
            f.Config,
            /*isArrow*/ false,
            /*unordered*/ true,
            TDuration::Seconds(5),
            TNode());
        const auto& input = f.Context.Inputs.front().Path;
        TRichYPath sibling("#" + TGUID::Create().AsGuidString());
        sibling.OriginalPath("//tmp/sibling").TransactionId(*input.TransactionId_);
        context->SetInputs({
            {sibling, TFormat::YsonBinary()},
            {input, TFormat::YsonBinary()},
        });
        auto siblingPath = context->CreateRequest(0)->path();
        auto failedPath = context->CreateRequest(1)->path();
        UNIT_ASSERT(siblingPath != failedPath);

        TVector<std::string> paths;
        NRpc::IClientResponseHandlerPtr siblingHandler;
        f.Channel->OnSend = [&] (const auto& request) {
            paths.push_back(request.path());
            if (paths.size() == 2) {
                f.Channel->Handler->HandleError(TError(NYT::EErrorCode::Timeout, "first read"));
                return;
            }
            f.Channel->Control->ReplyOnClose = MakeWeak(f.Channel->Handler);
            // Keep the healthy stream pending until the failed one reopens.
            if (paths.size() == 1) {
                siblingHandler = f.Channel->Handler;
                return;
            }
            if (paths.size() == 3) {
                siblingHandler->HandleStreamingPayload({NCompression::ECodec::None, 0, {MakeMetadata(), MakeSkiffEof(), {}}});
            }
            f.Channel->Push({MakeMetadata(), MakeSkiffEof(), {}});
        };

        NRetrying::TParallelFileInputState reader(
            f.Specs,
            holderFactory,
            /*blockSize*/ 4096,
            /*inflight*/ 2,
            std::move(context));
        UNIT_ASSERT_VALUES_EQUAL(paths.size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(paths[0], siblingPath);
        UNIT_ASSERT_VALUES_EQUAL(paths[1], failedPath);
        UNIT_ASSERT_VALUES_EQUAL(paths[2], failedPath);
        UNIT_ASSERT(f.Channel->Ids[1] != f.Channel->Ids[2]);
    }

    Y_UNIT_TEST(InvokeBudgetAndStopDuringBackoff) {
        TFixture f;
        f.Config->RetryingChannel->RetryAttempts = 2;
        f.Config->RetryingChannel->RetryBackoffTime = TDuration::Zero();
        const TError timeout(NYT::EErrorCode::Timeout, "handshake timeout");
        for (int i = 0; i != 2; ++i) {
            auto attempt = f.Context.Start(0);
            UNIT_ASSERT_VALUES_EQUAL(f.Channel->Ids.size(), i);
            auto read = f.Context.Read(attempt);
            UNIT_ASSERT_VALUES_EQUAL(f.Channel->Ids.size(), i + 1);
            f.Channel->Push({MakeMetadata()});
            f.Channel->Handler->HandleError(timeout);
            const auto result = read.WithTimeout(TDuration::Seconds(5)).BlockingGet();
            AssertInjectedTimeout(result, "handshake timeout", "handshake");
            UNIT_ASSERT_VALUES_EQUAL(f.Context.CanRetry(0, result), i == 0);
            if (i == 0) {
                f.Context.Backoff(attempt, result).WithTimeout(TDuration::Seconds(5)).BlockingGet()
                    .ThrowOnError();
                UNIT_ASSERT(f.Context.Inputs[0].Attempt == attempt);
            }
        }
        UNIT_ASSERT(f.Channel->Ids[0] != f.Channel->Ids[1]);

        TFixture stopped;
        stopped.Config->RetryingChannel->RetryBackoffTime = TDuration::Minutes(5);
        auto delay = stopped.Context.Backoff(stopped.Context.Start(0), timeout);
        UNIT_ASSERT(!delay.IsSet());
        UNIT_ASSERT(stopped.Context.Stop(std::make_exception_ptr(std::runtime_error("primary error"))));
        UNIT_ASSERT(!stopped.Context.Stop());
        stopped.Context.Cancel();
        UNIT_ASSERT(delay.WithTimeout(TDuration::Seconds(5)).BlockingGet().GetCode() == NYT::EErrorCode::Canceled);
        auto attempt = stopped.Context.Start(0);
        UNIT_ASSERT(stopped.Context.Read(attempt).GetOrCrash().GetCode() == NYT::EErrorCode::Canceled);
        UNIT_ASSERT(stopped.Channel->Ids.empty());
        UNIT_ASSERT_EXCEPTION_CONTAINS(stopped.Context.CheckError(), std::runtime_error, "primary error");
    }

    Y_UNIT_TEST(MetadataMustBePresentAndInitialized) {
        NReadProto::TRspReadTableMeta partial;
        partial.set_start_row_index(42);
        for (const auto& metadata : {TSharedRef{}, TSharedRef::FromString(TString("\xff")), SerializeProtoToRef(partial)}) {
            TFixture f;
            auto read = ReadUntil(f, EStage::Metadata);
            f.Channel->Push({metadata});
            const auto result = read.WithTimeout(TDuration::Seconds(5)).BlockingGet();
            UNIT_ASSERT(result.GetCode() == NRpc::EErrorCode::ProtocolError);
            UNIT_ASSERT(!f.Context.CanRetry(0, result));
        }
    }

    Y_UNIT_TEST(TransportEosWaitsForFinalStatusAndDisablesRetry) {
        for (bool success : {false, true}) {
            TFixture f;
            auto attempt = f.Context.Start(0);
            auto read = f.Context.Read(attempt);
            f.Channel->Push({MakeMetadata(), TSharedRef::FromString(TString("payload"))});
            f.Channel->Handler->HandleStreamingFeedback({1});
            UNIT_ASSERT_VALUES_EQUAL(read.WithTimeout(TDuration::Seconds(5)).BlockingGet().ValueOrThrow().ToStringBuf(), "payload");
            auto eof = f.Context.Read(attempt);
            f.Channel->Push({TSharedRef{}});
            UNIT_ASSERT(!eof.IsSet());
            if (success) {
                f.Channel->Handler->HandleResponse(NRpc::CreateResponseMessage(NReadProto::TRspReadTable{}), "test");
                UNIT_ASSERT(!eof.WithTimeout(TDuration::Seconds(5)).BlockingGet().ValueOrThrow());
            } else {
                f.Channel->Handler->HandleError(TError(NYT::EErrorCode::Timeout, "final RPC status"));
                const auto result = eof.WithTimeout(TDuration::Seconds(5)).BlockingGet();
                AssertInjectedTimeout(result, "final RPC status", "final status");
                UNIT_ASSERT(!f.Context.CanRetry(0, result));
            }
            UNIT_ASSERT_VALUES_EQUAL(f.Channel->Ids.size(), 1);
        }
    }

    Y_UNIT_TEST(SkiffRejectsTransportEosWithoutTerminalEnvelope) {
        TFixture f;
        auto state = f.CreateSkiffState();
        UNIT_ASSERT(state.GetFreeReader() == TMaybe<size_t>(0));
        auto attempt = state.Context->Start(0);
        auto read = state.Context->Read(attempt);
        f.Channel->Push({MakeMetadata(), TSharedRef{}});
        f.Channel->Handler->HandleStreamingFeedback({1});
        f.Channel->Handler->HandleResponse(NRpc::CreateResponseMessage(NReadProto::TRspReadTable{}), "test");
        auto eos = read.WithTimeout(TDuration::Seconds(3)).BlockingGet();
        UNIT_ASSERT(eos.IsOK() && !eos.Value());
        UNIT_ASSERT_EXCEPTION_CONTAINS(state.ReadCallback(0, attempt, eos), NYT::TErrorException, "Missing terminal Skiff envelope");
        state.Stop({});
    }

    Y_UNIT_TEST(SkiffEofDoesNotCancelBeforeTransportEosAndFinalStatus) {
        enum class EFinish { Success, Error, Stop, ExtraBlock };
        for (auto finish : {EFinish::Success, EFinish::Error, EFinish::Stop, EFinish::ExtraBlock}) {
            TFixture f;
            auto state = f.CreateSkiffState();
            UNIT_ASSERT(state.GetFreeReader() == TMaybe<size_t>(0));
            auto attempt = state.Context->Start(0);
            auto first = state.Context->Read(attempt);
            f.Channel->Push({MakeMetadata(), MakeSkiffEof()});
            f.Channel->Handler->HandleStreamingFeedback({1});
            state.ReadCallback(0, attempt, first.WithTimeout(TDuration::Seconds(3)).BlockingGet());
            UNIT_ASSERT_VALUES_EQUAL(f.Channel->Control->CancelCount.load(), 0);
            UNIT_ASSERT_VALUES_EQUAL(state.Finished, 0);
            UNIT_ASSERT_VALUES_EQUAL(state.OpenStreams, 1);

            UNIT_ASSERT(state.GetFreeReader() == TMaybe<size_t>(0));
            auto end = state.Context->Read(attempt);
            if (finish == EFinish::ExtraBlock) {
                f.Channel->Push({MakeSkiffEof()});
                auto extra = end.WithTimeout(TDuration::Seconds(3)).BlockingGet();
                UNIT_ASSERT_EXCEPTION_CONTAINS(state.ReadCallback(0, attempt, extra), NYT::TErrorException, "Unexpected block after Skiff EOF");
                state.Stop({});
                continue;
            }
            f.Channel->Push({TSharedRef{}});
            UNIT_ASSERT(!end.IsSet());
            if (finish == EFinish::Stop) {
                state.WaitPromise = NewPromise<void>();
                bool canceledOnWake = false;
                state.WaitPromise.ToFuture().Subscribe(BIND([&] (const TError&) {
                    canceledOnWake = f.Channel->Control->CancelCount.load() == 1;
                }));
                state.Stop({});
                UNIT_ASSERT(canceledOnWake);
                UNIT_ASSERT(end.WithTimeout(TDuration::Seconds(3)).BlockingGet().GetCode() == NYT::EErrorCode::Canceled);
                UNIT_ASSERT(!state.GetFreeReader());
                continue;
            }
            if (finish == EFinish::Success) {
                f.Channel->Handler->HandleResponse(NRpc::CreateResponseMessage(NReadProto::TRspReadTable{}), "test");
            } else {
                f.Channel->Handler->HandleError(TError(NYT::EErrorCode::Timeout, "final reply failed"));
            }
            state.ReadCallback(0, attempt, end.WithTimeout(TDuration::Seconds(3)).BlockingGet());
            if (finish == EFinish::Success) {
                state.Context->CheckError();
                UNIT_ASSERT_VALUES_EQUAL(state.Finished, 1);
                UNIT_ASSERT_VALUES_EQUAL(state.OpenStreams, 0);
                UNIT_ASSERT_VALUES_EQUAL(f.Channel->Control->CancelCount.load(), 0);
            } else {
                UNIT_ASSERT_EXCEPTION_CONTAINS(state.Context->CheckError(), NYT::TErrorException, "final reply failed");
                UNIT_ASSERT_VALUES_EQUAL(state.Finished, 0);
            }
            UNIT_ASSERT_VALUES_EQUAL(f.Channel->Ids.size(), 1);
        }
    }

    Y_UNIT_TEST(FinalStatusWaitUsesReaderTimeout) {
        TFixture f({}, /*arrow*/ false, /*unordered*/ false, TDuration::Seconds(2));
        auto read = ReadUntil(f, EStage::Payload);
        f.Channel->Push({TSharedRef{}});
        auto result = read.WithTimeout(TDuration::Seconds(7)).BlockingGet();
        UNIT_ASSERT(result.GetCode() == NYT::EErrorCode::Timeout);
        UNIT_ASSERT_VALUES_EQUAL(result.Attributes().Get<std::string>("dq_rpc_read_stage", ""), "final status");
        UNIT_ASSERT(!f.Context.CanRetry(0, result));
    }

    Y_UNIT_TEST(StopRacingSendCancelsAdmittedInvokeOnceAndRejectsLaterReads) {
        TFixture f;
        std::promise<void> entered, contended;
        auto contention = contended.get_future();
        std::optional<bool> stoppedDuringSend;
        f.Channel->OnSend = [&] (const auto&) {
            entered.set_value();
            if (contention.wait_for(std::chrono::seconds(3)) == std::future_status::ready) {
                stoppedDuringSend = f.Context.IsStopped();
            }
        };
        auto attempt = f.Context.Start(0);
        auto sending = std::async(std::launch::async, [&] { return f.Context.Read(attempt); });
        UNIT_ASSERT(entered.get_future().wait_for(std::chrono::seconds(3)) == std::future_status::ready);
        UNIT_ASSERT(f.Context.Stop({}, BIND_NO_PROPAGATE([&] {
            contended.set_value();
        })));
        f.Context.Cancel();
        auto result = sending.get().WithTimeout(TDuration::Seconds(3)).BlockingGet();
        UNIT_ASSERT_C(stoppedDuringSend.has_value(), "Stop did not contend with Send");
        UNIT_ASSERT(!*stoppedDuringSend);
        UNIT_ASSERT(f.Context.IsStopped());
        UNIT_ASSERT(result.GetCode() == NYT::EErrorCode::Canceled);
        UNIT_ASSERT(!f.Context.Stop());
        f.Context.Cancel();
        UNIT_ASSERT(f.Context.Read(f.Context.Start(0)).GetOrCrash().GetCode() == NYT::EErrorCode::Canceled);
        UNIT_ASSERT_VALUES_EQUAL(f.Channel->Ids.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(f.Channel->Control->CancelCount.load(), 1);
    }

    Y_UNIT_TEST(SynchronousSendFailureUsesTheOnlyAttempt) {
        TFixture f;
        UNIT_ASSERT_VALUES_EQUAL(f.Config->RetryingChannel->RetryAttempts, 10);
        UNIT_ASSERT(f.Config->RetryingChannel->RetryBackoffTime == TDuration::Seconds(3));
        f.Config->RetryingChannel->RetryAttempts = 1;
        f.Channel->OnSend = [] (const auto&) { THROW_ERROR_EXCEPTION(NYT::EErrorCode::Timeout, "synchronous send"); };
        auto result = f.Context.Read(f.Context.Start(0)).GetOrCrash();
        UNIT_ASSERT(result.GetCode() == NYT::EErrorCode::Timeout);
        UNIT_ASSERT(!f.Context.CanRetry(0, result));
        UNIT_ASSERT_VALUES_EQUAL(f.Channel->Ids.size(), 1);
    }

    Y_UNIT_TEST(UnaryRetryTimeoutDoesNotLimitStreaming) {
        TFixture f;
        auto read = ReadUntil(f, EStage::Payload);
        // The fixture sets the unary RetryTimeout to 1 ms. Cross it before sending data.
        NConcurrency::TDelayedExecutor::MakeDelayed(TDuration::MilliSeconds(5)).BlockingGet()
            .ThrowOnError();
        UNIT_ASSERT(!read.IsSet());
        f.Channel->Push({TSharedRef::FromString(TString("payload"))});
        UNIT_ASSERT_VALUES_EQUAL(read.WithTimeout(TDuration::Seconds(3)).BlockingGet().ValueOrThrow().ToStringBuf(), "payload");
        UNIT_ASSERT_VALUES_EQUAL(f.Channel->Ids.size(), 1);
    }

    Y_UNIT_TEST(FirstAttachmentErrorWinsOverLateCancellationOrTimeout) {
        for (bool timeoutFirst : {true, false}) {
            TFixture f;
            auto read = ReadUntil(f, EStage::Payload);
            auto timeout = [&] { f.Channel->ResponseStream->Abort(TError(NYT::EErrorCode::Timeout, "attachment timeout")); };
            if (timeoutFirst) {
                timeout();
                UNIT_ASSERT_VALUES_EQUAL(f.Channel->Control->CancelCount.load(), 1);
            }
            f.Channel->Handler->HandleError(TError(NYT::EErrorCode::Canceled, "Invoke canceled"));
            auto result = read.WithTimeout(TDuration::Seconds(3)).BlockingGet();
            UNIT_ASSERT(read.IsSet());
            if (!timeoutFirst) {
                timeout();
            }
            UNIT_ASSERT(result.GetCode() == (timeoutFirst ? NYT::EErrorCode::Timeout : NYT::EErrorCode::Canceled));
            UNIT_ASSERT_VALUES_EQUAL(f.Context.CanRetry(0, result), timeoutFirst);
        }
    }

    Y_UNIT_TEST(StopReleasesCompletedAttemptBeforeReaderDestruction) {
        TFixture f;
        auto read = f.Context.Read(f.Context.Start(0));
        f.Channel->Push({MakeMetadata(), TSharedRef::FromString(TString("payload"))});
        f.Channel->Handler->HandleStreamingFeedback({1});
        read.WithTimeout(TDuration::Seconds(3)).BlockingGet()
            .ThrowOnError();
        std::weak_ptr attempt = f.Context.Inputs.front().Attempt;
        UNIT_ASSERT(!attempt.expired());
        UNIT_ASSERT(f.Context.Stop());
        f.Context.Cancel();
        UNIT_ASSERT(attempt.expired());
    }

    Y_UNIT_TEST(StopCancelsPendingStagesEvenWithoutTransportReply) {
        for (auto stage : {EStage::Handshake, EStage::Metadata, EStage::Payload, EStage::FinalStatus}) {
            TFixture f;
            auto first = ReadUntil(f, stage);
            UNIT_ASSERT(f.Context.Stop());
            f.Context.Cancel();
            UNIT_ASSERT(first.WithTimeout(TDuration::Seconds(5)).BlockingGet().GetCode() == NYT::EErrorCode::Canceled);
            UNIT_ASSERT_VALUES_EQUAL(f.Channel->Control->CancelCount.load(), 1);
            UNIT_ASSERT_VALUES_EQUAL(f.Channel->Ids.size(), 1);
        }
    }

    Y_UNIT_TEST(BlockEnvelopeIsValidatedBeforeEof) {
        const auto parse = [] (const TSharedRef& block) {
            ParseRpcBlock(block, /*arrow*/ true);
        };
        const auto isProtocolError = [] (const NYT::TErrorException& error) {
            return error.Error().GetCode() == NRpc::EErrorCode::ProtocolError;
        };
        UNIT_ASSERT_EXCEPTION_SATISFIES(parse(TSharedRef::MakeEmpty()), NYT::TErrorException, isProtocolError);

        NReadProto::TRowsetDescriptor descriptor;
        descriptor.set_wire_format_version(NProxy::CurrentWireFormatVersion);
        descriptor.set_rowset_kind(NReadProto::RK_UNVERSIONED);
        descriptor.set_rowset_format(NReadProto::RF_FORMAT);
        NReadProto::TRowsetStatistics stats;
        const auto envelope = [&] { return std::get<0>(NProxy::SerializeRowStreamBlockEnvelope(0, descriptor, &stats)); };
        UNIT_ASSERT_EXCEPTION_SATISFIES(parse(envelope()), NYT::TErrorException, isProtocolError);
        stats.set_total_row_count(0);
        stats.mutable_data_statistics();
        UNIT_ASSERT(ParseRpcBlock(envelope(), /*arrow*/ false).Payload.Empty());
        UNIT_ASSERT(ParseRpcBlock(envelope(), /*arrow*/ true).Format == NReadProto::RF_FORMAT);
        descriptor.set_rowset_format(NReadProto::RF_ARROW);
        UNIT_ASSERT(ParseRpcBlock(envelope(), /*arrow*/ true).Format == NReadProto::RF_ARROW);
        UNIT_ASSERT_EXCEPTION_SATISFIES(ParseRpcBlock(envelope(), /*arrow*/ false), NYT::TErrorException, isProtocolError);
        descriptor.set_rowset_kind(NReadProto::RK_VERSIONED);
        UNIT_ASSERT_EXCEPTION_SATISFIES(parse(envelope()), NYT::TErrorException, isProtocolError);
        descriptor.set_rowset_kind(NReadProto::RK_UNVERSIONED);
        descriptor.set_wire_format_version(NProxy::CurrentWireFormatVersion + 1);
        UNIT_ASSERT_EXCEPTION_SATISFIES(parse(envelope()), NYT::TErrorException, isProtocolError);
    }
}

} // namespace NYql::NDqs
