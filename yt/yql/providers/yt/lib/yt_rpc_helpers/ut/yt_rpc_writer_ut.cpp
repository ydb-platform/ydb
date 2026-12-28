#include <yt/cpp/mapreduce/interface/raw_io_interface/io.h>

#include <yt/yql/providers/yt/lib/yt_rpc_helpers/dq_writer_options.h>
#include <yt/yql/providers/yt/lib/yt_rpc_helpers/yt_rpc_writer_test_support.h>

#include <yt/yt/client/api/rpc_proxy/client_impl.h>
#include <yt/yt/client/api/rpc_proxy/config.h>
#include <yt/yt/client/api/rpc_proxy/connection.h>
#include <yt/yt/client/api/rpc_proxy/row_stream.h>

#include <yt/yt/core/actions/bind.h>

#include <yt/yt/core/concurrency/delayed_executor.h>

#include <yt/yt/core/misc/error.h>

#include <library/cpp/testing/unittest/registar.h>

#include <library/cpp/yson/node/node_io.h>

#include <util/generic/hash.h>
#include <util/generic/scope.h>
#include <util/generic/size_literals.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>
#include <util/generic/yexception.h>

#include <memory>
#include <stdexcept>

namespace NYql::NDqs {
    namespace {

        struct TStreamState {
            int Writes = 0;
            int Closes = 0;
            int Destructions = 0;
            NYT::TError WriteError;
            NYT::TFuture<void> CloseResult = NYT::OKFuture;
            TVector<NYT::TSharedRef> Blocks;
        };

        class TControlledStream: public NYT::NConcurrency::IAsyncZeroCopyOutputStream {
        public:
            explicit TControlledStream(std::shared_ptr<TStreamState> state)
                : State_(std::move(state))
            {
            }

            ~TControlledStream() override {
                ++State_->Destructions;
            }

            NYT::TFuture<void> Write(const NYT::TSharedRef& data) override {
                ++State_->Writes;
                if (State_->WriteError.IsOK()) {
                    State_->Blocks.push_back(data);
                }
                return NYT::MakeFuture<void>(State_->WriteError);
            }

            NYT::TFuture<void> Close() override {
                ++State_->Closes;
                return State_->CloseResult;
            }

        private:
            const std::shared_ptr<TStreamState> State_;
        };

        NYT::TRawTableWriterPtr CreateWriter(
            const std::shared_ptr<TStreamState>& state,
            TDuration closeTimeout = DQ_RPC_WRITER_CLOSE_TIMEOUT)
        {
            return NTesting::CreateRpcTableWriterWithStreamFactory(
                [state] () -> NYT::NConcurrency::IAsyncZeroCopyOutputStreamPtr {
                    return NYT::New<TControlledStream>(state);
                },
                closeTimeout);
        }

        class TOpenFailure final: public std::runtime_error {
        public:
            TOpenFailure()
                : std::runtime_error("original open failure")
            {
            }
        };

    } // namespace

    Y_UNIT_TEST_SUITE(TRpcWriterRequests) {
        Y_UNIT_TEST(WriteTimeouts) {
            auto config = NYT::New<NYT::NApi::NRpcProxy::TConnectionConfig>();
            config->ClusterUrl = "test-cluster";
            config->EnableProxyDiscovery = false;
            config->ProxyUnixDomainSocket = "/unused/rpc.sock";
            auto connection = NYT::NApi::NRpcProxy::CreateConnection(config);
            auto client = NYT::DynamicPointerCast<NYT::NApi::NRpcProxy::TClient>(connection->CreateClient({}));
            struct TCase {
                TMaybe<TDuration> Timeout;
                TDuration EffectiveTimeout;
                TDuration FullResultClient;
            };
            const auto shortTimeout = TDuration::MilliSeconds(1250);
            const auto twoMinutes = TDuration::Seconds(120);
            const TCase cases[] = {
                {Nothing(), twoMinutes, twoMinutes},
                {TDuration::Zero(), TDuration::Zero(), TDuration::Zero()},
                {shortTimeout, shortTimeout, shortTimeout},
                {twoMinutes, twoMinutes, twoMinutes},
                {TDuration::Seconds(600), TDuration::Seconds(600), twoMinutes},
                {TDuration::Hours(1), TDuration::Hours(1), twoMinutes},
            };
            for (const auto& test : cases) {
                const auto serialized = NYT::NodeToYsonString(MakeDqWriterOptions(/*useRpcWriter*/ true, test.Timeout));
                for (bool fullResult : {false, true}) {
                    const auto options = fullResult
                        ? NDetail::GetFullResultWriterOptions(NYT::TNode()("writer_options", serialized))
                        : ParseDqWriterOptions(serialized);
                    const auto request = NDetail::CreateRpcWriteTableRequest(*client, options);
                    const auto expected = fullResult ? test.FullResultClient : test.EffectiveTimeout;
                    UNIT_ASSERT_VALUES_EQUAL(request->GetTimeout().value(), TDuration::Hours(24));
                    UNIT_ASSERT_VALUES_EQUAL(request->ClientAttachmentsStreamingParameters().ReadTimeout.value(), expected);
                    UNIT_ASSERT_VALUES_EQUAL(request->ClientAttachmentsStreamingParameters().WriteTimeout.value(), expected);
                    UNIT_ASSERT_VALUES_EQUAL(request->ServerAttachmentsStreamingParameters().ReadTimeout.value(), test.EffectiveTimeout);
                    UNIT_ASSERT_VALUES_EQUAL(request->ServerAttachmentsStreamingParameters().WriteTimeout.value(), TDuration::Seconds(300));
                }
            }
        }
    }

    Y_UNIT_TEST_SUITE(TRpcWriterCredentials) {
        Y_UNIT_TEST(ExplicitTokenWinsWithoutReadingDefault) {
            const auto unexpectedDefault = []() -> TString {
                UNIT_FAIL("Default token must not be read when the query supplies a non-empty token");
                return {};
            };

            const auto options = NDetail::MakeRpcWriterClientOptions("query-token", unexpectedDefault);
            UNIT_ASSERT(options.Token.has_value());
            UNIT_ASSERT_VALUES_EQUAL(*options.Token, "query-token");
        }

        Y_UNIT_TEST(MissingAndEmptySecureParamUseDefaultOnlyWhenAvailable) {
            const THashMap<TString, TString> secureParamsCases[] = {{}, {{"credential", ""}}};
            for (const auto& secureParams : secureParamsCases) {
                const auto queryToken = secureParams.Value("credential", "");
                const auto options = NDetail::MakeRpcWriterClientOptions(queryToken, [] { return TString("default-token"); });
                UNIT_ASSERT(options.Token.has_value());
                UNIT_ASSERT_VALUES_EQUAL(*options.Token, "default-token");
                const auto noCredentials = NDetail::MakeRpcWriterClientOptions(queryToken, [] { return TString{}; });
                UNIT_ASSERT(!noCredentials.Token.has_value());
            }
        }
    } // Y_UNIT_TEST_SUITE(TRpcWriterCredentials)

    Y_UNIT_TEST_SUITE(TRpcWriterLifecycle) {
        Y_UNIT_TEST(SuccessfulCloseIsNotRepeated) {
            auto state = std::make_shared<TStreamState>();
            auto writer = CreateWriter(state);
            const auto emptyBufferMemoryUsage = writer->GetBufferMemoryUsage();
            writer->Write("row");
            writer->NotifyRowEnd();

            UNIT_ASSERT_NO_EXCEPTION(writer->Finish());
            UNIT_ASSERT_VALUES_EQUAL(writer->GetBufferMemoryUsage(), emptyBufferMemoryUsage);
            UNIT_ASSERT_NO_EXCEPTION(writer->Finish());
            UNIT_ASSERT_NO_EXCEPTION(writer->Abort());
            writer.Reset();

            UNIT_ASSERT_VALUES_EQUAL(state->Writes, 1);
            UNIT_ASSERT_VALUES_EQUAL(state->Closes, 1);
            UNIT_ASSERT_VALUES_EQUAL(state->Destructions, 1);

            NYT::NApi::NRpcProxy::NProto::TRowsetDescriptor descriptor;
            auto payload = NYT::NApi::NRpcProxy::DeserializeRowStreamBlockEnvelope(
                state->Blocks.front(), &descriptor, nullptr);
            UNIT_ASSERT_VALUES_EQUAL(descriptor.wire_format_version(), NYT::NApi::NRpcProxy::CurrentWireFormatVersion);
            UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(descriptor.rowset_kind()),
                                     static_cast<int>(NYT::NApi::NRpcProxy::NProto::RK_UNVERSIONED));
            UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(descriptor.rowset_format()),
                                     static_cast<int>(NYT::NApi::NRpcProxy::NProto::RF_FORMAT));
            UNIT_ASSERT_VALUES_EQUAL(TStringBuf(payload.Begin(), payload.Size()), "row");
        }

        Y_UNIT_TEST(FlushKeepsPartialRowUntilItsBoundary) {
            auto state = std::make_shared<TStreamState>();
            auto writer = CreateWriter(state);
            writer->Write("first");
            writer->NotifyRowEnd();
            writer->Write("part");

            writer->Flush();
            writer->Flush();
            UNIT_ASSERT_VALUES_EQUAL(state->Writes, 1);
            UNIT_ASSERT_VALUES_EQUAL(state->Closes, 0);

            writer->Write("ial");
            writer->NotifyRowEnd();
            writer->Finish();
            UNIT_ASSERT_VALUES_EQUAL(state->Writes, 2);
            UNIT_ASSERT_VALUES_EQUAL(state->Closes, 1);
            UNIT_ASSERT_VALUES_EQUAL(state->Blocks.size(), 2);

            NYT::NApi::NRpcProxy::NProto::TRowsetDescriptor descriptor;
            const auto first = NYT::NApi::NRpcProxy::DeserializeRowStreamBlockEnvelope(
                state->Blocks[0], &descriptor, nullptr);
            const auto second = NYT::NApi::NRpcProxy::DeserializeRowStreamBlockEnvelope(
                state->Blocks[1], &descriptor, nullptr);
            UNIT_ASSERT_VALUES_EQUAL(TStringBuf(first.Begin(), first.Size()), "first");
            UNIT_ASSERT_VALUES_EQUAL(TStringBuf(second.Begin(), second.Size()), "partial");
        }

        Y_UNIT_TEST(TerminalWritersRejectFurtherWrites) {
            for (bool finish : {false, true}) {
                auto state = std::make_shared<TStreamState>();
                auto writer = CreateWriter(state);
                if (finish) {
                    writer->Finish();
                } else {
                    writer->Abort();
                    UNIT_ASSERT_EXCEPTION_CONTAINS(writer->Finish(), yexception, "writer is closed");
                }

                UNIT_ASSERT_EXCEPTION_CONTAINS(writer->Write("row"), yexception, "writer is closed");
                UNIT_ASSERT_EXCEPTION_CONTAINS(writer->NotifyRowEnd(), yexception, "writer is closed");
                UNIT_ASSERT_EXCEPTION_CONTAINS(writer->Flush(), yexception, "writer is closed");
                UNIT_ASSERT_VALUES_EQUAL(state->Writes, 0);
                UNIT_ASSERT_VALUES_EQUAL(state->Closes, finish ? 1 : 0);
            }
        }

        Y_UNIT_TEST(EmptyStreamStillClosesSuccessfully) {
            auto state = std::make_shared<TStreamState>();
            auto writer = CreateWriter(state);

            UNIT_ASSERT_NO_EXCEPTION(writer->Finish());
            writer.Reset();

            UNIT_ASSERT_VALUES_EQUAL(state->Writes, 0);
            UNIT_ASSERT_VALUES_EQUAL(state->Closes, 1);
        }

        Y_UNIT_TEST(OpenFailurePreservesExceptionTypeAndMessage) {
            UNIT_ASSERT_EXCEPTION_CONTAINS(
                NTesting::CreateRpcTableWriterWithStreamFactory(
                    []() -> NYT::NConcurrency::IAsyncZeroCopyOutputStreamPtr {
                        throw TOpenFailure();
                    }),
                TOpenFailure,
                "original open failure");
        }

        Y_UNIT_TEST(NullStreamIsAnOpenFailure) {
            UNIT_ASSERT_EXCEPTION_CONTAINS(
                NTesting::CreateRpcTableWriterWithStreamFactory(
                    []() -> NYT::NConcurrency::IAsyncZeroCopyOutputStreamPtr {
                        return {};
                    }),
                yexception,
                "returned no stream");
        }

        Y_UNIT_TEST(WriteFailurePreservesOriginalErrorAndReleasesStream) {
            auto state = std::make_shared<TStreamState>();
            state->WriteError = NYT::TError(NYT::TErrorCode{150001}, "original write failure");
            auto writer = CreateWriter(state);
            const auto emptyBufferMemoryUsage = writer->GetBufferMemoryUsage();
            writer->Write(TString(1_MB, 'x'));
            writer->NotifyRowEnd();
            UNIT_ASSERT(writer->GetBufferMemoryUsage() >= 1_MB);

            try {
                writer->Flush();
                UNIT_FAIL("Write should have failed");
            } catch (const NYT::TErrorException& error) {
                UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(error.Error().GetCode()), 150001);
                UNIT_ASSERT_STRING_CONTAINS(error.what(), "original write failure");
            }
            UNIT_ASSERT_EXCEPTION_CONTAINS(writer->Finish(), NYT::TErrorException, "original write failure");
            UNIT_ASSERT_VALUES_EQUAL(writer->GetBufferMemoryUsage(), emptyBufferMemoryUsage);
            UNIT_ASSERT_NO_EXCEPTION(writer->Abort());
            writer.Reset();

            UNIT_ASSERT_VALUES_EQUAL(state->Writes, 1);
            UNIT_ASSERT_VALUES_EQUAL(state->Closes, 0);
            UNIT_ASSERT_VALUES_EQUAL(state->Destructions, 1);
        }

        Y_UNIT_TEST(CloseTimeoutCancelsAndReleasesStreamWithoutReplay) {
            auto state = std::make_shared<TStreamState>();
            auto close = NYT::NewPromise<void>();
            auto canceled = NYT::NewPromise<void>();
            close.OnCanceled(BIND([canceled] (const NYT::TError& /*error*/) {
                canceled.TrySet();
            }));
            state->CloseResult = close.ToFuture();
            auto writer = CreateWriter(state, /*closeTimeout*/ TDuration::Zero());
            writer->Write("row");
            writer->NotifyRowEnd();

            // Bound the mock close independently of the writer's timeout.
            const auto watchdog = NYT::NConcurrency::TDelayedExecutor::Submit(
                BIND_NO_PROPAGATE([close] (bool /*aborted*/) {
                    close.TrySet(NYT::TError("Mock close watchdog fired"));
                }),
                TDuration::Seconds(5));
            Y_DEFER {
                NYT::NConcurrency::TDelayedExecutor::Cancel(watchdog);
            };

            try {
                writer->Finish();
                UNIT_FAIL("Expected a close timeout");
            } catch (const NYT::TErrorException& error) {
                UNIT_ASSERT_C(error.Error().GetCode() == NYT::EErrorCode::Timeout, error.what());
                UNIT_ASSERT_VALUES_EQUAL(error.Error().GetMessage(), "RPC table writer close timed out");
            }
            UNIT_ASSERT(canceled.ToFuture().BlockingWait(TDuration::Seconds(5)));
            UNIT_ASSERT_VALUES_EQUAL(state->Destructions, 1);
            UNIT_ASSERT_EXCEPTION_CONTAINS(writer->Finish(), NYT::TErrorException, "RPC table writer close timed out");
            UNIT_ASSERT_VALUES_EQUAL(state->Writes, 1);
            UNIT_ASSERT_VALUES_EQUAL(state->Closes, 1);
            writer.Reset();
            close.TrySet();
        }

        Y_UNIT_TEST(CloseFailurePreservesOriginalErrorWithoutReplay) {
            auto state = std::make_shared<TStreamState>();
            state->CloseResult = NYT::MakeFuture<void>(NYT::TError(NYT::TErrorCode{150002}, "original close failure"));
            auto writer = CreateWriter(state);
            const auto emptyBufferMemoryUsage = writer->GetBufferMemoryUsage();
            writer->Write(TString(1_MB, 'x'));
            writer->NotifyRowEnd();
            UNIT_ASSERT(writer->GetBufferMemoryUsage() >= 1_MB);

            try {
                writer->Finish();
                UNIT_FAIL("Close should have failed");
            } catch (const NYT::TErrorException& error) {
                UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(error.Error().GetCode()), 150002);
                UNIT_ASSERT_VALUES_EQUAL(error.Error().GetMessage(), "original close failure");
            }
            UNIT_ASSERT_EXCEPTION_CONTAINS(writer->Finish(), NYT::TErrorException, "original close failure");
            UNIT_ASSERT_VALUES_EQUAL(writer->GetBufferMemoryUsage(), emptyBufferMemoryUsage);
            writer.Reset();

            UNIT_ASSERT_VALUES_EQUAL(state->Writes, 1);
            UNIT_ASSERT_VALUES_EQUAL(state->Closes, 1);
            UNIT_ASSERT_VALUES_EQUAL(state->Destructions, 1);
        }

        Y_UNIT_TEST(ExplicitAbortAndDestructorNeverClose) {
            for (bool explicitAbort : {false, true}) {
                auto state = std::make_shared<TStreamState>();
                auto writer = CreateWriter(state);
                writer->Write("unflushed row");
                if (explicitAbort) {
                    UNIT_ASSERT_NO_EXCEPTION(writer->Abort());
                    UNIT_ASSERT_NO_EXCEPTION(writer->Abort());
                }
                writer.Reset();

                UNIT_ASSERT_VALUES_EQUAL(state->Writes, 0);
                UNIT_ASSERT_VALUES_EQUAL(state->Closes, 0);
                UNIT_ASSERT_VALUES_EQUAL(state->Destructions, 1);
            }
        }

        Y_UNIT_TEST(IncompleteRowAbortsWithoutWriting) {
            auto state = std::make_shared<TStreamState>();
            auto writer = CreateWriter(state);
            const auto emptyBufferMemoryUsage = writer->GetBufferMemoryUsage();
            writer->Write(TString(1_MB, 'x'));
            UNIT_ASSERT(writer->GetBufferMemoryUsage() >= 1_MB);

            UNIT_ASSERT_EXCEPTION_CONTAINS(writer->Finish(), yexception, "incomplete row");
            UNIT_ASSERT_VALUES_EQUAL(writer->GetBufferMemoryUsage(), emptyBufferMemoryUsage);
            writer.Reset();
            UNIT_ASSERT_VALUES_EQUAL(state->Writes, 0);
            UNIT_ASSERT_VALUES_EQUAL(state->Closes, 0);
            UNIT_ASSERT_VALUES_EQUAL(state->Destructions, 1);
        }

        Y_UNIT_TEST(RowBoundaryFlushPreservesWriteError) {
            auto state = std::make_shared<TStreamState>();
            state->WriteError = NYT::TError("row-boundary write failure");
            auto writer = CreateWriter(state);
            writer->Write(TString(4_MB, 'x'));

            UNIT_ASSERT_EXCEPTION_CONTAINS(writer->NotifyRowEnd(), NYT::TErrorException, "row-boundary write failure");
            writer.Reset();
            UNIT_ASSERT_VALUES_EQUAL(state->Writes, 1);
            UNIT_ASSERT_VALUES_EQUAL(state->Closes, 0);
            UNIT_ASSERT_VALUES_EQUAL(state->Destructions, 1);
        }
    } // Y_UNIT_TEST_SUITE(TRpcWriterLifecycle)

    Y_UNIT_TEST_SUITE(TRpcWriterBufferLifetime) {
        Y_UNIT_TEST(AbortReleasesPartialRowBuffer) {
            auto state = std::make_shared<TStreamState>();
            auto writer = CreateWriter(state);
            const auto emptyBufferMemoryUsage = writer->GetBufferMemoryUsage();
            writer->Write(TString(5_MB, 'x'));
            UNIT_ASSERT(writer->GetBufferMemoryUsage() >= 5_MB);
            UNIT_ASSERT_VALUES_EQUAL(state->Writes, 0);

            writer->Abort();
            writer->Abort();

            UNIT_ASSERT_VALUES_EQUAL(writer->GetBufferMemoryUsage(), emptyBufferMemoryUsage);
            UNIT_ASSERT_VALUES_EQUAL(state->Writes, 0);
            UNIT_ASSERT_VALUES_EQUAL(state->Closes, 0);
            UNIT_ASSERT_VALUES_EQUAL(state->Destructions, 1);
        }

        Y_UNIT_TEST(FinishReleasesRawBufferWhilePayloadRemainsHeld) {
            auto state = std::make_shared<TStreamState>();
            auto writer = CreateWriter(state);
            const auto emptyBufferMemoryUsage = writer->GetBufferMemoryUsage();
            const TString row(5_MB, 'x');
            writer->Write(row);
            writer->NotifyRowEnd();
            UNIT_ASSERT_VALUES_EQUAL(state->Writes, 1);
            UNIT_ASSERT_VALUES_EQUAL(state->Blocks.size(), 1);
            UNIT_ASSERT(writer->GetBufferMemoryUsage() >= row.size());

            writer->Finish();
            writer->Finish();

            UNIT_ASSERT_VALUES_EQUAL(writer->GetBufferMemoryUsage(), emptyBufferMemoryUsage);
            UNIT_ASSERT_VALUES_EQUAL(state->Writes, 1);
            UNIT_ASSERT_VALUES_EQUAL(state->Closes, 1);
            writer.Reset();

            NYT::NApi::NRpcProxy::NProto::TRowsetDescriptor descriptor;
            const auto payload = NYT::NApi::NRpcProxy::DeserializeRowStreamBlockEnvelope(
                state->Blocks.front(), &descriptor, nullptr);
            UNIT_ASSERT(TStringBuf(payload.Begin(), payload.Size()) == TStringBuf(row));
        }

        Y_UNIT_TEST(AbortReleasesRawBufferWhilePayloadRemainsHeld) {
            auto state = std::make_shared<TStreamState>();
            auto writer = CreateWriter(state);
            const auto emptyBufferMemoryUsage = writer->GetBufferMemoryUsage();
            const TString row(5_MB, 'x');
            writer->Write(row);
            writer->NotifyRowEnd();
            writer->Write(TString(1_MB, 'y'));
            UNIT_ASSERT_VALUES_EQUAL(state->Writes, 1);
            UNIT_ASSERT_VALUES_EQUAL(state->Blocks.size(), 1);
            UNIT_ASSERT(writer->GetBufferMemoryUsage() >= row.size());

            writer->Abort();
            writer->Abort();

            UNIT_ASSERT_VALUES_EQUAL(writer->GetBufferMemoryUsage(), emptyBufferMemoryUsage);
            UNIT_ASSERT_VALUES_EQUAL(state->Writes, 1);
            UNIT_ASSERT_VALUES_EQUAL(state->Closes, 0);
            UNIT_ASSERT_VALUES_EQUAL(state->Destructions, 1);
            writer.Reset();

            NYT::NApi::NRpcProxy::NProto::TRowsetDescriptor descriptor;
            const auto payload = NYT::NApi::NRpcProxy::DeserializeRowStreamBlockEnvelope(
                state->Blocks.front(), &descriptor, nullptr);
            UNIT_ASSERT(TStringBuf(payload.Begin(), payload.Size()) == TStringBuf(row));
        }
    } // Y_UNIT_TEST_SUITE(TRpcWriterBufferLifetime)

} // namespace NYql::NDqs
