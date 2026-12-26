#include <ydb/public/lib/ydb_cli/commands/sqs_workload/consts.h>
#include <ydb/public/lib/ydb_cli/commands/sqs_workload/http_client.h>
#include <ydb/public/lib/ydb_cli/commands/sqs_workload/utils.h>
#include <ydb/public/lib/ydb_cli/commands/sqs_workload/sqs_workload_run_read.h>
#include <ydb/public/lib/ydb_cli/commands/sqs_workload/sqs_workload_run_write.h>
#include <ydb/public/lib/ydb_cli/commands/sqs_workload/sqs_workload_scenario.h>
#include <ydb/public/lib/ydb_cli/commands/ydb_service_topic.h>

#include <aws/core/http/standard/StandardHttpResponse.h>
#include <aws/sqs/model/DeleteMessageBatchRequest.h>
#include <aws/sqs/model/GetQueueUrlRequest.h>
#include <aws/sqs/model/ReceiveMessageRequest.h>
#include <aws/sqs/model/SendMessageBatchRequest.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/stream/str.h>
#include <util/string/split.h>

TVector<NYdb::NTopic::ECodec> NYdb::NConsoleClient::InitAllowedCodecs() {
    return {
        NYdb::NTopic::ECodec::RAW,
        NYdb::NTopic::ECodec::ZSTD,
        NYdb::NTopic::ECodec::GZIP,
    };
}

namespace NYdb::NConsoleClient {

    namespace {

        class TAwsSdkGuard {
        public:
            TAwsSdkGuard() {
                Aws::InitAPI(Options);
            }

            ~TAwsSdkGuard() {
                Aws::ShutdownAPI(Options);
            }

        private:
            Aws::SDKOptions Options;
        };

        // Keep the AWS request construction and SQS response parsing on the real code path.
        class TQueueTransport final : public Aws::Http::HttpClient {
        public:
            std::shared_ptr<Aws::Http::HttpResponse> MakeRequest(
                const std::shared_ptr<Aws::Http::HttpRequest>& request,
                Aws::Utils::RateLimits::RateLimiterInterface*,
                Aws::Utils::RateLimits::RateLimiterInterface*) const override {
                UNIT_ASSERT(request->GetMethod() == Aws::Http::HttpMethod::HTTP_POST);
                UNIT_ASSERT_VALUES_EQUAL(request->GetContentType(), "application/x-amz-json-1.1");
                ++Calls;
                Headers = request->GetHeaders();
                Body = Aws::Utils::Json::JsonValue(*request->GetContentBody());
                UNIT_ASSERT_C(Body.WasParseSuccessful(), Body.GetErrorMessage());
                auto response = std::make_shared<Aws::Http::Standard::StandardHttpResponse>(request);
                response->SetResponseCode(Code);
                response->AddHeader("x-amzn-requestid", "queue-request");
                if (NetworkError) {
                    response->SetClientErrorType(Aws::Client::CoreErrors::NETWORK_CONNECTION);
                    response->SetClientErrorMessage("Connection reset");
                }
                response->GetResponseBody() << Reply;
                return response;
            }

            mutable size_t Calls = 0;
            mutable Aws::Http::HeaderValueCollection Headers;
            mutable Aws::Utils::Json::JsonValue Body;
            Aws::Http::HttpResponseCode Code = Aws::Http::HttpResponseCode::OK;
            Aws::String Reply;
            bool NetworkError = false;
        };

        class TQueueHttpFactory final : public TMeasuringHttpClientFactory {
        public:
            TQueueHttpFactory()
                : TMeasuringHttpClientFactory(nullptr)
            {}

            std::shared_ptr<Aws::Http::HttpClient> CreateHttpClient(const Aws::Client::ClientConfiguration&) const override {
                return Transport;
            }

            std::shared_ptr<TQueueTransport> Transport = std::make_shared<TQueueTransport>();
        };

        std::shared_ptr<TQueueTransport> InitQueueTransport() {
            auto factory = std::make_shared<TQueueHttpFactory>();
            Aws::Http::SetHttpClientFactory(factory);
            Aws::Http::InitHttp();
            return factory->Transport;
        }

        template <typename TCommand>
        void AssertAwsSdkLogOptionIsRegistered() {
            char arg0[] = "command";
            char* argv[] = {arg0};
            TClientCommand::TConfig config(Y_ARRAY_SIZE(argv), argv);
            TCommand command;

            command.PrepareOptions(config, false);

            const auto* option = command.Opts.GetOpts().FindLongOption("aws-sdk-log");
            UNIT_ASSERT(option);
            UNIT_ASSERT(option->GetHasArg() == NLastGetopt::NO_ARGUMENT);
        }

        TVector<TString> ReadTimestampedStatsRow(const TString& output, size_t columns) {
            const auto lines = StringSplitter(output).Split('\n').SkipEmpty().ToList<TStringBuf>();
            UNIT_ASSERT_VALUES_EQUAL(lines.size(), 3);
            UNIT_ASSERT(lines.front().EndsWith("Timestamp"));
            const auto row = StringSplitter(lines.back()).Split(' ').SkipEmpty().ToList<TString>();
            UNIT_ASSERT_VALUES_EQUAL(row.size(), columns);
            TInstant timestamp;
            UNIT_ASSERT(TInstant::TryParseIso8601(row.back(), timestamp));
            return row;
        }

        TClientCommand::TConfig MakeEmptyConfig() {
            static char arg0[] = "command";
            static char* argv[] = {arg0};
            return TClientCommand::TConfig(Y_ARRAY_SIZE(argv), argv);
        }

    } // namespace

    Y_UNIT_TEST_SUITE(SqsWorkloadScenario) {
        Y_UNIT_TEST(AwsSdkLogIsOffByDefaultAndDebugWhenEnabled) {
            TSqsWorkloadScenario scenario;

            UNIT_ASSERT_EQUAL(
                scenario.GetAwsSdkLogLevel(),
                Aws::Utils::Logging::LogLevel::Off);

            scenario.AwsSdkLog = true;

            UNIT_ASSERT_EQUAL(
                scenario.GetAwsSdkLogLevel(),
                Aws::Utils::Logging::LogLevel::Debug);
        }

        Y_UNIT_TEST(InitAwsSdkAppliesLogLevel) {
            {
                TSqsWorkloadScenario scenario;
                scenario.AwsSdkLog = false;
                scenario.InitAwsSdk();
                scenario.DestroyAwsSdk();
            }

            {
                TSqsWorkloadScenario scenario;
                scenario.AwsSdkLog = true;
                scenario.InitAwsSdk();
                scenario.DestroyAwsSdk();
            }
        }

        Y_UNIT_TEST(SqsClientConfigurationUsesScenarioSettings) {
            TAwsSdkGuard awsSdk;
            TSqsWorkloadScenario scenario;
            scenario.Endpoint = "localhost:8771";
            scenario.RequestTimeoutMs = 2500;
            scenario.WorkersCount = 3;
            scenario.AwsRegion = "ru-central1";

            const auto clientConfiguration = scenario.CreateSqsClientConfiguration();

            UNIT_ASSERT_VALUES_EQUAL(clientConfiguration.endpointOverride, "localhost:8771");
            UNIT_ASSERT(clientConfiguration.scheme == Aws::Http::Scheme::HTTP);
            UNIT_ASSERT_VALUES_EQUAL(clientConfiguration.httpRequestTimeoutMs, 2500);
            UNIT_ASSERT(clientConfiguration.disableExpectHeader);
            UNIT_ASSERT_VALUES_EQUAL(clientConfiguration.maxConnections, 12);
            UNIT_ASSERT(clientConfiguration.executor);
            UNIT_ASSERT_VALUES_EQUAL(clientConfiguration.region, "ru-central1");
        }

        Y_UNIT_TEST(SqsClientConfigurationKeepsDefaultRegionWhenUnset) {
            TAwsSdkGuard awsSdk;
            TSqsWorkloadScenario scenario;
            scenario.Endpoint = "localhost:8771";
            scenario.RequestTimeoutMs = 2000;
            scenario.WorkersCount = 1;

            const auto defaultRegion = Aws::Client::ClientConfiguration().region;
            const auto clientConfiguration = scenario.CreateSqsClientConfiguration();

            UNIT_ASSERT(clientConfiguration.disableExpectHeader);
            UNIT_ASSERT_VALUES_EQUAL(clientConfiguration.region, defaultRegion);
        }

        Y_UNIT_TEST(RequestSlotRechecksDeadlineAndErrorAfterWaiting) {
            const auto check = [](ui32 elapsedMs, bool failed, bool shouldStart) {
                auto now = TInstant::Seconds(10);
                const auto endTime = now + TDuration::Seconds(1);
                std::atomic_bool error = false;
                size_t startedCount = 2;
                const bool started = TryStartSqsRequestLocked(startedCount, /*workersCount=*/1, error, endTime,
                    [&](TDuration timeout) {
                        UNIT_ASSERT_VALUES_EQUAL(timeout, TDuration::Seconds(1));
                        --startedCount;
                        now += TDuration::MilliSeconds(elapsedMs);
                        error = failed;
                    }, [&] { return now; });

                UNIT_ASSERT_VALUES_EQUAL(started, shouldStart);
                UNIT_ASSERT_VALUES_EQUAL(startedCount, shouldStart ? 2 : 1);
            };

            check(1200, false, false);
            check(1000, false, false);
            check(500, true, false);
            check(500, false, true);
        }

        Y_UNIT_TEST(InitStatsCollectorCreatesCollector) {
            TSqsWorkloadScenario scenario;
            scenario.Quiet = true;
            scenario.PrintTimestamp = false;
            scenario.WindowSec = TDuration::Seconds(1);
            scenario.TotalSec = TDuration::Seconds(1);
            scenario.Percentile = 80.0;

            scenario.InitStatsCollector(/*writerCount=*/1, /*readerCount=*/1);

            UNIT_ASSERT(scenario.StatsCollector);
        }

        Y_UNIT_TEST(StatsIncludeRequestsCompletedAfterDeadline) {
            for (ui32 seconds : {0u, 1u, 2u}) {
                TStringStream output;
                TSqsWorkloadStatsCollector collector(1, 0, false, false, /*windowDurationSec=*/2,
                    seconds, /*warmupSec=*/0, 80.0, std::make_shared<std::atomic_bool>(false), output);
                collector.AddPushAsyncRequestTaskToQueueEvent({});

                const auto stop = TInstant::Seconds(10);
                collector.PrintWindowStatsLoop(stop - TDuration::Seconds(seconds), stop, [&](TInstant deadline) {
                    // Complete the request only when the collector waits for outstanding work.
                    UNIT_ASSERT(deadline == TInstant::Max());
                    collector.AddSentMessagesEvent({6 * 1024 * 1024, 6});
                    return true;
                });

                UNIT_ASSERT_VALUES_EQUAL(collector.GetTotalWriteMessages(), 6);
                const auto lines = StringSplitter(output.Str()).Split('\n').SkipEmpty().ToList<TStringBuf>();
                if (seconds == 0) {
                    UNIT_ASSERT_VALUES_EQUAL(lines.size(), 2);
                    continue;
                }
                UNIT_ASSERT_VALUES_EQUAL(lines.size(), 3); // Two header lines and exactly one window.
                const auto row = StringSplitter(lines.back()).Split(' ').SkipEmpty().ToList<TStringBuf>();
                UNIT_ASSERT_VALUES_EQUAL(row.size(), 7);
                UNIT_ASSERT_VALUES_EQUAL(row[0], "1");
                UNIT_ASSERT_VALUES_EQUAL(row[1], seconds == 1 ? "6" : "3");
                UNIT_ASSERT_VALUES_EQUAL(row[2], seconds == 1 ? "6.000" : "3.000");
                UNIT_ASSERT_VALUES_EQUAL(row[5], "6");
                UNIT_ASSERT_VALUES_EQUAL(row[6], "0");
            }
        }

        Y_UNIT_TEST(WriterReportsActualRateAcrossMissedWindows) {
            TStringStream output;
            TSqsWorkloadStatsCollector collector(1, 0, false, false, /*windowDurationSec=*/1,
                /*totalDurationSec=*/6, /*warmupSec=*/0, 80.0, std::make_shared<std::atomic_bool>(false), output);
            const auto start = TInstant::Seconds(10);
            auto now = start;
            // At 100 msg/s, sample at 1 s, 5.25 s and the end of the run.
            const ui64 batches[] = {100, 425, 75};
            const TStringBuf windows[] = {"1", "5", "6"};
            size_t sample = 0;
            collector.PrintWindowStatsLoop(start, start + TDuration::Seconds(6), [&](TInstant deadline) {
                if (deadline == TInstant::Max()) {
                    return true;
                }
                UNIT_ASSERT(sample < Y_ARRAY_SIZE(batches));
                const auto messages = batches[sample++];
                collector.AddPushAsyncRequestTaskToQueueEvent({});
                collector.AddSentMessagesEvent({messages * 1024, messages});
                now += TDuration::MilliSeconds(messages * 10);
                return false;
            }, [&] { return now; });

            const auto lines = StringSplitter(output.Str()).Split('\n').SkipEmpty().ToList<TStringBuf>();
            UNIT_ASSERT_VALUES_EQUAL(lines.size(), 2 + Y_ARRAY_SIZE(windows));
            for (size_t i = 0; i < Y_ARRAY_SIZE(windows); ++i) {
                const auto row = StringSplitter(lines[i + 2]).Split(' ').SkipEmpty().ToList<TStringBuf>();
                UNIT_ASSERT_VALUES_EQUAL(row.size(), 7);
                UNIT_ASSERT_VALUES_EQUAL(row[0], windows[i]);
                UNIT_ASSERT_VALUES_EQUAL(row[1], "100");
            }
            UNIT_ASSERT_VALUES_EQUAL(collector.GetTotalWriteMessages(), 600);
        }

        Y_UNIT_TEST(QuietWriterReportsTotalsExcludingWarmup) {
            TStringStream output;
            TSqsWorkloadStatsCollector collector(1, 0, /*quiet=*/true, /*printTimestamp=*/true,
                /*windowDurationSec=*/5, /*totalDurationSec=*/3, /*warmupSec=*/1,
                80.0, std::make_shared<std::atomic_bool>(false), output);
            collector.AddPushAsyncRequestTaskToQueueEvent({});
            collector.AddSentMessagesEvent({6 * 1024 * 1024, 6});

            collector.PrintWindowStatsLoop(TInstant::Seconds(10), TInstant::Seconds(13), [](TInstant) { return true; });
            UNIT_ASSERT(output.Str().empty());
            collector.PrintTotalStats();

            const auto row = ReadTimestampedStatsRow(output.Str(), 8);
            UNIT_ASSERT_VALUES_EQUAL(row[0], "Total");
            UNIT_ASSERT_VALUES_EQUAL(row[1], "3");
            UNIT_ASSERT_VALUES_EQUAL(row[2], "3.000");
            UNIT_ASSERT_VALUES_EQUAL(row[5], "6");
        }

        Y_UNIT_TEST(ReaderReportsPartialWindowOnlyAfterSuccessfulCompletion) {
            for (bool failed : {false, true}) {
                TStringStream output;
                auto error = std::make_shared<std::atomic_bool>(false);
                TSqsWorkloadStatsCollector collector(0, 1, /*quiet=*/false, /*printTimestamp=*/true,
                    /*windowDurationSec=*/5, /*totalDurationSec=*/2, /*warmupSec=*/0, 80.0, error, output);
                TSqsWorkloadStats::GotMessageEvent batch{4 * 1024 * 1024, 10, 8};
                collector.AddGotMessageEvent(batch);

                collector.PrintWindowStatsLoop(TInstant::Seconds(10), TInstant::Seconds(12), [&](TInstant deadline) {
                    UNIT_ASSERT(deadline == TInstant::Max());
                    collector.AddDeletedMessagesEvent({6});
                    error->store(failed);
                    return true;
                });

                UNIT_ASSERT_VALUES_EQUAL(collector.GetTotalReadMessages(), 8);
                if (failed) {
                    // Drain previously received messages, but do not report a successful window.
                    const auto lines = StringSplitter(output.Str()).Split('\n').SkipEmpty().ToList<TStringBuf>();
                    UNIT_ASSERT_VALUES_EQUAL(lines.size(), 2);
                    continue;
                }
                const auto row = ReadTimestampedStatsRow(output.Str(), 15);
                UNIT_ASSERT_VALUES_EQUAL(row[0], "1");
                UNIT_ASSERT_VALUES_EQUAL(row[1], "4");
                UNIT_ASSERT_VALUES_EQUAL(row[2], "2.000");
                UNIT_ASSERT_VALUES_EQUAL(row[9], "6");
                UNIT_ASSERT_VALUES_EQUAL(row[10], "3");
            }
        }

        Y_UNIT_TEST(InitStatsCollectorUsesDefaultPrintTimestampAndPercentile) {
            TSqsWorkloadScenario scenario;
            scenario.Quiet = true;
            scenario.WindowSec = TDuration::Seconds(1);
            scenario.TotalSec = TDuration::Seconds(1);

            scenario.InitStatsCollector(/*writerCount=*/1, /*readerCount=*/1);

            UNIT_ASSERT(scenario.StatsCollector);
        }

        Y_UNIT_TEST(InitSqsClientUsesCreatedConfiguration) {
            TAwsSdkGuard awsSdk;
            TSqsWorkloadScenario scenario;
            scenario.Endpoint = "localhost:8771";
            scenario.RequestTimeoutMs = 2000;
            scenario.WorkersCount = 1;
            scenario.UseXmlAPI = true;
            scenario.Quiet = true;
            scenario.PrintTimestamp = false;
            scenario.WindowSec = TDuration::Seconds(1);
            scenario.TotalSec = TDuration::Seconds(1);
            scenario.Percentile = 80.0;
            scenario.InitStatsCollector(/*writerCount=*/0, /*readerCount=*/0);

            auto config = MakeEmptyConfig();
            scenario.InitSqsClient(config);

            UNIT_ASSERT(scenario.SqsClient);
            scenario.DestroySqsClient();
            UNIT_ASSERT(!scenario.SqsClient);
        }

        Y_UNIT_TEST(InitSqsClientJsonApiPath) {
            TAwsSdkGuard awsSdk;
            TSqsWorkloadScenario scenario;
            scenario.Endpoint = "localhost:8771";
            scenario.RequestTimeoutMs = 2000;
            scenario.WorkersCount = 1;
            scenario.UseXmlAPI = false;
            scenario.Quiet = true;
            scenario.PrintTimestamp = false;
            scenario.WindowSec = TDuration::Seconds(1);
            scenario.TotalSec = TDuration::Seconds(1);
            scenario.Percentile = 80.0;
            scenario.AwsAccessKeyId = "AKIA_TEST";
            scenario.AwsSecretKey = "secret";
            scenario.AwsRegion = "ru-central1";
            scenario.InitStatsCollector(/*writerCount=*/0, /*readerCount=*/0);

            auto config = MakeEmptyConfig();
            scenario.InitSqsClient(config);

            UNIT_ASSERT(scenario.SqsClient);
            scenario.DestroySqsClient();
        }

        Y_UNIT_TEST(JsonFifoBatchLifecycle) {
            using namespace Aws::SQS::Model;
            TAwsSdkGuard awsSdk;
            const auto transport = InitQueueTransport();
            auto& http = *transport;

            TSqsWorkloadScenario scenario;
            scenario.Endpoint = "http://localhost:8771";
            scenario.TotalSec = TDuration::Seconds(1);
            scenario.WindowSec = TDuration::Seconds(1);
            scenario.Quiet = true;
            scenario.ValidateMessagesOrder = true;
            scenario.AwsAccessKeyId = "test";
            scenario.AwsSecretKey = "test";
            scenario.InitStatsCollector(1, 1);
            auto config = MakeEmptyConfig();
            config.UseIamAuth = true;
            config.SecurityToken = "test-subject";
            scenario.InitSqsClient(config);

            http.Reply = R"({"QueueUrl":"http://localhost:8771/orders@billing"})";
            const auto url = scenario.GetQueueUrl("orders", "billing");
            UNIT_ASSERT_VALUES_EQUAL(url, "http://localhost:8771/orders@billing");
            UNIT_ASSERT_VALUES_EQUAL(http.Headers.at("x-amz-target"), "AmazonSQS.GetQueueUrl");
            UNIT_ASSERT_VALUES_EQUAL(http.Headers.at("x-yacloud-subjecttoken"), "test-subject");
            UNIT_ASSERT_VALUES_EQUAL(http.Body.View().GetString("QueueName"), "orders@billing");

            // The workload wrapper uses the start of each message for a millisecond timestamp.
            SendMessageBatchRequest send;
            send.SetQueueUrl(url.c_str());
            send.SetAdditionalCustomHeaderValue(AMZ_TARGET_HEADER, SQS_TARGET_SEND_MESSAGE_BATCH);
            SendMessageBatchRequestEntry order;
            order.WithId("first").WithMessageBody("0000000000000_paid")
                .WithMessageGroupId("shop").WithMessageDeduplicationId("order-1");
            order.AddMessageAttributes("currency", MessageAttributeValue().WithDataType("String").WithStringValue("USD"));
            const unsigned char invoice[] = {0, 0xff};
            order.AddMessageAttributes("invoice", MessageAttributeValue().WithDataType("Binary")
                .WithBinaryValue(Aws::Utils::ByteBuffer(invoice, sizeof(invoice))));
            order.AddMessageAttributes("labels", MessageAttributeValue().WithDataType("String")
                .AddStringListValues("online").AddStringListValues("paid"));
            order.AddMessageAttributes("attachments", MessageAttributeValue().WithDataType("Binary")
                .AddBinaryListValues(Aws::Utils::ByteBuffer(invoice, 1))
                .AddBinaryListValues(Aws::Utils::ByteBuffer(invoice, sizeof(invoice))));
            const auto trace = "Root=1-5759e988-bd862e3fe1be46a994272793;Sampled=1";
            order.AddMessageSystemAttributes(MessageSystemAttributeNameForSends::AWSTraceHeader,
                MessageSystemAttributeValue().WithDataType("String").WithStringValue(trace));
            send.AddEntries(order);
            send.AddEntries(SendMessageBatchRequestEntry().WithId("second").WithMessageBody("0000000000000_refund"));
            http.Reply = R"({
                "Successful":[{"Id":"first","MessageId":"m1","MD5OfMessageBody":"abc","SequenceNumber":"42"}],
                "Failed":[{"Id":"second","Code":"MissingParameter","Message":"Missing group","SenderFault":true}]
            })";
            const auto sent = scenario.SqsClient->SendMessageBatch(send);
            UNIT_ASSERT(sent.IsSuccess());
            UNIT_ASSERT_VALUES_EQUAL(http.Headers.at("x-amz-target"), "AmazonSQS.SendMessageBatch");
            UNIT_ASSERT_VALUES_EQUAL(http.Body.View().GetString("QueueUrl"), url.c_str());
            const auto entries = http.Body.View().GetArray("Entries");
            UNIT_ASSERT_VALUES_EQUAL(entries.GetLength(), 2);
            UNIT_ASSERT_VALUES_EQUAL(entries[0].GetString("MessageGroupId"), "shop");
            UNIT_ASSERT_VALUES_EQUAL(entries[0].GetString("MessageDeduplicationId"), "order-1");
            const auto attributes = entries[0].GetObject("MessageAttributes");
            UNIT_ASSERT_VALUES_EQUAL(attributes.GetObject("currency").GetString("StringValue"), "USD");
            UNIT_ASSERT_VALUES_EQUAL(attributes.GetObject("invoice").GetString("BinaryValue"), "AP8=");
            const auto labels = attributes.GetObject("labels").GetArray("StringListValues");
            UNIT_ASSERT_VALUES_EQUAL(labels.GetLength(), 2);
            UNIT_ASSERT_VALUES_EQUAL(labels[0].AsString(), "online");
            UNIT_ASSERT_VALUES_EQUAL(labels[1].AsString(), "paid");
            const auto attachments = attributes.GetObject("attachments").GetArray("BinaryListValues");
            UNIT_ASSERT_VALUES_EQUAL(attachments.GetLength(), 2);
            UNIT_ASSERT_VALUES_EQUAL(attachments[0].AsString(), "AA==");
            UNIT_ASSERT_VALUES_EQUAL(attachments[1].AsString(), "AP8=");
            const auto system = entries[0].GetObject("MessageSystemAttributes");
            UNIT_ASSERT_VALUES_EQUAL(system.GetObject("AWSTraceHeader").GetString("StringValue"), trace);
            UNIT_ASSERT_VALUES_EQUAL(entries[1].GetString("Id"), "second");
            UNIT_ASSERT(!entries[1].KeyExists("MessageGroupId"));
            const auto payload = entries[0].GetString("MessageBody");
            UNIT_ASSERT(ExtractSendTimestamp(payload) > 0);
            UNIT_ASSERT_VALUES_EQUAL(payload.substr(payload.find('_')), "_paid");
            UNIT_ASSERT_VALUES_EQUAL(sent.GetResult().GetSuccessful().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(sent.GetResult().GetSuccessful().front().GetId(), "first");
            UNIT_ASSERT_VALUES_EQUAL(sent.GetResult().GetSuccessful().front().GetSequenceNumber(), "42");
            UNIT_ASSERT_VALUES_EQUAL(sent.GetResult().GetFailed().size(), 1);
            const auto& rejected = sent.GetResult().GetFailed().front();
            UNIT_ASSERT_VALUES_EQUAL(rejected.GetId(), "second");
            UNIT_ASSERT_VALUES_EQUAL(rejected.GetCode(), "MissingParameter");
            UNIT_ASSERT(rejected.GetSenderFault());

            ReceiveMessageRequest receive;
            receive.SetAdditionalCustomHeaderValue(AMZ_TARGET_HEADER, SQS_TARGET_RECEIVE_MESSAGE);
            receive.WithQueueUrl(url.c_str()).WithMaxNumberOfMessages(5).WithVisibilityTimeout(30).WithWaitTimeSeconds(1);
            http.Reply = R"({"Messages":[{"MessageId":"m1","ReceiptHandle":"receipt-1","Body":")" + payload +
                R"(","MD5OfBody":"abc","MD5OfMessageAttributes":"def","Attributes":{"MessageGroupId":"shop"}}]})";
            const auto received = scenario.SqsClient->ReceiveMessage(receive);
            UNIT_ASSERT(received.IsSuccess());
            UNIT_ASSERT_VALUES_EQUAL(http.Headers.at("x-amz-target"), "AmazonSQS.ReceiveMessage");
            UNIT_ASSERT_VALUES_EQUAL(http.Body.View().GetInteger("MaxNumberOfMessages"), 5);
            UNIT_ASSERT_VALUES_EQUAL(http.Body.View().GetInteger("VisibilityTimeout"), 30);
            UNIT_ASSERT_VALUES_EQUAL(http.Body.View().GetInteger("WaitTimeSeconds"), 1);
            UNIT_ASSERT_VALUES_EQUAL(received.GetResult().GetMessages().size(), 1);
            const auto& message = received.GetResult().GetMessages().front();
            UNIT_ASSERT_VALUES_EQUAL(message.GetMessageId(), sent.GetResult().GetSuccessful().front().GetMessageId());
            UNIT_ASSERT_VALUES_EQUAL(message.GetBody(), payload);
            UNIT_ASSERT_VALUES_EQUAL(message.GetAttributes().at(MessageSystemAttributeName::MessageGroupId), "shop");

            DeleteMessageBatchRequest ack;
            ack.SetQueueUrl(url.c_str());
            ack.SetAdditionalCustomHeaderValue(AMZ_TARGET_HEADER, SQS_TARGET_DELETE_MESSAGE_BATCH);
            ack.AddEntries(DeleteMessageBatchRequestEntry().WithId(message.GetMessageId()).WithReceiptHandle(message.GetReceiptHandle()));
            // The same acknowledgement batch also contains a stale receipt from an earlier delivery.
            ack.AddEntries(DeleteMessageBatchRequestEntry().WithId("m0").WithReceiptHandle("expired"));
            http.Reply = R"({
                "Successful":[{"Id":"m1"}],
                "Failed":[{"Id":"m0","Code":"ReceiptHandleIsInvalid","Message":"Expired","SenderFault":true}]
            })";
            const auto deleted = scenario.SqsClient->DeleteMessageBatch(ack);
            UNIT_ASSERT(deleted.IsSuccess());
            UNIT_ASSERT_VALUES_EQUAL(http.Headers.at("x-amz-target"), "AmazonSQS.DeleteMessageBatch");
            const auto acknowledgements = http.Body.View().GetArray("Entries");
            UNIT_ASSERT_VALUES_EQUAL(acknowledgements.GetLength(), 2);
            UNIT_ASSERT_VALUES_EQUAL(acknowledgements[1].GetString("ReceiptHandle"), "expired");
            UNIT_ASSERT_VALUES_EQUAL(acknowledgements[0].GetString("Id"), "m1");
            UNIT_ASSERT_VALUES_EQUAL(acknowledgements[0].GetString("ReceiptHandle"), "receipt-1");
            UNIT_ASSERT_VALUES_EQUAL(deleted.GetResult().GetSuccessful().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(deleted.GetResult().GetSuccessful().front().GetId(), "m1");
            UNIT_ASSERT_VALUES_EQUAL(deleted.GetResult().GetFailed().size(), 1);
            const auto& expired = deleted.GetResult().GetFailed().front();
            UNIT_ASSERT_VALUES_EQUAL(expired.GetId(), "m0");
            UNIT_ASSERT_VALUES_EQUAL(expired.GetCode(), "ReceiptHandleIsInvalid");
            UNIT_ASSERT_VALUES_EQUAL(expired.GetMessage(), "Expired");
            UNIT_ASSERT(expired.GetSenderFault());

            http.Reply = "{}";
            const auto empty = scenario.SqsClient->ReceiveMessage(receive);
            UNIT_ASSERT(empty.IsSuccess() && empty.GetResult().GetMessages().empty());
            // Drain the collected events synchronously. An empty poll must not count as a delivery.
            const auto start = Now();
            scenario.StatsCollector->PrintWindowStatsLoop(start, start + scenario.TotalSec, [](TInstant) { return true; });
            UNIT_ASSERT_VALUES_EQUAL(scenario.StatsCollector->GetTotalReadMessages(), 1);

            http.Reply = R"({"Messages":[{"MessageId":"m0","ReceiptHandle":"receipt-0","Body":"1_old",
                "MD5OfBody":"abc","MD5OfMessageAttributes":"def","Attributes":{"MessageGroupId":"shop"}}]})";
            UNIT_ASSERT_EXCEPTION_CONTAINS(scenario.SqsClient->ReceiveMessage(receive), std::runtime_error, "out of order");
        }

        Y_UNIT_TEST(JsonClientRejectsProxyFailuresAndTruncatedReplies) {
            using namespace Aws::SQS::Model;
            using ECode = Aws::Http::HttpResponseCode;
            TAwsSdkGuard awsSdk;
            const auto http = InitQueueTransport();
            TSqsWorkloadScenario scenario;
            scenario.Endpoint = "http://localhost:8771";
            scenario.AwsAccessKeyId = "test";
            scenario.AwsSecretKey = "test";
            scenario.InitSqsClient(MakeEmptyConfig());
            const auto& client = *scenario.SqsClient;

            // Neither a gateway error nor a truncated HTTP 200 response is a successful empty batch.
            auto checkFailure = [&](auto call) {
                http->Code = ECode::SERVICE_UNAVAILABLE;
                http->Reply = R"({"message":"Unavailable"})";
                const auto unavailable = call();
                UNIT_ASSERT(!unavailable.IsSuccess());
                UNIT_ASSERT(unavailable.GetError().GetResponseCode() == ECode::SERVICE_UNAVAILABLE);
                UNIT_ASSERT_VALUES_EQUAL(unavailable.GetError().GetResponseHeaders().at("x-amzn-requestid"), "queue-request");

                http->Code = ECode::OK;
                http->Reply = R"({"Messages":[)";
                const auto truncated = call();
                UNIT_ASSERT(!truncated.IsSuccess());
                UNIT_ASSERT(truncated.GetError().GetResponseCode() == ECode::OK);
                UNIT_ASSERT(!truncated.GetError().GetMessage().empty());
            };

            const auto url = "http://localhost:8771/orders@billing";
            checkFailure([&] { return client.GetQueueUrl(GetQueueUrlRequest().WithQueueName("orders@billing")); });
            checkFailure([&] { return client.ReceiveMessage(ReceiveMessageRequest().WithQueueUrl(url)); });
            SendMessageBatchRequest send;
            send.WithQueueUrl(url).AddEntries(SendMessageBatchRequestEntry().WithId("m1").WithMessageBody("paid"));
            checkFailure([&] { return client.SendMessageBatch(send); });
            DeleteMessageBatchRequest ack;
            ack.WithQueueUrl(url).AddEntries(DeleteMessageBatchRequestEntry().WithId("m1").WithReceiptHandle("receipt"));
            checkFailure([&] { return client.DeleteMessageBatch(ack); });
        }

        Y_UNIT_TEST(QueueLookupDoesNotRetryAccessDenied) {
            TAwsSdkGuard awsSdk;
            const auto transport = InitQueueTransport();
            auto& http = *transport;

            TSqsWorkloadScenario scenario;
            scenario.Endpoint = "http://localhost:8771";
            scenario.AwsAccessKeyId = "test";
            scenario.AwsSecretKey = "test";
            scenario.InitSqsClient(MakeEmptyConfig());

            http.Code = Aws::Http::HttpResponseCode::FORBIDDEN;
            http.Reply = R"({"message":"Access denied"})";
            UNIT_ASSERT(scenario.GetQueueUrl("orders", "billing", TString("archive")).empty());
            UNIT_ASSERT_VALUES_EQUAL(http.Calls, 1);
            UNIT_ASSERT_VALUES_EQUAL(http.Body.View().GetString("QueueName"), "archive");
            UNIT_ASSERT(!http.Headers.contains("x-yacloud-subjecttoken"));

            // Check retry classification directly, without running the workload's backoff loop.
            http.Code = Aws::Http::HttpResponseCode::REQUEST_NOT_MADE;
            http.Reply.clear();
            Aws::SQS::Model::GetQueueUrlRequest lookup;
            lookup.SetQueueName("archive");
            const auto noResponse = scenario.SqsClient->GetQueueUrl(lookup);
            UNIT_ASSERT(!noResponse.IsSuccess() && noResponse.GetError().ShouldRetry());
            http.NetworkError = true;
            const auto disconnected = scenario.SqsClient->GetQueueUrl(lookup);
            UNIT_ASSERT(!disconnected.IsSuccess() && disconnected.GetError().ShouldRetry());
            UNIT_ASSERT_STRING_CONTAINS(disconnected.GetError().GetMessage().c_str(), "Connection reset");
        }

        Y_UNIT_TEST(ReadCommandRegistersAwsSdkLogOption) {
            AssertAwsSdkLogOptionIsRegistered<TCommandWorkloadSqsRunRead>();
        }

        Y_UNIT_TEST(WriteCommandRegistersAwsSdkLogOption) {
            AssertAwsSdkLogOptionIsRegistered<TCommandWorkloadSqsRunWrite>();
        }
    }

} // namespace NYdb::NConsoleClient
