#include <ydb/core/http_proxy/ut/datastreams_fixture/datastreams_fixture.h>
#include <ydb/core/http_proxy/http_req.h>
#include <ydb/core/persqueue/public/constants.h>
#include <ydb/core/persqueue/ut/common/sdk_ut_common.h>
#include <ydb/core/testlib/test_client.h>
#include <ydb/core/ymq/actor/metering.h>
#include <ydb/core/ymq/base/limits.h>
#include <ydb/public/sdk/cpp/src/library/kafka/ut/ut_common.h>
#include <ydb/services/sqs_topic/limits.h>
#include <ydb/services/sqs_topic/receipt.h>
#include <ydb/library/testlib/service_mocks/access_service_mock.h>
#include <ydb/library/testlib/service_mocks/iam_token_service_mock.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/control_plane.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/write_session.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>
#include <ydb/core/metering/metering.h>
#include <ydb/core/metering/stream_ru_calculator.h>
#include <ydb/core/quoter/public/quoter.h>
#include <ydb/services/sqs_topic/billing.h>

#include <util/system/mutex.h>

#include <memory>

#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/json_writer.h>
#include <library/cpp/json/writer/json_value.h>
#include <library/cpp/string_utils/url/url.h>
#include <library/cpp/testing/unittest/registar.h>

#include <array>
#include <format>

using namespace NKikimr::NHttpProxy;
using namespace NKikimr::Tests;
using namespace NActors;


using TFixture = THttpProxyTestMockForSQSTopic;


namespace {
    class TNoAuthFixture: public THttpProxyTestMockForSQSTopic {
    public:
        void SetUp(NUnitTest::TTestContext& ctx) override {
            THttpProxyTestMockForSQSTopic::SetUp(ctx);
            DisableAuthorization();
        }
    };

    class TWithEnforceUserTokenRequirementFixture: public THttpProxyTestMock {
    public:
        void SetUp(NUnitTest::TTestContext&) override {
            InitAll(TInitParameters{
                .EnableSqsTopic = true,
                .EnforceUserTokenRequirement = true,
            });
        }
    };


    class TNoAuthWithEnforceUserTokenRequirementFixture: public TWithEnforceUserTokenRequirementFixture {
    public:
        void SetUp(NUnitTest::TTestContext& ctx) override {
            TWithEnforceUserTokenRequirementFixture::SetUp(ctx);
            DisableAuthorization();
        }
    };

    class TWithTopicBatchingFixture: public THttpProxyTestMock {
    public:
        void SetUp(NUnitTest::TTestContext&) override {
            InitAll(TInitParameters{
                .EnableSqsTopic = true,
                .EnableTopicMessagesBatching = true,
            });
        }
    };

    class TNonFirstClassCitizenFixture: public THttpProxyTestMock {
    public:
        static constexpr TStringBuf FederationDatabase = "/Root/federation";

        void SetUp(NUnitTest::TTestContext&) override {
            InitAll(TInitParameters{
                .EnableSqsTopic = true,
                .TopicsAreFirstClassCitizen = false,
            });
        }
    };

    using NYdb::TDriver;
    using NYdb::NTopic::TTopicClient;

    constexpr TStringBuf NON_EXISTING_QUEUE_URL = "/v1/5//Root/16/NonExistentQueue/16/ydb-sqs-consumer";

    TString GetPathFromFullQueueUrl(const TString& url) {
        auto [host, path] = NUrl::SplitUrlToHostAndPath(url);
        return ToString(path);
    }

    TString GetPathFromFullQueueUrl(const NJson::TJsonValue& url) {
        return GetPathFromFullQueueUrl(url.GetStringSafe());
    }

    TString GetPathFromQueueUrlMap(const NJson::TJsonMap& json) {
        TString url = GetByPath<TString>(json, "QueueUrl");
        return GetPathFromFullQueueUrl(url);
    }

    TString GetCapturedAuthenticateService(THttpProxyTestMock& fixture) {
        TString capturedService;
        with_lock (fixture.AccessServiceMock.MetadataMutex) {
            capturedService = fixture.AccessServiceMock.CapturedAuthenticateService;
        }
        return capturedService;
    }

    NJson::TJsonMap SendSqsJsonWithHost(
        THttpProxyTestMock& fixture,
        const TString& host,
        const TString& method,
        NJson::TJsonMap request,
        const TVector<std::pair<TString, TString>>& extraHeaders = {},
        const TString& authorizationStr = "")
    {
        TString authorization = authorizationStr;
        constexpr TStringBuf authorizationPrefix = "Authorization: ";
        if (authorization.StartsWith(authorizationPrefix)) {
            authorization = authorization.substr(authorizationPrefix.size());
        }
        auto res = fixture.SendHttpRequestSpecified(
            "/Root",
            TStringBuilder() << "AmazonSQS." << method,
            request,
            host,
            "20150830T123600Z",
            "sqs-topic-ut",
            "",
            authorization,
            "application/json",
            extraHeaders);
        UNIT_ASSERT_VALUES_EQUAL_C(res.HttpCode, 200, res.Body);
        NJson::TJsonMap json;
        UNIT_ASSERT(NJson::ReadJsonTree(res.Body, &json, true));
        return json;
    }

    NYdb::TDriverConfig MakeDriverConfig(std::derived_from<THttpProxyTestMock> auto& fixture) {
        NYdb::TDriverConfig config;
        config.SetEndpoint("localhost:" + ToString(fixture.KikimrGrpcPort));
        config.SetDatabase("/Root");
        config.SetAuthToken("root@builtin");
        config.SetLog(std::make_unique<TStreamLogBackend>(&Cerr));
        return config;
    }

    NYdb::TDriver MakeDriver(std::derived_from<THttpProxyTestMock> auto& fixture) {
        return TDriver(MakeDriverConfig(fixture));
    }

    bool CreateTopic(NYdb::TDriver& driver, const TString& topicName, NYdb::NTopic::TCreateTopicSettings& settings) {
        auto client = TTopicClient(driver);
        bool ok;
        {
            auto ct = client.CreateTopic(topicName, settings).GetValueSync();
            ct.Out(Cerr);
            Cerr << LabeledOutput(ct.IsSuccess(), ct.IsTransportError(), ct.GetEndpoint()) << Endl;
            ok = ct.IsSuccess();
        }
        {
            auto desc = client.DescribeTopic(topicName, NYdb::NTopic::TDescribeTopicSettings{}.IncludeLocation(true)).GetValueSync();
            UNIT_ASSERT_C(desc.IsSuccess(), topicName);
            auto description = desc.GetTopicDescription();
            desc.Out(Cerr);
            for (const auto& c : description.GetConsumers()) {
                Cerr << c.GetConsumerName() << Endl;
            }
        }
        return ok;
    }

    bool CreateTopic(NYdb::TDriver& driver, const TString& topicName, const TString& consumerName) {
        return CreateTopic(driver, topicName, NYdb::NTopic::TCreateTopicSettings()
            .BeginAddSharedConsumer(consumerName)
                .KeepMessagesOrder(false)
                .DefaultProcessingTimeout(TDuration::Seconds(20))
            .EndAddConsumer());

    }

    bool CreateDlqTopic(NYdb::TDriver& driver, const TString& dlqTopicName = "DeadLetterQueue") {
        NYdb::NTopic::TCreateTopicSettings settings;
        return CreateTopic(driver, dlqTopicName, settings);
    }

    TMaybe<NYdb::NTopic::TReadSessionEvent::TDataReceivedEvent> GetNextDataMessage(const std::shared_ptr<NYdb::NTopic::IReadSession>& reader, TInstant deadline) {
        while (true) {
            reader->WaitEvent().Wait(deadline);
            std::optional<NYdb::NTopic::TReadSessionEvent::TEvent> event = reader->GetEvent(false);
            if (!event) {
                return {};
            }
            if (auto e = std::get_if<NYdb::NTopic::TReadSessionEvent::TDataReceivedEvent>(&*event)) {
                return *e;
            } else if (auto* e = std::get_if<NYdb::NTopic::TReadSessionEvent::TStartPartitionSessionEvent>(&*event)) {
                e->Confirm();
            } else if (auto* e = std::get_if<NYdb::NTopic::TReadSessionEvent::TStopPartitionSessionEvent>(&*event)) {
                e->Confirm();
            } else if (auto* e = std::get_if<NYdb::NTopic::TReadSessionEvent::TEndPartitionSessionEvent>(&*event)) {
                e->Confirm();
                return {};
            } else if (std::get_if<NYdb::NTopic::TReadSessionEvent::TPartitionSessionClosedEvent>(&*event)) {
                return {};
            } else if (std::get_if<NYdb::NTopic::TSessionClosedEvent>(&*event)) {
                return {};
            }
        }
    }

    TVector<NYdb::NTopic::TReadSessionEvent::TDataReceivedEvent::TMessage> ReadMessagesSync(const std::shared_ptr<NYdb::NTopic::IReadSession>& reader, bool commit, size_t count, TDuration timeout) {
        TVector<NYdb::NTopic::TReadSessionEvent::TDataReceivedEvent::TMessage> result;
        TInstant deadline = timeout.ToDeadLine();
        while (result.size() < count) {
            TInstant now = TInstant::Now();
            Cerr << (TStringBuilder() << "WAIT READ " << LabeledOutput(deadline - now) << "\n") << Flush;
            auto event = GetNextDataMessage(reader, deadline);
            if (!event) {
                break;
            }
            std::vector messages = event->GetMessages();
            for (NYdb::NTopic::TReadSessionEvent::TDataReceivedEvent::TMessage& message : messages) {
                Cerr << (TStringBuilder() << "READ " << LabeledOutput(message.GetOffset(), message.GetProducerId(), message.GetMessageGroupId(), message.GetSeqNo(), message.GetData().size()) << "\n") << Flush;
                result.push_back(std::move(message));
            }
            if (commit) {
                event->Commit();
            }
        }
        return result;
    }

    TVector<NYdb::NTopic::TReadSessionEvent::TDataReceivedEvent::TMessage> ReadMessagesSync(NYdb::TDriver& driver, const TString& topicPath, bool commit, size_t count, TDuration timeout, TVector<ui32> partitionIds = {0}) {
        NYdb::NTopic::TTopicReadSettings topicSettings(topicPath);
        for (auto partition : partitionIds) {
            topicSettings.AppendPartitionIds(partition);
        }
        NYdb::NTopic::TTopicClient topicClient(driver);
        auto settings = NYdb::NTopic::TReadSessionSettings()
                            .AppendTopics(topicSettings)
                            .WithoutConsumer()
                            .Decompress(true);
        auto messages = ReadMessagesSync(topicClient.CreateReadSession(settings), commit, count, timeout);
        return messages;
    }

    void WriteMessageViaTopicSdk(
        NYdb::TDriver& driver,
        const TString& topicPath,
        const TString& messageBody,
        NYdb::NTopic::ECodec codec = NYdb::NTopic::ECodec::RAW)
    {
        NYdb::NTopic::TTopicClient topicClient(driver);
        auto writeSettings = NYdb::NTopic::TWriteSessionSettings()
            .Path(topicPath)
            .Codec(codec);
        auto writer = topicClient.CreateSimpleBlockingWriteSession(writeSettings);
        UNIT_ASSERT(writer->Write(messageBody));
        writer->Close();
    }

    // Serverless rate-limiter path stored in the database user-attributes.
    // When a topic is metered by Request Units, the sqs_topic actors read these
    // attributes and build the rate-limiter context from them.
    struct TRuTopicSetup {
        TString CoordinationNodePath = "/Root/ru-coordination-node";
        TString ResourcePath = "root-topic-resource-ru";
    };

    void SetupServerlessRuAttributes(std::derived_from<THttpProxyTestMock> auto& fixture, const TRuTopicSetup& setup) {
        NYdb::TClient client(*(fixture.KikimrServer->ServerSettings));
        UNIT_ASSERT_VALUES_EQUAL(NMsgBusProxy::MSTATUS_OK,
            client.AlterUserAttributes("/", "Root",
                {{"serverless_rt_coordination_node_path", setup.CoordinationNodePath},
                 {"serverless_rt_topic_resource_ru", setup.ResourcePath}},
                {}, {}, "root@builtin"));
    }

    bool CreateRequestUnitsTopic(NYdb::TDriver& driver, const TString& topicName, const TString& consumerName) {
        // Force the RAW codec (no compression) so that the payload bytes written
        // equal the payload bytes read back. This keeps the RU block accounting
        // deterministic: the metering tests below rely on the exact transferred
        // size, which compression would otherwise change.
        return CreateTopic(driver, topicName, NYdb::NTopic::TCreateTopicSettings()
            .MeteringMode(NYdb::NTopic::EMeteringMode::RequestUnits)
            .SetSupportedCodecs({NYdb::NTopic::ECodec::RAW})
            .BeginAddSharedConsumer(consumerName)
                .KeepMessagesOrder(false)
                .DefaultProcessingTimeout(TDuration::Seconds(20))
            .EndAddConsumer());
    }

    struct TRuCharge {
        TString Quoter;
        TString Resource;
        ui64 Amount = 0;
    };

    // Mock quoter service actor. The fixture runs the embedded Kikimr actor
    // system on real executor threads, where SetObserverFunc cannot intercept
    // events (observers only see events on the single-threaded dispatcher).
    // Instead we register this actor under MakeQuoterServiceID(), overriding the
    // real quoter service, so it receives the TEvQuota::TEvRequest that
    // TAcquireRateLimiterResourceRPC sends when a RU charge fires. It records the
    // charged amount / quoter / resource (for requests matching the configured
    // resource) into a shared, mutex-guarded vector, then grants a Success
    // clearance so the HTTP request can complete without a real Kesus resource.
    class TRuQuoterServiceMock : public TActor<TRuQuoterServiceMock> {
    public:
        TRuQuoterServiceMock(std::shared_ptr<TMutex> lock,
                             std::shared_ptr<TVector<TRuCharge>> charges,
                             TString resourceFilter,
                             TEvQuota::TEvClearance::EResult result)
            : TActor(&TRuQuoterServiceMock::StateWork)
            , Lock_(std::move(lock))
            , Charges_(std::move(charges))
            , ResourceFilter_(std::move(resourceFilter))
            , Result_(result)
        {}

        STFUNC(StateWork) {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvQuota::TEvRequest, Handle);
            }
        }

        void Handle(TEvQuota::TEvRequest::TPtr& ev) {
            {
                TGuard<TMutex> guard(*Lock_);
                for (const auto& leaf : ev->Get()->Reqs) {
                    if (leaf.Resource == ResourceFilter_) {
                        Charges_->push_back(TRuCharge{leaf.Quoter, leaf.Resource, leaf.Amount});
                    }
                }
            }
            Send(ev->Sender,
                 new TEvQuota::TEvClearance(Result_),
                 0, ev->Cookie);
        }

    private:
        std::shared_ptr<TMutex> Lock_;
        std::shared_ptr<TVector<TRuCharge>> Charges_;
        TString ResourceFilter_;
        TEvQuota::TEvClearance::EResult Result_;
    };

    // Registers a TRuQuoterServiceMock in place of the real quoter service and
    // exposes the recorded charges. Because a RU-metered operation only replies
    // (and thus the blocking HTTP call only returns) after the quota clearance is
    // granted, any charge for a completed operation is guaranteed to have been
    // recorded by the time the corresponding HTTP helper returns. Take() still
    // polls briefly to be robust against cross-thread memory ordering.
    class TRuRecorder {
    public:
        TRuRecorder(
            TTestActorRuntime* runtime,
            TString resourceFilter,
            TEvQuota::TEvClearance::EResult result = TEvQuota::TEvClearance::EResult::Success)
            : Lock_(std::make_shared<TMutex>())
            , Charges_(std::make_shared<TVector<TRuCharge>>())
        {
            const ui32 nodeIndex = 0;
            const ui32 systemPoolId = runtime->GetAppData().SystemPoolId;
            auto* actor = new TRuQuoterServiceMock(Lock_, Charges_, std::move(resourceFilter), result);
            const TActorId actorId = runtime->Register(actor, nodeIndex, systemPoolId);
            runtime->RegisterService(MakeQuoterServiceID(), actorId);
        }

        TVector<TRuCharge> Take(size_t expected = 1, TDuration timeout = TDuration::Seconds(10)) {
            const TInstant deadline = TInstant::Now() + timeout;
            for (;;) {
                {
                    TGuard<TMutex> guard(*Lock_);
                    if (Charges_->size() >= expected || TInstant::Now() >= deadline) {
                        TVector<TRuCharge> result = std::move(*Charges_);
                        Charges_->clear();
                        return result;
                    }
                }
                Sleep(TDuration::MilliSeconds(10));
            }
        }

    private:
        std::shared_ptr<TMutex> Lock_;
        std::shared_ptr<TVector<TRuCharge>> Charges_;
    };

    class TMeteringServiceMock : public TActor<TMeteringServiceMock> {
    public:
        TMeteringServiceMock(std::shared_ptr<TMutex> lock, std::shared_ptr<TVector<TString>> records)
            : TActor(&TMeteringServiceMock::StateWork)
            , Lock_(std::move(lock))
            , Records_(std::move(records))
        {}

        STFUNC(StateWork) {
            switch (ev->GetTypeRewrite()) {
                hFunc(NMetering::TEvMetering::TEvWriteMeteringJson, Handle);
            }
        }

        void Handle(NMetering::TEvMetering::TEvWriteMeteringJson::TPtr& ev) {
            TGuard<TMutex> guard(*Lock_);
            Records_->push_back(ev->Get()->MeteringJson);
        }

    private:
        std::shared_ptr<TMutex> Lock_;
        std::shared_ptr<TVector<TString>> Records_;
    };

    class TMeteringRecorder {
    public:
        TMeteringRecorder(TTestActorRuntime* runtime)
            : Lock_(std::make_shared<TMutex>())
            , Records_(std::make_shared<TVector<TString>>())
        {
            const ui32 nodeIndex = 0;
            const ui32 systemPoolId = runtime->GetAppData().SystemPoolId;
            auto* actor = new TMeteringServiceMock(Lock_, Records_);
            const TActorId actorId = runtime->Register(actor, nodeIndex, systemPoolId);
            runtime->RegisterService(NMetering::MakeMeteringServiceID(), actorId);
        }

        TVector<TString> Take(size_t expected = 1, TDuration timeout = TDuration::Seconds(10)) {
            const TInstant deadline = TInstant::Now() + timeout;
            for (;;) {
                {
                    TGuard<TMutex> guard(*Lock_);
                    if (Records_->size() >= expected || TInstant::Now() >= deadline) {
                        TVector<TString> result = std::move(*Records_);
                        Records_->clear();
                        return result;
                    }
                }
                Sleep(TDuration::MilliSeconds(10));
            }
        }

    private:
        std::shared_ptr<TMutex> Lock_;
        std::shared_ptr<TVector<TString>> Records_;
    };

    void AssertYdsRequestUnitsBill(const TString& jsonLine, ui64 expectedRu) {
        NJson::TJsonValue json;
        UNIT_ASSERT(NJson::ReadJsonTree(jsonLine, &json));
        UNIT_ASSERT_VALUES_EQUAL(json["schema"].GetString(), "yds.serverless.requests.v1");
        UNIT_ASSERT_VALUES_UNEQUAL(json["schema"].GetString(), "ydb.serverless.requests.v1");
        UNIT_ASSERT_VALUES_EQUAL(json["cloud_id"].GetString(), "cloud4");
        UNIT_ASSERT_VALUES_EQUAL(json["folder_id"].GetString(), "folder4");
        UNIT_ASSERT_VALUES_EQUAL(json["resource_id"].GetString(), "database4");
        UNIT_ASSERT_VALUES_EQUAL(json["usage"]["unit"].GetString(), "request_unit");
        UNIT_ASSERT_VALUES_EQUAL(json["usage"]["quantity"].GetInteger(), static_cast<i64>(expectedRu));
    }

    void AssertDefaultRequestUnitsCharge(TRuRecorder& recorder, TMeteringRecorder& metering, const TRuTopicSetup& ru) {
        auto charges = recorder.Take();
        UNIT_ASSERT_VALUES_EQUAL_C(charges.size(), 1, "expected exactly one RU charge");
        UNIT_ASSERT_VALUES_EQUAL(charges[0].Amount, NKikimr::NSqsTopic::V1::NBilling::RoundRu(
            NKikimr::NSqsTopic::V1::NBilling::DEFAULT_REQUEST_COST));
        UNIT_ASSERT_VALUES_EQUAL(charges[0].Quoter, ru.CoordinationNodePath);
        UNIT_ASSERT_VALUES_EQUAL(charges[0].Resource, ru.ResourcePath);

        auto bills = metering.Take();
        UNIT_ASSERT_VALUES_EQUAL_C(bills.size(), 1, "expected exactly one metering record");
        AssertYdsRequestUnitsBill(bills[0], charges[0].Amount);
    }

    void AssertNoRequestUnitsCharge(TRuRecorder& recorder, TMeteringRecorder& metering) {
        auto charges = recorder.Take(1, TDuration::MilliSeconds(300));
        UNIT_ASSERT_VALUES_EQUAL_C(charges.size(), 0, "expected no RU charge");
        auto bills = metering.Take(1, TDuration::MilliSeconds(300));
        UNIT_ASSERT_VALUES_EQUAL_C(bills.size(), 0, "expected no metering record");
    }
} // namespace

Y_UNIT_TEST_SUITE(TestSqsTopicHttpProxy) {

        Y_UNIT_TEST_F(TestGetQueueUrlEmpty, TFixture) {
            auto json = GetQueueUrl({}, 400);
            UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(json, "__type"), "MissingParameter");
        }

        Y_UNIT_TEST_F(TestGetQueueUrl, TFixture) {
            auto driver = MakeDriver(*this);
            const TString topicName = "ExampleQueueName";
            const TString consumer = "ydb-sqs-consumer";

            Y_ENSURE(CreateTopic(driver, topicName, consumer));

            const TString queueUrl = std::format("/v1/5//Root/{}/{}/{}/{}", topicName.size(), topicName.c_str(), consumer.size(), consumer.c_str());
            auto queueName = topicName;
            auto json = GetQueueUrl({{"QueueName", queueName}});
            UNIT_ASSERT_VALUES_EQUAL(queueUrl, GetPathFromQueueUrlMap(json));

            // ignore QueueOwnerAWSAccountId parameter.
            json = GetQueueUrl({{"QueueName", queueName}, {"QueueOwnerAWSAccountId", "some-account-id"}});
            UNIT_ASSERT_VALUES_EQUAL(queueUrl, GetPathFromQueueUrlMap(json));

            json = GetQueueUrl({{"QueueName", queueName}, {"WrongParameter", "some-value"}}, 400);
            UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(json, "__type"), "InvalidArgumentException");
        }

        Y_UNIT_TEST_F(TestGetQueueUrlWithTrailingSlashOnEndpoint, TFixture) {
            auto driver = MakeDriver(*this);
            const TString topicName = "ExampleQueueName";
            const TString consumer = "ydb-sqs-consumer";
            Y_ENSURE(CreateTopic(driver, topicName, consumer));

            const TString expectedPath = std::format(
                "/v1/5//Root/{}/{}/{}/{}",
                topicName.size(), topicName.c_str(), consumer.size(), consumer.c_str());
            auto res = SendHttpRequest(
                "/Root/",
                "AmazonSQS.GetQueueUrl",
                NJson::TJsonMap{{"QueueName", topicName}},
                FormAuthorizationStr("ru-central1"));
            UNIT_ASSERT_VALUES_EQUAL_C(res.HttpCode, 200, res.Body);
            NJson::TJsonMap json;
            UNIT_ASSERT(NJson::ReadJsonTree(res.Body, &json, true));
            UNIT_ASSERT_VALUES_EQUAL(expectedPath, GetPathFromQueueUrlMap(json));
        }

        Y_UNIT_TEST_F(TestGetQueueUrlUsesRequestHost, TNoAuthFixture) {
            auto driver = MakeDriver(*this);
            const TString topicName = "ExampleQueueName";
            const TString consumer = "ydb-sqs-consumer";
            Y_ENSURE(CreateTopic(driver, topicName, consumer));

            const TString host = "sqs.ydb.test:8443";
            auto json = SendSqsJsonWithHost(*this, host, "GetQueueUrl", {{"QueueName", topicName}});
            const TString expectedPath = std::format(
                "/v1/5//Root/{}/{}/{}/{}",
                topicName.size(), topicName.c_str(), consumer.size(), consumer.c_str());
            UNIT_ASSERT_VALUES_EQUAL(
                GetByPath<TString>(json, "QueueUrl"),
                TStringBuilder() << "http://" << host << expectedPath);
        }

        Y_UNIT_TEST_F(TestGetQueueUrlUsesForwardedHost, TNoAuthFixture) {
            auto driver = MakeDriver(*this);
            const TString topicName = "ExampleQueueName";
            const TString consumer = "ydb-sqs-consumer";
            Y_ENSURE(CreateTopic(driver, topicName, consumer));

            const TString backendHost = "vla5-2135.lbkx.example.net:8771";
            const TString publicHost = "lbkx.example.net:8443";
            auto json = SendSqsJsonWithHost(
                *this,
                backendHost,
                "GetQueueUrl",
                {{"QueueName", topicName}},
                {
                    {"X-Forwarded-Host", publicHost},
                    {"X-Forwarded-Proto", "HTTPS, http"},
                });
            const TString expectedPath = std::format(
                "/v1/5//Root/{}/{}/{}/{}",
                topicName.size(), topicName.c_str(), consumer.size(), consumer.c_str());
            UNIT_ASSERT_VALUES_EQUAL(
                GetByPath<TString>(json, "QueueUrl"),
                TStringBuilder() << "https://" << publicHost << expectedPath);
        }

        Y_UNIT_TEST_F(TestCreateQueueUsesRequestHost, TNoAuthFixture) {
            const TString queueName = "CreateQueueHost";
            const TString host = "sqs.ydb.test:8443";
            auto json = SendSqsJsonWithHost(*this, host, "CreateQueue", {{"QueueName", queueName}});
            const TString queueUrl = GetByPath<TString>(json, "QueueUrl");
            UNIT_ASSERT(queueUrl.StartsWith(TStringBuilder() << "http://" << host << "/v1/"));
            UNIT_ASSERT(queueUrl.Contains(queueName));
        }

        Y_UNIT_TEST_F(TestCreateQueueUsesForwardedHost, TNoAuthFixture) {
            const TString queueName = "CreateQueueForwardedHost";
            const TString backendHost = "vla5-2135.lbkx.example.net:8771";
            const TString publicHost = "lbkx.example.net:8443";
            auto json = SendSqsJsonWithHost(
                *this,
                backendHost,
                "CreateQueue",
                {{"QueueName", queueName}},
                {
                    {"X-Forwarded-Host", publicHost},
                    {"X-Forwarded-Proto", "HTTPS, http"},
                });
            const TString queueUrl = GetByPath<TString>(json, "QueueUrl");
            UNIT_ASSERT(queueUrl.StartsWith(TStringBuilder() << "https://" << publicHost << "/v1/"));
            UNIT_ASSERT(queueUrl.Contains(queueName));
        }

        Y_UNIT_TEST_F(TestGetQueueUrlOfNotExistingQueue, TFixture) {
            auto json = GetQueueUrl({{"QueueName", "not-existing-queue"}}, 400);
            TString resultType = GetByPath<TString>(json, "__type");
            UNIT_ASSERT_VALUES_EQUAL(resultType, "AWS.SimpleQueueService.NonExistentQueue");
            TString resultMessage = GetByPath<TString>(json, "message");
            UNIT_ASSERT_VALUES_EQUAL(resultMessage, "The specified queue doesn't exist");
        }

        Y_UNIT_TEST_F(TestGetQueueUrlWithConsumer, TFixture) {
            auto driver = MakeDriver(*this);
            const TString consumer = "user_consumer";
            const TString queueName = "ExampleQueueName";
            Y_ENSURE(CreateTopic(driver, queueName, consumer));
            const TString queueUrl = std::format("/v1/5//Root/{}/{}/{}/{}", queueName.size(), queueName.c_str(), consumer.size(), consumer.c_str());
            const TString requestQueueName = queueName + "@" + consumer;
            auto json = GetQueueUrl({
                {"QueueName", requestQueueName},
            });
            UNIT_ASSERT_VALUES_EQUAL(queueUrl, GetPathFromQueueUrlMap(json));

            const TString requestQueueNameWithWrongConsumer = queueName + "@" + "wrong_consumer";
            json = GetQueueUrl({
                {"QueueName", requestQueueNameWithWrongConsumer},
            }, 400);
            TString resultType = GetByPath<TString>(json, "__type");
            UNIT_ASSERT_VALUES_EQUAL(resultType, "AWS.SimpleQueueService.NonExistentQueue");
        }

        void TestGetQueueUrlWithAtSignInConsumerNameInFederationImpl(
            TNonFirstClassCitizenFixture& fixture,
            const TString& requestQueueName)
        {
            auto driver = MakeDriver(fixture);

            const TString database = TString{TNonFirstClassCitizenFixture::FederationDatabase};
            const TString topicName = "my_topic";
            const TString topicPath = TStringBuilder() << "federation/" << topicName;
            const TString consumerName = "my@consumer";
            const TString consumerInQueueName = "my/consumer";
            UNIT_ASSERT(CreateTopic(driver, topicPath, NYdb::NTopic::TCreateTopicSettings()
                .AddAttribute("_federation_account", "account1")
                .BeginAddSharedConsumer(consumerName)
                    .KeepMessagesOrder(false)
                    .DefaultProcessingTimeout(TDuration::Seconds(20))
                .EndAddConsumer()));

            const TString expectedQueueUrl = std::format(
                "/v1/{}/{}/{}/{}/{}/{}",
                database.size(),
                database.c_str(),
                topicName.size(),
                topicName.c_str(),
                consumerInQueueName.size(),
                consumerInQueueName.c_str());
            auto res = fixture.SendHttpRequest(
                database,
                "AmazonSQS.GetQueueUrl",
                NJson::TJsonMap{{"QueueName", requestQueueName}},
                fixture.FormAuthorizationStr("ru-central1"));
            UNIT_ASSERT_VALUES_EQUAL_C(res.HttpCode, 200, res.Body);
            NJson::TJsonMap json;
            UNIT_ASSERT(NJson::ReadJsonTree(res.Body, &json, true));
            UNIT_ASSERT_VALUES_EQUAL(expectedQueueUrl, GetPathFromQueueUrlMap(json));
        }

        Y_UNIT_TEST_F(TestGetQueueUrlWithAtSignInConsumerNameInFederation, TNonFirstClassCitizenFixture) {
            TestGetQueueUrlWithAtSignInConsumerNameInFederationImpl(*this, "my_topic@my/consumer");
        }

        Y_UNIT_TEST_F(TestGetQueueUrlWithLeadingSlashInConsumerNameInFederation, TNonFirstClassCitizenFixture) {
            TestGetQueueUrlWithAtSignInConsumerNameInFederationImpl(*this, "my_topic@/my/consumer");
        }

        Y_UNIT_TEST_F(TestGetQueueUrlWithTrailingSlashOnFederationEndpoint, TNonFirstClassCitizenFixture) {
            auto driver = MakeDriver(*this);

            const TString database = TString{TNonFirstClassCitizenFixture::FederationDatabase};
            const TString topicName = "my_topic";
            const TString topicPath = TStringBuilder() << "federation/" << topicName;
            UNIT_ASSERT(CreateTopic(driver, topicPath, NYdb::NTopic::TCreateTopicSettings()
                .AddAttribute("_federation_account", "account1")
                .BeginAddSharedConsumer("my@consumer")
                    .KeepMessagesOrder(false)
                    .DefaultProcessingTimeout(TDuration::Seconds(20))
                .EndAddConsumer()));

            const TString expectedQueueUrl = std::format(
                "/v1/{}/{}/{}/{}/{}/{}",
                database.size(),
                database.c_str(),
                topicName.size(),
                topicName.c_str(),
                TStringBuf("my/consumer").size(),
                "my/consumer");
            auto res = SendHttpRequest(
                database + "/",
                "AmazonSQS.GetQueueUrl",
                NJson::TJsonMap{{"QueueName", "my_topic@my/consumer"}},
                FormAuthorizationStr("ru-central1"));
            UNIT_ASSERT_VALUES_EQUAL_C(res.HttpCode, 200, res.Body);
            NJson::TJsonMap json;
            UNIT_ASSERT(NJson::ReadJsonTree(res.Body, &json, true));
            UNIT_ASSERT_VALUES_EQUAL(expectedQueueUrl, GetPathFromQueueUrlMap(json));
        }

        Y_UNIT_TEST_F(TestDeleteQueueInFederation, TNonFirstClassCitizenFixture) {
            auto driver = MakeDriver(*this);

            const TString database = TString{TNonFirstClassCitizenFixture::FederationDatabase};
            const TString topicPath = "federation/my_topic";
            UNIT_ASSERT(CreateTopic(driver, topicPath, NYdb::NTopic::TCreateTopicSettings()
                .AddAttribute("_federation_account", "account1")
                .BeginAddSharedConsumer("my@consumer")
                    .KeepMessagesOrder(false)
                    .DefaultProcessingTimeout(TDuration::Seconds(20))
                .EndAddConsumer()));

            auto getUrlRes = SendHttpRequest(
                database,
                "AmazonSQS.GetQueueUrl",
                NJson::TJsonMap{{"QueueName", "my_topic@my/consumer"}},
                FormAuthorizationStr("ru-central1"));
            UNIT_ASSERT_VALUES_EQUAL_C(getUrlRes.HttpCode, 200, getUrlRes.Body);
            NJson::TJsonMap getUrlJson;
            UNIT_ASSERT(NJson::ReadJsonTree(getUrlRes.Body, &getUrlJson, true));
            const TString queueUrl = GetByPath<TString>(getUrlJson, "QueueUrl");

            auto deleteRes = SendHttpRequest(
                database,
                "AmazonSQS.DeleteQueue",
                NJson::TJsonMap{{"QueueUrl", queueUrl}},
                FormAuthorizationStr("ru-central1"));
            UNIT_ASSERT_VALUES_EQUAL_C(deleteRes.HttpCode, 400, deleteRes.Body);
            NJson::TJsonMap deleteJson;
            UNIT_ASSERT(NJson::ReadJsonTree(deleteRes.Body, &deleteJson, true));
            UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(deleteJson, "__type"), "AWS.SimpleQueueService.UnsupportedOperation");

            auto verifyRes = SendHttpRequest(
                database,
                "AmazonSQS.GetQueueUrl",
                NJson::TJsonMap{{"QueueName", "my_topic@my/consumer"}},
                FormAuthorizationStr("ru-central1"));
            UNIT_ASSERT_VALUES_EQUAL_C(verifyRes.HttpCode, 200, verifyRes.Body);
        }

        Y_UNIT_TEST_F(TestCreateQueueInFederation, TNonFirstClassCitizenFixture) {
            const TString database = TString{TNonFirstClassCitizenFixture::FederationDatabase};

            auto assertUnsupported = [&](const TString& queueName) {
                auto res = SendHttpRequest(
                    database,
                    "AmazonSQS.CreateQueue",
                    NJson::TJsonMap{{"QueueName", queueName}},
                    FormAuthorizationStr("ru-central1"));
                UNIT_ASSERT_VALUES_EQUAL_C(res.HttpCode, 400, res.Body);
                NJson::TJsonMap json;
                UNIT_ASSERT(NJson::ReadJsonTree(res.Body, &json, true));
                UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(json, "__type"), "AWS.SimpleQueueService.UnsupportedOperation");
            };

            assertUnsupported("my_topic");
            assertUnsupported("my_topic@my/consumer");
            assertUnsupported("my_topic@/my/consumer");
        }

        Y_UNIT_TEST_F(TestSetQueueAttributesInFederation, TNonFirstClassCitizenFixture) {
            auto driver = MakeDriver(*this);

            const TString database = TString{TNonFirstClassCitizenFixture::FederationDatabase};
            const TString topicPath = "federation/my_topic";
            UNIT_ASSERT(CreateTopic(driver, topicPath, NYdb::NTopic::TCreateTopicSettings()
                .AddAttribute("_federation_account", "account1")
                .BeginAddSharedConsumer("my@consumer")
                    .KeepMessagesOrder(false)
                    .DefaultProcessingTimeout(TDuration::Seconds(20))
                .EndAddConsumer()));

            auto getUrlRes = SendHttpRequest(
                database,
                "AmazonSQS.GetQueueUrl",
                NJson::TJsonMap{{"QueueName", "my_topic@my/consumer"}},
                FormAuthorizationStr("ru-central1"));
            UNIT_ASSERT_VALUES_EQUAL_C(getUrlRes.HttpCode, 200, getUrlRes.Body);
            NJson::TJsonMap getUrlJson;
            UNIT_ASSERT(NJson::ReadJsonTree(getUrlRes.Body, &getUrlJson, true));
            const TString queueUrl = GetByPath<TString>(getUrlJson, "QueueUrl");

            auto setAttrsRes = SendHttpRequest(
                database,
                "AmazonSQS.SetQueueAttributes",
                NJson::TJsonMap{
                    {"QueueUrl", queueUrl},
                    {"Attributes", NJson::TJsonMap{{"VisibilityTimeout", "30"}}},
                },
                FormAuthorizationStr("ru-central1"));
            UNIT_ASSERT_VALUES_EQUAL_C(setAttrsRes.HttpCode, 400, setAttrsRes.Body);
            NJson::TJsonMap json;
            UNIT_ASSERT(NJson::ReadJsonTree(setAttrsRes.Body, &json, true));
            UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(json, "__type"), "AWS.SimpleQueueService.UnsupportedOperation");
        }

        struct TFederationQueueContext {
            TString Database;
            TString QueueUrl;
        };

        TFederationQueueContext SetupFederationQueue(
            TNonFirstClassCitizenFixture& fixture,
            const TString& requestQueueName)
        {
            auto driver = MakeDriver(fixture);

            const TString database = TString{TNonFirstClassCitizenFixture::FederationDatabase};
            const TString topicPath = TStringBuilder() << "federation/my_topic";
            UNIT_ASSERT(CreateTopic(driver, topicPath, NYdb::NTopic::TCreateTopicSettings()
                .AddAttribute("_federation_account", "account1")
                .BeginAddSharedConsumer("my@consumer")
                    .KeepMessagesOrder(false)
                    .DefaultProcessingTimeout(TDuration::Seconds(20))
                .EndAddConsumer()));

            auto getUrlRes = fixture.SendHttpRequest(
                database,
                "AmazonSQS.GetQueueUrl",
                NJson::TJsonMap{{"QueueName", requestQueueName}},
                fixture.FormAuthorizationStr("ru-central1"));
            UNIT_ASSERT_VALUES_EQUAL_C(getUrlRes.HttpCode, 200, getUrlRes.Body);
            NJson::TJsonMap getUrlJson;
            UNIT_ASSERT(NJson::ReadJsonTree(getUrlRes.Body, &getUrlJson, true));

            return {
                .Database = database,
                .QueueUrl = GetByPath<TString>(getUrlJson, "QueueUrl"),
            };
        }

        NJson::TJsonMap FederationSqsRequest(
            TNonFirstClassCitizenFixture& fixture,
            const TString& database,
            const TString& method,
            const NJson::TJsonMap& request,
            ui32 expectedHttpCode = 200)
        {
            auto res = fixture.SendHttpRequest(
                database,
                TStringBuilder() << "AmazonSQS." << method,
                request,
                fixture.FormAuthorizationStr("ru-central1"));
            UNIT_ASSERT_VALUES_EQUAL_C(res.HttpCode, expectedHttpCode, res.Body);
            NJson::TJsonMap json;
            UNIT_ASSERT(NJson::ReadJsonTree(res.Body, &json, true));
            return json;
        }

        void CreateFederationTopicWithConsumer(TNonFirstClassCitizenFixture& fixture) {
            auto driver = MakeDriver(fixture);
            const TString topicPath = TStringBuilder() << "federation/my_topic";
            UNIT_ASSERT(CreateTopic(driver, topicPath, NYdb::NTopic::TCreateTopicSettings()
                .AddAttribute("_federation_account", "account1")
                .BeginAddSharedConsumer("my@consumer")
                    .KeepMessagesOrder(false)
                    .DefaultProcessingTimeout(TDuration::Seconds(20))
                .EndAddConsumer()));
        }

        TString MakeFederationWrongQueueUrl() {
            const TString database = TString{TNonFirstClassCitizenFixture::FederationDatabase};
            const TString topicName = "my_topic";
            const TString wrongConsumer = "wrong/consumer";
            return std::format(
                "/v1/{}/{}/{}/{}/{}/{}",
                database.size(),
                database.c_str(),
                topicName.size(),
                topicName.c_str(),
                wrongConsumer.size(),
                wrongConsumer.c_str());
        }

        void TestSendMessageInFederationImpl(
            TNonFirstClassCitizenFixture& fixture,
            const TString& requestQueueName)
        {
            const auto queue = SetupFederationQueue(fixture, requestQueueName);
            constexpr TStringBuf messageBody = "MessageBody-federation";

            auto sendJson = FederationSqsRequest(fixture, queue.Database, "SendMessage", {
                {"QueueUrl", queue.QueueUrl},
                {"MessageBody", messageBody},
            });
            UNIT_ASSERT(!GetByPath<TString>(sendJson, "MessageId").empty());
            UNIT_ASSERT(!GetByPath<TString>(sendJson, "MD5OfMessageBody").empty());
        }

        Y_UNIT_TEST_F(TestSendMessageWithAtSignInConsumerNameInFederation, TNonFirstClassCitizenFixture) {
            TestSendMessageInFederationImpl(*this, "my_topic@my/consumer");
        }

        Y_UNIT_TEST_F(TestSendMessageWithLeadingSlashInConsumerNameInFederation, TNonFirstClassCitizenFixture) {
            TestSendMessageInFederationImpl(*this, "my_topic@/my/consumer");
        }

        void TestReceiveMessageInFederationImpl(
            TNonFirstClassCitizenFixture& fixture,
            const TString& requestQueueName)
        {
            const auto queue = SetupFederationQueue(fixture, requestQueueName);
            constexpr TStringBuf messageBody = "MessageBody-federation-receive";

            FederationSqsRequest(fixture, queue.Database, "SendMessage", {
                {"QueueUrl", queue.QueueUrl},
                {"MessageBody", messageBody},
            });

            auto receiveJson = FederationSqsRequest(fixture, queue.Database, "ReceiveMessage", {
                {"QueueUrl", queue.QueueUrl},
                {"WaitTimeSeconds", 20},
            });
            UNIT_ASSERT_VALUES_EQUAL(receiveJson["Messages"].GetArraySafe().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(receiveJson["Messages"][0]["Body"], messageBody);
        }

        Y_UNIT_TEST_F(TestReceiveMessageWithAtSignInConsumerNameInFederation, TNonFirstClassCitizenFixture) {
            TestReceiveMessageInFederationImpl(*this, "my_topic@my/consumer");
        }

        Y_UNIT_TEST_F(TestReceiveMessageWithLeadingSlashInConsumerNameInFederation, TNonFirstClassCitizenFixture) {
            TestReceiveMessageInFederationImpl(*this, "my_topic@/my/consumer");
        }

        Y_UNIT_TEST_F(TestReceiveMessageNonExistentConsumerInFederation, TNonFirstClassCitizenFixture) {
            CreateFederationTopicWithConsumer(*this);
            const TString database = TString{TNonFirstClassCitizenFixture::FederationDatabase};

            auto receiveJson = FederationSqsRequest(*this, database, "ReceiveMessage", {
                {"QueueUrl", MakeFederationWrongQueueUrl()},
                {"WaitTimeSeconds", 1},
            }, 400);
            UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(receiveJson, "__type"), "AWS.SimpleQueueService.NonExistentQueue");
        }

        void TestDeleteMessageInFederationImpl(
            TNonFirstClassCitizenFixture& fixture,
            const TString& requestQueueName)
        {
            const auto queue = SetupFederationQueue(fixture, requestQueueName);
            constexpr TStringBuf messageBody = "MessageBody-federation-delete";

            FederationSqsRequest(fixture, queue.Database, "SendMessage", {
                {"QueueUrl", queue.QueueUrl},
                {"MessageBody", messageBody},
            });

            auto receiveJson = FederationSqsRequest(fixture, queue.Database, "ReceiveMessage", {
                {"QueueUrl", queue.QueueUrl},
                {"WaitTimeSeconds", 20},
            });
            UNIT_ASSERT_VALUES_EQUAL(receiveJson["Messages"].GetArraySafe().size(), 1);
            const TString receiptHandle = receiveJson["Messages"][0]["ReceiptHandle"].GetString();
            UNIT_ASSERT(!receiptHandle.empty());

            FederationSqsRequest(fixture, queue.Database, "DeleteMessage", {
                {"QueueUrl", queue.QueueUrl},
                {"ReceiptHandle", receiptHandle},
            });

            auto emptyReceiveJson = FederationSqsRequest(fixture, queue.Database, "ReceiveMessage", {
                {"QueueUrl", queue.QueueUrl},
                {"WaitTimeSeconds", 1},
            });
            UNIT_ASSERT_VALUES_EQUAL(emptyReceiveJson["Messages"].GetArray().size(), 0);
        }

        Y_UNIT_TEST_F(TestDeleteMessageWithAtSignInConsumerNameInFederation, TNonFirstClassCitizenFixture) {
            TestDeleteMessageInFederationImpl(*this, "my_topic@my/consumer");
        }

        Y_UNIT_TEST_F(TestDeleteMessageWithLeadingSlashInConsumerNameInFederation, TNonFirstClassCitizenFixture) {
            TestDeleteMessageInFederationImpl(*this, "my_topic@/my/consumer");
        }

        Y_UNIT_TEST_F(TestDeleteMessageNonExistentConsumerInFederation, TNonFirstClassCitizenFixture) {
            const auto queue = SetupFederationQueue(*this, "my_topic@my/consumer");
            constexpr TStringBuf messageBody = "MessageBody-federation-delete-wrong-consumer";

            FederationSqsRequest(*this, queue.Database, "SendMessage", {
                {"QueueUrl", queue.QueueUrl},
                {"MessageBody", messageBody},
            });

            auto receiveJson = FederationSqsRequest(*this, queue.Database, "ReceiveMessage", {
                {"QueueUrl", queue.QueueUrl},
                {"WaitTimeSeconds", 20},
            });
            const TString receiptHandle = receiveJson["Messages"][0]["ReceiptHandle"].GetString();

            auto deleteJson = FederationSqsRequest(*this, queue.Database, "DeleteMessage", {
                {"QueueUrl", MakeFederationWrongQueueUrl()},
                {"ReceiptHandle", receiptHandle},
            }, 400);
            UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(deleteJson, "__type"), "AWS.SimpleQueueService.NonExistentQueue");
        }

        void TestPurgeQueueInFederationImpl(
            TNonFirstClassCitizenFixture& fixture,
            const TString& requestQueueName)
        {
            const auto queue = SetupFederationQueue(fixture, requestQueueName);
            constexpr int nMessages = 3;

            for (int i = 0; i < nMessages; ++i) {
                FederationSqsRequest(fixture, queue.Database, "SendMessage", {
                    {"QueueUrl", queue.QueueUrl},
                    {"MessageBody", TStringBuilder() << "MessageBody-federation-purge-" << i},
                });
            }

            FederationSqsRequest(fixture, queue.Database, "ReceiveMessage", {
                {"QueueUrl", queue.QueueUrl},
                {"WaitTimeSeconds", 1},
                {"MaxNumberOfMessages", 1},
                {"VisibilityTimeout", 43000},
            });

            FederationSqsRequest(fixture, queue.Database, "PurgeQueue", {
                {"QueueUrl", queue.QueueUrl},
            });

            auto receiveJson = FederationSqsRequest(fixture, queue.Database, "ReceiveMessage", {
                {"QueueUrl", queue.QueueUrl},
                {"WaitTimeSeconds", 1},
            });
            UNIT_ASSERT_VALUES_EQUAL(receiveJson["Messages"].GetArray().size(), 0);
        }

        Y_UNIT_TEST_F(TestPurgeQueueWithAtSignInConsumerNameInFederation, TNonFirstClassCitizenFixture) {
            TestPurgeQueueInFederationImpl(*this, "my_topic@my/consumer");
        }

        Y_UNIT_TEST_F(TestPurgeQueueWithLeadingSlashInConsumerNameInFederation, TNonFirstClassCitizenFixture) {
            TestPurgeQueueInFederationImpl(*this, "my_topic@/my/consumer");
        }

        Y_UNIT_TEST_F(TestPurgeQueueNonExistentConsumerInFederation, TNonFirstClassCitizenFixture) {
            CreateFederationTopicWithConsumer(*this);
            const TString database = TString{TNonFirstClassCitizenFixture::FederationDatabase};

            auto purgeJson = FederationSqsRequest(*this, database, "PurgeQueue", {
                {"QueueUrl", MakeFederationWrongQueueUrl()},
            }, 400);
            UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(purgeJson, "__type"), "AWS.SimpleQueueService.NonExistentQueue");
        }

        void TestChangeMessageVisibilityInFederationImpl(
            TNonFirstClassCitizenFixture& fixture,
            const TString& requestQueueName)
        {
            const auto queue = SetupFederationQueue(fixture, requestQueueName);
            constexpr TStringBuf messageBody = "MessageBody-federation-change-visibility";

            FederationSqsRequest(fixture, queue.Database, "SendMessage", {
                {"QueueUrl", queue.QueueUrl},
                {"MessageBody", messageBody},
            });

            auto receiveJson = FederationSqsRequest(fixture, queue.Database, "ReceiveMessage", {
                {"QueueUrl", queue.QueueUrl},
                {"WaitTimeSeconds", 20},
                {"VisibilityTimeout", 60},
            });
            UNIT_ASSERT_VALUES_EQUAL(receiveJson["Messages"].GetArraySafe().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(receiveJson["Messages"][0]["Body"], messageBody);

            const TString receiptHandle = receiveJson["Messages"][0]["ReceiptHandle"].GetString();
            UNIT_ASSERT(!receiptHandle.empty());

            auto changeJson = FederationSqsRequest(fixture, queue.Database, "ChangeMessageVisibility", {
                {"QueueUrl", queue.QueueUrl},
                {"ReceiptHandle", receiptHandle},
                {"VisibilityTimeout", 120},
            });
            UNIT_ASSERT(!changeJson.Has("__type"));
        }

        Y_UNIT_TEST_F(TestChangeMessageVisibilityWithAtSignInConsumerNameInFederation, TNonFirstClassCitizenFixture) {
            TestChangeMessageVisibilityInFederationImpl(*this, "my_topic@my/consumer");
        }

        Y_UNIT_TEST_F(TestChangeMessageVisibilityWithLeadingSlashInConsumerNameInFederation, TNonFirstClassCitizenFixture) {
            TestChangeMessageVisibilityInFederationImpl(*this, "my_topic@/my/consumer");
        }

        Y_UNIT_TEST_F(TestChangeMessageVisibilityNonExistentConsumerInFederation, TNonFirstClassCitizenFixture) {
            const auto queue = SetupFederationQueue(*this, "my_topic@my/consumer");
            constexpr TStringBuf messageBody = "MessageBody-federation-change-visibility-wrong-consumer";

            FederationSqsRequest(*this, queue.Database, "SendMessage", {
                {"QueueUrl", queue.QueueUrl},
                {"MessageBody", messageBody},
            });

            auto receiveJson = FederationSqsRequest(*this, queue.Database, "ReceiveMessage", {
                {"QueueUrl", queue.QueueUrl},
                {"WaitTimeSeconds", 20},
            });
            const TString receiptHandle = receiveJson["Messages"][0]["ReceiptHandle"].GetString();

            auto changeJson = FederationSqsRequest(*this, queue.Database, "ChangeMessageVisibility", {
                {"QueueUrl", MakeFederationWrongQueueUrl()},
                {"ReceiptHandle", receiptHandle},
                {"VisibilityTimeout", 120},
            }, 400);
            UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(changeJson, "__type"), "AWS.SimpleQueueService.NonExistentQueue");
        }

        void TestSendMessageBatchInFederationImpl(
            TNonFirstClassCitizenFixture& fixture,
            const TString& requestQueueName)
        {
            const auto queue = SetupFederationQueue(fixture, requestQueueName);

            auto batchJson = FederationSqsRequest(fixture, queue.Database, "SendMessageBatch", {
                {"QueueUrl", queue.QueueUrl},
                {"Entries", NJson::TJsonArray{
                    NJson::TJsonMap{{"Id", "Id-0"}, {"MessageBody", "MessageBody-federation-batch-0"}},
                    NJson::TJsonMap{{"Id", "Id-1"}, {"MessageBody", "MessageBody-federation-batch-1"}},
                }},
            });
            UNIT_ASSERT_VALUES_EQUAL(batchJson["Successful"].GetArray().size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(batchJson["Failed"].GetArray().size(), 0);
            UNIT_ASSERT(!GetByPath<TString>(batchJson["Successful"][0], "MessageId").empty());
            UNIT_ASSERT(!GetByPath<TString>(batchJson["Successful"][1], "MessageId").empty());
        }

        Y_UNIT_TEST_F(TestSendMessageBatchWithAtSignInConsumerNameInFederation, TNonFirstClassCitizenFixture) {
            TestSendMessageBatchInFederationImpl(*this, "my_topic@my/consumer");
        }

        Y_UNIT_TEST_F(TestSendMessageBatchWithLeadingSlashInConsumerNameInFederation, TNonFirstClassCitizenFixture) {
            TestSendMessageBatchInFederationImpl(*this, "my_topic@/my/consumer");
        }

        void TestChangeMessageVisibilityBatchInFederationImpl(
            TNonFirstClassCitizenFixture& fixture,
            const TString& requestQueueName)
        {
            const auto queue = SetupFederationQueue(fixture, requestQueueName);
            constexpr size_t nMessages = 2;

            FederationSqsRequest(fixture, queue.Database, "SendMessageBatch", {
                {"QueueUrl", queue.QueueUrl},
                {"Entries", NJson::TJsonArray{
                    NJson::TJsonMap{{"Id", "Id-1"}, {"MessageBody", "MessageBody-federation-batch-1"}},
                    NJson::TJsonMap{{"Id", "Id-2"}, {"MessageBody", "MessageBody-federation-batch-2"}},
                }},
            });

            THashMap<TString, TString> receiptHandles;
            while (receiptHandles.size() < nMessages) {
                auto receiveJson = FederationSqsRequest(fixture, queue.Database, "ReceiveMessage", {
                    {"QueueUrl", queue.QueueUrl},
                    {"WaitTimeSeconds", 5},
                    {"MaxNumberOfMessages", 10},
                    {"VisibilityTimeout", 60},
                });
                for (const auto& message : receiveJson["Messages"].GetArray()) {
                    receiptHandles.try_emplace(message["Body"].GetString(), message["ReceiptHandle"].GetString());
                }
            }

            NJson::TJsonArray entries;
            for (const auto& [body, receiptHandle] : receiptHandles) {
                entries.AppendValue(NJson::TJsonMap{
                    {"Id", body},
                    {"ReceiptHandle", receiptHandle},
                    {"VisibilityTimeout", 120},
                });
            }

            auto changeJson = FederationSqsRequest(fixture, queue.Database, "ChangeMessageVisibilityBatch", {
                {"QueueUrl", queue.QueueUrl},
                {"Entries", entries},
            });
            UNIT_ASSERT_VALUES_EQUAL(changeJson["Successful"].GetArray().size(), nMessages);
            UNIT_ASSERT_VALUES_EQUAL(changeJson["Failed"].GetArray().size(), 0);
        }

        Y_UNIT_TEST_F(TestChangeMessageVisibilityBatchWithAtSignInConsumerNameInFederation, TNonFirstClassCitizenFixture) {
            TestChangeMessageVisibilityBatchInFederationImpl(*this, "my_topic@my/consumer");
        }

        Y_UNIT_TEST_F(TestChangeMessageVisibilityBatchWithLeadingSlashInConsumerNameInFederation, TNonFirstClassCitizenFixture) {
            TestChangeMessageVisibilityBatchInFederationImpl(*this, "my_topic@/my/consumer");
        }

        Y_UNIT_TEST_F(TestChangeMessageVisibilityBatchNonExistentConsumerInFederation, TNonFirstClassCitizenFixture) {
            const auto queue = SetupFederationQueue(*this, "my_topic@my/consumer");

            FederationSqsRequest(*this, queue.Database, "SendMessage", {
                {"QueueUrl", queue.QueueUrl},
                {"MessageBody", "MessageBody-federation-change-visibility-batch-wrong-consumer"},
            });

            auto receiveJson = FederationSqsRequest(*this, queue.Database, "ReceiveMessage", {
                {"QueueUrl", queue.QueueUrl},
                {"WaitTimeSeconds", 20},
            });
            const TString receiptHandle = receiveJson["Messages"][0]["ReceiptHandle"].GetString();

            auto changeJson = FederationSqsRequest(*this, queue.Database, "ChangeMessageVisibilityBatch", {
                {"QueueUrl", MakeFederationWrongQueueUrl()},
                {"Entries", NJson::TJsonArray{
                    NJson::TJsonMap{
                        {"Id", "change-id-0"},
                        {"ReceiptHandle", receiptHandle},
                        {"VisibilityTimeout", 120},
                    },
                }},
            }, 400);
            UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(changeJson, "__type"), "AWS.SimpleQueueService.NonExistentQueue");
        }

        void TestGetQueueAttributesInFederationImpl(
            TNonFirstClassCitizenFixture& fixture,
            const TString& requestQueueName)
        {
            const auto queue = SetupFederationQueue(fixture, requestQueueName);
            const TString expectedQueueArnSuffix = std::format(
                "/v1/{}/{}/{}/{}/{}/{}",
                queue.Database.size(),
                queue.Database.c_str(),
                8,
                "my_topic",
                11,
                "my/consumer");

            auto attrsJson = FederationSqsRequest(fixture, queue.Database, "GetQueueAttributes", {
                {"QueueUrl", queue.QueueUrl},
                {"AttributeNames", NJson::TJsonArray{"All"}},
            });
            UNIT_ASSERT(attrsJson["Attributes"].IsDefined());
            UNIT_ASSERT_VALUES_EQUAL(attrsJson["Attributes"]["VisibilityTimeout"], "20");
            UNIT_ASSERT_VALUES_EQUAL(attrsJson["Attributes"]["FifoQueue"], "false");
            UNIT_ASSERT_C(
                GetByPath<TString>(attrsJson["Attributes"], "QueueArn").EndsWith(expectedQueueArnSuffix),
                attrsJson["Attributes"]["QueueArn"].GetString());
            UNIT_ASSERT_GT(attrsJson["Attributes"].GetMapSafe().size(), 3);
        }

        Y_UNIT_TEST_F(TestGetQueueAttributesWithAtSignInConsumerNameInFederation, TNonFirstClassCitizenFixture) {
            TestGetQueueAttributesInFederationImpl(*this, "my_topic@my/consumer");
        }

        Y_UNIT_TEST_F(TestGetQueueAttributesWithLeadingSlashInConsumerNameInFederation, TNonFirstClassCitizenFixture) {
            TestGetQueueAttributesInFederationImpl(*this, "my_topic@/my/consumer");
        }

        Y_UNIT_TEST_F(TestGetQueueAttributesNonExistentConsumerInFederation, TNonFirstClassCitizenFixture) {
            CreateFederationTopicWithConsumer(*this);
            const TString database = TString{TNonFirstClassCitizenFixture::FederationDatabase};

            auto attrsJson = FederationSqsRequest(*this, database, "GetQueueAttributes", {
                {"QueueUrl", MakeFederationWrongQueueUrl()},
                {"AttributeNames", NJson::TJsonArray{"All"}},
            }, 400);
            UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(attrsJson, "__type"), "AWS.SimpleQueueService.NonExistentQueue");
        }

        Y_UNIT_TEST_F(TestListQueues, TFixture) {
            NJson::TJsonMap json;
            json = ListQueues({});
            UNIT_ASSERT(json["QueueUrls"].GetArray().empty());

            const size_t numOfExampleQueues = 5;
            {
                auto driver = MakeDriver(*this);
                TVector<TString> queueUrls;
                for (size_t i = 0; i < numOfExampleQueues; ++i) {
                    Y_ENSURE(CreateTopic(driver, std::format("ExampleQueue-{}", i), "mlp-consumer"));
                }

                bool multiConsumerTopic = CreateTopic(driver, "AnotherQueue", NYdb::NTopic::TCreateTopicSettings()
                    .BeginAddConsumer("regular-consumer").EndAddConsumer()
                    .BeginAddSharedConsumer("ydb-sqs-consumer")
                        .KeepMessagesOrder(false)
                        .DefaultProcessingTimeout(TDuration::Seconds(20))
                    .EndAddConsumer()
                    .BeginAddSharedConsumer("ydb-sqs-consumer-2")
                        .KeepMessagesOrder(false)
                        .DefaultProcessingTimeout(TDuration::Seconds(20))
                    .EndAddConsumer());
                Y_ENSURE(multiConsumerTopic);

                bool regularTopic = CreateTopic(driver, "RegularTopic", NYdb::NTopic::TCreateTopicSettings()
                    .BeginAddConsumer("regular-consumer").EndAddConsumer());
                Y_ENSURE(regularTopic);
            }
            json = ListQueues({});
            UNIT_ASSERT_VALUES_EQUAL(json["QueueUrls"].GetArray().size(), numOfExampleQueues + 2);

            json = ListQueues({{"QueueNamePrefix", ""}});
            UNIT_ASSERT_VALUES_EQUAL(json["QueueUrls"].GetArray().size(), numOfExampleQueues + 2);

            json = ListQueues({{"QueueNamePrefix", "BadPrefix"}});
            UNIT_ASSERT(json["QueueUrls"].GetArray().empty());

            json = ListQueues({{"QueueNamePrefix", "Another"}});
            UNIT_ASSERT_VALUES_EQUAL(json["QueueUrls"].GetArray().size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(GetPathFromFullQueueUrl(json["QueueUrls"][0]), "/v1/5//Root/12/AnotherQueue/16/ydb-sqs-consumer");
            UNIT_ASSERT_VALUES_EQUAL(GetPathFromFullQueueUrl(json["QueueUrls"][1]), "/v1/5//Root/12/AnotherQueue/18/ydb-sqs-consumer-2");

            json = ListQueues({{"QueueNamePrefix", "Ex"}});
            UNIT_ASSERT_VALUES_EQUAL(json["QueueUrls"].GetArray().size(), numOfExampleQueues);
            UNIT_ASSERT_VALUES_EQUAL(GetPathFromFullQueueUrl(json["QueueUrls"][0]), "/v1/5//Root/14/ExampleQueue-0/12/mlp-consumer");

            {
                json = ListQueues({{"MaxResults", 1}});
                UNIT_ASSERT_VALUES_EQUAL(json["QueueUrls"].GetArray().size(), 1);
                UNIT_ASSERT(json.Has("NextToken"));
                TString queueUrl1 = GetPathFromFullQueueUrl(json["QueueUrls"][0]);
                json = ListQueues({{"MaxResults", 1}, {"NextToken", json["NextToken"].GetString()}});
                UNIT_ASSERT_VALUES_EQUAL(json["QueueUrls"].GetArray().size(), 1);
                UNIT_ASSERT(json.Has("NextToken"));
                TString queueUrl2 = GetPathFromFullQueueUrl(json["QueueUrls"][0]);
                UNIT_ASSERT_VALUES_UNEQUAL(queueUrl1, queueUrl2);
            }
        }

        Y_UNIT_TEST_F(TestListQueuesConvertsConsumerNameInFederation, TNonFirstClassCitizenFixture) {
            CreateFederationTopicWithConsumer(*this);
            const TString database = TString{TNonFirstClassCitizenFixture::FederationDatabase};
            auto json = FederationSqsRequest(*this, database, "ListQueues", {});
            const auto& urls = json["QueueUrls"].GetArray();
            UNIT_ASSERT_VALUES_EQUAL(urls.size(), 1);
            const TString listPath = GetPathFromFullQueueUrl(urls[0]);
            UNIT_ASSERT(listPath.Contains("my/consumer"));
            UNIT_ASSERT(!listPath.Contains("my@consumer"));

            auto getJson = FederationSqsRequest(*this, database, "GetQueueUrl", {
                {"QueueName", "my_topic@my/consumer"},
            });
            UNIT_ASSERT_VALUES_EQUAL(listPath, GetPathFromQueueUrlMap(getJson));
        }

        Y_UNIT_TEST_F(TestListQueuesUsesForwardedHost, TFixture) {
            const TString queueName = "ListQueuesForwardedHost";
            const TString consumer = "ydb-sqs-consumer";
            {
                auto driver = MakeDriver(*this);
                Y_ENSURE(CreateTopic(driver, queueName, consumer));
            }

            const TString backendHost = "vla5-2135.lbkx.example.net:8771";
            const TString publicHost = "lbkx.example.net:8443";
            auto json = SendSqsJsonWithHost(
                *this,
                backendHost,
                "ListQueues",
                {{"QueueNamePrefix", queueName}},
                {
                    {"X-Forwarded-Host", publicHost},
                    {"X-Forwarded-Proto", "HTTPS, http"},
                },
                FormAuthorizationStr("ru-central1"));
            const TString expectedPath = std::format(
                "/v1/5//Root/{}/{}/{}/{}",
                queueName.size(), queueName.c_str(), consumer.size(), consumer.c_str());
            const auto& urls = json["QueueUrls"].GetArray();
            UNIT_ASSERT_VALUES_EQUAL(urls.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(
                urls[0].GetString(),
                TStringBuilder() << "https://" << publicHost << expectedPath);
        }

        struct TSqsTopicPaths {
            TString Database = "/Root";
            TString TopicName = "topic1";
            TString TopicPath = Database + "/" + TopicName;
            TString ConsumerName = "consumer";
            TString QueueUrl = std::format("/v1/{}/{}/{}/{}/{}/{}", Database.size(), Database.c_str(), TopicName.size(), TopicName.c_str(), ConsumerName.size(), ConsumerName.c_str());
        };


        Y_UNIT_TEST_F(ClientModificationsSendMessage, TFixture) {
            auto driver = MakeDriver(*this);
            const TSqsTopicPaths path;

            UNIT_ASSERT(CreateTopic(driver, path.TopicName, path.ConsumerName));

            for (bool enableClientModifications : {false, true}) {
                KikimrServer->GetRuntime()->GetAppData().FeatureFlags.SetEnableClientModifications(enableClientModifications);
                auto single = SendMessage({{"QueueUrl", path.QueueUrl}, {"MessageBody", "single"}}, enableClientModifications ? 200 : 400);
                auto batch = SendMessageBatch({
                    {"QueueUrl", path.QueueUrl},
                    {"Entries", NJson::TJsonArray{
                        NJson::TJsonMap{{"Id", "small"}, {"MessageBody", "batch"}},
                        NJson::TJsonMap{{"Id", "large"}, {"MessageBody", TString(NKikimr::NSQS::TLimits::MaxMessageSize - 1, 'x')}}
                    }}
                }, enableClientModifications ? 200 : 400);

                if (enableClientModifications) {
                    UNIT_ASSERT(!GetByPath<TString>(single, "MessageId").empty());
                    UNIT_ASSERT_VALUES_EQUAL(batch["Successful"].GetArray().size(), 2);
                } else {
                    for (const auto* result : {&single, &batch}) {
                        UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(*result, "__type"), "AccessDeniedException");
                        UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(*result, "message"), "Client data writes are disabled");
                    }
                }
            }
        }

        Y_UNIT_TEST_F(TestSendMessage, TFixture) {
            auto driver = MakeDriver(*this);
            const TSqsTopicPaths path;

            bool a = CreateTopic(driver, path.TopicName, path.ConsumerName);
            UNIT_ASSERT(a);

            auto json0 = SendMessage({
                {"QueueUrl", path.QueueUrl},
                {"MessageBody", "MessageBody-0"},
            });
            UNIT_ASSERT(!GetByPath<TString>(json0, "SequenceNumber").empty());
            UNIT_ASSERT(!GetByPath<TString>(json0, "MD5OfMessageBody").empty());
            UNIT_ASSERT(!GetByPath<TString>(json0, "MessageId").empty());

            auto json1 = SendMessage({
                {"QueueUrl", path.QueueUrl},
                {"MessageBody", ""},
                {"DelaySeconds", 900},
            });
            UNIT_ASSERT(!GetByPath<TString>(json1, "SequenceNumber").empty());
            UNIT_ASSERT(!GetByPath<TString>(json1, "MD5OfMessageBody").empty());
            UNIT_ASSERT(!GetByPath<TString>(json1, "MessageId").empty());
            constexpr TStringBuf emptyStringHash = "d41d8cd98f00b204e9800998ecf8427e";
            UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(json1, "MD5OfMessageBody"), emptyStringHash);
            UNIT_ASSERT_VALUES_UNEQUAL(GetByPath<TString>(json0, "MessageId"), GetByPath<TString>(json1, "MessageId"));

            const auto messages = ReadMessagesSync(driver, path.TopicPath, false, 2, TDuration::Minutes(5));
            UNIT_ASSERT_VALUES_EQUAL(messages.size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(messages[0].GetData(), "MessageBody-0");
            UNIT_ASSERT_VALUES_EQUAL(messages[1].GetData(), "");
        }

        Y_UNIT_TEST_F(TestSendMessageZeroDelayOverridesConsumerDelay, TFixture) {
            auto driver = MakeDriver(*this);
            const TSqsTopicPaths path;

            NYdb::NTopic::TCreateTopicSettings settings;
            settings.BeginAddSharedConsumer(path.ConsumerName)
                .KeepMessagesOrder(false)
                .ReceiveMessageDelay(TDuration::Minutes(10))
                .EndAddConsumer();
            UNIT_ASSERT(CreateTopic(driver, path.TopicName, settings));

            SendMessage({{"QueueUrl", path.QueueUrl}, {"MessageBody", "consumer-delay"}});
            SendMessage({{"QueueUrl", path.QueueUrl}, {"MessageBody", "zero-delay"}, {"DelaySeconds", 0}});

            auto json = ReceiveMessage({{"QueueUrl", path.QueueUrl}, {"WaitTimeSeconds", 10}, {"MaxNumberOfMessages", 10}});
            UNIT_ASSERT_VALUES_EQUAL(json["Messages"].GetArray().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(json["Messages"][0]["Body"].GetString(), "zero-delay");
        }

        TString FormatCounterLabels(const TVector<std::pair<TString, TString>>& labels) {
            TStringBuilder out;
            for (size_t i = 0; i < labels.size(); ++i) {
                if (i > 0) {
                    out << ", ";
                }
                out << labels[i].first << "=" << labels[i].second;
            }
            return out;
        }

        const NJson::TJsonValue* FindCounterSensor(
            const NJson::TJsonValue& counters,
            const TVector<std::pair<TString, TString>>& requiredLabels)
        {
            const NJson::TJsonValue* found = nullptr;
            for (const auto& sensor : counters["sensors"].GetArraySafe()) {
                if (!sensor.Has("labels") || !sensor["labels"].IsMap()) {
                    continue;
                }
                const auto& labels = sensor["labels"].GetMapSafe();
                bool match = true;
                for (const auto& [key, value] : requiredLabels) {
                    auto it = labels.find(key);
                    if (it == labels.end() || it->second.GetStringRobust() != value) {
                        match = false;
                        break;
                    }
                }
                if (match) {
                    UNIT_ASSERT_C(!found, "duplicate sensor for " << FormatCounterLabels(requiredLabels));
                    found = &sensor;
                }
            }
            return found;
        }

        TString DumpSqsSensors(const NJson::TJsonValue& counters) {
            TStringBuilder out;
            for (const auto& sensor : counters["sensors"].GetArraySafe()) {
                if (!sensor.Has("labels") || !sensor["labels"].IsMap()) {
                    continue;
                }
                const auto name = sensor["labels"]["name"].GetStringRobust();
                if (name.StartsWith("api.sqs.")) {
                    out << NJson::WriteJson(sensor, true, true, true) << "\n";
                }
            }
            return out;
        }

        void AssertSqsHttpSensor(
            const NJson::TJsonValue& counters,
            const TSqsTopicPaths& path,
            const TString& name,
            const TString& method,
            const TVector<std::pair<TString, TString>>& extraLabels = {})
        {
            TVector<std::pair<TString, TString>> required{
                {"name", name},
                {"method", method},
                {"cloud_id", "cloud4"},
                {"folder_id", "folder4"},
                {"database_id", "database4"},
                {"database", path.Database},
                {"topic", path.TopicName},
                {"consumer", path.ConsumerName},
            };
            required.insert(required.end(), extraLabels.begin(), extraLabels.end());
            const auto* sensor = FindCounterSensor(counters, required);
            UNIT_ASSERT_C(sensor, "missing sensor " << name << " method=" << method
                << " extra=[" << FormatCounterLabels(extraLabels) << "]\nSQS sensors:\n"
                << DumpSqsSensors(counters));
        }

        Y_UNIT_TEST_F(TestCounters, TFixture) {
            auto driver = MakeDriver(*this);
            const TSqsTopicPaths path;
            UNIT_ASSERT(CreateTopic(driver, path.TopicName, path.ConsumerName));

            SendMessage({
                {"QueueUrl", path.QueueUrl},
                {"MessageBody", "MessageBody-0"},
            });

            const auto counters = NKikimr::NPersQueueTests::SendQuery(MonPort, "/counters/json");
            AssertSqsHttpSensor(counters, path, "api.sqs.request.count", "SendMessage");
            AssertSqsHttpSensor(counters, path, "api.sqs.response.count", "SendMessage", {{"code", "200"}});
            AssertSqsHttpSensor(counters, path, "api.sqs.response.bytes", "SendMessage", {{"code", "200"}});
            AssertSqsHttpSensor(counters, path, "api.sqs.response.duration_milliseconds", "SendMessage");
        }

        Y_UNIT_TEST_F(TestSendMessageBadQueueUrl, TFixture) {
            auto json0 = SendMessage({
                {"QueueUrl", ""},
                {"MessageBody", "MessageBody-0"}
            }, 400);
            UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(json0, "__type"), "MissingParameter");

            auto json1 = SendMessage({
                {"QueueUrl", NON_EXISTING_QUEUE_URL},
                {"MessageBody", "MessageBody-0"}
            }, 400);
            UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(json1, "__type"), "AWS.SimpleQueueService.NonExistentQueue");
        }

        // AWS Java SDK v1 posts operations that carry QueueUrl to the path of that absolute URL.
        Y_UNIT_TEST_F(TestAwsSdkSendMessageUsesQueueUrlPath, TFixture) {
            const TString queueName = "SdkQueueUrlJson";
            auto created = CreateQueue({{"QueueName", queueName}});
            const TString queueUrl = GetByPath<TString>(created, "QueueUrl");
            const TString queuePath = GetPathFromFullQueueUrl(queueUrl);
            UNIT_ASSERT(queuePath.StartsWith("/v1/"));
            UNIT_ASSERT(queuePath.Contains("//"));

            auto ok = SendMessage({
                {"QueueUrl", queueUrl},
                {"MessageBody", "via-database-endpoint"},
            });
            UNIT_ASSERT(!GetByPath<TString>(ok, "MessageId").empty());

            NJson::TJsonMap request{
                {"QueueUrl", queueUrl},
                {"MessageBody", "via-queue-url-path"},
            };
            auto res = SendHttpRequest(
                queuePath,
                "AmazonSQS.SendMessage",
                request,
                FormAuthorizationStr("ru-central1"));
            UNIT_ASSERT_VALUES_EQUAL_C(res.HttpCode, 200, res.Body);
            NJson::TJsonMap json;
            UNIT_ASSERT(NJson::ReadJsonTree(res.Body, &json, true));
            UNIT_ASSERT(!GetByPath<TString>(json, "MessageId").empty());

            // Java SDK 1.12.797 escapes the database's leading slash as %2F.
            // The JSON body still carries QueueUrl with a literal slash.
            const TString encodedPath = EncodeJavaSdkQueueTarget(queuePath);
            UNIT_ASSERT_C(encodedPath.Contains("%2F"), encodedPath);
            UNIT_ASSERT_C(!encodedPath.Contains("//"), encodedPath);
            auto encoded = SendHttpRequest(
                encodedPath,
                "AmazonSQS.SendMessage",
                NJson::TJsonMap{
                    {"QueueUrl", queueUrl},
                    {"MessageBody", "via-encoded-queue-url-path"},
                },
                FormAuthorizationStr("ru-central1"));
            UNIT_ASSERT_VALUES_EQUAL_C(encoded.HttpCode, 200, encoded.Body);
            NJson::TJsonMap encodedJson;
            UNIT_ASSERT(NJson::ReadJsonTree(encoded.Body, &encodedJson, true));
            UNIT_ASSERT(!GetByPath<TString>(encodedJson, "MessageId").empty());

            const TString otherDatabaseQueueUrl =
                "http://example.amazonaws.com/v1/6//Other/4/name/16/ydb-sqs-consumer";
            auto mismatch = SendHttpRequest(
                queuePath,
                "AmazonSQS.SendMessage",
                NJson::TJsonMap{
                    {"QueueUrl", otherDatabaseQueueUrl},
                    {"MessageBody", "other-database"},
                },
                FormAuthorizationStr("ru-central1"));
            UNIT_ASSERT_VALUES_EQUAL_C(mismatch.HttpCode, 400, mismatch.Body);
            NJson::TJsonMap mismatchJson;
            UNIT_ASSERT(NJson::ReadJsonTree(mismatch.Body, &mismatchJson, true));
            UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(mismatchJson, "__type"), "AccessDeniedException");
            UNIT_ASSERT_VALUES_EQUAL(
                GetByPath<TString>(mismatchJson, "message"),
                "Queue url database  /Other doesn't belong to /Root");
        }

        // Some SDKs collapse "//" in the QueueUrl, in the body as well as in the request path.
        Y_UNIT_TEST_F(TestQueueUrlWithCollapsedSlashes, TFixture) {
            const TString queueName = "CollapsedQueueUrlJson";
            CreateQueue({{"QueueName", queueName}});

            // An absolute topic name gives a QueueUrl with two "//".
            for (const TString& name : {queueName, "/Root/" + queueName, "/Root//" + queueName}) {
                auto json = GetQueueUrl({{"QueueName", name}});
                const TString queuePath = GetPathFromFullQueueUrl(GetByPath<TString>(json, "QueueUrl"));
                UNIT_ASSERT_C(queuePath.Contains("//"), queuePath);
                const TString collapsedPath = CollapseQueueUrlPath(queuePath);
                UNIT_ASSERT_C(!collapsedPath.Contains("//"), collapsedPath);
                const TString collapsedUrl = "http://example.amazonaws.com" + collapsedPath;

                for (const TString& requestPath : {TString("/Root"), queuePath, collapsedPath}) {
                    const TString body = TStringBuilder() << name << " via " << requestPath;
                    auto res = SendHttpRequest(
                        requestPath,
                        "AmazonSQS.SendMessage",
                        NJson::TJsonMap{{"QueueUrl", collapsedUrl}, {"MessageBody", body}},
                        FormAuthorizationStr("ru-central1"));
                    UNIT_ASSERT_VALUES_EQUAL_C(res.HttpCode, 200, requestPath << ": " << res.Body);

                    json = ReceiveMessage({{"QueueUrl", collapsedUrl}, {"WaitTimeSeconds", 20}});
                    UNIT_ASSERT_VALUES_EQUAL(json["Messages"].GetArray().size(), 1);
                    UNIT_ASSERT_VALUES_EQUAL(json["Messages"][0]["Body"].GetString(), body);
                    DeleteMessage({
                        {"QueueUrl", collapsedUrl},
                        {"ReceiptHandle", json["Messages"][0]["ReceiptHandle"].GetString()},
                    });
                }
            }

            // The database check works on the restored name.
            auto mismatch = SendMessage({
                {"QueueUrl", "http://example.amazonaws.com/v1/6/Other/4/name/16/ydb-sqs-consumer"},
                {"MessageBody", "other-database"},
            }, 400);
            UNIT_ASSERT_VALUES_EQUAL(
                GetByPath<TString>(mismatch, "message"),
                "Queue url database  /Other doesn't belong to /Root");
        }

        Y_UNIT_TEST_F(TestSendMessageTooBig, TFixture) {
            auto driver = MakeDriver(*this);
            const TSqsTopicPaths path;

            bool a = CreateTopic(driver, path.TopicName, path.ConsumerName);
            UNIT_ASSERT(a);
            auto json0 = SendMessage({
                {"QueueUrl", path.QueueUrl},
                {"MessageBody", TString(2_MB, 'x')},
            },  400);
            UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(json0, "__type"), "InvalidParameterValue");
        }

        // Same scenario as TopicAutoscaling.PartitionSplit_AutosplitByLoad_KllSketchBasedSplit; partitioning key is MessageGroupId.
        // Message body is capped at NSQS::TLimits::MaxMessageSize (~256 KiB), so we send more messages per phase than the topic ut.
        // autopartitioning_manager: writeSpeedUsagePercent = SumWrittenBytes * 100 / (ScaleThresholdSeconds * WriteSpeedInBytesPerSecond);
        // must be >= UpUtilizationPercent. Cap WriteSpeed at a PQConfig-allowed value (see InitKikimr AddValidWriteSpeedLimitsKbPerSec)
        // so ~one max-sized message per 1s stabilization window yields high utilization and NEED_SPLIT together with KLL keys.
        Y_UNIT_TEST_F(PartitionSplit_AutosplitByLoad_KllSketchBasedSplit_MessageGroupId, THttpProxyTestMockForSQSTopicWithKllAutosplit) {
            static constexpr std::array<const char*, 7> MessageGroupKeys = {
                "kll-sketch-key-a",
                "kll-sketch-key-b",
                "kll-sketch-key-c",
                "kll-sketch-key-d",
                "kll-sketch-key-e",
                "kll-sketch-key-f",
                "kll-sketch-key-g",
            };

            struct TKllAutosplitPaths {
                TString Database = "/Root";
                TString TopicName = "sqs_kll_autosplit_topic";
                TString ConsumerName = "sqs_kll_autosplit_consumer";
                TString QueueUrl = std::format("/v1/{}/{}/{}/{}/{}/{}", Database.size(), Database.c_str(), TopicName.size(), TopicName.c_str(), ConsumerName.size(), ConsumerName.c_str());
            };

            auto driver = MakeDriver(*this);
            const TKllAutosplitPaths path;

            constexpr ui64 partitionWriteSpeedBytesPerSec = 512 * 1_KB;

            NYdb::NTopic::TCreateTopicSettings createSettings;
            createSettings
                .BeginAddSharedConsumer(path.ConsumerName)
                    .KeepMessagesOrder(false)
                    .DefaultProcessingTimeout(TDuration::Seconds(20))
                .EndAddConsumer()
                .BeginConfigurePartitioningSettings()
                .MinActivePartitions(1)
                .MaxActivePartitions(100)
                    .BeginConfigureAutoPartitioningSettings()
                    .UpUtilizationPercent(1)
                    .DownUtilizationPercent(1)
                    .StabilizationWindow(TDuration::Seconds(1))
                    .Strategy(NYdb::NTopic::EAutoPartitioningStrategy::ScaleUp)
                    .EndConfigureAutoPartitioningSettings()
                .EndConfigurePartitioningSettings()
                .PartitionWriteSpeedBytesPerSecond(partitionWriteSpeedBytesPerSec)
                .PartitionWriteBurstBytes(partitionWriteSpeedBytesPerSec);
            UNIT_ASSERT(CreateTopic(driver, path.TopicName, createSettings));

            TTopicClient topicClient(driver);
            auto describeResult = topicClient.DescribeTopic(path.TopicName).GetValueSync();
            UNIT_ASSERT_C(describeResult.IsSuccess(), describeResult);
            UNIT_ASSERT_VALUES_EQUAL(describeResult.GetTopicDescription().GetPartitions().size(), 1);

            auto describePartitionCount = [&]() -> size_t {
                auto d = topicClient.DescribeTopic(path.TopicName).GetValueSync();
                UNIT_ASSERT_C(d.IsSuccess(), d);
                return d.GetTopicDescription().GetPartitions().size();
            };

            // Autosplit is async: balancer may skip TEvPartitionScaleStatusChanged with
            // "partition ... not found" until PartitionGraph updates after a prior split; the
            // partition then stays NEED_SPLIT without re-sending the direct event. Allow time
            // for stats-driven retries and SchemeShard alters (debug builds are slow).
            auto waitAtLeastPartitions = [&](size_t minPartitions, TDuration maxWait) -> size_t {
                const TInstant deadline = TInstant::Now() + maxWait;
                size_t last = describePartitionCount();
                while (last < minPartitions && TInstant::Now() < deadline) {
                    Sleep(TDuration::Seconds(1));
                    last = describePartitionCount();
                }
                return last;
            };

            auto sendMessage = [&](const TString& body, ui64 seqNo) {
                SendMessageWithRetries({
                    {"QueueUrl", path.QueueUrl},
                    {"MessageBody", body},
                    {"MessageGroupId", TString(MessageGroupKeys[seqNo % MessageGroupKeys.size()])},
                });
            };

            // SQS SendMessage caps body (+ attributes) at NSQS::TLimits::MaxMessageSize (256 KiB); topic ut uses 1 MiB.
            const TString msg(NKikimr::NSQS::TLimits::MaxMessageSize - 1, 'a');

            {
                for (ui64 seq = 1; seq <= 2; ++seq) {
                    sendMessage(msg, seq);
                }
                auto partitionsCount = waitAtLeastPartitions(3, TDuration::Seconds(45));
                UNIT_ASSERT_C(partitionsCount >= 3, "partitions: " << partitionsCount << " expected: >= 3");
            }
            {
                for (ui64 seq = 3; seq <= 6; ++seq) {
                    sendMessage(msg, seq);
                }
                auto partitionsCount = waitAtLeastPartitions(5, TDuration::Seconds(60));
                UNIT_ASSERT_C(partitionsCount >= 5, "partitions: " << partitionsCount << " expected: >= 5");
            }
            {
                for (ui64 seq = 7; seq <= 10; ++seq) {
                    sendMessage(msg, seq);
                }
                auto partitionsCount = waitAtLeastPartitions(7, TDuration::Seconds(60));
                UNIT_ASSERT_C(partitionsCount >= 7, "partitions: " << partitionsCount << " expected: >= 7");
            }
        }

        Y_UNIT_TEST_F(TestSendMessageBatch, TFixture) {
            auto driver = MakeDriver(*this);
            const TSqsTopicPaths path;

            bool a = CreateTopic(driver, path.TopicName, path.ConsumerName);
            UNIT_ASSERT(a);

            auto json = SendMessageBatch({
                {"QueueUrl", path.QueueUrl},
                {"Entries", NJson::TJsonArray{
                    NJson::TJsonMap{
                        {"Id", "Id-0"},
                        {"MessageBody", "MessageBody-0"},
                        {"MessageGroupId", "MessageGroupId-0"},
                        {"MessageAttributes", NJson::TJsonMap{
                            {"SomeAttribute", NJson::TJsonMap{
                                {"DataType", "String"},
                                {"StringValue", "1"}
                            }}
                        }}
                    },
                    NJson::TJsonMap{{"Id", "Id-1"}, {"MessageBody", "MessageBody-1"}, {"MessageGroupId", "MessageGroupId-1"}},
                    NJson::TJsonMap{{"Id", "Id-2"}, {"MessageBody", TString(2_MB, 'a')}},
                    NJson::TJsonMap{{"Id", "Id-3"}, {"MessageBody", "MessageBody-3"}},

                }}
            });

            Cerr << (TStringBuilder() << "json = " << WriteJson(json, true, true) << '\n');
            UNIT_ASSERT_VALUES_EQUAL(json["Successful"].GetArray().size(), 3);
            auto succesful0 = json["Successful"][0];
            UNIT_ASSERT_VALUES_EQUAL(succesful0["Id"], "Id-0");
            UNIT_ASSERT(!GetByPath<TString>(succesful0, "MD5OfMessageAttributes").empty());
            UNIT_ASSERT(!GetByPath<TString>(succesful0, "MD5OfMessageBody").empty());
            UNIT_ASSERT(!GetByPath<TString>(succesful0, "MessageId").empty());

            UNIT_ASSERT_VALUES_EQUAL(json["Successful"][1]["Id"], "Id-1");
            UNIT_ASSERT_VALUES_EQUAL(json["Successful"][2]["Id"], "Id-3");

            UNIT_ASSERT_VALUES_EQUAL(json["Failed"].GetArray().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(json["Failed"][0]["Id"], "Id-2");


            const auto messages = ReadMessagesSync(driver, path.TopicPath, false, 3, TDuration::Minutes(5));
            UNIT_ASSERT_VALUES_EQUAL(messages.size(), 3);
            UNIT_ASSERT_VALUES_EQUAL(messages[0].GetData(), "MessageBody-0");
            UNIT_ASSERT_VALUES_EQUAL(messages[1].GetData(), "MessageBody-1");
            UNIT_ASSERT_VALUES_EQUAL(messages[2].GetData(), "MessageBody-3");
        }


        Y_UNIT_TEST_F(TestSendMessageBatchEmpty, TFixture) {
            auto driver = MakeDriver(*this);
            const TSqsTopicPaths path;

            bool a = CreateTopic(driver, path.TopicName, path.ConsumerName);
            UNIT_ASSERT(a);

            auto json = SendMessageBatch({
                {"QueueUrl", path.QueueUrl},
                {"Entries", NJson::TJsonArray{
                }}
            }, 400);
            UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(json, "__type"), "AWS.SimpleQueueService.EmptyBatchRequest");
        }

        Y_UNIT_TEST_F(TestSendMessageBatchLong, TFixture) {
            auto driver = MakeDriver(*this);
            const TSqsTopicPaths path;
            bool a = CreateTopic(driver, path.TopicName, path.ConsumerName);
            UNIT_ASSERT(a);

            auto json = SendMessageBatch({
                {"QueueUrl", path.QueueUrl},
                {"Entries", NJson::TJsonArray{
                    NJson::TJsonMap{{"Id", "Id-1"}, {"MessageBody", "MessageBody-1"}, {"MessageGroupId", "MessageGroupId-1"}},
                    NJson::TJsonMap{{"Id", "Id-2"}, {"MessageBody", "MessageBody-2"}, {"MessageGroupId", "MessageGroupId-2"}},
                    NJson::TJsonMap{{"Id", "Id-3"}, {"MessageBody", "MessageBody-3"}, {"MessageGroupId", "MessageGroupId-3"}},
                    NJson::TJsonMap{{"Id", "Id-4"}, {"MessageBody", "MessageBody-4"}, {"MessageGroupId", "MessageGroupId-4"}},
                    NJson::TJsonMap{{"Id", "Id-5"}, {"MessageBody", "MessageBody-5"}, {"MessageGroupId", "MessageGroupId-5"}},
                    NJson::TJsonMap{{"Id", "Id-6"}, {"MessageBody", "MessageBody-6"}, {"MessageGroupId", "MessageGroupId-6"}},
                    NJson::TJsonMap{{"Id", "Id-7"}, {"MessageBody", "MessageBody-7"}, {"MessageGroupId", "MessageGroupId-7"}},
                    NJson::TJsonMap{{"Id", "Id-8"}, {"MessageBody", "MessageBody-8"}, {"MessageGroupId", "MessageGroupId-8"}},
                    NJson::TJsonMap{{"Id", "Id-9"}, {"MessageBody", "MessageBody-9"}, {"MessageGroupId", "MessageGroupId-9"}},
                    NJson::TJsonMap{{"Id", "Id-a"}, {"MessageBody", "MessageBody-a"}, {"MessageGroupId", "MessageGroupId-a"}},
                    NJson::TJsonMap{{"Id", "Id-b"}, {"MessageBody", "MessageBody-b"}, {"MessageGroupId", "MessageGroupId-b"}},
                }
            }}, 400);
            UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(json, "__type"), "AWS.SimpleQueueService.TooManyEntriesInBatchRequest");
        }


        static constexpr std::initializer_list<std::pair<TStringBuf, TStringBuf>> CommonReceiveMessageAttributes{
            {"MD5OfMessageBody", "MD5OfBody"},
            {"MessageId", "MessageId"},
        };

        static void CompareCommonSendAndReceivedAttrubutes(const NJson::TJsonValue& jsonSend, const NJson::TJsonValue& jsonReceived, TStringBuf caseName = {}) {
            for (const auto& [keyS, keyR] : CommonReceiveMessageAttributes) {
                UNIT_ASSERT_VALUES_EQUAL_C(GetByPath<TString>(jsonSend, keyS), GetByPath<TString>(jsonReceived, keyR), LabeledOutput(keyS, caseName));
            }
        }

        Y_UNIT_TEST_F(TestReceiveMessageEmpty, TFixture) {
            auto driver = MakeDriver(*this);
            const TSqsTopicPaths path;
            bool a = CreateTopic(driver, path.TopicName, path.ConsumerName);
            UNIT_ASSERT(a);

            auto jsonReceived = ReceiveMessage({{"QueueUrl", path.QueueUrl}, {"WaitTimeSeconds", 1}});
            UNIT_ASSERT_VALUES_EQUAL(jsonReceived["Messages"].GetArray().size(), 0);
        }

        Y_UNIT_TEST_F(TestReceiveMessageInvalidQueueUrl, TFixture) {
            auto jsonReceived = ReceiveMessage({{"QueueUrl", "/invalid/queue/url/"}, {"WaitTimeSeconds", 1}}, 400);
            TString resultType = GetByPath<TString>(jsonReceived, "__type");
            UNIT_ASSERT_VALUES_EQUAL(resultType, "InvalidArgumentException");
        }

        Y_UNIT_TEST_F(TestReceiveMessageNonExistingQueue, TFixture) {
            auto jsonReceived = ReceiveMessage({{"QueueUrl", NON_EXISTING_QUEUE_URL}, {"WaitTimeSeconds", 1}}, 400);
            TString resultType = GetByPath<TString>(jsonReceived, "__type");
            UNIT_ASSERT_VALUES_EQUAL(resultType, "AWS.SimpleQueueService.NonExistentQueue");
        }

        Y_UNIT_TEST_F(TestReceiveMessageInvalidSize, TFixture) {
            auto driver = MakeDriver(*this);
            const TSqsTopicPaths path;
            bool a = CreateTopic(driver, path.TopicName, path.ConsumerName);
            UNIT_ASSERT(a);

            for (int num : {-10, 0, 50, Max<int>(), Min<int>()}) {
                auto jsonReceived = ReceiveMessage({{"QueueUrl", path.QueueUrl}, {"WaitTimeSeconds", 1}, {"MaxNumberOfMessages", num}}, 400);
                TString resultType = GetByPath<TString>(jsonReceived, "__type");
                UNIT_ASSERT_VALUES_EQUAL_C(resultType, "InvalidParameterValue", LabeledOutput(num)) ;
            }
        }

        Y_UNIT_TEST_F(TestReceiveMessage, TFixture) {
            auto driver = MakeDriver(*this);
            const TSqsTopicPaths path;
            bool a = CreateTopic(driver, path.TopicName, path.ConsumerName);
            UNIT_ASSERT(a);

            auto jsonSend = SendMessage({
                {"QueueUrl", path.QueueUrl},
                {"MessageBody", "MessageBody-0"},
            });

            auto jsonReceived = ReceiveMessage({{"QueueUrl", path.QueueUrl}, {"WaitTimeSeconds", 20}});
            UNIT_ASSERT_VALUES_EQUAL(jsonReceived["Messages"].GetArraySafe().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(jsonReceived["Messages"][0]["Body"], "MessageBody-0");
            CompareCommonSendAndReceivedAttrubutes(jsonSend, jsonReceived["Messages"][0]);
            // Second call during visibility timeout
            jsonReceived = ReceiveMessage({{"QueueUrl", path.QueueUrl}, {"WaitTimeSeconds", 1}});
            UNIT_ASSERT_VALUES_EQUAL(jsonReceived["Messages"].GetArray().size(), 0);
        }

        Y_UNIT_TEST_F(TestReceiveMessageKafkaBatches, TWithTopicBatchingFixture) {
            auto driver = MakeDriver(*this);
            const TSqsTopicPaths path;
            bool a = CreateTopic(driver, path.TopicName, path.ConsumerName);
            UNIT_ASSERT(a);

            NYdb::NTopic::TTopicClient topicClient(driver);
            constexpr size_t dataSize = 16;
            NKikimr::NPQ::NTest::WriteKafkaBatchMessages(
                topicClient,
                path.TopicPath,
                "sqs-batch-producer",
                dataSize,
                3,
                {
                    {1, 3, 'a'},
                    {4, 3, 'b'},
                    {7, 3, 'c'},
                });

            const TVector<char> expectedFills = {'a', 'b', 'c'};
            const TVector<ui64> expectedBaseOffsets = {0, 3, 6};
            size_t receivedCount = 0;
            while (receivedCount < 3) {
                auto jsonReceived = ReceiveMessage({
                    {"QueueUrl", path.QueueUrl},
                    {"WaitTimeSeconds", 20},
                    {"MaxNumberOfMessages", 10},
                });
                const auto& messages = jsonReceived["Messages"].GetArraySafe();
                UNIT_ASSERT_C(!messages.empty(), "received " << receivedCount << " messages");

                for (const auto& message : messages) {
                    UNIT_ASSERT_C(receivedCount < expectedFills.size(), LabeledOutput(receivedCount));
                    UNIT_ASSERT_VALUES_EQUAL(
                        message["Attributes"]["BodyEncoding"].GetString(),
                        ToString(static_cast<int>(Ydb::Topic::CODEC_BATCH_KAFKA)));
                    NKafka::NTest::AssertKafkaBatchPayload(
                        Base64Decode(message["Body"].GetString()),
                        3,
                        expectedFills[receivedCount],
                        dataSize,
                        expectedBaseOffsets[receivedCount]);
                    ++receivedCount;
                }
            }

            auto jsonReceived = ReceiveMessage({{"QueueUrl", path.QueueUrl}, {"WaitTimeSeconds", 1}});
            UNIT_ASSERT_VALUES_EQUAL(jsonReceived["Messages"].GetArray().size(), 0);
        }

        Y_UNIT_TEST_F(TestDeleteKafkaBatchMiddleOffsetDoesNotDeleteBatch, TWithTopicBatchingFixture) {
            auto driver = MakeDriver(*this);
            const TSqsTopicPaths path;
            bool a = CreateTopic(driver, path.TopicName, path.ConsumerName);
            UNIT_ASSERT(a);

            NYdb::NTopic::TTopicClient topicClient(driver);
            constexpr size_t dataSize = 16;
            NKikimr::NPQ::NTest::WriteKafkaBatchMessages(
                topicClient,
                path.TopicPath,
                "sqs-batch-middle-delete-producer",
                dataSize,
                3,
                {
                    {1, 3, 'a'},
                });

            auto jsonReceived = ReceiveMessage({
                {"QueueUrl", path.QueueUrl},
                {"WaitTimeSeconds", 20},
            });
            UNIT_ASSERT_VALUES_EQUAL(jsonReceived["Messages"].GetArraySafe().size(), 1);

            const auto& message = jsonReceived["Messages"][0];
            const TString receiptHandle = message["ReceiptHandle"].GetString();
            auto messageId = NKikimr::NSqsTopic::V1::DeserializeReceipt(receiptHandle);
            UNIT_ASSERT_C(messageId.has_value(), messageId.error());

            NKafka::NTest::AssertKafkaBatchPayload(Base64Decode(message["Body"].GetString()), 3, 'a', dataSize, 0);

            const TString middleReceiptHandle = NKikimr::NSqsTopic::V1::SerializeReceipt({
                .PartitionId = messageId->PartitionId,
                .Offset = messageId->Offset + 1,
            });
            DeleteMessage({{"QueueUrl", path.QueueUrl}, {"ReceiptHandle", middleReceiptHandle}});

            ChangeMessageVisibility({
                {"QueueUrl", path.QueueUrl},
                {"ReceiptHandle", receiptHandle},
                {"VisibilityTimeout", 0},
            });

            jsonReceived = ReceiveMessage({
                {"QueueUrl", path.QueueUrl},
                {"WaitTimeSeconds", 20},
            });
            UNIT_ASSERT_VALUES_EQUAL(jsonReceived["Messages"].GetArraySafe().size(), 1);
            NKafka::NTest::AssertKafkaBatchPayload(Base64Decode(jsonReceived["Messages"][0]["Body"].GetString()), 3, 'a', dataSize, 0);

            DeleteMessage({{"QueueUrl", path.QueueUrl}, {"ReceiptHandle", jsonReceived["Messages"][0]["ReceiptHandle"].GetString()}});

            jsonReceived = ReceiveMessage({{"QueueUrl", path.QueueUrl}, {"WaitTimeSeconds", 1}});
            UNIT_ASSERT_VALUES_EQUAL(jsonReceived["Messages"].GetArray().size(), 0);
        }

        Y_UNIT_TEST_F(TestReceiveMessageZstdCompressed, TFixture) {
            auto driver = MakeDriver(*this);
            const TSqsTopicPaths path;
            bool a = CreateTopic(driver, path.TopicName, path.ConsumerName);
            UNIT_ASSERT(a);

            const TString messageBody = "MessageBody-0";
            WriteMessageViaTopicSdk(driver, path.TopicPath, messageBody, NYdb::NTopic::ECodec::ZSTD);

            auto jsonReceived = ReceiveMessage({{"QueueUrl", path.QueueUrl}, {"WaitTimeSeconds", 20}});
            UNIT_ASSERT_VALUES_EQUAL(jsonReceived["Messages"].GetArraySafe().size(), 1);

            const auto& message = jsonReceived["Messages"][0];
            UNIT_ASSERT_VALUES_EQUAL(message["Attributes"]["BodyEncoding"].GetString(), "zstd");

            const NYdb::NTopic::ICodec* codec = NYdb::NTopic::TCodecMap::GetTheCodecMap().GetOrThrow(
                static_cast<uint32_t>(NYdb::NTopic::ECodec::ZSTD));
            const TString decompressed = codec->Decompress(Base64Decode(message["Body"].GetString()));
            UNIT_ASSERT_VALUES_EQUAL(decompressed, messageBody);
        }

        Y_UNIT_TEST_F(TestReceiveMessageNotUtf8, TFixture) {
            auto driver = MakeDriver(*this);
            const TSqsTopicPaths path;
            bool a = CreateTopic(driver, path.TopicName, path.ConsumerName);
            UNIT_ASSERT(a);

            const TString messageBody = "\xc3\x28";
            WriteMessageViaTopicSdk(driver, path.TopicPath, messageBody, NYdb::NTopic::ECodec::RAW);

            auto jsonReceived = ReceiveMessage({{"QueueUrl", path.QueueUrl}, {"WaitTimeSeconds", 20}});
            UNIT_ASSERT_VALUES_EQUAL(jsonReceived["Messages"].GetArraySafe().size(), 1);

            const auto& message = jsonReceived["Messages"][0];
            UNIT_ASSERT_VALUES_EQUAL(message["Attributes"]["BodyEncoding"].GetString(), "base64");

            const TString decompressed = Base64Decode(message["Body"].GetString());
            UNIT_ASSERT_VALUES_EQUAL(decompressed, messageBody);
        }

        Y_UNIT_TEST_F(TestReceiveMessageReturnToQueue, TFixture) {
            auto driver = MakeDriver(*this);
            const TSqsTopicPaths path;
            bool a = CreateTopic(driver, path.TopicName, path.ConsumerName);
            UNIT_ASSERT(a);

            auto jsonSend = SendMessage({
                {"QueueUrl", path.QueueUrl},
                {"MessageBody", "MessageBody-0"},
            });

            auto jsonReceived = ReceiveMessage({{"QueueUrl", path.QueueUrl}, {"WaitTimeSeconds", 20}, {"VisibilityTimeout", 1}});
            UNIT_ASSERT_VALUES_EQUAL(jsonReceived["Messages"].GetArraySafe().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(jsonReceived["Messages"][0]["Body"], "MessageBody-0");
            CompareCommonSendAndReceivedAttrubutes(jsonSend, jsonReceived["Messages"][0]);

            do {
                Sleep(TDuration::MilliSeconds(350));
                // Second call after visibility timeout
                jsonReceived = ReceiveMessage({{"QueueUrl", path.QueueUrl}, {"WaitTimeSeconds", 20}});
                Cerr << (TStringBuilder() << "jsonReceived = " << WriteJson(jsonReceived, true, true) << '\n');
            } while (jsonReceived["Messages"].GetArray().size() == 0);

            UNIT_ASSERT_VALUES_EQUAL(jsonReceived["Messages"].GetArraySafe().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(jsonReceived["Messages"][0]["Body"], "MessageBody-0");
            CompareCommonSendAndReceivedAttrubutes(jsonSend, jsonReceived["Messages"][0]);
        }

        Y_UNIT_TEST_F(TestReceiveMessageWithAttemptId, TFixture) {
            auto json = CreateQueue({
                {"QueueName", "ReceiveAttemptQueue.fifo"},
                {"Attributes", NJson::TJsonMap{
                    {"FifoQueue", "true"},
                    {"VisibilityTimeout", "0"}
                }}
            });
            TString queueUrl = GetPathFromQueueUrlMap(json);

            SendMessage({
                {"QueueUrl", queueUrl},
                {"MessageBody", "message-body-0"},
                {"MessageGroupId", "message-group-0"},
                {"MessageDeduplicationId", "MessageDeduplicationId-0"}
            });

            auto json1 = ReceiveMessage({
                {"QueueUrl", queueUrl},
                {"ReceiveRequestAttemptId", "attempt-0"},
                {"VisibilityTimeout", 40000}
            });
            UNIT_ASSERT_VALUES_EQUAL(json1["Messages"].GetArray().size(), 1);
            auto messageId = json1["Messages"][0]["MessageId"];

            auto json2 = ReceiveMessage({
                {"QueueUrl", queueUrl},
                {"ReceiveRequestAttemptId", "attempt-0"},
                {"VisibilityTimeout", 40000}
            });
            UNIT_ASSERT_VALUES_EQUAL(json2["Messages"].GetArray().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(messageId.GetStringSafe(), json2["Messages"][0]["MessageId"].GetStringSafe());
            UNIT_ASSERT_VALUES_EQUAL(
                json1["Messages"][0]["ReceiptHandle"].GetStringSafe(),
                json2["Messages"][0]["ReceiptHandle"].GetStringSafe());

            // ReceiveMessage with ReceiveRequestAttemptId should reset VisibilityTimeout.
            auto json3 = ReceiveMessage({{"QueueUrl", queueUrl}, {"ReceiveRequestAttemptId", "attempt-0"}});
            UNIT_ASSERT_VALUES_EQUAL(json3["Messages"].GetArray().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(messageId.GetStringSafe(), json3["Messages"][0]["MessageId"].GetStringSafe());

            auto json4 = ReceiveMessage({{"QueueUrl", queueUrl}, {"WaitTimeSeconds", 1}});
            UNIT_ASSERT_VALUES_EQUAL(json4["Messages"].GetArray().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(messageId.GetStringSafe(), json4["Messages"][0]["MessageId"].GetStringSafe());
        }

        Y_UNIT_TEST_F(TestReceiveMessageWithDifferentAttemptIds, TFixture) {
            auto json = CreateQueue({
                {"QueueName", "ReceiveAttemptDifferentIds.fifo"},
                {"Attributes", NJson::TJsonMap{{"FifoQueue", "true"}}}
            });
            TString queueUrl = GetPathFromQueueUrlMap(json);

            SendMessage({
                {"QueueUrl", queueUrl},
                {"MessageBody", "message-body-0"},
                {"MessageGroupId", "message-group-0"},
                {"MessageDeduplicationId", "MessageDeduplicationId-0"}
            });
            SendMessage({
                {"QueueUrl", queueUrl},
                {"MessageBody", "message-body-1"},
                {"MessageGroupId", "message-group-1"},
                {"MessageDeduplicationId", "MessageDeduplicationId-1"}
            });

            auto json1 = ReceiveMessage({
                {"QueueUrl", queueUrl},
                {"ReceiveRequestAttemptId", "attempt-1"},
                {"VisibilityTimeout", 3600},
                {"MaxNumberOfMessages", 1}
            });
            UNIT_ASSERT_VALUES_EQUAL(json1["Messages"].GetArray().size(), 1);
            TString messageId1 = json1["Messages"][0]["MessageId"].GetStringSafe();

            auto json2 = ReceiveMessage({
                {"QueueUrl", queueUrl},
                {"ReceiveRequestAttemptId", "attempt-2"},
                {"VisibilityTimeout", 3600},
                {"MaxNumberOfMessages", 10},
                {"WaitTimeSeconds", 1}
            });
            UNIT_ASSERT_VALUES_UNEQUAL(json2["Messages"].GetArray().size(), 0);
            bool foundDifferentMessage = false;
            for (const auto& message : json2["Messages"].GetArray()) {
                if (message["MessageId"].GetStringSafe() != messageId1) {
                    foundDifferentMessage = true;
                    break;
                }
            }
            UNIT_ASSERT_C(foundDifferentMessage, "Different attempt ids must not share replay state");
        }

        Y_UNIT_TEST_F(TestReceiveMessageWithAttemptIdChangeVisibilityInvalidatesReplay, TFixture) {
            auto json = CreateQueue({
                {"QueueName", "ReceiveAttemptVisibility.fifo"},
                {"Attributes", NJson::TJsonMap{{"FifoQueue", "true"}}}
            });
            TString queueUrl = GetPathFromQueueUrlMap(json);

            SendMessage({
                {"QueueUrl", queueUrl},
                {"MessageBody", "message-body"},
                {"MessageGroupId", "message-group-0"},
                {"MessageDeduplicationId", "MessageDeduplicationId-0"}
            });

            const TString attemptId = "attempt-visibility";
            auto json1 = ReceiveMessage({
                {"QueueUrl", queueUrl},
                {"ReceiveRequestAttemptId", attemptId},
                {"VisibilityTimeout", 3600}
            });
            UNIT_ASSERT_VALUES_EQUAL(json1["Messages"].GetArray().size(), 1);
            TString receiptHandle = json1["Messages"][0]["ReceiptHandle"].GetStringSafe();

            ChangeMessageVisibility({
                {"QueueUrl", queueUrl},
                {"ReceiptHandle", receiptHandle},
                {"VisibilityTimeout", 3600}
            });

            auto json2 = ReceiveMessage({
                {"QueueUrl", queueUrl},
                {"ReceiveRequestAttemptId", attemptId},
                {"VisibilityTimeout", 3600},
                {"WaitTimeSeconds", 1}
            });
            UNIT_ASSERT_VALUES_EQUAL(json2["Messages"].GetArray().size(), 0);
        }

        Y_UNIT_TEST_F(TestReceiveMessageInvalidReceiveRequestAttemptId, TFixture) {
            auto json = CreateQueue({
                {"QueueName", "ReceiveAttemptValidation.fifo"},
                {"Attributes", NJson::TJsonMap{{"FifoQueue", "true"}}}
            });
            TString queueUrl = GetPathFromQueueUrlMap(json);

            SendMessage({
                {"QueueUrl", queueUrl},
                {"MessageBody", "message-body-0"},
                {"MessageGroupId", "message-group-0"},
                {"MessageDeduplicationId", "MessageDeduplicationId-0"}
            });

            const auto checkInvalid = [&](const TString& attemptId) {
                auto jsonReceived = ReceiveMessage({
                    {"QueueUrl", queueUrl},
                    {"ReceiveRequestAttemptId", attemptId},
                }, 400);
                UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(jsonReceived, "__type"), "InvalidParameterValue");
            };

            checkInvalid("§");
            checkInvalid(
                "very_big_0000000000111111111122222222223333333333444444444455555555556666666666777777777788888888889999999999000000000011111111112222222222");
        }

        Y_UNIT_TEST_F(TestReceiveMessageGroup, TFixture) {
            auto driver = MakeDriver(*this);
            const TSqsTopicPaths path;
            bool a = CreateTopic(driver, path.TopicName, path.ConsumerName);
            UNIT_ASSERT(a);

            THashSet<TString> messages;
            const int n = 300;

            for (int i = 0; i < n; i += 10) {
                NJson::TJsonMap req{
                    {"QueueUrl", path.QueueUrl},
                    {"Entries", NJson::TJsonArray{}},
                };
                for (int j = i; j < i + 10; j++) {
                    TString body = TStringBuilder() << "MessageBody-" << j;
                    req["Entries"].AppendValue(
                        NJson::TJsonMap{
                            {"Id", std::format("Id-{}", j)},
                            {"MessageBody", body},
                        }
                    );
                    messages.insert(body);
                }
                auto json = SendMessageBatch(req);
            };
            UNIT_ASSERT_VALUES_EQUAL(messages.size(), n);
            TMap<size_t, size_t> batchSizesHistogram;
            THashSet<TString> receipts;
            size_t iteration = 0;
            while (!messages.empty()) {
                ++iteration;
                size_t maxNumberOfMessages = 1 + iteration % 9;
                auto jsonReceived = ReceiveMessage({{"QueueUrl", path.QueueUrl}, {"WaitTimeSeconds", 5}, {"MaxNumberOfMessages", maxNumberOfMessages}});
                for (const auto& message : jsonReceived["Messages"].GetArray()) {
                    const TString body = message["Body"].GetString();

                    size_t cnt = messages.erase(body);
                    UNIT_ASSERT_VALUES_EQUAL_C(cnt, 1, LabeledOutput(body, maxNumberOfMessages, iteration, messages.size()));

                    auto [_, unique] = receipts.insert(message["ReceiptHandle"].GetStringSafe());
                    UNIT_ASSERT_C(unique,  LabeledOutput(body, maxNumberOfMessages, iteration, messages.size()));
                }
                size_t batchSize = jsonReceived["Messages"].GetArray().size();
                batchSizesHistogram[batchSize]++;
                UNIT_ASSERT_LE_C(batchSize, maxNumberOfMessages, LabeledOutput(maxNumberOfMessages, iteration, messages.size()));
            }

            Cerr << "batchSizesHistogram (" << batchSizesHistogram.size() << "):\n";
            for (const auto& [size, cnt] : batchSizesHistogram) {
                Cerr << "    " << size << ": " << cnt << "\n";
            }

            UNIT_ASSERT(!batchSizesHistogram.empty());
            UNIT_ASSERT(batchSizesHistogram.size() > 1 || batchSizesHistogram.begin()->first > 1);

            size_t total = 0;
            for (const auto& [size, cnt] : batchSizesHistogram) {
                total += size * cnt ;
            }
            UNIT_ASSERT_VALUES_EQUAL(total, n);
        }


    Y_UNIT_TEST_F(TestDeleteMessageInvalid, TFixture) {

        DeleteMessage({}, 400);
        DeleteMessage({{"QueueUrl", "wrong-queue-url"}}, 400);
        DeleteMessage({{"QueueUrl", "/v1/5//Root/16/ExampleQueueName/13/user_consumer"}}, 400);

        auto driver = MakeDriver(*this);
        const TSqsTopicPaths path;
        bool a = CreateTopic(driver, path.TopicName, path.ConsumerName);
        UNIT_ASSERT(a);

        DeleteMessage({{"QueueUrl", path.QueueUrl}}, 400);
        DeleteMessage({{"QueueUrl", path.QueueUrl}, {"ReceiptHandle", "unknown-receipt-handle"}}, 400);
        DeleteMessage({{"QueueUrl", path.QueueUrl}, {"ReceiptHandle", ""}}, 400);
        DeleteMessage({{"QueueUrl", path.QueueUrl}, {"ReceiptHandle", 123}}, 400);
    }

    Y_UNIT_TEST_F(TestDeleteMessage, TFixture) {
        auto driver = MakeDriver(*this);
        const TSqsTopicPaths path;
        bool a = CreateTopic(driver, path.TopicName, path.ConsumerName);
        UNIT_ASSERT(a);
        TString body = "MessageBody-0";
        SendMessage({{"QueueUrl", path.QueueUrl}, {"MessageBody", body}});
        auto json = ReceiveMessage({{"QueueUrl", path.QueueUrl}, {"WaitTimeSeconds", 20}});

        UNIT_ASSERT_VALUES_EQUAL(json["Messages"].GetArray().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(json["Messages"][0]["Body"], body);

        auto receiptHandle = json["Messages"][0]["ReceiptHandle"].GetString();
        UNIT_ASSERT(!receiptHandle.empty());

        DeleteMessage({{"QueueUrl", path.QueueUrl}, {"ReceiptHandle", receiptHandle}});
    }

    Y_UNIT_TEST_F(TestDeleteMessageIdempotence, TFixture) {
        auto driver = MakeDriver(*this);
        const TSqsTopicPaths path;
        bool a = CreateTopic(driver, path.TopicName, path.ConsumerName);
        UNIT_ASSERT(a);
        TString body = "MessageBody-0";
        SendMessage({{"QueueUrl", path.QueueUrl}, {"MessageBody", body}});
        auto json = ReceiveMessage({{"QueueUrl", path.QueueUrl}, {"WaitTimeSeconds", 20}});

        UNIT_ASSERT_VALUES_EQUAL(json["Messages"].GetArray().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(json["Messages"][0]["Body"], body);

        auto receiptHandle = json["Messages"][0]["ReceiptHandle"].GetString();
        UNIT_ASSERT(!receiptHandle.empty());

        DeleteMessage({{"QueueUrl", path.QueueUrl}, {"ReceiptHandle", receiptHandle}});
        DeleteMessage({{"QueueUrl", path.QueueUrl}, {"ReceiptHandle", receiptHandle}});
    }

    Y_UNIT_TEST_F(TestDeleteMessageBatch, TFixture) {
        auto driver = MakeDriver(*this);
        const TSqsTopicPaths path;
        bool a = CreateTopic(driver, path.TopicName, path.ConsumerName);
        UNIT_ASSERT(a);

        auto json = SendMessageBatch({
            {"QueueUrl", path.QueueUrl},
            {"Entries", NJson::TJsonArray{
                NJson::TJsonMap{{"Id", "Id-1"}, {"MessageBody", "MessageBody-1"}, {"MessageGroupId", "MessageGroupId-1"}},
                NJson::TJsonMap{{"Id", "Id-2"}, {"MessageBody", "MessageBody-2"}},
                NJson::TJsonMap{{"Id", "Id-3"}, {"MessageBody", "MessageBody-3"}},
            }}
        });
        const size_t n = 3;

        THashMap<TString, TString> receiptHandles;
        while (receiptHandles.size() < n) {
            auto jsonReceived = ReceiveMessage({{"QueueUrl", path.QueueUrl}, {"WaitTimeSeconds", 5}, {"MaxNumberOfMessages", 10}});
            for (const auto& message : jsonReceived["Messages"].GetArray()) {
                const TString body = message["Body"].GetString();
                const TString receiptHandle = message["ReceiptHandle"].GetString();
                UNIT_ASSERT(receiptHandles.try_emplace(body, receiptHandle).second);
            }
        }

        NJson::TJsonArray entries{
            NJson::TJsonMap{{"Id", "delete-invalid"}, {"ReceiptHandle", "invalid"}},
        };

        THashSet<TString> ids;
        for (const auto& [body, receiptHandle] : receiptHandles) {
            TString id = "delete-id-" + ToString(ids.size());
            entries.AppendValue(NJson::TJsonMap{{"Id", id}, {"ReceiptHandle", receiptHandle}});
            ids.insert(id);
        }

        auto deleteJson = DeleteMessageBatch({
            {"QueueUrl", path.QueueUrl},
            {"Entries", entries},
        });

        UNIT_ASSERT_VALUES_EQUAL(deleteJson["Successful"].GetArray().size(), n);
        for (const auto& message : deleteJson["Successful"].GetArray()) {
            TString id = message["Id"].GetString();
            UNIT_ASSERT_C(ids.contains(id), LabeledOutput(id, ids.size()));
            ids.erase(id);
        }

        UNIT_ASSERT_VALUES_EQUAL(deleteJson["Failed"].GetArray().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(deleteJson["Failed"][0]["Id"], "delete-invalid");
    }

    // Per-message size shared by the RU metering tests.
    // The bodies sum to 24 KiB (> 8 KiB) so that a single request transfers more
    // than one payload block. Each body is exactly READ_BLOCK_SIZE bytes, and the
    // topic uses the RAW codec (see CreateRequestUnitsTopic), so the bytes read
    // back equal the bytes written and the block accounting is deterministic.
    static constexpr size_t RuMetering_MessageCount = 3;
    static constexpr size_t RuMetering_MessageSize =
        NKikimr::NSqsTopic::V1::NBilling::READ_BLOCK_SIZE;

    static TVector<TString> MakeRuMeteringBodies() {
        TVector<TString> bodies;
        bodies.reserve(RuMetering_MessageCount);
        for (size_t i = 0; i < RuMetering_MessageCount; ++i) {
            // Distinct bodies (used as map keys on receive) of identical size.
            bodies.push_back(TString(RuMetering_MessageSize, static_cast<char>('a' + i)));
        }
        return bodies;
    }

    static NJson::TJsonArray MakeRuMeteringSendEntries(const TVector<TString>& bodies) {
        NJson::TJsonArray entries;
        for (size_t i = 0; i < bodies.size(); ++i) {
            entries.AppendValue(NJson::TJsonMap{
                {"Id", std::format("Id-{}", i)},
                {"MessageBody", bodies[i]},
            });
        }
        return entries;
    }

    Y_UNIT_TEST_F(TestSendMessageChargesRequestUnits, TFixture) {
        namespace NBilling = NKikimr::NSqsTopic::V1::NBilling;

        const TRuTopicSetup ru;
        SetupServerlessRuAttributes(*this, ru);

        auto driver = MakeDriver(*this);
        const TSqsTopicPaths path;
        UNIT_ASSERT(CreateRequestUnitsTopic(driver, path.TopicName, path.ConsumerName));

        TRuRecorder recorder(ActorRuntime, ru.ResourcePath);
        TMeteringRecorder metering(ActorRuntime);

        // Send several messages (total payload > 8 KiB) in a single SendMessage
        // (batch) call. The whole batch produces exactly one write RU charge.
        const auto bodies = MakeRuMeteringBodies();
        auto json = SendMessageBatch({
            {"QueueUrl", path.QueueUrl},
            {"Entries", MakeRuMeteringSendEntries(bodies)},
        });
        UNIT_ASSERT_VALUES_EQUAL(json["Successful"].GetArray().size(), RuMetering_MessageCount);

        auto charges = recorder.Take();
        UNIT_ASSERT_VALUES_EQUAL_C(charges.size(), 1, "expected exactly one write RU charge");
        // Total payload = count * size (24 KiB) mapped onto WRITE_BLOCK_SIZE
        // blocks by a fresh calculator.
        // => Cost = base + blocks
        const ui64 blocks = NBilling::PayloadBlocks(
            RuMetering_MessageCount * RuMetering_MessageSize, NBilling::WRITE_BLOCK_SIZE);
        const ui64 expected = NBilling::CalcRu(blocks, NBilling::WRITE_BASE_COST, NBilling::WRITE_COST_PER_BLOCK, false);
        UNIT_ASSERT_VALUES_EQUAL(blocks, 5);
        UNIT_ASSERT_VALUES_EQUAL(expected, 7);
        UNIT_ASSERT_VALUES_EQUAL(charges[0].Amount, expected);
        UNIT_ASSERT_VALUES_EQUAL(charges[0].Quoter, ru.CoordinationNodePath);
        UNIT_ASSERT_VALUES_EQUAL(charges[0].Resource, ru.ResourcePath);

        auto bills = metering.Take();
        UNIT_ASSERT_VALUES_EQUAL_C(bills.size(), 1, "expected exactly one write metering record");
        AssertYdsRequestUnitsBill(bills[0], expected);
    }

    Y_UNIT_TEST_F(TestReceiveMessageChargesRequestUnits, TFixture) {
        namespace NBilling = NKikimr::NSqsTopic::V1::NBilling;

        const TRuTopicSetup ru;
        SetupServerlessRuAttributes(*this, ru);

        auto driver = MakeDriver(*this);
        const TSqsTopicPaths path;
        UNIT_ASSERT(CreateRequestUnitsTopic(driver, path.TopicName, path.ConsumerName));

        TRuRecorder recorder(ActorRuntime, ru.ResourcePath);
        TMeteringRecorder metering(ActorRuntime);

        const auto bodies = MakeRuMeteringBodies();
        SendMessageBatch({
            {"QueueUrl", path.QueueUrl},
            {"Entries", MakeRuMeteringSendEntries(bodies)},
        });
        // Drop the single write charge; we only assert on the read charges below.
        recorder.Take();
        metering.Take();

        // Receive all messages. Each ReceiveMessage call returns at least one
        // message (they are all available) and produces exactly one read RU
        // charge, which the blocking HTTP call has recorded by the time it
        // returns. Messages may be split across several responses.
        ui64 totalReadRu = 0;
        size_t collected = 0;
        while (collected < RuMetering_MessageCount) {
            auto json = ReceiveMessage({
                {"QueueUrl", path.QueueUrl},
                {"WaitTimeSeconds", 20},
                {"MaxNumberOfMessages", static_cast<int>(RuMetering_MessageCount)},
            });
            const size_t k = json["Messages"].GetArray().size();
            UNIT_ASSERT_C(k >= 1, "receive returned no messages");

            auto charges = recorder.Take(1);
            UNIT_ASSERT_VALUES_EQUAL_C(charges.size(), 1, "expected exactly one read RU charge");
            UNIT_ASSERT_VALUES_EQUAL(charges[0].Quoter, ru.CoordinationNodePath);
            UNIT_ASSERT_VALUES_EQUAL(charges[0].Resource, ru.ResourcePath);

            auto bills = metering.Take(1);
            UNIT_ASSERT_VALUES_EQUAL_C(bills.size(), 1, "expected exactly one read metering record");
            AssertYdsRequestUnitsBill(bills[0], charges[0].Amount);

            totalReadRu += charges[0].Amount;
            collected += k;
        }
        UNIT_ASSERT_VALUES_EQUAL(collected, RuMetering_MessageCount);
        // Total payload = count * size (24 KiB) mapped onto READ_BLOCK_SIZE
        // blocks by a fresh calculator.
        // => Cost = base + blocks
        const ui64 blocks = NBilling::PayloadBlocks(
            RuMetering_MessageCount * RuMetering_MessageSize, NBilling::READ_BLOCK_SIZE);
        const ui64 expected = NBilling::CalcRu(blocks, NBilling::READ_BASE_COST, NBilling::READ_COST_PER_BLOCK, false);
        UNIT_ASSERT_VALUES_EQUAL(totalReadRu, expected);
    }

    Y_UNIT_TEST_F(TestDeleteMessageChargesRequestUnits, TFixture) {
        namespace NBilling = NKikimr::NSqsTopic::V1::NBilling;

        const TRuTopicSetup ru;
        SetupServerlessRuAttributes(*this, ru);

        auto driver = MakeDriver(*this);
        const TSqsTopicPaths path;
        UNIT_ASSERT(CreateRequestUnitsTopic(driver, path.TopicName, path.ConsumerName));

        TRuRecorder recorder(ActorRuntime, ru.ResourcePath);
        TMeteringRecorder metering(ActorRuntime);

        const auto bodies = MakeRuMeteringBodies();
        SendMessageBatch({
            {"QueueUrl", path.QueueUrl},
            {"Entries", MakeRuMeteringSendEntries(bodies)},
        });
        // Drop the single write charge.
        recorder.Take();
        metering.Take();

        // Receive all messages, collecting their receipt handles and dropping the
        // per-response read charges.
        THashMap<TString, TString> receipts;
        while (receipts.size() < RuMetering_MessageCount) {
            auto json = ReceiveMessage({
                {"QueueUrl", path.QueueUrl},
                {"WaitTimeSeconds", 20},
                {"MaxNumberOfMessages", static_cast<int>(RuMetering_MessageCount)},
            });
            const auto& messages = json["Messages"].GetArray();
            UNIT_ASSERT_C(messages.size() >= 1, "receive returned no messages");
            for (const auto& message : messages) {
                receipts.try_emplace(message["Body"].GetString(), message["ReceiptHandle"].GetString());
            }
            // Each non-empty receive produces exactly one read charge; drop it.
            recorder.Take(1);
            metering.Take(1);
        }
        UNIT_ASSERT_VALUES_EQUAL(receipts.size(), RuMetering_MessageCount);

        // Delete all messages in a single DeleteMessage (batch) call. The whole
        // batch produces exactly one delete RU charge.
        NJson::TJsonArray entries;
        size_t idx = 0;
        for (const auto& [body, handle] : receipts) {
            entries.AppendValue(NJson::TJsonMap{
                {"Id", std::format("del-{}", idx++)},
                {"ReceiptHandle", handle},
            });
        }
        auto deleteJson = DeleteMessageBatch({
            {"QueueUrl", path.QueueUrl},
            {"Entries", entries},
        });
        UNIT_ASSERT_VALUES_EQUAL(deleteJson["Successful"].GetArray().size(), RuMetering_MessageCount);

        auto charges = recorder.Take();
        UNIT_ASSERT_VALUES_EQUAL_C(charges.size(), 1, "expected exactly one delete RU charge");
        // adjunct 0.
        // Cost = base(2).
        const ui64 expected = NBilling::CalcRu(0, NBilling::DELETE_BASE_COST, 0);
        UNIT_ASSERT_VALUES_EQUAL(expected, 2);
        UNIT_ASSERT_VALUES_EQUAL(charges[0].Amount, expected);
        UNIT_ASSERT_VALUES_EQUAL(charges[0].Quoter, ru.CoordinationNodePath);
        UNIT_ASSERT_VALUES_EQUAL(charges[0].Resource, ru.ResourcePath);

        auto bills = metering.Take();
        UNIT_ASSERT_VALUES_EQUAL_C(bills.size(), 1, "expected exactly one delete metering record");
        AssertYdsRequestUnitsBill(bills[0], expected);
    }

    Y_UNIT_TEST_F(TestControlPlaneChargesRequestUnits, TFixture) {
        const TRuTopicSetup ru;
        SetupServerlessRuAttributes(*this, ru);

        auto driver = MakeDriver(*this);
        const TSqsTopicPaths path;
        UNIT_ASSERT(CreateTopic(driver, path.TopicName, path.ConsumerName));

        TRuRecorder recorder(ActorRuntime, ru.ResourcePath);
        TMeteringRecorder metering(ActorRuntime);

        auto urlJson = GetQueueUrl({{"QueueName", path.TopicName + "@" + path.ConsumerName}});
        UNIT_ASSERT(!urlJson["QueueUrl"].GetString().empty());
        AssertDefaultRequestUnitsCharge(recorder, metering, ru);

        auto listJson = ListQueues({});
        UNIT_ASSERT(listJson["QueueUrls"].GetArray().size() >= 1);
        AssertDefaultRequestUnitsCharge(recorder, metering, ru);

        auto attrsJson = GetQueueAttributes({
            {"QueueUrl", path.QueueUrl},
            {"AttributeNames", NJson::TJsonArray{"FifoQueue"}},
        });
        UNIT_ASSERT(attrsJson["Attributes"].IsMap());
        AssertDefaultRequestUnitsCharge(recorder, metering, ru);

        PurgeQueue({{"QueueUrl", path.QueueUrl}});
        AssertDefaultRequestUnitsCharge(recorder, metering, ru);

        SetQueueAttributes({
            {"QueueUrl", path.QueueUrl},
            {"Attributes", NJson::TJsonMap{{"VisibilityTimeout", "30"}}},
        });
        AssertDefaultRequestUnitsCharge(recorder, metering, ru);

        auto createJson = CreateQueue({{"QueueName", "RuMeteringCreatedQueue"}});
        UNIT_ASSERT(!createJson["QueueUrl"].GetString().empty());
        AssertDefaultRequestUnitsCharge(recorder, metering, ru);

        DeleteQueue({{"QueueUrl", createJson["QueueUrl"].GetString()}});
        AssertDefaultRequestUnitsCharge(recorder, metering, ru);
    }

    Y_UNIT_TEST_F(TestChangeMessageVisibilityChargesRequestUnits, TFixture) {
        const TRuTopicSetup ru;
        SetupServerlessRuAttributes(*this, ru);

        auto driver = MakeDriver(*this);
        const TSqsTopicPaths path;
        UNIT_ASSERT(CreateTopic(driver, path.TopicName, path.ConsumerName));

        TRuRecorder recorder(ActorRuntime, ru.ResourcePath);
        TMeteringRecorder metering(ActorRuntime);

        SendMessage({{"QueueUrl", path.QueueUrl}, {"MessageBody", "cmv-billing"}});
        recorder.Take();
        metering.Take();

        auto json = ReceiveMessage({{"QueueUrl", path.QueueUrl}, {"WaitTimeSeconds", 20}});
        UNIT_ASSERT_VALUES_EQUAL(json["Messages"].GetArray().size(), 1);
        recorder.Take();
        metering.Take();

        ChangeMessageVisibility({
            {"QueueUrl", path.QueueUrl},
            {"ReceiptHandle", json["Messages"][0]["ReceiptHandle"].GetString()},
            {"VisibilityTimeout", 120},
        });
        AssertDefaultRequestUnitsCharge(recorder, metering, ru);
    }

    Y_UNIT_TEST_F(TestSingleMessageChargesRequestUnits, TFixture) {
        namespace NBilling = NKikimr::NSqsTopic::V1::NBilling;

        const TRuTopicSetup ru;
        SetupServerlessRuAttributes(*this, ru);

        auto driver = MakeDriver(*this);
        const TSqsTopicPaths path;
        UNIT_ASSERT(CreateTopic(driver, path.TopicName, path.ConsumerName));

        TRuRecorder recorder(ActorRuntime, ru.ResourcePath);
        TMeteringRecorder metering(ActorRuntime);

        auto emptyJson = ReceiveMessage({
            {"QueueUrl", path.QueueUrl},
            {"WaitTimeSeconds", 0},
        });
        UNIT_ASSERT_VALUES_EQUAL(emptyJson["Messages"].GetArray().size(), 0);
        AssertDefaultRequestUnitsCharge(recorder, metering, ru);

        auto sendJson = SendMessage({
            {"QueueUrl", path.QueueUrl},
            {"MessageBody", "single-ru"},
        });
        UNIT_ASSERT(!sendJson["MessageId"].GetString().empty());
        {
            auto charges = recorder.Take();
            UNIT_ASSERT_VALUES_EQUAL_C(charges.size(), 1, "expected exactly one write RU charge");
            UNIT_ASSERT_VALUES_EQUAL(
                charges[0].Amount,
                NBilling::CalcRu(0, NBilling::WRITE_BASE_COST, NBilling::WRITE_COST_PER_BLOCK, false));
            auto bills = metering.Take();
            UNIT_ASSERT_VALUES_EQUAL(bills.size(), 1);
            AssertYdsRequestUnitsBill(bills[0], charges[0].Amount);
        }

        auto receiveJson = ReceiveMessage({
            {"QueueUrl", path.QueueUrl},
            {"WaitTimeSeconds", 20},
        });
        UNIT_ASSERT_VALUES_EQUAL(receiveJson["Messages"].GetArray().size(), 1);
        {
            auto charges = recorder.Take();
            UNIT_ASSERT_VALUES_EQUAL_C(charges.size(), 1, "expected exactly one read RU charge");
            UNIT_ASSERT_VALUES_EQUAL(
                charges[0].Amount,
                NBilling::CalcRu(0, NBilling::READ_BASE_COST, NBilling::READ_COST_PER_BLOCK, false));
            auto bills = metering.Take();
            UNIT_ASSERT_VALUES_EQUAL(bills.size(), 1);
            AssertYdsRequestUnitsBill(bills[0], charges[0].Amount);
        }

        DeleteMessage({
            {"QueueUrl", path.QueueUrl},
            {"ReceiptHandle", receiveJson["Messages"][0]["ReceiptHandle"].GetString()},
        });
        AssertDefaultRequestUnitsCharge(recorder, metering, ru);
    }

    Y_UNIT_TEST_F(TestChangeMessageVisibilityBatchChargesRequestUnits, TFixture) {
        const TRuTopicSetup ru;
        SetupServerlessRuAttributes(*this, ru);

        auto driver = MakeDriver(*this);
        const TSqsTopicPaths path;
        UNIT_ASSERT(CreateTopic(driver, path.TopicName, path.ConsumerName));

        TRuRecorder recorder(ActorRuntime, ru.ResourcePath);
        TMeteringRecorder metering(ActorRuntime);

        SendMessageBatch({
            {"QueueUrl", path.QueueUrl},
            {"Entries", NJson::TJsonArray{
                NJson::TJsonMap{{"Id", "Id-1"}, {"MessageBody", "cmv-batch-1"}},
                NJson::TJsonMap{{"Id", "Id-2"}, {"MessageBody", "cmv-batch-2"}},
            }},
        });
        recorder.Take();
        metering.Take();

        TVector<TString> receipts;
        while (receipts.size() < 2) {
            auto json = ReceiveMessage({
                {"QueueUrl", path.QueueUrl},
                {"WaitTimeSeconds", 20},
                {"MaxNumberOfMessages", 10},
            });
            for (const auto& message : json["Messages"].GetArray()) {
                receipts.push_back(message["ReceiptHandle"].GetString());
            }
            recorder.Take(1);
            metering.Take(1);
        }
        UNIT_ASSERT_VALUES_EQUAL(receipts.size(), 2);

        auto changeJson = ChangeMessageVisibilityBatch({
            {"QueueUrl", path.QueueUrl},
            {"Entries", NJson::TJsonArray{
                NJson::TJsonMap{
                    {"Id", "change-1"},
                    {"ReceiptHandle", receipts[0]},
                    {"VisibilityTimeout", 120},
                },
                NJson::TJsonMap{
                    {"Id", "change-2"},
                    {"ReceiptHandle", receipts[1]},
                    {"VisibilityTimeout", 60},
                },
            }},
        });
        UNIT_ASSERT_VALUES_EQUAL(changeJson["Successful"].GetArray().size(), 2);
        AssertDefaultRequestUnitsCharge(recorder, metering, ru);
    }

    Y_UNIT_TEST_F(TestFifoSendMessageChargesRequestUnits, TFixture) {
        namespace NBilling = NKikimr::NSqsTopic::V1::NBilling;

        const TRuTopicSetup ru;
        SetupServerlessRuAttributes(*this, ru);

        TRuRecorder recorder(ActorRuntime, ru.ResourcePath);
        TMeteringRecorder metering(ActorRuntime);

        auto createJson = CreateQueue({
            {"QueueName", "RuMeteringFifo.fifo"},
            {"Attributes", NJson::TJsonMap{{"FifoQueue", "true"}}},
        });
        const TString queueUrl = GetPathFromQueueUrlMap(createJson);
        UNIT_ASSERT(!queueUrl.empty());
        recorder.Take();
        metering.Take();

        auto sendJson = SendMessage({
            {"QueueUrl", queueUrl},
            {"MessageBody", "fifo-ru"},
            {"MessageGroupId", "group-1"},
            {"MessageDeduplicationId", "dedup-1"},
        });
        UNIT_ASSERT(!sendJson["MessageId"].GetString().empty());

        auto charges = recorder.Take();
        UNIT_ASSERT_VALUES_EQUAL_C(charges.size(), 1, "expected exactly one fifo write RU charge");
        const ui64 expected = NBilling::CalcRu(0, NBilling::WRITE_BASE_COST, NBilling::WRITE_COST_PER_BLOCK, true);
        UNIT_ASSERT_VALUES_EQUAL(expected, 3);
        UNIT_ASSERT_VALUES_EQUAL(charges[0].Amount, expected);
        auto bills = metering.Take();
        UNIT_ASSERT_VALUES_EQUAL(bills.size(), 1);
        AssertYdsRequestUnitsBill(bills[0], expected);
    }

    Y_UNIT_TEST_F(TestNoChargesRequestUnitsOnValidationErrors, TFixture) {
        const TRuTopicSetup ru;
        SetupServerlessRuAttributes(*this, ru);

        auto driver = MakeDriver(*this);
        const TSqsTopicPaths path;
        UNIT_ASSERT(CreateTopic(driver, path.TopicName, path.ConsumerName));

        TRuRecorder recorder(ActorRuntime, ru.ResourcePath);
        TMeteringRecorder metering(ActorRuntime);

        GetQueueUrl({}, 400);
        SendMessage({{"QueueUrl", ""}, {"MessageBody", "x"}}, 400);
        ReceiveMessage({{"QueueUrl", path.QueueUrl}, {"MaxNumberOfMessages", 0}}, 400);
        DeleteMessage({{"QueueUrl", path.QueueUrl}}, 400);
        ChangeMessageVisibility({{"QueueUrl", path.QueueUrl}}, 400);
        ListQueues({{"MaxResults", 0}}, 400);
        GetQueueAttributes({{"QueueUrl", "invalid-url"}}, 400);
        SetQueueAttributes({
            {"QueueUrl", path.QueueUrl},
            {"Attributes", NJson::TJsonMap{{"VisibilityTimeout", "-1"}}},
        }, 400);
        CreateQueue({}, 400);
        DeleteQueue({{"QueueUrl", "InvalidExistentQueue"}}, 400);
        PurgeQueue({{"QueueUrl", ""}}, 400);
        TagQueue({{"QueueUrl", path.QueueUrl}}, 400);

        AssertNoRequestUnitsCharge(recorder, metering);
    }

    Y_UNIT_TEST_F(TestNoChargesChangeMessageVisibilityOnMissingQueue, TFixture) {
        const TRuTopicSetup ru;
        SetupServerlessRuAttributes(*this, ru);

        TRuRecorder recorder(ActorRuntime, ru.ResourcePath);
        TMeteringRecorder metering(ActorRuntime);

        const auto receipt = NKikimr::NSqsTopic::V1::SerializeReceipt({.PartitionId = 0, .Offset = 0});
        auto json = ChangeMessageVisibility({
            {"QueueUrl", NON_EXISTING_QUEUE_URL},
            {"ReceiptHandle", receipt},
            {"VisibilityTimeout", 30},
        }, 400);
        UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(json, "__type"), "AWS.SimpleQueueService.NonExistentQueue");
        AssertNoRequestUnitsCharge(recorder, metering);
    }

    Y_UNIT_TEST_F(TestNoKesusAcquireWithoutServerlessRtAttrs, TFixture) {
        namespace NBilling = NKikimr::NSqsTopic::V1::NBilling;

        const TRuTopicSetup ru;
        auto driver = MakeDriver(*this);
        const TSqsTopicPaths path;
        UNIT_ASSERT(CreateTopic(driver, path.TopicName, path.ConsumerName));

        TRuRecorder recorder(ActorRuntime, ru.ResourcePath);
        TMeteringRecorder metering(ActorRuntime);

        auto sendJson = SendMessage({
            {"QueueUrl", path.QueueUrl},
            {"MessageBody", "no-rl-attrs"},
        });
        UNIT_ASSERT(!sendJson["MessageId"].GetString().empty());

        auto charges = recorder.Take(1, TDuration::MilliSeconds(300));
        UNIT_ASSERT_VALUES_EQUAL_C(charges.size(), 0, "kesus acquire requires serverless_rt_* attrs");

        auto bills = metering.Take();
        UNIT_ASSERT_VALUES_EQUAL_C(bills.size(), 1, "metering ids are present on /Root even without RL attrs");
        AssertYdsRequestUnitsBill(bills[0], NBilling::RoundRu(NBilling::WRITE_BASE_COST));
    }

    Y_UNIT_TEST_F(TestThrottlingExceptionOnKesusDeadline, TFixture) {
        const TRuTopicSetup ru;
        SetupServerlessRuAttributes(*this, ru);

        auto driver = MakeDriver(*this);
        const TSqsTopicPaths path;
        UNIT_ASSERT(CreateTopic(driver, path.TopicName, path.ConsumerName));

        TRuRecorder recorder(ActorRuntime, ru.ResourcePath, TEvQuota::TEvClearance::EResult::Deadline);
        TMeteringRecorder metering(ActorRuntime);

        auto json = SendMessage({
            {"QueueUrl", path.QueueUrl},
            {"MessageBody", "throttled"},
        }, 403);
        UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(json, "__type"), "ThrottlingException");
        UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(json, "message"), "Request was throttled by the rate limiter");

        auto bills = metering.Take(1, TDuration::MilliSeconds(300));
        UNIT_ASSERT_VALUES_EQUAL_C(bills.size(), 0, "throttled requests must not write a bill");
    }

    Y_UNIT_TEST_F(TestControlPlaneThrottleBeforeMutation, TFixture) {
        const TRuTopicSetup ru;
        SetupServerlessRuAttributes(*this, ru);

        auto driver = MakeDriver(*this);
        TTopicClient client(driver);
        TRuRecorder recorder(ActorRuntime, ru.ResourcePath, TEvQuota::TEvClearance::EResult::Deadline);
        TMeteringRecorder metering(ActorRuntime);

        auto createJson = CreateQueue({{"QueueName", "ThrottleCreateQueue"}}, 403);
        UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(createJson, "__type"), "ThrottlingException");
        UNIT_ASSERT_C(!client.DescribeTopic("ThrottleCreateQueue").GetValueSync().IsSuccess(),
            "CreateQueue must not create the topic before quota is granted");

        const TSqsTopicPaths path;
        UNIT_ASSERT(CreateTopic(driver, path.TopicName, path.ConsumerName));
        auto deleteJson = DeleteQueue({{"QueueUrl", path.QueueUrl}}, 403);
        UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(deleteJson, "__type"), "ThrottlingException");
        UNIT_ASSERT_C(client.DescribeTopic(path.TopicName).GetValueSync().IsSuccess(),
            "DeleteQueue must not drop the topic before quota is granted");

        auto setJson = SetQueueAttributes({
            {"QueueUrl", path.QueueUrl},
            {"Attributes", NJson::TJsonMap{{"VisibilityTimeout", "30"}}},
        }, 403);
        UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(setJson, "__type"), "ThrottlingException");

        auto purgeJson = PurgeQueue({{"QueueUrl", path.QueueUrl}}, 403);
        UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(purgeJson, "__type"), "ThrottlingException");

        auto bills = metering.Take(1, TDuration::MilliSeconds(300));
        UNIT_ASSERT_VALUES_EQUAL_C(bills.size(), 0, "throttled requests must not write a bill");
    }

    Y_UNIT_TEST_F(TestSendAndGetQueueUrlOnTablePath, TFixture) {
        auto driver = MakeDriver(*this);
        const TSqsTopicPaths path;
        NYdb::NTable::TTableClient tableClient(driver, NYdb::NTable::TClientSettings().UseQueryCache(false));
        auto session = tableClient.CreateSession().GetValueSync().GetSession();
        const auto createTable = session.ExecuteSchemeQuery(R"-(
            --!syntax_v1
            CREATE TABLE `/Root/topic1` (
                id Uint64,
                PRIMARY KEY (id)
            );
        )-").GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(createTable.GetStatus(), NYdb::EStatus::SUCCESS, createTable.GetIssues().ToString());

        auto urlJson = GetQueueUrl({{"QueueName", path.TopicName}}, 400);
        UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(urlJson, "__type"), "AWS.SimpleQueueService.NonExistentQueue");
        UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(urlJson, "message"), "Queue name used by another scheme object");

        auto sendJson = SendMessage({
            {"QueueUrl", path.QueueUrl},
            {"MessageBody", "x"},
        }, 400);
        UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(sendJson, "__type"), "AWS.SimpleQueueService.NonExistentQueue");
        UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(sendJson, "message"), "Queue name used by another scheme object");
    }

    Y_UNIT_TEST_F(TestChangeMessageVisibilityInvalid, TFixture) {
        // Missing parameters
        ChangeMessageVisibility({}, 400);
        ChangeMessageVisibility({{"QueueUrl", "wrong-queue-url"}}, 400);
        ChangeMessageVisibility({{"QueueUrl", "/v1/5//Root/16/ExampleQueueName/13/user_consumer"}}, 400);

        auto driver = MakeDriver(*this);
        const TSqsTopicPaths path;
        bool a = CreateTopic(driver, path.TopicName, path.ConsumerName);
        UNIT_ASSERT(a);

        // Missing ReceiptHandle
        ChangeMessageVisibility({{"QueueUrl", path.QueueUrl}}, 400);
        // Missing VisibilityTimeout
        ChangeMessageVisibility({{"QueueUrl", path.QueueUrl}, {"ReceiptHandle", "some-receipt"}}, 400);
        // Invalid ReceiptHandle
        ChangeMessageVisibility({{"QueueUrl", path.QueueUrl}, {"ReceiptHandle", "unknown-receipt-handle"}, {"VisibilityTimeout", 30}}, 400);
        ChangeMessageVisibility({{"QueueUrl", path.QueueUrl}, {"ReceiptHandle", ""}, {"VisibilityTimeout", 30}}, 400);
        ChangeMessageVisibility({{"QueueUrl", path.QueueUrl}, {"ReceiptHandle", 123}, {"VisibilityTimeout", 30}}, 400);
        // Invalid VisibilityTimeout (negative)
        ChangeMessageVisibility({{"QueueUrl", path.QueueUrl}, {"ReceiptHandle", "some-receipt"}, {"VisibilityTimeout", -1}}, 400);
        // Invalid VisibilityTimeout (too large, > 43200 seconds = 12 hours)
        ChangeMessageVisibility({{"QueueUrl", path.QueueUrl}, {"ReceiptHandle", "some-receipt"}, {"VisibilityTimeout", 43201}}, 400);
    }

    Y_UNIT_TEST_F(TestChangeMessageVisibilityBasic, TFixture) {
        auto driver = MakeDriver(*this);
        const TSqsTopicPaths path;
        bool a = CreateTopic(driver, path.TopicName, path.ConsumerName);
        UNIT_ASSERT(a);

        TString body = "MessageBody-0";
        SendMessage({{"QueueUrl", path.QueueUrl}, {"MessageBody", body}});

        // Receive message with short visibility timeout
        auto json = ReceiveMessage({{"QueueUrl", path.QueueUrl}, {"WaitTimeSeconds", 20}, {"VisibilityTimeout", 60}});
        UNIT_ASSERT_VALUES_EQUAL(json["Messages"].GetArray().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(json["Messages"][0]["Body"], body);

        auto receiptHandle = json["Messages"][0]["ReceiptHandle"].GetString();
        UNIT_ASSERT(!receiptHandle.empty());

        // Extend visibility timeout
        auto changeJson = ChangeMessageVisibility({
            {"QueueUrl", path.QueueUrl},
            {"ReceiptHandle", receiptHandle},
            {"VisibilityTimeout", 120}
        });
        // Successful response should be empty (no error)
        UNIT_ASSERT(!changeJson.Has("__type"));
    }

    Y_UNIT_TEST_F(TestChangeMessageVisibilityZeroTimeout, TFixture) {
        auto driver = MakeDriver(*this);
        const TSqsTopicPaths path;
        bool a = CreateTopic(driver, path.TopicName, path.ConsumerName);
        UNIT_ASSERT(a);

        TString body = "MessageBody-0";
        SendMessage({{"QueueUrl", path.QueueUrl}, {"MessageBody", body}});

        // Receive message with visibility timeout
        auto json = ReceiveMessage({{"QueueUrl", path.QueueUrl}, {"WaitTimeSeconds", 20}, {"VisibilityTimeout", 60}});
        UNIT_ASSERT_VALUES_EQUAL(json["Messages"].GetArray().size(), 1);

        auto receiptHandle = json["Messages"][0]["ReceiptHandle"].GetString();
        UNIT_ASSERT(!receiptHandle.empty());

        // Set visibility timeout to 0 (make message immediately available)
        ChangeMessageVisibility({
            {"QueueUrl", path.QueueUrl},
            {"ReceiptHandle", receiptHandle},
            {"VisibilityTimeout", 0}
        });

        // Message should be immediately available again
        do {
            Sleep(TDuration::MilliSeconds(350));
            json = ReceiveMessage({{"QueueUrl", path.QueueUrl}, {"WaitTimeSeconds", 5}});
        } while (json["Messages"].GetArray().size() == 0);

        UNIT_ASSERT_VALUES_EQUAL(json["Messages"].GetArray().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(json["Messages"][0]["Body"], body);
    }

    Y_UNIT_TEST_F(TestChangeMessageVisibilityExtendTimeout, TFixture) {
        auto driver = MakeDriver(*this);
        const TSqsTopicPaths path;
        bool a = CreateTopic(driver, path.TopicName, path.ConsumerName);
        UNIT_ASSERT(a);

        TString body = "MessageBody-0";
        SendMessage({{"QueueUrl", path.QueueUrl}, {"MessageBody", body}});

        // Receive message with short visibility timeout
        auto json = ReceiveMessage({{"QueueUrl", path.QueueUrl}, {"WaitTimeSeconds", 20}, {"VisibilityTimeout", 2}});
        UNIT_ASSERT_VALUES_EQUAL(json["Messages"].GetArray().size(), 1);

        auto receiptHandle = json["Messages"][0]["ReceiptHandle"].GetString();
        UNIT_ASSERT(!receiptHandle.empty());

        // Extend visibility timeout before it expires
        ChangeMessageVisibility({
            {"QueueUrl", path.QueueUrl},
            {"ReceiptHandle", receiptHandle},
            {"VisibilityTimeout", 60}
        });

        // Wait for original timeout to pass
        Sleep(TDuration::Seconds(3));

        // Message should still be invisible (extended timeout)
        json = ReceiveMessage({{"QueueUrl", path.QueueUrl}, {"WaitTimeSeconds", 1}});
        UNIT_ASSERT_VALUES_EQUAL(json["Messages"].GetArray().size(), 0);
    }

    Y_UNIT_TEST_F(TestChangeMessageVisibilityBatchInvalid, TFixture) {
        auto driver = MakeDriver(*this);
        const TSqsTopicPaths path;
        bool a = CreateTopic(driver, path.TopicName, path.ConsumerName);
        UNIT_ASSERT(a);

        // Empty batch
        auto json = ChangeMessageVisibilityBatch({
            {"QueueUrl", path.QueueUrl},
            {"Entries", NJson::TJsonArray{}}
        }, 400);
        UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(json, "__type"), "AWS.SimpleQueueService.EmptyBatchRequest");

        // Too many entries (> 10)
        NJson::TJsonArray tooManyEntries;
        for (int i = 0; i < 11; ++i) {
            tooManyEntries.AppendValue(NJson::TJsonMap{
                {"Id", std::format("Id-{}", i)},
                {"ReceiptHandle", std::format("receipt-{}", i)},
                {"VisibilityTimeout", 30}
            });
        }
        json = ChangeMessageVisibilityBatch({
            {"QueueUrl", path.QueueUrl},
            {"Entries", tooManyEntries}
        }, 400);
        UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(json, "__type"), "AWS.SimpleQueueService.TooManyEntriesInBatchRequest");
    }

    Y_UNIT_TEST_F(TestChangeMessageVisibilityBatch, TFixture) {
        auto driver = MakeDriver(*this);
        const TSqsTopicPaths path;
        bool a = CreateTopic(driver, path.TopicName, path.ConsumerName);
        UNIT_ASSERT(a);

        // Send multiple messages
        auto json = SendMessageBatch({
            {"QueueUrl", path.QueueUrl},
            {"Entries", NJson::TJsonArray{
                NJson::TJsonMap{{"Id", "Id-1"}, {"MessageBody", "MessageBody-1"}},
                NJson::TJsonMap{{"Id", "Id-2"}, {"MessageBody", "MessageBody-2"}},
                NJson::TJsonMap{{"Id", "Id-3"}, {"MessageBody", "MessageBody-3"}},
            }}
        });
        const size_t n = 3;

        // Receive all messages
        THashMap<TString, TString> receiptHandles;
        while (receiptHandles.size() < n) {
            auto jsonReceived = ReceiveMessage({{"QueueUrl", path.QueueUrl}, {"WaitTimeSeconds", 5}, {"MaxNumberOfMessages", 10}, {"VisibilityTimeout", 60}});
            for (const auto& message : jsonReceived["Messages"].GetArray()) {
                const TString body = message["Body"].GetString();
                const TString receiptHandle = message["ReceiptHandle"].GetString();
                UNIT_ASSERT(receiptHandles.try_emplace(body, receiptHandle).second);
            }
        }

        // Build batch request with one invalid entry
        NJson::TJsonArray entries{
            NJson::TJsonMap{{"Id", "change-invalid"}, {"ReceiptHandle", "invalid"}, {"VisibilityTimeout", 30}},
        };

        THashSet<TString> ids;
        for (const auto& [body, receiptHandle] : receiptHandles) {
            TString id = "change-id-" + ToString(ids.size());
            entries.AppendValue(NJson::TJsonMap{
                {"Id", id},
                {"ReceiptHandle", receiptHandle},
                {"VisibilityTimeout", 120}
            });
            ids.insert(id);
        }

        auto changeJson = ChangeMessageVisibilityBatch({
            {"QueueUrl", path.QueueUrl},
            {"Entries", entries},
        });

        Cerr << (TStringBuilder() << "changeJson = " << WriteJson(changeJson, true, true) << '\n');

        UNIT_ASSERT_VALUES_EQUAL(changeJson["Successful"].GetArray().size(), n);
        for (const auto& message : changeJson["Successful"].GetArray()) {
            TString id = message["Id"].GetString();
            UNIT_ASSERT_C(ids.contains(id), LabeledOutput(id, ids.size()));
            ids.erase(id);
        }

        UNIT_ASSERT_VALUES_EQUAL(changeJson["Failed"].GetArray().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(changeJson["Failed"][0]["Id"], "change-invalid");
    }

    Y_UNIT_TEST_F(TestChangeMessageVisibilityBatchMixedTimeouts, TFixture) {
        auto driver = MakeDriver(*this);
        const TSqsTopicPaths path;
        bool a = CreateTopic(driver, path.TopicName, path.ConsumerName);
        UNIT_ASSERT(a);

        // Send multiple messages
        SendMessageBatch({
            {"QueueUrl", path.QueueUrl},
            {"Entries", NJson::TJsonArray{
                NJson::TJsonMap{{"Id", "Id-1"}, {"MessageBody", "MessageBody-1"}},
                NJson::TJsonMap{{"Id", "Id-2"}, {"MessageBody", "MessageBody-2"}},
            }}
        });

        // Receive all messages
        TVector<std::pair<TString, TString>> messages; // body -> receiptHandle
        while (messages.size() < 2) {
            auto jsonReceived = ReceiveMessage({{"QueueUrl", path.QueueUrl}, {"WaitTimeSeconds", 5}, {"MaxNumberOfMessages", 10}, {"VisibilityTimeout", 60}});
            for (const auto& message : jsonReceived["Messages"].GetArray()) {
                messages.emplace_back(message["Body"].GetString(), message["ReceiptHandle"].GetString());
            }
        }

        // Change visibility with different timeouts for each message
        auto changeJson = ChangeMessageVisibilityBatch({
            {"QueueUrl", path.QueueUrl},
            {"Entries", NJson::TJsonArray{
                NJson::TJsonMap{{"Id", "change-1"}, {"ReceiptHandle", messages[0].second}, {"VisibilityTimeout", 0}},  // Make immediately visible
                NJson::TJsonMap{{"Id", "change-2"}, {"ReceiptHandle", messages[1].second}, {"VisibilityTimeout", 300}}, // Extend timeout
            }},
        });

        UNIT_ASSERT_VALUES_EQUAL(changeJson["Successful"].GetArray().size(), 2);

        // First message should be available again (timeout = 0)
        NJson::TJsonValue jsonReceived;
        do {
            Sleep(TDuration::MilliSeconds(350));
            jsonReceived = ReceiveMessage({{"QueueUrl", path.QueueUrl}, {"WaitTimeSeconds", 5}});
        } while (jsonReceived["Messages"].GetArray().size() == 0);

        UNIT_ASSERT_VALUES_EQUAL(jsonReceived["Messages"].GetArray().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(jsonReceived["Messages"][0]["Body"], messages[0].first);
    }


    struct TGetQueueAttributesParams {
        bool Fifo = false;
        bool Dlq = false;
        int SharedConsumers = 1;
        TDuration RetentionPeriod = TDuration::Zero();
    };

    void TestGetQueueAttributesImpl(TFixture& fixture, const TGetQueueAttributesParams& params) {
        const TString database = "/Root";
        const TString topicName = "ExampleQueueName";
        const TString queueName = TString::Join(topicName, params.Fifo ? ".fifo" : "");
        auto driver = MakeDriver(fixture);
        auto consumerName = [](int i) { return std::format("ydb-sqs-consumer-{}", i); };
        auto queueUrlForConsumer = [&](int i) { return std::format("/v1/{}/{}/{}/{}/{}/{}", database.size(), database.c_str(), topicName.size(), topicName.c_str(), consumerName(i).size(), consumerName(i).c_str()); };
        const TDuration retentionPeriod = TDuration::Hours(10);
        const TDuration expectedRetention = params.RetentionPeriod != TDuration::Zero() ? params.RetentionPeriod : retentionPeriod;
        if (params.Dlq) {
            UNIT_ASSERT(CreateDlqTopic(driver));
        }
        {
            NYdb::NTopic::TCreateTopicSettings settings;
            settings.RetentionPeriod(retentionPeriod);
            settings.BeginAddConsumer("regular-consumer").EndAddConsumer();
            for (int i = 0; i < params.SharedConsumers; ++i) {
                auto& consumer = settings.BeginAddSharedConsumer(consumerName(i));
                consumer.KeepMessagesOrder(params.Fifo);
                consumer.ReceiveMessageWaitTime(TDuration::Seconds(10));
                consumer.ReceiveMessageDelay(TDuration::Seconds(1));
                consumer.DefaultProcessingTimeout(TDuration::Seconds(25));
                if (params.Dlq) {
                    auto&& dlqSettings = consumer.BeginDeadLetterPolicy();
                    dlqSettings.Enable();
                    dlqSettings.BeginCondition().MaxProcessingAttempts(117).EndCondition();
                    dlqSettings.MoveAction("DeadLetterQueue");
                    dlqSettings.EndDeadLetterPolicy();
                }
                if (params.RetentionPeriod != TDuration::Zero()) {
                    consumer.AvailabilityPeriod(params.RetentionPeriod);
                }
                consumer.EndAddConsumer();

            }
            Y_ENSURE(CreateTopic(driver, topicName, settings));
        }

        {
            const TString wrongConsumerQueueUrl = queueUrlForConsumer(params.SharedConsumers + 1);
            auto json = fixture.GetQueueAttributes({
                {"QueueUrl", wrongConsumerQueueUrl},
                {"AttributeNames", NJson::TJsonArray{"All"}},
            }, 400);
            UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(json, "__type"), "AWS.SimpleQueueService.NonExistentQueue");
        }
        if (params.SharedConsumers == 0) {
            return;
        }

        const TString resultQueueUrl = queueUrlForConsumer(0);

        fixture.GetQueueAttributes({{"wrong-field", "some-value"}}, 400);
        fixture.GetQueueAttributes({{"QueueUrl", "invalid-url"}}, 400);

        auto checkDlq = [&params](const NJson::TJsonValue& json, bool expectRedrivePolicyIfHasDlq = true, std::source_location loc = std::source_location::current()) {
            const TString subcase = std::format("line={}", loc.line());
            if (expectRedrivePolicyIfHasDlq && params.Dlq) {
                UNIT_ASSERT_C(json["Attributes"].Has("RedrivePolicy"), TStringBuilder() << subcase << " " << json.GetStringRobust());
                TString redrivePolicyJson = json["Attributes"]["RedrivePolicy"].GetString();
                NJson::TJsonValue redrivePolicy;
                UNIT_ASSERT_C(ReadJsonTree(redrivePolicyJson, &redrivePolicy), subcase);
                UNIT_ASSERT_VALUES_EQUAL_C(redrivePolicy["maxReceiveCount"].GetInteger(), 117, subcase);
                UNIT_ASSERT_VALUES_EQUAL_C(redrivePolicy["deadLetterTargetArn"].GetString(), "yrn:yc:ymq:ru-central1::/v1/5//Root/15/DeadLetterQueue/18/ydb-sqs-consumer-0", subcase);
            } else {
                TString redrivePolicyJson = json["Attributes"]["RedrivePolicy"].GetStringSafe("null");
                NJson::TJsonValue redrivePolicy;
                UNIT_ASSERT_C(ReadJsonTree(redrivePolicyJson, &redrivePolicy), subcase);
                UNIT_ASSERT_C(redrivePolicy.IsNull() || redrivePolicy.IsMap() && redrivePolicy.GetMap().empty(), subcase);
            }
        };
        auto checkFifo = [&params](const NJson::TJsonValue& json, bool expectFifoAttr = true, std::source_location loc = std::source_location::current()) {
            const TString subcase = std::format("line={}", loc.line());
            if (!expectFifoAttr) {
                UNIT_ASSERT_C(!json["Attributes"]["FifoQueue"].IsDefined(), subcase);
                return;
            } else if (params.Fifo) {
                UNIT_ASSERT_VALUES_EQUAL_C(json["Attributes"]["FifoQueue"].GetStringSafe(), "true", subcase);
            } else {
                UNIT_ASSERT_VALUES_EQUAL_C(json["Attributes"]["FifoQueue"].GetStringSafe("false"), "false", subcase);
            }
        };

        {
            auto json = fixture.GetQueueAttributes({
                {"QueueUrl", resultQueueUrl},
            });
            UNIT_ASSERT(json.GetMapSafe().empty());
        }

        {
            auto json = fixture.GetQueueAttributes({
                {"QueueUrl", resultQueueUrl},
                {"AttributeNames", NJson::TJsonArray{}}
            });
            UNIT_ASSERT(json.GetMapSafe().empty());
         }

        {
            auto json = fixture.GetQueueAttributes({
                {"QueueUrl", resultQueueUrl},
                {"AttributeNames", NJson::TJsonArray{"All"}}
            });
            UNIT_ASSERT_VALUES_EQUAL(json["Attributes"]["DelaySeconds"], "1");
            UNIT_ASSERT_VALUES_EQUAL(json["Attributes"]["ReceiveMessageWaitTimeSeconds"], "10");
            UNIT_ASSERT_VALUES_EQUAL(json["Attributes"]["VisibilityTimeout"], "25");
            UNIT_ASSERT_VALUES_EQUAL(json["Attributes"]["MessageRetentionPeriod"], ToString(expectedRetention.Seconds()));
            UNIT_ASSERT_GT(json["Attributes"].GetMapSafe().size(), 5);
            checkFifo(json);
            checkDlq(json);
            if (params.Dlq) {
                auto recreated = fixture.CreateQueue({
                    {"QueueName", std::format("{}@{}", topicName.c_str(), consumerName(0))},
                    {"Attributes", NJson::TJsonMap{
                        {"FifoQueue", params.Fifo ? "true" : "false"},
                        {"RedrivePolicy", json["Attributes"]["RedrivePolicy"]}}}
                });
                UNIT_ASSERT_VALUES_EQUAL(GetPathFromQueueUrlMap(recreated), resultQueueUrl + (params.Fifo ? ".fifo" : ""));
            }
        }

        {
            auto json = fixture.GetQueueAttributes({
                {"QueueUrl", resultQueueUrl},
                {"AttributeNames", NJson::TJsonArray{"All", "VisibilityTimeout"}}
            });
            UNIT_ASSERT_GT(json["Attributes"].GetMapSafe().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(json["Attributes"]["VisibilityTimeout"], "25");
            checkFifo(json);
            checkDlq(json);
        }

        {
            auto json = fixture.GetQueueAttributes({
                {"QueueUrl", resultQueueUrl},
                {"AttributeNames", NJson::TJsonArray{"VisibilityTimeout"}}
            });
            UNIT_ASSERT_VALUES_EQUAL(json["Attributes"].GetMapSafe().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(json["Attributes"]["VisibilityTimeout"], "25");
            checkFifo(json, false);
            checkDlq(json, false);
        }

        fixture.GetQueueAttributes({
            {"QueueUrl", resultQueueUrl},
            {"AttributeNames", NJson::TJsonArray{"UnknownAttribute"}}
        }, 400);

        fixture.GetQueueAttributes({
            {"QueueUrl", resultQueueUrl},
            {"AttributeNames", NJson::TJsonArray{"All", "UnknownAttribute"}}
        }, 400);

        fixture.GetQueueAttributes({
            {"QueueUrl", resultQueueUrl},
            {"AttributeNames", NJson::TJsonArray{"DelaySeconds", "UnknownAttribute"}}
        }, 400);

        {
            auto json = fixture.GetQueueAttributes({
                {"QueueUrl", resultQueueUrl},
                {"AttributeNames", NJson::TJsonArray{
                    "ApproximateNumberOfMessages",
                    "ApproximateNumberOfMessagesDelayed",
                    "ApproximateNumberOfMessagesNotVisible",
                    "CreatedTimestamp",
                    "DelaySeconds",
                    // "LastModifiedTimestamp",  // Not supported at this moment.
                    "MaximumMessageSize",
                    "MessageRetentionPeriod",
                    "QueueArn",
                    "ReceiveMessageWaitTimeSeconds",
                    "VisibilityTimeout",
                    "RedrivePolicy",
                    "FifoQueue",
                    "ContentBasedDeduplication",
                }}
            });
            UNIT_ASSERT_VALUES_EQUAL(json["Attributes"]["VisibilityTimeout"], "25");
            UNIT_ASSERT_VALUES_EQUAL(json["Attributes"]["MessageRetentionPeriod"], ToString(expectedRetention.Seconds()));
            UNIT_ASSERT_GT(json["Attributes"].GetMapSafe().size(), 5);
            checkFifo(json);
            checkDlq(json);
        }
    }

    Y_UNIT_TEST_F(TestGetQueueAttributesStd, TFixture) {
        TestGetQueueAttributesImpl(*this, TGetQueueAttributesParams{.Fifo = false, .Dlq = false, .SharedConsumers = 1});
    }
    Y_UNIT_TEST_F(TestGetQueueAttributesFifo, TFixture) {
        TestGetQueueAttributesImpl(*this, TGetQueueAttributesParams{.Fifo = true, .Dlq = false, .SharedConsumers = 1});
    }
    Y_UNIT_TEST_F(TestGetQueueAttributesStdDlq, TFixture) {
        TestGetQueueAttributesImpl(*this, TGetQueueAttributesParams{.Fifo = false, .Dlq = true, .SharedConsumers = 1});
    }
    Y_UNIT_TEST_F(TestGetQueueAttributesFifoDlq, TFixture) {
        TestGetQueueAttributesImpl(*this, TGetQueueAttributesParams{.Fifo = true, .Dlq = true, .SharedConsumers = 1});
    }
    Y_UNIT_TEST_F(TestGetQueueAttributesStd3Consumers, TFixture) {
        TestGetQueueAttributesImpl(*this, TGetQueueAttributesParams{.Fifo = false, .Dlq = false, .SharedConsumers = 3});
    }
    Y_UNIT_TEST_F(TestGetQueueAttributesFifo3Consumers, TFixture) {
        TestGetQueueAttributesImpl(*this, TGetQueueAttributesParams{.Fifo = true, .Dlq = false, .SharedConsumers = 3});
    }
    Y_UNIT_TEST_F(TestGetQueueAttributesStdDlq3Consumers, TFixture) {
        TestGetQueueAttributesImpl(*this, TGetQueueAttributesParams{.Fifo = false, .Dlq = true, .SharedConsumers = 3});
    }
    Y_UNIT_TEST_F(TestGetQueueAttributesFifoDlq3Consumers, TFixture) {
        TestGetQueueAttributesImpl(*this, TGetQueueAttributesParams{.Fifo = true, .Dlq = true, .SharedConsumers = 3});
    }
    Y_UNIT_TEST_F(TestGetQueueAttributesStd0Consumers, TFixture) {
        TestGetQueueAttributesImpl(*this, TGetQueueAttributesParams{.Fifo = false, .Dlq = false, .SharedConsumers = 0});
    }
    Y_UNIT_TEST_F(TestGetQueueAttributesFifo0Consumers, TFixture) {
        TestGetQueueAttributesImpl(*this, TGetQueueAttributesParams{.Fifo = true, .Dlq = false, .SharedConsumers = 0});
    }
    Y_UNIT_TEST_F(TestGetQueueAttributesStdDlq0Consumers, TFixture) {
        TestGetQueueAttributesImpl(*this, TGetQueueAttributesParams{.Fifo = false, .Dlq = true, .SharedConsumers = 0});
    }
    Y_UNIT_TEST_F(TestGetQueueAttributesFifoDlq0Consumers, TFixture) {
        TestGetQueueAttributesImpl(*this, TGetQueueAttributesParams{.Fifo = true, .Dlq = true, .SharedConsumers = 0});
    }
    Y_UNIT_TEST_F(TestGetQueueAttributesStdWithConsumersRetentionExtended, TFixture) {
        TestGetQueueAttributesImpl(*this, TGetQueueAttributesParams{.Fifo = false, .SharedConsumers = 1, .RetentionPeriod = TDuration::Hours(50)});
    }
    Y_UNIT_TEST_F(TestGetQueueAttributesFifoWithConsumersRetentionExtended, TFixture) {
        TestGetQueueAttributesImpl(*this, TGetQueueAttributesParams{.Fifo = true, .SharedConsumers = 1, .RetentionPeriod = TDuration::Hours(50)});
    }
    Y_UNIT_TEST_F(TestGetQueueAttributesStdWithConsumersRetentionShrinked, TFixture) {
        TestGetQueueAttributesImpl(*this, TGetQueueAttributesParams{.Fifo = false, .SharedConsumers = 1, .RetentionPeriod = TDuration::Hours(1)});
    }
    Y_UNIT_TEST_F(TestGetQueueAttributesFifoWithConsumersRetentionShrinked, TFixture) {
        TestGetQueueAttributesImpl(*this, TGetQueueAttributesParams{.Fifo = true, .SharedConsumers = 1, .RetentionPeriod = TDuration::Hours(1)});
    }

    Y_UNIT_TEST_F(TestGetQueueAttributesAbsoluteDlq, TFixture) {
        auto driver = MakeDriver(*this);
        UNIT_ASSERT(CreateDlqTopic(driver));
        NYdb::TClient schemeClient(*(KikimrServer->ServerSettings));
        schemeClient.TestMkDir("/Root", "Root");
        UNIT_ASSERT(CreateDlqTopic(driver, "/Root/Root/DeadLetterQueue"));

        NYdb::NTopic::TCreateTopicSettings settings;
        for (const TString& name : {TString("consumer"), TString("nested")}) {
            auto& consumer = settings.BeginAddSharedConsumer(name);
            auto&& dlq = consumer.BeginDeadLetterPolicy();
            dlq.Enable();
            dlq.BeginCondition().MaxProcessingAttempts(5).EndCondition();
            dlq.MoveAction(name == "consumer" ? "/Root/DeadLetterQueue" : "/Root/Root/DeadLetterQueue");
            dlq.EndDeadLetterPolicy();
            consumer.EndAddConsumer();
        }
        UNIT_ASSERT(CreateTopic(driver, "topic", settings));

        const auto readTarget = [&](const TString& consumer) {
            auto json = GetQueueAttributes({
                {"QueueUrl", TStringBuilder() << "/v1/5//Root/5/topic/" << consumer.size() << "/" << consumer},
                {"AttributeNames", NJson::TJsonArray{"RedrivePolicy"}},
            });
            NJson::TJsonValue policy;
            UNIT_ASSERT(NJson::ReadJsonTree(json["Attributes"]["RedrivePolicy"].GetString(), &policy));
            return policy["deadLetterTargetArn"].GetString();
        };
        for (bool enableRelativePaths : {false, true}) {
            ActorRuntime->GetAppData().FeatureFlags.SetEnableRelativePaths(enableRelativePaths);
            UNIT_ASSERT_VALUES_EQUAL(readTarget("consumer"), enableRelativePaths
                ? "yrn:yc:ymq:ru-central1::/v1/5//Root/15/DeadLetterQueue/8/consumer"
                : "yrn:yc:ymq:ru-central1::/v1/5//Root/21//Root/DeadLetterQueue/8/consumer");
            UNIT_ASSERT_VALUES_EQUAL(readTarget("nested"),
                "yrn:yc:ymq:ru-central1::/v1/5//Root/26//Root/Root/DeadLetterQueue/6/nested");
        }
    }

    Y_UNIT_TEST_F(TestCreateQueue, TFixture) {
        auto json = CreateQueue({{"QueueName", "ExampleQueueName"}});
        UNIT_ASSERT(!GetByPath<TString>(json, "QueueUrl").empty());
        TString queueUrl = GetPathFromQueueUrlMap(json);
        UNIT_ASSERT(queueUrl.Contains("ExampleQueueName"));
        UNIT_ASSERT(queueUrl.Contains("ydb-sqs-consumer"));
    }

    Y_UNIT_TEST_F(TestCreateQueueWithSecurityToken, TWithEnforceUserTokenRequirementFixture) {
        const TString queueName = "SecurityTokenQueue";
        auto json = CreateQueueWithSecurityToken({{"QueueName", queueName}});
        UNIT_ASSERT(!GetByPath<TString>(json, "QueueUrl").empty());
        TString queueUrl = GetPathFromQueueUrlMap(json);
        UNIT_ASSERT(queueUrl.Contains(queueName));
        UNIT_ASSERT(queueUrl.Contains("ydb-sqs-consumer"));
    }

    Y_UNIT_TEST_F(TestCreateQueueWithBadSecurityToken, TWithEnforceUserTokenRequirementFixture) {
        const TString queueName = "SecurityTokenQueue";
        auto json = CreateQueueWithSecurityToken({{"QueueName", queueName}}, "invalid_token", 400);
        TString resultType = GetByPath<TString>(json, "__type");
        UNIT_ASSERT_VALUES_EQUAL(resultType, "AccessDeniedException");
    }

    Y_UNIT_TEST_F(TestCreateQueueWithEmptySecurityToken, TWithEnforceUserTokenRequirementFixture) {
        const TString queueName = "SecurityTokenQueue";
        auto json = CreateQueueWithSecurityToken({{"QueueName", queueName}}, "", 400);
        TString resultType = GetByPath<TString>(json, "__type");
        UNIT_ASSERT_VALUES_EQUAL(resultType, "IncompleteSignature");
    }

    Y_UNIT_TEST_F(TestAuthPriority, TFixture) {
        // AWS temporary credentials send x-amz-security-token together with SigV4 signature.
        const TString queueName = "SigV4WithSessionTokenQueue";

        ActorRuntime->GetAppData().EnforceUserTokenRequirement = true;

        {
            auto res = SendHttpRequest(
                "/Root",
                "AmazonSQS.CreateQueue",
                NJson::TJsonMap{{"QueueName", queueName}},
                FormAuthorizationStr("unknown-region"),
                "application/json",
                "");
            UNIT_ASSERT_VALUES_EQUAL_C(res.HttpCode, 400, res.Body);
            NJson::TJsonMap json;
            UNIT_ASSERT(NJson::ReadJsonTree(res.Body, &json, true));
            TString resultType = GetByPath<TString>(json, "__type");
            UNIT_ASSERT_VALUES_EQUAL(resultType, "IncompleteSignature");
            TString message = GetByPath<TString>(json, "message");
            UNIT_ASSERT_VALUES_EQUAL(message, "Wrong service region: got unknown-region expected ru-central1");
        }

        {
            auto res = SendHttpRequest(
                "/Root",
                "AmazonSQS.CreateQueue",
                NJson::TJsonMap{{"QueueName", queueName}},
                FormAuthorizationStr("unknown-region"),
                "application/json",
                "__wrong_token__");
            UNIT_ASSERT_VALUES_EQUAL_C(res.HttpCode, 400, res.Body);
            NJson::TJsonMap json;
            UNIT_ASSERT(NJson::ReadJsonTree(res.Body, &json, true));
            TString resultType = GetByPath<TString>(json, "__type");
            UNIT_ASSERT_VALUES_EQUAL(resultType, "AccessDeniedException");
            TString message = GetByPath<TString>(json, "message");
            UNIT_ASSERT_VALUES_EQUAL(message, "Permission Denied");
        }

        {
            auto res = SendHttpRequest(
                "/Root",
                "AmazonSQS.CreateQueue",
                NJson::TJsonMap{{"QueueName", queueName}},
                FormAuthorizationStr("unknown-region"),
                "application/json",
                "root@builtin");
            UNIT_ASSERT_VALUES_EQUAL_C(res.HttpCode, 200, res.Body);
            NJson::TJsonMap json;
            UNIT_ASSERT(NJson::ReadJsonTree(res.Body, &json, true));
            UNIT_ASSERT(!GetByPath<TString>(json, "QueueUrl").empty());
            TString queueUrl = GetPathFromQueueUrlMap(json);
            UNIT_ASSERT(queueUrl.Contains(queueName));
            UNIT_ASSERT(queueUrl.Contains("ydb-sqs-consumer"));
        }
    }

    Y_UNIT_TEST_F(TestSqsSigV4ServiceIsForwardedToAccessService, TFixture) {
        auto res = SendHttpRequest(
            "/Root",
            "AmazonSQS.ListQueues",
            NJson::TJsonMap{},
            FormAuthorizationStr("ru-central1", "sqs"));
        UNIT_ASSERT_VALUES_EQUAL_C(res.HttpCode, 200, res.Body);
        UNIT_ASSERT_VALUES_EQUAL(GetCapturedAuthenticateService(*this), "sqs");
    }

    Y_UNIT_TEST_F(TestSqsSigV4EmptyServiceIsRejected, TFixture) {
        const TString authorization =
            "Authorization: AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/ru-central1, "
            "SignedHeaders=host;x-amz-date, Signature="
            "5da7c1a2acd57cee7505fc6676e4e544621c30862966e37dddb68e92efbe5d6b)__";
        auto res = SendHttpRequest(
            "/Root",
            "AmazonSQS.ListQueues",
            NJson::TJsonMap{},
            authorization);
        UNIT_ASSERT_VALUES_EQUAL_C(res.HttpCode, 400, res.Body);
        NJson::TJsonMap json;
        UNIT_ASSERT(NJson::ReadJsonTree(res.Body, &json, true));
        UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(json, "__type"), "IncompleteSignature");
        UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(json, "message"), "Service name should be provided");
    }

    Y_UNIT_TEST_F(TestKinesisSigV4ServiceIsForwardedToAccessService, TFixture) {
        auto res = SendHttpRequest(
            "/Root",
            "kinesisApi.ListStreams",
            NJson::TJsonMap{},
            FormAuthorizationStr("ru-central1", "kinesis"));
        UNIT_ASSERT_VALUES_EQUAL_C(res.HttpCode, 200, res.Body);
        UNIT_ASSERT_VALUES_EQUAL(GetCapturedAuthenticateService(*this), "kinesis");
    }

    Y_UNIT_TEST_F(TestCreateQueueSetsDefaultTopicMessageRateLimit, TFixture) {
        const TString queueName = "CreateQueueDefaultRateLimit";

        auto json = CreateQueue({{"QueueName", queueName}});
        UNIT_ASSERT(!GetByPath<TString>(json, "QueueUrl").empty());

        auto driver = MakeDriver(*this);
        auto client = TTopicClient(driver);

        auto desc = client.DescribeTopic(queueName).GetValueSync();
        UNIT_ASSERT_C(desc.IsSuccess(), desc.GetIssues().ToString());
        auto description = desc.GetTopicDescription();

        UNIT_ASSERT_VALUES_EQUAL(
            description.GetPartitionWriteSpeedMessagesPerSecond(),
            NPQ::DEFAULT_PARTITION_WRITE_SPEED_MESSAGES_PER_SECOND
        );
        UNIT_ASSERT_VALUES_EQUAL(
            description.GetPartitionWriteBurstMessages(),
            NPQ::DEFAULT_PARTITION_WRITE_SPEED_MESSAGES_PER_SECOND
        );
        UNIT_ASSERT_VALUES_EQUAL(description.GetRetentionPeriod(), NKikimr::NSqsTopic::V1::TOPIC_RETENTION_PERIOD);
        UNIT_ASSERT_VALUES_EQUAL(description.GetConsumers().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(
            description.GetConsumers()[0].GetAvailabilityPeriod(),
            NKikimr::NSqsTopic::V1::DEFAULT_MESSAGE_RETENTION_PERIOD);

        driver.Stop(true);
    }

    Y_UNIT_TEST_F(TestCreateQueueSetsContentBasedDeduplicationMessageRateLimit, TFixture) {
        const TString queueName = "CreateQueueDefaultRateLimit.fifo";

        auto json = CreateQueue({
            {"QueueName", queueName},
            {"Attributes", NJson::TJsonMap{{"FifoQueue", "true"}}}
        });
        UNIT_ASSERT(!GetByPath<TString>(json, "QueueUrl").empty());

        auto driver = MakeDriver(*this);
        auto client = TTopicClient(driver);

        auto desc = client.DescribeTopic(queueName).GetValueSync();
        UNIT_ASSERT_C(desc.IsSuccess(), desc.GetIssues().ToString());
        auto description = desc.GetTopicDescription();

        UNIT_ASSERT_VALUES_EQUAL(
            description.GetPartitionWriteSpeedMessagesPerSecond(),
            NPQ::FIFO_PARTITION_WRITE_SPEED_MESSAGES_PER_SECOND
        );
        UNIT_ASSERT_VALUES_EQUAL(
            description.GetPartitionWriteBurstMessages(),
            NPQ::FIFO_PARTITION_WRITE_BURST_MESSAGES
        );

        driver.Stop(true);
    }

    Y_UNIT_TEST_F(TestEnableContentBasedDeduplicationMessageRateLimit, TFixture) {
        const TString queueName = "CreateQueueDefaultRateLimit.fifo";

        auto json = CreateQueue({
            {"QueueName", queueName},
            {"Attributes", NJson::TJsonMap{{"FifoQueue", "true"}, {"ContentBasedDeduplication", "false"}}}
        });
        UNIT_ASSERT(!GetByPath<TString>(json, "QueueUrl").empty());
        TString queueUrl = GetPathFromQueueUrlMap(json);

        SetQueueAttributes({
            {"QueueUrl", queueUrl},
            {"Attributes", NJson::TJsonMap{{"ContentBasedDeduplication", "true"}}}
        });

        auto driver = MakeDriver(*this);
        auto client = TTopicClient(driver);

        auto desc = client.DescribeTopic(queueName).GetValueSync();
        UNIT_ASSERT_C(desc.IsSuccess(), desc.GetIssues().ToString());
        auto description = desc.GetTopicDescription();

        UNIT_ASSERT_VALUES_EQUAL(
            description.GetPartitionWriteSpeedMessagesPerSecond(),
            NPQ::FIFO_PARTITION_WRITE_SPEED_MESSAGES_PER_SECOND
        );
        UNIT_ASSERT_VALUES_EQUAL(
            description.GetPartitionWriteBurstMessages(),
            NPQ::FIFO_PARTITION_WRITE_BURST_MESSAGES
        );

        driver.Stop(true);
    }

    Y_UNIT_TEST_F(TestDisableContentBasedDeduplicationMessageRateLimit, TFixture) {
        const TString queueName = "CreateQueueDefaultRateLimit.fifo";

        auto json = CreateQueue({
            {"QueueName", queueName},
            {"Attributes", NJson::TJsonMap{{"FifoQueue", "true"}, {"ContentBasedDeduplication", "true"}}}
        });
        UNIT_ASSERT(!GetByPath<TString>(json, "QueueUrl").empty());
        TString queueUrl = GetPathFromQueueUrlMap(json);

        SetQueueAttributes({
            {"QueueUrl", queueUrl},
            {"Attributes", NJson::TJsonMap{{"ContentBasedDeduplication", "false"}}}
        });

        auto driver = MakeDriver(*this);
        auto client = TTopicClient(driver);

        auto desc = client.DescribeTopic(queueName).GetValueSync();
        UNIT_ASSERT_C(desc.IsSuccess(), desc.GetIssues().ToString());
        auto description = desc.GetTopicDescription();

        UNIT_ASSERT_VALUES_EQUAL(
            description.GetPartitionWriteSpeedMessagesPerSecond(),
            NPQ::FIFO_PARTITION_WRITE_SPEED_MESSAGES_PER_SECOND
        );
        UNIT_ASSERT_VALUES_EQUAL(
            description.GetPartitionWriteBurstMessages(),
            NPQ::FIFO_PARTITION_WRITE_BURST_MESSAGES
        );

        driver.Stop(true);
    }

    Y_UNIT_TEST_F(TestCreateQueueWithCustomConsumer, TFixture) {
        auto json = CreateQueue({{"QueueName", "ExampleQueueName@custom-consumer"}});
        UNIT_ASSERT(!GetByPath<TString>(json, "QueueUrl").empty());
        TString queueUrl = GetPathFromQueueUrlMap(json);
        UNIT_ASSERT(queueUrl.Contains("ExampleQueueName"));
        UNIT_ASSERT(queueUrl.Contains("custom-consumer"));
    }

    Y_UNIT_TEST_F(TestCreateQueueWithSameNameAndSameParams, TFixture) {
        auto req = NJson::TJsonMap{{"QueueName", "ExampleQueueName"}};
        auto json1 = CreateQueue(req);
        auto json2 = CreateQueue(req);
        UNIT_ASSERT_VALUES_EQUAL(GetPathFromQueueUrlMap(json1), GetPathFromQueueUrlMap(json2));
    }

    Y_UNIT_TEST_F(TestCreateQueueWithSameNameAndDifferentParams, TFixture) {
        auto req = NJson::TJsonMap{
            {"QueueName", "ExampleQueueName"},
            {"Attributes", NJson::TJsonMap{{"MessageRetentionPeriod", "60"}}}
        };
        CreateQueue(req);

        req["Attributes"]["MessageRetentionPeriod"] = "61";
        auto json = CreateQueue(req, 400);
        TString resultType = GetByPath<TString>(json, "__type");
        UNIT_ASSERT_VALUES_EQUAL(resultType, "ValidationError");
    }

    Y_UNIT_TEST_F(TestCreateQueueWithBadQueueName, TFixture) {
        auto json = CreateQueue({
            {"QueueName", "B?d_queue_name"},
            {"Attributes", NJson::TJsonMap{{"MessageRetentionPeriod", "60"}}}
        }, 400);
        TString resultType = GetByPath<TString>(json, "__type");
        UNIT_ASSERT_VALUES_EQUAL(resultType, "InvalidParameterValue");
    }

    Y_UNIT_TEST_F(TestCreateQueueWithEmptyName, TFixture) {
        auto json = CreateQueue({}, 400);
        TString resultType = GetByPath<TString>(json, "__type");
        UNIT_ASSERT_VALUES_EQUAL(resultType, "MissingParameter");
    }

    Y_UNIT_TEST_F(TestCreateQueueFifo, TFixture) {
        auto json = CreateQueue({
            {"QueueName", "ExampleQueue.fifo"},
            {"Attributes", NJson::TJsonMap{{"FifoQueue", "true"}}}
        });
        TString queueUrl = GetPathFromQueueUrlMap(json);
        UNIT_ASSERT(queueUrl.Contains("ExampleQueue.fifo"));
    }

    Y_UNIT_TEST_F(TestCreateFifoQueueWithoutSuffix, TFixture) {
        const TString queueName = "CreateQueueWithoutSuffix";

        auto json = CreateQueue({
            {"QueueName", queueName},
            {"Attributes", NJson::TJsonMap{{"FifoQueue", "true"}, {"ContentBasedDeduplication", "true"}}}
        });
        UNIT_ASSERT(!GetByPath<TString>(json, "QueueUrl").empty());

        TString queueUrl = GetPathFromQueueUrlMap(json);
        Cerr << (TStringBuilder() << "queueUrl: " << queueUrl << Endl);
        UNIT_ASSERT_C(queueUrl.Contains(queueName), queueUrl);

        json = GetQueueAttributes({{"QueueUrl", queueUrl}, {"AttributeNames", NJson::TJsonArray{"FifoQueue"}}});
        UNIT_ASSERT_VALUES_EQUAL(json["Attributes"]["FifoQueue"], "true");

        json = GetQueueUrl({{"QueueName", queueName}});
        UNIT_ASSERT(!GetByPath<TString>(json, "QueueUrl").empty());
        queueUrl = GetPathFromQueueUrlMap(json);
        Cerr << (TStringBuilder() << "queueUrl: " << queueUrl << Endl);
        UNIT_ASSERT_C(queueUrl.Contains(queueName), queueUrl);

        json = SendMessage({{"QueueUrl", queueUrl}, {"MessageBody", "test"}});
        UNIT_ASSERT(!GetByPath<TString>(json, "MessageId").empty());

        json = ReceiveMessage({{"QueueUrl", queueUrl}});
        UNIT_ASSERT_VALUES_EQUAL(json["Messages"].GetArray().size(), 1);
    }

    Y_UNIT_TEST_F(TestCreateQueueWithAttributes, TFixture) {
        auto json = CreateQueue({
            {"QueueName", "ExampleQueueName"},
            {"Attributes", NJson::TJsonMap{
                {"VisibilityTimeout", "30"},
                {"MessageRetentionPeriod", "3600"},
                {"MaximumMessageSize", "262144"}
            }}
        });
        UNIT_ASSERT(!GetByPath<TString>(json, "QueueUrl").empty());
    }

    Y_UNIT_TEST_F(TestCreateQueueExistingTopicWithSharedConsumer, TFixture) {
        // Create topic with shared consumer via Topic API
        auto driver = MakeDriver(*this);
        const TString topicName = "ExistingTopic";
        const TString consumerName = "ydb-sqs-consumer";

        Y_ENSURE(CreateTopic(driver, topicName, NYdb::NTopic::TCreateTopicSettings()
            .BeginAddSharedConsumer(consumerName)
                .KeepMessagesOrder(false)
                .DefaultProcessingTimeout(TDuration::Seconds(30))
            .EndAddConsumer()));

        // Try to create queue with same topic and consumer - should succeed
        auto json = CreateQueue({{"QueueName", topicName}});
        UNIT_ASSERT(!GetByPath<TString>(json, "QueueUrl").empty());
        TString queueUrl = GetPathFromQueueUrlMap(json);
        UNIT_ASSERT(queueUrl.Contains(topicName));
        UNIT_ASSERT(queueUrl.Contains(consumerName));
    }

    Y_UNIT_TEST_F(TestCreateQueueExistingTopicWithStreamingConsumer, TFixture) {
        // Create topic with regular (streaming) consumer via Topic API
        auto driver = MakeDriver(*this);
        const TString topicName = "ExistingTopicStreaming";
        const TString consumerName = "regular-consumer";

        Y_ENSURE(CreateTopic(driver, topicName, NYdb::NTopic::TCreateTopicSettings()
            .BeginAddConsumer(consumerName)  // Regular consumer, not shared
            .EndAddConsumer()));

        // Try to create queue with same topic and consumer - should fail
        auto json = CreateQueue({{"QueueName", topicName + "@" + consumerName}}, 400);
        TString resultType = GetByPath<TString>(json, "__type");
        UNIT_ASSERT_VALUES_EQUAL(resultType, "InvalidParameterValue");
    }

    Y_UNIT_TEST_F(TestCreateQueueExistingTopicNoConsumer, TFixture) {
        auto driver = MakeDriver(*this);
        const TString topicName = "ExistingTopicNoConsumer";
        const TString consumerName = "ydb-sqs-consumer";

        Y_ENSURE(CreateTopic(driver, topicName, NYdb::NTopic::TCreateTopicSettings()
            .RetentionPeriod(TDuration::Hours(24))
            .BeginAddConsumer("other-consumer")
            .EndAddConsumer()));

        auto json = CreateQueue({{"QueueName", topicName}});
        UNIT_ASSERT(!GetByPath<TString>(json, "QueueUrl").empty());
        TString queueUrl = GetPathFromQueueUrlMap(json);
        UNIT_ASSERT(queueUrl.Contains(topicName));
        UNIT_ASSERT(queueUrl.Contains(consumerName));
    }

    Y_UNIT_TEST_F(TestCreateQueueExistingTopicNoConsumerWithExtendedRetention, TFixture) {
        auto driver = MakeDriver(*this);
        const TString topicName = "ExistingTopicNoConsumerRetention";
        const TString consumerName = "ydb-sqs-consumer";
        const TDuration topicRetention = TDuration::Hours(24);
        const TDuration queueRetention = TDuration::Hours(48);

        Y_ENSURE(CreateTopic(driver, topicName, NYdb::NTopic::TCreateTopicSettings()
            .RetentionPeriod(topicRetention)
            .BeginAddConsumer("other-consumer")
            .EndAddConsumer()));

        auto json = CreateQueue({
            {"QueueName", topicName},
            {"Attributes", NJson::TJsonMap{{"MessageRetentionPeriod", ToString(queueRetention.Seconds())}}}
        });
        UNIT_ASSERT(!GetByPath<TString>(json, "QueueUrl").empty());
        TString queueUrl = GetPathFromQueueUrlMap(json);
        UNIT_ASSERT(queueUrl.Contains(topicName));
        UNIT_ASSERT(queueUrl.Contains(consumerName));

        auto attrJson = GetQueueAttributes({
            {"QueueUrl", queueUrl},
            {"AttributeNames", NJson::TJsonArray{"MessageRetentionPeriod"}}
        });
        UNIT_ASSERT_VALUES_EQUAL(attrJson["Attributes"]["MessageRetentionPeriod"], ToString(queueRetention.Seconds()));
    }

    Y_UNIT_TEST_F(TestDeleteQueueInvalid, TFixture) {
        auto json = DeleteQueue({{"QueueUrl", "InvalidExistentQueue"}}, 400);
    }

    Y_UNIT_TEST_F(TestDeleteQueueNonExisting, TFixture) {
        auto json = DeleteQueue({{"QueueUrl", NON_EXISTING_QUEUE_URL}}, 400);
        UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(json, "__type"), "AWS.SimpleQueueService.NonExistentQueue");
    }

    Y_UNIT_TEST_F(TestDeleteQueue, TFixture) {
        auto json = CreateQueue({{"QueueName", "ExampleQueueName"}});
        TString queueUrl = GetByPath<TString>(json, "QueueUrl");

        DeleteQueue({{"QueueUrl", queueUrl}});

        auto getQueueUrlRequest = CreateSqsGetQueueUrlRequest();
        for (const TInstant deadline = TDuration::Seconds(60).ToDeadLine(); TInstant::Now() <= deadline; ) {
            auto res = SendHttpRequest("/Root", "AmazonSQS.GetQueueUrl", getQueueUrlRequest, FormAuthorizationStr("ru-central1"));
            if (res.HttpCode == 200) {
                // The queue should be deleted within 60 seconds.
                Sleep(TDuration::MilliSeconds(250));
            } else {
                UNIT_ASSERT_VALUES_EQUAL(res.HttpCode, 400);
                UNIT_ASSERT(NJson::ReadJsonTree(res.Body, &json));
                UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(json, "__type"), "AWS.SimpleQueueService.NonExistentQueue");
                return;
            }
        }
        UNIT_FAIL("Queue was not deleted");
    }

    Y_UNIT_TEST_F(TestDeleteQueueMultiConsumer, TFixture) {
        const int nConsumers = 10;
        auto driver = MakeDriver(*this);

        const TString queueName = "ExampleQueueName";
        auto consumerName = [](int i) { return "user_consumer" + ToString(i); };
        auto queueUrl = [&](int i) {
            return std::format("/v1/5//Root/{}/{}/{}/{}", queueName.size(), queueName.c_str(), consumerName(i).size(), consumerName(i).c_str());
        };
        {
            NYdb::NTopic::TCreateTopicSettings settings;
            for (int i = 0; i < nConsumers; ++i) {
                settings.BeginAddSharedConsumer(consumerName(i)).KeepMessagesOrder(false).DefaultProcessingTimeout(TDuration::Seconds(20)).EndAddConsumer();
            }
            Y_ENSURE(CreateTopic(driver, queueName, settings));
        }
        auto client = TTopicClient(driver);
        for (int consumerRemains = nConsumers; consumerRemains >= 0; --consumerRemains) {
            auto desc = client.DescribeTopic(queueName, NYdb::NTopic::TDescribeTopicSettings{}.IncludeLocation(true)).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(desc.IsSuccess(), consumerRemains > 0, consumerRemains);
            auto description = desc.GetTopicDescription();
            desc.Out(Cerr);
            for (const auto& c : description.GetConsumers()) {
                Cerr << c.GetConsumerName() << Endl;
            }
            UNIT_ASSERT_VALUES_EQUAL_C(consumerRemains, description.GetConsumers().size(), consumerRemains);

            for (int i = 0; i < nConsumers; ++i) {
                const TString requestQueueName = queueName + "@" + consumerName(i);
                const int code = (i < consumerRemains) ? 200 : 400;
                auto json = GetQueueUrl({{"QueueName", requestQueueName},}, code);
            }

            if (consumerRemains > 0) {
                DeleteQueue({{"QueueUrl", queueUrl(consumerRemains - 1)}});
            }
        }
    }

    Y_UNIT_TEST_F(TestSetQueueAttributesBasic, TFixture) {
        auto json = CreateQueue({
            {"QueueName", "TestSetAttrsQueue"},
            {"Attributes", NJson::TJsonMap{{"VisibilityTimeout", "30"}}}
        });
        TString queueUrl = GetPathFromQueueUrlMap(json);

        SetQueueAttributes({
            {"QueueUrl", queueUrl},
            {"Attributes", NJson::TJsonMap{{"VisibilityTimeout", "60"}}}
        });

        auto attrJson = GetQueueAttributes({
            {"QueueUrl", queueUrl},
            {"AttributeNames", NJson::TJsonArray{"VisibilityTimeout"}}
        });
        UNIT_ASSERT_VALUES_EQUAL(attrJson["Attributes"]["VisibilityTimeout"], "60");
    }

    Y_UNIT_TEST_F(TestSetQueueAttributesMultiple, TFixture) {
        auto json = CreateQueue({
            {"QueueName", "TestSetAttrsMultiQueue"},
            {"Attributes", NJson::TJsonMap{
                {"VisibilityTimeout", "30"},
                {"DelaySeconds", "0"},
                {"ReceiveMessageWaitTimeSeconds", "0"}
            }}
        });
        TString queueUrl = GetPathFromQueueUrlMap(json);

        SetQueueAttributes({
            {"QueueUrl", queueUrl},
            {"Attributes", NJson::TJsonMap{
                {"VisibilityTimeout", "120"},
                {"DelaySeconds", "5"},
                {"ReceiveMessageWaitTimeSeconds", "10"}
            }}
        });

        auto attrJson = GetQueueAttributes({
            {"QueueUrl", queueUrl},
            {"AttributeNames", NJson::TJsonArray{"All"}}
        });
        UNIT_ASSERT_VALUES_EQUAL(attrJson["Attributes"]["VisibilityTimeout"], "120");
        UNIT_ASSERT_VALUES_EQUAL(attrJson["Attributes"]["DelaySeconds"], "5");
        UNIT_ASSERT_VALUES_EQUAL(attrJson["Attributes"]["ReceiveMessageWaitTimeSeconds"], "10");
    }

    Y_UNIT_TEST_F(TestSetQueueAttributesFifoImmutable, TFixture) {
        auto json = CreateQueue({
            {"QueueName", "TestFifoImmutable.fifo"},
            {"Attributes", NJson::TJsonMap{{"FifoQueue", "true"}}}
        });
        TString queueUrl = GetPathFromQueueUrlMap(json);

        auto errorJson = SetQueueAttributes({
            {"QueueUrl", queueUrl},
            {"Attributes", NJson::TJsonMap{{"FifoQueue", "false"}}}
        }, 400);
        UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(errorJson, "__type"), "InvalidParameterValue");
    }

    Y_UNIT_TEST_F(TestSetQueueAttributesNonExistentQueue, TFixture) {
        auto errorJson = SetQueueAttributes({
            {"QueueUrl", NON_EXISTING_QUEUE_URL},
            {"Attributes", NJson::TJsonMap{{"VisibilityTimeout", "60"}}}
        }, 400);
        UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(errorJson, "__type"), "AWS.SimpleQueueService.NonExistentQueue");
    }

    Y_UNIT_TEST_F(TestSetQueueAttributesNonExistentConsumer, TFixture) {
        auto driver = MakeDriver(*this);
        const TString topicName = "SetAttrsTopicNoConsumer";

        Y_ENSURE(CreateTopic(driver, topicName, NYdb::NTopic::TCreateTopicSettings()
            .BeginAddConsumer("other-consumer")
            .EndAddConsumer()));

        auto errorJson = SetQueueAttributes({
            {"QueueUrl", std::format("/v1/5//Root/{}/{}/16/ydb-sqs-consumer", topicName.size(), topicName.c_str())},
            {"Attributes", NJson::TJsonMap{{"VisibilityTimeout", "60"}}}
        }, 400);
        UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(errorJson, "__type"), "AWS.SimpleQueueService.NonExistentQueue");
    }

    Y_UNIT_TEST_F(TestSetQueueAttributesInvalidValues, TFixture) {
        auto json = CreateQueue({
            {"QueueName", "TestSetAttrsInvalid"},
            {"Attributes", NJson::TJsonMap{{"VisibilityTimeout", "30"}}}
        });
        TString queueUrl = GetPathFromQueueUrlMap(json);

        auto errorJson = SetQueueAttributes({
            {"QueueUrl", queueUrl},
            {"Attributes", NJson::TJsonMap{{"VisibilityTimeout", "-1"}}}
        }, 400);
        UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(errorJson, "__type"), "InvalidParameterValue");

        errorJson = SetQueueAttributes({
            {"QueueUrl", queueUrl},
            {"Attributes", NJson::TJsonMap{{"DelaySeconds", "901"}}}
        }, 400);
        UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(errorJson, "__type"), "InvalidParameterValue");
    }

    Y_UNIT_TEST_F(TestSetQueueAttributesUnknownAttribute, TFixture) {
        auto json = CreateQueue({{"QueueName", "TestSetAttrsUnknown"}});
        TString queueUrl = GetPathFromQueueUrlMap(json);

        auto errorJson = SetQueueAttributes({
            {"QueueUrl", queueUrl},
            {"Attributes", NJson::TJsonMap{{"UnknownAttribute", "value"}}}
        }, 400);
        UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(errorJson, "__type"), "InvalidParameterValue");
    }

    Y_UNIT_TEST_F(TestSetQueueAttributesRedrivePolicy, TFixture) {
        auto dlqJson = CreateQueue({
            {"QueueName", "SetAttrsDLQ.fifo"},
            {"Attributes", NJson::TJsonMap{{"FifoQueue", "true"}}}
        });
        TString dlqUrl = GetPathFromQueueUrlMap(dlqJson);

        auto dlqAttrJson = GetQueueAttributes({
            {"QueueUrl", dlqUrl},
            {"AttributeNames", NJson::TJsonArray{"QueueArn"}}
        });
        TString dlqArn = GetByPath<TString>(dlqAttrJson, "Attributes.QueueArn");

        auto json = CreateQueue({
            {"QueueName", "SetAttrsMain.fifo"},
            {"Attributes", NJson::TJsonMap{{"FifoQueue", "true"}, {"ContentBasedDeduplication", "true"}}}
        });
        TString queueUrl = GetPathFromQueueUrlMap(json);

        TString redrivePolicy = TStringBuilder() << R"({"deadLetterTargetArn":")" << dlqArn << R"(","maxReceiveCount":5})";
        SetQueueAttributes({
            {"QueueUrl", queueUrl},
            {"Attributes", NJson::TJsonMap{{"RedrivePolicy", redrivePolicy}}}
        });

        auto attrJson = GetQueueAttributes({
            {"QueueUrl", queueUrl},
            {"AttributeNames", NJson::TJsonArray{"RedrivePolicy", "ContentBasedDeduplication"}}
        });
        UNIT_ASSERT(attrJson["Attributes"].Has("RedrivePolicy"));
        TString resultPolicy = attrJson["Attributes"]["RedrivePolicy"].GetString();
        NJson::TJsonValue policyJson;
        UNIT_ASSERT(NJson::ReadJsonTree(resultPolicy, &policyJson));
        UNIT_ASSERT_VALUES_EQUAL(policyJson["maxReceiveCount"].GetInteger(), 5);
        UNIT_ASSERT_VALUES_EQUAL(attrJson["Attributes"]["ContentBasedDeduplication"], "true");
    }

    Y_UNIT_TEST_F(TestSetQueueAttributesRetentionPeriod, TFixture) {
        auto json = CreateQueue({
            {"QueueName", "TestSetAttrsRetention"},
            {"Attributes", NJson::TJsonMap{{"MessageRetentionPeriod", "3600"}}}
        });
        TString queueUrl = GetPathFromQueueUrlMap(json);

        auto driver = MakeDriver(*this);
        auto client = TTopicClient(driver);
        auto describe = [&]() -> NYdb::NTopic::TTopicDescription {
            auto desc = client.DescribeTopic("TestSetAttrsRetention").GetValueSync();
            UNIT_ASSERT_C(desc.IsSuccess(), desc.GetIssues().ToString());
            return desc.GetTopicDescription();
        };

        {
            auto description = describe();
            UNIT_ASSERT_VALUES_EQUAL(description.GetRetentionPeriod(), NKikimr::NSqsTopic::V1::TOPIC_RETENTION_PERIOD);
            UNIT_ASSERT_VALUES_EQUAL(description.GetConsumers().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(description.GetConsumers()[0].GetAvailabilityPeriod(), TDuration::Seconds(3600));
        }

        SetQueueAttributes({
            {"QueueUrl", queueUrl},
            {"Attributes", NJson::TJsonMap{{"MessageRetentionPeriod", "7200"}}}
        });

        {
            auto description = describe();
            UNIT_ASSERT_VALUES_EQUAL(description.GetRetentionPeriod(), NKikimr::NSqsTopic::V1::TOPIC_RETENTION_PERIOD);
            UNIT_ASSERT_VALUES_EQUAL(description.GetConsumers().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(description.GetConsumers()[0].GetAvailabilityPeriod(), TDuration::Seconds(7200));
        }

        auto attrJson = GetQueueAttributes({
            {"QueueUrl", queueUrl},
            {"AttributeNames", NJson::TJsonArray{"MessageRetentionPeriod"}}
        });
        UNIT_ASSERT_VALUES_EQUAL(attrJson["Attributes"]["MessageRetentionPeriod"], "7200");
        driver.Stop(true);
    }

    Y_UNIT_TEST_F(TestPurgeQueueInvalid, TFixture) {
        auto json = PurgeQueue({{"QueueUrl", "invlid-queue-url"}}, 400);
    }

    Y_UNIT_TEST_F(TestPurgeQueueNonExisting, TFixture) {
        auto json = PurgeQueue({{"QueueUrl", NON_EXISTING_QUEUE_URL}}, 400);
        UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(json, "__type"), "AWS.SimpleQueueService.NonExistentQueue");
    }

    Y_UNIT_TEST_F(TestPurgeQueue, TFixture) {
        auto driver = MakeDriver(*this);
        auto client = TTopicClient(driver);

        const int nMessages = 5;
        const TString queueName = "queueName";
        const TString consumer = "consumer-3";
        Y_ENSURE(CreateTopic(driver, queueName, consumer));

        auto describeAndCountUncommited = [&]() {
            auto desc = client.DescribeConsumer(queueName, consumer, NYdb::NTopic::TDescribeConsumerSettings{}.IncludeStats(true)).GetValueSync();
            UNIT_ASSERT_C(desc.IsSuccess(), queueName);
            auto description = desc.GetConsumerDescription();
            desc.Out(Cerr);
            ui64 offsetDiff = 0;
            for (const NYdb::NTopic::TPartitionInfo& part : description.GetPartitions()) {
                UNIT_ASSERT_C(part.GetPartitionStats().has_value(), part.GetPartitionId());
                UNIT_ASSERT_C(part.GetPartitionConsumerStats().has_value(), part.GetPartitionId());
                offsetDiff += part.GetPartitionStats().value().GetEndOffset() -
                              part.GetPartitionConsumerStats().value().GetCommittedOffset();
            }
            return offsetDiff;
        };
        UNIT_ASSERT_VALUES_EQUAL(describeAndCountUncommited(), 0);

        auto json = CreateQueue({{"QueueName", queueName + "@" + consumer}});
        auto queueUrl = GetByPath<TString>(json, "QueueUrl");
        UNIT_ASSERT_VALUES_EQUAL(describeAndCountUncommited(), 0);

        for (int i = 0; i < nMessages; ++i) {
            SendMessage({{"QueueUrl", queueUrl}, {"MessageBody", "MessageBody-" + ToString(i)}});
        }

        // All available messages in a queue (including in-flight messages) should be deleted.
        // Set VisibilityTimeout to large value to be sure the message is in-flight during the test.
        json = ReceiveMessage({{"QueueUrl", queueUrl}, {"WaitTimeSeconds", 1}, {"MaxNumberOfMessages", 3}, {"VisibilityTimeout", 43000}}); // ~12 hours
        UNIT_ASSERT_VALUES_UNEQUAL(json["Messages"].GetArray().size(), 0);
        UNIT_ASSERT_VALUES_EQUAL(describeAndCountUncommited(), nMessages);
        PurgeQueue({{"QueueUrl", queueUrl}});

        json = ReceiveMessage({{"QueueUrl", queueUrl}, {"WaitTimeSeconds", 1}, {"VisibilityTimeout", 30}});
        UNIT_ASSERT_VALUES_EQUAL(json["Messages"].GetArray().size(), 0);
        UNIT_ASSERT_VALUES_EQUAL(describeAndCountUncommited(), 0);
    }

    Y_UNIT_TEST_F(TestGetQueueUrlWithIAM, TFixture) {
        auto req = CreateSqsGetQueueUrlRequest();
        req["QueueName"] = "not-existing-queue";
        auto res = SendHttpRequest("/Root?folderId=XXX", "AmazonSQS.GetQueueUrl", std::move(req), "X-YaCloud-SubjectToken: Bearer proxy_sa@builtin");
        UNIT_ASSERT_VALUES_EQUAL(res.HttpCode, 400);

        NJson::TJsonValue json;
        UNIT_ASSERT(NJson::ReadJsonTree(res.Body, &json));
        TString resultType = GetByPath<TString>(json, "__type");
        UNIT_ASSERT_VALUES_EQUAL(resultType, "AWS.SimpleQueueService.NonExistentQueue");
        TString resultMessage = GetByPath<TString>(json, "message");
        UNIT_ASSERT_STRING_CONTAINS(resultMessage, "The specified queue doesn't exist");
    }

    Y_UNIT_TEST_F(TestNoAuthGetQueueUrlEmpty, TNoAuthFixture) {
        auto json = GetQueueUrl({}, 400);
        UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(json, "__type"), "MissingParameter");
    }

    Y_UNIT_TEST_F(TestNoAuthGetQueueUrl, TNoAuthFixture) {
        auto driver = MakeDriver(*this);
        const TString topicName = "ExampleQueueName";
        const TString consumer = "ydb-sqs-consumer";

        Y_ENSURE(CreateTopic(driver, topicName, consumer));

        const TString queueUrl = std::format("/v1/5//Root/{}/{}/{}/{}", topicName.size(), topicName.c_str(), consumer.size(), consumer.c_str());
        auto queueName = topicName;
        auto json = GetQueueUrl({{"QueueName", queueName}});
        UNIT_ASSERT_VALUES_EQUAL(queueUrl, GetPathFromQueueUrlMap(json));

        // ignore QueueOwnerAWSAccountId parameter.
        json = GetQueueUrl({{"QueueName", queueName}, {"QueueOwnerAWSAccountId", "some-account-id"}});
        UNIT_ASSERT_VALUES_EQUAL(queueUrl, GetPathFromQueueUrlMap(json));

        json = GetQueueUrl({{"QueueName", queueName}, {"WrongParameter", "some-value"}}, 400);
        UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(json, "__type"), "InvalidArgumentException");
    }

    Y_UNIT_TEST_F(TestNoAuthGetQueueUrlOfNotExistingQueue, TNoAuthFixture) {
        auto json = GetQueueUrl({{"QueueName", "not-existing-queue"}}, 400);
        TString resultType = GetByPath<TString>(json, "__type");
        UNIT_ASSERT_VALUES_EQUAL(resultType, "AWS.SimpleQueueService.NonExistentQueue");
        TString resultMessage = GetByPath<TString>(json, "message");
        UNIT_ASSERT_VALUES_EQUAL(resultMessage, "The specified queue doesn't exist");
    }

    Y_UNIT_TEST_F(TestNoAuthGetQueueUrlWithConsumer, TNoAuthFixture) {
        auto driver = MakeDriver(*this);
        const TString consumer = "user_consumer";
        const TString queueName = "ExampleQueueName";
        Y_ENSURE(CreateTopic(driver, queueName, consumer));
        const TString queueUrl = std::format("/v1/5//Root/{}/{}/{}/{}", queueName.size(), queueName.c_str(), consumer.size(), consumer.c_str());
        const TString requestQueueName = queueName + "@" + consumer;
        auto json = GetQueueUrl({
            {"QueueName", requestQueueName},
        });
        UNIT_ASSERT_VALUES_EQUAL(queueUrl, GetPathFromQueueUrlMap(json));

        const TString requestQueueNameWithWrongConsumer = queueName + "@" + "wrong_consumer";
        json = GetQueueUrl({
                               {"QueueName", requestQueueNameWithWrongConsumer},
                           }, 400);
        TString resultType = GetByPath<TString>(json, "__type");
        UNIT_ASSERT_VALUES_EQUAL(resultType, "AWS.SimpleQueueService.NonExistentQueue");
    }

    Y_UNIT_TEST_F(TestNoAuthSendMessage, TNoAuthFixture) {
        auto driver = MakeDriver(*this);
        const TSqsTopicPaths path;

        bool a = CreateTopic(driver, path.TopicName, path.ConsumerName);
        UNIT_ASSERT(a);

        auto json0 = SendMessage({
            {"QueueUrl", path.QueueUrl},
            {"MessageBody", "MessageBody-0"},
        });
        UNIT_ASSERT(!GetByPath<TString>(json0, "SequenceNumber").empty());
        UNIT_ASSERT(!GetByPath<TString>(json0, "MD5OfMessageBody").empty());
        UNIT_ASSERT(!GetByPath<TString>(json0, "MessageId").empty());

        auto json1 = SendMessage({
            {"QueueUrl", path.QueueUrl},
            {"MessageBody", ""},
            {"DelaySeconds", 900},
        });
        UNIT_ASSERT(!GetByPath<TString>(json1, "SequenceNumber").empty());
        UNIT_ASSERT(!GetByPath<TString>(json1, "MD5OfMessageBody").empty());
        UNIT_ASSERT(!GetByPath<TString>(json1, "MessageId").empty());
        constexpr TStringBuf emptyStringHash = "d41d8cd98f00b204e9800998ecf8427e";
        UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(json1, "MD5OfMessageBody"), emptyStringHash);
        UNIT_ASSERT_VALUES_UNEQUAL(GetByPath<TString>(json0, "MessageId"), GetByPath<TString>(json1, "MessageId"));

        const auto messages = ReadMessagesSync(driver, path.TopicPath, false, 2, TDuration::Minutes(5));
        UNIT_ASSERT_VALUES_EQUAL(messages.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(messages[0].GetData(), "MessageBody-0");
        UNIT_ASSERT_VALUES_EQUAL(messages[1].GetData(), "");
    }

    Y_UNIT_TEST_F(TestNoAuthReceiveMessage, TNoAuthFixture) {
        auto driver = MakeDriver(*this);
        const TSqsTopicPaths path;
        bool a = CreateTopic(driver, path.TopicName, path.ConsumerName);
        UNIT_ASSERT(a);

        auto jsonSend = SendMessage({
            {"QueueUrl", path.QueueUrl},
            {"MessageBody", "MessageBody-0"},
        });

        auto jsonReceived = ReceiveMessage({{"QueueUrl", path.QueueUrl}, {"WaitTimeSeconds", 20}});
        UNIT_ASSERT_VALUES_EQUAL(jsonReceived["Messages"].GetArraySafe().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(jsonReceived["Messages"][0]["Body"], "MessageBody-0");
        CompareCommonSendAndReceivedAttrubutes(jsonSend, jsonReceived["Messages"][0]);
        // Second call during visibility timeout
        jsonReceived = ReceiveMessage({{"QueueUrl", path.QueueUrl}, {"WaitTimeSeconds", 1}});
        UNIT_ASSERT_VALUES_EQUAL(jsonReceived["Messages"].GetArray().size(), 0);
    }

    Y_UNIT_TEST_F(TestNoAuthDeleteMessage, TNoAuthFixture) {
        auto driver = MakeDriver(*this);
        const TSqsTopicPaths path;
        bool a = CreateTopic(driver, path.TopicName, path.ConsumerName);
        UNIT_ASSERT(a);
        TString body = "MessageBody-0";
        SendMessage({{"QueueUrl", path.QueueUrl}, {"MessageBody", body}});
        auto json = ReceiveMessage({{"QueueUrl", path.QueueUrl}, {"WaitTimeSeconds", 20}});

        UNIT_ASSERT_VALUES_EQUAL(json["Messages"].GetArray().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(json["Messages"][0]["Body"], body);

        auto receiptHandle = json["Messages"][0]["ReceiptHandle"].GetString();
        UNIT_ASSERT(!receiptHandle.empty());

        DeleteMessage({{"QueueUrl", path.QueueUrl}, {"ReceiptHandle", receiptHandle}});
    }

    Y_UNIT_TEST_F(TestNoAuthCreateQueue, TNoAuthFixture) {
        auto json = CreateQueue({{"QueueName", "ExampleQueueName"}});
        UNIT_ASSERT(!GetByPath<TString>(json, "QueueUrl").empty());
        TString queueUrl = GetPathFromQueueUrlMap(json);
        UNIT_ASSERT(queueUrl.Contains("ExampleQueueName"));
        UNIT_ASSERT(queueUrl.Contains("ydb-sqs-consumer"));
    }

    Y_UNIT_TEST_F(TestNoAuthDeleteQueue, TNoAuthFixture) {
        auto json = CreateQueue({{"QueueName", "ExampleQueueName"}});
        TString queueUrl = GetByPath<TString>(json, "QueueUrl");
        DeleteQueue({{"QueueUrl", queueUrl}});
        json = GetQueueUrl({{"QueueName", "ExampleQueueName"}}, 400);
        UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(json, "__type"), "AWS.SimpleQueueService.NonExistentQueue");
    }

    Y_UNIT_TEST_F(TestNoAuthWithEnforceUserTokenGetQueueUrlEmpty, TNoAuthWithEnforceUserTokenRequirementFixture) {
        auto json = GetQueueUrl({}, 400);
        UNIT_ASSERT_STRING_CONTAINS(GetByPath<TString>(json, "__type"), "IncompleteSignature");
    }

    Y_UNIT_TEST_F(TestNoAuthWithEnforceUserTokenGetQueueUrl, TNoAuthWithEnforceUserTokenRequirementFixture) {
        auto driver = MakeDriver(*this);
        const TString topicName = "ExampleQueueName";
        const TString consumer = "ydb-sqs-consumer";

        Y_ENSURE(CreateTopic(driver, topicName, consumer));

        const TString queueUrl = std::format("/v1/5//Root/{}/{}/{}/{}", topicName.size(), topicName.c_str(), consumer.size(), consumer.c_str());
        auto queueName = topicName;
        auto json = GetQueueUrl({{"QueueName", queueName}}, 400);
        UNIT_ASSERT_STRING_CONTAINS(GetByPath<TString>(json, "__type"), "IncompleteSignature");
    }

    Y_UNIT_TEST_F(TestNoAuthWithEnforceUserTokenGetQueueUrlOfNotExistingQueue, TNoAuthWithEnforceUserTokenRequirementFixture) {
        auto json = GetQueueUrl({{"QueueName", "not-existing-queue"}}, 400);
        TString resultType = GetByPath<TString>(json, "__type");
        UNIT_ASSERT_STRING_CONTAINS(GetByPath<TString>(json, "__type"), "IncompleteSignature");
    }

    Y_UNIT_TEST_F(TestNoAuthWithEnforceUserTokenSendMessage, TNoAuthWithEnforceUserTokenRequirementFixture) {
        auto driver = MakeDriver(*this);
        const TSqsTopicPaths path;

        bool a = CreateTopic(driver, path.TopicName, path.ConsumerName);
        UNIT_ASSERT(a);

        auto json = SendMessage({
            {"QueueUrl", path.QueueUrl},
            {"MessageBody", "MessageBody-0"},
        }, 400);
        UNIT_ASSERT_STRING_CONTAINS(GetByPath<TString>(json, "__type"), "IncompleteSignature");
    }

    Y_UNIT_TEST_F(TestNoAuthWithEnforceUserTokenReceiveMessage, TWithEnforceUserTokenRequirementFixture) {
        auto driver = MakeDriver(*this);
        const TSqsTopicPaths path;
        bool a = CreateTopic(driver, path.TopicName, path.ConsumerName);
        UNIT_ASSERT(a);

        auto jsonSend = SendMessage({
            {"QueueUrl", path.QueueUrl},
            {"MessageBody", "MessageBody-0"},
        });

        DisableAuthorization();

        auto json = ReceiveMessage({{"QueueUrl", path.QueueUrl}, {"WaitTimeSeconds", 20}}, 400);
        UNIT_ASSERT_STRING_CONTAINS(GetByPath<TString>(json, "__type"), "IncompleteSignature");
    }

    Y_UNIT_TEST_F(TestNoAuthWithEnforceUserTokenDeleteMessage, TWithEnforceUserTokenRequirementFixture) {
        auto driver = MakeDriver(*this);
        const TSqsTopicPaths path;
        bool a = CreateTopic(driver, path.TopicName, path.ConsumerName);
        UNIT_ASSERT(a);
        TString body = "MessageBody-0";
        SendMessage({{"QueueUrl", path.QueueUrl}, {"MessageBody", body}});
        auto json = ReceiveMessage({{"QueueUrl", path.QueueUrl}, {"WaitTimeSeconds", 20}});

        UNIT_ASSERT_VALUES_EQUAL(json["Messages"].GetArray().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(json["Messages"][0]["Body"], body);

        auto receiptHandle = json["Messages"][0]["ReceiptHandle"].GetString();
        UNIT_ASSERT(!receiptHandle.empty());

        DisableAuthorization();

        json = DeleteMessage({{"QueueUrl", path.QueueUrl}, {"ReceiptHandle", receiptHandle}}, 400);
        UNIT_ASSERT_STRING_CONTAINS(GetByPath<TString>(json, "__type"), "IncompleteSignature");
    }

    Y_UNIT_TEST_F(TestNoAuthWithEnforceUserTokenCreateQueue, TNoAuthWithEnforceUserTokenRequirementFixture) {
        auto json = CreateQueue({{"QueueName", "ExampleQueueName"}}, 400);
    }

    Y_UNIT_TEST_F(TestNoAuthWithEnforceUserTokenDeleteQueue, TWithEnforceUserTokenRequirementFixture) {
        auto json = CreateQueue({{"QueueName", "ExampleQueueName"}});
        TString queueUrl = GetByPath<TString>(json, "QueueUrl");

        DisableAuthorization();

        json = DeleteQueue({{"QueueUrl", queueUrl}}, 400);
        UNIT_ASSERT_STRING_CONTAINS(GetByPath<TString>(json, "__type"), "IncompleteSignature");
    }

} // Y_UNIT_TEST_SUITE(TestSqsTopicHttpProxy)
