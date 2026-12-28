#include <ydb/core/http_proxy/ut/datastreams_fixture/datastreams_fixture.h>
#include <ydb/core/http_proxy/ut/datastreams_fixture/sqs_xml_ut_helpers.h>
#include <ydb/core/http_proxy/http_req.h>
#include <ydb/core/persqueue/public/constants.h>
#include <ydb/core/testlib/test_client.h>
#include <ydb/core/ymq/actor/auth_factory.h>
#include <ydb/core/ymq/actor/metering.h>
#include <ydb/core/ymq/base/helpers.h>
#include <ydb/core/ymq/base/limits.h>
#include <ydb/library/testlib/service_mocks/access_service_mock.h>
#include <ydb/library/testlib/service_mocks/iam_token_service_mock.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/query/client.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/scheme/scheme.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>

#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/writer/json_value.h>
#include <library/cpp/string_utils/base64/base64.h>
#include <library/cpp/testing/unittest/registar.h>

#include <mutex>
#include <optional>
#include <thread>

using namespace NKikimr::NHttpProxy;
using namespace NKikimr::Tests;
using namespace NActors;


Y_UNIT_TEST_SUITE(TestYmqHttpProxy) {

    NYdb::TDriver CreateDriver(ui16 kikimrGrpcPort) {
        TString endpoint = TStringBuilder() << "localhost:" << kikimrGrpcPort;
        auto driverConfig = NYdb::TDriverConfig()
            .SetEndpoint(endpoint)
            .SetDatabase("/Root")
            .SetAuthToken("root@builtin")
            .SetLog(std::unique_ptr<TLogBackend>(CreateLogBackend("cerr", ELogPriority::TLOG_DEBUG).Release()));
        return NYdb::TDriver(driverConfig);
    }

    void PrepareConfigs(NYdb::TKikimrWithGrpcAndRootSchema* kikimrServer) {
        auto& pqConfig = kikimrServer->GetRuntime()->GetAppData().PQConfig;
        pqConfig.ClearValidRetentionLimits();
    }

    enum class ESqsProtocol {
        Json,
        Xml,
    };

    enum class ETestCredentials {
        UserAccountIam,
        ServiceAccountIam,
        StaticCredentials,
    };

    TStringBuf ToString(ESqsProtocol protocol) {
        switch (protocol) {
            case ESqsProtocol::Json:
                return "Json";
            case ESqsProtocol::Xml:
                return "Xml";
        }
    }

    TStringBuf ToString(ETestCredentials credentials) {
        switch (credentials) {
            case ETestCredentials::UserAccountIam:
                return "UserAccountIam";
            case ETestCredentials::ServiceAccountIam:
                return "ServiceAccountIam";
            case ETestCredentials::StaticCredentials:
                return "StaticCredentials";
        }
    }

    TString AuthHeader(THttpProxyTestMock& fixture, ETestCredentials credentials) {
        switch (credentials) {
            case ETestCredentials::UserAccountIam:
                return "X-YaCloud-SubjectToken: user@builtin";
            case ETestCredentials::ServiceAccountIam:
                return "X-YaCloud-SubjectToken: proxy_sa@builtin";
            case ETestCredentials::StaticCredentials:
                return fixture.FormAuthorizationStr("ru-central1");
        }
    }

    NJson::TJsonMap AsJsonMap(const NJson::TJsonValue& value) {
        NJson::TJsonMap map;
        map.GetMapSafe() = value.GetMapSafe();
        return map;
    }

    THttpResult SendSqsRequest(
        THttpProxyTestMock& fixture,
        ESqsProtocol protocol,
        ETestCredentials credentials,
        bool withFolderId,
        TStringBuf action,
        const NJson::TJsonValue& request
    ) {
        const TString handler = withFolderId ? "/Root?folderId=folder4" : "/Root";
        const TString auth = AuthHeader(fixture, credentials);

        switch (protocol) {
            case ESqsProtocol::Json:
                return fixture.SendHttpRequest(handler, TStringBuilder() << "AmazonSQS." << action, request, auth);
            case ESqsProtocol::Xml: {
                const TString body = EncodeSqsXmlRequest(action, AsJsonMap(request));
                return fixture.SendHttpRequestXmlRaw(handler, {body.data(), body.size()}, auth);
            }
        }
    }

    NJson::TJsonMap ParseSqsResponse(ESqsProtocol protocol, const TString& body) {
        switch (protocol) {
            case ESqsProtocol::Json: {
                NJson::TJsonMap json;
                UNIT_ASSERT(NJson::ReadJsonTree(body, &json));
                return json;
            }
            case ESqsProtocol::Xml:
                return ParseSqsXmlResponse(body);
        }
    }

    TString MatrixCaseLabel(ESqsProtocol protocol, ETestCredentials credentials, bool withFolderId) {
        return TStringBuilder() << "protocol=" << ToString(protocol)
            << " credentials=" << ToString(credentials)
            << " withFolderId=" << withFolderId;
    }

    void AssertAccessDenied(const THttpResult& res, const TString& label) {
        UNIT_ASSERT_VALUES_EQUAL_C(res.HttpCode, 403, label << "\n" << res.Body);
    }

    void AssertQueueDoesNotExist(ESqsProtocol protocol, const THttpResult& res, const TString& label) {
        UNIT_ASSERT_VALUES_EQUAL_C(res.HttpCode, 400, label << "\n" << res.Body);
        const auto json = ParseSqsResponse(protocol, res.Body);
        UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(json, "__type"), "AWS.SimpleQueueService.NonExistentQueue");
    }

    class TCapturingSqsAuthFactory final : public NKikimr::NSQS::IAuthFactory {
    public:
        explicit TCapturingSqsAuthFactory(NKikimr::NSQS::IAuthFactory& delegate)
            : Delegate_(delegate)
        {}

        void Initialize(
            NActors::TActorSystemSetup::TLocalServices& services,
            const TAppData& appData,
            const TSqsConfig& config) override
        {
            Delegate_.Initialize(services, appData, config);
        }

        void RegisterAuthActor(NActors::TActorSystem& system, NKikimr::NSQS::TAuthActorData&& data) override {
            {
                std::lock_guard<std::mutex> guard(Mutex_);
                CapturedSourceAddress_ = TString(data.SourceAddress);
            }

            Delegate_.RegisterAuthActor(system, std::move(data));
        }

        TCredentialsFactoryPtr CreateCredentialsProviderFactory(const TSqsConfig& config) override {
            return Delegate_.CreateCredentialsProviderFactory(config);
        }

        TString GetCapturedSourceAddress() const {
            std::lock_guard<std::mutex> guard(Mutex_);
            return CapturedSourceAddress_;
        }

    private:
        NKikimr::NSQS::IAuthFactory& Delegate_;
        mutable std::mutex Mutex_;
        TString CapturedSourceAddress_;
    };

    TString CreateQueueForAuthMatrix(THttpProxyTestMock& fixture, ESqsProtocol protocol, bool withFolderId) {
        auto createQueueReq = THttpProxyTestMock::CreateSqsCreateQueueRequest();
        createQueueReq["QueueName"] = TStringBuilder() << "AuthMatrixQueue" << (protocol == ESqsProtocol::Json ? "Json" : "Xml") << (withFolderId ? "WithFolder" : "WithoutFolder");

        auto createQueueRes = SendSqsRequest(
            fixture,
            protocol,
            ETestCredentials::ServiceAccountIam,
            withFolderId,
            "CreateQueue",
            std::move(createQueueReq));
        UNIT_ASSERT_VALUES_EQUAL_C(createQueueRes.HttpCode, 200, createQueueRes.Body);

        const auto json = ParseSqsResponse(protocol, createQueueRes.Body);
        const TString queueUrl = GetByPath<TString>(json, "QueueUrl");
        UNIT_ASSERT(!queueUrl.empty());
        return queueUrl;
    }

    TString QueueResourceDirFromQueueUrl(const TString& queueUrl, const TString& queueName, const TString& sqsDatabaseRoot) {
        size_t pathBegin = TString::npos;
        const size_t scheme = queueUrl.find("://");
        if (scheme != TString::npos) {
            pathBegin = queueUrl.find('/', scheme + 3);
        }
        if (pathBegin == TString::npos) {
            pathBegin = queueUrl.find('/');
        }
        UNIT_ASSERT_C(pathBegin != TString::npos, queueUrl);

        TString path = TString(queueUrl.substr(pathBegin));
        const TString tail = TStringBuilder() << '/' << queueName;
        UNIT_ASSERT_C(path.EndsWith(tail), queueUrl);
        path.resize(path.size() - tail.size());

        TString queueDir;
        if (path.StartsWith("/Root/")) {
            queueDir = std::move(path);
        } else {
            TString root = sqsDatabaseRoot;
            while (root.EndsWith('/')) {
                root.resize(root.size() - 1);
            }
            queueDir = root + path;
        }
        return queueDir;
    }

    std::optional<TString> TryMigrationTopicPathFromScheme(
        NYdb::NScheme::TSchemeClient& schemeClient,
        const TString& queueResourceDir
    ) {
        auto ld = schemeClient.ListDirectory(queueResourceDir).GetValueSync();
        if (!ld.IsSuccess()) {
            return {};
        }
        for (const auto& ch : ld.GetChildren()) {
            TString name(ch.Name);
            if (name.size() >= 2 && name[0] == 'v') {
                return TStringBuilder() << queueResourceDir << '/' << name << "/streamImpl";
            }
        }
        return {};
    }

    NYdb::NTopic::TTopicDescription DescribeMigrationTopicByQueueUrl(
        THttpProxyTestMock& fixture,
        const TString& queueUrl,
        const TString& queueName,
        TDuration timeout = TDuration::Seconds(30)
    ) {
        NYdb::TDriver driver(CreateDriver(fixture.KikimrGrpcPort));
        NYdb::NTopic::TTopicClient topicClient(driver);
        NYdb::NScheme::TSchemeClient schemeClient(driver);

        const TString& sqsRoot = fixture.KikimrServer->GetRuntime()->GetAppData().SqsConfig.GetRoot();
        const TString queueResourceDir = QueueResourceDirFromQueueUrl(queueUrl, queueName, sqsRoot);
        const TInstant deadline = TInstant::Now() + timeout;

        while (TInstant::Now() < deadline) {
            const auto topicPath = TryMigrationTopicPathFromScheme(schemeClient, queueResourceDir);
            if (topicPath) {
                auto describe = topicClient.DescribeTopic(*topicPath).GetValueSync();
                if (describe.IsSuccess()) {
                    auto description = describe.GetTopicDescription();
                    driver.Stop(true);
                    return description;
                }
            }
            Sleep(TDuration::MilliSeconds(250));
        }

        const auto topicPath = TryMigrationTopicPathFromScheme(schemeClient, queueResourceDir);
        UNIT_ASSERT_C(topicPath.has_value(), TStringBuilder() << "no migration topic for queue " << queueName);

        auto describe = topicClient.DescribeTopic(*topicPath).GetValueSync();
        UNIT_ASSERT_C(describe.IsSuccess(), describe.GetIssues().ToString());

        auto description = describe.GetTopicDescription();
        driver.Stop(true);
        return description;
    }

    struct TMessageWithKey {
        TString Body;
        std::optional<TString> PartitionKey;
    };

    TVector<TMessageWithKey> ReadMessages(ui16 grpcPort, const TString& topicPath, size_t count) {
        NYdb::TDriver driver(CreateDriver(grpcPort));
        NYdb::NTopic::TTopicReadSettings topicSettings(topicPath);
        topicSettings.AppendPartitionIds(0);
        NYdb::NTopic::TTopicClient topicClient(driver);
        auto settings = NYdb::NTopic::TReadSessionSettings()
            .AppendTopics(topicSettings)
            .WithoutConsumer()
            .Decompress(true);
        auto reader = topicClient.CreateReadSession(settings);

        TVector<TMessageWithKey> result;
        const TInstant deadline = TDuration::Seconds(30).ToDeadLine();
        while (result.size() < count && TInstant::Now() < deadline) {
            reader->WaitEvent().Wait(deadline);
            auto event = reader->GetEvent(false);
            if (!event) {
                continue;
            }
            if (auto* data = std::get_if<NYdb::NTopic::TReadSessionEvent::TDataReceivedEvent>(&*event)) {
                for (const auto& message : data->GetMessages()) {
                    std::optional<TString> key;
                    const auto& meta = message.GetMessageMeta();
                    if (meta) {
                        for (const auto& [metaKey, metaValue] : meta->Fields) {
                            if (metaKey == NKikimr::NPQ::MESSAGE_ATTRIBUTE_KEY) {
                                key = metaValue;
                            }
                        }
                    }
                    result.push_back({TString(message.GetData()), std::move(key)});
                }
            } else if (auto* start = std::get_if<NYdb::NTopic::TReadSessionEvent::TStartPartitionSessionEvent>(&*event)) {
                start->Confirm();
            } else if (auto* stop = std::get_if<NYdb::NTopic::TReadSessionEvent::TStopPartitionSessionEvent>(&*event)) {
                stop->Confirm();
            } else if (auto* end = std::get_if<NYdb::NTopic::TReadSessionEvent::TEndPartitionSessionEvent>(&*event)) {
                end->Confirm();
                break;
            } else if (std::get_if<NYdb::NTopic::TSessionClosedEvent>(&*event)) {
                break;
            }
        }
        reader.reset();
        driver.Stop(true);
        return result;
    }

    const TMessageWithKey* FindMessage(const TVector<TMessageWithKey>& messages, TStringBuf body) {
        for (const auto& message : messages) {
            if (message.Body == body) {
                return &message;
            }
        }
        return nullptr;
    }

    void SetCreateQueuesTablesFormat(auto& kikimrServer, auto& driver, ui32 tablesFormat) {
        NYdb::NQuery::TQueryClient queryClient(driver);

        auto execute = queryClient.ExecuteQuery(Sprintf(R"__(
            UPSERT INTO `%s/.Settings` (Account, Name, Value)
            VALUES ('cloud4', 'CreateQueuesWithTabletFormat', '%u')
        )__", kikimrServer->GetRuntime()->GetAppData().SqsConfig.GetRoot().c_str(), tablesFormat), NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(execute.IsSuccess(), execute.GetIssues().ToString());

        Sleep(TDuration::Seconds(1));
    }

    bool DirectoryHasChild(NYdb::NScheme::TSchemeClient& schemeClient, const TString& path, const TString& childName) {
        auto list = schemeClient.ListDirectory(path).GetValueSync();
        if (!list.IsSuccess()) {
            return false;
        }
        for (const auto& child : list.GetChildren()) {
            if (child.Name == childName) {
                return true;
            }
        }
        return false;
    }

    void AssertPerQueueTablesFormat0Layout(
        THttpProxyTestMock& fixture,
        const TString& queueUrl,
        const TString& queueName
    ) {
        NYdb::TDriver driver(CreateDriver(fixture.KikimrGrpcPort));
        NYdb::NScheme::TSchemeClient schemeClient(driver);
        const TString& sqsRoot = fixture.KikimrServer->GetRuntime()->GetAppData().SqsConfig.GetRoot();
        const TString queueResourceDir = QueueResourceDirFromQueueUrl(queueUrl, queueName, sqsRoot);
        const auto topicPath = TryMigrationTopicPathFromScheme(schemeClient, queueResourceDir);
        UNIT_ASSERT_C(topicPath.has_value(), TStringBuilder() << "expected versioned queue dir for " << queueName);

        const TString versionDir = topicPath->substr(0, topicPath->rfind('/'));
        auto list = schemeClient.ListDirectory(versionDir).GetValueSync();
        UNIT_ASSERT_C(list.IsSuccess(), list.GetIssues().ToString());

        // FIFO format=0 keeps Messages in the version directory; STD format=0 keeps it under shard dirs.
        bool hasMessagesTable = DirectoryHasChild(schemeClient, versionDir, "Messages");
        if (!hasMessagesTable) {
            for (const auto& child : list.GetChildren()) {
                const TString name(child.Name);
                if (name.empty() || name[0] < '0' || name[0] > '9') {
                    continue;
                }
                if (DirectoryHasChild(schemeClient, versionDir + '/' + name, "Messages")) {
                    hasMessagesTable = true;
                    break;
                }
            }
        }
        UNIT_ASSERT_C(hasMessagesTable, TStringBuilder()
            << "expected per-queue Messages table under " << versionDir
            << " (or shard subdirectory)");

        auto describe = NYdb::NTopic::TTopicClient(driver).DescribeTopic(*topicPath).GetValueSync();
        UNIT_ASSERT_C(describe.IsSuccess(), describe.GetIssues().ToString());
        driver.Stop(true);
    }

    NJson::TJsonValue ReceiveUntilBody(
        THttpProxyTestMock& fixture,
        const TString& queueUrl,
        const TString& expectedBody,
        int attempts = 20
    ) {
        for (int i = 0; i < attempts; ++i) {
            auto json = fixture.ReceiveMessage({
                {"QueueUrl", queueUrl},
                {"WaitTimeSeconds", 2},
                {"VisibilityTimeout", 30},
                {"MaxNumberOfMessages", 10},
            });
            if (!json["Messages"].IsArray()) {
                continue;
            }
            for (const auto& message : json["Messages"].GetArray()) {
                if (message["Body"] == expectedBody) {
                    return message;
                }
            }
        }
        UNIT_FAIL(TStringBuilder() << "failed to receive message body [" << expectedBody << "]");
        return {};
    }

    void WaitMigrationTopicPresent(
        NYdb::NTopic::TTopicClient& topicClient,
        NYdb::NScheme::TSchemeClient& schemeClient,
        const TString& queueResourceDir,
        TDuration timeout = TDuration::Seconds(150)
    ) {
        const TInstant deadline = TInstant::Now() + timeout;
        while (TInstant::Now() < deadline) {
            const auto path = TryMigrationTopicPathFromScheme(schemeClient, queueResourceDir);
            if (path) {
                const auto describe = topicClient.DescribeTopic(*path).GetValueSync();
                if (describe.IsSuccess()) {
                    return;
                }
            }
            Sleep(TDuration::MilliSeconds(250));
        }
        const auto path = TryMigrationTopicPathFromScheme(schemeClient, queueResourceDir);
        UNIT_ASSERT_C(path.has_value(), TStringBuilder() << "no v* version directory under " << queueResourceDir);
        const auto describe = topicClient.DescribeTopic(*path).GetValueSync();
        UNIT_ASSERT_C(describe.IsSuccess(), describe.GetIssues().ToString());
    }

    TString DropMigrationTopic(
        THttpProxyTestMock& fixture,
        const TString& queueUrl,
        const TString& queueName
    ) {
        NYdb::TDriver driver(CreateDriver(fixture.KikimrGrpcPort));
        NYdb::NTopic::TTopicClient topicClient(driver);
        NYdb::NScheme::TSchemeClient schemeClient(driver);

        const TString& sqsRoot = fixture.KikimrServer->GetRuntime()->GetAppData().SqsConfig.GetRoot();
        const TString queueResourceDir = QueueResourceDirFromQueueUrl(queueUrl, queueName, sqsRoot);
        const auto topicPath = TryMigrationTopicPathFromScheme(schemeClient, queueResourceDir);
        UNIT_ASSERT_C(topicPath.has_value(), TStringBuilder() << "no migration topic for queue " << queueName);

        auto drop = topicClient.DropTopic(*topicPath).GetValueSync();
        UNIT_ASSERT_C(drop.IsSuccess(), drop.GetIssues().ToString());

        driver.Stop(true);
        return *topicPath;
    }

    void AssertErrorDoesNotLeakTopicPath(const NJson::TJsonMap& json, const TString& topicPath) {
        const TString body = json.GetStringRobust();
        UNIT_ASSERT_C(!body.Contains(topicPath), TStringBuilder()
            << "error response must not leak internal topic path [" << topicPath << "]: " << body);
        UNIT_ASSERT_C(!body.Contains("streamImpl"), TStringBuilder()
            << "error response must not leak streamImpl path: " << body);
    }

    NJson::TJsonValue ReceiveOneMessage(THttpProxyTestMock& fixture, const TString& queueUrl, ui32 waitTimeSeconds = 1) {
        NJson::TJsonMap json;
        for (int i = 0; i < 3; ++i) {
            json = fixture.ReceiveMessage({
                {"QueueUrl", queueUrl},
                {"WaitTimeSeconds", waitTimeSeconds},
                {"VisibilityTimeout", 30},
                {"MaxNumberOfMessages", 1},
            });
            if (!json["Messages"].IsArray() || json["Messages"].GetArray().empty()) {
                Cerr << "failed to receive message from " << queueUrl << ", attempt " << i << " : " << json.GetStringRobust() << Endl;
                continue;
            }
            return json["Messages"][0];
        }
        UNIT_FAIL(TStringBuilder() << "failed to receive message: " << json.GetStringRobust());
        return {};
    }

    void PrepareMigrationFinishedTablesFormat0(THttpProxyTestMock& fixture) {
        PrepareConfigs(fixture.KikimrServer.Get());

        NYdb::TDriver driver(CreateDriver(fixture.KikimrGrpcPort));
        SetCreateQueuesTablesFormat(fixture.KikimrServer, driver, 0);
        driver.Stop(true);
    }

    Y_UNIT_TEST_F(TestCreateQueue, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());
        CreateQueue({{"QueueName", "ExampleQueueName"}});

        NYdb::TDriver driver(CreateDriver(KikimrGrpcPort));

        {
            NYdb::NScheme::TSchemeClient schemeClient(driver);
            auto describe = schemeClient.ListDirectory("/Root/SQS/cloud4/000000000000000101v0").GetValueSync();
            UNIT_ASSERT_C(describe.IsSuccess(), describe.GetIssues().ToString());
            for (auto& c : describe.GetChildren()) {
                Cerr << (TStringBuilder() << ">>>>> /Root/SQS/cloud4/000000000000000101v0/" << c.Name << Endl);
            }
        }

        NYdb::NTopic::TTopicClient topicClient(driver);
        auto describe = topicClient.DescribeTopic("/Root/SQS/cloud4/000000000000000101v0/v2/streamImpl").GetValueSync();
        UNIT_ASSERT_C(describe.IsSuccess(), describe.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(describe.GetTopicDescription().GetRetentionPeriod(), TDuration::Minutes(1));
        UNIT_ASSERT_VALUES_EQUAL(describe.GetTopicDescription().GetConsumers().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(
            describe.GetTopicDescription().GetConsumers()[0].GetAvailabilityPeriod(),
            TDuration::Days(4));

        driver.Stop(true);
    }

    Y_UNIT_TEST_F(TestCreateQueueSetsDefaultTopicMessageRateLimit, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());

        const TString queueName = "CreateQueueDefaultRateLimit";
        auto json = CreateQueue({{"QueueName", queueName}});
        const TString queueUrl = GetByPath<TString>(json, "QueueUrl");
        UNIT_ASSERT(!queueUrl.empty());

        const auto description = DescribeMigrationTopicByQueueUrl(*this, queueUrl, queueName);
        UNIT_ASSERT_VALUES_EQUAL(
            description.GetPartitionWriteSpeedMessagesPerSecond(),
            NKikimr::NPQ::DEFAULT_PARTITION_WRITE_SPEED_MESSAGES_PER_SECOND
        );
        UNIT_ASSERT_VALUES_EQUAL(
            description.GetPartitionWriteBurstMessages(),
            NKikimr::NPQ::DEFAULT_PARTITION_WRITE_SPEED_MESSAGES_PER_SECOND
        );
    }

    Y_UNIT_TEST_F(TestCreateQueueSetsContentBasedDeduplicationMessageRateLimit, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());

        const TString queueName = "CreateQueueContentBasedDeduplicationRateLimit.fifo";
        auto json = CreateQueue({
            {"QueueName", queueName},
            {"Attributes", NJson::TJsonMap{{"FifoQueue", "true"}}}
        });
        const TString queueUrl = GetByPath<TString>(json, "QueueUrl");
        UNIT_ASSERT(!queueUrl.empty());

        const auto description = DescribeMigrationTopicByQueueUrl(*this, queueUrl, queueName);
        UNIT_ASSERT_VALUES_EQUAL(
            description.GetPartitionWriteSpeedMessagesPerSecond(),
            NKikimr::NPQ::FIFO_PARTITION_WRITE_SPEED_MESSAGES_PER_SECOND
        );
        UNIT_ASSERT_VALUES_EQUAL(
            description.GetPartitionWriteBurstMessages(),
            NKikimr::NPQ::FIFO_PARTITION_WRITE_BURST_MESSAGES
        );
    }

    Y_UNIT_TEST_F(TestEnableContentBasedDeduplicationMessageRateLimit, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());

        const TString queueName = "EnableContentBasedDeduplicationRateLimit.fifo";
        auto json = CreateQueue({
            {"QueueName", queueName},
            {"Attributes", NJson::TJsonMap{{"FifoQueue", "true"}, {"ContentBasedDeduplication", "false"}}}
        });
        const TString queueUrl = GetByPath<TString>(json, "QueueUrl");
        UNIT_ASSERT(!queueUrl.empty());

        SetQueueAttributes({
            {"QueueUrl", queueUrl},
            {"Attributes", NJson::TJsonMap{{"ContentBasedDeduplication", "true"}}}
        });

        WaitQueueAttributes(queueUrl, 10, [](NJson::TJsonMap json) {
            return json["Attributes"]["ContentBasedDeduplication"] == "true";
        });

        const auto description = DescribeMigrationTopicByQueueUrl(*this, queueUrl, queueName);
        UNIT_ASSERT_VALUES_EQUAL(
            description.GetPartitionWriteSpeedMessagesPerSecond(),
            NKikimr::NPQ::FIFO_PARTITION_WRITE_SPEED_MESSAGES_PER_SECOND
        );
        UNIT_ASSERT_VALUES_EQUAL(
            description.GetPartitionWriteBurstMessages(),
            NKikimr::NPQ::FIFO_PARTITION_WRITE_BURST_MESSAGES
        );
    }

    Y_UNIT_TEST_F(TestDisableContentBasedDeduplicationMessageRateLimit, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());

        const TString queueName = "DisableContentBasedDeduplicationRateLimit.fifo";
        auto json = CreateQueue({
            {"QueueName", queueName},
            {"Attributes", NJson::TJsonMap{{"FifoQueue", "true"}, {"ContentBasedDeduplication", "true"}}}
        });
        const TString queueUrl = GetByPath<TString>(json, "QueueUrl");
        UNIT_ASSERT(!queueUrl.empty());

        SetQueueAttributes({
            {"QueueUrl", queueUrl},
            {"Attributes", NJson::TJsonMap{{"ContentBasedDeduplication", "false"}}}
        });

        WaitQueueAttributes(queueUrl, 10, [](NJson::TJsonMap json) {
            return json["Attributes"]["ContentBasedDeduplication"] == "false";
        });

        const auto description = DescribeMigrationTopicByQueueUrl(*this, queueUrl, queueName);
        UNIT_ASSERT_VALUES_EQUAL(
            description.GetPartitionWriteSpeedMessagesPerSecond(),
            NKikimr::NPQ::FIFO_PARTITION_WRITE_SPEED_MESSAGES_PER_SECOND
        );
        UNIT_ASSERT_VALUES_EQUAL(
            description.GetPartitionWriteBurstMessages(),
            NKikimr::NPQ::FIFO_PARTITION_WRITE_BURST_MESSAGES
        );
    }

    
    
    Y_UNIT_TEST_F(TestCreateQueueWithSameNameAndSameParams, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());
        auto req = NJson::TJsonMap{{"QueueName", "ExampleQueueName"}};
        CreateQueue(req);
        CreateQueue(req);
    }

    
    Y_UNIT_TEST_F(TestCreateQueueWithSameNameAndDifferentParams, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());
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

    
    Y_UNIT_TEST_F(TestCreateQueueWithBadQueueName, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());
        auto json = CreateQueue({
            {"QueueName", "B@d_queue_name"},
            {"Attributes", NJson::TJsonMap{{"MessageRetentionPeriod", "60"}}}
        }, 400);
        TString resultType = GetByPath<TString>(json, "__type");
        UNIT_ASSERT_VALUES_EQUAL(resultType, "InvalidParameterValue");
    }

    
    Y_UNIT_TEST_F(TestCreateQueueWithEmptyName, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());
        auto json = CreateQueue({}, 400);
        TString resultType = GetByPath<TString>(json, "__type");
        UNIT_ASSERT_VALUES_EQUAL(resultType, "MissingParameter");
    }

    Y_UNIT_TEST_F(TestCreateQueueWithWrongBody, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());
        auto json = CreateQueue({{"wrongField", "foobar"}}, 400);
        TString resultType = GetByPath<TString>(json, "__type");
        UNIT_ASSERT_VALUES_EQUAL(resultType, "InvalidArgumentException");
    }

    Y_UNIT_TEST_F(TestCreateQueueWithWrongAttribute, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());
        auto json = CreateQueue({
            {"QueueName", "ExampleQueueName"},
            {"Attributes", NJson::TJsonMap{
                {"KmsMasterKeyId", "some-id"},
                {"KmsDataKeyReusePeriodSeconds", "60"},
                {"SqsManagedSseEnabled", "true"},
                {"Policy", "{}"}
            }}
        }, 400);
        UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(json, "__type"), "ValidationError");
    }

    Y_UNIT_TEST_F(TestCreateQueueWithAllAttributes, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());
        auto json1 = CreateQueue({{"QueueName", "queue-1.fifo"}, {"Attributes", NJson::TJsonMap{{"FifoQueue", "true"}}}});
        auto attributes1 = GetQueueAttributes({
            {"QueueUrl", GetByPath<TString>(json1, "QueueUrl")},
            {"AttributeNames", NJson::TJsonArray{"QueueArn"}}
        });
        auto queueArn1 = GetByPath<TString>(attributes1, "Attributes.QueueArn");

        auto queueName = "ExampleQueueName.fifo";
        auto json = CreateQueue({
            {"QueueName", queueName},
            {"Attributes", NJson::TJsonMap{
                {"DelaySeconds", "60"},
                {"MaximumMessageSize", "1024"},
                {"MessageRetentionPeriod", "60"},
                {"ReceiveMessageWaitTimeSeconds", "10"},
                {"VisibilityTimeout", "3600"},

                {"RedrivePolicy", TStringBuilder() << "{\"deadLetterTargetArn\":\"" << queueArn1 << "\", \"maxReceiveCount\": 3}"},

                // 2024-10-07: RedriveAllowPolicy not supported yet.
                // {"RedriveAllowPolicy", TStringBuilder() << "{\"redrivePermission\":\"byQueue\", \"sourceQueueArns\": [\"" << queueArn2 << "\", \"" << queueArn3 << "\"]}"},

                // FIFO queue
                {"FifoQueue", "true"},
                {"ContentBasedDeduplication", "true"}

                // High throughput for FIFO queues not supported yet.
                // {"DeduplicationScope", "messageGroup"},
                // {"FifoThroughputLimit", "perMessageGroupId"}
            }}
        });
        TString resultQueueUrl = GetByPath<TString>(json, "QueueUrl");
        UNIT_ASSERT(resultQueueUrl.EndsWith(queueName));

        NYdb::TDriver driver(CreateDriver(KikimrGrpcPort));

        NYdb::NTopic::TTopicClient topicClient(driver);
        auto describe = topicClient.DescribeTopic("/Root/SQS/cloud4/000000000000000301v0/v4/streamImpl").GetValueSync();
        UNIT_ASSERT_C(describe.IsSuccess(), describe.GetIssues().ToString());

        auto& description = describe.GetTopicDescription();
        UNIT_ASSERT_VALUES_EQUAL(description.GetConsumers().size(), 1);
        auto& consumer = description.GetConsumers()[0];
        UNIT_ASSERT_VALUES_EQUAL(consumer.GetConsumerName(), "ydb-sqs-consumer");
        UNIT_ASSERT_VALUES_EQUAL(consumer.GetConsumerType(), NYdb::NTopic::EConsumerType::Shared);
        UNIT_ASSERT_VALUES_EQUAL(consumer.GetKeepMessagesOrder(), true);
        UNIT_ASSERT_VALUES_EQUAL(consumer.GetDefaultProcessingTimeout(), TDuration::Seconds(3600));
        UNIT_ASSERT_VALUES_EQUAL(consumer.GetDeadLetterPolicy().GetEnabled(), true);
        UNIT_ASSERT_VALUES_EQUAL(consumer.GetDeadLetterPolicy().GetDeadLetterQueue(), "sqs://cloud4/folder4/queue-1.fifo");
        UNIT_ASSERT_VALUES_EQUAL(consumer.GetDeadLetterPolicy().GetCondition().GetMaxProcessingAttempts(), 3);

        driver.Stop(true);
    }

    
    Y_UNIT_TEST_F(TestCreateQueueWithTags, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());
        auto tags = NJson::TJsonMap{
            {"key1", "value1"},
            {"key2", "value2"},
        };
        auto json = CreateQueue({
            {"QueueName", "ExampleQueueName"},
            {"Tags", tags}
        });
        auto queueUrl = GetByPath<TString>(json, "QueueUrl");
        json = ListQueueTags({{"QueueUrl", queueUrl}});
        UNIT_ASSERT(json["Tags"] == tags);

        // The next request asks to create a queue with the same name and the same set of tags.
        // We must return a URL to an existing queue.
        json = CreateQueue({
            {"QueueName", "ExampleQueueName"},
            {"Tags", tags}
        });
        UNIT_ASSERT_VALUES_EQUAL(queueUrl, GetByPath<TString>(json, "QueueUrl"));

        // In the next requests we try to create a queue with the same name as before,
        // but with different sets of tags. All requests must be failed.

        CreateQueue({
            {"QueueName", "ExampleQueueName"},
            {"Tags", NJson::TJsonMap{
                {"key1", "value1"},
            }}
        }, 400);

        CreateQueue({
            {"QueueName", "ExampleQueueName"},
            {"Tags", NJson::TJsonMap{
                {"key1", "value1"},
                {"key2", "value0"},
            }}
        }, 400);

        CreateQueue({
            {"QueueName", "ExampleQueueName"},
            {"Tags", NJson::TJsonMap{
                {"key1", "value1"},
                {"key2", "value2"},
                {"key3", "value3"},
            }}
        }, 400);
    }

    Y_UNIT_TEST_F(TestGetQueueUrl, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());

        auto json = GetQueueUrl({}, 400);
        UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(json, "__type"), "MissingParameter");

        json = CreateQueue({{"QueueName", ""}}, 400);
        UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(json, "__type"), "MissingParameter");

        auto queueName = "ExampleQueueName";
        json = CreateQueue({{"QueueName", queueName}});

        auto queueUrl = GetByPath<TString>(json, "QueueUrl");
        json = GetQueueUrl({{"QueueName", queueName}});
        UNIT_ASSERT_VALUES_EQUAL(queueUrl, GetByPath<TString>(json, "QueueUrl"));

        // We ignore QueueOwnerAWSAccountId parameter.
        json = GetQueueUrl({{"QueueName", queueName}, {"QueueOwnerAWSAccountId", "some-account-id"}});
        UNIT_ASSERT_VALUES_EQUAL(queueUrl, GetByPath<TString>(json, "QueueUrl"));

        json = GetQueueUrl({{"QueueName", queueName}, {"WrongParameter", "some-value"}}, 400);
        UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(json, "__type"), "InvalidArgumentException");
    }

    
    Y_UNIT_TEST_F(TestGetQueueUrlOfNotExistingQueue, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());

        auto json = GetQueueUrl({{"QueueName", "not-existing-queue"}}, 400);
        TString resultType = GetByPath<TString>(json, "__type");
        UNIT_ASSERT_VALUES_EQUAL(resultType, "AWS.SimpleQueueService.NonExistentQueue");
        TString resultMessage = GetByPath<TString>(json, "message");
        UNIT_ASSERT_VALUES_EQUAL(resultMessage, "The specified queue doesn't exist.");
    }

    
    Y_UNIT_TEST_F(TestGetQueueUrlWithIAM, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());

        auto req = CreateSqsGetQueueUrlRequest();
        req["QueueName"] = "not-existing-queue";
        auto res = SendHttpRequest("/Root?folderId=XXX", "AmazonSQS.GetQueueUrl", std::move(req), "X-YaCloud-SubjectToken: Bearer proxy_sa@builtin");
        UNIT_ASSERT_VALUES_EQUAL(res.HttpCode, 400);

        NJson::TJsonValue json;
        UNIT_ASSERT(NJson::ReadJsonTree(res.Body, &json));
        TString resultType = GetByPath<TString>(json, "__type");
        UNIT_ASSERT_VALUES_EQUAL(resultType, "AWS.SimpleQueueService.NonExistentQueue");
        TString resultMessage = GetByPath<TString>(json, "message");
        UNIT_ASSERT_VALUES_EQUAL(resultMessage, "The specified queue doesn't exist.");
    }

    Y_UNIT_TEST_F(TestGetQueueUrlWithIAMWithoutFolderId, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());

        auto req = CreateSqsGetQueueUrlRequest();
        req["QueueName"] = "not-existing-queue";
        auto res = SendHttpRequest("/Root", "AmazonSQS.GetQueueUrl", std::move(req), "X-YaCloud-SubjectToken: proxy_sa@builtin");
        UNIT_ASSERT_VALUES_EQUAL(res.HttpCode, 400);

        NJson::TJsonValue json;
        UNIT_ASSERT(NJson::ReadJsonTree(res.Body, &json));
        TString resultType = GetByPath<TString>(json, "__type");
        UNIT_ASSERT_VALUES_EQUAL(resultType, "AWS.SimpleQueueService.NonExistentQueue");
        TString resultMessage = GetByPath<TString>(json, "message");
        UNIT_ASSERT_VALUES_EQUAL(resultMessage, "The specified queue doesn't exist.");
    }

    
    
    Y_UNIT_TEST_F(TestSendMessageWithIAMWithoutFolderId, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());

        auto createQueueReq = CreateSqsCreateQueueRequest();
        createQueueReq["QueueName"] = "ExampleQueueName";
        auto createQueueRes = SendHttpRequest("/Root", "AmazonSQS.CreateQueue", std::move(createQueueReq), "X-YaCloud-SubjectToken: proxy_sa@builtin");
        UNIT_ASSERT_VALUES_EQUAL(createQueueRes.HttpCode, 200);

        NJson::TJsonValue createQueueJson;
        UNIT_ASSERT(NJson::ReadJsonTree(createQueueRes.Body, &createQueueJson));
        const TString queueUrl = GetByPath<TString>(createQueueJson, "QueueUrl");
        UNIT_ASSERT(!queueUrl.empty());

        NJson::TJsonValue sendMessageReq;
        sendMessageReq["QueueUrl"] = queueUrl;
        sendMessageReq["MessageBody"] = "MessageBody-0";
        auto sendMessageRes = SendHttpRequest("/Root", "AmazonSQS.SendMessage", std::move(sendMessageReq), "X-YaCloud-SubjectToken: proxy_sa@builtin");
        UNIT_ASSERT_VALUES_EQUAL(sendMessageRes.HttpCode, 200);

        NJson::TJsonValue sendMessageJson;
        UNIT_ASSERT(NJson::ReadJsonTree(sendMessageRes.Body, &sendMessageJson));
        UNIT_ASSERT(!GetByPath<TString>(sendMessageJson, "MD5OfMessageBody").empty());
        UNIT_ASSERT(!GetByPath<TString>(sendMessageJson, "MessageId").empty());
    }

    void TestSendMessageWithIAMFromDifferentFolder(THttpProxyTestMock& fixture) {
        PrepareConfigs(fixture.KikimrServer.Get());
        auto& appData = fixture.KikimrServer->GetRuntime()->GetAppData();

        const TString queueUrl = CreateQueueForAuthMatrix(fixture, ESqsProtocol::Json, true);

        // The service account belongs to folder A, but may send only to folder B (folder4).
        auto* serviceAccount = fixture.AccessServiceMock.AuthenticateData["cross-folder-sa"].Response.mutable_subject()->mutable_service_account();
        serviceAccount->set_id("cross-folder-sa-id");
        serviceAccount->set_folder_id("folderA");
        fixture.AccessServiceMock.AuthorizeData["cross-folder-sa-ymq.messages.send-folder4"]
            .Response.mutable_subject()->mutable_service_account()->set_id("cross-folder-sa-id");

        auto* ownFolderServiceAccount = fixture.AccessServiceMock.AuthenticateData["own-folder-sa"].Response.mutable_subject()->mutable_service_account();
        ownFolderServiceAccount->set_id("own-folder-sa-id");
        ownFolderServiceAccount->set_folder_id("folderA");
        fixture.AccessServiceMock.AuthorizeData["own-folder-sa-ymq.messages.send-folderA"]
            .Response.mutable_subject()->mutable_service_account()->set_id("own-folder-sa-id");

        // A nonempty address disables the unconditional authorization mock in the SQS actor.
        // The folder service actor installed by the fixture still resolves folders to cloud4.
        appData.SqsConfig.SetYandexCloudFolderServiceAddress("folder-service");
        appData.EnforceUserTokenRequirement = true;

        NJson::TJsonValue request;
        request["QueueUrl"] = queueUrl;
        request["MessageBody"] = "cross-folder message";

        for (const auto protocol : {ESqsProtocol::Json, ESqsProtocol::Xml}) {
            const auto send = [&](const TString& handler, const TString& token) {
                const TString auth = TStringBuilder() << "X-YaCloud-SubjectToken: " << token;
                if (protocol == ESqsProtocol::Json) {
                    return fixture.SendHttpRequest(handler, "AmazonSQS.SendMessage", request, auth);
                }
                const TString body = EncodeSqsXmlRequest("SendMessage", AsJsonMap(request));
                return fixture.SendHttpRequestXmlRaw(handler, {body.data(), body.size()}, auth);
            };

            for (const TString& handler : {TString("/Root"), TString("/Root?folderId=folder4")}) {
                const auto res = send(handler, "cross-folder-sa");
                UNIT_ASSERT_VALUES_EQUAL_C(res.HttpCode, 200, ToString(protocol) << " " << handler << "\n" << res.Body);
                const auto json = ParseSqsResponse(protocol, res.Body);
                UNIT_ASSERT(!GetByPath<TString>(json, "MD5OfMessageBody").empty());
                UNIT_ASSERT(!GetByPath<TString>(json, "MessageId").empty());
            }

            const auto assertAuthorizationDenied = [&](const THttpResult& res) {
                UNIT_ASSERT_VALUES_EQUAL_C(res.HttpCode, 400, ToString(protocol) << "\n" << res.Body);
                const auto json = ParseSqsResponse(protocol, res.Body);
                UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(json, "__type"), "AccessDeniedException");
            };
            assertAuthorizationDenied(send("/Root?folderId=folderA", "cross-folder-sa"));
            assertAuthorizationDenied(send("/Root", "own-folder-sa"));
            assertAuthorizationDenied(send("/Root", "unauthorized-sa"));
        }
    }

    Y_UNIT_TEST_F(TestSendMessageWithIAMWithoutFolderId_DifferentFolder, THttpProxyTestMock) {
        TestSendMessageWithIAMFromDifferentFolder(*this);
    }

    
    Y_UNIT_TEST_F(TestHttpProxySetsAuthSourceAddressFromForwardedFor, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());
        auto& appData = KikimrServer->GetRuntime()->GetAppData();
        auto* previousAuthFactory = appData.SqsAuthFactory;

        TCapturingSqsAuthFactory authFactory(*previousAuthFactory);
        appData.SqsAuthFactory = &authFactory;
        struct TRestoreAuthFactory {
            TAppData& AppData;
            NKikimr::NSQS::IAuthFactory* PreviousAuthFactory;

            ~TRestoreAuthFactory() {
                AppData.SqsAuthFactory = PreviousAuthFactory;
            }
        } restoreAuthFactory{appData, previousAuthFactory};

        const TString sourceAddress = "203.0.113.42";
        const TString forwardedFor = TStringBuilder()
            << "  " << sourceAddress << " , 10.0.0.10, 10.0.0.11";
        auto createQueueReq = CreateSqsCreateQueueRequest();
        createQueueReq["QueueName"] = "HttpProxySourceAddressQueue";
        const TString authorization = TStringBuilder()
            << "X-YaCloud-SubjectToken: proxy_sa@builtin"
            << "\r\nX-Forwarded-For:" << forwardedFor;

        auto createQueueRes = SendHttpRequest("/Root", "AmazonSQS.CreateQueue", std::move(createQueueReq), authorization);
        UNIT_ASSERT_VALUES_EQUAL_C(createQueueRes.HttpCode, 200, createQueueRes.Body);

        UNIT_ASSERT_VALUES_EQUAL(authFactory.GetCapturedSourceAddress(), sourceAddress);
    }

    
    Y_UNIT_TEST_F(TestAuthMatrixForGetQueueUrlJsonSqs, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());

        for (const auto credentials : {ETestCredentials::UserAccountIam, ETestCredentials::ServiceAccountIam, ETestCredentials::StaticCredentials}) {
            for (const bool withFolderId : {false, true}) {
                auto req = CreateSqsGetQueueUrlRequest();
                req["QueueName"] = "not-existing-queue";
                auto res = SendSqsRequest(*this, ESqsProtocol::Json, credentials, withFolderId, "GetQueueUrl", std::move(req));
                const TString label = MatrixCaseLabel(ESqsProtocol::Json, credentials, withFolderId);

                if (credentials == ETestCredentials::UserAccountIam && !withFolderId) {
                    AssertAccessDenied(res, label);
                } else {
                    AssertQueueDoesNotExist(ESqsProtocol::Json, res, label);
                }
            }
        }
    }

    Y_UNIT_TEST_F(TestAuthMatrixForGetQueueUrlXmlSqs, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());

        for (const auto credentials : {ETestCredentials::UserAccountIam, ETestCredentials::ServiceAccountIam, ETestCredentials::StaticCredentials}) {
            for (const bool withFolderId : {false, true}) {
                auto req = CreateSqsGetQueueUrlRequest();
                req["QueueName"] = "not-existing-queue";
                auto res = SendSqsRequest(*this, ESqsProtocol::Xml, credentials, withFolderId, "GetQueueUrl", std::move(req));
                const TString label = MatrixCaseLabel(ESqsProtocol::Xml, credentials, withFolderId);

                if (credentials == ETestCredentials::UserAccountIam && !withFolderId) {
                    AssertAccessDenied(res, label);
                } else {
                    AssertQueueDoesNotExist(ESqsProtocol::Xml, res, label);
                }
            }
        }
    }

    Y_UNIT_TEST_F(TestAuthMatrixForSendMessageJsonSqs, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());

        for (const bool withFolderId : {false, true}) {
            const TString queueUrl = CreateQueueForAuthMatrix(*this, ESqsProtocol::Json, withFolderId);

            for (const auto credentials : {ETestCredentials::UserAccountIam, ETestCredentials::ServiceAccountIam, ETestCredentials::StaticCredentials}) {
                NJson::TJsonValue req;
                req["QueueUrl"] = queueUrl;
                req["MessageBody"] = "MessageBody-0";
                auto res = SendSqsRequest(*this, ESqsProtocol::Json, credentials, withFolderId, "SendMessage", std::move(req));
                const TString label = MatrixCaseLabel(ESqsProtocol::Json, credentials, withFolderId);

                UNIT_ASSERT_VALUES_EQUAL_C(res.HttpCode, 200, label << "\n" << res.Body);
                const auto json = ParseSqsResponse(ESqsProtocol::Json, res.Body);
                UNIT_ASSERT(!GetByPath<TString>(json, "MD5OfMessageBody").empty());
                UNIT_ASSERT(!GetByPath<TString>(json, "MessageId").empty());
            }
        }
    }

    Y_UNIT_TEST_F(TestAuthMatrixForSendMessageXmlSqs, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());

        for (const bool withFolderId : {false, true}) {
            const TString queueUrl = CreateQueueForAuthMatrix(*this, ESqsProtocol::Xml, withFolderId);

            for (const auto credentials : {ETestCredentials::UserAccountIam, ETestCredentials::ServiceAccountIam, ETestCredentials::StaticCredentials}) {
                NJson::TJsonValue req;
                req["QueueUrl"] = queueUrl;
                req["MessageBody"] = "MessageBody-0";
                auto res = SendSqsRequest(*this, ESqsProtocol::Xml, credentials, withFolderId, "SendMessage", std::move(req));
                const TString label = MatrixCaseLabel(ESqsProtocol::Xml, credentials, withFolderId);

                UNIT_ASSERT_VALUES_EQUAL_C(res.HttpCode, 200, label << "\n" << res.Body);
                const auto json = ParseSqsResponse(ESqsProtocol::Xml, res.Body);
                UNIT_ASSERT(!GetByPath<TString>(json, "MD5OfMessageBody").empty());
                UNIT_ASSERT(!GetByPath<TString>(json, "MessageId").empty());
            }
        }
    }

    Y_UNIT_TEST_F(ClientModificationsSendMessage, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());
        auto& flags = KikimrServer->GetRuntime()->GetAppData().FeatureFlags;

        auto created = CreateQueue({{"QueueName", "ClientModifications"}});
        auto queueUrl = GetByPath<TString>(created, "QueueUrl");
        for (bool enableClientModifications : {false, true}) {
            flags.SetEnableClientModifications(enableClientModifications);

            auto single = SendMessage({{"QueueUrl", queueUrl}, {"MessageBody", "single"}}, enableClientModifications ? 200 : 400);
            auto batch = SendMessageBatch({
                {"QueueUrl", queueUrl},
                {"Entries", NJson::TJsonArray{
                    NJson::TJsonMap{{"Id", "first"}, {"MessageBody", "first"}},
                    NJson::TJsonMap{{"Id", "second"}, {"MessageBody", "second"}}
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

    Y_UNIT_TEST_F(TestSendMessage, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());

        auto json = CreateQueue({{"QueueName", "ExampleQueueName"}});
        auto queueUrl = GetByPath<TString>(json, "QueueUrl");

        json = SendMessage({
            {"QueueUrl", queueUrl},
            {"MessageBody", "MessageBody-0"}
        });
        UNIT_ASSERT(!GetByPath<TString>(json, "SequenceNumber").empty());
        UNIT_ASSERT(!GetByPath<TString>(json, "MD5OfMessageBody").empty());
        UNIT_ASSERT(!GetByPath<TString>(json, "MessageId").empty());

        SendMessage({
            {"QueueUrl", queueUrl},
            {"MessageBody", "MessageBody-1"},
            {"DelaySeconds", 900}
        });

        NYdb::TDriver driver(CreateDriver(KikimrGrpcPort));

        NYdb::NTopic::TTopicClient topicClient(driver);

        NYdb::NTopic::TDescribeTopicSettings settings;
        settings.IncludeStats(true);
        auto describe = topicClient.DescribeTopic("/Root/SQS/cloud4/000000000000000101v0/v2/streamImpl", settings).GetValueSync();
        UNIT_ASSERT_C(describe.IsSuccess(), describe.GetIssues().ToString());

        UNIT_ASSERT_VALUES_EQUAL(describe.GetTopicDescription().GetPartitions().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(describe.GetTopicDescription().GetPartitions()[0].GetPartitionStats()->GetEndOffset(), 2); // check that message was written
    }

    Y_UNIT_TEST_F(SendMessageZeroDelayOverridesQueueDelay, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());

        auto json = CreateQueue({
            {"QueueName", "DelayedQueue"},
            {"Attributes", NJson::TJsonMap{{"DelaySeconds", "900"}}}
        });
        const TString queueUrl = GetByPath<TString>(json, "QueueUrl");

        SendMessage({{"QueueUrl", queueUrl}, {"MessageBody", "queue-delay"}});
        SendMessage({{"QueueUrl", queueUrl}, {"MessageBody", "zero-delay"}, {"DelaySeconds", 0}});

        json = ReceiveMessage({{"QueueUrl", queueUrl}, {"WaitTimeSeconds", 10}, {"MaxNumberOfMessages", 10}});
        UNIT_ASSERT_VALUES_EQUAL(json["Messages"].GetArray().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(json["Messages"][0]["Body"].GetString(), "zero-delay");
    }

    Y_UNIT_TEST_F(CreateQueueZeroVisibilityTimeoutIsSetInTopic, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());

        for (const ui64 timeout : {0, 45}) {
            const TString queueName = TStringBuilder() << "Visibility" << timeout;
            auto json = CreateQueue({
                {"QueueName", queueName},
                {"Attributes", NJson::TJsonMap{{"VisibilityTimeout", ::ToString(timeout)}}}
            });
            const auto description = DescribeMigrationTopicByQueueUrl(*this, GetByPath<TString>(json, "QueueUrl"), queueName);
            UNIT_ASSERT_VALUES_EQUAL(description.GetConsumers().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(description.GetConsumers()[0].GetDefaultProcessingTimeout(), TDuration::Seconds(timeout));
        }
    }

    Y_UNIT_TEST_F(SendMessageOmittedMessageGroupIdIsNotAPartitionKey, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());

        const TString queueName = "OmittedMessageGroupId";
        auto created = CreateQueue({{"QueueName", queueName}});
        const TString queueUrl = GetByPath<TString>(created, "QueueUrl");

        SendMessage({
            {"QueueUrl", queueUrl},
            {"MessageBody", "omitted-single"},
        });
        SendMessage({
            {"QueueUrl", queueUrl},
            {"MessageBody", "empty-single"},
            {"MessageGroupId", ""},
        });
        auto batch = SendMessageBatch({
            {"QueueUrl", queueUrl},
            {"Entries", NJson::TJsonArray{
                NJson::TJsonMap{{"Id", "omitted"}, {"MessageBody", "omitted-batch"}},
                NJson::TJsonMap{{"Id", "empty"}, {"MessageBody", "empty-batch"}, {"MessageGroupId", ""}},
            }},
        });
        UNIT_ASSERT_VALUES_EQUAL(batch["Successful"].GetArray().size(), 2);

        DescribeMigrationTopicByQueueUrl(*this, queueUrl, queueName);
        NYdb::TDriver driver(CreateDriver(KikimrGrpcPort));
        NYdb::NScheme::TSchemeClient schemeClient(driver);
        const TString& sqsRoot = KikimrServer->GetRuntime()->GetAppData().SqsConfig.GetRoot();
        const TString queueResourceDir = QueueResourceDirFromQueueUrl(queueUrl, queueName, sqsRoot);
        const auto topicPath = TryMigrationTopicPathFromScheme(schemeClient, queueResourceDir);
        UNIT_ASSERT(topicPath.has_value());
        driver.Stop(true);

        const auto messages = ReadMessages(KikimrGrpcPort, *topicPath, 4);
        UNIT_ASSERT_VALUES_EQUAL(messages.size(), 4u);

        for (const TStringBuf body : {"omitted-single", "omitted-batch"}) {
            const auto* message = FindMessage(messages, body);
            UNIT_ASSERT_C(message, body);
            UNIT_ASSERT_C(!message->PartitionKey.has_value(), body);
        }
        for (const TStringBuf body : {"empty-single", "empty-batch"}) {
            const auto* message = FindMessage(messages, body);
            UNIT_ASSERT_C(message, body);
            UNIT_ASSERT_C(message->PartitionKey.has_value(), body);
            UNIT_ASSERT_VALUES_EQUAL(*message->PartitionKey, "");
        }
    }

    
    
    Y_UNIT_TEST_F(BillingRecordsForJsonApi, THttpProxyTestMockWithMetering) {
        PrepareConfigs(KikimrServer.Get());

        auto meteringLogFilePath = KikimrServer->ServerSettings->AppConfig->GetSqsConfig().GetMeteringLogFilePath();

        // loadBillingRecords was copied from metering_ut.cpp.
        // Probably, that file is a better place for this test.
        auto loadBillingRecords = [](const TString& filepath) -> TVector<NSc::TValue> {
            TString data = TFileInput(filepath).ReadAll();
            auto rawRecords = SplitString(data, "\n");
            TVector<NSc::TValue> records;
            for (auto& record : rawRecords) {
                records.push_back(NSc::TValue::FromJson(record));
            }
            return records;
        };

        TVector<NSc::TValue> records;
        auto waitBillingRecords = [&]() {
            static size_t expectedCount = 0;
            expectedCount += 3;  // 2 traffic records, 1 request record
            while (records.size() != expectedCount) {
                Sleep(TDuration::Seconds(1));
                records = loadBillingRecords(meteringLogFilePath);
            }
        };
        auto queueTags = NJson::TJsonMap{
            {"k1", "v1"},
            {"k2", "v2"},
        };
        auto json = CreateQueue({
            {"QueueName", "ExampleQueueName"},
            {"Tags", queueTags}
        });
        auto queueUrl = GetByPath<TString>(json, "QueueUrl");
        waitBillingRecords();

        SendMessage({
            {"QueueUrl", queueUrl},
            {"MessageBody", TString(1_KB, 'x')},  // 1 request unit
        });
        waitBillingRecords();

        json = ReceiveMessage({
            {"QueueUrl", queueUrl},
            {"WaitTimeSeconds", 20},
        });
        UNIT_ASSERT_VALUES_EQUAL(json["Messages"].GetArray().size(), 1);
        waitBillingRecords();

        SendMessage({
            {"QueueUrl", queueUrl},
            {"MessageBody", TString(150_KB, 'x')},  // 3 request units
        });
        waitBillingRecords();

        json = ReceiveMessage({
            {"QueueUrl", queueUrl},
            {"WaitTimeSeconds", 20},
        });
        UNIT_ASSERT_VALUES_EQUAL(json["Messages"].GetArray().size(), 1);
        waitBillingRecords();

        auto makeRecordTags = [](TVector<std::pair<TString, TString>> pairs) {
            NSc::TValue tags;
            tags.SetDict();
            for (auto const& [k, v] : pairs) {
                tags[k] = v;
            }
            return tags;
        };
        NSc::TValue queueTagsDict;
        queueTagsDict.SetDict();
        for (auto const& [k, v] : queueTags.GetMapSafe()) {
            queueTagsDict[k] = v.GetString();
        }
        auto makeRecord = [&makeRecordTags](
            TString type,
            TString resourceId,
            size_t quantity,
            TVector<std::pair<TString, TString>> tags,
            NSc::TValue queueTags = {}
        ) {
            return NKikimr::NSQS::CreateMeteringBillingRecord(
                "folder4",
                resourceId,
                type,
                "fqdn",
                TInstant::Now(),
                quantity,
                type == "ymq.traffic.v1" ? "byte" : "request",
                makeRecordTags(tags),
                queueTags
            );
        };

        TVector<NSc::TValue> expectedRecords{
            // CreateQueue
            makeRecord("ymq.traffic.v1", "", 0, {{"direction", "ingress"}, {"type", "inet"}}),
            makeRecord("ymq.traffic.v1", "", 0, {{"direction", "egress"}, {"type", "inet"}}),
            makeRecord("ymq.requests.v1", "", 1, {{"queue_type", "other"}}),

            // SendMessage 1 KB
            makeRecord("ymq.traffic.v1", "000000000000000101v0", 0, {{"direction", "ingress"}}, queueTagsDict),
            makeRecord("ymq.traffic.v1", "000000000000000101v0", 0, {{"direction", "egress"}}, queueTagsDict),
            makeRecord("ymq.requests.v1", "000000000000000101v0", 1, {{"queue_type", "std"}}, queueTagsDict),

            // ReceiveMessage 1 KB
            makeRecord("ymq.traffic.v1", "000000000000000101v0", 0, {{"direction", "ingress"}}, queueTagsDict),
            makeRecord("ymq.traffic.v1", "000000000000000101v0", 0, {{"direction", "egress"}}, queueTagsDict),
            makeRecord("ymq.requests.v1", "000000000000000101v0", 1, {{"queue_type", "std"}}, queueTagsDict),

            // SendMessage 150 KB
            makeRecord("ymq.traffic.v1", "000000000000000101v0", 0, {{"direction", "ingress"}}, queueTagsDict),
            makeRecord("ymq.traffic.v1", "000000000000000101v0", 0, {{"direction", "egress"}}, queueTagsDict),
            makeRecord("ymq.requests.v1", "000000000000000101v0", 3, {{"queue_type", "std"}}, queueTagsDict),

            // ReceiveMessage 150 KB
            makeRecord("ymq.traffic.v1", "000000000000000101v0", 0, {{"direction", "ingress"}}, queueTagsDict),
            makeRecord("ymq.traffic.v1", "000000000000000101v0", 0, {{"direction", "egress"}}, queueTagsDict),
            makeRecord("ymq.requests.v1", "000000000000000101v0", 3, {{"queue_type", "std"}}, queueTagsDict),
        };

        auto asExpected = [](NSc::TValue record, NSc::TValue expected) {
            return record["folder_id"] == expected["folder_id"] &&
                   record["resource_id"] == expected["resource_id"] &&
                   record["schema"] == expected["schema"] &&
                   record["usage"]["unit"] == expected["usage"]["unit"] &&
                   (record["schema"] != "ymq.requests.v1" || record["usage"]["quantity"] == expected["usage"]["quantity"]) &&
                   record["tags"]["direction"] == expected["tags"]["direction"] &&
                   record["tags"]["queue_type"] == expected["tags"]["queue_type"] &&
                   record["labels"]["k1"] == expected["labels"]["k1"] &&
                   record["labels"]["k2"] == expected["labels"]["k2"];
        };
        for (size_t i = 0; i < records.size(); ++i) {
            UNIT_ASSERT(asExpected(records[i], expectedRecords[i]));
        }
    }

    
    Y_UNIT_TEST_F(TestSendMessageEmptyQueueUrl, THttpProxyTestMockForSQS) {
        PrepareConfigs(KikimrServer.Get());

        // We had a bug that crashed the server if QueueUrl was empty in a request.
        SendMessage({
            {"QueueUrl", ""},
            {"MessageBody", "MessageBody-0"}
        }, 400);
    }

    
    Y_UNIT_TEST_F(TestSendMessageFifoQueue, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());

        auto json = CreateQueue({
            {"QueueName", "ExampleQueueName.fifo"},
            {"Attributes", NJson::TJsonMap{
                {"FifoQueue", "true"}
            }}
        });
        auto queueUrl = GetByPath<TString>(json, "QueueUrl");

        auto body = "MessageBody-0";
        json = SendMessage({
            {"QueueUrl", queueUrl},
            {"MessageBody", body},
            {"MessageDeduplicationId", "MessageDeduplicationId-0"},
            {"MessageGroupId", "MessageGroupId-0"}
        });
        UNIT_ASSERT(!GetByPath<TString>(json, "SequenceNumber").empty());
        UNIT_ASSERT(!GetByPath<TString>(json, "MD5OfMessageBody").empty());
        UNIT_ASSERT(!GetByPath<TString>(json, "MessageId").empty());
    }

    
    Y_UNIT_TEST_F(TestSendMessageWithAttributes, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());

        auto json = CreateQueue({{"QueueName", "ExampleQueueName"}});
        auto queueUrl = GetByPath<TString>(json, "QueueUrl");

        json = SendMessage({
            {"QueueUrl", queueUrl},
            {"MessageBody", "MessageBody-0"},
            {"MessageAttributes", NJson::TJsonMap{
                {"string-attr", NJson::TJsonMap{
                    {"DataType", "String"},
                    {"StringValue", "1"}
                }},
                {"number-attr", NJson::TJsonMap{
                    {"DataType", "Number"},
                    {"StringValue", "1"}
                }},
                {"binary-attr", NJson::TJsonMap{
                    {"DataType", "Binary"},
                    {"BinaryValue", Base64Encode("encoded-value")}
                }},
                {"custom-type-attr", NJson::TJsonMap{
                    {"DataType", "Number.float"},
                    {"StringValue", "2.7182818284"}
                }}
            }},

            // From Amazon SQS docs: "Currently, the only supported message system attribute is AWSTraceHeader".
            // We do not support the attribute, but need to check that it doesn't lead to fails.
            {"MessageSystemAttributes", NJson::TJsonMap{
                {"AWSTraceHeader", NJson::TJsonMap{
                    {"DataType", "String"},
                    {"StringValue", "Root=1-5759e988-bd862e3fe1be46a994272793;Sampled=1"}
                }}
            }}
        });

        json = ReceiveMessage({{"QueueUrl", queueUrl}, {"WaitTimeSeconds", 20}});

        auto attrs = json["Messages"][0]["MessageAttributes"];
        UNIT_ASSERT_VALUES_EQUAL(attrs["string-attr"]["StringValue"].GetString(), "1");
        UNIT_ASSERT_VALUES_EQUAL(attrs["number-attr"]["StringValue"].GetString(), "1");
        UNIT_ASSERT_VALUES_EQUAL(Base64Decode(attrs["binary-attr"]["BinaryValue"].GetString()), "encoded-value");
        UNIT_ASSERT_VALUES_EQUAL(attrs["custom-type-attr"]["StringValue"].GetString(), "2.7182818284");
    }

    
    Y_UNIT_TEST_F(TestReceiveMessage, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());

        auto json = CreateQueue({{"QueueName", "ExampleQueueName"}});
        auto queueUrl = GetByPath<TString>(json, "QueueUrl");

        auto body0 = "MessageBody-0";
        SendMessage({{"QueueUrl", queueUrl}, {"MessageBody", body0}});
        json = ReceiveMessage({{"QueueUrl", queueUrl}, {"WaitTimeSeconds", 20}});

        UNIT_ASSERT_VALUES_EQUAL(json["Messages"].GetArray().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(json["Messages"][0]["Body"], body0);

        for (size_t i = 1; i <= 10; ++i) {
            auto body = TStringBuilder() << "MessageBody-" << i;
            SendMessage({{"QueueUrl", queueUrl}, {"MessageBody", body}});
        }

        WaitQueueAttributes(queueUrl, 10, {{"ApproximateNumberOfMessages", "11"}});

        Sleep(TDuration::Seconds(1));

        json = ReceiveMessage({{"QueueUrl", queueUrl}, {"WaitTimeSeconds", 20}, {"MaxNumberOfMessages", 10}});
        Cerr << (TStringBuilder() << ">>>>> JSON: " << json.GetStringRobust() << Endl);
        UNIT_ASSERT_GE(json["Messages"].GetArray().size(), 1);
    }

    
    
    Y_UNIT_TEST_F(TestReceiveMessageWithAttributes, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());

        // Test if we process AttributeNames, MessageSystemAttributeNames, MessageAttributeNames correctly.

        auto json = CreateQueue({{"QueueName", "ExampleQueueName"}});
        auto queueUrl = GetByPath<TString>(json, "QueueUrl");

        TString messageBody = "MessageBody-0";
        SendMessage({
            {"QueueUrl", queueUrl},
            {"MessageBody", messageBody},
            {"MessageAttributes", NJson::TJsonMap{
                {"SomeAttribute", NJson::TJsonMap{
                    {"StringValue", "1"},
                    {"DataType", "String"}
                }},
                {"AnotherAttribute", NJson::TJsonMap{
                    {"StringValue", "2"},
                    {"DataType", "String"}
                }}
            }}
        });

        auto receiveMessage = [&, this](NJson::TJsonMap request, ui32 expectedStatus = 200) -> NJson::TJsonMap {
            request["VisibilityTimeout"] = 0;  // Keep the message visible for next ReceiveMessage requests.
            request["QueueUrl"] = queueUrl;
            request["WaitTimeSeconds"] = 20;
            json = ReceiveMessage(request, expectedStatus);
            UNIT_ASSERT_VALUES_EQUAL(json["Messages"].GetArray().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(json["Messages"][0]["Body"], messageBody);
            return json;
        };

        {
            // Test deprecated AttributeNames field.

            // Request SentTimestamp message system attribute using deprecated AttributeNames field.
            json = receiveMessage({{"AttributeNames", NJson::TJsonArray{"SentTimestamp"}}});
            UNIT_ASSERT(!json["Messages"][0]["Attributes"]["SentTimestamp"].GetString().empty());

            // Request All message system attributes using deprecated AttributeNames field.
            json = receiveMessage({{"AttributeNames", NJson::TJsonArray{"All"}}});
            UNIT_ASSERT(!json["Messages"][0]["Attributes"]["SentTimestamp"].GetString().empty());

            // Request message system attributes using AttributeNames field.
            json = receiveMessage({{"AttributeNames", NJson::TJsonArray{
                "SenderId", "SentTimestamp", "ApproximateReceiveCount", "ApproximateFirstReceiveTimestamp", "SequenceNumber",
                "MessageDeduplicationId", "MessageGroupId", "AWSTraceHeader", "DeadLetterQueueSourceArn"
            }}});
            UNIT_ASSERT(!json["Messages"][0]["Attributes"]["SentTimestamp"].GetString().empty());
            UNIT_ASSERT(!json["Messages"][0]["Attributes"]["ApproximateReceiveCount"].GetString().empty());
            UNIT_ASSERT(!json["Messages"][0]["Attributes"]["ApproximateFirstReceiveTimestamp"].GetString().empty());
            UNIT_ASSERT(!json["Messages"][0]["Attributes"]["SenderId"].GetString().empty());
        }

        {
            // Test MessageSystemAttributeNames field.

            // Request SentTimestamp.
            json = receiveMessage({{"MessageSystemAttributeNames", NJson::TJsonArray{"SentTimestamp"}}});
            UNIT_ASSERT(!json["Messages"][0]["Attributes"]["SentTimestamp"].GetString().empty());

            // Request All message system attributes.
            json = receiveMessage({{"MessageSystemAttributeNames", NJson::TJsonArray{"All"}}});
            UNIT_ASSERT(!json["Messages"][0]["Attributes"]["SentTimestamp"].GetString().empty());

            // Request message system attributes.
            json = receiveMessage({{"MessageSystemAttributeNames", NJson::TJsonArray{
                "SenderId", "SentTimestamp", "ApproximateReceiveCount", "ApproximateFirstReceiveTimestamp", "SequenceNumber",
                "MessageDeduplicationId", "MessageGroupId", "AWSTraceHeader", "DeadLetterQueueSourceArn"
            }}});
            UNIT_ASSERT(!json["Messages"][0]["Attributes"]["SentTimestamp"].GetString().empty());
        }

        {
            // Test MessageAttributeNames

            json = receiveMessage({{"MessageAttributeNames", NJson::TJsonArray{}}});
            auto attrs = json["Messages"][0]["MessageAttributes"];

            UNIT_ASSERT_VALUES_EQUAL(attrs.GetMapSafe().size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(attrs["SomeAttribute"]["StringValue"].GetString(), "1");
            UNIT_ASSERT_VALUES_EQUAL(attrs["AnotherAttribute"]["StringValue"].GetString(), "2");

            json = receiveMessage({{"MessageAttributeNames", NJson::TJsonArray{"All"}}});
            UNIT_ASSERT_VALUES_EQUAL(attrs.GetMapSafe().size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(attrs["SomeAttribute"]["StringValue"].GetString(), "1");
            UNIT_ASSERT_VALUES_EQUAL(attrs["AnotherAttribute"]["StringValue"].GetString(), "2");

            json = receiveMessage({{"MessageAttributeNames", NJson::TJsonArray{"SomeAttribute"}}});

            // We return all attributes, no matter what MessageAttributeNames are in the request. Should be fixed and uncommented:
            //     UNIT_ASSERT_VALUES_EQUAL(attrs.GetMapSafe().size(), 1);

            UNIT_ASSERT_VALUES_EQUAL(attrs["SomeAttribute"]["StringValue"].GetString(), "1");
        }
    }

    
    Y_UNIT_TEST_F(TestReceiveMessageWithAttemptId, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());
        auto json = CreateQueue({
            {"QueueName", "ExampleQueueName.fifo"},
            {"Attributes", NJson::TJsonMap{
                {"FifoQueue", "true"},
                {"VisibilityTimeout", "0"}
            }}
        });
        auto queueUrl = GetByPath<TString>(json, "QueueUrl");

        SendMessage({
            {"QueueUrl", queueUrl},
            {"MessageBody", "message-body-0"},
            {"MessageGroupId", "message-group-0"},
            {"MessageDeduplicationId", "MessageDeduplicationId-0"}
        });

        auto json1 = ReceiveMessage({{"QueueUrl", queueUrl}, {"ReceiveRequestAttemptId", "attempt-0"}, {"VisibilityTimeout", 40000}});
        auto messageId = json1["Messages"][0]["MessageId"];
        auto json2 = ReceiveMessage({{"QueueUrl", queueUrl}, {"ReceiveRequestAttemptId", "attempt-0"}, {"VisibilityTimeout", 40000}});

        UNIT_ASSERT_VALUES_EQUAL(json1["Messages"][0]["ReceiptHandle"].GetStringSafe(), json2["Messages"][0]["ReceiptHandle"].GetStringSafe());
        UNIT_ASSERT_VALUES_EQUAL(messageId.GetStringSafe(), json2["Messages"][0]["MessageId"].GetStringSafe());

        // ReceiveMessage with ReceiveRequestAttemptId should reset VisibilityTimeout.
        // As we created the queue with VisibilityTimeout = 0, the message should immediately reappear in the queue.
        auto json3 = ReceiveMessage({{"QueueUrl", queueUrl}, {"ReceiveRequestAttemptId", "attempt-0"}});
        auto json4 = ReceiveMessage({{"QueueUrl", queueUrl}, {"WaitTimeSeconds", 1}});
    }

    Y_UNIT_TEST_F(TestGetQueueAttributes, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());

        auto json1 = CreateQueue({{"QueueName", "queue-1.fifo"}, {"Attributes", NJson::TJsonMap{{"FifoQueue", "true"}}}});
        auto attributes1 = GetQueueAttributes({
            {"QueueUrl", GetByPath<TString>(json1, "QueueUrl")},
            {"AttributeNames", NJson::TJsonArray{"QueueArn"}}
        });
        auto queueArn1 = GetByPath<TString>(attributes1, "Attributes.QueueArn");

        auto queueName = "ExampleQueueName.fifo";
        auto json = CreateQueue({
            {"QueueName", queueName},
            {"Attributes", NJson::TJsonMap{
                {"DelaySeconds", "1"},
                {"FifoQueue", "true"},
                {"ContentBasedDeduplication", "true"},
                {"RedrivePolicy", TStringBuilder() << "{\"deadLetterTargetArn\":\"" << queueArn1 << "\", \"maxReceiveCount\": 3}"}
            }}
        });

        TString resultQueueUrl = GetByPath<TString>(json, "QueueUrl");
        UNIT_ASSERT(resultQueueUrl.EndsWith(queueName));

        GetQueueAttributes({{"wrong-field", "some-value"}}, 400);
        GetQueueAttributes({{"QueueUrl", "invalid-url"}}, 400);

        {
            auto json = GetQueueAttributes({
                {"QueueUrl", resultQueueUrl},
            });
            UNIT_ASSERT(json.GetMapSafe().empty());
        }

        {
            auto json = GetQueueAttributes({
                {"QueueUrl", resultQueueUrl},
                {"AttributeNames", NJson::TJsonArray{}}
            });
            UNIT_ASSERT(json.GetMapSafe().empty());
        }

        {
            auto json = GetQueueAttributes({
                {"QueueUrl", resultQueueUrl},
                {"AttributeNames", NJson::TJsonArray{"All"}}
            });
            UNIT_ASSERT_VALUES_EQUAL(json["Attributes"]["DelaySeconds"], "1");
            UNIT_ASSERT_GT(json["Attributes"].GetMapSafe().size(), 5);
        }

        {
            auto json = GetQueueAttributes({
                {"QueueUrl", resultQueueUrl},
                {"AttributeNames", NJson::TJsonArray{"All", "DelaySeconds"}}
            });
            UNIT_ASSERT_GT(json["Attributes"].GetMapSafe().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(json["Attributes"]["DelaySeconds"], "1");
        }

        {
            auto json = GetQueueAttributes({
                {"QueueUrl", resultQueueUrl},
                {"AttributeNames", NJson::TJsonArray{"DelaySeconds"}}
            });
            UNIT_ASSERT_VALUES_EQUAL(json["Attributes"].GetMapSafe().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(json["Attributes"]["DelaySeconds"], "1");
        }

        {
            auto json = GetQueueAttributes({
                {"QueueUrl", resultQueueUrl},
                {"AttributeNames", NJson::TJsonArray{"FifoQueue"}}
            });
            UNIT_ASSERT_VALUES_EQUAL(json["Attributes"].GetMapSafe().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(json["Attributes"]["FifoQueue"], "true");
        }

        GetQueueAttributes({
            {"QueueUrl", resultQueueUrl},
            {"AttributeNames", NJson::TJsonArray{"UnknownAttribute"}}
        }, 400);

        GetQueueAttributes({
            {"QueueUrl", resultQueueUrl},
            {"AttributeNames", NJson::TJsonArray{"All", "UnknownAttribute"}}
        }, 400);

        GetQueueAttributes({
            {"QueueUrl", resultQueueUrl},
            {"AttributeNames", NJson::TJsonArray{"DelaySeconds", "UnknownAttribute"}}
        }, 400);

        {
            auto json = GetQueueAttributes({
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
            UNIT_ASSERT_VALUES_EQUAL(json["Attributes"]["DelaySeconds"], "1");
            UNIT_ASSERT_GT(json["Attributes"].GetMapSafe().size(), 5);
        }
    }

    
    Y_UNIT_TEST_F(TestListQueues, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());
        auto json = ListQueues({});

        size_t numOfExampleQueues = 10;
        TVector<TString> queueUrls;
        for (size_t i = 0; i < numOfExampleQueues; ++i) {
            auto json = CreateQueue({{"QueueName", TStringBuilder() << "ExampleQueue-" << i}});
            queueUrls.push_back(GetByPath<TString>(json, "QueueUrl"));
        }

        json = CreateQueue({{"QueueName", "AnotherQueue"}});
        auto anotherQueueUrl = GetByPath<TString>(json, "QueueUrl");
        queueUrls.push_back(anotherQueueUrl);

        json = ListQueues({});
        UNIT_ASSERT_VALUES_EQUAL(json["QueueUrls"].GetArray().size(), numOfExampleQueues + 1);

        json = ListQueues({{"QueueNamePrefix", ""}});
        UNIT_ASSERT_VALUES_EQUAL(json["QueueUrls"].GetArray().size(), numOfExampleQueues + 1);

        json = ListQueues({{"QueueNamePrefix", "BadPrefix"}});
        UNIT_ASSERT(json["QueueUrls"].GetArray().empty());

        json = ListQueues({{"QueueNamePrefix", "Another"}});
        UNIT_ASSERT_VALUES_EQUAL(json["QueueUrls"].GetArray().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(json["QueueUrls"][0], anotherQueueUrl);

        json = ListQueues({{"QueueNamePrefix", "Ex"}});
        UNIT_ASSERT_VALUES_EQUAL(json["QueueUrls"].GetArray().size(), numOfExampleQueues);
        UNIT_ASSERT_VALUES_EQUAL(json["QueueUrls"][0], queueUrls[0]);

        // MaxResults and NextToken query parameters are currently ignored.
        json = ListQueues({{"MaxResults", 1}, {"NextToken", "unknown-next-token"}});
        UNIT_ASSERT_VALUES_EQUAL(json["QueueUrls"].GetArray().size(), numOfExampleQueues + 1);
    }

    Y_UNIT_TEST_F(TestDeleteMessage, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());

        DeleteMessage({}, 400);
        DeleteMessage({{"QueueUrl", "wrong-queue-url"}}, 400);
        DeleteMessage({{"QueueUrl", 123}}, 400);

        auto json = CreateQueue({{"QueueName", "ExampleQueueName"}});
        TString queueUrl = GetByPath<TString>(json, "QueueUrl");

        DeleteMessage({{"QueueUrl", queueUrl}}, 400);
        DeleteMessage({{"QueueUrl", queueUrl}, {"ReceiptHandle", "unknown-receipt-handle"}}, 400);
        DeleteMessage({{"QueueUrl", queueUrl}, {"ReceiptHandle", ""}}, 400);
        DeleteMessage({{"QueueUrl", queueUrl}, {"ReceiptHandle", 123}}, 400);

        auto body = "MessageBody-0";
        SendMessage({{"QueueUrl", queueUrl}, {"MessageBody", body}});
        json = ReceiveMessage({{"QueueUrl", queueUrl}, {"WaitTimeSeconds", 20}});

        UNIT_ASSERT_VALUES_EQUAL(json["Messages"].GetArray().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(json["Messages"][0]["Body"], body);

        auto receiptHandle = json["Messages"][0]["ReceiptHandle"].GetString();
        UNIT_ASSERT(!receiptHandle.empty());

        DeleteMessage({{"QueueUrl", queueUrl}, {"ReceiptHandle", receiptHandle}, {"UnknownParameter", 123}}, 400);

        DeleteMessage({{"QueueUrl", queueUrl}, {"ReceiptHandle", receiptHandle}});

        {
            NYdb::TDriver driver(CreateDriver(KikimrGrpcPort));
            NYdb::NTopic::TTopicClient topicClient(driver);

            NYdb::NTopic::TDescribeConsumerSettings settings;
            settings.IncludeStats(true);
            auto describe = topicClient.DescribeConsumer("/Root/SQS/cloud4/000000000000000101v0/v2/streamImpl", "ydb-sqs-consumer", settings).GetValueSync();
            UNIT_ASSERT_C(describe.IsSuccess(), describe.GetIssues().ToString());

            UNIT_ASSERT_VALUES_EQUAL(describe.GetConsumerDescription().GetPartitions().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(describe.GetConsumerDescription().GetPartitions()[0].GetPartitionStats()->GetEndOffset(), 1);
            UNIT_ASSERT_VALUES_EQUAL(describe.GetConsumerDescription().GetPartitions()[0].GetPartitionConsumerStats()->GetCommittedOffset(), 1);
        }

        WaitQueueAttributes(queueUrl, 10, {
            {"ApproximateNumberOfMessages", "0"},
            {"ApproximateNumberOfMessagesNotVisible", "0"}
        });

        DeleteMessage({{"QueueUrl", queueUrl}, {"ReceiptHandle", receiptHandle}});

        // SQS treats a repeated delete of the same receipt as success.
        DeleteMessage({{"QueueUrl", queueUrl}, {"ReceiptHandle", receiptHandle}});
    }

    
    Y_UNIT_TEST_F(TestPurgeQueue, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());

        auto json = PurgeQueue({{"QueueUrl", "unknown-queue-url"}}, 400);
        UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(json, "__type"), "ValidationException");
        UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(json, "message"), "Invalid queue url");

        json = CreateQueue({{"QueueName", "ExampleQueueName"}});
        auto queueUrl = GetByPath<TString>(json, "QueueUrl");

        SendMessage({{"QueueUrl", queueUrl}, {"MessageBody", "MessageBody-0"}});
        SendMessage({{"QueueUrl", queueUrl}, {"MessageBody", "MessageBody-1"}});

        // All available messages in a queue (including in-flight messages) should be deleted.
        // Set VisibilityTimeout to large value to be sure the message is in-flight during the test.
        ReceiveMessage({{"QueueUrl", queueUrl}, {"WaitTimeSeconds", 1}, {"VisibilityTimeout", 43000}});  // ~12 hours

        WaitQueueAttributes(queueUrl, 10, [](NJson::TJsonMap json) {
            return json["Attributes"]["ApproximateNumberOfMessages"] == "2" && json["Attributes"]["ApproximateNumberOfMessagesNotVisible"] == "1";
        });

        PurgeQueue({{"QueueUrl", queueUrl}});

        WaitQueueAttributes(queueUrl, 10, [](NJson::TJsonMap json) {
            return json["Attributes"]["ApproximateNumberOfMessages"] == "0" && json["Attributes"]["ApproximateNumberOfMessagesNotVisible"] == "0";
        });
    }

    
    Y_UNIT_TEST_F(TestDeleteQueue, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());

        NYdb::TDriver driver(CreateDriver(KikimrGrpcPort));
        NYdb::NTopic::TTopicClient topicClient(driver);

        NYdb::NTopic::TDescribeTopicSettings settings;
        settings.IncludeStats(true);

        auto json = DeleteQueue({{"QueueUrl", "non-existent-queue"}}, 400);
        UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(json, "__type"), "ValidationException");

        json = CreateQueue({{"QueueName", "ExampleQueueName"}});
        TString queueUrl = GetByPath<TString>(json, "QueueUrl");

        {
            auto describe = topicClient.DescribeTopic("/Root/SQS/cloud4/000000000000000101v0/v2/streamImpl", settings).GetValueSync();
            UNIT_ASSERT_C(describe.IsSuccess(), describe.GetIssues().ToString());
        }

        DeleteQueue({{"QueueUrl", queueUrl}});

        auto getQueueUrlRequest = CreateSqsGetQueueUrlRequest();
        for (int i = 0; i < 61; ++i) {
            auto res = SendHttpRequest("/Root", "AmazonSQS.GetQueueUrl", getQueueUrlRequest, FormAuthorizationStr("ru-central1"));
            if (res.HttpCode == 200) {
                // The queue should be deleted within 60 seconds.
                std::this_thread::sleep_for(std::chrono::milliseconds(1000));
            } else {
                UNIT_ASSERT_VALUES_EQUAL(res.HttpCode, 400);
                UNIT_ASSERT(NJson::ReadJsonTree(res.Body, &json));
                UNIT_ASSERT_VALUES_EQUAL(GetByPath<TString>(json, "__type"), "AWS.SimpleQueueService.NonExistentQueue");

                break;
            }
        }

        {
            auto describe = topicClient.DescribeTopic("/Root/SQS/cloud4/000000000000000101v0/v2/streamImpl", settings).GetValueSync();
            UNIT_ASSERT_C(!describe.IsSuccess(), describe.GetIssues().ToString());
        }
    }

    
    Y_UNIT_TEST_F(TestSetQueueAttributes, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());

        auto json = CreateQueue({
            {"QueueName", "DLQ.fifo"},
            {"Attributes", NJson::TJsonMap{{"FifoQueue", "true"}}}
        });
        auto attributes1 = GetQueueAttributes({
            {"QueueUrl", GetByPath<TString>(json, "QueueUrl")},
            {"AttributeNames", NJson::TJsonArray{"QueueArn"}}
        });
        auto queueArn1 = GetByPath<TString>(attributes1, "Attributes.QueueArn");

        json = CreateQueue({
            {"QueueName", "ExampleQueueName.fifo"},
            {"Attributes", NJson::TJsonMap{{"FifoQueue", "true"}}}
        });
        TString queueUrl = GetByPath<TString>(json, "QueueUrl");

        auto attributes = NJson::TJsonMap{
            {"DelaySeconds", "2"},
            {"MaximumMessageSize", "12345"},
            {"MessageRetentionPeriod", "678"},
            {"ReceiveMessageWaitTimeSeconds", "9"},
            {"VisibilityTimeout", "1234"},

            {"RedrivePolicy", TStringBuilder() << "{\"deadLetterTargetArn\":\"" << queueArn1 << "\",\"maxReceiveCount\":3}"},

            // 2024-10-07: RedriveAllowPolicy not supported yet.
            // {"RedriveAllowPolicy", TStringBuilder() << "{\"redrivePermission\":\"byQueue\", \"sourceQueueArns\": [\"" << queueArn2 << "\", \"" << queueArn3 << "\"]}"},

            // High throughput for FIFO queues not supported yet.
            // {"DeduplicationScope", "messageGroup"},
            // {"FifoThroughputLimit", "perMessageGroupId"}
        };

        SetQueueAttributes({{"QueueUrl", queueUrl}, {"Attributes", attributes}});

        WaitQueueAttributes(queueUrl, 10, [&attributes](NJson::TJsonMap json) {
            for (auto& [k, v] : attributes.GetMapSafe()) {
                if (json["Attributes"][k].GetStringSafe() != v) {
                    return false;
                }
            }
            return true;
        });

        NYdb::TDriver driver(CreateDriver(KikimrGrpcPort));
        NYdb::NTopic::TTopicClient topicClient(driver);
        {
            auto describe = topicClient.DescribeTopic("/Root/SQS/cloud4/000000000000000301v0/v4/streamImpl").GetValueSync();
            UNIT_ASSERT_C(describe.IsSuccess(), describe.GetIssues().ToString());

            UNIT_ASSERT_VALUES_EQUAL(describe.GetTopicDescription().GetConsumers().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(describe.GetTopicDescription().GetConsumers()[0].GetConsumerName(), "ydb-sqs-consumer");
            UNIT_ASSERT_VALUES_EQUAL(describe.GetTopicDescription().GetConsumers()[0].GetConsumerType(), NYdb::NTopic::EConsumerType::Shared);
            UNIT_ASSERT_VALUES_EQUAL(describe.GetTopicDescription().GetConsumers()[0].GetKeepMessagesOrder(), true);
            UNIT_ASSERT_VALUES_EQUAL(describe.GetTopicDescription().GetConsumers()[0].GetDefaultProcessingTimeout(), TDuration::Seconds(1234));
            UNIT_ASSERT_VALUES_EQUAL(describe.GetTopicDescription().GetConsumers()[0].GetDeadLetterPolicy().GetEnabled(), true);
            UNIT_ASSERT_VALUES_EQUAL(describe.GetTopicDescription().GetConsumers()[0].GetDeadLetterPolicy().GetDeadLetterQueue(), "sqs://cloud4/folder4/DLQ.fifo");
            UNIT_ASSERT_VALUES_EQUAL(describe.GetTopicDescription().GetConsumers()[0].GetDeadLetterPolicy().GetCondition().GetMaxProcessingAttempts(), 3);
            UNIT_ASSERT_VALUES_EQUAL(describe.GetTopicDescription().GetRetentionPeriod(), TDuration::Minutes(1));
            UNIT_ASSERT_VALUES_EQUAL(describe.GetTopicDescription().GetConsumers()[0].GetAvailabilityPeriod(), TDuration::Seconds(678));
        }

        driver.Stop(true);

        SetQueueAttributes({
            {"QueueUrl", queueUrl},
            {"Attributes", NJson::TJsonMap{{"DelaySeconds", "-1"}}}
        }, 400);

        SetQueueAttributes({
            {"QueueUrl", queueUrl},
            {"Attributes", NJson::TJsonMap{{"DelaySeconds", "901"}}}
        }, 400);

        WaitQueueAttributes(queueUrl, 10, [](NJson::TJsonMap json) {
            return json["Attributes"]["DelaySeconds"] == "2";
        });

        json = SetQueueAttributes({
            {"QueueUrl", queueUrl},
            {"Attributes", NJson::TJsonMap{{"UnknownAttribute", "value"}}}
        }, 400);
    }

    Y_UNIT_TEST_F(TestSetQueueAttributesRetentionPeriod, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());

        const TString queueName = "SetAttrsRetention";
        auto json = CreateQueue({
            {"QueueName", queueName},
            {"Attributes", NJson::TJsonMap{{"MessageRetentionPeriod", "3600"}}}
        });
        const TString queueUrl = GetByPath<TString>(json, "QueueUrl");

        {
            const auto description = DescribeMigrationTopicByQueueUrl(*this, queueUrl, queueName);
            UNIT_ASSERT_VALUES_EQUAL(description.GetRetentionPeriod(), TDuration::Minutes(1));
            UNIT_ASSERT_VALUES_EQUAL(description.GetConsumers().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(description.GetConsumers()[0].GetAvailabilityPeriod(), TDuration::Seconds(3600));
        }

        SetQueueAttributes({
            {"QueueUrl", queueUrl},
            {"Attributes", NJson::TJsonMap{{"MessageRetentionPeriod", "7200"}}}
        });

        {
            const auto description = DescribeMigrationTopicByQueueUrl(*this, queueUrl, queueName);
            UNIT_ASSERT_VALUES_EQUAL(description.GetRetentionPeriod(), TDuration::Minutes(1));
            UNIT_ASSERT_VALUES_EQUAL(description.GetConsumers().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(description.GetConsumers()[0].GetAvailabilityPeriod(), TDuration::Seconds(7200));
        }

        const auto attrJson = GetQueueAttributes({
            {"QueueUrl", queueUrl},
            {"AttributeNames", NJson::TJsonArray{"MessageRetentionPeriod"}}
        });
        UNIT_ASSERT_VALUES_EQUAL(attrJson["Attributes"]["MessageRetentionPeriod"], "7200");
    }

    
    Y_UNIT_TEST_F(TestSendMessageBatch, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());

        auto json = CreateQueue({
            {"QueueName", "ExampleQueueName.fifo"},
            {"Attributes", NJson::TJsonMap{
                {"FifoQueue", "true"},
                {"ContentBasedDeduplication", "true"}
            }}
        });
        auto queueUrl = GetByPath<TString>(json, "QueueUrl");

        json = SendMessageBatch({
            {"QueueUrl", queueUrl},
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
                NJson::TJsonMap{{"Id", "Id-2"}, {"MessageBody", "MessageBody-2"}},
            }}
        });

        UNIT_ASSERT(json["Successful"].GetArray().size() == 2);
        auto succesful0 = json["Successful"][0];
        UNIT_ASSERT(succesful0["Id"] == "Id-0");
        UNIT_ASSERT(!GetByPath<TString>(succesful0, "MD5OfMessageAttributes").empty());
        UNIT_ASSERT(!GetByPath<TString>(succesful0, "MD5OfMessageBody").empty());
        UNIT_ASSERT(!GetByPath<TString>(succesful0, "MessageId").empty());

        UNIT_ASSERT(json["Successful"][1]["Id"] == "Id-1");

        UNIT_ASSERT(json["Failed"].GetArray().size() == 1);
    }

    
    Y_UNIT_TEST_F(TestDeleteMessageBatch, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());

        DeleteMessageBatch({}, 400);

        auto json = CreateQueue({{"QueueName", "ExampleQueueName"}});
        auto queueUrl = GetByPath<TString>(json, "QueueUrl");

        DeleteMessageBatch({
            {"QueueUrl", queueUrl}
        }, 400);

        DeleteMessageBatch({
            {"QueueUrl", queueUrl},
            {"Entries", {}}
        }, 400);

        DeleteMessageBatch({
            {"QueueUrl", queueUrl},
            {"Entries", NJson::TJsonArray{}}
        }, 400);

        DeleteMessageBatch({
            {"QueueUrl", queueUrl},
            {"Entries", NJson::TJsonMap{}}
        }, 400);

        DeleteMessageBatch({
            {"QueueUrl", queueUrl},
            {"Entries", {""}}
        }, 400);

        json = SendMessageBatch({
            {"QueueUrl", queueUrl},
            {"Entries", NJson::TJsonArray{
                NJson::TJsonMap{{"Id", "Id-0"}, {"MessageBody", "MessageBody-0"}, {"MessageDeduplicationId", "MessageDeduplicationId-0"}},
                NJson::TJsonMap{{"Id", "Id-1"}, {"MessageBody", "MessageBody-1"}, {"MessageDeduplicationId", "MessageDeduplicationId-1"}}
            }}
        });
        UNIT_ASSERT(json["Successful"].GetArray().size() == 2);

        TVector<NJson::TJsonValue> messages;
        for (int i = 0; i < 20; ++i) {
            auto json = ReceiveMessage({{"QueueUrl", queueUrl}, {"WaitTimeSeconds", 20}});
            if (!json.GetMapSafe().empty()) {
                for (auto& m : json["Messages"].GetArray()) {
                    messages.push_back(m);
                }
            }
            if (messages.size() >= 2) {
                break;
            }
        }

        UNIT_ASSERT_VALUES_EQUAL(messages.size(), 2);

        auto receiptHandle0 = messages[0]["ReceiptHandle"].GetString();
        UNIT_ASSERT(!receiptHandle0.empty());
        auto receiptHandle1 = messages[1]["ReceiptHandle"].GetString();
        UNIT_ASSERT(!receiptHandle1.empty());

        json = DeleteMessageBatch({
            {"QueueUrl", queueUrl},
            {"Entries", NJson::TJsonArray{
                NJson::TJsonMap{{"Id", "Id-0"}, {"ReceiptHandle", receiptHandle0}},
                NJson::TJsonMap{{"Id", "Id-1"}, {"ReceiptHandle", receiptHandle1}}
            }}
        });

        UNIT_ASSERT_VALUES_EQUAL(json["Successful"].GetArray().size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(json["Successful"][0]["Id"], "Id-0");
        UNIT_ASSERT_VALUES_EQUAL(json["Successful"][1]["Id"], "Id-1");

        {
            NYdb::TDriver driver(CreateDriver(KikimrGrpcPort));
            NYdb::NTopic::TTopicClient topicClient(driver);

            NYdb::NTopic::TDescribeConsumerSettings settings;
            settings.IncludeStats(true);
            auto describe = topicClient.DescribeConsumer("/Root/SQS/cloud4/000000000000000101v0/v2/streamImpl", "ydb-sqs-consumer", settings).GetValueSync();
            UNIT_ASSERT_C(describe.IsSuccess(), describe.GetIssues().ToString());

            UNIT_ASSERT_VALUES_EQUAL(describe.GetConsumerDescription().GetPartitions().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(describe.GetConsumerDescription().GetPartitions()[0].GetPartitionStats()->GetEndOffset(), 2);
            UNIT_ASSERT_VALUES_EQUAL(describe.GetConsumerDescription().GetPartitions()[0].GetPartitionConsumerStats()->GetCommittedOffset(), 2);
        }

        json = ReceiveMessage({{"QueueUrl", queueUrl}});

        UNIT_ASSERT_VALUES_EQUAL(json["Messages"].GetArray().size(), 0);

        json = DeleteMessageBatch({
            {"QueueUrl", queueUrl},
            {"Entries", NJson::TJsonArray{
                NJson::TJsonMap{{"Id", "Id-0"}, {"ReceiptHandle", receiptHandle0}},
                NJson::TJsonMap{{"Id", "Id-1"}, {"ReceiptHandle", receiptHandle1}}
            }}
        });
        // SQS treats a repeated delete of the same receipt as success.
        UNIT_ASSERT_VALUES_EQUAL_C(json["Successful"].GetArray().size(), 2, json.GetStringRobust());
        UNIT_ASSERT_VALUES_EQUAL(json["Successful"][0]["Id"], "Id-0");
        UNIT_ASSERT_VALUES_EQUAL(json["Successful"][1]["Id"], "Id-1");

    }

    
    Y_UNIT_TEST_F(TestListDeadLetterSourceQueues, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());
        auto createQueueReq = CreateSqsCreateQueueRequest();
        auto res = SendHttpRequest("/Root", "AmazonSQS.CreateQueue", std::move(createQueueReq), FormAuthorizationStr("ru-central1"));
        UNIT_ASSERT_VALUES_EQUAL(res.HttpCode, 200);
        NJson::TJsonValue json;
        UNIT_ASSERT(NJson::ReadJsonTree(res.Body, &json));

        TString resultQueueUrl = GetByPath<TString>(json, "QueueUrl");

        auto createDlqReq = CreateSqsCreateQueueRequest();
        createQueueReq["QueueName"] = "DlqName";
        res = SendHttpRequest("/Root", "AmazonSQS.CreateQueue", std::move(createQueueReq), FormAuthorizationStr("ru-central1"));
        UNIT_ASSERT_VALUES_EQUAL(res.HttpCode, 200);
        UNIT_ASSERT(NJson::ReadJsonTree(res.Body, &json));

        TString dlqUrl = GetByPath<TString>(json, "QueueUrl");

        NJson::TJsonValue getQueueAttributes;
        getQueueAttributes["QueueUrl"] = dlqUrl;
        NJson::TJsonArray attributeNames = {"QueueArn"};
        getQueueAttributes["AttributeNames"] = attributeNames;
        res = SendHttpRequest("/Root", "AmazonSQS.GetQueueAttributes", std::move(getQueueAttributes), FormAuthorizationStr("ru-central1"));
        UNIT_ASSERT_VALUES_EQUAL(res.HttpCode, 200);
        UNIT_ASSERT(NJson::ReadJsonTree(res.Body, &json));

        TString dlqArn = GetByPath<TString>(json["Attributes"], "QueueArn");

        NJson::TJsonValue setQueueAttributes;
        setQueueAttributes["QueueUrl"] = resultQueueUrl;
        NJson::TJsonValue attributes = {};
        auto redrivePolicy = TStringBuilder()
            << "{\"deadLetterTargetArn\" : \"" << dlqArn << "\", \"maxReceiveCount\" : 100}";
        attributes["RedrivePolicy"] = redrivePolicy;
        setQueueAttributes["Attributes"] = attributes;

        res = SendHttpRequest("/Root", "AmazonSQS.SetQueueAttributes", std::move(setQueueAttributes), FormAuthorizationStr("ru-central1"));
        UNIT_ASSERT_VALUES_EQUAL(res.HttpCode, 200);

        NJson::TJsonValue listDeadLetterSourceQueues;
        listDeadLetterSourceQueues["QueueUrl"] = dlqUrl;
        res = SendHttpRequest("/Root", "AmazonSQS.ListDeadLetterSourceQueues", std::move(listDeadLetterSourceQueues), FormAuthorizationStr("ru-central1"));
        UNIT_ASSERT_VALUES_EQUAL(res.HttpCode, 200);
        UNIT_ASSERT(NJson::ReadJsonTree(res.Body, &json));
        UNIT_ASSERT_VALUES_EQUAL(json["QueueUrls"][0], resultQueueUrl);
    }

    Y_UNIT_TEST_F(TestChangeMessageVisibility, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());

        ChangeMessageVisibility({}, 400);
        ChangeMessageVisibility({
            {"QueueUrl", "unknown-url"},
            {"ReceiptHandle", "unknown-receipt-handle"},
            {"VisibilityTimeout", 1}
        }, 400);

        auto json = CreateQueue({{"QueueName", "ExampleQueueName"}});
        auto queueUrl = GetByPath<TString>(json, "QueueUrl");

        ChangeMessageVisibility({
            {"QueueUrl", queueUrl},
            {"VisibilityTimeout", 1}
        }, 400);

        ChangeMessageVisibility({
            {"QueueUrl", queueUrl},
            {"ReceiptHandle", "unknown-receipt-handle"},
        }, 400);

        ChangeMessageVisibility({
            {"QueueUrl", queueUrl},
            {"ReceiptHandle", "unknown-receipt-handle"},
            {"VisibilityTimeout", 1}
        }, 400);

        auto body = "MessageBody-0";
        SendMessage({{"QueueUrl", queueUrl}, {"MessageBody", body}});

        json = ReceiveMessage({{"QueueUrl", queueUrl}, {"WaitTimeSeconds", 20}});
        auto receiptHandle = json["Messages"][0]["ReceiptHandle"].GetString();
        UNIT_ASSERT(!receiptHandle.empty());

        ChangeMessageVisibility({
            {"QueueUrl", queueUrl},
            {"ReceiptHandle", receiptHandle},
            {"VisibilityTimeout", 1}
        });

        WaitQueueAttributes(queueUrl, 10, [](NJson::TJsonMap json) {
            return json["Attributes"]["ApproximateNumberOfMessages"] == "1" && json["Attributes"]["ApproximateNumberOfMessagesNotVisible"] == "0";
        });

        //ChangeMessageVisibility({
        //    {"QueueUrl", queueUrl},
        //    {"ReceiptHandle", receiptHandle},
        //    {"VisibilityTimeout", 1}
        //}, 400);
    }

    
    Y_UNIT_TEST_F(TestChangeMessageVisibilityBatch, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());

        auto json = CreateQueue({{"QueueName", "ExampleQueueName"}});
        auto queueUrl = GetByPath<TString>(json, "QueueUrl");

        json = SendMessageBatch({
            {"QueueUrl", queueUrl},
            {"Entries", NJson::TJsonArray{
                NJson::TJsonMap{{"Id", "Id-0"}, {"MessageBody", "MessageBody-0"}, {"MessageDeduplicationId", "MessageDeduplicationId-0"}},
                NJson::TJsonMap{{"Id", "Id-1"}, {"MessageBody", "MessageBody-1"}, {"MessageDeduplicationId", "MessageDeduplicationId-1"}}
            }}
        });
        UNIT_ASSERT(json["Successful"].GetArray().size() == 2);

        TVector<NJson::TJsonValue> messages;
        for (int i = 0; i < 20; ++i) {
            auto json = ReceiveMessage({{"QueueUrl", queueUrl}, {"WaitTimeSeconds", 20}});
            if (!json.GetMapSafe().empty()) {
                for (auto& m : json["Messages"].GetArray()) {
                    messages.push_back(m);
                }
            }
            if (messages.size() >= 2) {
                break;
            }
        }

        UNIT_ASSERT_VALUES_EQUAL(messages.size(), 2);

        auto receiptHandle0 = messages[0]["ReceiptHandle"].GetString();
        UNIT_ASSERT(!receiptHandle0.empty());
        auto receiptHandle1 = messages[1]["ReceiptHandle"].GetString();
        UNIT_ASSERT(!receiptHandle1.empty());

        ChangeMessageVisibilityBatch({
            {"QueueUrl", queueUrl},
        }, 400);

        ChangeMessageVisibilityBatch({
            {"QueueUrl", queueUrl},
            {"Entries", ""}
        }, 400);

        json = ChangeMessageVisibilityBatch({
            {"QueueUrl", queueUrl},
            {"Entries", NJson::TJsonArray{}}
        }, 400);
        UNIT_ASSERT_VALUES_EQUAL(json["__type"].GetString(), "AWS.SimpleQueueService.EmptyBatchRequest");

        json = ChangeMessageVisibilityBatch({
            {"QueueUrl", queueUrl},
            {"Entries", NJson::TJsonArray{
                NJson::TJsonMap{{"Id", "Id-0"}, {"ReceiptHandle", "CgNtZzEQAhojZmIzMGE1M2YtZjZkN2VjMTgtNTEwY2UwMGUtZTc2NjE2MWQg4uql3acyKAA"}, {"VisibilityTimeout", 1}}
            }}
        });


        ChangeMessageVisibilityBatch({
            {"QueueUrl", queueUrl},
            {"Entries", NJson::TJsonArray{
                NJson::TJsonMap{{"Id", "Id-0"}, {"ReceiptHandle", 0}}
            }}
        }, 400);

        ChangeMessageVisibilityBatch({
            {"QueueUrl", queueUrl},
            {"Entries", NJson::TJsonArray{
                NJson::TJsonMap{{"Id", "Id-0"}, {"ReceiptHandle", receiptHandle0}}
            }}
        });

        ChangeMessageVisibilityBatch({
            {"QueueUrl", queueUrl},
            {"Entries", NJson::TJsonArray{
                NJson::TJsonMap{{"Id", "Id-0"}, {"VisibilityTimeout", 1}}
            }}
        });

        json = ChangeMessageVisibilityBatch({
            {"QueueUrl", queueUrl},
            {"Entries", NJson::TJsonArray{
                NJson::TJsonMap{{"Id", "Id-0"}, {"ReceiptHandle", receiptHandle0}, {"VisibilityTimeout", 1}}
            }}
        });
        UNIT_ASSERT_VALUES_EQUAL(json["Successful"].GetArray().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(json["Successful"][0]["Id"], "Id-0");

        json = ChangeMessageVisibilityBatch({
            {"QueueUrl", queueUrl},
            {"Entries", NJson::TJsonArray{
                NJson::TJsonMap{{"Id", "Id-0"}, {"ReceiptHandle", receiptHandle0}, {"VisibilityTimeout", 1}},
                NJson::TJsonMap{{"Id", "Id-1"}, {"ReceiptHandle", receiptHandle1}, {"VisibilityTimeout", 2}}
            }}
        });
        UNIT_ASSERT_VALUES_EQUAL(json["Successful"].GetArray().size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(json["Successful"][0]["Id"], "Id-0");
        UNIT_ASSERT_VALUES_EQUAL(json["Successful"][1]["Id"], "Id-1");
    }

    
    Y_UNIT_TEST_F(TestListQueueTags, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());
        auto queues = TVector{
            CreateQueue({{"QueueName", "ExampleQueueName"}}),
            CreateQueue({{"QueueName", "ExampleQueueName.fifo"}, {"Attributes", NJson::TJsonMap{{"FifoQueue", "true"}}}}),
        };
        for (const auto& q : queues) {
            auto queueUrl = GetByPath<TString>(q, "QueueUrl");
            auto response = ListQueueTags({{"QueueUrl", queueUrl}});
            UNIT_ASSERT_VALUES_EQUAL(response.GetMapSafe().size(), 0);
        }
    }

    Y_UNIT_TEST_F(TestTagQueue, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());
        using NJson::TJsonMap;
        using NJson::TJsonArray;
        auto queues = TVector{
            CreateQueue({{"QueueName", "ExampleQueueName"}}),
            CreateQueue({{"QueueName", "ExampleQueueName.fifo"}, {"Attributes", TJsonMap{{"FifoQueue", "true"}}}}),
        };
        for (const auto& q : queues) {
            auto queueUrl = GetByPath<TString>(q, "QueueUrl");

            {
                // Check that we can update a value of an existing tag.

                auto key = TString("key");

                TagQueue({{"QueueUrl", queueUrl}, {"Tags", TJsonMap{{key, "x"}}}});
                auto json = ListQueueTags({{"QueueUrl", queueUrl}});
                UNIT_ASSERT((json["Tags"] == TJsonMap{{key, "x"}}));

                TagQueue({{"QueueUrl", queueUrl}, {"Tags", TJsonMap{{key, "y"}}}});
                json = ListQueueTags({{"QueueUrl", queueUrl}});
                UNIT_ASSERT((json["Tags"] == TJsonMap{{key, "y"}}));

                UntagQueue({{"QueueUrl", queueUrl}, {"TagKeys", TJsonArray{key}}});
            }

            {
                // Multiple tags per query.

                auto setTags = TJsonMap{
                    {"key1", "value1"},
                    {"key2", "value2"},
                };
                TagQueue({{"QueueUrl", queueUrl}, {"Tags", setTags}});
                auto json = ListQueueTags({{"QueueUrl", queueUrl}});

                UNIT_ASSERT_VALUES_EQUAL(json.GetMapSafe().size(), 1);
                UNIT_ASSERT(json["Tags"] == setTags);
            }

            {
                // Existing tags should not be lost after the next query.

                TagQueue({{"QueueUrl", queueUrl}, {"Tags", TJsonMap{
                    {"key3", "value3"},
                }}});
                auto json = ListQueueTags({{"QueueUrl", queueUrl}});

                UNIT_ASSERT_VALUES_EQUAL(json.GetMapSafe().size(), 1);
                UNIT_ASSERT((json["Tags"] == TJsonMap{
                    {"key1", "value1"},
                    {"key2", "value2"},
                    {"key3", "value3"},
                }));
            }
        }
    }

    Y_UNIT_TEST_F(TestUntagQueue, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());
        auto queues = TVector{
            CreateQueue({{"QueueName", "ExampleQueueName"}}),
            CreateQueue({{"QueueName", "ExampleQueueName.fifo"}, {"Attributes", NJson::TJsonMap{{"FifoQueue", "true"}}}}),
        };
        for (const auto& q : queues) {
            auto queueUrl = GetByPath<TString>(q, "QueueUrl");

            UntagQueue({{"QueueUrl", queueUrl}, {"TagKeys", NJson::TJsonArray{"key0"}}});

            auto setTags = NJson::TJsonMap{
                {"key1", "value1"},
                {"key2", "value2"},
                {"key3", "value3"},
            };
            TagQueue({{"QueueUrl", queueUrl}, {"Tags", setTags}});

            auto json = ListQueueTags({{"QueueUrl", queueUrl}});
            UNIT_ASSERT(json["Tags"] == setTags);

            UntagQueue({{"QueueUrl", queueUrl}, {"TagKeys", NJson::TJsonArray{"key1"}}});
            json = ListQueueTags({{"QueueUrl", queueUrl}});
            UNIT_ASSERT((json["Tags"] == NJson::TJsonMap{
                {"key2", "value2"},
                {"key3", "value3"},
            }));

            UntagQueue({{"QueueUrl", queueUrl}, {"TagKeys", NJson::TJsonArray{"key1", "key2", "key3"}}});
            json = ListQueueTags({{"QueueUrl", queueUrl}});
            UNIT_ASSERT(json.GetMapSafe().empty());
        }
    }

    Y_UNIT_TEST_F(TestTagQueueMultipleQueriesInflight, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());
        // Without additional checks, a Tag/UntagQueue queries may overwrite
        // changes made by a different query run in parallel.
        // Current behavior: if there was a conflicting query, return 500 error.
        // This test either stops after an internal error, or completes successfully,
        // and the queue does not have any tags.

        auto queues = TVector{
            CreateQueue({{"QueueName", "ExampleQueueName"}}),
            CreateQueue({{"QueueName", "ExampleQueueName.fifo"}, {"Attributes", NJson::TJsonMap{{"FifoQueue", "true"}}}}),
        };
        for (const auto& q : queues) {
            auto queueUrl = GetByPath<TString>(q, "QueueUrl");

            std::atomic<bool> stop = false;
            {
                // Additional scope to wait for the async results before running ListQueueTags query.
                TVector<std::future<void>> asyncResults;
                for (size_t i = 0; i < NKikimr::NSQS::TLimits::MaxTagCount; ++i) {
                    asyncResults.emplace_back(std::async(std::launch::async, [&, i]() {
                        auto key = TStringBuilder() << "k" << i;
                        for (size_t j = 0; j < 20 && !stop; ++j) {
                            auto json = TagQueue({{"QueueUrl", queueUrl}, {"Tags", NJson::TJsonMap{{key, "v"}}}}, 0);
                            auto map = json.GetMapSafe();
                            if (!map.empty() && map["__type"] == "InternalFailure") {
                                stop = true;
                            }

                            json = UntagQueue({{"QueueUrl", queueUrl}, {"TagKeys", NJson::TJsonArray{key}}}, 0);
                            map = json.GetMapSafe();
                            if (!map.empty() && map["__type"] == "InternalFailure") {
                                stop = true;
                            }
                        }
                    }));
                }
            }

            auto json = ListQueueTags({{"QueueUrl", queueUrl}});
            UNIT_ASSERT(stop || json.GetMapSafe().empty());
        }
    }

    Y_UNIT_TEST_F(TestMoveMessagesToDLQ, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());

        auto json1 = CreateQueue({{"QueueName", "queue-1.fifo"}, {"Attributes", NJson::TJsonMap{{"FifoQueue", "true"}}}});
        auto attributes1 = GetQueueAttributes({
            {"QueueUrl", GetByPath<TString>(json1, "QueueUrl")},
            {"AttributeNames", NJson::TJsonArray{"QueueArn"}}
        });
        auto queueArn1 = GetByPath<TString>(attributes1, "Attributes.QueueArn");

        auto queueName = "ExampleQueueName.fifo";
        auto json = CreateQueue({
            {"QueueName", queueName},
            {"Attributes", NJson::TJsonMap{
                {"FifoQueue", "true"},
                {"ReceiveMessageWaitTimeSeconds", "3"},
                {"VisibilityTimeout", "1"},

                {"RedrivePolicy", TStringBuilder() << "{\"deadLetterTargetArn\":\"" << queueArn1 << "\", \"maxReceiveCount\": 1}"},
            }}
        });

        TString resultQueueUrl = GetByPath<TString>(json, "QueueUrl");

        SendMessage({
            {"QueueUrl", resultQueueUrl},
            {"MessageBody", "MessageBody-0"},
            {"MessageGroupId", "MessageGroupId-0"},
            {"MessageDeduplicationId", "MessageDeduplicationId-0"}
        });
        {
            auto json = ReceiveMessage({
                {"QueueUrl", resultQueueUrl},
                {"WaitTimeSeconds", 1},
                {"VisibilityTimeout", 1}
            });
            UNIT_ASSERT_VALUES_EQUAL(json["Messages"][0]["Body"], "MessageBody-0");
        }

        {
            // Reading from DLQ queue should return the message.
            auto json = ReceiveMessage({
                {"QueueUrl", GetByPath<TString>(json1, "QueueUrl")},
                {"WaitTimeSeconds", 10}
            });
            UNIT_ASSERT_VALUES_EQUAL(json["Messages"][0]["Body"], "MessageBody-0");
        }
    }

    
    

    
    Y_UNIT_TEST_F(TestMigrationFinished_FifoSendReceiveDelete, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());

        const TString queueName = "FinishedFifoQueue.fifo";
        auto json = CreateQueue({
            {"QueueName", queueName},
            {"Attributes", NJson::TJsonMap{
                {"FifoQueue", "true"},
                {"ReceiveMessageWaitTimeSeconds", "1"},
                {"VisibilityTimeout", "30"},
            }}
        });
        const TString queueUrl = GetByPath<TString>(json, "QueueUrl");

        auto send = SendMessage({
            {"QueueUrl", queueUrl},
            {"MessageBody", "FinishedBody-0"},
            {"MessageGroupId", "group-0"},
            {"MessageDeduplicationId", "dedup-0"},
        });
        const TString messageId = GetByPath<TString>(send, "MessageId");
        UNIT_ASSERT(!messageId.empty());

        auto message = ReceiveOneMessage(*this, queueUrl, 5);
        UNIT_ASSERT_VALUES_EQUAL(message["Body"], "FinishedBody-0");
        UNIT_ASSERT_VALUES_EQUAL(message["MessageId"], messageId);

        DeleteMessage({
            {"QueueUrl", queueUrl},
            {"ReceiptHandle", message["ReceiptHandle"]},
        });

        json = ReceiveMessage({
            {"QueueUrl", queueUrl},
            {"WaitTimeSeconds", 1},
            {"VisibilityTimeout", 1},
        });
        UNIT_ASSERT_VALUES_EQUAL_C(
            json["Messages"].GetType(),
            NJson::EJsonValueType::JSON_UNDEFINED,
            json.GetStringRobust());
    }

    Y_UNIT_TEST_F(TestMigrationFinished_PurgeAndApproximateAttributes, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());

        const TString queueName = "FinishedPurgeQueue";
        auto json = CreateQueue({{"QueueName", queueName}});
        const TString queueUrl = GetByPath<TString>(json, "QueueUrl");

        SendMessage({{"QueueUrl", queueUrl}, {"MessageBody", "purge-body-0"}});
        SendMessage({{"QueueUrl", queueUrl}, {"MessageBody", "purge-body-1"}});

        WaitQueueAttributes(queueUrl, 20, [](NJson::TJsonMap attrs) {
            return attrs["Attributes"]["ApproximateNumberOfMessages"] == "2";
        });

        // Lock one message so ApproximateNumberOfMessagesNotVisible becomes non-zero.
        ReceiveMessage({
            {"QueueUrl", queueUrl},
            {"WaitTimeSeconds", 1},
            {"VisibilityTimeout", 43000},
            {"MaxNumberOfMessages", 1},
        });

        WaitQueueAttributes(queueUrl, 20, [](NJson::TJsonMap attrs) {
            return attrs["Attributes"]["ApproximateNumberOfMessages"] == "2"
                && attrs["Attributes"]["ApproximateNumberOfMessagesNotVisible"] == "1";
        });

        PurgeQueue({{"QueueUrl", queueUrl}});

        WaitQueueAttributes(queueUrl, 20, [](NJson::TJsonMap attrs) {
            return attrs["Attributes"]["ApproximateNumberOfMessages"] == "0"
                && attrs["Attributes"]["ApproximateNumberOfMessagesNotVisible"] == "0";
        });
    }

    
    
    TString MakeReceiptForMissingPartition(const TString& receiptHandle) {
        auto receipt = NKikimr::NSQS::DecodeReceiptHandle(receiptHandle);
        UNIT_ASSERT(receipt.GetSource() == NKikimr::NSQS::TReceipt::Topic);
        receipt.SetShard(1000);
        return NKikimr::NSQS::EncodeReceiptHandle(receipt);
    }

    Y_UNIT_TEST_F(TestChangeMessageVisibilityBatch_TopicReceiptsKeepEntryOrder, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());

        auto json = CreateQueue({{"QueueName", "TopicVisibilityBatchOrder"}});
        const TString queueUrl = GetByPath<TString>(json, "QueueUrl");
        SendMessage({{"QueueUrl", queueUrl}, {"MessageBody", "body"}});

        const auto message = ReceiveOneMessage(*this, queueUrl, 5);
        const TString missingReceiptHandle = MakeReceiptForMissingPartition(message["ReceiptHandle"].GetString());

        // Statuses come back grouped by partition, so both entry orders are checked.
        for (const bool validFirst : {true, false}) {
            const NJson::TJsonMap valid{
                {"Id", "valid"},
                {"ReceiptHandle", message["ReceiptHandle"]},
                {"VisibilityTimeout", 60},
            };
            const NJson::TJsonMap missing{
                {"Id", "missing"},
                {"ReceiptHandle", missingReceiptHandle},
                {"VisibilityTimeout", 60},
            };
            NJson::TJsonArray entries;
            entries.AppendValue(validFirst ? valid : missing);
            entries.AppendValue(validFirst ? missing : valid);

            json = ChangeMessageVisibilityBatch({{"QueueUrl", queueUrl}, {"Entries", entries}});
            UNIT_ASSERT_VALUES_EQUAL_C(json["Successful"].GetArray().size(), 1, json.GetStringRobust());
            UNIT_ASSERT_VALUES_EQUAL_C(json["Successful"][0]["Id"], "valid", json.GetStringRobust());
            UNIT_ASSERT_VALUES_EQUAL_C(json["Failed"].GetArray().size(), 1, json.GetStringRobust());
            UNIT_ASSERT_VALUES_EQUAL_C(json["Failed"][0]["Id"], "missing", json.GetStringRobust());
        }
    }

    Y_UNIT_TEST_F(TestDeleteMessageBatch_TopicReceiptsKeepEntryOrder, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());

        auto json = CreateQueue({{"QueueName", "TopicDeleteBatchOrder"}});
        const TString queueUrl = GetByPath<TString>(json, "QueueUrl");
        SendMessage({{"QueueUrl", queueUrl}, {"MessageBody", "body"}});

        const auto message = ReceiveOneMessage(*this, queueUrl, 5);
        const TString missingReceiptHandle = MakeReceiptForMissingPartition(message["ReceiptHandle"].GetString());

        // Statuses come back grouped by partition, so both entry orders are checked.
        // The second round deletes an already deleted message, which SQS reports as success.
        for (const bool validFirst : {true, false}) {
            const NJson::TJsonMap valid{{"Id", "valid"}, {"ReceiptHandle", message["ReceiptHandle"]}};
            const NJson::TJsonMap missing{{"Id", "missing"}, {"ReceiptHandle", missingReceiptHandle}};
            NJson::TJsonArray entries;
            entries.AppendValue(validFirst ? valid : missing);
            entries.AppendValue(validFirst ? missing : valid);

            json = DeleteMessageBatch({{"QueueUrl", queueUrl}, {"Entries", entries}});
            UNIT_ASSERT_VALUES_EQUAL_C(json["Successful"].GetArray().size(), 1, json.GetStringRobust());
            UNIT_ASSERT_VALUES_EQUAL_C(json["Successful"][0]["Id"], "valid", json.GetStringRobust());
            UNIT_ASSERT_VALUES_EQUAL_C(json["Failed"].GetArray().size(), 1, json.GetStringRobust());
            UNIT_ASSERT_VALUES_EQUAL_C(json["Failed"][0]["Id"], "missing", json.GetStringRobust());
        }
    }

    
    
    Y_UNIT_TEST_F(TestTopicMissing_ReceivePurgeGetAttributes_DoNotLeakPath, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());

        const TString queueName = "MissingTopicQueue";
        auto json = CreateQueue({{"QueueName", queueName}});
        const TString queueUrl = GetByPath<TString>(json, "QueueUrl");

        // Ensure topic exists before dropping it.
        DescribeMigrationTopicByQueueUrl(*this, queueUrl, queueName);
        const TString topicPath = DropMigrationTopic(*this, queueUrl, queueName);

        auto receive = ReceiveMessage({
            {"QueueUrl", queueUrl},
            {"WaitTimeSeconds", 1},
            {"VisibilityTimeout", 1},
        }, 400);
        UNIT_ASSERT_VALUES_EQUAL(
            GetByPath<TString>(receive, "__type"),
            "AWS.SimpleQueueService.NonExistentQueue");
        AssertErrorDoesNotLeakTopicPath(receive, topicPath);

        auto purge = PurgeQueue({{"QueueUrl", queueUrl}}, 400);
        UNIT_ASSERT_VALUES_EQUAL(
            GetByPath<TString>(purge, "__type"),
            "AWS.SimpleQueueService.NonExistentQueue");
        AssertErrorDoesNotLeakTopicPath(purge, topicPath);

        auto attrs = GetQueueAttributes({
            {"QueueUrl", queueUrl},
            {"AttributeNames", NJson::TJsonArray{
                "ApproximateNumberOfMessages",
                "ApproximateNumberOfMessagesNotVisible",
            }},
        }, 400);
        UNIT_ASSERT_VALUES_EQUAL(
            GetByPath<TString>(attrs, "__type"),
            "AWS.SimpleQueueService.NonExistentQueue");
        AssertErrorDoesNotLeakTopicPath(attrs, topicPath);
    }

    
    
    
    
    
    
    
    
    Y_UNIT_TEST_F(TestMigrationFinished_TablesFormat0_SendReceiveDelete, THttpProxyTestMock) {
        PrepareMigrationFinishedTablesFormat0(*this);

        const TString queueName = "FinishedFmt0Fifo.fifo";
        auto json = CreateQueue({
            {"QueueName", queueName},
            {"Attributes", NJson::TJsonMap{
                {"FifoQueue", "true"},
                {"ReceiveMessageWaitTimeSeconds", "1"},
                {"VisibilityTimeout", "30"},
            }},
        });
        const TString queueUrl = GetByPath<TString>(json, "QueueUrl");
        AssertPerQueueTablesFormat0Layout(*this, queueUrl, queueName);

        auto send = SendMessage({
            {"QueueUrl", queueUrl},
            {"MessageBody", "finished-fmt0-body"},
            {"MessageGroupId", "group-0"},
            {"MessageDeduplicationId", "dedup-0"},
        });
        const TString messageId = GetByPath<TString>(send, "MessageId");
        UNIT_ASSERT(!messageId.empty());

        auto message = ReceiveOneMessage(*this, queueUrl, 5);
        UNIT_ASSERT_VALUES_EQUAL(message["Body"], "finished-fmt0-body");
        UNIT_ASSERT_VALUES_EQUAL(message["MessageId"], messageId);

        DeleteMessage({
            {"QueueUrl", queueUrl},
            {"ReceiptHandle", message["ReceiptHandle"]},
        });
        json = ReceiveMessage({
            {"QueueUrl", queueUrl},
            {"WaitTimeSeconds", 1},
            {"VisibilityTimeout", 1},
        });
        UNIT_ASSERT_VALUES_EQUAL_C(
            json["Messages"].GetType(),
            NJson::EJsonValueType::JSON_UNDEFINED,
            json.GetStringRobust());
    }

    Y_UNIT_TEST_F(TestMigrationFinished_TablesFormat0_PurgeAndApproximateAttributes, THttpProxyTestMock) {
        PrepareMigrationFinishedTablesFormat0(*this);

        const TString queueName = "FinishedFmt0Purge";
        auto json = CreateQueue({{"QueueName", queueName}});
        const TString queueUrl = GetByPath<TString>(json, "QueueUrl");
        AssertPerQueueTablesFormat0Layout(*this, queueUrl, queueName);

        SendMessage({{"QueueUrl", queueUrl}, {"MessageBody", "purge-fmt0-0"}});
        SendMessage({{"QueueUrl", queueUrl}, {"MessageBody", "purge-fmt0-1"}});
        WaitQueueAttributes(queueUrl, 20, [](NJson::TJsonMap attrs) {
            return attrs["Attributes"]["ApproximateNumberOfMessages"] == "2";
        });

        ReceiveMessage({
            {"QueueUrl", queueUrl},
            {"WaitTimeSeconds", 1},
            {"VisibilityTimeout", 43000},
            {"MaxNumberOfMessages", 1},
        });
        WaitQueueAttributes(queueUrl, 20, [](NJson::TJsonMap attrs) {
            return attrs["Attributes"]["ApproximateNumberOfMessages"] == "2"
                && attrs["Attributes"]["ApproximateNumberOfMessagesNotVisible"] == "1";
        });

        PurgeQueue({{"QueueUrl", queueUrl}});
        WaitQueueAttributes(queueUrl, 20, [](NJson::TJsonMap attrs) {
            return attrs["Attributes"]["ApproximateNumberOfMessages"] == "0"
                && attrs["Attributes"]["ApproximateNumberOfMessagesNotVisible"] == "0";
        });
    }

    
    
    
    
    
    
    
    
    Y_UNIT_TEST_F(TestMigrationFinished_TablesFormat1_MessagingApis, THttpProxyTestMock) {
        PrepareConfigs(KikimrServer.Get());

        const TString stdName = "FinishedFmt1Std";
        const TString fifoName = "FinishedFmt1Fifo.fifo";
        auto stdUrl = GetByPath<TString>(CreateQueue({{"QueueName", stdName}}), "QueueUrl");
        auto fifoUrl = GetByPath<TString>(CreateQueue({
            {"QueueName", fifoName},
            {"Attributes", NJson::TJsonMap{
                {"FifoQueue", "true"},
                {"ReceiveMessageWaitTimeSeconds", "1"},
                {"VisibilityTimeout", "30"},
            }},
        }), "QueueUrl");

        SendMessage({{"QueueUrl", stdUrl}, {"MessageBody", "fin-std"}});
        auto stdMessage = ReceiveUntilBody(*this, stdUrl, "fin-std");
        DeleteMessage({{"QueueUrl", stdUrl}, {"ReceiptHandle", stdMessage["ReceiptHandle"]}});

        SendMessage({
            {"QueueUrl", fifoUrl},
            {"MessageBody", "fin-fifo"},
            {"MessageGroupId", "g0"},
            {"MessageDeduplicationId", "d0"},
        });
        auto fifoMessage = ReceiveUntilBody(*this, fifoUrl, "fin-fifo");
        DeleteMessage({{"QueueUrl", fifoUrl}, {"ReceiptHandle", fifoMessage["ReceiptHandle"]}});

        SetQueueAttributes({
            {"QueueUrl", stdUrl},
            {"Attributes", NJson::TJsonMap{{"VisibilityTimeout", "42"}}},
        });
        WaitQueueAttributes(stdUrl, 10, [](NJson::TJsonMap attrs) {
            return attrs["Attributes"]["VisibilityTimeout"] == "42";
        });

        SendMessage({{"QueueUrl", stdUrl}, {"MessageBody", "fin-purge"}});
        WaitQueueAttributes(stdUrl, 20, [](NJson::TJsonMap attrs) {
            return attrs["Attributes"]["ApproximateNumberOfMessages"] == "1";
        });
        PurgeQueue({{"QueueUrl", stdUrl}});
        WaitQueueAttributes(stdUrl, 20, [](NJson::TJsonMap attrs) {
            return attrs["Attributes"]["ApproximateNumberOfMessages"] == "0";
        });
    }

    Y_UNIT_TEST_F(TestMigrationFinished_TablesFormat0_MessagingApis, THttpProxyTestMock) {
        PrepareMigrationFinishedTablesFormat0(*this);

        const TString stdName = "FinishedFmt0StdMsg";
        const TString fifoName = "FinishedFmt0FifoMsg.fifo";
        auto stdUrl = GetByPath<TString>(CreateQueue({{"QueueName", stdName}}), "QueueUrl");
        auto fifoUrl = GetByPath<TString>(CreateQueue({
            {"QueueName", fifoName},
            {"Attributes", NJson::TJsonMap{
                {"FifoQueue", "true"},
                {"ReceiveMessageWaitTimeSeconds", "1"},
                {"VisibilityTimeout", "30"},
            }},
        }), "QueueUrl");
        AssertPerQueueTablesFormat0Layout(*this, stdUrl, stdName);
        AssertPerQueueTablesFormat0Layout(*this, fifoUrl, fifoName);

        SendMessage({{"QueueUrl", stdUrl}, {"MessageBody", "fin0-std"}});
        auto stdMessage = ReceiveUntilBody(*this, stdUrl, "fin0-std");
        DeleteMessage({{"QueueUrl", stdUrl}, {"ReceiptHandle", stdMessage["ReceiptHandle"]}});

        SendMessage({
            {"QueueUrl", fifoUrl},
            {"MessageBody", "fin0-fifo"},
            {"MessageGroupId", "g0"},
            {"MessageDeduplicationId", "d0"},
        });
        auto fifoMessage = ReceiveUntilBody(*this, fifoUrl, "fin0-fifo");
        UNIT_ASSERT_VALUES_EQUAL(fifoMessage["Attributes"]["MessageGroupId"], "g0");
        DeleteMessage({{"QueueUrl", fifoUrl}, {"ReceiptHandle", fifoMessage["ReceiptHandle"]}});

        SendMessage({{"QueueUrl", stdUrl}, {"MessageBody", "fin0-purge"}});
        WaitQueueAttributes(stdUrl, 20, [](NJson::TJsonMap attrs) {
            return attrs["Attributes"]["ApproximateNumberOfMessages"] == "1";
        });
        PurgeQueue({{"QueueUrl", stdUrl}});
        WaitQueueAttributes(stdUrl, 20, [](NJson::TJsonMap attrs) {
            return attrs["Attributes"]["ApproximateNumberOfMessages"] == "0";
        });
    }

    
    
    
    Y_UNIT_TEST_F(NoBillingRecordsOnJsonApiAuthFailure, THttpProxyTestMockWithMetering) {
        PrepareConfigs(KikimrServer.Get());

        auto meteringLogFilePath = KikimrServer->ServerSettings->AppConfig->GetSqsConfig().GetMeteringLogFilePath();

        auto loadBillingRecords = [](const TString& filepath) -> TVector<NSc::TValue> {
            TString data = TFileInput(filepath).ReadAll();
            auto rawRecords = SplitString(data, "\n");
            TVector<NSc::TValue> records;
            for (auto& record : rawRecords) {
                records.push_back(NSc::TValue::FromJson(record));
            }
            return records;
        };

        // First, create a queue with valid auth to generate baseline billing records
        // Each successful SQS request generates 3 billing records (2 traffic + 1 request)
        auto json = CreateQueue({{"QueueName", "MeteringTestQueue"}});

        // Wait for metering flush interval to pass (flush interval is 100ms, wait 2 seconds to be safe)
        Sleep(TDuration::Seconds(2));
        TVector<NSc::TValue> records = loadBillingRecords(meteringLogFilePath);

        const size_t baselineRecordCount = records.size();

        // Disable authorization so that subsequent requests are sent without an
        // Authorization header (FormAuthorizationStr returns an empty string).
        DisableAuthorization();

        // Send a JSON API CreateQueue request without authorization header.
        // This triggers an IAM auth failure in TYmqHttpRequestActor::HandleYmqCloudAuthorizationResponse,
        // which sets IamAuthFailed_ = true, causing DoMetering() to skip billing record generation.
        // Auth failures are reported with HTTP code 400.
        CreateQueue({{"QueueName", "AuthFailQueue"}}, 400);

        // Wait for metering flush interval to pass (flush interval is 100ms, wait 2 seconds to be safe)
        Sleep(TDuration::Seconds(2));

        // Verify no additional billing records were generated for the failed auth request
        records = loadBillingRecords(meteringLogFilePath);
        UNIT_ASSERT_VALUES_EQUAL_C(records.size(), baselineRecordCount,
            "Auth failure should not generate billing records, but got "
            << records.size() << " records instead of " << baselineRecordCount);

        // Re-enable authorization and verify that metering resumes: a successful
        // request must again produce billing records (3 per request).
        EnableAuthorization();
        CreateQueue({{"QueueName", "AuthReenabledQueue"}});

        // Wait for metering flush interval to pass (flush interval is 100ms, wait 2 seconds to be safe)
        Sleep(TDuration::Seconds(2));
        const size_t expectedAfterReenable = baselineRecordCount + 3;
        records = loadBillingRecords(meteringLogFilePath);

        UNIT_ASSERT_VALUES_EQUAL_C(records.size(), expectedAfterReenable,
            "Metering should resume after authorization is re-enabled, but got "
            << records.size() << " records instead of " << expectedAfterReenable);
    }

    Y_UNIT_TEST_F(NoBillingRecordsOnXmlApiAuthFailure, THttpProxyTestMockWithMetering) {
        PrepareConfigs(KikimrServer.Get());

        auto meteringLogFilePath = KikimrServer->ServerSettings->AppConfig->GetSqsConfig().GetMeteringLogFilePath();

        auto loadBillingRecords = [](const TString& filepath) -> TVector<NSc::TValue> {
            TString data = TFileInput(filepath).ReadAll();
            auto rawRecords = SplitString(data, "\n");
            TVector<NSc::TValue> records;
            for (auto& record : rawRecords) {
                records.push_back(NSc::TValue::FromJson(record));
            }
            return records;
        };

        // First, create a queue with valid auth (via JSON API) to generate baseline billing records
        auto json = CreateQueue({{"QueueName", "MeteringTestQueue"}});

        // Wait for metering flush interval to pass (flush interval is 100ms, wait 2 seconds to be safe)
        Sleep(TDuration::Seconds(2));
        TVector<NSc::TValue> records = loadBillingRecords(meteringLogFilePath);

        const size_t baselineRecordCount = records.size();

        // Disable authorization so that subsequent requests are sent without an
        // Authorization header (FormAuthorizationStr returns an empty string).
        DisableAuthorization();

        // Send an XML API CreateQueue request without authorization header.
        // This triggers the XML API auth path (TCloudAuthRequestProxy) setting SkipMetering on the response due to auth non-successful.
        // Auth failures are reported with HTTP code 400 and an IncompleteSignature error.
        auto json2 = CreateQueueXml({{"QueueName", "XmlAuthFailQueue"}}, 400);
        UNIT_ASSERT_STRING_CONTAINS(GetByPath<TString>(json2, "__type"), "IncompleteSignature");

        // Wait for metering flush interval to pass
        Sleep(TDuration::Seconds(2));

        // Verify no additional billing records were generated for the failed auth request
        records = loadBillingRecords(meteringLogFilePath);
        UNIT_ASSERT_VALUES_EQUAL_C(records.size(), baselineRecordCount,
            "Auth failure on XML API should not generate billing records, but got "
            << records.size() << " records instead of " << baselineRecordCount);

        // Re-enable authorization and verify that metering resumes: a successful
        // XML API request must again produce billing records (3 per request).
        EnableAuthorization();
        CreateQueueXml({{"QueueName", "XmlAuthReenabledQueue"}});

        const size_t expectedAfterReenable = baselineRecordCount + 3;

        // Wait for metering flush interval to pass (flush interval is 100ms, wait 2 seconds to be safe)
        Sleep(TDuration::Seconds(2));
        records = loadBillingRecords(meteringLogFilePath);

        UNIT_ASSERT_VALUES_EQUAL_C(records.size(), expectedAfterReenable,
            "Metering should resume after authorization is re-enabled, but got "
            << records.size() << " records instead of " << expectedAfterReenable);
    }


} // Y_UNIT_TEST_SUITE(TestYmqHttpProxy)
