#include <util/string/builder.h>
#include <util/generic/scope.h>
#include <ydb/core/ymq/actor/cloud_events/cloud_events.h>
#include <ydb/core/testlib/test_client.h>
#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NSQS {

using namespace Tests;
using namespace NYdb;

class TCloudEventsProcessorTests : public TTestBase {

public:
    TCloudEventsProcessorTests() {
        TPortManager portManager;
        auto mbusPort = portManager.GetPort(2134);
        auto grpcPort = portManager.GetPort(2135);
        auto settings = TServerSettings(mbusPort);
        settings.SetDomainName("Root");

        AuditLinesPtr = std::make_shared<std::vector<std::string>>();
        settings.SetAuditLogBackendLines(AuditLinesPtr);

        Server = MakeHolder<TServer>(settings);
        Server->EnableGRpc(NYdbGrpc::TServerOptions().SetHost("localhost").SetPort(grpcPort));
        auto driverConfig = TDriverConfig().SetEndpoint(TStringBuilder() << "localhost:" << grpcPort);

        Driver = MakeHolder<TDriver>(driverConfig);
        TableClient = MakeSimpleShared<NYdb::NTable::TTableClient>(*Driver);
    }

private:
    struct TTestRunner {
        TString TestName;
        TString SchemePath;
        NCloudEvents::TProcessor* Processor;
        TCloudEventsProcessorTests* Parent;
        TActorId ProcessorId;
        TString FullTablePath;
        TDuration RetryTimeout;

        TTestRunner(
            const TString& name,
            TCloudEventsProcessorTests* parent,
            const TDuration& retryTimeout
        )
            : TestName(name)
            , SchemePath(parent->Root + "/" + name)
            , Processor()
            , Parent(parent)
            , RetryTimeout(retryTimeout)
        {
            FullTablePath = SchemePath + "/" + TString(NCloudEvents::TProcessor::EventTableName);
            InitTable();
        }

        void StartProcessor() {
            auto* runtime = Parent->Server->GetRuntime();
            Processor = new NCloudEvents::TProcessor(
                SchemePath,
                TString(),
                RetryTimeout,
                nullptr
            );
            ProcessorId = runtime->Register(Processor);
            runtime->EnableScheduleForActor(ProcessorId, true);
        }

        ~TTestRunner() {
            if (Processor != nullptr) {
                auto handle = IEventHandle::Create(ProcessorId, TActorId(), new TEvents::TEvPoisonPill());
                Parent->Server->GetRuntime()->Send(handle);
            }
        }

        void InitTable() {
            TClient client(Parent->Server->GetSettings());
            client.MkDir(Parent->Root, SchemePath);
            auto session = Parent->TableClient->CreateSession().GetValueSync().GetSession();

            auto desc = NYdb::NTable::TTableBuilder()
                .AddNullableColumn("CreatedAt", EPrimitiveType::Uint64)
                .AddNullableColumn("Id", EPrimitiveType::Uint64)
                .AddNullableColumn("QueueName", EPrimitiveType::Utf8)
                .AddNullableColumn("Type", EPrimitiveType::Utf8)
                .AddNullableColumn("CloudId", EPrimitiveType::Utf8)
                .AddNullableColumn("FolderId", EPrimitiveType::Utf8)
                .AddNullableColumn("ResourceId", EPrimitiveType::Utf8)
                .AddNullableColumn("UserSID", EPrimitiveType::Utf8)
                .AddNullableColumn("MaskedToken", EPrimitiveType::Utf8)
                .AddNullableColumn("AuthType", EPrimitiveType::Utf8)
                .AddNullableColumn("PeerName", EPrimitiveType::Utf8)
                .AddNullableColumn("RequestId", EPrimitiveType::Utf8)
                .AddNullableColumn("Labels", EPrimitiveType::Utf8)
                .SetPrimaryKeyColumns({"CreatedAt", "Id"})
            .Build();

            auto status = session.CreateTable(FullTablePath, std::move(desc)).GetValueSync();
            UNIT_ASSERT(status.IsSuccess());
            session.Close();
        }

        TAsyncStatus RunDataQuery(const TString& query) {
            auto status = Parent->TableClient->RetryOperation<NYdb::NTable::TDataQueryResult>(
                    [query](NYdb::NTable::TSession session) {
                        return session.ExecuteDataQuery(
                                query, NYdb::NTable::TTxControl::BeginTx().CommitTx(),
                                NYdb::NTable::TExecDataQuerySettings().ClientTimeout(TDuration::Seconds(10))
                        ).Apply([](const auto &future) {
                            return future;
                        });
            });
            return status;
        }

        void ExecDataQuery(const TString& query) {
            std::cerr << "===Execute query: " << query << std::endl;
            auto statusVal = RunDataQuery(query).GetValueSync();
            if (!statusVal.IsSuccess()) {
                std::cerr << "Query execution failed with error: " << statusVal.GetIssues().ToString() << std::endl;
            }
            UNIT_ASSERT(statusVal.IsSuccess());
            std::cerr << "End execute query===" << std::endl;
        }

        void AddEvent(
            const TString& queueName,
            const TString& type,
            const TString& cloudId,
            const TString& folderId,
            const TString& resourceId,
            const TString& userSID,
            const TString& token,
            const TString& authType,
            const TString& peerName,
            const TString& requestId,
            const TString& labels
        )
        {
            TStringBuilder queryBuilder;
            auto createdAt = TInstant::Now().MilliSeconds();

            queryBuilder
                << "UPSERT INTO" << "`" << FullTablePath
                << "` ("
                    << "CreatedAt,"
                    << "Id,"
                    << "QueueName,"
                    << "Type,"
                    << "CloudId,"
                    << "FolderId,"
                    << "ResourceId,"
                    << "UserSID,"
                    << "MaskedToken,"
                    << "AuthType,"
                    << "PeerName,"
                    << "RequestId,"
                    << "Labels"
                << ")"
                << "VALUES"
                << "("
                    << createdAt << ","
                    << NCloudEvents::TEventIdGenerator::Generate() << ","
                    << "'" << queueName << "'" << ","
                    << "'" << type << "'" << ","                                                  // DeleteMessageQueue or CreateMessageQueue or UpdateMessageQueue
                    << "'" << cloudId << "'" << ","
                    << "'" << folderId << "'" << ","
                    << "'" << resourceId << "'" << ","
                    << "'" << userSID << "'" << ","
                    << "'" << token << "'" << ","
                    << "'" << authType << "'" << ","
                    << "'" << peerName << "'" << ","
                    << "'" << requestId << "'" << ","
                    << "'" << labels << "'"
                << ");";

            ExecDataQuery(TString(queryBuilder));
        }

    };

    void SetUp() override {
        TClient client(Server->GetSettings());
        client.InitRootScheme();
        client.MkDir("/Root", "SQS");
    }

private:
    THolder<TDriver> Driver;
    TSimpleSharedPtr<NYdb::NTable::TTableClient> TableClient;
    THolder<TServer> Server;
    TString Root = "/Root/SQS";
    std::shared_ptr<std::vector<std::string>> AuditLinesPtr;

    UNIT_TEST_SUITE(TCloudEventsProcessorTests)
    UNIT_TEST(TestCreateCloudEventProcessor)
    UNIT_TEST(TestClientModificationsDisabled)
    UNIT_TEST_SUITE_END();

    void TestCreateCloudEventProcessor() {
        CheckCreateCloudEventProcessor(true);
    }

    void TestClientModificationsDisabled() {
        CheckCreateCloudEventProcessor(false);
    }

    void CheckCreateCloudEventProcessor(bool enableClientModifications) {
        TDuration retryTimeout = TDuration::Seconds(2);
        TTestRunner runner(enableClientModifications ? "CreateCloudEventProcessor" : "ClientModificationsDisabled", this, retryTimeout);
        TString queueName = "queue1";
        TString cloudId = "cloud1";
        TString folderId = "folder1";
        TString resourceId = "/Root/sqs/folder/queue1";
        TString sid = "username";
        TString token = "maskedToken123";
        TString authType = "authtype";
        TString peerName = "localhost:8000";
        TString requestId = runner.TestName;
        TString labels = "{\"k1\" : \"v1\"}";

        runner.AddEvent(
            queueName,
            "CreateMessageQueue",
            cloudId,
            folderId,
            resourceId,
            sid,
            token,
            authType,
            peerName,
            requestId,
            labels
        );

        runner.AddEvent(
            queueName,
            "UpdateMessageQueue",
            cloudId,
            folderId,
            resourceId,
            sid,
            token,
            authType,
            peerName,
            requestId,
            labels
        );

        runner.AddEvent(
            queueName,
            "DeleteMessageQueue",
            cloudId,
            folderId,
            resourceId,
            sid,
            token,
            authType,
            peerName,
            requestId,
            labels
        );

        auto& flags = Server->GetRuntime()->GetAppData().FeatureFlags;
        const bool previousFlag = flags.GetEnableClientModifications();
        flags.SetEnableClientModifications(enableClientModifications);
        Y_DEFER { flags.SetEnableClientModifications(previousFlag); };

        if (!enableClientModifications) {
            const auto status = runner.RunDataQuery(TStringBuilder() << "DELETE FROM `" << runner.FullTablePath << "`;").GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(status.GetStatus(), EStatus::PRECONDITION_FAILED, status.GetIssues().ToString());
        }

        runner.StartProcessor();
        auto session = TableClient->CreateSession().GetValueSync().GetSession();
        const auto deadline = TInstant::Now() + TDuration::Seconds(30);
        while (true) {
            auto result = session.ExecuteDataQuery(
                TStringBuilder() << "SELECT COUNT(*) AS Count FROM `" << runner.FullTablePath << "`;",
                NYdb::NTable::TTxControl::BeginTx().CommitTx(),
                NYdb::NTable::TExecDataQuerySettings().ClientTimeout(TDuration::Seconds(5))).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

            TResultSetParser parser(result.GetResultSet(0));
            UNIT_ASSERT(parser.TryNextRow());

            if (parser.ColumnParser("Count").GetUint64() == 0) {
                break;
            }
            UNIT_ASSERT_C(TInstant::Now() < deadline, "Cloud events were not deleted");

            Sleep(TDuration::MilliSeconds(10));
        }

        enum EWaitState {
            Create,
            Update,
            Delete,
            Done
        };

        EWaitState state = EWaitState::Create;

        int createCount = 0;
        int updateCount = 0;
        int deleteCount = 0;

        const TString expectedRemoteAddress = TStringBuilder() << "remote_address=" << peerName;
        const TString expectedRequestId = TStringBuilder() << "request_id=" << requestId;

        for (const auto& line : *AuditLinesPtr) {
            if (!line.contains(expectedRequestId)) {
                continue;
            }
            std::cerr << line << std::endl;
            bool isCreate = line.contains("CreateMessageQueue");
            bool isUpdate = line.contains("UpdateMessageQueue");
            bool isDelete = line.contains("DeleteMessageQueue");

            if (isCreate || isUpdate || isDelete) {
                UNIT_ASSERT_C(line.contains(expectedRemoteAddress), line);
            }

            createCount += isCreate;
            updateCount += isUpdate;
            deleteCount += isDelete;

            switch (state) {
            case EWaitState::Create: {
                if (isCreate) {
                    state = EWaitState::Update;
                }
                break;
            }
            case EWaitState::Update: {
                if (isUpdate) {
                    state = EWaitState::Delete;
                }
                break;
            }
            case EWaitState::Delete: {
                if (isDelete) {
                    state = EWaitState::Done;
                }
                break;
            }
            case EWaitState::Done: {
                break;
            }
            }
        }

        UNIT_ASSERT(createCount == 1);
        UNIT_ASSERT(updateCount == 1);
        UNIT_ASSERT(deleteCount == 1);
        UNIT_ASSERT(state == EWaitState::Done);
    }
};
UNIT_TEST_SUITE_REGISTRATION(TCloudEventsProcessorTests);

Y_UNIT_TEST_SUITE(ProtoTests) {
    NCloudEvents::TEventInfo CreateEventInfo(
        const TString& eventType
    ) {
        NCloudEvents::TEventInfo event;
        TString queueName = "queue-name-12345";

        event.UserSID = "service-account-id-789";
        event.MaskedToken = "masked_token_abc123";
        event.AuthType = "service_account";
        event.OriginalId = 1234567890;
        event.Id = "e-" + eventType + "-0001";
        event.Type = eventType;
        event.CreatedAt = TInstant::Now();
        event.CloudId = "cloud-12345";
        event.FolderId = "folder-67890";
        event.ResourceId = queueName;
        event.RemoteAddress = "192.168.1.100";
        event.RequestId = "req-" + queueName + "-001";
        event.IdempotencyId = "idemp-" + queueName;
        event.QueueName = queueName;
        if (event.Type == "CreateMessageQueue") {
            event.Permission = "ymq.queues.create";
        } else if (event.Type == "UpdateMessageQueue") {
            event.Permission = "ymq.queues.setAttributes";
        } else if (event.Type == "DeleteMessageQueue") {
            event.Permission = "ymq.queues.delete";
        }
        event.Labels = "{\"k1\" : \"v1\"}";
        return event;
    }

    template <typename TEvent>
    void TestEventFilling(const TString& eventType, const TString& expectedPermission) {
        auto evInfo = CreateEventInfo(eventType);
        TEvent ev;
        NCloudEvents::TFiller<TEvent> filler(evInfo, ev);
        filler.Fill();

        UNIT_ASSERT(ev.authentication().authenticated() == true);
        UNIT_ASSERT_EQUAL(ev.authentication().subject_id(), evInfo.UserSID);
        UNIT_ASSERT_EQUAL(ev.authentication().subject_type(), ::yandex::cloud::events::Authentication::SERVICE_ACCOUNT);
        UNIT_ASSERT_EQUAL(ev.authentication().token_info().masked_iam_token(), evInfo.MaskedToken);

        UNIT_ASSERT(ev.authorization().authorized() == true);
        UNIT_ASSERT_EQUAL(ev.authorization().permissions_size(), 1);
        const auto& perm = ev.authorization().permissions(0);
        UNIT_ASSERT_EQUAL(perm.permission(), expectedPermission);
        UNIT_ASSERT_EQUAL(perm.resource_type(), evInfo.ResourceType);
        UNIT_ASSERT_EQUAL(perm.resource_id(), evInfo.ResourceId);

        UNIT_ASSERT_EQUAL(ev.event_metadata().event_id(), evInfo.Id);
        UNIT_ASSERT_EQUAL(ev.event_metadata().event_type(), "yandex.cloud.events.ymq." + eventType);
        UNIT_ASSERT_EQUAL(static_cast<ui64>(ev.event_metadata().created_at().seconds()), evInfo.CreatedAt.Seconds());
        UNIT_ASSERT_EQUAL(ev.event_metadata().cloud_id(), evInfo.CloudId);
        UNIT_ASSERT_EQUAL(ev.event_metadata().folder_id(), evInfo.FolderId);

        UNIT_ASSERT_EQUAL(ev.request_metadata().remote_address(), evInfo.RemoteAddress);
        UNIT_ASSERT_EQUAL(ev.request_metadata().request_id(), evInfo.RequestId);
        UNIT_ASSERT_EQUAL(ev.request_metadata().idempotency_id(), evInfo.IdempotencyId);

        UNIT_ASSERT_EQUAL(ev.event_status(), yandex::cloud::events::EventStatus::DONE);
        UNIT_ASSERT(!ev.has_error());

        const auto& details = ev.details();
        UNIT_ASSERT_EQUAL(details.name(), evInfo.QueueName);
        UNIT_ASSERT_EQUAL(details.queue_id(), evInfo.ResourceId);
        UNIT_ASSERT_EQUAL(details.labels_size(), 1);
        UNIT_ASSERT(details.labels().contains("k1"));
        UNIT_ASSERT_EQUAL(details.labels().at("k1"), "v1");
    }

    Y_UNIT_TEST(CreateQueueFiller) {
        TestEventFilling<NCloudEvents::TCreateQueueEvent>(
            "CreateMessageQueue",
            "ymq.queues.create"
        );
    }

    Y_UNIT_TEST(UpdateQueueFiller) {
        TestEventFilling<NCloudEvents::TUpdateQueueEvent>(
            "UpdateMessageQueue",
            "ymq.queues.setAttributes"
        );
    }

    Y_UNIT_TEST(DeleteQueueFiller) {
        TestEventFilling<NCloudEvents::TDeleteQueueEvent>(
            "DeleteMessageQueue",
            "ymq.queues.delete"
        );
    }
}

} // NKikimr::NSQS
