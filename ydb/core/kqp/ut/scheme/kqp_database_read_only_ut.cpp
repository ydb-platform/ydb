#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/persqueue/events/global.h>
#include <ydb/core/persqueue/writer/writer.h>
#include <util/system/mutex.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>

namespace NKikimr::NKqp {
namespace {

TKikimrSettings ReadOnlySettings() {
    TKikimrSettings settings;
    settings.SetWithSampleTables(false);
    settings.FeatureFlags.SetEnableAlterDatabase(true);
    settings.FeatureFlags.SetEnableProtoSourceIdInfo(true);
    settings.PQConfig.SetEnabled(true);
    settings.PQConfig.SetEnableProtoSourceIdInfo(true);
    settings.PQConfig.SetTopicsAreFirstClassCitizen(true);
    settings.PQConfig.SetRequireCredentialsInNewProtocol(false);
    settings.PQConfig.AddClientServiceType()->SetName("data-streams");
    return settings;
}

NYdb::NQuery::TAsyncExecuteQueryResult AlterReadOnly(NYdb::NQuery::TQueryClient& client,
    const TString& database, bool readOnly)
{
    return client.ExecuteQuery(TStringBuilder() << "ALTER DATABASE `" << database
        << "` SET (DATA_READ_ONLY = " << (readOnly ? "TRUE" : "FALSE") << ")",
        NYdb::NQuery::TTxControl::NoTx(),
        NYdb::NQuery::TExecuteQuerySettings().ClientTimeout(TDuration::Seconds(30)));
}

void CheckSuccess(const NYdb::TStatus& status) {
    UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
}

class TServerlessReadOnlyEnv {
public:
    TPortManager Ports;
    Tests::TServer::TPtr Server;
    std::unique_ptr<Tests::TTenants> Tenants;
    TString Endpoint;

    TServerlessReadOnlyEnv() {
        const auto grpcPort = Ports.GetPort();
        auto settings = Tests::TServerSettings(Ports.GetPort())
            .SetGrpcPort(grpcPort).SetDomainName("Root").SetNodeCount(1)
            .SetUseRealThreads(true).SetDynamicNodeCount(1).AddStoragePoolType("pool");
        settings.FeatureFlags.SetEnableAlterDatabase(true);
        Server = MakeIntrusive<Tests::TServer>(settings);
        Server->EnableGRpc(grpcPort);
        Tests::TClient bootstrap(settings);
        bootstrap.InitRootScheme();
        Endpoint = TStringBuilder() << "localhost:" << grpcPort;
        Tenants = std::make_unique<Tests::TTenants>(Server);
        Ydb::Cms::CreateDatabaseRequest shared;
        shared.set_path("/Root/Shared");
        auto* storage = shared.mutable_shared_resources()->add_storage_units();
        storage->set_unit_kind("pool");
        storage->set_count(1);
        Tenants->CreateTenant(std::move(shared));
        for (const auto name : {"/Root/First", "/Root/Second"}) {
            Ydb::Cms::CreateDatabaseRequest request;
            request.set_path(name);
            request.mutable_serverless_resources()->set_shared_database_path("/Root/Shared");
            Tenants->CreateTenant(std::move(request));
        }
        for (const auto node : Tenants->List("/Root/Shared")) {
            Server->EnableGRpc(Ports.GetPort(), node, "/Root/Shared");
        }
    }
};

} // namespace

Y_UNIT_TEST_SUITE(DatabaseDataReadOnly) {
    Y_UNIT_TEST_TWIN(SqlFreezeAndThaw, generic) {
        TKikimrRunner kikimr(ReadOnlySettings());
        auto query = kikimr.GetQueryClient();
        auto tables = kikimr.GetTableClient();
        auto session = tables.CreateSession().GetValueSync().GetSession();
        CheckSuccess(session.ExecuteSchemeQuery("CREATE TABLE `/Root/Test` (Key Uint64, Value Utf8, PRIMARY KEY(Key))").GetValueSync());
        CheckSuccess(query.ExecuteQuery("UPSERT INTO `/Root/Test` (Key, Value) VALUES (1u, 'one')",
            NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync());
        if (generic) {
            CheckSuccess(AlterReadOnly(query, "/Root", true).GetValueSync());
        } else {
            CheckSuccess(session.ExecuteSchemeQuery("ALTER DATABASE `/Root` SET (DATA_READ_ONLY = TRUE)").GetValueSync());
        }
        for (const TString& sql : {
            "UPSERT INTO `/Root/Test` (Key) VALUES (2u)",
            "UPDATE `/Root/Test` SET Value = 'two' WHERE Key = 1u",
            "DELETE FROM `/Root/Test` WHERE Key = 1u"})
        {
            const auto rejected = query.ExecuteQuery(sql, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(!rejected.IsSuccess(), rejected.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(rejected.GetIssues().ToString(), "frozen");
        }
        const auto read = query.ExecuteQuery("SELECT * FROM `/Root/Test`",
            NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
        CheckSuccess(read);
        UNIT_ASSERT_VALUES_EQUAL(read.GetResultSet(0).RowsCount(), 1);
        const auto ddl = session.ExecuteSchemeQuery("CREATE TABLE `/Root/Forbidden` (Key Uint64, PRIMARY KEY(Key))").GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(ddl.GetStatus(), NYdb::EStatus::PRECONDITION_FAILED, ddl.GetIssues().ToString());
        // Repeating TRUE is safe, and the read-only DDL itself must remain executable.
        CheckSuccess(AlterReadOnly(query, "/Root", true).GetValueSync());
        CheckSuccess(AlterReadOnly(query, "/Root", false).GetValueSync());
        CheckSuccess(query.ExecuteQuery("UPSERT INTO `/Root/Test` (Key) VALUES (2u)",
            NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync());
    }

    Y_UNIT_TEST(RejectInvalidSettingsBeforeEffects) {
        TKikimrRunner kikimr(ReadOnlySettings());
        auto query = kikimr.GetQueryClient();
        for (const TString& settings : {"DATA_READ_ONLY = 1", "DATA_READ_ONLY = 'true'",
            "DATA_READ_ONLY = NULL", "DATA_READ_ONLY = TRUE, MAX_PATHS = 100",
            "DATA_READ_ONLY = FALSE, TABLES_METRICS_LEVEL = 'none'",
            "DATA_READ_ONLY = TRUE, DATA_READ_ONLY = FALSE"})
        {
            const auto result = query.ExecuteQuery(TStringBuilder() << "ALTER DATABASE `/Root` SET (" << settings << ")",
                NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
            UNIT_ASSERT_C(!result.IsSuccess(), settings);
        }
        CheckSuccess(query.ExecuteQuery("CREATE TABLE `/Root/StillWritable` (Key Uint64, PRIMARY KEY(Key))",
            NYdb::NQuery::TTxControl::NoTx()).GetValueSync());
        CheckSuccess(query.ExecuteQuery("UPSERT INTO `/Root/StillWritable` (Key) VALUES (1u)",
            NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync());
        CheckSuccess(query.ExecuteQuery("ALTER DATABASE `/Root` SET (data_read_only = false)",
            NYdb::NQuery::TTxControl::NoTx()).GetValueSync());
    }

    Y_UNIT_TEST(RequiresClusterAdministrator) {
        auto settings = ReadOnlySettings();
        settings.SetAuthToken("root@builtin");
        TKikimrRunner kikimr(settings);
        kikimr.GetTestClient().SetSecurityToken("root@builtin");
        kikimr.GetTestClient().TestGrant("/", "Root", "user@builtin", NACLib::GenericFull);
        NYdb::TDriver driver(NYdb::TDriverConfig().SetEndpoint(kikimr.GetEndpoint())
            .SetDatabase("/Root").SetAuthToken("user@builtin"));
        NYdb::NQuery::TQueryClient user(driver);
        for (const bool readOnly : {true, false}) {
            const auto result = AlterReadOnly(user, "/Root", readOnly).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::UNAUTHORIZED, result.GetIssues().ToString());
        }
        auto admin = kikimr.GetQueryClient();
        CheckSuccess(AlterReadOnly(admin, "/Root", true).GetValueSync());
        CheckSuccess(AlterReadOnly(admin, "/Root", false).GetValueSync());
    }


    Y_UNIT_TEST_TWIN(SqlWaitsForPqAndCdcAcknowledgements, cdc) {
        TKikimrRunner kikimr(ReadOnlySettings());
        auto query = kikimr.GetQueryClient();
        auto tables = kikimr.GetTableClient();
        auto session = tables.CreateSession().GetValueSync().GetSession();
        if (cdc) {
            CheckSuccess(session.ExecuteSchemeQuery("CREATE TABLE `/Root/Test` (Key Uint64, PRIMARY KEY(Key))").GetValueSync());
            CheckSuccess(session.AlterTable("/Root/Test", NYdb::NTable::TAlterTableSettings()
                .AppendAddChangefeeds(NYdb::NTable::TChangefeedDescription("feed",
                    NYdb::NTable::EChangefeedMode::KeysOnly, NYdb::NTable::EChangefeedFormat::Json)
                    .WithResolvedTimestamps(TDuration::Hours(1)))).GetValueSync());
            CheckSuccess(query.ExecuteQuery("UPSERT INTO `/Root/Test` (Key) VALUES (1u)",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync());
        } else {
            NYdb::NTopic::TTopicClient topics(kikimr.GetDriver());
            CheckSuccess(topics.CreateTopic("/Root/Topic").GetValueSync());
        }
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        TMutex mutex;
        bool blocked = true;
        TVector<TAutoPtr<IEventHandle>> acknowledgements;
        auto pqObserver = runtime.AddObserver<TEvPersQueue::TEvDatabaseReadOnlyResult>([&](auto& ev) {
            TGuard<TMutex> guard(mutex);
            if (!cdc && blocked && ev->Get()->Record.GetReadOnly() && ev->Get()->Record.GetReady()) {
                acknowledgements.emplace_back(ev.Release());
            }
        });
        auto cdcObserver = runtime.AddObserver<NPQ::TEvPartitionWriter::TEvWriteResponse>([&](auto& ev) {
            TGuard<TMutex> guard(mutex);
            if (cdc && blocked) {
                acknowledgements.emplace_back(ev.Release());
            }
        });
        auto pending = AlterReadOnly(query, "/Root", true);
        const auto deadline = TInstant::Now() + TDuration::Seconds(20);
        bool received = false;
        while (!received && TInstant::Now() < deadline) {
            {
                TGuard<TMutex> guard(mutex);
                received = !acknowledgements.empty();
            }
            if (!received) {
                Sleep(TDuration::MilliSeconds(10));
            }
        }
        UNIT_ASSERT_C(received, "No acknowledgement reached the drain boundary");
        UNIT_ASSERT_C(!pending.Wait(TDuration::MilliSeconds(100)), "SQL returned before the storage acknowledgement");
        TVector<TAutoPtr<IEventHandle>> release;
        {
            TGuard<TMutex> guard(mutex);
            blocked = false;
            release.swap(acknowledgements);
        }
        for (auto& event : release) {
            runtime.GetActorSystem(0)->Send(event.Release());
        }
        CheckSuccess(pending.GetValueSync());
        CheckSuccess(AlterReadOnly(query, "/Root", false).GetValueSync());
    }

    Y_UNIT_TEST(ServerlessSettingIsIsolatedOnSharedResources) {
        TServerlessReadOnlyEnv env;
        NYdb::TDriver firstDriver(NYdb::TDriverConfig().SetEndpoint(env.Endpoint).SetDatabase("/Root/First"));
        NYdb::TDriver secondDriver(NYdb::TDriverConfig().SetEndpoint(env.Endpoint).SetDatabase("/Root/Second"));
        NYdb::NQuery::TQueryClient first(firstDriver);
        NYdb::NQuery::TQueryClient second(secondDriver);
        NYdb::NTopic::TTopicClient firstTopics(firstDriver);
        NYdb::NTopic::TTopicClient secondTopics(secondDriver);
        for (auto* client : {&first, &second}) {
            CheckSuccess(client->ExecuteQuery("CREATE TABLE Test (Key Uint64, PRIMARY KEY(Key))",
                NYdb::NQuery::TTxControl::NoTx()).GetValueSync());
        }
        for (auto* topics : {&firstTopics, &secondTopics}) {
            CheckSuccess(topics->CreateTopic("Topic", NYdb::NTopic::TCreateTopicSettings()
                .BeginAddConsumer("reader").EndAddConsumer()).GetValueSync());
        }
        auto writeTopic = [](NYdb::NTopic::TTopicClient& topics, bool allowed) {
            auto writer = topics.CreateSimpleBlockingWriteSession(NYdb::NTopic::TWriteSessionSettings()
                .Path("Topic").ProducerId("producer").MessageGroupId("producer")
                .RetryPolicy(NYdb::NTopic::IRetryPolicy::GetNoRetryPolicy()));
            const auto sent = writer->Write("message", std::nullopt, std::nullopt, TDuration::Seconds(10));
            const auto flushed = writer->Close(TDuration::Seconds(10));
            UNIT_ASSERT_VALUES_EQUAL(sent && flushed, allowed);
        };
        writeTopic(firstTopics, true);
        writeTopic(secondTopics, true);
        CheckSuccess(AlterReadOnly(first, "/Root/First", true).GetValueSync());
        const auto rejected = first.ExecuteQuery("UPSERT INTO Test (Key) VALUES (1u)",
            NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(!rejected.IsSuccess(), rejected.GetIssues().ToString());
        CheckSuccess(second.ExecuteQuery("UPSERT INTO Test (Key) VALUES (1u)",
            NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync());
        writeTopic(firstTopics, false);
        writeTopic(secondTopics, true);
        const auto commit = firstTopics.CommitOffset("Topic", 0, "reader", 1).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(commit.GetStatus(), NYdb::EStatus::PRECONDITION_FAILED, commit.GetIssues().ToString());
        CheckSuccess(secondTopics.CommitOffset("Topic", 0, "reader", 1).GetValueSync());
        CheckSuccess(AlterReadOnly(first, "/Root/First", false).GetValueSync());
        writeTopic(firstTopics, true);
        CheckSuccess(first.ExecuteQuery("UPSERT INTO Test (Key) VALUES (1u)",
            NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync());
    }
}

} // namespace NKikimr::NKqp
