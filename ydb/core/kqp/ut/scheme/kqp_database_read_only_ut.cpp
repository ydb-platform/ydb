#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/persqueue/events/global.h>
#include <ydb/core/change_exchange/change_exchange.h>
#include <atomic>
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
        << "` SET (READ_ONLY = " << (readOnly ? "TRUE" : "FALSE") << ")",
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
            CheckSuccess(session.ExecuteSchemeQuery("ALTER DATABASE `/Root` SET (READ_ONLY = TRUE)").GetValueSync());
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
        for (const TString& settings : {"READ_ONLY = 1", "READ_ONLY = 'true'",
            "READ_ONLY = NULL", "READ_ONLY = TRUE, MAX_PATHS = 100",
            "READ_ONLY = FALSE, TABLES_METRICS_LEVEL = 'none'",
            "READ_ONLY = TRUE, READ_ONLY = FALSE"})
        {
            const auto result = query.ExecuteQuery(TStringBuilder() << "ALTER DATABASE `/Root` SET (" << settings << ")",
                NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
            UNIT_ASSERT_C(!result.IsSuccess(), settings);
        }
        CheckSuccess(query.ExecuteQuery("CREATE TABLE `/Root/StillWritable` (Key Uint64, PRIMARY KEY(Key))",
            NYdb::NQuery::TTxControl::NoTx()).GetValueSync());
        CheckSuccess(query.ExecuteQuery("UPSERT INTO `/Root/StillWritable` (Key) VALUES (1u)",
            NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync());
        CheckSuccess(query.ExecuteQuery("ALTER DATABASE `/Root` SET (read_only = false)",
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
    Y_UNIT_TEST(OpenClientTransactionCannotCommitNewPayloadAfterReadOnly) {
        TKikimrRunner kikimr(ReadOnlySettings());
        auto tableClient = kikimr.GetTableClient();
        auto session = tableClient.CreateSession().GetValueSync().GetSession();
        CheckSuccess(session.ExecuteSchemeQuery("CREATE TABLE `/Root/Test` (Key Uint64, Value Utf8, PRIMARY KEY(Key))").GetValueSync());
        const auto staged = session.ExecuteDataQuery("UPSERT INTO `/Root/Test` (Key, Value) VALUES (1u, 'one')",
            NYdb::NTable::TTxControl::BeginTx(NYdb::NTable::TTxSettings::SerializableRW())).GetValueSync();
        CheckSuccess(staged);
        UNIT_ASSERT(staged.GetTransaction());
        auto tx = *staged.GetTransaction();
        auto query = kikimr.GetQueryClient();
        // An open client transaction has not yet been accepted for distributed
        // commit. It must not make ALTER wait indefinitely for COMMIT.
        CheckSuccess(AlterReadOnly(query, "/Root", true).GetValueSync());
        auto committed = tx.Commit(NYdb::NTable::TCommitTxSettings().ClientTimeout(TDuration::Seconds(10)));
        UNIT_ASSERT_C(committed.Wait(TDuration::Seconds(15)), "COMMIT hung after READ_ONLY");
        UNIT_ASSERT(!committed.GetValueSync().IsSuccess());
        const auto read = query.ExecuteQuery("SELECT * FROM `/Root/Test`",
            NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
        CheckSuccess(read);
        UNIT_ASSERT_VALUES_EQUAL(read.GetResultSet(0).RowsCount(), 0);
        CheckSuccess(AlterReadOnly(query, "/Root", false).GetValueSync());
        CheckSuccess(query.ExecuteQuery("UPSERT INTO `/Root/Test` (Key) VALUES (2u)",
            NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync());
    }

    Y_UNIT_TEST(CdcCompletesWithUndeliveredAsyncIndexBacklog) {
        TKikimrRunner kikimr(ReadOnlySettings());
        auto query = kikimr.GetQueryClient();
        CheckSuccess(query.ExecuteQuery("CREATE TABLE `/Root/Test` (Key Uint64, Value Utf8, "
            "INDEX ByValue GLOBAL ASYNC ON (Value), PRIMARY KEY(Key))",
            NYdb::NQuery::TTxControl::NoTx()).GetValueSync());
        CheckSuccess(query.ExecuteQuery("ALTER TABLE `/Root/Test` ADD CHANGEFEED Stream "
            "WITH (FORMAT = 'JSON', MODE = 'UPDATES', RESOLVED_TIMESTAMPS = Interval('PT1S'))",
            NYdb::NQuery::TTxControl::NoTx()).GetValueSync());
        std::atomic<bool> block{true};
        std::atomic<size_t> seen{0};
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto delayed = runtime.AddObserver<NChangeExchange::TEvChangeExchange::TEvApplyRecords>([&](auto& event) {
            if (block.load()) {
                ++seen;
                event.Reset(); // Sender retains the record and retries it.
            }
        });
        CheckSuccess(query.ExecuteQuery("UPSERT INTO `/Root/Test` (Key, Value) VALUES (1u, 'one')",
            NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync());
        for (size_t attempt = 0; attempt < 300 && !seen.load(); ++attempt) {
            Sleep(TDuration::MilliSeconds(10));
        }
        UNIT_ASSERT_GT(seen.load(), 0);
        CheckSuccess(AlterReadOnly(query, "/Root", true).GetValueSync());
        CheckSuccess(AlterReadOnly(query, "/Root", false).GetValueSync());
        block.store(false);
        bool delivered = false;
        for (size_t attempt = 0; attempt < 300; ++attempt) {
            const auto result = query.ExecuteQuery("SELECT Key FROM `/Root/Test` VIEW ByValue WHERE Value = 'one'",
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            CheckSuccess(result);
            if (result.GetResultSet(0).RowsCount() == 1) {
                delivered = true;
                break;
            }
            Sleep(TDuration::MilliSeconds(100));
        }
        UNIT_ASSERT_C(delivered, "Async index backlog was lost or failed to resume after OPEN");
    }

    Y_UNIT_TEST(FifoPoolWithoutServiceTablesReturnsInternalErrorInReadOnly) {
        auto settings = ReadOnlySettings();
        settings.SetAuthToken("root@builtin");
        settings.FeatureFlags.SetEnableResourcePools(true);
        TKikimrRunner kikimr(settings);
        auto query = kikimr.GetQueryClient();
        auto scheme = kikimr.GetSchemeClient();
        const auto plainSettings = NYdb::NQuery::TExecuteQuerySettings()
            .ResourcePool("default").ClientTimeout(TDuration::Seconds(30));
        CheckSuccess(query.ExecuteQuery("CREATE TABLE `/Root/Test` (Key Uint64, PRIMARY KEY(Key))",
            NYdb::NQuery::TTxControl::NoTx(), plainSettings).GetValueSync());
        CheckSuccess(query.ExecuteQuery("UPSERT INTO `/Root/Test` (Key) VALUES (1u)",
            NYdb::NQuery::TTxControl::BeginTx().CommitTx(), plainSettings).GetValueSync());
        CheckSuccess(query.ExecuteQuery("CREATE RESOURCE POOL fifo_pool WITH (CONCURRENT_QUERY_LIMIT = 1)",
            NYdb::NQuery::TTxControl::NoTx(), plainSettings).GetValueSync());

        auto checkServiceTablesMissing = [&] {
            for (const auto* name : {"delayed_requests", "running_requests"}) {
                const TString path = TStringBuilder() << "/Root/.metadata/workload_manager/" << name;
                const auto description = scheme.DescribePath(path,
                    NYdb::NScheme::TDescribePathSettings().ClientTimeout(TDuration::Seconds(30))).GetValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(description.GetStatus(), NYdb::EStatus::SCHEME_ERROR,
                    path << ": " << description.GetIssues().ToString());
            }
        };
        // Known limitation: WM tables must be initialized before READ_ONLY.
        // Creating a pool alone does not initialize them. Do not warm up this
        // pool with a query before installing the database fence.
        checkServiceTablesMissing();
        CheckSuccess(AlterReadOnly(query, "/Root", true).GetValueSync());
        checkServiceTablesMissing();

        const auto rejected = query.ExecuteQuery("SELECT 42",
            NYdb::NQuery::TTxControl::BeginTx().CommitTx(),
            NYdb::NQuery::TExecuteQuerySettings().ResourcePool("fifo_pool")
                .ClientTimeout(TDuration::Seconds(30))).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(rejected.GetStatus(), NYdb::EStatus::INTERNAL_ERROR,
            rejected.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(rejected.GetIssues().ToString(), "Failed to create workload service tables");
        UNIT_ASSERT_STRING_CONTAINS(rejected.GetIssues().ToString(), "Database is frozen for schema changes");
        checkServiceTablesMissing();

        const auto read = query.ExecuteQuery("SELECT Key FROM `/Root/Test`",
            NYdb::NQuery::TTxControl::BeginTx().CommitTx(), plainSettings).GetValueSync();
        CheckSuccess(read);
        UNIT_ASSERT_VALUES_EQUAL(read.GetResultSet(0).RowsCount(), 1);
    }

}

} // namespace NKikimr::NKqp
