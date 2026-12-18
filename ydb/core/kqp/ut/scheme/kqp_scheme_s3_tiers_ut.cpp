#include <ydb/core/kqp/ut/common/kqp_ut_common.h>

#if !defined(KIKIMR_DISABLE_S3_OPS) && !defined(_win_)

#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/wrappers/ut_helpers/s3_mock.h>
#include <ydb/library/aws_init/aws.h>
#include <library/cpp/testing/unittest/tests_data.h>
#include <util/string/printf.h>

#include <atomic>

namespace NKikimr::NKqp {
namespace {

TKikimrSettings S3TierSettings(bool enableDataTiering) {
    TKikimrSettings settings;
    // Exercise the real BlobDepot proxy with an in-memory PDisk.
    settings.SetStorage(NFake::TStorage{}).SetUseRealThreads(false).SetWithSampleTables(false);
    settings.FeatureFlags.SetEnableDataTiering(enableDataTiering);
    settings.FeatureFlags.SetEnableBackgroundCompaction(false);
    settings.FeatureFlags.SetEnableExternalDataSources(true);
    settings.AppConfig.MutableQueryServiceConfig()->AddAvailableExternalDataSources("ObjectStorage");
    // The restarted DataShard must fetch the payload from storage.
    settings.AppConfig.MutableSharedCacheConfig()->SetMemoryLimit(0);
    return settings;
}

class TS3TierFixture {
    using TS3Mock = NWrappers::NTestHelpers::TS3Mock;

    struct TAwsApi {
        TAwsApi() { InitAwsAPI(); }
        ~TAwsApi() { ShutdownAwsAPI(); }
    };

    TS3Mock::TSettings MockSettings() {
        TS3Mock::TSettings settings(Port);
        settings.ErrorResponse = [this](TStringBuf method, TStringBuf path) {
            if (method == "GET" && path.StartsWith("/bucket/prefix/")) {
                ++ObjectReads;
            }
            return TString{};
        };
        return settings;
    }

public:
    explicit TS3TierFixture(const TKikimrSettings& settings)
        : Runner(settings)
        , Client(Runner.GetQueryClient())
        , Server(Runner.GetTestServer())
        , Sender(Server.GetRuntime()->AllocateEdgeActor())
    {
        UNIT_ASSERT_C(Storage.Start(), Storage.GetError());
        Exec(Sprintf(R"(
            CREATE EXTERNAL DATA SOURCE archive_eds WITH (
                SOURCE_TYPE = "ObjectStorage",
                LOCATION = "http://127.0.0.1:%u/bucket/prefix/",
                AUTH_METHOD = "NONE"
            );
        )", unsigned(Port)));
    }

    const auto& Objects() const {
        return Storage.GetData();
    }

    ui32 ReadCount() const {
        return ObjectReads.load();
    }

    NYdb::NQuery::TExecuteQueryResult Exec(const TString& sql) {
        auto result = Execute(sql);
        UNIT_ASSERT_C(result.IsSuccess(), sql << ": " << result.GetIssues().ToString());
        return result;
    }

    TString Reject(const TString& sql) {
        const auto result = Execute(sql);
        UNIT_ASSERT_C(!result.IsSuccess(), "Unexpected success: " << sql);
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SCHEME_ERROR || result.GetStatus() == NYdb::EStatus::BAD_REQUEST
            || result.GetStatus() == NYdb::EStatus::PRECONDITION_FAILED || result.GetStatus() == NYdb::EStatus::UNSUPPORTED,
            sql << ": " << result.GetStatus() << " " << result.GetIssues().ToString());
        return result.GetIssues().ToString();
    }

    NKikimrSchemeOp::TTableDescription Describe(const TString& path) {
        const auto description = DescribeTable(&Server, Sender, path);
        UNIT_ASSERT_C(description.GetPathDescription().HasTable(), description.DebugString());
        return description.GetPathDescription().GetTable();
    }

    TTestActorRuntime& Runtime() {
        return *Server.GetRuntime();
    }

    void CopyDocuments() {
        const auto result = Runner.RunCall([&] {
            auto client = Runner.GetTableClient();
            auto session = client.CreateSession().GetValueSync().GetSession();
            return session.CopyTable("/Root/documents", "/Root/documents_copy").GetValueSync();
        });
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    ui64 Compact() {
        const auto description = DescribeTable(&Server, Sender, "/Root/documents");
        const auto& path = description.GetPathDescription();
        UNIT_ASSERT_VALUES_EQUAL(path.TablePartitionsSize(), 1);
        const auto shard = path.GetTablePartitions(0).GetDatashardId();
        auto request = MakeHolder<TEvDataShard::TEvCompactTable>(path.GetSelf().GetSchemeshardId(), path.GetSelf().GetPathId());
        request->Record.SetCompactSinglePartedShards(true);
        Runtime().SendToPipe(shard, Sender, request.Release(), 0, GetPipeConfigWithRetries());
        const auto result = Runtime().GrabEdgeEventRethrow<TEvDataShard::TEvCompactTableResult>(Sender);
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Record.GetStatus(), NKikimrTxDataShard::TEvCompactTableResult::OK,
            result->Get()->Record.ShortDebugString());
        return shard;
    }

    void Reboot(ui64 shard) {
        const auto previous = ResolveTablet(Runtime(), shard);
        RebootTablet(Runtime(), shard, Sender);
        UNIT_ASSERT_UNEQUAL(ResolveTablet(Runtime(), shard), previous);
    }

private:
    NYdb::NQuery::TExecuteQueryResult Execute(const TString& sql) {
        return Runner.RunCall([&] {
            return Client.ExecuteQuery(sql, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        });
    }

    TAwsApi AwsApi;
    TPortManager Ports;
    const ui16 Port = Ports.GetPort();
    std::atomic<ui32> ObjectReads = 0;
    TS3Mock Storage{MockSettings()};
    TKikimrRunner Runner;
    NYdb::NQuery::TQueryClient Client;
    Tests::TServer& Server;
    const TActorId Sender;
};

constexpr const char* CreateDocuments = R"(
    CREATE TABLE documents (
        id Uint64 NOT NULL,
        created_at Timestamp NOT NULL,
        payload String NOT NULL,
        PRIMARY KEY (id)
    );
)";
constexpr const char* SetCooling = R"(
    ALTER TABLE documents SET (TTL = Interval("P30D") TO EXTERNAL DATA SOURCE `archive_eds` ON created_at);
)";

} // namespace

Y_UNIT_TEST_SUITE(KqpSchemeS3Tiers) {
    Y_UNIT_TEST(AlterCompactsToExternalDataSourceAndReadsAfterRestart) {
        TS3TierFixture test(S3TierSettings(true));
        test.Exec(CreateDocuments);
        const auto missing = test.Reject(R"(
            ALTER TABLE documents SET (TTL = Interval("P30D") TO EXTERNAL DATA SOURCE `missing` ON created_at);
        )");
        UNIT_ASSERT_STRING_CONTAINS(missing, "missing");
        UNIT_ASSERT_VALUES_EQUAL(test.Describe("/Root/documents").GetPartitionConfig().TiersSize(), 0);
        test.Exec(SetCooling);
        const auto initial = test.Describe("/Root/documents").GetPartitionConfig();
        UNIT_ASSERT_VALUES_EQUAL(initial.TiersSize(), 1);
        UNIT_ASSERT(initial.GetTiers(0).HasExternalDataSourceId());
        const auto tierId = initial.GetTiers(0).GetFamily().GetId();
        UNIT_ASSERT_UNEQUAL(tierId, 0);
        UNIT_ASSERT(initial.GetTiers(0).GetFamily().GetIsNamedTier());
        const auto generations = initial.GetCompactionPolicy().GenerationSize();
        UNIT_ASSERT(generations > 0);
        UNIT_ASSERT_VALUES_EQUAL(initial.GetCompactionPolicy().GetGeneration(generations - 1).GetTierId(), tierId);
        UNIT_ASSERT_VALUES_EQUAL(initial.GetTieringPolicy().RulesSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(initial.GetTieringPolicy().GetRules(0).GetTierId(), tierId);
        UNIT_ASSERT_VALUES_EQUAL(initial.GetTieringPolicy().GetRules(0).GetRanges(0).GetTo().GetRelativeOffsetUs(),
            TDuration::Days(30).MicroSeconds());

        // The same EDS with a changed threshold reuses its tier and generation.
        test.Exec(R"(
            ALTER TABLE documents SET (TTL = Interval("PT1S") TO EXTERNAL DATA SOURCE `/Root/archive_eds` ON created_at);
        )");
        const auto updated = test.Describe("/Root/documents").GetPartitionConfig();
        UNIT_ASSERT_VALUES_EQUAL(updated.TiersSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(updated.GetCompactionPolicy().GenerationSize(), generations);
        UNIT_ASSERT_VALUES_EQUAL(updated.GetTieringPolicy().GetRules(0).GetTierId(), tierId);
        UNIT_ASSERT_VALUES_EQUAL(updated.GetTieringPolicy().GetRules(0).GetRanges(0).GetTo().GetRelativeOffsetUs(),
            TDuration::Seconds(1).MicroSeconds());
        test.Reject("ALTER TABLE documents RESET (TTL);");

        test.Exec(R"(
            UPSERT INTO documents (id, created_at, payload) VALUES
                (1u, Timestamp("1970-01-01T00:00:01Z"), "cold"),
                (2u, Timestamp("2099-01-01T00:00:00Z"), "hot");
        )");
        test.Runtime().SimulateSleep(TDuration::Seconds(3));
        UNIT_ASSERT(test.Objects().empty());
        const ui64 shard = test.Compact();
        UNIT_ASSERT(!test.Objects().empty());
        for (const auto& [key, body] : test.Objects()) {
            UNIT_ASSERT_C(key.StartsWith("/bucket/prefix/"), key);
            UNIT_ASSERT_C(!body.empty(), key);
        }

        const auto reads = test.ReadCount();
        test.Reboot(shard);
        const auto result = test.Exec("SELECT id, payload FROM documents ORDER BY id;");
        CompareYson(R"([[1u;"cold"];[2u;"hot"]])", NYdb::FormatResultSetYson(result.GetResultSet(0)));
        UNIT_ASSERT_C(test.ReadCount() > reads, "No HTTP GET from the configured S3 prefix");
    }

    Y_UNIT_TEST(CreateProtectsTheSourceWhileInUse) {
        TS3TierFixture test(S3TierSettings(true));
        test.Exec(R"(
            CREATE TABLE documents (id Uint64 NOT NULL, created_at Timestamp, PRIMARY KEY (id))
            WITH (TTL = Interval("P1D") TO EXTERNAL DATA SOURCE `archive_eds` ON created_at);
        )");
        const auto table = test.Describe("/Root/documents");
        UNIT_ASSERT_VALUES_EQUAL(table.GetPartitionConfig().TiersSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(table.GetTTLSettings().GetEnabled().TiersSize(), 1);
        UNIT_ASSERT(table.GetTTLSettings().GetEnabled().GetTiers(0).HasEvictToExternalStorage());
        const auto cannotReplace = test.Reject(R"(
            CREATE OR REPLACE EXTERNAL DATA SOURCE archive_eds WITH (
                SOURCE_TYPE = "ObjectStorage", LOCATION = "https://s3.example.org/other/", AUTH_METHOD = "NONE"
            );
        )");
        UNIT_ASSERT_STRING_CONTAINS(cannotReplace, "used by a row table tier");
        test.Exec(R"(
            CREATE TABLE events (id Uint64 NOT NULL, created_at Timestamp, PRIMARY KEY (id))
            WITH (TTL = Interval("P2D") TO EXTERNAL DATA SOURCE `archive_eds` ON created_at);
        )");
        const auto events = test.Describe("/Root/events");
        const auto& pool = table.GetPartitionConfig().GetTiers(0).GetFamily().GetStorageConfig().GetData().GetPreferredPoolKind();
        UNIT_ASSERT(!pool.empty());
        UNIT_ASSERT_VALUES_EQUAL(events.GetPartitionConfig().GetTiers(0).GetFamily().GetStorageConfig().GetData().GetPreferredPoolKind(), pool);
        const auto inUse = test.Reject("DROP EXTERNAL DATA SOURCE archive_eds;");
        UNIT_ASSERT_STRING_CONTAINS(inUse, "Other entities depend on this data source");
        test.Exec("DROP TABLE documents;");
        const auto stillInUse = test.Reject("DROP EXTERNAL DATA SOURCE archive_eds;");
        UNIT_ASSERT_STRING_CONTAINS(stillInUse, "events");
        test.Exec("DROP TABLE events;");
        test.Exec("DROP EXTERNAL DATA SOURCE archive_eds;");
    }

    Y_UNIT_TEST(CopyAndRenamePreserveExternalTierAndDeleteRule) {
        TS3TierFixture test(S3TierSettings(true));
        test.Exec(CreateDocuments);
        test.Exec(R"(
            ALTER TABLE documents SET (TTL =
                Interval("P30D") TO EXTERNAL DATA SOURCE `archive_eds`,
                Interval("P90D") DELETE ON created_at);
        )");
        test.Exec("ALTER TABLE documents ADD COLUMN category String;");
        const auto before = test.Describe("/Root/documents");
        test.CopyDocuments();
        test.Exec("DROP TABLE documents;");
        UNIT_ASSERT_STRING_CONTAINS(test.Reject("DROP EXTERNAL DATA SOURCE archive_eds;"), "documents_copy");
        test.Exec("ALTER TABLE documents_copy RENAME TO documents;");
        const auto after = test.Describe("/Root/documents");
        UNIT_ASSERT_VALUES_EQUAL(after.GetPartitionConfig().TiersSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(after.GetPartitionConfig().GetTiers(0).GetFamily().GetId(),
            before.GetPartitionConfig().GetTiers(0).GetFamily().GetId());
        const auto& ttl = after.GetTTLSettings().GetEnabled();
        UNIT_ASSERT_VALUES_EQUAL(ttl.TiersSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(ttl.GetTiers(0).GetEvictToExternalStorage().GetStorage(), "/Root/archive_eds");
        UNIT_ASSERT(ttl.GetTiers(1).HasDelete());
        UNIT_ASSERT_VALUES_EQUAL(ttl.GetTiers(1).GetApplyAfterSeconds(), TDuration::Days(90).Seconds());
        test.Exec("DROP TABLE documents;");
        test.Exec("DROP EXTERNAL DATA SOURCE archive_eds;");
    }

    Y_UNIT_TEST(InvalidDestinationLeavesSchemaUnchanged) {
        TS3TierFixture test(S3TierSettings(true));
        test.Exec(CreateDocuments);
        test.Exec(R"(
            CREATE EXTERNAL DATA SOURCE bad_eds WITH (
                SOURCE_TYPE = "ObjectStorage", LOCATION = "https://s3.example.org/", AUTH_METHOD = "NONE"
            );
        )");
        const auto error = test.Reject(R"(
            ALTER TABLE documents SET (TTL = Interval("P30D") TO EXTERNAL DATA SOURCE `bad_eds` ON created_at);
        )");
        UNIT_ASSERT_STRING_CONTAINS(error, "bucket");
        UNIT_ASSERT_VALUES_EQUAL(test.Describe("/Root/documents").GetPartitionConfig().TiersSize(), 0);
        test.Exec("DROP EXTERNAL DATA SOURCE bad_eds;");
        test.Exec(SetCooling);
    }

    Y_UNIT_TEST(RequiresDataTiering) {
        TS3TierFixture test(S3TierSettings(false));
        test.Exec(CreateDocuments);
        test.Reject(SetCooling);
        const auto table = test.Describe("/Root/documents");
        UNIT_ASSERT_VALUES_EQUAL(table.GetPartitionConfig().TiersSize(), 0);
        UNIT_ASSERT(!table.GetPartitionConfig().HasTieringPolicy());
        test.Exec("DROP EXTERNAL DATA SOURCE archive_eds;");
    }
}

} // namespace NKikimr::NKqp

#endif
