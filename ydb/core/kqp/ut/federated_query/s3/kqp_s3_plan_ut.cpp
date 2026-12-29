#include "s3_recipe_ut_helpers.h"

#include <ydb/core/kqp/federated_query/kqp_federated_query_helpers.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/operation/operation.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/query/client.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/operation/operation.h>

#include <fmt/format.h>
#include <library/cpp/json/json_reader.h>
#include <library/cpp/testing/unittest/registar.h>
#include <yql/essentials/utils/log/log.h>

namespace NKikimr::NKqp {

using namespace NYdb;
using namespace NYdb::NQuery;
using namespace NKikimr::NKqp::NFederatedQueryTest;
using namespace NTestUtils;
using namespace fmt::literals;

Y_UNIT_TEST_SUITE(KqpS3PlanTest) {
    Y_UNIT_TEST(S3Source) {
        CreateBucketWithObject("test_bucket_plan_s3_source", "test_object_plan_s3_source", TEST_CONTENT);

        auto kikimr = NTestUtils::MakeKikimrRunner();

        auto tc = kikimr->GetTableClient();
        auto session = tc.CreateSession().GetValueSync().GetSession();
        const TString query = fmt::format(R"sql(
            CREATE EXTERNAL DATA SOURCE external_data_source WITH (
                SOURCE_TYPE="ObjectStorage",
                LOCATION="{location}",
                AUTH_METHOD="NONE"
            );
            CREATE EXTERNAL TABLE external_table (
                key Utf8 NOT NULL,
                value Utf8 NOT NULL
            ) WITH (
                DATA_SOURCE="external_data_source",
                LOCATION="test_object_plan_s3_source",
                FORMAT="json_each_row"
            );)sql", "location"_a = GetBucketLocation("test_bucket_plan_s3_source"));
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());

        const TString sql = R"sql(SELECT * FROM external_table)sql";

        auto queryClient = kikimr->GetQueryClient();
        TExecuteQueryResult queryResult =
            queryClient.ExecuteQuery(sql, TTxControl::BeginTx().CommitTx(), TExecuteQuerySettings().ExecMode(EExecMode::Explain)).GetValueSync();

        UNIT_ASSERT_C(queryResult.IsSuccess(), queryResult.GetIssues().ToString());
        UNIT_ASSERT(queryResult.GetStats());
        UNIT_ASSERT(queryResult.GetStats()->GetPlan());
        Cerr << "Plan: " << *queryResult.GetStats()->GetPlan() << Endl;
        NJson::TJsonValue plan;
        UNIT_ASSERT(NJson::ReadJsonTree(*queryResult.GetStats()->GetPlan(), &plan));

        const auto& stagePlan = plan["Plan"]["Plans"][0]["Plans"][0]["Plans"][0]["Plans"][0];
        UNIT_ASSERT_VALUES_EQUAL(stagePlan["Node Type"].GetStringSafe(), "Stage");
        const auto& sourceOp = stagePlan["Plans"][0]["Operators"].GetArraySafe()[0];
        UNIT_ASSERT_VALUES_EQUAL(sourceOp["ExternalDataSource"].GetStringSafe(), "external_data_source");
        UNIT_ASSERT_VALUES_EQUAL(sourceOp["Format"].GetStringSafe(), "json_each_row");
        UNIT_ASSERT_VALUES_EQUAL(sourceOp["Name"].GetStringSafe(), "external_table");
        UNIT_ASSERT_VALUES_EQUAL(sourceOp["SourceType"].GetStringSafe(), "s3");
        UNIT_ASSERT(!IsIn(sourceOp.GetMap(), "RowsLimitHint"));
        UNIT_ASSERT_VALUES_EQUAL(sourceOp["ReadColumns"].GetArraySafe()[0].GetStringSafe(), "key");
        UNIT_ASSERT_VALUES_EQUAL(sourceOp["ReadColumns"].GetArraySafe()[1].GetStringSafe(), "value");
    }

    Y_UNIT_TEST(S3ProjectedPartitionsUseRuntimeListing) {
        const TString bucket = "test_plan_s3_projected_partitions";
        auto s3Client = MakeS3Client();
        CreateBucket(bucket, s3Client);
        for (int hour = 1; hour <= 3; ++hour) {
            const TString content = fmt::format(R"json({{"key": "{}", "value": "trololo"}}
                                                      {{"key": "ignored", "value": "hello world"}})json", hour);
            UploadObject(bucket, fmt::format("events/hour={}/first.json", hour), content, s3Client);
            UploadObject(bucket, fmt::format("events/hour={}/second.json", hour), content, s3Client);
        }
        UploadObject(bucket, "events/hour=1/ignored.txt", TEST_CONTENT, s3Client);
        UploadObject(bucket, "sparse/hour=2/first.json", R"json({"key": "2", "value": "trololo"})json", s3Client);
        UploadObject(bucket, "sparse/hour=2/second.json", R"json({"key": "2", "value": "trololo"})json", s3Client);

        NKikimrConfig::TAppConfig appConfig;
        auto* queryServiceConfig = appConfig.MutableQueryServiceConfig();
        queryServiceConfig->SetAllExternalDataSourcesAreAvailable(true);
        auto* s3Config = queryServiceConfig->MutableS3();
        s3Config->SetMaxFilesPerQuery(3);
        s3Config->SetMaxDirectoriesAndFilesPerQuery(3);
        s3Config->SetMaxDiscoveryFilesPerQuery(3);
        auto kikimr = NTestUtils::MakeKikimrRunner(appConfig);

        auto tableClient = kikimr->GetTableClient();
        auto session = tableClient.CreateSession().GetValueSync().GetSession();
        const TString createSource = fmt::format(R"sql(
            CREATE EXTERNAL DATA SOURCE projected_s3 WITH (
                SOURCE_TYPE="ObjectStorage",
                LOCATION="{location}",
                AUTH_METHOD="NONE"
            );
        )sql", "location"_a = GetBucketLocation(bucket));
        auto schemeResult = session.ExecuteSchemeQuery(createSource).GetValueSync();
        UNIT_ASSERT_C(schemeResult.IsSuccess(), schemeResult.GetIssues().ToString());

        auto queryClient = kikimr->GetQueryClient();
        const auto source = [](const char* path) -> TString {
            return fmt::format(R"sql(projected_s3.`{}` WITH (
                    FORMAT = json_each_row,
                    FILE_PATTERN = "/*.json",
                    SCHEMA (key Utf8 NOT NULL, value Utf8, hour Int32 NOT NULL),
                    PARTITIONED_BY = (hour),
                    projection = $projection
                ))sql", path);
        };
        const auto makeQuery = [&](const char* path, int projectedHours, const char* columns, const TString& filter,
                                   const TString& suffix) -> TString {
            return fmt::format(R"sql(
                PRAGMA s3.UseRuntimeListing = "true";
                $projection = @@{{
                    "projection.enabled": "true",
                    "projection.hour.type": "integer",
                    "projection.hour.min": "1",
                    "projection.hour.max": "{projected_hours}",
                    "storage.location.template": "hour=${{hour}}"
                }}@@;
                SELECT {columns} FROM {source}
                {filter}
                {suffix};
            )sql", "source"_a = source(path), "projected_hours"_a = projectedHours, "columns"_a = columns, "filter"_a = filter,
                "suffix"_a = suffix);
        };
        const auto makeFilter = [](int lastHour) -> TString {
            return fmt::format(R"sql(WHERE hour <= {} AND value = "trololo")sql", lastHour);
        };
        const auto explain = [&](int lastHour) {
            const auto sql = makeQuery("events/", 4, "value", makeFilter(lastHour), "LIMIT 1");
            return queryClient.ExecuteQuery(sql, TTxControl::BeginTx().CommitTx(), TExecuteQuerySettings().ExecMode(EExecMode::Explain))
                .GetValueSync();
        };

        // One selected partition contains two files, below the compile-time limit.
        const auto singlePartition = explain(1);
        UNIT_ASSERT_C(singlePartition.IsSuccess(), singlePartition.GetIssues().ToString());

        // Two selected partitions have four files. With runtime listing, EXPLAIN
        // should only need their prefixes, which fit under the limit of three.
        const auto twoPartitions = explain(2);
        UNIT_ASSERT_C(twoPartitions.IsSuccess(), twoPartitions.GetIssues().ToString());
        UNIT_ASSERT(twoPartitions.GetStats());
        UNIT_ASSERT(twoPartitions.GetStats()->GetPlan());

        const auto checkRead = [&](const char* path, int lastHour, const TVector<i32>& expectedHours) {
            const auto sql = makeQuery(path, 4, "hour, key", makeFilter(lastHour), "ORDER BY hour, key");
            const auto result = queryClient.ExecuteQuery(sql, TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

            TResultSetParser parser(result.GetResultSet(0));
            UNIT_ASSERT_VALUES_EQUAL(parser.RowsCount(), expectedHours.size());
            for (const i32 hour : expectedHours) {
                UNIT_ASSERT(parser.TryNextRow());
                UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("hour").GetInt32(), hour);
                UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("key").GetUtf8(), std::to_string(hour));
            }
        };

        checkRead("events/", 2, { 1, 1, 2, 2 });
        // Four prefixes exceed the limit, but the only occupied partition fits in the shared discovery budget.
        checkRead("sparse/", 4, { 2, 2 });

        // The first input exceeds its discovery budget. The two other inputs fit and each shares a prefix with it.
        const TString overlappingInputs = fmt::format(R"sql(
            UNION ALL SELECT key FROM {0} WHERE hour = 1
            UNION ALL SELECT key FROM {0} WHERE hour = 2
        )sql", source("events/"));
        const auto overBudget =
            queryClient
                .ExecuteQuery(makeQuery("events/", 4, "key", "WHERE hour <= 2 OR hour = 4", overlappingInputs), TTxControl::BeginTx().CommitTx())
                .GetValueSync();
        UNIT_ASSERT(!overBudget.IsSuccess());
        const auto issues = overBudget.GetIssues().ToString();
        UNIT_ASSERT_C(issues.find("The number of S3 listing entries exceeds the limit of 3") != TString::npos, issues);

        // A pushed-down LIMIT creates one range even with a stage limit of 42.
        const auto limitedQuery = TString(R"sql(PRAGMA ydb.MaxTasksPerStage = "42";)sql") + makeQuery("events/", 2, "*", {}, "LIMIT 1");
        const auto limited =
            queryClient.ExecuteQuery(limitedQuery, TTxControl::BeginTx().CommitTx(), TExecuteQuerySettings().StatsMode(EStatsMode::Full))
                .GetValueSync();
        UNIT_ASSERT_C(limited.IsSuccess(), limited.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(limited.GetResultSet(0).RowsCount(), 1);
        UNIT_ASSERT(limited.GetStats());
        UNIT_ASSERT(limited.GetStats()->GetPlan());
        NJson::TJsonValue plan;
        UNIT_ASSERT(NJson::ReadJsonTree(*limited.GetStats()->GetPlan(), &plan));
        UNIT_ASSERT_C(FindPlanNodeByKv(plan, "RowsLimitHint", "1").IsDefined(), *limited.GetStats()->GetPlan());
    }

    Y_UNIT_TEST(S3Sink) {
        {
            Aws::S3::S3Client s3Client = MakeS3Client();
            CreateBucketWithObject("test_bucket_read", "test_object_read", TEST_CONTENT, s3Client);
            CreateBucket("test_bucket_write", s3Client);
        }

        auto kikimr = NTestUtils::MakeKikimrRunner();

        auto tc = kikimr->GetTableClient();
        auto session = tc.CreateSession().GetValueSync().GetSession();
        const TString query = fmt::format(R"sql(
            CREATE EXTERNAL DATA SOURCE read_data_source WITH (
                SOURCE_TYPE="ObjectStorage",
                LOCATION="{read_location}",
                AUTH_METHOD="NONE"
            );
            CREATE EXTERNAL TABLE read_table (
                key Utf8 NOT NULL,
                value Utf8 NOT NULL
            ) WITH (
                DATA_SOURCE="read_data_source",
                LOCATION="test_object_read",
                FORMAT="json_each_row"
            );

            CREATE EXTERNAL DATA SOURCE write_data_source WITH (
                SOURCE_TYPE="ObjectStorage",
                LOCATION="{write_location}",
                AUTH_METHOD="NONE"
            );
            CREATE EXTERNAL TABLE write_table (
                key Utf8 NOT NULL,
                value Utf8 NOT NULL
            ) WITH (
                DATA_SOURCE="write_data_source",
                LOCATION="test_object_write/",
                FORMAT="json_each_row",
                COMPRESSION="gzip"
            );
            )sql", "read_location"_a = GetBucketLocation("test_bucket_read"), "write_location"_a = GetBucketLocation("test_bucket_write"));
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_C(result.GetStatus() == NYdb::EStatus::SUCCESS, result.GetIssues().ToString());

        const TString sql = R"sql(
                INSERT INTO write_table
                SELECT * FROM read_table
                LIMIT 10
            )sql";

        auto queryClient = kikimr->GetQueryClient();
        TExecuteQueryResult queryResult =
            queryClient.ExecuteQuery(sql, TTxControl::BeginTx().CommitTx(), TExecuteQuerySettings().ExecMode(EExecMode::Explain)).GetValueSync();

        UNIT_ASSERT_C(queryResult.IsSuccess(), queryResult.GetIssues().ToString());
        UNIT_ASSERT(queryResult.GetStats());
        UNIT_ASSERT(queryResult.GetStats()->GetPlan());
        Cerr << "Plan: " << *queryResult.GetStats()->GetPlan() << Endl;
        NJson::TJsonValue plan;
        UNIT_ASSERT(NJson::ReadJsonTree(*queryResult.GetStats()->GetPlan(), &plan));

        const auto& writeStagePlan = plan["Plan"]["Plans"][0]["Plans"][0];
        UNIT_ASSERT_VALUES_EQUAL(writeStagePlan["Node Type"].GetStringSafe(), "Limit");

        const auto& sinkPlan = plan["Plan"]["Plans"][0];
        UNIT_ASSERT_VALUES_EQUAL(sinkPlan["Node Type"].GetStringSafe(), "Sink");
        UNIT_ASSERT(sinkPlan["Operators"].GetArraySafe().size() >= 1);
        const auto& sinkOp = sinkPlan["Operators"].GetArraySafe()[0];
        UNIT_ASSERT_VALUES_EQUAL(sinkOp["ExternalDataSource"].GetStringSafe(), "write_data_source");
        UNIT_ASSERT_VALUES_EQUAL(sinkOp["Compression"].GetStringSafe(), "gzip");

        const auto& readStagePlan = plan["Plan"]["Plans"][0]["Plans"][0]["Plans"][0]["Plans"][0]["Plans"][0];
        UNIT_ASSERT_VALUES_EQUAL(readStagePlan["Node Type"].GetStringSafe(), "Source");
        UNIT_ASSERT(readStagePlan["Operators"].GetArraySafe().size() >= 1);
        const auto& sourceOp = readStagePlan["Operators"].GetArraySafe()[0];
        UNIT_ASSERT_VALUES_EQUAL(sourceOp["ExternalDataSource"].GetStringSafe(), "read_data_source");

        UNIT_ASSERT_VALUES_EQUAL(sourceOp["RowsLimitHint"].GetStringSafe(), "10");
        UNIT_ASSERT_VALUES_EQUAL(sourceOp["ReadColumns"].GetArraySafe()[0].GetStringSafe(), "key");
        UNIT_ASSERT_VALUES_EQUAL(sourceOp["ReadColumns"].GetArraySafe()[1].GetStringSafe(), "value");
    }

    Y_UNIT_TEST(S3CreateTableAsSelect) {
        {
            Aws::S3::S3Client s3Client = MakeS3Client();
            CreateBucketWithObject("test_ctas_read", "test_ctas_read1", TEST_CONTENT, s3Client);
            UploadObject("test_ctas_read", "test_ctas_read2", TEST_CONTENT, s3Client);
        }

        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        appConfig.MutableTableServiceConfig()->SetEnableCreateTableAs(true);
        // These CTAS task-count and plan-shape assertions cover the legacy optimizer.
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(false);
        auto kikimr = NTestUtils::MakeKikimrRunner(appConfig);

        auto tc = kikimr->GetTableClient();
        auto session = tc.CreateSession().GetValueSync().GetSession();
        const TString query = fmt::format(R"sql(
            CREATE EXTERNAL DATA SOURCE read_data_source WITH (
                SOURCE_TYPE="ObjectStorage",
                LOCATION="{read_location}",
                AUTH_METHOD="NONE"
            );
            CREATE EXTERNAL TABLE read_table (
                key Utf8 NOT NULL,
                value Utf8 NOT NULL
            ) WITH (
                DATA_SOURCE="read_data_source",
                LOCATION="/",
                FORMAT="json_each_row"
            );
            )sql", "read_location"_a = GetBucketLocation("test_ctas_read"));
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToString());

        const TString sql = R"sql(
                PRAGMA ydb.MaxTasksPerStage = "1";

                CREATE TABLE result_table (
                    PRIMARY KEY (key)
                )
                WITH (STORE = COLUMN)
                AS SELECT * FROM read_table
            )sql";

        auto queryClient = kikimr->GetQueryClient();
        TExecuteQueryResult queryResult =
            queryClient.ExecuteQuery(sql, TTxControl::NoTx(), TExecuteQuerySettings().StatsMode(EStatsMode::Full)).GetValueSync();

        UNIT_ASSERT_VALUES_EQUAL_C(queryResult.GetStatus(), NYdb::EStatus::SUCCESS, queryResult.GetIssues().ToString());
        UNIT_ASSERT(queryResult.GetStats());
        UNIT_ASSERT(queryResult.GetStats()->GetPlan());
        Cerr << "Plan: " << *queryResult.GetStats()->GetPlan() << Endl;
        NJson::TJsonValue plan;
        UNIT_ASSERT(NJson::ReadJsonTree(*queryResult.GetStats()->GetPlan(), &plan));

        const auto& writeStagePlan = plan["Plan"]["Plans"][0]["Plans"][0];
        UNIT_ASSERT_VALUES_EQUAL(writeStagePlan["Node Type"].GetStringSafe(), "Stage");
        UNIT_ASSERT_VALUES_EQUAL(writeStagePlan["Stats"]["Tasks"], 1);

        const auto& sinkPlan = plan["Plan"]["Plans"][0];
        UNIT_ASSERT_VALUES_EQUAL(sinkPlan["Node Type"].GetStringSafe(), "Sink");
        UNIT_ASSERT(sinkPlan["Operators"].GetArraySafe().size() >= 1);
        const auto& sinkOp = sinkPlan["Operators"].GetArraySafe()[0];
        UNIT_ASSERT_VALUES_EQUAL(sinkOp["Name"].GetStringSafe(), "FillTable");
        UNIT_ASSERT_VALUES_EQUAL(sinkOp["Table"].GetStringSafe(), "result_table");

        const auto& readStagePlan = plan["Plan"]["Plans"][0]["Plans"][0]["Plans"][0]["Plans"][0];
        UNIT_ASSERT_VALUES_EQUAL(readStagePlan["Node Type"].GetStringSafe(), "Stage");
        UNIT_ASSERT_VALUES_EQUAL(readStagePlan["Stats"]["Tasks"], 1);
    }

    Y_UNIT_TEST(S3Insert) {
        {
            Aws::S3::S3Client s3Client = MakeS3Client();
            CreateBucket("test_insert", s3Client);
        }

        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        appConfig.MutableTableServiceConfig()->SetEnableCreateTableAs(true);
        auto kikimr = NTestUtils::MakeKikimrRunner(appConfig);

        auto tc = kikimr->GetTableClient();
        auto session = tc.CreateSession().GetValueSync().GetSession();
        {
            const TString query = fmt::format(R"sql(
                CREATE EXTERNAL DATA SOURCE insert_data_sink WITH (
                    SOURCE_TYPE="ObjectStorage",
                    LOCATION="{insert_location}",
                    AUTH_METHOD="NONE"
                );
                )sql", "insert_location"_a = GetBucketLocation("test_insert"));
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
        }

        auto queryClient = kikimr->GetQueryClient();
        {
            const TString query = R"sql(
                CREATE TABLE olap_source (
                    PRIMARY KEY (data)
                ) WITH (STORE = COLUMN)
                AS SELECT * FROM AS_TABLE([
                    <|data: "test_data"|>
                ]);
            )sql";
            auto result = queryClient.ExecuteQuery(query, TTxControl::NoTx()).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
        }

        const TString sql = R"sql(
            PRAGMA ydb.OverridePlanner = @@ [
                { "tx": 0, "stage": 0, "tasks": 42 },
                { "tx": 10, "stage": 10, "tasks": 1, "optional": 1 }
            ] @@;

            INSERT INTO insert_data_sink.`/test/`
            WITH (FORMAT = "parquet")
            SELECT * FROM olap_source
        )sql";

        TExecuteQueryResult queryResult =
            queryClient.ExecuteQuery(sql, TTxControl::NoTx(), TExecuteQuerySettings().StatsMode(EStatsMode::Full)).GetValueSync();

        UNIT_ASSERT_VALUES_EQUAL_C(queryResult.GetStatus(), NYdb::EStatus::SUCCESS, queryResult.GetIssues().ToString());
        UNIT_ASSERT(queryResult.GetStats());
        UNIT_ASSERT(queryResult.GetStats()->GetPlan());
        Cerr << "Plan: " << *queryResult.GetStats()->GetPlan() << Endl;
        NJson::TJsonValue plan;
        UNIT_ASSERT(NJson::ReadJsonTree(*queryResult.GetStats()->GetPlan(), &plan));

        const auto& sinkPlan = plan["Plan"]["Plans"][0];
        UNIT_ASSERT_VALUES_EQUAL(sinkPlan["Node Type"].GetStringSafe(), "Sink");
        UNIT_ASSERT(sinkPlan["Operators"].GetArraySafe().size() >= 1);
        const auto& sinkOp = sinkPlan["Operators"].GetArraySafe()[0];
        UNIT_ASSERT_VALUES_EQUAL(sinkOp["ExternalDataSource"].GetStringSafe(), "insert_data_sink");
        UNIT_ASSERT_VALUES_EQUAL(sinkOp["Extension"].GetStringSafe(), ".parquet");

        const auto& readStagePlan = plan["Plan"]["Plans"][0]["Plans"][0];
        UNIT_ASSERT_VALUES_EQUAL(readStagePlan["Node Type"].GetStringSafe(), "TableFullScan");
        UNIT_ASSERT_VALUES_EQUAL(readStagePlan["Stats"]["Tasks"], 42);
    }

    Y_UNIT_TEST(S3ReadWrite) {
        {
            Aws::S3::S3Client s3Client = MakeS3Client();
            CreateBucketWithObject("test_read_write", "test/object_plan_s3_source", TEST_CONTENT);
            UploadObject("test_read_write", "test/object_plan_s3_source_2", TEST_CONTENT);
        }

        auto kikimr = NTestUtils::MakeKikimrRunner();
        auto tc = kikimr->GetTableClient();
        auto session = tc.CreateSession().GetValueSync().GetSession();
        {
            const TString query = fmt::format(R"sql(
                CREATE EXTERNAL DATA SOURCE s3_source WITH (
                    SOURCE_TYPE="ObjectStorage",
                    LOCATION="{insert_location}",
                    AUTH_METHOD="NONE"
                );
                )sql", "insert_location"_a = GetBucketLocation("test_read_write"));
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
        }

        const TString sql = R"sql(
            PRAGMA s3.UseRuntimeListing = "true";
            PRAGMA ydb.MaxTasksPerStage = "42";
            PRAGMA ydb.OverridePlanner = @@ [
                { "tx": 0, "stage": 0, "tasks": 42 }
            ] @@;

            INSERT INTO s3_source.`/test/` WITH (FORMAT = "parquet")
            SELECT * FROM s3_source.`test/` WITH (
                FORMAT = json_each_row,
                SCHEMA = (
                    key Utf8 NOT NULL,
                    value Utf8 NOT NULL
                )
            )
        )sql";

        auto queryClient = kikimr->GetQueryClient();
        TExecuteQueryResult queryResult =
            queryClient.ExecuteQuery(sql, TTxControl::NoTx(), TExecuteQuerySettings().StatsMode(EStatsMode::Full)).GetValueSync();

        UNIT_ASSERT_VALUES_EQUAL_C(queryResult.GetStatus(), NYdb::EStatus::SUCCESS, queryResult.GetIssues().ToString());
        UNIT_ASSERT(queryResult.GetStats());
        UNIT_ASSERT(queryResult.GetStats()->GetPlan());
        Cerr << "Plan: " << *queryResult.GetStats()->GetPlan() << Endl;
        NJson::TJsonValue plan;
        UNIT_ASSERT(NJson::ReadJsonTree(*queryResult.GetStats()->GetPlan(), &plan));

        const auto& sinkPlan = plan["Plan"]["Plans"][0];
        UNIT_ASSERT_VALUES_EQUAL(sinkPlan["Node Type"].GetStringSafe(), "Sink");
        UNIT_ASSERT(sinkPlan["Operators"].GetArraySafe().size() >= 1);
        const auto& sinkOp = sinkPlan["Operators"].GetArraySafe()[0];
        UNIT_ASSERT_VALUES_EQUAL(sinkOp["ExternalDataSource"].GetStringSafe(), "s3_source");
        UNIT_ASSERT_VALUES_EQUAL(sinkOp["Extension"].GetStringSafe(), ".parquet");

        const auto& readStagePlan = plan["Plan"]["Plans"][0]["Plans"][0];
        UNIT_ASSERT_VALUES_EQUAL(readStagePlan["Stats"]["Tasks"], 42);
    }

    Y_UNIT_TEST(S3ExportBoolViaExternalDataSource) {
        {
            Aws::S3::S3Client s3Client = MakeS3Client();
            CreateBucket("test_bool_export_cs", s3Client);
        }

        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        appConfig.MutableFeatureFlags()->SetEnableColumnshardBool(true);
        appConfig.MutableFeatureFlags()->SetEnableColumnStore(true);
        auto kikimr = NTestUtils::MakeKikimrRunner(appConfig);

        auto queryClient = kikimr->GetQueryClient();
        auto tableClient = kikimr->GetTableClient();
        auto session = tableClient.CreateSession().GetValueSync().GetSession();

        {
            const TString query = fmt::format(R"sql(
                CREATE EXTERNAL DATA SOURCE bool_sink_cs WITH (
                    SOURCE_TYPE="ObjectStorage",
                    LOCATION="{sink_location}",
                    AUTH_METHOD="NONE"
                );

                CREATE TABLE olap_bool_source (
                    id Int64 NOT NULL,
                    flag Bool,
                    PRIMARY KEY (id)
                ) WITH (STORE = COLUMN);
            )sql", "sink_location"_a = GetBucketLocation("test_bool_export_cs"));
            auto result = session.ExecuteSchemeQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            const TString ctas = R"sql(
                INSERT INTO olap_bool_source
                SELECT id, flag FROM AS_TABLE([
                    <|id: 1, flag: true|>,
                    <|id: 2, flag: false|>,
                    <|id: 3, flag: true|>,
                    <|id: 4, flag: false|>
                ]);
            )sql";
            auto res = queryClient.ExecuteQuery(ctas, TTxControl::NoTx()).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(res.GetStatus(), NYdb::EStatus::SUCCESS, res.GetIssues().ToString());
        }

        const TString sql = R"sql(
            INSERT INTO bool_sink_cs.`/export/`
            WITH (FORMAT = "parquet")
            SELECT id, flag FROM olap_bool_source
        )sql";

        auto execRes = queryClient.ExecuteQuery(sql, TTxControl::NoTx(), TExecuteQuerySettings().StatsMode(EStatsMode::Full)).GetValueSync();

        UNIT_ASSERT_VALUES_EQUAL_C(execRes.GetStatus(), NYdb::EStatus::SUCCESS, execRes.GetIssues().ToString());
        UNIT_ASSERT(execRes.GetStats());
        UNIT_ASSERT(execRes.GetStats()->GetPlan());

        Cerr << "Plan: " << *execRes.GetStats()->GetPlan() << Endl;
        NJson::TJsonValue plan;
        UNIT_ASSERT(NJson::ReadJsonTree(*execRes.GetStats()->GetPlan(), &plan));

        const auto& writeStagePlan = plan["Plan"]["Plans"][0]["Plans"][0];
        UNIT_ASSERT_VALUES_EQUAL(writeStagePlan["Node Type"].GetStringSafe(), "TableFullScan");

        const auto& sinkPlan = plan["Plan"]["Plans"][0];
        UNIT_ASSERT_VALUES_EQUAL(sinkPlan["Node Type"].GetStringSafe(), "Sink");
        UNIT_ASSERT(sinkPlan["Operators"].GetArraySafe().size() >= 1);

        const auto& sinkOp = sinkPlan["Operators"].GetArraySafe()[0];
        UNIT_ASSERT_VALUES_EQUAL(sinkOp["ExternalDataSource"].GetStringSafe(), "bool_sink_cs");
        UNIT_ASSERT_VALUES_EQUAL(sinkOp["Extension"].GetStringSafe(), ".parquet");

        const auto& root = plan["Plan"]["Plans"][0]["Plans"][0];
        std::function<bool(const NJson::TJsonValue&)> hasScanNode = [&](const NJson::TJsonValue& n) -> bool {
            const TString t = n["Node Type"].GetStringSafe();
            if (t == "TableFullScan" || t == "TableRangesScan" || t == "TablePointLookup" || t == "Read" || t == "Source") {
                return true;
            }

            if (n.GetMap().contains("Plans")) {
                const auto& arr = n["Plans"].GetArraySafe();
                for (const auto& child : arr) {
                    if (hasScanNode(child)) {
                        return true;
                    }
                }
            }
            return false;
        };

        UNIT_ASSERT_C(hasScanNode(root), "Scan/source node not found under write stage subtree");
    }
}

}   // namespace NKikimr::NKqp
