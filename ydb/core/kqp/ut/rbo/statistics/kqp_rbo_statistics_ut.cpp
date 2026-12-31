#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include "helpers/kqp_analyzed_benchmarks.h"
#include <yql/essentials/core/minsketch/count_min_sketch.h>
#include <yql/essentials/public/langver/yql_langver.h>
#include <ydb/core/statistics/ut_common/ut_common.h>

#include <library/cpp/json/json_reader.h>
#include <library/cpp/testing/common/env.h>

#include <util/stream/file.h>

namespace NKikimr::NKqp {
Y_UNIT_TEST_SUITE(KqpRboStatistics) {
    // a and b are equal on every row, so a = 7 AND b = 7 keeps a tenth of the table, 2000 rows. The independence of a
    // and b gives a hundredth, 200; the tuple histogram over (a, b) estimates the conjuncts together.
    void CheckTupleHistogramFilterCardinality(bool decimal) {
        constexpr ui64 rowsCount = 20000;
        NStat::TTestEnv env(1, 1, true, [](Tests::TServerSettings& settings) {
            auto* config = settings.AppConfig->MutableTableServiceConfig();
            config->SetEnableNewRBO(true);
            config->SetEnableFallbackOnRowTables(false);
            config->SetEnableFallbackOnDML(false);
            config->SetEnableFallbackToYqlOptimizer(false);
            config->SetEnableFallbackOnMultipleStatements(false);
            config->SetDefaultLangVer(NYql::GetMaxLangVersion());
            config->SetBackportMode(NKikimrConfig::TTableServiceConfig_EBackportMode_All);
        });
        const TString database = NStat::CreateDatabase(env, "Database");
        NYdb::TDriver driver(NYdb::TDriverConfig().SetEndpoint(env.GetEndpoint()).SetDatabase(database)
            .SetDiscoveryMode(NYdb::EDiscoveryMode::Off));
        NYdb::NQuery::TQueryClient client(driver);
        auto sessionResult = client.GetSession().GetValueSync();
        UNIT_ASSERT_C(sessionResult.IsSuccess(), sessionResult.GetIssues().ToString());
        auto session = sessionResult.GetSession();
        const auto run = [&](const TString& query) {
            const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), query << "\n" << result.GetIssues().ToString());
        };
        const auto explain = [&](const TString& query) {
            const auto explained = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain)).GetValueSync();
            UNIT_ASSERT_C(explained.IsSuccess(), explained.GetIssues().ToString());
            return TString(*explained.GetStats()->GetPlan());
        };

        const TString table = database + "/t";
        const TString columnType = decimal ? "Decimal(12,2)" : "Uint64";
        run("CREATE TABLE `" + table + "` (id Uint64 NOT NULL, a " + columnType + ", b " + columnType + ", payload String, "
            "PRIMARY KEY (id), STATISTICS a_b ON (a, b) WITH (EQ_HEIGHT_HISTOGRAM));");

        NYdb::NTable::TTableClient tableClient(driver);
        const TString payload(100, 'p');
        constexpr ui64 batch = 5000;
        for (ui64 start = 0; start < rowsCount; start += batch) {
            NYdb::TValueBuilder rows;
            rows.BeginList();
            for (ui64 i = start; i < start + batch; ++i) {
                auto& row = rows.AddListItem().BeginStruct().AddMember("id").Uint64(i);
                for (const char* column : {"a", "b"}) {
                    if (decimal) {
                        row.AddMember(column).BeginOptional()
                            .Decimal(NYdb::TDecimalValue(ToString(i % 10) + ".50", 12, 2)).EndOptional();
                    } else {
                        row.AddMember(column).OptionalUint64(i % 10);
                    }
                }
                row.AddMember("payload").OptionalString(payload).EndStruct();
            }
            rows.EndList();
            const auto upserted = tableClient.BulkUpsert(table, rows.Build()).GetValueSync();
            UNIT_ASSERT_C(upserted.IsSuccess(), upserted.GetIssues().ToString());
        }

        // The row count of the table reaches the optimizer with a delay
        const TString fullRows = TStringBuilder() << "\"E-Rows\":" << rowsCount;
        bool rowsKnown = false;
        for (int attempt = 0; attempt < 180 && !rowsKnown; ++attempt) {
            rowsKnown = explain("SELECT id FROM `" + table + "`;").Contains(fullRows);
            if (!rowsKnown) {
                Sleep(TDuration::Seconds(1));
            }
        }
        UNIT_ASSERT_C(rowsKnown, "the row count of " << table << " did not reach the optimizer");
        run("ANALYZE `" + table + "`;");

        const TString literal = decimal ? "Decimal(\"7.50\", 12, 2)" : "7";
        const TString plan = explain("SELECT payload FROM `" + table + "` WHERE a = " + literal + " AND b = " + literal + ";");
        Cerr << plan << Endl;
        // Some operator of the plan carries the filter's estimate
        bool found = false;
        for (size_t pos = plan.find("\"E-Rows\":"); pos != TString::npos; pos = plan.find("\"E-Rows\":", pos + 1)) {
            const double rows = FromString<double>(plan.substr(pos + 9, plan.find_first_of(",}", pos + 9) - pos - 9));
            found = found || (rows > 1800 && rows < 2200);
        }
        UNIT_ASSERT_C(found, plan);
    }

    Y_UNIT_TEST(TupleHistogramFilterCardinality) {
        CheckTupleHistogramFilterCardinality(false);
    }

    Y_UNIT_TEST(TupleHistogramFilterCardinalityDecimal) {
        CheckTupleHistogramFilterCardinality(true);
    }

    Y_UNIT_TEST(RejectStatisticsScaleMismatch) {
        // Validation runs before the fixture starts actors or invokes the CLI.
        UNIT_ASSERT_EXCEPTION_CONTAINS(LoadTpchAndAnalyze(1.0), yexception, "require scale 0.1");
        UNIT_ASSERT_EXCEPTION_CONTAINS(LoadTpcdsAndAnalyze(0.01, true), yexception, "require scale 0.1");
    }

    Y_UNIT_TEST(ExplainTpchFilterAfterAnalyze) {
        // Generate a small, self-contained dataset with real row and column
        // statistics, pinning only base counts and sizes from the JSON snapshot.
        // Keep the owning fixture alive while using its session.
        constexpr double scale = 0.1;
        auto benchmark = LoadTpchAndAnalyze(scale);
        auto& session = benchmark->GetSession();

        // Establish ground truth independently of both the optimizer and CMS.
        // Only these counting queries execute; the query under test is explained.
        const auto countRows = [&](const TString& query) {
            const auto result = session.ExecuteQuery(query,
                NYdb::NQuery::TTxControl::BeginTx(NYdb::NQuery::TTxSettings::SerializableRW()).CommitTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            NYdb::TResultSetParser parser(result.GetResultSet(0));
            UNIT_ASSERT(parser.TryNextRow());
            return parser.ColumnParser(0).GetUint64();
        };
        const auto actualRows = countRows("SELECT COUNT(*) FROM `tpch/customer`;");
        const auto actualFilteredRows = countRows(R"(
            SELECT COUNT(*) FROM `tpch/customer` WHERE c_mktsegment = 'HOUSEHOLD';
        )");
        UNIT_ASSERT_VALUES_EQUAL(actualRows, 15000); // TPCH customer at scale 0.1.
        UNIT_ASSERT_GT(actualFilteredRows, 0);
        UNIT_ASSERT_LT(actualFilteredRows, actualRows);

        auto& runtime = benchmark->GetRuntime();
        const auto customerId = NStat::ResolvePathId(runtime, benchmark->GetTablePath("customer"));
        UNIT_ASSERT_VALUES_EQUAL(benchmark->GetRowCount("customer"), actualRows);
        // Check that ANALYZE collected the complete customer population and all
        // five market segments, rather than relying on fallback selectivities.
        const auto columnStats = NStat::GetStatistics(runtime, customerId,
            NStat::EStatType::SIMPLE_COLUMN, {5}); // c_mktsegment in the CLI TPCH schema.
        UNIT_ASSERT_VALUES_EQUAL(columnStats.size(), 1);
        UNIT_ASSERT(columnStats[0].Success && columnStats[0].SimpleColumn.Data);
        UNIT_ASSERT_VALUES_EQUAL(columnStats[0].SimpleColumn.Data->GetCount(), actualRows);
        UNIT_ASSERT_VALUES_EQUAL(columnStats[0].SimpleColumn.Data->GetCountDistinct(), 5);

        // Probe the persisted sketch directly. The expected frequency comes
        // from the data, so this also detects a missing or stale column sketch.
        const auto sketches = NStat::GetStatistics(runtime, customerId,
            NStat::EStatType::COUNT_MIN_SKETCH, {5});
        UNIT_ASSERT_VALUES_EQUAL(sketches.size(), 1);
        UNIT_ASSERT(sketches[0].Success && sketches[0].CountMinSketch.CountMin);
        const TString segment = "HOUSEHOLD";
        UNIT_ASSERT_VALUES_EQUAL(
            sketches[0].CountMinSketch.CountMin->Probe(segment.data(), segment.size()), actualFilteredRows);

        const auto result = session.ExecuteQuery(R"(
            PRAGMA YqlSelect = 'force';
            SELECT c_custkey, c_name
            FROM `tpch/customer`
            WHERE c_mktsegment = 'HOUSEHOLD';
        )", NYdb::NQuery::TTxControl::NoTx(),
            NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain)).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT(result.GetStats() && result.GetStats()->GetPlan());
        const TString plan(*result.GetStats()->GetPlan());
        // Retain the complete Explain JSON as a test artifact for investigating
        // estimation failures, including details absent from SimplifiedPlan.
        GetOutputPath().MkDirs();
        const auto outputPath = GetOutputPath().Child("tpch_filter.explain.json");
        TOFStream output(outputPath);
        output << plan << Endl;
        output.Finish();
        Cerr << "Actual rows: " << actualRows << ", HOUSEHOLD rows: " << actualFilteredRows << Endl
            << "Explain JSON: " << outputPath << Endl << plan << Endl;

        NJson::TJsonValue json;
        UNIT_ASSERT(NJson::ReadJsonTree(plan, &json, true));
        const auto& simplified = json.GetMapSafe().at("SimplifiedPlan");
        const auto filter = FindPlanNodeByKv(simplified, "Name", "Filter");
        const auto read = FindPlanNodeByKv(simplified, "Table", "customer");
        UNIT_ASSERT_C(filter.IsDefined(), plan);
        UNIT_ASSERT_C(read.IsDefined(), plan);
        // Verify both base cardinality and filter selectivity. At scale 0.1 the
        // actual HOUSEHOLD count is 3009, distinguishable from the uniform 3000
        // estimate obtained using only the five distinct segment values.
        UNIT_ASSERT_VALUES_EQUAL_C(read.GetMapSafe().at("E-Rows").GetDoubleSafe(), actualRows, plan);
        UNIT_ASSERT_DOUBLES_EQUAL_C(filter.GetMapSafe().at("E-Rows").GetDoubleSafe(), actualFilteredRows, 0.01, plan);
        // The scan projects a subset of customer's eight columns. Its size
        // must use the captured byte_size even while selectivity uses the CMS.
        const auto readColumns = read.GetMapSafe().at("ReadColumns").GetArraySafe().size();
        UNIT_ASSERT_DOUBLES_EQUAL_C(read.GetMapSafe().at("E-Size").GetDoubleSafe(),
            benchmark->GetByteSize("customer") * (static_cast<double>(readColumns) / 8), 0.01, plan);
    }
}

} // namespace NKikimr::NKqp
