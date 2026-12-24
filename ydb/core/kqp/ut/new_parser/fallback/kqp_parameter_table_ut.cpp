#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>

namespace NKikimr::NKqp {
namespace {

using namespace NYdb;

struct TParameterTableFixture {
    TCapturedLog Logs{true};
    TKikimrRunner Kikimr;
    NQuery::TSession Session;
    bool Native;
    ui32 QueryIndex = 0;

    explicit TParameterTableFixture(bool native, bool allowOptimizerFallback = false)
        : Kikimr(Settings(native, allowOptimizerFallback))
        , Session(Kikimr.GetQueryClient().GetSession().GetValueSync().GetSession())
        , Native(native)
    {}

    TKikimrSettings Settings(bool native, bool allowOptimizerFallback) {
        NKikimrConfig::TAppConfig app;
        // The KQP proxy initializes YQL's filter during bootstrap, before the
        // runner applies LogSettings to the actor logger. Configure both filters.
        auto* yqlLog = app.MutableLogConfig()->AddEntry();
        yqlLog->SetComponent("KQP_YQL");
        yqlLog->SetLevel(NActors::NLog::PRI_INFO);
        auto* config = app.MutableTableServiceConfig();
        config->SetEnableNewYqlParser(native);
        config->SetEnableNewRBO(true);
        config->SetEnableFallbackOnRowTables(false);
        config->SetEnableFallbackOnDML(false);
        config->SetEnableFallbackOnMultipleStatements(false);
        config->SetEnableFallbackToYqlOptimizer(allowOptimizerFallback);
        config->SetEnableIndexStreamWrite(true);
        config->SetEnableNewRBOPhysicalStagePeephole(false);
        config->SetCompileQueryCacheSize(0);
        auto settings = TKikimrSettings(app).SetWithSampleTables(false).SetLogCapture(Logs);
        settings.LogSettings = TTestLogSettings().AddLogPriority(NKikimrServices::KQP_YQL, NActors::NLog::PRI_INFO);
        settings.LogSettings->DefaultLogPriority = NActors::NLog::PRI_CRIT;
        return settings;
    }

    void CreateTable() {
        auto session = Kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const auto result = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/T` (
                pk Int64, s Int64, v Int64,
                PRIMARY KEY (pk),
                INDEX idx GLOBAL SYNC ON (s)
            );
        )").GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    NQuery::TExecuteQueryResult Execute(const TString& sql, const TParams& params = TParamsBuilder().Build(),
        TStringBuf fallbackReason = {}) {
        // The LRU retains one entry even with CompileQueryCacheSize=0. Use a
        // distinct query text so every request must exercise schema resolution.
        const TString query = TStringBuilder() << sql << "\n-- AS_TABLE request " << ++QueryIndex;
        const auto start = Logs.Snapshot().size();
        auto result = Session.ExecuteQuery(query, NQuery::TTxControl::BeginTx().CommitTx(), params,
            NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Basic)).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), sql << ": " << result.GetIssues().ToString());
        UNIT_ASSERT(result.GetStats());
        UNIT_ASSERT_C(!TProtoAccessor::GetProto(*result.GetStats()).compilation().from_cache(), query);
        if (Native) {
            const auto deadline = TInstant::Now() + TDuration::Seconds(10);
            const TStringBuf expected = fallbackReason.empty()
                ? "New YQL native execution contract built" : "New YQL frontend fallback:";
            TString text;
            do {
                text = Logs.Snapshot().substr(start);
                if (text.Contains(expected)) { break; }
                Sleep(TDuration::MilliSeconds(10));
            } while (TInstant::Now() < deadline);
            // Optimizer success alone cannot distinguish native lowering from
            // a frontend fallback that subsequently uses the same optimizer.
            UNIT_ASSERT_C(text.Contains(expected), query << "\n" << text);
            if (fallbackReason.empty()) {
                UNIT_ASSERT_C(!text.Contains("New YQL parser fallback:") && !text.Contains("New YQL frontend fallback:"),
                    query << "\n" << text);
            } else {
                UNIT_ASSERT_C(text.Contains(fallbackReason), query << "\n" << text);
                UNIT_ASSERT_C(!text.Contains("New YQL native execution contract built"), query << "\n" << text);
            }
        }
        return result;
    }
};

TParams KeyParameter(i64 key) {
    return TParamsBuilder().AddParam("$rows").BeginList()
        .AddListItem().BeginStruct().AddMember("pk").Int64(key).EndStruct()
        .EndList().Build().Build();
}

void CheckResult(const NQuery::TExecuteQueryResult& result, const TVector<TString>& columns, TStringBuf expected) {
    UNIT_ASSERT_VALUES_EQUAL(result.GetResultSets().size(), 1);
    const auto& rows = result.GetResultSet(0);
    UNIT_ASSERT_VALUES_EQUAL(rows.GetColumnsMeta().size(), columns.size());
    for (size_t i = 0; i < columns.size(); ++i) {
        UNIT_ASSERT_VALUES_EQUAL(rows.GetColumnsMeta()[i].Name, columns[i]);
    }
    UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(rows), expected);
}

} // namespace

Y_UNIT_TEST_SUITE(KqpNewYqlParameterTable) {
    Y_UNIT_TEST_TWIN(ComputedAsTableNullFields, Native) {
        // The requested frontend fallback also needs the normal optimizer
        // retry: the legacy RBO importer does not accept OrderedMap sources.
        TParameterTableFixture f(Native, true);
        CheckResult(f.Execute("SELECT v FROM AS_TABLE(ListMap([1, 2], "
            "($i) -> { RETURN AsStruct(NULL AS v); }));", TParamsBuilder().Build(), "AS_TABLE fields with Null type"),
            {"v"}, "[[#];[#]]");
    }

    Y_UNIT_TEST_TWIN(ComputedAsTableTypedNullFields, Native) {
        TParameterTableFixture f(Native, !Native);
        CheckResult(f.Execute("SELECT v FROM AS_TABLE(ListMap([1, 2], "
            "($i) -> { RETURN AsStruct(CAST(NULL AS Int64) AS v); }));"), {"v"}, "[[#];[#]]");
        CheckResult(f.Execute("SELECT v FROM AS_TABLE([AsStruct(NULL AS v), AsStruct(1 AS v)]) ORDER BY v;"),
            {"v"}, "[[#];[[1]]]");
    }

    Y_UNIT_TEST(ComputedAsTableInsertMatchesLegacy) {
        TVector<TString> legacy;
        for (const bool native : {false, true}) {
            TParameterTableFixture f(native, !native);
            auto session = f.Kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
            const auto schema = session.ExecuteSchemeQuery(R"(
                CREATE TABLE `/Root/Repro` (
                    id Uint32 NOT NULL,
                    _period Timestamp64,
                    _recordertref String,
                    _recorderrref String,
                    _lineno Decimal(9,0),
                    PRIMARY KEY (id)
                );
            )").GetValueSync();
            UNIT_ASSERT_C(schema.IsSuccess(), schema.GetIssues().ToString());
            for (const TString range : {"1u, 5001u", "665574u, 665578u"}) {
                f.Execute(TString(R"(
                    INSERT INTO `/Root/Repro` SELECT
                        i AS id,
                        CAST("2026-04-30T00:00:00Z" AS Timestamp64) AS _period,
                        "TYPE" AS _recordertref,
                        IF(i <= 665575u, "SYNTH-DOC-000001",
                            "SYNBG-" || CAST(1000000000u + (i - 1u) / 100u AS String)) AS _recorderrref,
                        CAST(IF(i <= 665575u, i, 1u + (i - 1u) % 100u) AS Decimal(9,0)) AS _lineno
                    FROM AS_TABLE(ListMap(ListFromRange()").append(range).append(R"(),
                        ($i) -> { RETURN AsStruct($i AS i); }));
                )"));
            }
            CheckResult(f.Execute("SELECT COUNT(*) AS n FROM `/Root/Repro`;"), {"n"}, "[[5004u]]");
            size_t index = 0;
            for (const TString query : {
                    "SELECT id, _period, _recordertref, _recorderrref, _lineno FROM `/Root/Repro` "
                        "WHERE id IN (1u, 5000u, 665574u, 665575u, 665576u, 665577u) ORDER BY id;",
                    "SELECT _recorderrref FROM `/Root/Repro` WHERE id = 665576u;"}) {
                const auto result = FormatResultSetYson(f.Execute(query).GetResultSet(0));
                if (!native) { legacy.push_back(result); }
                else { UNIT_ASSERT_VALUES_EQUAL_C(result, legacy.at(index), query); }
                ++index;
            }
        }
    }

    Y_UNIT_TEST_TWIN(ComputedAsTableBindingsAndEmptyLists, Native) {
        TParameterTableFixture f(Native, !Native);
        CheckResult(f.Execute(R"(
            $mapper = ($i) -> { $row = AsStruct($i AS i, 'x' AS v); RETURN $row; };
            $rows = ListMap(ListFromRange(1u, 3u), $mapper);
            $mapper = ($i) -> { RETURN AsStruct($i AS changed); };
            SELECT r.v, r.i FROM AS_TABLE($rows) AS r ORDER BY r.i;
        )"), {"v", "i"}, "[[\"x\";1u];[\"x\";2u]]");
        CheckResult(f.Execute(R"(
            SELECT r.i FROM AS_TABLE(ListMap(ListFromRange(1u, 1u),
                ($i) -> { RETURN AsStruct($i AS i); })) AS r;
        )"), {"i"}, "[]");
        CheckResult(f.Execute("SELECT COUNT(*) AS n FROM AS_TABLE(ListMap([1, 2], ($i) -> { RETURN AsStruct(); }));"),
            {"n"}, "[[2u]]");
        CheckResult(f.Execute("SELECT a, b FROM AS_TABLE(AsList(AsStruct(1 AS a, 'x' AS b), "
            "AsStruct('y' AS b, 2l AS a))) ORDER BY a;"), {"a", "b"}, "[[1;\"x\"];[2;\"y\"]]");
        CheckResult(f.Execute("SELECT * FROM AS_TABLE(List_Map([1u], "
            "($i) -> { RETURN As_Struct('x' AS z, $i AS a); }));"), {"a", "z"}, "[[1u;\"x\"]]");
    }

    Y_UNIT_TEST_TWIN(SdkSchemaSelect, Native) {
        TParameterTableFixture f(Native);
        const auto rows = TParamsBuilder().AddParam("$rows").BeginList()
            .AddListItem().BeginStruct().AddMember("id").Int64(2).AddMember("value").OptionalString("two").EndStruct()
            .AddListItem().BeginStruct().AddMember("id").Int64(1).AddMember("value").EmptyOptional(EPrimitiveType::String).EndStruct()
            .EndList().Build().Build();
        const TString query = "SELECT r.value, r.id FROM AS_TABLE($rows) AS r WHERE r.id > 0 ORDER BY r.id;";
        CheckResult(f.Execute(query, rows), {"value", "id"}, "[[#;1];[[\"two\"];2]]");

        const auto empty = TParamsBuilder().AddParam("$rows")
            .EmptyList(TTypeBuilder().BeginStruct()
                .AddMember("id").Primitive(EPrimitiveType::Int64)
                .AddMember("value").BeginOptional().Primitive(EPrimitiveType::String).EndOptional()
                .EndStruct().Build()).Build().Build();
        CheckResult(f.Execute(query, empty), {"value", "id"}, "[]");
    }

    // Based on KqpRboIndexReturning::ManyEmptyReturningClauses. Each request
    // contains one DELETE, so multi-statement fallback cannot hide AS_TABLE.
    Y_UNIT_TEST_TWIN(SdkSchemaDeleteReturning, Native) {
        TParameterTableFixture f(Native);
        f.CreateTable();
        f.Execute("UPSERT INTO `/Root/T` (pk, s, v) VALUES (1, 10, 100);");

        const TString all = "DELETE FROM `/Root/T` ON SELECT * FROM AS_TABLE($rows) RETURNING v, pk, s;";
        CheckResult(f.Execute(all, KeyParameter(0)), {"v", "pk", "s"}, "[]");
        const auto empty = TParamsBuilder().AddParam("$rows")
            .EmptyList(TTypeBuilder().BeginStruct().AddMember("pk").Primitive(EPrimitiveType::Int64)
                .EndStruct().Build()).Build().Build();
        CheckResult(f.Execute(all, empty), {"v", "pk", "s"}, "[]");
        CheckResult(f.Execute(all, KeyParameter(1)), {"v", "pk", "s"}, "[[[100];[1];[10]]]");
        CheckResult(f.Execute("DELETE FROM `/Root/T` ON SELECT * FROM AS_TABLE($rows) RETURNING pk;",
            KeyParameter(1)), {"pk"}, "[]");
        CheckResult(f.Execute("SELECT pk, s, v FROM `/Root/T`;"), {"pk", "s", "v"}, "[]");
        CheckResult(f.Execute("SELECT pk, s FROM `/Root/T/idx/indexImplTable`;"), {"pk", "s"}, "[]");
    }

    // Based on UpdateIndexKeyChangeWithReturningVerifyIndex; supply the update
    // source schema exclusively through the SDK, with one statement per request.
    Y_UNIT_TEST_TWIN(SdkSchemaUpdateIndexReturning, Native) {
        TParameterTableFixture f(Native);
        f.CreateTable();
        f.Execute("UPSERT INTO `/Root/T` (pk, s, v) VALUES (1, 10, 100);");
        const auto rows = TParamsBuilder().AddParam("$rows").BeginList()
            .AddListItem().BeginStruct().AddMember("pk").Int64(1).AddMember("s").Int64(20).EndStruct()
            .EndList().Build().Build();
        CheckResult(f.Execute("UPDATE `/Root/T` ON SELECT * FROM AS_TABLE($rows) RETURNING pk, s, v;", rows),
            {"pk", "s", "v"}, "[[[1];[20];[100]]]");
        CheckResult(f.Execute("SELECT pk, s, v FROM `/Root/T`;"), {"pk", "s", "v"}, "[[[1];[20];[100]]]");
        CheckResult(f.Execute("SELECT pk, s FROM `/Root/T/idx/indexImplTable`;"), {"pk", "s"}, "[[[1];[20]]]");
    }
}

} // namespace NKikimr::NKqp
