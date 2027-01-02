#include <ydb/core/kqp/ut/common/kqp_rbo_ut_settings.h>
#include <ydb/core/kqp/ut/common/kqp_simulated_tenant_ut.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/change_exchange/change_exchange.h>
#include <ydb/core/cms/console/console.h>
#include <ydb/core/cms/console/events/configs_dispatcher.h>
#include <ydb/core/grpc_services/local_rpc/local_rpc.h>
#include <ydb/core/grpc_services/rpc_table_expression_preparation.h>
#include <ydb/core/grpc_services/service_table.h>
#include <ydb/core/kqp/common/compilation/column_expressions.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/kqp/compile_service/kqp_column_expression_validation.h>
#include <ydb/core/kqp/provider/yql_kikimr_provider.h>
#include <ydb/core/scheme/scheme_type_info.h>
#include <ydb/core/protos/generated_column.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/tx/data_events/events.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/base/appdata.h>
#include <ydb/core/base/statestorage.h>
#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/mind/tenant_pool.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/library/yql/dq/transform/yql_common_dq_transform.h>
#include <yql/essentials/parser/pg_wrapper/interface/type_desc.h>
#include <yql/essentials/public/issue/yql_issue_message.h>

#include <ydb/public/api/grpc/ydb_table_v1.grpc.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/draft/ydb_backup.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/operation/operation.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>

#include <library/cpp/json/json_reader.h>
#include <library/cpp/random_provider/random_provider.h>
#include <util/generic/is_in.h>
#include <util/generic/scope.h>

#include <grpcpp/client_context.h>
#include <grpcpp/create_channel.h>
#include <grpcpp/security/credentials.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <functional>
#include <initializer_list>
#include <map>
#include <optional>
#include <utility>

namespace NKikimr::NKqp {

using namespace NYdb;
using namespace NYdb::NQuery;

namespace {

struct TFixtureOptions {
    bool FeatureFlagEnabled = true;
    bool GeneratedStored = false;
};

NKikimrConfig::TAppConfig DefaultExprAppConfig(const TFixtureOptions& options = {}) {
    NKikimrConfig::TAppConfig appConfig;
    appConfig.MutableFeatureFlags()->SetEnableDefaultFromExpression(options.FeatureFlagEnabled);
    appConfig.MutableFeatureFlags()->SetEnableGeneratedStored(options.GeneratedStored);
    return appConfig;
}

// A volatile expression stays on the write path; multiplying its result by zero
// keeps the value predictable so the tests can assert exact rows
constexpr const char* DefaultExpr = "RandomNumber(1) * 0ul + 42ul";

// Distinct ranges make a draw from an earlier execution detectable without probabilities.
class TScopedEpochRandomProvider {
    class TProvider final : public IRandomProvider {
    public:
        explicit TProvider(TIntrusivePtr<IRandomProvider> original)
            : Original(std::move(original))
        {}

        TGUID GenGuid() noexcept override { return Original->GenGuid(); }
        TGUID GenUuid4() noexcept override { return Original->GenUuid4(); }
        ui64 GenRand() noexcept override {
            return (Epoch.load() << 60) | (Counter.fetch_add(1) & ((ui64(1) << 60) - 1));
        }

        std::atomic<ui64> Epoch{0};

    private:
        TIntrusivePtr<IRandomProvider> Original;
        std::atomic<ui64> Counter{0};
    };

public:
    TScopedEpochRandomProvider()
        : Original(TAppData::RandomProvider)
        , Provider(MakeIntrusive<TProvider>(Original))
    {
        TAppData::RandomProvider = Provider;
    }

    ~TScopedEpochRandomProvider() {
        TAppData::RandomProvider = Original;
    }

    void SetEpoch(ui64 epoch) { Provider->Epoch.store(epoch); }

private:
    TIntrusivePtr<IRandomProvider> Original;
    TIntrusivePtr<TProvider> Provider;
};

class TTestFixture {
    template <typename TCall>
    auto RunCall(TCall&& call) {
        if (Kikimr.GetTestServer().GetRuntime()->IsRealThreads()) {
            return call();
        }
        return Kikimr.RunCall(std::forward<TCall>(call));
    }

    TExecuteQueryResult Execute(const std::string& query) {
        return RunCall([&] { return Session.ExecuteQuery(query, TTxControl::NoTx()).ExtractValueSync(); });
    }

public:
    explicit TTestFixture(const TFixtureOptions& options = {})
        : TTestFixture(TKikimrSettings(DefaultExprAppConfig(options)).SetWithSampleTables(false))
    {
    }

    explicit TTestFixture(const TKikimrSettings& settings)
        : Kikimr(settings)
        , Db(Kikimr.GetQueryClient())
        , Session(RunCall([&] { return Db.GetSession().ExtractValueSync().GetSession(); }))
    {
    }

    void Exec(const std::string& query) {
        auto result = Execute(query);
        UNIT_ASSERT_C(result.IsSuccess(), "query failed: " << query << "\n" << result.GetIssues().ToString());
    }

    TString Rejects(const std::string& query, const TString& expectedError) {
        auto result = Execute(query);
        UNIT_ASSERT_C(!result.IsSuccess(), "expected the query to be rejected: " << query);
        const TString issues = result.GetIssues().ToString();
        UNIT_ASSERT_STRING_CONTAINS_C(issues, expectedError, "query: " << query);
        return issues;
    }

    void RejectsWithStatus(const std::string& query, EStatus expectedStatus) {
        auto result = Execute(query);
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), expectedStatus, query << "\n" << result.GetIssues().ToString());
    }

    void Check(const std::string& query, const TString& expected) {
        CompareYson(expected, QueryYson(query));
    }

    void CheckUnordered(const std::string& query, const TString& expected) {
        CompareYsonUnordered(expected, QueryYson(query), TStringBuilder() << "unexpected rows for: " << query);
    }

    TString QueryYson(const std::string& query) {
        auto result = Execute(query);
        UNIT_ASSERT_C(result.IsSuccess(), "query failed: " << query << "\n" << result.GetIssues().ToString());
        return FormatResultSetYson(result.GetResultSet(0));
    }

    void CheckEventually(const std::string& query, const TString& expected) {
        TString actual;
        TString issues;
        const TString normalizedExpected = ReformatYson(expected);
        for (ui32 attempt = 0; attempt < 100; ++attempt) {
            auto result = Session.ExecuteQuery(
                query, TTxControl::BeginTx(TTxSettings::StaleRO()).CommitTx()).GetValueSync();
            issues = result.GetIssues().ToString();
            if (result.IsSuccess()) {
                actual = FormatResultSetYson(result.GetResultSet(0));
                if (ReformatYson(actual) == normalizedExpected) {
                    return;
                }
            }
            Sleep(TDuration::MilliSeconds(100));
        }
        UNIT_FAIL("eventual query result did not converge: " << query
            << "\nexpected: " << expected << "\nactual: " << actual << "\nissues: " << issues);
    }

    ui64 QueryUint64(const std::string& query) {
        auto result = Session.ExecuteQuery(query, TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), "query failed: " << query << "\n" << result.GetIssues().ToString());

        TResultSetParser parser(result.GetResultSet(0));
        UNIT_ASSERT_C(parser.TryNextRow(), "query returned no rows: " << query);
        return parser.ColumnParser(0).GetUint64();
    }

    TString ExplainAst(const std::string& query) {
        auto settings = TExecuteQuerySettings().ExecMode(EExecMode::Explain);
        auto result = Session.ExecuteQuery(query, TTxControl::NoTx(), settings).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), "explain failed: " << query << "\n" << result.GetIssues().ToString());
        UNIT_ASSERT_C(result.GetStats().has_value(), "no stats for: " << query);
        const auto ast = result.GetStats()->GetAst();
        UNIT_ASSERT_C(ast.has_value(), "no AST for: " << query);
        return TString(*ast);
    }

    void CheckTargetReadCount(const std::string& query, size_t expected) {
        const TString ast = ExplainAst(query);
        size_t actual = 0;
        for (const TStringBuf callable : {"(KqpCnStreamLookup ", "(KqpCnLookupTable ", "(KqpLookupTable ",
                "(KqpReadTable ", "(KqpReadTableRanges ", "(KqpRowsSourceSettings "}) {
            for (size_t pos = ast.find(callable); pos != TString::npos; pos = ast.find(callable, pos + callable.size())) {
                ++actual;
            }
        }
        UNIT_ASSERT_VALUES_EQUAL_C(actual, expected, "target reads for: " << query << "\nAST:\n" << ast);
    }

    // The column description as SchemeShard persisted it
    NKikimrSchemeOp::TColumnDescription ColumnDesc(const std::string& path, const std::string& column) {
        auto describe = RunCall([&] { return Kikimr.GetTestClient().Ls(TString(path)); });
        const auto& table = describe->Record.GetPathDescription().GetTable();
        for (const auto& col : table.GetColumns()) {
            if (col.GetName() == column) {
                return col;
            }
        }
        UNIT_FAIL("column '" << column << "' not found in " << path);
        return {};
    }

    std::string ShowCreateTable(const std::string& path) {
        const std::string query = "SHOW CREATE TABLE `" + path + "`;";
        auto result = Execute(query);
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        TResultSetParser parser(result.GetResultSet(0));
        UNIT_ASSERT(parser.TryNextRow());
        auto ddl = parser.ColumnParser("CreateQuery").GetOptionalUtf8();
        UNIT_ASSERT_C(ddl.has_value(), "SHOW CREATE TABLE returned an empty CreateQuery");
        return *ddl;
    }

    void RestartSchemeShard(const std::string& tablePath) {
        RestartSchemeShardAndSyncCache(*Kikimr.GetTestServer().GetRuntime(), TString(tablePath));
    }

    void DisableExpressionDefaults(const std::string& tablePath) {
        auto& runtime = *Kikimr.GetTestServer().GetRuntime();
        for (ui32 node = 0; node < runtime.GetNodeCount(); ++node) {
            runtime.GetAppData(node).FeatureFlags.SetEnableDefaultFromExpression(false);
        }
        RestartSchemeShard(tablePath);
        Session = Db.GetSession().GetValueSync().GetSession();
    }

    template <typename TUpdate>
    void UpdateTableServiceConfig(TUpdate update) {
        auto& server = Kikimr.GetTestServer();
        auto& runtime = *server.GetRuntime();
        auto appConfig = *server.GetSettings().AppConfig;
        update(*appConfig.MutableTableServiceConfig());

        const auto edge = runtime.AllocateEdgeActor();
        const auto nodeId = runtime.GetNodeId();
        for (const auto service : {MakeKqpCompileServiceID(nodeId), MakeKqpProxyID(nodeId)}) {
            auto request = MakeHolder<NConsole::TEvConsole::TEvConfigNotificationRequest>();
            *request->Record.MutableConfig() = appConfig;
            runtime.Send(service, edge, request.Release());
            UNIT_ASSERT(runtime.GrabEdgeEvent<NConsole::TEvConsole::TEvConfigNotificationResponse>(edge, TDuration::Seconds(30)));
        }

        auto session = RunCall([&] { return Db.GetSession().ExtractValueSync(); });
        UNIT_ASSERT_C(session.IsSuccess(), session.GetIssues().ToString());
        Session = session.GetSession();
    }

    void DisableCompileTimeDefaults() {
        UpdateTableServiceConfig([](auto& config) { config.SetEnableCompileTimeDefaults(false); });
    }

    TVector<NJson::TJsonValue> ReadChangefeedMessages(size_t expectedCount) {
        return RunCall([&] {
            NTopic::TTopicClient topicClient(Kikimr.GetDriver());
            NTopic::TReadSessionSettings settings;
            settings.ConsumerName("test_consumer");
            settings.AppendTopics(NTopic::TTopicReadSettings().Path("/Root/TestTable/feed"));
            auto reader = topicClient.CreateReadSession(settings);

            TVector<NJson::TJsonValue> messages;
            const auto deadline = TInstant::Now() + TDuration::Seconds(20);
            while (messages.size() < expectedCount) {
                const auto now = TInstant::Now();
                if (now >= deadline || !reader->WaitEvent().Wait(deadline - now)) {
                    break;
                }
                for (auto& event : reader->GetEvents(false)) {
                    if (auto* start = std::get_if<NTopic::TReadSessionEvent::TStartPartitionSessionEvent>(&event)) {
                        start->Confirm();
                    } else if (auto* data = std::get_if<NTopic::TReadSessionEvent::TDataReceivedEvent>(&event)) {
                        for (const auto& message : data->GetMessages()) {
                            auto& json = messages.emplace_back();
                            UNIT_ASSERT_C(NJson::ReadJsonTree(message.GetData(), &json), message.GetData());
                        }
                        data->Commit();
                    } else if (auto* closed = std::get_if<NTopic::TSessionClosedEvent>(&event)) {
                        UNIT_FAIL(closed->GetIssues().ToString());
                    }
                }
            }
            UNIT_ASSERT_VALUES_EQUAL_C(messages.size(), expectedCount, "changefeed message count");
            return messages;
        });
    }

    TKikimrRunner& Runner() {
        return Kikimr;
    }

    NYdb::NQuery::TSession& QuerySession() {
        return Session;
    }

private:
    TKikimrRunner Kikimr;
    NYdb::NQuery::TQueryClient Db;
    NYdb::NQuery::TSession Session;
};

// Controls whether the test DDL declares the column referenced by a DEFAULT.
enum class EOtherColumn {
    Include,
    Omit,
};

std::string DefaultExprDDL(const std::string& columnDef, const std::string& prefix = "", EOtherColumn other = EOtherColumn::Include) {
    return prefix + R"(
        CREATE TABLE TestTable (
            k Int32 NOT NULL,
            )" + (other == EOtherColumn::Include ? "other Int32,\n            " : "") + columnDef + R"(,
            PRIMARY KEY (k)
        );
    )";
}

template <bool ThroughTableApi>
void ExecuteDdlThroughApi(TTestFixture& fixture, const TString& query, auto&& getTableSession) {
    if constexpr (ThroughTableApi) {
        const auto result = getTableSession().ExecuteSchemeQuery(query).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    } else {
        fixture.Exec(query);
    }
}

// The table the value tests use: `v` is filled by DefaultExpr when it is absent from the write
std::string ValueTableDDL() {
    return DefaultExprDDL(TStringBuilder() << "v Uint64 DEFAULT " << DefaultExpr);
}

void AssertFromExpression(const NKikimrSchemeOp::TColumnDescription& col, const TString& exprText) {
    UNIT_ASSERT_C(col.HasDefaultFromExpression(), "expected an expression default: " << col.ShortDebugString());
    const auto& defaultExpression = col.GetDefaultFromExpression();
    UNIT_ASSERT(defaultExpression.GetStored());
    UNIT_ASSERT(defaultExpression.GetWritable());
    UNIT_ASSERT_VALUES_EQUAL(defaultExpression.GetExprText(), exprText);
    UNIT_ASSERT(defaultExpression.HasExprTextVersion());
    UNIT_ASSERT_VALUES_EQUAL(defaultExpression.GetExprTextVersion(), 1u);
    UNIT_ASSERT_VALUES_EQUAL_C(defaultExpression.DependencyColumnNamesSize(), 0u,
        "a DEFAULT expression must not have dependencies: " << defaultExpression.ShortDebugString());
}

constexpr ui32 BatchedDefaultColumnCount = 64;
constexpr ui32 DefaultValueBase = 1000;
constexpr ui32 OverriddenValueBase = 2000;

TString BatchedDefaultColumnName(ui32 index) {
    TStringBuilder name;
    name << "d" << (index < 10 ? "0" : "") << index;
    return name;
}

TString ManyDefaultsTableDDL() {
    TStringBuilder ddl;
    ddl << "CREATE TABLE TestTable (\n";

    for (ui32 position = 0; position < BatchedDefaultColumnCount; ++position) {
        const ui32 index = (position * 37 + 11) % BatchedDefaultColumnCount;
        ddl << "    " << BatchedDefaultColumnName(index) << " Uint64 NOT NULL DEFAULT RandomNumber("
            << index + 1 << ") * 0ul + " << DefaultValueBase + index << "ul,\n";
    }

    ddl << "    k Int32 NOT NULL,\n"
        << "    PRIMARY KEY (k)\n"
        << ");";
    return ddl;
}

TString ManyDefaultsOverrideInsert() {
    TStringBuilder columns;
    TStringBuilder values;
    bool first = true;

    for (ui32 position = BatchedDefaultColumnCount; position > 0; --position) {
        const ui32 index = position - 1;
        if (index % 2 == 0) {
            continue;
        }

        const TStringBuf separator = first ? "" : ", ";
        columns << separator << BatchedDefaultColumnName(index);
        values << separator << OverriddenValueBase + index << "ul";
        first = false;
    }

    return TStringBuilder() << "INSERT INTO TestTable (" << columns << ", k) VALUES (" << values << ", 2);";
}

TString SelectManyDefaults() {
    TStringBuilder query;
    query << "SELECT k";

    for (ui32 index = 0; index < BatchedDefaultColumnCount; ++index) {
        query << ", " << BatchedDefaultColumnName(index);
    }

    return query << " FROM TestTable ORDER BY k;";
}

TString ExpectedManyDefaults() {
    TStringBuilder expected;
    expected << "[[1";

    for (ui32 index = 0; index < BatchedDefaultColumnCount; ++index) {
        expected << ";" << DefaultValueBase + index << "u";
    }

    expected << "];[2";

    for (ui32 index = 0; index < BatchedDefaultColumnCount; ++index) {
        const ui32 value = index % 2 == 0 ? DefaultValueBase + index : OverriddenValueBase + index;
        expected << ";" << value << "u";
    }

    return expected << "]]";
}

enum class ESecondaryIndexKind {
    None,
    Sync,
    Async,
};

std::string DmlMatrixDDL(ESecondaryIndexKind indexKind) {
    TStringBuilder ddl;
    ddl << R"(
        CREATE TABLE TestTable (
            k Int32 NOT NULL,
            other Int32,
            v Uint64 DEFAULT )" << DefaultExpr << ",\n"
        << "            PRIMARY KEY (k)";
    switch (indexKind) {
        case ESecondaryIndexKind::None:
            break;
        case ESecondaryIndexKind::Sync:
            ddl << ", INDEX idx_v GLOBAL SYNC ON (v) COVER (other)";
            break;
        case ESecondaryIndexKind::Async:
            ddl << ", INDEX idx_v GLOBAL ASYNC ON (v) COVER (other)";
            break;
    }
    ddl << R"(
        );
    )";
    return ddl;
}

void ExecuteDml(TTestFixture& fixture, const TString& query, const TString& expectedReturning, bool withReturning) {
    if (withReturning) {
        CompareYson(expectedReturning, fixture.QueryYson(query + " RETURNING k, other, v;"));
    } else {
        fixture.Exec(query + ";");
    }
}

void RunDmlMatrix(ESecondaryIndexKind indexKind, bool withReturning) {
    TTestFixture fixture;
    fixture.Exec(DmlMatrixDDL(indexKind));

    ExecuteDml(fixture, "INSERT INTO TestTable (k, other) VALUES (1, 10)", "[[1;[10];[42u]]]", withReturning);
    fixture.Check("SELECT k, other, v FROM TestTable WHERE k = 1;", "[[1;[10];[42u]]]");

    ExecuteDml(fixture, "UPSERT INTO TestTable (k, other) VALUES (2, 20)", "[[2;[20];[42u]]]", withReturning);
    fixture.Check("SELECT k, other, v FROM TestTable WHERE k = 2;", "[[2;[20];[42u]]]");

    fixture.Exec("INSERT INTO TestTable (k, other, v) VALUES (3, 30, 7ul);");
    ExecuteDml(fixture, "UPSERT INTO TestTable (k, other) VALUES (3, 31)", "[[3;[31];[7u]]]", withReturning);
    fixture.Check("SELECT k, other, v FROM TestTable WHERE k = 3;", "[[3;[31];[7u]]]");

    fixture.Exec("INSERT INTO TestTable (k, other, v) VALUES (4, 40, 8ul);");
    ExecuteDml(fixture, "REPLACE INTO TestTable (k, other) VALUES (4, 41)", "[[4;[41];[42u]]]", withReturning);
    fixture.Check("SELECT k, other, v FROM TestTable WHERE k = 4;", "[[4;[41];[42u]]]");

    fixture.Exec("INSERT INTO TestTable (k, other, v) VALUES (5, 50, 9ul);");
    ExecuteDml(fixture, "UPDATE TestTable SET other = 51 WHERE k = 5", "[[5;[51];[9u]]]", withReturning);
    fixture.Check("SELECT k, other, v FROM TestTable WHERE k = 5;", "[[5;[51];[9u]]]");

    fixture.Exec("INSERT INTO TestTable (k, other, v) VALUES (6, 60, 10ul);");
    ExecuteDml(fixture, "UPDATE TestTable ON (k, other) VALUES (6, 61)", "[[6;[61];[10u]]]", withReturning);
    fixture.Check("SELECT k, other, v FROM TestTable WHERE k = 6;", "[[6;[61];[10u]]]");

    fixture.Exec("INSERT INTO TestTable (k, other, v) VALUES (7, 70, 11ul);");
    ExecuteDml(fixture, "DELETE FROM TestTable WHERE k = 7", "[[7;[70];[11u]]]", withReturning);
    fixture.Check("SELECT k, other, v FROM TestTable WHERE k = 7;", "[]");

    fixture.Exec("INSERT INTO TestTable (k, other, v) VALUES (8, 80, 12ul);");
    ExecuteDml(fixture, "DELETE FROM TestTable ON (k) VALUES (8)", "[[8;[80];[12u]]]", withReturning);
    fixture.Check("SELECT k, other, v FROM TestTable WHERE k = 8;", "[]");

    const TString expected = "[[1;[10];[42u]];[2;[20];[42u]];[3;[31];[7u]];[4;[41];[42u]];[5;[51];[9u]];[6;[61];[10u]]]";
    fixture.Check("SELECT k, other, v FROM TestTable ORDER BY k;", expected);

    if (indexKind != ESecondaryIndexKind::None) {
        const TString expectedIndex = "[[3;[31];[7u]];[5;[51];[9u]];[6;[61];[10u]];[1;[10];[42u]];[2;[20];[42u]];[4;[41];[42u]]]";
        const std::string query = "SELECT k, other, v FROM TestTable VIEW idx_v ORDER BY v, k;";
        if (indexKind == ESecondaryIndexKind::Async) {
            fixture.CheckEventually(query, expectedIndex);
        } else {
            fixture.Check(query, expectedIndex);
        }
    }
}

class TDefaultChangeRaceSessions {
public:
    explicit TDefaultChangeRaceSessions(TKikimrRunner& kikimr)
        : Kikimr(kikimr)
        , DdlDriver(kikimr.GetDriverConfig().SetDiscoveryMode(EDiscoveryMode::Off))
        , WriterDriver(GetWriterConfig())
    {
    }

    ~TDefaultChangeRaceSessions() {
        Kikimr.RunCall([&] {
            WriterDriver.Stop(true);
            DdlDriver.Stop(true);
            return true;
        });
    }

    auto Connect() {
        NQuery::TQueryClient ddlClient(DdlDriver);
        NYdb::NTable::TTableClient writerClient(WriterDriver);
        auto ddl = Kikimr.RunCall([&] { return ddlClient.GetSession().ExtractValueSync(); });
        auto writer = Kikimr.RunCall([&] { return writerClient.CreateSession().ExtractValueSync(); });
        UNIT_ASSERT_C(ddl.IsSuccess(), ddl.GetIssues().ToString());
        UNIT_ASSERT_C(writer.IsSuccess(), writer.GetIssues().ToString());
        const auto& runtime = *Kikimr.GetTestServer().GetRuntime();
        UNIT_ASSERT_STRING_CONTAINS(ddl.GetSession().GetId(), TStringBuilder() << "node_id=" << runtime.GetNodeId(0) << "&");
        UNIT_ASSERT_STRING_CONTAINS(writer.GetSession().GetId(), TStringBuilder() << "node_id=" << runtime.GetNodeId(1) << "&");
        return std::make_pair(ddl.GetSession(), writer.GetSession());
    }

private:
    TDriverConfig GetWriterConfig() {
        const auto port = Ports.GetPort();
        Kikimr.GetTestServer().EnableGRpc(port, 1);
        return Kikimr.GetDriverConfig().SetDiscoveryMode(EDiscoveryMode::Off)
            .SetEndpoint(TStringBuilder() << "localhost:" << port);
    }

    TKikimrRunner& Kikimr;
    TPortManager Ports;
    TDriver DdlDriver;
    TDriver WriterDriver;
};

auto ValidateColumnExpressions(TTestActorRuntime& runtime, const TActorId& service, const TActorId& edge,
    THolder<NPrivateEvents::TEvValidateColumnExpressionsRequest> request, ui64 cookie = 0)
{
    runtime.Send(new IEventHandle(service, edge, request.Release(), 0, cookie));
    auto response = runtime.GrabEdgeEvent<NPrivateEvents::TEvValidateColumnExpressionsResponse>(edge, TDuration::Seconds(30));
    UNIT_ASSERT(response);
    return response;
}

class TCompileAdmissionTest {
    using TNavigate = NSchemeCache::TSchemeCacheNavigate;
    using TValidationLimits = NKikimrConfig::TTableServiceConfig::TColumnExpressionValidationConfig;

    static TKikimrSettings MakeSettings(ui32 maxActive, ui32 queueSize,
        const TValidationLimits& validationLimits, ui32 compileTimeoutMs)
    {
        auto config = DefaultExprAppConfig();
        config.MutableTableServiceConfig()->SetCompileMaxActiveRequests(maxActive);
        config.MutableTableServiceConfig()->SetCompileRequestQueueSize(queueSize);
        auto* validationConfig = config.MutableTableServiceConfig()->MutableColumnExpressionValidationConfig();
        *validationConfig = validationLimits;
        if (!validationConfig->HasMaxQueuedRequests()) {
            validationConfig->SetMaxQueuedRequests(queueSize);
        }
        config.MutableTableServiceConfig()->SetCompileTimeoutMs(compileTimeoutMs);
        config.MutableTableServiceConfig()->SetEnableCreateTableAs(true);
        config.MutableTableServiceConfig()->SetEnableDataShardCreateTableAs(true);
        return TKikimrSettings(config).SetWithSampleTables(false).SetUseRealThreads(false);
    }

    TTestFixture Fixture;

public:
    explicit TCompileAdmissionTest(ui32 maxActive = 1, ui32 queueSize = 1,
        const TValidationLimits& validationLimits = {},
        ui32 compileTimeoutMs = 60000)
        : Fixture(MakeSettings(maxActive, queueSize, validationLimits, compileTimeoutMs))
    {}

    TTestActorRuntime& Runtime = *Fixture.Runner().GetTestServer().GetRuntime();
    const TActorId Edge = Runtime.AllocateEdgeActor();
    const TActorId CompileService = MakeKqpCompileServiceID(Runtime.GetNodeId());
    const TActorId CompileServiceActor = Runtime.GetLocalServiceId(CompileService);

    auto BlockWorkerBootstraps() {
        UNIT_ASSERT(CompileServiceActor);
        return NActors::TBlockEvents<IEventHandle>(Runtime, [this](const auto& ev) {
            return ev->Sender == CompileServiceActor && ev->GetTypeRewrite() == TEvents::TSystem::Bootstrap;
        });
    }

    auto BlockComputeRouteCheck(const TString& database, bool syncVersion = true) {
        return NActors::TBlockEvents<TEvTxProxySchemeCache::TEvNavigateKeySet>(Runtime, [=](const auto& ev) {
            const auto& entries = ev->Get()->Request->ResultSet;
            return !entries.empty() && entries.front().SyncVersion == syncVersion
                && CanonizePath(entries.front().Path) == database;
        });
    }

    void AssignComputeDatabase(const TString& database) {
        auto pool = MakeHolder<TEvTenantPool::TEvTenantPoolStatus>();
        pool->Record.AddSlots()->SetAssignedTenant(database);
        Runtime.Send(new IEventHandle(CompileServiceActor, Edge, pool.Release()));
    }

    void UpdateValidationLimit(ui32 limit) {
        auto notification = MakeHolder<NConsole::TEvConsole::TEvConfigNotificationRequest>();
        auto& config = *notification->Record.MutableConfig()->MutableTableServiceConfig();
        config = Fixture.Runner().GetTestServer().GetSettings().AppConfig->GetTableServiceConfig();
        config.MutableColumnExpressionValidationConfig()->SetMaxActiveRequests(limit);
        Runtime.Send(new IEventHandle(CompileService, Edge, notification.Release()));
        UNIT_ASSERT(Runtime.GrabEdgeEvent<NConsole::TEvConsole::TEvConfigNotificationResponse>(Edge, TDuration::Seconds(30)));
    }

    void ReplyToCachedDatabaseLookup(const TEvTxProxySchemeCache::TEvNavigateKeySet::TPtr& lookup,
        TNavigate::EKind kind, TPathId databaseId, TPathId resourcesId)
    {
        auto navigate = std::move(lookup->Get()->Request);
        UNIT_ASSERT_VALUES_EQUAL(navigate->ResultSet.size(), 1u);
        auto& entry = navigate->ResultSet.front();
        entry.Status = TNavigate::EStatus::Ok;
        entry.Kind = kind;
        entry.DomainInfo = MakeIntrusive<NSchemeCache::TDomainInfo>(databaseId, resourcesId);
        Runtime.Send(lookup->Sender, Edge, new TEvTxProxySchemeCache::TEvNavigateKeySetResult(navigate.Release()));
    }

    void SendQuery(bool split = false, ui32 value = 42) {
        const TIntrusiveConstPtr<NACLib::TUserToken> token = new NACLib::TUserToken("root@builtin", {});
        const auto gucSettings = std::make_shared<TGUCSettings>();
        const auto context = MakeIntrusive<TUserRequestContext>("column-validation-limit", "/Root", "column-validation-limit");
        const auto type = split ? NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY : NKikimrKqp::QUERY_TYPE_SQL_DML;
        const TString sql = split
            ? "CREATE TABLE `/Root/SplitTable` (PRIMARY KEY (Key)) WITH (STORE = ROW) AS SELECT 1u AS Key;"
            : "SELECT " + ToString(value) + " AS compile_limit;";
        TMaybe<TKqpQueryId> query = TKqpQueryId(TString(DefaultKikimrPublicClusterName), "/Root", "", "root@builtin",
            sql, TKqpQuerySettings(type), nullptr, *gucSettings);
        auto request = THolder(NActors::NewEvent<TEvKqp::TEvCompileRequest>(token, "", Nothing(),
            std::move(query), false, false, TInstant::Max(), nullptr, gucSettings, Nothing(),
            std::make_shared<std::atomic<bool>>(true), context));
        if (split) {
            auto tempTables = std::make_shared<TKqpTempTablesState>();
            tempTables->Database = "/Root";
            tempTables->TempDirName = "column-validation-limit";
            request->TempTablesState = std::move(tempTables);
            request->Split = true;
        }
        Runtime.Send(IEventHandle::Create(CompileService, Edge, request.Release()));
    }

    static auto MakeValidationRequest(ui32 columnCount = 1, TInstant deadline = TInstant::Max(),
        const TString& expressionText = "RandomNumber(1)")
    {
        NKikimrSchemeOp::TTableDescription schema;
        for (ui32 i = 0; i < columnCount; ++i) {
            auto& column = *schema.AddColumns();
            column.SetName(TStringBuilder() << "value" << i);
            column.SetType("Uint64");

            auto& expression = *column.MutableDefaultFromExpression();
            expression.SetWritable(true);
            expression.SetStored(true);
            expression.SetExprText(expressionText);
        }

        return MakeHolder<NPrivateEvents::TEvValidateColumnExpressionsRequest>(schema, deadline);
    }

    void SendValidation(ui64 cookie = 0, TActorId sender = {}, ui32 columnCount = 1,
        TInstant deadline = TInstant::Max(), const TString& expectedComputeDatabase = {},
        const TString& expressionText = "RandomNumber(1)")
    {
        auto request = MakeValidationRequest(columnCount, deadline, expressionText);
        if (expectedComputeDatabase) {
            request->Record.SetExpectedComputeDatabase(expectedComputeDatabase);
        }
        Runtime.Send(new IEventHandle(CompileService, sender ? sender : Edge, request.Release(), 0, cookie));
    }

    auto ReceiveValidation(TActorId recipient = {}) {
        auto response = Runtime.GrabEdgeEvent<NPrivateEvents::TEvValidateColumnExpressionsResponse>(
            recipient ? recipient : Edge, TDuration::Seconds(30));
        UNIT_ASSERT(response);
        return response;
    }

    void CheckQuerySucceeded() {
        const auto response = Runtime.GrabEdgeEvent<TEvKqp::TEvCompileResponse>(Edge, TDuration::Seconds(30));
        UNIT_ASSERT(response && response->Get()->CompileResult);
        UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->CompileResult->Status, Ydb::StatusIds::SUCCESS,
            response->Get()->CompileResult->Issues.ToString());
    }
};

TKikimrSettings DefaultExprBackupSettings() {
    auto config = DefaultExprAppConfig();
    config.MutableFeatureFlags()->SetEnableBackupService(true);
    return TKikimrSettings(config).SetWithSampleTables(false).SetEnableBackupService(true).SetUseRealThreads(false);
}

using TBackupOperationId = NYdb::TOperation::TOperationId;

template <typename TOperationResult>
void RunBackupCollectionOperation(TTestFixture& fixture, const std::string& query, TBackupOperationId::EKind kind) {
    auto& runtime = *fixture.Runner().GetTestServer().GetRuntime();
    auto result = runtime.WaitFuture(fixture.QuerySession().ExecuteQuery(query, TTxControl::NoTx()));
    UNIT_ASSERT_C(result.IsSuccess(), query << "\n" << result.GetIssues().ToString());
    UNIT_ASSERT_VALUES_EQUAL(result.GetResultSets().size(), 1u);
    TResultSetParser parser(result.GetResultSet(0));
    UNIT_ASSERT_C(parser.TryNextRow(), query);
    const std::string id(parser.ColumnParser("operation_id").GetUtf8());
    UNIT_ASSERT_C(!id.empty(), query);

    TBackupOperationId operationId;
    operationId.SetKind(kind);
    operationId.AddOptionalValue("id", id);
    NYdb::NOperation::TOperationClient client(fixture.Runner().GetDriver());
    const auto settings = NYdb::NOperation::TGetOperationSettings().ClientTimeout(TDuration::Seconds(5));
    const auto deadline = TMonotonic::Now() + TDuration::Seconds(30);
    const auto getOperation = [&] { return runtime.WaitFuture(client.Get<TOperationResult>(operationId, settings)); };
    auto operation = getOperation();
    while (operation.Status().IsSuccess() && !operation.Ready() && TMonotonic::Now() < deadline) {
        operation = getOperation();
    }
    UNIT_ASSERT_C(operation.Status().IsSuccess(),
        query << " (" << id << ")\n" << operation.Status().GetStatus() << ": " << operation.Status().GetIssues().ToString());
    UNIT_ASSERT_C(operation.Ready(), query << " did not complete: " << operation.ToString());
}

}   // namespace

Y_UNIT_TEST_SUITE(DefaultExpr) {
    Y_UNIT_TEST(ExpressionIsStoredAndApplied) {
        TTestFixture fixture;
        fixture.Exec(ValueTableDDL());

        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "v"), DefaultExpr);

        fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");
        fixture.Check("SELECT k, v FROM TestTable;", "[[1;[42u]]]");
    }

    Y_UNIT_TEST_TWIN(DefaultDialectIsStableAcrossApis, CreateThroughTableApi) {
        TTestFixture fixture;
        const TString expression = "(RandomNumber(1) * 0ul + 2ul) IN AsList(1ul, NULL)";
        const TString ddl = DefaultExprDDL(TStringBuilder()
            << "nullable_in Bool DEFAULT 2 IN (1, NULL),\n"
            << "nullable_not_in Bool DEFAULT 2 NOT IN (1, NULL),\n"
            << "v Bool DEFAULT " << expression, "", EOtherColumn::Omit);
        auto tableClient = fixture.Runner().GetTableClient();
        ExecuteDdlThroughApi<CreateThroughTableApi>(fixture, ddl, [&] {
            return tableClient.CreateSession().ExtractValueSync().GetSession();
        });

        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "nullable_in"), "2 IN (1, NULL)");
        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "nullable_not_in"), "2 NOT IN (1, NULL)");
        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "v"), expression);

        fixture.Exec(R"(
            PRAGMA DisableAnsiInForEmptyOrNullableItemsCollections;
            INSERT INTO TestTable (k) VALUES (1);
        )");
        auto dataSession = tableClient.CreateSession().ExtractValueSync().GetSession();
        auto dataResult = dataSession.ExecuteDataQuery(
            "INSERT INTO `/Root/TestTable` (k) VALUES (2);",
            NYdb::NTable::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_C(dataResult.IsSuccess(), dataResult.GetIssues().ToString());

        auto preparedSession = tableClient.CreateSession().ExtractValueSync().GetSession();
        auto prepareResult = preparedSession.PrepareDataQuery(R"(
            DECLARE $k AS Int32;
            INSERT INTO `/Root/TestTable` (k) VALUES ($k);
        )").ExtractValueSync();
        UNIT_ASSERT_C(prepareResult.IsSuccess(), prepareResult.GetIssues().ToString());
        auto prepared = prepareResult.GetQuery();
        auto params = prepared.GetParamsBuilder().AddParam("$k").Int32(3).Build().Build();
        auto preparedResult = prepared.Execute(
            NYdb::NTable::TTxControl::BeginTx().CommitTx(), params).ExtractValueSync();
        UNIT_ASSERT_C(preparedResult.IsSuccess(), preparedResult.GetIssues().ToString());

        fixture.Check("SELECT k, nullable_in, nullable_not_in, v FROM TestTable ORDER BY k;",
            "[[1;#;#;#];[2;#;#;#];[3;#;#;#]]");

        const auto legacyIn = dataSession.ExecuteDataQuery("SELECT 2 IN (1, NULL) AS matched;",
            NYdb::NTable::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_C(legacyIn.IsSuccess(), legacyIn.GetIssues().ToString());
        TResultSetParser parser(legacyIn.GetResultSet(0));
        UNIT_ASSERT(parser.TryNextRow());
        UNIT_ASSERT(!parser.ColumnParser("matched").GetBool());
    }

    Y_UNIT_TEST_QUAD(AlterDefaultDialectIsStableAcrossApis, AlterThroughTableApi, NewRbo) {
        auto appConfig = RowTablePlanConfig(NewRbo, DefaultExprAppConfig());
        TTestFixture fixture(TKikimrSettings(appConfig).SetWithSampleTables(false));
        fixture.Exec(DefaultExprDDL("v Bool DEFAULT true, empty_in Bool DEFAULT true"));

        auto tableClient = fixture.Runner().GetTableClient();
        auto session = tableClient.CreateSession().ExtractValueSync().GetSession();
        const auto alter = [&](const TString& query) {
            ExecuteDdlThroughApi<AlterThroughTableApi>(fixture, query, [&]() -> auto& { return session; });
        };

        alter("ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT 2 IN (1, NULL);");
        const TString emptyIn = "IF(RandomNumber(1) * 0ul = 0ul, NULL, 2) IN ()";
        alter(TStringBuilder() << "ALTER TABLE TestTable ALTER COLUMN empty_in SET DEFAULT " << emptyIn << ";");

        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "v"), "2 IN (1, NULL)");
        const auto emptyInColumn = fixture.ColumnDesc("/Root/TestTable", "empty_in");
        if (NewRbo || AlterThroughTableApi) {
            AssertFromExpression(emptyInColumn, emptyIn);
        } else {
            // The old Query API optimizer folds ANSI IN () to false before storing the default.
            UNIT_ASSERT_C(emptyInColumn.HasDefaultFromLiteral(), emptyInColumn.ShortDebugString());
            const auto& value = emptyInColumn.GetDefaultFromLiteral().value();
            UNIT_ASSERT(value.has_bool_value());
            UNIT_ASSERT(!value.bool_value());
        }

        auto result = session.ExecuteDataQuery("INSERT INTO `/Root/TestTable` (k) VALUES (1);",
            NYdb::NTable::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        fixture.Check("SELECT k, v, empty_in FROM TestTable;", "[[1;#;[%false]]]");

        const TString expression = "(RandomNumber(1) * 0ul + 2ul) NOT IN AsList(1ul, NULL)";
        alter(TStringBuilder() << "ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT " << expression << ";");

        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "v"), expression);
        fixture.Check("INSERT INTO TestTable (k) VALUES (2) RETURNING k, v, empty_in;", "[[2;#;[%false]]]");
    }

    Y_UNIT_TEST(FoldedDefaultInUsesDdlDialect) {
        TTestFixture fixture;
        const TString legacyIn = "PRAGMA DisableAnsiInForEmptyOrNullableItemsCollections;\n";
        const auto assertDefault = [&](bool expected) {
            const auto column = fixture.ColumnDesc("/Root/TestTable", "v");
            UNIT_ASSERT_C(column.HasDefaultFromLiteral(), column.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL(column.GetDefaultFromLiteral().value().bool_value(), expected);
        };

        fixture.Exec(DefaultExprDDL("v Bool DEFAULT EvaluateExpr(2 IN (1, NULL))", legacyIn));
        assertDefault(false);
        fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");

        fixture.Exec(legacyIn + "ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT EvaluateExpr(2 NOT IN (1, NULL));");
        assertDefault(true);
        fixture.Exec("INSERT INTO TestTable (k) VALUES (2);");

        fixture.Check("SELECT k, v FROM TestTable ORDER BY k;", "[[1;[%false]];[2;[%true]]]");
    }

    Y_UNIT_TEST(CreateCommitAndWriteNullableDefaultsInScript) {
        TTestFixture fixture;
        NYdb::NScripting::TScriptingClient scriptingClient(fixture.Runner().GetDriver());
        auto result = scriptingClient.ExecuteYqlScript(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                n Uint64 DEFAULT RandomNumber(1) * 0ul + 42ul,
                v Bool DEFAULT (RandomNumber(1) * 0ul + 2ul) IN AsList(1ul, NULL),
                PRIMARY KEY (k)
            );
            COMMIT;
            INSERT INTO TestTable (k) VALUES (1);
            COMMIT;
            SELECT k, n, v FROM TestTable ORDER BY k;
        )").ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSets().size(), 1u);
        CompareYson("[[1;[42u];#]]", FormatResultSetYson(result.GetResultSet(0)));
        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "n"), DefaultExpr);
        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "v"),
            "(RandomNumber(1) * 0ul + 2ul) IN AsList(1ul, NULL)");

        // Inline CREATE metadata has index descriptions without loaded implementation tables.
        fixture.Exec("ALTER TABLE TestTable ADD INDEX idx_n GLOBAL SYNC ON (n) COVER (v);");
        fixture.Check("SELECT k, n, v FROM TestTable VIEW idx_n ORDER BY k;", "[[1;[42u];#]]");

        // A separate compilation reloads the persisted metadata, rather than the CREATE cache.
        fixture.Check("INSERT INTO TestTable (k) VALUES (2) RETURNING k, n, v;", "[[2;[42u];#]]");
        fixture.Check("SELECT k, n, v FROM TestTable ORDER BY k;", "[[1;[42u];#];[2;[42u];#]]");
        fixture.Check("SELECT k, n, v FROM TestTable VIEW idx_n ORDER BY k;", "[[1;[42u];#];[2;[42u];#]]");
    }

    Y_UNIT_TEST(NonDeterministicFunction) {
        TTestFixture fixture;
        fixture.Exec(DefaultExprDDL("ts Timestamp DEFAULT CurrentUtcTimestamp()"));

        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "ts"), "CurrentUtcTimestamp()");

        fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");
        fixture.Check("SELECT k, ts IS NOT NULL FROM TestTable;", "[[1;%true]]");
    }

    Y_UNIT_TEST(RandomFunction) {
        TTestFixture fixture;
        fixture.Exec(DefaultExprDDL("r Uint64 DEFAULT RandomNumber(1)"));

        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "r"), "RandomNumber(1)");

        fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");
        fixture.Check("SELECT k, r IS NOT NULL FROM TestTable;", "[[1;%true]]");
    }

    Y_UNIT_TEST(CreateValidatesEachDefaultExpression) {
        TTestFixture fixture(TFixtureOptions{.GeneratedStored = true});
        const auto ddl = [](TStringBuf secondDefault) {
            return TStringBuilder() << "CREATE TABLE TestTable ("
                << "k Uint64 NOT NULL, first_default Uint64 DEFAULT RandomNumber(1), "
                << "derived Uint64 AS (k + 1ul) STORED, "
                << "required_default Uint64 NOT NULL DEFAULT (($x?) -> (COALESCE($x, RandomNumber(3))))(), "
                << "second_default Uint64 DEFAULT " << secondDefault << ", PRIMARY KEY (k));";
        };

        fixture.Rejects(ddl("NoSuchDefaultFunction()"), "Unknown builtin: NoSuchDefaultFunction");

        const auto badType = fixture.Rejects(ddl("ListLength(RandomNumber(2))"),
            "Expected (optional) list or dict type, but got: Uint64");
        UNIT_ASSERT_STRING_CONTAINS(badType, "DEFAULT expression of column second_default");

        fixture.Rejects(ddl("1ul + EvaluateExpr(ListLength(1))"),
            "Expected (optional) list or dict type, but got: Int32");

        const auto unbound = fixture.Rejects(TStringBuilder() << "$factor = 0ul;\n"
            << ddl("RandomNumber(2) * $factor"), "Unknown name: $factor");
        UNIT_ASSERT_STRING_CONTAINS(unbound, "Compiling DEFAULT expression of column second_default");

        fixture.Exec(ddl("(($x?) -> (COALESCE($x, RandomNumber(2))))()"));
        fixture.Exec("INSERT INTO TestTable (k) VALUES (10ul);");
        fixture.Check("SELECT first_default IS NOT NULL, second_default IS NOT NULL, required_default IS NOT NULL, derived "
            "FROM TestTable;", "[[%true;%true;%true;[11u]]]");
    }

    Y_UNIT_TEST(StoredDefaultIsNotRevalidatedOnWrite) {
        TTestFixture fixture;
        // Install an expression accepted by the compiler but disallowed in new SQL definitions.
        const TString expression = "CurrentLanguageVersion() || CAST(RandomNumber(1) * 0ul AS String)";
        fixture.Rejects(DefaultExprDDL(TStringBuilder() << "v String DEFAULT " << expression), "uses CurrentLanguageVersion");
        const auto created = fixture.Runner().GetTestClient().CreateTable("/Root", TStringBuilder() << R"pb(
            Name: "TestTable"
            Columns { Name: "k" Type: "Int32" NotNull: true }
            Columns { Name: "v" Type: "String" DefaultFromExpression {
                Writable: true Stored: true ExprText: ")pb" << expression << R"pb("
            } }
            KeyColumnNames: "k"
        )pb");
        UNIT_ASSERT_VALUES_EQUAL(created, NMsgBusProxy::MSTATUS_OK);
        fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");
        fixture.Exec("UPSERT INTO TestTable (k) VALUES (2);");
        fixture.Check("SELECT k, COALESCE(v, 'missing') = (CurrentLanguageVersion() || '0') FROM TestTable ORDER BY k;",
            "[[1;%true];[2;%true]]");
        fixture.Rejects(TStringBuilder() << "ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT " << expression,
            "uses CurrentLanguageVersion");
    }

    Y_UNIT_TEST_TWIN(RandomDefaultsWithTableRowArePerRow, FromSelect) {
        TTestFixture fixture;
        fixture.Exec(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                r Double NOT NULL DEFAULT Random(TableRow()),
                n Uint64 NOT NULL DEFAULT RandomNumber(TableRow()),
                u Uuid NOT NULL DEFAULT RandomUuid(TableRow()),
                shared Uint64 NOT NULL DEFAULT RandomNumber(1),
                PRIMARY KEY (k)
            );
        )");

        // The entire batch must reach DEFAULT evaluation in one statement.
        if (FromSelect) {
            fixture.Exec("CREATE TABLE Source (k Int32 NOT NULL, PRIMARY KEY (k));");
            fixture.Exec("INSERT INTO Source (k) VALUES (1), (2), (3), (4), (5), (6), (7), (8);");
            fixture.Exec("INSERT INTO TestTable (k) SELECT k FROM Source;");
        } else {
            fixture.Exec("INSERT INTO TestTable (k) VALUES (1), (2), (3), (4), (5), (6), (7), (8);");
        }
        fixture.Check(R"(
            SELECT COUNT(*), COUNT(DISTINCT r), COUNT(DISTINCT n),
                COUNT(DISTINCT u), COUNT(DISTINCT shared) FROM TestTable;
        )", "[[8u;8u;8u;8u;1u]]");
    }

    Y_UNIT_TEST_TWIN(ValidateBackupColumnExpressions, Remote) {
        auto config = DefaultExprAppConfig(TFixtureOptions{.GeneratedStored = true});
        config.MutableFeatureFlags()->SetEnableGeneratedVirtual(true);
        config.MutableTableServiceConfig()->SetDefaultLangVer(NYql::MakeLangVersion(2025, 4));
        TKikimrSettings settings(config);
        settings.SetWithSampleTables(false).SetNodeCount(Remote ? 2 : 1).SetUseRealThreads(Remote);
        settings.FeatureFlags.SetDisablePgCompatibility(true);

        TTestFixture fixture(settings);
        auto& kikimr = fixture.Runner();
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        const auto edge = runtime.AllocateEdgeActor();

        NKikimrSchemeOp::TTableDescription schema;
        auto& key = *schema.AddColumns();
        key.SetName("key");
        key.SetType("Uint64");
        key.SetNotNull(true);

        const auto addExpression = [&](const TString& name, const TString& type, const TString& text, bool writable, bool stored) {
            auto& column = *schema.AddColumns();
            column.SetName(name);
            column.SetType(type);
            auto& expression = *column.MutableDefaultFromExpression();
            expression.SetExprText(text);
            expression.SetWritable(writable);
            expression.SetStored(stored);
        };

        addExpression("default_value", "Uint64", "NullIf(RandomNumber(TableRow()), 0ul)", true, true);
        addExpression("stored_value", "Uint64", "key + 1ul", false, true);
        schema.MutableColumns(2)->MutableDefaultFromExpression()->AddDependencyColumnNames("stale");
        addExpression("virtual_value", "Uint64", "key + 2ul", false, false);
        addExpression("lambda_value", "Uint64", "(($x?) -> (COALESCE($x, RandomNumber(1))))() -- comment", true, true);
        addExpression("legacy_string", "ByteString", "CAST('legacy' AS String)", true, true);
        addExpression("legacy_utf8", "Utf8String", "CAST('legacy' AS Utf8)", true, true);

        const auto nodeIndex = Remote ? 1u : 0u;
        const auto nodeId = runtime.GetNodeId(nodeIndex);
        const auto service = Remote ? MakeKqpColumnExpressionValidationID(nodeId) : MakeKqpCompileServiceID(nodeId);
        runtime.WaitFor("column expression Compile Service", [&] {
            return bool(runtime.GetLocalServiceId(service, nodeIndex));
        }, TDuration::Seconds(30));
        const auto validate = [&] {
            return ValidateColumnExpressions(runtime, service, edge,
                MakeHolder<NPrivateEvents::TEvValidateColumnExpressionsRequest>(schema));
        };

        const auto valid = validate();
        UNIT_ASSERT_VALUES_EQUAL_C(valid->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS, valid->Get()->Record.DebugString());
        const auto& validated = valid->Get()->Record.GetResult();
        UNIT_ASSERT_VALUES_EQUAL(validated.ColumnsSize(), 6);
        for (const auto& column : validated.GetColumns()) {
            if (column.GetName() == "stored_value" || column.GetName() == "virtual_value") {
                UNIT_ASSERT_VALUES_EQUAL(column.GetDefaultFromExpression().DependencyColumnNamesSize(), 1);
                UNIT_ASSERT_VALUES_EQUAL(column.GetDefaultFromExpression().GetDependencyColumnNames(0), "key");
            } else {
                UNIT_ASSERT_VALUES_EQUAL(column.GetDefaultFromExpression().DependencyColumnNamesSize(), 0);
            }
        }

        auto& column = *schema.MutableColumns(1);
        auto& definition = *column.MutableDefaultFromExpression();
        const auto rejects = [&](const TString& text, TStringBuf issue) {
            definition.SetExprText(text);
            const auto response = validate();
            const auto& result = response->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), Ydb::StatusIds::BAD_REQUEST, result.DebugString());
            UNIT_ASSERT(!result.HasResult());
            UNIT_ASSERT_STRING_CONTAINS(NYql::IssuesFromMessageAsString(result.GetIssues()), issue);
        };

        rejects("RandomNumber(1);", "DEFAULT expression of column default_value must be a single scalar expression");
        rejects("1ul FROM (SELECT 1 AS n) AS source", "DEFAULT expression of column default_value must be a single scalar expression");
        rejects("(SELECT 1ul)", "uses a subquery");
        rejects("ListLength(RandomNumber(2))", "Expected (optional) list or dict type");

        column.SetType("String");
        rejects("CurrentLanguageVersion() || CAST(RandomNumber(1) * 0ul AS String)", "uses CurrentLanguageVersion");
        rejects("RandomNumber(1)", "type mismatch");

        column.SetType("Timestamp");
        rejects("RandomNumber(1)", "Unsafe timestamp cast restricted from SQL v1");

        column.SetType("Uint64");
        column.SetNotNull(true);
        rejects("IF(RandomNumber(1) = 0ul, 1ul, NULL)", "expression can evaluate to NULL");

        definition.SetExprTextVersion(2);
        rejects("RandomNumber(1)", "unsupported expression text version 2");

        definition.SetExprTextVersion(1);
        definition.SetExprText("RandomNumber(1)");
        auto& generated = *schema.MutableColumns(2)->MutableDefaultFromExpression();
        const TVector<std::pair<TString, TStringBuf>> invalidGenerated = {
            {"key, key", "must be a single scalar expression"},
            {"YQL::AssumeStrict(key)", "does not support explicit AssumeStrict"},
        };
        for (const auto& [text, issue] : invalidGenerated) {
            generated.SetExprText(text);
            const auto response = validate();
            UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Record.GetStatus(), Ydb::StatusIds::BAD_REQUEST, response->Get()->Record.DebugString());
            UNIT_ASSERT_STRING_CONTAINS(NYql::IssuesFromMessageAsString(response->Get()->Record.GetIssues()), issue);
        }
    }

    Y_UNIT_TEST(ColumnExpressionValidationColumnTypeConversion) {
        using namespace NYql;
        TExprContext ctx;
        const NScheme::TTypeInfo ordinary(NScheme::NTypeIds::Uint64);
        const NScheme::TTypeInfo decimal(NScheme::TDecimalType(22, 9));
        const auto* pgDescription = NKikimr::NPg::TypeDescFromPgTypeName("pgint4");
        UNIT_ASSERT(pgDescription);
        const NScheme::TTypeInfo pg(pgDescription);
        const auto* pgType = ctx.MakeType<TPgExprType>(NKikimr::NPg::PgTypeIdFromTypeDesc(pgDescription));
        for (bool notNull : {false, true}) {
            const auto nullable = [&](const TTypeAnnotationNode* type) -> const TTypeAnnotationNode* {
                return notNull ? type : ctx.MakeType<TOptionalExprType>(type);
            };
            UNIT_ASSERT(MakeKikimrColumnType(ordinary, notNull, ctx)
                == nullable(ctx.MakeType<TDataExprType>(EDataSlot::Uint64)));
            UNIT_ASSERT(MakeKikimrColumnType(ordinary, notNull, ctx, "Uint32")
                == nullable(ctx.MakeType<TDataExprType>(EDataSlot::Uint32)));
            UNIT_ASSERT_EXCEPTION(MakeKikimrColumnType(ordinary, notNull, ctx, ""), yexception);
            // Deliberately invalid ordinary names exercise the special-type branches.
            const auto* decimalType = nullable(ctx.MakeType<TDataExprParamsType>(EDataSlot::Decimal, "22", "9"));
            UNIT_ASSERT(MakeKikimrColumnType(decimal, notNull, ctx) == decimalType);
            UNIT_ASSERT(MakeKikimrColumnType(decimal, notNull, ctx, "") == decimalType);
            UNIT_ASSERT(MakeKikimrColumnType(pg, notNull, ctx) == pgType);
            UNIT_ASSERT(MakeKikimrColumnType(pg, notNull, ctx, "") == pgType);
        }
    }

    Y_UNIT_TEST(ColumnExpressionValidationChecksMemoryBudget) {
        constexpr ui64 stringLimit = 64 * 1024;
        constexpr ui64 nodeLimit = 512;

        NKikimrKqp::TKqpSetting stringBudget;
        stringBudget.SetName("_KqpExprStringsAllocationLimit");
        stringBudget.SetValue(ToString(stringLimit));
        NKikimrKqp::TKqpSetting nodeBudget;
        nodeBudget.SetName("_KqpExprNodesAllocationLimit");
        nodeBudget.SetValue(ToString(nodeLimit));

        const auto config = DefaultExprAppConfig(TFixtureOptions{.GeneratedStored = true});
        TKikimrRunner kikimr(TKikimrSettings(config).SetKqpSettings({stringBudget, nodeBudget})
            .SetWithSampleTables(false).SetUseRealThreads(false));
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        const auto edge = runtime.AllocateEdgeActor();
        const auto validate = [&](const NKikimrSchemeOp::TTableDescription& schema) {
            return ValidateColumnExpressions(runtime, MakeKqpCompileServiceID(runtime.GetNodeId()), edge,
                MakeHolder<NPrivateEvents::TEvValidateColumnExpressionsRequest>(schema));
        };

        NKikimrSchemeOp::TTableDescription wide;
        auto& key = *wide.AddColumns();
        key.SetName("key");
        key.SetType("Uint64");
        key.SetNotNull(true);
        for (ui32 i = 0; i < 128; ++i) {
            const bool writable = i % 2 == 0;
            auto& column = *wide.AddColumns();
            column.SetName(TStringBuilder() << "value" << i);
            column.SetType("Uint64");
            auto& expression = *column.MutableDefaultFromExpression();
            expression.SetWritable(writable);
            expression.SetStored(true);
            expression.SetExprText(writable ? "RandomNumber(1)" : "key + 1ul");
            if (!writable) {
                expression.AddDependencyColumnNames("previously_recorded_dependency");
            }
        }

        const auto accepted = validate(wide);
        UNIT_ASSERT_VALUES_EQUAL_C(accepted->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS, accepted->Get()->Record.DebugString());
        const auto& validated = accepted->Get()->Record.GetResult();
        UNIT_ASSERT_VALUES_EQUAL(validated.ColumnsSize(), 128);
        ui32 generatedCount = 0;
        for (const auto& column : validated.GetColumns()) {
            if (column.GetDefaultFromExpression().DependencyColumnNamesSize()) {
                UNIT_ASSERT_VALUES_EQUAL(column.GetDefaultFromExpression().DependencyColumnNamesSize(), 1);
                UNIT_ASSERT_VALUES_EQUAL(column.GetDefaultFromExpression().GetDependencyColumnNames(0), "key");
                ++generatedCount;
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(generatedCount, 64);

        NKikimrSchemeOp::TTableDescription oversized;
        auto& column = *oversized.AddColumns();
        column.SetName("value");
        column.SetType("String");
        auto& expression = *column.MutableDefaultFromExpression();
        expression.SetWritable(true);
        expression.SetStored(true);
        expression.SetExprText(TStringBuilder() << "CAST('" << TString(2 * stringLimit, 'x') << "' AS String)");

        const auto rejected = validate(oversized);
        UNIT_ASSERT_VALUES_EQUAL_C(rejected->Get()->Record.GetStatus(), Ydb::StatusIds::BAD_REQUEST, rejected->Get()->Record.DebugString());
        UNIT_ASSERT_STRING_CONTAINS(NYql::IssuesFromMessageAsString(rejected->Get()->Record.GetIssues()),
            TStringBuilder() << "SQL text for column value exceeds the column expression byte limit of " << stringLimit);
        UNIT_ASSERT(!rejected->Get()->Record.HasResult());

        TStringBuilder manyTokens;
        manyTokens << "CAST(ListLength(AsList(0ul";
        for (ui64 i = 1; i < 2 * nodeLimit; ++i) {
            manyTokens << ", " << i << "ul";
        }
        manyTokens << ")) AS Uint64)";
        column.SetType("Uint64");
        expression.SetExprText(manyTokens);
        for (bool writable : {true, false}) {
            expression.SetWritable(writable);
            const auto result = validate(oversized);
            UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Record.GetStatus(), Ydb::StatusIds::BAD_REQUEST, result->Get()->Record.DebugString());
            UNIT_ASSERT_STRING_CONTAINS(NYql::IssuesFromMessageAsString(result->Get()->Record.GetIssues()), TStringBuilder() << "too many SQL tokens, allowed: " << nodeLimit);
            UNIT_ASSERT(!result->Get()->Record.HasResult());
        }
        // Expected lexer exits must leave the service able to validate another request.
        expression.SetWritable(true);
        expression.SetExprText("RandomNumber(1)");
        const auto recovered = validate(oversized);
        UNIT_ASSERT_VALUES_EQUAL_C(recovered->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS,
            recovered->Get()->Record.DebugString());
    }

    Y_UNIT_TEST(ColumnExpressionValidationChecksDefaultWireContract) {
        TCompileAdmissionTest test;
        for (bool dependencies : {false, true}) {
            auto request = TCompileAdmissionTest::MakeValidationRequest();
            auto& expression = *request->Record.MutableInput()->MutableArbitraryDefaults(0)->MutableDefaultFromExpression();
            if (dependencies) {
                expression.AddDependencyColumnNames("unexpected");
            } else {
                expression.SetStored(false);
            }
            const auto response = ValidateColumnExpressions(test.Runtime, test.CompileService, test.Edge, std::move(request), 17);
            UNIT_ASSERT_VALUES_EQUAL(response->Cookie, 17u);
            UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetStatus(), Ydb::StatusIds::BAD_REQUEST);
            UNIT_ASSERT(!response->Get()->Record.HasResult());
            UNIT_ASSERT_STRING_CONTAINS(NYql::IssuesFromMessageAsString(response->Get()->Record.GetIssues()), dependencies
                ? "DEFAULT expression column 'value0' cannot have dependencies"
                : "Writable expression column 'value0' must be stored");
        }

        // The schema constructor normalizes old DEFAULT dependency metadata.
        NKikimrSchemeOp::TTableDescription schema;
        auto& column = *schema.AddColumns();
        column.SetName("value");
        column.SetType("Uint64");
        auto& expression = *column.MutableDefaultFromExpression();
        expression.SetWritable(true);
        expression.SetStored(true);
        expression.SetExprText("RandomNumber(1)");
        expression.AddDependencyColumnNames("old_metadata");
        auto request = MakeHolder<NPrivateEvents::TEvValidateColumnExpressionsRequest>(schema);
        UNIT_ASSERT_VALUES_EQUAL(request->Record.GetInput().GetArbitraryDefaults(0)
            .GetDefaultFromExpression().DependencyColumnNamesSize(), 0);
        const auto valid = ValidateColumnExpressions(test.Runtime, test.CompileService, test.Edge, std::move(request), 18);
        UNIT_ASSERT_VALUES_EQUAL(valid->Cookie, 18u);
        UNIT_ASSERT_VALUES_EQUAL(valid->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
        NKikimrSchemeOp::TTableDescription expected;
        expected.AddColumns()->SetName("value");
        expected.MutableColumns(0)->MutableDefaultFromExpression();
        UNIT_ASSERT_VALUES_EQUAL(valid->Get()->Record.GetResult().SerializeAsString(), expected.SerializeAsString());
    }

    Y_UNIT_TEST_TWIN(ColumnExpressionValidationChecksWriteFlags, EnableIndexStreamWrite) {
        auto config = DefaultExprAppConfig(TFixtureOptions{.GeneratedStored = true});
        auto& tableService = *config.MutableTableServiceConfig();
        tableService.SetEnableIndexStreamWrite(EnableIndexStreamWrite);
        tableService.SetEnableCompileTimeDefaults(!EnableIndexStreamWrite);
        TKikimrRunner kikimr(TKikimrSettings(config).SetWithSampleTables(false).SetUseRealThreads(false));
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        const auto edge = runtime.AllocateEdgeActor();

        for (bool writable : {true, false}) {
            NKikimrSchemeOp::TTableDescription schema;
            auto& column = *schema.AddColumns();
            column.SetName("value");
            column.SetType("Uint64");
            auto& expression = *column.MutableDefaultFromExpression();
            expression.SetWritable(writable);
            expression.SetStored(true);
            expression.SetExprText(writable ? "RandomNumber(1)" : "1ul");
            const auto result = ValidateColumnExpressions(runtime, MakeKqpCompileServiceID(runtime.GetNodeId()), edge,
                MakeHolder<NPrivateEvents::TEvValidateColumnExpressionsRequest>(schema));
            if (!writable && EnableIndexStreamWrite) {
                UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS, result->Get()->Record.DebugString());
            } else {
                UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Record.GetStatus(), Ydb::StatusIds::BAD_REQUEST, result->Get()->Record.DebugString());
                UNIT_ASSERT_STRING_CONTAINS(NYql::IssuesFromMessageAsString(result->Get()->Record.GetIssues()), writable
                    ? "DEFAULT expressions require EnableIndexStreamWrite and EnableCompileTimeDefaults"
                    : "Generated columns require EnableIndexStreamWrite");
                UNIT_ASSERT(!result->Get()->Record.HasResult());
            }
        }
    }

    Y_UNIT_TEST_TWIN(ColumnExpressionValidationChecksGeneratedMode, EnableStored) {
        auto config = DefaultExprAppConfig(TFixtureOptions{.GeneratedStored = EnableStored});
        config.MutableFeatureFlags()->SetEnableGeneratedVirtual(!EnableStored);
        TKikimrRunner kikimr(TKikimrSettings(config).SetWithSampleTables(false).SetUseRealThreads(false));
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        const auto edge = runtime.AllocateEdgeActor();

        NKikimrSchemeOp::TTableDescription schema;
        auto& column = *schema.AddColumns();
        column.SetName("value");
        column.SetType("Uint64");
        auto& expression = *column.MutableDefaultFromExpression();
        expression.SetExprText("1ul");

        for (const bool stored : {false, true}) {
            expression.SetStored(stored);
            const auto response = ValidateColumnExpressions(runtime, MakeKqpCompileServiceID(runtime.GetNodeId()), edge,
                MakeHolder<NPrivateEvents::TEvValidateColumnExpressionsRequest>(schema));
            const auto& result = response->Get()->Record;
            if (stored == EnableStored) {
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), Ydb::StatusIds::SUCCESS, result.DebugString());
            } else {
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), Ydb::StatusIds::BAD_REQUEST, result.DebugString());
                UNIT_ASSERT_STRING_CONTAINS(NYql::IssuesFromMessageAsString(result.GetIssues()), stored
                    ? "STORED GENERATED columns are disabled. Column: value"
                    : "VIRTUAL GENERATED columns are disabled. Column: value");
            }
        }
    }

    Y_UNIT_TEST(ColumnExpressionValidationRejectsOversizedIngress) {
        NKikimrConfig::TTableServiceConfig::TColumnExpressionValidationConfig limits;
        limits.SetMaxRequestBytes(256);
        limits.SetMaxColumns(2);
        limits.SetMaxQueuedBytes(TCompileAdmissionTest::MakeValidationRequest()->Record.SpaceUsedLong());
        TCompileAdmissionTest test(1, 1, limits);
        auto bootstraps = test.BlockWorkerBootstraps();
        Y_DEFER { bootstraps.Stop().Unblock(); };
        test.SendValidation(1, {}, 1, TInstant::Max(), {}, TString(512, ' '));
        auto response = test.ReceiveValidation();
        UNIT_ASSERT_VALUES_EQUAL(response->Cookie, 1u);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetStatus(), Ydb::StatusIds::BAD_REQUEST);
        UNIT_ASSERT_STRING_CONTAINS(response->Get()->Record.DebugString(), "serialized byte safety limit");
        test.SendValidation(2, {}, 3);
        response = test.ReceiveValidation();
        UNIT_ASSERT_VALUES_EQUAL(response->Cookie, 2u);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetStatus(), Ydb::StatusIds::BAD_REQUEST);
        UNIT_ASSERT_STRING_CONTAINS(response->Get()->Record.DebugString(), "column count safety limit");
        test.SendValidation(3, {}, 2);
        response = test.ReceiveValidation();
        UNIT_ASSERT_VALUES_EQUAL(response->Cookie, 3u);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetStatus(), Ydb::StatusIds::BAD_REQUEST);
        UNIT_ASSERT_STRING_CONTAINS(response->Get()->Record.DebugString(), "decoded memory byte safety limit");
        UNIT_ASSERT(bootstraps.empty());
        bootstraps.Stop();
        test.SendValidation(4);
        UNIT_ASSERT_VALUES_EQUAL(test.ReceiveValidation()->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
    }

    Y_UNIT_TEST(ColumnExpressionValidationQueueBytesAreReleased) {
        NKikimrConfig::TTableServiceConfig::TColumnExpressionValidationConfig limits;
        const TString expression = TString("RandomNumber(1)") + TString(160, ' ');
        const auto charge = TCompileAdmissionTest::MakeValidationRequest(1, TInstant::Max(), expression)->Record.SpaceUsedLong();
        limits.SetMaxQueuedBytes(charge);
        TCompileAdmissionTest test(1, 3, limits);
        auto bootstraps = test.BlockWorkerBootstraps();
        Y_DEFER { bootstraps.Stop().Unblock(); };
        const auto active = test.Runtime.AllocateEdgeActor();
        test.SendValidation(1, active);
        test.Runtime.WaitFor("admitted column validation", [&] { return !bootstraps.empty(); }, TDuration::Seconds(30));
        bootstraps.Stop();
        test.SendValidation(2, {}, 1, test.Runtime.GetCurrentTime() + TDuration::Seconds(1), {}, expression);
        const auto probe = test.Runtime.AllocateEdgeActor();
        test.SendValidation(3, probe, 1, TInstant::Max(), {}, expression);
        const auto overloaded = test.ReceiveValidation(probe);
        UNIT_ASSERT_VALUES_EQUAL(overloaded->Cookie, 3u);
        UNIT_ASSERT_VALUES_EQUAL(overloaded->Get()->Record.GetStatus(), Ydb::StatusIds::OVERLOADED);
        UNIT_ASSERT_STRING_CONTAINS(overloaded->Get()->Record.DebugString(), "queue memory byte budget");
        test.SendQuery();
        test.Runtime.SimulateSleep(TDuration::Seconds(2));
        test.SendValidation(4, {}, 1, TInstant::Max(), {}, expression);
        const auto expired = test.ReceiveValidation();
        UNIT_ASSERT_VALUES_EQUAL(expired->Cookie, 2u);
        UNIT_ASSERT_VALUES_EQUAL(expired->Get()->Record.GetStatus(), Ydb::StatusIds::TIMEOUT);
        test.SendValidation(5, probe, 1, TInstant::Max(), {}, expression);
        UNIT_ASSERT_VALUES_EQUAL(test.ReceiveValidation(probe)->Get()->Record.GetStatus(), Ydb::StatusIds::OVERLOADED);
        bootstraps.Unblock();
        UNIT_ASSERT_VALUES_EQUAL(test.ReceiveValidation(active)->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
        test.CheckQuerySucceeded();
        const auto admitted = test.ReceiveValidation();
        UNIT_ASSERT_VALUES_EQUAL(admitted->Cookie, 4u);
        UNIT_ASSERT_VALUES_EQUAL(admitted->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
        // Dequeue also releases the byte budget for subsequent requests.
        test.SendValidation(6, {}, 1, TInstant::Max(), {}, expression);
        const auto next = test.ReceiveValidation();
        UNIT_ASSERT_VALUES_EQUAL(next->Cookie, 6u);
        UNIT_ASSERT_VALUES_EQUAL(next->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
    }

    Y_UNIT_TEST(ColumnExpressionValidationUsesServerCompileTimeout) {
        TCompileAdmissionTest test(1, 1, {}, 1000);
        // The simulated executor starts with a zero quantum. Use its configured mailbox budget.
        const auto quantum = test.Runtime.RunCall([] {
            TActivationContext::SetOverwrittenTimePerMailboxTs(0);
            return TActivationContext::GetOverwrittenTimePerMailboxTs();
        });
        UNIT_ASSERT_GT(quantum, 0u);
        auto bootstraps = test.BlockWorkerBootstraps();
        Y_DEFER { bootstraps.Stop().Unblock(); };
        test.SendValidation(1, {}, 8192);
        test.Runtime.WaitFor("admitted column validation", [&] { return !bootstraps.empty(); }, TDuration::Seconds(30));
        const auto worker = bootstraps.front()->GetRecipientRewrite();
        NActors::TBlockEvents<TEvents::TEvWakeup> batches(test.Runtime, [worker](const auto& ev) {
            return ev->Sender == worker && ev->GetRecipientRewrite() == worker;
        });
        Y_DEFER { batches.Stop().Unblock(); };
        bootstraps.Stop().Unblock();
        test.Runtime.WaitFor("first validation yield", [&] { return !batches.empty(); }, TDuration::Seconds(30));
        batches.Unblock(1);
        test.Runtime.WaitFor("next validation yield", [&] { return !batches.empty(); }, TDuration::Seconds(30));
        test.Runtime.SimulateSleep(TDuration::Seconds(2));
        batches.Stop().Unblock();
        const auto timedOut = test.ReceiveValidation();
        UNIT_ASSERT_VALUES_EQUAL(timedOut->Cookie, 1u);
        UNIT_ASSERT_VALUES_EQUAL(timedOut->Get()->Record.GetStatus(), Ydb::StatusIds::TIMEOUT);
        UNIT_ASSERT(!timedOut->Get()->Record.HasResult());
        UNIT_ASSERT_STRING_CONTAINS(timedOut->Get()->Record.DebugString(), "timed out");
        const auto counters = test.Runtime.GetAppData().Counters->GetSubgroup("counters", "kqp");
        const auto validationTimeout = counters->FindCounter("ColumnExpressionValidation/Requests/Timeout");
        UNIT_ASSERT(validationTimeout);
        UNIT_ASSERT_VALUES_EQUAL(validationTimeout->Val(), 1u);
        test.SendValidation(2);
        UNIT_ASSERT_VALUES_EQUAL(test.ReceiveValidation()->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
    }

    Y_UNIT_TEST(ColumnExpressionValidationQueueDoesNotBlockCompileQueue) {
        NKikimrConfig::TTableServiceConfig::TColumnExpressionValidationConfig limits;
        limits.SetMaxQueuedRequests(2);
        TCompileAdmissionTest test(4, 1, limits);
        const auto counters = test.Runtime.GetAppData().Counters->GetSubgroup("counters", "kqp");
        const auto compileQueue = counters->FindCounter("Compilation/QueueSize");
        const auto validationQueue = counters->FindCounter("ColumnExpressionValidation/QueueSize");
        UNIT_ASSERT(compileQueue && validationQueue);
        NActors::TBlockEvents<TEvColumnExpressionValidationDone> completions(test.Runtime);
        Y_DEFER { completions.Stop().Unblock(); };

        const TVector<TActorId> senders = {test.Edge, test.Runtime.AllocateEdgeActor(), test.Runtime.AllocateEdgeActor()};
        test.SendValidation(1, senders[0]);
        test.Runtime.WaitFor("first validation completed", [&] { return !completions.empty(); }, TDuration::Seconds(30));
        test.SendValidation(2, senders[1]);
        test.SendValidation(3, senders[2]);
        const auto probe = test.Runtime.AllocateEdgeActor();
        test.SendValidation(4, probe);
        const auto busy = test.ReceiveValidation(probe);
        UNIT_ASSERT_VALUES_EQUAL_C(busy->Get()->Record.GetStatus(), Ydb::StatusIds::OVERLOADED, busy->Get()->Record.DebugString());
        UNIT_ASSERT_STRING_CONTAINS(busy->Get()->Record.DebugString(), "column expression validation queue");

        for (ui32 i = 0; i < senders.size(); ++i) {
            test.Runtime.WaitFor("next validation completed", [&] { return !completions.empty(); }, TDuration::Seconds(30));
            const auto waiting = senders.size() - i - 1;
            UNIT_ASSERT_VALUES_EQUAL(completions.size(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(completions.front()->Get()->RequestSender, senders[i]);
            UNIT_ASSERT_VALUES_EQUAL(validationQueue->Val(), waiting);

            test.SendQuery(false, 42 + i);
            test.CheckQuerySucceeded();
            UNIT_ASSERT_VALUES_EQUAL(compileQueue->Val(), 0);
            UNIT_ASSERT_VALUES_EQUAL(validationQueue->Val(), waiting);
            UNIT_ASSERT_VALUES_EQUAL(completions.size(), 1u);

            completions.Unblock(1);
            const auto validated = test.ReceiveValidation(senders[i]);
            UNIT_ASSERT_VALUES_EQUAL(validated->Cookie, i + 1);
            UNIT_ASSERT_VALUES_EQUAL_C(validated->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS, validated->Get()->Record.DebugString());
        }
    }

    Y_UNIT_TEST(ExpiredColumnExpressionValidationIsNotDispatched) {
        TCompileAdmissionTest test;
        auto bootstraps = test.BlockWorkerBootstraps();
        Y_DEFER { bootstraps.Stop().Unblock(); };
        const auto active = test.Runtime.AllocateEdgeActor();
        test.SendValidation(0, active);
        test.Runtime.WaitFor("admitted column validation", [&] { return !bootstraps.empty(); }, TDuration::Seconds(30));

        const auto deadline = test.Runtime.GetCurrentTime() + TDuration::Seconds(1);
        test.SendValidation(1, {}, 1, deadline);
        const auto probe = test.Runtime.AllocateEdgeActor();
        test.SendValidation(2, probe);
        UNIT_ASSERT_VALUES_EQUAL(test.ReceiveValidation(probe)->Get()->Record.GetStatus(), Ydb::StatusIds::OVERLOADED);
        test.Runtime.SimulateSleep(TDuration::Seconds(2));

        bootstraps.Unblock(1);
        UNIT_ASSERT_VALUES_EQUAL(test.ReceiveValidation(active)->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
        const auto timedOut = test.ReceiveValidation();
        UNIT_ASSERT_VALUES_EQUAL(timedOut->Cookie, 1u);
        UNIT_ASSERT_VALUES_EQUAL(timedOut->Get()->Record.GetStatus(), Ydb::StatusIds::TIMEOUT);
        UNIT_ASSERT(bootstraps.empty());
    }

    Y_UNIT_TEST_TWIN(ExpiredQueuedValidationReleasesCapacityWithoutNewRequests, ValidationPaused) {
        NKikimrConfig::TTableServiceConfig::TColumnExpressionValidationConfig limits;
        limits.SetMaxActiveRequests(ValidationPaused ? 0 : 1);
        TCompileAdmissionTest test(1, 1, limits);
        test.Runtime.EnableScheduleForActor(test.CompileServiceActor);
        auto bootstraps = test.BlockWorkerBootstraps();
        Y_DEFER { bootstraps.Stop().Unblock(); };
        const auto active = test.Runtime.AllocateEdgeActor();
        if constexpr (!ValidationPaused) {
            test.SendValidation(1, active);
            test.Runtime.WaitFor("admitted column validation", [&] { return !bootstraps.empty(); }, TDuration::Seconds(30));
        }
        bootstraps.Stop();

        const auto sender = test.Runtime.AllocateEdgeActor();
        test.SendValidation(2, sender, 1, test.Runtime.GetCurrentTime() + TDuration::Seconds(1));
        const auto probe = test.Runtime.AllocateEdgeActor();
        test.SendValidation(3, probe);
        UNIT_ASSERT_VALUES_EQUAL(test.ReceiveValidation(probe)->Get()->Record.GetStatus(), Ydb::StatusIds::OVERLOADED);
        test.Runtime.SimulateSleep(TDuration::Seconds(2));
        const auto timedOut = test.ReceiveValidation(sender);
        UNIT_ASSERT_VALUES_EQUAL(timedOut->Cookie, 2u);
        UNIT_ASSERT_VALUES_EQUAL(timedOut->Get()->Record.GetStatus(), Ydb::StatusIds::TIMEOUT);

        test.SendValidation(4, sender);
        test.SendValidation(5, probe);
        UNIT_ASSERT_VALUES_EQUAL(test.ReceiveValidation(probe)->Get()->Record.GetStatus(), Ydb::StatusIds::OVERLOADED);

        if constexpr (ValidationPaused) {
            test.UpdateValidationLimit(1);
        } else {
            bootstraps.Unblock();
            UNIT_ASSERT_VALUES_EQUAL(test.ReceiveValidation(active)->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
        }
        const auto response = test.ReceiveValidation(sender);
        UNIT_ASSERT_VALUES_EQUAL(response->Cookie, 4u);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
    }

    Y_UNIT_TEST(ColumnExpressionValidationRejectsMissingDeadline) {
        TCompileAdmissionTest test;
        auto request = TCompileAdmissionTest::MakeValidationRequest();
        request->Record.ClearDeadlineMicros();

        const auto response = ValidateColumnExpressions(test.Runtime, test.CompileService, test.Edge, std::move(request), 17);
        const auto& record = response->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(response->Cookie, 17u);
        UNIT_ASSERT_VALUES_EQUAL_C(record.GetStatus(), Ydb::StatusIds::BAD_REQUEST, record.DebugString());
        UNIT_ASSERT(!record.HasResult());
        UNIT_ASSERT_STRING_CONTAINS(NYql::IssuesFromMessageAsString(record.GetIssues()), "DeadlineMicros");
    }

    Y_UNIT_TEST(ExpiredValidationReturnsTimeoutBeforeAdmissionChecks) {
        TCompileAdmissionTest test;
        auto bootstraps = test.BlockWorkerBootstraps();
        Y_DEFER { bootstraps.Stop().Unblock(); };
        test.SendValidation(1);
        test.Runtime.WaitFor("admitted column validation", [&] { return !bootstraps.empty(); }, TDuration::Seconds(30));
        bootstraps.Stop();

        const auto queued = test.Runtime.AllocateEdgeActor();
        test.SendValidation(2, queued);
        const auto probe = test.Runtime.AllocateEdgeActor();
        test.SendValidation(3, probe);
        UNIT_ASSERT_VALUES_EQUAL(test.ReceiveValidation(probe)->Get()->Record.GetStatus(), Ydb::StatusIds::OVERLOADED);
        test.SendValidation(4, {}, 1, test.Runtime.GetCurrentTime());
        const auto response = test.ReceiveValidation();
        UNIT_ASSERT_VALUES_EQUAL(response->Cookie, 4u);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetStatus(), Ydb::StatusIds::TIMEOUT);

        bootstraps.Unblock();
        UNIT_ASSERT_VALUES_EQUAL(test.ReceiveValidation()->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(test.ReceiveValidation(queued)->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
    }

    Y_UNIT_TEST(ColumnExpressionValidationChecksExpectedComputeDatabase) {
        TCompileAdmissionTest test;
        const auto send = [&](const TString& database) {
            auto request = MakeHolder<NPrivateEvents::TEvValidateColumnExpressionsRequest>(NKikimrSchemeOp::TTableDescription{});
            request->Record.SetExpectedComputeDatabase(database);
            test.Runtime.Send(new IEventHandle(MakeKqpCompileServiceID(test.Runtime.GetNodeId()),
                test.Edge, request.Release()));
        };

        send("/Root/Other");
        const auto wrong = test.ReceiveValidation();
        UNIT_ASSERT_VALUES_EQUAL_C(wrong->Get()->Record.GetStatus(), Ydb::StatusIds::UNAVAILABLE,
            wrong->Get()->Record.DebugString());

        send("/Root");
        const auto valid = test.ReceiveValidation();
        UNIT_ASSERT_VALUES_EQUAL_C(valid->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS,
            valid->Get()->Record.DebugString());

        auto pool = MakeHolder<TEvTenantPool::TEvTenantPoolStatus>();
        pool->Record.AddSlots()->SetAssignedTenant("/Root/Compute");
        test.Runtime.Send(new IEventHandle(test.CompileServiceActor, test.Edge, pool.Release()));
        send("/Root");
        const auto stale = test.ReceiveValidation();
        UNIT_ASSERT_VALUES_EQUAL_C(stale->Get()->Record.GetStatus(), Ydb::StatusIds::UNAVAILABLE,
            stale->Get()->Record.DebugString());
        send("/Root/Compute");
        const auto assigned = test.ReceiveValidation();
        UNIT_ASSERT_VALUES_EQUAL_C(assigned->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS,
            assigned->Get()->Record.DebugString());
    }

    Y_UNIT_TEST_TWIN(ColumnExpressionValidationSkipsVersionSyncForDedicatedDatabase, LegacySubdomain) {
        using TNavigate = NSchemeCache::TSchemeCacheNavigate;
        TCompileAdmissionTest test;
        const TString database = "/Root/Dedicated";
        test.AssignComputeDatabase(database);
        auto cached = test.BlockComputeRouteCheck(database, /*syncVersion=*/false);
        auto checks = test.BlockComputeRouteCheck(database);
        auto request = test.MakeValidationRequest();
        request->Record.SetLogicalDatabase(database);
        request->Record.SetExpectedComputeDatabase(database);
        test.Runtime.Send(new IEventHandle(test.CompileService, test.Edge, request.Release()));
        test.Runtime.WaitFor("database type lookup", [&] { return !cached.empty() || !checks.empty(); }, TDuration::Seconds(30));
        UNIT_ASSERT(checks.empty());
        const TPathId databaseId(1, 2);
        test.ReplyToCachedDatabaseLookup(cached.front(), LegacySubdomain ? TNavigate::KindSubdomain : TNavigate::KindExtSubdomain,
            databaseId, databaseId);

        const auto response = test.ReceiveValidation();
        UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS, response->Get()->Record.DebugString());
        UNIT_ASSERT(checks.empty());
    }

    Y_UNIT_TEST_QUAD(ColumnExpressionValidationRechecksComputeRoute, UseShared, MappingChanged) {
        using TNavigate = NSchemeCache::TSchemeCacheNavigate;
        using TMode = NKikimrSubDomains::EServerlessComputeResourcesMode;

        TCompileAdmissionTest test;
        const TString database = "/Root/Serverless";
        const TString computeDatabase = UseShared ? TString("/Root") : database;
        if constexpr (!UseShared) {
            test.AssignComputeDatabase(database);
        }

        const TPathId databaseId(1, 2);
        const TPathId sharedId(1, 1);
        auto cached = test.BlockComputeRouteCheck(database, /*syncVersion=*/false);
        auto checks = test.BlockComputeRouteCheck(database);
        // A BAD_REQUEST from the old exclusive pool must also be discarded after a switch.
        auto request = test.MakeValidationRequest(1, TInstant::Max(),
            !UseShared && MappingChanged ? "'not a Uint64'" : "RandomNumber(1)");
        request->Record.SetLogicalDatabase(database);
        request->Record.SetExpectedComputeDatabase(computeDatabase);
        test.Runtime.Send(new IEventHandle(test.CompileService, test.Edge, request.Release(), 0, 7));
        if constexpr (!UseShared) {
            test.Runtime.WaitFor("serverless database type lookup", [&] { return !cached.empty(); }, TDuration::Seconds(30));
            test.ReplyToCachedDatabaseLookup(cached.front(), TNavigate::KindExtSubdomain, databaseId, sharedId);
        }
        test.Runtime.WaitFor("compute route rechecked after validation", [&] { return !checks.empty(); }, TDuration::Seconds(30));

        const auto worker = checks.front()->Sender;
        auto navigate = std::move(checks.front()->Get()->Request);
        checks.clear();
        auto& logical = navigate->ResultSet.front();
        logical.Status = TNavigate::EStatus::Ok;
        logical.Kind = TNavigate::KindExtSubdomain;
        logical.DomainInfo = MakeIntrusive<NSchemeCache::TDomainInfo>(databaseId, sharedId);
        logical.DomainInfo->ServerlessComputeResourcesMode = UseShared != MappingChanged
            ? TMode::EServerlessComputeResourcesModeShared : TMode::EServerlessComputeResourcesModeExclusive;
        UNIT_ASSERT_VALUES_EQUAL(navigate->ResultSet.size(), UseShared ? 2u : 1u);
        if constexpr (UseShared) {
            auto& shared = navigate->ResultSet.back();
            UNIT_ASSERT_VALUES_EQUAL(CanonizePath(shared.Path), computeDatabase);
            shared.Status = TNavigate::EStatus::Ok;
            shared.Kind = TNavigate::KindSubdomain;
            shared.DomainInfo = MakeIntrusive<NSchemeCache::TDomainInfo>(sharedId, sharedId);
        }
        test.Runtime.Send(worker, test.Edge, new TEvTxProxySchemeCache::TEvNavigateKeySetResult(navigate.Release()));

        const auto response = test.ReceiveValidation();
        UNIT_ASSERT_VALUES_EQUAL(response->Cookie, 7u);
        const auto& result = response->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), MappingChanged ? Ydb::StatusIds::UNAVAILABLE : Ydb::StatusIds::SUCCESS,
            result.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(result.HasResult(), !MappingChanged);
        if constexpr (MappingChanged) {
            UNIT_ASSERT_STRING_CONTAINS(NYql::IssuesFromMessageAsString(result.GetIssues()), "compute mapping changed");
        }
    }

    Y_UNIT_TEST_TWIN(ColumnExpressionValidationTimesOutWaitingForComputeRoute, BeforeCompilation) {
        TCompileAdmissionTest test(1, 1, {}, 1000);
        const TString database = "/Root/Serverless";
        const TString computeDatabase = BeforeCompilation ? database : TString("/Root");
        if constexpr (BeforeCompilation) {
            test.AssignComputeDatabase(computeDatabase);
        }
        auto checks = test.BlockComputeRouteCheck(database, /*syncVersion=*/!BeforeCompilation);
        auto bootstraps = test.BlockWorkerBootstraps();
        Y_DEFER { bootstraps.Stop().Unblock(); };
        auto request = test.MakeValidationRequest();
        request->Record.SetLogicalDatabase(database);
        request->Record.SetExpectedComputeDatabase(computeDatabase);
        test.Runtime.Send(new IEventHandle(test.CompileService, test.Edge, request.Release(), 0, 1));
        test.Runtime.WaitFor("admitted column validation", [&] { return !bootstraps.empty(); }, TDuration::Seconds(30));
        test.Runtime.EnableScheduleForActor(bootstraps.front()->GetRecipientRewrite());
        bootstraps.Stop().Unblock();
        test.Runtime.WaitFor("SchemeCache lookup requested", [&] { return !checks.empty(); }, TDuration::Seconds(30));

        test.Runtime.SimulateSleep(TDuration::Seconds(2));
        const auto response = test.ReceiveValidation();
        UNIT_ASSERT_VALUES_EQUAL(response->Cookie, 1u);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetStatus(), Ydb::StatusIds::TIMEOUT);
        test.SendValidation(2);
        UNIT_ASSERT_VALUES_EQUAL(test.ReceiveValidation()->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
    }

    Y_UNIT_TEST_TWIN(ColumnExpressionValidationFencesTenantReassignment, ReturnToOriginal) {
        TCompileAdmissionTest test;
        auto bootstraps = test.BlockWorkerBootstraps();
        Y_DEFER { bootstraps.Stop().Unblock(); };
        const auto sender = test.Runtime.AllocateEdgeActor();
        test.SendValidation(11, sender, 1, TInstant::Max(), "/Root");
        test.Runtime.WaitFor("admitted column validation", [&] { return !bootstraps.empty(); }, TDuration::Seconds(30));
        bootstraps.Stop();

        const auto assign = [&](const TString& database) {
            auto pool = MakeHolder<TEvTenantPool::TEvTenantPoolStatus>();
            pool->Record.AddSlots()->SetAssignedTenant(database);
            test.Runtime.Send(new IEventHandle(test.CompileServiceActor, test.Edge, pool.Release()));
        };
        assign("/Root/Other");
        if constexpr (ReturnToOriginal) {
            assign("/Root");
        }
        const TString database = ReturnToOriginal ? "/Root" : "/Root/Other";
        test.SendValidation(12, {}, 1, TInstant::Max(), database);
        const auto probe = test.Runtime.AllocateEdgeActor();
        test.SendValidation(13, probe);
        UNIT_ASSERT_VALUES_EQUAL(test.ReceiveValidation(probe)->Get()->Record.GetStatus(), Ydb::StatusIds::OVERLOADED);

        bootstraps.Unblock();
        const auto stale = test.ReceiveValidation(sender);
        UNIT_ASSERT_VALUES_EQUAL(stale->Cookie, 11u);
        UNIT_ASSERT_VALUES_EQUAL(stale->Get()->Record.GetStatus(), Ydb::StatusIds::UNAVAILABLE);
        UNIT_ASSERT(!stale->Get()->Record.HasResult());
        const auto next = test.ReceiveValidation();
        UNIT_ASSERT_VALUES_EQUAL(next->Cookie, 12u);
        UNIT_ASSERT_VALUES_EQUAL(next->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);

        // Repeated assignment notifications must not invalidate an active request.
        auto nextBootstraps = test.BlockWorkerBootstraps();
        Y_DEFER { nextBootstraps.Stop().Unblock(); };
        test.SendValidation(14, sender, 1, TInstant::Max(), database);
        test.Runtime.WaitFor("admitted validation after reassignment", [&] { return !nextBootstraps.empty(); }, TDuration::Seconds(30));
        nextBootstraps.Stop();
        assign(database);
        test.SendValidation(15);
        test.SendValidation(16, probe);
        UNIT_ASSERT_VALUES_EQUAL(test.ReceiveValidation(probe)->Get()->Record.GetStatus(), Ydb::StatusIds::OVERLOADED);
        nextBootstraps.Unblock();
        const auto unchanged = test.ReceiveValidation(sender);
        UNIT_ASSERT_VALUES_EQUAL(unchanged->Cookie, 14u);
        UNIT_ASSERT_VALUES_EQUAL(unchanged->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(test.ReceiveValidation()->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
    }

    Y_UNIT_TEST_TWIN(ColumnExpressionValidationUsesSeparateActiveLimit, ValidationFirst) {
        TCompileAdmissionTest test(NKikimrConfig::TTableServiceConfig().GetCompileMaxActiveRequests(), 16);
        auto bootstraps = test.BlockWorkerBootstraps();
        Y_DEFER { bootstraps.Stop().Unblock(); };

        size_t workers = 0;
        TTestActorRuntime::TRegistrationObserver previousObserver;
        previousObserver = test.Runtime.SetRegistrationObserverFunc([&](auto& runtime, const auto& parent, const auto& actor) {
            previousObserver(runtime, parent, actor);
            workers += parent == test.CompileServiceActor;
        });
        Y_DEFER { test.Runtime.SetRegistrationObserverFunc(previousObserver); };

        const auto probe = test.Runtime.AllocateEdgeActor();
        const auto checkWorkers = [&](size_t expected) {
            test.SendValidation(0, probe, 1, test.Runtime.GetCurrentTime());
            UNIT_ASSERT_VALUES_EQUAL(test.ReceiveValidation(probe)->Get()->Record.GetStatus(), Ydb::StatusIds::TIMEOUT);
            UNIT_ASSERT_VALUES_EQUAL(workers, expected);
        };
        TVector<TActorId> validationSenders;
        const auto sendValidations = [&] {
            for (ui32 i = 0; i < 2; ++i) {
                validationSenders.push_back(test.Runtime.AllocateEdgeActor());
                test.SendValidation(i + 1, validationSenders.back());
            }
        };
        const auto sendQueries = [&] {
            for (ui32 i = 0; i < 5; ++i) {
                test.SendQuery(false, i);
            }
        };

        if constexpr (ValidationFirst) {
            sendValidations();
            checkWorkers(1);
            sendQueries();
        } else {
            sendQueries();
            checkWorkers(4);
            sendValidations();
        }
        checkWorkers(5);

        bootstraps.Stop().Unblock();
        for (ui32 i = 0; i < 5; ++i) {
            test.CheckQuerySucceeded();
        }
        for (const auto& sender : validationSenders) {
            UNIT_ASSERT_VALUES_EQUAL(test.ReceiveValidation(sender)->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
        }
    }

    Y_UNIT_TEST(ColumnExpressionValidationResumesAfterIncreasingActiveLimit) {
        TCompileAdmissionTest test;
        auto bootstraps = test.BlockWorkerBootstraps();
        Y_DEFER { bootstraps.Stop().Unblock(); };

        test.SendValidation(1);
        test.Runtime.WaitFor("first validation admitted", [&] { return !bootstraps.empty(); }, TDuration::Seconds(30));
        const auto queued = test.Runtime.AllocateEdgeActor();
        const auto probe = test.Runtime.AllocateEdgeActor();
        test.SendValidation(2, queued);
        test.SendValidation(3, probe);
        UNIT_ASSERT_VALUES_EQUAL(test.ReceiveValidation(probe)->Get()->Record.GetStatus(), Ydb::StatusIds::OVERLOADED);
        UNIT_ASSERT_VALUES_EQUAL(bootstraps.size(), 1u);

        test.UpdateValidationLimit(2);
        test.Runtime.WaitFor("queued validation admitted", [&] { return bootstraps.size() == 2; }, TDuration::Seconds(30));

        test.SendValidation(4, probe);
        const auto rejected = test.Runtime.AllocateEdgeActor();
        test.SendValidation(5, rejected);
        UNIT_ASSERT_VALUES_EQUAL(test.ReceiveValidation(rejected)->Get()->Record.GetStatus(), Ydb::StatusIds::OVERLOADED);
        UNIT_ASSERT_VALUES_EQUAL(bootstraps.size(), 2u);

        bootstraps.Stop().Unblock();
        UNIT_ASSERT_VALUES_EQUAL(test.ReceiveValidation()->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(test.ReceiveValidation(queued)->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(test.ReceiveValidation(probe)->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
    }

    Y_UNIT_TEST(FullCompileQueueStillAdmitsQueuedValidation) {
        TCompileAdmissionTest test;
        const auto counters = test.Runtime.GetAppData().Counters->GetSubgroup("counters", "kqp");
        const auto compileQueue = counters->FindCounter("Compilation/QueueSize");
        const auto validationQueue = counters->FindCounter("ColumnExpressionValidation/QueueSize");
        UNIT_ASSERT(compileQueue && validationQueue);
        auto bootstraps = test.BlockWorkerBootstraps();
        Y_DEFER { bootstraps.Stop().Unblock(); };

        test.SendQuery();
        test.Runtime.WaitFor("first compilation admitted", [&] { return !bootstraps.empty(); }, TDuration::Seconds(30));
        bootstraps.Stop();
        test.SendQuery(false, 43);
        test.SendQuery(false, 44);
        const auto rejected = test.Runtime.GrabEdgeEvent<TEvKqp::TEvCompileResponse>(test.Edge, TDuration::Seconds(30));
        UNIT_ASSERT(rejected && rejected->Get()->CompileResult);
        UNIT_ASSERT_VALUES_EQUAL(rejected->Get()->CompileResult->Status, Ydb::StatusIds::OVERLOADED);
        UNIT_ASSERT_VALUES_EQUAL(compileQueue->Val(), 1);

        NActors::TBlockEvents<TEvColumnExpressionValidationDone> completions(test.Runtime);
        Y_DEFER { completions.Stop().Unblock(); };
        test.SendValidation(1);
        test.Runtime.WaitFor("validation completed while SQL was blocked", [&] { return !completions.empty(); }, TDuration::Seconds(30));
        const auto queued = test.Runtime.AllocateEdgeActor();
        const auto probe = test.Runtime.AllocateEdgeActor();
        test.SendValidation(2, queued);
        test.SendValidation(3, probe);
        UNIT_ASSERT_VALUES_EQUAL(test.ReceiveValidation(probe)->Get()->Record.GetStatus(), Ydb::StatusIds::OVERLOADED);
        UNIT_ASSERT_VALUES_EQUAL(validationQueue->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(compileQueue->Val(), 1);

        completions.Stop().Unblock();
        UNIT_ASSERT_VALUES_EQUAL(test.ReceiveValidation()->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(test.ReceiveValidation(queued)->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(compileQueue->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(bootstraps.size(), 1u);

        bootstraps.Unblock();
        test.CheckQuerySucceeded();
        test.CheckQuerySucceeded();
    }

    Y_UNIT_TEST(SplitResponseStartsQueuedCompilation) {
        TCompileAdmissionTest test;
        auto bootstraps = test.BlockWorkerBootstraps();
        Y_DEFER { bootstraps.Stop().Unblock(); };
        test.SendQuery(true);
        test.Runtime.WaitFor("admitted split", [&] { return !bootstraps.empty(); }, TDuration::Seconds(30));

        test.SendQuery();
        const auto counters = test.Runtime.GetAppData().Counters->GetSubgroup("counters", "kqp");
        const auto compileQueue = counters->FindCounter("Compilation/QueueSize");
        UNIT_ASSERT(compileQueue);
        test.Runtime.WaitFor("query queued behind split", [&] { return compileQueue->Val() == 1; }, TDuration::Seconds(30));

        bootstraps.Stop().Unblock();
        UNIT_ASSERT(test.Runtime.GrabEdgeEvent<TEvKqp::TEvSplitResponse>(test.Edge, TDuration::Seconds(30)));
        test.CheckQuerySucceeded();
        UNIT_ASSERT_VALUES_EQUAL(compileQueue->Val(), 0);
    }

    Y_UNIT_TEST(ColumnExpressionValidationRejectsConcurrentRetry) {
        TCompileAdmissionTest test(1, 2);
        auto bootstraps = test.BlockWorkerBootstraps();
        Y_DEFER { bootstraps.Stop().Unblock(); };

        test.SendValidation(1);
        test.Runtime.WaitFor("admitted column validation", [&] { return !bootstraps.empty(); }, TDuration::Seconds(30));
        bootstraps.Stop();

        test.SendValidation(2);
        const auto retry = test.ReceiveValidation();
        UNIT_ASSERT_VALUES_EQUAL(retry->Cookie, 2u);
        UNIT_ASSERT_VALUES_EQUAL_C(retry->Get()->Record.GetStatus(), Ydb::StatusIds::OVERLOADED,
            "A retry started while the original validation was still active");

        const auto unrelated = test.Runtime.AllocateEdgeActor();
        test.SendValidation(3, unrelated);
        test.SendValidation(4, unrelated);
        const auto queuedRetry = test.ReceiveValidation(unrelated);
        UNIT_ASSERT_VALUES_EQUAL(queuedRetry->Cookie, 4u);
        UNIT_ASSERT_VALUES_EQUAL_C(queuedRetry->Get()->Record.GetStatus(), Ydb::StatusIds::OVERLOADED,
            "A retry was queued while the original validation was still queued");

        bootstraps.Unblock();
        const auto first = test.ReceiveValidation();
        UNIT_ASSERT_VALUES_EQUAL(first->Cookie, 1u);
        UNIT_ASSERT_VALUES_EQUAL_C(first->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS, first->Get()->Record.DebugString());
        const auto independent = test.ReceiveValidation(unrelated);
        UNIT_ASSERT_VALUES_EQUAL(independent->Cookie, 3u);
        UNIT_ASSERT_VALUES_EQUAL_C(independent->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS, independent->Get()->Record.DebugString());

        test.SendValidation(5);
        const auto next = test.ReceiveValidation();
        UNIT_ASSERT_VALUES_EQUAL(next->Cookie, 5u);
        UNIT_ASSERT_VALUES_EQUAL_C(next->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS, next->Get()->Record.DebugString());
    }

    Y_UNIT_TEST(ColumnExpressionValidationHoldsSlotUntilDone) {
        TCompileAdmissionTest test;
        NActors::TBlockEvents<TEvColumnExpressionValidationDone> completions(test.Runtime);
        Y_DEFER { completions.Stop().Unblock(); };
        test.SendValidation(1);
        test.Runtime.WaitFor("column validation done", [&] { return !completions.empty(); }, TDuration::Seconds(30));

        test.SendQuery();
        test.CheckQuerySucceeded();
        const auto queued = test.Runtime.AllocateEdgeActor();
        test.SendValidation(2, queued);
        const auto probe = test.Runtime.AllocateEdgeActor();
        test.SendValidation(3, probe);
        const auto busy = test.ReceiveValidation(probe);
        UNIT_ASSERT_VALUES_EQUAL(busy->Cookie, 3u);
        UNIT_ASSERT_VALUES_EQUAL(busy->Get()->Record.GetStatus(), Ydb::StatusIds::OVERLOADED);

        completions.Stop().Unblock();
        const auto result = test.ReceiveValidation();
        UNIT_ASSERT_VALUES_EQUAL(result->Cookie, 1u);
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS, result->Get()->Record.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(test.ReceiveValidation(queued)->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
    }

    Y_UNIT_TEST(PreparedWritesUseExecutionTimeDefaults) {
        TTestFixture fixture;
        fixture.Exec(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                ts Timestamp NOT NULL DEFAULT CurrentUtcTimestamp(),
                r Uint64 NOT NULL DEFAULT RandomNumber(1),
                observed_ts Timestamp NOT NULL,
                PRIMARY KEY (k)
            );
        )");
        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "ts"), "CurrentUtcTimestamp()");
        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "r"), "RandomNumber(1)");

        auto tableClient = fixture.Runner().GetTableClient();
        auto tableSession = tableClient.CreateSession().ExtractValueSync().GetSession();
        auto prepareResult = tableSession.PrepareDataQuery(R"(
            DECLARE $k AS Int32;
            INSERT INTO `/Root/TestTable` (k, observed_ts)
            VALUES ($k, CurrentUtcTimestamp())
            RETURNING k, ts, r, observed_ts;
        )").ExtractValueSync();
        UNIT_ASSERT_C(prepareResult.IsSuccess(), prepareResult.GetIssues().ToString());
        auto prepared = prepareResult.GetQuery();
        NYdb::NTable::TExecDataQuerySettings settings;
        settings.KeepInQueryCache(true).CollectQueryStats(NYdb::NTable::ECollectQueryStatsMode::Basic);

        // Neither the schema nor the prepared handle changes between executions.
        for (i32 key : {1, 2}) {
            auto params = prepared.GetParamsBuilder().AddParam("$k").Int32(key).Build().Build();
            const auto before = TInstant::Now();
            auto result = prepared.Execute(
                NYdb::NTable::TTxControl::BeginTx().CommitTx(), params, settings).ExtractValueSync();
            const auto after = TInstant::Now();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT(result.GetStats());
            if (key == 2) {
                UNIT_ASSERT(NYdb::TProtoAccessor::GetProto(*result.GetStats()).compilation().from_cache());
            }
            UNIT_ASSERT_VALUES_EQUAL(result.GetResultSets().size(), 1u);
            TResultSetParser parser(result.GetResultSet(0));
            UNIT_ASSERT(parser.TryNextRow());
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("k").GetInt32(), key);
            const auto timestamp = parser.ColumnParser("ts").GetTimestamp();
            UNIT_ASSERT_C(before <= timestamp && timestamp <= after,
                "DEFAULT timestamp outside its execution window: " << before << " <= " << timestamp << " <= " << after);
            // Zero-argument timestamps use the same execution binding in both expressions.
            UNIT_ASSERT_VALUES_EQUAL(timestamp, parser.ColumnParser("observed_ts").GetTimestamp());
            // Require a non-null random value; compare its actual value with storage below.
            parser.ColumnParser("r").GetUint64();
            UNIT_ASSERT(!parser.TryNextRow());
            CompareYson(FormatResultSetYson(result.GetResultSet(0)), fixture.QueryYson(
                TStringBuilder() << "SELECT k, ts, r, observed_ts FROM TestTable WHERE k = " << key << ";"));
        }
        fixture.Check("SELECT k FROM TestTable ORDER BY k;", "[[1];[2]]");
    }

    Y_UNIT_TEST(NotNullWithNonNullableExpr) {
        TTestFixture fixture;
        fixture.Exec(DefaultExprDDL("ts Timestamp NOT NULL DEFAULT CurrentUtcTimestamp()"));

        fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");
        fixture.Check("SELECT k, ts IS NOT NULL FROM TestTable;", "[[1;%true]]");
    }

    Y_UNIT_TEST(NotNullDefaultOmitted) {
        TTestFixture fixture;
        fixture.Exec(DefaultExprDDL(TStringBuilder() << "v Uint64 NOT NULL DEFAULT " << DefaultExpr));

        fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");
        fixture.Check("SELECT k, v FROM TestTable;", "[[1;42u]]");
    }

    // A generated column is computed from the row and so cannot be a key; a DEFAULT column has no
    // such dependency
    Y_UNIT_TEST(OnPrimaryKey) {
        TTestFixture fixture;
        fixture.Exec(TStringBuilder() << R"(
            CREATE TABLE TestTable (
                id Uint64 NOT NULL DEFAULT )" << DefaultExpr << R"(,
                v Int32,
                PRIMARY KEY (id)
            );
        )");

        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "id"), DefaultExpr);

        fixture.Exec("INSERT INTO TestTable (v) VALUES (1);");
        fixture.Check("SELECT id, v FROM TestTable;", "[[42u;[1]]]");
    }

    Y_UNIT_TEST(TtlColumn) {
        TTestFixture fixture;
        fixture.Exec(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                ts Timestamp DEFAULT CurrentUtcTimestamp(),
                PRIMARY KEY (k)
            ) WITH (TTL = Interval("PT1H") ON ts);
        )");
        fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");
        fixture.Check("SELECT k, ts IS NOT NULL FROM TestTable;", "[[1;%true]]");
    }

    Y_UNIT_TEST(MultipleDefaultsIndependent) {
        TTestFixture fixture;
        fixture.Exec(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                a Uint64 DEFAULT RandomNumber(1) * 0ul + 1ul,
                b Uint64 DEFAULT RandomNumber(2) * 0ul + 2ul,
                PRIMARY KEY (k)
            );
        )");

        fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");
        fixture.Exec("INSERT INTO TestTable (k, a) VALUES (2, 100ul);");
        fixture.Check("SELECT k, a, b FROM TestTable ORDER BY k;", "[[1;[1u];[2u]];[2;[100u];[2u]]]");
    }

    Y_UNIT_TEST(BatchedDefaultsPreserveProjectionOrderAndNullability) {
        TTestFixture fixture;
        fixture.Exec(R"(
            CREATE TABLE TestTable (
                expr_first Uint64 NOT NULL DEFAULT RandomNumber(1) * 0ul + 11ul,
                ordinary_before Int32,
                literal_middle Uint64 NOT NULL DEFAULT 22ul,
                k Int32 NOT NULL,
                nullable_expr Bool DEFAULT (RandomNumber(2) * 0ul + 2ul) IN AsList(1ul, NULL),
                ordinary_after Utf8,
                expr_last Uint64 DEFAULT RandomNumber(3) * 0ul + 33ul,
                PRIMARY KEY (k)
            );
        )");

        fixture.Exec(R"(
            INSERT INTO TestTable (ordinary_after, k, ordinary_before)
            VALUES ("first", 1, 7);
        )");
        fixture.Exec(R"(
            INSERT INTO TestTable (expr_last, ordinary_before, k, expr_first, ordinary_after)
            VALUES (99ul, 8, 2, 88ul, "second");
        )");

        fixture.Check(R"(
            SELECT k, expr_first, ordinary_before, literal_middle,
                nullable_expr, ordinary_after, expr_last
            FROM TestTable ORDER BY k;
        )", R"(
            [[1;11u;[7];22u;#;["first"];[33u]];
             [2;88u;[8];22u;#;["second"];[99u]]]
        )");
    }

    Y_UNIT_TEST(ManyBatchedDefaultsMapToCorrectColumns) {
        TTestFixture fixture;
        fixture.Exec(ManyDefaultsTableDDL());

        fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");
        fixture.Exec(ManyDefaultsOverrideInsert());

        fixture.Check(SelectManyDefaults(), ExpectedManyDefaults());
    }

    Y_UNIT_TEST(CoercibleType) {
        TTestFixture fixture;
        // The expression is Uint64, the column is Int64
        fixture.Exec(DefaultExprDDL(TStringBuilder() << "v Int64 DEFAULT " << DefaultExpr));

        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "v"), DefaultExpr);

        fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");
        fixture.Check("SELECT k, v FROM TestTable;", "[[1;[42]]]");
    }

    Y_UNIT_TEST(NamedNodeRejected) {
        TTestFixture fixture;
        fixture.Rejects(DefaultExprDDL("v Uint64 DEFAULT RandomNumber(1) * $factor + 42ul", "$factor = 0ul;\n"),
            "Unknown name: $factor");
    }

    Y_UNIT_TEST(UnrelatedPragmaAccepted) {
        TTestFixture fixture;
        fixture.Exec(DefaultExprDDL(TStringBuilder() << "v Uint64 DEFAULT " << DefaultExpr,
            "PRAGMA AnsiInForEmptyOrNullableItemsCollections;\n"));

        fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");
        fixture.Check("SELECT k, v FROM TestTable;", "[[1;[42u]]]");
    }

    Y_UNIT_TEST(DisableAnsiInPragmaRejectsExpressionDefault) {
        TTestFixture fixture;
        const std::string disabled = "PRAGMA DisableAnsiInForEmptyOrNullableItemsCollections;\n";
        const std::string column = "v Bool DEFAULT (RandomNumber(1) * 0ul + 2ul) IN AsList(1ul, NULL)";
        fixture.Rejects(DefaultExprDDL(column, disabled), "DisableAnsiInForEmptyOrNullableItemsCollections");

        fixture.Exec(DefaultExprDDL("v Uint32 DEFAULT 5", disabled));
        UNIT_ASSERT(fixture.ColumnDesc("/Root/TestTable", "v").HasDefaultFromLiteral());
        fixture.Exec("DROP TABLE TestTable;");

        fixture.Exec(DefaultExprDDL(column, disabled + "PRAGMA AnsiInForEmptyOrNullableItemsCollections;\n"));
        fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");
        fixture.Check("SELECT k, v FROM TestTable;", "[[1;#]]");
    }

    Y_UNIT_TEST(DisableAnsiInPragmaRejectsAlterExpressionDefault) {
        TTestFixture fixture;
        fixture.Exec(DefaultExprDDL("v Bool DEFAULT true"));
        const TString disabled = "PRAGMA DisableAnsiInForEmptyOrNullableItemsCollections;\n";
        const TString expression = "(RandomNumber(1) * 0ul + 2ul) IN AsList(1ul, NULL)";
        const TString alter = TStringBuilder() << "ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT " << expression << ";";

        fixture.Rejects(disabled + alter, "DEFAULT expressions do not support PRAGMA DisableAnsiInForEmptyOrNullableItemsCollections");
        fixture.Check("INSERT INTO TestTable (k) VALUES (1) RETURNING k, v;", "[[1;[%true]]]");

        fixture.Exec(disabled + "ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT false;");
        fixture.Check("INSERT INTO TestTable (k) VALUES (2) RETURNING k, v;", "[[2;[%false]]]");

        fixture.Exec(disabled + "PRAGMA AnsiInForEmptyOrNullableItemsCollections;\n" + alter);
        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "v"), expression);
        fixture.Check("INSERT INTO TestTable (k) VALUES (3) RETURNING k, v;", "[[3;#]]");
    }

    Y_UNIT_TEST_TWIN(NonDefaultLexicalPragmasRejectExpressionDefaults, Alter) {
        TTestFixture fixture;
        if constexpr (Alter) {
            fixture.Exec(DefaultExprDDL("v Int32 DEFAULT 7"));
        }

        const auto ddl = [](TStringBuf expression) -> TString {
            if constexpr (Alter) {
                return TStringBuilder() << "ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT " << expression << ";";
            } else {
                return DefaultExprDDL(TStringBuilder() << "v Int32 DEFAULT " << expression);
            }
        };

        struct TCase {
            TStringBuf Name;
            TStringBuf Override;
            TStringBuf Reset;
            TStringBuf Expression;
        };
        const TCase cases[] = {
            {"CheckedOps", "CheckedOps = 'true'", "CheckedOps = 'false'",
                "CAST(RandomNumber(1) * 0ul + 2147483647ul AS Int32) + 1"},
            {"ClassicDivision", "ClassicDivision('false')", "ClassicDivision = 'true'",
                "CAST(((RandomNumber(1) * 0ul + 3ul) / 2ul) * 10ul AS Int32)"},
            {"UnicodeLiterals", "UnicodeLiterals", "DisableUnicodeLiterals",
                "IF(FormatType(TypeOf('x')) = 'Utf8's, 1, 2) + CAST(RandomNumber(1) * 0ul AS Int32)"},
        };
        TStringBuilder resetPragmas;
        for (const auto& test : cases) {
            const TString pragma = TStringBuilder() << "PRAGMA " << test.Override << ";\n";
            fixture.Rejects(pragma + ddl(test.Expression), TStringBuilder() << "DEFAULT expressions do not support PRAGMA " << test.Name);
            resetPragmas << pragma << "PRAGMA " << test.Reset << ";\n";
        }

        if constexpr (Alter) {
            fixture.Check("INSERT INTO TestTable (k) VALUES (1) RETURNING k, v;", "[[1;[7]]]");
        }
        const TString expression = "CAST(RandomNumber(1) * 0ul AS Int32) + 42";
        fixture.Exec(resetPragmas + ddl(expression));
        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "v"), expression);
        fixture.Check("INSERT INTO TestTable (k) VALUES (2) RETURNING k, v;", "[[2;[42]]]");
    }

    Y_UNIT_TEST(UnrelatedDeclareAccepted) {
        TTestFixture fixture;
        // Unrelated query declarations are not part of the stored expression
        fixture.Exec(DefaultExprDDL(TStringBuilder() << "v Uint64 DEFAULT " << DefaultExpr,
            "DECLARE $unused AS Int32;\n"));

        fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");
        fixture.Check("SELECT k, v FROM TestTable;", "[[1;[42u]]]");
    }

    Y_UNIT_TEST_TWIN(LiteralDefaultPreservesMetadata, Enabled) {
        TTestFixture fixture(TFixtureOptions{.FeatureFlagEnabled = Enabled});
        fixture.Exec(DefaultExprDDL("v Uint32 DEFAULT 5"));

        const auto col = fixture.ColumnDesc("/Root/TestTable", "v");
        UNIT_ASSERT_C(col.HasDefaultFromLiteral(), col.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(col.GetDefaultFromLiteral().type().type_id()),
            static_cast<int>(Ydb::Type::UINT32));
        UNIT_ASSERT_VALUES_EQUAL(col.GetDefaultFromLiteral().value().uint32_value(), 5u);

        auto tableClient = fixture.Runner().GetTableClient();
        auto session = tableClient.GetSession().GetValueSync().GetSession();
        auto describe = session.DescribeTable("/Root/TestTable").GetValueSync();
        UNIT_ASSERT_C(describe.IsSuccess(), describe.GetIssues().ToString());
        const auto& proto = NYdb::TProtoAccessor::GetProto(describe.GetTableDescription());
        bool found = false;
        for (const auto& column : proto.columns()) {
            if (column.name() == "v") {
                found = true;
                UNIT_ASSERT_C(column.has_from_literal(), column.ShortDebugString());
                UNIT_ASSERT_VALUES_EQUAL(column.from_literal().value().uint32_value(), 5u);
            }
        }
        UNIT_ASSERT_C(found, "column v not found in DescribeTable");

        fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");
        fixture.Check("SELECT k, v FROM TestTable;", "[[1;[5u]]]");
    }

    Y_UNIT_TEST_TWIN(ConstantDefaultPreservesMetadata, Enabled) {
        TTestFixture fixture(TFixtureOptions{.FeatureFlagEnabled = Enabled});
        fixture.Exec(DefaultExprDDL("v Int32 DEFAULT (1 + 2) * 3"));
        const auto column = fixture.ColumnDesc("/Root/TestTable", "v");
        UNIT_ASSERT_C(column.HasDefaultFromLiteral(), column.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(column.GetDefaultFromLiteral().value().int32_value(), 9);

        fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");
        fixture.Check("SELECT k, v FROM TestTable;", "[[1;[9]]]");
    }

    Y_UNIT_TEST_TWIN(CoercedConstantDefaultPreservesMetadata, Enabled) {
        TTestFixture fixture(TFixtureOptions{.FeatureFlagEnabled = Enabled});
        fixture.Exec(DefaultExprDDL("v Int64 DEFAULT CAST(7 AS Int64) + 2l"));
        const auto column = fixture.ColumnDesc("/Root/TestTable", "v");
        UNIT_ASSERT_C(column.HasDefaultFromLiteral(), column.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(column.GetDefaultFromLiteral().value().int64_value(), 9);
        fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");
        fixture.Check("SELECT k, v FROM TestTable;", "[[1;[9]]]");
    }

    Y_UNIT_TEST_TWIN(CoercedDefaultPreservesMetadata, Enabled) {
        TTestFixture fixture(TFixtureOptions{.FeatureFlagEnabled = Enabled});
        for (const auto& [expression, expected] : {
            std::pair{"Abs(-5)", 5},
            std::pair{"ListSum(ListMap(AsList(2, 3), ($x) -> { RETURN $x; }))", 5},
            std::pair{R"(String::LevensteinDistance("a", "b"))", 1}})
        {
            fixture.Exec(DefaultExprDDL(TStringBuilder() << "v Int64 DEFAULT " << expression));
            const auto column = fixture.ColumnDesc("/Root/TestTable", "v");
            UNIT_ASSERT_C(column.HasDefaultFromLiteral(), column.DebugString());
            UNIT_ASSERT_VALUES_EQUAL(column.GetDefaultFromLiteral().value().int64_value(), expected);
            fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");
            fixture.Check("SELECT k, v FROM TestTable;", TStringBuilder() << "[[1;[" << expected << "]]]");
            fixture.Exec("DROP TABLE TestTable;");
        }
    }

    Y_UNIT_TEST(RuntimeSettingCoercionStaysExpression) {
        TTestFixture fixture;
        for (const auto* expression : {
            "Length(Yql::HostRuntimeSetting('test'))",
            "Length(Yql::UdfRuntimeSetting('String', 'test'))",
            // The ordinary KQP runner does not install the common DQ transform
            // needed to lower CurrentActorId; this case checks its metadata only.
            "Length(Yql::CurrentActorId())"})
        {
            fixture.Exec(DefaultExprDDL(TStringBuilder() << "v Int64 DEFAULT " << expression));
            AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "v"), expression);
            if (TString(expression).Contains("RuntimeSetting")) {
                // An unknown host setting and an absent UDF setting both return NULL.
                fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");
                fixture.Check("SELECT k, v FROM TestTable;", "[[1;#]]");
            }
            fixture.Exec("DROP TABLE TestTable;");
        }
    }

    Y_UNIT_TEST(CurrentActorIdDefaultExecutesWithCommonDqTransform) {
        auto appConfig = DefaultExprAppConfig();
        appConfig.MutableFeatureFlags()->SetEnableExternalDataSources(false);
        appConfig.MutableFeatureFlags()->SetEnableTopicsSqlIoOperations(false);
        appConfig.MutableFeatureFlags()->SetEnableStreamingQueries(false);

        // Proxy bootstrap needs a driver, PQ gateway and credentials even though
        // this test uses only a local table. Keep their owners alive past the runner.
        NYdb::TDriverConfig driverConfig;
        driverConfig.SetDiscoveryMode(NYdb::EDiscoveryMode::Async);
        auto driver = MakeSharedYdbDriverWithStop(std::make_unique<NYdb::TDriver>(driverConfig));
        auto credentialsFactory = NYql::CreateStructuredTokenCredentialsFactory();
        const auto& queryConfig = appConfig.GetQueryServiceConfig();
        auto setupFactory = std::make_shared<TKqpFederatedQuerySetupFactoryMock>(
            nullptr, nullptr, credentialsFactory, nullptr,
            queryConfig.GetS3(), queryConfig.GetGeneric(), queryConfig.GetYt(), nullptr,
            queryConfig.GetSolomon(), nullptr, NYql::NDq::TS3ReadActorFactoryConfig{},
            NYql::CreateCommonDqTaskTransformFactory(), NYql::TPqGatewayConfig{},
            MakePqGatewayFactory(driver, credentialsFactory), nullptr, driver);
        TTestFixture fixture(TKikimrSettings(appConfig)
            .SetWithSampleTables(false)
            .SetFederatedQuerySetupFactory(setupFactory));
        fixture.Exec(DefaultExprDDL("v String NOT NULL DEFAULT Yql::CurrentActorId()"));
        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "v"), "Yql::CurrentActorId()");

        auto db = fixture.Runner().GetQueryClient();
        auto session = db.GetSession().GetValueSync().GetSession();
        auto result = session.ExecuteQuery(
            "INSERT INTO TestTable (k) VALUES (1) RETURNING k, v;", TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSets().size(), 1u);
        TResultSetParser parser(result.GetResultSet(0));
        UNIT_ASSERT(parser.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("k").GetInt32(), 1);
        const TString actorId(parser.ColumnParser("v").GetString());
        // Parse validates [NodeId:LocalId:Hint] only; the printable form cannot
        // reconstruct actor identity and is not compared with another callable.
        NActors::TActorId parsedShape;
        UNIT_ASSERT_C(parsedShape.Parse(actorId.data(), actorId.size()), actorId);
        UNIT_ASSERT(!parser.TryNextRow());
        CompareYson(FormatResultSetYson(result.GetResultSet(0)),
            fixture.QueryYson("SELECT k, v FROM TestTable;"));
    }

    Y_UNIT_TEST_TWIN(AddCoercedDefaultPreservesMetadata, Enabled) {
        TTestFixture fixture(TFixtureOptions{.FeatureFlagEnabled = Enabled});
        fixture.Exec(DefaultExprDDL("v Int64"));
        fixture.Exec("ALTER TABLE TestTable ADD COLUMN added Int64 DEFAULT Abs(-5);");
        const auto column = fixture.ColumnDesc("/Root/TestTable", "added");
        UNIT_ASSERT_C(column.HasDefaultFromLiteral(), column.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(column.GetDefaultFromLiteral().value().int64_value(), 5);
        fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");
        fixture.Check("SELECT k, added FROM TestTable;", "[[1;[5]]]");
    }

    Y_UNIT_TEST_TWIN(SetCoercedDefaultPreservesMetadata, Enabled) {
        TTestFixture fixture(TFixtureOptions{.FeatureFlagEnabled = Enabled});
        fixture.Exec(DefaultExprDDL("v Int64"));
        fixture.Exec("ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT Abs(-5);");
        const auto column = fixture.ColumnDesc("/Root/TestTable", "v");
        UNIT_ASSERT_C(column.HasDefaultFromLiteral(), column.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(column.GetDefaultFromLiteral().value().int64_value(), 5);
        fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");
        fixture.Check("SELECT k, v FROM TestTable;", "[[1;[5]]]");
    }

    Y_UNIT_TEST_TWIN(LegacyDefaultConstructorsPreserveLiteralMetadata, Enabled) {
        TTestFixture fixture(TFixtureOptions{.FeatureFlagEnabled = Enabled});
        fixture.Exec(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                negative Int32 DEFAULT -5,
                text Utf8 DEFAULT CAST("hello" AS Utf8),
                amount Decimal(22,9) DEFAULT Decimal("1.11", 22, 9),
                json Json DEFAULT Json('{"k":1}'),
                PRIMARY KEY (k)
            );
        )");
        for (const auto* name : {"negative", "text", "amount", "json"}) {
            const auto column = fixture.ColumnDesc("/Root/TestTable", name);
            UNIT_ASSERT_C(column.HasDefaultFromLiteral(), column.DebugString());
        }
        fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");
        fixture.Check("SELECT k, negative, text FROM TestTable;", R"([[1;[-5];["hello"]]])");
        auto result = fixture.Runner().GetQueryClient().ExecuteQuery(
            "SELECT amount, json FROM TestTable;", TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        TResultSetParser parser(result.GetResultSet(0));
        UNIT_ASSERT(parser.TryNextRow());
        const auto amount = parser.ColumnParser("amount").GetOptionalDecimal();
        const auto json = parser.ColumnParser("json").GetOptionalJson();
        UNIT_ASSERT(amount.has_value());
        UNIT_ASSERT(json.has_value());
        UNIT_ASSERT_VALUES_EQUAL(amount->ToString(), "1.11");
        UNIT_ASSERT_VALUES_EQUAL(*json, R"({"k":1})");
        UNIT_ASSERT(!parser.TryNextRow());
    }

    Y_UNIT_TEST_TWIN(NullDefault, Enabled) {
        TTestFixture fixture(TFixtureOptions{.FeatureFlagEnabled = Enabled});
        fixture.Exec(DefaultExprDDL("v Int32 DEFAULT NULL"));
        fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");
        fixture.Check("SELECT k, v FROM TestTable;", "[[1;#]]");
    }

    Y_UNIT_TEST(FeatureFlagDisabled) {
        TTestFixture fixture(TFixtureOptions{.FeatureFlagEnabled = false});
        fixture.Rejects(ValueTableDDL(), "DEFAULT expressions are disabled");
    }

    Y_UNIT_TEST_QUAD(ExpressionDefaultsRequireWriteSettings, EnableIndexStreamWrite, EnableCompileTimeDefaults) {
        auto appConfig = DefaultExprAppConfig();
        auto* config = appConfig.MutableTableServiceConfig();
        config->SetEnableIndexStreamWrite(EnableIndexStreamWrite);
        config->SetEnableCompileTimeDefaults(EnableCompileTimeDefaults);
        TTestFixture fixture(TKikimrSettings(appConfig).SetWithSampleTables(false));

        if constexpr (EnableIndexStreamWrite && EnableCompileTimeDefaults) {
            fixture.Exec(ValueTableDDL());
            AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "v"), DefaultExpr);
            fixture.Exec("ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT RandomNumber(1);");
            AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "v"), "RandomNumber(1)");
            return;
        }

        const TString error = "DEFAULT expressions require EnableIndexStreamWrite and EnableCompileTimeDefaults";

        fixture.Rejects(ValueTableDDL(), error);
        fixture.Exec(DefaultExprDDL("v Uint64 DEFAULT 7ul"));
        fixture.Exec("ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT 8ul;");
        fixture.Rejects("ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT RandomNumber(1);", error);

        const auto column = fixture.ColumnDesc("/Root/TestTable", "v");
        UNIT_ASSERT_C(column.HasDefaultFromLiteral(), column.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(column.GetDefaultFromLiteral().value().uint64_value(), 8u);
    }

    Y_UNIT_TEST(CoercibleSourceRequiresFeatureFlag) {
        TTestFixture fixture(TFixtureOptions{.FeatureFlagEnabled = false});
        fixture.Rejects(DefaultExprDDL(TStringBuilder() << "v Int64 DEFAULT " << DefaultExpr),
            "DEFAULT expressions are disabled");
    }

    Y_UNIT_TEST(PersistedDefaultWorksAfterFeatureDisabled) {
        TTestFixture fixture;
        fixture.Exec(DefaultExprDDL(TStringBuilder() << "v Uint64 DEFAULT " << DefaultExpr));
        fixture.DisableExpressionDefaults("/Root/TestTable");
        fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");
        fixture.Exec("INSERT INTO TestTable (k, v) VALUES (2, 7ul);");
        fixture.Check("SELECT k, v FROM TestTable ORDER BY k;", "[[1;[42u]];[2;[7u]]]");
        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "v"), DefaultExpr);
        fixture.Rejects("ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT RandomNumber(2);",
            "DEFAULT expressions are disabled");
    }

    Y_UNIT_TEST(RejectsPostgreSQLDefaultExpressions) {
        auto appConfig = DefaultExprAppConfig();
        appConfig.MutableFeatureFlags()->SetDisablePgCompatibility(false);
        TTestFixture fixture(TKikimrSettings(appConfig).SetWithSampleTables(false));
        const TString expression = TStringBuilder() << "ToPg(CAST(" << DefaultExpr << " AS Int32))";
        const TString error = "PostgreSQL types are not supported for columns with DEFAULT or GENERATED expressions";

        fixture.Rejects(DefaultExprDDL(TStringBuilder() << "v pgint8 DEFAULT " << expression), error);

        fixture.Exec(DefaultExprDDL("v pgint8"));
        fixture.Rejects(TStringBuilder() << "ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT " << expression << ";", error);
    }

    Y_UNIT_TEST(TableApiRecompilesDefaultWithTheCreationDialect) {
        auto appConfig = DefaultExprAppConfig();
        appConfig.MutableFeatureFlags()->SetDisablePgCompatibility(false);
        TTestFixture fixture(TKikimrSettings(appConfig).SetWithSampleTables(false));
        fixture.Exec(DefaultExprDDL("v Bool DEFAULT (ToPg(CAST(RandomNumber(1) AS String)) LIKE '1%')"));
        auto session = fixture.Runner().GetTableClient().CreateSession().ExtractValueSync().GetSession();
        const auto result = session.ExecuteDataQuery("INSERT INTO `/Root/TestTable` (k) VALUES (1);",
            NYdb::NTable::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        fixture.Check("SELECT v IS NOT NULL FROM TestTable;", "[[%true]]");
    }

    Y_UNIT_TEST(PersistedPgDefaultUsesCurrentCompatibilityPolicy) {
        auto appConfig = DefaultExprAppConfig();
        appConfig.MutableFeatureFlags()->SetDisablePgCompatibility(false);
        TTestFixture fixture(TKikimrSettings(appConfig).SetWithSampleTables(false));
        const TString expression = TStringBuilder() << "COALESCE(FromPg(ToPg(CAST(" << DefaultExpr << " AS Int32))), 0)";
        fixture.Exec(DefaultExprDDL(TStringBuilder() << "v Int32 DEFAULT " << expression));
        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "v"), expression);
        fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");
        fixture.Check("SELECT k, v FROM TestTable;", "[[1;[42]]]");

        auto& runtime = *fixture.Runner().GetTestServer().GetRuntime();
        for (ui32 node = 0; node < runtime.GetNodeCount(); ++node) {
            NKikimrConfig::TFeatureFlags flags = runtime.GetAppData(node).FeatureFlags;
            flags.SetDisablePgCompatibility(true);
            runtime.GetAppData(node).UpdateRuntimeFlags(flags);
        }
        fixture.RestartSchemeShard("/Root/TestTable");
        fixture.Rejects("INSERT INTO TestTable (k) VALUES (2);", "PostgreSQL compatibility is disabled");
        fixture.Exec("INSERT INTO TestTable (k, v) VALUES (2, 7);");
        fixture.Check("SELECT k, v FROM TestTable ORDER BY k;", "[[1;[42]];[2;[7]]]");
        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "v"), expression);
    }

    Y_UNIT_TEST(FeatureFlagDisabledPreservesLiteralDefaultsAndWrites) {
        TTestFixture fixture(TFixtureOptions{.FeatureFlagEnabled = false});
        fixture.Exec(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                other Int32,
                literal Uint64,
                PRIMARY KEY (k)
            );
        )");
        fixture.Exec("ALTER TABLE TestTable ALTER COLUMN literal SET DEFAULT 7ul;");
        fixture.Exec("ALTER TABLE TestTable ADD COLUMN added Uint64 DEFAULT 9ul;");

        fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");
        fixture.Exec("UPSERT INTO TestTable (k) VALUES (2);");
        fixture.Exec("UPSERT INTO TestTable (k, other) VALUES (1, 5);");
        fixture.Exec("REPLACE INTO TestTable (k) VALUES (1);");
        fixture.Exec("INSERT INTO TestTable (k, literal, added) VALUES (3, 30ul, 40ul);");
        fixture.Exec("UPDATE TestTable SET other = 6 WHERE k = 2;");
        fixture.Exec("DELETE FROM TestTable WHERE k = 3;");

        fixture.Exec("ALTER TABLE TestTable ALTER COLUMN literal DROP DEFAULT;");
        fixture.Exec("INSERT INTO TestTable (k) VALUES (4);");

        auto tableClient = fixture.Runner().GetTableClient();
        {
            NYdb::TValueBuilder rows;
            rows.BeginList()
                .AddListItem().BeginStruct().AddMember("k").Int32(5).EndStruct()
                .EndList();
            auto result = tableClient.BulkUpsert("/Root/TestTable", rows.Build()).GetValueSync();
            UNIT_ASSERT_C(!result.IsSuccess(), "expected a missing literal DEFAULT to be rejected");
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Missing default columns: added");
        }
        {
            NYdb::TValueBuilder rows;
            rows.BeginList()
                .AddListItem().BeginStruct()
                    .AddMember("k").Int32(5)
                    .AddMember("added").OptionalUint64(50)
                .EndStruct()
                .EndList();
            auto result = tableClient.BulkUpsert("/Root/TestTable", rows.Build()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        fixture.Check("SELECT k, other, literal, added FROM TestTable ORDER BY k;",
            "[[1;#;[7u];[9u]];[2;[6];[7u];[9u]];[4;#;#;[9u]];[5;#;#;[50u]]]");
    }

    Y_UNIT_TEST(ColumnReferenceRejected) {
        TTestFixture fixture;
        fixture.Rejects(DefaultExprDDL("v Int32 DEFAULT other + 1"), "Column reference");
        fixture.Rejects(DefaultExprDDL("v Int32 DEFAULT missing + 1"), "Column reference");
    }

    Y_UNIT_TEST(WholeRowReferenceRejected) {
        TTestFixture fixture;
        fixture.Rejects(DefaultExprDDL("v Int32 DEFAULT TableRow().other"), "Member not found: other");
        fixture.Rejects(DefaultExprDDL("v Int32 DEFAULT JoinTableRow().other"), "Member not found: other");
    }

    Y_UNIT_TEST(SelfReferenceRejected) {
        TTestFixture fixture;
        fixture.Rejects(DefaultExprDDL("v Int32 DEFAULT v + 1"), "Column reference");
    }

    Y_UNIT_TEST(AggregateFunctionVariantsRejected) {
        TTestFixture fixture;
        fixture.Rejects(DefaultExprDDL("v Uint64 DEFAULT SUM(RandomNumber(1))"), "aggregation function");
        fixture.Rejects(DefaultExprDDL("v Uint64 DEFAULT COUNT(*)"), "aggregation function");
        fixture.Rejects(DefaultExprDDL("v Uint64 DEFAULT ListLength(AGGREGATE_LIST(RandomNumber(1)))"),
            "aggregation function");
    }

    Y_UNIT_TEST(WindowFunctionVariantsRejected) {
        TTestFixture fixture;
        fixture.Rejects(DefaultExprDDL("v Uint64 DEFAULT RANK() OVER (ORDER BY RandomNumber(1))"),
            "Window and aggregation functions are not allowed");
        fixture.Rejects(DefaultExprDDL("v Uint64 DEFAULT NTILE(2) OVER (ORDER BY RandomNumber(1))"),
            "Window and aggregation functions are not allowed");
    }

    Y_UNIT_TEST(SubqueryRejected) {
        TTestFixture fixture;
        fixture.Exec("CREATE TABLE Source (k Int32 NOT NULL, PRIMARY KEY (k));");
        fixture.Rejects(DefaultExprDDL("v Bool DEFAULT EXISTS (SELECT k FROM Source)"), "subquery");
        fixture.Rejects(DefaultExprDDL("v Bool DEFAULT NOT EXISTS (SELECT k FROM Source)"), "subquery");
        fixture.Rejects(DefaultExprDDL("v Uint64 DEFAULT ListLength((SELECT AGGREGATE_LIST(k) FROM Source))"), "subquery");
        fixture.Rejects(DefaultExprDDL("v Bool DEFAULT 1 NOT IN (SELECT k FROM Source)"), "subquery");
    }

    Y_UNIT_TEST(NamedExpressionRejected) {
        TTestFixture fixture;
        fixture.Exec("CREATE TABLE Source (k Int32 NOT NULL, PRIMARY KEY (k));");
        fixture.Rejects(DefaultExprDDL("v Bool DEFAULT 1 IN $ids", "$ids = (SELECT k FROM Source);\n"),
            "Unknown name: $ids");
        fixture.Rejects(DefaultExprDDL("v Uint64 DEFAULT $value + RandomNumber(1)", "$value = 5ul;\n"),
            "Unknown name: $value");
    }

    Y_UNIT_TEST(ParameterRejected) {
        TTestFixture fixture;
        auto db = fixture.Runner().GetQueryClient();
        auto params = NYdb::TParamsBuilder()
            .AddParam("$p").Int32(7).Build()
            .Build();
        auto result = db.ExecuteQuery(
            DefaultExprDDL("v Int32 DEFAULT $p", "DECLARE $p AS Int32;\n"),
            TTxControl::NoTx(), params).GetValueSync();
        UNIT_ASSERT_C(!result.IsSuccess(), "DEFAULT must not retain a query parameter");
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Unknown name: $p");
    }

    Y_UNIT_TEST(NonRowCallableRejected) {
        TTestFixture fixture;
        // Concatenating a random value keeps the expression out of constant folding, so the
        // non-row callable survives to the expression compiler
        fixture.Rejects(
            DefaultExprDDL("v String DEFAULT CurrentAuthenticatedUser() || CAST(RandomNumber(1) AS String)"),
            "CurrentAuthenticatedUser");
        fixture.Rejects(
            DefaultExprDDL("v String DEFAULT TablePath() || CAST(RandomNumber(1) AS String)"),
            "TablePath");
        fixture.Rejects(
            DefaultExprDDL("v String DEFAULT TableName() || CAST(RandomNumber(1) AS String)"),
            "TableName");
        fixture.Rejects(
            DefaultExprDDL("v Uint64 DEFAULT TableRecordIndex() + RandomNumber(1)"),
            "TableRecord");
        fixture.Rejects(
            DefaultExprDDL("v String DEFAULT FileContent(\"f\") || CAST(RandomNumber(1) AS String)"),
            "FileContent");
        fixture.Rejects(
            DefaultExprDDL("v Int32 DEFAULT EvaluateExpr(1 + 2) + CAST(RandomNumber(1) AS Int32)"),
            "EvaluateExpr");
        fixture.Rejects(
            DefaultExprDDL("v String DEFAULT SecureParam(\"token\") || CAST(RandomNumber(1) AS String)"),
            "SecureParam");
    }

    Y_UNIT_TEST(ListHasItemsAcceptsScalarAndRejectsSubquery) {
        TTestFixture fixture;
        const TString expression = "ListHasItems(ListFilter(AsList(RandomNumber(1)), ($x) -> ($x >= 0ul)))";
        fixture.Exec(DefaultExprDDL(TStringBuilder() << "v Bool DEFAULT " << expression));
        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "v"), expression);
        fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");
        fixture.Check("SELECT k, v FROM TestTable;", "[[1;[%true]]]");
        fixture.Exec("CREATE TABLE Source (k Int32 NOT NULL, PRIMARY KEY (k));");
        fixture.Rejects("CREATE TABLE Invalid (k Int32 NOT NULL, v Bool DEFAULT "
            "ListHasItems((SELECT AGGREGATE_LIST(k) FROM Source)), PRIMARY KEY (k));", "subquery");
    }

    Y_UNIT_TEST(SingleRowExpressionWithNestedLambdaAccepted) {
        TTestFixture fixture;
        const TString expression = "ListSum(ListMap(AsList(RandomNumber(1), RandomNumber(2)), "
            "($item) -> { RETURN $item * 0ul + 1ul; }))";
        fixture.Exec(DefaultExprDDL(TStringBuilder() << "v Uint64 DEFAULT " << expression));
        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "v"), expression);

        fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");
        fixture.Check("SELECT k, v FROM TestTable;", "[[1;[2u]]]");
    }

    Y_UNIT_TEST(TypeMismatchRejected) {
        TTestFixture fixture;
        fixture.Rejects(DefaultExprDDL(TStringBuilder() << "v String DEFAULT " << DefaultExpr), "type mismatch");
    }

    Y_UNIT_TEST(TypeMismatchReportsDefaultColumnBeforeConversionFailure) {
        TTestFixture fixture;
        const TString issues = fixture.Rejects(
            DefaultExprDDL("v4 Uint32 DEFAULT RandomNumber(2)"),
            "Failed to convert type: Uint64 to Optional<Uint32>");

        const TString context =
            "Default expr v4 type mismatch, expected: Uint32, actual: Uint64";
        const size_t contextPos = issues.find(context);
        const size_t causePos = issues.find("Failed to convert type: Uint64 to Optional<Uint32>");
        UNIT_ASSERT_C(contextPos != TString::npos, issues);
        UNIT_ASSERT_C(contextPos < causePos, issues);
    }

    Y_UNIT_TEST(NotNullOptionalExprRejected) {
        TTestFixture fixture;
        fixture.Rejects(DefaultExprDDL("v Int32 NOT NULL DEFAULT CAST(other AS Int32)"), "Column reference");
        fixture.Rejects(DefaultExprDDL("v Uint64 NOT NULL DEFAULT CAST(CAST(RandomNumber(1) AS String) AS Uint64)"),
            "declared NOT NULL");
    }

    Y_UNIT_TEST(JsonExistsDefaultRespectsNullability) {
        TTestFixture fixture;
        const TString expression = R"(JSON_EXISTS(
            IF(RandomNumber(1) * 0ul = 0ul, Json(@@{"key":1}@@), NULL), "$.key" UNKNOWN ON ERROR))";
        fixture.Rejects(DefaultExprDDL(TStringBuilder() << "v Bool NOT NULL DEFAULT " << expression),
            "is declared NOT NULL");

        fixture.Exec(DefaultExprDDL(TStringBuilder() << "v Bool DEFAULT " << expression));
        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "v"), expression);
        fixture.Check("INSERT INTO TestTable (k) VALUES (1) RETURNING k, v;", "[[1;[%true]]]");
    }

    Y_UNIT_TEST(NullableOptionalExprAccepted) {
        TTestFixture fixture;
        fixture.Exec(DefaultExprDDL(
            R"(v Uint64 DEFAULT CAST("invalid" || CAST(RandomNumber(1) AS String) AS Uint64))"));

        fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");
        fixture.Check("SELECT k, v FROM TestTable;", "[[1;#]]");
    }

    Y_UNIT_TEST(SetNotNullRejectsOptionalExpressionDefault) {
        auto appConfig = DefaultExprAppConfig();
        appConfig.MutableFeatureFlags()->SetEnableSetColumnConstraint(true);
        TTestFixture fixture(TKikimrSettings(appConfig).SetWithSampleTables(false));
        fixture.Exec(DefaultExprDDL(
            R"(v Uint64 DEFAULT CAST("invalid" || CAST(RandomNumber(1) AS String) AS Uint64))"));
        fixture.Exec("INSERT INTO TestTable (k, v) VALUES (1, 42ul);");

        fixture.Rejects("ALTER TABLE TestTable ALTER COLUMN v SET NOT NULL;", "DEFAULT expression can evaluate to NULL");
        UNIT_ASSERT(!fixture.ColumnDesc("/Root/TestTable", "v").GetNotNull());
        fixture.Check("INSERT INTO TestTable (k) VALUES (2) RETURNING k, v;", "[[2;#]]");
    }

    Y_UNIT_TEST(SetAndDropNotNullKeepExpressionDefault) {
        auto appConfig = DefaultExprAppConfig();
        appConfig.MutableFeatureFlags()->SetEnableSetColumnConstraint(true);
        TTestFixture fixture(TKikimrSettings(appConfig).SetWithSampleTables(false));
        fixture.Exec(ValueTableDDL());
        fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");

        fixture.Exec("ALTER TABLE TestTable ALTER COLUMN v SET NOT NULL;");
        const auto required = fixture.ColumnDesc("/Root/TestTable", "v");
        UNIT_ASSERT(required.GetNotNull());
        AssertFromExpression(required, DefaultExpr);
        fixture.Check("INSERT INTO TestTable (k) VALUES (2) RETURNING k, v;", "[[2;42u]]");

        fixture.Exec("ALTER TABLE TestTable ALTER COLUMN v DROP NOT NULL;");
        fixture.RestartSchemeShard("/Root/TestTable");
        const auto nullable = fixture.ColumnDesc("/Root/TestTable", "v");
        UNIT_ASSERT(!nullable.GetNotNull());
        AssertFromExpression(nullable, DefaultExpr);
        fixture.Exec("INSERT INTO TestTable (k, v) VALUES (3, NULL);");
        fixture.Check("INSERT INTO TestTable (k) VALUES (4) RETURNING k, v;", "[[4;[42u]]]");
        fixture.Check("SELECT k, v FROM TestTable ORDER BY k;", "[[1;[42u]];[2;[42u]];[3;#];[4;[42u]]]");
    }

    Y_UNIT_TEST(DefaultAndGeneratedRejected) {
        TTestFixture fixture(TFixtureOptions{.GeneratedStored = true});
        fixture.Rejects(DefaultExprDDL(TStringBuilder()
                << "v Uint64 DEFAULT " << DefaultExpr << " GENERATED ALWAYS AS (CAST(k AS Uint64)) STORED"),
            "same time");
    }

    Y_UNIT_TEST(DefaultCannotReadGeneratedColumn) {
        TTestFixture fixture(TFixtureOptions{.GeneratedStored = true});
        fixture.Rejects(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                g Int32 GENERATED ALWAYS AS (k + 1) STORED,
                v Int32 DEFAULT g,
                PRIMARY KEY (k)
            );
        )", "Column reference");
    }

    Y_UNIT_TEST(DefaultAndSerialRejected) {
        TTestFixture fixture;
        fixture.Rejects(DefaultExprDDL("v Serial DEFAULT 5"), "already set");
    }

    Y_UNIT_TEST(OlapRejected) {
        auto appConfig = DefaultExprAppConfig();
        appConfig.MutableFeatureFlags()->SetEnableCsDefaultValues(true);
        TTestFixture fixture(TKikimrSettings(appConfig).SetWithSampleTables(false));
        fixture.Rejects(TStringBuilder() << R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                v Uint64 DEFAULT )" << DefaultExpr << R"(,
                PRIMARY KEY (k)
            ) WITH (STORE = COLUMN);
        )", "DEFAULT expressions are not supported in column tables");
        fixture.Exec(R"(
            CREATE TABLE TestTable (k Uint64 NOT NULL, v Uint64 DEFAULT 7ul, PRIMARY KEY (k)) WITH (STORE = COLUMN);
        )");
        fixture.Rejects(TStringBuilder() << "ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT " << DefaultExpr << ";",
            "are not supported in column tables");
    }

    Y_UNIT_TEST(ExternalTableRejectsExpressionDefault) {
        auto appConfig = DefaultExprAppConfig();
        appConfig.MutableFeatureFlags()->SetEnableExternalDataSources(true);
        appConfig.MutableQueryServiceConfig()->AddAvailableExternalDataSources("ObjectStorage");
        TTestFixture fixture(TKikimrSettings(appConfig).SetWithSampleTables(false));
        fixture.Exec(R"(
            CREATE EXTERNAL DATA SOURCE ExternalSource WITH (
                SOURCE_TYPE="ObjectStorage", LOCATION="my-bucket", AUTH_METHOD="NONE"
            );
        )");
        fixture.Rejects(R"(
            CREATE EXTERNAL TABLE TestTable (
                v Uint64 DEFAULT RandomNumber(1) * 0ul + 42ul
            ) WITH (DATA_SOURCE="/Root/ExternalSource", LOCATION="/");
        )", "DEFAULT expressions are not supported in external tables");
        fixture.Exec(R"(
            CREATE EXTERNAL TABLE TestTable (v Uint64)
            WITH (DATA_SOURCE="/Root/ExternalSource", LOCATION="/");
        )");
    }

    Y_UNIT_TEST(AddColumnWithDefaultExprRejected) {
        TTestFixture fixture;
        fixture.Exec(DefaultExprDDL("v Int32"));
        fixture.Rejects(TStringBuilder()
                << "ALTER TABLE TestTable ADD COLUMN w Uint64 DEFAULT " << DefaultExpr << ";",
            "Column addition with a DEFAULT expression is not supported");
    }

    Y_UNIT_TEST(AddColumnWithCoercibleDefaultExprRejected) {
        TTestFixture fixture;
        fixture.Exec(DefaultExprDDL("v Int32"));
        fixture.Rejects(TStringBuilder()
                << "ALTER TABLE TestTable ADD COLUMN w Int64 DEFAULT " << DefaultExpr << ";",
            "Column addition with a DEFAULT expression is not supported");
    }

    Y_UNIT_TEST(AddColumnWithDefaultLiteralAccepted) {
        TTestFixture fixture;
        fixture.Exec(ValueTableDDL());
        fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");
        fixture.Exec("ALTER TABLE TestTable ADD COLUMN w Int32 NOT NULL DEFAULT 5;");
        {
            const auto col = fixture.ColumnDesc("/Root/TestTable", "w");
            UNIT_ASSERT_C(col.HasDefaultFromLiteral(), col.ShortDebugString());
        }

        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "v"), DefaultExpr);
        fixture.Exec("INSERT INTO TestTable (k) VALUES (2);");
        fixture.Check("SELECT k, v, w FROM TestTable ORDER BY k;", "[[1;[42u];5];[2;[42u];5]]");
    }

    Y_UNIT_TEST(OnlyRequiredExpressionDefaultsAreCompiledIntoWriteAst) {
        TTestFixture fixture;
        fixture.Exec(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                r Uint64 DEFAULT RandomNumber(1),
                ts Timestamp DEFAULT CurrentUtcTimestamp(),
                PRIMARY KEY (k)
            );
        )");

        for (const TStringBuf operation : {"INSERT", "UPSERT", "REPLACE"}) {
            {
                const TString query = TStringBuilder() << operation
                    << R"( INTO TestTable (k, ts) VALUES (1, Timestamp("2020-01-01T00:00:00Z"));)";
                const TString ast = fixture.ExplainAst(query);
                UNIT_ASSERT_C(!ast.Contains("KqpCnSequencer"), ast);
                UNIT_ASSERT_C(ast.Contains("RandomNumber"),
                    "required DEFAULT expression is absent for: " << query << "\nAST:\n" << ast);
                UNIT_ASSERT_C(!ast.Contains("CurrentUtcTimestamp"),
                    "explicitly supplied DEFAULT expression was compiled for: " << query << "\nAST:\n" << ast);
            }
            {
                const TString query = TStringBuilder() << operation
                    << " INTO TestTable (k, r) VALUES (1, 7ul);";
                const TString ast = fixture.ExplainAst(query);
                UNIT_ASSERT_C(!ast.Contains("KqpCnSequencer"), ast);
                UNIT_ASSERT_C(!ast.Contains("RandomNumber"),
                    "explicitly supplied DEFAULT expression was compiled for: " << query << "\nAST:\n" << ast);
                UNIT_ASSERT_C(ast.Contains("CurrentUtcTimestamp"),
                    "required DEFAULT expression is absent for: " << query << "\nAST:\n" << ast);
            }
            {
                const TString query = TStringBuilder() << operation
                    << R"( INTO TestTable (k, r, ts) VALUES (1, 7ul, Timestamp("2020-01-01T00:00:00Z"));)";
                const TString ast = fixture.ExplainAst(query);
                UNIT_ASSERT_C(!ast.Contains("KqpCnSequencer"), ast);
                UNIT_ASSERT_C(!ast.Contains("RandomNumber") && !ast.Contains("CurrentUtcTimestamp"),
                    "unused DEFAULT expressions were compiled for: " << query << "\nAST:\n" << ast);
            }
        }
    }

    Y_UNIT_TEST_TWIN(UpsertPreparesOmittedDefaultKeys, WithIndex) {
        TTestFixture fixture;
        fixture.Exec(TStringBuilder() << R"(
            CREATE TABLE LiteralKeyTable (
                k Int32 NOT NULL DEFAULT 1,
                other Int32,
                v Uint64 DEFAULT )" << DefaultExpr << R"(,
                PRIMARY KEY (k)
            );
            CREATE TABLE CompositeKeyTable (
                k Int32 NOT NULL DEFAULT 1,
                part Uint64 NOT NULL DEFAULT RandomNumber(2) * 0ul + 2ul,
                other Int32,
                v Uint64 DEFAULT )" << DefaultExpr << R"(,
                PRIMARY KEY (k, part)
            );
        )");
        if (WithIndex) {
            fixture.Exec("ALTER TABLE LiteralKeyTable ADD INDEX idx GLOBAL SYNC ON (other) COVER (v);");
            fixture.Exec("ALTER TABLE CompositeKeyTable ADD INDEX idx GLOBAL SYNC ON (other) COVER (v);");
        }

        UNIT_ASSERT(fixture.ColumnDesc("/Root/LiteralKeyTable", "k").HasDefaultFromLiteral());
        UNIT_ASSERT(fixture.ColumnDesc("/Root/CompositeKeyTable", "k").HasDefaultFromLiteral());
        AssertFromExpression(fixture.ColumnDesc("/Root/CompositeKeyTable", "part"),
            "RandomNumber(2) * 0ul + 2ul");

        fixture.Check("UPSERT INTO LiteralKeyTable (other) VALUES (5) RETURNING k, other, v;",
            "[[1;[5];[42u]]]");
        fixture.Exec("UPSERT INTO LiteralKeyTable (k, v) VALUES (1, 7ul);");
        fixture.Check("UPSERT INTO LiteralKeyTable (other) VALUES (6) RETURNING k, other, v;",
            "[[1;[6];[7u]]]");
        fixture.Check("SELECT k, other, v FROM LiteralKeyTable;", "[[1;[6];[7u]]]");

        fixture.Check("UPSERT INTO CompositeKeyTable (other) VALUES (5) RETURNING k, part, other, v;",
            "[[1;2u;[5];[42u]]]");
        fixture.Exec("UPSERT INTO CompositeKeyTable (k, part, v) VALUES (1, 2ul, 7ul);");
        fixture.Check("UPSERT INTO CompositeKeyTable (other) VALUES (6) RETURNING k, part, other, v;",
            "[[1;2u;[6];[7u]]]");
        fixture.Check("SELECT k, part, other, v FROM CompositeKeyTable;", "[[1;2u;[6];[7u]]]");
        if (WithIndex) {
            fixture.Check("SELECT k, other, v FROM LiteralKeyTable VIEW idx;", "[[1;[6];[7u]]]");
            fixture.Check("SELECT k, part, other, v FROM CompositeKeyTable VIEW idx;", "[[1;2u;[6];[7u]]]");
        }
    }

    Y_UNIT_TEST(ExpressionSequenceAndLiteralDefaultCombinations) {
        TTestFixture fixture;
        fixture.Exec(TStringBuilder() << R"(
            CREATE TABLE TestTable (
                id Serial,
                tag Utf8 NOT NULL,
                expr Uint64 DEFAULT )" << DefaultExpr << R"(,
                literal Uint64,
                PRIMARY KEY (id)
            );
        )");
        fixture.Exec("ALTER TABLE TestTable ALTER COLUMN literal SET DEFAULT 8ul;");

        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "expr"), DefaultExpr);
        const auto literal = fixture.ColumnDesc("/Root/TestTable", "literal");
        UNIT_ASSERT_C(literal.HasDefaultFromLiteral(), literal.ShortDebugString());

        // Exercise every subset of omitted automatic columns: sequence + expression, expression +
        // literal, sequence + literal, all three, each one individually, and none.
        fixture.Exec(R"(INSERT INTO TestTable (tag, literal) VALUES ("a", 101ul);)");
        fixture.Exec(R"(INSERT INTO TestTable (id, tag) VALUES (100, "b");)");
        fixture.Exec(R"(INSERT INTO TestTable (tag, expr) VALUES ("c", 103ul);)");
        fixture.Exec(R"(INSERT INTO TestTable (tag) VALUES ("d");)");
        fixture.Exec(R"(INSERT INTO TestTable (id, tag, expr) VALUES (101, "e", 105ul);)");
        fixture.Exec(R"(INSERT INTO TestTable (id, tag, literal) VALUES (102, "f", 106ul);)");
        fixture.Exec(R"(INSERT INTO TestTable (tag, expr, literal) VALUES ("g", 107ul, 108ul);)");
        fixture.Exec(R"(INSERT INTO TestTable (id, tag, expr, literal) VALUES (103, "h", 109ul, 110ul);)");

        fixture.Check("SELECT tag, id, expr, literal FROM TestTable ORDER BY tag;", R"(
            [["a";1;[42u];[101u]];
             ["b";100;[42u];[8u]];
             ["c";2;[103u];[8u]];
             ["d";3;[42u];[8u]];
             ["e";101;[105u];[8u]];
             ["f";102;[42u];[106u]];
             ["g";4;[107u];[108u]];
             ["h";103;[109u];[110u]]]
        )");
    }

    Y_UNIT_TEST_TWIN(DmlMatrixWithoutIndex, WithReturning) {
        RunDmlMatrix(ESecondaryIndexKind::None, WithReturning);
    }

    Y_UNIT_TEST_TWIN(DmlMatrixWithSyncIndex, WithReturning) {
        RunDmlMatrix(ESecondaryIndexKind::Sync, WithReturning);
    }

    Y_UNIT_TEST_TWIN(DmlMatrixWithAsyncIndex, WithReturning) {
        RunDmlMatrix(ESecondaryIndexKind::Async, WithReturning);
    }

    Y_UNIT_TEST(InsertOmittedAndExplicit) {
        TTestFixture fixture;
        fixture.Exec(ValueTableDDL());

        fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");
        fixture.Exec("INSERT INTO TestTable (k, v) VALUES (2, 7ul);");
        fixture.Check("SELECT k, v FROM TestTable ORDER BY k;", "[[1;[42u]];[2;[7u]]]");
    }

    Y_UNIT_TEST(UpsertOmittedNewRow) {
        TTestFixture fixture;
        fixture.Exec(ValueTableDDL());

        fixture.Exec("UPSERT INTO TestTable (k) VALUES (1);");
        fixture.Check("SELECT k, v FROM TestTable;", "[[1;[42u]]]");
    }

    // The materialized DEFAULT value is used only for the insert half of UPSERT: when the row
    // already exists, omitting the column leaves its stored value alone.
    Y_UNIT_TEST(UpsertOmittedExistingRowKeepsValue) {
        TTestFixture fixture;
        fixture.Exec(ValueTableDDL());

        fixture.Exec("INSERT INTO TestTable (k, v) VALUES (1, 7ul);");
        fixture.Exec("UPSERT INTO TestTable (k, other) VALUES (1, 5);");
        fixture.Check("SELECT k, other, v FROM TestTable;", "[[1;[5];[7u]]]");
    }

    Y_UNIT_TEST(UpsertOmittedDefaultsUseWritePath) {
        TTestFixture fixture;
        fixture.Exec(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                other Int32,
                expr Uint64 DEFAULT RandomNumber(1) * 0ul + 42ul,
                literal Uint64 DEFAULT 8ul,
                PRIMARY KEY (k)
            );
        )");
        fixture.Exec("UPSERT INTO TestTable (k, expr, literal) VALUES (1, NULL, 7ul);");

        const std::string upsert = "UPSERT INTO TestTable (k, other) VALUES (1, 10), (2, 20);";
        fixture.CheckTargetReadCount(upsert, 0);
        auto result = fixture.Runner().GetQueryClient().ExecuteQuery(upsert, TTxControl::NoTx(),
            TExecuteQuerySettings().StatsMode(EStatsMode::Full)).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT(result.GetStats());
        AssertTableStats(result, "/Root/TestTable", {.ExpectedReads = 0, .ExpectedUpdates = 2});
        fixture.Check("SELECT k, other, expr, literal FROM TestTable ORDER BY k;", "[[1;[10];#;[7u]];[2;[20];[42u];[8u]]]");
    }

    Y_UNIT_TEST_TWIN(UpsertWithExpressionDefaultDoesNotNeedSelectRow, EnableNewRBO) {
        auto appConfig = DefaultExprAppConfig();
        auto* config = appConfig.MutableTableServiceConfig();
        config->SetEnableIndexStreamWrite(true);
        config->SetEnableCompileTimeDefaults(true);
        config->SetEnableNewRBO(EnableNewRBO);
        config->SetEnableFallbackOnDML(false);
        config->SetEnableFallbackOnRowTables(false);
        config->SetEnableFallbackToYqlOptimizer(false);
        TTestFixture fixture(TKikimrSettings(appConfig).SetWithSampleTables(false).SetAuthToken("root@builtin"));
        fixture.Exec(ValueTableDDL());
        fixture.Exec("INSERT INTO TestTable (k, other, v) VALUES (1, 0, 7ul);");

        const TString writer = "writer@builtin";
        auto& client = fixture.Runner().GetTestClient();
        client.SetSecurityToken("root@builtin");
        client.TestGrantConnect(writer);
        client.TestGrant("/Root", "TestTable", writer, NACLib::EAccessRights(NACLib::DescribeSchema | NACLib::UpdateRow));
        auto db = fixture.Runner().GetQueryClient(TClientSettings().AuthToken(writer));

        const auto select = db.ExecuteQuery("SELECT v FROM TestTable;", TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(!select.IsSuccess(), "SELECT succeeded without SelectRow");
        UNIT_ASSERT_STRING_CONTAINS(select.GetIssues().ToString(), "AccessDenied");

        const TString query = R"(
            DECLARE $k AS Int32;
            DECLARE $other AS Int32;
            UPSERT INTO TestTable (k, other) VALUES (1, $other), ($k, 20);
        )";
        const auto upsert = [&](i32 key, i32 other) {
            auto params = TParamsBuilder().AddParam("$k").Int32(key).Build().AddParam("$other").Int32(other).Build().Build();
            auto result = db.ExecuteQuery(query, TTxControl::NoTx(), params, TExecuteQuerySettings().StatsMode(EStatsMode::Full))
                .ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT(result.GetStats());
            AssertTableStats(result, "/Root/TestTable", {.ExpectedReads = 0, .ExpectedUpdates = 2});
            return TProtoAccessor::GetProto(*result.GetStats()).compilation().from_cache();
        };

        upsert(2, 10);
        fixture.Check("SELECT k, other, v FROM TestTable ORDER BY k;", "[[1;[10];[7u]];[2;[20];[42u]]]");

        fixture.UpdateTableServiceConfig([](auto& config) { config.SetEnableIndexStreamWrite(false); });

        UNIT_ASSERT_C(!upsert(3, 11), "UPSERT must be recompiled after the configuration change");
        fixture.Check("SELECT k, other, v FROM TestTable ORDER BY k;", "[[1;[11];[7u]];[2;[20];[42u]];[3;[20];[42u]]]");
    }

    Y_UNIT_TEST_TWIN(NewRboPartialUpsertWithExpressionDefault, EnableFallback) {
        auto appConfig = DefaultExprAppConfig();
        auto* config = appConfig.MutableTableServiceConfig();
        config->SetEnableNewRBO(true);
        config->SetEnableFallbackOnDML(false);
        config->SetEnableFallbackOnRowTables(false);
        config->SetEnableFallbackToYqlOptimizer(EnableFallback);
        config->SetEnableIndexStreamWrite(true);
        TTestFixture fixture(TKikimrSettings(appConfig).SetWithSampleTables(false));
        fixture.Exec(ValueTableDDL());
        fixture.Exec("INSERT INTO TestTable (k, other, v) VALUES (1, 0, 7ul);");

        fixture.Exec("UPSERT INTO TestTable (k, other) VALUES (1, 10), (2, 20);");
        fixture.Check("SELECT k, other, v FROM TestTable ORDER BY k;", "[[1;[10];[7u]];[2;[20];[42u]]]");
    }

    Y_UNIT_TEST_TWIN(UpsertOmittedKeysWithCompileTimeDefaults, EnableCompileTimeDefaults) {
        TTestFixture fixture;
        fixture.Exec(TStringBuilder() << R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL DEFAULT 1,
                part Uint64 NOT NULL DEFAULT RandomNumber(2) * 0ul + 2ul,
                other Int32,
                v Uint64 DEFAULT )" << DefaultExpr << R"(,
                PRIMARY KEY (k, part)
            );
        )");

        if constexpr (!EnableCompileTimeDefaults) {
            fixture.DisableCompileTimeDefaults();
            fixture.Rejects("ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT RandomNumber(1);", "EnableCompileTimeDefaults");
        }

        fixture.Exec("UPSERT INTO TestTable (other) VALUES (10);");
        fixture.Check("SELECT k, part, other, v FROM TestTable;", "[[1;2u;[10];[42u]]]");
        fixture.Exec("UPSERT INTO TestTable (k, part, v) VALUES (1, 2ul, 7ul);");
        fixture.Exec("UPSERT INTO TestTable (other) VALUES (20);");
        fixture.Check("SELECT k, part, other, v FROM TestTable;", "[[1;2u;[20];[7u]]]");
    }

    Y_UNIT_TEST_TWIN(MixedDefaultsWithIndexedReturning, EnableCompileTimeDefaults) {
        TTestFixture fixture;
        fixture.Exec(TStringBuilder() << R"(
            CREATE TABLE TestTable (
                id Serial,
                tag Int32 NOT NULL,
                expr Uint64 DEFAULT )" << DefaultExpr << R"(,
                literal Uint64 DEFAULT 8ul,
                PRIMARY KEY (id),
                INDEX idx_expr GLOBAL SYNC ON (expr) COVER (tag, literal)
            );
        )");

        if constexpr (!EnableCompileTimeDefaults) {
            fixture.DisableCompileTimeDefaults();
        }

        const TString expected = "[[1;10;[42u];[8u]]]";
        fixture.Check("UPSERT INTO TestTable (tag) VALUES (10) RETURNING id, tag, expr, literal;", expected);
        fixture.Check("SELECT id, tag, expr, literal FROM TestTable;", expected);
        fixture.Check("SELECT id, tag, expr, literal FROM TestTable VIEW idx_expr;", expected);
    }

    Y_UNIT_TEST(ExpressionLiteralAndGeneratedDefaultsStayConsistent) {
        TTestFixture fixture(TFixtureOptions{.GeneratedStored = true});
        fixture.Exec(TStringBuilder() << R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                other Uint64,
                expr Uint64 DEFAULT )" << DefaultExpr << R"(,
                literal Uint64,
                generated Uint64 GENERATED ALWAYS AS (
                    COALESCE(other, 0ul) + COALESCE(expr, 0ul) + COALESCE(literal, 0ul)
                ) STORED,
                PRIMARY KEY (k),
                INDEX idx_generated GLOBAL ON (generated) COVER (other, expr, literal)
            ) WITH (
                PARTITION_AT_KEYS = (2)
            );
        )");
        fixture.Exec("ALTER TABLE TestTable ALTER COLUMN literal SET DEFAULT 8ul;");

        const auto literal = fixture.ColumnDesc("/Root/TestTable", "literal");
        UNIT_ASSERT_C(literal.HasDefaultFromLiteral(), literal.ShortDebugString());

        fixture.Exec("INSERT INTO TestTable (k, other, expr, literal) VALUES (1, 1ul, 7ul, 9ul);");
        const TString returned = fixture.QueryYson(R"(
            UPSERT INTO TestTable (k, other) VALUES (1, 5ul), (2, 6ul)
            RETURNING k, other, expr, literal, generated;
        )");

        const TString expected = "[[1;[5u];[7u];[9u];[21u]];[2;[6u];[42u];[8u];[56u]]]";
        CompareYsonUnordered(expected, returned);
        fixture.Check("SELECT k, other, expr, literal, generated FROM TestTable ORDER BY k;", expected);
        fixture.Check("SELECT k, other, expr, literal, generated FROM TestTable VIEW idx_generated ORDER BY generated;",
            expected);
    }

    Y_UNIT_TEST(UpsertNotNullGeneratedDependsOnNotNullExpressionDefault) {
        TTestFixture fixture(TFixtureOptions{.GeneratedStored = true});
        fixture.Exec(R"(
            CREATE TABLE TestTable (
                id Int32 NOT NULL,
                a Uint64 NOT NULL DEFAULT RandomNumber(1) * 0ul + 9ul,
                b Uint64,
                g Uint64 NOT NULL GENERATED ALWAYS AS (a + COALESCE(b, 0ul)) STORED,
                PRIMARY KEY (id)
            );
        )");

        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "a"), "RandomNumber(1) * 0ul + 9ul");

        // A new row uses the materialized DEFAULT dependency: a = 9, g = 9 + 2
        fixture.Exec("UPSERT INTO TestTable (id, b) VALUES (1, 2);");

        // An existing row keeps its stored dependency instead of replacing it with the DEFAULT
        fixture.Exec("UPSERT INTO TestTable (id, a, b) VALUES (2, 4, 1);");
        fixture.Exec("UPSERT INTO TestTable (id, b) VALUES (2, 3);");

        fixture.Check("SELECT id, a, b, g FROM TestTable ORDER BY id;",
            "[[1;9u;[2u];11u];[2;4u;[3u];7u]]");
    }

    Y_UNIT_TEST(UpsertGeneratedUsesStoredDependenciesOrDefaults) {
        TTestFixture fixture(TFixtureOptions{.GeneratedStored = true});
        fixture.Exec(R"(
            CREATE TABLE TestTable (
                k Int32,
                a Uint64 NOT NULL DEFAULT COALESCE(RandomNumber(1) % 1000000000ul, 0ul) + 100ul,
                b Uint64 DEFAULT 8ul,
                g Uint64 NOT NULL GENERATED ALWAYS AS (a + COALESCE(b, 0ul)) STORED,
                PRIMARY KEY (k)
            );
        )");
        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "a"),
            "COALESCE(RandomNumber(1) % 1000000000ul, 0ul) + 100ul");
        UNIT_ASSERT(fixture.ColumnDesc("/Root/TestTable", "b").HasDefaultFromLiteral());
        fixture.Exec("UPSERT INTO TestTable (k, a, b) VALUES (NULL, 7ul, 9ul), (1, 17ul, NULL);");

        const std::string supplied = "UPSERT INTO TestTable (k, a, b) VALUES (3, 10ul, 11ul);";
        fixture.CheckTargetReadCount(supplied, 0);
        fixture.Exec(supplied);
        fixture.Check("SELECT g FROM TestTable WHERE k = 3;", "[[21u]]");

        const std::string omitted = "UPSERT INTO TestTable (k) VALUES (NULL), (1), (2);";
        fixture.CheckTargetReadCount(omitted, 1);
        fixture.Exec(omitted);
        fixture.Check("SELECT a, b, g FROM TestTable WHERE k IS NULL OR k = 1 ORDER BY k;",
            "[[7u;[9u];16u];[17u;#;17u]]");
        fixture.Check("SELECT b, g = a + 8ul FROM TestTable WHERE k = 2;", "[[[8u];%true]]");
    }

    Y_UNIT_TEST(UpdateOnWithNullKeyUsesStoredGeneratedDependency) {
        TTestFixture fixture(TFixtureOptions{.GeneratedStored = true});
        fixture.Exec(R"(
            CREATE TABLE TestTable (
                tenant Uint64 NOT NULL,
                k Int32,
                a Uint64 NOT NULL,
                b Uint64 NOT NULL DEFAULT RandomNumber(1) * 0ul + 9ul,
                g Uint64 NOT NULL GENERATED ALWAYS AS (a + b) STORED,
                PRIMARY KEY (tenant, k)
            );
        )");
        fixture.Exec("INSERT INTO TestTable (tenant, k, a, b) VALUES (1ul, NULL, 1ul, 7ul);");
        fixture.Exec("UPDATE TestTable ON (tenant, k, a) VALUES (1ul, NULL, 5ul), (2ul, NULL, 6ul);");
        fixture.Check("SELECT tenant, k, a, b, g FROM TestTable ORDER BY tenant, k;", "[[1u;#;5u;7u;12u]]");
    }

    Y_UNIT_TEST(StoredAndVirtualColumnsUseDefaultedValue) {
        auto appConfig = DefaultExprAppConfig(TFixtureOptions{.GeneratedStored = true});
        appConfig.MutableFeatureFlags()->SetEnableGeneratedVirtual(true);
        TTestFixture fixture(TKikimrSettings(appConfig).SetWithSampleTables(false));
        fixture.Exec(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                v Uint64 NOT NULL DEFAULT RandomNumber(1) * 0ul + 42ul,
                s Uint64 NOT NULL GENERATED ALWAYS AS (v + 1ul) STORED,
                g Uint64 NOT NULL GENERATED ALWAYS AS (v + 2ul) VIRTUAL,
                PRIMARY KEY (k),
                INDEX idx_v GLOBAL SYNC ON (v) COVER (s)
            );
        )");
        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "v"), DefaultExpr);
        fixture.Check("INSERT INTO TestTable (k) VALUES (1) RETURNING k, v, s, g;",
            "[[1;42u;43u;44u]]");

        fixture.Exec("ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT RandomNumber(1) * 0ul + 50ul;");
        fixture.CheckUnordered("UPSERT INTO TestTable (k) VALUES (1), (2) RETURNING k, v, s, g;",
            "[[1;42u;43u;44u];[2;50u;51u;52u]]");
        fixture.Exec("ALTER TABLE TestTable ALTER COLUMN v DROP DEFAULT;");
        fixture.RestartSchemeShard("/Root/TestTable");
        fixture.Check("UPDATE TestTable SET v = 7ul WHERE k = 1 RETURNING k, v, s, g;",
            "[[1;7u;8u;9u]]");
        fixture.Check("SELECT k, v, s, g FROM TestTable VIEW idx_v ORDER BY k;",
            "[[1;7u;8u;9u];[2;50u;51u;52u]]");
    }

    Y_UNIT_TEST(BatchedGeneratedExpressionsPreserveStoredVirtualAndDefaultMapping) {
        auto appConfig = DefaultExprAppConfig(TFixtureOptions{.GeneratedStored = true});
        appConfig.MutableFeatureFlags()->SetEnableGeneratedVirtual(true);
        TTestFixture fixture(TKikimrSettings(appConfig).SetWithSampleTables(false));
        fixture.Exec(R"(
            CREATE TABLE TestTable (
                virtual_total Uint64 NOT NULL GENERATED ALWAYS AS (
                    COALESCE(expr_tail, 0ul) + ordinary + literal_middle + expr_head + 2ul
                ) VIRTUAL,
                expr_tail Uint64 DEFAULT RandomNumber(2) * 0ul + 20ul,
                ordinary Uint64 NOT NULL,
                stored_total Uint64 NOT NULL GENERATED ALWAYS AS (
                    COALESCE(expr_tail, 0ul) + ordinary + literal_middle + expr_head + 1ul
                ) STORED,
                literal_middle Uint64 NOT NULL DEFAULT 30ul,
                k Int32 NOT NULL,
                expr_head Uint64 NOT NULL DEFAULT RandomNumber(1) * 0ul + 10ul,
                PRIMARY KEY (k)
            );
        )");

        const TString columns = "k, expr_head, expr_tail, literal_middle, ordinary, stored_total, virtual_total";
        const TString defaultedInsert = TStringBuilder()
            << "INSERT INTO TestTable (ordinary, k) VALUES (4ul, 1) RETURNING " << columns << ";";
        const TString explicitInsert = TStringBuilder()
            << "INSERT INTO TestTable (expr_tail, k, literal_middle, expr_head, ordinary) "
            << "VALUES (200ul, 2, 300ul, 100ul, 4ul) RETURNING " << columns << ";";
        const TString select = TStringBuilder() << "SELECT " << columns << " FROM TestTable ORDER BY k;";

        fixture.Check(defaultedInsert, "[[1;10u;[20u];30u;4u;65u;66u]]");
        fixture.Check(explicitInsert, "[[2;100u;[200u];300u;4u;605u;606u]]");
        fixture.Check(select, "[[1;10u;[20u];30u;4u;65u;66u];[2;100u;[200u];300u;4u;605u;606u]]");
    }

    Y_UNIT_TEST_TWIN(FailingDefaultIsEvaluatedBeforeUpsert, WithIndex) {
        TTestFixture fixture;
        fixture.Exec(DefaultExprDDL(
            R"(v Uint64 DEFAULT Ensure(RandomNumber(1), false, "default evaluated"))"));
        if (WithIndex) {
            fixture.Exec("ALTER TABLE TestTable ADD INDEX idx GLOBAL SYNC ON (other) COVER (v);");
        }
        fixture.Exec("INSERT INTO TestTable (k, other, v) VALUES (1, 4, 7ul);");
        fixture.Rejects("UPSERT INTO TestTable (k, other) VALUES (1, 5) RETURNING k, other, v;", "default evaluated");
        fixture.Rejects("UPSERT INTO TestTable (k, other) VALUES (2, 6);", "default evaluated");
        fixture.Check("SELECT k, other, v FROM TestTable;", "[[1;[4];[7u]]]");
        if (WithIndex) {
            fixture.Check("SELECT k, other, v FROM TestTable VIEW idx;", "[[1;[4];[7u]]]");
        }
        fixture.Exec("UPSERT INTO TestTable (k, other, v) VALUES (2, 6, 8ul);");
        fixture.Check("SELECT k, other, v FROM TestTable ORDER BY k;", "[[1;[4];[7u]];[2;[6];[8u]]]");
    }

    Y_UNIT_TEST_TWIN(NullKeyUpsertPreservesStoredDefaults, WithIndex) {
        TTestFixture fixture;
        fixture.Exec(TStringBuilder() << R"(
            CREATE TABLE NullKeyTable (
                k Int32,
                other Int32,
                v Uint64 DEFAULT )" << DefaultExpr << R"(,
                PRIMARY KEY (k)
            );
            CREATE TABLE CompositeNullKeyTable (
                k Int32,
                part Int32,
                other Int32,
                v Uint64 DEFAULT )" << DefaultExpr << R"(,
                PRIMARY KEY (k, part)
            );
            CREATE TABLE NullKeyInsertTable (
                k Int32,
                part Int32,
                other Int32,
                v Uint64 DEFAULT )" << DefaultExpr << R"(,
                PRIMARY KEY (k, part)
            );
        )");
        if (WithIndex) {
            for (const TString table : {"NullKeyTable", "CompositeNullKeyTable", "NullKeyInsertTable"}) {
                fixture.Exec(TStringBuilder() << "ALTER TABLE " << table
                    << " ADD INDEX idx GLOBAL SYNC ON (other) COVER (v);");
            }
        }

        fixture.Exec("INSERT INTO NullKeyTable (k, v) VALUES (NULL, 7ul);");
        fixture.Check("UPSERT INTO NullKeyTable (k, other) VALUES (NULL, 5) RETURNING k, other, v;",
            "[[#;[5];[7u]]]");
        fixture.Exec("UPSERT INTO NullKeyTable (k, v) VALUES (NULL, NULL);");
        fixture.Check("UPSERT INTO NullKeyTable (k, other) VALUES (NULL, 6) RETURNING k, other, v;",
            "[[#;[6];#]]");
        fixture.Check("SELECT k, other, v FROM NullKeyTable;", "[[#;[6];#]]");
        if (WithIndex) {
            fixture.Check("SELECT k, other, v FROM NullKeyTable VIEW idx;", "[[#;[6];#]]");
        }
        fixture.Exec("DELETE FROM NullKeyTable WHERE k IS NULL;");
        fixture.Exec("UPSERT INTO NullKeyTable (k, other) VALUES (NULL, 7);");
        fixture.Check("SELECT k, other, v FROM NullKeyTable;", "[[#;[7];[42u]]]");
        fixture.Rejects("UPSERT INTO NullKeyTable (other) VALUES (8);", "Missing key column in input: k");

        fixture.Exec("INSERT INTO CompositeNullKeyTable (k, part, v) VALUES (1, NULL, 7ul), (NULL, 1, NULL);");
        const TString existingRows = "[[[1];#;[5];[7u]];[#;[1];[6];#]]";
        fixture.CheckUnordered("UPSERT INTO CompositeNullKeyTable (k, part, other) "
            "VALUES (1, NULL, 5), (NULL, 1, 6) RETURNING k, part, other, v;", existingRows);
        fixture.CheckUnordered("SELECT k, part, other, v FROM CompositeNullKeyTable;", existingRows);
        fixture.Exec("UPSERT INTO CompositeNullKeyTable (k, part, other) VALUES (NULL, NULL, 7);");
        const TString allRows = "[[[1];#;[5];[7u]];[#;[1];[6];#];[#;#;[7];[42u]]]";
        fixture.CheckUnordered("SELECT k, part, other, v FROM CompositeNullKeyTable;", allRows);
        if (WithIndex) {
            fixture.CheckUnordered("SELECT k, part, other, v FROM CompositeNullKeyTable VIEW idx;", allRows);
        }

        const TString insertedRows = "[[#;[1];[10];[42u]];[[1];#;[20];[42u]];[#;#;[30];[42u]]]";
        fixture.CheckUnordered("UPSERT INTO NullKeyInsertTable (k, part, other) "
            "VALUES (NULL, 1, 10), (1, NULL, 20), (NULL, NULL, 30) RETURNING k, part, other, v;", insertedRows);
        fixture.CheckUnordered("SELECT k, part, other, v FROM NullKeyInsertTable;", insertedRows);
        if (WithIndex) {
            fixture.CheckUnordered("SELECT k, part, other, v FROM NullKeyInsertTable VIEW idx;", insertedRows);
        }
    }

    Y_UNIT_TEST(UpsertOmittedLiteralDefaultKeepsExistingRow) {
        TTestFixture fixture;
        fixture.Exec(DefaultExprDDL("v Uint64"));
        fixture.Exec("ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT 42ul;");

        const auto literal = fixture.ColumnDesc("/Root/TestTable", "v");
        UNIT_ASSERT_C(literal.HasDefaultFromLiteral(), literal.ShortDebugString());

        fixture.Exec("INSERT INTO TestTable (k, v) VALUES (1, 7ul);");
        fixture.Exec("UPSERT INTO TestTable (k, other) VALUES (1, 5);");
        fixture.Check("SELECT k, other, v FROM TestTable;", "[[1;[5];[7u]]]");
    }

    Y_UNIT_TEST(UpsertExplicitOverridesDefault) {
        TTestFixture fixture;
        fixture.Exec(ValueTableDDL());

        fixture.Exec("UPSERT INTO TestTable (k, v) VALUES (1, 7ul);");
        fixture.Check("SELECT k, v FROM TestTable;", "[[1;[7u]]]");
    }

    Y_UNIT_TEST(ReplaceOmitted) {
        TTestFixture fixture;
        fixture.Exec(ValueTableDDL());

        fixture.Exec("INSERT INTO TestTable (k, v) VALUES (1, 7ul);");
        fixture.Exec("REPLACE INTO TestTable (k) VALUES (1);");
        fixture.Check("SELECT k, v FROM TestTable;", "[[1;[42u]]]");
    }

    Y_UNIT_TEST(UpdateDoesNotApplyDefault) {
        TTestFixture fixture;
        fixture.Exec(ValueTableDDL());

        fixture.Exec("INSERT INTO TestTable (k, v) VALUES (1, 7ul);");
        fixture.Exec("UPDATE TestTable SET other = 5 WHERE k = 1;");
        fixture.Check("SELECT k, other, v FROM TestTable;", "[[1;[5];[7u]]]");

        fixture.Exec("UPDATE TestTable SET v = 8ul WHERE k = 1;");
        fixture.Check("SELECT k, other, v FROM TestTable;", "[[1;[5];[8u]]]");

        fixture.Exec("UPDATE TestTable ON (k, other) VALUES (1, 6);");
        fixture.Check("SELECT k, other, v FROM TestTable;", "[[1;[6];[8u]]]");
    }

    Y_UNIT_TEST(DeleteUnaffected) {
        TTestFixture fixture;
        fixture.Exec(ValueTableDDL());

        fixture.Exec("INSERT INTO TestTable (k) VALUES (1), (2);");
        fixture.Exec("DELETE FROM TestTable WHERE k = 1;");
        fixture.Check("SELECT k, v FROM TestTable;", "[[2;[42u]]]");
    }

    Y_UNIT_TEST(MultiRowValuesAndInsertFromSelect) {
        TTestFixture fixture;
        fixture.Exec(ValueTableDDL());

        fixture.Exec("INSERT INTO TestTable (k) VALUES (1), (2), (3);");
        fixture.Check("SELECT k, v FROM TestTable ORDER BY k;", "[[1;[42u]];[2;[42u]];[3;[42u]]]");

        fixture.Exec("INSERT INTO TestTable (k) SELECT k + 10 FROM TestTable;");
        fixture.CheckUnordered("SELECT k, v FROM TestTable WHERE k > 10;",
            "[[11;[42u]];[12;[42u]];[13;[42u]]]");
    }

    Y_UNIT_TEST_TWIN(ReturningSelectSourceForms, EnableStreamWrite) {
        auto appConfig = DefaultExprAppConfig();
        appConfig.MutableTableServiceConfig()->SetEnableStreamWrite(EnableStreamWrite);
        TTestFixture fixture(TKikimrSettings(appConfig).SetWithSampleTables(false));
        fixture.Exec(ValueTableDDL());
        fixture.Exec("CREATE TABLE Source (k Int32 NOT NULL, other Int32, PRIMARY KEY (k));");
        fixture.Exec("UPSERT INTO Source (k, other) VALUES (1, 11), (2, 22), (3, 33), (4, 44), (5, 55), (6, 66);");
        fixture.Exec("INSERT INTO TestTable (k, v) VALUES (4, 7ul), (6, 8ul);");

        fixture.CheckUnordered(R"(
            INSERT INTO TestTable (k, other) SELECT k, other FROM Source WHERE k IN (1, 2) RETURNING *;
        )", "[[1;[11];[42u]];[2;[22];[42u]]]");
        fixture.Check(R"(
            INSERT OR REVERT INTO TestTable (k, other) SELECT k, other FROM Source WHERE k = 3 RETURNING k;
        )", "[[3]]");
        fixture.CheckUnordered(R"(
            UPSERT INTO TestTable (k, other) SELECT k, other FROM Source WHERE k IN (4, 5) RETURNING v, k;
        )", "[[[7u];4];[[42u];5]]");
        fixture.CheckUnordered(R"(
            REPLACE INTO TestTable (k, other) SELECT k, other FROM Source WHERE k IN (5, 6) RETURNING v;
        )", "[[[42u]];[[42u]]]");
        fixture.Check(R"(
            UPDATE TestTable ON SELECT k, other + 1 AS other FROM Source WHERE k = 4 RETURNING v, other, k;
        )", "[[[7u];[45];4]]");
        fixture.Check(R"(
            DELETE FROM TestTable ON SELECT k FROM Source WHERE k = 2 RETURNING v, k;
        )", "[[[42u];2]]");
        fixture.Check("SELECT k, other, v FROM TestTable ORDER BY k;",
            "[[1;[11];[42u]];[3;[33];[42u]];[4;[45];[7u]];[5;[55];[42u]];[6;[66];[42u]]]");
    }

    Y_UNIT_TEST(ParameterizedSelectSourceAppliesDefaults) {
        TTestFixture fixture;
        fixture.Exec(ValueTableDDL());
        fixture.Exec("INSERT INTO TestTable (k, v) VALUES (2, 7ul), (4, 8ul);");
        auto params = TParamsBuilder()
            .AddParam("$rows").BeginList()
                .AddListItem().BeginStruct().AddMember("k").Int32(1).EndStruct()
                .AddListItem().BeginStruct().AddMember("k").Int32(2).EndStruct()
                .AddListItem().BeginStruct().AddMember("k").Int32(3).EndStruct()
                .AddListItem().BeginStruct().AddMember("k").Int32(4).EndStruct()
            .EndList().Build()
            .Build();
        const auto write = [&](const TString& statement, const TString& expected) {
            auto result = fixture.QuerySession().ExecuteQuery(
                "DECLARE $rows AS List<Struct<k:Int32>>;\n" + statement,
                TTxControl::NoTx(), params).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), statement << "\n" << result.GetIssues().ToString());
            CompareYsonUnordered(expected, FormatResultSetYson(result.GetResultSet(0)));
        };

        write("INSERT INTO TestTable (k) SELECT k FROM AS_TABLE($rows) WHERE k = 1 RETURNING k, v;",
            "[[1;[42u]]]");
        write("UPSERT INTO TestTable (k) SELECT k FROM AS_TABLE($rows) WHERE k IN (2, 3) RETURNING k, v;",
            "[[2;[7u]];[3;[42u]]]");
        write("REPLACE INTO TestTable (k) SELECT k FROM AS_TABLE($rows) WHERE k = 4 RETURNING k, v;",
            "[[4;[42u]]]");
        fixture.Check("SELECT k, v FROM TestTable ORDER BY k;", "[[1;[42u]];[2;[7u]];[3;[42u]];[4;[42u]]]");
    }

    Y_UNIT_TEST(EmptyWritesDoNotEvaluateDefault) {
        TTestFixture fixture;
        fixture.Exec(DefaultExprDDL(R"(v Uint64 DEFAULT Ensure(RandomNumber(1), false, "default ran"))"));
        fixture.Exec("INSERT INTO TestTable (k, v) VALUES (1, 7ul);");
        fixture.Exec("CREATE TABLE Source (k Int32 NOT NULL, PRIMARY KEY (k));");
        const auto params = TParamsBuilder()
            .AddParam("$rows").BeginList().AddListItem().BeginStruct().AddMember("k").Int32(2).EndStruct()
            .EndList().Build()
            .Build();

        for (TStringBuf operation : {"INSERT", "INSERT OR REVERT", "UPSERT", "REPLACE"}) {
            fixture.Check(TStringBuilder() << operation << " INTO TestTable (k) SELECT k FROM Source RETURNING v;", "[]");
            const TString query = TStringBuilder() << "DECLARE $rows AS List<Struct<k:Int32>>; "
                << operation << " INTO TestTable (k) SELECT k FROM AS_TABLE($rows) WHERE k < 0 RETURNING v;";
            auto result = fixture.QuerySession().ExecuteQuery(query, TTxControl::NoTx(), params).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), query << "\n" << result.GetIssues().ToString());
            CompareYson("[]", FormatResultSetYson(result.GetResultSet(0)));
        }

        fixture.Check("UPDATE TestTable SET other = 5 WHERE k = 99 RETURNING v;", "[]");
        fixture.Check("UPDATE TestTable ON (k, other) VALUES (99, 5) RETURNING v;", "[]");
        fixture.Check("DELETE FROM TestTable WHERE k = 99 RETURNING v;", "[]");
        fixture.Check("DELETE FROM TestTable ON (k) VALUES (99) RETURNING v;", "[]");
        fixture.Check("SELECT k, v FROM TestTable;", "[[1;[7u]]]");
    }

    Y_UNIT_TEST(InsertConflictAndRevertPreserveStoredDefaults) {
        TTestFixture fixture;
        fixture.Exec(DmlMatrixDDL(ESecondaryIndexKind::Sync));
        fixture.Exec("INSERT INTO TestTable (k, other, v) VALUES (1, 11, 7ul);");

        fixture.RejectsWithStatus("INSERT INTO TestTable (k, other) VALUES (2, 20), (2, 21);",
            EStatus::PRECONDITION_FAILED);
        fixture.RejectsWithStatus("INSERT INTO TestTable (k, other) VALUES (2, 20), (1, 21);",
            EStatus::PRECONDITION_FAILED);
        fixture.Exec("INSERT OR REVERT INTO TestTable (k, other) VALUES (2, 20), (3, 30), (2, 21);");
        fixture.Exec("INSERT OR REVERT INTO TestTable (k, other) VALUES (2, 20), (1, 21);");
        fixture.Check("SELECT k, other, v FROM TestTable;", "[[1;[11];[7u]]]");
        fixture.Check("SELECT k, other, v FROM TestTable VIEW idx_v;", "[[1;[11];[7u]]]");

        fixture.CheckUnordered("INSERT OR REVERT INTO TestTable (k, other) VALUES (2, 20), (3, 30) RETURNING k, v;",
            "[[2;[42u]];[3;[42u]]]");
        fixture.Exec("UPSERT INTO TestTable (k, other) VALUES (4, 40), (4, 41);");
        fixture.Check("SELECT k, other, v FROM TestTable VIEW idx_v ORDER BY k;",
            "[[1;[11];[7u]];[2;[20];[42u]];[3;[30];[42u]];[4;[41];[42u]]]");
    }

    Y_UNIT_TEST_TWIN(InteractiveTransactionSeesDefaultAndIndex, Commit) {
        TTestFixture fixture;
        fixture.Exec(DmlMatrixDDL(ESecondaryIndexKind::Sync));
        fixture.Exec("INSERT INTO TestTable (k, other, v) VALUES (1, 10, 7ul);");
        auto& session = fixture.QuerySession();

        auto insert = session.ExecuteQuery("INSERT INTO TestTable (k, other) VALUES (2, 20) RETURNING k, v;",
            TTxControl::BeginTx(TTxSettings::SerializableRW())).ExtractValueSync();
        UNIT_ASSERT_C(insert.IsSuccess(), insert.GetIssues().ToString());
        CompareYson("[[2;[42u]]]", FormatResultSetYson(insert.GetResultSet(0)));
        auto tx = insert.GetTransaction();
        UNIT_ASSERT(tx && tx->IsActive());

        // The following partial UPSERT must read this uncommitted override.
        auto update = session.ExecuteQuery("UPDATE TestTable SET v = 8ul WHERE k = 2 AND v = 42ul;",
            TTxControl::Tx(*tx)).ExtractValueSync();
        UNIT_ASSERT_C(update.IsSuccess(), update.GetIssues().ToString());
        auto upsert = session.ExecuteQuery(R"(
            UPSERT INTO TestTable (k, other) VALUES (1, 11), (2, 21) RETURNING k, other, v;
        )", TTxControl::Tx(*tx)).ExtractValueSync();
        UNIT_ASSERT_C(upsert.IsSuccess(), upsert.GetIssues().ToString());
        const TString expected = "[[1;[11];[7u]];[2;[21];[8u]]]";
        CompareYsonUnordered(expected, FormatResultSetYson(upsert.GetResultSet(0)));

        const std::string indexQuery = "SELECT k, other, v FROM TestTable VIEW idx_v ORDER BY k;";
        auto read = session.ExecuteQuery(indexQuery, TTxControl::Tx(*tx)).ExtractValueSync();
        UNIT_ASSERT_C(read.IsSuccess(), read.GetIssues().ToString());
        CompareYson(expected, FormatResultSetYson(read.GetResultSet(0)));

        if (Commit) {
            auto result = tx->Commit().ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        } else {
            auto result = tx->Rollback().ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
        const TString stored = Commit ? expected : "[[1;[10];[7u]]]";
        fixture.Check("SELECT k, other, v FROM TestTable ORDER BY k;", stored);
        fixture.Check(indexQuery, stored);
    }

    Y_UNIT_TEST(InteractiveTransactionConflictRollsBackDefaultAndIndex) {
        TTestFixture fixture;
        fixture.Exec(DmlMatrixDDL(ESecondaryIndexKind::Sync));
        auto& session = fixture.QuerySession();
        auto insert = session.ExecuteQuery("INSERT INTO TestTable (k) VALUES (1);",
            TTxControl::BeginTx(TTxSettings::SerializableRW())).ExtractValueSync();
        UNIT_ASSERT_C(insert.IsSuccess(), insert.GetIssues().ToString());
        auto tx = insert.GetTransaction();
        UNIT_ASSERT(tx && tx->IsActive());

        auto conflict = session.ExecuteQuery("INSERT INTO TestTable (k) VALUES (2), (1);",
            TTxControl::Tx(*tx)).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(conflict.GetStatus(), EStatus::PRECONDITION_FAILED, conflict.GetIssues().ToString());
        auto commit = tx->Commit().ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(commit.GetStatus(), EStatus::NOT_FOUND, commit.GetIssues().ToString());
        fixture.Check("SELECT k, v FROM TestTable;", "[]");
        fixture.Check("SELECT k, v FROM TestTable VIEW idx_v;", "[]");
    }

    Y_UNIT_TEST(MultipleStatementsReturnDefaultsAndRollBackOnConflict) {
        TTestFixture fixture;
        fixture.Exec(ValueTableDDL());
        auto& session = fixture.QuerySession();
        auto result = session.ExecuteQuery(R"(
            INSERT INTO TestTable (k, other) VALUES (1, 10), (2, 20) RETURNING *;
            UPDATE TestTable SET other = 11 WHERE k = 1 AND v = 42ul RETURNING v, k;
            DELETE FROM TestTable WHERE k = 2 AND v = 42ul RETURNING k;
        )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSets().size(), 3u);
        CompareYsonUnordered("[[1;[10];[42u]];[2;[20];[42u]]]", FormatResultSetYson(result.GetResultSet(0)));
        CompareYson("[[[42u];1]]", FormatResultSetYson(result.GetResultSet(1)));
        CompareYson("[[2]]", FormatResultSetYson(result.GetResultSet(2)));

        auto conflict = session.ExecuteQuery(R"(
            INSERT INTO TestTable (k) VALUES (3);
            INSERT INTO TestTable (k) VALUES (1);
        )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(conflict.GetStatus(), EStatus::PRECONDITION_FAILED, conflict.GetIssues().ToString());
        fixture.Check("SELECT k, other, v FROM TestTable;", "[[1;[11];[42u]]]");
    }

    Y_UNIT_TEST(MultiShardBatchWritesMaintainDefaultedIndex) {
        auto appConfig = DefaultExprAppConfig();
        auto* batch = appConfig.MutableTableServiceConfig()->MutableBatchOperationSettings();
        batch->SetMaxBatchSize(2);
        batch->SetPartitionExecutionLimit(2);
        TTestFixture fixture(TKikimrSettings(appConfig).SetWithSampleTables(false));
        fixture.Exec(R"(
            CREATE TABLE TestTable (
                k Uint32 NOT NULL,
                other Int32 NOT NULL,
                v Uint64 NOT NULL DEFAULT RandomNumber(1) * 0ul + 42ul,
                PRIMARY KEY (k),
                INDEX idx_v GLOBAL SYNC ON (v) COVER (other)
            ) WITH (
                AUTO_PARTITIONING_BY_SIZE = DISABLED,
                AUTO_PARTITIONING_BY_LOAD = DISABLED,
                UNIFORM_PARTITIONS = 4
            );
        )");
        fixture.Exec("INSERT INTO TestTable (k, other, v) VALUES (1u, 10, 7ul);");
        fixture.Exec(R"(
            INSERT INTO TestTable (k, other) VALUES (1500000000u, 20), (3500000000u, 30);
        )");
        fixture.CheckUnordered(R"(
            UPSERT INTO TestTable (k, other) VALUES (1u, 11), (2500000000u, 21), (3500000000u, 31)
            RETURNING k, other, v;
        )", "[[1u;11;7u];[2500000000u;21;42u];[3500000000u;31;42u]]");

        fixture.RejectsWithStatus(R"(
            INSERT INTO TestTable (k, other) VALUES (2u, 12), (3500000000u, 32);
        )", EStatus::PRECONDITION_FAILED);
        fixture.Check("SELECT k, v FROM TestTable WHERE k = 2u;", "[]");
        fixture.Check("SELECT k FROM TestTable VIEW idx_v WHERE other = 12;", "[]");

        fixture.Exec("BATCH UPDATE TestTable SET v = 43ul WHERE v = 42ul;");
        fixture.Check("SELECT k FROM TestTable VIEW idx_v WHERE v = 42ul;", "[]");
        fixture.Check("SELECT k, other, v FROM TestTable VIEW idx_v ORDER BY k;",
            "[[1u;11;7u];[1500000000u;20;43u];[2500000000u;21;43u];[3500000000u;31;43u]]");
        fixture.Exec("BATCH DELETE FROM TestTable WHERE v = 43ul AND other > 20;");
        fixture.Check("SELECT k, other, v FROM TestTable ORDER BY k;", "[[1u;11;7u];[1500000000u;20;43u]]");
        fixture.Check("SELECT k, other, v FROM TestTable VIEW idx_v ORDER BY k;", "[[1u;11;7u];[1500000000u;20;43u]]");
    }

    Y_UNIT_TEST(RandomDefaultWithConstantDependencyIsSharedBetweenRows) {
        TTestFixture fixture;
        fixture.Exec(DefaultExprDDL("r Uint64 NOT NULL DEFAULT RandomNumber(1)"));

        fixture.Exec("INSERT INTO TestTable (k) VALUES (1), (2), (3), (4), (5), (6), (7), (8);");
        UNIT_ASSERT_VALUES_EQUAL(fixture.QueryUint64("SELECT COUNT(*) FROM TestTable;"), 8u);

        UNIT_ASSERT_VALUES_EQUAL_C(fixture.QueryUint64("SELECT COUNT(DISTINCT r) FROM TestTable;"), 1u,
            "RandomNumber() DEFAULT with a constant dependency must be shared between rows of one write");
    }

    Y_UNIT_TEST(UpdateAndDeleteRequireDefaultedKey) {
        TTestFixture fixture;
        fixture.Exec(R"(
            CREATE TABLE TestTable (
                k Uint64 NOT NULL DEFAULT Ensure(RandomNumber(1), false, "key default evaluated"),
                v Int32,
                PRIMARY KEY (k)
            );
        )");
        fixture.Exec("INSERT INTO TestTable (k, v) VALUES (1ul, 1);");

        fixture.Rejects("UPDATE TestTable ON (v) VALUES (2);", "Key columns are not specified");
        fixture.Rejects("DELETE FROM TestTable ON (v) VALUES (2);", "Key columns are not specified");
        fixture.Check("SELECT k, v FROM TestTable;", "[[1u;[1]]]");
    }

    Y_UNIT_TEST(UpsertUsesMaterializedNullDefaultKey) {
        TTestFixture fixture;
        fixture.Exec(R"(
            CREATE TABLE TestTable (
                k Int32 DEFAULT CAST("invalid" || CAST(RandomNumber(1) AS String) AS Int32),
                other Int32,
                v Uint64 DEFAULT RandomNumber(1) * 0ul + 42ul,
                PRIMARY KEY (k)
            );
        )");
        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "k"),
            R"(CAST("invalid" || CAST(RandomNumber(1) AS String) AS Int32))");
        fixture.Check("UPSERT INTO TestTable (other) VALUES (5) RETURNING k, other, v;", "[[#;[5];[42u]]]");
        fixture.Exec(R"(
            ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT RandomNumber(1) * 0ul + 50ul;
        )");
        fixture.Check("UPSERT INTO TestTable (other) VALUES (6) RETURNING k, other, v;", "[[#;[6];[42u]]]");
        fixture.Check("SELECT k, other, v FROM TestTable;", "[[#;[6];[42u]]]");
    }

    Y_UNIT_TEST(PrimaryKeyDefaultCollision) {
        TTestFixture fixture;
        fixture.Exec(TStringBuilder() << R"(
            CREATE TABLE TestTable (
                id Uint64 NOT NULL DEFAULT )" << DefaultExpr << R"(,
                v Int32,
                PRIMARY KEY (id)
            );
        )");

        fixture.Exec("INSERT INTO TestTable (v) VALUES (1);");
        fixture.Rejects("INSERT INTO TestTable (v) VALUES (2);", "Conflict with existing key");

        fixture.Exec("UPSERT INTO TestTable (v) VALUES (3);");
        fixture.Check("SELECT id, v FROM TestTable;", "[[42u;[3]]]");
    }

    Y_UNIT_TEST(Returning) {
        TTestFixture fixture;
        fixture.Exec(ValueTableDDL());

        const TString returned = fixture.QueryYson("INSERT INTO TestTable (k) VALUES (1) RETURNING k, v;");
        CompareYson("[[1;[42u]]]", returned);
        CompareYson(returned, fixture.QueryYson("SELECT k, v FROM TestTable;"));
    }

    Y_UNIT_TEST(RandomDefaultConsistentWithReturningAndIndex) {
        TTestFixture fixture(TFixtureOptions{.GeneratedStored = true});
        constexpr TStringBuf columns = "k, a, v, g";
        fixture.Exec(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                a Int32 NOT NULL,
                v Uint64 NOT NULL DEFAULT RandomNumber(1),
                g Uint64 GENERATED ALWAYS AS (v) STORED,
                PRIMARY KEY (k),
                INDEX idx_a GLOBAL SYNC ON (a) COVER (v, g)
            ) WITH (PARTITION_AT_KEYS = (2));
        )");

        const auto checkWrite = [&](const std::string& write, const TString& predicate,
                                    const TString& expectedKeys, ui64 expectedCount) {
            const TString returned = fixture.QueryYson(TStringBuilder() << write << " RETURNING " << columns << ";");
            CompareYsonUnordered(returned, fixture.QueryYson(
                TStringBuilder() << "SELECT " << columns << " FROM TestTable WHERE " << predicate << ";"));
            CompareYsonUnordered(returned, fixture.QueryYson(
                TStringBuilder() << "SELECT " << columns << " FROM TestTable VIEW idx_a WHERE " << predicate << ";"));
            fixture.Check(TStringBuilder() << "SELECT k, a FROM TestTable WHERE " << predicate << " ORDER BY k;", expectedKeys);
            fixture.Check(TStringBuilder() << "SELECT COUNT(*) FROM TestTable WHERE " << predicate << " AND v = g;",
                TStringBuilder() << "[[" << expectedCount << "u]]");
        };
        checkWrite("INSERT INTO TestTable (k, a) VALUES (1, 10), (2, 20), (3, 30)",
            "k <= 3", "[[1;10];[2;20];[3;30]]", 3);
        checkWrite("INSERT INTO TestTable (k, a) SELECT k + 10, a + 100 FROM TestTable",
            "k > 10", "[[11;110];[12;120];[13;130]]", 3);
        const TString existing = fixture.QueryYson(TStringBuilder() << "SELECT " << columns << " FROM TestTable WHERE k = 1;");
        checkWrite("UPSERT INTO TestTable (k, a) VALUES (1, 10), (4, 40)",
            "k IN (1, 4)", "[[1;10];[4;40]]", 2);
        CompareYson(existing, fixture.QueryYson(TStringBuilder() << "SELECT " << columns << " FROM TestTable WHERE k = 1;"));
        fixture.Check("SELECT k, a FROM TestTable ORDER BY k;",
            "[[1;10];[2;20];[3;30];[4;40];[11;110];[12;120];[13;130]]");
    }

    Y_UNIT_TEST(RandomDefaultKeyConsistentWithReturningAndIndex) {
        TTestFixture fixture;
        fixture.Exec(R"(
            CREATE TABLE TestTable (
                k Uint64 NOT NULL DEFAULT RandomNumber(1),
                a Int32 NOT NULL,
                v Uint64 NOT NULL DEFAULT RandomNumber(2),
                PRIMARY KEY (k),
                INDEX idx_a GLOBAL SYNC ON (a) COVER (v)
            );
        )");
        // A constant dependency may be shared between rows, so use a single-row write.
        const TString returned = fixture.QueryYson("INSERT INTO TestTable (a) VALUES (10) RETURNING k, a, v;");
        CompareYson(returned, fixture.QueryYson("SELECT k, a, v FROM TestTable;"));
        CompareYson(returned, fixture.QueryYson("SELECT k, a, v FROM TestTable VIEW idx_a;"));
        fixture.Check("SELECT a FROM TestTable;", "[[10]]");
    }

    Y_UNIT_TEST(StatementTimestampDefaultAcrossShards) {
        TTestFixture fixture;
        fixture.Exec(R"(
            CREATE TABLE Source (
                k Int32 NOT NULL,
                PRIMARY KEY (k)
            ) WITH (PARTITION_AT_KEYS = (3, 5));
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                actual Timestamp NOT NULL DEFAULT CurrentUtcTimestamp(),
                expected Timestamp NOT NULL,
                PRIMARY KEY (k)
            ) WITH (PARTITION_AT_KEYS = (3, 5));
        )");
        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "actual"), "CurrentUtcTimestamp()");
        fixture.Exec("INSERT INTO Source (k) VALUES (1), (2), (3), (4), (5), (6);");
        fixture.Exec("INSERT INTO TestTable (k, expected) SELECT k, CurrentUtcTimestamp() FROM Source;");
        fixture.Check("SELECT COUNT(*), COUNT(DISTINCT actual), COUNT_IF(actual = expected) FROM TestTable;", "[[6u;1u;6u]]");
    }

    Y_UNIT_TEST(RandomDefaultAcrossShardsWithUniqueIndex) {
        TScopedEpochRandomProvider random;
        auto appConfig = DefaultExprAppConfig();
        appConfig.MutableFeatureFlags()->SetEnableAddUniqueIndex(true);
        TTestFixture fixture(TKikimrSettings(appConfig).SetWithSampleTables(false));
        fixture.Exec(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                v Uint64 NOT NULL DEFAULT RandomNumber(1),
                PRIMARY KEY (k),
                INDEX idx_v GLOBAL UNIQUE SYNC ON (v)
            ) WITH (PARTITION_AT_KEYS = (2, 3));
        )");
        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "v"), "RandomNumber(1)");

        TStringBuilder expected;
        expected << "[";
        // A constant random dependency can be shared across rows in one statement.
        for (i32 key = 1; key <= 3; ++key) {
            random.SetEpoch(key);
            auto query = TStringBuilder() << "INSERT INTO TestTable (k) VALUES (" << key << ") RETURNING k, v;";
            auto result = fixture.QuerySession().ExecuteQuery(query, TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            TResultSetParser parser(result.GetResultSet(0));
            UNIT_ASSERT(parser.TryNextRow());
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("k").GetInt32(), key);
            const ui64 value = parser.ColumnParser("v").GetUint64();
            UNIT_ASSERT_VALUES_EQUAL(value >> 60, static_cast<ui64>(key));
            UNIT_ASSERT(!parser.TryNextRow());
            if (key != 1) {
                expected << ";";
            }
            expected << "[" << key << ";" << value << "u]";
        }
        expected << "]";
        fixture.Check("SELECT k, v FROM TestTable ORDER BY k;", expected);
        fixture.Check("SELECT k, v FROM TestTable VIEW idx_v ORDER BY k;", expected);
    }

    Y_UNIT_TEST(RandomDefaultConflictRollsBackMultiShardInsert) {
        TScopedEpochRandomProvider random;
        auto appConfig = DefaultExprAppConfig();
        appConfig.MutableFeatureFlags()->SetEnableAddUniqueIndex(true);
        TTestFixture fixture(TKikimrSettings(appConfig).SetWithSampleTables(false));
        fixture.Exec(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                bucket Int32 NOT NULL,
                v Uint64 NOT NULL DEFAULT RandomNumber(1) >> 60,
                PRIMARY KEY (k),
                INDEX idx_v GLOBAL UNIQUE SYNC ON (v, bucket)
            ) WITH (PARTITION_AT_KEYS = (2, 3));
        )");
        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "v"), "RandomNumber(1) >> 60");
        fixture.Exec("INSERT INTO TestTable (k, bucket, v) VALUES (0, 20, 3ul);");

        // The input has distinct index keys even though the rows share one random draw.
        random.SetEpoch(3);
        const auto result = fixture.QuerySession().ExecuteQuery(
            "INSERT INTO TestTable (k, bucket) VALUES (1, 10), (2, 20), (3, 30);", TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::PRECONDITION_FAILED, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Conflict with existing key.");
        fixture.Check("SELECT k, bucket, v FROM TestTable ORDER BY k;", "[[0;20;3u]]");
        fixture.Check("SELECT k, bucket, v FROM TestTable VIEW idx_v ORDER BY k;", "[[0;20;3u]]");
    }

    Y_UNIT_TEST(CachedRandomDefaultConsistentWithReturningAndIndex) {
        TScopedEpochRandomProvider random;
        TTestFixture fixture;
        fixture.Exec(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                a Int32 NOT NULL,
                v Uint64 NOT NULL DEFAULT RandomNumber(1),
                PRIMARY KEY (k),
                INDEX idx_a GLOBAL SYNC ON (a) COVER (v)
            );
        )");
        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "v"), "RandomNumber(1)");

        auto tableClient = fixture.Runner().GetTableClient();
        auto session = tableClient.CreateSession().ExtractValueSync().GetSession();
        auto prepareResult = session.PrepareDataQuery(R"(
            DECLARE $k AS Int32;
            INSERT INTO `/Root/TestTable` (k, a)
            VALUES ($k, $k * 10), ($k + 1, $k * 10 + 1)
            RETURNING k, a, v;
        )").ExtractValueSync();
        UNIT_ASSERT_C(prepareResult.IsSuccess(), prepareResult.GetIssues().ToString());
        auto prepared = prepareResult.GetQuery();
        NYdb::NTable::TExecDataQuerySettings settings;
        settings.KeepInQueryCache(true).CollectQueryStats(NYdb::NTable::ECollectQueryStatsMode::Basic);

        for (i32 key : {1, 3}) {
            const ui64 epoch = key == 1 ? 1 : 2;
            random.SetEpoch(epoch);
            auto params = prepared.GetParamsBuilder().AddParam("$k").Int32(key).Build().Build();
            auto result = prepared.Execute(
                NYdb::NTable::TTxControl::BeginTx().CommitTx(), params, settings).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT(result.GetStats());
            if (key == 3) {
                UNIT_ASSERT(NYdb::TProtoAccessor::GetProto(*result.GetStats()).compilation().from_cache());
            }
            UNIT_ASSERT_VALUES_EQUAL(result.GetResultSets().size(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(result.GetResultSet(0).RowsCount(), 2u);
            TResultSetParser draws(result.GetResultSet(0));
            while (draws.TryNextRow()) {
                UNIT_ASSERT_VALUES_EQUAL(draws.ColumnParser("v").GetUint64() >> 60, epoch);
            }
            const TString returned = FormatResultSetYson(result.GetResultSet(0));
            const TString predicate = TStringBuilder() << "k IN (" << key << ", " << key + 1 << ")";
            // Each execution's actual draws must reach every consumer unchanged.
            CompareYsonUnordered(returned, fixture.QueryYson(
                TStringBuilder() << "SELECT k, a, v FROM TestTable WHERE " << predicate << ";"));
            CompareYsonUnordered(returned, fixture.QueryYson(
                TStringBuilder() << "SELECT k, a, v FROM TestTable VIEW idx_a WHERE " << predicate << ";"));
        }
        fixture.Check("SELECT k, a FROM TestTable ORDER BY k;", "[[1;10];[2;11];[3;30];[4;31]]");
        CompareYsonUnordered(fixture.QueryYson("SELECT k, a, v FROM TestTable;"),
            fixture.QueryYson("SELECT k, a, v FROM TestTable VIEW idx_a;"));
    }

    Y_UNIT_TEST(ExplicitNullBypassesFailingDefault) {
        TTestFixture fixture;
        fixture.Exec(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                v Uint64 DEFAULT Ensure(RandomNumber(1), false, "default evaluated"),
                PRIMARY KEY (k),
                INDEX idx_v GLOBAL SYNC ON (v)
            );
        )");
        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "v"),
            R"(Ensure(RandomNumber(1), false, "default evaluated"))");
        fixture.Check("INSERT INTO TestTable (k, v) VALUES (1, NULL) RETURNING k, v;", "[[1;#]]");
        fixture.Check("SELECT k, v FROM TestTable;", "[[1;#]]");
        fixture.Check("SELECT k, v FROM TestTable VIEW idx_v;", "[[1;#]]");
        fixture.Check("UPSERT INTO TestTable (k, v) VALUES (2, NULL) RETURNING k, v;", "[[2;#]]");
        for (const auto* write : {
            "UPSERT INTO TestTable (k, v) VALUES (1, NULL)",
            "REPLACE INTO TestTable (k, v) VALUES (1, NULL)",
            "UPDATE TestTable SET v = NULL WHERE k = 1",
            "UPDATE TestTable ON (k, v) VALUES (1, NULL)"})
        {
            fixture.Exec("UPSERT INTO TestTable (k, v) VALUES (1, 7ul);");
            fixture.Check(TStringBuilder() << write << " RETURNING k, v;", "[[1;#]]");
            fixture.Check("SELECT k, v FROM TestTable ORDER BY k;", "[[1;#];[2;#]]");
            fixture.Check("SELECT k, v FROM TestTable VIEW idx_v ORDER BY k;", "[[1;#];[2;#]]");
        }
    }

    Y_UNIT_TEST(WithSecondaryIndex) {
        TTestFixture fixture;
        fixture.Exec(TStringBuilder() << R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                v Uint64 DEFAULT )" << DefaultExpr << R"(,
                PRIMARY KEY (k),
                INDEX idx_v GLOBAL ON (v)
            );
        )");

        fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");
        fixture.Exec("INSERT INTO TestTable (k, v) VALUES (2, 7ul);");
        fixture.Check("SELECT k FROM TestTable VIEW idx_v WHERE v = 42ul;", "[[1]]");
        fixture.Check("SELECT k FROM TestTable VIEW idx_v WHERE v = 7ul;", "[[2]]");
    }

    Y_UNIT_TEST(SequenceExhaustionRollsBackDefaultedBatch) {
        TTestFixture fixture;
        fixture.Exec(R"(
            CREATE TABLE TestTable (
                k Serial,
                other Int32 NOT NULL,
                v Uint64 DEFAULT RandomNumber(1) * 0ul + 42ul,
                PRIMARY KEY (k),
                INDEX idx_other GLOBAL SYNC ON (other) COVER (v)
            );
        )");
        fixture.Check("INSERT INTO TestTable (other) VALUES (10) RETURNING k, other, v;", "[[1;10;[42u]]]");
        // Serial uses an Int32 sequence. Restart at its last two available values.
        fixture.Exec("ALTER SEQUENCE `/Root/TestTable/_serial_column_k` RESTART WITH 2147483646;");

        fixture.Rejects("INSERT INTO TestTable (other) VALUES (20), (30), (40);", "doesn't have any more values available");
        fixture.Check("SELECT k, other, v FROM TestTable ORDER BY k;", "[[1;10;[42u]]]");
        fixture.Check("SELECT k, other, v FROM TestTable VIEW idx_other ORDER BY k;", "[[1;10;[42u]]]");
    }

    Y_UNIT_TEST(UniqueIndexRejectsDefaultCollisionsAtomically) {
        auto appConfig = DefaultExprAppConfig();
        appConfig.MutableFeatureFlags()->SetEnableAddUniqueIndex(true);
        TTestFixture fixture(TKikimrSettings(appConfig).SetWithSampleTables(false));
        fixture.Exec(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                v Uint64 NOT NULL DEFAULT RandomNumber(1) * 0ul + 42ul,
                PRIMARY KEY (k),
                INDEX idx_v GLOBAL UNIQUE SYNC ON (v)
            );
        )");
        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "v"), DefaultExpr);
        fixture.Exec("INSERT INTO TestTable (k, v) VALUES (1, 7ul), (2, 8ul);");

        // The omitted values collide with each other, so neither row may be inserted.
        fixture.RejectsWithStatus("INSERT INTO TestTable (k) VALUES (3), (4);", EStatus::PRECONDITION_FAILED);
        fixture.Check("SELECT k, v FROM TestTable ORDER BY k;", "[[1;7u];[2;8u]]");
        fixture.Check("SELECT k, v FROM TestTable VIEW idx_v ORDER BY k;", "[[1;7u];[2;8u]]");

        fixture.Check("INSERT INTO TestTable (k) VALUES (3) RETURNING k, v;", "[[3;42u]]");
        fixture.RejectsWithStatus("INSERT INTO TestTable (k) VALUES (4);", EStatus::PRECONDITION_FAILED);
        fixture.RejectsWithStatus(
            "UPDATE TestTable SET v = CASE WHEN k = 1 THEN 42ul ELSE 99ul END WHERE k < 3;",
            EStatus::PRECONDITION_FAILED);
        fixture.Check("SELECT k, v FROM TestTable ORDER BY k;", "[[1;7u];[2;8u];[3;42u]]");
        fixture.Check("SELECT k, v FROM TestTable VIEW idx_v ORDER BY k;", "[[1;7u];[2;8u];[3;42u]]");
    }

    Y_UNIT_TEST(NullableDefaultTracksUniqueIndexTransitions) {
        auto appConfig = DefaultExprAppConfig();
        appConfig.MutableFeatureFlags()->SetEnableAddUniqueIndex(true);
        TTestFixture fixture(TKikimrSettings(appConfig).SetWithSampleTables(false));
        fixture.Exec(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                v Uint64 DEFAULT CAST("invalid" || CAST(RandomNumber(1) AS String) AS Uint64),
                PRIMARY KEY (k),
                INDEX idx_v GLOBAL UNIQUE SYNC ON (v)
            );
        )");
        fixture.Exec("INSERT INTO TestTable (k) VALUES (1), (2);");
        fixture.Check("SELECT k, v FROM TestTable VIEW idx_v WHERE v IS NULL ORDER BY k;", "[[1;#];[2;#]]");
        fixture.Exec("UPDATE TestTable SET v = 42ul WHERE k = 1;");
        fixture.Check("SELECT k, v FROM TestTable VIEW idx_v WHERE v = 42ul;", "[[1;[42u]]]");
        fixture.RejectsWithStatus("INSERT INTO TestTable (k, v) VALUES (3, 42ul);", EStatus::PRECONDITION_FAILED);

        fixture.Check("REPLACE INTO TestTable (k) VALUES (1) RETURNING k, v;", "[[1;#]]");
        fixture.Check("SELECT k, v FROM TestTable VIEW idx_v WHERE v = 42ul;", "[]");
        fixture.Exec("UPDATE TestTable SET v = 42ul WHERE k = 2;");
        fixture.Check("SELECT k, v FROM TestTable VIEW idx_v WHERE v = 42ul;", "[[2;[42u]]]");
        fixture.Check("SELECT k, v FROM TestTable ORDER BY k;", "[[1;#];[2;[42u]]]");
    }

    Y_UNIT_TEST(CompositeAndCoveringIndexesUseStoredDefaultValues) {
        TTestFixture fixture;
        fixture.Exec(R"(
            CREATE TABLE TestTable (
                tenant Int32 NOT NULL,
                k Int32 NOT NULL,
                bucket Int32 NOT NULL,
                v Uint64 NOT NULL DEFAULT RandomNumber(1) * 0ul + 42ul,
                PRIMARY KEY (tenant, k),
                INDEX idx_async GLOBAL ASYNC ON (bucket) COVER (v)
            );
        )");
        fixture.Exec("INSERT INTO TestTable (tenant, k, bucket) VALUES (1, 1, 10);");
        fixture.Exec("INSERT INTO TestTable (tenant, k, bucket, v) VALUES (2, 1, 20, 7ul);");
        fixture.Exec("ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT RandomNumber(1) * 0ul + 43ul;");
        fixture.Exec("ALTER TABLE TestTable ADD INDEX idx_pair GLOBAL SYNC ON (v, bucket);");
        fixture.Exec("ALTER TABLE TestTable ADD INDEX idx_cover GLOBAL SYNC ON (bucket) COVER (v);");

        const auto checkIndexes = [&](const TString& expected) {
            fixture.Check("SELECT tenant, k, bucket, v FROM TestTable ORDER BY tenant, k;", expected);
            fixture.Check("SELECT tenant, k, bucket, v FROM TestTable VIEW idx_pair ORDER BY tenant, k;", expected);
            fixture.Check("SELECT tenant, k, bucket, v FROM TestTable VIEW idx_cover ORDER BY tenant, k;", expected);
            fixture.CheckEventually("SELECT tenant, k, bucket, v FROM TestTable VIEW idx_async ORDER BY tenant, k;", expected);
        };
        checkIndexes("[[1;1;10;42u];[2;1;20;7u]]");
        fixture.Exec("UPSERT INTO TestTable (tenant, k, bucket) VALUES (1, 1, 11), (2, 2, 22);");
        fixture.Exec("REPLACE INTO TestTable (tenant, k, bucket) VALUES (2, 1, 21);");
        checkIndexes("[[1;1;11;42u];[2;1;21;43u];[2;2;22;43u]]");
        fixture.Check("SELECT tenant, k FROM TestTable VIEW idx_pair WHERE v = 7ul;", "[]");
        fixture.Check("SELECT tenant, k FROM TestTable VIEW idx_cover WHERE bucket IN (10, 20);", "[]");
    }

    Y_UNIT_TEST_TWIN(FulltextIndexUsesDefaultValueWithReturning, Compact) {
        auto appConfig = DefaultExprAppConfig();
        appConfig.MutableFeatureFlags()->SetEnableFulltextIndex(true);
        appConfig.MutableFeatureFlags()->SetEnableCompactFulltextIndex(Compact);
        appConfig.MutableTableServiceConfig()->SetBackportMode(NKikimrConfig::TTableServiceConfig_EBackportMode_All);
        TTestFixture fixture(TKikimrSettings(appConfig).SetWithSampleTables(false));
        fixture.Exec(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                text String NOT NULL DEFAULT IF(RandomNumber(1) * 0ul = 0ul, "Cats love naps.", "other"),
                PRIMARY KEY (k),
                INDEX idx_text GLOBAL USING fulltext_plain ON (text)
                    WITH (tokenizer=standard, use_filter_lowercase=true)
            );
        )");
        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "text"),
            R"(IF(RandomNumber(1) * 0ul = 0ul, "Cats love naps.", "other"))");
        fixture.Check("INSERT INTO TestTable (k) VALUES (1) RETURNING k, text;", R"([[1;"Cats love naps."]])");
        fixture.Check(R"(SELECT k, text FROM TestTable VIEW idx_text WHERE FulltextMatch(text, "cats");)",
            R"([[1;"Cats love naps."]])");
        fixture.Check(R"(UPDATE TestTable SET text = "Dogs bark." WHERE k = 1 RETURNING k, text;)",
            R"([[1;"Dogs bark."]])");
        fixture.Check(R"(SELECT k FROM TestTable VIEW idx_text WHERE FulltextMatch(text, "cats");)", "[]");
        fixture.Check(R"(SELECT k FROM TestTable VIEW idx_text WHERE FulltextMatch(text, "dogs");)", "[[1]]");
    }

    Y_UNIT_TEST(SetDefaultExpr) {
        TTestFixture fixture;
        fixture.Exec(DefaultExprDDL("v Uint64"));

        fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");
        fixture.Exec(TStringBuilder() << "ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT " << DefaultExpr << ";");
        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "v"), DefaultExpr);

        fixture.Check("INSERT INTO TestTable (k) VALUES (2) RETURNING k, v;", "[[2;[42u]]]");
        fixture.Exec("INSERT INTO TestTable (k, v) VALUES (3, 7ul);");
        fixture.Check("SELECT k, v FROM TestTable ORDER BY k;", "[[1;#];[2;[42u]];[3;[7u]]]");

        const TString replacement = "RandomNumber(1) * 0ul + 9ul";
        fixture.Exec(TStringBuilder() << "ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT " << replacement << ";");
        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "v"), replacement);
        UNIT_ASSERT_STRING_CONTAINS(fixture.ShowCreateTable("/Root/TestTable"), TStringBuilder() << "DEFAULT " << replacement);
        fixture.Check("INSERT INTO TestTable (k) VALUES (4) RETURNING k, v;", "[[4;[9u]]]");
        fixture.Check("SELECT k, v FROM TestTable ORDER BY k;", "[[1;#];[2;[42u]];[3;[7u]];[4;[9u]]]");
    }

    Y_UNIT_TEST(SetAndDropDefaultsInOneAlter) {
        TTestFixture fixture;
        fixture.Exec(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                a Uint64 DEFAULT RandomNumber(1) * 0ul + 42ul,
                b Uint64,
                c Uint64 DEFAULT RandomNumber(1) * 0ul + 9ul,
                PRIMARY KEY (k)
            );
        )");
        fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");
        fixture.Rejects(R"(
            ALTER TABLE TestTable
                ALTER COLUMN a SET DEFAULT RandomNumber(1) * 0ul + 50ul,
                ALTER COLUMN c SET DEFAULT AsList(RandomNumber(1));
        )", "type mismatch");
        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "a"), DefaultExpr);

        fixture.Exec(R"(
            ALTER TABLE TestTable
                ALTER COLUMN a SET DEFAULT RandomNumber(1) * 0ul + 50ul,
                ALTER COLUMN b SET DEFAULT 8ul,
                ALTER COLUMN c DROP DEFAULT;
        )");
        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "a"), "RandomNumber(1) * 0ul + 50ul");
        const auto literal = fixture.ColumnDesc("/Root/TestTable", "b");
        UNIT_ASSERT_C(literal.HasDefaultFromLiteral(), literal.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(literal.GetDefaultFromLiteral().value().uint64_value(), 8u);
        const auto dropped = fixture.ColumnDesc("/Root/TestTable", "c");
        UNIT_ASSERT_C(dropped.GetDefaultValueCase() == NKikimrSchemeOp::TColumnDescription::DEFAULTVALUE_NOT_SET,
            dropped.ShortDebugString());
        fixture.Exec("UPSERT INTO TestTable (k) VALUES (1), (2);");
        fixture.Check("SELECT k, a, b, c FROM TestTable ORDER BY k;", "[[1;[42u];#;[9u]];[2;[50u];[8u];#]]");
    }

    Y_UNIT_TEST(NotNullColumnRequiresValueAfterDropDefault) {
        TTestFixture fixture;
        fixture.Exec(DefaultExprDDL("v Uint64 NOT NULL"));
        fixture.Rejects("INSERT INTO TestTable (k) VALUES (1);", "Missing not null column in input: v");
        fixture.Exec(TStringBuilder() << "ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT " << DefaultExpr << ";");
        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "v"), DefaultExpr);
        fixture.Check("INSERT INTO TestTable (k) VALUES (1) RETURNING k, v;", "[[1;42u]]");

        fixture.Exec("ALTER TABLE TestTable ALTER COLUMN v DROP DEFAULT;");
        for (TStringBuf operation : {"INSERT", "REPLACE", "UPSERT"}) {
            fixture.Rejects(TStringBuilder() << operation << " INTO TestTable (k) VALUES (2);",
                "Missing not null column in input: v");
        }
        fixture.Exec("INSERT INTO TestTable (k, v) VALUES (2, 7ul);");
        fixture.Exec("ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT RandomNumber(1) * 0ul + 9ul;");
        fixture.Check("REPLACE INTO TestTable (k) VALUES (3) RETURNING k, v;", "[[3;9u]]");
        fixture.Check("SELECT k, v FROM TestTable ORDER BY k;", "[[1;42u];[2;7u];[3;9u]]");
    }

    Y_UNIT_TEST_TWIN(SetCoercedDefaultExpr, FeatureEnabled) {
        TTestFixture fixture(TFixtureOptions{.FeatureFlagEnabled = FeatureEnabled});
        fixture.Exec(DefaultExprDDL("v Int64"));

        const TString query = TStringBuilder() << "ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT " << DefaultExpr << ";";
        if (FeatureEnabled) {
            fixture.Exec(query);
            AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "v"), DefaultExpr);
            fixture.Check("INSERT INTO TestTable (k) VALUES (1) RETURNING k, v;", "[[1;[42]]]");
            fixture.Check("SELECT k, v FROM TestTable;", "[[1;[42]]]");
        } else {
            fixture.Rejects(query, "DEFAULT expressions are disabled");
            const auto column = fixture.ColumnDesc("/Root/TestTable", "v");
            UNIT_ASSERT_C(!column.HasDefaultFromExpression() && !column.HasDefaultFromLiteral(),
                column.ShortDebugString());
        }
    }

    Y_UNIT_TEST(SetDefaultExprOnPrimaryKeyColumn) {
        TTestFixture fixture;
        fixture.Exec(R"(
            CREATE TABLE TestTable (
                id Uint64 NOT NULL,
                v Int32,
                PRIMARY KEY (id)
            );
        )");

        fixture.Exec(TStringBuilder() << "ALTER TABLE TestTable ALTER COLUMN id SET DEFAULT " << DefaultExpr << ";");
        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "id"), DefaultExpr);
        fixture.Check("INSERT INTO TestTable (v) VALUES (7) RETURNING id, v;", "[[42u;[7]]]");
        fixture.Exec("INSERT INTO TestTable (id, v) VALUES (8ul, 9);");
        fixture.Exec("ALTER TABLE TestTable ALTER COLUMN id DROP DEFAULT;");
        fixture.Rejects("UPSERT INTO TestTable (v) VALUES (11);", "Missing key column in input: id");
        fixture.Exec("UPSERT INTO TestTable (id, v) VALUES (10ul, 11);");
        fixture.Check("SELECT id, v FROM TestTable ORDER BY id;", "[[8u;[9]];[10u;[11]];[42u;[7]]]");
    }

    Y_UNIT_TEST(SetDefaultExprTypeMismatchPreservesDefault) {
        TTestFixture fixture;
        fixture.Exec(ValueTableDDL());

        fixture.Rejects(TStringBuilder() << "ALTER TABLE TestTable ALTER COLUMN missing SET DEFAULT " << DefaultExpr << ";",
            "Column: \"missing\" does not exist");
        fixture.Rejects("ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT AsList(RandomNumber(1));", "type mismatch");
        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "v"), DefaultExpr);
        fixture.Check("INSERT INTO TestTable (k) VALUES (1) RETURNING k, v;", "[[1;[42u]]]");
        fixture.Check("SELECT k, v FROM TestTable;", "[[1;[42u]]]");
    }

    Y_UNIT_TEST(SetNullableDefaultExprOnNotNullColumnRejected) {
        TTestFixture fixture;
        fixture.Exec(DefaultExprDDL("v Uint64 NOT NULL DEFAULT 7ul"));

        fixture.Rejects("ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT IF(RandomNumber(1) = 0ul, NULL, 1ul);",
            "nullable");
        const auto column = fixture.ColumnDesc("/Root/TestTable", "v");
        UNIT_ASSERT_C(column.HasDefaultFromLiteral(), column.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(column.GetDefaultFromLiteral().value().uint64_value(), 7u);
        fixture.Check("INSERT INTO TestTable (k) VALUES (1) RETURNING k, v;", "[[1;7u]]");
        fixture.Check("SELECT k, v FROM TestTable;", "[[1;7u]]");
    }

    Y_UNIT_TEST(SetDefaultExprWithSqlBindingRejected) {
        TTestFixture fixture;
        fixture.Exec(ValueTableDDL());

        fixture.Rejects(R"(
            $value = RandomNumber(1);
            ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT $value;
        )", "DEFAULT");
        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "v"), DefaultExpr);
        fixture.Check("INSERT INTO TestTable (k) VALUES (1) RETURNING k, v;", "[[1;[42u]]]");
        fixture.Check("SELECT k, v FROM TestTable;", "[[1;[42u]]]");
    }

    Y_UNIT_TEST(SetDefaultExprSubqueryRejected) {
        TTestFixture fixture;
        fixture.Exec(ValueTableDDL());

        fixture.Rejects("ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT ListLength((SELECT AGGREGATE_LIST(v) FROM TestTable));",
            "subquery");
        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "v"), DefaultExpr);
        fixture.Check("INSERT INTO TestTable (k) VALUES (1) RETURNING k, v;", "[[1;[42u]]]");
        fixture.Check("SELECT k, v FROM TestTable;", "[[1;[42u]]]");
    }

    Y_UNIT_TEST(SetNullableDefaultExprInScript) {
        TTestFixture fixture;
        fixture.Exec(DefaultExprDDL("v Bool DEFAULT true"));
        NYdb::NScripting::TScriptingClient scriptingClient(fixture.Runner().GetDriver());
        auto result = scriptingClient.ExecuteYqlScript(R"(
            ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT (RandomNumber(1) * 0ul + 2ul) IN AsList(1ul, NULL);
            COMMIT;
        )").ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSets().size(), 0u);
        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "v"),
            "(RandomNumber(1) * 0ul + 2ul) IN AsList(1ul, NULL)");

        fixture.Check("INSERT INTO TestTable (k) VALUES (1) RETURNING k, v;", "[[1;#]]");
        fixture.Check("SELECT k, v FROM TestTable;", "[[1;#]]");
    }

    Y_UNIT_TEST(SetNullableDefaultExprInScriptOnNotNullColumnRejected) {
        TTestFixture fixture;
        fixture.Exec(DefaultExprDDL("v Bool NOT NULL DEFAULT true"));
        NYdb::NScripting::TScriptingClient scriptingClient(fixture.Runner().GetDriver());
        auto result = scriptingClient.ExecuteYqlScript(R"(
            ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT (RandomNumber(1) * 0ul + 2ul) IN AsList(1ul, NULL);
            COMMIT;
        )").ExtractValueSync();
        UNIT_ASSERT_C(!result.IsSuccess(), "nullable DEFAULT accepted for a NOT NULL column");
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "nullable");
        const auto column = fixture.ColumnDesc("/Root/TestTable", "v");
        UNIT_ASSERT_C(column.HasDefaultFromLiteral(), column.ShortDebugString());
        UNIT_ASSERT(column.GetDefaultFromLiteral().value().bool_value());
        fixture.Check("INSERT INTO TestTable (k) VALUES (1) RETURNING k, v;", "[[1;%true]]");
        fixture.Check("SELECT k, v FROM TestTable;", "[[1;%true]]");
    }

    Y_UNIT_TEST(SetAndDropDefaultExprAfterRestartWithIndex) {
        TTestFixture fixture;
        fixture.Exec(DefaultExprDDL("v Uint64 DEFAULT 7ul"));
        fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");
        fixture.Exec("ALTER TABLE TestTable ADD INDEX idx_v GLOBAL SYNC ON (v);");
        fixture.Exec(TStringBuilder() << "ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT " << DefaultExpr << ";");
        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "v"), DefaultExpr);

        fixture.RestartSchemeShard("/Root/TestTable");
        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "v"), DefaultExpr);
        fixture.Check("INSERT INTO TestTable (k) VALUES (2) RETURNING k, v;", "[[2;[42u]]]");
        fixture.Check("SELECT k FROM TestTable VIEW idx_v WHERE v = 7ul;", "[[1]]");
        fixture.Check("SELECT k FROM TestTable VIEW idx_v WHERE v = 42ul;", "[[2]]");

        fixture.Exec("ALTER TABLE TestTable ALTER COLUMN v DROP DEFAULT;");
        fixture.RestartSchemeShard("/Root/TestTable");
        const auto column = fixture.ColumnDesc("/Root/TestTable", "v");
        UNIT_ASSERT_C(column.GetDefaultValueCase() == NKikimrSchemeOp::TColumnDescription::DEFAULTVALUE_NOT_SET,
            column.ShortDebugString());
        fixture.Check("INSERT INTO TestTable (k) VALUES (3) RETURNING k, v;", "[[3;#]]");
        fixture.Check("SELECT k, v FROM TestTable ORDER BY k;", "[[1;[7u]];[2;[42u]];[3;#]]");
        fixture.Check("SELECT k, v FROM TestTable VIEW idx_v ORDER BY k;", "[[1;[7u]];[2;[42u]];[3;#]]");
    }

    Y_UNIT_TEST(SetAndDropExpressionDefaultWithAsyncIndexes) {
        TTestFixture fixture;
        fixture.Exec(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL, other Int32, v Uint64, PRIMARY KEY (k),
                INDEX idx_v GLOBAL ASYNC ON (v) COVER (other),
                INDEX idx_other GLOBAL ASYNC ON (other) COVER (v)
            );
        )");
        fixture.Exec("INSERT INTO TestTable (k, other) VALUES (1, 10);");
        fixture.Exec(TStringBuilder() << "ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT " << DefaultExpr << ";");
        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "v"), DefaultExpr);
        fixture.Exec("UPSERT INTO TestTable (k, other) VALUES (1, 11), (2, 20);");

        const auto check = [&](const TString& expected) {
            fixture.Check("SELECT k, other, v FROM TestTable ORDER BY k;", expected);
            fixture.CheckEventually("SELECT k, other, v FROM TestTable VIEW idx_v ORDER BY k;", expected);
            fixture.CheckEventually("SELECT k, other, v FROM TestTable VIEW idx_other ORDER BY k;", expected);
        };
        check("[[1;[11];#];[2;[20];[42u]]]");
        fixture.Exec("ALTER TABLE TestTable ALTER COLUMN v DROP DEFAULT;");
        fixture.Exec("UPSERT INTO TestTable (k, other) VALUES (2, 21), (3, 30);");
        check("[[1;[11];#];[2;[21];[42u]];[3;[30];#]]");
        fixture.Exec("REPLACE INTO TestTable (k, other) VALUES (2, 22);");
        check("[[1;[11];#];[2;[22];#];[3;[30];#]]");
    }

    Y_UNIT_TEST(OnlineIndexBuildUsesStoredDefaults) {
        TTestFixture fixture(TKikimrSettings(DefaultExprAppConfig()).SetWithSampleTables(false).SetUseRealThreads(false));
        fixture.Exec(ValueTableDDL());
        fixture.Exec("INSERT INTO TestTable (k, other) VALUES (1, 10);");
        fixture.Exec("INSERT INTO TestTable (k, other, v) VALUES (2, 20, 7ul), (3, 30, NULL);");
        fixture.Exec(R"(
            ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT Ensure(RandomNumber(1), false, "default ran");
        )");

        auto& kikimr = fixture.Runner();
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto client = kikimr.GetQueryClient();
        NActors::TBlockEvents<TEvDataShard::TEvBuildIndexCreateRequest> backfill(runtime);
        Y_DEFER { backfill.Stop().Unblock(); };
        auto build = kikimr.RunInThreadPool([&] {
            return client.ExecuteQuery("ALTER TABLE TestTable ADD INDEX idx_v GLOBAL SYNC ON (v) COVER (other);",
                TTxControl::NoTx());
        });

        runtime.WaitFor("index backfill request", [&] { return !backfill.empty(); });
        // The snapshot predates both writes, so the successful write must reach the index through live maintenance.
        UNIT_ASSERT(backfill.front()->Get()->Record.HasSnapshotStep());
        UNIT_ASSERT(backfill.front()->Get()->Record.HasSnapshotTxId());
        fixture.Rejects("INSERT INTO TestTable (k, other) VALUES (5, 50);", "default ran");
        fixture.Exec("INSERT INTO TestTable (k, other, v) VALUES (4, 40, 9ul);");
        UNIT_ASSERT_C(!build.HasValue() && !build.HasException(), "index build finished with backfill blocked");

        backfill.Stop().Unblock();
        const auto result = runtime.WaitFuture(build);
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        const TString rows = "[[1;[10];[42u]];[2;[20];[7u]];[3;[30];#];[4;[40];[9u]]]";
        fixture.Check("SELECT k, other, v FROM TestTable ORDER BY k;", rows);
        fixture.Check("SELECT k, other, v FROM TestTable VIEW idx_v ORDER BY k;", rows);
    }

    Y_UNIT_TEST(ShardOperationsPreserveStoredDefaults) {
        TTestFixture fixture(TKikimrSettings(DefaultExprAppConfig()).SetWithSampleTables(false).SetUseRealThreads(false));
        fixture.Exec(TStringBuilder() << R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                other Int32,
                v Uint64 DEFAULT )" << DefaultExpr << R"(,
                PRIMARY KEY (k),
                INDEX idx_other GLOBAL SYNC ON (other) COVER (v)
            ) WITH (
                AUTO_PARTITIONING_BY_SIZE = DISABLED,
                AUTO_PARTITIONING_BY_LOAD = DISABLED
            );
        )");
        fixture.Exec("INSERT INTO TestTable (k, other) VALUES (1, 10);");
        fixture.Exec("INSERT INTO TestTable (k, other, v) VALUES (2, 20, NULL), (3, 30, 7ul);");
        fixture.Exec("ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT RandomNumber(1) * 0ul + 43ul;");

        const TString historical = "[[1;[10];[42u]];[2;[20];#];[3;[30];[7u]]]";
        const auto checkAfterMaintenance = [&](i32 key, const TString& expected) {
            fixture.Check("SELECT k, other, v FROM TestTable WHERE k <= 3 ORDER BY k;", historical);
            fixture.Check("SELECT k, other, v FROM TestTable VIEW idx_other WHERE k <= 3 ORDER BY k;", historical);
            fixture.Check(TStringBuilder() << "INSERT INTO TestTable (k, other) VALUES (" << key << ", " << key * 10
                << ") RETURNING v;", "[[[43u]]]");
            fixture.Check("SELECT k, other, v FROM TestTable ORDER BY k;", expected);
            fixture.Check("SELECT k, other, v FROM TestTable VIEW idx_other ORDER BY k;", expected);
        };

        auto& server = fixture.Runner().GetTestServer();
        auto& runtime = *server.GetRuntime();
        const auto sender = runtime.AllocateEdgeActor();
        const TString tablePath = "/Root/TestTable";
        SetSplitMergePartCountLimit(&runtime, -1);

        const auto description = DescribeTable(&server, sender, tablePath);
        const auto& self = description.GetPathDescription().GetSelf();
        const auto compactShard = [&](ui64 shard) {
            auto request = MakeHolder<TEvDataShard::TEvCompactTable>(self.GetSchemeshardId(), self.GetPathId());
            request->Record.SetCompactBorrowed(true);
            request->Record.SetCompactSinglePartedShards(true);
            runtime.SendToPipe(shard, sender, request.Release(), 0, GetPipeConfigWithRetries());
            const auto result = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvCompactTableResult>(sender);
            UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Record.GetStatus(), NKikimrTxDataShard::TEvCompactTableResult::OK,
                result->Get()->Record.ShortDebugString());
        };

        const auto changePartitions = [&](const TVector<ui64>& sources, std::optional<i32> splitBoundary) {
            auto request = MakeHolder<TEvTxUserProxy::TEvProposeTransaction>();
            request->Record.SetExecTimeoutPeriod(Max<ui64>());
            auto& modify = *request->Record.MutableTransaction()->MutableModifyScheme();
            modify.SetOperationType(NKikimrSchemeOp::ESchemeOpSplitMergeTablePartitions);
            auto& partitions = *modify.MutableSplitMergeTablePartitions();
            partitions.SetTablePath(tablePath);
            for (ui64 tabletId : sources) {
                partitions.AddSourceTabletId(tabletId);
            }
            if (splitBoundary) {
                partitions.AddSplitBoundary()->MutableKeyPrefix()->AddTuple()->MutableOptional()->SetInt32(*splitBoundary);
            }

            runtime.Send(new IEventHandle(MakeTxProxyID(), sender, request.Release()), 0, true);
            const auto started = runtime.GrabEdgeEventRethrow<TEvTxUserProxy::TEvProposeTransactionStatus>(sender);
            const auto& status = started->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL_C(status.GetStatus(), TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecInProgress,
                status.ShortDebugString());

            auto notify = MakeHolder<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion>(status.GetTxId());
            runtime.SendToPipe(status.GetSchemeShardTabletId(), sender, notify.Release(), 0, GetPipeConfigWithRetries());
            const auto done = runtime.GrabEdgeEventRethrow<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult>(sender);
            UNIT_ASSERT_VALUES_EQUAL(done->Get()->Record.GetTxId(), status.GetTxId());
        };

        const auto initialShards = GetTableShards(&server, sender, tablePath);
        UNIT_ASSERT_VALUES_EQUAL(initialShards.size(), 1u);
        changePartitions(initialShards, 3);
        const auto splitShards = GetTableShards(&server, sender, tablePath);
        UNIT_ASSERT_VALUES_EQUAL(splitShards.size(), 2u);
        checkAfterMaintenance(4, "[[1;[10];[42u]];[2;[20];#];[3;[30];[7u]];[4;[40];[43u]]]");

        // Both split shards initially borrow parts from the original shard. Materialize them before merging.
        for (ui64 shard : splitShards) {
            compactShard(shard);
        }
        changePartitions(splitShards, std::nullopt);
        const auto mergedShards = GetTableShards(&server, sender, tablePath);
        UNIT_ASSERT_VALUES_EQUAL(mergedShards.size(), 1u);
        checkAfterMaintenance(5, "[[1;[10];[42u]];[2;[20];#];[3;[30];[7u]];[4;[40];[43u]];[5;[50];[43u]]]");

        const ui64 shard = mergedShards.front();
        const auto oldActor = ResolveTablet(runtime, shard);
        RebootTablet(runtime, shard, sender);
        UNIT_ASSERT_C(ResolveTablet(runtime, shard) != oldActor, "expected a new DataShard actor after restart");
        checkAfterMaintenance(6, "[[1;[10];[42u]];[2;[20];#];[3;[30];[7u]];[4;[40];[43u]];[5;[50];[43u]];[6;[60];[43u]]]");

        compactShard(shard);
        checkAfterMaintenance(7, "[[1;[10];[42u]];[2;[20];#];[3;[30];[7u]];[4;[40];[43u]];[5;[50];[43u]];[6;[60];[43u]];[7;[70];[43u]]]");
    }

    void RunTtlPass(Tests::TServer& server) {
        auto& runtime = *server.GetRuntime();
        const auto shards = GetTableShards(&server, runtime.AllocateEdgeActor(), "/Root/TestTable");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1u);

        using TEraseResponse = TEvDataShard::TEvConditionalEraseRowsResponse;
        TDispatchOptions options;
        options.FinalEvents.emplace_back([tabletId = shards.front()](IEventHandle& event) {
            if (event.GetTypeRewrite() != TEraseResponse::EventType) {
                return false;
            }
            const auto& response = event.Get<TEraseResponse>()->Record;
            if (response.GetTabletID() != tabletId) {
                return false;
            }
            const auto status = response.GetStatus();
            using TStatus = TEraseResponse::ProtoRecordType;
            if (status == TStatus::ACCEPTED || status == TStatus::PARTIAL) {
                return false;
            }
            UNIT_ASSERT_VALUES_EQUAL_C(status, TStatus::OK, response.ShortDebugString());
            return true;
        });

        TControlBoard::SetValue(true, runtime.GetAppData().Icb->SchemeShardControls.AllowConditionalEraseOperations);
        runtime.AdvanceCurrentTime(TDuration::Minutes(1));
        UNIT_ASSERT_C(runtime.DispatchEvents(options, TDuration::Minutes(5)), "conditional erase did not finish");
    }

    Y_UNIT_TEST_QUAD(TtlOnDefaultOrStoredGeneratedColumn, OnGenerated, WithIndex) {
        const auto config = DefaultExprAppConfig({.GeneratedStored = true});
        TTestFixture fixture(TKikimrSettings(config).SetWithSampleTables(false).SetUseRealThreads(false));
        auto& server = fixture.Runner().GetTestServer();
        auto& runtime = *server.GetRuntime();
        runtime.SetFastSimulatedTime(false);
        TControlBoard::SetValue(false, runtime.GetAppData().Icb->SchemeShardControls.AllowConditionalEraseOperations);
        runtime.AdvanceCurrentTime(TDuration::Minutes(2));

        fixture.Exec(Sprintf(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                created Timestamp DEFAULT IF(RandomNumber(1) * 0ul = 0ul,
                    Timestamp("1970-01-01T00:00:01Z"), Timestamp("1970-01-01T00:00:00Z")),
                extended Timestamp,
                expires Timestamp GENERATED ALWAYS AS (COALESCE(extended, created)) STORED,
                %s
                PRIMARY KEY (k)
            ) WITH (TTL = Interval("PT1M") ON %s);
        )", WithIndex ? "INDEX by_expires GLOBAL ON (expires) COVER (created)," : "",
            OnGenerated ? "expires" : "created"));
        fixture.Exec("INSERT INTO TestTable (k) VALUES (1), (2);");
        fixture.Exec(R"(
            INSERT INTO TestTable (k, created) VALUES (3, NULL), (4, Timestamp("1970-01-01T01:00:00Z"));
        )");
        fixture.Exec(R"(UPDATE TestTable SET extended = Timestamp("1970-01-01T01:00:00Z") WHERE k = 2;)");

        auto checkRows = [&](const char* expected) {
            fixture.Check("SELECT k, created, expires FROM TestTable ORDER BY k;", expected);
            if (WithIndex) {
                fixture.Check("SELECT k, created, expires FROM TestTable VIEW by_expires ORDER BY k;", expected);
            }
        };
        checkRows("[[1;[1000000u];[1000000u]];[2;[1000000u];[3600000000u]];[3;#;#];[4;[3600000000u];[3600000000u]]]");
        RunTtlPass(server);
        checkRows(OnGenerated
            ? "[[2;[1000000u];[3600000000u]];[3;#;#];[4;[3600000000u];[3600000000u]]]"
            : "[[3;#;#];[4;[3600000000u];[3600000000u]]]");
    }

    Y_UNIT_TEST(TtlUsesStoredTimestampsAfterDefaultChange) {
        TTestFixture fixture(TKikimrSettings(DefaultExprAppConfig()).SetWithSampleTables(false).SetUseRealThreads(false));
        auto& server = fixture.Runner().GetTestServer();
        auto& runtime = *server.GetRuntime();
        runtime.SetFastSimulatedTime(false);

        auto& allowErase = runtime.GetAppData().Icb->SchemeShardControls.AllowConditionalEraseOperations;
        TControlBoard::SetValue(false, allowErase);
        runtime.AdvanceCurrentTime(TDuration::Minutes(2));

        fixture.Exec(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                ts Timestamp DEFAULT IF(RandomNumber(1) * 0ul = 0ul,
                    Timestamp("1970-01-01T00:00:01Z"), Timestamp("1970-01-01T00:00:00Z")),
                PRIMARY KEY (k)
            ) WITH (TTL = Interval("PT1M") ON ts);
        )");
        fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");
        fixture.Exec(R"(
            INSERT INTO TestTable (k, ts) VALUES (2, Timestamp("1970-01-01T01:00:00Z")), (3, NULL);
        )");
        fixture.Exec(R"(
            ALTER TABLE TestTable ALTER COLUMN ts SET DEFAULT IF(RandomNumber(1) * 0ul = 0ul,
                Timestamp("1970-01-01T02:00:00Z"), Timestamp("1970-01-01T00:00:00Z"));
        )");
        fixture.Exec("INSERT INTO TestTable (k) VALUES (4);");

        const char* rows = "SELECT k, ts FROM TestTable ORDER BY k;";
        fixture.Check(rows, "[[1;[1000000u]];[2;[3600000000u]];[3;#];[4;[7200000000u]]]");

        RunTtlPass(server);
        fixture.Check(rows, "[[2;[3600000000u]];[3;#];[4;[7200000000u]]]");
    }

    Y_UNIT_TEST(ChangefeedImagesUseStoredValuesAfterDefaultChange) {
        TTestFixture fixture;
        fixture.Exec(DefaultExprDDL("v Int32 DEFAULT IF(RandomNumber(1) * 0ul = 0ul, 42, 0)"));
        fixture.Exec("INSERT INTO TestTable (k, other) VALUES (1, 10);");
        fixture.Exec("INSERT INTO TestTable (k, other, v) VALUES (2, 20, 7), (3, 30, NULL);");

        fixture.Exec("ALTER TABLE TestTable ADD CHANGEFEED feed WITH (MODE = 'NEW_AND_OLD_IMAGES', FORMAT = 'JSON');");
        fixture.Exec("ALTER TOPIC `/Root/TestTable/feed` ADD CONSUMER test_consumer;");
        fixture.Exec("ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT IF(RandomNumber(1) * 0ul = 0ul, 50, 0);");
        fixture.Exec("UPDATE TestTable SET other = other + 1 WHERE k IN (1, 2, 3);");
        fixture.Exec("INSERT INTO TestTable (k, other) VALUES (4, 40);");

        THashMap<i64, NJson::TJsonValue> messages;
        for (auto& message : fixture.ReadChangefeedMessages(4)) {
            const auto key = message["key"][0].GetInteger();
            UNIT_ASSERT_C(messages.emplace(key, std::move(message)).second, "duplicate CDC key " << key);
        }

        for (const char* image : {"oldImage", "newImage"}) {
            UNIT_ASSERT_VALUES_EQUAL_C(messages.at(1)[image]["v"].GetInteger(), 42, image);
            UNIT_ASSERT_VALUES_EQUAL_C(messages.at(2)[image]["v"].GetInteger(), 7, image);
            const auto& nullImage = messages.at(3)[image];
            UNIT_ASSERT_C(nullImage.Has("v") && nullImage["v"].IsNull(), image);
        }
        UNIT_ASSERT(!messages.at(4).Has("oldImage"));
        UNIT_ASSERT_VALUES_EQUAL(messages.at(4)["newImage"]["v"].GetInteger(), 50);
    }

    Y_UNIT_TEST(ConcurrentDefaultChangesAndWritesAcrossNodes) {
        TTestFixture fixture(TKikimrSettings(DefaultExprAppConfig()).SetWithSampleTables(false)
            .SetNodeCount(2).SetUseRealThreads(false));
        auto& kikimr = fixture.Runner();
        auto& server = kikimr.GetTestServer();
        auto& runtime = *server.GetRuntime();
        runtime.SetFastSimulatedTime(false);

        fixture.Exec(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                other Int32 NOT NULL,
                v Int32 DEFAULT IF(RandomNumber(1) * 0ul = 0ul, 42, 0),
                PRIMARY KEY (k),
                INDEX idx_other GLOBAL SYNC ON (other) COVER (v)
            );
        )");
        fixture.Exec("ALTER TABLE TestTable ADD CHANGEFEED feed WITH (MODE = 'NEW_AND_OLD_IMAGES', FORMAT = 'JSON');");
        fixture.Exec("ALTER TOPIC `/Root/TestTable/feed` ADD CONSUMER test_consumer;");

        TDefaultChangeRaceSessions sessions(kikimr);
        auto [ddl, writer] = sessions.Connect();

        auto prepareResult = kikimr.RunCall([&] {
            return writer.PrepareDataQuery(R"(
                DECLARE $k AS Int32;
                INSERT INTO TestTable (k, other) VALUES ($k, $k * 10) RETURNING k, other, v;
            )").ExtractValueSync();
        });
        UNIT_ASSERT_C(prepareResult.IsSuccess(), prepareResult.GetIssues().ToString());
        auto prepared = prepareResult.GetQuery();
        const auto tx = NYdb::NTable::TTxControl::BeginTx().CommitTx();
        std::map<std::pair<i32, i32>, std::optional<i32>> expectedCdc;
        const auto checkReturning = [&](const auto& result, const TString& rows) {
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            CompareYsonUnordered(rows, FormatResultSetYson(result.GetResultSet(0)));
            TResultSetParser parser(result.GetResultSet(0));
            while (parser.TryNextRow()) {
                const auto k = parser.ColumnParser("k").GetInt32();
                const auto other = parser.ColumnParser("other").GetInt32();
                UNIT_ASSERT(expectedCdc.emplace(std::make_pair(k, other), parser.ColumnParser("v").GetOptionalInt32()).second);
            }
        };
        const auto checkPrepared = [&](i32 k, const TString& rows) {
            auto params = prepared.GetParamsBuilder().AddParam("$k").Int32(k).Build().Build();
            checkReturning(runtime.WaitFuture(prepared.Execute(tx, params)), rows);
        };
        const auto checkWrite = [&](const TString& query, const TString& rows) {
            checkReturning(runtime.WaitFuture(writer.ExecuteDataQuery(query, tx)), rows);
        };
        const auto checkStored = [&](const TString& rows) {
            fixture.Check("SELECT k, other, v FROM TestTable ORDER BY k;", rows);
            fixture.Check("SELECT k, other, v FROM TestTable VIEW idx_other ORDER BY k;", rows);
        };

        checkPrepared(1, "[[1;10;[42]]]");
        checkWrite("INSERT INTO TestTable (k, other, v) VALUES (2, 20, NULL) RETURNING k, other, v;", "[[2;20;#]]");
        {
            // Keep the DDL pending at SchemeShard while the other node commits the UPSERT.
            NActors::TBlockEvents<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction> proposal(runtime, [](const auto& ev) {
                const auto& record = ev->Get()->Record;
                return record.TransactionSize() == 1 && record.GetTransaction(0).GetOperationType() == NKikimrSchemeOp::ESchemeOpAlterTable;
            });
            Y_DEFER { proposal.Stop().Unblock(); };
            auto alter = ddl.ExecuteQuery(
                "ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT IF(RandomNumber(1) * 0ul = 0ul, 50, 0);", TTxControl::NoTx());
            runtime.WaitFor("SET DEFAULT proposal", [&] { return !proposal.empty(); });
            checkWrite("UPSERT INTO TestTable (k, other) VALUES (1, 11), (2, 21), (3, 30) RETURNING k, other, v;",
                "[[1;11;[42]];[2;21;#];[3;30;[42]]]");
            UNIT_ASSERT(!alter.HasValue() && !alter.HasException());
            proposal.Stop().Unblock();
            const auto result = runtime.WaitFuture(alter);
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        checkPrepared(4, "[[4;40;[50]]]");
        checkWrite("UPSERT INTO TestTable (k, other) VALUES (1, 12), (2, 22), (5, 50) RETURNING k, other, v;",
            "[[1;12;[42]];[2;22;#];[5;50;[50]]]");
        checkStored("[[1;12;[42]];[2;22;#];[3;30;[42]];[4;40;[50]];[5;50;[50]]]");
        {
            const TString upsert = "UPSERT INTO TestTable (k, other) VALUES (1, 13), (5, 51), (6, 60) RETURNING k, other, v;";
            NActors::TBlockEvents<TEvKqp::TEvQueryRequest> pendingWrite(runtime, [&](const auto& ev) {
                return ev->Get()->GetQuery() == upsert;
            });
            Y_DEFER { pendingWrite.Stop().Unblock(); };
            auto write = writer.ExecuteDataQuery(upsert, tx);
            runtime.WaitFor("UPSERT request", [&] { return !pendingWrite.empty(); });
            const auto result = runtime.WaitFuture(
                ddl.ExecuteQuery("ALTER TABLE TestTable ALTER COLUMN v DROP DEFAULT;", TTxControl::NoTx()));
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT(!write.HasValue() && !write.HasException());
            pendingWrite.Stop().Unblock();
            checkReturning(runtime.WaitFuture(write), "[[1;13;[42]];[5;51;[50]];[6;60;#]]");
        }

        checkPrepared(7, "[[7;70;#]]");
        checkWrite("UPSERT INTO TestTable (k, other) VALUES (2, 23), (8, 80) RETURNING k, other, v;", "[[2;23;#];[8;80;#]]");
        checkStored("[[1;13;[42]];[2;23;#];[3;30;[42]];[4;40;[50]];[5;51;[50]];[6;60;#];[7;70;#];[8;80;#]]");

        for (const auto& message : fixture.ReadChangefeedMessages(expectedCdc.size())) {
            const auto& image = message["newImage"];
            UNIT_ASSERT(image.Has("other") && image.Has("v"));
            const auto key = std::make_pair(static_cast<i32>(message["key"][0].GetInteger()),
                static_cast<i32>(image["other"].GetInteger()));
            const auto found = expectedCdc.find(key);
            UNIT_ASSERT_C(found != expectedCdc.end(), "unexpected CDC image for key " << key.first << " other " << key.second);
            if (found->second) {
                UNIT_ASSERT_VALUES_EQUAL(image["v"].GetInteger(), *found->second);
            } else {
                UNIT_ASSERT(image["v"].IsNull());
            }
            expectedCdc.erase(found);
        }
        UNIT_ASSERT(expectedCdc.empty());
    }

    Y_UNIT_TEST_TWIN(CompiledWritesRaceWithDefaultChangesAcrossNodes, PreparedInsert) {
        auto appConfig = DefaultExprAppConfig();
        appConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(true);
        TTestFixture fixture(TKikimrSettings(appConfig).SetWithSampleTables(false)
            .SetNodeCount(2).SetUseRealThreads(false));
        auto& kikimr = fixture.Runner();
        auto& server = kikimr.GetTestServer();
        auto& runtime = *server.GetRuntime();
        runtime.SetFastSimulatedTime(false);

        fixture.Exec(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                other Int32 NOT NULL,
                v Int32 DEFAULT IF(RandomNumber(1) * 0ul = 0ul, 42, 0),
                PRIMARY KEY (k),
                INDEX idx_other GLOBAL SYNC ON (other) COVER (v)
            );
        )");
        fixture.Exec("ALTER TABLE TestTable ADD CHANGEFEED feed WITH (MODE = 'NEW_AND_OLD_IMAGES', FORMAT = 'JSON');");
        fixture.Exec("ALTER TOPIC `/Root/TestTable/feed` ADD CONSUMER test_consumer;");

        TDefaultChangeRaceSessions sessions(kikimr);
        auto [ddl, writer] = sessions.Connect();
        const auto tx = NYdb::NTable::TTxControl::BeginTx().CommitTx();

        const TString tablePath = "/Root/TestTable";
        const auto sender = runtime.AllocateEdgeActor();
        const auto shards = GetTableShards(&server, sender, tablePath);
        const auto indexShards = GetTableShards(&server, sender, "/Root/TestTable/idx_other/indexImplTable");
        UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(indexShards.size(), 1u);

        const auto shardActor = ResolveTablet(runtime, shards.front());
        size_t enqueuedChanges = 0;
        using TEnqueueRecords = NChangeExchange::TEvChangeExchange::TEvEnqueueRecords;
        auto observeCdc = runtime.AddObserver<TEnqueueRecords>([&](auto& ev) {
            if (ev->Sender == shardActor) {
                enqueuedChanges += ev->Get()->Records.size();
            }
        });

        struct TRow {
            i32 Other;
            std::optional<i32> V;

            bool operator==(const TRow&) const = default;
        };
        using TRows = std::map<i32, TRow>;
        struct TChange {
            std::optional<TRow> Old;
            TRow New;
        };
        TRows stored;
        std::map<std::pair<i32, i32>, TChange> changes;

        const auto readRows = [](const auto& result) {
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(result.GetResultSets().size(), 1u);
            TRows rows;
            TResultSetParser parser(result.GetResultSet(0));
            while (parser.TryNextRow()) {
                const auto k = parser.ColumnParser("k").GetInt32();
                const auto other = parser.ColumnParser("other").GetInt32();
                const auto value = parser.ColumnParser("v").GetOptionalInt32();
                UNIT_ASSERT_C(rows.emplace(k, TRow{other, value}).second, "duplicate row for key " << k);
            }
            return rows;
        };
        const auto checkStored = [&] {
            for (const char* query : {"SELECT k, other, v FROM TestTable ORDER BY k;",
                    "SELECT k, other, v FROM TestTable VIEW idx_other ORDER BY k;"}) {
                const auto result = runtime.WaitFuture(ddl.ExecuteQuery(query, TTxControl::NoTx()));
                UNIT_ASSERT_C(readRows(result) == stored, query << " returned " << FormatResultSetYson(result.GetResultSet(0)));
            }
            UNIT_ASSERT_VALUES_EQUAL_C(enqueuedChanges, changes.size(), "CDC records enqueued by DataShard");
        };
        const auto checkWrite = [&](const auto& result, const TRows& expectedRows) {
            const auto rows = readRows(result);
            UNIT_ASSERT_C(rows == expectedRows, "unexpected RETURNING rows: " << FormatResultSetYson(result.GetResultSet(0)));
            for (const auto& [k, row] : rows) {
                const auto old = stored.find(k);
                const auto image = old == stored.end() ? std::nullopt : std::optional<TRow>(old->second);
                UNIT_ASSERT(changes.emplace(std::make_pair(k, row.Other), TChange{image, row}).second);
                stored.insert_or_assign(k, row);
            }
            // A volatile transaction can return before DataShard enqueues its CDC records.
            runtime.WaitFor("committed CDC records", [&] { return enqueuedChanges >= changes.size(); }, TDuration::Seconds(30));
            checkStored();
        };
        const auto checkInvalidated = [&](const auto& result) {
            const auto& issues = result.GetIssues();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::ABORTED, issues.ToString());
            UNIT_ASSERT_C(HasIssue(issues, NYql::TIssuesIds::KIKIMR_QUERY_INVALIDATED), issues.ToString());
            UNIT_ASSERT_C(HasIssue(issues, NYql::TIssuesIds::KIKIMR_SCHEME_MISMATCH), issues.ToString());
            UNIT_ASSERT(result.GetResultSets().empty());
            checkStored();
        };

        const auto race = [&](const auto& executeWrite, const TString& alter) {
            const auto before = DescribeTable(&server, sender, tablePath);
            const auto& path = before.GetPathDescription().GetSelf();
            const auto version = before.GetPathDescription().GetTable().GetTableSchemaVersion();
            UNIT_ASSERT(version);

            // The write actor has materialized the rows and schema version in TEvWrite.
            // Hold both destination tablets at the pipe cache while the other node runs ALTER.
            using TWrite = NEvents::TDataEvents::TEvWrite;
            NActors::TBlockEvents<TEvPipeCache::TEvForward> blocked(runtime, [&](const auto& ev) {
                const auto& forward = *ev->Get();
                return ev->Sender.NodeId() == runtime.GetNodeId(1)
                    && (forward.TabletId == shards.front() || forward.TabletId == indexShards.front())
                    && forward.Ev->Type() == TWrite::EventType
                    && static_cast<const TWrite&>(*forward.Ev).Record.OperationsSize() > 0;
            });
            Y_DEFER { blocked.Stop().Unblock(); };
            const auto findBaseWrite = [&] {
                return std::find_if(blocked.begin(), blocked.end(), [&](const auto& ev) {
                    return ev->Get()->TabletId == shards.front();
                });
            };
            const auto timeout = TDuration::Seconds(30);
            auto write = executeWrite();
            runtime.WaitFor("compiled write to TestTable", [&] {
                return findBaseWrite() != blocked.end() || write.HasValue() || write.HasException();
            }, timeout);
            const auto base = findBaseWrite();
            UNIT_ASSERT_C(base != blocked.end(), "write completed without a physical write to TestTable");
            for (const auto& operation : static_cast<const TWrite&>(*(*base)->Get()->Ev).Record.GetOperations()) {
                UNIT_ASSERT(operation.HasPayloadIndex());
                UNIT_ASSERT_VALUES_EQUAL(operation.GetTableId().GetOwnerId(), path.GetSchemeshardId());
                UNIT_ASSERT_VALUES_EQUAL(operation.GetTableId().GetTableId(), path.GetPathId());
                UNIT_ASSERT_VALUES_EQUAL(operation.GetTableId().GetSchemaVersion(), version);
            }

            const auto result = runtime.WaitFuture(ddl.ExecuteQuery(alter, TTxControl::NoTx()), timeout);
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            const auto after = DescribeTable(&server, sender, tablePath);
            UNIT_ASSERT(after.GetPathDescription().GetTable().GetTableSchemaVersion() > version);
            UNIT_ASSERT_C(!write.HasValue() && !write.HasException(), "write finished before the held rows were delivered");
            blocked.Stop().Unblock();
            return runtime.WaitFuture(write, timeout);
        };

        const TString query = PreparedInsert ? R"(
            DECLARE $k AS Int32;
            INSERT INTO TestTable (k, other) VALUES ($k, $k * 10), ($k + 1, ($k + 1) * 10) RETURNING k, other, v;
        )" : R"(
            DECLARE $k AS Int32;
            DECLARE $phase AS Int32;
            UPSERT INTO TestTable (k, other) VALUES
                (1, 10 + $phase), (2, 20 + $phase), (3, 30 + $phase), ($k, $k * 10), ($k + 1, ($k + 1) * 10)
            RETURNING k, other, v;
        )";
        std::optional<NYdb::NTable::TDataQuery> prepared;
        const auto prepare = [&] {
            if (PreparedInsert) {
                const auto result = runtime.WaitFuture(writer.PrepareDataQuery(query));
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
                prepared = result.GetQuery();
            }
        };
        const auto execute = [&](i32 k, i32 phase) {
            NYdb::TParamsBuilder params;
            params.AddParam("$k").Int32(k).Build();
            if (prepared) {
                return prepared->Execute(tx, params.Build());
            }
            params.AddParam("$phase").Int32(phase).Build();
            return writer.ExecuteDataQuery(query, tx, params.Build());
        };
        const auto expectedRows = [&](i32 k, i32 phase, std::optional<i32> value) {
            TRows rows{{k, {k * 10, value}}, {k + 1, {(k + 1) * 10, value}}};
            if (!PreparedInsert) {
                rows.emplace(1, TRow{10 + phase, 7});
                rows.emplace(2, TRow{20 + phase, std::nullopt});
                rows.emplace(3, TRow{30 + phase, 42});
            }
            return rows;
        };

        checkWrite(runtime.WaitFuture(writer.ExecuteDataQuery(
            "INSERT INTO TestTable (k, other, v) VALUES (1, 10, 7), (2, 20, NULL) RETURNING k, other, v;", tx)),
            {{1, {10, 7}}, {2, {20, std::nullopt}}});
        checkWrite(runtime.WaitFuture(writer.ExecuteDataQuery(
            "INSERT INTO TestTable (k, other) VALUES (3, 30) RETURNING k, other, v;", tx)),
            {{3, {30, 42}}});
        prepare();
        if (PreparedInsert) {
            checkWrite(runtime.WaitFuture(execute(4, 0)), expectedRows(4, 0, 42));
        }

        const auto checkTransition = [&](const TString& alter, i32 k, i32 phase, std::optional<i32> newDefault) {
            auto result = race([&] { return execute(k, phase); }, alter);
            if (!result.IsSuccess()) {
                checkInvalidated(result);
                prepare();
                result = runtime.WaitFuture(execute(k, phase));
            }
            // The held write reaches DataShard after ALTER completes, so success requires the current default.
            checkWrite(result, expectedRows(k, phase, newDefault));
        };

        const TString defaultB = "IF(RandomNumber(1) * 0ul = 0ul, 50, 0)";
        checkTransition(TStringBuilder() << "ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT " << defaultB << ";", 6, 1, 50);
        AssertFromExpression(fixture.ColumnDesc(tablePath, "v"), defaultB);
        checkTransition("ALTER TABLE TestTable ALTER COLUMN v DROP DEFAULT;", 8, 2, std::nullopt);
        const auto column = fixture.ColumnDesc(tablePath, "v");
        UNIT_ASSERT_C(!column.HasDefaultFromExpression() && !column.HasDefaultFromLiteral(), column.ShortDebugString());

        const auto checkImage = [](const NJson::TJsonValue& image, const TRow& row) {
            UNIT_ASSERT(image.IsMap() && image.Has("other") && image.Has("v"));
            UNIT_ASSERT_VALUES_EQUAL(image.GetMap().size(), 2u);
            UNIT_ASSERT(image["other"].IsInteger());
            UNIT_ASSERT_VALUES_EQUAL(image["other"].GetInteger(), row.Other);
            if (row.V) {
                UNIT_ASSERT(image["v"].IsInteger());
                UNIT_ASSERT_VALUES_EQUAL(image["v"].GetInteger(), *row.V);
            } else {
                UNIT_ASSERT(image["v"].IsNull());
            }
        };
        const auto messages = fixture.ReadChangefeedMessages(changes.size());
        UNIT_ASSERT_VALUES_EQUAL(enqueuedChanges, changes.size());
        for (const auto& message : messages) {
            const auto& key = message["key"].GetArray();
            UNIT_ASSERT_VALUES_EQUAL(key.size(), 1u);
            UNIT_ASSERT(key.front().IsInteger());
            const auto& image = message["newImage"];
            UNIT_ASSERT(image.Has("other") && image["other"].IsInteger());
            const auto found = changes.find({static_cast<i32>(key.front().GetInteger()), static_cast<i32>(image["other"].GetInteger())});
            UNIT_ASSERT_C(found != changes.end(), "unexpected CDC image " << message);
            checkImage(image, found->second.New);
            if (found->second.Old) {
                checkImage(message["oldImage"], *found->second.Old);
            } else {
                UNIT_ASSERT(!message.Has("oldImage"));
            }
            changes.erase(found);
        }
        UNIT_ASSERT(changes.empty());
    }

    Y_UNIT_TEST(ChangefeedUsesCurrentExpressionDefault) {
        TTestFixture fixture;
        fixture.Exec(DefaultExprDDL("v Int32"));
        fixture.Exec("ALTER TABLE TestTable ADD CHANGEFEED feed WITH (MODE = 'UPDATES', FORMAT = 'JSON');");
        fixture.Exec("ALTER TOPIC `/Root/TestTable/feed` ADD CONSUMER test_consumer;");
        fixture.Exec(R"(
            ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT IF(RandomNumber(1) * 0ul = 0ul, 42, 0);
        )");
        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "v"), "IF(RandomNumber(1) * 0ul = 0ul, 42, 0)");
        fixture.Exec("UPSERT INTO TestTable (k, other) VALUES (1, 10);");
        fixture.Exec("REPLACE INTO TestTable (k, other) VALUES (2, 20);");
        fixture.Exec("ALTER TABLE TestTable ALTER COLUMN v DROP DEFAULT;");
        fixture.Exec("UPSERT INTO TestTable (k, other) VALUES (3, 30);");
        fixture.Exec("REPLACE INTO TestTable (k, other) VALUES (4, 40);");

        THashMap<i64, NJson::TJsonValue> messages;
        for (auto& message : fixture.ReadChangefeedMessages(4)) {
            const auto key = message["key"][0].GetInteger();
            UNIT_ASSERT_C(messages.emplace(key, std::move(message)).second, "duplicate CDC key " << key);
        }
        UNIT_ASSERT_VALUES_EQUAL(messages.size(), 4u);
        UNIT_ASSERT_VALUES_EQUAL(messages.at(1)["update"]["v"].GetInteger(), 42);
        UNIT_ASSERT_VALUES_EQUAL(messages.at(2)["reset"]["v"].GetInteger(), 42);
        UNIT_ASSERT(messages.at(3).Has("update"));
        UNIT_ASSERT(!messages.at(3)["update"].Has("v"));
        UNIT_ASSERT(messages.at(4)["reset"].Has("v"));
        UNIT_ASSERT(messages.at(4)["reset"]["v"].IsNull());
    }

    Y_UNIT_TEST_TWIN(SetExpressionDefaultOnReplicationSourceRejected, SchemaChanges) {
        TTestFixture fixture;
        fixture.Exec(DefaultExprDDL("v Uint64 DEFAULT 7ul"));

        auto sessionResult = fixture.Runner().GetTableClient().CreateSession().ExtractValueSync();
        UNIT_ASSERT_C(sessionResult.IsSuccess(), sessionResult.GetIssues().ToString());
        auto session = sessionResult.GetSession();
        NYdb::NTable::TChangefeedDescription changefeed("feed", NYdb::NTable::EChangefeedMode::Updates,
            NYdb::NTable::EChangefeedFormat::Json);
        changefeed.AddAttribute("__async_replication", R"({"id":"1","path":"/Root/Replication"})");
        if (SchemaChanges) {
            changefeed.WithSchemaChanges();
        }
        const auto created = session.AlterTable("/Root/TestTable",
            NYdb::NTable::TAlterTableSettings().AppendAddChangefeeds(changefeed)).ExtractValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());

        fixture.Rejects(TStringBuilder() << "ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT " << DefaultExpr << ";",
            "on replicated table");
        fixture.Check("INSERT INTO TestTable (k) VALUES (1) RETURNING v;", "[[[7u]]]");
    }

    Y_UNIT_TEST_TWIN(ReplicationChangefeedRejectsExpressionDefault, ExistingChangefeed) {
        TTestFixture fixture;
        fixture.Exec(ValueTableDDL());
        auto sessionResult = fixture.Runner().GetTableClient().CreateSession().ExtractValueSync();
        UNIT_ASSERT_C(sessionResult.IsSuccess(), sessionResult.GetIssues().ToString());
        auto session = sessionResult.GetSession();

        NYdb::NTable::TChangefeedDescription changefeed("feed", NYdb::NTable::EChangefeedMode::Updates,
            NYdb::NTable::EChangefeedFormat::Json);
        const auto addChangefeed = [&] {
            return session.AlterTable("/Root/TestTable",
                NYdb::NTable::TAlterTableSettings().AppendAddChangefeeds(changefeed)).ExtractValueSync();
        };
        if (ExistingChangefeed) {
            const auto created = addChangefeed();
            UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        }

        changefeed.AddAttribute("__async_replication", R"({"id":"1","path":"/Root/Replication"})");
        const auto rejected = addChangefeed();
        UNIT_ASSERT_VALUES_EQUAL_C(rejected.GetStatus(), EStatus::PRECONDITION_FAILED, rejected.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(rejected.GetIssues().ToString(), "replication changefeed on a table with DEFAULT expressions");

        const auto described = session.DescribeTable("/Root/TestTable").ExtractValueSync();
        UNIT_ASSERT_C(described.IsSuccess(), described.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(described.GetTableDescription().GetChangefeedDescriptions().size(), ExistingChangefeed ? 1u : 0u);
    }

    // Literal defaults retain their metadata kind when replacing an expression.
    Y_UNIT_TEST(SetLiteralDefaultOverExprColumn) {
        TTestFixture fixture;
        fixture.Exec(ValueTableDDL());

        fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");
        fixture.Exec("ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT 8ul;");
        {
            const auto col = fixture.ColumnDesc("/Root/TestTable", "v");
            UNIT_ASSERT_C(col.HasDefaultFromLiteral(), col.ShortDebugString());
        }

        fixture.Exec("INSERT INTO TestTable (k) VALUES (2);");
        fixture.Check("SELECT k, v FROM TestTable ORDER BY k;", "[[1;[42u]];[2;[8u]]]");
    }

    // DROP DEFAULT removes the persisted default. Prepared-plan invalidation is checked below.
    Y_UNIT_TEST_TWIN(DropDefaultAffectsNewWrites, ClearWithNull) {
        TTestFixture fixture;
        fixture.Exec(ValueTableDDL());

        fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");

        fixture.Exec(ClearWithNull ? "ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT NULL;"
                                   : "ALTER TABLE TestTable ALTER COLUMN v DROP DEFAULT;");
        const auto col = fixture.ColumnDesc("/Root/TestTable", "v");
        UNIT_ASSERT_C(col.GetDefaultValueCase() == NKikimrSchemeOp::TColumnDescription::DEFAULTVALUE_NOT_SET,
            col.ShortDebugString());
        const auto ddl = fixture.ShowCreateTable("/Root/TestTable");
        UNIT_ASSERT_C(ddl.find("DEFAULT") == std::string::npos, ddl);
        fixture.Exec("ALTER TABLE TestTable ALTER COLUMN v DROP DEFAULT;");

        fixture.Exec("INSERT INTO TestTable (k) VALUES (2);");
        fixture.Check("SELECT k, v FROM TestTable ORDER BY k;", "[[1;[42u]];[2;#]]");
    }

    using TCreateTableRpc = NGRpcService::TGrpcRequestOperationCall<Ydb::Table::CreateTableRequest, Ydb::Table::CreateTableResponse>;
    using TAlterTableRpc = NGRpcService::TGrpcRequestOperationCall<Ydb::Table::AlterTableRequest, Ydb::Table::AlterTableResponse>;
    using TDescribeTableRpc = NGRpcService::TGrpcRequestOperationCall<Ydb::Table::DescribeTableRequest, Ydb::Table::DescribeTableResponse>;
    using TValidationRequest = NPrivateEvents::TEvValidateColumnExpressionsRequest;
    using TValidationResponse = NPrivateEvents::TEvValidateColumnExpressionsResponse;
    using TTableProposals = TVector<NKikimrSchemeOp::TModifyScheme>;
    using Ydb::StatusIds;
    constexpr auto TableRpcWait = TDuration::Seconds(30);

    class TTableRpcFixture : public TTestFixture {
    public:
        TTableRpcFixture()
            : TTestFixture(Settings())
        {}

        NActors::TTestActorRuntime& Runtime() {
            return *Runner().GetTestServer().GetRuntime();
        }

    private:
        static TKikimrSettings Settings() {
            auto config = DefaultExprAppConfig(TFixtureOptions{.GeneratedStored = true});
            config.MutableFeatureFlags()->SetEnableGeneratedVirtual(true);
            config.MutableFeatureFlags()->SetEnableAddColumnGeneratedVirtual(true);
            return TKikimrSettings(config).SetWithSampleTables(false).SetUseRealThreads(false);
        }
    };

    template <class TRpc>
    auto StartTableRpc(NActors::TTestActorRuntime& runtime, typename TRpc::TRequest request) {
        return NRpcService::DoLocalRpc<TRpc>(std::move(request), "/Root", Nothing(), runtime.GetActorSystem(0));
    }

    template <class TEvent, class TResponse>
    typename TEvent::TPtr& WaitForRpcEvent(NActors::TTestActorRuntime& runtime, const TString& description,
        TBlockEvents<TEvent>& events, const NThreading::TFuture<TResponse>& future)
    {
        runtime.WaitFor(description, [&] { return !events.empty() || future.HasValue(); }, TableRpcWait);
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 1u);
        UNIT_ASSERT(!future.HasValue());
        return events.front();
    }

    void SetOptionalUint64Column(Ydb::Table::ColumnMeta& column, TStringBuf name) {
        column.set_name(name);
        column.mutable_type()->mutable_optional_type()->mutable_item()->set_type_id(Ydb::Type::UINT64);
    }

    Ydb::Table::CreateTableRequest MakeRpcCreateTable(const TString& name) {
        Ydb::Table::CreateTableRequest request;
        request.set_path("/Root/" + name);

        auto& key = *request.add_columns();
        key.set_name("k");
        key.mutable_type()->set_type_id(Ydb::Type::UINT64);
        request.add_primary_key("k");
        return request;
    }

    Ydb::Table::AlterTableRequest MakeRpcAlterTable(const TString& name) {
        Ydb::Table::AlterTableRequest request;
        request.set_path("/Root/" + name);
        return request;
    }

    Ydb::Table::ColumnMeta& AddRpcAlterColumn(Ydb::Table::AlterTableRequest& request, TStringBuf name) {
        auto& column = *request.add_alter_columns();
        column.set_name(name);
        return column;
    }

    void AddRpcDefaultColumn(Ydb::Table::CreateTableRequest& request, TStringBuf name, TStringBuf sql) {
        auto& column = *request.add_columns();
        SetOptionalUint64Column(column, name);
        column.mutable_default_from_expression()->set_expression(sql);
    }

    void SetRpcGenerated(Ydb::Table::ColumnMeta& column, TStringBuf name, TStringBuf sql,
        Ydb::Table::GeneratedExpression::Mode mode = Ydb::Table::GeneratedExpression::MODE_VIRTUAL)
    {
        SetOptionalUint64Column(column, name);
        auto& expression = *column.mutable_generated_from_expression();
        expression.set_expression(sql);
        expression.set_mode(mode);
    }

    Ydb::Table::CreateTableRequest MakeRpcTableWithExpressions(const TString& name, TStringBuf generatedSql = "v + 1ul") {
        auto request = MakeRpcCreateTable(name);
        AddRpcDefaultColumn(request, "v", DefaultExpr);
        SetRpcGenerated(*request.add_columns(), "g", generatedSql);
        return request;
    }

    void AddRpcIndexByValue(Ydb::Table::CreateTableRequest& request) {
        auto& index = *request.add_indexes();
        index.set_name("ByValue");
        index.add_index_columns("v");
        index.mutable_global_index();
    }

    template <class TColumns>
    const auto& FindSchemeColumn(const TColumns& columns, TStringBuf name) {
        const auto* column = FindIfPtr(columns, [name](const auto& column) { return column.GetName() == name; });
        UNIT_ASSERT_C(column, "Missing column " << name);
        return *column;
    }

    void CheckRpcStatus(const Ydb::Operations::Operation& operation, StatusIds::StatusCode expected) {
        UNIT_ASSERT_VALUES_EQUAL_C(operation.status(), expected, operation.DebugString());
    }

    Ydb::Table::DescribeTableResult DescribeThroughTableRpc(NActors::TTestActorRuntime& runtime, const TString& name,
        StatusIds::StatusCode expected = StatusIds::SUCCESS)
    {
        Ydb::Table::DescribeTableRequest request;
        request.set_path("/Root/" + name);
        const auto operation = runtime.WaitFuture(StartTableRpc<TDescribeTableRpc>(runtime, std::move(request)), TableRpcWait).operation();
        CheckRpcStatus(operation, expected);

        Ydb::Table::DescribeTableResult result;
        if (expected == StatusIds::SUCCESS) {
            UNIT_ASSERT(operation.result().UnpackTo(&result));
        }
        return result;
    }

    auto ObserveTableProposals(NActors::TTestActorRuntime& runtime, const TString& name, TTableProposals& proposals) {
        return runtime.AddObserver<TEvTxUserProxy::TEvProposeTransaction>([&proposals, name](const auto& ev) {
            const auto& scheme = ev->Get()->Record.GetTransaction().GetModifyScheme();
            if (scheme.GetWorkingDir() != "/Root") {
                return;
            }

            TStringBuf table;
            switch (scheme.GetOperationType()) {
                case NKikimrSchemeOp::ESchemeOpCreateTable:
                    table = scheme.GetCreateTable().GetName();
                    break;
                case NKikimrSchemeOp::ESchemeOpCreateIndexedTable:
                    table = scheme.GetCreateIndexedTable().GetTableDescription().GetName();
                    break;
                case NKikimrSchemeOp::ESchemeOpAlterTable:
                    table = scheme.GetAlterTable().GetName();
                    break;
                default:
                    return;
            }
            if (table == name) {
                proposals.push_back(scheme);
            }
        });
    }

    template <class TRpc>
    Ydb::Operations::Operation RunTableRpcWithoutValidation(NActors::TTestActorRuntime& runtime, typename TRpc::TRequest request) {
        TBlockEvents<TValidationRequest> requests(runtime);
        Y_DEFER { requests.Stop().Unblock(); };

        auto future = StartTableRpc<TRpc>(runtime, std::move(request));
        runtime.WaitFor("table RPC without expression validation", [&] { return future.HasValue() || !requests.empty(); }, TableRpcWait);
        UNIT_ASSERT(requests.empty());
        return runtime.WaitFuture(future, TableRpcWait).operation();
    }

    template <class TRpc>
    void RunOrdinaryTableRpc(NActors::TTestActorRuntime& runtime, typename TRpc::TRequest request) {
        size_t preparedCount = 0;
        auto prepared = runtime.AddObserver<NGRpcService::TEvTableExpressionsPrepared>([&](const auto&) { ++preparedCount; });

        size_t navigates = 0;
        const auto path = SplitPath(request.path());
        auto observer = runtime.AddObserver<TEvTxProxySchemeCache::TEvNavigateKeySet>([&](const auto& ev) {
            for (const auto& entry : ev->Get()->Request->ResultSet) {
                if (entry.Path == path && entry.Operation == NSchemeCache::TSchemeCacheNavigate::OpTable
                    && entry.SyncVersion && entry.Access == NACLib::AlterSchema) {
                    ++navigates;
                }
            }
        });

        const auto operation = RunTableRpcWithoutValidation<TRpc>(runtime, std::move(request));
        UNIT_ASSERT_VALUES_EQUAL(preparedCount, 0u);
        UNIT_ASSERT_VALUES_EQUAL(navigates, 0u);
        CheckRpcStatus(operation, StatusIds::SUCCESS);
    }

    struct TTableRpcValidation {
        Ydb::Operations::Operation Operation;
        NKikimrKqp::TColumnExpressionValidationInput Input;
        NKikimrKqp::TEvValidateColumnExpressionsResponse Result;
    };

    template <class TRpc>
    TTableRpcValidation RunTableRpcWithValidation(NActors::TTestActorRuntime& runtime, typename TRpc::TRequest request,
        const TTableProposals& proposals, const std::function<void(const TTableRpcValidation&)>& beforeReply = {})
    {
        TBlockEvents<TValidationRequest> requests(runtime);
        Y_DEFER { requests.Stop().Unblock(); };
        const auto proposalCount = proposals.size();
        auto future = StartTableRpc<TRpc>(runtime, std::move(request));
        const auto& validationRequest = WaitForRpcEvent(runtime, "table RPC validation request", requests, future);
        UNIT_ASSERT_VALUES_EQUAL(proposals.size(), proposalCount);

        TTableRpcValidation validation;
        validation.Input = validationRequest->Get()->Record.GetInput();
        const auto preparation = validationRequest->Sender;
        const auto cookie = validationRequest->Cookie;
        TBlockEvents<TValidationResponse> responses(runtime, [preparation, cookie](const auto& ev) {
            return ev->GetRecipientRewrite() == preparation && ev->Cookie == cookie;
        });
        Y_DEFER { responses.Stop().Unblock(); };

        requests.Stop().Unblock();
        const auto& validationResponse = WaitForRpcEvent(runtime, "table RPC validation response", responses, future);
        UNIT_ASSERT_VALUES_EQUAL(proposals.size(), proposalCount);
        validation.Result = validationResponse->Get()->Record;
        if (beforeReply) {
            beforeReply(validation);
        }

        responses.Stop().Unblock();
        validation.Operation = runtime.WaitFuture(future, TableRpcWait).operation();
        return validation;
    }

    void CheckTableRpcIssue(const Ydb::Operations::Operation& operation, TStringBuf expected) {
        UNIT_ASSERT_C(AnyOf(operation.issues(), [expected](const auto& issue) {
            return TStringBuf(issue.message()).Contains(expected);
        }), "Expected issue " << expected << ", got " << operation.DebugString());
    }

    void CheckAlterVersionGuard(const NKikimrSchemeOp::TModifyScheme& operation) {
        const auto& alter = operation.GetAlterTable();
        UNIT_ASSERT(alter.HasPathId());
        UNIT_ASSERT_VALUES_EQUAL(operation.ApplyIfSize(), 1u);

        const auto& guard = operation.GetApplyIf(0);
        UNIT_ASSERT(!guard.HasSubDomainKey());
        UNIT_ASSERT(guard.GetCheckEntityVersion());
        UNIT_ASSERT_GT(guard.GetPathVersion(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(guard.GetPathId(), alter.GetPathId().GetLocalId());
    }

    enum class EColumnNullability {
        Nullable,
        NotNull,
    };

    void CheckDefaultValidationTarget(const TTableRpcValidation& validation, EColumnNullability nullability) {
        const auto& input = validation.Input;
        UNIT_ASSERT_VALUES_EQUAL(input.ArbitraryDefaultsSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(input.GeneratedSize(), 0u);
        const auto& target = input.GetArbitraryDefaults(0);
        UNIT_ASSERT_VALUES_EQUAL(target.GetName(), "v");
        UNIT_ASSERT_VALUES_EQUAL_C(target.GetNotNull(), nullability == EColumnNullability::NotNull, target.DebugString());
    }

    Ydb::Table::CreateTableRequest MakeRpcTableWithLiteralDefault(const TString& name) {
        auto request = MakeRpcCreateTable(name);
        auto& value = *request.add_columns();
        SetOptionalUint64Column(value, "v");
        auto& literal = *value.mutable_from_literal();
        literal.mutable_type()->set_type_id(Ydb::Type::UINT64);
        literal.mutable_value()->set_uint64_value(5);
        return request;
    }

    Ydb::Table::CreateTableRequest MakeRpcIndexedSequenceTable(const TString& name) {
        auto request = MakeRpcCreateTable(name);
        SetOptionalUint64Column(*request.add_columns(), "v");
        request.mutable_columns(0)->mutable_from_sequence()->set_name("seq");
        AddRpcIndexByValue(request);
        return request;
    }

    Y_UNIT_TEST(TableExpressionCheckPreservesAttributeProposal) {
        TEvTxUserProxy::TEvProposeTransaction proposal;
        auto& scheme = *proposal.Record.MutableTransaction()->MutableModifyScheme();
        scheme.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterUserAttributes);
        auto& attributes = *scheme.MutableAlterUserAttributes();
        attributes.SetPathName("/Root/T");
        auto& attribute = *attributes.AddUserAttributes();
        attribute.SetKey("label");
        attribute.SetValue("value");

        const auto original = proposal.Record.SerializeAsString();
        UNIT_ASSERT(!NGRpcService::TableProposalHasExpressions(proposal));
        UNIT_ASSERT_VALUES_EQUAL(proposal.Record.SerializeAsString(), original);
    }

    Y_UNIT_TEST(PlainCreateTableRpcSkipsExpressionValidation) {
        TTableRpcFixture fixture;
        auto& runtime = fixture.Runtime();
        TTableProposals proposals;
        auto observer = ObserveTableProposals(runtime, "RpcPlain", proposals);

        RunOrdinaryTableRpc<TCreateTableRpc>(runtime, MakeRpcTableWithLiteralDefault("RpcPlain"));

        UNIT_ASSERT_VALUES_EQUAL(proposals.size(), 1u);
        const auto& proposal = proposals.front();
        UNIT_ASSERT(proposal.GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateTable);
        UNIT_ASSERT_VALUES_EQUAL(proposal.ApplyIfSize(), 0u);
        UNIT_ASSERT(proposal.HasCreateIndexedTable());
        UNIT_ASSERT(!proposal.GetCreateIndexedTable().HasTableDescription());
        UNIT_ASSERT_VALUES_EQUAL(proposal.GetCreateTable().ColumnsSize(), 2u);
        UNIT_ASSERT(fixture.ColumnDesc("/Root/RpcPlain", "v").HasDefaultFromLiteral());
    }

    Y_UNIT_TEST(IndexedCreateTableRpcSkipsExpressionValidation) {
        TTableRpcFixture fixture;
        auto& runtime = fixture.Runtime();
        TTableProposals proposals;
        auto observer = ObserveTableProposals(runtime, "RpcIndexed", proposals);

        RunOrdinaryTableRpc<TCreateTableRpc>(runtime, MakeRpcIndexedSequenceTable("RpcIndexed"));

        UNIT_ASSERT_VALUES_EQUAL(proposals.size(), 1u);
        const auto& proposal = proposals.front();
        UNIT_ASSERT(proposal.GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateIndexedTable);
        UNIT_ASSERT_VALUES_EQUAL(proposal.ApplyIfSize(), 0u);
        const auto& indexed = proposal.GetCreateIndexedTable();
        UNIT_ASSERT_VALUES_EQUAL(indexed.IndexDescriptionSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(indexed.SequenceDescriptionSize(), 1u);
        UNIT_ASSERT(fixture.ColumnDesc("/Root/RpcIndexed", "k").HasDefaultFromSequence());
    }

    Y_UNIT_TEST(OrdinaryAlterTableRpcSkipsExpressionValidation) {
        TTableRpcFixture fixture;
        auto& runtime = fixture.Runtime();
        RunOrdinaryTableRpc<TCreateTableRpc>(runtime, MakeRpcTableWithLiteralDefault("RpcPlain"));
        TTableProposals proposals;
        auto observer = ObserveTableProposals(runtime, "RpcPlain", proposals);

        auto add = MakeRpcAlterTable("RpcPlain");
        SetOptionalUint64Column(*add.add_add_columns(), "extra");
        RunOrdinaryTableRpc<TAlterTableRpc>(runtime, std::move(add));
        UNIT_ASSERT_VALUES_EQUAL(proposals.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(proposals.back().GetAlterTable().GetColumns(0).GetName(), "extra");

        auto drop = MakeRpcAlterTable("RpcPlain");
        drop.add_drop_columns("extra");
        RunOrdinaryTableRpc<TAlterTableRpc>(runtime, std::move(drop));
        UNIT_ASSERT_VALUES_EQUAL(proposals.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(proposals.back().GetAlterTable().GetDropColumns(0).GetName(), "extra");

        auto settings = MakeRpcAlterTable("RpcPlain");
        settings.mutable_alter_partitioning_settings()->set_min_partitions_count(1);
        RunOrdinaryTableRpc<TAlterTableRpc>(runtime, std::move(settings));
        UNIT_ASSERT_VALUES_EQUAL(proposals.size(), 3u);
        UNIT_ASSERT(proposals.back().GetAlterTable().HasPartitionConfig());
        UNIT_ASSERT_VALUES_EQUAL(proposals.back().GetAlterTable().ColumnsSize(), 0u);
        for (const auto& proposal : proposals) {
            UNIT_ASSERT_VALUES_EQUAL(proposal.ApplyIfSize(), 0u);
        }
    }

    Y_UNIT_TEST(SequenceDefaultAlterTableRpcSkipsExpressionValidation) {
        TTableRpcFixture fixture;
        auto& runtime = fixture.Runtime();
        RunOrdinaryTableRpc<TCreateTableRpc>(runtime, MakeRpcTableWithLiteralDefault("RpcPlain"));
        RunOrdinaryTableRpc<TCreateTableRpc>(runtime, MakeRpcIndexedSequenceTable("RpcIndexed"));
        TTableProposals proposals;
        auto observer = ObserveTableProposals(runtime, "RpcPlain", proposals);

        const TString absolutePath = "/Root/RpcIndexed/seq";
        size_t expectedProposals = 0;
        for (const TString& sequence : {TString("RpcIndexed/seq"), absolutePath}) {
            auto request = MakeRpcAlterTable("RpcPlain");
            AddRpcAlterColumn(request, "v").mutable_from_sequence()->set_name(sequence);
            RunOrdinaryTableRpc<TAlterTableRpc>(runtime, std::move(request));

            ++expectedProposals;
            UNIT_ASSERT_VALUES_EQUAL(proposals.size(), expectedProposals);
            const auto& proposal = proposals.back();
            UNIT_ASSERT(proposal.GetOperationType() == NKikimrSchemeOp::ESchemeOpAlterTable);
            UNIT_ASSERT_VALUES_EQUAL(proposal.GetAlterTable().GetColumns(0).GetDefaultFromSequence(), absolutePath);
            UNIT_ASSERT_VALUES_EQUAL(fixture.ColumnDesc("/Root/RpcPlain", "v").GetDefaultFromSequence(), absolutePath);
        }

        fixture.Exec("INSERT INTO RpcPlain (k) VALUES (10ul);");
        fixture.Check("SELECT k, v FROM RpcPlain;", "[[10u;[1u]]]");
    }

    Y_UNIT_TEST(UnrelatedAlterTableRpcSkipsExpressionValidation) {
        TTableRpcFixture fixture;
        fixture.Exec("CREATE TABLE RpcGenerated (k Uint64 NOT NULL, v Uint64 GENERATED ALWAYS AS (k + 1ul) VIRTUAL, PRIMARY KEY (k));");
        auto& runtime = fixture.Runtime();
        TTableProposals proposals;
        auto observer = ObserveTableProposals(runtime, "RpcGenerated", proposals);

        auto unrelated = MakeRpcAlterTable("RpcGenerated");
        SetOptionalUint64Column(*unrelated.add_add_columns(), "other");
        RunOrdinaryTableRpc<TAlterTableRpc>(runtime, std::move(unrelated));

        UNIT_ASSERT_VALUES_EQUAL(proposals.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(proposals.front().ApplyIfSize(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(proposals.front().GetAlterTable().GetColumns(0).GetName(), "other");
        UNIT_ASSERT(fixture.ColumnDesc("/Root/RpcGenerated", "v").HasDefaultFromExpression());

        auto attributes = MakeRpcAlterTable("RpcGenerated");
        (*attributes.mutable_alter_attributes())["label"] = "value";
        RunOrdinaryTableRpc<TAlterTableRpc>(runtime, std::move(attributes));
        const auto described = DescribeThroughTableRpc(runtime, "RpcGenerated");
        UNIT_ASSERT_VALUES_EQUAL(described.attributes().at("label"), "value");
    }

    Y_UNIT_TEST(CreateExpressionColumnRpc) {
        TTableRpcFixture fixture;
        auto& runtime = fixture.Runtime();
        using TGenerated = Ydb::Table::GeneratedExpression;

        struct TCase {
            TString Table;
            std::optional<TGenerated::Mode> GeneratedMode;
            TString Expression;
            TStringBuf Dependency;
            TStringBuf Rows;
            bool SerialKey = false;
            TStringBuf Rejection = {};
        };
        const TCase cases[] = {
            {"RpcDefault", std::nullopt, DefaultExpr, "", "[[1u;[42u]]]"},
            {"RpcStored", TGenerated::MODE_STORED, "a + 1ul", "a", "[[1u;[11u]]]"},
            {"RpcVirtual", TGenerated::MODE_VIRTUAL, "a + 1ul", "a", "[[1u;[11u]]]"},
            {"RpcStoredOnSerial", TGenerated::MODE_STORED, "k + 1ul", "k", "", true,
                "STORED generated column 'g' cannot depend on Serial column 'k'"},
            {"RpcVirtualOnSerial", TGenerated::MODE_VIRTUAL, "k + 1ul", "k", "[[1u;[2u]]]", true},
            {"RpcStoredWithSerial", TGenerated::MODE_STORED, "a + 1ul", "a", "[[1u;[11u]]]", true},
        };

        for (const auto& test : cases) {
            TTableProposals proposals;
            auto observer = ObserveTableProposals(runtime, test.Table, proposals);
            auto request = MakeRpcCreateTable(test.Table);
            SetOptionalUint64Column(*request.add_columns(), "a");
            if (test.SerialKey) {
                request.mutable_columns(0)->mutable_from_sequence()->set_name("seq");
            }
            if (test.GeneratedMode) {
                SetRpcGenerated(*request.add_columns(), "g", test.Expression, *test.GeneratedMode);
            } else {
                AddRpcDefaultColumn(request, "g", test.Expression);
            }

            const auto validation = RunTableRpcWithValidation<TCreateTableRpc>(runtime, std::move(request), proposals);

            UNIT_ASSERT_VALUES_EQUAL_C(validation.Result.GetStatus(), StatusIds::SUCCESS, validation.Result.DebugString());
            const bool isDefault = !test.GeneratedMode;
            const auto& input = validation.Input;
            UNIT_ASSERT_VALUES_EQUAL(input.ArbitraryDefaultsSize(), isDefault ? 1u : 0u);
            UNIT_ASSERT_VALUES_EQUAL(input.GeneratedSize(), isDefault ? 0u : 1u);
            const auto& target = isDefault ? input.GetArbitraryDefaults(0) : input.GetGenerated(0);
            UNIT_ASSERT_VALUES_EQUAL(target.GetName(), "g");
            UNIT_ASSERT_VALUES_EQUAL(target.GetType(), "Uint64");
            UNIT_ASSERT(!target.GetNotNull());
            if (test.GeneratedMode) {
                UNIT_ASSERT_VALUES_EQUAL(input.ContextColumnsSize(), 2u);
                UNIT_ASSERT(FindSchemeColumn(input.GetContextColumns(), "k").GetNotNull());
            }

            if (!test.Rejection.empty()) {
                CheckRpcStatus(validation.Operation, StatusIds::BAD_REQUEST);
                CheckTableRpcIssue(validation.Operation, test.Rejection);
                UNIT_ASSERT(proposals.empty());
                DescribeThroughTableRpc(runtime, test.Table, StatusIds::SCHEME_ERROR);
                continue;
            }

            CheckRpcStatus(validation.Operation, StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(proposals.size(), 1u);
            const auto& proposal = proposals.front();
            const auto& schema = test.SerialKey ? proposal.GetCreateIndexedTable().GetTableDescription() : proposal.GetCreateTable();
            const auto& accepted = FindSchemeColumn(schema.GetColumns(), "g").GetDefaultFromExpression();
            UNIT_ASSERT_VALUES_EQUAL(accepted.GetExprText(), test.Expression);
            UNIT_ASSERT_VALUES_EQUAL(accepted.GetWritable(), isDefault);
            UNIT_ASSERT_VALUES_EQUAL(accepted.GetStored(), isDefault || test.GeneratedMode == TGenerated::MODE_STORED);
            UNIT_ASSERT_VALUES_EQUAL(accepted.DependencyColumnNamesSize(), test.Dependency.empty() ? 0u : 1u);
            if (!test.Dependency.empty()) {
                UNIT_ASSERT_VALUES_EQUAL(accepted.GetDependencyColumnNames(0), test.Dependency);
            }

            const auto values = test.SerialKey ? " (a) VALUES (10ul);" : " (k, a) VALUES (1ul, 10ul);";
            fixture.Exec(TStringBuilder() << "INSERT INTO " << test.Table << values);
            fixture.Check(TStringBuilder() << "SELECT k, g FROM " << test.Table << ";", TString(test.Rows));
        }
    }

    Y_UNIT_TEST(AddVirtualGeneratedColumnRpc) {
        TTableRpcFixture fixture;
        fixture.Exec("CREATE TABLE RpcVirtual (k Uint64 NOT NULL, v Uint64, PRIMARY KEY (k));");
        fixture.Exec("INSERT INTO RpcVirtual (k, v) VALUES (1ul, 10ul);");
        auto& runtime = fixture.Runtime();
        TTableProposals proposals;
        auto observer = ObserveTableProposals(runtime, "RpcVirtual", proposals);

        auto add = MakeRpcAlterTable("RpcVirtual");
        auto& generated = *add.add_add_columns();
        SetOptionalUint64Column(generated, "g");
        generated.mutable_generated_from_expression()->set_expression("v + 1ul");

        const auto rpc = RunTableRpcWithValidation<TAlterTableRpc>(runtime, std::move(add), proposals);

        CheckRpcStatus(rpc.Operation, StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(rpc.Input.ArbitraryDefaultsSize(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(rpc.Input.GeneratedSize(), 1u);
        const auto& target = rpc.Input.GetGenerated(0);
        UNIT_ASSERT_VALUES_EQUAL(target.GetName(), "g");
        UNIT_ASSERT(!target.GetDefaultFromExpression().GetStored());
        UNIT_ASSERT_VALUES_EQUAL(rpc.Input.ContextColumnsSize(), 2u);
        UNIT_ASSERT(FindSchemeColumn(rpc.Input.GetContextColumns(), "k").GetNotNull());
        UNIT_ASSERT(!FindSchemeColumn(rpc.Input.GetContextColumns(), "v").GetNotNull());
        UNIT_ASSERT_VALUES_EQUAL(proposals.size(), 1u);
        CheckAlterVersionGuard(proposals.front());
        const auto& applied = proposals.front().GetAlterTable().GetColumns(0).GetDefaultFromExpression();
        UNIT_ASSERT_VALUES_EQUAL(applied.GetDependencyColumnNames(0), "v");

        fixture.Exec("INSERT INTO RpcVirtual (k, v) VALUES (2ul, 20ul);");
        fixture.Check("SELECT k, v, g FROM RpcVirtual ORDER BY k;", "[[1u;[10u];[11u]];[2u;[20u];[21u]]]");

        auto invalid = MakeRpcAlterTable("RpcVirtual");
        SetRpcGenerated(*invalid.add_add_columns(), "bad", "g + 1ul");
        const auto failed = RunTableRpcWithValidation<TAlterTableRpc>(runtime, std::move(invalid), proposals);
        CheckRpcStatus(failed.Operation, StatusIds::BAD_REQUEST);
        const auto& context = FindSchemeColumn(failed.Input.GetContextColumns(), "g");
        UNIT_ASSERT(context.HasDefaultFromExpression());
        UNIT_ASSERT(!context.GetDefaultFromExpression().GetWritable());
        const auto* issue = FindIfPtr(failed.Operation.issues(), [](const auto& issue) {
            return issue.message() == "Validating generated column bad";
        });
        UNIT_ASSERT_C(issue && issue->issues_size() == 1, failed.Operation.DebugString());
        UNIT_ASSERT_STRING_CONTAINS(issue->issues(0).message(), "references another generated column: g");
        UNIT_ASSERT_VALUES_EQUAL(proposals.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(DescribeThroughTableRpc(runtime, "RpcVirtual").columns_size(), 3);
    }

    Y_UNIT_TEST(SetDefaultExpressionRpc) {
        TTableRpcFixture fixture;
        fixture.Exec("CREATE TABLE RpcDefault (k Uint64 NOT NULL, v Uint64 NOT NULL, PRIMARY KEY (k));");
        fixture.Exec("INSERT INTO RpcDefault (k, v) VALUES (1ul, 7ul);");
        auto& runtime = fixture.Runtime();
        TTableProposals proposals;
        auto observer = ObserveTableProposals(runtime, "RpcDefault", proposals);

        const auto setDefault = [&](TStringBuf expression) {
            auto request = MakeRpcAlterTable("RpcDefault");
            AddRpcAlterColumn(request, "v").mutable_default_from_expression()->set_expression(expression);
            auto validation = RunTableRpcWithValidation<TAlterTableRpc>(runtime, std::move(request), proposals);
            CheckDefaultValidationTarget(validation, EColumnNullability::NotNull);
            UNIT_ASSERT_VALUES_EQUAL(validation.Input.ContextColumnsSize(), 0u);
            return validation.Operation;
        };

        const auto set = setDefault(DefaultExpr);
        CheckRpcStatus(set, StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(proposals.size(), 1u);
        CheckAlterVersionGuard(proposals.back());
        fixture.Exec("INSERT INTO RpcDefault (k) VALUES (2ul);");

        constexpr TStringBuf replacement = "RandomNumber(1) * 0ul + 50ul";
        const auto replaced = setDefault(replacement);
        CheckRpcStatus(replaced, StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(proposals.size(), 2u);
        CheckAlterVersionGuard(proposals.back());
        fixture.Exec("INSERT INTO RpcDefault (k) VALUES (3ul);");

        for (TStringBuf invalid : {"CAST('text' AS String)", "IF(RandomNumber(1) = 0ul, NULL, 1ul)"}) {
            const auto operation = setDefault(invalid);
            UNIT_ASSERT_VALUES_EQUAL_C(operation.status(), StatusIds::BAD_REQUEST, operation.DebugString());
            UNIT_ASSERT_VALUES_EQUAL(proposals.size(), 2u);
            AssertFromExpression(fixture.ColumnDesc("/Root/RpcDefault", "v"), TString(replacement));
        }
        fixture.Exec("INSERT INTO RpcDefault (k) VALUES (4ul);");
        fixture.Check("SELECT k, v FROM RpcDefault ORDER BY k;", "[[1u;7u];[2u;42u];[3u;50u];[4u;50u]]");
    }

    Y_UNIT_TEST(UnsupportedExpressionAlterRpc) {
        TTableRpcFixture fixture;
        fixture.Exec(
            "CREATE TABLE RpcRestricted (k Uint64 NOT NULL, v Uint64, g Uint64 GENERATED ALWAYS AS (v + 1ul) VIRTUAL, PRIMARY KEY (k));");
        auto& runtime = fixture.Runtime();
        const auto original = DescribeThroughTableRpc(runtime, "RpcRestricted").columns();
        TTableProposals proposals;
        auto observer = ObserveTableProposals(runtime, "RpcRestricted", proposals);

        size_t expectedProposals = 0;
        const auto checkRejection = [&](const Ydb::Operations::Operation& operation, TStringBuf diagnostic) {
            CheckRpcStatus(operation, StatusIds::BAD_REQUEST);
            CheckTableRpcIssue(operation, diagnostic);
            ++expectedProposals;
            UNIT_ASSERT_VALUES_EQUAL(proposals.size(), expectedProposals);

            const auto columns = DescribeThroughTableRpc(runtime, "RpcRestricted").columns();
            UNIT_ASSERT_VALUES_EQUAL(columns.size(), original.size());
            for (int i = 0; i < columns.size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL(columns[i].SerializeAsString(), original[i].SerializeAsString());
            }
        };
        const auto rejectAfterValidation = [&](Ydb::Table::AlterTableRequest request, TStringBuf diagnostic) {
            const auto validation = RunTableRpcWithValidation<TAlterTableRpc>(runtime, std::move(request), proposals);
            UNIT_ASSERT_VALUES_EQUAL_C(validation.Result.GetStatus(), StatusIds::SUCCESS, validation.Result.DebugString());
            checkRejection(validation.Operation, diagnostic);
        };

        auto addDefault = MakeRpcAlterTable("RpcRestricted");
        auto& added = *addDefault.add_add_columns();
        SetOptionalUint64Column(added, "added");
        added.mutable_default_from_expression()->set_expression(DefaultExpr);
        rejectAfterValidation(std::move(addDefault), "Adding a column with a DEFAULT expression is not supported");

        auto addStored = MakeRpcAlterTable("RpcRestricted");
        SetRpcGenerated(*addStored.add_add_columns(), "added", "v + 1ul", Ydb::Table::GeneratedExpression::MODE_STORED);
        rejectAfterValidation(std::move(addStored), "Adding STORED GENERATED columns is not supported");

        auto convert = MakeRpcAlterTable("RpcRestricted");
        auto& converted = *convert.add_alter_columns();
        SetRpcGenerated(converted, "v", "k + 1ul");
        converted.clear_type();
        rejectAfterValidation(std::move(convert), "Cannot add a generated (GENERATED ALWAYS AS) expression to the existing column 'v'");

        auto set = MakeRpcAlterTable("RpcRestricted");
        AddRpcAlterColumn(set, "g").mutable_default_from_expression()->set_expression(DefaultExpr);
        rejectAfterValidation(std::move(set), "Cannot alter the DEFAULT of generated column 'g'");

        auto drop = MakeRpcAlterTable("RpcRestricted");
        AddRpcAlterColumn(drop, "g").set_empty_default(NProtoBuf::NULL_VALUE);
        const auto dropped = RunTableRpcWithoutValidation<TAlterTableRpc>(runtime, std::move(drop));
        checkRejection(dropped, "Cannot alter the DEFAULT of generated column 'g'");
    }

    Y_UNIT_TEST(CreateIndexedTableWithExpressionsRpc) {
        TTableRpcFixture fixture;
        auto& runtime = fixture.Runtime();
        TTableProposals proposals;
        auto observer = ObserveTableProposals(runtime, "RpcIndexed", proposals);
        auto request = MakeRpcTableWithExpressions("RpcIndexed");
        AddRpcIndexByValue(request);

        const auto rpc = RunTableRpcWithValidation<TCreateTableRpc>(runtime, std::move(request), proposals);

        CheckRpcStatus(rpc.Operation, StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(rpc.Input.ArbitraryDefaultsSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(rpc.Input.GetArbitraryDefaults(0).GetName(), "v");
        UNIT_ASSERT_VALUES_EQUAL(rpc.Input.GeneratedSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(rpc.Input.GetGenerated(0).GetName(), "g");
        UNIT_ASSERT_VALUES_EQUAL(rpc.Input.ContextColumnsSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(rpc.Input.GetContextColumns(0).GetName(), "k");
        UNIT_ASSERT_VALUES_EQUAL(proposals.size(), 1u);
        const auto& proposal = proposals.front();
        UNIT_ASSERT(proposal.GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateIndexedTable);
        UNIT_ASSERT(!proposal.HasCreateTable());
        UNIT_ASSERT_VALUES_EQUAL(proposal.GetCreateIndexedTable().IndexDescriptionSize(), 1u);
        const auto& schema = proposal.GetCreateIndexedTable().GetTableDescription();
        UNIT_ASSERT_VALUES_EQUAL(FindSchemeColumn(schema.GetColumns(), "g").GetDefaultFromExpression().GetDependencyColumnNames(0), "v");

        fixture.Exec("INSERT INTO RpcIndexed (k) VALUES (1ul);");
        fixture.Check("SELECT k, v, g FROM RpcIndexed WHERE v = 42ul;", "[[1u;[42u];[43u]]]");
    }

    Y_UNIT_TEST(DescribeGeneratedColumnsRpc) {
        TTableRpcFixture fixture;
        auto& runtime = fixture.Runtime();
        TTableProposals proposals;
        auto observer = ObserveTableProposals(runtime, "RpcDescribe", proposals);
        auto create = MakeRpcCreateTable("RpcDescribe");
        create.mutable_columns(0)->mutable_from_sequence()->set_name("seq");
        AddRpcDefaultColumn(create, "v", DefaultExpr);
        SetOptionalUint64Column(*create.add_columns(), "plain");
        SetRpcGenerated(*create.add_columns(), "s", "v + 1ul", Ydb::Table::GeneratedExpression::MODE_STORED);
        auto& generated = *create.add_columns();
        SetOptionalUint64Column(generated, "g");
        generated.mutable_generated_from_expression()->set_expression("v + 2ul");

        const auto rpc = RunTableRpcWithValidation<TCreateTableRpc>(runtime, std::move(create), proposals);

        CheckRpcStatus(rpc.Operation, StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(proposals.size(), 1u);
        const auto described = DescribeThroughTableRpc(runtime, "RpcDescribe");
        const auto column = [&](TStringBuf name) -> const Ydb::Table::ColumnMeta& {
            const auto* result = FindIfPtr(described.columns(), [name](const auto& value) { return value.name() == name; });
            UNIT_ASSERT_C(result, "Missing column " << name);
            return *result;
        };

        const auto& key = column("k");
        UNIT_ASSERT(key.has_from_sequence());
        UNIT_ASSERT_VALUES_EQUAL(key.from_sequence().name(), "seq");
        const auto& value = column("v");
        UNIT_ASSERT(value.has_default_from_expression());
        UNIT_ASSERT_VALUES_EQUAL(value.default_from_expression().expression(), DefaultExpr);
        UNIT_ASSERT(column("plain").default_value_case() == Ydb::Table::ColumnMeta::DEFAULT_VALUE_NOT_SET);

        const auto& stored = column("s");
        UNIT_ASSERT(stored.has_generated_from_expression());
        UNIT_ASSERT_VALUES_EQUAL(stored.generated_from_expression().expression(), "v + 1ul");
        UNIT_ASSERT(stored.generated_from_expression().mode() == Ydb::Table::GeneratedExpression::MODE_STORED);
        const auto& virtualColumn = column("g");
        UNIT_ASSERT(virtualColumn.has_generated_from_expression());
        UNIT_ASSERT_VALUES_EQUAL(virtualColumn.generated_from_expression().expression(), "v + 2ul");
        UNIT_ASSERT(virtualColumn.generated_from_expression().mode() == Ydb::Table::GeneratedExpression::MODE_VIRTUAL);
    }

    constexpr TStringBuf NullableDefaultExpression = "IF(RandomNumber(1) = 0ul, NULL, 1ul)";

    void CreateNotNullColumnsTable(TTableRpcFixture& fixture, const TString& name) {
        fixture.Exec(TStringBuilder() << "CREATE TABLE " << name
            << " (k Uint64 NOT NULL, v Uint64 NOT NULL, w Uint64 NOT NULL, PRIMARY KEY (k));");
    }

    Ydb::Table::ColumnMeta& SetNullableDefault(Ydb::Table::AlterTableRequest& request) {
        auto& column = AddRpcAlterColumn(request, "v");
        column.mutable_default_from_expression()->set_expression(NullableDefaultExpression);
        return column;
    }

    struct TNullabilityCase {
        TString Table;
        void (*SetChanges)(Ydb::Table::AlterTableRequest&);
    };

    Y_UNIT_TEST(AlterDefaultWithNullabilityChangeRpc) {
        TTableRpcFixture fixture;
        auto& runtime = fixture.Runtime();
        const TNullabilityCase cases[] = {
            {"RpcCombinedChange", [](auto& request) {
                SetNullableDefault(request).set_not_null(false);
            }},
            {"RpcDefaultFirst", [](auto& request) {
                SetNullableDefault(request);
                AddRpcAlterColumn(request, "v").set_not_null(false);
            }},
            {"RpcNullabilityFirst", [](auto& request) {
                AddRpcAlterColumn(request, "v").set_not_null(false);
                SetNullableDefault(request);
            }},
        };

        std::optional<TString> expectedColumn;
        for (const auto& test : cases) {
            CreateNotNullColumnsTable(fixture, test.Table);
            TTableProposals proposals;
            auto observer = ObserveTableProposals(runtime, test.Table, proposals);
            auto request = MakeRpcAlterTable(test.Table);
            test.SetChanges(request);

            const auto validation = RunTableRpcWithValidation<TAlterTableRpc>(runtime, std::move(request), proposals);

            CheckDefaultValidationTarget(validation, EColumnNullability::Nullable);
            UNIT_ASSERT_VALUES_EQUAL_C(validation.Result.GetStatus(), StatusIds::SUCCESS, validation.Result.DebugString());
            CheckRpcStatus(validation.Operation, StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(proposals.size(), 1u);
            CheckAlterVersionGuard(proposals.front());

            const auto persisted = fixture.ColumnDesc("/Root/" + test.Table, "v");
            UNIT_ASSERT(!persisted.GetNotNull());
            AssertFromExpression(persisted, TString(NullableDefaultExpression));
            if (!expectedColumn) {
                expectedColumn = persisted.SerializeAsString();
            }
            UNIT_ASSERT_VALUES_EQUAL(persisted.SerializeAsString(), *expectedColumn);
        }
    }

    Y_UNIT_TEST(CreateRejectsNullableDefaultOnNotNullColumnRpc) {
        TTableRpcFixture fixture;
        auto& runtime = fixture.Runtime();
        const TString name = "RpcRequiredDefault";
        TTableProposals proposals;
        auto observer = ObserveTableProposals(runtime, name, proposals);

        auto request = MakeRpcCreateTable(name);
        auto& column = *request.add_columns();
        column.set_name("v");
        column.mutable_type()->set_type_id(Ydb::Type::UINT64);
        column.mutable_default_from_expression()->set_expression(NullableDefaultExpression);

        const auto validation = RunTableRpcWithValidation<TCreateTableRpc>(runtime, std::move(request), proposals);

        CheckDefaultValidationTarget(validation, EColumnNullability::NotNull);
        UNIT_ASSERT_VALUES_EQUAL_C(validation.Result.GetStatus(), StatusIds::BAD_REQUEST, validation.Result.DebugString());
        UNIT_ASSERT_STRING_CONTAINS(NYql::IssuesFromMessageAsString(validation.Result.GetIssues()),
            "Column v is declared NOT NULL, but its DEFAULT expression can evaluate to NULL");
        CheckRpcStatus(validation.Operation, StatusIds::BAD_REQUEST);
        UNIT_ASSERT(proposals.empty());
        DescribeThroughTableRpc(runtime, name, StatusIds::SCHEME_ERROR);
    }

    Y_UNIT_TEST(AddNotNullVirtualGeneratedColumnRejectsNullableExpressionRpc) {
        TTableRpcFixture fixture;
        fixture.Exec("CREATE TABLE RpcRequiredVirtual (k Uint64 NOT NULL, v Uint64, PRIMARY KEY (k));");
        auto& runtime = fixture.Runtime();
        TTableProposals proposals;
        auto observer = ObserveTableProposals(runtime, "RpcRequiredVirtual", proposals);

        auto request = MakeRpcAlterTable("RpcRequiredVirtual");
        auto& column = *request.add_add_columns();
        column.set_name("g");
        column.mutable_type()->set_type_id(Ydb::Type::UINT64);
        auto& expression = *column.mutable_generated_from_expression();
        expression.set_expression("v + 1ul");
        expression.set_mode(Ydb::Table::GeneratedExpression::MODE_VIRTUAL);

        const auto validation = RunTableRpcWithValidation<TAlterTableRpc>(runtime, std::move(request), proposals);

        UNIT_ASSERT_VALUES_EQUAL(validation.Input.GeneratedSize(), 1u);
        const auto& target = validation.Input.GetGenerated(0);
        UNIT_ASSERT_VALUES_EQUAL(target.GetName(), "g");
        UNIT_ASSERT_C(target.GetNotNull(), target.DebugString());
        UNIT_ASSERT(!FindSchemeColumn(validation.Input.GetContextColumns(), "v").GetNotNull());
        UNIT_ASSERT_VALUES_EQUAL_C(validation.Result.GetStatus(), StatusIds::BAD_REQUEST, validation.Result.DebugString());
        UNIT_ASSERT_STRING_CONTAINS(NYql::IssuesFromMessageAsString(validation.Result.GetIssues()),
            "Generated column g is declared NOT NULL, but its expression can evaluate to NULL");
        CheckRpcStatus(validation.Operation, StatusIds::BAD_REQUEST);
        UNIT_ASSERT(proposals.empty());
    }

    Y_UNIT_TEST(AlterDefaultRejectsNullableExpressionOnNotNullTargetRpc) {
        TTableRpcFixture fixture;
        auto& runtime = fixture.Runtime();
        const TNullabilityCase cases[] = {
            {"RpcNoNullabilityChange", [](auto& request) {
                SetNullableDefault(request);
            }},
            {"RpcOtherColumnChange", [](auto& request) {
                SetNullableDefault(request);
                AddRpcAlterColumn(request, "w").set_not_null(false);
            }},
            {"RpcLastChangeIsNotNull", [](auto& request) {
                AddRpcAlterColumn(request, "v").set_not_null(false);
                SetNullableDefault(request);
                AddRpcAlterColumn(request, "v").set_not_null(true);
            }},
        };

        for (const auto& test : cases) {
            CreateNotNullColumnsTable(fixture, test.Table);
            const TString path = "/Root/" + test.Table;
            const auto original = fixture.ColumnDesc(path, "v").SerializeAsString();
            TTableProposals proposals;
            auto observer = ObserveTableProposals(runtime, test.Table, proposals);
            auto request = MakeRpcAlterTable(test.Table);
            test.SetChanges(request);

            const auto validation = RunTableRpcWithValidation<TAlterTableRpc>(runtime, std::move(request), proposals);

            CheckDefaultValidationTarget(validation, EColumnNullability::NotNull);
            UNIT_ASSERT_VALUES_EQUAL_C(validation.Result.GetStatus(), StatusIds::BAD_REQUEST, validation.Result.DebugString());
            CheckRpcStatus(validation.Operation, StatusIds::BAD_REQUEST);
            UNIT_ASSERT(proposals.empty());
            UNIT_ASSERT_VALUES_EQUAL(fixture.ColumnDesc(path, "v").SerializeAsString(), original);
            UNIT_ASSERT(fixture.ColumnDesc(path, "w").GetNotNull());
        }
    }

    Y_UNIT_TEST(AlterDefaultUsesLastExplicitNullabilityRpc) {
        TTableRpcFixture fixture;
        auto& runtime = fixture.Runtime();
        CreateNotNullColumnsTable(fixture, "RpcLastChangeIsNullable");
        const auto original = fixture.ColumnDesc("/Root/RpcLastChangeIsNullable", "v").SerializeAsString();
        TTableProposals proposals;
        auto observer = ObserveTableProposals(runtime, "RpcLastChangeIsNullable", proposals);
        auto request = MakeRpcAlterTable("RpcLastChangeIsNullable");
        AddRpcAlterColumn(request, "v").set_not_null(true);
        SetNullableDefault(request);
        AddRpcAlterColumn(request, "v").set_not_null(false);

        const auto validation = RunTableRpcWithValidation<TAlterTableRpc>(runtime, std::move(request), proposals);

        CheckDefaultValidationTarget(validation, EColumnNullability::Nullable);
        UNIT_ASSERT_VALUES_EQUAL_C(validation.Result.GetStatus(), StatusIds::SUCCESS, validation.Result.DebugString());
        CheckRpcStatus(validation.Operation, StatusIds::BAD_REQUEST);
        CheckTableRpcIssue(validation.Operation, "Cannot set NotNull to true on column 'v'");
        UNIT_ASSERT_VALUES_EQUAL(proposals.size(), 1u);
        CheckAlterVersionGuard(proposals.front());
        UNIT_ASSERT_VALUES_EQUAL(fixture.ColumnDesc("/Root/RpcLastChangeIsNullable", "v").SerializeAsString(), original);
    }

    Y_UNIT_TEST(AlterDefaultRejectsDuplicateExpressionsRpc) {
        TTableRpcFixture fixture;
        auto& runtime = fixture.Runtime();
        CreateNotNullColumnsTable(fixture, "RpcDuplicateDefault");
        const auto original = fixture.ColumnDesc("/Root/RpcDuplicateDefault", "v").SerializeAsString();
        TTableProposals proposals;
        auto observer = ObserveTableProposals(runtime, "RpcDuplicateDefault", proposals);
        auto request = MakeRpcAlterTable("RpcDuplicateDefault");
        SetNullableDefault(request);
        AddRpcAlterColumn(request, "v").set_not_null(false);
        SetNullableDefault(request);

        const auto operation = RunTableRpcWithoutValidation<TAlterTableRpc>(runtime, std::move(request));

        CheckRpcStatus(operation, StatusIds::BAD_REQUEST);
        CheckTableRpcIssue(operation, "Duplicate column: v");
        UNIT_ASSERT(proposals.empty());
        UNIT_ASSERT_VALUES_EQUAL(fixture.ColumnDesc("/Root/RpcDuplicateDefault", "v").SerializeAsString(), original);
    }

    class TBlockedCreateValidation {
    private:
        NActors::TTestActorRuntime& Runtime;
        const TTableProposals& Proposals;

    public:
        TBlockEvents<TValidationRequest> Requests;
        NThreading::TFuture<TCreateTableRpc::TResponse> Future;
        const TActorId Preparation;
        TBlockEvents<TValidationResponse> Responses;

        TBlockedCreateValidation(NActors::TTestActorRuntime& runtime, Ydb::Table::CreateTableRequest request, const TTableProposals& proposals)
            : Runtime(runtime)
            , Proposals(proposals)
            , Requests(runtime)
            , Future(StartTableRpc<TCreateTableRpc>(runtime, std::move(request)))
            , Preparation(WaitForRpcEvent(runtime, "CREATE validation request", Requests, Future)->Sender)
            , Responses(runtime, [preparation = Preparation](const auto& ev) { return ev->GetRecipientRewrite() == preparation; })
        {}

        ~TBlockedCreateValidation() {
            Responses.Stop().Unblock();
            Requests.Stop().Unblock();
        }

        NKikimrKqp::TEvValidateColumnExpressionsResponse& ReceiveSuccess() {
            UNIT_ASSERT_VALUES_EQUAL(Requests.size(), 1u);
            UNIT_ASSERT(!Future.HasValue());
            UNIT_ASSERT(Proposals.empty());

            const auto& request = Requests.front();
            UNIT_ASSERT_VALUES_EQUAL(request->Sender, Preparation);
            const auto cookie = request->Cookie;
            const auto& input = request->Get()->Record.GetInput();
            UNIT_ASSERT_VALUES_EQUAL(input.ArbitraryDefaultsSize(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(input.GetArbitraryDefaults(0).GetName(), "v");
            UNIT_ASSERT_VALUES_EQUAL(input.GeneratedSize(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(input.GetGenerated(0).GetName(), "g");

            Requests.Unblock(1);
            const auto& response = WaitForRpcEvent(Runtime, "CREATE validation response", Responses, Future);
            UNIT_ASSERT_VALUES_EQUAL(response->Cookie, cookie);
            UNIT_ASSERT(Proposals.empty());
            auto& record = response->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL_C(record.GetStatus(), StatusIds::SUCCESS, record.DebugString());
            return record;
        }

        Ydb::Operations::Operation ReleaseResponseAndWait() {
            Responses.Stop().Unblock();
            return Runtime.WaitFuture(Future, TableRpcWait).operation();
        }

        void CheckNoTable(const TString& name) {
            UNIT_ASSERT(Requests.empty());
            UNIT_ASSERT(Proposals.empty());
            DescribeThroughTableRpc(Runtime, name, StatusIds::SCHEME_ERROR);
        }
    };

    Y_UNIT_TEST(ExpressionValidationTimeoutRpc) {
        TTableRpcFixture fixture;
        auto& runtime = fixture.Runtime();
        const TString name = "RpcValidationTimeout";
        TTableProposals proposals;
        auto observer = ObserveTableProposals(runtime, name, proposals);
        TBlockedCreateValidation validation(runtime, MakeRpcTableWithExpressions(name), proposals);
        validation.ReceiveSuccess();

        runtime.AdvanceCurrentTime(TDuration::Minutes(1));
        runtime.WaitFor("CREATE expression deadline", [&] { return validation.Future.HasValue(); }, TableRpcWait);

        bool sawLateResponse = false;
        const auto cookie = validation.Responses.front()->Cookie;
        auto lateResponse = runtime.AddObserver<TValidationResponse>([&](const auto& ev) {
            if (ev->GetRecipientRewrite() == validation.Preparation && ev->Cookie == cookie) {
                sawLateResponse = true;
            }
        });
        const auto operation = validation.ReleaseResponseAndWait();
        CheckRpcStatus(operation, StatusIds::TIMEOUT);
        CheckTableRpcIssue(operation, "Column expression validation timed out");
        runtime.WaitFor("late validation response", [&] { return sawLateResponse; }, TableRpcWait);
        validation.CheckNoTable(name);
    }

    Y_UNIT_TEST(ExpressionValidationUnavailableAfterRetryRpc) {
        TTableRpcFixture fixture;
        auto& runtime = fixture.Runtime();
        const TString name = "RpcUnavailableAfterRetry";
        TTableProposals proposals;
        auto observer = ObserveTableProposals(runtime, name, proposals);
        TBlockedCreateValidation validation(runtime, MakeRpcTableWithExpressions(name), proposals);
        const auto deadline = validation.Requests.front()->Get()->Record.GetDeadlineMicros();
        auto& first = validation.ReceiveSuccess();
        const auto firstCookie = validation.Responses.front()->Cookie;

        first.SetStatus(StatusIds::UNAVAILABLE);
        first.ClearResult();
        validation.Responses.Unblock(1);
        const auto& retryRequest = WaitForRpcEvent(runtime, "CREATE validation retry", validation.Requests, validation.Future);
        UNIT_ASSERT_GT(retryRequest->Cookie, firstCookie);
        UNIT_ASSERT_VALUES_EQUAL(retryRequest->Sender, validation.Preparation);
        UNIT_ASSERT_VALUES_EQUAL(retryRequest->Get()->Record.GetDeadlineMicros(), deadline);

        auto& retry = validation.ReceiveSuccess();
        retry.SetStatus(StatusIds::UNAVAILABLE);
        retry.ClearResult();
        retry.AddIssues()->set_message("validator unavailable after retry");
        const auto operation = validation.ReleaseResponseAndWait();

        CheckRpcStatus(operation, StatusIds::UNAVAILABLE);
        CheckTableRpcIssue(operation, "validator unavailable after retry");
        validation.CheckNoTable(name);
    }

    Y_UNIT_TEST(ExpressionValidationOverloadDoesNotRetryRpc) {
        TTableRpcFixture fixture;
        auto& runtime = fixture.Runtime();
        const TString name = "RpcValidationOverload";
        TTableProposals proposals;
        auto observer = ObserveTableProposals(runtime, name, proposals);

        TBlockedCreateValidation validation(runtime, MakeRpcTableWithExpressions(name), proposals);
        auto& response = validation.ReceiveSuccess();
        const auto compiler = validation.Responses.front()->Sender;
        const auto cookie = validation.Responses.front()->Cookie;
        auto lateSuccess = MakeHolder<TValidationResponse>();
        lateSuccess->Record = response;

        response.SetStatus(StatusIds::OVERLOADED);
        response.ClearResult();
        response.AddIssues()->set_message("KQP column expression validation is busy");
        auto duplicate = MakeHolder<TValidationResponse>();
        duplicate->Record = response;

        const auto operation = validation.ReleaseResponseAndWait();

        runtime.Send(new IEventHandle(validation.Preparation, compiler, duplicate.Release(), 0, cookie));
        runtime.Send(new IEventHandle(validation.Preparation, compiler, lateSuccess.Release(), 0, cookie));
        runtime.SimulateSleep(TDuration::MilliSeconds(1));

        CheckRpcStatus(operation, StatusIds::OVERLOADED);
        CheckTableRpcIssue(operation, "KQP column expression validation is busy");
        validation.CheckNoTable(name);
    }

    Y_UNIT_TEST(ExpressionValidationAtDeadlineCannotSubmitRpc) {
        TTableRpcFixture fixture;
        auto& runtime = fixture.Runtime();
        const TString name = "RpcValidationAtDeadline";
        TTableProposals proposals;
        auto observer = ObserveTableProposals(runtime, name, proposals);
        TBlockedCreateValidation validation(runtime, MakeRpcTableWithExpressions(name), proposals);
        const auto deadline = TInstant::MicroSeconds(validation.Requests.front()->Get()->Record.GetDeadlineMicros());
        validation.ReceiveSuccess();
        TBlockEvents<TEvents::TEvWakeup> timeouts(runtime, [&](const auto& ev) { return ev->Recipient == validation.Preparation; });

        runtime.UpdateCurrentTime(deadline);
        const auto operation = validation.ReleaseResponseAndWait();

        CheckRpcStatus(operation, StatusIds::TIMEOUT);
        validation.CheckNoTable(name);
        timeouts.Stop().Unblock();
    }

    Y_UNIT_TEST(ExpressionValidationPreservesNestedIssuesRpc) {
        TTableRpcFixture fixture;
        auto& runtime = fixture.Runtime();
        const TString name = "RpcNestedValidationIssue";
        TTableProposals proposals;
        auto observer = ObserveTableProposals(runtime, name, proposals);
        TBlockedCreateValidation validation(runtime, MakeRpcTableWithExpressions(name), proposals);
        auto& response = validation.ReceiveSuccess();

        response.SetStatus(StatusIds::BAD_REQUEST);
        response.ClearResult();
        auto& issue = *response.AddIssues();
        issue.set_message("Validating generated column g");
        issue.add_issues()->set_message("nested validator issue");
        const auto operation = validation.ReleaseResponseAndWait();

        CheckRpcStatus(operation, StatusIds::BAD_REQUEST);
        UNIT_ASSERT_VALUES_EQUAL(operation.issues_size(), 1);
        const auto& reported = operation.issues(0);
        UNIT_ASSERT_VALUES_EQUAL(reported.message(), "Validating generated column g");
        UNIT_ASSERT_VALUES_EQUAL(reported.issues_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(reported.issues(0).message(), "nested validator issue");
        validation.CheckNoTable(name);
    }

    Y_UNIT_TEST(ExpressionValidationRejectsMalformedResultsRpc) {
        TTableRpcFixture fixture;
        auto& runtime = fixture.Runtime();
        struct TCase {
            TString Table;
            void (*Corrupt)(NKikimrKqp::TEvValidateColumnExpressionsResponse&);
            TStringBuf Issue;
        };
        const TCase cases[] = {
            {"RpcMissingResult", [](auto& response) {
                response.ClearResult();
            }, "Missing column expression validation result"},
            {"RpcMissingColumn", [](auto& response) {
                UNIT_ASSERT_VALUES_EQUAL(response.GetResult().GetColumns(1).GetName(), "g");
                response.MutableResult()->MutableColumns()->RemoveLast();
            }, "Missing validated expression for column: g"},
            {"RpcMissingExpression", [](auto& response) {
                response.MutableResult()->MutableColumns(0)->ClearDefaultFromExpression();
            }, "Missing validated expression for column: v"},
            {"RpcDuplicateColumn", [](auto& response) {
                auto duplicate = FindSchemeColumn(response.GetResult().GetColumns(), "g");
                auto& dependencies = *duplicate.MutableDefaultFromExpression()->MutableDependencyColumnNames();
                dependencies.Clear();
                dependencies.Add("k");
                *response.MutableResult()->AddColumns() = std::move(duplicate);
            }, "Duplicate validated column: g"},
            {"RpcUnexpectedColumn", [](auto& response) {
                response.MutableResult()->MutableColumns(1)->SetName("unexpected");
            }, "Unexpected validated column: unexpected"},
        };

        for (const auto& test : cases) {
            TTableProposals proposals;
            auto observer = ObserveTableProposals(runtime, test.Table, proposals);
            TBlockedCreateValidation validation(runtime, MakeRpcTableWithExpressions(test.Table), proposals);
            auto& response = validation.ReceiveSuccess();

            test.Corrupt(response);
            const auto operation = validation.ReleaseResponseAndWait();

            CheckRpcStatus(operation, StatusIds::INTERNAL_ERROR);
            CheckTableRpcIssue(operation, test.Issue);
            validation.CheckNoTable(test.Table);
        }
    }

    void CheckCreateExpressionDependencies(const TTableProposals& proposals, std::initializer_list<TStringBuf> generatedDependencies) {
        UNIT_ASSERT_VALUES_EQUAL(proposals.size(), 1u);
        const auto& columns = proposals.front().GetCreateTable().GetColumns();
        const auto& defaultExpression = FindSchemeColumn(columns, "v").GetDefaultFromExpression();
        const auto& generated = FindSchemeColumn(columns, "g").GetDefaultFromExpression();
        UNIT_ASSERT_VALUES_EQUAL(defaultExpression.DependencyColumnNamesSize(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(generated.DependencyColumnNamesSize(), generatedDependencies.size());
        size_t index = 0;
        for (TStringBuf dependency : generatedDependencies) {
            UNIT_ASSERT_VALUES_EQUAL(generated.GetDependencyColumnNames(index++), dependency);
        }
    }

    Y_UNIT_TEST(ExpressionValidationMatchesReorderedResultsRpc) {
        TTableRpcFixture fixture;
        auto& runtime = fixture.Runtime();
        const TString name = "RpcReorderedValidationResult";
        TTableProposals proposals;
        auto observer = ObserveTableProposals(runtime, name, proposals);
        TBlockedCreateValidation validation(runtime, MakeRpcTableWithExpressions(name), proposals);
        auto& response = validation.ReceiveSuccess();

        response.MutableResult()->MutableColumns()->SwapElements(0, 1);
        const auto operation = validation.ReleaseResponseAndWait();

        CheckRpcStatus(operation, StatusIds::SUCCESS);
        UNIT_ASSERT(validation.Requests.empty());
        CheckCreateExpressionDependencies(proposals, {"v"});
    }

    Y_UNIT_TEST(ExpressionValidationAcceptsEmptyDependenciesRpc) {
        TTableRpcFixture fixture;
        auto& runtime = fixture.Runtime();
        const TString name = "RpcEmptyValidationDependencies";
        TTableProposals proposals;
        auto observer = ObserveTableProposals(runtime, name, proposals);
        TBlockedCreateValidation validation(runtime, MakeRpcTableWithExpressions(name, "1ul"), proposals);
        const auto& response = validation.ReceiveSuccess();

        for (const auto& column : response.GetResult().GetColumns()) {
            UNIT_ASSERT(column.HasDefaultFromExpression());
            UNIT_ASSERT_VALUES_EQUAL(column.GetDefaultFromExpression().DependencyColumnNamesSize(), 0u);
        }
        const auto operation = validation.ReleaseResponseAndWait();

        CheckRpcStatus(operation, StatusIds::SUCCESS);
        UNIT_ASSERT(validation.Requests.empty());
        CheckCreateExpressionDependencies(proposals, {});
    }

    template <class TRpc>
    void CheckTableRpcDeadline(NActors::TTestActorRuntime& runtime, typename TRpc::TRequest request, bool withExpressions) {
        using TCallback = NRpcService::TPromiseWrapper<typename TRpc::TResponse>;
        using TLocalContext = NRpcService::TLocalRpcCtx<TRpc, TCallback>;
        struct TContext final : TLocalContext {
            TContext(typename TRpc::TRequest&& request, TCallback callback, TInstant deadline, size_t& reads)
                : TLocalContext(std::move(request), std::move(callback),
                    typename TLocalContext::TSettings{.DatabaseName = "/Root", .Deadline = deadline})
                , Reads(reads)
            {}

            TInstant GetDeadline() const override {
                ++Reads;
                return TLocalContext::GetDeadline();
            }

            size_t& Reads;
        };

        size_t reads = 0;
        TVector<ui64> deadlines;
        auto observer = runtime.AddObserver<TValidationRequest>([&](const auto& ev) {
            deadlines.push_back(ev->Get()->Record.GetDeadlineMicros());
        });
        const auto deadline = runtime.GetCurrentTime() + TDuration::Seconds(10);
        auto promise = NThreading::NewPromise<typename TRpc::TResponse>();
        request.mutable_operation_params()->mutable_operation_timeout()->set_seconds(30);
        NRpcService::SetRequestSyncOperationMode(request);
        runtime.Register(TRpc::CreateRpcActor(new TContext(std::move(request), TCallback(promise), deadline, reads)));
        CheckRpcStatus(runtime.WaitFuture(promise.GetFuture(), TableRpcWait).operation(), StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(reads, withExpressions ? 1u : 0u);
        UNIT_ASSERT_VALUES_EQUAL(deadlines.size(), withExpressions ? 1u : 0u);
        if (withExpressions) {
            UNIT_ASSERT_VALUES_EQUAL(deadlines.front(), deadline.MicroSeconds());
        }
    }

    Y_UNIT_TEST_QUAD(TableRpcReadsDeadlineOnlyForExpressions, Alter, WithExpressions) {
        TTableRpcFixture fixture;
        auto& runtime = fixture.Runtime();
        if (Alter) {
            fixture.Exec("CREATE TABLE RpcDeadline (k Uint64 NOT NULL, PRIMARY KEY (k));");
            auto alter = MakeRpcAlterTable("RpcDeadline");
            if (WithExpressions) {
                SetRpcGenerated(*alter.add_add_columns(), "v", "k + 1ul");
            } else {
                SetOptionalUint64Column(*alter.add_add_columns(), "v");
            }
            CheckTableRpcDeadline<TAlterTableRpc>(runtime, std::move(alter), WithExpressions);
        } else {
            auto create = MakeRpcCreateTable("RpcDeadline");
            if (WithExpressions) {
                AddRpcDefaultColumn(create, "v", DefaultExpr);
            }
            CheckTableRpcDeadline<TCreateTableRpc>(runtime, std::move(create), WithExpressions);
        }
    }

    template <class TRpc>
    void CheckTableRpcValidationTimeout(NActors::TTestActorRuntime& runtime, typename TRpc::TRequest request, bool exceedsServerCap) {
        TBlockEvents<NConsole::TEvConfigsDispatcher::TEvGetConfigRequest> profiles(runtime, [](const auto& ev) {
            const auto& kinds = ev->Get()->ConfigItemKinds;
            return kinds.size() == 1 && kinds.front() == NKikimrConsole::TConfigItem::TableProfilesConfigItem;
        });
        Y_DEFER { profiles.Stop().Unblock(); };
        TBlockEvents<TValidationRequest> requests(runtime);
        Y_DEFER { requests.Stop().Unblock(); };

        constexpr auto serverCap = TDuration::Minutes(1);
        const auto timeout = exceedsServerCap ? TDuration::Minutes(2) : TDuration::Seconds(10);
        request.mutable_operation_params()->mutable_operation_timeout()->set_seconds(timeout.Seconds());
        const auto started = runtime.GetCurrentTime();
        auto future = StartTableRpc<TRpc>(runtime, std::move(request));

        WaitForRpcEvent(runtime, "table profiles request", profiles, future);
        const auto blockedAt = runtime.GetCurrentTime();
        runtime.AdvanceCurrentTime(TDuration::Seconds(3));
        const auto resumedAt = runtime.GetCurrentTime();
        profiles.Stop().Unblock();

        const auto& validationRequest = WaitForRpcEvent(runtime, "validation request with operation timeout", requests, future);
        const auto deadline = TInstant::MicroSeconds(validationRequest->Get()->Record.GetDeadlineMicros());
        if (exceedsServerCap) {
            UNIT_ASSERT_GE(deadline, resumedAt + serverCap);
            UNIT_ASSERT_LE(deadline, runtime.GetCurrentTime() + serverCap);

            runtime.AdvanceCurrentTime(serverCap);
            const auto response = runtime.WaitFuture(future, TableRpcWait);
            CheckRpcStatus(response.operation(), StatusIds::TIMEOUT);
            CheckTableRpcIssue(response.operation(), "Column expression validation timed out");
            return;
        }

        UNIT_ASSERT_GE(deadline, started + timeout);
        UNIT_ASSERT_LE(deadline, blockedAt + timeout);
        requests.Stop().Unblock();
        const auto response = runtime.WaitFuture(future, TableRpcWait);
        CheckRpcStatus(response.operation(), StatusIds::SUCCESS);
    }

    Y_UNIT_TEST_QUAD(TableRpcValidationUsesOperationTimeout, Alter, ExceedsServerCap) {
        TTableRpcFixture fixture;
        if (Alter) {
            fixture.Exec("CREATE TABLE RpcOperationTimeout (k Uint64 NOT NULL, PRIMARY KEY (k));");
            auto request = MakeRpcAlterTable("RpcOperationTimeout");
            SetRpcGenerated(*request.add_add_columns(), "v", "k + 1ul");
            CheckTableRpcValidationTimeout<TAlterTableRpc>(fixture.Runtime(), std::move(request), ExceedsServerCap);
        } else {
            auto request = MakeRpcCreateTable("RpcOperationTimeout");
            AddRpcDefaultColumn(request, "v", DefaultExpr);
            CheckTableRpcValidationTimeout<TCreateTableRpc>(fixture.Runtime(), std::move(request), ExceedsServerCap);
        }
    }

    Y_UNIT_TEST(TableRpcIgnoresExpressionPreparationFromOtherActors) {
        TTableRpcFixture fixture;
        auto& runtime = fixture.Runtime();
        const TString name = "RpcForeignPreparation";
        TTableProposals proposals;
        auto observer = ObserveTableProposals(runtime, name, proposals);
        using TPrepared = NGRpcService::TEvTableExpressionsPrepared;
        const auto foreignSender = runtime.AllocateEdgeActor();
        TBlockEvents<TPrepared> prepared(runtime, [foreignSender](const auto& ev) {
            return ev->Sender != foreignSender;
        });
        Y_DEFER { prepared.Stop().Unblock(); };

        auto request = MakeRpcCreateTable(name);
        AddRpcDefaultColumn(request, "v", DefaultExpr);
        auto future = StartTableRpc<TCreateTableRpc>(runtime, std::move(request));
        const auto& genuine = WaitForRpcEvent(runtime, "successful expression preparation", prepared, future);
        UNIT_ASSERT_VALUES_EQUAL(genuine->Get()->Status, StatusIds::SUCCESS);
        const auto rpc = genuine->GetRecipientRewrite();

        bool foreignReplySeen = false;
        auto observeForeignReply = runtime.AddObserver<TPrepared>([&](const auto& ev) {
            if (ev->Sender == foreignSender && ev->GetRecipientRewrite() == rpc) {
                foreignReplySeen = true;
            }
        });
        runtime.SendAsync(new IEventHandle(rpc, foreignSender, new TPrepared(nullptr, StatusIds::BAD_REQUEST, {}, TInstant::Max())));
        runtime.WaitFor("foreign expression preparation reply", [&] { return foreignReplySeen; }, TableRpcWait);
        UNIT_ASSERT(!future.HasValue());
        UNIT_ASSERT(proposals.empty());

        prepared.Stop().Unblock();
        CheckRpcStatus(runtime.WaitFuture(future, TableRpcWait).operation(), StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(proposals.size(), 1u);
        AssertFromExpression(fixture.ColumnDesc("/Root/" + name, "v"), DefaultExpr);
    }

    Y_UNIT_TEST(TableRpcDiscardsLateExpressionPreparation) {
        TTableRpcFixture fixture;
        auto& runtime = fixture.Runtime();
        const TString name = "RpcLatePreparation";
        TTableProposals proposals;
        auto observer = ObserveTableProposals(runtime, name, proposals);
        TBlockEvents<TValidationRequest> requests(runtime);
        Y_DEFER { requests.Stop().Unblock(); };

        auto request = MakeRpcCreateTable(name);
        AddRpcDefaultColumn(request, "v", DefaultExpr);
        auto future = StartTableRpc<TCreateTableRpc>(runtime, std::move(request));
        const auto preparation = WaitForRpcEvent(runtime, "validation request", requests, future)->Sender;

        TBlockEvents<NGRpcService::TEvTableExpressionsPrepared> prepared(runtime, [preparation](const auto& ev) {
            return ev->Sender == preparation;
        });
        Y_DEFER { prepared.Stop().Unblock(); };
        requests.Stop().Unblock();
        const auto& preparedResponse = WaitForRpcEvent(runtime, "successful expression preparation", prepared, future);
        UNIT_ASSERT_VALUES_EQUAL(preparedResponse->Get()->Status, StatusIds::SUCCESS);
        UNIT_ASSERT(proposals.empty());

        runtime.AdvanceCurrentTime(TDuration::Minutes(1));
        prepared.Stop().Unblock();
        const auto response = runtime.WaitFuture(future, TableRpcWait);
        CheckRpcStatus(response.operation(), StatusIds::TIMEOUT);
        CheckTableRpcIssue(response.operation(), "Column expression validation timed out");
        UNIT_ASSERT(proposals.empty());
        DescribeThroughTableRpc(runtime, name, StatusIds::SCHEME_ERROR);
    }

    Y_UNIT_TEST(DropNotNullWithAddVirtualRpc) {
        TTableRpcFixture fixture;
        auto& runtime = fixture.Runtime();
        struct TCase {
            TString Table;
            TVector<std::pair<TStringBuf, TStringBuf>> Generated;
            TStringBuf Dependency;
            int GeneratedColumnIndex;
            StatusIds::StatusCode ExpectedStatus;
        };
        const TCase cases[] = {
            {"RpcConflictFirst", {{"g", "v + 1ul"}, {"other", "w + 2ul"}}, "v", 0, StatusIds::BAD_REQUEST},
            {"RpcConflictLast", {{"other", "w + 2ul"}, {"g", "v + 1ul"}}, "v", 1, StatusIds::BAD_REQUEST},
            {"RpcIndependent", {{"g", "w + 1ul"}}, "w", 0, StatusIds::SUCCESS},
        };

        for (const auto& test : cases) {
            CreateNotNullColumnsTable(fixture, test.Table);
            const TString path = "/Root/" + test.Table;
            TTableProposals proposals;
            auto observer = ObserveTableProposals(runtime, test.Table, proposals);
            auto request = MakeRpcAlterTable(test.Table);
            AddRpcAlterColumn(request, "v").set_not_null(false);
            for (const auto& [name, expression] : test.Generated) {
                SetRpcGenerated(*request.add_add_columns(), name, expression);
            }

            const auto validation = RunTableRpcWithValidation<TAlterTableRpc>(runtime, std::move(request), proposals,
                [&](const TTableRpcValidation& pending) {
                    const auto& input = pending.Input;
                    UNIT_ASSERT_VALUES_EQUAL(input.ArbitraryDefaultsSize(), 0u);
                    UNIT_ASSERT_VALUES_EQUAL(input.GeneratedSize(), test.Generated.size());
                    UNIT_ASSERT_VALUES_EQUAL(input.ContextColumnsSize(), 3u);
                    UNIT_ASSERT(FindSchemeColumn(input.GetContextColumns(), "v").GetNotNull());
                    UNIT_ASSERT(FindSchemeColumn(input.GetContextColumns(), "w").GetNotNull());
                    const auto& target = FindSchemeColumn(input.GetGenerated(), "g");
                    UNIT_ASSERT_VALUES_EQUAL(target.GetType(), "Uint64");
                    UNIT_ASSERT(!target.GetNotNull());

                    const auto& response = pending.Result;
                    UNIT_ASSERT_VALUES_EQUAL_C(response.GetStatus(), StatusIds::SUCCESS, response.DebugString());
                    const auto& validated = FindSchemeColumn(response.GetResult().GetColumns(), "g");
                    UNIT_ASSERT_VALUES_EQUAL(validated.GetDefaultFromExpression().GetDependencyColumnNames(0), test.Dependency);
                });

            UNIT_ASSERT_VALUES_EQUAL(proposals.size(), 1u);
            CheckAlterVersionGuard(proposals.front());
            const auto& columns = proposals.front().GetAlterTable().GetColumns();
            UNIT_ASSERT_VALUES_EQUAL(columns.size(), test.Generated.size() + 1);
            UNIT_ASSERT_VALUES_EQUAL(columns.Get(test.GeneratedColumnIndex).GetName(), "g");
            const auto& v = FindSchemeColumn(columns, "v");
            UNIT_ASSERT(v.HasNotNull());
            UNIT_ASSERT(!v.GetNotNull());
            const auto& generated = FindSchemeColumn(columns, "g").GetDefaultFromExpression();
            UNIT_ASSERT_VALUES_EQUAL(generated.GetDependencyColumnNames(0), test.Dependency);

            CheckRpcStatus(validation.Operation, test.ExpectedStatus);
            if (test.ExpectedStatus == StatusIds::SUCCESS) {
                UNIT_ASSERT(!fixture.ColumnDesc(path, "v").GetNotNull());
                UNIT_ASSERT_VALUES_EQUAL(fixture.ColumnDesc(path, "g").GetDefaultFromExpression().GetDependencyColumnNames(0), "w");
            } else {
                CheckTableRpcIssue(validation.Operation, "Cannot add generated column 'g': dependency 'v' has a pending change");
                UNIT_ASSERT(fixture.ColumnDesc(path, "v").GetNotNull());
                UNIT_ASSERT_VALUES_EQUAL(DescribeThroughTableRpc(runtime, test.Table).columns_size(), 3);
            }
        }
    }

    Y_UNIT_TEST_TWIN(PublicAlterClearsExpressionDefault, UseNullLiteral) {
        TTableRpcFixture fixture;
        fixture.Exec(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                v Uint64 DEFAULT RandomNumber(1) * 0ul + 42ul,
                required Uint64 NOT NULL DEFAULT RandomNumber(1) * 0ul + 42ul,
                PRIMARY KEY (k)
            );
        )");
        fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");
        Ydb::Table::AlterTableRequest request;
        request.set_path("/Root/TestTable");
        for (const char* name : {"v", "required"}) {
            AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", name), DefaultExpr);
            auto& column = *request.add_alter_columns();
            column.set_name(name);
            if constexpr (UseNullLiteral) {
                auto& literal = *column.mutable_from_literal();
                literal.mutable_type()->mutable_optional_type()->mutable_item()->set_type_id(Ydb::Type::UINT64);
                literal.mutable_value()->set_null_flag_value(NProtoBuf::NULL_VALUE);
            } else {
                column.set_empty_default(NProtoBuf::NULL_VALUE);
            }
        }
        auto& runtime = fixture.Runtime();
        TTableProposals proposals;
        auto observer = ObserveTableProposals(runtime, "TestTable", proposals);
        RunOrdinaryTableRpc<TAlterTableRpc>(runtime, std::move(request));
        UNIT_ASSERT_VALUES_EQUAL(proposals.size(), 1u);
        const auto& alter = proposals.front().GetAlterTable();
        UNIT_ASSERT_VALUES_EQUAL(alter.ColumnsSize(), 2u);
        UNIT_ASSERT(!alter.HasPathId());
        const auto nullable = fixture.ColumnDesc("/Root/TestTable", "v");
        const auto required = fixture.ColumnDesc("/Root/TestTable", "required");
        UNIT_ASSERT_C(nullable.GetDefaultValueCase() == NKikimrSchemeOp::TColumnDescription::DEFAULTVALUE_NOT_SET,
            nullable.ShortDebugString());
        UNIT_ASSERT_C(required.GetDefaultValueCase() == NKikimrSchemeOp::TColumnDescription::DEFAULTVALUE_NOT_SET,
            required.ShortDebugString());
        UNIT_ASSERT(!nullable.GetNotNull());
        UNIT_ASSERT(required.GetNotNull());
        fixture.Rejects("INSERT INTO TestTable (k) VALUES (2);", "Missing not null column in input: required");
        fixture.Exec("INSERT INTO TestTable (k, required) VALUES (2, 7ul);");
        fixture.Check("SELECT k, v, required FROM TestTable ORDER BY k;", "[[1;[42u];42u];[2;#;7u]]");
    }

    Y_UNIT_TEST(PublicTableRpcValidatesColumnExpressions) {
        TTableRpcFixture fixture;
        auto& runtime = fixture.Runtime();
        TTableProposals proposals;
        auto observer = ObserveTableProposals(runtime, "RpcExpressions", proposals);

        const auto created = RunTableRpcWithValidation<TCreateTableRpc>(runtime, MakeRpcTableWithExpressions("RpcExpressions"), proposals);

        CheckRpcStatus(created.Operation, StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(created.Input.ArbitraryDefaultsSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(created.Input.GetArbitraryDefaults(0).GetName(), "v");
        UNIT_ASSERT_VALUES_EQUAL(created.Input.GeneratedSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(created.Input.GetGenerated(0).GetName(), "g");
        UNIT_ASSERT_VALUES_EQUAL(proposals.size(), 1u);
        UNIT_ASSERT(proposals.back().GetOperationType() == NKikimrSchemeOp::ESchemeOpCreateTable);
        UNIT_ASSERT(proposals.back().HasCreateIndexedTable());
        UNIT_ASSERT(!proposals.back().GetCreateIndexedTable().HasTableDescription());
        UNIT_ASSERT_VALUES_EQUAL(FindSchemeColumn(proposals.back().GetCreateTable().GetColumns(), "g")
            .GetDefaultFromExpression().GetDependencyColumnNames(0), "v");
        fixture.Exec("INSERT INTO RpcExpressions (k) VALUES (1ul);");

        auto alter = MakeRpcAlterTable("RpcExpressions");
        AddRpcAlterColumn(alter, "v").mutable_default_from_expression()->set_expression("RandomNumber(1) * 0ul + 50ul");
        SetRpcGenerated(*alter.add_add_columns(), "new_generated", "k + 100ul");

        const auto altered = RunTableRpcWithValidation<TAlterTableRpc>(runtime, std::move(alter), proposals);

        CheckRpcStatus(altered.Operation, StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(altered.Input.ArbitraryDefaultsSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(altered.Input.GetArbitraryDefaults(0).GetName(), "v");
        UNIT_ASSERT_VALUES_EQUAL(altered.Input.GeneratedSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(altered.Input.GetGenerated(0).GetName(), "new_generated");
        UNIT_ASSERT_VALUES_EQUAL(proposals.size(), 2u);
        CheckAlterVersionGuard(proposals.back());
        UNIT_ASSERT_VALUES_EQUAL(fixture.ColumnDesc("/Root/RpcExpressions", "new_generated")
            .GetDefaultFromExpression().GetDependencyColumnNames(0), "k");
        fixture.Exec("INSERT INTO RpcExpressions (k) VALUES (2ul);");
        fixture.Check("SELECT k, v, g, new_generated FROM RpcExpressions ORDER BY k;",
            "[[1u;[42u];[43u];[101u]];[2u;[50u];[51u];[102u]]]");
    }

    Y_UNIT_TEST(PublicAlterRejectsSchemaLookupFailures) {
        using TNavigate = NSchemeCache::TSchemeCacheNavigate;
        using EStatus = TNavigate::EStatus;

        TTableRpcFixture fixture;
        fixture.Exec(ValueTableDDL());
        fixture.Exec("CREATE TABLE ColumnTable (k Uint64 NOT NULL, v Uint64, PRIMARY KEY (k)) WITH (STORE = COLUMN);");
        auto& runtime = fixture.Runtime();

        auto check = [&](const TString& table, StatusIds::StatusCode status, TStringBuf issue, auto changeResult) {
            TTableProposals proposals;
            auto propose = ObserveTableProposals(runtime, table, proposals);
            auto request = MakeRpcAlterTable(table);
            AddRpcAlterColumn(request, "v").mutable_default_from_expression()->set_expression(DefaultExpr);

            const auto path = SplitPath(request.path());
            size_t lookups = 0;
            auto navigate = runtime.AddObserver<TEvTxProxySchemeCache::TEvNavigateKeySetResult>([&](const auto& ev) {
                auto& result = *ev->Get()->Request;
                if (result.ResultSet.size() != 1) {
                    return;
                }
                const auto& entry = result.ResultSet.front();
                if (entry.Path == path && entry.Operation == TNavigate::OpTable
                    && entry.SyncVersion && entry.Access == NACLib::AlterSchema) {
                    UNIT_ASSERT_VALUES_EQUAL(entry.Status, EStatus::Ok);
                    ++lookups;
                    changeResult(result);
                }
            });

            const auto operation = RunTableRpcWithoutValidation<TAlterTableRpc>(runtime, std::move(request));
            CheckRpcStatus(operation, status);
            CheckTableRpcIssue(operation, issue);
            UNIT_ASSERT_VALUES_EQUAL(lookups, 1u);
            UNIT_ASSERT(proposals.empty());
        };

        auto failLookup = [](EStatus status) {
            return [status](TNavigate& result) {
                result.ResultSet.front().Status = status;
                ++result.ErrorCount;
            };
        };
        check("TestTable", StatusIds::UNAUTHORIZED, "Access denied to table schema", failLookup(EStatus::AccessDenied));
        for (const auto status : {EStatus::LookupError, EStatus::RedirectLookupError}) {
            check("TestTable", StatusIds::UNAVAILABLE, "Cannot load the table schema for validation", failLookup(status));
        }
        check("TestTable", StatusIds::UNAVAILABLE, "Table schema version is unavailable", [](TNavigate& result) {
            auto& entry = result.ResultSet.front();
            UNIT_ASSERT(entry.TableId.SchemaVersion);
            entry.TableId.SchemaVersion = 0;
        });
        check("TestTable", StatusIds::INTERNAL_ERROR, "Unexpected schema lookup result count for column expression validation",
            [](TNavigate& result) {
                result.ResultSet.clear();
            });
        check("ColumnTable", StatusIds::UNSUPPORTED, "Column expressions are supported only in row tables", [](TNavigate& result) {
            UNIT_ASSERT_VALUES_EQUAL(result.ResultSet.front().Kind, TNavigate::KindColumnTable);
        });
    }

    Y_UNIT_TEST(PublicAlterDefaultChecksValidatedSchemaVersion) {
        TTableRpcFixture fixture;
        fixture.Exec(ValueTableDDL());
        auto& runtime = fixture.Runtime();
        TTableProposals proposals;
        auto observer = ObserveTableProposals(runtime, "TestTable", proposals);

        auto request = MakeRpcAlterTable("TestTable");
        AddRpcAlterColumn(request, "v").mutable_default_from_expression()->set_expression("RandomNumber(1) * 0ul + 50ul");

        const auto validated = RunTableRpcWithValidation<TAlterTableRpc>(runtime, std::move(request), proposals,
            [&](const TTableRpcValidation& validation) {
                UNIT_ASSERT_VALUES_EQUAL(validation.Result.GetStatus(), StatusIds::SUCCESS);
                fixture.Exec("ALTER TABLE TestTable ADD COLUMN extra Int64;");
                proposals.clear();
            });
        CheckRpcStatus(validated.Operation, StatusIds::PRECONDITION_FAILED);
        UNIT_ASSERT_VALUES_EQUAL(proposals.size(), 1u);
        CheckAlterVersionGuard(proposals.front());
        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "v"), DefaultExpr);
    }

    Y_UNIT_TEST(CreateExpressionTableWithDeepPathWithoutDatabaseHeader) {
        TTableRpcFixture fixture;
        auto& runtime = fixture.Runtime();
        TString directory = "DeepCreate";
        for (size_t i = 0; i < 17; ++i) {
            directory += "/missing";
        }
        auto request = MakeRpcCreateTable(directory + "/NewTable");
        AddRpcDefaultColumn(request, "v", DefaultExpr);
        const auto tablePath = request.path();

        THashMap<TActorId, size_t> lookups;
        auto navigate = runtime.AddObserver<TEvTxProxySchemeCache::TEvNavigateKeySet>([&](const auto& ev) {
            ++lookups[ev->Sender];
        });
        TActorId preparation;
        auto prepared = runtime.AddObserver<NGRpcService::TEvTableExpressionsPrepared>([&](const auto& ev) {
            preparation = ev->Sender;
        });

        auto future = NRpcService::DoLocalRpc<TCreateTableRpc>(std::move(request), {}, Nothing(), runtime.GetActorSystem(0));
        const auto operation = runtime.WaitFuture(future, TableRpcWait).operation();

        CheckRpcStatus(operation, StatusIds::SUCCESS);
        UNIT_ASSERT(preparation);
        UNIT_ASSERT_VALUES_EQUAL(lookups.at(preparation), 1u);
        AssertFromExpression(fixture.ColumnDesc(tablePath, "v"), DefaultExpr);
    }

    Y_UNIT_TEST_TWIN(CreateExpressionTableWithOverDepthPath, WithRootHeader) {
        TTableRpcFixture fixture;
        auto& runtime = fixture.Runtime();
        runtime.GetAppData(0).FeatureFlags.SetEnableDefaultFromExpression(false);
        constexpr size_t depth = 1024;
        TString directory;
        for (size_t i = 1; i < depth; ++i) {
            directory += "missing/";
        }
        auto request = MakeRpcCreateTable(directory + "T");
        AddRpcDefaultColumn(request, "v", DefaultExpr);

        struct TLookups {
            size_t Batches = 0;
            size_t Prefixes = 0;
            size_t Components = 0;
            TVector<size_t> FirstBatchDepths;
        };
        THashMap<TActorId, TLookups> lookups;
        auto navigate = runtime.AddObserver<TEvTxProxySchemeCache::TEvNavigateKeySet>([&](const auto& ev) {
            auto& stats = lookups[ev->Sender];
            for (const auto& entry : ev->Get()->Request->ResultSet) {
                if (!entry.Path.empty()) {
                    if (stats.Batches == 0) {
                        stats.FirstBatchDepths.push_back(entry.Path.size());
                    }
                    ++stats.Prefixes;
                    stats.Components += entry.Path.size();
                }
            }
            ++stats.Batches;
        });
        TActorId preparation;
        auto prepared = runtime.AddObserver<NGRpcService::TEvTableExpressionsPrepared>([&](const auto& ev) {
            preparation = ev->Sender;
        });
        size_t validations = 0;
        auto validation = runtime.AddObserver<TValidationRequest>([&](const auto&) { ++validations; });

        const TString database = WithRootHeader ? "/Root" : "";
        auto future = NRpcService::DoLocalRpc<TCreateTableRpc>(std::move(request), database, Nothing(), runtime.GetActorSystem(0));
        const auto operation = runtime.WaitFuture(future, TableRpcWait).operation();

        UNIT_ASSERT(preparation);
        const auto& stats = lookups.at(preparation);
        UNIT_ASSERT(IsIn(stats.FirstBatchDepths, depth));
        UNIT_ASSERT(IsIn(stats.FirstBatchDepths, 1u));
        UNIT_ASSERT_VALUES_EQUAL(stats.Batches, 1u);
        UNIT_ASSERT_LE(stats.Prefixes, 32u);
        UNIT_ASSERT_LE(stats.Components, 8 * depth);
        UNIT_ASSERT_VALUES_EQUAL(validations, 0u);
        CheckRpcStatus(operation, StatusIds::SCHEME_ERROR);
        CheckTableRpcIssue(operation, "path depth limit exceeded");
    }

    using TTableServiceStub = Ydb::Table::V1::TableService::Stub;

    class TTenantTableRpcFixture {
    public:
        explicit TTenantTableRpcFixture(bool useRealThreads = true)
            : Runner(Settings(useRealThreads))
            , Stub(Ydb::Table::V1::TableService::NewStub(grpc::CreateChannel(Runner.GetEndpoint(), grpc::InsecureChannelCredentials())))
        {
            if (useRealThreads) {
                Runner.CreateDatabase("Tenant", "hdd", {});
            } else {
                SimulatedTenants.emplace(&Runner.GetTestServer());
                CreateTenantInSimulatedRuntime(Runtime(), *SimulatedTenants, "/Root/Tenant", "hdd");
            }
            WaitForTenantCompute(Runtime());

            // Only the tenant can validate DEFAULT expressions.
            Runner.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.SetEnableDefaultFromExpression(false);
        }

        NActors::TTestActorRuntime& Runtime() {
            return *Runner.GetTestServer().GetRuntime();
        }

        template <class TRequest, class TResponse>
        Ydb::Operations::Operation Call(grpc::Status (TTableServiceStub::*method)(grpc::ClientContext*, const TRequest&, TResponse*),
            const TRequest& request, TStringBuf database = {})
        {
            grpc::ClientContext context;
            if (database) {
                context.AddMetadata("x-ydb-database", std::string(database.data(), database.size()));
            }
            context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(TableRpcWait.Seconds()));
            TResponse response;
            const auto status = ((*Stub).*method)(&context, request, &response);
            UNIT_ASSERT_C(status.ok(), status.error_message());
            return std::move(*response.mutable_operation());
        }

        void CheckDefaultExpression(const TString& path, TStringBuf expression) {
            Ydb::Table::DescribeTableRequest request;
            request.set_path(path);
            const auto operation = Call(&TTableServiceStub::DescribeTable, request, "/Root/Tenant");
            CheckRpcStatus(operation, StatusIds::SUCCESS);

            Ydb::Table::DescribeTableResult table;
            UNIT_ASSERT(operation.result().UnpackTo(&table));
            const auto* column = FindIfPtr(table.columns(), [](const auto& column) { return column.name() == "v"; });
            UNIT_ASSERT(column);
            UNIT_ASSERT(column->has_default_from_expression());
            UNIT_ASSERT_VALUES_EQUAL(column->default_from_expression().expression(), expression);
        }

        static TKikimrSettings Settings(bool useRealThreads, bool externalSubdomains = true) {
            auto config = DefaultExprAppConfig();
            config.MutableFeatureFlags()->SetEnableExternalSubdomains(externalSubdomains);
            config.MutableFeatureFlags()->SetAllowYdbRequestsWithoutDatabase(true);
            return TKikimrSettings(config)
                .SetFeatureFlags(config.GetFeatureFlags())
                .SetWithSampleTables(false)
                .SetUseRealThreads(useRealThreads)
                .SetDynamicNodeCount(1)
                .SetStoragePoolTypes({"hdd"});
        }

        static void WaitForTenantCompute(NActors::TTestActorRuntime& runtime) {
            const auto rootCompiler = MakeKqpCompileServiceID(runtime.GetNodeId(0));
            const auto tenantValidator = MakeKqpColumnExpressionValidationID(runtime.GetNodeId(1));
            runtime.WaitFor("root and tenant column expression services", [&] {
                return runtime.GetLocalServiceId(rootCompiler, 0) && runtime.GetLocalServiceId(tenantValidator, 1);
            }, TableRpcWait);

            const auto edge = runtime.AllocateEdgeActor();
            const auto lookup = runtime.Register(CreateBoardLookupActor(
                MakeKqpResourceExchangeBoardPath("/Root/Tenant"), edge, EBoardLookupMode::Subscription));
            Y_DEFER { runtime.Send(lookup, edge, new TEvents::TEvPoisonPill()); };

            using TEvBoardInfo = TEvStateStorage::TEvBoardInfo;
            const auto initial = runtime.GrabEdgeEvent<TEvBoardInfo>(edge, TableRpcWait);
            UNIT_ASSERT(initial && initial->Get()->Status == TEvBoardInfo::EStatus::Ok);
            if (initial->Get()->InfoEntries.empty()) {
                const auto update = runtime.GrabEdgeEvent<TEvStateStorage::TEvBoardInfoUpdate>(edge, TableRpcWait);
                UNIT_ASSERT(update && update->Get()->Status == TEvBoardInfo::EStatus::Ok && !update->Get()->Updates.empty());
            }
        }

    private:
        TKikimrRunner Runner;
        std::optional<Tests::TTenants> SimulatedTenants;
        std::unique_ptr<TTableServiceStub> Stub;
    };

    Y_UNIT_TEST_TWIN(CreateExpressionTableWhenDirectoryAppears, WithIndex) {
        TTableRpcFixture fixture;
        auto& runtime = fixture.Runtime();
        auto request = MakeRpcCreateTable("Directory/T");
        AddRpcDefaultColumn(request, "v", DefaultExpr);
        if (WithIndex) {
            AddRpcIndexByValue(request);
        }

        TBlockEvents<TValidationResponse> responses(runtime);
        Y_DEFER { responses.Stop().Unblock(); };
        auto pending = StartTableRpc<TCreateTableRpc>(runtime, std::move(request));
        const auto& response = WaitForRpcEvent(runtime, "CREATE validation response", responses, pending);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetStatus(), StatusIds::SUCCESS);

        RunOrdinaryTableRpc<TCreateTableRpc>(runtime, MakeRpcCreateTable("Directory/Neighbor"));
        responses.Stop().Unblock();
        CheckRpcStatus(runtime.WaitFuture(pending, TableRpcWait).operation(), StatusIds::SUCCESS);
        AssertFromExpression(fixture.ColumnDesc("/Root/Directory/T", "v"), DefaultExpr);
    }

    enum class ETenantCreationPoint {
        DuringValidation,
        AfterRouting,
    };

    void CheckCreateExpressionTableWhenTenantAppears(ETenantCreationPoint point, bool withIndex,
        const TString& database, bool externalSubdomains)
    {
        TKikimrRunner runner(TTenantTableRpcFixture::Settings(/*useRealThreads=*/false, externalSubdomains));
        auto& server = runner.GetTestServer();
        auto& runtime = *server.GetRuntime();
        const TString tenant = "/Root/Tenant";
        auto request = MakeRpcCreateTable("Tenant/T");
        AddRpcDefaultColumn(request, "v", DefaultExpr);
        if (withIndex) {
            AddRpcIndexByValue(request);
        }
        auto create = [&] {
            return NRpcService::DoLocalRpc<TCreateTableRpc>(Ydb::Table::CreateTableRequest(request),
                database, Nothing(), runtime.GetActorSystem(0));
        };

        TString validatedDatabase;
        auto observer = runtime.AddObserver<TValidationRequest>([&](const auto& ev) {
            validatedDatabase = ev->Get()->Record.GetLogicalDatabase();
        });
        TBlockEvents<TValidationResponse> responses(runtime);
        Y_DEFER { responses.Stop().Unblock(); };
        auto pending = create();
        const auto& response = WaitForRpcEvent(runtime, "CREATE validation response", responses, pending);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetStatus(), StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(validatedDatabase, "/Root");

        Tests::TTenants tenants(&server);
        auto createTenant = [&] {
            CreateTenantInSimulatedRuntime(runtime, tenants, tenant, "hdd");
            TTenantTableRpcFixture::WaitForTenantCompute(runtime);
        };
        if (point == ETenantCreationPoint::AfterRouting) {
            // Hold the proposal after TxProxy has chosen the root SchemeShard.
            TBlockEvents<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction> proposals(runtime, [withIndex](const auto& ev) {
                const auto& record = ev->Get()->Record;
                if (record.TransactionSize() != 1) {
                    return false;
                }
                const auto& tx = record.GetTransaction(0);
                const auto& table = withIndex ? tx.GetCreateIndexedTable().GetTableDescription() : tx.GetCreateTable();
                return tx.GetWorkingDir() == "/Root" && table.GetName() == "Tenant/T";
            });
            Y_DEFER { proposals.Stop().Unblock(); };
            responses.Stop().Unblock();
            const auto& proposal = WaitForRpcEvent(runtime, "CREATE proposal at SchemeShard", proposals, pending);
            const auto& tx = proposal->Get()->Record.GetTransaction(0);
            UNIT_ASSERT_VALUES_EQUAL(tx.ApplyIfSize(), 1u);
            UNIT_ASSERT(tx.GetApplyIf(0).HasSubDomainKey());
            createTenant();
        } else {
            createTenant();
            responses.Stop().Unblock();
        }

        const auto rejected = runtime.WaitFuture(pending, TableRpcWait).operation();
        CheckRpcStatus(rejected, StatusIds::OVERLOADED);
        CheckTableRpcIssue(rejected, "Target database changed after column expression validation");

        using TNavigate = NSchemeCache::TSchemeCacheNavigate;
        const auto edge = runtime.AllocateEdgeActor();
        const auto missing = Navigate(runtime, edge, request.path(), TNavigate::OpTable);
        UNIT_ASSERT_VALUES_EQUAL(missing->ResultSet.front().Status, TNavigate::EStatus::PathErrorUnknown);

        validatedDatabase.clear();
        TTableProposals retried;
        auto retryObserver = ObserveTableProposals(runtime, "Tenant/T", retried);
        CheckRpcStatus(runtime.WaitFuture(create(), TableRpcWait).operation(), StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(validatedDatabase, tenant);
        const auto table = Navigate(runtime, edge, request.path(), TNavigate::OpTable);
        const auto validated = Navigate(runtime, edge, validatedDatabase, TNavigate::OpPath);
        UNIT_ASSERT(!table->ErrorCount && table->ResultSet.front().DomainInfo);
        UNIT_ASSERT(!validated->ErrorCount && validated->ResultSet.front().DomainInfo);
        const auto& owner = table->ResultSet.front().DomainInfo->DomainKey;
        UNIT_ASSERT_VALUES_EQUAL(owner, validated->ResultSet.front().DomainInfo->DomainKey);
        UNIT_ASSERT_VALUES_EQUAL(retried.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(retried.front().ApplyIfSize(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(owner, TPathId::FromProto(retried.front().GetApplyIf(0).GetSubDomainKey()));
    }

    Y_UNIT_TEST_QUAD(CreateExpressionTableWhenTenantAppearsDuringValidation, WithRootHeader, WithIndex) {
        CheckCreateExpressionTableWhenTenantAppears(ETenantCreationPoint::DuringValidation, WithIndex,
            WithRootHeader ? "/Root" : "", /*externalSubdomains=*/true);
    }

    Y_UNIT_TEST_QUAD(CreateExpressionTableWhenTenantAppearsAfterRouting, ExternalSubdomains, WithIndex) {
        CheckCreateExpressionTableWhenTenantAppears(ETenantCreationPoint::AfterRouting, WithIndex,
            /*database=*/"", ExternalSubdomains);
    }

    Y_UNIT_TEST(TenantCreateTableWithExpressionWithoutDatabaseHeader) {
        TTenantTableRpcFixture fixture;
        auto root = MakeRpcCreateTable("RootExpressionTable");
        AddRpcDefaultColumn(root, "v", DefaultExpr);
        const auto rejected = fixture.Call(&TTableServiceStub::CreateTable, root);
        CheckRpcStatus(rejected, StatusIds::BAD_REQUEST);
        CheckTableRpcIssue(rejected, "DEFAULT expressions are disabled");

        // The tenant lies between two probes in the first directory lookup.
        auto create = MakeRpcCreateTable("Tenant/a/b/c/d/e/f/g/h/i/j/k/l/m/n/o/NewTable");
        AddRpcDefaultColumn(create, "v", DefaultExpr);

        const auto operation = fixture.Call(&TTableServiceStub::CreateTable, create);

        CheckRpcStatus(operation, StatusIds::SUCCESS);
        fixture.CheckDefaultExpression(create.path(), DefaultExpr);
    }

    Y_UNIT_TEST(TenantCreateTableWithExpressionWithRootDatabaseHeader) {
        TTenantTableRpcFixture fixture;
        auto plain = MakeRpcCreateTable("Tenant/PlainTable");
        SetOptionalUint64Column(*plain.add_columns(), "v");
        CheckRpcStatus(fixture.Call(&TTableServiceStub::CreateTable, plain, "/Root"), StatusIds::SUCCESS);

        auto create = MakeRpcCreateTable("Tenant/ExpressionTable");
        AddRpcDefaultColumn(create, "v", DefaultExpr);
        CheckRpcStatus(fixture.Call(&TTableServiceStub::CreateTable, create, "/Root"), StatusIds::SUCCESS);
        fixture.CheckDefaultExpression(create.path(), DefaultExpr);
    }

    Y_UNIT_TEST_TWIN(TenantNestedCreateTableValidationDirectoryLookup, WithTenantHeader) {
        TTenantTableRpcFixture fixture(/*useRealThreads=*/false);
        auto& runtime = fixture.Runtime();
        auto request = MakeRpcCreateTable("Tenant/NewDirectory/NewTable");
        AddRpcDefaultColumn(request, "v", DefaultExpr);

        THashMap<TActorId, TVector<TString>> lookups;
        auto navigate = runtime.AddObserver<TEvTxProxySchemeCache::TEvNavigateKeySet>([&](const auto& ev) {
            lookups[ev->Sender].push_back(ev->Get()->Request->DatabaseName);
        });
        TActorId preparation;
        auto prepared = runtime.AddObserver<NGRpcService::TEvTableExpressionsPrepared>([&](const auto& ev) {
            preparation = ev->Sender;
        });

        const TString database = WithTenantHeader ? "/Root/Tenant" : "/Root";
        auto future = NRpcService::DoLocalRpc<TCreateTableRpc>(std::move(request), database, Nothing(), runtime.GetActorSystem(0));
        const auto operation = runtime.WaitFuture(future, TableRpcWait).operation();
        UNIT_ASSERT(preparation);
        if constexpr (WithTenantHeader) {
            UNIT_ASSERT_VALUES_EQUAL(lookups[preparation].size(), 0u);
        } else {
            UNIT_ASSERT_VALUES_EQUAL(lookups[preparation], (TVector<TString>{database}));
        }
        CheckRpcStatus(operation, StatusIds::SUCCESS);
    }

    Y_UNIT_TEST(TenantAlterTableWithExpressionWithoutDatabaseHeader) {
        TTenantTableRpcFixture fixture;
        auto create = MakeRpcCreateTable("Tenant/ExistingTable");
        SetOptionalUint64Column(*create.add_columns(), "v");
        CheckRpcStatus(fixture.Call(&TTableServiceStub::CreateTable, create), StatusIds::SUCCESS);

        auto alter = MakeRpcAlterTable("Tenant/ExistingTable");
        AddRpcAlterColumn(alter, "v").mutable_default_from_expression()->set_expression(DefaultExpr);

        const auto operation = fixture.Call(&TTableServiceStub::AlterTable, alter);

        CheckRpcStatus(operation, StatusIds::SUCCESS);
        fixture.CheckDefaultExpression(alter.path(), DefaultExpr);
    }

    Y_UNIT_TEST(TenantAlterTableWithExpressionWithRootDatabaseHeader) {
        TTenantTableRpcFixture fixture(/*useRealThreads=*/false);
        auto& runtime = fixture.Runtime();
        const TString tenant = "/Root/Tenant";
        auto create = MakeRpcCreateTable("Tenant/ExistingTable");
        AddRpcDefaultColumn(create, "v", DefaultExpr);
        const auto tablePath = create.path();
        auto created = NRpcService::DoLocalRpc<TCreateTableRpc>(std::move(create), tenant, Nothing(), runtime.GetActorSystem(0));
        CheckRpcStatus(runtime.WaitFuture(created, TableRpcWait).operation(), StatusIds::SUCCESS);

        auto alter = MakeRpcAlterTable("Tenant/ExistingTable");
        AddRpcAlterColumn(alter, "v").mutable_default_from_expression()->set_expression("RandomNumber(1) * 0ul + 50ul");
        const auto operation = RunTableRpcWithoutValidation<TAlterTableRpc>(runtime, std::move(alter));
        CheckRpcStatus(operation, StatusIds::SCHEME_ERROR);
        CheckTableRpcIssue(operation, "Cannot resolve the table for column expression validation");

        Ydb::Table::DescribeTableRequest describe;
        describe.set_path(tablePath);
        auto described = NRpcService::DoLocalRpc<TDescribeTableRpc>(std::move(describe), tenant, Nothing(), runtime.GetActorSystem(0));
        const auto description = runtime.WaitFuture(described, TableRpcWait).operation();
        CheckRpcStatus(description, StatusIds::SUCCESS);
        Ydb::Table::DescribeTableResult table;
        UNIT_ASSERT(description.result().UnpackTo(&table));
        const auto* column = FindIfPtr(table.columns(), [](const auto& column) { return column.name() == "v"; });
        UNIT_ASSERT(column);
        UNIT_ASSERT(column->has_default_from_expression());
        UNIT_ASSERT_VALUES_EQUAL(column->default_from_expression().expression(), DefaultExpr);
    }

    Y_UNIT_TEST(FullBackupCollectionRestoresExpressionDefault) {
        TTestFixture fixture(DefaultExprBackupSettings());
        fixture.Exec(ValueTableDDL());
        fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");
        fixture.Exec("INSERT INTO TestTable (k, v) VALUES (2, 7ul), (3, NULL);");
        fixture.Exec(R"(
            CREATE BACKUP COLLECTION FullDefaultBackup (TABLE `/Root/TestTable`)
                WITH (STORAGE = 'cluster');
        )");
        RunBackupCollectionOperation<NYdb::NBackup::TFullBackupResponse>(
            fixture, "BACKUP FullDefaultBackup;", TBackupOperationId::FULL_BACKUP);

        fixture.Exec("INSERT INTO TestTable (k) VALUES (4);");
        fixture.Exec("DROP TABLE TestTable;");
        RunBackupCollectionOperation<NYdb::NBackup::TBackupCollectionRestoreResponse>(
            fixture, "RESTORE FullDefaultBackup;", TBackupOperationId::RESTORE);

        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "v"), DefaultExpr);
        UNIT_ASSERT_STRING_CONTAINS(fixture.ShowCreateTable("/Root/TestTable"), TStringBuilder() << "DEFAULT " << DefaultExpr);
        fixture.Check("SELECT k, v FROM TestTable ORDER BY k;", "[[1;[42u]];[2;[7u]];[3;#]]");
        fixture.Check("INSERT INTO TestTable (k) VALUES (4) RETURNING k, v;", "[[4;[42u]]]");
    }

    Y_UNIT_TEST(IncrementalBackupCollectionRestoresRowsAndFullSnapshotDefault) {
        TTestFixture fixture(DefaultExprBackupSettings());
        // The simulated runtime installs its random provider when the fixture is constructed.
        TScopedEpochRandomProvider random;
        auto& runtime = *fixture.Runner().GetTestServer().GetRuntime();
        const TString fullSnapshotDefault = "RandomNumber(1)";
        const auto insertAndReadDefault = [&](i32 key) {
            const auto query = TStringBuilder() << "INSERT INTO TestTable (k) VALUES (" << key << ") RETURNING k, v;";
            const auto result = runtime.WaitFuture(fixture.QuerySession().ExecuteQuery(query, TTxControl::NoTx()));
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            TResultSetParser parser(result.GetResultSet(0));
            UNIT_ASSERT(parser.TryNextRow());
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("k").GetInt32(), key);
            const auto value = parser.ColumnParser("v").GetOptionalUint64();
            UNIT_ASSERT(value);
            UNIT_ASSERT(!parser.TryNextRow());
            return *value;
        };

        fixture.Exec(ValueTableDDL());
        fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");
        fixture.Exec(TStringBuilder() << "ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT " << fullSnapshotDefault << ";");
        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "v"), fullSnapshotDefault);

        fixture.Exec(R"(
            CREATE BACKUP COLLECTION IncrementalDefaultBackup (TABLE `/Root/TestTable`)
                WITH (STORAGE = 'cluster', INCREMENTAL_BACKUP_ENABLED = 'true');
        )");
        RunBackupCollectionOperation<NYdb::NBackup::TFullBackupResponse>(
            fixture, "BACKUP IncrementalDefaultBackup;", TBackupOperationId::FULL_BACKUP);

        // The collection locks the table schema. The earlier default change predates the full snapshot.
        fixture.Rejects("ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT RandomNumber(1) * 0ul + 99ul;",
            "Alter schema forbidden: table is part of a backup collection");
        random.SetEpoch(1);
        const ui64 materialized = insertAndReadDefault(2);
        UNIT_ASSERT_VALUES_EQUAL(materialized >> 60, 1u);
        fixture.Exec("INSERT INTO TestTable (k, v) VALUES (3, 7ul);");

        // The backup rotates its CDC stream, whose name includes a second-resolution timestamp.
        runtime.AdvanceCurrentTime(TDuration::Seconds(1));
        RunBackupCollectionOperation<NYdb::NBackup::TIncrementalBackupResponse>(
            fixture, "BACKUP IncrementalDefaultBackup INCREMENTAL;", TBackupOperationId::INCREMENTAL_BACKUP);

        fixture.Exec("INSERT INTO TestTable (k, v) VALUES (4, 99ul);");
        random.SetEpoch(2);
        fixture.Exec("DROP TABLE TestTable;");
        RunBackupCollectionOperation<NYdb::NBackup::TBackupCollectionRestoreResponse>(
            fixture, "RESTORE IncrementalDefaultBackup;", TBackupOperationId::RESTORE);

        // RESTORE copies the full snapshot's schema and replays the incremental row changes.
        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "v"), fullSnapshotDefault);
        UNIT_ASSERT_STRING_CONTAINS(fixture.ShowCreateTable("/Root/TestTable"), TStringBuilder() << "DEFAULT " << fullSnapshotDefault);
        fixture.Check("SELECT k, v FROM TestTable ORDER BY k;", TStringBuilder() << "[[1;[42u]];[2;[" << materialized << "u]];[3;[7u]]]");
        // A value evaluated during restore would still belong to epoch 2.
        random.SetEpoch(3);
        const ui64 fresh = insertAndReadDefault(4);
        UNIT_ASSERT_VALUES_EQUAL(fresh >> 60, 3u);
        fixture.Check("SELECT k, v FROM TestTable WHERE k = 4;", TStringBuilder() << "[[4;[" << fresh << "u]]]");
    }

    Y_UNIT_TEST(PreparedInsertAfterTableRecreation) {
        TTestFixture fixture;
        fixture.Exec(ValueTableDDL());

        auto tableClient = fixture.Runner().GetTableClient();
        auto session = tableClient.CreateSession().ExtractValueSync().GetSession();
        auto prepareResult = session.PrepareDataQuery(R"(
            DECLARE $k AS Int32;
            INSERT INTO `/Root/TestTable` (k) VALUES ($k);
        )").ExtractValueSync();
        UNIT_ASSERT_C(prepareResult.IsSuccess(), prepareResult.GetIssues().ToString());
        auto prepared = prepareResult.GetQuery();
        const auto executePrepared = [&](i32 key) {
            auto params = prepared.GetParamsBuilder().AddParam("$k").Int32(key).Build().Build();
            return prepared.Execute(NYdb::NTable::TTxControl::BeginTx().CommitTx(), params).ExtractValueSync();
        };

        const auto originalResult = executePrepared(1);
        UNIT_ASSERT_C(originalResult.IsSuccess(), originalResult.GetIssues().ToString());
        fixture.Check("SELECT k, v FROM TestTable ORDER BY k;", "[[1;[42u]]]");

        const auto tableId = [&] {
            const auto describe = fixture.Runner().GetTestClient().Ls("/Root/TestTable");
            const auto& path = describe->Record.GetPathDescription().GetSelf();
            UNIT_ASSERT_C(path.GetPathId(), describe->Record.ShortDebugString());
            return path.GetPathId();
        };
        const auto oldTableId = tableId();
        const TString replacement = "RandomNumber(1) * 0ul + 84ul";
        fixture.Exec("DROP TABLE TestTable;");
        fixture.Exec(DefaultExprDDL(TStringBuilder() << "v Uint64 DEFAULT " << replacement));
        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "v"), replacement);
        UNIT_ASSERT_VALUES_UNEQUAL(tableId(), oldTableId);

        const auto result = executePrepared(2);
        if (result.IsSuccess()) {
            fixture.Check("SELECT k, v FROM TestTable ORDER BY k;", "[[2;[84u]]]");
        } else {
            const auto status = result.GetStatus();
            const auto& issues = result.GetIssues();
            const bool missingQuery = status == EStatus::NOT_FOUND && issues.ToString().find("Query not found:") != std::string::npos;
            const bool invalidated = status == EStatus::ABORTED && HasIssue(issues, NYql::TIssuesIds::KIKIMR_QUERY_INVALIDATED);
            UNIT_ASSERT_C(missingQuery || invalidated, status << ": " << issues.ToString());
            fixture.Check("SELECT k, v FROM TestTable ORDER BY k;", "[]");
        }
        fixture.Check("INSERT INTO TestTable (k) VALUES (3) RETURNING k, v;", "[[3;[84u]]]");
    }

    Y_UNIT_TEST_TWIN(PreparedInsertIsRecompiledAfterDefaultChange, DropDefault) {
        TTestFixture fixture;
        fixture.Exec(ValueTableDDL());

        auto tableClient = fixture.Runner().GetTableClient();
        auto tableSession = tableClient.CreateSession().ExtractValueSync().GetSession();
        auto prepareResult = tableSession.PrepareDataQuery(R"(
            DECLARE $k AS Int32;
            INSERT INTO `/Root/TestTable` (k) VALUES ($k);
        )").ExtractValueSync();
        UNIT_ASSERT_C(prepareResult.IsSuccess(), prepareResult.GetIssues().ToString());
        auto prepared = prepareResult.GetQuery();

        const auto executePrepared = [&](i32 key) {
            auto params = prepared.GetParamsBuilder()
                .AddParam("$k").Int32(key).Build()
                .Build();
            auto result = prepared.Execute(
                NYdb::NTable::TTxControl::BeginTx().CommitTx(), params).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };

        executePrepared(1);
        if (DropDefault) {
            fixture.Exec("ALTER TABLE TestTable ALTER COLUMN v DROP DEFAULT;");
            const auto column = fixture.ColumnDesc("/Root/TestTable", "v");
            UNIT_ASSERT_C(!column.HasDefaultFromExpression() && !column.HasDefaultFromLiteral(), column.ShortDebugString());
        } else {
            fixture.Exec("ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT 8ul;");
        }
        executePrepared(2);

        fixture.Check("SELECT k, v FROM TestTable ORDER BY k;",
            DropDefault ? "[[1;[42u]];[2;#]]" : "[[1;[42u]];[2;[8u]]]");

        const TString replacement = "RandomNumber(1) * 0ul + 9ul";
        fixture.Exec(TStringBuilder() << "ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT " << replacement << ";");
        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "v"), replacement);
        executePrepared(3);
        fixture.Check("SELECT k, v FROM TestTable ORDER BY k;", DropDefault
            ? "[[1;[42u]];[2;#];[3;[9u]]]"
            : "[[1;[42u]];[2;[8u]];[3;[9u]]]");
    }

    Y_UNIT_TEST(CachedWriteStopsUsingReplacedDefault) {
        TTestFixture fixture;
        fixture.Exec(ValueTableDDL());
        auto session = fixture.Runner().GetTableClient().CreateSession().ExtractValueSync().GetSession();
        const TString query = R"(
            DECLARE $k AS Int32;
            INSERT INTO TestTable (k) VALUES ($k);
        )";
        const auto settings = NYdb::NTable::TExecDataQuerySettings().KeepInQueryCache(true)
            .CollectQueryStats(NYdb::NTable::ECollectQueryStatsMode::Basic);
        const auto fromCache = [&](i32 key) {
            auto params = TParamsBuilder().AddParam("$k").Int32(key).Build().Build();
            auto result = session.ExecuteDataQuery(query, NYdb::NTable::TTxControl::BeginTx().CommitTx(), params, settings)
                .ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT(result.GetStats().has_value());
            return TProtoAccessor::GetProto(*result.GetStats()).compilation().from_cache();
        };

        UNIT_ASSERT(!fromCache(1));
        UNIT_ASSERT(fromCache(2));
        fixture.Exec("ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT RandomNumber(1) * 0ul + 50ul;");
        UNIT_ASSERT(!fromCache(3));
        fixture.Check("SELECT k, v FROM TestTable ORDER BY k;", "[[1;[42u]];[2;[42u]];[3;[50u]]]");
    }

    Y_UNIT_TEST(AlterOnGeneratedColumnRejected) {
        TTestFixture fixture(TFixtureOptions{.GeneratedStored = true});
        fixture.Exec(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                g Int32 GENERATED ALWAYS AS (k + 1) STORED,
                PRIMARY KEY (k)
            );
        )");

        fixture.Rejects(TStringBuilder()
                << "ALTER TABLE TestTable ALTER COLUMN g SET DEFAULT " << DefaultExpr << ";",
            "DEFAULT of GENERATED column");
        fixture.Rejects("ALTER TABLE TestTable ALTER COLUMN g DROP DEFAULT;", "DEFAULT of GENERATED column");
    }

    Y_UNIT_TEST(SetDefaultExprOnSerialColumnRejected) {
        TTestFixture fixture;
        fixture.Exec("CREATE TABLE TestTable (k Serial, v Int32, PRIMARY KEY (k));");

        fixture.Rejects(TStringBuilder()
                << "ALTER TABLE TestTable ALTER COLUMN k SET DEFAULT " << DefaultExpr << ";",
            "serial/sequence column");
    }

    Y_UNIT_TEST(ShowCreateTable) {
        TTestFixture fixture;
        fixture.Exec(ValueTableDDL());

        const std::string ddl = fixture.ShowCreateTable("/Root/TestTable");
        UNIT_ASSERT_STRING_CONTAINS(ddl, TStringBuilder() << "DEFAULT " << DefaultExpr);
    }

    Y_UNIT_TEST(ShowCreateTableReplay) {
        TTestFixture fixture;
        fixture.Exec(ValueTableDDL());

        const auto origin = fixture.ColumnDesc("/Root/TestTable", "v").GetDefaultFromExpression();
        const std::string ddl = fixture.ShowCreateTable("/Root/TestTable");

        fixture.Exec("DROP TABLE TestTable;");
        fixture.Exec(ddl);

        const auto replayed = fixture.ColumnDesc("/Root/TestTable", "v").GetDefaultFromExpression();
        UNIT_ASSERT_VALUES_EQUAL(replayed.GetExprText(), origin.GetExprText());
        UNIT_ASSERT_VALUES_EQUAL(replayed.GetStored(), origin.GetStored());
        UNIT_ASSERT_VALUES_EQUAL(replayed.GetWritable(), origin.GetWritable());

        fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");
        fixture.Check("SELECT k, v FROM TestTable;", "[[1;[42u]]]");
    }

    Y_UNIT_TEST_TWIN(DescribeTableWithExpressionDefault, WithSequenceValue) {
        TTestFixture fixture;
        if constexpr (WithSequenceValue) {
            fixture.Exec(R"(
                CREATE TABLE TestTable (
                    k Serial,
                    v Uint64 DEFAULT RandomNumber(1) * 0ul + 42ul,
                    PRIMARY KEY (k)
                );
            )");
        } else {
            fixture.Exec(ValueTableDDL());
        }

        auto tableClient = fixture.Runner().GetTableClient();
        auto session = tableClient.GetSession().GetValueSync().GetSession();
        auto describe = session.DescribeTable("/Root/TestTable",
            NYdb::NTable::TDescribeTableSettings().WithSetVal(WithSequenceValue)).GetValueSync();
        UNIT_ASSERT_C(describe.IsSuccess(), describe.GetIssues().ToString());

        const auto& proto = NYdb::TProtoAccessor::GetProto(describe.GetTableDescription());
        bool found = false;
        for (const auto& column : proto.columns()) {
            if (column.name() != "v") {
                continue;
            }
            found = true;
            UNIT_ASSERT_C(column.has_default_from_expression(), column.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL(column.default_from_expression().expression(), DefaultExpr);
        }
        UNIT_ASSERT_C(found, "column v not found in DescribeTable");

        if constexpr (WithSequenceValue) {
            const auto columns = describe.GetTableDescription().GetTableColumns();
            const auto serial = std::find_if(columns.begin(), columns.end(), [](const auto& column) {
                return column.Name == "k";
            });
            UNIT_ASSERT(serial != columns.end());
            UNIT_ASSERT(serial->SequenceDescription);
            UNIT_ASSERT_VALUES_EQUAL(serial->SequenceDescription->Name, "_serial_column_k");
            UNIT_ASSERT(serial->SequenceDescription->StartValue);
            UNIT_ASSERT_VALUES_EQUAL(*serial->SequenceDescription->StartValue, 1);
        }
    }

    Y_UNIT_TEST(DumpDescribeRejectsDefaultExpression) {
        TTestFixture fixture;
        fixture.Exec(ValueTableDDL());
        auto session = fixture.Runner().GetTableClient().CreateSession().ExtractValueSync().GetSession();
        auto describe = session.DescribeTable("/Root/TestTable",
            NYdb::NTable::TDescribeTableSettings().RequestType("dump")).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(describe.GetStatus(), EStatus::UNSUPPORTED, describe.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(describe.GetIssues().ToString(), "/Root/TestTable");
        UNIT_ASSERT_STRING_CONTAINS(describe.GetIssues().ToString(),
            "exporting tables with DEFAULT expressions is not supported");
    }

    Y_UNIT_TEST(SurvivesSchemeShardRestart) {
        TTestFixture fixture;
        const TString expression = DefaultExpr;
        fixture.Exec(DefaultExprDDL(TStringBuilder() << "v Uint64 DEFAULT " << expression));

        fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");
        fixture.RestartSchemeShard("/Root/TestTable");

        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "v"), expression);
        fixture.Exec("INSERT INTO TestTable (k) VALUES (2);");
        fixture.Check("SELECT k, v FROM TestTable ORDER BY k;", "[[1;[42u]];[2;[42u]]]");
    }

    Y_UNIT_TEST(StoredDefaultTypesAfterReload) {
        TTestFixture fixture;
        fixture.Exec(R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                d Decimal(22, 9) NOT NULL DEFAULT
                    IF(RandomNumber(1) * 0ul = 0ul, Decimal("12.34", 22, 9), Decimal("0", 22, 9)),
                s String NOT NULL DEFAULT IF(RandomNumber(1) * 0ul = 0ul, "bytes", ""),
                u Utf8 NOT NULL DEFAULT Unicode::ToLower(IF(RandomNumber(1) * 0ul = 0ul, "MiXeD"u, ""u)),
                dt Date NOT NULL DEFAULT IF(RandomNumber(1) * 0ul = 0ul, Date("2021-01-01"), Date("2020-01-01")),
                ts Datetime NOT NULL DEFAULT IF(RandomNumber(1) * 0ul = 0ul,
                    Datetime("2021-01-01T01:02:03Z"), Datetime("2020-01-01T00:00:00Z")),
                stamp Timestamp NOT NULL DEFAULT IF(RandomNumber(1) * 0ul = 0ul,
                    Timestamp("2021-01-01T01:02:03.123456Z"), Timestamp("2020-01-01T00:00:00Z")),
                span Interval NOT NULL DEFAULT IF(RandomNumber(1) * 0ul = 0ul, Interval("PT2H"), Interval("PT1H")),
                id Uuid NOT NULL DEFAULT IF(RandomNumber(1) * 0ul = 0ul,
                    Uuid("550e8400-e29b-41d4-a716-446655440000"), Uuid("5b99a330-04ef-4f1a-9b64-ba6d5f44eafe")),
                n DyNumber NOT NULL DEFAULT IF(RandomNumber(1) * 0ul = 0ul, DyNumber("15.15"), DyNumber("60.5")),
                j JsonDocument NOT NULL DEFAULT IF(RandomNumber(1) * 0ul = 0ul, JsonDocument("[14]"), JsonDocument("[]")),
                i8 Int8 NOT NULL DEFAULT IF(RandomNumber(1) * 0ul = 0ul, Int8("-100"), Int8("0")),
                i16 Int16 NOT NULL DEFAULT IF(RandomNumber(1) * 0ul = 0ul, Int16("-200"), Int16("0")),
                i32 Int32 NOT NULL DEFAULT IF(RandomNumber(1) * 0ul = 0ul, -300, 0),
                i64 Int64 NOT NULL DEFAULT IF(RandomNumber(1) * 0ul = 0ul, Int64("-400"), Int64("0")),
                u8 Uint8 NOT NULL DEFAULT IF(RandomNumber(1) * 0ul = 0ul, Uint8("10"), Uint8("0")),
                u16 Uint16 NOT NULL DEFAULT IF(RandomNumber(1) * 0ul = 0ul, Uint16("20"), Uint16("0")),
                u32 Uint32 NOT NULL DEFAULT IF(RandomNumber(1) * 0ul = 0ul, 30u, 0u),
                f Float NOT NULL DEFAULT IF(RandomNumber(1) * 0ul = 0ul, 1.5f, 0.0f),
                dbl Double NOT NULL DEFAULT IF(RandomNumber(1) * 0ul = 0ul, 2.5, 0.0),
                dt32 Date32 NOT NULL DEFAULT IF(RandomNumber(1) * 0ul = 0ul,
                    Date32("2021-01-01"), Date32("2020-01-01")),
                ts64 Datetime64 NOT NULL DEFAULT IF(RandomNumber(1) * 0ul = 0ul,
                    Datetime64("2021-01-01T00:00:00Z"), Datetime64("2020-01-01T00:00:00Z")),
                stamp64 Timestamp64 NOT NULL DEFAULT IF(RandomNumber(1) * 0ul = 0ul,
                    Timestamp64("2021-01-01T00:00:00.000000Z"), Timestamp64("2020-01-01T00:00:00.000000Z")),
                span64 Interval64 NOT NULL DEFAULT IF(RandomNumber(1) * 0ul = 0ul, Interval64("P1D"), Interval64("PT1H")),
                json_text Json NOT NULL DEFAULT IF(RandomNumber(1) * 0ul = 0ul, Json("[0]"), Json("[]")),
                yson_text Yson NOT NULL DEFAULT IF(RandomNumber(1) * 0ul = 0ul, Yson("[1]"), Yson("[]")),
                PRIMARY KEY (k)
            );
        )");
        fixture.RestartSchemeShard("/Root/TestTable");
        for (TStringBuf name : {"d", "s", "u", "dt", "ts", "stamp", "span", "id", "n", "j",
                "i8", "i16", "i32", "i64", "u8", "u16", "u32", "f", "dbl",
                "dt32", "ts64", "stamp64", "span64", "json_text", "yson_text"}) {
            const auto column = fixture.ColumnDesc("/Root/TestTable", TString(name));
            UNIT_ASSERT_C(column.HasDefaultFromExpression(), column.ShortDebugString());
            UNIT_ASSERT(column.GetDefaultFromExpression().GetStored());
            UNIT_ASSERT(column.GetDefaultFromExpression().GetWritable());
        }

        fixture.Exec("INSERT INTO TestTable (k) VALUES (1);");
        fixture.Check("SELECT d, s, u, dt, ts, stamp, span FROM TestTable;",
            R"([["12.34";"bytes";"mixed";18628u;1609462923u;1609462923123456u;7200000000]])");
        fixture.Check("SELECT i8, i16, i32, i64, u8, u16, u32, f, dbl FROM TestTable;",
            "[[-100;-200;-300;-400;10u;20u;30u;1.5;2.5]]");
        fixture.Check("SELECT dt32, ts64, stamp64, span64, json_text, yson_text FROM TestTable;",
            R"([[18628;1609459200;1609459200000000;86400000000;"[0]";"[1]"]])");
        auto result = fixture.QuerySession().ExecuteQuery("SELECT id, n, j FROM TestTable;",
            TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        TResultSetParser parser(result.GetResultSet(0));
        UNIT_ASSERT(parser.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("id").GetUuid().ToString(), "550e8400-e29b-41d4-a716-446655440000");
        UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("n").GetDyNumber(), ".1515e2");
        UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("j").GetJsonDocument(), "[14]");
        UNIT_ASSERT(!parser.TryNextRow());
    }

    Y_UNIT_TEST(CopyAndTruncatePreserveExpressionDefault) {
        TTestFixture fixture;
        fixture.Exec(DmlMatrixDDL(ESecondaryIndexKind::Sync));
        fixture.Exec("INSERT INTO TestTable (k, other) VALUES (1, 10);");
        fixture.Exec("INSERT INTO TestTable (k, other, v) VALUES (2, 20, 7ul);");
        auto session = fixture.Runner().GetTableClient().CreateSession().ExtractValueSync().GetSession();
        auto copy = session.CopyTable("/Root/TestTable", "/Root/Copy").ExtractValueSync();
        UNIT_ASSERT_C(copy.IsSuccess(), copy.GetIssues().ToString());
        AssertFromExpression(fixture.ColumnDesc("/Root/Copy", "v"), DefaultExpr);
        UNIT_ASSERT_STRING_CONTAINS(fixture.ShowCreateTable("/Root/Copy"), TStringBuilder() << "DEFAULT " << DefaultExpr);

        const TString original = "[[1;[10];[42u]];[2;[20];[7u]]]";
        fixture.Check("SELECT k, other, v FROM Copy ORDER BY k;", original);
        fixture.Check("SELECT k, other, v FROM Copy VIEW idx_v ORDER BY k;", original);
        fixture.Exec("TRUNCATE TABLE Copy;");
        fixture.Check("SELECT k, v FROM Copy;", "[]");
        fixture.Check("SELECT k, v FROM Copy VIEW idx_v;", "[]");
        fixture.Check("INSERT INTO Copy (k, other) VALUES (3, 30) RETURNING k, other, v;", "[[3;[30];[42u]]]");
        fixture.Check("SELECT k, other, v FROM Copy VIEW idx_v WHERE v = 42ul;", "[[3;[30];[42u]]]");
        fixture.Check("SELECT k, other, v FROM TestTable ORDER BY k;", original);
        fixture.Check("SELECT k, other, v FROM TestTable VIEW idx_v ORDER BY k;", original);
    }

    Y_UNIT_TEST_TWIN(StreamExecuteQueryMaterializesDefault, EnableStreamWrite) {
        auto appConfig = DefaultExprAppConfig();
        appConfig.MutableTableServiceConfig()->SetEnableStreamWrite(EnableStreamWrite);
        TTestFixture fixture(TKikimrSettings(appConfig).SetWithSampleTables(false));
        fixture.Exec(DmlMatrixDDL(ESecondaryIndexKind::Sync));
        auto client = fixture.Runner().GetQueryClient();
        auto iterator = client.StreamExecuteQuery(R"(
            INSERT INTO TestTable (k, other) VALUES (1, 10) RETURNING k, other, v;
        )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        CompareYson("[[1;[10];[42u]]]", StreamResultToYson(iterator));
        fixture.Check("SELECT k, other, v FROM TestTable VIEW idx_v;", "[[1;[10];[42u]]]");
    }

    Y_UNIT_TEST(ReadsUseStoredValuesAfterDefaultChanges) {
        TTestFixture fixture;
        fixture.Exec(ValueTableDDL());
        fixture.Exec("INSERT INTO TestTable (k, other) VALUES (1, 10);");
        fixture.Exec("INSERT INTO TestTable (k, other, v) VALUES (2, 20, NULL), (3, 30, 7ul);");
        fixture.Exec(R"(
            ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT Ensure(RandomNumber(1), false, "default ran");
        )");
        fixture.RestartSchemeShard("/Root/TestTable");

        fixture.Check("SELECT * FROM TestTable ORDER BY k;", "[[1;[10];[42u]];[2;[20];#];[3;[30];[7u]]]");
        fixture.Check(R"(
            SELECT v, COUNT(*) FROM TestTable WHERE v IS NOT NULL
            GROUP BY v HAVING COUNT(*) = 1u ORDER BY v;
        )", "[[[7u];1u];[[42u];1u]]");
        fixture.Check(R"(
            $rows = SELECT k, v FROM TestTable WHERE v IS NOT NULL;
            SELECT l.k, r.v, ROW_NUMBER() OVER (ORDER BY r.v) AS pos
            FROM $rows AS l INNER JOIN $rows AS r ON l.k = r.k
            ORDER BY pos;
        )", "[[3;[7u];1u];[1;[42u];2u]]");

        auto session = fixture.Runner().GetTableClient().CreateSession().ExtractValueSync().GetSession();
        auto settings = NYdb::NTable::TReadTableSettings().Ordered().AppendColumns("k").AppendColumns("v");
        auto iterator = session.ReadTable("/Root/TestTable", settings).ExtractValueSync();
        CompareYson("[[[1];[42u]];[[2];#];[[3];[7u]]]", StreamResultToYson(iterator));
    }

    Y_UNIT_TEST(BulkUpsert) {
        TTestFixture fixture;
        fixture.Exec(DefaultExprDDL("v Uint64"));

        auto tableClient = fixture.Runner().GetTableClient();
        const auto upsertKeyOnly = [&](i32 key) {
            NYdb::TValueBuilder rows;
            rows.BeginList()
                .AddListItem().BeginStruct()
                    .AddMember("k").Int32(key)
                    .AddMember("other").OptionalInt32(key * 10)
                .EndStruct()
                .EndList();
            return tableClient.BulkUpsert("/Root/TestTable", rows.Build()).ExtractValueSync();
        };

        auto result = upsertKeyOnly(1);
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        fixture.Exec(TStringBuilder() << "ALTER TABLE TestTable ALTER COLUMN v SET DEFAULT " << DefaultExpr << ";");
        AssertFromExpression(fixture.ColumnDesc("/Root/TestTable", "v"), DefaultExpr);
        result = upsertKeyOnly(2);
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Missing default columns: v");

        {
            NYdb::TValueBuilder rows;
            rows.BeginList()
                .AddListItem().BeginStruct()
                    .AddMember("k").Int32(2)
                    .AddMember("v").OptionalUint64(7)
                .EndStruct()
                .EndList();
            auto result = tableClient.BulkUpsert("/Root/TestTable", rows.Build()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        fixture.Exec("ALTER TABLE TestTable ALTER COLUMN v DROP DEFAULT;");
        for (i32 key : {2, 3}) {
            result = upsertKeyOnly(key);
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
        fixture.Check("SELECT k, other, v FROM TestTable ORDER BY k;", "[[1;[10];#];[2;[20];[7u]];[3;[30];#]]");
    }

    Y_UNIT_TEST(BulkUpsertWithMixedExpressionAndLiteralDefaults) {
        TTestFixture fixture;
        fixture.Exec(TStringBuilder() << R"(
            CREATE TABLE TestTable (
                k Int32 NOT NULL,
                expr Uint64 DEFAULT )" << DefaultExpr << R"(,
                literal Uint64,
                PRIMARY KEY (k)
            );
        )");
        fixture.Exec("ALTER TABLE TestTable ALTER COLUMN literal SET DEFAULT 8ul;");

        auto tableClient = fixture.Runner().GetTableClient();
        {
            NYdb::TValueBuilder rows;
            rows.BeginList()
                .AddListItem().BeginStruct().AddMember("k").Int32(1).EndStruct()
                .EndList();
            auto result = tableClient.BulkUpsert("/Root/TestTable", rows.Build()).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "expr");
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "literal");
        }
        {
            NYdb::TValueBuilder rows;
            rows.BeginList()
                .AddListItem().BeginStruct()
                    .AddMember("k").Int32(2)
                    .AddMember("expr").OptionalUint64(20)
                .EndStruct()
                .EndList();
            auto result = tableClient.BulkUpsert("/Root/TestTable", rows.Build()).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Missing default columns: literal");
        }
        {
            NYdb::TValueBuilder rows;
            rows.BeginList()
                .AddListItem().BeginStruct()
                    .AddMember("k").Int32(3)
                    .AddMember("literal").OptionalUint64(30)
                .EndStruct()
                .EndList();
            auto result = tableClient.BulkUpsert("/Root/TestTable", rows.Build()).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Missing default columns: expr");
        }
        {
            NYdb::TValueBuilder rows;
            rows.BeginList()
                .AddListItem().BeginStruct()
                    .AddMember("k").Int32(4)
                    .AddMember("expr").OptionalUint64(40)
                    .AddMember("literal").OptionalUint64(50)
                .EndStruct()
                .EndList();
            auto result = tableClient.BulkUpsert("/Root/TestTable", rows.Build()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        fixture.Check("SELECT k, expr, literal FROM TestTable;", "[[4;[40u];[50u]]]");
    }
}

}   // namespace NKikimr::NKqp
