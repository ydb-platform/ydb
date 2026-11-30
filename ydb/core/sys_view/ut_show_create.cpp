#include <ydb/core/kqp/common/simple/temp_tables.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/sys_view/ut_common.h>
#include <ydb/core/ydb_convert/table_description.h>

#include <ydb/library/testlib/common/test_utils.h>

#include <ydb/public/lib/ydb_cli/dump/util/query_utils.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>

#include <yql/essentials/sql/v1/lexer/antlr4/lexer.h>
#include <yql/essentials/sql/v1/lexer/lexer.h>

#include <util/string/cast.h>
#include <util/string/subst.h>

namespace NKikimr {
namespace NSysView {

using namespace NYdb;
using namespace NYdb::NDump;

namespace {

struct TChangefeedTopicSettings {
    TDuration RetentionPeriod;
    ui64 MinActivePartitions = 0;
    ui64 MaxActivePartitions = 0;
    NTopic::EAutoPartitioningStrategy AutoPartitioningStrategy = NTopic::EAutoPartitioningStrategy::Unspecified;
    TDuration AutoPartitioningStabilizationWindow;
    ui32 AutoPartitioningUpUtilizationPercent = 0;
    ui32 AutoPartitioningDownUtilizationPercent = 0;
    std::optional<size_t> InitialPartitionCount;

    bool operator==(const TChangefeedTopicSettings& other) const {
        return RetentionPeriod == other.RetentionPeriod
            && MinActivePartitions == other.MinActivePartitions
            && MaxActivePartitions == other.MaxActivePartitions
            && AutoPartitioningStrategy == other.AutoPartitioningStrategy
            && AutoPartitioningStabilizationWindow == other.AutoPartitioningStabilizationWindow
            && AutoPartitioningUpUtilizationPercent == other.AutoPartitioningUpUtilizationPercent
            && AutoPartitioningDownUtilizationPercent == other.AutoPartitioningDownUtilizationPercent
            && InitialPartitionCount == other.InitialPartitionCount;
    }

    TString DebugString() const {
        return TStringBuilder()
            << "{ retention_us: " << RetentionPeriod.MicroSeconds()
            << ", min_active_partitions: " << MinActivePartitions
            << ", max_active_partitions: " << MaxActivePartitions
            << ", auto_partitioning_strategy: " << static_cast<ui32>(AutoPartitioningStrategy)
            << ", auto_partitioning_stabilization_window_us: " << AutoPartitioningStabilizationWindow.MicroSeconds()
            << ", auto_partitioning_up_utilization_percent: " << AutoPartitioningUpUtilizationPercent
            << ", auto_partitioning_down_utilization_percent: " << AutoPartitioningDownUtilizationPercent
            << ", initial_partition_count: "
            << (InitialPartitionCount ? ToString(*InitialPartitionCount) : TString("not compared"))
            << " }";
    }
};

struct TChangefeedRoundTripSpec {
    TString Name;
    bool CompareInitialPartitionCount = true;
};

class TShowCreateChecker {
public:

    explicit TShowCreateChecker(TTestEnv& env)
        : Env(env)
        , Runtime(*Env.GetServer().GetRuntime())
        , QueryClient(NQuery::TQueryClient(Env.GetDriver()))
        , Session(QueryClient.GetSession().GetValueSync().GetSession())
    {
        Runtime.GetAppData().FeatureFlags.SetDisableOldSecretCreation(false);
        CreateTier("tier1");
        CreateTier("tier2");
    }

    void WaitForCdcStreamReady(const TString& streamPath) {
        for (int i = 0; i < 60; ++i) {
            auto pathDesc = DescribePath(Runtime, TString(streamPath));
            if (pathDesc.HasCdcStreamDescription()
                && pathDesc.GetCdcStreamDescription().GetState() == NKikimrSchemeOp::ECdcStreamStateReady)
            {
                return;
            }
            Sleep(TDuration::MilliSeconds(500));
        }
        UNIT_FAIL("Timed out waiting for CDC stream to become ready: " << streamPath);
    }

    std::string ShowCreateTable(NQuery::TSession& session, const std::string& tableName) {
        return ShowCreate(session, "TABLE", tableName);
    }

    std::string ShowCreateExternalDataSource(NQuery::TSession& session, const std::string& dataSourceName) {
        return ShowCreate(session, "EXTERNAL DATA SOURCE", dataSourceName);
    }

    std::string ShowCreateExternalTable(NQuery::TSession& session, const std::string& tableName) {
        return ShowCreate(session, "EXTERNAL TABLE", tableName);
    }

    void CheckShowCreateTable(const std::string& query, const std::string& tableName, TString formatQuery = "",
            bool temporary = false, bool initialScan = false, std::string_view replayPrefix = {}) {
        auto session = QueryClient.GetSession().GetValueSync().GetSession();

        ExecuteQuery(session, query);
        auto showCreateTableQuery = ShowCreateTable(session, tableName);

        if (formatQuery) {
            TString normalizedFormatQuery = NormalizeWhitespaceInQuery(UnescapeC(formatQuery));
            TString normalizedShowCreateTableQuery = NormalizeWhitespaceInQuery(UnescapeC(showCreateTableQuery));
            UNIT_ASSERT_STRINGS_EQUAL(normalizedFormatQuery, normalizedShowCreateTableQuery);
        }

        if (initialScan) {
            return;
        }

        std::optional<TString> tempDir = std::nullopt;
        if (temporary) {
            auto res = Env.GetClient().Ls("/Root/.tmp/sessions");
            UNIT_ASSERT(res);
            UNIT_ASSERT(res->Record.HasPathDescription());
            UNIT_ASSERT(res->Record.GetPathDescription().ChildrenSize() == 1);
            tempDir = res->Record.GetPathDescription().GetChildren(0).GetName();
        }

        auto describeResultOrig = DescribeTable(tableName, tempDir);

        DropTable(session, tableName);

        const auto replayQuery = std::format("{}{}", replayPrefix, showCreateTableQuery);
        ExecuteQuery(session, replayQuery);
        auto describeResultNew = DescribeTable(tableName, tempDir);

        DropTable(session, tableName);

        CompareDescriptions(describeResultOrig, describeResultNew, replayQuery);
    }

    void CheckChangefeedRoundTrip(const std::string& query, const std::string& tableName,
            const std::string& changefeedName, const std::string& alterTopicQuery = {},
            bool compareInitialPartitionCount = true)
    {
        CheckChangefeedsRoundTrip(query, tableName,
            {{TString(changefeedName), compareInitialPartitionCount}}, alterTopicQuery);
    }

    void CheckChangefeedsRoundTrip(const std::string& query, const std::string& tableName,
            const TVector<TChangefeedRoundTripSpec>& changefeeds,
            const std::string& alterTopicQuery = {})
    {
        ExecuteQuery(Session, query);

        for (const auto& changefeed : changefeeds) {
            WaitForCdcStreamReady(TStringBuilder() << "/Root/" << tableName << "/" << changefeed.Name);
        }

        if (!alterTopicQuery.empty()) {
            ExecuteQuery(Session, alterTopicQuery);
        }

        const auto originalTableDescription = DescribeTable(tableName);
        TVector<TChangefeedTopicSettings> originalTopicSettings;
        originalTopicSettings.reserve(changefeeds.size());
        for (const auto& changefeed : changefeeds) {
            const TString topicPath = TStringBuilder() << "/Root/" << tableName << "/" << changefeed.Name;
            originalTopicSettings.push_back(
                DescribeTopicSettings(topicPath, changefeed.CompareInitialPartitionCount));
        }
        const auto showCreateTableQuery = ShowCreateTable(Session, tableName);

        DropTable(Session, tableName);
        ExecuteDdlStatements(TString(showCreateTableQuery));
        for (const auto& changefeed : changefeeds) {
            WaitForCdcStreamReady(TStringBuilder() << "/Root/" << tableName << "/" << changefeed.Name);
        }

        const auto recreatedTableDescription = DescribeTable(tableName);

        CompareDescriptions(originalTableDescription, recreatedTableDescription, showCreateTableQuery);
        for (size_t i = 0; i < changefeeds.size(); ++i) {
            const auto& changefeed = changefeeds[i];
            const TString topicPath = TStringBuilder() << "/Root/" << tableName << "/" << changefeed.Name;
            const auto recreatedTopicSettings =
                DescribeTopicSettings(topicPath, changefeed.CompareInitialPartitionCount);
            UNIT_ASSERT_C(originalTopicSettings[i] == recreatedTopicSettings,
                "Changefeed topic settings differ after SHOW CREATE TABLE round-trip"
                << "\nChangefeed: " << changefeed.Name
                << "\nOriginal: " << originalTopicSettings[i].DebugString()
                << "\nRecreated: " << recreatedTopicSettings.DebugString()
                << "\nDDL:\n" << showCreateTableQuery);
        }

        DropTable(Session, tableName);
    }

    // Checks that the view created from the description provided by the `SHOW CREATE VIEW` statement
    // can be used to create a view with a description equal to the original.
    void CheckShowCreateView(const std::string& query, const std::string& viewName, const std::string& formatQuery = "") {
        ExecuteQuery(Session, query);
        auto showCreateViewResult = ShowCreateView(Session, viewName);

        if (!formatQuery.empty()) {
            TString normalizedFormatQuery = NormalizeWhitespaceInQuery(UnescapeC(formatQuery));
            TString normalizedShowCreateViewQuery = NormalizeWhitespaceInQuery(UnescapeC(showCreateViewResult));
            UNIT_ASSERT_STRINGS_EQUAL(normalizedFormatQuery, normalizedShowCreateViewQuery);
        }

        const auto originalDescription = CanonizeViewDescription(DescribeView(viewName));

        DropView(Session, viewName);
        ExecuteQuery(Session, showCreateViewResult);

        const auto newDescription = CanonizeViewDescription(DescribeView(viewName));

        CompareDescriptions(originalDescription, newDescription, showCreateViewResult);
        DropView(Session, viewName);
    }

private:

    void ExecuteDdlStatements(const TString& query) {
        NSQLTranslationV1::TLexers lexers;
        lexers.Antlr4 = NSQLTranslationV1::MakeAntlr4LexerFactory();

        TVector<TString> statements;
        NYql::TIssues issues;
        UNIT_ASSERT_C(NSQLTranslationV1::SplitQueryToStatements(
            query, NSQLTranslationV1::MakeLexer(lexers, false), statements, issues), issues.ToString());
        UNIT_ASSERT(!statements.empty());

        for (const auto& statement : statements) {
            ExecuteQuery(Session, statement);
        }
    }

    void CreateTier(const std::string& tierName) {
        ExecuteQuery(Session, std::format(R"(
            UPSERT OBJECT `accessKey` (TYPE SECRET) WITH (value = `secretAccessKey`);
            UPSERT OBJECT `secretKey` (TYPE SECRET) WITH (value = `fakeSecret`);
            CREATE EXTERNAL DATA SOURCE `{}` WITH (
                SOURCE_TYPE = "ObjectStorage",
                LOCATION = "http://fake.fake/olap-{}",
                AUTH_METHOD = "AWS",
                AWS_ACCESS_KEY_ID_SECRET_NAME = "accessKey",
                AWS_SECRET_ACCESS_KEY_SECRET_NAME = "secretKey",
                AWS_REGION = "ru-central1"
            );
        )", tierName, tierName));
    }

    Ydb::Table::DescribeTableResult DescribeTable(const std::string& tableName, std::optional<TString> sessionId = std::nullopt) {

        auto describeTable = [this](TString&& path) {
            auto pathDescription = DescribePath(Runtime, std::move(path));

            if (pathDescription.HasColumnTableDescription()) {
                const auto& tableDescription = pathDescription.GetColumnTableDescription();
                return *GetScheme(tableDescription);
            }

            if (!pathDescription.HasTable()) {
                UNIT_FAIL("Invalid path type: " << pathDescription.GetSelf().GetPathType());
            }

            const auto& tableDescription = pathDescription.GetTable();
            return *GetScheme(tableDescription);
        };

        auto tablePath = TString(tableName);
        if (!IsStartWithSlash(tablePath)) {
            tablePath = CanonizePath(JoinPath({"/Root", tablePath}));
        }
        if (sessionId.has_value()) {
            tablePath = NKqp::GetTempTablePath("Root", sessionId.value(), tablePath);
        }
        auto tableDesc = describeTable(std::move(tablePath));

        return tableDesc;
    }

    TChangefeedTopicSettings DescribeTopicSettings(const TString& topicPath, bool includeInitialPartitionCount) {
        NTopic::TTopicClient topicClient(Env.GetDriver(), NTopic::TTopicClientSettings().Database("/Root"));
        auto result = topicClient.DescribeTopic(topicPath).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        const auto& description = result.GetTopicDescription();
        const auto& partitioningSettings = description.GetPartitioningSettings();

        TChangefeedTopicSettings settings;
        settings.RetentionPeriod = description.GetRetentionPeriod();
        settings.MinActivePartitions = partitioningSettings.GetMinActivePartitions();
        settings.MaxActivePartitions = partitioningSettings.GetMaxActivePartitions();
        const auto& autoPartitioningSettings = partitioningSettings.GetAutoPartitioningSettings();
        settings.AutoPartitioningStrategy = autoPartitioningSettings.GetStrategy();
        settings.AutoPartitioningStabilizationWindow = autoPartitioningSettings.GetStabilizationWindow();
        settings.AutoPartitioningUpUtilizationPercent = autoPartitioningSettings.GetUpUtilizationPercent();
        settings.AutoPartitioningDownUtilizationPercent = autoPartitioningSettings.GetDownUtilizationPercent();
        if (includeInitialPartitionCount) {
            settings.InitialPartitionCount = description.GetPartitions().size();
        }
        return settings;
    }

    NKikimrSchemeOp::TViewDescription DescribeView(const std::string& viewName) {
        auto pathDescription = DescribePath(Runtime, TString(viewName));
        UNIT_ASSERT_C(pathDescription.HasViewDescription(), pathDescription.DebugString());
        return pathDescription.GetViewDescription();
    }

    NKikimrSchemeOp::TViewDescription CanonizeViewDescription(NKikimrSchemeOp::TViewDescription&& description) {
        description.ClearVersion();
        description.ClearPathId();

        TString queryText;
        NYql::TIssues issues;
        UNIT_ASSERT_C(NDump::Format(description.GetQueryText(), queryText, issues), issues.ToString());
        *description.MutableQueryText() = queryText;

        return description;
    }

    std::string ShowCreate(NQuery::TSession& session, std::string_view type, const std::string& path) {
        const auto result = ExecuteQuery(session, std::format("SHOW CREATE {} `{}`;", type, path));

        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSets().size(), 1);
        auto resultSet = result.GetResultSet(0);
        auto columnsMeta = resultSet.GetColumnsMeta();
        UNIT_ASSERT_VALUES_EQUAL(columnsMeta.size(), 3);

        TResultSetParser parser(resultSet);
        UNIT_ASSERT(parser.TryNextRow());

        TString createQuery = "";

        for (const auto& column : columnsMeta) {
            TValueParser parserValue(parser.GetValue(column.Name));
            parserValue.OpenOptional();
            const auto& value = parserValue.GetUtf8();

            if (column.Name == "Path") {
                UNIT_ASSERT_VALUES_EQUAL(value, path);
            } else if (column.Name == "PathType") {
                TString actualType = to_upper(TString(value));
                TString expectedType = TString(type);
                // The "EXTERNAL DATA SOURCE" SQL keyword maps to a single
                // CamelCase enum name "ExternalDataSource" in the column.
                SubstGlobal(expectedType, " ", "");
                UNIT_ASSERT_VALUES_EQUAL(actualType, expectedType);
            } else if (column.Name == "CreateQuery") {
                createQuery = value;
            } else {
                UNIT_FAIL("Invalid column name: " << column.Name);
            }
        }
        UNIT_ASSERT(createQuery);

        return createQuery;
    }

    std::string ShowCreateView(NQuery::TSession& session, const std::string& viewName) {
        return ShowCreate(session, "VIEW", viewName);
    }

    void DropTable(NQuery::TSession& session, const std::string& tableName) {
        ExecuteQuery(session, std::format("DROP TABLE `{}`;", tableName));
    }

    void DropView(NQuery::TSession& session, const std::string& viewName) {
        ExecuteQuery(session, std::format("DROP VIEW `{}`;", viewName));
    }

    template <typename TProtobufDescription>
    void CompareDescriptions(TProtobufDescription describeResultOrig, TProtobufDescription describeResultNew, const std::string& showCreateTableQuery) {
        if constexpr (std::is_same_v<TProtobufDescription, Ydb::Table::DescribeTableResult>) {
            auto sortIndexes = [](TProtobufDescription& desc) {
                if (desc.indexes_size() > 1) {
                    std::sort(desc.mutable_indexes()->begin(), desc.mutable_indexes()->end(),
                        [](const auto& a, const auto& b) { return a.name() < b.name(); });
                }
            };
            sortIndexes(describeResultOrig);
            sortIndexes(describeResultNew);
        }

        TString first;
        ::google::protobuf::TextFormat::PrintToString(describeResultOrig, &first);
        TString second;
        ::google::protobuf::TextFormat::PrintToString(describeResultNew, &second);

        UNIT_ASSERT_VALUES_EQUAL_C(first, second, showCreateTableQuery);
    }

    TMaybe<Ydb::Table::DescribeTableResult> GetScheme(const NKikimrSchemeOp::TTableDescription& tableDesc) {
        Ydb::Table::DescribeTableResult scheme;

        NKikimrMiniKQL::TType mkqlKeyType;

        try {
            FillColumnDescription(scheme, mkqlKeyType, tableDesc);
        } catch (const yexception&) {
            return Nothing();
        }

        scheme.mutable_primary_key()->CopyFrom(tableDesc.GetKeyColumnNames());

        try {
            FillTableBoundary(scheme, tableDesc, mkqlKeyType);
            FillIndexDescription(scheme, tableDesc);
        } catch (const yexception&) {
            return Nothing();
        }

        FillChangefeedDescription(scheme, tableDesc);

        FillStorageSettings(scheme, tableDesc);
        FillColumnFamilies(scheme, tableDesc);
        FillPartitioningSettings(scheme, tableDesc);
        FillKeyBloomFilter(scheme, tableDesc);
        FillReadReplicasSettings(scheme, tableDesc);
        FillMetricsSettings(scheme, tableDesc);

        TString error;
        Ydb::StatusIds::StatusCode status;
        if (!FillSequenceDescription(scheme, tableDesc, status, error)) {
            return Nothing();
        }

        return scheme;
    }

    TMaybe<Ydb::Table::DescribeTableResult> GetScheme(const NKikimrSchemeOp::TColumnTableDescription& tableDesc) {
        Ydb::Table::DescribeTableResult scheme;

        FillColumnDescription(scheme, tableDesc);
        FillColumnFamilies(scheme, tableDesc);

        return scheme;
    }

    TString NormalizeWhitespaceInQuery(const TString& query) {
        TString result;
        result.reserve(query.size());
        for (char c : query) {
            if (!std::isspace(static_cast<unsigned char>(c))) {
                result.push_back(c);
            }
        }
        return result;
    };


private:
    TTestEnv& Env;
    TTestActorRuntime& Runtime;
    NQuery::TQueryClient QueryClient;
    NQuery::TSession Session;
};

} // namespace

Y_UNIT_TEST_SUITE(ShowCreateSystemView) {

Y_UNIT_TEST(ViewBasic) {
    TTestEnv env(1, 4, {.StoragePools = 3, .ShowCreateTable = true});
    NQuery::TQueryClient queryClient(env.GetDriver());
    NQuery::TSession session(queryClient.GetSession().GetValueSync().GetSession());
    TShowCreateChecker checker(env);

    checker.CheckShowCreateView(R"(
            CREATE VIEW `test_view` WITH security_invoker = TRUE AS SELECT 1;
        )",
        "test_view",
R"(CREATE VIEW `test_view` WITH (security_invoker = TRUE) AS
SELECT
    1
;
)"
    );
}

Y_UNIT_TEST(ViewFromTable) {
    TTestEnv env(1, 4, {.StoragePools = 3, .ShowCreateTable = true});
    NQuery::TQueryClient queryClient(env.GetDriver());
    NQuery::TSession session(queryClient.GetSession().GetValueSync().GetSession());
    TShowCreateChecker checker(env);

    ExecuteQuery(session, R"(
        CREATE TABLE t (
            key int,
            value utf8,
            PRIMARY KEY(key)
        );
    )");

    checker.CheckShowCreateView(
        R"(
            CREATE VIEW test_view WITH security_invoker = TRUE AS
                SELECT * FROM t;
        )", "test_view",
        R"(
            CREATE VIEW `test_view` WITH (security_invoker = TRUE) AS
                SELECT
                    *
                FROM
                    t
                ;
        )"
    );
}

Y_UNIT_TEST(ViewWithTablePathPrefix) {
    TTestEnv env(1, 4, {.StoragePools = 3, .ShowCreateTable = true});
    NQuery::TQueryClient queryClient(env.GetDriver());
    NQuery::TSession session(queryClient.GetSession().GetValueSync().GetSession());
    TShowCreateChecker checker(env);

    ExecuteQuery(session, R"(
        CREATE TABLE `a/b/c/t` (
            key int,
            value utf8,
            PRIMARY KEY(key)
        );
    )");

    checker.CheckShowCreateView(
        R"(
            PRAGMA TablePathPrefix = "/Root/a/b/c";
            CREATE VIEW test_view WITH security_invoker = TRUE AS
                SELECT * FROM t;
        )", "a/b/c/test_view",
        R"(
            PRAGMA TablePathPrefix = '/Root/a/b/c';

            CREATE VIEW `test_view` WITH (security_invoker = TRUE) AS
                SELECT
                    *
                FROM
                    t
                ;
        )"
    );
}

Y_UNIT_TEST(ViewWithSingleQuotedTablePathPrefix) {
    TTestEnv env(1, 4, {.StoragePools = 3, .ShowCreateTable = true});
    NQuery::TQueryClient queryClient(env.GetDriver());
    NQuery::TSession session(queryClient.GetSession().GetValueSync().GetSession());
    TShowCreateChecker checker(env);

    ExecuteQuery(session, R"(
        CREATE TABLE `a/b/c/t` (
            key int,
            value utf8,
            PRIMARY KEY(key)
        );
    )");

    checker.CheckShowCreateView(
        R"(
            -- the case of the pragma identifier does not matter, but is preserved
            pragma tabLEpathPRefix = '/Root/a/b';
            CREATE VIEW `../../test_view` WITH security_invoker = TRUE AS
                SELECT * FROM `c/t`;
        )", "test_view",
        R"(
            -- the case of the pragma identifier does not matter, but is preserved
            PRAGMA tabLEpathPRefix = '/Root/a/b';

            CREATE VIEW `../../test_view` WITH (security_invoker = TRUE) AS
                SELECT
                    *
                FROM
                    `c/t`
                ;
        )"
    );
}

Y_UNIT_TEST(ViewWithPairedTablePathPrefix) {
    TTestEnv env(1, 4, {.StoragePools = 3, .ShowCreateTable = true});
    NQuery::TQueryClient queryClient(env.GetDriver());
    NQuery::TSession session(queryClient.GetSession().GetValueSync().GetSession());
    TShowCreateChecker checker(env);

    ExecuteQuery(session, R"(
        CREATE TABLE `a/b/c/t` (
            key int,
            value utf8,
            PRIMARY KEY(key)
        );
    )");

    checker.CheckShowCreateView(
        R"(
            PRAGMA TablePathPrefix ("db", "/Root/a/b/c");
            CREATE VIEW `test_view` WITH security_invoker = TRUE AS
                SELECT * FROM t;
        )", "a/b/c/test_view",
        R"(
            PRAGMA TablePathPrefix('db', '/Root/a/b/c');

            CREATE VIEW `test_view` WITH (security_invoker = TRUE) AS
                SELECT
                    *
                FROM
                    t
                ;
        )"
    );
}

Y_UNIT_TEST(ViewWithTwoTablePathPrefixes) {
    TTestEnv env(1, 4, {.StoragePools = 3, .ShowCreateTable = true});
    NQuery::TQueryClient queryClient(env.GetDriver());
    NQuery::TSession session(queryClient.GetSession().GetValueSync().GetSession());
    TShowCreateChecker checker(env);

    ExecuteQuery(session, R"(
        CREATE TABLE `some/other/folder/t` (
            key int,
            value utf8,
            PRIMARY KEY(key)
        );
    )");

    checker.CheckShowCreateView(
        R"(
            PRAGMA TablePathPrefix = "/Root/a/b/c";
            PRAGMA TablePathPrefix = "/Root/some/other/folder";
            CREATE VIEW `test_view` WITH security_invoker = TRUE AS
                SELECT * FROM t;
        )", "some/other/folder/test_view",
        R"(
            PRAGMA TablePathPrefix = '/Root/a/b/c';
            PRAGMA TablePathPrefix = '/Root/some/other/folder';

            CREATE VIEW `test_view` WITH (security_invoker = TRUE) AS
                SELECT
                    *
                FROM
                    t
                ;
        )"
    );
}

Y_UNIT_TEST_TWIN(TableDefaultStringReplay, Apostrophe) {
    TTestEnv env(1, 4, {.StoragePools = 3, .ShowCreateTable = true});
    TShowCreateChecker checker(env);
    const auto literal = Apostrophe ? R"("it's")" : R"(@@C:\tmp@@)";
    const auto query = std::format(R"(
        CREATE TABLE test_show_create (
            Key Uint32,
            Value String DEFAULT {},
            PRIMARY KEY (Key)
        );
    )", literal);

    checker.CheckShowCreateTable(query, "test_show_create");
    checker.CheckShowCreateTable(query, "test_show_create", "", false, false, "--!ansi_lexer\n");
}

Y_UNIT_TEST(TableDefaultStringBinary) {
    TTestEnvSettings settings{.StoragePools = 3, .ShowCreateTable = true};
    settings.TableServiceConfig.SetEnableCompileTimeDefaults(false);
    settings.TableServiceConfig.SetQueryLimitBytes(8192);
    TTestEnv env(1, 4, settings);
    TShowCreateChecker checker(env);
    std::string unicode;
    for (size_t i = 0; i < 1200; ++i) {
        unicode += "一";
    }
    for (const auto& largeValue : {std::string(5000, '@'), unicode}) {
        const auto query = std::format(R"(
            CREATE TABLE test_show_create (
                Key Uint32,
                Value String NOT NULL DEFAULT "\xFFit's@@\\\x00\x80",
                NullByte String DEFAULT "\x00",
                EncodedSurrogate String DEFAULT "\xED\xA0\x80",
                LargeValue String DEFAULT "{}\x00",
                PRIMARY KEY (Key)
            );
        )", largeValue);
        checker.CheckShowCreateTable(query, "test_show_create");
        checker.CheckShowCreateTable(query, "test_show_create", "", false, false, "--!ansi_lexer\n");
    }
}

Y_UNIT_TEST(TableDefaultStringText) {
    TTestEnvSettings settings{.StoragePools = 3, .ShowCreateTable = true};
    settings.TableServiceConfig.SetQueryLimitBytes(8192);
    TTestEnv env(1, 4, settings);
    TShowCreateChecker checker(env);
    const auto query = std::format(R"(
        CREATE TABLE test_show_create (
            Key Uint32,
            Path String DEFAULT "C:\\{}\\tail",
            EmptyValue String DEFAULT "",
            DoubleQuote String DEFAULT @@a"b@@,
            Newlines String DEFAULT "first\r\nsecond",
            Delimited String DEFAULT "@@@it's@@@",
            UnicodeValue String DEFAULT "café\\folder",
            PRIMARY KEY (Key)
        );
    )", std::string(5000, '@'));
    checker.CheckShowCreateTable(query, "test_show_create");
    checker.CheckShowCreateTable(query, "test_show_create", "", false, false, "--!ansi_lexer\n");
}

Y_UNIT_TEST(TableDefaultLiteral) {
    TTestEnv env(1, 4, {.StoragePools = 3, .ShowCreateTable = true});

    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_EXECUTER, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_COMPILE_SERVICE, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_YQL, NActors::NLog::PRI_TRACE);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::SYSTEM_VIEWS, NActors::NLog::PRI_DEBUG);

    TShowCreateChecker checker(env);

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint32,
                Value Bool DEFAULT true,
                PRIMARY KEY (Key)
            );
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key` Uint32,
                `Value` Bool DEFAULT TRUE,
                PRIMARY KEY (`Key`)
            );
        )"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE `/Root/test_show_create` (
                Key Uint32 DEFAULT 1,
                Value Int32 DEFAULT -100,
                PRIMARY KEY (Key)
            );
        )", "test_show_create"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint64 DEFAULT 100,
                Value Int64 DEFAULT -100,
                PRIMARY KEY (Key)
            );
        )", "test_show_create"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint32,
                Value Double DEFAULT 0.5,
                PRIMARY KEY (Key)
            );
        )", "test_show_create"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint32,
                Value Float DEFAULT CAST(4.0 AS FLOAT),
                PRIMARY KEY (Key)
            );
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key` Uint32,
                `Value` Float DEFAULT 4,
                PRIMARY KEY (`Key`)
            );
        )"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint32,
                Value Double DEFAULT 0.075,
                PRIMARY KEY (Key)
            );
        )", "test_show_create"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint32,
                Value Date DEFAULT CAST('2000-01-02' as DATE),
                PRIMARY KEY (Key)
            );
        )", "test_show_create"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint32,
                Value Datetime DEFAULT CAST('2000-01-02T02:26:51Z' as DATETIME),
                PRIMARY KEY (Key)
            );
        )", "test_show_create"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint32,
                Value Timestamp DEFAULT CAST('2000-01-02T02:26:50.999900Z' as TIMESTAMP),
                PRIMARY KEY (Key)
            );
        )", "test_show_create"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint32,
                Value Uuid DEFAULT Uuid("afcbef30-9ac3-481a-aa6a-8d9b785dbb0a"),
                PRIMARY KEY (Key)
            );
        )", "test_show_create"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint32,
                Value Json DEFAULT "[12]",
                PRIMARY KEY (Key)
            );
        )", "test_show_create"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint32,
                Value JsonDocument DEFAULT JsonDocument(@@{"message":"it's \"quoted\""}@@),
                PRIMARY KEY (Key)
            );
        )", "test_show_create"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint32,
                Value Yson DEFAULT "[13]",
                PRIMARY KEY (Key)
            );
        )", "test_show_create"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint32,
                Value String DEFAULT "string",
                PRIMARY KEY (Key)
            );
        )", "test_show_create"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint32,
                Value Utf8 DEFAULT "utf8",
                PRIMARY KEY (Key)
            );
        )", "test_show_create"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint32,
                Value Interval DEFAULT Interval("P10D"),
                PRIMARY KEY (Key)
            );
        )", "test_show_create"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint32,
                Value Date32 DEFAULT Date32('1970-01-05'),
                PRIMARY KEY (Key)
            );
        )", "test_show_create"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint32,
                Value Datetime64 DEFAULT Datetime64('1970-01-01T00:00:00Z'),
                PRIMARY KEY (Key)
            );
        )", "test_show_create"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint32,
                Value Timestamp64 DEFAULT Timestamp64('1970-01-01T00:00:00Z'),
                PRIMARY KEY (Key)
            );
        )", "test_show_create"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint32,
                Value Interval64 DEFAULT Interval64('P222D'),
                PRIMARY KEY (Key)
            );
        )", "test_show_create"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint32,
                Value Decimal(22, 15) DEFAULT CAST("11.11" AS Decimal(22, 15)),
                PRIMARY KEY (Key)
            );
        )", "test_show_create"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint32,
                Value Decimal(35, 10) DEFAULT CAST("110.111" AS Decimal(35, 10)),
                PRIMARY KEY (Key)
            );
        )", "test_show_create"
    );
}

Y_UNIT_TEST(TableWithMultiColumnStatistics) {
    TTestEnv env(1, 4, {.StoragePools = 3, .ShowCreateTable = true});

    TShowCreateChecker checker(env);

    // Exact-output check for a row table.
    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint64,
                a Uint64,
                b Utf8,
                PRIMARY KEY (Key),
                STATISTICS s ON (a, b) WITH (COUNT_MIN_SKETCH)
            );
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key` Uint64,
                `a` Uint64,
                `b` Utf8,
                STATISTICS `s` ON (`a`, `b`) WITH (COUNT_MIN_SKETCH),
                PRIMARY KEY (`Key`)
            );
        )"
    );

    // Round-trip check (create -> SHOW CREATE -> recreate -> compare) for a column table.
    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint64 NOT NULL,
                a Uint64,
                b Utf8,
                PRIMARY KEY (Key),
                STATISTICS s ON (a, b) WITH (COUNT_MIN_SKETCH)
            )
            WITH (STORE = COLUMN);
        )", "test_show_create"
    );
}

Y_UNIT_TEST(TableWithEqHeightHistogram) {
    TTestEnv env(1, 4, {.StoragePools = 3, .ShowCreateTable = true});

    TShowCreateChecker checker(env);

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint64,
                a Uint64,
                b Utf8,
                PRIMARY KEY (Key),
                STATISTICS s ON (a, b) WITH (EQ_HEIGHT_HISTOGRAM)
            );
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key` Uint64,
                `a` Uint64,
                `b` Utf8,
                STATISTICS `s` ON (`a`, `b`) WITH (EQ_HEIGHT_HISTOGRAM),
                PRIMARY KEY (`Key`)
            );
        )"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint64 NOT NULL,
                a Uint64,
                b Utf8,
                PRIMARY KEY (Key),
                STATISTICS s ON (a, b) WITH (EQ_HEIGHT_HISTOGRAM)
            )
            WITH (STORE = COLUMN);
        )", "test_show_create"
    );
}

Y_UNIT_TEST(TableWithMultiColumnStatisticsWithoutWith) {
    TTestEnv env(1, 4, {.StoragePools = 3, .ShowCreateTable = true});

    TShowCreateChecker checker(env);

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint64,
                a Uint64,
                b Utf8,
                PRIMARY KEY (Key),
                STATISTICS s ON (a, b)
            );
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key` Uint64,
                `a` Uint64,
                `b` Utf8,
                STATISTICS `s` ON (`a`, `b`),
                PRIMARY KEY (`Key`)
            );
        )"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint64 NOT NULL,
                a Uint64,
                b Utf8,
                PRIMARY KEY (Key),
                STATISTICS s ON (a, b)
            )
            WITH (STORE = COLUMN);
        )", "test_show_create"
    );
}

Y_UNIT_TEST(TablePartitionAtKeys) {
    TTestEnv env(1, 4, {.StoragePools = 3, .ShowCreateTable = true});

    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_EXECUTER, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_COMPILE_SERVICE, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_YQL, NActors::NLog::PRI_TRACE);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::SYSTEM_VIEWS, NActors::NLog::PRI_DEBUG);

    TShowCreateChecker checker(env);

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key1 Uint64,
                Key2 String,
                Value String,
                PRIMARY KEY (Key1, Key2)
            )
            WITH (
                PARTITION_AT_KEYS = ((10), (100, "123"), (1000, "cde"))
            );
        )", "test_show_create"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key1 Uint64,
                Key2 String,
                Key3 Utf8,
                PRIMARY KEY (Key1, Key2)
            )
            WITH (
                PARTITION_AT_KEYS = (10)
            );
        )", "test_show_create"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key1 Uint64,
                Key2 String,
                Key3 Utf8,
                PRIMARY KEY (Key1, Key2)
            )
            WITH (
                PARTITION_AT_KEYS = (10, 20, 30)
            );
        )", "test_show_create"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key1 Uint64,
                Key2 String,
                Key3 Utf8,
                PRIMARY KEY (Key1, Key2, Key3)
            )
            WITH (
                PARTITION_AT_KEYS = ((10, "str"), (10, "str", "utf"))
            );
        )", "test_show_create"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                BoolValue Bool,
                Int32Value Int32,
                Uint32Value Uint32,
                Int64Value Int64,
                Uint64Value Uint64,
                StringValue String,
                Utf8Value Utf8,
                Value1 Int32 Family family1,
                Value2 Int64 Family family1,
                FAMILY family1 (),
                PRIMARY KEY (BoolValue, Int32Value, Uint32Value, Int64Value, Uint64Value, StringValue, Utf8Value)
            ) WITH (
                PARTITION_AT_KEYS = ((false), (false, 1, 2), (true, 1, 1, 1, 1, "str"), (true, 1, 1, 100, 0, "str", "utf"))
            );
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `BoolValue` Bool,
                `Int32Value` Int32,
                `Uint32Value` Uint32,
                `Int64Value` Int64,
                `Uint64Value` Uint64,
                `StringValue` String,
                `Utf8Value` Utf8,
                `Value1` Int32 FAMILY `family1`,
                `Value2` Int64 FAMILY `family1`,
                FAMILY `family1` (),
                PRIMARY KEY (`BoolValue`, `Int32Value`, `Uint32Value`, `Int64Value`, `Uint64Value`, `StringValue`, `Utf8Value`)
            ) WITH (
                PARTITION_AT_KEYS = ((FALSE), (FALSE, 1, 2), (TRUE, 1, 1, 1, 1, 'str'), (TRUE, 1, 1, 100, 0, 'str', 'utf'))
            );
        )"
    );
}

Y_UNIT_TEST(TablePartitionByHash) {
    TTestEnv env(1, 4, {.StoragePools = 3, .ShowCreateTable = true});

    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_EXECUTER, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_COMPILE_SERVICE, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_YQL, NActors::NLog::PRI_TRACE);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::SYSTEM_VIEWS, NActors::NLog::PRI_DEBUG);

    TShowCreateChecker checker(env);

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key1 Uint64 NOT NULL,
                Key2 String NOT NULL,
                Value String,
                PRIMARY KEY (Key1, Key2)
            )
            PARTITION BY HASH(Key1, Key2)
            WITH (
                STORE = COLUMN
            );
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key1` Uint64 NOT NULL,
                `Key2` String NOT NULL,
                `Value` String,
                PRIMARY KEY (`Key1`, `Key2`)
            )
            PARTITION BY HASH (`Key1`, `Key2`)
            WITH (
                STORE = COLUMN,
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 64
            );
        )"
    );
}

Y_UNIT_TEST(TableColumn) {
    TTestEnv env(1, 4, {.StoragePools = 3, .ShowCreateTable = true, .EnableOlapCompression = true, .EnableCsDictionaryEncoding = true});

    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_EXECUTER, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_COMPILE_SERVICE, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_YQL, NActors::NLog::PRI_TRACE);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::SYSTEM_VIEWS, NActors::NLog::PRI_DEBUG);

    TShowCreateChecker checker(env);

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key1 Uint64 NOT NULL,
                Key2 Utf8 NOT NULL COMPRESSION (),
                Key3 Int32 NOT NULL COMPRESSION (algorithm = off),
                Value1 Utf8 COMPRESSION (algorithm = lz4),
                Value2 Int16 COMPRESSION (algorithm = zstd),
                Value3 String COMPRESSION (algorithm = zstd, level = 10),
                EncodingValue1 Utf8 ENCODING (),
                EncodingValue2 Int16 ENCODING (OFF),
                EncodingValue3 String ENCODING (DICT),
                PRIMARY KEY (Key1, Key2, Key3),
            )
            PARTITION BY HASH(`Key1`, `Key2`)
            WITH (
                STORE = COLUMN,
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 100,
                TTL =
                    Interval("PT10S") TO EXTERNAL DATA SOURCE `/Root/tier1`,
                    Interval("PT1H") DELETE
                    ON Key1 AS SECONDS
            );
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key1` Uint64 NOT NULL,
                `Key2` Utf8 NOT NULL,
                `Key3` Int32 NOT NULL COMPRESSION (algorithm = off),
                `Value1` Utf8 COMPRESSION (algorithm = lz4),
                `Value2` Int16 COMPRESSION (algorithm = zstd, level = 1),
                `Value3` String COMPRESSION (algorithm = zstd, level = 10),
                `EncodingValue1` Utf8,
                `EncodingValue2` Int16 ENCODING (OFF),
                `EncodingValue3` String ENCODING (DICT),
                PRIMARY KEY (`Key1`, `Key2`, `Key3`)
            )
            PARTITION BY HASH (`Key1`, `Key2`)
            WITH (
                STORE = COLUMN,
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 100,
                TTL =
                    INTERVAL('PT10S') TO EXTERNAL DATA SOURCE `/Root/tier1`,
                    INTERVAL('PT1H') DELETE
                ON Key1 AS SECONDS
            );
        )"
    );
}

Y_UNIT_TEST(TablePartitionSettings) {
    TTestEnv env(1, 4, {.StoragePools = 3, .ShowCreateTable = true});

    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_EXECUTER, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_COMPILE_SERVICE, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_YQL, NActors::NLog::PRI_TRACE);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::SYSTEM_VIEWS, NActors::NLog::PRI_DEBUG);

    TShowCreateChecker checker(env);

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint64 NOT NULL,
                Value1 String NOT NULL,
                Value2 Int32 NOT NULL,
                PRIMARY KEY (Key)
            )
            WITH (
                UNIFORM_PARTITIONS = 10,
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 10
            );
        )", "test_show_create"
    );
}

Y_UNIT_TEST(TableReadReplicas) {
    TTestEnv env(1, 4, {.StoragePools = 3, .ShowCreateTable = true});

    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_EXECUTER, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_COMPILE_SERVICE, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_YQL, NActors::NLog::PRI_TRACE);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::SYSTEM_VIEWS, NActors::NLog::PRI_DEBUG);

    TShowCreateChecker checker(env);

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint64 NOT NULL,
                Value String NOT NULL,
                PRIMARY KEY (Key)
            )
            WITH (
                READ_REPLICAS_SETTINGS = "PER_AZ:2"
            );
        )", "test_show_create"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint64 NOT NULL,
                Value String NOT NULL,
                PRIMARY KEY (Key)
            )
            WITH (
                READ_REPLICAS_SETTINGS = "ANY_AZ:3"
            );
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key` Uint64 NOT NULL,
                `Value` String NOT NULL,
                PRIMARY KEY (`Key`)
            )
            WITH (READ_REPLICAS_SETTINGS = 'ANY_AZ:3');
        )"
    );
}

Y_UNIT_TEST(TableMetricsLevel) {
    TTestEnv env(1, 4, {.StoragePools = 3, .ShowCreateTable = true, .EnableDetailedMetrics = true});

    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_EXECUTER, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_COMPILE_SERVICE, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_YQL, NActors::NLog::PRI_TRACE);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::SYSTEM_VIEWS, NActors::NLog::PRI_DEBUG);

    TShowCreateChecker checker(env);

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint64 NOT NULL,
                Value String NOT NULL,
                PRIMARY KEY (Key)
            )
            WITH (
                METRICS_LEVEL = "TABLE"
            );
        )", "test_show_create"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint64 NOT NULL,
                Value String NOT NULL,
                PRIMARY KEY (Key)
            )
            WITH (
                METRICS_LEVEL = "PARTITION"
            );
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key` Uint64 NOT NULL,
                `Value` String NOT NULL,
                PRIMARY KEY (`Key`)
            )
            WITH (METRICS_LEVEL = 'PARTITION');
        )"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint64 NOT NULL,
                Value String NOT NULL,
                PRIMARY KEY (Key)
            )
            WITH (
                METRICS_LEVEL = "DATABASE"
            );
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key` Uint64 NOT NULL,
                `Value` String NOT NULL,
                PRIMARY KEY (`Key`)
            )
            WITH (METRICS_LEVEL = 'DATABASE');
        )"
    );
}

Y_UNIT_TEST(TableMetricsLevelAfterAlter) {
    TTestEnv env(1, 4, {.StoragePools = 3, .ShowCreateTable = true, .EnableDetailedMetrics = true});
    TShowCreateChecker checker(env);

    // RESET leaves no METRICS_LEVEL, and with nothing else set, no WITH at all.
    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint64 NOT NULL,
                Value String NOT NULL,
                PRIMARY KEY (Key)
            )
            WITH (
                METRICS_LEVEL = "TABLE"
            );
            ALTER TABLE test_show_create RESET (METRICS_LEVEL);
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key` Uint64 NOT NULL,
                `Value` String NOT NULL,
                PRIMARY KEY (`Key`)
            );
        )"
    );

    const std::string createWithOtherSettings = R"(
        CREATE TABLE test_show_create (
            Key Uint64 NOT NULL,
            Value String NOT NULL,
            Ts Timestamp,
            PRIMARY KEY (Key)
        )
        WITH (
            AUTO_PARTITIONING_BY_SIZE = ENABLED,
            AUTO_PARTITIONING_PARTITION_SIZE_MB = 1000,
            AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 2,
            READ_REPLICAS_SETTINGS = "PER_AZ:1",
            METRICS_LEVEL = "PARTITION",
            KEY_BLOOM_FILTER = ENABLED,
            TTL = Interval("P1D") ON Ts
        );
    )";

    checker.CheckShowCreateTable(createWithOtherSettings, "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key` Uint64 NOT NULL,
                `Value` String NOT NULL,
                `Ts` Timestamp,
                PRIMARY KEY (`Key`)
            )
            WITH (
                AUTO_PARTITIONING_BY_SIZE = ENABLED,
                AUTO_PARTITIONING_PARTITION_SIZE_MB = 1000,
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 2,
                READ_REPLICAS_SETTINGS = 'PER_AZ:1',
                METRICS_LEVEL = 'PARTITION',
                KEY_BLOOM_FILTER = ENABLED,
                TTL = INTERVAL('P1D') DELETE ON Ts
            );
        )"
    );

    // RESET drops only METRICS_LEVEL, the other settings stay.
    checker.CheckShowCreateTable(createWithOtherSettings + R"(
            ALTER TABLE test_show_create RESET (METRICS_LEVEL);
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key` Uint64 NOT NULL,
                `Value` String NOT NULL,
                `Ts` Timestamp,
                PRIMARY KEY (`Key`)
            )
            WITH (
                AUTO_PARTITIONING_BY_SIZE = ENABLED,
                AUTO_PARTITIONING_PARTITION_SIZE_MB = 1000,
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 2,
                READ_REPLICAS_SETTINGS = 'PER_AZ:1',
                KEY_BLOOM_FILTER = ENABLED,
                TTL = INTERVAL('P1D') DELETE ON Ts
            );
        )"
    );

    // SET together with another setting in one ALTER.
    checker.CheckShowCreateTable(createWithOtherSettings + R"(
            ALTER TABLE test_show_create SET (METRICS_LEVEL = "TABLE", AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 3);
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key` Uint64 NOT NULL,
                `Value` String NOT NULL,
                `Ts` Timestamp,
                PRIMARY KEY (`Key`)
            )
            WITH (
                AUTO_PARTITIONING_BY_SIZE = ENABLED,
                AUTO_PARTITIONING_PARTITION_SIZE_MB = 1000,
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 3,
                READ_REPLICAS_SETTINGS = 'PER_AZ:1',
                METRICS_LEVEL = 'TABLE',
                KEY_BLOOM_FILTER = ENABLED,
                TTL = INTERVAL('P1D') DELETE ON Ts
            );
        )"
    );
}

Y_UNIT_TEST(TableMetricsLevelIndexedCreate) {
    TTestEnv env(1, 4, {.StoragePools = 3, .ShowCreateTable = true, .EnableDetailedMetrics = true});
    TShowCreateChecker checker(env);

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint64 NOT NULL,
                Value String NOT NULL,
                INDEX idx GLOBAL ON (Value),
                PRIMARY KEY (Key)
            )
            WITH (
                METRICS_LEVEL = "PARTITION"
            );
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key` Uint64 NOT NULL,
                `Value` String NOT NULL,
                INDEX `idx` GLOBAL SYNC ON (`Value`),
                PRIMARY KEY (`Key`)
            )
            WITH (METRICS_LEVEL = 'PARTITION');
        )"
    );
}

Y_UNIT_TEST(TableKeyBloomFilter) {
    TTestEnv env(1, 4, {.StoragePools = 3, .ShowCreateTable = true});

    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_EXECUTER, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_COMPILE_SERVICE, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_YQL, NActors::NLog::PRI_TRACE);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::SYSTEM_VIEWS, NActors::NLog::PRI_DEBUG);

    TShowCreateChecker checker(env);

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint64 NOT NULL,
                Value String NOT NULL,
                PRIMARY KEY (Key)
            )
            WITH (
                KEY_BLOOM_FILTER = ENABLED
            );
        )", "test_show_create"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint64 NOT NULL,
                Value String NOT NULL,
                PRIMARY KEY (Key)
            )
            WITH (
                KEY_BLOOM_FILTER = DISABLED
            );
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key` Uint64 NOT NULL,
                `Value` String NOT NULL,
                PRIMARY KEY (`Key`)
            )
            WITH (KEY_BLOOM_FILTER = DISABLED);
        )"
    );
}

Y_UNIT_TEST(TableTtlObjectKeyPrefix) {
    TTestEnv env(1, 4, {.StoragePools = 3, .ShowCreateTable = true});
    env.GetServer().GetRuntime()->GetAppData().FeatureFlags.SetEnableTieringObjectKeyTree(true);
    TShowCreateChecker checker(env);
    checker.CheckShowCreateTable(R"(
        CREATE TABLE test_show_create (
            ts Timestamp NOT NULL,
            PRIMARY KEY(ts)
        ) WITH (
            STORE = COLUMN,
            TTL = Interval("P1D") TO EXTERNAL DATA SOURCE `/Root/tier1`.`archive//2026:09`,
                  Interval("P2D") TO EXTERNAL DATA SOURCE `/Root/tier1`.`cold`,
                  Interval("P3D") DELETE ON ts
        );
    )", "test_show_create");
}

Y_UNIT_TEST(TableTtlSettings) {
    TTestEnv env(1, 4, {.StoragePools = 3, .ShowCreateTable = true});

    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_EXECUTER, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_COMPILE_SERVICE, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_YQL, NActors::NLog::PRI_TRACE);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::SYSTEM_VIEWS, NActors::NLog::PRI_DEBUG);

    TShowCreateChecker checker(env);

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Timestamp NOT NULL,
                Value String,
                PRIMARY KEY (Key)
            )
            WITH (
                TTL = Interval("P1D") DELETE ON Key
            );
        )", "test_show_create"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint32 NOT NULL,
                PRIMARY KEY (Key)
            )
            WITH (
                TTL =
                    Interval("PT1H") DELETE ON Key AS SECONDS
            );
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key` Uint32 NOT NULL,
                PRIMARY KEY (`Key`)
            )
            WITH (TTL = INTERVAL('PT1H') DELETE ON Key AS SECONDS);
        )"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint32 NOT NULL,
                Value String,
                PRIMARY KEY (Key)
            )
            PARTITION BY HASH(`Key`)
            WITH (
                STORE = COLUMN,
                TTL = INTERVAL('PT1H') DELETE ON Key AS MILLISECONDS
            );
        )", "test_show_create"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint32 NOT NULL,
                Value String,
                PRIMARY KEY (Key)
            )
            PARTITION BY HASH(`Key`)
            WITH (
                STORE = COLUMN,
                TTL =
                    INTERVAL('PT1H') TO EXTERNAL DATA SOURCE `/Root/tier2`,
                    INTERVAL('PT3H') DELETE
                ON Key AS NANOSECONDS
            );
        )", "test_show_create"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint64 NOT NULL,
                Value String,
                PRIMARY KEY (Key)
            )
            PARTITION BY HASH(`Key`)
            WITH (
                STORE = COLUMN,
                TTL = INTERVAL('PT1H') TO EXTERNAL DATA SOURCE `/Root/tier2` ON Key AS MICROSECONDS
            );
        )", "test_show_create"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Timestamp NOT NULL,
                Value String,
                PRIMARY KEY (Key)
            )
            PARTITION BY HASH(`Key`)
            WITH (
                STORE = COLUMN,
                TTL =
                    Interval("PT10S") TO EXTERNAL DATA SOURCE `/Root/tier1`,
                    Interval("PT1M") TO EXTERNAL DATA SOURCE `/Root/tier2`,
                    Interval("PT1H") DELETE
                    ON Key
            );
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key` Timestamp NOT NULL,
                `Value` String,
                PRIMARY KEY (`Key`)
            )
            PARTITION BY HASH (`Key`)
            WITH (
                STORE = COLUMN,
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 64,
                TTL =
                    INTERVAL('PT10S') TO EXTERNAL DATA SOURCE `/Root/tier1`,
                    INTERVAL('PT1M') TO EXTERNAL DATA SOURCE `/Root/tier2`,
                    INTERVAL('PT1H') DELETE
                ON Key
            );
        )"
    );
}

Y_UNIT_TEST(TableTemporary) {
    TTestEnv env(1, 4, {.StoragePools = 3, .ShowCreateTable = true});

    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_EXECUTER, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_COMPILE_SERVICE, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_YQL, NActors::NLog::PRI_TRACE);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::SYSTEM_VIEWS, NActors::NLog::PRI_DEBUG);

    TShowCreateChecker checker(env);

    checker.CheckShowCreateTable(
        R"(
            CREATE TEMPORARY TABLE test_show_create (
                Key Int32 NOT NULL,
                Value String,
                PRIMARY KEY (Key)
            );
        )", "test_show_create",
        R"(
            CREATE TEMPORARY TABLE `test_show_create` (
                `Key` Int32 NOT NULL,
                `Value` String,
                PRIMARY KEY (`Key`)
            );
        )", true
    );
}

Y_UNIT_TEST(Table) {
    TTestEnv env(1, 4, {
        .StoragePools = 3,
        .ShowCreateTable = true,
        .EnableFulltextIndex = true,
        .EnableSuperLemmer = true,
    });

    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_EXECUTER, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_COMPILE_SERVICE, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_YQL, NActors::NLog::PRI_TRACE);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::SYSTEM_VIEWS, NActors::NLog::PRI_DEBUG);

    TShowCreateChecker checker(env);

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE `/Root/test_show_create` (
                Key Uint32,
                Value Uint32,
                PRIMARY KEY (Key)
            );
        )", "test_show_create"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint32,
                Value Uint32,
                PRIMARY KEY (Key)
            );
        )", "test_show_create"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint64,
                Text String,
                PRIMARY KEY (Key),
                INDEX fulltext_idx GLOBAL USING fulltext_plain ON (Text) WITH (tokenizer=standard, language="russian,english", use_filter_superlemmer=true)
            );
        )", "test_show_create"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key1 Int64 NOT NULL,
                Key2 Utf8 NOT NULL,
                Key3 PgInt2 NOT NULL,
                Value1 Utf8,
                Value2 Bool,
                Value3 String,
                PRIMARY KEY (Key1, Key2, Key3),
                INDEX Index1 GLOBAL USING vector_kmeans_tree ON (`Value3`) WITH (distance=cosine, vector_type="uint8", vector_dimension=2, levels=1, clusters=2)
            );
            ALTER TABLE test_show_create ADD INDEX Index2 GLOBAL SYNC ON (Key2, Value1, Value2);
        )", "test_show_create"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint64,
                Text String,
                Data String,
                PRIMARY KEY (Key),
                INDEX fulltext_idx GLOBAL USING fulltext_plain ON (Text) WITH (tokenizer=standard, use_filter_lowercase=true, use_filter_length=true, filter_length_min=3)
            );
            ALTER TABLE test_show_create ADD INDEX Index2 GLOBAL SYNC ON (Data);
        )", "test_show_create"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint64,
                Text String,
                Data String,
                PRIMARY KEY (Key),
                INDEX fulltext_idx GLOBAL USING fulltext_relevance ON (Text) WITH (tokenizer=alphanumeric, use_filter_snowball=true, language="russian")
            );
            ALTER TABLE test_show_create ADD INDEX Index2 GLOBAL SYNC ON (Data);
        )", "test_show_create"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint64,
                BoolValue Bool,
                Int32Value Int32,
                Uint32Value Uint32,
                Int64Value Int64,
                Uint64Value Uint64,
                FloatValue Float,
                DoubleValue Double,
                StringValue String,
                Utf8Value Utf8,
                DateValue Date,
                DatetimeValue Datetime,
                TimestampValue Timestamp,
                IntervalValue Interval,
                DecimalValue1 Decimal(22,9),
                DecimalValue2 Decimal(35,10),
                JsonValue Json,
                YsonValue Yson,
                JsonDocumentValue JsonDocument,
                DyNumberValue DyNumber,
                Int32NotNullValue Int32 NOT NULL,
                PRIMARY KEY (Key)
            );
        )", "test_show_create"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key1 Int64 NOT NULL DEFAULT -100,
                Key2 Utf8 NOT NULL,
                Key3 BigSerial NOT NULL,
                Value1 Utf8 FAMILY Family1,
                Value2 Bool FAMILY Family2,
                Value3 String FAMILY Family2,
                INDEX Index1 GLOBAL USING vector_kmeans_tree ON (`Value3`) WITH (distance=cosine, vector_type="uint8", vector_dimension=2, levels=1, clusters=2),
                PRIMARY KEY (Key1, Key2, Key3),
                FAMILY Family1 (
                    DATA = "test0",
                    COMPRESSION = "off"
                ),
                FAMILY Family2 (
                    DATA = "test1",
                    COMPRESSION = "lz4"
                )
            ) WITH (
                AUTO_PARTITIONING_PARTITION_SIZE_MB = 1000
            );
            ALTER TABLE test_show_create ADD INDEX Index2 GLOBAL ASYNC ON (Key2, Value1, Value2);
            ALTER TABLE test_show_create ADD INDEX Index3 GLOBAL ASYNC ON (Key3, Value2) COVER (Value1, Value3);
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key1` Int64 NOT NULL DEFAULT -100,
                `Key2` Utf8 NOT NULL,
                `Key3` Serial8 NOT NULL,
                `Value1` Utf8 FAMILY `Family1`,
                `Value2` Bool FAMILY `Family2`,
                `Value3` String FAMILY `Family2`,
                INDEX `Index1` GLOBAL USING vector_kmeans_tree ON (`Value3`) WITH (distance = cosine, vector_type = 'uint8', vector_dimension = 2, clusters = 2, levels = 1),
                INDEX `Index2` GLOBAL ASYNC ON (`Key2`, `Value1`, `Value2`),
                INDEX `Index3` GLOBAL ASYNC ON (`Key3`, `Value2`) COVER (`Value1`, `Value3`),
                FAMILY `Family1` (DATA = 'test0', COMPRESSION = 'off'),
                FAMILY `Family2` (DATA = 'test1', COMPRESSION = 'lz4'),
                PRIMARY KEY (`Key1`, `Key2`, `Key3`)
            )
            WITH (
                AUTO_PARTITIONING_BY_SIZE = ENABLED,
                AUTO_PARTITIONING_PARTITION_SIZE_MB = 1000
            );
        )"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key1 Int64 NOT NULL DEFAULT -100,
                Key2 Utf8 NOT NULL,
                Key3 BigSerial NOT NULL,
                Value1 Utf8,
                Value2 Bool,
                Value3 STRING,
                Value4 Timestamp DEFAULT CAST('2000-01-02T02:26:50.999900Z' as TIMESTAMP),
                Value5 String,
                INDEX Index2 GLOBAL USING vector_kmeans_tree ON (Value5) COVER (Value1, Value3) WITH (distance=manhattan, vector_type=float, vector_dimension=2, clusters=2, levels=1),
                PRIMARY KEY (Key1, Key2, Key3),
            ) WITH (
                KEY_BLOOM_FILTER = ENABLED,
                PARTITION_AT_KEYS = ((10), (100, "123"), (1000, "cde")),
                AUTO_PARTITIONING_BY_LOAD = ENABLED
            );
            ALTER TABLE test_show_create ADD INDEX Index1 GLOBAL ASYNC ON (Key2, Value1, Value2) COVER (Value5, Value3);
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key1` Int64 NOT NULL DEFAULT -100,
                `Key2` Utf8 NOT NULL,
                `Key3` Serial8 NOT NULL,
                `Value1` Utf8,
                `Value2` Bool,
                `Value3` String,
                `Value4` Timestamp DEFAULT TIMESTAMP('2000-01-02T02:26:50.999900Z'),
                `Value5` String,
                INDEX `Index1` GLOBAL ASYNC ON (`Key2`, `Value1`, `Value2`) COVER (`Value5`, `Value3`),
                INDEX `Index2` GLOBAL USING vector_kmeans_tree ON (`Value5`) COVER (`Value1`, `Value3`) WITH (distance = manhattan, vector_type = 'float', vector_dimension = 2, clusters = 2, levels = 1),
                PRIMARY KEY (`Key1`, `Key2`, `Key3`)
            )
            WITH (
                AUTO_PARTITIONING_BY_LOAD = ENABLED,
                PARTITION_AT_KEYS = ((10), (100, '123'), (1000, 'cde')),
                KEY_BLOOM_FILTER = ENABLED
            );
        )"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key1 Uint32,
                Key2 BigSerial,
                Key3 SmallSerial,
                Value1 Serial,
                Value2 String,
                PRIMARY KEY (Key1, Key2, Key3)
            );
            ALTER TABLE test_show_create
                ADD CHANGEFEED `feed_1` WITH (MODE = 'OLD_IMAGE', FORMAT = 'DEBEZIUM_JSON', RETENTION_PERIOD = Interval("PT1H"));
            ALTER TABLE test_show_create
                ADD CHANGEFEED `feed_2` WITH (MODE = 'NEW_IMAGE', FORMAT = 'JSON', TOPIC_MIN_ACTIVE_PARTITIONS = 10, RETENTION_PERIOD = Interval("PT3H"), VIRTUAL_TIMESTAMPS = TRUE);
            ALTER TABLE test_show_create
                ADD CHANGEFEED `feed_3` WITH (MODE = 'KEYS_ONLY', TOPIC_MIN_ACTIVE_PARTITIONS = 3, FORMAT = 'JSON', RETENTION_PERIOD = Interval("PT30M"));
            ALTER SEQUENCE IF EXISTS `/Root/test_show_create/_serial_column_Key2`
                START WITH 150
                INCREMENT BY 300;
            ALTER SEQUENCE IF EXISTS `/Root/test_show_create/_serial_column_Key2`
                INCREMENT 1;
            ALTER SEQUENCE IF EXISTS `/Root/test_show_create/_serial_column_Key3`
                RESTART WITH 5;
            ALTER SEQUENCE IF EXISTS `/Root/test_show_create/_serial_column_Value1`
                START WITH 101;
            ALTER SEQUENCE IF EXISTS `/Root/test_show_create/_serial_column_Value1`
                INCREMENT 404
                RESTART;
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key1` Uint32,
                `Key2` Serial8 NOT NULL,
                `Key3` Serial2 NOT NULL,
                `Value1` Serial4 NOT NULL,
                `Value2` String,
                PRIMARY KEY (`Key1`, `Key2`, `Key3`)
            );

            ALTER TABLE `test_show_create`
                ADD CHANGEFEED `feed_1` WITH (MODE = 'OLD_IMAGE', FORMAT = 'DEBEZIUM_JSON', RETENTION_PERIOD = INTERVAL('PT1H'), TOPIC_MIN_ACTIVE_PARTITIONS = 1)
            ;

            ALTER TABLE `test_show_create`
                ADD CHANGEFEED `feed_2` WITH (MODE = 'NEW_IMAGE', FORMAT = 'JSON', VIRTUAL_TIMESTAMPS = TRUE, RETENTION_PERIOD = INTERVAL('PT3H'), TOPIC_MIN_ACTIVE_PARTITIONS = 10)
            ;

            ALTER TABLE `test_show_create`
                ADD CHANGEFEED `feed_3` WITH (MODE = 'KEYS_ONLY', FORMAT = 'JSON', RETENTION_PERIOD = INTERVAL('PT30M'), TOPIC_MIN_ACTIVE_PARTITIONS = 3)
            ;

            ALTER SEQUENCE `/Root/test_show_create/_serial_column_Key2` START WITH 150;

            ALTER SEQUENCE `/Root/test_show_create/_serial_column_Key3` RESTART WITH 5;

            ALTER SEQUENCE `/Root/test_show_create/_serial_column_Value1` START WITH 101 INCREMENT BY 404 RESTART;
        )"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key1 BigSerial,
                Key2 SmallSerial,
                Value1 Serial,
                Value2 String,
                PRIMARY KEY (Key1, Key2)
            ) WITH (
                AUTO_PARTITIONING_BY_LOAD = ENABLED,
                PARTITION_AT_KEYS = ((10), (100, 1000), (1000, 20))
            );
            ALTER TABLE test_show_create ADD CHANGEFEED `feed1` WITH (
                MODE = 'KEYS_ONLY', FORMAT = 'JSON', RETENTION_PERIOD = Interval("PT1H")
            );
            ALTER TABLE test_show_create ADD CHANGEFEED `feed2` WITH (
                MODE = 'KEYS_ONLY', FORMAT = 'JSON', RETENTION_PERIOD = Interval("PT2H")
            );
            ALTER SEQUENCE IF EXISTS `/Root/test_show_create/_serial_column_Key1`
                START WITH 150
                INCREMENT BY 300;
            ALTER SEQUENCE IF EXISTS `/Root/test_show_create/_serial_column_Key1`
                INCREMENT 1;
            ALTER SEQUENCE IF EXISTS `/Root/test_show_create/_serial_column_Key2`
                RESTART WITH 5;
            ALTER SEQUENCE IF EXISTS `/Root/test_show_create/_serial_column_Value1`
                START WITH 101;
            ALTER SEQUENCE IF EXISTS `/Root/test_show_create/_serial_column_Value1`
                INCREMENT 404
                RESTART;
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key1` Serial8 NOT NULL,
                `Key2` Serial2 NOT NULL,
                `Value1` Serial4 NOT NULL,
                `Value2` String,
                PRIMARY KEY (`Key1`, `Key2`)
            )
            WITH (
                AUTO_PARTITIONING_BY_LOAD = ENABLED,
                PARTITION_AT_KEYS = ((10), (100, 1000), (1000, 20))
            );

            ALTER TABLE `test_show_create`
                ADD CHANGEFEED `feed1` WITH (MODE = 'KEYS_ONLY', FORMAT = 'JSON', RETENTION_PERIOD = INTERVAL('PT1H'))
            ;

            ALTER TABLE `test_show_create`
                ADD CHANGEFEED `feed2` WITH (MODE = 'KEYS_ONLY', FORMAT = 'JSON', RETENTION_PERIOD = INTERVAL('PT2H'))
            ;

            ALTER SEQUENCE `/Root/test_show_create/_serial_column_Key1` START WITH 150;

            ALTER SEQUENCE `/Root/test_show_create/_serial_column_Key2` RESTART WITH 5;

            ALTER SEQUENCE `/Root/test_show_create/_serial_column_Value1` START WITH 101 INCREMENT BY 404 RESTART;
        )"
    );
}

Y_UNIT_TEST(TableChangefeeds) {
    TTestEnv env(1, 4, {.StoragePools = 3, .ShowCreateTable = true});

    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_EXECUTER, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_COMPILE_SERVICE, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_YQL, NActors::NLog::PRI_TRACE);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::SYSTEM_VIEWS, NActors::NLog::PRI_DEBUG);

    TShowCreateChecker checker(env);

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint64,
                Value String,
                PRIMARY KEY (Key)
            );
            ALTER TABLE test_show_create ADD CHANGEFEED `feed` WITH (
                MODE = 'KEYS_ONLY', FORMAT = 'JSON', RETENTION_PERIOD = Interval("PT1H")
            );
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key` Uint64,
                `Value` String,
                PRIMARY KEY (`Key`)
            );

            ALTER TABLE `test_show_create`
                ADD CHANGEFEED `feed` WITH (MODE = 'KEYS_ONLY', FORMAT = 'JSON', RETENTION_PERIOD = INTERVAL('PT1H'), TOPIC_MIN_ACTIVE_PARTITIONS = 1)
            ;
        )"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint64,
                Value String,
                PRIMARY KEY (Key)
            );
            ALTER TABLE test_show_create
                ADD CHANGEFEED `feed_1` WITH (MODE = 'OLD_IMAGE', FORMAT = 'DEBEZIUM_JSON', RETENTION_PERIOD = Interval("PT1H"));
            ALTER TABLE test_show_create
                ADD CHANGEFEED `feed_2` WITH (MODE = 'NEW_IMAGE', FORMAT = 'JSON', TOPIC_MIN_ACTIVE_PARTITIONS = 10, RETENTION_PERIOD = Interval("PT3H"), VIRTUAL_TIMESTAMPS = TRUE);
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key` Uint64,
                `Value` String,
                PRIMARY KEY (`Key`)
            );

            ALTER TABLE `test_show_create`
                ADD CHANGEFEED `feed_1` WITH (MODE = 'OLD_IMAGE', FORMAT = 'DEBEZIUM_JSON', RETENTION_PERIOD = INTERVAL('PT1H'), TOPIC_MIN_ACTIVE_PARTITIONS = 1)
            ;

            ALTER TABLE `test_show_create`
                ADD CHANGEFEED `feed_2` WITH (MODE = 'NEW_IMAGE', FORMAT = 'JSON', VIRTUAL_TIMESTAMPS = TRUE, RETENTION_PERIOD = INTERVAL('PT3H'), TOPIC_MIN_ACTIVE_PARTITIONS = 10)
            ;
        )"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key String,
                Value String,
                PRIMARY KEY (Key)
            );
            ALTER TABLE test_show_create
                ADD CHANGEFEED `feed` WITH (MODE = 'KEYS_ONLY', FORMAT = 'JSON');
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key` String,
                `Value` String,
                PRIMARY KEY (`Key`)
            );

            ALTER TABLE `test_show_create`
                ADD CHANGEFEED `feed` WITH (MODE = 'KEYS_ONLY', FORMAT = 'JSON', RETENTION_PERIOD = INTERVAL('P1D'))
            ;
        )"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key String,
                Value String,
                PRIMARY KEY (Key)
            );
            ALTER TABLE test_show_create
                ADD CHANGEFEED `feed_1` WITH (MODE = 'KEYS_ONLY', FORMAT = 'JSON', SCHEMA_CHANGES = TRUE);
            ALTER TABLE test_show_create
                ADD CHANGEFEED `feed_2` WITH (MODE = 'KEYS_ONLY', FORMAT = 'JSON', USER_SIDS = TRUE);
            ALTER TABLE test_show_create
                ADD CHANGEFEED `feed_3` WITH (MODE = 'KEYS_ONLY', FORMAT = 'JSON', TRACE_IDS = TRUE);
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key` String,
                `Value` String,
                PRIMARY KEY (`Key`)
            );

            ALTER TABLE `test_show_create`
                ADD CHANGEFEED `feed_1` WITH (MODE = 'KEYS_ONLY', FORMAT = 'JSON', SCHEMA_CHANGES = TRUE, RETENTION_PERIOD = INTERVAL('P1D'))
            ;

            ALTER TABLE `test_show_create`
                ADD CHANGEFEED `feed_2` WITH (MODE = 'KEYS_ONLY', FORMAT = 'JSON', USER_SIDS = TRUE, RETENTION_PERIOD = INTERVAL('P1D'))
            ;

            ALTER TABLE `test_show_create`
                ADD CHANGEFEED `feed_3` WITH (MODE = 'KEYS_ONLY', FORMAT = 'JSON', TRACE_IDS = TRUE, RETENTION_PERIOD = INTERVAL('P1D'))
            ;
        )"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Uint64,
                Value String,
                PRIMARY KEY (Key)
            );
            ALTER TABLE test_show_create
                ADD CHANGEFEED `feed_1` WITH (MODE = 'OLD_IMAGE', FORMAT = 'DEBEZIUM_JSON', RETENTION_PERIOD = Interval("PT1H"));
            ALTER TABLE test_show_create
                ADD CHANGEFEED `feed_2` WITH (MODE = 'NEW_IMAGE', FORMAT = 'JSON', TOPIC_MIN_ACTIVE_PARTITIONS = 10, RETENTION_PERIOD = Interval("PT3H"), VIRTUAL_TIMESTAMPS = TRUE);
            ALTER TABLE test_show_create
                ADD CHANGEFEED `feed_3` WITH (MODE = 'KEYS_ONLY', TOPIC_MIN_ACTIVE_PARTITIONS = 3, FORMAT = 'JSON', RETENTION_PERIOD = Interval("PT30M"), INITIAL_SCAN = TRUE);
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key` Uint64,
                `Value` String,
                PRIMARY KEY (`Key`)
            );

            ALTER TABLE `test_show_create`
                ADD CHANGEFEED `feed_1` WITH (MODE = 'OLD_IMAGE', FORMAT = 'DEBEZIUM_JSON', RETENTION_PERIOD = INTERVAL('PT1H'), TOPIC_MIN_ACTIVE_PARTITIONS = 1)
            ;

            ALTER TABLE `test_show_create`
                ADD CHANGEFEED `feed_2` WITH (MODE = 'NEW_IMAGE', FORMAT = 'JSON', VIRTUAL_TIMESTAMPS = TRUE, RETENTION_PERIOD = INTERVAL('PT3H'), TOPIC_MIN_ACTIVE_PARTITIONS = 10)
            ;

            ALTER TABLE `test_show_create`
                ADD CHANGEFEED `feed_3` WITH (MODE = 'KEYS_ONLY', FORMAT = 'JSON', RETENTION_PERIOD = INTERVAL('PT30M'), TOPIC_MIN_ACTIVE_PARTITIONS = 3, INITIAL_SCAN = TRUE)
            ;
        )", false, true
    );
}

Y_UNIT_TEST(TableChangefeedSettingsRoundTrip) {
    TTestEnv env(1, 4, {.StoragePools = 3, .ShowCreateTable = true});
    TShowCreateChecker checker(env);

    checker.CheckChangefeedRoundTrip(R"(
        CREATE TABLE show_create_settings (
            Key Uint64,
            Value String,
            PRIMARY KEY (Key)
        );
        ALTER TABLE show_create_settings
            ADD CHANGEFEED `feed` WITH (
                MODE = 'UPDATES',
                FORMAT = 'JSON',
                VIRTUAL_TIMESTAMPS = TRUE,
                BARRIERS_INTERVAL = INTERVAL('PT1S'),
                RETENTION_PERIOD = INTERVAL('PT12H'),
                TOPIC_AUTO_PARTITIONING = 'ENABLED',
                TOPIC_MIN_ACTIVE_PARTITIONS = 2,
                TOPIC_MAX_ACTIVE_PARTITIONS = 4
            );
    )", "show_create_settings", "feed");

    checker.CheckChangefeedRoundTrip(R"(
        CREATE TABLE show_create_settings_altered (
            Key Uint64,
            Value String,
            PRIMARY KEY (Key)
        );
        ALTER TABLE show_create_settings_altered
            ADD CHANGEFEED `feed` WITH (
                MODE = 'UPDATES',
                FORMAT = 'JSON',
                BARRIERS_INTERVAL = INTERVAL('PT1S'),
                RETENTION_PERIOD = INTERVAL('PT12H'),
                TOPIC_AUTO_PARTITIONING = 'ENABLED',
                TOPIC_MIN_ACTIVE_PARTITIONS = 2,
                TOPIC_MAX_ACTIVE_PARTITIONS = 4
            );
    )", "show_create_settings_altered", "feed", R"(
        ALTER TOPIC `/Root/show_create_settings_altered/feed` SET (
            retention_period = INTERVAL('PT6H'),
            min_active_partitions = 3,
            max_active_partitions = 8,
            auto_partitioning_strategy = 'scale_up_and_down',
            auto_partitioning_stabilization_window = INTERVAL('PT15M'),
            auto_partitioning_up_utilization_percent = 70,
            auto_partitioning_down_utilization_percent = 25
        );
    )", false);

    checker.CheckChangefeedRoundTrip(R"(
        CREATE TABLE show_create_settings_fixed (
            Key Uint64,
            Value String,
            PRIMARY KEY (Key)
        );
        ALTER TABLE show_create_settings_fixed
            ADD CHANGEFEED `feed` WITH (
                MODE = 'KEYS_ONLY',
                FORMAT = 'JSON',
                RETENTION_PERIOD = INTERVAL('PT3H'),
                TOPIC_AUTO_PARTITIONING = 'DISABLED',
                TOPIC_MIN_ACTIVE_PARTITIONS = 3
            );
    )", "show_create_settings_fixed", "feed");

    checker.CheckChangefeedRoundTrip(R"(
        CREATE TABLE show_create_settings_paused (
            Key Uint64,
            Value String,
            PRIMARY KEY (Key)
        );
        ALTER TABLE show_create_settings_paused
            ADD CHANGEFEED `feed` WITH (
                MODE = 'KEYS_ONLY',
                FORMAT = 'JSON',
                RETENTION_PERIOD = INTERVAL('PT2H'),
                TOPIC_AUTO_PARTITIONING = 'ENABLED',
                TOPIC_MIN_ACTIVE_PARTITIONS = 2,
                TOPIC_MAX_ACTIVE_PARTITIONS = 4
            );
    )", "show_create_settings_paused", "feed", R"(
        ALTER TOPIC `/Root/show_create_settings_paused/feed`
            SET (auto_partitioning_strategy = 'paused');
    )");
}

Y_UNIT_TEST(TableChangefeedStringKeyPartitionSettingsRoundTrip) {
    TTestEnv env(1, 4, {.StoragePools = 3, .ShowCreateTable = true});
    TShowCreateChecker checker(env);

    checker.CheckChangefeedRoundTrip(R"(
        CREATE TABLE show_create_string_key_settings (
            Key Utf8,
            Value String,
            PRIMARY KEY (Key)
        );
        ALTER TABLE show_create_string_key_settings
            ADD CHANGEFEED `feed` WITH (
                MODE = 'UPDATES',
                FORMAT = 'JSON',
                TOPIC_AUTO_PARTITIONING = 'ENABLED',
                TOPIC_MAX_ACTIVE_PARTITIONS = 4
            );
    )", "show_create_string_key_settings", "feed", R"(
        ALTER TOPIC `/Root/show_create_string_key_settings/feed` SET (
            min_active_partitions = 3,
            max_active_partitions = 4
        );
    )", false);
}

Y_UNIT_TEST(TableMultipleAutoPartitionedChangefeedsRoundTrip) {
    TTestEnv env(1, 4, {.StoragePools = 3, .ShowCreateTable = true});
    TShowCreateChecker checker(env);

    checker.CheckChangefeedsRoundTrip(R"(
        CREATE TABLE show_create_multiple_auto_changefeeds (
            Key Uint64,
            Value String,
            PRIMARY KEY (Key)
        );
        ALTER TABLE show_create_multiple_auto_changefeeds
            ADD CHANGEFEED `feed_scale_up` WITH (
                MODE = 'UPDATES',
                FORMAT = 'JSON',
                RETENTION_PERIOD = INTERVAL('PT2H'),
                TOPIC_AUTO_PARTITIONING = 'ENABLED',
                TOPIC_MIN_ACTIVE_PARTITIONS = 2,
                TOPIC_MAX_ACTIVE_PARTITIONS = 4
            );
        ALTER TABLE show_create_multiple_auto_changefeeds
            ADD CHANGEFEED `feed_paused` WITH (
                MODE = 'KEYS_ONLY',
                FORMAT = 'JSON',
                RETENTION_PERIOD = INTERVAL('PT3H'),
                TOPIC_AUTO_PARTITIONING = 'ENABLED',
                TOPIC_MIN_ACTIVE_PARTITIONS = 3,
                TOPIC_MAX_ACTIVE_PARTITIONS = 6
            );
    )", "show_create_multiple_auto_changefeeds", {
        {.Name = "feed_scale_up"},
        {.Name = "feed_paused"},
    }, R"(
        ALTER TOPIC `/Root/show_create_multiple_auto_changefeeds/feed_scale_up` SET (
            max_active_partitions = 5,
            auto_partitioning_stabilization_window = INTERVAL('PT10M'),
            auto_partitioning_up_utilization_percent = 75,
            auto_partitioning_down_utilization_percent = 20
        );
        ALTER TOPIC `/Root/show_create_multiple_auto_changefeeds/feed_paused` SET (
            max_active_partitions = 9,
            auto_partitioning_strategy = 'paused',
            auto_partitioning_stabilization_window = INTERVAL('PT20M'),
            auto_partitioning_up_utilization_percent = 80,
            auto_partitioning_down_utilization_percent = 30
        );
    )");
}

Y_UNIT_TEST(TableChangefeedSettingsWithAdditionalDdlRoundTrip) {
    TTestEnv env(1, 4, {.StoragePools = 3, .ShowCreateTable = true});
    TShowCreateChecker checker(env);

    checker.CheckChangefeedRoundTrip(R"(
        CREATE TABLE show_create_settings_with_ddl (
            Key Uint64,
            Seq BigSerial,
            IndexedValue Uint64,
            Value String,
            ObsoleteValue String,
            INDEX ValueIndex GLOBAL ASYNC ON (IndexedValue) COVER (Value),
            PRIMARY KEY (Key)
        ) WITH (
            AUTO_PARTITIONING_BY_SIZE = ENABLED,
            AUTO_PARTITIONING_PARTITION_SIZE_MB = 1000,
            AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 2
        );
        ALTER TABLE show_create_settings_with_ddl
            ADD COLUMN AddedValue Utf8;
        ALTER TABLE show_create_settings_with_ddl
            DROP COLUMN ObsoleteValue;
        ALTER TABLE show_create_settings_with_ddl
            SET (AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 3);
        ALTER TABLE show_create_settings_with_ddl ALTER INDEX ValueIndex SET (
            AUTO_PARTITIONING_BY_LOAD = ENABLED,
            AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 2,
            AUTO_PARTITIONING_MAX_PARTITIONS_COUNT = 10
        );
        ALTER SEQUENCE IF EXISTS `/Root/show_create_settings_with_ddl/_serial_column_Seq`
            START WITH 50
            INCREMENT BY 11;
        ALTER SEQUENCE IF EXISTS `/Root/show_create_settings_with_ddl/_serial_column_Seq`
            RESTART WITH 72;
        ALTER TABLE show_create_settings_with_ddl
            ADD CHANGEFEED `feed` WITH (
                MODE = 'UPDATES',
                FORMAT = 'JSON',
                BARRIERS_INTERVAL = INTERVAL('PT1S'),
                RETENTION_PERIOD = INTERVAL('PT12H'),
                TOPIC_AUTO_PARTITIONING = 'ENABLED',
                TOPIC_MIN_ACTIVE_PARTITIONS = 2,
                TOPIC_MAX_ACTIVE_PARTITIONS = 4
            );
    )", "show_create_settings_with_ddl", "feed", R"(
        ALTER TOPIC `/Root/show_create_settings_with_ddl/feed`
            SET (auto_partitioning_strategy = 'paused');
    )");
}

Y_UNIT_TEST(TableChangefeedAfterInitialScan) {
    TTestEnv env(1, 4, {.StoragePools = 3, .ShowCreateTable = true});

    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_EXECUTER, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_COMPILE_SERVICE, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_YQL, NActors::NLog::PRI_TRACE);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::SYSTEM_VIEWS, NActors::NLog::PRI_DEBUG);

    TShowCreateChecker checker(env);

    auto session = NQuery::TQueryClient(env.GetDriver()).GetSession().GetValueSync().GetSession();

    ExecuteQuery(session, R"(
        CREATE TABLE test_show_create (
            Key Uint64,
            Value String,
            PRIMARY KEY (Key)
        );
        ALTER TABLE test_show_create
            ADD CHANGEFEED `feed` WITH (MODE = 'KEYS_ONLY', FORMAT = 'JSON', RETENTION_PERIOD = Interval("PT30M"), INITIAL_SCAN = TRUE);
    )");

    // Wait for the initial scan to complete (state transitions from ECdcStreamStateScan to ECdcStreamStateReady)
    checker.WaitForCdcStreamReady("/Root/test_show_create/feed");

    // After the scan is complete, SHOW CREATE TABLE must still include INITIAL_SCAN = TRUE
    auto showCreateTableQuery = checker.ShowCreateTable(session, "test_show_create");
    UNIT_ASSERT_C(showCreateTableQuery.contains("INITIAL_SCAN = TRUE"),
        "INITIAL_SCAN = TRUE must be present in SHOW CREATE TABLE output after initial scan completes: "
        << showCreateTableQuery);

    ExecuteQuery(session, "DROP TABLE `test_show_create`;");
}

Y_UNIT_TEST(TableSequences) {
    TTestEnv env(1, 4, {.StoragePools = 3, .ShowCreateTable = true});

    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_EXECUTER, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_COMPILE_SERVICE, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_YQL, NActors::NLog::PRI_TRACE);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::SYSTEM_VIEWS, NActors::NLog::PRI_DEBUG);

    TShowCreateChecker checker(env);

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key Serial,
                Value String,
                PRIMARY KEY (Key)
            );
            ALTER SEQUENCE IF EXISTS `/Root/test_show_create/_serial_column_Key`
                START 50
                INCREMENT BY 11;
            ALTER SEQUENCE IF EXISTS `/Root/test_show_create/_serial_column_Key`
                RESTART;
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key` Serial4 NOT NULL,
                `Value` String,
                PRIMARY KEY (`Key`)
            );

            ALTER SEQUENCE `/Root/test_show_create/_serial_column_Key` START WITH 50 INCREMENT BY 11 RESTART;
        )"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key1 BigSerial,
                Key2 SmallSerial,
                Value String,
                PRIMARY KEY (Key1, Key2)
            );
            ALTER SEQUENCE IF EXISTS `/Root/test_show_create/_serial_column_Key1`
                START WITH 50
                INCREMENT BY 11;
            ALTER SEQUENCE IF EXISTS `/Root/test_show_create/_serial_column_Key2`
                RESTART WITH 5;
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key1` Serial8 NOT NULL,
                `Key2` Serial2 NOT NULL,
                `Value` String,
                PRIMARY KEY (`Key1`, `Key2`)
            );

            ALTER SEQUENCE `/Root/test_show_create/_serial_column_Key1` START WITH 50 INCREMENT BY 11;

            ALTER SEQUENCE `/Root/test_show_create/_serial_column_Key2` RESTART WITH 5;
        )"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key1 BigSerial,
                Key2 SmallSerial,
                Value1 Serial,
                Value2 String,
                PRIMARY KEY (Key1, Key2)
            );
            ALTER SEQUENCE IF EXISTS `/Root/test_show_create/_serial_column_Key1`
                START WITH 150
                INCREMENT BY 300;
            ALTER SEQUENCE IF EXISTS `/Root/test_show_create/_serial_column_Key1`
                INCREMENT 1;
            ALTER SEQUENCE IF EXISTS `/Root/test_show_create/_serial_column_Key2`
                RESTART WITH 5;
            ALTER SEQUENCE IF EXISTS `/Root/test_show_create/_serial_column_Value1`
                START WITH 101;
            ALTER SEQUENCE IF EXISTS `/Root/test_show_create/_serial_column_Value1`
                INCREMENT 404
                RESTART;
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key1` Serial8 NOT NULL,
                `Key2` Serial2 NOT NULL,
                `Value1` Serial4 NOT NULL,
                `Value2` String,
                PRIMARY KEY (`Key1`, `Key2`)
            );

            ALTER SEQUENCE `/Root/test_show_create/_serial_column_Key1` START WITH 150;

            ALTER SEQUENCE `/Root/test_show_create/_serial_column_Key2` RESTART WITH 5;

            ALTER SEQUENCE `/Root/test_show_create/_serial_column_Value1` START WITH 101 INCREMENT BY 404 RESTART;
        )"
    );
}

Y_UNIT_TEST(TablePartitionPolicyIndexTable) {
    TTestEnv env(1, 4, {.StoragePools = 3, .ShowCreateTable = true});

    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_EXECUTER, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_COMPILE_SERVICE, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_YQL, NActors::NLog::PRI_TRACE);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::SYSTEM_VIEWS, NActors::NLog::PRI_DEBUG);

    TShowCreateChecker checker(env);

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key1 Int64 NOT NULL,
                Key2 Utf8 NOT NULL,
                Key3 PgInt2 NOT NULL,
                Value1 Utf8,
                Value2 Bool,
                Value3 String,
                INDEX Index1 GLOBAL SYNC ON (Key2, Value1, Value2),
                PRIMARY KEY (Key1, Key2, Key3)
            );
            ALTER TABLE test_show_create ALTER INDEX Index1 SET (
                AUTO_PARTITIONING_BY_LOAD = ENABLED,
                AUTO_PARTITIONING_MAX_PARTITIONS_COUNT = 5000
            );
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key1` Int64 NOT NULL,
                `Key2` Utf8 NOT NULL,
                `Key3` pgint2 NOT NULL,
                `Value1` Utf8,
                `Value2` Bool,
                `Value3` String,
                INDEX `Index1` GLOBAL SYNC ON (`Key2`, `Value1`, `Value2`),
                PRIMARY KEY (`Key1`, `Key2`, `Key3`)
            );

            ALTER TABLE `test_show_create`
                ALTER INDEX `Index1` SET (AUTO_PARTITIONING_BY_LOAD = ENABLED, AUTO_PARTITIONING_MAX_PARTITIONS_COUNT = 5000)
            ;
        )"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key1 Int64 NOT NULL DEFAULT -100,
                Key2 Utf8 NOT NULL,
                Key3 BigSerial NOT NULL,
                Value1 Utf8 FAMILY Family1,
                Value2 Bool FAMILY Family2,
                Value3 String FAMILY Family2,
                INDEX Index1 GLOBAL ASYNC ON (Key2, Value1, Value2),
                INDEX Index2 GLOBAL ASYNC ON (Key3, Value2) COVER (Value1, Value3),
                PRIMARY KEY (Key1, Key2, Key3),
                FAMILY Family1 (
                    DATA = "test0",
                    COMPRESSION = "off"
                ),
                FAMILY Family2 (
                    DATA = "test1",
                    COMPRESSION = "lz4"
                )
            ) WITH (
                AUTO_PARTITIONING_PARTITION_SIZE_MB = 1000
            );
            ALTER TABLE test_show_create ALTER INDEX Index1 SET (
                AUTO_PARTITIONING_BY_LOAD = ENABLED,
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 2000
            );
            ALTER TABLE test_show_create ALTER INDEX Index2 SET (
                AUTO_PARTITIONING_BY_SIZE = ENABLED,
                AUTO_PARTITIONING_MAX_PARTITIONS_COUNT = 100
            );
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key1` Int64 NOT NULL DEFAULT -100,
                `Key2` Utf8 NOT NULL,
                `Key3` Serial8 NOT NULL,
                `Value1` Utf8 FAMILY `Family1`,
                `Value2` Bool FAMILY `Family2`,
                `Value3` String FAMILY `Family2`,
                INDEX `Index1` GLOBAL ASYNC ON (`Key2`, `Value1`, `Value2`),
                INDEX `Index2` GLOBAL ASYNC ON (`Key3`, `Value2`) COVER (`Value1`, `Value3`),
                FAMILY `Family1` (DATA = 'test0', COMPRESSION = 'off'),
                FAMILY `Family2` (DATA = 'test1', COMPRESSION = 'lz4'),
                PRIMARY KEY (`Key1`, `Key2`, `Key3`)
            )
            WITH (
                AUTO_PARTITIONING_BY_SIZE = ENABLED,
                AUTO_PARTITIONING_PARTITION_SIZE_MB = 1000
            );

            ALTER TABLE `test_show_create`
                ALTER INDEX `Index1` SET (AUTO_PARTITIONING_BY_LOAD = ENABLED, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 2000)
            ;

            ALTER TABLE `test_show_create`
                ALTER INDEX `Index2` SET (AUTO_PARTITIONING_MAX_PARTITIONS_COUNT = 100)
            ;
        )"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key1 Int64 NOT NULL,
                Key2 Utf8 NOT NULL,
                Key3 PgInt2 NOT NULL,
                Value1 Utf8,
                Value2 Bool,
                Value3 String,
                INDEX Index1 GLOBAL SYNC ON (Key2, Value1, Value2),
                INDEX Index2 GLOBAL ASYNC ON (Key3, Value1) COVER (Value2, Value3),
                INDEX Index3 GLOBAL SYNC ON (Key1, Key2, Value1),
                PRIMARY KEY (Key1, Key2, Key3)
            );
            ALTER TABLE test_show_create ALTER INDEX Index1 SET (
                AUTO_PARTITIONING_BY_LOAD = ENABLED,
                AUTO_PARTITIONING_MAX_PARTITIONS_COUNT = 5000,
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1000
            );
            ALTER TABLE test_show_create ALTER INDEX Index2 SET (
                AUTO_PARTITIONING_BY_SIZE = ENABLED,
                AUTO_PARTITIONING_PARTITION_SIZE_MB = 10000,
                AUTO_PARTITIONING_MAX_PARTITIONS_COUNT = 2700
            );
            ALTER TABLE test_show_create ALTER INDEX Index3 SET (
                AUTO_PARTITIONING_BY_SIZE = DISABLED,
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 3500
            );
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key1` Int64 NOT NULL,
                `Key2` Utf8 NOT NULL,
                `Key3` pgint2 NOT NULL,
                `Value1` Utf8,
                `Value2` Bool,
                `Value3` String,
                INDEX `Index1` GLOBAL SYNC ON (`Key2`, `Value1`, `Value2`),
                INDEX `Index2` GLOBAL ASYNC ON (`Key3`, `Value1`) COVER (`Value2`, `Value3`),
                INDEX `Index3` GLOBAL SYNC ON (`Key1`, `Key2`, `Value1`),
                PRIMARY KEY (`Key1`, `Key2`, `Key3`)
            );

            ALTER TABLE `test_show_create`
                ALTER INDEX `Index1` SET (AUTO_PARTITIONING_BY_LOAD = ENABLED, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1000, AUTO_PARTITIONING_MAX_PARTITIONS_COUNT = 5000)
            ;

            ALTER TABLE `test_show_create`
                ALTER INDEX `Index2` SET (AUTO_PARTITIONING_BY_SIZE = ENABLED, AUTO_PARTITIONING_PARTITION_SIZE_MB = 10000, AUTO_PARTITIONING_MAX_PARTITIONS_COUNT = 2700)
            ;

            ALTER TABLE `test_show_create`
                ALTER INDEX `Index3` SET (AUTO_PARTITIONING_BY_SIZE = DISABLED, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 3500)
            ;
        )"
    );
}

void CheckAlterColumnShowCreate(double dictionaryUniqueFraction, bool enableNativeColumns) {
    TTestEnv env(1, 4, {.StoragePools = 3, .ShowCreateTable = true, .AlterObjectEnabled = true, .EnableSparsedColumns = true, .EnableOlapCompression = true, .EnableCsDictionaryEncoding = true});

    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_EXECUTER, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_COMPILE_SERVICE, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_YQL, NActors::NLog::PRI_TRACE);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::SYSTEM_VIEWS, NActors::NLog::PRI_DEBUG);

    TShowCreateChecker checker(env);

    const TString fractionStr = ToString(dictionaryUniqueFraction);
    const TString nativeColumnsStr = enableNativeColumns ? "true" : "false";

    const TString query = Sprintf(R"(
            CREATE TABLE `/Root/test_show_create` (
                Col1 Uint64 NOT NULL,
                Col2 JsonDocument,
                Col3 Uint32,
                Col4 Uint32 ENCODING(DICT) COMPRESSION(algorithm=zstd, level=4),
                Col5 Uint32,
                PRIMARY KEY (Col1)
            )
            PARTITION BY HASH(Col1)
            WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 2);
            ALTER OBJECT `/Root/test_show_create` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=Col2, `FORCE_SIMD_PARSING`=`true`, `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`SUB_COLUMNS`, `OTHERS_ALLOWED_FRACTION`=`0.5`, `DICTIONARY_UNIQUE_FRACTION`=`%s`, `ENABLE_NATIVE_COLUMNS`=`%s`, `DENSE_ENCODING_VERSION`=`1`);
            ALTER OBJECT `/Root/test_show_create` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=Col3, `DEFAULT_VALUE`=`5`);
            ALTER TABLE `/Root/test_show_create` ALTER COLUMN Col2 SET COMPRESSION (algorithm=zstd, level=4);
            ALTER TABLE `/Root/test_show_create` ALTER COLUMN Col3 SET ENCODING (DICT);
            ALTER TABLE `/Root/test_show_create` ALTER COLUMN Col4 SET ENCODING ();
            ALTER TABLE `/Root/test_show_create` ALTER COLUMN Col4 SET COMPRESSION ();
            ALTER TABLE `/Root/test_show_create` ALTER COLUMN Col5 SET ENCODING (OFF);
        )", fractionStr.c_str(), nativeColumnsStr.c_str());

    const TString expected = Sprintf(R"(
            CREATE TABLE `test_show_create` (
                `Col1` Uint64 NOT NULL,
                `Col2` JsonDocument COMPRESSION (algorithm = zstd, level = 4),
                `Col3` Uint32 ENCODING (DICT),
                `Col4` Uint32,
                `Col5` Uint32 ENCODING (OFF),
                PRIMARY KEY (`Col1`)
            )
            PARTITION BY HASH (`Col1`)
            WITH (
                STORE = COLUMN,
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 2
            );

            ALTER OBJECT `/Root/test_show_create` (TYPE TABLE) SET (ACTION = ALTER_COLUMN, NAME = Col2, `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME` = `SUB_COLUMNS`, `SPARSED_DETECTOR_KFF` = `20`, `COLUMNS_LIMIT` = `1024`, `MEM_LIMIT_CHUNK` = `52428800`, `OTHERS_ALLOWED_FRACTION` = `0.5`, `DICTIONARY_UNIQUE_FRACTION` = `%s`, `ENABLE_NATIVE_COLUMNS` = `%s`, `DENSE_ENCODING_VERSION` = `1`, `DATA_EXTRACTOR_CLASS_NAME` = `JSON_SCANNER`, `SCAN_FIRST_LEVEL_ONLY` = `false`, `FORCE_SIMD_PARSING` = `true`);

            ALTER OBJECT `/Root/test_show_create` (TYPE TABLE) SET (ACTION = ALTER_COLUMN, NAME = Col3, `DEFAULT_VALUE` = `5`);
        )", fractionStr.c_str(), nativeColumnsStr.c_str());

    checker.CheckShowCreateTable(query.c_str(), "test_show_create", expected);
}

Y_UNIT_TEST(TableColumnAlterColumn) {
    CheckAlterColumnShowCreate(0.5, true);
}

Y_UNIT_TEST(TableColumnAlterColumnExplicitlyUnsetValues) {
    CheckAlterColumnShowCreate(0, false);
}

Y_UNIT_TEST(TableColumnUpsertOptions) {
    TTestEnv env(1, 4, {.StoragePools = 3, .ShowCreateTable = true, .AlterObjectEnabled = true});

    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_EXECUTER, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_COMPILE_SERVICE, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_YQL, NActors::NLog::PRI_TRACE);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::SYSTEM_VIEWS, NActors::NLog::PRI_DEBUG);

    TShowCreateChecker checker(env);

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE `/Root/test_show_create` (
                Col1 Uint64 NOT NULL,
                Col2 JsonDocument,
                PRIMARY KEY (Col1)
            )
            PARTITION BY HASH(Col1)
            WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 2);
            ALTER OBJECT `/Root/test_show_create` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `INSERT_OPTIONS.BUILD_INDEXES_MIN_BLOB_BYTES`=`1048576`, `INSERT_OPTIONS.BUILD_INDEXES_ENABLED`=`true`);
            ALTER OBJECT `/Root/test_show_create` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `SCAN_READER_POLICY_NAME`=`SIMPLE`);
            ALTER OBJECT `/Root/test_show_create` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `DEDUPLICATION_ENABLED`=`false`);
            ALTER OBJECT `/Root/test_show_create` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `COMPACTION_PLANNER.CLASS_NAME`=`lc-buckets`,
                `COMPACTION_PLANNER.FEATURES`=`{"levels" : [{"class_name" : "Zero", "portions_live_duration" : "5s", "expected_blobs_size" : 1000000000000, "portions_count_available" : 2},
                                {"class_name" : "Zero"}]}`);
            ALTER OBJECT `/Root/test_show_create` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `METADATA_MEMORY_MANAGER.CLASS_NAME`=`local_db`,
                    `METADATA_MEMORY_MANAGER.FEATURES`=`{"memory_cache_size" : 0}`);
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Col1` Uint64 NOT NULL,
                `Col2` JsonDocument,
                PRIMARY KEY (`Col1`)
            )
            PARTITION BY HASH (`Col1`)
            WITH (
                STORE = COLUMN,
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 2
            );

            ALTER OBJECT `/Root/test_show_create` (TYPE TABLE) SET (ACTION = UPSERT_OPTIONS, `INSERT_OPTIONS.BUILD_INDEXES_ENABLED` = `true`, `INSERT_OPTIONS.BUILD_INDEXES_MIN_BLOB_BYTES` = `1048576`, `SCAN_READER_POLICY_NAME` = 'SIMPLE', `DEDUPLICATION_ENABLED` = `false`, `COMPACTION_PLANNER.CLASS_NAME` = 'lc-buckets', `COMPACTION_PLANNER.FEATURES` = `{"levels":[{"portions_count_available":2,"portions_live_duration":"5.000000s","class_name":"Zero","expected_blobs_size":1000000000000},{"class_name":"Zero"}]}`, `METADATA_MEMORY_MANAGER.CLASS_NAME` = 'local_db', `METADATA_MEMORY_MANAGER.FEATURES` = `{"memory_cache_size":0,"fetch_on_start":false}`);
        )"
    );
}

Y_UNIT_TEST(TableColumnCacheBlobsAfterWrite) {
    TTestEnv env(1, 4, {.StoragePools = 3, .ShowCreateTable = true, .AlterObjectEnabled = true});

    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_EXECUTER, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_COMPILE_SERVICE, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_YQL, NActors::NLog::PRI_TRACE);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::SYSTEM_VIEWS, NActors::NLog::PRI_DEBUG);

    TShowCreateChecker checker(env);

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE `/Root/test_show_create` (
                Col1 Uint64 NOT NULL,
                Col2 Utf8,
                PRIMARY KEY (Col1)
            )
            PARTITION BY HASH(Col1)
            WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1);
            ALTER OBJECT `/Root/test_show_create` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `CACHE_BLOBS_AFTER_WRITE`=`true`);
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Col1` Uint64 NOT NULL,
                `Col2` Utf8,
                PRIMARY KEY (`Col1`)
            )
            PARTITION BY HASH (`Col1`)
            WITH (
                STORE = COLUMN,
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1
            );

            ALTER OBJECT `/Root/test_show_create` (TYPE TABLE) SET (ACTION = UPSERT_OPTIONS, `CACHE_BLOBS_AFTER_WRITE` = `true`);
        )"
    );
}

Y_UNIT_TEST(TableColumnCacheBlobsAfterWriteDefault) {
    TTestEnv env(1, 4, {.StoragePools = 3, .ShowCreateTable = true, .AlterObjectEnabled = true});

    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_EXECUTER, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_COMPILE_SERVICE, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_YQL, NActors::NLog::PRI_TRACE);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::SYSTEM_VIEWS, NActors::NLog::PRI_DEBUG);

    TShowCreateChecker checker(env);

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE `/Root/test_show_create` (
                Col1 Uint64 NOT NULL,
                Col2 Utf8,
                PRIMARY KEY (Col1)
            )
            PARTITION BY HASH(Col1)
            WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1);
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Col1` Uint64 NOT NULL,
                `Col2` Utf8,
                PRIMARY KEY (`Col1`)
            )
            PARTITION BY HASH (`Col1`)
            WITH (
                STORE = COLUMN,
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1
            );
        )"
    );
}

Y_UNIT_TEST(TableColumnUpsertIndex) {
    TTestEnv env(1, 4, {.StoragePools = 3, .ShowCreateTable = true, .AlterObjectEnabled = true, .EnableLocalIndexAsSchemeObject = false});

    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_EXECUTER, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_COMPILE_SERVICE, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_YQL, NActors::NLog::PRI_TRACE);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::SYSTEM_VIEWS, NActors::NLog::PRI_DEBUG);

    TShowCreateChecker checker(env);

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE `/Root/test_show_create` (
                Col1 Uint64 NOT NULL,
                Col2 Uint32 NOT NULL,
                Col3 JsonDocument,
                PRIMARY KEY (Col1)
            )
            PARTITION BY HASH(Col1)
            WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 2);
            ALTER OBJECT `/Root/test_show_create` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=count_min_sketch_index, TYPE=COUNT_MIN_SKETCH,
                    FEATURES=`{"column_names" : ['Col2']}`);
            ALTER OBJECT `/Root/test_show_create` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=bloom_ngramm_filter_index, TYPE=BLOOM_NGRAMM_FILTER,
                FEATURES=`{"column_name" : "Col3", "ngramm_size" : 3,
                        "false_positive_probability" : 0.01, "case_sensitive" : false,
                        "data_extractor" : {"class_name" : "SUB_COLUMN", "sub_column_name" : '"b.c.d"'}}`);
            ALTER OBJECT `Root/test_show_create` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=bloom_filter_index, TYPE=BLOOM_FILTER,
                    FEATURES=`{"column_name" : "Col2", "false_positive_probability" : 0.01, "bits_storage_type": "BITSET"}`);
            ALTER OBJECT `Root/test_show_create` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=max_index, TYPE=MAX, FEATURES=`{"column_name": "Col2"}`);
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Col1` Uint64 NOT NULL,
                `Col2` Uint32 NOT NULL,
                `Col3` JsonDocument,
                PRIMARY KEY (`Col1`)
            )
            PARTITION BY HASH (`Col1`)
            WITH (
                STORE = COLUMN,
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 2
            );

            ALTER OBJECT `/Root/test_show_create` (TYPE TABLE) SET (ACTION = UPSERT_INDEX, NAME = max_index, TYPE = MAX, FEATURES = `{"column_name":"Col2"}`);

            ALTER OBJECT `/Root/test_show_create` (TYPE TABLE) SET (ACTION = UPSERT_INDEX, NAME = count_min_sketch_index, TYPE = COUNT_MIN_SKETCH, FEATURES = `{"column_names":["Col2"]}`);

            ALTER OBJECT `/Root/test_show_create` (TYPE TABLE) SET (ACTION = UPSERT_INDEX, NAME = bloom_ngramm_filter_index, TYPE = BLOOM_NGRAMM_FILTER, FEATURES = `{"false_positive_probability":0.01,"case_sensitive":false,"ngramm_size":3,"data_extractor":{"class_name":"SUB_COLUMN","sub_column_name":"\\\"b.c.d\\\""},"bits_storage_type":"SIMPLE_STRING","column_name":"Col3"}`);

            ALTER OBJECT `/Root/test_show_create` (TYPE TABLE) SET (ACTION = UPSERT_INDEX, NAME = bloom_filter_index, TYPE = BLOOM_FILTER, FEATURES = `{"false_positive_probability":0.01,"data_extractor":{"class_name":"DEFAULT"},"bits_storage_type":"BITSET","column_name":"Col2"}`);
        )"
    );
}

Y_UNIT_TEST(TableColumnAlterObject) {
    TTestEnv env(1, 4, {.StoragePools = 3, .ShowCreateTable = true, .AlterObjectEnabled = true, .EnableSparsedColumns = true, .EnableOlapCompression = true, .EnableLocalIndexAsSchemeObject = false});

    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_EXECUTER, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_COMPILE_SERVICE, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_YQL, NActors::NLog::PRI_TRACE);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::SYSTEM_VIEWS, NActors::NLog::PRI_DEBUG);

    TShowCreateChecker checker(env);

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE `/Root/test_show_create` (
                Col1 Uint64 NOT NULL,
                Col2 Uint32 NOT NULL,
                Col3 JsonDocument,
                PRIMARY KEY (Col1)
            )
            PARTITION BY HASH(Col1)
            WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 2);
            ALTER OBJECT `/Root/test_show_create` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=count_min_sketch_index, TYPE=COUNT_MIN_SKETCH,
                    FEATURES=`{"column_names" : ['Col2']}`);
            ALTER OBJECT `/Root/test_show_create` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=bloom_ngramm_filter_index, TYPE=BLOOM_NGRAMM_FILTER,
                FEATURES=`{"column_name" : "Col3", "ngramm_size" : 3,
                        "false_positive_probability" : 0.01, "case_sensitive" : true,
                        "data_extractor" : {"class_name" : "SUB_COLUMN", "sub_column_name" : "a"}}`);
            ALTER OBJECT `Root/test_show_create` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=bloom_filter_index, TYPE=BLOOM_FILTER,
                FEATURES=`{"column_name" : "Col2", "false_positive_probability" : 0.01}`);
            ALTER OBJECT `Root/test_show_create` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=max_index, TYPE=MAX, FEATURES=`{"column_name": "Col2"}`);
            ALTER OBJECT `/Root/test_show_create` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `SCAN_READER_POLICY_NAME`=`SIMPLE`);
            ALTER OBJECT `/Root/test_show_create` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `COMPACTION_PLANNER.CLASS_NAME`=`lc-buckets`,
                `COMPACTION_PLANNER.FEATURES`=`{"levels" : [{"class_name" : "Zero", "portions_live_duration" : "180s", "expected_blobs_size" : 2048000},
                            {"class_name" : "Zero", "expected_blobs_size" : 2048000}, {"class_name" : "Zero"}]}`);
            ALTER OBJECT `/Root/test_show_create` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, `METADATA_MEMORY_MANAGER.CLASS_NAME`=`local_db`,
                    `METADATA_MEMORY_MANAGER.FEATURES`=`{"memory_cache_size" : 0}`);
            ALTER OBJECT `/Root/test_show_create` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=Col3, `FORCE_SIMD_PARSING`=`true`, `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`SUB_COLUMNS`, `OTHERS_ALLOWED_FRACTION`=`0.5`);
            ALTER OBJECT `/Root/test_show_create` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=Col2, `DEFAULT_VALUE`=`100`);
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Col1` Uint64 NOT NULL,
                `Col2` Uint32 NOT NULL,
                `Col3` JsonDocument,
                PRIMARY KEY (`Col1`)
            )
            PARTITION BY HASH (`Col1`)
            WITH (
                STORE = COLUMN,
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 2
            );

            ALTER OBJECT `/Root/test_show_create` (TYPE TABLE) SET (ACTION = ALTER_COLUMN, NAME = Col2, `DEFAULT_VALUE` = `100`);

            ALTER OBJECT `/Root/test_show_create` (TYPE TABLE) SET (ACTION = ALTER_COLUMN, NAME = Col3, `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME` = `SUB_COLUMNS`, `SPARSED_DETECTOR_KFF` = `20`, `COLUMNS_LIMIT` = `1024`, `MEM_LIMIT_CHUNK` = `52428800`, `OTHERS_ALLOWED_FRACTION` = `0.5`, `DATA_EXTRACTOR_CLASS_NAME` = `JSON_SCANNER`, `SCAN_FIRST_LEVEL_ONLY` = `false`, `FORCE_SIMD_PARSING` = `true`);

            ALTER OBJECT `/Root/test_show_create` (TYPE TABLE) SET (ACTION = UPSERT_INDEX, NAME = max_index, TYPE = MAX, FEATURES = `{"column_name":"Col2"}`);

            ALTER OBJECT `/Root/test_show_create` (TYPE TABLE) SET (ACTION = UPSERT_INDEX, NAME = count_min_sketch_index, TYPE = COUNT_MIN_SKETCH, FEATURES = `{"column_names":["Col2"]}`);

            ALTER OBJECT `/Root/test_show_create` (TYPE TABLE) SET (ACTION = UPSERT_INDEX, NAME = bloom_ngramm_filter_index, TYPE = BLOOM_NGRAMM_FILTER, FEATURES = `{"false_positive_probability":0.01,"case_sensitive":true,"ngramm_size":3,"data_extractor":{"class_name":"SUB_COLUMN","sub_column_name":"a"},"bits_storage_type":"SIMPLE_STRING","column_name":"Col3"}`);

            ALTER OBJECT `/Root/test_show_create` (TYPE TABLE) SET (ACTION = UPSERT_INDEX, NAME = bloom_filter_index, TYPE = BLOOM_FILTER, FEATURES = `{"false_positive_probability":0.01,"data_extractor":{"class_name":"DEFAULT"},"bits_storage_type":"SIMPLE_STRING","column_name":"Col2"}`);

            ALTER OBJECT `/Root/test_show_create` (TYPE TABLE) SET (ACTION = UPSERT_OPTIONS, `SCAN_READER_POLICY_NAME` = 'SIMPLE', `COMPACTION_PLANNER.CLASS_NAME` = 'lc-buckets', `COMPACTION_PLANNER.FEATURES` = `{"levels":[{"portions_live_duration":"180.000000s","class_name":"Zero","expected_blobs_size":2048000},{"class_name":"Zero","expected_blobs_size":2048000},{"class_name":"Zero"}]}`, `METADATA_MEMORY_MANAGER.CLASS_NAME` = 'local_db', `METADATA_MEMORY_MANAGER.FEATURES` = `{"memory_cache_size":0,"fetch_on_start":false}`);
        )"
    );
}

Y_UNIT_TEST(TableFamilyParameters) {
    TTestEnv env(1, 4, {.StoragePools = 4, .ShowCreateTable = true, .EnableTableCacheModes = true, .EnableLocalMinMaxIndex = true});

    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_EXECUTER, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_COMPILE_SERVICE, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_YQL, NActors::NLog::PRI_TRACE);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::SYSTEM_VIEWS, NActors::NLog::PRI_DEBUG);

    TShowCreateChecker checker(env);

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE `/Root/test_show_create` (
                Key Uint32,
                Value0 String,
                Value1 String FAMILY Family1,
                Value2 String FAMILY Family2,
                Value3 String FAMILY Family3,
                Value4 String FAMILY Family4,
                Value5 String FAMILY Family5,
                Value6 String FAMILY Family6,
                PRIMARY KEY (Key),
                FAMILY default (
                    DATA = "test0",
                    COMPRESSION = "lz4",
                    CACHE_MODE = "in_memory"
                ),
                FAMILY Family1 (
                    COMPRESSION = "off",
                    CACHE_MODE = "regular"
                ),
                FAMILY Family2 (
                    DATA = "test1",
                    CACHE_MODE = "in_memory"
                ),
                FAMILY Family3 (
                    DATA = "test2",
                    COMPRESSION = "lz4"
                ),
                FAMILY Family4 (
                    DATA = "test3"
                ),
                FAMILY Family5 (
                    COMPRESSION = "off"
                ),
                FAMILY Family6 (
                    CACHE_MODE = "regular"
                )
            );
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key` Uint32,
                `Value0` String,
                `Value1` String FAMILY `Family1`,
                `Value2` String FAMILY `Family2`,
                `Value3` String FAMILY `Family3`,
                `Value4` String FAMILY `Family4`,
                `Value5` String FAMILY `Family5`,
                `Value6` String FAMILY `Family6`,
                FAMILY `default` (DATA = 'test0', COMPRESSION = 'lz4', CACHE_MODE = 'in_memory'),
                FAMILY `Family1` (COMPRESSION = 'off', CACHE_MODE = 'regular'),
                FAMILY `Family2` (DATA = 'test1', CACHE_MODE = 'in_memory'),
                FAMILY `Family3` (DATA = 'test2', COMPRESSION = 'lz4'),
                FAMILY `Family4` (DATA = 'test3'),
                FAMILY `Family5` (COMPRESSION = 'off'),
                FAMILY `Family6` (CACHE_MODE = 'regular'),
                PRIMARY KEY (`Key`)
            );
        )"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE `/Root/test_show_create` (
                Key Uint32,
                Value0 String,
                PRIMARY KEY (Key),
                FAMILY default (
                    DATA = "test0"
                )
            );
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key` Uint32,
                `Value0` String,
                FAMILY `default` (DATA = 'test0'),
                PRIMARY KEY (`Key`)
            );
        )"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE `/Root/test_show_create` (
                Key Uint32,
                Value0 String,
                PRIMARY KEY (Key),
                FAMILY default (
                    COMPRESSION = "lz4"
                )
            );
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key` Uint32,
                `Value0` String,
                FAMILY `default` (COMPRESSION = 'lz4'),
                PRIMARY KEY (`Key`)
            );
        )"
    );

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE `/Root/test_show_create` (
                Key Uint32,
                Value0 String,
                PRIMARY KEY (Key),
                FAMILY default (
                    CACHE_MODE = "in_memory"
                )
            );
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key` Uint32,
                `Value0` String,
                FAMILY `default` (CACHE_MODE = 'in_memory'),
                PRIMARY KEY (`Key`)
            );
        )"
    );
}

Y_UNIT_TEST(TestMinMaxIndex) {
    TTestEnv env(1, 4, {.StoragePools = 4, .ShowCreateTable = true, .EnableTableCacheModes = true, .EnableLocalMinMaxIndex = true});

    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_EXECUTER, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_COMPILE_SERVICE, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_YQL, NActors::NLog::PRI_TRACE);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::SYSTEM_VIEWS, NActors::NLog::PRI_DEBUG);

    TShowCreateChecker checker(env);

    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE `/Root/olapTableMinMax`
            (
                timestamp Timestamp NOT NULL,
                resource_id Utf8,
                uid Utf8 NOT NULL,
                PRIMARY KEY (timestamp, uid),
                INDEX idx_minmax LOCAL USING min_max
                    ON (resource_id)
            )
            PARTITION BY HASH(timestamp, uid)
            WITH (STORE = COLUMN, PARTITION_COUNT = 1);
        )", "olapTableMinMax",
        R"(
            CREATE TABLE `olapTableMinMax` (
                `timestamp` Timestamp NOT NULL,
                `resource_id` Utf8,
                `uid` Utf8 NOT NULL,
                PRIMARY KEY (`timestamp`, `uid`)
            )
            PARTITION BY HASH(`timestamp`, `uid`)
            WITH (
                STORE = COLUMN,
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1
            );

            ALTER TABLE `/Root/olapTableMinMax` ADD INDEX `idx_minmax` LOCAL USING min_max ON (`resource_id`);
        )"
    );
    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE `/Root/olapTableMinMax`
            (
                timestamp Timestamp NOT NULL,
                resource_id Utf8,
                uid Utf8 NOT NULL,
                PRIMARY KEY (timestamp, uid),
            )
            PARTITION BY HASH(timestamp, uid)
            WITH (STORE = COLUMN, PARTITION_COUNT = 1);

            ALTER TABLE `/Root/olapTableMinMax` ADD INDEX `idx_minmax_via_alter_table` LOCAL USING min_max ON (`resource_id`);

        )", "olapTableMinMax",
        R"(
            CREATE TABLE `olapTableMinMax` (
                `timestamp` Timestamp NOT NULL,
                `resource_id` Utf8,
                `uid` Utf8 NOT NULL,
                PRIMARY KEY (`timestamp`, `uid`)
            )
            PARTITION BY HASH(`timestamp`, `uid`)
            WITH (
                STORE = COLUMN,
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1
            );

            ALTER TABLE `/Root/olapTableMinMax` ADD INDEX `idx_minmax_via_alter_table` LOCAL USING min_max ON (`resource_id`);
        )"
    );
    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE `/Root/olapTableMinMax`
            (
                timestamp Timestamp NOT NULL,
                resource_id Utf8,
                uid Utf8 NOT NULL,
                PRIMARY KEY (timestamp, uid),
                INDEX idx_minmax LOCAL USING min_max
                    ON (resource_id)
            )
            PARTITION BY HASH(timestamp, uid)
            WITH (STORE = COLUMN, PARTITION_COUNT = 1);
            ALTER TABLE `/Root/olapTableMinMax` DROP INDEX `idx_minmax`;
        )", "olapTableMinMax",
        R"(
            CREATE TABLE `olapTableMinMax` (
                `timestamp` Timestamp NOT NULL,
                `resource_id` Utf8,
                `uid` Utf8 NOT NULL,
                PRIMARY KEY (`timestamp`, `uid`)
            )
            PARTITION BY HASH(`timestamp`, `uid`)
            WITH (
                STORE = COLUMN,
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1
            );
        )"
    );
    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE `/Root/olapTableMinMax`
            (
                timestamp Timestamp NOT NULL,
                resource_id Utf8,
                uid Utf8 NOT NULL,
                PRIMARY KEY (timestamp, uid),
                INDEX idx_minmax LOCAL USING min_max
                    ON (resource_id)
            )
            PARTITION BY HASH(timestamp, uid)
            WITH (STORE = COLUMN, PARTITION_COUNT = 1);
            ALTER TABLE `/Root/olapTableMinMax` RENAME INDEX `idx_minmax` TO `idx_minmax_renamed`;
        )", "olapTableMinMax",
        R"(
            CREATE TABLE `olapTableMinMax` (
                `timestamp` Timestamp NOT NULL,
                `resource_id` Utf8,
                `uid` Utf8 NOT NULL,
                PRIMARY KEY (`timestamp`, `uid`)
            )
            PARTITION BY HASH(`timestamp`, `uid`)
            WITH (
                STORE = COLUMN,
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 1
            );

            ALTER TABLE `/Root/olapTableMinMax` ADD INDEX `idx_minmax_renamed` LOCAL USING min_max ON (`resource_id`);
        )"
    );
}

Y_UNIT_TEST(TableSystemTableWithEmptyKeyColumnIds) {
    // This test reproduces the crash from issue #30332
    // When trying to SHOW CREATE TABLE on a system table that has empty key column IDs,
    // the formatter crashes at line 347 with: Y_ENSURE(!tableDesc.GetKeyColumnIds().empty())
    //
    // The issue was triggered by system tables with empty key column IDs (e.g. some
    // `.sys/*` views). This test verifies that SHOW CREATE TABLE on representative
    // system tables either succeeds or returns a proper error status, but does not crash.

    TTestEnv env(1, 4, {.StoragePools = 3, .ShowCreateTable = true});

    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_EXECUTER, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_COMPILE_SERVICE, NActors::NLog::PRI_DEBUG);
    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::SYSTEM_VIEWS, NActors::NLog::PRI_DEBUG);

    NQuery::TQueryClient queryClient(env.GetDriver());
    auto session = queryClient.GetSession().GetValueSync().GetSession();

    // We test a few representative system tables to ensure SHOW CREATE TABLE is robust
    TVector<TString> systemTablesToTest = {
        "/Root/.sys/query_sessions",
        "/Root/.sys/partition_stats",
        "/Root/.sys/nodes"
    };

    for (const auto& systemTable : systemTablesToTest) {
        Cerr << "Testing SHOW CREATE TABLE on " << systemTable << Endl;

        // Try to execute SHOW CREATE TABLE on the system table
        // Before the fix, this would crash with Y_ENSURE at line 347
        // After the fix, this should either succeed or return a proper error status
        auto result = session.ExecuteQuery(
            TStringBuilder() << "SHOW CREATE TABLE `" << systemTable << "`;",
            NQuery::TTxControl::NoTx()
        ).GetValueSync();

        if (!result.IsSuccess()) {
            // If it fails, verify it's a proper error status, not an internal error from a crash
            // The formatter should handle empty key column IDs gracefully and return UNSUPPORTED
            // or SCHEME_ERROR, not crash with an internal error
            UNIT_ASSERT_C(
                result.GetStatus() == EStatus::SCHEME_ERROR ||
                result.GetStatus() == EStatus::BAD_REQUEST,
                "SHOW CREATE TABLE on " << systemTable
                << " should return a proper error status (SCHEME_ERROR or BAD_REQUEST), "
                << "not an internal error from a crash. Got status: " << result.GetStatus()
                << ", issues: " << result.GetIssues().ToString()
            );

            // Verify the error message is meaningful
            UNIT_ASSERT_C(
                !result.GetIssues().ToString().empty(),
                "Error message should not be empty for " << systemTable
            );

            Cerr << "SHOW CREATE TABLE on " << systemTable << " returned expected error: "
                    << result.GetStatus() << " - " << result.GetIssues().ToString() << Endl;
        } else {
            // If it succeeds, verify we got a valid result with the expected structure
            UNIT_ASSERT_C(
                result.GetResultSets().size() > 0,
                "SHOW CREATE TABLE on " << systemTable << " should return at least one result set"
            );

            auto resultSet = result.GetResultSet(0);
            auto columnsMeta = resultSet.GetColumnsMeta();
            UNIT_ASSERT_C(
                columnsMeta.size() == 3,
                "SHOW CREATE TABLE result should have 3 columns (Path, PathType, CreateQuery), got: "
                << columnsMeta.size()
            );

            Cerr << "SHOW CREATE TABLE on " << systemTable << " succeeded" << Endl;
        }
    }
}

Y_UNIT_TEST(TableDataShardLocalBloomFilterIndex) {
    TTestEnv env(1, 4, {
        .StoragePools = 3,
        .ShowCreateTable = true,
    });

    TShowCreateChecker checker(env);

    // Single-column prefix bloom filter.
    // Index names are not stored for DataShard bloom filters (only prefix lengths are kept),
    // so SHOW CREATE TABLE generates names from the prefix columns: "bloom_<col1>[_col2...]".
    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key1 Uint64 NOT NULL,
                Key2 Uint64 NOT NULL,
                Value String,
                PRIMARY KEY (Key1, Key2),
                INDEX idx_bloom LOCAL USING bloom_filter ON (Key1)
            );
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key1` Uint64 NOT NULL,
                `Key2` Uint64 NOT NULL,
                `Value` String,
                INDEX `idx_bloom_1` LOCAL USING bloom_filter ON (`Key1`),
                PRIMARY KEY (`Key1`, `Key2`)
            );
        )"
    );

    // Full-PK prefix bloom filter.
    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key1 Uint64 NOT NULL,
                Key2 Uint64 NOT NULL,
                Value String,
                PRIMARY KEY (Key1, Key2),
                INDEX idx_bloom LOCAL USING bloom_filter ON (Key1, Key2)
            );
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key1` Uint64 NOT NULL,
                `Key2` Uint64 NOT NULL,
                `Value` String,
                INDEX `idx_bloom_2` LOCAL USING bloom_filter ON (`Key1`, `Key2`),
                PRIMARY KEY (`Key1`, `Key2`)
            );
        )"
    );

    // Two bloom filter indexes at different prefix lengths.
    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key1 Uint64 NOT NULL,
                Key2 Uint64 NOT NULL,
                Value String,
                PRIMARY KEY (Key1, Key2),
                INDEX idx_bloom1 LOCAL USING bloom_filter ON (Key1),
                INDEX idx_bloom2 LOCAL USING bloom_filter ON (Key1, Key2)
            );
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key1` Uint64 NOT NULL,
                `Key2` Uint64 NOT NULL,
                `Value` String,
                INDEX `idx_bloom_1` LOCAL USING bloom_filter ON (`Key1`),
                INDEX `idx_bloom_2` LOCAL USING bloom_filter ON (`Key1`, `Key2`),
                PRIMARY KEY (`Key1`, `Key2`)
            );
        )"
    );

    // Custom false_positive_probability — should appear in SHOW CREATE output
    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key1 Uint64 NOT NULL,
                Value String,
                PRIMARY KEY (Key1),
                INDEX idx_bloom LOCAL USING bloom_filter ON (Key1) WITH (false_positive_probability=0.05)
            );
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key1` Uint64 NOT NULL,
                `Value` String,
                INDEX `idx_bloom_1` LOCAL USING bloom_filter ON (`Key1`) WITH (false_positive_probability=0.05),
                PRIMARY KEY (`Key1`)
            );
        )"
    );
}

Y_UNIT_TEST(TableColumnLocalBloomFilterIndex) {
    TTestEnv env(1, 4, {
        .StoragePools = 3,
        .ShowCreateTable = true,
        .EnableLocalBloomFilterIndex = true,
        .EnableLocalIndexAsSchemeObject = true,
    });

    TShowCreateChecker checker(env);

    // Single-column bloom filter
    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key1 Uint64 NOT NULL,
                Key2 Uint64 NOT NULL,
                Value String,
                INDEX idx_bloom LOCAL USING bloom_filter ON (Key1),
                PRIMARY KEY (Key1, Key2)
            )
            PARTITION BY HASH(Key1)
            WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 2);
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key1` Uint64 NOT NULL,
                `Key2` Uint64 NOT NULL,
                `Value` String,
                INDEX `idx_bloom` LOCAL USING bloom_filter ON (`Key1`),
                PRIMARY KEY (`Key1`, `Key2`)
            )
            PARTITION BY HASH (`Key1`)
            WITH (
                STORE = COLUMN,
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 2
            );
        )"
    );

    // Bloom filter on second column
    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key1 Uint64 NOT NULL,
                Key2 Uint64 NOT NULL,
                Value String,
                INDEX idx_bloom LOCAL USING bloom_filter ON (Key2),
                PRIMARY KEY (Key1, Key2)
            )
            PARTITION BY HASH(Key1)
            WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 2);
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key1` Uint64 NOT NULL,
                `Key2` Uint64 NOT NULL,
                `Value` String,
                INDEX `idx_bloom` LOCAL USING bloom_filter ON (`Key2`),
                PRIMARY KEY (`Key1`, `Key2`)
            )
            PARTITION BY HASH (`Key1`)
            WITH (
                STORE = COLUMN,
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 2
            );
        )"
    );

    // Multiple single-column bloom filter indexes
    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key1 Uint64 NOT NULL,
                Key2 Uint64 NOT NULL,
                Value String,
                INDEX idx_bloom1 LOCAL USING bloom_filter ON (Key1),
                INDEX idx_bloom2 LOCAL USING bloom_filter ON (Key2),
                PRIMARY KEY (Key1, Key2)
            )
            PARTITION BY HASH(Key1)
            WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 2);
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key1` Uint64 NOT NULL,
                `Key2` Uint64 NOT NULL,
                `Value` String,
                INDEX `idx_bloom1` LOCAL USING bloom_filter ON (`Key1`),
                INDEX `idx_bloom2` LOCAL USING bloom_filter ON (`Key2`),
                PRIMARY KEY (`Key1`, `Key2`)
            )
            PARTITION BY HASH (`Key1`)
            WITH (
                STORE = COLUMN,
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 2
            );
        )"
    );

    // Bloom filter with custom false_positive_probability
    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key1 Uint64 NOT NULL,
                Value String,
                INDEX idx_bloom LOCAL USING bloom_filter ON (Key1) WITH (false_positive_probability=0.05),
                PRIMARY KEY (Key1)
            )
            PARTITION BY HASH(Key1)
            WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 2);
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key1` Uint64 NOT NULL,
                `Value` String,
                INDEX `idx_bloom` LOCAL USING bloom_filter ON (`Key1`) WITH (false_positive_probability=0.05),
                PRIMARY KEY (`Key1`)
            )
            PARTITION BY HASH (`Key1`)
            WITH (
                STORE = COLUMN,
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 2
            );
        )"
    );
}

Y_UNIT_TEST(ExternalDataSource) {
    TTestEnv env(1, 4, {.StoragePools = 3, .ShowCreateTable = true});

    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::SYSTEM_VIEWS, NActors::NLog::PRI_DEBUG);

    TShowCreateChecker checker(env);

    auto session = NQuery::TQueryClient(env.GetDriver()).GetSession().GetValueSync().GetSession();

    // The checker's constructor creates `tier1` as an S3-style external data
    // source with AWS authentication. The output must include every property
    // that was set on it (source type, location, and each AWS_* setting).
    auto tier1Query = checker.ShowCreateExternalDataSource(session, "tier1");
    UNIT_ASSERT_C(tier1Query.find("CREATE EXTERNAL DATA SOURCE") != std::string::npos, tier1Query);
    UNIT_ASSERT_C(tier1Query.find("SOURCE_TYPE = 'ObjectStorage'") != std::string::npos, tier1Query);
    UNIT_ASSERT_C(tier1Query.find("LOCATION = 'http://fake.fake/olap-tier1'") != std::string::npos, tier1Query);
    UNIT_ASSERT_C(tier1Query.find("AUTH_METHOD = 'AWS'") != std::string::npos, tier1Query);
    UNIT_ASSERT_C(tier1Query.find("AWS_ACCESS_KEY_ID_SECRET_NAME = 'accessKey'") != std::string::npos, tier1Query);
    UNIT_ASSERT_C(tier1Query.find("AWS_SECRET_ACCESS_KEY_SECRET_NAME = 'secretKey'") != std::string::npos, tier1Query);
    UNIT_ASSERT_C(tier1Query.find("AWS_REGION = 'ru-central1'") != std::string::npos, tier1Query);

    // Round-trip the AWS-authenticated source: drop tier1, recreate it from
    // the SHOW CREATE output, and confirm every auth property is preserved.
    // (Full-string equality is not stable — WITH-clause property order in the
    // formatted output is not deterministic.)
    ExecuteQuery(session, "DROP EXTERNAL DATA SOURCE `tier1`;");
    ExecuteQuery(session, tier1Query);
    auto tier1Recreated = checker.ShowCreateExternalDataSource(session, "tier1");
    for (const auto& expected : {
             "SOURCE_TYPE = 'ObjectStorage'",
             "LOCATION = 'http://fake.fake/olap-tier1'",
             "AUTH_METHOD = 'AWS'",
             "AWS_ACCESS_KEY_ID_SECRET_NAME = 'accessKey'",
             "AWS_SECRET_ACCESS_KEY_SECRET_NAME = 'secretKey'",
             "AWS_REGION = 'ru-central1'",
         }) {
        UNIT_ASSERT_C(tier1Recreated.find(expected) != std::string::npos,
            "recreated tier1 is missing '" << expected << "': " << tier1Recreated);
    }

    // Also exercise the AUTH_METHOD = NONE branch.
    ExecuteQuery(session, R"(
        CREATE EXTERNAL DATA SOURCE `eds_none` WITH (
            SOURCE_TYPE = "ObjectStorage",
            LOCATION = "http://fake.fake/no-auth",
            AUTH_METHOD = "NONE"
        );
    )");
    auto noAuthQuery = checker.ShowCreateExternalDataSource(session, "eds_none");
    UNIT_ASSERT_C(noAuthQuery.find("SOURCE_TYPE = 'ObjectStorage'") != std::string::npos, noAuthQuery);
    UNIT_ASSERT_C(noAuthQuery.find("LOCATION = 'http://fake.fake/no-auth'") != std::string::npos, noAuthQuery);
    UNIT_ASSERT_C(noAuthQuery.find("AUTH_METHOD = 'NONE'") != std::string::npos, noAuthQuery);

    ExecuteQuery(session, "DROP EXTERNAL DATA SOURCE `eds_none`;");
    ExecuteQuery(session, noAuthQuery);
    auto noAuthRecreated = checker.ShowCreateExternalDataSource(session, "eds_none");
    for (const auto& expected : {
             "SOURCE_TYPE = 'ObjectStorage'",
             "LOCATION = 'http://fake.fake/no-auth'",
             "AUTH_METHOD = 'NONE'",
         }) {
        UNIT_ASSERT_C(noAuthRecreated.find(expected) != std::string::npos,
            "recreated eds_none is missing '" << expected << "': " << noAuthRecreated);
    }
}

Y_UNIT_TEST(ExternalTable) {
    TTestEnv env(1, 4, {.StoragePools = 3, .ShowCreateTable = true});

    env.GetServer().GetRuntime()->SetLogPriority(NKikimrServices::SYSTEM_VIEWS, NActors::NLog::PRI_DEBUG);

    TShowCreateChecker checker(env);

    auto session = NQuery::TQueryClient(env.GetDriver()).GetSession().GetValueSync().GetSession();

    // `tier1` is created by the checker's constructor as an ObjectStorage
    // external data source.
    ExecuteQuery(session, R"(
        CREATE EXTERNAL TABLE `ext_table` (
            Key Uint64 NOT NULL,
            Value Utf8,
            Year Int32 NOT NULL
        ) WITH (
            DATA_SOURCE = "tier1",
            LOCATION = "/folder1/",
            FORMAT = "csv_with_names",
            COMPRESSION = "gzip",
            PARTITIONED_BY = "['Year']"
        );
    )");

    auto query = checker.ShowCreateExternalTable(session, "ext_table");
    UNIT_ASSERT_C(query.find("CREATE EXTERNAL TABLE") != std::string::npos, query);
    // The data source is referenced by its absolute path, the same way
    // SHOW CREATE TABLE reports external data sources used for tiering.
    for (const auto& expected : {
             "`Key` Uint64 NOT NULL",
             "`Value` Utf8",
             "`Year` Int32 NOT NULL",
             "DATA_SOURCE = '/Root/tier1'",
             "LOCATION = '/folder1/'",
             "FORMAT = 'csv_with_names'",
             "COMPRESSION = 'gzip'",
             "PARTITIONED_BY = '[\"Year\"]'",
         }) {
        UNIT_ASSERT_C(query.find(expected) != std::string::npos,
            "ext_table is missing '" << expected << "': " << query);
    }

    // Round-trip: drop the external table, recreate it from the SHOW CREATE
    // output and confirm every column and setting survived. (Full-string
    // equality is not stable — WITH-clause property order in the formatted
    // output is not deterministic.)
    ExecuteQuery(session, "DROP EXTERNAL TABLE `ext_table`;");
    ExecuteQuery(session, query);
    auto recreated = checker.ShowCreateExternalTable(session, "ext_table");
    for (const auto& expected : {
             "`Key` Uint64 NOT NULL",
             "`Value` Utf8",
             "`Year` Int32 NOT NULL",
             "DATA_SOURCE = '/Root/tier1'",
             "LOCATION = '/folder1/'",
             "FORMAT = 'csv_with_names'",
             "COMPRESSION = 'gzip'",
             "PARTITIONED_BY = '[\"Year\"]'",
         }) {
        UNIT_ASSERT_C(recreated.find(expected) != std::string::npos,
            "recreated ext_table is missing '" << expected << "': " << recreated);
    }

    // A minimal external table: no optional settings beyond the mandatory ones.
    ExecuteQuery(session, R"(
        CREATE EXTERNAL TABLE `ext_table_minimal` (
            Key Utf8 NOT NULL
        ) WITH (
            DATA_SOURCE = "tier1",
            LOCATION = "obj",
            FORMAT = "json_each_row"
        );
    )");
    auto minimalQuery = checker.ShowCreateExternalTable(session, "ext_table_minimal");
    UNIT_ASSERT_C(minimalQuery.find("`Key` Utf8 NOT NULL") != std::string::npos, minimalQuery);
    UNIT_ASSERT_C(minimalQuery.find("DATA_SOURCE = '/Root/tier1'") != std::string::npos, minimalQuery);
    UNIT_ASSERT_C(minimalQuery.find("LOCATION = 'obj'") != std::string::npos, minimalQuery);

    ExecuteQuery(session, "DROP EXTERNAL TABLE `ext_table_minimal`;");
    ExecuteQuery(session, minimalQuery);
    auto minimalRecreated = checker.ShowCreateExternalTable(session, "ext_table_minimal");
    UNIT_ASSERT_C(minimalRecreated.find("`Key` Utf8 NOT NULL") != std::string::npos, minimalRecreated);
    UNIT_ASSERT_C(minimalRecreated.find("FORMAT = 'json_each_row'") != std::string::npos, minimalRecreated);

    // Several partition columns: the list keeps its declared order and stays a
    // JSON list. `ext_table` above covers the one-column case, where the array
    // must not collapse into a scalar.
    ExecuteQuery(session, R"(
        CREATE EXTERNAL TABLE `ext_table_multi_partition` (
            Key Uint64 NOT NULL,
            Year Int32 NOT NULL,
            Month Int32 NOT NULL
        ) WITH (
            DATA_SOURCE = "tier1",
            LOCATION = "/folder2/",
            FORMAT = "csv_with_names",
            PARTITIONED_BY = "['Year', 'Month']"
        );
    )");
    auto multiQuery = checker.ShowCreateExternalTable(session, "ext_table_multi_partition");
    UNIT_ASSERT_C(multiQuery.find("PARTITIONED_BY = '[\"Year\", \"Month\"]'") != std::string::npos, multiQuery);

    ExecuteQuery(session, "DROP EXTERNAL TABLE `ext_table_multi_partition`;");
    ExecuteQuery(session, multiQuery);
    auto multiRecreated = checker.ShowCreateExternalTable(session, "ext_table_multi_partition");
    for (const auto& expected : {
             "`Key` Uint64 NOT NULL",
             "`Year` Int32 NOT NULL",
             "`Month` Int32 NOT NULL",
             "LOCATION = '/folder2/'",
             "PARTITIONED_BY = '[\"Year\", \"Month\"]'",
         }) {
        UNIT_ASSERT_C(multiRecreated.find(expected) != std::string::npos,
            "recreated ext_table_multi_partition is missing '" << expected << "': " << multiRecreated);
    }

    // A path type mismatch must be reported instead of silently formatting the
    // wrong kind of object: `tier1` is an external data source, not an
    // external table.
    auto mismatch = session.ExecuteQuery(
        "SHOW CREATE EXTERNAL TABLE `tier1`;", NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_UNEQUAL_C(mismatch.GetStatus(), EStatus::SUCCESS, "expected SHOW CREATE EXTERNAL TABLE to fail on an external data source");
    UNIT_ASSERT_STRING_CONTAINS(mismatch.GetIssues().ToString(), "Path type mismatch");

    // And the other way round: an external table is not a table.
    auto reverseMismatch = session.ExecuteQuery(
        "SHOW CREATE TABLE `ext_table`;", NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_UNEQUAL_C(reverseMismatch.GetStatus(), EStatus::SUCCESS, "expected SHOW CREATE TABLE to fail on an external table");
    UNIT_ASSERT_STRING_CONTAINS(reverseMismatch.GetIssues().ToString(), "Path type mismatch");
}

Y_UNIT_TEST(TableColumnLocalBloomNgramFilterIndex) {
    TTestEnv env(1, 4, {
        .StoragePools = 3,
        .ShowCreateTable = true,
        .EnableLocalBloomNgramFilterIndex = true,
        .EnableLocalIndexAsSchemeObject = true,
    });

    TShowCreateChecker checker(env);

    // Single-column bloom ngram filter
    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key1 Uint64 NOT NULL,
                Key2 Uint64 NOT NULL,
                Value String,
                INDEX idx_ngram LOCAL USING bloom_ngram_filter ON (Value) WITH (ngram_size=3),
                PRIMARY KEY (Key1, Key2)
            )
            PARTITION BY HASH(Key1)
            WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 2);
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key1` Uint64 NOT NULL,
                `Key2` Uint64 NOT NULL,
                `Value` String,
                INDEX `idx_ngram` LOCAL USING bloom_ngram_filter ON (`Value`) WITH (ngram_size=3),
                PRIMARY KEY (`Key1`, `Key2`)
            )
            PARTITION BY HASH (`Key1`)
            WITH (
                STORE = COLUMN,
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 2
            );
        )"
    );

    // Bloom ngram filter with custom false_positive_probability
    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key1 Uint64 NOT NULL,
                Value String,
                INDEX idx_ngram LOCAL USING bloom_ngram_filter ON (Value) WITH (ngram_size=3, false_positive_probability=0.05),
                PRIMARY KEY (Key1)
            )
            PARTITION BY HASH(Key1)
            WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 2);
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key1` Uint64 NOT NULL,
                `Value` String,
                INDEX `idx_ngram` LOCAL USING bloom_ngram_filter ON (`Value`) WITH (ngram_size=3, false_positive_probability=0.05),
                PRIMARY KEY (`Key1`)
            )
            PARTITION BY HASH (`Key1`)
            WITH (
                STORE = COLUMN,
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 2
            );
        )"
    );

    // Bloom ngram filter with case_sensitive parameter
    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key1 Uint64 NOT NULL,
                Value String,
                INDEX idx_ngram_false LOCAL USING bloom_ngram_filter ON (Value) WITH (ngram_size=3, case_sensitive=false),
                INDEX idx_ngram_true LOCAL USING bloom_ngram_filter ON (Value) WITH (ngram_size=3, case_sensitive=true),
                PRIMARY KEY (Key1)
            )
            PARTITION BY HASH(Key1)
            WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 2);
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key1` Uint64 NOT NULL,
                `Value` String,
                INDEX `idx_ngram_false` LOCAL USING bloom_ngram_filter ON (`Value`) WITH (ngram_size=3, case_sensitive=FALSE),
                INDEX `idx_ngram_true` LOCAL USING bloom_ngram_filter ON (`Value`) WITH (ngram_size=3),
                PRIMARY KEY (`Key1`)
            )
            PARTITION BY HASH (`Key1`)
            WITH (
                STORE = COLUMN,
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 2
            );
        )"
    );

    // Multiple bloom ngram filter indexes
    checker.CheckShowCreateTable(
        R"(
            CREATE TABLE test_show_create (
                Key1 Uint64 NOT NULL,
                Key2 Uint64 NOT NULL,
                Value1 String,
                Value2 String,
                INDEX idx_ngram1 LOCAL USING bloom_ngram_filter ON (Value1) WITH (ngram_size=3),
                INDEX idx_ngram2 LOCAL USING bloom_ngram_filter ON (Value2) WITH (ngram_size=4),
                PRIMARY KEY (Key1, Key2)
            )
            PARTITION BY HASH(Key1)
            WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 2);
        )", "test_show_create",
        R"(
            CREATE TABLE `test_show_create` (
                `Key1` Uint64 NOT NULL,
                `Key2` Uint64 NOT NULL,
                `Value1` String,
                `Value2` String,
                INDEX `idx_ngram1` LOCAL USING bloom_ngram_filter ON (`Value1`) WITH (ngram_size=3),
                INDEX `idx_ngram2` LOCAL USING bloom_ngram_filter ON (`Value2`) WITH (ngram_size=4),
                PRIMARY KEY (`Key1`, `Key2`)
            )
            PARTITION BY HASH (`Key1`)
            WITH (
                STORE = COLUMN,
                AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 2
            );
        )"
    );
}

} // ShowCreateSystemView

} // NSysView
} // NKikimr
