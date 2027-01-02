#include "common.h"

#include <ydb/core/base/counters.h>
#include <ydb/core/base/feature_flags_service.h>
#include <ydb/core/base/localdb.h>
#include <ydb/core/fq/libs/checkpoint_storage/events/events.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/kqp/ut/federated_query/common/common.h>
#include <ydb/core/sys_view/common/registry.h>

#include <ydb/library/actors/core/mon.h>
#include <ydb/library/testlib/s3_recipe_helper/s3_recipe_helper.h>
#include <ydb/library/testlib/solomon_helpers/solomon_emulator_helpers.h>
#include <ydb/library/yql/dq/actors/compute/dq_checkpoints.h>
#include <ydb/public/lib/ydb_cli/commands/interactive/common/json_utils.h>
#include <ydb/public/lib/ydb_cli/dump/dump.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/scheme/scheme.h>

#include <fmt/format.h>
#include <util/folder/tempdir.h>
#include <util/system/sanitizers.h>

#include <random>

namespace {

struct TMockMonHttpRequest: NMonitoring::IMonHttpRequest {
    TCgiParameters Params_;

    explicit TMockMonHttpRequest(const TString& params) {
        Params_.Scan(params);
    }

    const TCgiParameters& GetParams() const override {
        return Params_;
    }

    IOutputStream& Output() override {
        Y_ABORT("Not implemented");
    }

    HTTP_METHOD GetMethod() const override {
        Y_ABORT("Not implemented");
    }

    TStringBuf GetPath() const override {
        Y_ABORT("Not implemented");
    }

    TStringBuf GetPathInfo() const override {
        Y_ABORT("Not implemented");
    }

    TStringBuf GetUri() const override {
        Y_ABORT("Not implemented");
    }

    const TCgiParameters& GetPostParams() const override {
        Y_ABORT("Not implemented");
    }

    TStringBuf GetPostContent() const override {
        Y_ABORT("Not implemented");
    }

    const THttpHeaders& GetHeaders() const override {
        Y_ABORT("Not implemented");
    }

    TStringBuf GetHeader(TStringBuf) const override {
        Y_ABORT("Not implemented");
    }

    TStringBuf GetCookie(TStringBuf) const override {
        Y_ABORT("Not implemented");
    }

    TString GetRemoteAddr() const override {
        Y_ABORT("Not implemented");
    }

    TString GetServiceTitle() const override {
        Y_ABORT("Not implemented");
    }

    NMonitoring::IMonPage* GetPage() const override {
        Y_ABORT("Not implemented");
    }

    NMonitoring::IMonHttpRequest* MakeChild(NMonitoring::IMonPage*, const TString&) const override {
        Y_ABORT("Not implemented");
    }
};

}   // namespace

namespace NKikimr::NKqp {

using namespace NYdb;
using namespace NYdb::NQuery;
using namespace fmt::literals;
using namespace NYql::NConnector::NTest;
using namespace NTestUtils;
using namespace NFederatedQueryTest;
using namespace NYdb::NConsoleClient::NAi;

namespace {

class THoppingWindowTestFixture: public TStreamingTestFixture {
public:
    const TString InputTopic = MakeExternalName("hoppingInput");
    const TString OutputTopic = MakeExternalName("hoppingOutput");

    void Init(bool enabled, bool watermarks = false) {
        auto& config = SetupAppConfig();
        config.MutableFeatureFlags()->SetEnableHoppingWindowStartCheck(enabled);
        config.MutableTableServiceConfig()->SetEnableWatermarks(watermarks);
        config.MutableTableServiceConfig()->SetEnableWatermarksAdvanced(watermarks);
        CreateTopic(InputTopic);
        CreatePqSource("hoppingSource");
    }

    void DropTopics() {
        DropTopic(InputTopic);
    }

    void WriteEvent(i32 key, TInstant time) {
        WriteTopicMessage(InputTopic, fmt::format(R"({{"Key":{},"Ts":"{}"}})", key, time.ToString()));
    }

    void WaitCheckpoint() {
        const auto completed = GetCounters()->GetSubgroup("subsystem", "checkpoint_coordinator")->GetCounter("CompletedCheckpoints", true);
        const auto initial = completed->Val();
        NTestUtils::WaitFor(TDuration::Seconds(15), "hopping state and source offsets checkpointed", [&](TString& error) {
            error = TStringBuilder() << "Completed " << completed->Val() << ", need " << initial + 2;
            return completed->Val() >= initial + 2;
        });
    }

    void CheckEvictedKeysAfterRestart(bool watermarks) {
        Init(/* enabled */ true, watermarks);
        Y_DEFER {
            DropTopics();
        };
        CreateScopedTopic(OutputTopic);
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY hoppingQuery AS DO BEGIN
                PRAGMA ydb.MaxTasksPerStage = "1";
                PRAGMA ydb.OverridePlanner = @@ [
                    {{ "tx": 0, "stage": 0, "tasks": 1 }},
                    {{ "tx": 0, "stage": 1, "tasks": 1 }}
                ] @@;
                $windows = SELECT Key, COUNT(*) AS Count, HOP_START() AS Ts
                    FROM hoppingSource.`{input_topic}` WITH (
                        FORMAT = "json_each_row", SCHEMA (Key Int32 NOT NULL, Ts String NOT NULL) {}
                    )
                    GROUP BY {}, Key;
                INSERT INTO hoppingSource.`{output_topic}`
                    SELECT Unwrap(CAST(Key AS String) || ":" || CAST(Count AS String) || ":" || CAST(Ts AS String))
                    FROM $windows;
            END DO
        )", watermarks ? R"(, WATERMARK = CAST(Ts AS Timestamp) - Interval("PT0S"), WATERMARK_IDLE_TIMEOUT = "PT1H")" : "",
            watermarks ? R"(HoppingWindow(Unwrap(CAST(Ts AS Timestamp)), "PT1S", "PT1S"))"
                       : R"(HOP(Unwrap(CAST(Ts AS Timestamp)), "PT1S", "PT1S", "PT0S"))", "input_topic"_a = InputTopic,
            "output_topic"_a = OutputTopic));

        // Keep explicit event-time watermarks within the source's five-minute future limit.
        const auto base = TInstant::Seconds(TInstant::Now().Seconds());
        const auto output = [&](i32 key, ui64 count, ui64 second) {
            return fmt::format("{}:{}:{}", key, count, (base + TDuration::Seconds(second)).ToStringUpToSeconds());
        };
        std::vector<std::string> expected = { output(1, 1, 0) };
        WriteEvent(1, base);
        WriteEvent(2, base + TDuration::Seconds(20));
        ReadTopicMessages(OutputTopic, expected);

        // Key 1 has been removed after its window closed. Neither it nor a new
        // key may recreate a window behind the global event-time frontier.
        WriteEvent(1, base);
        WriteEvent(3, base);
        WriteEvent(2, base + TDuration::Seconds(40));
        expected.push_back(output(2, 1, 20));
        ReadTopicMessages(OutputTopic, expected);
        WaitCheckpoint();
        ExecQuery("ALTER STREAMING QUERY hoppingQuery SET (RUN = FALSE)");
        CheckScriptExecutionsCount(1, 0);

        // No new watermark has arrived after restart: the restored minimum
        // window start must reject both returning and previously unseen keys.
        WriteEvent(1, base);
        WriteEvent(4, base);
        WriteEvent(2, base + TDuration::Seconds(40));
        WriteEvent(2, base + TDuration::Seconds(60));
        ExecQuery("ALTER STREAMING QUERY hoppingQuery SET (RUN = TRUE)");
        CheckScriptExecutionsCount(2, 1);
        expected.push_back(output(2, 2, 40));   // The open aggregate must also survive the checkpoint.
        ReadTopicMessages(OutputTopic, expected);
        WaitCheckpoint();
        EnsureTopicEndOffset(OutputTopic, expected.size());
    }
};

}   // anonymous namespace

Y_UNIT_TEST_SUITE(KqpStreamingQueriesDdl) {
    Y_UNIT_TEST_TWIN_F(HoppingEvictedKeysInOrdinaryQuery, Enabled, THoppingWindowTestFixture) {
        Init(Enabled);
        Y_DEFER {
            DropTopics();
        };
        const auto base = TInstant::ParseIso8601("2026-09-24T00:00:00Z");
        for (ui32 day = 1; day <= 3; ++day) {
            WriteEvent(1, base);
            WriteEvent(2, base + TDuration::Days(day));
        }
        const auto results = ExecQuery(fmt::format(R"(
            PRAGMA ydb.MaxTasksPerStage = "1";
            PRAGMA ydb.OverridePlanner = @@ [
                {{ "tx": 0, "stage": 0, "tasks": 1 }},
                {{ "tx": 0, "stage": 1, "tasks": 1 }}
            ] @@;
            SELECT Key, COUNT(*) AS Count, HOP_START() AS Ts
            FROM hoppingSource.`{input_topic}` WITH (
                FORMAT = "json_each_row", SCHEMA (Key Int32 NOT NULL, Ts String NOT NULL)
            )
            GROUP BY HOP(Unwrap(CAST(Ts AS Timestamp)), "PT1S", "PT1S", "PT0S"), Key
            ORDER BY Key, Ts;
        )", "input_topic"_a = InputTopic));
        UNIT_ASSERT_VALUES_EQUAL(results.size(), 1);
        std::vector<std::pair<i32, TInstant>> expected;
        // With the flag disabled, preserve the old behavior, including reopening
        // the same already emitted window for key 1 on every late event.
        for (ui32 i = 0; i < (Enabled ? 1 : 3); ++i) {
            expected.emplace_back(1, base);
        }
        for (ui32 day = 1; day <= 3; ++day) {
            expected.emplace_back(2, base + TDuration::Days(day));
        }
        size_t index = 0;
        CheckScriptResult(results.front(), 3, expected.size(), [&](NYdb::TResultSetParser& row) {
            UNIT_ASSERT_VALUES_EQUAL(row.ColumnParser("Key").GetInt32(), expected[index].first);
            UNIT_ASSERT_VALUES_EQUAL(row.ColumnParser("Count").GetUint64(), 1);
            UNIT_ASSERT_VALUES_EQUAL(*row.ColumnParser("Ts").GetOptionalTimestamp(), expected[index].second);
            ++index;
        });
    }

    Y_UNIT_TEST_TWIN_F(HoppingEvictedKeysBeforeAndAfterRestart, Watermarks, THoppingWindowTestFixture) {
        CheckEvictedKeysAfterRestart(Watermarks);
    }

    void ConfigureRowDispatcherMemoryLimit(TStreamingTestFixture & self, ui64 memoryLimit) {
        auto& appConfig = self.SetupAppConfig();
        appConfig.MutableFeatureFlags()->SetEnableSharedReadingInStreamingQueries(true);
        appConfig.MutableFeatureFlags()->SetEnableSharedReadingStructuredJsonParsing(true);
        appConfig.MutableFeatureFlags()->SetEnableRowDispatcherMemoryLimiting(true);
        appConfig.MutableFeatureFlags()->SetEnableStreamingQueriesCounters(false);
        auto& resourceManager = *appConfig.MutableTableServiceConfig()->MutableResourceManager();
        // The row dispatcher takes its memory from the resource manager, limited by the resource broker queue (the
        // memory controller doesn't run in these tests). The memory of the query tasks is limited separately, by the
        // compute scheduler - it doesn't matter here
        resourceManager.SetKqpLevelCacheMaxSizeBytes(0);
        auto* queue = appConfig.MutableResourceBrokerConfig()->AddQueues();
        queue->SetName(NLocalDb::KqpResourceManagerQueue);
        queue->MutableLimit()->SetMemory(memoryLimit);
        resourceManager.SetMkqlLightProgramMemoryLimit(128_KB);
        resourceManager.SetMkqlHeavyProgramMemoryLimit(128_KB);
        resourceManager.SetChannelBufferSize(128_KB);
    }

    void CreateRowDispatcherMemoryLimitTopics(TStreamingTestFixture & self, const TString& inputTopic, const TString& outputTopic) {
        self.GetRuntime().SetLogPriority(NKikimrServices::FQ_ROW_DISPATCHER, NLog::PRI_DEBUG);
        self.ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");
        self.CreateTopic(inputTopic);
        self.CreateTopic(outputTopic);
        self.ExecQuery(fmt::format(R"(
            CREATE EXTERNAL DATA SOURCE memoryLimitSource WITH (
                SOURCE_TYPE = "Ydb",
                LOCATION = "{endpoint}",
                DATABASE_NAME = "{database}",
                AUTH_METHOD = "NONE",
                SHARED_READING = "true"
            );)", "endpoint"_a = TStreamingTestFixture::YDB_ENDPOINT, "database"_a = TStreamingTestFixture::YDB_DATABASE));
    }

    void DropRowDispatcherMemoryLimitTopics(TStreamingTestFixture & self, const TString& inputTopic, const TString& outputTopic) {
        self.DropTopic(inputTopic);
        self.DropTopic(outputTopic);
    }

    void WaitForRowDispatcherMemoryLimit(TStreamingTestFixture & self, const TString& memoryName) {
        WaitFor(TDuration::Seconds(60), "Row Dispatcher memory limit", [&](TString& error) {
            const auto result = self.GetQueryClient()
                                    ->ExecuteQuery(R"(
                SELECT Issues FROM `.sys/streaming_queries` WHERE Path = "/Root/memoryLimitQuery";
            )", TTxControl::NoTx())
                                    .ExtractValueSync();
            error = result.GetIssues().ToOneLineString();
            // The diagnostic query shares the deliberately small node memory limit with
            // streaming query startup and checkpoint metadata queries. Retry this planner
            // rejection as well: the SDK does not retry PRECONDITION_FAILED.
            if (result.GetStatus() == EStatus::PRECONDITION_FAILED &&
                error.Contains("Not enough resources to execute query locally and no information about other nodes")) {
                return false;
            }
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, error);
            UNIT_ASSERT_VALUES_EQUAL(result.GetResultSets().size(), 1);
            self.CheckScriptResult(result.GetResultSet(0), 1, 1, [&](TResultSetParser& resultSet) {
                error = resultSet.ColumnParser("Issues").GetOptionalUtf8().value_or("");
            });
            return error.contains("Row dispatcher memory limit exceeded") && error.contains("bytes for " + memoryName) &&
                   error.contains("failed with code OVERLOADED");
        });
        UNIT_ASSERT_GT(self.GetCounters()->GetCounter("RM/NotEnoughMemory", true)->Val(), 0);
        self.ExecQuery("ALTER STREAMING QUERY memoryLimitQuery SET (RUN = FALSE);");
    }

    Y_UNIT_TEST_F(RowDispatcherMemoryLimitOnParserCreation, TStreamingTestFixture) {
        CheckpointPeriod = TDuration::Days(1);   // checkpoint queries would take the node total the test is tuned for
        // the query tasks used to take about 1 MiB of the same limit, the parser still needs more than what is left
        constexpr ui64 memoryLimit = 7_MB;
        ConfigureRowDispatcherMemoryLimit(*this, memoryLimit);
        const auto pqGateway = SetupMockPqGateway();
        const auto inputTopic = MakeExternalName("memoryLimitInput");
        const auto outputTopic = MakeExternalName("memoryLimitOutput");
        CreateRowDispatcherMemoryLimitTopics(*this, inputTopic, outputTopic);
        Y_DEFER {
            DropRowDispatcherMemoryLimitTopics(*this, inputTopic, outputTopic);
        };

        TStringBuilder schema;
        TStringBuilder columns;
        for (size_t i = 0; i < 512; ++i) {
            if (i) {
                schema << ", ";
                columns << ", ";
            }
            schema << "c" << i << " String NOT NULL";
            columns << "c" << i;
        }
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY memoryLimitQuery AS DO BEGIN
                INSERT INTO memoryLimitSource.`{output_topic}`
                SELECT String::JoinFromList(AsList({columns}), "")
                FROM memoryLimitSource.`{input_topic}` WITH (
                    FORMAT = "json_each_row", SCHEMA ({schema})
                );
            END DO;)", "columns"_a = TString(columns), "schema"_a = TString(schema), "input_topic"_a = inputTopic,
            "output_topic"_a = outputTopic));

        WaitForRowDispatcherMemoryLimit(*this, "JsonParserAlloc");
        const auto formatCounters = GetCounters()->GetSubgroup("subsystem", "row_dispatcher")->GetSubgroup("format", "json_each_row");
        UNIT_ASSERT(!formatCounters->FindCounter("ActiveFilters"));
        UNIT_ASSERT(!pqGateway->ExtractReadSession(inputTopic));
    }

    Y_UNIT_TEST_F(RowDispatcherMemoryLimitOnReadSessionCreation, TStreamingTestFixture) {
        CheckpointPeriod = TDuration::Days(1);   // checkpoint queries would take the node total the test is tuned for
        ConfigureRowDispatcherMemoryLimit(*this, 12_MB);
        const auto pqGateway = SetupMockPqGateway();
        const auto inputTopic = MakeExternalName("memoryLimitInput");
        const auto outputTopic = MakeExternalName("memoryLimitOutput");
        CreateRowDispatcherMemoryLimitTopics(*this, inputTopic, outputTopic);
        Y_DEFER {
            DropRowDispatcherMemoryLimitTopics(*this, inputTopic, outputTopic);
        };
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY memoryLimitQuery AS DO BEGIN
                INSERT INTO memoryLimitSource.`{output_topic}`
                SELECT Data FROM memoryLimitSource.`{input_topic}`;
            END DO;
        )", "input_topic"_a = inputTopic, "output_topic"_a = outputTopic));

        WaitForRowDispatcherMemoryLimit(*this, "ReadSessionMemory");
        const auto formatCounters = GetCounters()->GetSubgroup("subsystem", "row_dispatcher")->GetSubgroup("format", "raw");
        UNIT_ASSERT(formatCounters->FindCounter("ActiveFilters"));
        UNIT_ASSERT(!pqGateway->ExtractReadSession(inputTopic));
    }

    Y_UNIT_TEST_F(RowDispatcherMemoryLimitOnLargeMessage, TStreamingTestFixture) {
        CheckpointPeriod = TDuration::Days(1);   // checkpoint queries would take the node total the test is tuned for
        ConfigureRowDispatcherMemoryLimit(*this, 64_MB);
        const auto inputTopic = MakeExternalName("memoryLimitInput");
        const auto outputTopic = MakeExternalName("memoryLimitOutput");
        CreateRowDispatcherMemoryLimitTopics(*this, inputTopic, outputTopic);
        Y_DEFER {
            DropRowDispatcherMemoryLimitTopics(*this, inputTopic, outputTopic);
        };
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY memoryLimitQuery AS DO BEGIN
                INSERT INTO memoryLimitSource.`{output_topic}`
                SELECT value FROM memoryLimitSource.`{input_topic}` WITH (
                    FORMAT = "json_each_row", SCHEMA (value String NOT NULL)
                );
            END DO;
        )", "input_topic"_a = inputTopic, "output_topic"_a = outputTopic));

        WaitStreamingQueryStatus("memoryLimitQuery");
        WriteTopicMessage(inputTopic, R"({"value": "small"})");
        const auto readBytes = GetCounters()->GetSubgroup("subsystem", "row_dispatcher")->GetCounter("SessionDataRate", true);
        WaitFor(TDuration::Seconds(60), "Row Dispatcher receives the control message", [&] {
            return readBytes->Val() > 0;
        });
        ReadTopicMessages(outputTopic, { "small" });
        WriteTopicMessage(inputTopic, "{\"value\":\"" + std::string(8_MB, 'x') + "\"}");
        WaitForRowDispatcherMemoryLimit(*this, "SimdJsonMemory");
    }

    Y_UNIT_TEST_F(CreateAndAlterStreamingQuery, TStreamingWithSchemaSecretsTestFixture) {
        ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");

        const auto inputTopicName = MakeExternalName("createAndAlterStreamingQueryInputTopic");
        const auto outputTopicName = MakeExternalName("createAndAlterStreamingQueryOutputTopic");
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName);

        constexpr char pqSourceName[] = "sourceName";
        CreatePqSource(pqSourceName);

        constexpr char queryName[] = "streamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE SECRET test_secret WITH (value = "1234");
            CREATE TABLE test_table1 (Key Int32 NOT NULL, PRIMARY KEY (Key));
            GRANT ALL ON `/Root/test_table1` TO `test@builtin`;
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                INSERT INTO `{pq_source}`.`{output_topic}`
                SELECT key || value FROM `{pq_source}`.`{input_topic}` WITH (
                    FORMAT = "json_each_row",
                    SCHEMA (
                        key String NOT NULL,
                        value String NOT NULL
                    )
                )
                WHERE value REGEXP ".*v.*a.*l.*"
            END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName,
            "output_topic"_a = outputTopicName));

        {
            const auto tableDesc = Navigate(
                GetRuntime(), GetRuntime().AllocateEdgeActor(), "/Root/test_table1", NSchemeCache::TSchemeCacheNavigate::EOp::OpUnknown);
            const auto& table = tableDesc->ResultSet.at(0);
            UNIT_ASSERT_VALUES_EQUAL(table.Kind, NSchemeCache::TSchemeCacheNavigate::EKind::KindTable);
            UNIT_ASSERT(table.SecurityObject->CheckAccess(NACLib::GenericFull, NACLib::TUserToken("test@builtin", {})));
        }

        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));

        const auto checkpointId = GetStreamingQueryCheckpointId(queryName);
        WaitCheckpointUpdate(checkpointId);

        WriteTopicMessage(inputTopicName, R"({"key": "key1", "value": "value1"})");
        ReadTopicMessages(outputTopicName, { "key1value1" });
        WaitCheckpointUpdate(checkpointId);

        // Seeing the output only means the message was processed, not that its input offset
        // is durable. ALTER with a changed query text cancels the running execution and the
        // new one restores offsets from the last *completed* checkpoint, so an offset that is
        // not checkpointed yet makes the message replay (at-least-once). Wait for two
        // checkpoint updates: the first may belong to a checkpoint whose barrier was injected
        // before the message was consumed, the second is guaranteed to be injected after it.
        WaitCheckpointUpdate(checkpointId);
        WaitCheckpointUpdate(checkpointId);

        ExecQuery(fmt::format(R"(
            CREATE TABLE test_table2 (Key Int32 NOT NULL, PRIMARY KEY (Key));
            ALTER STREAMING QUERY `{query_name}` SET (
                FORCE = TRUE
            ) AS
            DO BEGIN
                INSERT INTO `{pq_source}`.`{output_topic}`
                SELECT value || key FROM `{pq_source}`.`{input_topic}` WITH (
                    FORMAT = "json_each_row",
                    SCHEMA (
                        key String NOT NULL,
                        value String NOT NULL
                    )
                )
            END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName,
            "output_topic"_a = outputTopicName));

        CheckScriptExecutionsCount(2, 1);
        Sleep(TDuration::Seconds(1));

        {
            auto appCounters = GetCounters("tablets")->GetSubgroup("type", "SchemeShard")->GetSubgroup("category", "app");
            WaitFor(TDuration::Seconds(60), "StreamingQueryCount and RunningStreamingQueryCount reach 1", [&](TString& error) {
                auto queryCount = appCounters->GetCounter("SUM(SchemeShard/StreamingQueryCount)", false)->Val();
                auto runningCount = appCounters->GetCounter("SUM(SchemeShard/RunningStreamingQueryCount)", false)->Val();
                error = TStringBuilder() << "StreamingQueryCount=" << queryCount << ", RunningStreamingQueryCount=" << runningCount
                                         << ", expected both to be 1";
                return queryCount == 1 && runningCount == 1;
            });
        }

        WriteTopicMessage(inputTopicName, R"({"key": "key2", "value": "value2"})");
        ReadTopicMessages(outputTopicName, { "key1value1", "value2key2" });

        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY `{query_name}` SET (
                RUN = FALSE
            );)", "query_name"_a = queryName));

        CheckScriptExecutionsCount(2, 0);
        {
            auto appCounters = GetCounters("tablets")->GetSubgroup("type", "SchemeShard")->GetSubgroup("category", "app");
            WaitFor(TDuration::Seconds(60), "StreamingQueryCount and RunningStreamingQueryCount reach 1", [&](TString& error) {
                auto queryCount = appCounters->GetCounter("SUM(SchemeShard/StreamingQueryCount)", false)->Val();
                auto runningCount = appCounters->GetCounter("SUM(SchemeShard/RunningStreamingQueryCount)", false)->Val();
                error = TStringBuilder() << "StreamingQueryCount=" << queryCount << ", RunningStreamingQueryCount=" << runningCount;
                return queryCount == 1 && runningCount == 0;
            });
        }

        {
            const TString issuesJson = GetStreamingQueryIssues(queryName);
            Cerr << "Issues: " << issuesJson << Endl;

            TJsonParser issuesParser;
            UNIT_ASSERT(issuesParser.Parse(issuesJson));
            UNIT_ASSERT_VALUES_EQUAL(issuesParser.GetValue().GetIntegerRobust(), 1);

            issuesParser = issuesParser.GetKey("issues");
            UNIT_ASSERT_VALUES_EQUAL(issuesParser.GetValue().GetIntegerRobust(), 1);

            issuesParser = issuesParser.GetElement(0);
            UNIT_ASSERT_VALUES_EQUAL(issuesParser.GetValue().GetIntegerRobust(), 2);
            UNIT_ASSERT_VALUES_EQUAL(issuesParser.GetKey("message").GetString(), "Request was canceled by user");
            UNIT_ASSERT_VALUES_EQUAL(issuesParser.GetKey("severity").GetValue().GetIntegerSafe(), static_cast<i64>(NYql::TSeverityIds::S_INFO));
        }
    }

    Y_UNIT_TEST_F(CreateAndDropStreamingQuery, TStreamingTestFixture) {
        constexpr char inputTopicName[] = "createAndDropStreamingQueryInputTopic";
        constexpr char outputTopicName[] = "createAndDropStreamingQueryOutputTopic";
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName);

        constexpr char pqSourceName[] = "sourceName";
        CreatePqSource(pqSourceName);

        constexpr char queryName[] = "streamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                INSERT INTO `{pq_source}`.`{output_topic}`
                SELECT key || value FROM `{pq_source}`.`{input_topic}` WITH (
                    FORMAT = "json_each_row",
                    SCHEMA (
                        key String NOT NULL,
                        value String NOT NULL
                    )
                )
            END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName,
            "output_topic"_a = outputTopicName));

        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));

        WriteTopicMessage(inputTopicName, R"({"key": "key1", "value": "value1"})");
        ReadTopicMessages(outputTopicName, { "key1value1" });

        ExecQuery(fmt::format(R"(
            DROP STREAMING QUERY `{query_name}`;)", "query_name"_a = queryName));

        CheckScriptExecutionsCount(0, 0);

        {
            auto appCounters = GetCounters("tablets")->GetSubgroup("type", "SchemeShard")->GetSubgroup("category", "app");
            WaitFor(TDuration::Seconds(60), "StreamingQueryCount and RunningStreamingQueryCount reach 1", [&](TString& error) {
                auto queryCount = appCounters->GetCounter("SUM(SchemeShard/StreamingQueryCount)", false)->Val();
                auto runningCount = appCounters->GetCounter("SUM(SchemeShard/RunningStreamingQueryCount)", false)->Val();
                error = TStringBuilder() << "StreamingQueryCount=" << queryCount << ", RunningStreamingQueryCount=" << runningCount;
                return queryCount == 0 && runningCount == 0;
            });
        }
    }

    Y_UNIT_TEST_F(MaxPartitionReadSkewWithRestartAndCheckpoint, TStreamingTestFixture) {
        SetupAppConfig().MutableTableServiceConfig()->SetEnableStreamingPartitionBalancing(true);

        constexpr ui32 partitionCount = 10;
        constexpr char inputTopicName[] = "maxPartitionReadSkewRestartInputTopic";
        constexpr char outputTopicName[] = "maxPartitionReadSkewRestartOutputTopic";
        CreateScopedTopicExt(inputTopicName, NTopic::TCreateTopicSettings().PartitioningSettings(partitionCount, partitionCount));
        CreateScopedTopic(outputTopicName);

        constexpr char pqSourceName[] = "sourceName";
        CreatePqSource(pqSourceName);

        constexpr char queryName[] = "streamingQuery";
        ExecQuery(fmt::format(
            R"sql(
                CREATE STREAMING QUERY `{query_name}` AS
                DO BEGIN
                    PRAGMA pq.MaxPartitionReadSkew = "10s";

                    INSERT INTO `{pq_source}`.`{output_topic}`
                    SELECT time
                    FROM `{pq_source}`.`{input_topic}`
                    WITH (
                        FORMAT = "json_each_row",
                        SCHEMA (time String NOT NULL)
                    )
                    WHERE time LIKE "%lunch%";
                END DO;
            )sql", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName,
            "output_topic"_a = outputTopicName));

        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));

        std::vector<std::string> firstBatch;
        for (ui32 p = 0; p < partitionCount; ++p) {
            firstBatch.push_back(fmt::format("lunch time {}", p));
            WriteTopicMessage(inputTopicName, fmt::format(R"({{"time": "lunch time {}"}})", p), p);
        }
        ReadTopicMessages(outputTopicName, firstBatch, TInstant::Now() - TDuration::Seconds(100), /* sort */ true);

        Sleep(CheckpointPeriod * 3);

        ExecQuery(fmt::format(
            R"sql(
                ALTER STREAMING QUERY `{query_name}` SET (RUN = FALSE);
            )sql", "query_name"_a = queryName));

        CheckScriptExecutionsCount(1, 0);
        Sleep(TDuration::MilliSeconds(500));

        std::vector<std::string> secondBatch;
        for (ui32 p = 0; p < partitionCount; ++p) {
            secondBatch.push_back(fmt::format("next lunch time {}", p));
            WriteTopicMessage(inputTopicName, fmt::format(R"({{"time": "next lunch time {}"}})", p), p);
        }

        ExecQuery(fmt::format(
            R"sql(
                ALTER STREAMING QUERY `{query_name}` SET (RUN = TRUE);
            )sql", "query_name"_a = queryName));

        CheckScriptExecutionsCount(2, 1);   // 2 executions (initial + restarted), 1 lease (running)
        std::vector<std::string> allExpected;
        for (const auto& s : firstBatch) {
            allExpected.push_back(s);
        }
        for (const auto& s : secondBatch) {
            allExpected.push_back(s);
        }
        ReadTopicMessages(outputTopicName, allExpected, TInstant::Now() - TDuration::Seconds(100), /* sort */ true);
    }

    Y_UNIT_TEST_F(IdleTimeoutPartitionSessionBalancer, TStreamingTestFixture) {
        {
            auto& appConfig = SetupAppConfig();
            appConfig.MutableTableServiceConfig()->SetEnableWatermarks(true);
            appConfig.MutableTableServiceConfig()->SetEnableStreamingPartitionBalancing(true);
        }

        constexpr ui32 partitionCount = 2;
        constexpr char inputTopicName[] = "idleTimeoutBalancerInputTopic";
        constexpr char outputTopicName[] = "idleTimeoutBalancerOutputTopic";
        CreateScopedTopicExt(inputTopicName, NTopic::TCreateTopicSettings().PartitioningSettings(partitionCount, partitionCount));
        CreateScopedTopic(outputTopicName);

        constexpr char pqSourceName[] = "sourceName";
        CreatePqSource(pqSourceName);

        constexpr char queryName[] = "streamingQuery";
        ExecQuery(fmt::format(
            R"sql(
                CREATE STREAMING QUERY `{query_name}` AS
                DO BEGIN
                    PRAGMA pq.MaxPartitionReadSkew = "10s";

                    INSERT INTO `{pq_source}`.`{output_topic}`
                    SELECT key || value
                    FROM `{pq_source}`.`{input_topic}`
                    WITH (
                        FORMAT = "json_each_row",
                        SCHEMA (
                            key String NOT NULL,
                            value String NOT NULL
                        ),
                        WATERMARK_IDLE_TIMEOUT = "PT5S"
                    );
                END DO;
            )sql", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName,
            "output_topic"_a = outputTopicName));

        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));

        std::vector<std::string> expectedOutputs;
        for (ui32 i = 0; i < 10; ++i) {
            std::string value = fmt::format("v{}", i);
            expectedOutputs.push_back("k" + value);
            WriteTopicMessage(inputTopicName, fmt::format(R"({{"key": "k", "value": "{}"}})", value), 0);
            ReadTopicMessages(outputTopicName, expectedOutputs);
        }
    }

    Y_UNIT_TEST_F(StreamingPartitionBalancingDisabled, TStreamingTestFixture) {
        SetupAppConfig().MutableTableServiceConfig()->SetEnableStreamingPartitionBalancing(false);

        constexpr char inputTopicName[] = "streamingPartitionBalancingDisabledInputTopic";
        constexpr char outputTopicName[] = "streamingPartitionBalancingDisabledOutputTopic";
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName);

        constexpr char pqSourceName[] = "sourceName";
        CreatePqSource(pqSourceName);

        constexpr char queryName[] = "streamingQuery";
        ExecQuery(fmt::format(
                      R"sql(
                CREATE STREAMING QUERY `{query_name}` AS
                DO BEGIN
                    PRAGMA pq.MaxPartitionReadSkew = "10s";

                    INSERT INTO `{pq_source}`.`{output_topic}`
                    SELECT * FROM `{pq_source}`.`{input_topic}`;
                END DO;
            )sql", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName,
                      "output_topic"_a = outputTopicName), NYdb::Dev::EStatus::GENERIC_ERROR,
            "Streaming partition balancing is disabled. Please contact your system administrator to enable it");
    }

    Y_UNIT_TEST_F(MaxStreamingQueryExecutionsLimit, TStreamingTestFixture) {
        constexpr ui64 executionsLimit = 3;
        constexpr char inputTopicName[] = "maxStreamingQueryExecutionsLimitInputTopic";
        constexpr char outputTopicName[] = "maxStreamingQueryExecutionsLimitOutputTopic";
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName);

        constexpr char pqSourceName[] = "sourceName";
        CreatePqSource(pqSourceName);

        constexpr char queryName[] = "streamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                INSERT INTO `{pq_source}`.`{output_topic}`
                SELECT key || value FROM `{pq_source}`.`{input_topic}` WITH (
                    FORMAT = "json_each_row",
                    SCHEMA (
                        key String NOT NULL,
                        value String NOT NULL
                    )
                )
            END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName,
            "output_topic"_a = outputTopicName));

        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));

        WriteTopicMessage(inputTopicName, R"({"key": "key1", "value": "value1"})");
        ReadTopicMessages(outputTopicName, { "key1value1" });

        std::vector<std::string> messages = { "key1value1" };
        messages.reserve(2 * executionsLimit + 1);
        for (ui64 i = 0; i < 2 * executionsLimit; ++i) {
            Sleep(TDuration::Seconds(2));   // Wait for checkpoint completion

            ExecQuery(fmt::format(R"(
                ALTER STREAMING QUERY `{query_name}` SET (
                    FORCE = TRUE
                ) AS
                DO BEGIN
                    INSERT INTO `{pq_source}`.`{output_topic}`
                    SELECT value || key FROM `{pq_source}`.`{input_topic}` WITH (
                        FORMAT = "json_each_row",
                        SCHEMA (
                            key String NOT NULL,
                            value String NOT NULL
                        )
                    )
                END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName,
                "output_topic"_a = outputTopicName));

            const ui64 id = i + 2;
            CheckScriptExecutionsCount(std::min(id, executionsLimit + 1), 1);
            Sleep(TDuration::Seconds(1));

            WriteTopicMessage(inputTopicName, fmt::format(R"({{"key": "key{}", "value": "value{}"}})", id, id));

            messages.emplace_back(TStringBuilder() << "value" << id << "key" << id);
            ReadTopicMessages(outputTopicName, messages);
        }
    }

    Y_UNIT_TEST_QUAD_F(CheckpointPropagationAfterSubgraphFinalization, LocalTopics, ModernChannels, TStreamingWithSchemaSecretsTestFixture) {
        NodeCount = 2;
        DqChannelsVersion = ModernChannels ? 2 : 1;
        InternalInitFederatedQuerySetupFactory = true;

        ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");

        const auto firstInputTopicName = TStringBuilder() << Name_ << "InputTopicName1";
        const auto secondInputTopicName = TStringBuilder() << Name_ << "InputTopicName2";
        const auto outputTopicName = TStringBuilder() << Name_ << "OutputTopicName";
        CreateScopedTopicExt(firstInputTopicName, NYdb::NTopic::TCreateTopicSettings().PartitioningSettings(2, 2), LocalTopics);
        CreateScopedTopicExt(secondInputTopicName, std::nullopt, LocalTopics);
        CreateScopedTopicExt(outputTopicName, std::nullopt, LocalTopics);

        constexpr char tableName[] = "outputTable";
        ExecQuery(fmt::format(R"(
                CREATE TABLE `{table_name}` (
                    Data String NOT NULL,
                    PRIMARY KEY (Data)
                );
            )", "table_name"_a = tableName));

        constexpr char pqSourceName[] = "pqSourceName";
        if constexpr (!LocalTopics) {
            CreatePqSourceBasicAuth(pqSourceName, /* useSchemaSecrets  */ true);
        }

        const auto queryName = TStringBuilder() << Name_ << "StreamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                PRAGMA ydb.OptValidateStreamingCheckpoints = "FALSE"; -- Enable `LIMIT` operator in at-least-once semantic
                PRAGMA ydb.MaxTasksPerStage = "2"; -- Ensure configuration where one of channels will be remote, and one local
                PRAGMA ydb.OverridePlanner = @@ [
                    {{ "tx": 0, "stage": 0, "tasks": 2 }},
                    {{ "tx": 0, "stage": 1, "tasks": 2 }},
                    {{ "tx": 0, "stage": 2, "tasks": 2 }},
                    {{ "tx": 0, "stage": 3, "tasks": 2 }},
                    {{ "tx": 0, "stage": 4, "tasks": 2 }},
                    {{ "tx": 0, "stage": 5, "tasks": 2 }}
                ] @@;

                $data = SELECT * FROM {pq_source}`{first_input_topic}` WITH (
                    FORMAT = "json_each_row",
                    SCHEMA (
                        time String NOT NULL,
                        event String
                    )
                ) LIMIT 2;

                $grouped = SELECT
                    event,
                    CAST(SOME(time) AS String) AS time,
                    CAST(COUNT(*) AS String) AS count
                FROM $data
                GROUP BY
                    HOP (CAST(time AS Timestamp), "PT1H", "PT1H", "PT0H"),
                    event;

                $processed = SELECT Unwrap(event || "-" || time || "-" || count) AS Data FROM $grouped
                UNION ALL SELECT * FROM {pq_source}`{second_input_topic}`;

                INSERT INTO {pq_source}`{output_topic}` SELECT * FROM $processed;

                UPSERT INTO `{table}` SELECT * FROM $processed;
            END DO;)", "query_name"_a = queryName,
            "pq_source"_a = LocalTopics ? TStringBuilder() : TStringBuilder() << "`" << pqSourceName << "`.",
            "first_input_topic"_a = firstInputTopicName, "second_input_topic"_a = secondInputTopicName, "output_topic"_a = outputTopicName,
            "table"_a = tableName));

        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));

        const auto& checkpointId = GetStreamingQueryCheckpointId(queryName);
        WaitCheckpointUpdate(checkpointId);

        auto disposition = TInstant::Now();
        WriteTopicMessage(firstInputTopicName, R"({"time": "2025-08-24T00:00:00.000000Z", "event": "A"})", /* partition */ 0, LocalTopics);
        WriteTopicMessage(firstInputTopicName, R"({"time": "2025-08-25T00:00:00.000000Z", "event": "A"})", /* partition */ 1, LocalTopics);
        ReadTopicMessages(outputTopicName, { "A-2025-08-24T00:00:00.000000Z-1", "A-2025-08-25T00:00:00.000000Z-1" }, disposition,
            /* sort */ true, LocalTopics);
        WaitCheckpointUpdate(checkpointId);

        // Check table data (should be flushed on checkpoint)
        {
            const auto& results = ExecQuery(fmt::format(R"(
                SELECT * FROM `{table_name}` ORDER BY Data;)", "table_name"_a = tableName));
            UNIT_ASSERT_VALUES_EQUAL(results.size(), 1);

            ui64 index = 0;
            const std::vector expected = { "A-2025-08-24T00:00:00.000000Z-1", "A-2025-08-25T00:00:00.000000Z-1" };
            CheckScriptResult(results[0], 1, 2, [&](TResultSetParser& resultSet) {
                UNIT_ASSERT_VALUES_EQUAL(resultSet.ColumnParser("Data").GetString(), expected[index++]);
            });

            ExecQuery(fmt::format(R"(
                DELETE FROM `{table_name}`;)", "table_name"_a = tableName));
        }

        // Checkpoints still works
        WaitCheckpointUpdate(checkpointId);
        WaitCheckpointUpdate(checkpointId);

        disposition = TInstant::Now();
        WriteTopicMessage(secondInputTopicName, "test_message", /* partition */ 0, LocalTopics);
        ReadTopicMessage(outputTopicName, "test_message", disposition, LocalTopics);
        WaitCheckpointUpdate(checkpointId);

        // Check table data (should be flushed on checkpoint)
        {
            const auto& results = ExecQuery(fmt::format(R"(
                SELECT * FROM `{table_name}` ORDER BY Data;)", "table_name"_a = tableName));
            UNIT_ASSERT_VALUES_EQUAL(results.size(), 1);

            CheckScriptResult(results[0], 1, 1, [](TResultSetParser& resultSet) {
                UNIT_ASSERT_VALUES_EQUAL(resultSet.ColumnParser("Data").GetString(), "test_message");
            });
        }

        Sleep(TDuration::Seconds(1));
        CheckScriptExecutionsCount(1, 1);

        ValidateStreamingQueryAst(queryName, AstChecker(/* txCount */ 1, /* stagesCount */ 6));
    }

    Y_UNIT_TEST_TWIN_F(CheckpointPropagationWithUninitializedStatefulOperator, ModernChannels, TStreamingWithSchemaSecretsTestFixture) {
        NodeCount = 2;
        DqChannelsVersion = ModernChannels ? 2 : 1;

        const std::shared_ptr<TConnectorClientMock> connectorClient = SetupMockConnectorClient();

        ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");

        const auto limitedInputTopicName = TStringBuilder() << Name_ << "InputTopicNameLimited";
        const auto mainInputTopicName = TStringBuilder() << Name_ << "InputTopicNameMain";
        const auto auxInputTopicName = TStringBuilder() << Name_ << "InputTopicNameAux";
        const auto outputTopicName = TStringBuilder() << Name_ << "OutputTopicName";
        CreateScopedTopicExt(limitedInputTopicName, NYdb::NTopic::TCreateTopicSettings().PartitioningSettings(2, 2));
        CreateScopedTopic(mainInputTopicName);
        CreateScopedTopicExt(auxInputTopicName, NYdb::NTopic::TCreateTopicSettings().PartitioningSettings(2, 2));
        CreateScopedTopic(outputTopicName);

        constexpr char outputTableName[] = "outputTable";
        ExecQuery(fmt::format(R"(
            CREATE TABLE `{output_table}` (
                Data String NOT NULL,
                PRIMARY KEY (Data)
            );)", "output_table"_a = outputTableName));

        const auto lookupTableName = MakeExternalName("lookup");
        ExecExternalQuery(fmt::format(R"(
            CREATE TABLE `{lookup_table}` (
                fqdn String,
                payload String,
                PRIMARY KEY (fqdn)
            );)", "lookup_table"_a = lookupTableName));
        Y_DEFER {
            ExecExternalQuery(fmt::format(R"(
                DROP TABLE `{lookup_table}`;)", "lookup_table"_a = lookupTableName));
        };

        constexpr char ydbSourceName[] = "ydbSourceName";
        constexpr char pqSourceName[] = "pqSourceName";
        CreateYdbSource(ydbSourceName);
        CreatePqSourceBasicAuth(pqSourceName, /* useSchemaSecrets  */ true);

        {   // Prepare connector mock
            const std::vector<TColumn> columns = { { "fqdn", Ydb::Type::STRING }, { "payload", Ydb::Type::STRING } };
            SetupMockConnectorTableDescription(
                connectorClient, { .TableName = lookupTableName, .Columns = columns, .DescribeCount = 2, .ListSplitsCount = 1 });

            const std::vector<std::string> fqdnColumn = { "host1.example.com" };
            const std::vector<std::string> payloadColumn = { "P1" };
            SetupMockConnectorTableData(
                connectorClient, { .TableName = lookupTableName, .Columns = columns, .NumberReadSplits = 2, .ResultFactory = [&]() {
                                      return MakeRecordBatch(MakeArray<arrow::BinaryBuilder>("fqdn", fqdnColumn, arrow::binary()),
                                          MakeArray<arrow::BinaryBuilder>("payload", payloadColumn, arrow::binary()));
                                  } });
        }

        constexpr TDuration CHECKPOINT_INTERVAL = TDuration::Seconds(10);
        const auto queryName = TStringBuilder() << Name_ << "StreamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` WITH (
                CHECKPOINT_INTERVAL = "PT{checkpoint_interval}S"
            ) AS
            DO BEGIN
                -- Emulate situation when right input of map join is hanging,
                -- so left input stay uninitialized with underlying group by hop.
                --
                -- Note: during checkpoint such hanging of right join input will lead to checkpoint hanging,
                -- so in test query will be restarted after zero checkpoint completion.

                PRAGMA ydb.OptValidateStreamingCheckpoints = "FALSE"; -- Enable `LIMIT` operator in at-least-once semantic
                PRAGMA ydb.MaxTasksPerStage = "2"; -- Ensure configuration where one of channels will be remote, and one local
                PRAGMA ydb.OverridePlanner = @@ [
                    {{ "tx": 0, "stage": 0, "tasks": 2 }},
                    {{ "tx": 0, "stage": 1, "tasks": 2 }},
                    {{ "tx": 0, "stage": 2, "tasks": 2 }},
                    {{ "tx": 0, "stage": 3, "tasks": 2 }},
                    {{ "tx": 0, "stage": 4, "tasks": 2 }},
                    {{ "tx": 0, "stage": 5, "tasks": 2 }},
                    {{ "tx": 0, "stage": 6, "tasks": 2 }},
                    {{ "tx": 0, "stage": 7, "tasks": 2 }},
                    {{ "tx": 0, "stage": 8, "tasks": 2 }}
                ] @@;

                $left_join_stream = SELECT * FROM `{pq_source}`.`{limited_input_topic}` WITH (
                    FORMAT = "json_each_row",
                    SCHEMA (
                        time String NOT NULL,
                        event String
                    )
                );

                $left_join_stream_grouped = SELECT
                    event,
                    CAST(SOME(time) AS String) AS time,
                    CAST(COUNT(*) AS String) AS count
                FROM $left_join_stream
                GROUP BY
                    HOP (CAST(time AS Timestamp), "PT1H", "PT1H", "PT0H"),
                    event;

                -- Both sides of this join is empty, so group by hop wont be initialized at least on one side
                $joined_data = SELECT
                    Unwrap(l.event || "-" || l.time || "-" || l.count || "-" || r.payload) AS Data
                FROM $left_join_stream_grouped AS l
                LEFT JOIN `{ydb_source}`.`{lookup_table}` AS r ON l.event = r.fqdn;

                $united_data = SELECT * FROM $joined_data
                UNION ALL SELECT * FROM `{pq_source}`.`{aux_input_topic}`; -- Actually `aux_input_topic` will hit LIMIT

                $limited_data = SELECT * FROM $united_data LIMIT 2;

                $processed = SELECT * FROM $limited_data
                UNION ALL SELECT * FROM `{pq_source}`.`{main_input_topic}`;

                INSERT INTO `{pq_source}`.`{output_topic}` SELECT * FROM $processed;

                UPSERT INTO `{output_table}` SELECT * FROM $processed;
            END DO;)", "query_name"_a = queryName, "checkpoint_interval"_a = CHECKPOINT_INTERVAL.Seconds(), "pq_source"_a = pqSourceName,
            "ydb_source"_a = ydbSourceName, "limited_input_topic"_a = limitedInputTopicName, "aux_input_topic"_a = auxInputTopicName,
            "main_input_topic"_a = mainInputTopicName, "output_topic"_a = outputTopicName, "output_table"_a = outputTableName,
            "lookup_table"_a = lookupTableName));

        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));

        ValidateStreamingQueryAst(queryName, [](const TString& ast) {
            UNIT_ASSERT_STRING_CONTAINS(ast, "MapJoinCore");
            AstChecker(/* txCount */ 1, /* stagesCount */ 9)(ast);
            Cerr << TString(TStringBuilder() << "Ast:\n" << ast << "\n") << Flush;
        });

        Sleep(TDuration::Seconds(1));   // Wait for zero checkpoint
        const auto& checkpointId = GetStreamingQueryCheckpointId(queryName);
        const auto seqNo = GetLastCheckpointSeqNo(checkpointId);
        UNIT_ASSERT_VALUES_EQUAL(seqNo, 1);

        // Check that query works
        auto disposition = TInstant::Now();
        WriteTopicMessage(limitedInputTopicName, R"({"time": "2025-08-24T00:00:00.000000Z", "event": "host1.example.com"})", /* partition */ 0);
        WriteTopicMessage(limitedInputTopicName, R"({"time": "2025-08-25T00:00:00.000000Z", "event": "host1.example.com"})", /* partition */ 1);
        ReadTopicMessage(outputTopicName, "host1.example.com-2025-08-24T00:00:00.000000Z-1-P1", disposition);

        // Check table empty
        {
            const std::vector<TResultSet>& results = ExecQuery(fmt::format(R"(
                SELECT * FROM `{table_name}` ORDER BY Data;)", "table_name"_a = outputTableName));
            UNIT_ASSERT_VALUES_EQUAL(results.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(results[0].RowsCount(), 0);
        }

        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY `{query_name}` SET (
                RUN = FALSE
            );)", "query_name"_a = queryName));

        // After restart right side of map join is hanging
        connectorClient->LockReading();
        UNIT_ASSERT_VALUES_EQUAL(GetLastCheckpointSeqNo(checkpointId), seqNo);   // No checkpoints expected

        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY `{query_name}` SET (
                RUN = TRUE
            );)", "query_name"_a = queryName));

        // Hit limit value and mark whole join as finished
        disposition = TInstant::Now();
        WriteTopicMessage(auxInputTopicName, "test_message1", /* partition */ 0);
        WriteTopicMessage(auxInputTopicName, "test_message2", /* partition */ 1);
        ReadTopicMessages(outputTopicName, { "test_message1", "test_message2" }, disposition, /* sort */ true);
        UNIT_ASSERT_VALUES_EQUAL(GetLastCheckpointSeqNo(checkpointId), seqNo);   // No checkpoints expected
        Sleep(TDuration::Seconds(1));

        // Test that limit is reached
        disposition = TInstant::Now();
        WriteTopicMessage(auxInputTopicName, "test_lost_message", /* partition */ 0);
        WriteTopicMessages(mainInputTopicName, { "test_message3", "test_message4" });
        ReadTopicMessages(outputTopicName, { "test_message3", "test_message4" }, disposition, /* sort */ true);
        UNIT_ASSERT_VALUES_EQUAL(GetLastCheckpointSeqNo(checkpointId), seqNo);   // No checkpoints expected

        // Unlock right joins side and wait checkpoint
        CheckNoCheckpointUpdate(checkpointId, CHECKPOINT_INTERVAL / 2);
        connectorClient->UnlockReading();
        WaitCheckpointUpdate(checkpointId);

        // Check table data (should be flushed on checkpoint)
        {
            const auto& results = ExecQuery(fmt::format(R"(
                SELECT * FROM `{table_name}` ORDER BY Data;)", "table_name"_a = outputTableName));
            UNIT_ASSERT_VALUES_EQUAL(results.size(), 1);

            ui64 index = 0;
            const std::vector expected = { "test_message1", "test_message2", "test_message3", "test_message4" };
            CheckScriptResult(results[0], 1, 4, [&](TResultSetParser& resultSet) {
                UNIT_ASSERT_VALUES_EQUAL(resultSet.ColumnParser("Data").GetString(), expected[index++]);
            });
        }

        // Test that query continue working
        disposition = TInstant::Now();
        WriteTopicMessage(mainInputTopicName, "test_message5");
        ReadTopicMessage(outputTopicName, "test_message5", disposition);
        CheckNoCheckpointUpdate(checkpointId, CHECKPOINT_INTERVAL / 2);
        WaitCheckpointUpdate(checkpointId);

        Sleep(TDuration::Seconds(1));
        CheckScriptExecutionsCount(2, 1);
    }

    Y_UNIT_TEST_TWIN_F(CheckpointPropagationWithFiniteResultAndCheckpoints, ModernChannels, TStreamingWithSchemaSecretsTestFixture) {
        NodeCount = 2;
        DqChannelsVersion = ModernChannels ? 2 : 1;
        SetupAppConfig().MutableFeatureFlags()->SetEnableStreamingQueriesCounters(false);

        const auto inputTopicName = TStringBuilder() << Name_ << "InputTopicName";
        const IMockPqGateway::TPtr pqGateway = SetupMockPqGateway({
            .LockWritingByDefault = true,
            .Topics = { { inputTopicName, { .PartitionCount = 2 } } },
        });

        ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");

        const auto firstOutputTopicName = TStringBuilder() << Name_ << "OutputTopicName1";
        const auto secondOutputTopicName = TStringBuilder() << Name_ << "OutputTopicName2";
        CreateScopedTopicExt(inputTopicName, NYdb::NTopic::TCreateTopicSettings().PartitioningSettings(2, 2));
        CreateScopedTopic(firstOutputTopicName);
        CreateScopedTopic(secondOutputTopicName);

        constexpr char tableName[] = "outputTable";
        ExecQuery(fmt::format(R"(
                CREATE TABLE `{table_name}` (
                    Data String NOT NULL,
                    PRIMARY KEY (Data)
                );
            )", "table_name"_a = tableName));

        constexpr char pqSourceName[] = "pqSourceName";
        CreatePqSourceBasicAuth(pqSourceName, /* useSchemaSecrets  */ true);

        // Keep checkpoint timing independent of query setup and message delivery.
        const auto unblockCheckpoints = BlockCheckpointCreation();
        constexpr TDuration CHECKPOINT_INTERVAL = TDuration::Seconds(1);
        const auto queryName = TStringBuilder() << Name_ << "StreamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` WITH (
                CHECKPOINT_INTERVAL = "PT{checkpoint_interval}S"
            ) AS
            DO BEGIN
                PRAGMA ydb.OptValidateStreamingCheckpoints = "FALSE"; -- Enable `LIMIT` operator in at-least-once semantic
                PRAGMA ydb.MaxTasksPerStage = "2"; -- Ensure configuration where one of channels will be remote, and one local
                PRAGMA ydb.OverridePlanner = @@ [
                    {{ "tx": 0, "stage": 0, "tasks": 2 }},
                    {{ "tx": 0, "stage": 1, "tasks": 1 }},
                    {{ "tx": 0, "stage": 2, "tasks": 1 }}
                ] @@;

                $data = SELECT * FROM `{pq_source}`.`{input_topic}` WITH (
                    FORMAT = "json_each_row",
                    SCHEMA (
                        time String NOT NULL,
                        event String
                    )
                ) LIMIT 3;

                $grouped = SELECT
                    event,
                    CAST(SOME(time) AS String) AS time,
                    CAST(COUNT(*) AS String) AS count
                FROM $data
                GROUP BY
                    HOP (CAST(time AS Timestamp), "PT1H", "PT1H", "PT0H"),
                    event;

                $processed = SELECT Unwrap(event || "-" || time || "-" || count) AS Data FROM $grouped;

                INSERT INTO `{pq_source}`.`{first_output_topic}` SELECT * FROM $processed;

                INSERT INTO `{pq_source}`.`{second_output_topic}` SELECT * FROM $processed;

                UPSERT INTO `{table}` SELECT * FROM $processed;
            END DO;)", "query_name"_a = queryName, "checkpoint_interval"_a = CHECKPOINT_INTERVAL.Seconds(), "pq_source"_a = pqSourceName,
            "input_topic"_a = inputTopicName, "first_output_topic"_a = firstOutputTopicName, "second_output_topic"_a = secondOutputTopicName,
            "table"_a = tableName));

        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));

        const auto& checkpointId = GetStreamingQueryCheckpointId(queryName);
        const auto seqNo = GetLastCheckpointSeqNo(checkpointId);

        const auto readSession0 = pqGateway->WaitReadSession(inputTopicName);
        const auto readSession1 = pqGateway->WaitReadSession(inputTopicName);
        readSession0->AddDataReceivedEvent(0, R"({"time": "2025-08-24T00:00:00.000000Z", "event": "A"})");
        readSession0->AddDataReceivedEvent(1, R"({"time": "2025-08-25T00:00:00.000000Z", "event": "A"})");

        const auto firstWriteSession = pqGateway->WaitWriteSession(firstOutputTopicName);
        firstWriteSession->Unlock();
        firstWriteSession->ExpectMessage("A-2025-08-24T00:00:00.000000Z-1");

        const auto secondWriteSession = pqGateway->WaitWriteSession(secondOutputTopicName);
        secondWriteSession->LockAcks();   // One of sinks is hanging
        secondWriteSession->Unlock();
        secondWriteSession->ExpectMessage("A-2025-08-24T00:00:00.000000Z-1");

        // Hit limit and finish most part of the graph
        readSession1->AddDataReceivedEvent(2, R"({"time": "2025-08-26T00:00:00.000000Z", "event": "A"})");
        firstWriteSession->ExpectMessages({ "A-2025-08-25T00:00:00.000000Z-1", "A-2025-08-26T00:00:00.000000Z-1" });
        secondWriteSession->ExpectMessages({ "A-2025-08-25T00:00:00.000000Z-1", "A-2025-08-26T00:00:00.000000Z-1" });

        // Check table data (should be flushed on finish)
        {
            Sleep(TDuration::Seconds(1));
            const auto& results = ExecQuery(fmt::format(R"(
                SELECT * FROM `{table_name}` ORDER BY Data;)", "table_name"_a = tableName));
            UNIT_ASSERT_VALUES_EQUAL(results.size(), 1);

            ui64 index = 0;
            const std::vector expected = { "A-2025-08-24T00:00:00.000000Z-1", "A-2025-08-25T00:00:00.000000Z-1",
                "A-2025-08-26T00:00:00.000000Z-1" };
            CheckScriptResult(results[0], 1, 3, [&](TResultSetParser& resultSet) {
                UNIT_ASSERT_VALUES_EQUAL(resultSet.ColumnParser("Data").GetString(), expected[index++]);
            });
        }

        // Expected graph state now:
        // [source stage, finished] -> [limit stage, finished] -> [group by stage + 2x PQ sinks, waiting sink{1}] -> [table sink stage, finished]
        // Checkpoint will be injected into source stage and must pass all stages

        auto newSeqNo = CheckNoCheckpointUpdate(checkpointId, CHECKPOINT_INTERVAL / 2);
        UNIT_ASSERT_VALUES_EQUAL(newSeqNo, seqNo);   // Checkpoint creation is still blocked

        const auto pqCountersExtractor = [&](const ui64 nodeIndex) -> std::function<ui64()> {
            const NMonitoring::TDynamicCounterPtr kqpCounters = GetCounters("kqp", nodeIndex);
            const auto sourceTracker = kqpCounters->GetSubgroup("subsystem", "DqSinkTracker");
            const auto sourceCounters = sourceTracker->GetSubgroup("sink", "PqSink");
            const auto inflyData = sourceCounters->GetCounter("InFlyData");
            const auto inFlyCheckpoints = sourceCounters->GetCounter("InFlyCheckpoints");
            const auto inFlyPendingAckCheckpoints = sourceCounters->GetCounter("InFlyPendingAckCheckpoints");

            if (inflyData->Val() != 0) {
                return [inFlyCheckpoints, inFlyPendingAckCheckpoints]() {
                    return inFlyCheckpoints->Val() + inFlyPendingAckCheckpoints->Val();
                };
            }

            return nullptr;
        };

        auto counters = pqCountersExtractor(/* nodeIndex */ 0);
        if (!counters) {
            counters = pqCountersExtractor(/* nodeIndex */ 1);
        }
        UNIT_ASSERT_C(counters, "Counters not found for PQ sink");
        UNIT_ASSERT_VALUES_EQUAL(counters(), 0);

        unblockCheckpoints();
        WaitFor(TEST_OPERATION_TIMEOUT, "checkpoint propagation", [&](TString& error) {
            if (GetLastCheckpointSeqNo(checkpointId) == seqNo) {
                error = "new checkpoint still is not created";
                return false;
            }

            return counters() == 1;
        });

        newSeqNo = GetLastCheckpointSeqNo(checkpointId);
        secondWriteSession->UnlockAcks();
        WaitCheckpointUpdate(checkpointId, std::pair(1, newSeqNo));   // Checkpoint should successfully finish

        readSession0->ExpectSessionClosed(TDuration::Seconds(1));
        readSession1->ExpectSessionClosed(TDuration::Seconds(1));
        Sleep(TDuration::Seconds(1));
        CheckScriptExecutionsCount(1, 0);

        ValidateStreamingQueryAst(queryName, AstChecker(/* txCount */ 1, /* stagesCount */ 4));
    }

    Y_UNIT_TEST_F(CreateStreamingQueryWithDefineAction, TStreamingTestFixture) {
        const auto inputTopicName = MakeExternalName("createAndAlterStreamingQueryInputTopic");
        const auto outputTopicName = MakeExternalName("createAndAlterStreamingQueryOutputTopic");
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName);

        constexpr char pqSourceName[] = "sourceName";
        CreatePqSource(pqSourceName);

        constexpr char queryName[] = "streamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                DEFINE ACTION $start_query($add) AS
                    INSERT INTO `{pq_source}`.`{output_topic}`
                    SELECT key || value || $add FROM `{pq_source}`.`{input_topic}` WITH (
                        FORMAT = "json_each_row",
                        SCHEMA (
                            key String NOT NULL,
                            value String NOT NULL
                        )
                    )
                END DEFINE;

                DO $start_query("Add1")
            END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName,
            "output_topic"_a = outputTopicName));

        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));

        WriteTopicMessage(inputTopicName, R"({"key": "key1", "value": "value1"})");
        ReadTopicMessages(outputTopicName, { "key1value1Add1" });
    }

    Y_UNIT_TEST_F(CreateStreamingQueryMatchRecognize, TStreamingTestFixture) {
        constexpr char inputTopicName[] = "createStreamingQueryMatchRecognizeInputTopic";
        constexpr char outputTopicName[] = "createStreamingQueryMatchRecognizeOutputTopic";
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName);

        constexpr char pqSourceName[] = "sourceName";
        CreatePqSource(pqSourceName);

        constexpr char queryName[] = "streamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                PRAGMA DisableAnsiInForEmptyOrNullableItemsCollections;
                PRAGMA FeatureR010="prototype";

                $matches = SELECT * FROM `{pq_source}`.`{input_topic}` WITH (
                    FORMAT = "json_each_row",
                    SCHEMA (
                        key Uint64 NOT NULL,
                        value String NOT NULL
                    )
                ) MATCH_RECOGNIZE(
                    MEASURES
                        LAST(V1.key) as v1,
                        LAST(V4.key) as v4
                    ONE ROW PER MATCH
                    PATTERN (V1 V? V4)
                    DEFINE
                        V1 as V1.value = "value1",
                        V as True,
                        V4 as V4.value = "value4"
                );

                INSERT INTO `{pq_source}`.`{output_topic}`
                SELECT UNWRAP(CAST(v1 AS String) || "-" || CAST(v4 AS String)) FROM $matches;
            END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName,
            "output_topic"_a = outputTopicName));

        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));

        WriteTopicMessages(
            inputTopicName, {
                                R"({"key": 1, "value": "value1"})", R"({"key": 2, "value": "value2"})", R"({"key": 4, "value": "value4"})",
                            });
        ReadTopicMessages(outputTopicName, { "1-4" });
    }

    Y_UNIT_TEST_F(StreamingQueryFirstStartAfterBackup, TStreamingTestFixture) {
        InternalInitFederatedQuerySetupFactory = true;
        SetupAppConfig().MutableFeatureFlags()->SetEnableTopicsSqlIoOperations(true);
        ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");
        auto driver = GetInternalDriver();
        NYdb::NScheme::TSchemeClient scheme(*driver);

        for (const auto* directory : { "/Root/src", "/Root/copy" }) {
            const auto status = scheme.MakeDirectory(directory).ExtractValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues());
        }

        CreateTopic("src/input", std::nullopt, /* local */ true);
        CreateTopic("src/output", std::nullopt, /* local */ true);
        ExecQuery(R"(
            CREATE STREAMING QUERY `src/q` AS DO BEGIN
                INSERT INTO `/Root/src/output` SELECT * FROM `/Root/src/input`;
            END DO;
        )");
        WaitStreamingQueryStatus("src/q");
        WaitCheckpointUpdate(GetStreamingQueryCheckpointId("src/q"));

        TTempDir archive;
        NYdb::NDump::TClient backup(*driver);
        const auto dumped = backup.Dump("/Root/src", archive.Path(), NYdb::NDump::TDumpSettings().Database("/Root"));
        UNIT_ASSERT_C(dumped.IsSuccess(), dumped.GetIssues());
        const auto restored = backup.Restore(archive.Path(), "/Root/copy", NYdb::NDump::TRestoreSettings());
        UNIT_ASSERT_C(restored.IsSuccess(), restored.GetIssues());
        WaitStreamingQueryStatus("copy/q", "CREATED");
        WriteTopicMessage("copy/input", "before-start", /* partition */ 0, /* local */ true);
        EnsureTopicEndOffset("copy/output", /* endOffset */ 0, /* local */ true);

        ExecQuery("ALTER STREAMING QUERY `copy/q` SET (RUN = TRUE)");
        WaitCheckpointUpdate(GetStreamingQueryCheckpointId("copy/q"));
        WriteTopicMessage("copy/input", "after-start", /* partition */ 0, /* local */ true);
        ReadTopicMessage("copy/output", "after-start", TInstant::Zero(), /* local */ true);
        EnsureTopicEndOffset("copy/output", /* endOffset */ 1, /* local */ true);
        EnsureTopicEndOffset("src/output", /* endOffset */ 0, /* local */ true);
    }

    Y_UNIT_TEST_F(StreamingQueryReplaceAfterError, TStreamingTestFixture) {
        const auto inputTopicName = MakeExternalName("createAndAlterStreamingQueryInputTopic");
        const auto outputTopicName = MakeExternalName("createAndAlterStreamingQueryOutputTopic");
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName);

        constexpr char pqSourceName[] = "sourceName";
        CreatePqSource(pqSourceName);

        constexpr char queryName[] = "streamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                PRAGMA ydb.OverridePlanner = @@ [
                    {{ "tx": 0, "stage": 1, "tasks": 32 }}
                ] @@;
                INSERT INTO `{pq_source}`.`{output_topic}`
                SELECT * FROM `{pq_source}`.`{input_topic}`
            END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName,
                      "output_topic"_a = outputTopicName), EStatus::GENERIC_ERROR, "Invalid override planner settings");

        CheckScriptExecutionsCount(1, 0);

        const auto streamingQueryDesc = Navigate(
            GetRuntime(), GetRuntime().AllocateEdgeActor(), JoinPath({ "Root", queryName }), NSchemeCache::TSchemeCacheNavigate::EOp::OpUnknown);
        const auto& streamingQuery = streamingQueryDesc->ResultSet.at(0);
        UNIT_ASSERT_VALUES_EQUAL(streamingQuery.Kind, NSchemeCache::TSchemeCacheNavigate::EKind::KindStreamingQuery);
        UNIT_ASSERT(streamingQuery.StreamingQueryInfo);
        UNIT_ASSERT_VALUES_EQUAL(streamingQuery.StreamingQueryInfo->Description.GetName(), queryName);

        ExecQuery(fmt::format(R"(
            CREATE OR REPLACE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                PRAGMA ydb.OverridePlanner = @@ [
                    {{ "tx": 0, "stage": 0, "tasks": 32 }}
                ] @@;
                INSERT INTO `{pq_source}`.`{output_topic}`
                SELECT * FROM `{pq_source}`.`{input_topic}`
            END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName,
            "output_topic"_a = outputTopicName));

        CheckScriptExecutionsCount(2, 1);
        Sleep(TDuration::Seconds(1));

        WriteTopicMessage(inputTopicName, "test message");
        ReadTopicMessage(outputTopicName, "test message");
    }

    Y_UNIT_TEST_F(StreamingQueryTextChangeWithCreateOrReplace, TStreamingTestFixture) {
        constexpr char inputTopicName[] = "createAndReplaceStreamingQueryInputTopic";
        constexpr char outputTopicName[] = "createAndReplaceStreamingQueryOutputTopic";
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName);

        constexpr char pqSourceName[] = "sourceName";
        CreatePqSource(pqSourceName);

        constexpr char queryName[] = "streamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                INSERT INTO `{pq_source}`.`{output_topic}`
                SELECT key || value FROM `{pq_source}`.`{input_topic}` WITH (
                    FORMAT = "json_each_row",
                    SCHEMA (
                        key String NOT NULL,
                        value String NOT NULL
                    )
                )
            END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName,
            "output_topic"_a = outputTopicName));

        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));

        WriteTopicMessage(inputTopicName, R"({"key": "key1", "value": "value1"})");
        ReadTopicMessages(outputTopicName, { "key1value1" });
        Sleep(TDuration::Seconds(2));   // Wait for checkpoint

        ExecQuery(fmt::format(R"(
            CREATE OR REPLACE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                INSERT INTO `{pq_source}`.`{output_topic}`
                SELECT value || key FROM `{pq_source}`.`{input_topic}` WITH (
                    FORMAT = "json_each_row",
                    SCHEMA (
                        key String NOT NULL,
                        value String NOT NULL
                    )
                )
            END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName,
            "output_topic"_a = outputTopicName));

        CheckScriptExecutionsCount(2, 1);
        Sleep(TDuration::Seconds(1));

        WriteTopicMessage(inputTopicName, R"({"key": "key2", "value": "value2"})");
        ReadTopicMessages(outputTopicName, { "key1value1", "value2key2" });
    }

    Y_UNIT_TEST_F(StreamingQueryCreateOrReplaceFailure, TStreamingTestFixture) {
        constexpr char inputTopicName[] = "createOrReplaceStreamingQueryFailInputTopic";
        constexpr char outputTopicName[] = "createOrReplaceStreamingQueryFailOutputTopic";
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName);

        constexpr char pqSourceName[] = "sourceName";
        CreatePqSource(pqSourceName);

        constexpr char queryName[] = "streamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                INSERT INTO `{pq_source}`.`{output_topic}`
                SELECT * FROM `{pq_source}`.`{input_topic}`
            END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName,
            "output_topic"_a = outputTopicName));

        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));

        WriteTopicMessage(inputTopicName, "key1value1");
        ReadTopicMessages(outputTopicName, { "key1value1" });
        Sleep(TDuration::Seconds(1));   // wait for checkpoint

        ExecQuery(fmt::format(R"(
            CREATE OR REPLACE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                PRAGMA ydb.OverridePlanner = @@ [
                    {{ "tx": 0, "stage": 10, "tasks": 1 }}
                ] @@;
                INSERT INTO `{pq_source}`.`{output_topic}`
                SELECT * FROM `{pq_source}`.`{input_topic}`
            END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName,
                      "output_topic"_a = outputTopicName), EStatus::GENERIC_ERROR, "Invalid override planner settings");

        CheckScriptExecutionsCount(2, 0);
    }

    Y_UNIT_TEST_F(StreamingQueryWithSolomonInsert, TStreamingTestFixture) {
        const auto pqGateway = SetupMockPqGateway();

        constexpr char inputTopicName[] = "streamingQuerySolomonInsertInputTopic";
        CreateScopedTopic(inputTopicName);

        constexpr char pqSourceName[] = "sourceName";
        CreatePqSource(pqSourceName);

        constexpr char solomonSinkName[] = "sinkName";
        CreateSolomonSource(solomonSinkName);

        constexpr char queryName[] = "streamingQuery";
        const TSolomonLocation soLocation = {
            .ProjectId = MakeExternalName("cloudId1"),
            .FolderId = "folderId1",
            .Service = "custom",
            .IsCloud = false,
        };
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                INSERT INTO `{solomon_sink}`.`{solomon_project}/{solomon_folder}/{solomon_service}`
                SELECT
                    Unwrap(CAST(Data AS Uint64)) AS value,
                    "test-solomon-insert" AS sensor,
                    Timestamp("2025-03-12T14:40:39Z") AS ts
                FROM `{pq_source}`.`{input_topic}`
            END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "solomon_sink"_a = solomonSinkName,
            "solomon_project"_a = soLocation.ProjectId, "solomon_folder"_a = soLocation.FolderId, "solomon_service"_a = soLocation.Service,
            "input_topic"_a = inputTopicName));

        CheckScriptExecutionsCount(1, 1);

        CleanupSolomon(soLocation);
        auto readSession = pqGateway->WaitReadSession(inputTopicName);
        readSession->AddDataReceivedEvent(0, "1234");

        Sleep(TDuration::Seconds(2));

        std::string expectedMetrics = R"([
  {
    "labels": [
      [
        "name",
        "value"
      ],
      [
        "sensor",
        "test-solomon-insert"
      ]
    ],
    "ts": 1741790439,
    "value": 1234
  }
])";
        UNIT_ASSERT_STRINGS_EQUAL(GetSolomonMetrics(soLocation), expectedMetrics);
        CleanupSolomon(soLocation);

        readSession->AddCloseSessionEvent(EStatus::UNAVAILABLE, { NIssue::TIssue("Test pq session failure") });

        pqGateway->WaitReadSession(inputTopicName)->AddDataReceivedEvent(1, "4321");
        Sleep(TDuration::Seconds(2));

        expectedMetrics = R"([
  {
    "labels": [
      [
        "name",
        "value"
      ],
      [
        "sensor",
        "test-solomon-insert"
      ]
    ],
    "ts": 1741790439,
    "value": 4321
  }
])";
        UNIT_ASSERT_STRINGS_EQUAL(GetSolomonMetrics(soLocation), expectedMetrics);
    }

    Y_UNIT_TEST_F(StreamingQueryWithS3Insert, TStreamingTestFixture) {
        const auto pqGateway = SetupMockPqGateway();

        constexpr char inputTopicName[] = "streamingQueryS3InsertInputTopic";
        constexpr char pqSourceName[] = "sourceName";
        CreateScopedTopic(inputTopicName);
        CreatePqSource(pqSourceName);

        constexpr char sourceBucket[] = "test_bucket_streaming_query_s3_insert";
        constexpr char s3SinkName[] = "sinkName";
        CreateBucket(sourceBucket);
        CreateS3Source(sourceBucket, s3SinkName);

        constexpr char queryName[] = "streamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                INSERT INTO `{s3_sink}`.`test/` WITH (
                    FORMAT = raw
                ) SELECT
                    Data
                FROM `{pq_source}`.`{input_topic}`
            END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "s3_sink"_a = s3SinkName, "input_topic"_a = inputTopicName));

        CheckScriptExecutionsCount(1, 1);

        auto readSession = pqGateway->WaitReadSession(inputTopicName);
        readSession->AddDataReceivedEvent(0, "1234");
        Sleep(TDuration::Seconds(2));

        UNIT_ASSERT_VALUES_EQUAL(GetAllObjects(sourceBucket), "1234");

        readSession->AddCloseSessionEvent(EStatus::UNAVAILABLE, { NIssue::TIssue("Test pq session failure") });

        pqGateway->WaitReadSession(inputTopicName)->AddDataReceivedEvent(1, "4321");
        Sleep(TDuration::Seconds(2));

        if (const auto& s3Data = GetAllObjects(sourceBucket); !IsIn({ "12344321", "43211234" }, s3Data)) {
            UNIT_FAIL("Unexpected S3 data: " << s3Data);
        }

        const auto& keys = GetObjectKeys(sourceBucket);
        UNIT_ASSERT_VALUES_EQUAL(keys.size(), 2);
        for (const auto& key : keys) {
            UNIT_ASSERT_STRING_CONTAINS(key, "test/");
            UNIT_ASSERT_C(!key.substr(5).Contains("/"), key);
        }
    }

    Y_UNIT_TEST_F(StreamingQueryWithS3Join, TStreamingTestFixture) {
        // Test that defaults are overridden for streaming queries
        auto& setting = *SetupAppConfig().MutableKQPConfig()->AddSettings();
        setting.SetName("HashJoinMode");
        setting.SetValue("grace");

        const auto pqGateway = SetupMockPqGateway();

        constexpr char sourceBucket[] = "test_streaming_query_with_s3_join";
        constexpr char objectContent[] = R"(
{"fqdn": "host1.example.com", "payload": "P1"}
{"fqdn": "host2.example.com", "payload": "P2"}
{"fqdn": "host3.example.com", "payload": "P3"})";
        CreateBucketWithObject(sourceBucket, "path/test_object.json", objectContent);

        const auto inputTopicName = MakeExternalName("inputTopicName");
        const auto outputTopicName = MakeExternalName("outputTopicName");
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName);

        constexpr char pqSourceName[] = "pqSourceName";
        constexpr char s3SourceName[] = "s3Source";
        CreatePqSource(pqSourceName);
        CreateS3Source(sourceBucket, s3SourceName);

        constexpr char queryName[] = "streamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                $s3_lookup = SELECT * FROM `{s3_source}`.`path/` WITH (
                    FORMAT = "json_each_row",
                    SCHEMA (
                        fqdn String,
                        payload String
                    )
                );

                $pq_source = SELECT * FROM `{pq_source}`.`{input_topic}` WITH (
                    FORMAT = "json_each_row",
                    SCHEMA (
                        time Int32 NOT NULL,
                        event String,
                        host String
                    )
                );

                $joined = SELECT l.payload AS payload, p.* FROM $pq_source AS p
                LEFT JOIN $s3_lookup AS l
                ON (l.fqdn = p.host);

                INSERT INTO `{pq_source}`.`{output_topic}`
                SELECT Unwrap(event || "-" || payload) FROM $joined
            END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "s3_source"_a = s3SourceName, "input_topic"_a = inputTopicName,
            "output_topic"_a = outputTopicName));

        CheckScriptExecutionsCount(1, 1);

        auto readSession = pqGateway->WaitReadSession(inputTopicName);
        const std::vector<IMockPqReadSession::TMessage> sampleMessages = {
            { 0, R"({"time": 0, "event": "A", "host": "host1.example.com"})" },
            { 1, R"({"time": 1, "event": "B", "host": "host3.example.com"})" },
            { 2, R"({"time": 2, "event": "A", "host": "host1.example.com"})" },
        };
        readSession->AddDataReceivedEvent(sampleMessages);

        const std::vector<TString> sampleResult = { "A-P1", "B-P3", "A-P1" };
        pqGateway->WaitWriteSession(outputTopicName)->ExpectMessages(sampleResult);

        readSession->AddCloseSessionEvent(EStatus::UNAVAILABLE, { NIssue::TIssue("Test pq session failure") });

        pqGateway->WaitReadSession(inputTopicName)->AddDataReceivedEvent(sampleMessages);
        pqGateway->WaitWriteSession(outputTopicName)->ExpectMessages(sampleResult);
    }

    Y_UNIT_TEST_F(StreamingQueryWithYdbJoin, TStreamingTestFixture) {
        // Test that defaults are overridden for streaming queries
        auto& setting = *SetupAppConfig().MutableKQPConfig()->AddSettings();
        setting.SetName("HashJoinMode");
        setting.SetValue("grace");

        const auto connectorClient = SetupMockConnectorClient();
        const auto pqGateway = SetupMockPqGateway();

        const auto inputTopicName = MakeExternalName("inputTopicName");
        const auto outputTopicName = MakeExternalName("outputTopicName");
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName);

        constexpr char pqSourceName[] = "pqSourceName";
        constexpr char ydbSourceName[] = "ydbSourceName";
        CreatePqSource(pqSourceName);
        CreateYdbSource(ydbSourceName);

        const auto ydbTable = MakeExternalName("lookup");
        ExecExternalQuery(fmt::format(R"(
            CREATE TABLE `{table}` (
                fqdn String,
                payload String,
                PRIMARY KEY (fqdn)
            ))", "table"_a = ydbTable));
        Y_DEFER {
            ExecExternalQuery(fmt::format(R"(
                DROP TABLE `{table}`;)", "table"_a = ydbTable));
        };

        {   // Prepare connector mock

            const std::vector<TColumn> columns = { { "fqdn", Ydb::Type::STRING }, { "payload", Ydb::Type::STRING } };
            SetupMockConnectorTableDescription(
                connectorClient, { .TableName = ydbTable,
                                     .Columns = columns,
                                     .DescribeCount = 2,   // For stream queries type annotation is executed twice, but
                                     // now List Split is done after type annotation optimization.
                                     // That is why only single call to List Split is expected.
                                     .ListSplitsCount = 1 });

            const std::vector<std::string> fqdnColumn = { "host1.example.com", "host2.example.com", "host3.example.com" };
            const std::vector<std::string> payloadColumn = { "P1", "P2", "P3" };
            SetupMockConnectorTableData(
                connectorClient, { .TableName = ydbTable, .Columns = columns, .NumberReadSplits = 2, .ResultFactory = [&]() {
                                      return MakeRecordBatch(MakeArray<arrow::BinaryBuilder>("fqdn", fqdnColumn, arrow::binary()),
                                          MakeArray<arrow::BinaryBuilder>("payload", payloadColumn, arrow::binary()));
                                  } });
        }

        constexpr char queryName[] = "streamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                $ydb_lookup = SELECT * FROM `{ydb_source}`.`{ydb_table}`;

                $pq_source = SELECT * FROM `{pq_source}`.`{input_topic}` WITH (
                    FORMAT = "json_each_row",
                    SCHEMA (
                        time Int32 NOT NULL,
                        event String,
                        host String
                    )
                );

                $joined = SELECT l.payload AS payload, p.* FROM $pq_source AS p
                LEFT JOIN $ydb_lookup AS l
                ON (l.fqdn = p.host);

                INSERT INTO `{pq_source}`.`{output_topic}`
                SELECT Unwrap(event || "-" || payload) FROM $joined
            END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "ydb_source"_a = ydbSourceName, "ydb_table"_a = ydbTable,
            "input_topic"_a = inputTopicName, "output_topic"_a = outputTopicName));

        CheckScriptExecutionsCount(1, 1);

        auto readSession = pqGateway->WaitReadSession(inputTopicName);
        const std::vector<IMockPqReadSession::TMessage> sampleMessages = {
            { 0, R"({"time": 0, "event": "A", "host": "host1.example.com"})" },
            { 1, R"({"time": 1, "event": "B", "host": "host3.example.com"})" },
            { 2, R"({"time": 2, "event": "A", "host": "host1.example.com"})" },
        };
        readSession->AddDataReceivedEvent(sampleMessages);

        const std::vector<TString> sampleResult = { "A-P1", "B-P3", "A-P1" };
        pqGateway->WaitWriteSession(outputTopicName)->ExpectMessages(sampleResult);

        readSession->AddCloseSessionEvent(EStatus::UNAVAILABLE, { NIssue::TIssue("Test pq session failure") });

        pqGateway->WaitReadSession(inputTopicName)->AddDataReceivedEvent(sampleMessages);
        pqGateway->WaitWriteSession(outputTopicName)->ExpectMessages(sampleResult);
    }

    Y_UNIT_TEST_F(StreamingQueryWithDoubleYdbJoin, TStreamingTestFixture) {
        // NewRBO fallback repeats metadata calls, exceeding this test's mock expectations.
        SetupAppConfig().MutableTableServiceConfig()->SetEnableNewRBO(false);
        const auto connectorClient = SetupMockConnectorClient();
        const auto pqGateway = SetupMockPqGateway();

        constexpr char inputTopicName[] = "doubleYdbJoinInputTopicName";
        constexpr char outputTopicName[] = "doubleYdbJoinOutputTopicName";
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName);

        constexpr char pqSourceName[] = "pqSourceName";
        constexpr char ydbSourceName[] = "ydbSourceName";
        CreatePqSource(pqSourceName);
        CreateYdbSource(ydbSourceName);

        constexpr char ydbTable[] = "doubleYdbJoinLookup";
        ExecExternalQuery(fmt::format(R"(
            CREATE TABLE `{table}` (
                fqdn String,
                PRIMARY KEY (fqdn)
            ))", "table"_a = ydbTable));
        Y_DEFER {
            ExecExternalQuery(fmt::format(R"(
                DROP TABLE `{table}`;)", "table"_a = ydbTable));
        };

        {   // Prepare connector mock
            const std::vector<TColumn> columns = { { "fqdn", Ydb::Type::STRING } };
            SetupMockConnectorTableDescription(
                connectorClient, { .TableName = ydbTable, .Columns = columns, .DescribeCount = 2, .ListSplitsCount = 1 });

            const std::vector<std::string> fqdnColumn = { "host1", "host2" };
            SetupMockConnectorTableData(connectorClient,
                { .TableName = ydbTable,
                    .Columns = columns,
                    .NumberReadSplits = 4,   // Read from ydb source is not deduplicated because spilling is disabled for streaming queries
                    .ResultFactory = [&]() {
                        return MakeRecordBatch(MakeArray<arrow::BinaryBuilder>("fqdn", fqdnColumn, arrow::binary()));
                    } });
        }

        constexpr char queryName[] = "streamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                INSERT INTO `{pq_source}`.`{output_topic}`
                SELECT
                    p.Data || "-" || la.fqdn || "-" || lb.fqdn
                FROM `{pq_source}`.`{input_topic}` AS p
                CROSS JOIN `{ydb_source}`.`{ydb_table}` AS la
                CROSS JOIN `{ydb_source}`.`{ydb_table}` AS lb
            END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "ydb_source"_a = ydbSourceName, "ydb_table"_a = ydbTable,
            "input_topic"_a = inputTopicName, "output_topic"_a = outputTopicName));

        CheckScriptExecutionsCount(1, 1);

        auto readSession = pqGateway->WaitReadSession(inputTopicName);
        readSession->AddDataReceivedEvent(0, "data1");

        pqGateway->WaitWriteSession(outputTopicName)->ExpectMessages({ "data1-host1-host2", "data1-host2-host1", "data1-host1-host1",
                                                                         "data1-host2-host2" }, /* sort  */ true);

        readSession->AddCloseSessionEvent(EStatus::UNAVAILABLE, { NIssue::TIssue("Test pq session failure") });

        pqGateway->WaitReadSession(inputTopicName)->AddDataReceivedEvent(1, "data2");
        pqGateway->WaitWriteSession(outputTopicName)->ExpectMessages({ "data2-host1-host2", "data2-host2-host1", "data2-host1-host1",
                                                                         "data2-host2-host2" }, /* sort  */ true);
    }

    Y_UNIT_TEST_QUAD_F(StreamingQueryWithStreamLookupJoin, WithFeatureFlag, WithFullscanFlag, TStreamingTestFixture) {
        if (!WithFeatureFlag && WithFullscanFlag) {
            // legal, but nothing to check
            return;
        }
        NeedsStatsCollectors = true;
        constexpr ui32 combinations = WithFeatureFlag && !WithFullscanFlag ? 2 : 1;
        {
            auto& setupAppConfig = SetupAppConfig();
            setupAppConfig.MutableQueryServiceConfig()->SetProgressStatsPeriodMs(0);
            setupAppConfig.MutableTableServiceConfig()->SetEnableDqSourceStreamLookupJoin(WithFeatureFlag);
            setupAppConfig.MutableFeatureFlags()->SetEnableDqSourceStreamLookupJoinFullscan(WithFullscanFlag);
        }

        const auto connectorClient = SetupMockConnectorClient();
        const auto pqGateway = SetupMockPqGateway();

        const auto inputTopicName = MakeExternalName("sljInputTopicName");
        const auto outputTopicName = MakeExternalName("sljOutputTopicName");
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName);

        constexpr char pqSourceName[] = "pqSourceName";
        constexpr char ydbSourceName[] = "ydbSourceName";
        CreatePqSource(pqSourceName);
        CreateYdbSource(ydbSourceName);

        const auto ydbTable = MakeExternalName("lookup");
        ExecExternalQuery(fmt::format(R"(
            CREATE TABLE `{table}` (
                fqdn String,
                payload String,
                PRIMARY KEY (fqdn)
            ))", "table"_a = ydbTable));
        Y_DEFER {
            ExecExternalQuery(fmt::format(R"(
                DROP TABLE `{table}`;)", "table"_a = ydbTable));
        };

        {   // Prepare connector mock
            const std::vector<TColumn> columns = { { "fqdn", Ydb::Type::STRING }, { "payload", Ydb::Type::STRING } };
            SetupMockConnectorTableDescription(connectorClient,
                { .TableName = ydbTable,
                    .Columns = columns,
                    .DescribeCount = 2 * combinations,   // 1 for table-vs-topic, 1 for compilation, doubled for *Bad query compilation
                    .ListSplitsCount = WithFeatureFlag ? (WithFullscanFlag ? 1 + 3 * 2 : 1 + 3 + 1) : 0,
                    // 1 for compilation (and another one for *Bad query compilation)
                    // 3 for lookups, doubled for fullscan mode
                    .ValidateListSplitsArgs = false });

            if (WithFeatureFlag) {
                ui64 readSplitsCount = 0;
                const std::vector<std::string> fqdnColumn = { "host1.example.com", "host2.example.com", "host3.example.com" };
                SetupMockConnectorTableData(
                    connectorClient, { .TableName = ydbTable, .Columns = columns, .NumberReadSplits = (WithFullscanFlag ? 3 * 2 : 3),
                                         .ValidateReadSplitsArgs = false,
                                         .ResultFactory = [&]() {
                                             readSplitsCount += 1;
                                             const auto payloadColumn = readSplitsCount <= (WithFullscanFlag ? 4 : 2)
                                                                            ? std::vector<std::string>{ "P1", "P2", "P3" }
                                                                            : std::vector<std::string>{ "P4", "P5", "P6" };

                                             return MakeRecordBatch(MakeArray<arrow::BinaryBuilder>("fqdn", fqdnColumn, arrow::binary()),
                                                 MakeArray<arrow::BinaryBuilder>("payload", payloadColumn, arrow::binary()));
                                         } });
            }
        }

        constexpr char queryName[] = "streamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                $ydb_lookup = SELECT * FROM `{ydb_source}`.`{ydb_table}`;

                $pq_source = SELECT * FROM `{pq_source}`.`{input_topic}` WITH (
                    FORMAT = "json_each_row",
                    SCHEMA (
                        time Int32 NOT NULL,
                        event String,
                        host String
                    )
                );

                $joined = SELECT l.payload AS payload, p.* FROM $pq_source AS p
                LEFT JOIN /*+ streamlookup(TTL 1) */ ANY $ydb_lookup AS l
                ON (l.fqdn = p.host);

                INSERT INTO `{pq_source}`.`{output_topic}`
                SELECT Unwrap(event || "-" || payload) FROM $joined
            END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "ydb_source"_a = ydbSourceName, "ydb_table"_a = ydbTable,
                      "input_topic"_a = inputTopicName, "output_topic"_a = outputTopicName),
            WithFeatureFlag ? EStatus::SUCCESS : EStatus::GENERIC_ERROR, WithFeatureFlag ? "" : "Unsupported join strategy: streamlookup");
        if (!WithFeatureFlag) {
            return;
        }

        CheckScriptExecutionsCount(1, 1);

        auto readSession = pqGateway->WaitReadSession(inputTopicName);
        const std::vector<IMockPqReadSession::TMessage> sampleMessages = {
            { 0, R"({"time": 0, "event": "A", "host": "host1.example.com"})" },
            { 1, R"({"time": 1, "event": "B", "host": "host3.example.com"})" },
            { 2, R"({"time": 2, "event": "A", "host": "host1.example.com"})" },
        };
        readSession->AddDataReceivedEvent(sampleMessages);

        const std::vector<TString> sampleResult = { "A-P1", "B-P3", "A-P1" };
        pqGateway->WaitWriteSession(outputTopicName)->ExpectMessages(sampleResult);

        readSession->AddCloseSessionEvent(EStatus::UNAVAILABLE, { NIssue::TIssue("Test pq session failure") });

        readSession = pqGateway->WaitReadSession(inputTopicName);
        readSession->AddDataReceivedEvent(sampleMessages);
        auto writeSession = pqGateway->WaitWriteSession(outputTopicName);
        writeSession->ExpectMessages(sampleResult);

        Sleep(TDuration::Seconds(2));
        readSession->AddDataReceivedEvent(sampleMessages);
        writeSession->ExpectMessages({ "A-P4", "B-P6", "A-P4" });

        auto actorsAlive =
            GetCounters("utils")->GetSubgroup("execpool", "User")->GetSubgroup("sensor", "ActorsAliveByActivity")->GetNamedCounter("activity",
                "NYql::NDq::(anonymous namespace)::TInputTransformStreamLookupBase");
        WaitFor(TDuration::Seconds(10), "ActorsAlive", [&](TString& error) {
            auto val = actorsAlive->Val();
            error = TStringBuilder() << "InputTransform actors count is " << val << ", expected 1";
            return val == 1;
        });

        CheckScriptExecutionsCount(1, 1);
        const auto results = ExecQuery("SELECT ast_compressed FROM `.metadata/script_executions`;");
        UNIT_ASSERT_VALUES_EQUAL(results.size(), 1);
        CheckScriptResult(results[0], 1, 1, [](TResultSetParser& result) {
            const auto& ast = result.ColumnParser(0).GetOptionalString();
            UNIT_ASSERT(ast);
            UNIT_ASSERT_STRING_CONTAINS(*ast, "DqCnStreamLookup");
        });

        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY `{query_name}` SET (
                RUN = FALSE
            );)", "query_name"_a = queryName));

        CheckScriptExecutionsCount(1, 0);

        WaitFor(TDuration::Seconds(10), "ActorsAlive", [&](TString& error) {
            auto val = actorsAlive->Val();
            error = TStringBuilder() << "InputTransform actors count is " << val << ", expected 0";
            return val == 0;
        });

        if (!WithFullscanFlag) {
            // extra check that fullscan option without fullscan feature-flag fails
            ExecQuery(fmt::format(R"(
                CREATE STREAMING QUERY `{query_name}Bad` AS
                DO BEGIN
                    $ydb_lookup = SELECT * FROM `{ydb_source}`.`{ydb_table}`;

                    $pq_source = SELECT * FROM `{pq_source}`.`{input_topic}` WITH (
                        FORMAT = "json_each_row",
                        SCHEMA (
                            time Int32 NOT NULL,
                            event String,
                            host String
                        )
                    );

                    $joined = SELECT l.payload AS payload, p.* FROM $pq_source AS p
                    LEFT JOIN /*+ streamlookup(FullscanLimit 123) */ ANY $ydb_lookup AS l
                    ON (l.fqdn = p.host);

                    INSERT INTO `{pq_source}`.`{output_topic}`
                    SELECT Unwrap(event || "-" || payload) FROM $joined
                END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "ydb_source"_a = ydbSourceName, "ydb_table"_a = ydbTable,
                          "input_topic"_a = inputTopicName, "output_topic"_a = outputTopicName), EStatus::GENERIC_ERROR,
                "EnableDqSourceStreamLookupJoinFullscan disabled, but FullscanLimit is 123");

            CheckScriptExecutionsCount(2, 0);
        }
    }

    Y_UNIT_TEST_TWIN_F(StreamingQueryWithStreamLookupJoinShuffleMode, WithFeatureFlag, TStreamingTestFixture) {
        {
            auto& setupAppConfig = SetupAppConfig();
            setupAppConfig.MutableQueryServiceConfig()->SetProgressStatsPeriodMs(0);
            setupAppConfig.MutableTableServiceConfig()->SetEnableDqSourceStreamLookupJoin(true);
            setupAppConfig.MutableFeatureFlags()->SetEnableDqSourceStreamLookupJoinFullscan(true);
            setupAppConfig.MutableFeatureFlags()->SetEnableDqSourceStreamLookupJoinShuffleMode(WithFeatureFlag);
        }

        constexpr ui64 maxPartitions = 2;
        const TVector<NYql::NDq::EShuffleMode> shuffleModes = {
            NYql::NDq::EShuffleMode::Off,
            NYql::NDq::EShuffleMode::Map,
        };
        ui64 maxTasks = 3;
        ui64 combinations = (WithFeatureFlag ? maxPartitions * maxTasks * shuffleModes.size() : 1);
        const auto connectorClient = SetupMockConnectorClient();

        const auto inputTopicName = MakeExternalName("sljShuffleInputTopicName");
        const auto outputTopicName = MakeExternalName("sljShuffleOutputTopicName");
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName);

        constexpr char pqSourceName[] = "pqSourceName";
        constexpr char ydbSourceName[] = "ydbSourceName";
        CreatePqSource(pqSourceName);
        CreateYdbSource(ydbSourceName);

        const auto ydbTable = MakeExternalName("lookup");
        ExecExternalQuery(fmt::format(R"(
            CREATE TABLE `{table}` (
                fqdn String,
                payload String,
                PRIMARY KEY (fqdn)
            ))", "table"_a = ydbTable));
        Y_DEFER {
            ExecExternalQuery(fmt::format(R"(
                DROP TABLE `{table}`;)", "table"_a = ydbTable));
        };

        {   // Prepare connector mock
            const std::vector<TColumn> columns = { { "fqdn", Ydb::Type::STRING }, { "payload", Ydb::Type::STRING } };
            SetupMockConnectorTableDescription(
                connectorClient, { .TableName = ydbTable,
                                     .Columns = columns,
                                     .DescribeCount = 2 * (combinations + !WithFeatureFlag),   // 1 for table/topic discovery, 1 for LoadMeta
                                     .ListSplitsCount = (1 + 2 * 2) * combinations + (!WithFeatureFlag),
                                     // 1 for LoadMeta, (regular + fullscan) for each each of 2 lookups
                                     // without feature flag, only one LoadMeta
                                     .ValidateListSplitsArgs = false });

            {
                ui64 readSplitsCount = 0;
                const std::vector<std::string> fqdnColumn = { "host1.example.com", "host2.example.com", "host3.example.com" };
                SetupMockConnectorTableData(connectorClient,
                    { .TableName = ydbTable, .Columns = columns, .NumberReadSplits = 4 * combinations, .ValidateReadSplitsArgs = false,
                        .ResultFactory = [&]() {
                            readSplitsCount += 1;
                            const auto payloadColumn = readSplitsCount <= 2 ? std::vector<std::string>{ "P1", "P2", "P3" }
                                                                            : std::vector<std::string>{ "P4", "P5", "P6" };
                            if (readSplitsCount == 4) {
                                readSplitsCount = 0;
                            }

                            return MakeRecordBatch(MakeArray<arrow::BinaryBuilder>("fqdn", fqdnColumn, arrow::binary()),
                                MakeArray<arrow::BinaryBuilder>("payload", payloadColumn, arrow::binary()));
                        } });
            }
        }

        for (ui64 partitions = 1; partitions <= maxPartitions; ++partitions) {
            AlterTopic(inputTopicName, NYdb::NTopic::TAlterTopicSettings{}.AlterPartitioningSettings(partitions, partitions));
            for (ui64 tasks = 1; tasks <= maxTasks; ++tasks) {
                for (auto shuffleMode : shuffleModes) {
                    bool expectedSuccess = WithFeatureFlag || shuffleMode == NYql::NDq::EShuffleMode::Off;
                    constexpr char queryName[] = "streamingQuery";
                    ExecQuery(fmt::format(R"(
                        CREATE STREAMING QUERY `{query_name}` AS
                        DO BEGIN
                            PRAGMA ydb.MaxTasksPerStage = "{tasks}";
                            -- PRAGMA ydb.OverridePlanner = @@ [
                            --    {{ "tx": 0, "stage": 0, "tasks": {tasks} }}
                            -- ] @@;
                            $ydb_lookup = SELECT * FROM `{ydb_source}`.`{ydb_table}`;

                            $pq_source = SELECT * FROM `{pq_source}`.`{input_topic}` WITH (
                                FORMAT = "json_each_row",
                                SCHEMA (
                                    time Int32 NOT NULL,
                                    event String,
                                    host String
                                )
                            );

                            $joined = SELECT l.payload AS payload, p.* FROM $pq_source AS p
                            LEFT JOIN /*+ streamlookup(ShuffleMode {shuffle_mode}
                                                       TTL {ttl}) */ ANY $ydb_lookup AS l
                            ON (l.fqdn = p.host);

                            INSERT INTO `{pq_source}`.`{output_topic}`
                            SELECT Unwrap(event || "-" || payload) FROM $joined
                        END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "ydb_source"_a = ydbSourceName,
                                  "ydb_table"_a = ydbTable, "input_topic"_a = inputTopicName, "output_topic"_a = outputTopicName,
                                  "shuffle_mode"_a = ToString(shuffleMode),
                                  "ttl"_a = (tasks > 1 && partitions > 1 && shuffleMode != NYql::NDq::EShuffleMode::Off ? TDuration::Minutes(10)
                                                                                                                        : TDuration::Seconds(1))
                                                .Seconds(), "tasks"_a = tasks), expectedSuccess ? EStatus::SUCCESS : EStatus::GENERIC_ERROR,
                        expectedSuccess
                            ? TStringBuilder()
                            : TStringBuilder() << "EnableDqSourceStreamLookupJoinShuffleMode disabled, but ShuffleMode is " << shuffleMode);
                    if (!expectedSuccess) {
                        return;
                    }
                    // Different scenarios:
                    // Unshuffled: second portion must come after expiring TTL (otherwise it will reuse cache)
                    // Shuffled: second portion lands in different task, so two lookups performed anyway

                    CheckScriptExecutionsCount(1, 1);

                    {
                        auto now = TInstant::Now();
                        Sleep(TDuration::Seconds(1));
                        WriteTopicMessages(inputTopicName, {
                                                               R"({"time": 0, "event": "A", "host": "host1.example.com"})",
                                                               R"({"time": 1, "event": "B", "host": "host3.example.com"})",
                                                               R"({"time": 2, "event": "A", "host": "host1.example.com"})",
                                                           });

                        ReadTopicMessages(outputTopicName, { "A-P1", "B-P3", "A-P1" }, now, /*sort=*/true);
                    }

                    Sleep(TDuration::Seconds(1));

                    {
                        auto now = TInstant::Now();
                        Sleep(TDuration::Seconds(1));
                        WriteTopicMessages(inputTopicName,
                            {
                                R"({"time": 3, "event": "A", "host": "host1.example.com"})",
                                R"({"time": 4, "event": "B", "host": "host3.example.com"})",
                                R"({"time": 5, "event": "A", "host": "host1.example.com"})",
                            }, partitions - 1);

                        ReadTopicMessages(outputTopicName, { "A-P4", "B-P6", "A-P4" }, now, /*sort=*/true);
                    }

                    CheckScriptExecutionsCount(1, 1);

                    const auto results = ExecQuery("SELECT ast_compressed FROM `.metadata/script_executions`;");
                    UNIT_ASSERT_VALUES_EQUAL(results.size(), 1);
                    CheckScriptResult(results[0], 1, 1, [&](TResultSetParser& result) {
                        const auto& ast = result.ColumnParser(0).GetOptionalString();
                        UNIT_ASSERT(ast);
                        UNIT_ASSERT_STRING_CONTAINS(*ast, "DqCnStreamLookup");
                    });
                    ExecQuery(fmt::format(R"(DROP STREAMING QUERY `{query_name}`;)", "query_name"_a = queryName));
                    Sleep(TDuration::Seconds(1));
                }
            }
        }
    }

    Y_UNIT_TEST_F(StreamingQueryWithStreamLookupJoinShuffleModeHash, TStreamingTestFixture) {
        {
            auto& setupAppConfig = SetupAppConfig();
            setupAppConfig.MutableQueryServiceConfig()->SetProgressStatsPeriodMs(0);
            setupAppConfig.MutableTableServiceConfig()->SetEnableDqSourceStreamLookupJoin(true);
            setupAppConfig.MutableFeatureFlags()->SetEnableDqSourceStreamLookupJoinFullscan(true);
            setupAppConfig.MutableFeatureFlags()->SetEnableDqSourceStreamLookupJoinShuffleMode(true);
        }

        constexpr ui64 partitions = 2;
        constexpr auto shuffleMode = NYql::NDq::EShuffleMode::Hash;
        ui64 tasks = 3;
        const auto connectorClient = SetupMockConnectorClient();

        constexpr char inputTopicName[] = "sljShuffleHashInputTopicName";
        constexpr char outputTopicName[] = "sljShuffleHashOutputTopicName";
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName);

        constexpr char pqSourceName[] = "pqSourceName";
        constexpr char ydbSourceName[] = "ydbSourceName";
        CreatePqSource(pqSourceName);
        CreateYdbSource(ydbSourceName);

        const auto ydbTable = MakeExternalName("lookup");
        ExecExternalQuery(fmt::format(R"(
            CREATE TABLE `{table}` (
                fqdn String,
                payload String,
                PRIMARY KEY (fqdn)
            ))", "table"_a = ydbTable));
        Y_DEFER {
            ExecExternalQuery(fmt::format(R"(
                DROP TABLE `{table}`;)", "table"_a = ydbTable));
        };

        {   // Prepare connector mock
            const std::vector<TColumn> columns = { { "fqdn", Ydb::Type::STRING }, { "payload", Ydb::Type::STRING } };
            SetupMockConnectorTableDescription(connectorClient, { .TableName = ydbTable,
                                                                    .Columns = columns,
                                                                    .DescribeCount = 1 + 1,   // table/topic discovery and LoadMeta
                                                                    .ListSplitsCount = 1 + 1 * 2,   // LoadMeta and 2 lookups
                                                                    .ValidateListSplitsArgs = false });

            {
                ui64 readSplitsCount = 0;
                const std::vector<std::string> fqdnColumn = { "host1.example.com", "host2.example.com", "host3.example.com" };
                SetupMockConnectorTableData(
                    connectorClient, { .TableName = ydbTable,
                                         .Columns = columns,
                                         .NumberReadSplits = 2,   // 2 lookups (initial + lru refresh)
                                         .ValidateReadSplitsArgs = false,
                                         .ResultFactory = [&]() {
                                             readSplitsCount += 1;
                                             const auto payloadColumn = readSplitsCount <= 1 ? std::vector<std::string>{ "P1", "P2", "P3" }
                                                                                             : std::vector<std::string>{ "P4", "P5", "P6" };

                                             return MakeRecordBatch(MakeArray<arrow::BinaryBuilder>("fqdn", fqdnColumn, arrow::binary()),
                                                 MakeArray<arrow::BinaryBuilder>("payload", payloadColumn, arrow::binary()));
                                         } });
            }
        }

        AlterTopic(inputTopicName, NYdb::NTopic::TAlterTopicSettings{}.AlterPartitioningSettings(partitions, partitions));
        constexpr char queryName[] = "streamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                PRAGMA ydb.MaxTasksPerStage = "{tasks}";
                -- PRAGMA ydb.OverridePlanner = @@ [
                --    {{ "tx": 0, "stage": 0, "tasks": {tasks} }}
                -- ] @@;
                $ydb_lookup = SELECT * FROM `{ydb_source}`.`{ydb_table}`;

                $pq_source = SELECT * FROM `{pq_source}`.`{input_topic}` WITH (
                    FORMAT = "json_each_row",
                    SCHEMA (
                        time Int32 NOT NULL,
                        event String,
                        host String
                    )
                );

                $joined = SELECT l.payload AS payload, p.* FROM $pq_source AS p
                LEFT JOIN /*+ streamlookup(ShuffleMode {shuffle_mode}
                                           TTL {ttl} FullscanLimit 0) */ ANY $ydb_lookup AS l
                ON (l.fqdn = p.host);

                INSERT INTO `{pq_source}`.`{output_topic}`
                SELECT Unwrap(event || "-" || payload) FROM $joined
            END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "ydb_source"_a = ydbSourceName, "ydb_table"_a = ydbTable,
            "input_topic"_a = inputTopicName, "output_topic"_a = outputTopicName, "shuffle_mode"_a = ToString(shuffleMode),
            "ttl"_a = TDuration::Seconds(1).Seconds(), "tasks"_a = tasks));
        // Hash shuffle: all messages with same key lands in one task,
        // single lookup is performed

        CheckScriptExecutionsCount(1, 1);

        // write same keys to two partitions -> they lands in same task/transform actor
        // (with ShuffleMode Map they'd land in different tasks, hence they'd take 2 lookups-per-refresh, 4 total)
        {
            auto now = TInstant::Now();
            Sleep(TDuration::Seconds(1));
            WriteTopicMessages(inputTopicName,
                {
                    R"({"time": 0, "event": "A", "host": "host1.example.com"})", R"({"time": 1, "event": "B", "host": "host1.example.com"})",
                    R"({"time": 2, "event": "A", "host": "host1.example.com"})",
                }, /*partition=*/0);
            WriteTopicMessages(inputTopicName,
                {
                    R"({"time": 0, "event": "a", "host": "host1.example.com"})", R"({"time": 1, "event": "b", "host": "host1.example.com"})",
                    R"({"time": 2, "event": "a", "host": "host1.example.com"})",
                }, partitions - 1);

            ReadTopicMessages(outputTopicName, { "A-P1", "B-P1", "A-P1", "a-P1", "b-P1", "a-P1" }, now, /*sort=*/true);
        }

        Sleep(TDuration::Seconds(1));

        {
            auto now = TInstant::Now();
            Sleep(TDuration::Seconds(1));
            WriteTopicMessages(inputTopicName,
                {
                    R"({"time": 0, "event": "A", "host": "host1.example.com"})", R"({"time": 1, "event": "B", "host": "host1.example.com"})",
                    R"({"time": 2, "event": "A", "host": "host1.example.com"})",
                }, /*partition=*/0);
            WriteTopicMessages(inputTopicName,
                {
                    R"({"time": 3, "event": "a", "host": "host1.example.com"})", R"({"time": 4, "event": "b", "host": "host1.example.com"})",
                    R"({"time": 5, "event": "a", "host": "host1.example.com"})",
                }, partitions - 1);

            ReadTopicMessages(outputTopicName, { "A-P4", "B-P4", "A-P4", "a-P4", "b-P4", "a-P4" }, now, /*sort=*/true);
        }

        CheckScriptExecutionsCount(1, 1);

        const auto results = ExecQuery("SELECT ast_compressed FROM `.metadata/script_executions`;");
        UNIT_ASSERT_VALUES_EQUAL(results.size(), 1);
        CheckScriptResult(results[0], 1, 1, [&](TResultSetParser& result) {
            const auto& ast = result.ColumnParser(0).GetOptionalString();
            UNIT_ASSERT(ast);
            UNIT_ASSERT_STRING_CONTAINS(*ast, "DqCnStreamLookup");
        });
        ExecQuery(fmt::format(R"(DROP STREAMING QUERY `{query_name}`;)", "query_name"_a = queryName));
        Sleep(TDuration::Seconds(1));
    }

    Y_UNIT_TEST_OCTET_F(StreamingQueryWithStreamLookupJoinLocalTable, WithFeatureFlag, WithFullscanFlag, WithColumns, TStreamingTestFixture) {
        if (!WithFeatureFlag && (WithFullscanFlag || WithColumns)) {
            // legal, but nothing to check
            return;
        }
        LogSettings.AddLogPriority(NKikimrServices::KQP_COMPUTE, NLog::PRI_TRACE);
        {
            auto& setupAppConfig = SetupAppConfig();
            setupAppConfig.MutableQueryServiceConfig()->SetProgressStatsPeriodMs(0);
            setupAppConfig.MutableTableServiceConfig()->SetEnableDqSourceStreamLookupJoin(true);
            setupAppConfig.MutableFeatureFlags()->SetEnableDqSourceStreamLookupJoinLocalLookups(WithFeatureFlag);
            setupAppConfig.MutableFeatureFlags()->SetEnableDqSourceStreamLookupJoinFullscan(WithFullscanFlag);
            setupAppConfig.MutableFeatureFlags()->SetEnableNodeShutdownHints(true);
        }

        const auto pqGateway = SetupMockPqGateway();

        const auto inputTopicName = MakeExternalName("sljInputTopicName");
        const auto outputTopicName = MakeExternalName("sljOutputTopicName");
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName);

        constexpr char pqSourceName[] = "pqSourceName";
        CreatePqSource(pqSourceName);

        constexpr char ydbTable[] = "lookup";
        ExecQuery(fmt::format(R"(
            CREATE TABLE `{table}` (
                fqdn String NOT NULL,
                payload String,
                PRIMARY KEY (fqdn)
            ) {with_columns})", "table"_a = ydbTable, "with_columns"_a = WithColumns ? "WITH (STORE = COLUMN)" : ""));

        ExecQuery(fmt::format(R"(UPSERT INTO `{table}` (fqdn, payload) VALUES ("host1.example.com", "P1"))", "table"_a = ydbTable));
        ExecQuery(fmt::format(R"(UPSERT INTO `{table}` (fqdn, payload) VALUES ("host3.example.com", "P3"))", "table"_a = ydbTable));

        constexpr char queryName[] = "streamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                $ydb_lookup = SELECT * FROM `{ydb_table}`;

                $pq_source = SELECT * FROM `{pq_source}`.`{input_topic}` WITH (
                    FORMAT = "json_each_row",
                    SCHEMA (
                        time Int32 NOT NULL,
                        event String,
                        host String
                    )
                );

                $joined = SELECT l.payload AS payload, p.* FROM $pq_source AS p
                LEFT JOIN /*+ streamlookup(TTL 1) */ ANY $ydb_lookup AS l
                ON (l.fqdn = p.host);

                INSERT INTO `{pq_source}`.`{output_topic}`
                SELECT Unwrap(event || "-" || (payload ?? "NULL")) FROM $joined
            END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "ydb_table"_a = ydbTable, "input_topic"_a = inputTopicName,
                      "output_topic"_a = outputTopicName), WithFeatureFlag ? EStatus::SUCCESS : EStatus::GENERIC_ERROR,
            WithFeatureFlag ? "" : "local table lookups are disabled. Please contact your system administrator to enable it");
        if (!WithFeatureFlag) {
            return;
        }

        CheckScriptExecutionsCount(1, 1);

        auto readSession = pqGateway->WaitReadSession(inputTopicName);
        const std::vector<IMockPqReadSession::TMessage> sampleMessages = {
            { 0, R"({"time": 0, "event": "A", "host": "host1.example.com"})" },
            { 1, R"({"time": 1, "event": "B", "host": "host3.example.com"})" },
            { 2, R"({"time": 2, "event": "A", "host": "host1.example.com"})" },
            { 2, R"({"time": 2, "event": "C", "host": "host2.example.com"})" },
        };
        readSession->AddDataReceivedEvent(sampleMessages);

        const std::vector<TString> sampleResult = { "A-P1", "B-P3", "A-P1", "C-NULL" };
        pqGateway->WaitWriteSession(outputTopicName)->ExpectMessages(sampleResult);

        readSession->AddCloseSessionEvent(EStatus::UNAVAILABLE, { NIssue::TIssue("Test pq session failure") });

        readSession = pqGateway->WaitReadSession(inputTopicName);
        readSession->AddDataReceivedEvent(sampleMessages);
        auto writeSession = pqGateway->WaitWriteSession(outputTopicName);
        writeSession->ExpectMessages(sampleResult);

        Sleep(TDuration::Seconds(2));
        ExecQuery(fmt::format(R"(UPSERT INTO `{table}` (fqdn, payload) VALUES ("host1.example.com", "P4"))", "table"_a = ydbTable));
        ExecQuery(fmt::format(R"(UPSERT INTO `{table}` (fqdn, payload) VALUES ("host2.example.com", "P5"))", "table"_a = ydbTable));
        ExecQuery(fmt::format(R"(UPSERT INTO `{table}` (fqdn, payload) VALUES ("host3.example.com", "P6"))", "table"_a = ydbTable));
        readSession->AddDataReceivedEvent(sampleMessages);
        writeSession->ExpectMessages({ "A-P4", "B-P6", "A-P4", "C-P5" });

        {
            TMockMonHttpRequest monReq("force_shutdown=all");
            auto edgeActor = GetRuntime().AllocateEdgeActor();
            auto kqpProxy = NKikimr::NKqp::MakeKqpProxyID(GetRuntime().GetNodeId(0));
            GetRuntime().Send(kqpProxy, edgeActor, new NActors::NMon::TEvHttpInfo(monReq));
            GetRuntime().template GrabEdgeEvent<NActors::NMon::TEvHttpInfoRes>(edgeActor, TDuration::Seconds(5));
        }

        Sleep(TDuration::Seconds(2));
        ExecQuery(fmt::format(R"(UPSERT INTO `{table}` (fqdn, payload) VALUES ("host1.example.com", "P7"))", "table"_a = ydbTable));
        ExecQuery(fmt::format(R"(UPSERT INTO `{table}` (fqdn, payload) VALUES ("host2.example.com", "P8"))", "table"_a = ydbTable));
        ExecQuery(fmt::format(R"(UPSERT INTO `{table}` (fqdn, payload) VALUES ("host3.example.com", "P9"))", "table"_a = ydbTable));
        readSession->AddDataReceivedEvent(sampleMessages);
        writeSession->ExpectMessages({ "A-P7", "B-P9", "A-P7", "C-P8" });

        CheckScriptExecutionsCount(1, 1);
        const auto results = ExecQuery("SELECT ast_compressed FROM `.metadata/script_executions`;");
        UNIT_ASSERT_VALUES_EQUAL(results.size(), 1);
        CheckScriptResult(results[0], 1, 1, [](TResultSetParser& result) {
            const auto& ast = result.ColumnParser(0).GetOptionalString();
            UNIT_ASSERT(ast);
            UNIT_ASSERT_STRING_CONTAINS(*ast, "DqCnStreamLookup");
        });
    }

    Y_UNIT_TEST_F(StreamingQueryWithLocalYdbJoin, TStreamingTestFixture) {
        constexpr char inputTopicName[] = "streamingQueryWithLocalYdbJoinInputTopic";
        constexpr char outputTopicName[] = "streamingQueryWithLocalYdbJoinOutputTopic";
        constexpr char pqSourceName[] = "pqSourceName";
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName);
        CreatePqSource(pqSourceName);

        constexpr char streamLookupTableName[] = "oltpStreamLookupTable";
        constexpr char oltpTableName[] = "oltpTable";
        constexpr char olapTableName[] = "olapTable";
        ExecQuery(fmt::format(R"(
            CREATE TABLE `{oltp_streamlookup_table}` (
                Key Int32 NOT NULL,
                Value String NOT NULL,
                PRIMARY KEY (Key)
            );
            CREATE TABLE `{oltp_table}` (
                Key Int32 NOT NULL,
                Value String NOT NULL,
                PRIMARY KEY (Value)
            );
            CREATE TABLE `{olap_table}` (
                Key Int32 NOT NULL,
                Value String NOT NULL,
                PRIMARY KEY (Key)
            ) WITH (
                STORE = COLUMN
            );)", "oltp_streamlookup_table"_a = streamLookupTableName, "oltp_table"_a = oltpTableName, "olap_table"_a = olapTableName));

        ExecQuery(fmt::format(R"(
            UPSERT INTO `{oltp_streamlookup_table}`(Key, Value)
            VALUES (1, "oltp_slj1"), (2, "oltp_slj2");

            UPSERT INTO `{oltp_table}`(Key, Value)
            VALUES (1, "oltp1"), (2, "oltp2");

            INSERT INTO `{olap_table}`(Key, Value)
            VALUES (1, "olap1"), (2, "olap2");)", "oltp_streamlookup_table"_a = streamLookupTableName, "oltp_table"_a = oltpTableName,
            "olap_table"_a = olapTableName));

        constexpr char queryName[] = "streamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                PRAGMA ydb.DqChannelVersion = "2";

                INSERT INTO `{pq_source}`.`{output_topic}`
                SELECT
                    Unwrap(oltp_slj.Value || "-" || oltp.Value || "-" || olap.Value)
                FROM `{pq_source}`.`{input_topic}` WITH (
                    FORMAT = json_each_row,
                    SCHEMA (
                        Key Int32 NOT NULL
                    )
                ) AS topic
                LEFT JOIN `{oltp_streamlookup_table}` AS oltp_slj ON topic.Key = oltp_slj.Key
                LEFT JOIN `{oltp_table}` AS oltp ON topic.Key = oltp.Key
                LEFT JOIN `{olap_table}` AS olap ON topic.Key = olap.Key
            END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName,
            "output_topic"_a = outputTopicName, "oltp_streamlookup_table"_a = streamLookupTableName, "oltp_table"_a = oltpTableName,
            "olap_table"_a = olapTableName));
        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));

        WriteTopicMessage(inputTopicName, R"({"Key": 1})");
        ReadTopicMessage(outputTopicName, "oltp_slj1-oltp1-olap1");
        Sleep(TDuration::Seconds(1));   // wait for checkpoint commit

        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY `{query_name}` SET (
                RUN = FALSE
            );)", "query_name"_a = queryName));
        CheckScriptExecutionsCount(1, 0);

        WriteTopicMessage(inputTopicName, R"({"Key": 2})");
        const auto disposition = TInstant::Now();

        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY `{query_name}` SET (
                RUN = TRUE
            );)", "query_name"_a = queryName));
        CheckScriptExecutionsCount(2, 1);

        ReadTopicMessage(outputTopicName, "oltp_slj2-oltp2-olap2", disposition);
    }

    Y_UNIT_TEST_F(StreamingQueryJoinRecalculationOnRetry, TStreamingTestFixture) {
        const auto pqGateway = SetupMockPqGateway();

        constexpr char inputTopicName[] = "streamingQueryJoinRecalculationOnRetryInputTopic";
        constexpr char outputTopicName[] = "streamingQueryJoinRecalculationOnRetryOutputTopic";
        constexpr char pqSourceName[] = "pqSourceName";
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName);
        CreatePqSource(pqSourceName);

        constexpr char oltpTableName[] = "oltpTable";
        constexpr char olapTableName[] = "olapTable";
        ExecQuery(fmt::format(R"(
            CREATE TABLE `{oltp_table}` (
                Key Int32 NOT NULL,
                Value String NOT NULL,
                PRIMARY KEY (Key)
            );
            CREATE TABLE `{olap_table}` (
                Key Int32 NOT NULL,
                Value String NOT NULL,
                PRIMARY KEY (Key)
            ) WITH (
                STORE = COLUMN
            );)", "oltp_table"_a = oltpTableName, "olap_table"_a = olapTableName));

        ExecQuery(fmt::format(R"(
            UPSERT INTO `{oltp_table}`(Key, Value)
            VALUES (1, "oltp-1");

            INSERT INTO `{olap_table}`(Key, Value)
            VALUES (1, "olap-1");)", "oltp_table"_a = oltpTableName, "olap_table"_a = olapTableName));

        constexpr char queryName[] = "streamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                INSERT INTO `{pq_source}`.`{output_topic}`
                SELECT
                    Unwrap(oltp.Value || "-" || olap.Value)
                FROM `{pq_source}`.`{input_topic}` WITH (
                    FORMAT = json_each_row,
                    SCHEMA (
                        Key Int32 NOT NULL
                    )
                ) AS topic
                LEFT JOIN `{oltp_table}` AS oltp ON topic.Key = oltp.Key
                LEFT JOIN `{olap_table}` AS olap ON topic.Key = olap.Key
            END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName,
            "output_topic"_a = outputTopicName, "oltp_table"_a = oltpTableName, "olap_table"_a = olapTableName));
        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));

        const auto readSession = pqGateway->WaitReadSession(inputTopicName);
        readSession->AddDataReceivedEvent(0, R"({"Key": 1})");
        pqGateway->WaitWriteSession(outputTopicName)->ExpectMessage("oltp-1-olap-1");

        ExecQuery(fmt::format(R"(
            UPSERT INTO `{oltp_table}`(Key, Value)
            VALUES (1, "oltp-2");

            UPSERT INTO `{olap_table}`(Key, Value)
            VALUES (1, "olap-2");)", "oltp_table"_a = oltpTableName, "olap_table"_a = olapTableName));

        readSession->AddCloseSessionEvent(EStatus::UNAVAILABLE, { NIssue::TIssue("Test pq session failure") });
        pqGateway->WaitReadSession(inputTopicName)->AddDataReceivedEvent(1, R"({"Key": 1})");
        pqGateway->WaitWriteSession(outputTopicName)->ExpectMessage("oltp-2-olap-2");
    }

    Y_UNIT_TEST_F(StreamingQueryJoinRecalculationOnManualRestart, TStreamingTestFixture) {
        constexpr char inputTopicName[] = "streamingQueryJoinRecalculationOnManualRestartInputTopic";
        constexpr char outputTopicName[] = "streamingQueryJoinRecalculationOnManualRestartOutputTopic";
        constexpr char pqSourceName[] = "pqSourceName";
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName);
        CreatePqSource(pqSourceName);

        constexpr char oltpTableName[] = "oltpTable";
        constexpr char olapTableName[] = "olapTable";
        ExecQuery(fmt::format(R"(
            CREATE TABLE `{oltp_table}` (
                Key Int32 NOT NULL,
                Value String NOT NULL,
                PRIMARY KEY (Key)
            );
            CREATE TABLE `{olap_table}` (
                Key Int32 NOT NULL,
                Value String NOT NULL,
                PRIMARY KEY (Key)
            ) WITH (
                STORE = COLUMN
            );)", "oltp_table"_a = oltpTableName, "olap_table"_a = olapTableName));

        ExecQuery(fmt::format(R"(
            UPSERT INTO `{oltp_table}`(Key, Value)
            VALUES (1, "oltp-1");

            INSERT INTO `{olap_table}`(Key, Value)
            VALUES (1, "olap-1");)", "oltp_table"_a = oltpTableName, "olap_table"_a = olapTableName));

        constexpr char queryName[] = "streamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                INSERT INTO `{pq_source}`.`{output_topic}`
                SELECT
                    Unwrap(oltp.Value || "-" || olap.Value)
                FROM `{pq_source}`.`{input_topic}` WITH (
                    FORMAT = json_each_row,
                    SCHEMA (
                        Key Int32 NOT NULL
                    )
                ) AS topic
                LEFT JOIN `{oltp_table}` AS oltp ON topic.Key = oltp.Key
                LEFT JOIN `{olap_table}` AS olap ON topic.Key = olap.Key
            END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName,
            "output_topic"_a = outputTopicName, "oltp_table"_a = oltpTableName, "olap_table"_a = olapTableName));
        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));

        WriteTopicMessage(inputTopicName, R"({"Key": 1})");
        ReadTopicMessage(outputTopicName, "oltp-1-olap-1");
        Sleep(TDuration::Seconds(1));   // wait for checkpoint commit

        ExecQuery(fmt::format(R"(
            UPSERT INTO `{oltp_table}`(Key, Value)
            VALUES (1, "oltp-2");

            UPSERT INTO `{olap_table}`(Key, Value)
            VALUES (1, "olap-2");)", "oltp_table"_a = oltpTableName, "olap_table"_a = olapTableName));

        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY `{query_name}` SET (
                RUN = FALSE
            );)", "query_name"_a = queryName));
        CheckScriptExecutionsCount(1, 0);

        WriteTopicMessage(inputTopicName, R"({"Key": 1})");
        const auto disposition = TInstant::Now();

        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY `{query_name}` SET (
                RUN = TRUE
            );)", "query_name"_a = queryName));
        CheckScriptExecutionsCount(2, 1);

        ReadTopicMessage(outputTopicName, "oltp-2-olap-2", disposition);
    }

    Y_UNIT_TEST_F(StreamingQueryWithPrecompute, TStreamingTestFixture) {
        ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");

        constexpr char inputTopicName[] = "streamingQueryWithPrecomputeInputTopic";
        constexpr char outputTopicName[] = "streamingQueryWithPrecomputeOutputTopic";
        constexpr char pqSourceName[] = "pqSourceName";
        CreateScopedTopicExt(inputTopicName, NTopic::TCreateTopicSettings().PartitioningSettings(10, 10));
        CreateScopedTopic(outputTopicName);
        CreatePqSource(pqSourceName);

        constexpr char tableName[] = "oltpTable";
        ExecQuery(fmt::format(R"(
            CREATE TABLE `{table_name}` (
                Key Int32 NOT NULL,
                Value String NOT NULL,
                PRIMARY KEY (Key)
            );)", "table_name"_a = tableName));

        ExecQuery(fmt::format(R"(
            UPSERT INTO `{table_name}`
                (Key, Value)
            VALUES
                (1, "value-1");)", "table_name"_a = tableName));

        constexpr char queryName[] = "streamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                $r = SELECT Value FROM `{table_name}`;

                INSERT INTO `{pq_source}`.`{output_topic}`
                SELECT
                    Unwrap(Data || "-" || $r)
                FROM `{pq_source}`.`{input_topic}`
            END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName,
            "output_topic"_a = outputTopicName, "table_name"_a = tableName));
        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));

        WriteTopicMessage(inputTopicName, "message-1");
        ReadTopicMessage(outputTopicName, "message-1-value-1");
        Sleep(TDuration::Seconds(1));   // wait for checkpoint commit

        const auto& result = ExecQuery("SELECT Plan, Ast FROM `.sys/streaming_queries`");
        UNIT_ASSERT_VALUES_EQUAL(result.size(), 1);
        CheckScriptResult(result[0], 2, 1, [&](TResultSetParser& resultSet) {
            AstChecker(2, 3)(resultSet.ColumnParser("Ast").GetOptionalUtf8().value_or(""));

            const auto planJson = resultSet.ColumnParser("Plan").GetOptionalUtf8().value_or("");
            Cerr << "Plan: " << planJson << Endl;
            NJson::TJsonValue plan;
            UNIT_ASSERT(NJson::ReadJsonTree(planJson, &plan));

            const auto& stagePlan = plan["Plan"]["Plans"][0]["Plans"][0];
            UNIT_ASSERT_VALUES_EQUAL(stagePlan["Node Type"].GetStringSafe(), "Stage");
            UNIT_ASSERT_VALUES_EQUAL(stagePlan["Stats"]["Tasks"].GetIntegerSafe(), 2);

            const auto& sourceOp = stagePlan["Plans"][0]["Operators"].GetArraySafe()[0];
            UNIT_ASSERT_VALUES_EQUAL(sourceOp["ExternalDataSource"].GetStringSafe(), pqSourceName);
            UNIT_ASSERT_VALUES_EQUAL(sourceOp["SourceType"].GetStringSafe(), "pq");
        });

        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY `{query_name}` SET (
                RUN = FALSE
            );)", "query_name"_a = queryName));
        CheckScriptExecutionsCount(1, 0);

        ExecQuery(fmt::format(R"(
            UPSERT INTO `{table_name}`
                (Key, Value)
            VALUES
                (1, "value-2");)", "table_name"_a = tableName));

        WriteTopicMessage(inputTopicName, "message-2");
        const auto disposition = TInstant::Now();

        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY `{query_name}` SET (
                RUN = TRUE
            );)", "query_name"_a = queryName));
        CheckScriptExecutionsCount(2, 1);

        ReadTopicMessage(outputTopicName, "message-2-value-2", disposition);
    }

    Y_UNIT_TEST_F(StreamingQueryPrecomputeRecalculationOnRetry, TStreamingTestFixture) {
        const auto pqGateway = SetupMockPqGateway();

        constexpr char inputTopicName[] = "streamingQueryPrecomputeRecalculationOnRetryInputTopic";
        constexpr char outputTopicName[] = "streamingQueryPrecomputeRecalculationOnRetryOutputTopic";
        constexpr char pqSourceName[] = "pqSourceName";
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName);
        CreatePqSource(pqSourceName);

        constexpr char tableName[] = "oltpTable";
        ExecQuery(fmt::format(R"(
            CREATE TABLE `{table_name}` (
                Key Int32 NOT NULL,
                Value String NOT NULL,
                PRIMARY KEY (Key)
            );)", "table_name"_a = tableName));

        ExecQuery(fmt::format(R"(
            UPSERT INTO `{table_name}`
                (Key, Value)
            VALUES
                (1, "value-1");)", "table_name"_a = tableName));

        constexpr char queryName[] = "streamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                $r = SELECT Value FROM `{table_name}`;

                INSERT INTO `{pq_source}`.`{output_topic}`
                SELECT
                    Unwrap(Data || "-" || $r)
                FROM `{pq_source}`.`{input_topic}`
            END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName,
            "output_topic"_a = outputTopicName, "table_name"_a = tableName));
        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));

        const auto readSession = pqGateway->WaitReadSession(inputTopicName);
        readSession->AddDataReceivedEvent(0, "message-1");
        pqGateway->WaitWriteSession(outputTopicName)->ExpectMessage("message-1-value-1");

        ExecQuery(fmt::format(R"(
            UPSERT INTO `{table_name}`
                (Key, Value)
            VALUES
                (1, "value-2");)", "table_name"_a = tableName));

        readSession->AddCloseSessionEvent(EStatus::UNAVAILABLE, { NIssue::TIssue("Test pq session failure") });
        pqGateway->WaitReadSession(inputTopicName)->AddDataReceivedEvent(1, "message-2");
        pqGateway->WaitWriteSession(outputTopicName)->ExpectMessage("message-2-value-2");
    }

    Y_UNIT_TEST_F(StreamingQueryWithDifferentPrecomputeTypes, TStreamingTestFixture) {
        constexpr char oltpTableName[] = "oltpTable";
        constexpr char olapTableName[] = "olapTable";
        ExecQuery(fmt::format(R"(
            CREATE TABLE `{oltp_table_name}` (
                Key Int32 NOT NULL,
                Value String NOT NULL,
                PRIMARY KEY (Key)
            );
            CREATE TABLE `{olap_table_name}` (
                Key Int32 NOT NULL,
                Value String NOT NULL,
                PRIMARY KEY (Key)
            ) WITH (
                STORE = COLUMN
            );)", "oltp_table_name"_a = oltpTableName, "olap_table_name"_a = olapTableName));

        ExecQuery(fmt::format(R"(
            UPSERT INTO `{oltp_table_name}`
                (Key, Value)
            VALUES
                (1, "value-1"),
                (2, "value-1");
            UPSERT INTO `{olap_table_name}`
                (Key, Value)
            VALUES
                (1, "value-1"),
                (2, "value-1");)", "oltp_table_name"_a = oltpTableName, "olap_table_name"_a = olapTableName));

        constexpr char sourceBucket[] = "test_streaming_query_with_s3_join";
        constexpr char objectContent[] = R"(
{"Key": 1, "Value": "value-1"}
{"Key": 2, "Value": "value-1"})";
        CreateBucketWithObject(sourceBucket, "path/test_object.json", objectContent);

        constexpr char pqSourceName[] = "pqSourceName";
        constexpr char s3SourceName[] = "s3Source";
        CreatePqSource(pqSourceName);
        CreateS3Source(sourceBucket, s3SourceName);

        constexpr char externalTableName[] = "externalTable";
        ExecQuery(fmt::format(R"(
            CREATE EXTERNAL TABLE `{external_table}` (
                Key Int32 NOT NULL,
                Value String NOT NULL
            ) WITH (
                DATA_SOURCE = "{external_source}",
                LOCATION = "path/test_object.json",
                FORMAT = "json_each_row"
            );)", "external_table"_a = externalTableName, "external_source"_a = s3SourceName));

        constexpr char inputTopicName[] = "streamingQueryWithDifferentPrecomputeTypesInputTopicName";
        constexpr char outputTopicName[] = "streamingQueryWithDifferentPrecomputeTypesOutputTopicName";
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName);

        for (const auto& sourceName : { oltpTableName, olapTableName, externalTableName }) {
            constexpr char queryName[] = "streamingQuery";

            ExecQuery(fmt::format(R"(
                CREATE OR REPLACE STREAMING QUERY `{query_name}` AS
                DO BEGIN
                    $precompute_agg = SELECT CAST(MAX(Key) AS String) FROM `{precompute_source}`;
                    $precompute_limit = SELECT Value FROM `{precompute_source}` LIMIT 1;
                    $empty_precompute = SELECT Value FROM `{precompute_source}` WHERE Key = 3;

                    INSERT INTO `{pq_source}`.`{output_topic}`
                    SELECT
                        Unwrap(Data || $precompute_agg || $precompute_limit || ($empty_precompute ?? "<null>"))
                    FROM `{pq_source}`.`{input_topic}`;
                END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "precompute_source"_a = sourceName,
                "input_topic"_a = inputTopicName, "output_topic"_a = outputTopicName));

            Sleep(TDuration::Seconds(1));

            const auto disposition = TInstant::Now();
            auto message = TStringBuilder() << "test_message" << sourceName;
            WriteTopicMessage(inputTopicName, message);
            ReadTopicMessage(outputTopicName, message << "2value-1<null>", disposition);
        }
    }

    Y_UNIT_TEST_F(StreamingQueryUnderSecureScriptExecutions, TStreamingTestFixture) {
        auto& appConfig = SetupAppConfig();
        appConfig.MutableFeatureFlags()->SetEnableSecureScriptExecutions(false);
        auto& runtime = GetRuntime();
        const TVector<TString> admins = { BUILTIN_ACL_ROOT, "maintenance@" BUILTIN_ACL_DOMAIN };
        runtime.GetAppData().AdministrationAllowedSIDs = admins;

        const auto switchAccess = [&](bool allowed) {
            appConfig.MutableFeatureFlags()->SetEnableSecureScriptExecutions(!allowed);
            runtime.GetAppData().FeatureFlags.SetEnableSecureScriptExecutions(!allowed);
            runtime.Send(MakeKqpProxyID(runtime.GetNodeId()), runtime.AllocateEdgeActor(), new TEvFeatureFlags::TEvChanged());
            UpdateConfig(appConfig);
        };

        constexpr char inputTopicName[] = "streamingQueryUnderSecureScriptExecutionsInputTopic";
        constexpr char outputTopicName[] = "streamingQueryUnderSecureScriptExecutionsOutputTopic";
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName);

        constexpr char pqSourceName[] = "sourceName";
        CreatePqSource(pqSourceName);

        constexpr char queryName[] = "streamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                INSERT INTO `{pq_source}`.`{output_topic}`
                SELECT * FROM `{pq_source}`.`{input_topic}`
            END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName,
            "output_topic"_a = outputTopicName));

        switchAccess(/* allowed */ false);
        WriteTopicMessage(inputTopicName, R"({"key": "key1", "value": "value1"})");
        ReadTopicMessage(outputTopicName, R"({"key": "key1", "value": "value1"})");

        NOperation::TOperationClient rootClient(*GetInternalDriver(), TCommonClientSettings().AuthToken(BUILTIN_ACL_ROOT));
        {
            const auto result = rootClient.List<TScriptExecutionOperation>(10).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString());
            UNIT_ASSERT_VALUES_EQUAL(result.GetList().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(result.GetList()[0].Metadata().ExecStatus, EExecStatus::Running);
        }

        NOperation::TOperationClient testClient(*GetInternalDriver(), TCommonClientSettings().AuthToken("test@" BUILTIN_ACL_DOMAIN));
        {
            const auto result = testClient.List<TScriptExecutionOperation>(10).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString());
            UNIT_ASSERT_VALUES_EQUAL(result.GetList().size(), 0);
        }

        Sleep(TDuration::Seconds(1));   // wait for checkpoint commit

        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY `{query_name}` SET (
                RUN = FALSE
            ))", "query_name"_a = queryName));

        {
            const auto result = rootClient.List<TScriptExecutionOperation>(10).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString());
            UNIT_ASSERT_VALUES_EQUAL(result.GetList().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(result.GetList()[0].Metadata().ExecStatus, EExecStatus::Canceled);
        }

        {
            const auto result = testClient.List<TScriptExecutionOperation>(10).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString());
            UNIT_ASSERT_VALUES_EQUAL(result.GetList().size(), 0);
        }

        constexpr char reader[] = "reader@" BUILTIN_ACL_DOMAIN;
        for (const auto* path : { "/Root", "/Root/.metadata", "/Root/.metadata/streaming" }) {
            ExecQuery(fmt::format("GRANT ALL ON `{path}` TO `{sid}`", "path"_a = path, "sid"_a = reader));
        }

        auto readerClient = GetKikimrRunner()->GetQueryClient(TClientSettings().AuthToken(reader));
        const auto checkInheritedAccess = [&](bool allowed) {
            for (const auto* table : { "queries", "checkpoints/checkpoints_metadata" }) {
                const auto sql = fmt::format("SELECT COUNT(*) FROM `.metadata/streaming/{table}`", "table"_a = table);
                WaitFor(TEST_OPERATION_TIMEOUT, TString(sql), [&](TString& error) {
                    const auto result = readerClient.ExecuteQuery(sql, TTxControl::NoTx()).ExtractValueSync();
                    error = result.GetIssues().ToString();
                    return allowed ? result.IsSuccess() : result.GetStatus() == EStatus::SCHEME_ERROR && error.Contains("Cannot find table");
                });
            }
        };
        const auto checkAdminAccess = [&]() {
            const auto edge = runtime.AllocateEdgeActor();
            runtime.Send(
                NYql::NDq::MakeCheckpointStorageID(), edge, new NFq::TEvCheckpointStorage::TEvGetCheckpointsMetadataRequest("acl-test"));
            const auto response =
                runtime.GrabEdgeEvent<NFq::TEvCheckpointStorage::TEvGetCheckpointsMetadataResponse>(edge, TEST_OPERATION_TIMEOUT);
            UNIT_ASSERT(response);
            UNIT_ASSERT_C(!response->Get()->Issues, response->Get()->Issues.ToOneLineString());

            for (const auto& sid : admins) {
                auto client = GetKikimrRunner()->GetQueryClient(TClientSettings().AuthToken(sid));

                for (const auto* table : { "queries", "checkpoints/coordinators_sync", "checkpoints/checkpoints_metadata",
                         "checkpoints/checkpoints_graphs_description", "checkpoints/states" }) {
                    const auto sql =
                        fmt::format("SELECT COUNT(*) FROM `.metadata/streaming/{table}`; DELETE FROM `.metadata/streaming/{table}` WHERE FALSE",
                            "table"_a = table);
                    const auto result = client.ExecuteQuery(sql, TTxControl::BeginTx().CommitTx()).ExtractValueSync();
                    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
                }
            }
        };
        checkAdminAccess();
        checkInheritedAccess(/* allowed */ false);

        switchAccess(/* allowed */ true);
        checkInheritedAccess(/* allowed */ true);
        checkAdminAccess();
        ExecQuery("ALTER STREAMING QUERY streamingQuery SET (RUN = TRUE)");

        switchAccess(/* allowed */ false);
        switchAccess(/* allowed */ true);
        switchAccess(/* allowed */ false);
        const auto disposition = TInstant::Now();
        const std::string message = R"({"key": "key2", "value": "value2"})";
        WriteTopicMessage(inputTopicName, message);
        ReadTopicMessage(outputTopicName, message, disposition);
        ExecQuery("ALTER STREAMING QUERY streamingQuery SET (RUN = FALSE)");
        checkAdminAccess();
        checkInheritedAccess(/* allowed */ false);
        ExecQuery("DROP STREAMING QUERY streamingQuery");
    }

    Y_UNIT_TEST_F(OffsetsRecoveryAfterManualAndInternalRetry, TStreamingTestFixture) {
        ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");

        constexpr char inputTopicName[] = "offsetsRecoveryAfterManualAndInternalRetry,InputTopic";
        constexpr char outputTopicName[] = "offsetsRecoveryAfterManualAndInternalRetry,OutputTopic";
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName);

        constexpr char pqSourceName[] = "sourceName";
        CreatePqSource(pqSourceName);

        constexpr char consumerName[] = "test_consumer";
        constexpr char queryName[] = "streamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                INSERT INTO `{pq_source}`.`{output_topic}`
                SELECT * FROM `{pq_source}`.`{input_topic}` WITH (CONSUMER = "{consumer_name}")
            END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName,
            "output_topic"_a = outputTopicName, "consumer_name"_a = consumerName));

        WaitFor(TDuration::Seconds(10), "Wait query running", [&](TString& error) {
            const auto& result = ExecQuery("SELECT Status FROM `.sys/streaming_queries`");
            UNIT_ASSERT_VALUES_EQUAL(result.size(), 1);

            std::string status;
            CheckScriptResult(result[0], 1, 1, [&](TResultSetParser& resultSet) {
                status = resultSet.ColumnParser("Status").GetOptionalUtf8().value_or("");
            });

            error = TStringBuilder() << "Query status: " << status;
            return status == "RUNNING";
        });

        AlterTopic(inputTopicName, NYdb::NTopic::TAlterTopicSettings{}.AppendDropConsumers(consumerName));

        // Read-session invalidation and publication of query issues are asynchronous.
        WaitFor(TDuration::Seconds(30), "Wait for consumer removal to be reported", [&](TString& error) {
            const auto& issues = GetStreamingQueryIssues(queryName);
            error = TStringBuilder() << "Query issues: " << issues;
            return issues.contains("no read rule provided for consumer 'test_consumer'") ||
                   issues.contains("no consumer 'test_consumer' in topic");
        });

        ExecExternalQuery(fmt::format(R"(
            ALTER TOPIC `{input_topic}` ADD CONSUMER `{consumer_name}`;)", "input_topic"_a = inputTopicName, "consumer_name"_a = consumerName));

        WaitFor(TDuration::Seconds(10), "Wait fail", [&](TString& error) {
            const auto& result = ExecQuery("SELECT Status FROM `.sys/streaming_queries`");
            UNIT_ASSERT_VALUES_EQUAL(result.size(), 1);

            std::string status;
            CheckScriptResult(result[0], 1, 1, [&](TResultSetParser& resultSet) {
                status = *resultSet.ColumnParser("Status").GetOptionalUtf8();
            });

            error = TStringBuilder() << "Query status: " << status;
            return status == "RUNNING";
        });

        Sleep(TDuration::Seconds(1));
        WriteTopicMessage(inputTopicName, R"({"key": "key1", "value": "value1"})");
        ReadTopicMessage(outputTopicName, R"({"key": "key1", "value": "value1"})");
        Sleep(TDuration::Seconds(1));   // wait for checkpoint commit

        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY `{query_name}` SET (
                RUN = FALSE
            );)", "query_name"_a = queryName));

        const auto disposition = TInstant::Now();
        WriteTopicMessage(inputTopicName, R"({"key": "key2", "value": "value2"})");

        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY `{query_name}` SET (
                RUN = TRUE
            );)", "query_name"_a = queryName));

        ReadTopicMessage(outputTopicName, R"({"key": "key2", "value": "value2"})", disposition);
    }

    Y_UNIT_TEST_F(OffsetsAndStateRecoveryOnInternalRetry, TStreamingTestFixture) {
        QueryClientSettings = TClientSettings();

        // Join with S3 used for introducing temporary failure and force retry on specific key

        constexpr char sourceBucket[] = "test_streaming_query_recovery_on_internal_retry";
        constexpr char objectContent[] = R"(
{"fqdn": "host1.example.com", "payload": "P1"}
{"fqdn": "host2.example.com"                              })";
        constexpr char objectPath[] = "path/test_object.json";
        CreateBucketWithObject(sourceBucket, objectPath, objectContent);

        constexpr char inputTopicName[] = "internalRetryInputTopicName";
        constexpr char outputTopicName[] = "internalRetryOutputTopicName";
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName);

        constexpr char pqSourceName[] = "pqSourceName";
        constexpr char s3SourceName[] = "s3Source";
        CreatePqSource(pqSourceName);
        CreateS3Source(sourceBucket, s3SourceName);

        constexpr char queryName[] = "streamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                $s3_lookup = SELECT * FROM `{s3_source}`.`path/` WITH (
                    FORMAT = "json_each_row",
                    SCHEMA (
                        fqdn String NOT NULL,
                        payload String
                    )
                );

                -- Test that offsets are recovered
                $pq_source = SELECT * FROM `{pq_source}`.`{input_topic}` WITH (
                    FORMAT = "json_each_row",
                    SCHEMA (
                        time String NOT NULL,
                        event String,
                        host String
                    )
                );

                $joined = SELECT
                    Unwrap(l.payload) AS payload, -- Test failure here
                    p.*
                FROM $pq_source AS p
                LEFT JOIN $s3_lookup AS l
                ON (l.fqdn = p.host);

                -- Test that state also recovered
                $grouped = SELECT
                    event,
                    CAST(SOME(time) AS String) AS time,
                    SOME(payload) AS payload,
                    CAST(COUNT(*) AS String) AS count
                FROM $joined
                GROUP BY
                    HOP (CAST(time AS Timestamp), "PT1H", "PT1H", "PT0H"),
                    event;

                INSERT INTO `{pq_source}`.`{output_topic}`
                SELECT Unwrap(event || "-" || time || "-" || payload || "-" || count) FROM $grouped
            END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "s3_source"_a = s3SourceName, "input_topic"_a = inputTopicName,
            "output_topic"_a = outputTopicName));

        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));

        // Fill HOP state for key A
        WriteTopicMessages(inputTopicName, {
                                               R"({"time": "2025-08-24T00:00:00.000000Z", "event": "A", "host": "host1.example.com"})",
                                               R"({"time": "2025-08-25T00:00:00.000000Z", "event": "A", "host": "host1.example.com"})",
                                           });
        ReadTopicMessage(outputTopicName, "A-2025-08-24T00:00:00.000000Z-P1-1");

        Sleep(TDuration::Seconds(2));
        const auto readDisposition = TInstant::Now();

        // Keep the failure message in the open window so it is not dropped as late after recovery.
        WriteTopicMessage(inputTopicName, R"({"time": "2025-08-25T00:00:00.000000Z", "event": "B", "host": "host2.example.com"})");

        // Wait script execution retry
        WaitFor(TDuration::Seconds(10), "wait retry", [&](TString& error) {
            const auto& results = ExecQuery(R"(
                SELECT MAX(lease_generation) AS generation FROM `.metadata/script_executions`;
            )");
            UNIT_ASSERT_VALUES_EQUAL(results.size(), 1);

            std::optional<i64> generation;
            CheckScriptResult(results[0], 1, 1, [&](TResultSetParser& result) {
                generation = result.ColumnParser(0).GetOptionalInt64();
            });

            if (!generation || *generation < 2) {
                error = TStringBuilder() << "generation is: " << (generation ? ToString(*generation) : "null");
                return false;
            }

            return true;
        });

        // Resolve query failure
        UploadObject(sourceBucket, objectPath, R"(
{"fqdn": "host1.example.com", "payload": "P1"}
{"fqdn": "host2.example.com", "payload": "P2"             })");
        Sleep(TDuration::Seconds(2));

        // Both B messages must be counted after the failed message is replayed from the restored offset.
        WriteTopicMessage(inputTopicName, R"({"time": "2025-08-25T00:00:00.000000Z", "event": "B", "host": "host2.example.com"})");

        // Close the window and check both the restored HOP state for A and the replayed input for B.
        WriteTopicMessage(inputTopicName, R"({"time": "2025-08-26T00:00:00.000000Z", "event": "A", "host": "host1.example.com"})");
        ReadTopicMessages(
            outputTopicName, { "A-2025-08-25T00:00:00.000000Z-P1-1", "B-2025-08-25T00:00:00.000000Z-P2-2" }, readDisposition, /* sort */ true);
    }

    struct TTestInfo {
        TString InputTopicName;
        TString OutputTopicName;
        TString PqSourceName;
        TString QueryName;
        TString QueryText;
    };

    TTestInfo SetupCheckpointRecoveryTest(TStreamingTestFixture & self) {
        TTestInfo info = { .InputTopicName = TStringBuilder() << "inputTopicName" << self.Name_,
            .OutputTopicName = TStringBuilder() << "outputTopicName" << self.Name_,
            .PqSourceName = "pqSourceName",
            .QueryName = "streamingQuery" };
        info.QueryText = fmt::format(R"(
            -- Test that offsets are recovered
            $pq_source = SELECT * FROM `{pq_source}`.`{input_topic}` WITH (
                FORMAT = "json_each_row",
                SCHEMA (
                    time String NOT NULL,
                    event String
                )
            );

            -- Test that state also recovered
            $grouped = SELECT
                event,
                CAST(SOME(time) AS String) AS time,
                CAST(COUNT(*) AS String) AS count
            FROM $pq_source
            GROUP BY
                HOP (CAST(time AS Timestamp), "PT1H", "PT1H", "PT0H"),
                event;

            INSERT INTO `{pq_source}`.`{output_topic}`
            SELECT Unwrap(event || "-" || time || "-" || count) FROM $grouped)", "pq_source"_a = info.PqSourceName,
            "input_topic"_a = info.InputTopicName, "output_topic"_a = info.OutputTopicName);

        self.CreateTopic(info.InputTopicName);
        self.CreateTopic(info.OutputTopicName);
        self.CreatePqSource(info.PqSourceName);

        self.ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                {query_text}
            END DO;)", "query_name"_a = info.QueryName, "query_text"_a = info.QueryText));
        self.CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));

        return info;
    }

    Y_UNIT_TEST_F(OffsetsAndStateRecoveryOnManualRestart, TStreamingTestFixture) {
        const auto info = SetupCheckpointRecoveryTest(*this);
        Y_DEFER {
            DropTopic(info.InputTopicName);
            DropTopic(info.OutputTopicName);
        };

        WriteTopicMessages(info.InputTopicName,
            {
                R"({"time": "2025-08-24T00:00:00.000000Z", "event": "A"})", R"({"time": "2025-08-25T00:00:00.000000Z", "event": "A"})",
            });
        ReadTopicMessage(info.OutputTopicName, "A-2025-08-24T00:00:00.000000Z-1");
        Sleep(TDuration::Seconds(2));   // Wait for checkpoint

        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY `{query_name}` SET (
                RUN = FALSE
            );)", "query_name"_a = info.QueryName));
        CheckScriptExecutionsCount(1, 0);

        Sleep(TDuration::Seconds(1));
        WriteTopicMessage(info.InputTopicName, R"({"time": "2025-08-25T00:00:00.000000Z", "event": "B"})");
        const auto readDisposition = TInstant::Now();

        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY `{query_name}` SET (
                RUN = TRUE
            );)", "query_name"_a = info.QueryName));
        CheckScriptExecutionsCount(2, 1);
        Sleep(TDuration::Seconds(1));

        WriteTopicMessage(info.InputTopicName, R"({"time": "2025-08-26T00:00:00.000000Z", "event": "A"})");
        ReadTopicMessages(
            info.OutputTopicName, { "A-2025-08-25T00:00:00.000000Z-1", "B-2025-08-25T00:00:00.000000Z-1" }, readDisposition, /* sort */ true);
    }

    Y_UNIT_TEST_F(OffsetsRecoveryOnQueryTextChangeBasic, TStreamingTestFixture) {
        const auto info = SetupCheckpointRecoveryTest(*this);
        Y_DEFER {
            DropTopic(info.InputTopicName);
            DropTopic(info.OutputTopicName);
        };

        WriteTopicMessages(info.InputTopicName,
            {
                R"({"time": "2025-08-24T00:00:00.000000Z", "event": "A"})", R"({"time": "2025-08-25T00:00:00.000000Z", "event": "A"})",
            });
        ReadTopicMessage(info.OutputTopicName, "A-2025-08-24T00:00:00.000000Z-1");
        Sleep(TDuration::Seconds(2));   // Wait for checkpoint

        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY `{query_name}` SET (
                FORCE = TRUE,
                RUN = FALSE
            ) AS
            DO BEGIN
                /* some comment */
                {text}
            END DO;)", "query_name"_a = info.QueryName, "text"_a = info.QueryText));
        CheckScriptExecutionsCount(1, 0);

        Sleep(TDuration::Seconds(1));
        WriteTopicMessage(info.InputTopicName, R"({"time": "2025-08-25T00:00:00.000000Z", "event": "B"})");
        const auto readDisposition = TInstant::Now();

        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY `{query_name}` SET (
                RUN = TRUE
            );)", "query_name"_a = info.QueryName));
        CheckScriptExecutionsCount(2, 1);
        Sleep(TDuration::Seconds(1));

        WriteTopicMessage(info.InputTopicName, R"({"time": "2025-08-26T00:00:00.000000Z", "event": "A"})");
        ReadTopicMessage(info.OutputTopicName, "B-2025-08-25T00:00:00.000000Z-1", readDisposition);
    }

    Y_UNIT_TEST_F(OffsetsRecoveryOnQueryTextChangeCreateOrReplace, TStreamingTestFixture) {
        const auto info = SetupCheckpointRecoveryTest(*this);
        Y_DEFER {
            DropTopic(info.InputTopicName);
            DropTopic(info.OutputTopicName);
        };

        WriteTopicMessages(info.InputTopicName,
            {
                R"({"time": "2025-08-24T00:00:00.000000Z", "event": "A"})", R"({"time": "2025-08-25T00:00:00.000000Z", "event": "A"})",
            });
        ReadTopicMessage(info.OutputTopicName, "A-2025-08-24T00:00:00.000000Z-1");
        Sleep(TDuration::Seconds(2));   // Wait for checkpoint

        ExecQuery(fmt::format(R"(
            CREATE OR REPLACE STREAMING QUERY `{query_name}` WITH (
                RUN = FALSE
            ) AS
            DO BEGIN
                /* some comment */
                {text}
            END DO;)", "query_name"_a = info.QueryName, "text"_a = info.QueryText));
        CheckScriptExecutionsCount(1, 0);

        Sleep(TDuration::Seconds(1));
        WriteTopicMessage(info.InputTopicName, R"({"time": "2025-08-25T00:00:00.000000Z", "event": "B"})");
        const auto readDisposition = TInstant::Now();

        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY `{query_name}` SET (
                RUN = TRUE
            );)", "query_name"_a = info.QueryName));
        CheckScriptExecutionsCount(2, 1);
        Sleep(TDuration::Seconds(1));

        WriteTopicMessage(info.InputTopicName, R"({"time": "2025-08-26T00:00:00.000000Z", "event": "A"})");
        ReadTopicMessage(info.OutputTopicName, "B-2025-08-25T00:00:00.000000Z-1", readDisposition);
    }

    Y_UNIT_TEST_F(OffsetsRecoveryOnQueryTextChangeWithFail, TStreamingTestFixture) {
        const auto info = SetupCheckpointRecoveryTest(*this);
        Y_DEFER {
            DropTopic(info.InputTopicName);
            DropTopic(info.OutputTopicName);
        };

        WriteTopicMessages(info.InputTopicName,
            {
                R"({"time": "2025-08-24T00:00:00.000000Z", "event": "A"})", R"({"time": "2025-08-25T00:00:00.000000Z", "event": "A"})",
            });
        ReadTopicMessage(info.OutputTopicName, "A-2025-08-24T00:00:00.000000Z-1");
        Sleep(TDuration::Seconds(2));   // Wait for checkpoint

        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY `{query_name}` SET (
                FORCE = TRUE,
                RESOURCE_POOL = "unknown_pool"
            ) AS
            DO BEGIN
                /* some comment */
                {text}
            END DO;)", "query_name"_a = info.QueryName, "text"_a = info.QueryText), EStatus::NOT_FOUND,
            R"(Resource pool "unknown_pool" does not exist or you do not have permission to describe it.)");

        Sleep(TDuration::Seconds(1));
        WriteTopicMessage(info.InputTopicName, R"({"time": "2025-08-25T00:00:00.000000Z", "event": "B"})");
        const auto readDisposition = TInstant::Now();

        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY `{query_name}` SET (
                RESOURCE_POOL = "default"
            );)", "query_name"_a = info.QueryName));
        CheckScriptExecutionsCount(3, 1);
        Sleep(TDuration::Seconds(1));

        WriteTopicMessage(info.InputTopicName, R"({"time": "2025-08-26T00:00:00.000000Z", "event": "A"})");
        ReadTopicMessage(info.OutputTopicName, "B-2025-08-25T00:00:00.000000Z-1", readDisposition);
    }

    Y_UNIT_TEST_F(OffsetsAndStateRecoveryAfterQueryTextChange, TStreamingTestFixture) {
        const auto info = SetupCheckpointRecoveryTest(*this);
        Y_DEFER {
            DropTopic(info.InputTopicName);
            DropTopic(info.OutputTopicName);
        };

        WriteTopicMessages(info.InputTopicName,
            {
                R"({"time": "2025-08-24T00:00:00.000000Z", "event": "A"})", R"({"time": "2025-08-25T00:00:00.000000Z", "event": "A"})",
            });
        ReadTopicMessage(info.OutputTopicName, "A-2025-08-24T00:00:00.000000Z-1");
        Sleep(TDuration::Seconds(2));   // Wait for checkpoint

        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY `{query_name}` SET (
                FORCE = TRUE,
                RUN = FALSE
            ) AS
            DO BEGIN
                /* some comment */
                {text}
            END DO;)", "query_name"_a = info.QueryName, "text"_a = info.QueryText));
        CheckScriptExecutionsCount(1, 0);

        Sleep(TDuration::Seconds(1));
        WriteTopicMessage(info.InputTopicName, R"({"time": "2025-08-25T00:00:00.000000Z", "event": "B"})");
        auto readDisposition = TInstant::Now();

        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY `{query_name}` SET (
                RUN = TRUE
            );)", "query_name"_a = info.QueryName));
        CheckScriptExecutionsCount(2, 1);
        Sleep(TDuration::Seconds(1));   // wait for checkpoint commit

        WriteTopicMessage(info.InputTopicName, R"({"time": "2025-08-26T00:00:00.000000Z", "event": "A"})");
        ReadTopicMessage(info.OutputTopicName, "B-2025-08-25T00:00:00.000000Z-1", readDisposition);
        Sleep(TDuration::Seconds(1));   // wait for checkpoint commit

        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY `{query_name}` SET (
                RUN = FALSE
            );)", "query_name"_a = info.QueryName));
        CheckScriptExecutionsCount(2, 0);

        Sleep(TDuration::Seconds(1));
        WriteTopicMessage(info.InputTopicName, R"({"time": "2025-08-26T00:00:00.000000Z", "event": "B"})");
        readDisposition = TInstant::Now();

        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY `{query_name}` SET (
                RUN = TRUE
            );)", "query_name"_a = info.QueryName));
        CheckScriptExecutionsCount(3, 1);
        Sleep(TDuration::Seconds(1));

        WriteTopicMessage(info.InputTopicName, R"({"time": "2025-08-27T00:00:00.000000Z", "event": "A"})");
        ReadTopicMessages(
            info.OutputTopicName, { "A-2025-08-26T00:00:00.000000Z-1", "B-2025-08-26T00:00:00.000000Z-1" }, readDisposition, /* sort */ true);
    }

    Y_UNIT_TEST_F(CheckpointPropagationWithStreamLookupJoinHanging, TStreamingTestFixture) {
        {
            auto& setupAppConfig = SetupAppConfig();
            setupAppConfig.MutableTableServiceConfig()->SetEnableDqSourceStreamLookupJoin(true);
            setupAppConfig.MutableFeatureFlags()->SetEnableDqSourceStreamLookupJoinFullscan(true);
        }
        const auto connectorClient = SetupMockConnectorClient();

        const auto inputTopicName = MakeExternalName("sljInputTopicName");
        const auto outputTopicName = MakeExternalName("sljOutputTopicName");
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName);

        constexpr char pqSourceName[] = "pqSourceName";
        constexpr char ydbSourceName[] = "ydbSourceName";
        CreatePqSource(pqSourceName);
        CreateYdbSource(ydbSourceName);

        const auto ydbTable = MakeExternalName("lookup");
        ExecExternalQuery(fmt::format(R"(
            CREATE TABLE `{table}` (
                fqdn String,
                payload String,
                PRIMARY KEY (fqdn)
            ))", "table"_a = ydbTable));
        Y_DEFER {
            ExecExternalQuery(fmt::format(R"(
                DROP TABLE `{table}`;)", "table"_a = ydbTable));
        };

        {   // Prepare connector mock
            const std::vector<TColumn> columns = { { "fqdn", Ydb::Type::STRING }, { "payload", Ydb::Type::STRING } };
            SetupMockConnectorTableDescription(connectorClient,
                { .TableName = ydbTable, .Columns = columns, .DescribeCount = 2, .ListSplitsCount = 7, .ValidateListSplitsArgs = false });

            const std::vector<std::string> fqdnColumn = { "host1.example.com", "host2.example.com", "host3.example.com" };
            const std::vector<std::string> payloadColumn = std::vector<std::string>{ "P1", "P2", "P3" };
            SetupMockConnectorTableData(connectorClient,
                { .TableName = ydbTable, .Columns = columns, .NumberReadSplits = 6, .ValidateReadSplitsArgs = false, .ResultFactory = [&]() {
                     return MakeRecordBatch(MakeArray<arrow::BinaryBuilder>("fqdn", fqdnColumn, arrow::binary()),
                         MakeArray<arrow::BinaryBuilder>("payload", payloadColumn, arrow::binary()));
                 } });
        }

        constexpr char queryName[] = "streamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                $ydb_lookup = SELECT * FROM `{ydb_source}`.`{ydb_table}`;

                $pq_source = SELECT * FROM `{pq_source}`.`{input_topic}` WITH (
                    FORMAT = "json_each_row",
                    SCHEMA (
                        time Int32 NOT NULL,
                        event String,
                        host String
                    )
                );

                $joined = SELECT l.payload AS payload, p.* FROM $pq_source AS p
                LEFT JOIN /*+ streamlookup(TTL 1) */ ANY $ydb_lookup AS l
                ON (l.fqdn = p.host);

                INSERT INTO `{pq_source}`.`{output_topic}`
                SELECT Unwrap(event || "-" || payload) FROM $joined
            END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "ydb_source"_a = ydbSourceName, "ydb_table"_a = ydbTable,
            "input_topic"_a = inputTopicName, "output_topic"_a = outputTopicName));
        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));

        WriteTopicMessage(inputTopicName, R"({"time": 0, "event": "A", "host": "host1.example.com"})");
        ReadTopicMessage(outputTopicName, "A-P1");
        Sleep(TDuration::Seconds(2));   // Wait for checkpoint

        connectorClient->LockReading();
        WriteTopicMessage(inputTopicName, R"({"time": 1, "event": "B", "host": "host3.example.com"})");
        Sleep(TDuration::Seconds(2));   // wait for checkpoint commit
        const auto readDisposition = TInstant::Now();

        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY `{query_name}` SET (
                RUN = FALSE
            );)", "query_name"_a = queryName));
        CheckScriptExecutionsCount(1, 0);

        connectorClient->UnlockReading();

        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY `{query_name}` SET (
                RUN = TRUE
            );)", "query_name"_a = queryName));
        CheckScriptExecutionsCount(2, 1);

        ReadTopicMessage(outputTopicName, "B-P3", readDisposition);
    }

    Y_UNIT_TEST_F(CheckpointPropagationWithS3Insert, TStreamingTestFixture) {
        constexpr char inputTopicName[] = "s3InsertCheckpointsInputTopicName";
        constexpr char pqSourceName[] = "pqSourceName";
        CreateScopedTopic(inputTopicName);
        CreatePqSource(pqSourceName);

        constexpr char sourceBucket[] = "test_bucket_streaming_query_s3_insert_checkpoint_propagation";
        constexpr char s3SinkName[] = "sinkName";
        CreateBucket(sourceBucket);
        CreateS3Source(sourceBucket, s3SinkName);

        constexpr char queryName[] = "streamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                INSERT INTO `{s3_sink}`.`test/` WITH (
                    FORMAT = raw
                ) SELECT * FROM `{pq_source}`.`{input_topic}`
            END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "s3_sink"_a = s3SinkName, "input_topic"_a = inputTopicName));
        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));

        WriteTopicMessage(inputTopicName, "data-1");
        Sleep(TDuration::Seconds(2));   // wait for checkpoint commit
        UNIT_ASSERT_VALUES_EQUAL(GetAllObjects(sourceBucket), "data-1");

        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY `{query_name}` SET (
                RUN = FALSE
            );)", "query_name"_a = queryName));
        CheckScriptExecutionsCount(1, 0);

        WriteTopicMessage(inputTopicName, "data-2");

        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY `{query_name}` SET (
                RUN = TRUE
            );)", "query_name"_a = queryName));
        CheckScriptExecutionsCount(2, 1);

        Sleep(TDuration::Seconds(2));
        if (const auto& s3Data = GetAllObjects(sourceBucket); !IsIn({ "data-1data-2", "data-2data-1" }, s3Data)) {
            UNIT_FAIL("Unexpected S3 data: " << s3Data);
        }
    }

    void CheckTableRows(TStreamingTestFixture & self, const TResultSet& result, const std::map<std::string, std::string>& rows) {
        auto it = rows.begin();
        self.CheckScriptResult(result, 2, rows.size(), [&](TResultSetParser& parser) {
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("Key").GetString(), it->first);
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("Value").GetString(), it->second);
            ++it;
        });
    }

    void CheckTable(TStreamingTestFixture & self, const std::string& tableName, const std::map<std::string, std::string>& rows) {
        const auto results = self.ExecQuery(fmt::format("SELECT * FROM `{table}` ORDER BY Key", "table"_a = tableName));
        UNIT_ASSERT_VALUES_EQUAL(results.size(), 1);
        CheckTableRows(self, results[0], rows);
    }

    Y_UNIT_TEST_F(WritingInLocalYdbTablesWithCheckpoints, TStreamingTestFixture) {
        constexpr char pqSourceName[] = "pqSource";
        CreatePqSource(pqSourceName);

        for (const bool rowTables : { true, false }) {
            const auto inputTopicName = TStringBuilder() << "writingInLocalYdbInputTopicName" << rowTables;
            CreateScopedTopic(inputTopicName);

            const auto ydbTable = TStringBuilder() << "tableSink" << rowTables;
            ExecQuery(fmt::format(R"(
                CREATE TABLE `{table}` (
                    Key String NOT NULL,
                    Value String NOT NULL,
                    PRIMARY KEY (Key)
                ) {settings})", "table"_a = ydbTable, "settings"_a = rowTables ? "" : "WITH (STORE = COLUMN)"));

            const auto queryName = TStringBuilder() << "streamingQuery" << rowTables;
            ExecQuery(fmt::format(R"(
                CREATE STREAMING QUERY `{query_name}` AS
                DO BEGIN
                    UPSERT INTO `{ydb_table}`
                    SELECT * FROM `{pq_source}`.`{input_topic}` WITH (
                        FORMAT = json_each_row,
                        SCHEMA (
                            Key String NOT NULL,
                            Value String NOT NULL
                        )
                    )
                END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName,
                "ydb_table"_a = ydbTable));

            CheckScriptExecutionsCount(1, 1);
            Sleep(TDuration::Seconds(1));

            WriteTopicMessage(inputTopicName, R"({"Key": "message1", "Value": "value1"})");
            Sleep(TDuration::Seconds(1));   // wait for checkpoit commit
            CheckTable(*this, ydbTable, { { "message1", "value1" } });

            ExecQuery(fmt::format(R"(
                ALTER STREAMING QUERY `{query_name}` SET (
                    RUN = FALSE
                );)", "query_name"_a = queryName));
            CheckScriptExecutionsCount(1, 0);
            CheckTable(*this, ydbTable, { { "message1", "value1" } });

            Sleep(TDuration::Seconds(1));
            WriteTopicMessage(inputTopicName, R"({"Key": "message2", "Value": "value2"})");

            ExecQuery(fmt::format(R"(
                ALTER STREAMING QUERY `{query_name}` SET (
                    RUN = TRUE
                );)", "query_name"_a = queryName));
            CheckScriptExecutionsCount(2, 1);
            Sleep(TDuration::Seconds(1));

            WriteTopicMessage(inputTopicName, R"({"Key": "message1", "Value": "value3"})");
            Sleep(TDuration::Seconds(1));
            CheckTable(*this, ydbTable, { { "message1", "value3" }, { "message2", "value2" } });

            ExecQuery(fmt::format("DROP STREAMING QUERY `{query_name}`", "query_name"_a = queryName));
            CheckScriptExecutionsCount(0, 0);
        }
    }

    Y_UNIT_TEST_F(WritingInLocalYdbTablesWithLimit, TStreamingTestFixture) {
        constexpr char pqSourceName[] = "pqSource";
        CreatePqSource(pqSourceName);

        for (const bool rowTables : { true, false }) {
            const auto inputTopicName = TStringBuilder() << "writingInLocalYdbWithLimitInputTopicName" << rowTables;
            CreateScopedTopic(inputTopicName);

            const auto ydbTable = TStringBuilder() << "tableSink" << rowTables;
            ExecQuery(fmt::format(R"(
                CREATE TABLE `{table}` (
                    Key String NOT NULL,
                    Value String NOT NULL,
                    PRIMARY KEY (Key)
                ) {settings})", "table"_a = ydbTable, "settings"_a = rowTables ? "" : "WITH (STORE = COLUMN)"));

            const auto queryName = TStringBuilder() << "streamingQuery" << rowTables;
            ExecQuery(fmt::format(R"(
                CREATE STREAMING QUERY `{query_name}` AS
                DO BEGIN
                    PRAGMA ydb.OptValidateStreamingCheckpoints = "FALSE";
                    UPSERT INTO `{ydb_table}`
                    SELECT * FROM `{pq_source}`.`{input_topic}` WITH (
                        FORMAT = json_each_row,
                        SCHEMA (
                            Key String NOT NULL,
                            Value String NOT NULL
                        )
                    ) LIMIT 1
                END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName,
                "ydb_table"_a = ydbTable));

            CheckScriptExecutionsCount(1, 1);
            Sleep(TDuration::Seconds(1));

            WriteTopicMessage(inputTopicName, R"({"Key": "message1", "Value": "value1"})");
            Sleep(TDuration::Seconds(1));
            CheckTable(*this, ydbTable, { { "message1", "value1" } });

            Sleep(TDuration::Seconds(1));
            CheckScriptExecutionsCount(1, 0);

            ExecQuery(fmt::format("DROP STREAMING QUERY `{query_name}`", "query_name"_a = queryName));
            CheckScriptExecutionsCount(0, 0);
        }
    }

    Y_UNIT_TEST_F(WritingInLocalYdbTablesWithProjection, TStreamingTestFixture) {
        constexpr char pqSourceName[] = "pqSource";
        CreatePqSource(pqSourceName);

        for (const bool rowTables : { true, false }) {
            const auto inputTopicName = TStringBuilder() << "writingInLocalYdbWithLimitInputTopicName" << rowTables;
            CreateScopedTopic(inputTopicName);

            const auto ydbTable = TStringBuilder() << "tableSink" << rowTables;
            ExecQuery(fmt::format(R"(
                CREATE TABLE `{table}` (
                    Key String NOT NULL,
                    Value String NOT NULL,
                    PRIMARY KEY (Key)
                ) {settings})", "table"_a = ydbTable, "settings"_a = rowTables ? "" : "WITH (STORE = COLUMN)"));

            const auto queryName = TStringBuilder() << "streamingQuery" << rowTables;
            ExecQuery(fmt::format(R"(
                CREATE STREAMING QUERY `{query_name}` AS
                DO BEGIN
                    PRAGMA ydb.OptValidateStreamingCheckpoints = "FALSE";
                    UPSERT INTO `{ydb_table}`
                    SELECT (Key || "x") AS Key, Value FROM `{pq_source}`.`{input_topic}` WITH (
                        FORMAT = json_each_row,
                        SCHEMA (
                            Key String NOT NULL,
                            Value String NOT NULL
                        )
                    ) LIMIT 1
                END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName,
                "ydb_table"_a = ydbTable));

            CheckScriptExecutionsCount(1, 1);
            Sleep(TDuration::Seconds(1));

            WriteTopicMessage(inputTopicName, R"({"Key": "message1", "Value": "value1"})");
            Sleep(TDuration::Seconds(1));
            CheckTable(*this, ydbTable, { { "message1x", "value1" } });

            Sleep(TDuration::Seconds(1));
            CheckScriptExecutionsCount(1, 0);

            ExecQuery(fmt::format("DROP STREAMING QUERY `{query_name}`", "query_name"_a = queryName));
            CheckScriptExecutionsCount(0, 0);
        }
    }

    Y_UNIT_TEST_F(DropStreamingQueryUnderLoad, TStreamingTestFixture) {
        LogSettings.Freeze = true;
        SetupAppConfig().MutableQueryServiceConfig()->SetProgressStatsPeriodMs(1);

        constexpr char inputTopicName[] = "inputTopic";
        constexpr char outputTopicName[] = "outputTopic";
        constexpr char pqSourceName[] = "pqSource";
        ExecQuery(fmt::format(R"(
            CREATE TOPIC `{input_topic}` WITH (
                min_active_partitions = 100,
                partition_count_limit = 100
            );
            CREATE TOPIC `{output_topic}` WITH (
                min_active_partitions = 100,
                partition_count_limit = 100
            );
            CREATE EXTERNAL DATA SOURCE `{pq_source}` WITH (
                SOURCE_TYPE = "Ydb",
                LOCATION = "{pq_location}",
                DATABASE_NAME = "{pq_database_name}",
                AUTH_METHOD = "NONE"
            );)", "input_topic"_a = inputTopicName, "output_topic"_a = outputTopicName, "pq_source"_a = pqSourceName,
            "pq_location"_a = GetKikimrRunner()->GetEndpoint(), "pq_database_name"_a = "/Root"));

        const auto queryName = "streamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                PRAGMA ydb.MaxTasksPerStage = "100";
                PRAGMA ydb.OverridePlanner = @@ [
                    {{ "tx": 0, "stage": 0, "tasks": 100 }}
                ] @@;
                INSERT INTO `{pq_source}`.`{output_topic}`
                SELECT * FROM `{pq_source}`.`{input_topic}`
            END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName,
            "output_topic"_a = outputTopicName));

        auto promise = NThreading::NewPromise();
        Y_DEFER {
            promise.SetValue();
        };

        for (ui32 i = 0; i < 10; ++i) {
            GetRuntime().Register(new TTestTopicLoader(GetKikimrRunner()->GetEndpoint(), "/Root", inputTopicName, promise.GetFuture()));
        }

        Sleep(TDuration::Seconds(2));
        CheckScriptExecutionsCount(1, 1);

        ExecQuery(fmt::format(R"(
            DROP STREAMING QUERY `{query_name}`;)", "query_name"_a = queryName));

        CheckScriptExecutionsCount(0, 0);
    }

    Y_UNIT_TEST_F(CreateStreamingQueryUnderTimeout, TStreamingWithSchemaSecretsTestFixture) {
        // CREATE uses the ordinary query timeout. Give it time to start the stream under sanitizers,
        // then check that the stream outlives both defaults.
        constexpr ui32 timeoutSeconds = NSan::PlainOrUnderSanitizer(3u, 15u);
        constexpr auto observationPeriod = TDuration::Seconds(timeoutSeconds + 2);
        auto& config = *SetupAppConfig().MutableQueryServiceConfig();
        config.SetQueryTimeoutDefaultSeconds(timeoutSeconds);
        config.SetScriptOperationTimeoutDefaultSeconds(timeoutSeconds);

        constexpr char inputTopicName[] = "createStreamingQueryUnderTimeoutInputTopic";
        constexpr char outputTopicName[] = "createStreamingQueryUnderTimeoutOutputTopic";
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName);

        constexpr char pqSourceName[] = "sourceName";
        CreatePqSource(pqSourceName);

        constexpr char queryName[] = "streamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                INSERT INTO `{pq_source}`.`{output_topic}`
                SELECT * FROM `{pq_source}`.`{input_topic}`
            END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName,
            "output_topic"_a = outputTopicName));
        CheckScriptExecutionsCount(1, 1);
        Sleep(observationPeriod);

        WriteTopicMessage(inputTopicName, "data1");
        ReadTopicMessage(outputTopicName, "data1");
        Sleep(observationPeriod);

        ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");
        const auto& result = ExecQuery("SELECT RetryCount FROM `.sys/streaming_queries`");
        UNIT_ASSERT_VALUES_EQUAL(result.size(), 1);
        CheckScriptResult(result[0], 1, 1, [&](TResultSetParser& resultSet) {
            UNIT_ASSERT_VALUES_EQUAL(*resultSet.ColumnParser("RetryCount").GetOptionalUint64(), 0);
        });
    }

    Y_UNIT_TEST_F(StreamingQueryDispositionDisabled, TStreamingWithSchemaSecretsTestFixture) {
        SetupAppConfig().MutableFeatureFlags()->SetEnableStreamingQueryDisposition(false);

        constexpr char inputTopicName[] = "createStreamingQueryDispositionDisabledInputTopic";
        constexpr char outputTopicName[] = "createStreamingQueryDispositionDisabledOutputTopic";
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName);

        constexpr char pqSourceName[] = "sourceName";
        CreatePqSource(pqSourceName);

        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `my_query` WITH (
                STREAMING_DISPOSITION = OLDEST
            ) AS
            DO BEGIN
                INSERT INTO `{pq_source}`.`{output_topic}`
                SELECT * FROM `{pq_source}`.`{input_topic}`
            END DO;)", "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName, "output_topic"_a = outputTopicName),
            EStatus::GENERIC_ERROR, "Streaming query disposition is disabled. Please contact your system administrator to enable it");
    }

    class TConsumerRewindFixture: public TStreamingWithSchemaSecretsTestFixture {
    public:
        const TString InputTopic = MakeExternalName("rewindInput");
        const TString OutputTopic = MakeExternalName("rewindOutput");

        void DropTopics() {
            DropTopic(InputTopic);
            DropTopic(OutputTopic);
        }

        void InitConsumerRewind(bool sharedReading, bool enableReadFrom = true, bool enableConsumerHint = true) {
            UsesSharedReading = sharedReading;
            auto* featureFlags = SetupAppConfig().MutableFeatureFlags();
            featureFlags->SetEnableStreamingQueryDisposition(true);
            featureFlags->SetEnableStreamingQueryReadFrom(enableReadFrom);
            featureFlags->SetEnableStreamingQueryConsumerHint(enableConsumerHint);
            featureFlags->SetEnableSharedReadingInStreamingQueries(true);
            ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");
            CreateTopic(InputTopic);
            CreateTopic(OutputTopic);
            ExecQuery(fmt::format(R"(
                CREATE EXTERNAL DATA SOURCE rewindSource WITH (
                    SOURCE_TYPE = "Ydb",
                    LOCATION = "{endpoint}",
                    DATABASE_NAME = "{database}",
                    AUTH_METHOD = "NONE",
                    SHARED_READING = "{shared_reading}"
                );)", "endpoint"_a = YDB_ENDPOINT, "database"_a = YDB_DATABASE, "shared_reading"_a = sharedReading ? "true" : "false"));
        }

        std::vector<NTopic::TPartitionInfo> GetConsumerPartitions(const std::string& consumer = "test_consumer") {
            const auto result = GetTopicClient()
                                    ->DescribeConsumer(InputTopic, consumer, NYdb::NTopic::TDescribeConsumerSettings().IncludeStats(true))
                                    .GetValue(TEST_OPERATION_TIMEOUT);
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            return result.GetConsumerDescription().GetPartitions();
        }

        NYdb::NTopic::TPartitionConsumerStats GetConsumerStats(const std::string& consumer = "test_consumer") {
            const auto partitions = GetConsumerPartitions(consumer);
            UNIT_ASSERT_VALUES_EQUAL(partitions.size(), 1);
            UNIT_ASSERT(partitions.front().GetPartitionConsumerStats());
            return *partitions.front().GetPartitionConsumerStats();
        }

        void CommitConsumer(ui64 offset, ui64 partition = 0, const std::string& consumer = "test_consumer") {
            const auto result = GetTopicClient()->CommitOffset(InputTopic, partition, consumer, offset).GetValue(TEST_OPERATION_TIMEOUT);
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        void WaitConsumerOffset(ui64 offset) {
            WaitFor(TDuration::Seconds(30), "consumer committed offset", [&](TString& error) {
                const auto committed = GetConsumerStats().GetCommittedOffset();
                error = TStringBuilder() << "Committed offset: " << committed << ", expected: " << offset;
                return committed == offset;
            });
        }

        void WaitConsumerSession(bool running) {
            WaitFor(TDuration::Seconds(30), "consumer read session", [&](TString& error) {
                const auto partitions = GetConsumerPartitions();
                UNIT_ASSERT(!partitions.empty());

                for (const auto& partition : partitions) {
                    UNIT_ASSERT(partition.GetPartitionConsumerStats());
                    const auto session = partition.GetPartitionConsumerStats()->GetReadSessionId();
                    const bool active = !session.empty();
                    if (active != running) {
                        error = TStringBuilder() << "Partition " << partition.GetPartitionId() << ", read session: " << session
                                                 << ", expected running: " << running;
                        return false;
                    }
                }

                return true;
            });
        }

        void WaitForBothConsumerSessions() {
            WaitFor(TDuration::Seconds(30), "Both consumers have active read sessions", [&]() {
                return !GetConsumerStats().GetReadSessionId().empty() && !GetConsumerStats("second_consumer").GetReadSessionId().empty();
            });
        }

        void CheckReadingMode(bool sharedReading) {
            WaitConsumerSession(true);
            const auto counters = GetCounters()->GetSubgroup("subsystem", "row_dispatcher")->GetSubgroup("format", "raw");
            const auto filters = counters->FindCounter("ActiveFilters");
            UNIT_ASSERT_VALUES_EQUAL(bool(filters && filters->Val()), sharedReading);
        }

        void CreateConsumerQueryWithSettings(const std::string& settings) {
            ExecQuery(fmt::format(R"(
                CREATE STREAMING QUERY rewindQuery WITH ({settings}) AS DO BEGIN
                    INSERT INTO rewindSource.`{output_topic}`
                    SELECT Data FROM rewindSource.`{input_topic}` WITH (CONSUMER = "test_consumer");
                END DO;)", "settings"_a = settings, "input_topic"_a = InputTopic, "output_topic"_a = OutputTopic));
        }

        void CreateConsumerQuery(const std::string& disposition) {
            CreateConsumerQueryWithSettings("STREAMING_DISPOSITION = " + disposition);
        }

        void StopConsumerQuery() {
            ExecQuery("ALTER STREAMING QUERY rewindQuery SET (RUN = FALSE);");
            WaitConsumerSession(false);
        }

        void CheckpointAndStopConsumerQuery(ui64 committedOffset) {
            WaitConsumerCheckpoint();
            if (!UsesSharedReading) {
                WaitConsumerOffset(committedOffset);
            }
            StopConsumerQuery();
            if (UsesSharedReading) {
                // RD persists offsets in checkpoints, but does not commit its
                // topic consumer. Model an external commit after closing the session.
                CommitConsumer(committedOffset);
            }
            WaitConsumerOffset(committedOffset);
        }

        void ResumeConsumerQuery(const std::string& disposition = {}) {
            ExecQuery(fmt::format("ALTER STREAMING QUERY rewindQuery SET (RUN = TRUE{disposition});",
                "disposition"_a = disposition.empty() ? "" : ", STREAMING_DISPOSITION = " + disposition));
        }

        void WaitConsumerCheckpoint() {
            const auto checkpointId = GetStreamingQueryCheckpointId("rewindQuery");
            // The first completed checkpoint may have started before the last output.
            WaitCheckpointUpdate(checkpointId);
            WaitCheckpointUpdate(checkpointId);
        }

    private:
        bool UsesSharedReading = false;
    };

    Y_UNIT_TEST_TWIN_F(StreamingQueryConsumerHint, SharedReading, TConsumerRewindFixture) {
        InitConsumerRewind(SharedReading);
        Y_DEFER {
            DropTopics();
        };

        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY rewindQuery AS DO BEGIN
                INSERT INTO rewindSource.`{output_topic}`
                SELECT Data FROM rewindSource.`{input_topic}` WITH (CONSUMER = "test_consumer");
            END DO;)", "input_topic"_a = InputTopic, "output_topic"_a = OutputTopic));
        CheckReadingMode(SharedReading);
        WriteTopicMessage(InputTopic, "live");
        ReadTopicMessages(OutputTopic, { "live" });
        StopConsumerQuery();
    }

    Y_UNIT_TEST_F(StreamingQueryConsumerPragmaCompatibility, TConsumerRewindFixture) {
        InitConsumerRewind(true);
        Y_DEFER {
            DropTopics();
        };
        ExecExternalQuery(fmt::format("ALTER TOPIC `{}` ADD CONSUMER second_consumer;", InputTopic));

        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY rewindQuery AS DO BEGIN
                PRAGMA pq.Consumer = "test_consumer";
                INSERT INTO rewindSource.`{output_topic}`
                SELECT Data || "_default" AS Data FROM rewindSource.`{input_topic}`
                UNION ALL
                SELECT Data || "_override" AS Data FROM rewindSource.`{input_topic}` WITH (CONSUMER = "second_consumer");
            END DO;)", "input_topic"_a = InputTopic, "output_topic"_a = OutputTopic));
        WaitForBothConsumerSessions();
        WriteTopicMessage(InputTopic, "live");
        ReadTopicMessages(OutputTopic, { "live_default", "live_override" }, TInstant::Zero(), /* sort */ true);
        StopConsumerQuery();
    }

    Y_UNIT_TEST_F(StreamingQueryConsumerHintSeparateSessions, TConsumerRewindFixture) {
        InitConsumerRewind(true);
        Y_DEFER {
            DropTopics();
        };
        ExecExternalQuery(fmt::format("ALTER TOPIC `{}` ADD CONSUMER second_consumer;", InputTopic));
        CreateConsumerQuery("FRESH");
        CheckReadingMode(true);

        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY secondQuery AS DO BEGIN
                INSERT INTO rewindSource.`{output_topic}`
                SELECT Data FROM rewindSource.`{input_topic}` WITH (CONSUMER = "second_consumer");
            END DO;)", "input_topic"_a = InputTopic, "output_topic"_a = OutputTopic));
        WaitForBothConsumerSessions();
        WriteTopicMessage(InputTopic, "live");
        ReadTopicMessages(OutputTopic, { "live", "live" });
        ExecQuery("ALTER STREAMING QUERY secondQuery SET (RUN = FALSE);");
        StopConsumerQuery();
    }

    Y_UNIT_TEST_TWIN_F(StreamingQueryConsumerHintUnionAll, SecondConsumerExists, TConsumerRewindFixture) {
        InitConsumerRewind(false);
        Y_DEFER {
            DropTopics();
        };
        if constexpr (SecondConsumerExists) {
            ExecExternalQuery(fmt::format("ALTER TOPIC `{}` ADD CONSUMER second_consumer;", InputTopic));
        }

        const auto query = fmt::format(R"(
            CREATE STREAMING QUERY rewindQuery AS DO BEGIN
                INSERT INTO rewindSource.`{output_topic}`
                SELECT Data || "_first" AS Data FROM rewindSource.`{input_topic}` WITH (CONSUMER = "test_consumer")
                UNION ALL
                SELECT Data || "_second" AS Data FROM rewindSource.`{input_topic}` WITH (CONSUMER = "second_consumer");
            END DO;)", "input_topic"_a = InputTopic, "output_topic"_a = OutputTopic);

        if constexpr (SecondConsumerExists) {
            ExecQuery(query);
            WaitForBothConsumerSessions();
            const auto disposition = TInstant::Now();
            WriteTopicMessage(InputTopic, "live");
            ReadTopicMessages(OutputTopic, { "live_first", "live_second" }, disposition, /* sort */ true);
            StopConsumerQuery();
        } else {
            ExecQuery(query, EStatus::GENERIC_ERROR, "Consumer `second_consumer` does not exist in topic");
        }
    }

    Y_UNIT_TEST_F(StreamingQueryConsumerHintValidation, TConsumerRewindFixture) {
        InitConsumerRewind(false);
        Y_DEFER {
            DropTopics();
        };

        const auto checkError = [&](const std::string& consumer, const std::string& issue) {
            ExecQuery(fmt::format(R"(
                CREATE STREAMING QUERY rewindQuery AS DO BEGIN
                    INSERT INTO rewindSource.`{output_topic}`
                    SELECT Data FROM rewindSource.`{input_topic}` WITH (CONSUMER = "{consumer}");
                END DO;)", "input_topic"_a = InputTopic, "output_topic"_a = OutputTopic, "consumer"_a = consumer), EStatus::GENERIC_ERROR,
                issue);
        };
        checkError("", "CONSUMER must not be empty");
        checkError("missing", "Consumer `missing` does not exist in topic");
    }

    Y_UNIT_TEST_F(TopicSelectConsumerHint, TConsumerRewindFixture) {
        InitConsumerRewind(false, /* enableReadFrom */ false);
        Y_DEFER {
            DropTopics();
        };

        WriteTopicMessage(InputTopic, "first");
        WriteTopicMessage(InputTopic, "second");
        CommitConsumer(1);
        WaitConsumerOffset(1);
        const auto results = ExecQuery(fmt::format(R"(SELECT Data FROM rewindSource.`{}` WITH (CONSUMER = "test_consumer"))", InputTopic));
        UNIT_ASSERT_VALUES_EQUAL(results.size(), 1);
        CheckScriptResult(results.front(), 1, 1, [](TResultSetParser& result) {
            UNIT_ASSERT_VALUES_EQUAL(result.ColumnParser("Data").GetString(), "second");
        });
    }

    Y_UNIT_TEST_F(StreamingQueryConsumerHintDisabled, TConsumerRewindFixture) {
        InitConsumerRewind(false, /* enableReadFrom */ true, /* enableConsumerHint */ false);
        Y_DEFER {
            DropTopics();
        };

        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY rewindQuery AS DO BEGIN
                INSERT INTO rewindSource.`{output_topic}`
                SELECT Data FROM rewindSource.`{input_topic}` WITH (CONSUMER = "test_consumer");
            END DO;)", "input_topic"_a = InputTopic, "output_topic"_a = OutputTopic), EStatus::GENERIC_ERROR, "CONSUMER hint is not supported");
        ExecQuery(fmt::format(R"(SELECT Data FROM rewindSource.`{}` WITH (CONSUMER = "test_consumer"))", InputTopic), EStatus::GENERIC_ERROR,
            "CONSUMER hint is not supported");
    }

    Y_UNIT_TEST_F(TopicSelectConsumerReadGroups, TConsumerRewindFixture) {
        InitConsumerRewind(/* sharedReading */ true, /* enableReadFrom */ true, /* enableConsumerHint */ true);
        Y_DEFER {
            DropTopics();
        };
        ExecExternalQuery(fmt::format("ALTER TOPIC `{}` ADD CONSUMER second_consumer;", InputTopic));

        const auto query = fmt::format(R"(
            PRAGMA pq.Consumer = "test_consumer";
            SELECT Data FROM rewindSource.`{input_topic}` WITH (STREAMING = "TRUE")
            UNION ALL
            SELECT Data FROM rewindSource.`{input_topic}` WITH (STREAMING = "TRUE", CONSUMER = "second_consumer");
        )", "input_topic"_a = InputTopic);
        const auto result =
            GetQueryClient()->ExecuteQuery(query, TTxControl::NoTx(), TExecuteQuerySettings().ExecMode(EExecMode::Explain)).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        const auto& stats = result.GetStats();
        UNIT_ASSERT(stats);
        const auto& ast = stats->GetAst();
        UNIT_ASSERT(ast);
        UNIT_ASSERT_STRING_CONTAINS(*ast, R"("ReadGroup" '"test_consumer")");
        UNIT_ASSERT_STRING_CONTAINS(*ast, R"("ReadGroup" '"second_consumer")");
    }

    Y_UNIT_TEST_TWIN_F(StreamingQueryConsumerRewindDisabled, SharedReading, TConsumerRewindFixture) {
        InitConsumerRewind(SharedReading, /* enableReadFrom */ false);
        Y_DEFER {
            DropTopics();
        };
        WriteTopicMessage(InputTopic, "committed");
        CommitConsumer(1);

        CreateConsumerQuery("OLDEST");
        CheckReadingMode(SharedReading);
        UNIT_ASSERT_VALUES_EQUAL(GetConsumerStats().GetCommittedOffset(), 1);
        WriteTopicMessage(InputTopic, "live");
        ReadTopicMessages(OutputTopic, { "live" });
        StopConsumerQuery();
        EnsureTopicEndOffset(OutputTopic, 1);
    }

    Y_UNIT_TEST_TWIN_F(StreamingQueryConsumerRewindDispositions, SharedReading, TConsumerRewindFixture) {
        InitConsumerRewind(SharedReading);
        Y_DEFER {
            DropTopics();
        };
        WriteTopicMessage(InputTopic, "old");
        Sleep(TDuration::Seconds(1));
        const auto fromTime = TInstant::Now();
        Sleep(TDuration::Seconds(1));
        WriteTopicMessage(InputTopic, "recent");

        CreateConsumerQuery("OLDEST");
        CheckReadingMode(SharedReading);
        std::vector<std::string> expected = { "old", "recent" };
        ReadTopicMessages(OutputTopic, expected);

        const std::vector<std::pair<std::string, std::vector<std::string>>> replays = {
            { "OLDEST", { "old", "recent" } },
            { fmt::format("(FROM_TIME = \"{}\")", fromTime.ToString()), { "recent" } },
            { "(TIME_AGO = \"PT1H\")", { "old", "recent" } },
        };
        for (const auto& [disposition, replay] : replays) {
            // Replay actual payloads after both a completed checkpoint and a
            // consumer commit. RD uses the external commit in the helper.
            CheckpointAndStopConsumerQuery(2);
            ResumeConsumerQuery(disposition);
            CheckReadingMode(SharedReading);
            expected.insert(expected.end(), replay.begin(), replay.end());
            ReadTopicMessages(OutputTopic, expected);
            EnsureTopicEndOffset(OutputTopic, expected.size());
        }
        CheckpointAndStopConsumerQuery(2);

        WriteTopicMessage(InputTopic, "skip-on-fresh");
        ResumeConsumerQuery("FRESH");
        CheckReadingMode(SharedReading);
        UNIT_ASSERT_VALUES_EQUAL(GetConsumerStats().GetCommittedOffset(), 2);
        WriteTopicMessage(InputTopic, "live");
        expected.push_back("live");
        ReadTopicMessages(OutputTopic, expected);
        CheckpointAndStopConsumerQuery(4);

        ResumeConsumerQuery(fmt::format("(FROM_TIME = \"{}\")", (TInstant::Now() + TDuration::Hours(1)).ToString()));
        CheckReadingMode(SharedReading);
        WriteTopicMessage(InputTopic, "skip-before-future-time");
        WaitConsumerCheckpoint();
        UNIT_ASSERT_VALUES_EQUAL(GetConsumerStats().GetCommittedOffset(), 4);
        EnsureTopicEndOffset(OutputTopic, expected.size());
        StopConsumerQuery();
    }

    Y_UNIT_TEST_QUAD_F(StreamingQueryConsumerCheckpointOffsets, SharedReading, CommittedAhead, TConsumerRewindFixture) {
        InitConsumerRewind(SharedReading);
        Y_DEFER {
            DropTopics();
        };
        WriteTopicMessage(InputTopic, "first");
        CreateConsumerQuery("OLDEST");
        CheckReadingMode(SharedReading);
        std::vector<std::string> expected = { "first" };
        ReadTopicMessages(OutputTopic, expected);

        for (const std::string& disposition : { "", "FROM_CHECKPOINT", "FROM_CHECKPOINT_FORCE" }) {
            CheckpointAndStopConsumerQuery(expected.size());
            const ui64 savedOffset = expected.size();
            expected.push_back("after-checkpoint-" + std::to_string(savedOffset));
            WriteTopicMessage(InputTopic, expected.back());
            if constexpr (CommittedAhead) {
                CommitConsumer(savedOffset + 1);
            }
            ResumeConsumerQuery(disposition);

            if constexpr (CommittedAhead) {
                const TString expectedIssue = TStringBuilder() << "trying to read from position that is less than committed: read "
                                                               << savedOffset << " committed " << savedOffset + 1;
                WaitFor(TDuration::Seconds(30), "checkpoint offset below consumer commit is rejected", [&](TString& error) {
                    error = GetStreamingQueryIssues("rewindQuery");
                    return error.Contains(expectedIssue);
                });
                StopConsumerQuery();
                UNIT_ASSERT_VALUES_EQUAL(GetConsumerStats().GetCommittedOffset(), savedOffset + 1);
                EnsureTopicEndOffset(OutputTopic, savedOffset);
                // Repair the external commit; the same checkpoint must then resume normally.
                CommitConsumer(savedOffset);
                ResumeConsumerQuery(disposition);
            }

            CheckReadingMode(SharedReading);
            ReadTopicMessages(OutputTopic, expected);
            EnsureTopicEndOffset(OutputTopic, expected.size());
        }
        CheckpointAndStopConsumerQuery(expected.size());
    }

    Y_UNIT_TEST_QUAD_F(StreamingQueryConsumerCheckpointWithoutOffsets, SharedReading, FromCheckpoint, TConsumerRewindFixture) {
        InitConsumerRewind(SharedReading);
        Y_DEFER {
            DropTopics();
        };
        CreateConsumerQuery(FromCheckpoint ? "FROM_CHECKPOINT" : "FRESH");
        CheckReadingMode(SharedReading);
        // No data was read, so the checkpoint only contains the starting timestamp.
        WaitConsumerCheckpoint();
        StopConsumerQuery();
        WriteTopicMessage(InputTopic, "while-stopped");
        CommitConsumer(1);
        ResumeConsumerQuery();
        CheckReadingMode(SharedReading);
        if constexpr (SharedReading) {
            UNIT_ASSERT_VALUES_EQUAL(GetConsumerStats().GetCommittedOffset(), 1);
        }
        WriteTopicMessage(InputTopic, "after-restart");

        std::vector<std::string> expected = { "after-restart" };
        ReadTopicMessages(OutputTopic, expected);
        CheckpointAndStopConsumerQuery(2);
        EnsureTopicEndOffset(OutputTopic, expected.size());
    }

    Y_UNIT_TEST_QUAD_F(StreamingQueryReadFromConsumerRewind, SharedReading, FromTimestamp, TConsumerRewindFixture) {
        // Keep checkpoint commits from advancing the offset again before we observe the rewind.
        CheckpointPeriod = TDuration::Hours(1);
        InitConsumerRewind(SharedReading);
        Y_DEFER {
            DropTopics();
        };
        WriteTopicMessage(InputTopic, "first");
        WriteTopicMessage(InputTopic, "second");

        const std::string readFrom = FromTimestamp ? "CurrentUtcTimestamp() - Interval(\"PT1H\")" : "EARLIEST";
        std::vector<std::string> expected;
        for (const bool alter : { false, true }) {
            CommitConsumer(2);
            WaitConsumerOffset(2);

            if (alter) {
                ExecQuery(fmt::format("ALTER STREAMING QUERY rewindQuery SET (RUN = TRUE, READ_FROM = {});", readFrom));
            } else {
                CreateConsumerQueryWithSettings("READ_FROM = " + readFrom);
            }

            CheckReadingMode(SharedReading);
            WaitConsumerOffset(0);
            expected.insert(expected.end(), { "first", "second" });
            ReadTopicMessages(OutputTopic, expected);
            WaitConsumerOffset(0);
            StopConsumerQuery();
            EnsureTopicEndOffset(OutputTopic, expected.size());
        }
    }

    Y_UNIT_TEST_TWIN_F(StreamingQueryReadFromPartitionOffsets, SharedReading, TConsumerRewindFixture) {
        CheckpointPeriod = TDuration::Hours(1);
        InitConsumerRewind(SharedReading, /* enableReadFrom */ true, /* enableConsumerHint */ true);
        Y_DEFER {
            DropTopics();
        };

        constexpr ui64 partitionCount = 3;
        NTopic::TAlterTopicSettings settings;
        settings.AlterPartitioningSettings(partitionCount, partitionCount).BeginAddConsumer("second_consumer");
        AlterTopic(InputTopic, settings);
        WriteTopicMessages(InputTopic, { "p0-first", "p0-second" }, /* partition */ 0);
        WriteTopicMessages(InputTopic, { "p1-first", "p1-second" }, /* partition */ 1);
        WriteTopicMessage(InputTopic, "p2-first", /* partition */ 2);

        const auto checkOffsets = [&](const std::string& consumer, const std::vector<ui64>& expected) {
            const auto partitions = GetConsumerPartitions(consumer);
            UNIT_ASSERT_VALUES_EQUAL(partitions.size(), expected.size());

            for (const auto& partition : partitions) {
                const auto& stats = partition.GetPartitionConsumerStats();
                UNIT_ASSERT(stats);
                UNIT_ASSERT_VALUES_EQUAL_C(stats->GetCommittedOffset(), expected.at(partition.GetPartitionId()),
                    "Consumer " << consumer << ", partition " << partition.GetPartitionId());
            }
        };

        CommitConsumer(/* offset */ 2, /* partition */ 0);
        CommitConsumer(/* offset */ 1, /* partition */ 1);

        for (ui64 partition = 0; partition < partitionCount; ++partition) {
            CommitConsumer(/* offset */ 1, partition, "second_consumer");
        }

        checkOffsets("test_consumer", { 2, 1, 0 });
        checkOffsets("second_consumer", { 1, 1, 1 });

        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY rewindQuery WITH (READ_FROM = EARLIEST) AS DO BEGIN
                PRAGMA ydb.MaxTasksPerStage = "1";
                PRAGMA pq.Consumer = "second_consumer";
                INSERT INTO rewindSource.`{output_topic}`
                SELECT Data FROM rewindSource.`{input_topic}` WITH (CONSUMER = "test_consumer");
            END DO;)", "input_topic"_a = InputTopic, "output_topic"_a = OutputTopic));
        CheckReadingMode(SharedReading);
        const std::vector<std::string> expected = { "p0-first", "p0-second", "p1-first", "p1-second", "p2-first" };
        ReadTopicMessages(OutputTopic, expected, TInstant::Zero(), /* sort */ true);
        checkOffsets("test_consumer", { 0, 0, 0 });
        checkOffsets("second_consumer", { 1, 1, 1 });
        StopConsumerQuery();
        EnsureTopicEndOffset(OutputTopic, expected.size());
    }

    Y_UNIT_TEST_TWIN_F(StreamingQueryReadFromTimestampBoundary, SharedReading, TConsumerRewindFixture) {
        InitConsumerRewind(SharedReading);
        Y_DEFER {
            DropTopics();
        };

        WriteTopicMessage(InputTopic, "before");
        Sleep(TDuration::MilliSeconds(50));
        WriteTopicMessages(InputTopic, { "at-boundary", "uncommitted" });
        const auto input = ReadTopicMessages(InputTopic, { "before", "at-boundary", "uncommitted" }, TInstant::Zero());
        const auto cutoff = input.at(1).second;
        UNIT_ASSERT_LT(input.front().second, cutoff);
        CommitConsumer(/* offset */ 2);

        CreateConsumerQueryWithSettings("READ_FROM = LATEST");
        CheckReadingMode(SharedReading);
        WriteTopicMessage(InputTopic, "live");
        ReadTopicMessages(OutputTopic, { "live" }, TInstant::Zero());
        CheckpointAndStopConsumerQuery(/* committedOffset */ 4);

        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY rewindQuery SET (RUN = TRUE, READ_FROM = Timestamp("{cutoff}"));
        )", "cutoff"_a = cutoff.ToString()));
        CheckReadingMode(SharedReading);
        ReadTopicMessages(OutputTopic, { "live", "at-boundary", "uncommitted", "live" }, TInstant::Zero());
        CheckpointAndStopConsumerQuery(/* committedOffset */ 4);

        WriteTopicMessage(InputTopic, "while-stopped");
        ResumeConsumerQuery();
        CheckReadingMode(SharedReading);
        const std::vector<std::string> expected = { "live", "at-boundary", "uncommitted", "live", "while-stopped" };
        ReadTopicMessages(OutputTopic, expected, TInstant::Zero());
        CheckpointAndStopConsumerQuery(/* committedOffset */ 5);
        EnsureTopicEndOffset(OutputTopic, expected.size());
    }

    Y_UNIT_TEST_F(StreamingQueryReadFromRejectedAlterPreservesPosition, TConsumerRewindFixture) {
        InitConsumerRewind(/* sharedReading */ false);
        Y_DEFER {
            DropTopics();
        };

        WriteTopicMessage(InputTopic, "committed");
        CommitConsumer(/* offset */ 1);
        CreateConsumerQueryWithSettings(R"(READ_FROM = CurrentUtcTimestamp() + Interval("PT1H"))");
        CheckReadingMode(/* sharedReading */ false);
        const auto session = GetConsumerStats().GetReadSessionId();
        WriteTopicMessage(InputTopic, "before-rejection");
        WaitConsumerCheckpoint();
        UNIT_ASSERT_VALUES_EQUAL(GetConsumerStats().GetCommittedOffset(), 1);
        EnsureTopicEndOffset(OutputTopic, /* endOffset */ 0);

        ExecQuery("ALTER STREAMING QUERY rewindQuery SET (READ_FROM = EARLIEST, STREAMING_DISPOSITION = OLDEST);", EStatus::GENERIC_ERROR,
            "READ_FROM and STREAMING_DISPOSITION are mutually exclusive");
        WriteTopicMessage(InputTopic, "after-rejection");
        WaitConsumerCheckpoint();
        const auto stats = GetConsumerStats();
        UNIT_ASSERT_VALUES_EQUAL(stats.GetReadSessionId(), session);
        UNIT_ASSERT_VALUES_EQUAL(stats.GetCommittedOffset(), 1);
        EnsureTopicEndOffset(OutputTopic, /* endOffset */ 0);

        ExecQuery("ALTER STREAMING QUERY rewindQuery SET (READ_FROM = EARLIEST);");
        ReadTopicMessages(OutputTopic, { "committed", "before-rejection", "after-rejection" }, TInstant::Zero());
        CheckpointAndStopConsumerQuery(/* committedOffset */ 3);
        EnsureTopicEndOffset(OutputTopic, /* endOffset */ 3);
    }

    Y_UNIT_TEST_F(StreamingQueryReadFromEarliestAfterRetention, TConsumerRewindFixture) {
        CheckpointPeriod = TDuration::Hours(1);
        InitConsumerRewind(/* sharedReading */ false);
        Y_DEFER {
            DropTopics();
        };

        NTopic::TAlterTopicSettings settings;
        settings.SetRetentionStorageMb(4);
        settings.SetPartitionWriteSpeedBytesPerSecond(16_MB).SetPartitionWriteBurstBytes(16_MB);
        AlterTopic(InputTopic, settings);
        auto writer = GetTopicClient()->CreateSimpleBlockingWriteSession(
            NTopic::TWriteSessionSettings().Path(InputTopic).PartitionId(0).Codec(NTopic::ECodec::RAW));

        // Fill several storage blobs, but only forward the two-byte message IDs to the sink.
        constexpr ui64 messageCount = 24;
        const std::string padding(/* count */ 1_MB - 2, /* ch */ 'x');
        std::vector<std::string> expected;
        expected.reserve(messageCount + 1);
        for (ui64 offset = 0; offset < messageCount; ++offset) {
            expected.push_back(fmt::format("{offset:02}", "offset"_a = offset));
            const auto payload = expected.back() + padding;
            UNIT_ASSERT(writer->Write(NTopic::TWriteMessage(payload), /* tx */ nullptr, TEST_OPERATION_TIMEOUT));
        }

        UNIT_ASSERT(writer->Close(TDuration::Seconds(30)));
        const auto partitionStats = [&]() {
            const auto partitions = GetConsumerPartitions();
            UNIT_ASSERT_VALUES_EQUAL(partitions.size(), 1);
            UNIT_ASSERT(partitions.front().GetPartitionStats());
            return *partitions.front().GetPartitionStats();
        };
        WaitFor(TDuration::Seconds(30), "retention to remove the oldest messages", [&](TString& error) {
            const auto stats = partitionStats();
            error = TStringBuilder() << "Start offset: " << stats.GetStartOffset() << ", end offset: " << stats.GetEndOffset();
            return stats.GetStartOffset() > 0 && stats.GetEndOffset() == messageCount;
        });

        // Freeze the retained range before taking the snapshot used to check the replay.
        AlterTopic(InputTopic, NTopic::TAlterTopicSettings().SetRetentionStorageMb(0));
        WriteTopicMessage(InputTopic, "ZZ");
        expected.push_back("ZZ");
        const auto stats = partitionStats();
        UNIT_ASSERT_VALUES_EQUAL(stats.GetEndOffset(), expected.size());
        UNIT_ASSERT_GT(stats.GetStartOffset(), 0);
        UNIT_ASSERT_LT(stats.GetStartOffset(), messageCount);
        expected.erase(expected.begin(), expected.begin() + stats.GetStartOffset());
        CommitConsumer(stats.GetEndOffset());
        WaitConsumerOffset(stats.GetEndOffset());

        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY rewindQuery WITH (READ_FROM = EARLIEST) AS DO BEGIN
                PRAGMA pq.Consumer = "test_consumer";
                INSERT INTO rewindSource.`{output_topic}`
                SELECT SUBSTRING(Data, 0, 2) AS Data FROM rewindSource.`{input_topic}`;
            END DO;)", "input_topic"_a = InputTopic, "output_topic"_a = OutputTopic));
        WaitConsumerOffset(stats.GetStartOffset());
        ReadTopicMessages(OutputTopic, expected, TInstant::Zero());
        StopConsumerQuery();
        EnsureTopicEndOffset(OutputTopic, expected.size());
    }

    Y_UNIT_TEST_F(StreamingQueryReadFromDisabled, TStreamingWithSchemaSecretsTestFixture) {
        auto* featureFlags = SetupAppConfig().MutableFeatureFlags();
        featureFlags->SetEnableStreamingQueryDisposition(true);
        featureFlags->SetEnableStreamingQueryReadFrom(false);
        CreateScopedTopic("readFromDisabledInput");
        CreateScopedTopic("readFromDisabledOutput");
        CreatePqSource("sourceName");

        for (const TString& value : { "EARLIEST", "LATEST", "CurrentUtcTimestamp() - Interval(\"PT1H\")" }) {
            ExecQuery(TStringBuilder() << R"(
                CREATE STREAMING QUERY my_query WITH (RUN = FALSE, READ_FROM = )"
                                       << value << R"() AS DO BEGIN
                    INSERT INTO sourceName.readFromDisabledOutput SELECT * FROM sourceName.readFromDisabledInput
                END DO;)", EStatus::GENERIC_ERROR, "Streaming query READ_FROM is disabled");
        }

        ExecQuery(R"(
            CREATE STREAMING QUERY my_query WITH (RUN = FALSE, STREAMING_DISPOSITION = OLDEST) AS DO BEGIN
                INSERT INTO sourceName.readFromDisabledOutput SELECT * FROM sourceName.readFromDisabledInput
            END DO;)");
        for (const TString& value : { "EARLIEST", "LATEST", "CurrentUtcTimestamp() - Interval(\"PT1H\")" }) {
            ExecQuery(TStringBuilder() << "ALTER STREAMING QUERY my_query SET (READ_FROM = " << value << ");", EStatus::GENERIC_ERROR,
                "Streaming query READ_FROM is disabled");
        }
    }

    Y_UNIT_TEST_QUAD_F(StreamingQueryReadFrom, WithConsumer, LocalTopics, TStreamingWithSchemaSecretsTestFixture) {
        InternalInitFederatedQuerySetupFactory = true;
        // READ_FROM is independent of the legacy syntax flag.
        auto* featureFlags = SetupAppConfig().MutableFeatureFlags();
        featureFlags->SetEnableStreamingQueryReadFrom(true);
        featureFlags->SetEnableStreamingQueryDisposition(false);
        ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");
        const auto inputTopic = MakeExternalName("readFromInput");
        const auto outputTopic = MakeExternalName("readFromOutput");
        CreateScopedTopicExt(inputTopic, std::nullopt, LocalTopics);
        CreateScopedTopicExt(outputTopic, std::nullopt, LocalTopics);
        if constexpr (!LocalTopics) {
            CreatePqSource("sourceName");
        }

        WriteTopicMessage(inputTopic, "data1", 0, LocalTopics);
        Sleep(TDuration::Seconds(1));
        const auto readFrom = TInstant::Now();
        Sleep(TDuration::Seconds(1));
        WriteTopicMessage(inputTopic, "data2", 0, LocalTopics);

        if constexpr (WithConsumer) {
            const auto status = GetTopicClient(LocalTopics)->CommitOffset(inputTopic, 0, "test_consumer", 2).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
        }

        const auto describeConsumer = [&]() {
            const auto result = GetTopicClient(LocalTopics)
                                    ->DescribeConsumer(inputTopic, "test_consumer", NYdb::NTopic::TDescribeConsumerSettings().IncludeStats(true))
                                    .GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            const auto& partitions = result.GetConsumerDescription().GetPartitions();
            UNIT_ASSERT_VALUES_EQUAL(partitions.size(), 1);
            const auto& stats = partitions.front().GetPartitionConsumerStats();
            UNIT_ASSERT(stats);
            return *stats;
        };
        const auto waitCommitted = [&](ui64 offset) {
            if constexpr (WithConsumer) {
                WaitFor(TDuration::Seconds(30), "Wait consumer offset committed", [&](TString& error) {
                    const auto stats = describeConsumer();
                    error = TStringBuilder() << "Committed offset: " << stats.GetCommittedOffset();
                    return stats.GetCommittedOffset() == offset;
                });
            }
        };

        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY my_query WITH (READ_FROM = EARLIEST) AS DO BEGIN
                INSERT INTO {source}`{output_topic}` SELECT * FROM {source}`{input_topic}`{consumer}
            END DO;)", "consumer"_a = WithConsumer ? " WITH (CONSUMER = 'test_consumer')" : "", "source"_a = LocalTopics ? "" : "sourceName.",
            "input_topic"_a = inputTopic, "output_topic"_a = outputTopic));
        CheckScriptExecutionsCount(1, 1);
        ReadTopicMessages(outputTopic, { "data1", "data2" }, TInstant::Zero(), false, LocalTopics);
        waitCommitted(2);
        auto writeFrom = TInstant::Now();

        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY my_query SET (READ_FROM = Timestamp("{timestamp}"));)", "timestamp"_a = readFrom.ToString()));
        CheckScriptExecutionsCount(2, 1);
        ReadTopicMessage(outputTopic, "data2", writeFrom, LocalTopics);
        waitCommitted(2);
        writeFrom = TInstant::Now();

        ExecQuery(fmt::format(R"(
            $timestamp = Timestamp("{timestamp}");
            ALTER STREAMING QUERY my_query SET (READ_FROM = $timestamp + Interval("PT1S"));)",
            "timestamp"_a = (readFrom - TDuration::Seconds(1)).ToString()));
        CheckScriptExecutionsCount(3, 1);
        ReadTopicMessage(outputTopic, "data2", writeFrom, LocalTopics);
        waitCommitted(2);
        writeFrom = TInstant::Now();

        ExecQuery("ALTER STREAMING QUERY my_query SET (READ_FROM = EARLIEST);");
        CheckScriptExecutionsCount(4, 1);
        ReadTopicMessages(outputTopic, { "data1", "data2" }, writeFrom, false, LocalTopics);
        waitCommitted(2);
        writeFrom = TInstant::Now();

        const auto previousReadSessionId = WithConsumer ? describeConsumer().GetReadSessionId() : std::string{};
        ExecQuery("ALTER STREAMING QUERY my_query SET (READ_FROM = LATEST);");
        CheckScriptExecutionsCount(4, 1);
        Sleep(TDuration::Seconds(1));
        if constexpr (WithConsumer) {
            WaitFor(TDuration::Seconds(30), "Wait latest consumer session", [&](TString& error) {
                const auto stats = describeConsumer();
                error = TStringBuilder() << "Read session: " << stats.GetReadSessionId();
                if (stats.GetReadSessionId().empty() || stats.GetReadSessionId() == previousReadSessionId) {
                    return false;
                }
                UNIT_ASSERT_VALUES_EQUAL(stats.GetCommittedOffset(), 2);
                return true;
            });
        }
        WriteTopicMessage(inputTopic, "data3", 0, LocalTopics);
        ReadTopicMessage(outputTopic, "data3", writeFrom, LocalTopics);
        waitCommitted(3);

        // A normal restart must resume from its checkpoint after a rewind.
        const auto checkpointId = GetStreamingQueryCheckpointId("my_query");
        WaitCheckpointUpdate(checkpointId);
        WaitCheckpointUpdate(checkpointId);
        ExecQuery("ALTER STREAMING QUERY my_query SET (RUN = FALSE);");
        CheckScriptExecutionsCount(4, 0);
        WriteTopicMessage(inputTopic, "data4", 0, LocalTopics);
        writeFrom = TInstant::Now();
        ExecQuery("ALTER STREAMING QUERY my_query SET (RUN = TRUE);");
        CheckScriptExecutionsCount(4, 1);
        ReadTopicMessage(outputTopic, "data4", writeFrom, LocalTopics);
        waitCommitted(4);
    }

    Y_UNIT_TEST_F(StreamingQueryDisposition, TStreamingWithSchemaSecretsTestFixture) {
        auto* featureFlags = SetupAppConfig().MutableFeatureFlags();
        featureFlags->SetEnableStreamingQueryDisposition(true);
        featureFlags->SetEnableStreamingQueryReadFrom(false);

        constexpr char inputTopicName[] = "createStreamingQueryDispositionInputTopic";
        constexpr char outputTopicName[] = "createStreamingQueryDispositionOutputTopic";
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName);

        constexpr char pqSourceName[] = "sourceName";
        CreatePqSource(pqSourceName);

        ui64 dataIdx = 0;
        WriteTopicMessage(inputTopicName, TStringBuilder() << "data" << ++dataIdx);
        Sleep(TDuration::Seconds(1));

        const auto readDisposition = TInstant::Now();
        Sleep(TDuration::Seconds(1));

        WriteTopicMessage(inputTopicName, TStringBuilder() << "data" << ++dataIdx);
        Sleep(TDuration::Seconds(1));

        // Test OLDEST disposition
        constexpr char queryName[] = "streamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` WITH (
                STREAMING_DISPOSITION = OLDEST
            ) AS
            DO BEGIN
                INSERT INTO `{pq_source}`.`{output_topic}`
                SELECT * FROM `{pq_source}`.`{input_topic}`
            END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName,
            "output_topic"_a = outputTopicName));
        ui64 executionsCount = 0;
        CheckScriptExecutionsCount(++executionsCount, 1);

        ReadTopicMessages(outputTopicName, { "data1", "data2" });
        auto writeDisposition = TInstant::Now();

        // Test FROM_TIME disposition
        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY `{query_name}` SET (
                STREAMING_DISPOSITION = (
                    FROM_TIME = "{disposition}"
                )
            );)", "query_name"_a = queryName, "disposition"_a = readDisposition.ToString()));
        CheckScriptExecutionsCount(++executionsCount, 1);

        ReadTopicMessage(outputTopicName, "data2", writeDisposition);
        writeDisposition = TInstant::Now();

        // Test TIME_AGO disposition
        const auto duration = TInstant::Now() - readDisposition;
        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY `{query_name}` SET (
                STREAMING_DISPOSITION = (
                    TIME_AGO = "PT{disposition}S"
                )
            );)", "query_name"_a = queryName,
            "disposition"_a = TStringBuilder() << duration.Seconds() << "." << duration.MicroSecondsOfSecond()));
        CheckScriptExecutionsCount(++executionsCount, 1);

        ReadTopicMessage(outputTopicName, "data2", writeDisposition);
        writeDisposition = TInstant::Now();

        // Test checkpoint dispositions
        for (const std::string& disposition : { "", "FROM_CHECKPOINT", "FROM_CHECKPOINT_FORCE" }) {
            Sleep(TDuration::Seconds(1));
            ExecQuery(fmt::format(R"(
                ALTER STREAMING QUERY `{query_name}` SET (
                    RUN = FALSE
                );)", "query_name"_a = queryName));
            CheckScriptExecutionsCount(std::min(executionsCount, (ui64)4), 0);

            WriteTopicMessage(inputTopicName, TStringBuilder() << "data" << ++dataIdx);

            ExecQuery(fmt::format(R"(
                ALTER STREAMING QUERY `{query_name}` SET (
                    RUN = TRUE,
                    {disposition}
                );)", "query_name"_a = queryName,
                "disposition"_a = disposition.empty() ? TStringBuilder() : TStringBuilder() << "STREAMING_DISPOSITION = " << disposition));
            CheckScriptExecutionsCount(std::min(++executionsCount, (ui64)4), 1);

            ReadTopicMessage(outputTopicName, TStringBuilder() << "data" << dataIdx, writeDisposition);
            writeDisposition = TInstant::Now();
        }

        // Test fresh disposition
        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY `{query_name}` SET (
                STREAMING_DISPOSITION = FRESH
            );)", "query_name"_a = queryName));
        CheckScriptExecutionsCount(std::min(++executionsCount, (ui64)4), 1);

        Sleep(TDuration::Seconds(1));
        WriteTopicMessage(inputTopicName, TStringBuilder() << "data" << ++dataIdx);
        ReadTopicMessage(outputTopicName, TStringBuilder() << "data" << dataIdx, writeDisposition);
    }

    Y_UNIT_TEST_F(StreamingQueryWithMultipleWrites, TStreamingWithSchemaSecretsTestFixture) {
        constexpr char inputTopic[] = "createStreamingQueryWithMultipleWritesInputTopic";
        constexpr char outputTopic1[] = "createStreamingQueryWithMultipleWritesOutputTopic1";
        constexpr char outputTopic2[] = "createStreamingQueryWithMultipleWritesOutputTopic2";
        constexpr char pqSource[] = "sourceName";
        CreateScopedTopic(inputTopic);
        CreateScopedTopic(outputTopic1);
        CreateScopedTopic(outputTopic2);
        CreatePqSource(pqSource);

        constexpr char sinkBucket[] = "test_bucket_streaming_query_multi_insert";
        constexpr char s3SinkName[] = "s3SinkName";
        CreateBucket(sinkBucket);
        CreateS3Source(sinkBucket, s3SinkName);

        constexpr char solomonSink[] = "solomonSinkName";
        CreateSolomonSource(solomonSink);

        constexpr char rowSinkTable[] = "rowSink";
        constexpr char columnSinkTable[] = "columnSink";
        ExecQuery(fmt::format(R"(
            CREATE TABLE `{row_table}` (
                B Utf8 NOT NULL,
                PRIMARY KEY (B)
            );
            CREATE TABLE `{column_table}` (
                C String NOT NULL,
                PRIMARY KEY (C)
            ) WITH (
                STORE = COLUMN
            );)", "row_table"_a = rowSinkTable, "column_table"_a = columnSinkTable));

        constexpr char queryName[] = "streamingQuery";
        const TSolomonLocation soLocation = {
            .ProjectId = MakeExternalName("cloudId1"),
            .FolderId = "folderId1",
            .Service = "custom",
            .IsCloud = false,
        };
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                $rows = SELECT * FROM `{pq_source}`.`{input_topic}`;

                INSERT INTO `{pq_source}`.`{output_topic1}` SELECT Data || "-A" AS X FROM $rows;

                INSERT INTO `{pq_source}`.`{output_topic2}` SELECT Data || "-B" AS Y FROM $rows;

                UPSERT INTO `{row_table}` SELECT Unwrap(CAST(Data || "-C" AS Utf8)) AS B FROM $rows;

                UPSERT INTO `{column_table}` SELECT Data || "-D" AS C FROM $rows;

                INSERT INTO `{s3_sink}`.`test/` WITH (
                    FORMAT = raw
                ) SELECT Data || "-E" AS D FROM $rows;

                INSERT INTO `{solomon_sink}`.`{solomon_project}/{solomon_folder}/{solomon_service}`
                SELECT
                    42 AS value,
                    Data || "-F" AS sensor,
                    Timestamp("2025-03-12T14:40:39Z") AS ts
                FROM $rows;
            END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSource, "input_topic"_a = inputTopic, "output_topic1"_a = outputTopic1,
            "output_topic2"_a = outputTopic2, "row_table"_a = rowSinkTable, "column_table"_a = columnSinkTable, "s3_sink"_a = s3SinkName,
            "solomon_sink"_a = solomonSink, "solomon_project"_a = soLocation.ProjectId, "solomon_folder"_a = soLocation.FolderId,
            "solomon_service"_a = soLocation.Service));
        CheckScriptExecutionsCount(1, 1);

        CleanupSolomon(soLocation);
        Sleep(TDuration::Seconds(1));
        WriteTopicMessage(inputTopic, "test");
        ReadTopicMessage(outputTopic1, "test-A");
        ReadTopicMessage(outputTopic2, "test-B");

        Sleep(TDuration::Seconds(1));
        const auto& results = ExecQuery(fmt::format(R"(
            SELECT * FROM `{row_table}`;
            SELECT * FROM `{column_table}`;)", "row_table"_a = rowSinkTable, "column_table"_a = columnSinkTable));
        UNIT_ASSERT_VALUES_EQUAL(results.size(), 2);

        CheckScriptResult(results[0], 1, 1, [&](TResultSetParser& resultSet) {
            UNIT_ASSERT_VALUES_EQUAL(resultSet.ColumnParser("B").GetUtf8(), "test-C");
        });

        CheckScriptResult(results[1], 1, 1, [&](TResultSetParser& resultSet) {
            UNIT_ASSERT_VALUES_EQUAL(resultSet.ColumnParser("C").GetString(), "test-D");
        });

        UNIT_ASSERT_VALUES_EQUAL(GetAllObjects(sinkBucket), "test-E");

        const std::string expectedMetrics = R"([
  {
    "labels": [
      [
        "name",
        "value"
      ],
      [
        "sensor",
        "test-F"
      ]
    ],
    "ts": 1741790439,
    "value": 42
  }
])";
        UNIT_ASSERT_STRINGS_EQUAL(GetSolomonMetrics(soLocation), expectedMetrics);
    }

    void CreateMultiOutputQuery(TStreamingTestFixture & self, const std::string& queryName, const std::string& pqSource,
        const std::string& inputTopic, const std::string& outputTopic1, const std::string& outputTopic2, const std::string& rowTable,
        const std::string& columnTable)
    {
        self.ExecQuery(fmt::format(R"(
            CREATE TABLE `{row_table}` (
                Key String NOT NULL,
                Value String NOT NULL,
                PRIMARY KEY (Key)
            );
            CREATE TABLE `{column_table}` (
                Key String NOT NULL,
                Value String NOT NULL,
                PRIMARY KEY (Key)
            ) WITH (
                STORE = COLUMN
            );)", "row_table"_a = rowTable, "column_table"_a = columnTable));

        self.ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                $in = SELECT Key, Value FROM `{pq_source}`.`{input_topic}` WITH (
                    FORMAT = json_each_row,
                    SCHEMA (
                        Key String NOT NULL,
                        Value String NOT NULL
                    )
                );

                INSERT INTO `{pq_source}`.`{output_topic1}` SELECT Unwrap(Value || "-t1") AS Data FROM $in;
                INSERT INTO `{pq_source}`.`{output_topic2}` SELECT Unwrap(Value || "-t2") AS Data FROM $in;
                UPSERT INTO `{row_table}` SELECT Key, Unwrap(Value || "-r") AS Value FROM $in;
                UPSERT INTO `{column_table}` SELECT Key, Unwrap(Value || "-c") AS Value FROM $in;
            END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSource, "input_topic"_a = inputTopic, "output_topic1"_a = outputTopic1,
            "output_topic2"_a = outputTopic2, "row_table"_a = rowTable, "column_table"_a = columnTable));
    }

    Y_UNIT_TEST_F(StreamingQueryMultiOutputRestart, TStreamingTestFixture) {
        constexpr char inputTopic[] = "streamingQueryMultiOutputRestartInputTopic";
        constexpr char outputTopic1[] = "streamingQueryMultiOutputRestartOutputTopic1";
        constexpr char outputTopic2[] = "streamingQueryMultiOutputRestartOutputTopic2";
        constexpr char pqSource[] = "pqSourceName";
        CreateScopedTopic(inputTopic);
        CreateScopedTopic(outputTopic1);
        CreateScopedTopic(outputTopic2);
        CreatePqSource(pqSource);

        constexpr char rowTable[] = "rowSink";
        constexpr char columnTable[] = "columnSink";
        constexpr char queryName[] = "streamingQuery";
        CreateMultiOutputQuery(*this, queryName, pqSource, inputTopic, outputTopic1, outputTopic2, rowTable, columnTable);
        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));

        WriteTopicMessage(inputTopic, R"({"Key": "k1", "Value": "m1"})");
        ReadTopicMessage(outputTopic1, "m1-t1");
        ReadTopicMessage(outputTopic2, "m1-t2");
        Sleep(TDuration::Seconds(1));   // wait for checkpoint commit
        CheckTable(*this, rowTable, { { "k1", "m1-r" } });
        CheckTable(*this, columnTable, { { "k1", "m1-c" } });

        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY `{query_name}` SET (
                RUN = FALSE
            );)", "query_name"_a = queryName));
        CheckScriptExecutionsCount(1, 0);

        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY `{query_name}` SET (
                RUN = TRUE
            );)", "query_name"_a = queryName));
        CheckScriptExecutionsCount(2, 1);
        Sleep(TDuration::Seconds(1));

        const auto disposition = TInstant::Now();
        WriteTopicMessage(inputTopic, R"({"Key": "k2", "Value": "m2"})");
        ReadTopicMessage(outputTopic1, "m2-t1", disposition);
        ReadTopicMessage(outputTopic2, "m2-t2", disposition);
        Sleep(TDuration::Seconds(1));
        CheckTable(*this, rowTable, { { "k1", "m1-r" }, { "k2", "m2-r" } });
        CheckTable(*this, columnTable, { { "k1", "m1-c" }, { "k2", "m2-c" } });
    }

    Y_UNIT_TEST_F(StreamingQueryMultiOutputCheckpointRecovery, TStreamingTestFixture) {
        constexpr char inputTopic[] = "streamingQueryMultiOutputCheckpointRecoveryInputTopic";
        constexpr char outputTopic1[] = "streamingQueryMultiOutputCheckpointRecoveryOutputTopic1";
        constexpr char outputTopic2[] = "streamingQueryMultiOutputCheckpointRecoveryOutputTopic2";
        constexpr char pqSource[] = "pqSourceName";
        CreateScopedTopic(inputTopic);
        CreateScopedTopic(outputTopic1);
        CreateScopedTopic(outputTopic2);
        CreatePqSource(pqSource);

        constexpr char rowTable[] = "rowSink";
        constexpr char columnTable[] = "columnSink";
        constexpr char queryName[] = "streamingQuery";
        CreateMultiOutputQuery(*this, queryName, pqSource, inputTopic, outputTopic1, outputTopic2, rowTable, columnTable);
        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));

        WriteTopicMessage(inputTopic, R"({"Key": "k1", "Value": "m1"})");
        ReadTopicMessage(outputTopic1, "m1-t1");
        ReadTopicMessage(outputTopic2, "m1-t2");
        Sleep(TDuration::Seconds(1));   // wait for checkpoint commit
        CheckTable(*this, rowTable, { { "k1", "m1-r" } });
        CheckTable(*this, columnTable, { { "k1", "m1-c" } });

        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY `{query_name}` SET (
                RUN = FALSE
            );)", "query_name"_a = queryName));
        CheckScriptExecutionsCount(1, 0);

        Sleep(TDuration::Seconds(1));
        WriteTopicMessage(inputTopic, R"({"Key": "k2", "Value": "m2"})");
        const auto disposition = TInstant::Now();

        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY `{query_name}` SET (
                RUN = TRUE
            );)", "query_name"_a = queryName));
        CheckScriptExecutionsCount(2, 1);

        // Every output receives exactly the message added after the checkpoint (offset recovery, no loss / no duplicates)
        ReadTopicMessage(outputTopic1, "m2-t1", disposition);
        ReadTopicMessage(outputTopic2, "m2-t2", disposition);
        Sleep(TDuration::Seconds(1));
        CheckTable(*this, rowTable, { { "k1", "m1-r" }, { "k2", "m2-r" } });
        CheckTable(*this, columnTable, { { "k1", "m1-c" }, { "k2", "m2-c" } });
    }

    Y_UNIT_TEST_F(StreamingQueryMultiOutputConsistencyOnRestart, TStreamingTestFixture) {
        const auto pqGateway = SetupMockPqGateway();

        constexpr char inputTopic[] = "streamingQueryMultiOutputConsistencyInputTopic";
        constexpr char outputTopic1[] = "streamingQueryMultiOutputConsistencyOutputTopic1";
        constexpr char outputTopic2[] = "streamingQueryMultiOutputConsistencyOutputTopic2";
        constexpr char pqSource[] = "pqSourceName";
        CreateScopedTopic(inputTopic);
        CreateScopedTopic(outputTopic1);
        CreateScopedTopic(outputTopic2);
        CreatePqSource(pqSource);

        constexpr char rowTable[] = "rowSink";
        constexpr char columnTable[] = "columnSink";
        constexpr char queryName[] = "streamingQuery";
        CreateMultiOutputQuery(*this, queryName, pqSource, inputTopic, outputTopic1, outputTopic2, rowTable, columnTable);
        CheckScriptExecutionsCount(1, 1);

        using TRows = std::map<std::string, std::string>;
        const auto checkOutputs = [&](const TString& firstMessage, const TString& secondMessage, const TRows& rowData, const TRows& columnData) {
            const auto firstWriter = pqGateway->WaitWriteSession(outputTopic1);
            const auto secondWriter = pqGateway->WaitWriteSession(outputTopic2);
            firstWriter->ExpectMessage(firstMessage);
            secondWriter->ExpectMessage(secondMessage);

            // Topic writes can arrive before the checkpoint makes both table writes visible.
            WaitFor(TDuration::Seconds(30), "streaming query table writes", [&](TString& error) {
                const auto results = ExecQuery(fmt::format(R"(
                    SELECT * FROM `{row_table}` ORDER BY Key;
                    SELECT * FROM `{column_table}` ORDER BY Key;)", "row_table"_a = rowTable, "column_table"_a = columnTable));
                UNIT_ASSERT_VALUES_EQUAL(results.size(), 2);
                if (results[0].RowsCount() < rowData.size() || results[1].RowsCount() < columnData.size()) {
                    error = TStringBuilder() << rowTable << " rows " << results[0].RowsCount() << "/" << rowData.size() << ", " << columnTable
                                             << " rows " << results[1].RowsCount() << "/" << columnData.size();
                    return false;
                }
                CheckTableRows(*this, results[0], rowData);
                CheckTableRows(*this, results[1], columnData);
                return true;
            });
            firstWriter->EnsureEmpty();
            secondWriter->EnsureEmpty();
        };

        const auto readSession = pqGateway->WaitReadSession(inputTopic);
        readSession->AddDataReceivedEvent(0, R"({"Key": "k1", "Value": "m1"})");
        checkOutputs("m1-t1", "m1-t2", { { "k1", "m1-r" } }, { { "k1", "m1-c" } });

        // Automatic restart via read session failure
        readSession->AddCloseSessionEvent(EStatus::UNAVAILABLE, { NIssue::TIssue("Test pq session failure") });
        pqGateway->WaitReadSession(inputTopic)->AddDataReceivedEvent(1, R"({"Key": "k2", "Value": "m2"})");

        // All outputs stay consistent after restart: exactly the second message, no re-delivery of the first
        checkOutputs("m2-t1", "m2-t2", { { "k1", "m1-r" }, { "k2", "m2-r" } }, { { "k1", "m1-c" }, { "k2", "m2-c" } });
    }

    Y_UNIT_TEST_F(StreamingQueryMultiOutputInvalidConfigurations, TStreamingTestFixture) {
        constexpr char inputTopic[] = "streamingQueryMultiOutputInvalidInputTopic";
        constexpr char outputTopic[] = "streamingQueryMultiOutputInvalidOutputTopic";
        constexpr char pqSource[] = "pqSourceName";
        constexpr char otherPqSource[] = "otherPqSourceName";
        CreateScopedTopic(inputTopic);
        CreateScopedTopic(outputTopic);
        CreatePqSource(pqSource);
        CreatePqSource(otherPqSource);

        constexpr char rowTable[] = "rowSink";
        constexpr char columnTable[] = "columnSink";
        ExecQuery(fmt::format(R"(
            CREATE TABLE `{row_table}` (
                Value String NOT NULL,
                PRIMARY KEY (Value)
            );
            CREATE TABLE `{column_table}` (
                Value String NOT NULL,
                PRIMARY KEY (Value)
            ) WITH (
                STORE = COLUMN 
            );)", "row_table"_a = rowTable, "column_table"_a = columnTable));

        for (const auto& sink : { TStringBuilder() << "nonExistentSource`.`" << outputTopic, TStringBuilder() << rowTable << "Unk" }) {
            ExecQuery(fmt::format(R"(
                CREATE STREAMING QUERY `streamingQuery` AS
                DO BEGIN
                    INSERT INTO `{sink}`
                    SELECT Data FROM `{pq_source}`.`{input_topic}`
                END DO;)", "pq_source"_a = pqSource, "input_topic"_a = inputTopic, "sink"_a = sink), EStatus::SCHEME_ERROR, "does not exist");
        }

        for (const auto& mode : { "UPSERT", "REPLACE" }) {
            ExecQuery(fmt::format(R"(
                CREATE STREAMING QUERY `streamingQuery` AS
                DO BEGIN
                    {mode} INTO `{pq_source}`.`{output_topic}`
                    SELECT Data FROM `{pq_source}`.`{input_topic}`
                END DO;)", "mode"_a = mode, "pq_source"_a = pqSource, "input_topic"_a = inputTopic, "output_topic"_a = outputTopic),
                EStatus::GENERIC_ERROR,
                TStringBuilder() << "Write mode '" << to_lower(TString(mode)) << "' is not supported for external entities");
        }

        for (const auto& table : { rowTable, columnTable }) {
            for (const auto& mode : { "INSERT", "REPLACE" }) {
                ExecQuery(fmt::format(R"(
                    CREATE STREAMING QUERY `streamingQuery` AS
                    DO BEGIN
                        {mode} INTO `{table}`
                        SELECT Unwrap(Value) AS Value FROM `{pq_source}`.`{input_topic}` WITH (
                            FORMAT = json_each_row,
                            SCHEMA (
                                Value String NOT NULL
                            )
                        )
                    END DO;)", "mode"_a = mode, "table"_a = table, "pq_source"_a = pqSource, "input_topic"_a = inputTopic),
                    EStatus::GENERIC_ERROR, "Only UPSERT writing mode is supported for YDB writes inside streaming queries");
            }
        }

        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `streamingQuery` AS
            DO BEGIN
                INSERT INTO `{pq_source}`.`{output_topic}` SELECT Data FROM `{pq_source}`.`{input_topic}`;
                SELECT * FROM `{pq_source}`.`{input_topic}`;
            END DO;)", "pq_source"_a = pqSource, "input_topic"_a = inputTopic, "output_topic"_a = outputTopic), EStatus::GENERIC_ERROR,
            "Results is not allowed for streaming queries, please use INSERT to record the query result");
    }

    Y_UNIT_TEST_F(DropStreamingQueryDuringRetries, TStreamingWithSchemaSecretsTestFixture) {
        constexpr char topic[] = "dropStreamingQueryDuringRetriesTopic";
        constexpr char pqSource[] = "pqSource";
        bool isTopicDropped = false;
        CreateTopic(topic);
        Y_DEFER {
            if (!isTopicDropped) {
                DropTopic(topic);
            }
        };
        /* topic dropped explicitly (and unique-named) */
        CreatePqSource(pqSource);
        ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");

        const auto queryName = "streamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                INSERT INTO `{pq_source}`.`{topic}`
                SELECT * FROM `{pq_source}`.`{topic}`;
            END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSource, "topic"_a = topic));

        WaitFor(TDuration::Seconds(10), "Wait query running", [&](TString& error) {
            const auto& result = ExecQuery("SELECT Status FROM `.sys/streaming_queries`");
            UNIT_ASSERT_VALUES_EQUAL(result.size(), 1);

            TString status;
            CheckScriptResult(result[0], 1, 1, [&](TResultSetParser& resultSet) {
                status = resultSet.ColumnParser("Status").GetOptionalUtf8().value_or("");
            });

            error = TStringBuilder() << "Query status: " << status;
            return status == "RUNNING";
        });

        DropTopic(topic);
        isTopicDropped = true;

        Sleep(TDuration::Seconds(3));

        std::random_device rng;
        for (;;) {
            const auto& result = ExecQuery("SELECT RetryCount, SuspendedUntil, Issues FROM `.sys/streaming_queries`");
            UNIT_ASSERT_VALUES_EQUAL(result.size(), 1);
            bool ok = false;
            CheckScriptResult(result[0], 3, 1, [&](TResultSetParser& resultSet) {
                Cerr << "Now " << TInstant::Now();
                if (auto suspendedUntil = resultSet.ColumnParser("SuspendedUntil").GetOptionalTimestamp()) {
                    Cerr << " SuspendedUntil " << *suspendedUntil;
                    ok = *suspendedUntil > TInstant::Now() + TDuration::MilliSeconds(500);
                    UNIT_ASSERT(*suspendedUntil);
                }
                if (auto retryCount = resultSet.ColumnParser("RetryCount").GetOptionalUint64()) {
                    Cerr << " RetryCount " << *retryCount;
                    if (*retryCount < 1) {
                        ok = false;
                    }
                } else {
                    ok = false;
                }
                if (auto issues = resultSet.ColumnParser("Issues").GetOptionalUtf8()) {
                    Cerr << " Issues " << *issues;
                }
                Cerr << Endl;
            });
            if (ok) {
                break;
            }
            Sleep(TDuration::MilliSeconds(50 + (rng() % 100)));   // 100+-50ms
        }

        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY `{query_name}` SET (RUN = FALSE);)", "query_name"_a = queryName));

        {
            const auto& result = ExecQuery("SELECT Status FROM `.sys/streaming_queries`");
            UNIT_ASSERT_VALUES_EQUAL(result.size(), 1);
            CheckScriptResult(result[0], 1, 1, [&](TResultSetParser& resultSet) {
                UNIT_ASSERT_VALUES_EQUAL(*resultSet.ColumnParser("Status").GetOptionalUtf8(), "STOPPED");
            });
        }

        ExecQuery(fmt::format(R"(
            DROP STREAMING QUERY `{query_name}`;)", "query_name"_a = queryName));

        CheckScriptExecutionsCount(0, 0);
    }

    Y_UNIT_TEST_F(StreamingQueryDdlRetriesUnderSchemeShardRestarts, TStreamingWithSchemaSecretsTestFixture) {
        NodeCount = 5;
        LogSettings.Freeze = true;
        auto& appConfig = SetupAppConfig();
        // NewRBO falls back when type-checking the topic INSERT ... SELECT * body.
        // Avoid the extra compilation overhead in this DDL retry stress test.
        // FIXME: Re-enable NewRBO once this body compiles without fallback.
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(false);
        appConfig.MutableFeatureFlags()->SetEnableStreamingQuerySchemeOperations(true);

        constexpr char inputTopicName[] = "streamingQueryDdlRetriesInputTopic";
        constexpr char outputTopicName[] = "streamingQueryDdlRetriesOutputTopic";
        constexpr char pqSourceName[] = "sourceName";
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName);
        CreatePqSource(pqSourceName);

        // Stop fault injection so outstanding retries have a stable recovery window.
        GetRuntime().Register(new TTabletKiller(Tests::SchemeRoot, TDuration::MilliSeconds(500), 20));

        constexpr ui64 queriesCount = 1000;
        constexpr ui64 inflightLimit = 250;

        const auto executeQuery = [queryClient = GetQueryClient()](const std::string& query) {
            // Retry each DDL separately if a committed scheme transaction loses its reply.
            return queryClient->RetryQuery([query](TQueryClient& client) {
                return client
                    .ExecuteQuery(
                        query, TTxControl::NoTx(), TExecuteQuerySettings().RetrySettings(TRetryOperationSettings().MaxRetries(/* value */ 0)))
                    .Apply([](const TAsyncExecuteQueryResult& future) -> TStatus {
                        const auto& result = future.GetValue();
                        const TString issues(result.GetIssues().ToOneLineString());

                        if (result.GetStatus() == EStatus::PRECONDITION_FAILED) {
                            if (issues.Contains("Streaming query already under operation") || issues.Contains("path version mistmach") ||
                                issues.Contains("path exists but creating right now") || issues.Contains("path is under operation") ||
                                issues.Contains("path is being deleted right now")) {
                                return TStatus(EStatus::UNAVAILABLE, NYdb::NIssue::TIssues(result.GetIssues()));
                            }
                        } else if (result.GetStatus() == EStatus::SCHEME_ERROR) {
                            if (issues.Contains("already exists")) {
                                return TStatus(EStatus::UNAVAILABLE, NYdb::NIssue::TIssues(result.GetIssues()));
                            }
                        }

                        return result;
                    });
            }, TRetryOperationSettings().Idempotent(/* value */ true).MaxRetries(/* value */ 100).MaxTimeout(TDuration::Minutes(/* m */ 2)));
        };

        std::vector<TAsyncStatus> results;
        results.reserve(queriesCount);
        std::vector<NThreading::TFuture<void>> futures;
        futures.reserve(inflightLimit);
        for (ui64 i = 0; i < queriesCount; ++i) {
            const auto createQuery = fmt::format(R"(
                CREATE STREAMING QUERY IF NOT EXISTS `query_{i}` WITH (RUN = FALSE) AS
                DO BEGIN
                    INSERT INTO `{source}`.`{output_topic}` SELECT * FROM `{source}`.`{input_topic}`;
                END DO;)", "i"_a = i, "source"_a = pqSourceName, "output_topic"_a = outputTopicName, "input_topic"_a = inputTopicName);
            const auto alterQuery = fmt::format("ALTER STREAMING QUERY IF EXISTS `query_{i}` SET (RUN = FALSE);", "i"_a = i);
            const auto dropQuery = fmt::format("DROP STREAMING QUERY IF EXISTS `query_{i}`;", "i"_a = i);

            auto result = executeQuery(createQuery);

            for (const auto& query : { alterQuery, dropQuery }) {
                result = result.Apply([executeQuery, query](const TAsyncStatus& future) -> TAsyncStatus {
                    if (!future.GetValue().IsSuccess()) {
                        return future;
                    }

                    return executeQuery(query);
                });
            }

            results.emplace_back(std::move(result));
            futures.emplace_back(results.back().IgnoreResult());

            if (futures.size() >= inflightLimit) {
                NThreading::WaitAny(futures).Wait(TDuration::Seconds(10));

                // O(queriesCount * inflightLimit) but ok for test
                std::vector<NThreading::TFuture<void>> newFutures;
                newFutures.reserve(futures.size());
                for (const auto& future : futures) {
                    if (!future.HasValue()) {
                        newFutures.emplace_back(future);
                    }
                }

                futures = std::move(newFutures);
            }
        }

        for (ui64 i = 0; i < queriesCount; ++i) {
            const auto result = results[i].ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToOneLineString());
        }
    }

    Y_UNIT_TEST_F(StreamingQueryRestartAfterShutdown, TStreamingTestFixture) {
        ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");

        constexpr char inputTopicName[] = "streamingQueryRestartAfterShutdownInputTopic";
        constexpr char outputTopicName[] = "streamingQueryRestartAfterShutdownOutputTopic";
        CreateScopedTopicExt(inputTopicName, NTopic::TCreateTopicSettings().PartitioningSettings(2, 2));
        CreateScopedTopic(outputTopicName);

        constexpr char pqSourceName[] = "sourceName";
        CreatePqSource(pqSourceName);

        constexpr char queryName[] = "streamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                INSERT INTO `{pq_source}`.`{output_topic}`
                SELECT * FROM `{pq_source}`.`{input_topic}`
            END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName,
            "output_topic"_a = outputTopicName));

        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));

        WriteTopicMessage(inputTopicName, "key1value1");
        ReadTopicMessage(outputTopicName, "key1value1");
        Sleep(TDuration::Seconds(2));   // Wait for checkpoint

        // Finish query like shutdown
        {
            const auto& edgeActor = GetRuntime().AllocateEdgeActor();
            const auto& proxyId = MakeKqpProxyID(GetRuntime().GetFirstNodeId());

            auto listRequest = std::make_unique<TEvKqp::TEvListSessionsRequest>();
            auto& listRequestProto = listRequest->Record;
            listRequestProto.AddColumns(NSysView::Schema::QuerySessions::SessionId::ColumnId);
            listRequestProto.SetFreeSpace(std::numeric_limits<i64>::max());
            listRequestProto.SetTenantName(GetRuntime().GetAppData().TenantName);
            GetRuntime().Send(proxyId, edgeActor, listRequest.release());
            auto sessionsEv = GetRuntime().GrabEdgeEvent<TEvKqp::TEvListSessionsResponse>(edgeActor, TEST_OPERATION_TIMEOUT);
            UNIT_ASSERT(sessionsEv);

            const auto& sessionsProto = sessionsEv->Get()->Record.GetSessions();
            UNIT_ASSERT_GE(sessionsProto.size(), 1);

            for (const auto& session : sessionsProto) {
                auto closeRequest = std::make_unique<TEvKqp::TEvCloseSessionRequest>();
                closeRequest->Record.MutableRequest()->SetSessionId(session.GetSessionId());
                GetRuntime().Send(proxyId, edgeActor, closeRequest.release());
            }

            Sleep(TDuration::Seconds(2));
        }

        const auto& result = ExecQuery("SELECT RetryCount FROM `.sys/streaming_queries`");
        UNIT_ASSERT_VALUES_EQUAL(result.size(), 1);
        CheckScriptResult(result[0], 1, 1, [&](TResultSetParser& resultSet) {
            UNIT_ASSERT_VALUES_EQUAL(*resultSet.ColumnParser("RetryCount").GetOptionalUint64(), 1);
        });

        const auto disposition = TInstant::Now();
        WriteTopicMessage(inputTopicName, "key2value2");
        ReadTopicMessage(outputTopicName, "key2value2", disposition);
    }

    Y_UNIT_TEST_F(StreamingQueryWithTwoGroupByHops, TStreamingTestFixture) {
        ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");

        constexpr char inputTopicName[] = "streamingQueryWithTwoGroupByHopsInputTopic";
        constexpr char outputTopicName1[] = "streamingQueryWithTwoGroupByHopsOutputTopic1";
        constexpr char outputTopicName2[] = "streamingQueryWithTwoGroupByHopsOutputTopic2";
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName1);
        CreateScopedTopic(outputTopicName2);

        constexpr char pqSourceName[] = "sourceName";
        CreatePqSource(pqSourceName);

        constexpr char queryName[] = "streamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                $pq_source = SELECT * FROM `{pq_source}`.`{input_topic}` WITH (
                    FORMAT = "json_each_row",
                    SCHEMA (
                        time String NOT NULL,
                        key1 String,
                        key2 String
                    )
                );

                $grouped1 = SELECT
                    key_1,
                    CAST(SOME(time) AS String) AS time,
                    CAST(COUNT(*) AS String) AS count
                FROM $pq_source
                GROUP BY
                    HOP (CAST(time AS Timestamp), "PT1H", "PT1H", "PT0H"),
                    (key1 || "-k1") AS key_1;

                $grouped2 = SELECT
                    key_2,
                    CAST(SOME(time) AS String) AS time,
                    CAST(COUNT(*) AS String) AS count
                FROM $pq_source
                GROUP BY
                    HOP (CAST(time AS Timestamp), "PT1H", "PT1H", "PT0H"),
                    (key2 || "-k2") AS key_2;

                INSERT INTO `{pq_source}`.`{output_topic1}`
                SELECT Unwrap(key_1 || "-" || time || "-" || count) FROM $grouped1;

                INSERT INTO `{pq_source}`.`{output_topic2}`
                SELECT Unwrap(key_2 || "-" || time || "-" || count) FROM $grouped2;
            END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName,
            "output_topic1"_a = outputTopicName1, "output_topic2"_a = outputTopicName2));

        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));

        WriteTopicMessages(inputTopicName, {
                                               R"({"time": "2025-08-24T00:00:00.000000Z", "key1": "A", "key2": "X"})",
                                               R"({"time": "2025-08-25T00:00:00.000000Z", "key1": "B", "key2": "Y"})",
                                           });
        ReadTopicMessage(outputTopicName1, "A-k1-2025-08-24T00:00:00.000000Z-1");
        ReadTopicMessage(outputTopicName2, "X-k2-2025-08-24T00:00:00.000000Z-1");

        ValidateStreamingQueryAst(queryName, AstChecker(/* txCount */ 1, /* stagesCount */ 3));

        Sleep(TDuration::Seconds(1));   // wait for checkpoint commit

        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY `{query_name}` SET (RUN = FALSE);)", "query_name"_a = queryName));

        const auto disposition = TInstant::Now();
        WriteTopicMessage(inputTopicName, R"({"time": "2025-08-26T00:00:00.000000Z", "key1": "C", "key2": "Z"})");
        Sleep(TDuration::Seconds(1));

        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY `{query_name}` SET (RUN = TRUE);)", "query_name"_a = queryName));
        CheckScriptExecutionsCount(2, 1);

        ReadTopicMessage(outputTopicName1, "B-k1-2025-08-25T00:00:00.000000Z-1", disposition);
        ReadTopicMessage(outputTopicName2, "Y-k2-2025-08-25T00:00:00.000000Z-1", disposition);
    }

    Y_UNIT_TEST_F(StreamingQueryWithTwoGroupByHopsOnSameKey, TStreamingTestFixture) {
        ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");

        constexpr char inputTopicName[] = "streamingQueryWithTwoGroupByHopsOnSameKeyInputTopic";
        constexpr char outputTopicName1[] = "streamingQueryWithTwoGroupByHopsOnSameKeyOutputTopic1";
        constexpr char outputTopicName2[] = "streamingQueryWithTwoGroupByHopsOnSameKeyOutputTopic2";
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName1);
        CreateScopedTopic(outputTopicName2);

        constexpr char pqSourceName[] = "sourceName";
        CreatePqSource(pqSourceName);

        constexpr char queryName[] = "streamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                $pq_source = SELECT * FROM `{pq_source}`.`{input_topic}` WITH (
                    FORMAT = "json_each_row",
                    SCHEMA (
                        time1 String NOT NULL,
                        time2 String NOT NULL,
                        key String
                    )
                );

                $grouped1 = SELECT
                    key,
                    SOME(time1) AS time1,
                    CAST(COUNT(*) AS String) AS count
                FROM $pq_source
                GROUP BY
                    HOP (CAST(time1 AS Timestamp), "PT1H", "PT1H", "PT0H"),
                    key;

                $grouped2 = SELECT
                    key,
                    SOME(time2) AS time2,
                    CAST(COUNT(*) AS String) AS count
                FROM $pq_source
                GROUP BY
                    HOP (CAST(time2 AS Timestamp), "PT1H", "PT1H", "PT0H"),
                    key;

                INSERT INTO `{pq_source}`.`{output_topic1}`
                SELECT Unwrap(key || "-" || time1 || "-" || count) FROM $grouped1;

                INSERT INTO `{pq_source}`.`{output_topic2}`
                SELECT Unwrap(key || "-" || time2 || "-" || count) FROM $grouped2;
            END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName,
            "output_topic1"_a = outputTopicName1, "output_topic2"_a = outputTopicName2));

        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));

        WriteTopicMessages(inputTopicName, {
                                               R"({"time1": "2025-08-24T00:00:00.000000Z", "time2": "2028-08-24T00:00:00.000000Z", "key": "A"})",
                                               R"({"time1": "2025-08-25T00:00:00.000000Z", "time2": "2028-08-25T00:00:00.000000Z", "key": "B"})",
                                           });
        ReadTopicMessage(outputTopicName1, "A-2025-08-24T00:00:00.000000Z-1");
        ReadTopicMessage(outputTopicName2, "A-2028-08-24T00:00:00.000000Z-1");

        ValidateStreamingQueryAst(queryName, AstChecker(/* txCount */ 1, /* stagesCount */ 3));

        Sleep(TDuration::Seconds(1));   // wait for checkpoint commit

        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY `{query_name}` SET (RUN = FALSE);)", "query_name"_a = queryName));

        const auto disposition = TInstant::Now();
        WriteTopicMessage(inputTopicName, R"({"time1": "2025-08-26T00:00:00.000000Z", "time2": "2028-08-26T00:00:00.000000Z", "key": "C"})");
        Sleep(TDuration::Seconds(1));

        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY `{query_name}` SET (RUN = TRUE);)", "query_name"_a = queryName));
        CheckScriptExecutionsCount(2, 1);

        ReadTopicMessage(outputTopicName1, "B-2025-08-25T00:00:00.000000Z-1", disposition);
        ReadTopicMessage(outputTopicName2, "B-2028-08-25T00:00:00.000000Z-1", disposition);
    }

    Y_UNIT_TEST_F(TableMode, TStreamingTestFixture) {
        InternalInitFederatedQuerySetupFactory = true;

        auto& config = SetupAppConfig();
        config.MutableFeatureFlags()->SetEnableTopicsSqlIoOperations(true);
        config.MutablePQConfig()->SetRequireCredentialsInNewProtocol(true);

        constexpr char topic[] = "tableMode";

        ui32 partitionCount = 4;
        CreateTopic(topic, NTopic::TCreateTopicSettings().PartitioningSettings(partitionCount, partitionCount), /* local */ true);

        for (ui32 i = 0; i < partitionCount; ++i) {
            WriteTopicMessage(topic, "data", i, /* local */ true);
        }
        Sleep(TDuration::Seconds(1));

        const auto& result1 = ExecQuery(fmt::format(R"(SELECT * FROM `{topic}`)", "topic"_a = topic));
        CheckScriptResult(result1[0], 1, partitionCount, [&](TResultSetParser& resultSet) {
            UNIT_ASSERT_VALUES_EQUAL(resultSet.ColumnParser(0).GetString(), "data");
        });

        const auto& result2 = ExecQuery(fmt::format(R"(SELECT * FROM `{topic}` LIMIT 1)", "topic"_a = topic));
        CheckScriptResult(result2[0], 1, 1, [&](TResultSetParser& resultSet) {
            UNIT_ASSERT_VALUES_EQUAL(resultSet.ColumnParser(0).GetString(), "data");
        });

        const auto& result3 = ExecQuery(fmt::format(R"(SELECT * FROM `{topic}` WITH(STREAMING="FALSE"))", "topic"_a = topic));
        CheckScriptResult(result3[0], 1, partitionCount, [&](TResultSetParser& resultSet) {
            UNIT_ASSERT_VALUES_EQUAL(resultSet.ColumnParser(0).GetString(), "data");
        });
    }

    Y_UNIT_TEST_F(UnionAllTwoTopics, TStreamingTestFixture) {
        constexpr char inputTopicName1[] = "unionAllTwoTopicsInputTopic1";
        constexpr char inputTopicName2[] = "unionAllTwoTopicsInputTopic2";
        constexpr char outputTopicName[] = "unionAllTwoTopicsOutputTopic";
        CreateScopedTopic(inputTopicName1);
        CreateScopedTopic(inputTopicName2);
        CreateScopedTopic(outputTopicName);

        constexpr char pqSourceName[] = "sourceName";
        CreatePqSource(pqSourceName);

        constexpr char queryName[] = "streamingQuery";
        ExecQuery(fmt::format(
            R"sql(
                CREATE STREAMING QUERY `{query_name}` AS
                DO BEGIN
                    INSERT INTO `{pq_source}`.`{output_topic}`
                    SELECT key || value AS result FROM `{pq_source}`.`{input_topic1}` WITH (
                        FORMAT = "json_each_row",
                        SCHEMA (
                            key String NOT NULL,
                            value String NOT NULL
                        )
                    )
                    UNION ALL
                    SELECT key || value AS result FROM `{pq_source}`.`{input_topic2}` WITH (
                        FORMAT = "json_each_row",
                        SCHEMA (
                            key String NOT NULL,
                            value String NOT NULL
                        )
                    )
                END DO;
            )sql", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "input_topic1"_a = inputTopicName1,
            "input_topic2"_a = inputTopicName2, "output_topic"_a = outputTopicName));

        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));

        WriteTopicMessage(inputTopicName1, R"({"key": "topic1_", "value": "key1"})");
        WriteTopicMessage(inputTopicName2, R"({"key": "topic2_", "value": "key2"})");

        ReadTopicMessages(outputTopicName, { "topic1_key1", "topic2_key2" }, TInstant::Now() - TDuration::Seconds(100), /* sort */ true);

        ExecQuery(fmt::format(
            R"sql(
                ALTER STREAMING QUERY `{query_name}` SET (RUN = FALSE);
            )sql", "query_name"_a = queryName));
    }

    Y_UNIT_TEST_F(UnionAllTopicWithItself, TStreamingTestFixture) {
        constexpr char inputTopicName[] = "unionAllTopicWithItselfInputTopic";
        constexpr char outputTopicName[] = "unionAllTopicWithItselfOutputTopic";
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName);

        constexpr char pqSourceName[] = "sourceName";
        CreatePqSource(pqSourceName);

        constexpr char queryName[] = "streamingQuery";
        ExecQuery(fmt::format(
            R"sql(
                CREATE STREAMING QUERY `{query_name}` AS
                DO BEGIN
                    INSERT INTO `{pq_source}`.`{output_topic}`
                    SELECT key || value AS result FROM `{pq_source}`.`{input_topic}` WITH (
                        FORMAT = "json_each_row",
                        SCHEMA (
                            key String NOT NULL,
                            value String NOT NULL
                        )
                    )
                    UNION ALL
                    SELECT key || value || "_dup" AS result FROM `{pq_source}`.`{input_topic}` WITH (
                        FORMAT = "json_each_row",
                        SCHEMA (
                            key String NOT NULL,
                            value String NOT NULL
                        )
                    )
                END DO;
            )sql", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName,
            "output_topic"_a = outputTopicName));

        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));

        WriteTopicMessage(inputTopicName, R"({"key": "k", "value": "v"})");

        ReadTopicMessages(outputTopicName, { "kv", "kv_dup" }, TInstant::Now() - TDuration::Seconds(100), /* sort */ true);

        ExecQuery(fmt::format(
            R"sql(
                ALTER STREAMING QUERY `{query_name}` SET (RUN = FALSE);
            )sql", "query_name"_a = queryName));
    }

    Y_UNIT_TEST_F(StreamingQueryWithFlattenListBy, TStreamingTestFixture) {
        constexpr char inputTopicName[] = "streamingQueryWithFlattenListByInputTopic";
        constexpr char outputTopicName[] = "streamingQueryWithFlattenListByOutputTopic";
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName);

        constexpr char pqSourceName[] = "sourceName";
        CreatePqSource(pqSourceName);

        constexpr char queryName[] = "streamingQuery";
        ExecQuery(fmt::format(R"sql(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                INSERT INTO `{pq_source}`.`{output_topic}`
                SELECT Item FROM `{pq_source}`.`{input_topic}`
                FLATTEN LIST BY (String::SplitToList(Data, ",") AS Item)
            END DO;)sql", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName,
            "output_topic"_a = outputTopicName));

        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));

        WriteTopicMessage(inputTopicName, "A,B,C,D,E");
        ReadTopicMessages(outputTopicName, { "A", "B", "C", "D", "E" });
    }

    Y_UNIT_TEST_F(StreamingQueryWithOffsetAndLimit, TStreamingTestFixture) {
        constexpr char inputTopicName[] = "streamingQueryWithOffsetAndLimitInputTopic";
        constexpr char outputTopicName[] = "streamingQueryWithOffsetAndLimitOutputTopic";
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName);

        constexpr char pqSourceName[] = "sourceName";
        CreatePqSource(pqSourceName);

        constexpr char queryName[] = "streamingQuery";
        ExecQuery(fmt::format(R"sql(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                PRAGMA ydb.OptValidateStreamingCheckpoints = "FALSE";
                INSERT INTO `{pq_source}`.`{output_topic}`
                SELECT * FROM `{pq_source}`.`{input_topic}`
                LIMIT 1 OFFSET 1
            END DO;)sql", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName,
            "output_topic"_a = outputTopicName));

        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));

        WriteTopicMessages(inputTopicName, { "A", "B", "C" });
        ReadTopicMessage(outputTopicName, "B");

        Sleep(TDuration::Seconds(1));
        CheckScriptExecutionsCount(1, 0);
    }

    Y_UNIT_TEST_TWIN_F(StreamingQueryWithProcess, EnableKqpConstraintsTransformer, TStreamingTestFixture) {
        SetupAppConfig().MutableFeatureFlags()->SetEnableKqpConstraintsTransformer(EnableKqpConstraintsTransformer);
        ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");

        const auto inputTopicName = MakeExternalName("streamingQueryWithProcessInputTopic");
        const auto outputTopicName = MakeExternalName("streamingQueryWithProcessOutputTopic");
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName);

        constexpr char pqSourceName[] = "sourceName";
        CreatePqSource(pqSourceName);

        constexpr char queryName[] = "streamingQuery";
        ExecQuery(fmt::format(R"sql(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                {opt_pragma};

                $s = SELECT Data || "-1" AS D1, Data || "-2" AS D2 FROM `{pq_source}`.`{input_topic}` LIMIT 1;

                $serialize_json = ($input)->{{
                    $serialize = YQL::Udf(AsAtom("ClickHouseClient.SerializeFormat"), Void(), TupleType(TupleType(TypeOf($input))), AsAtom("json_each_row"));
                    return Yql::Map($serialize($input), ($out)->(<|Data: $out|>));
                }};

                $p = PROCESS $s USING $serialize_json(TableRows());

                INSERT INTO `{pq_source}`.`{output_topic}`
                SELECT Unwrap(Data) FROM $p WHERE Data IS NOT NULL;
            END DO;)sql", "opt_pragma"_a = EnableKqpConstraintsTransformer ? "PRAGMA ydb.OptValidateStreamingConstraints = \"false\";" : "",
            "query_name"_a = queryName, "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName, "output_topic"_a = outputTopicName));

        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));

        WriteTopicMessage(inputTopicName, "X");
        ReadTopicMessage(outputTopicName, "{\"D1\":\"X-1\",\"D2\":\"X-2\"}\n");

        WaitStreamingQueryStatus(queryName, "COMPLETED");
        CheckScriptExecutionsCount(1, 0);
    }

    Y_UNIT_TEST_TWIN_F(StreamingQueryWithCdcReading, UseLocalTopics, TStreamingTestFixture) {
        InternalInitFederatedQuerySetupFactory = true;

        auto& config = SetupAppConfig();
        config.MutableFeatureFlags()->SetEnableTopicsSqlIoOperations(UseLocalTopics);

        const auto outputTopic = MakeExternalName("outputTopicName");
        CreateScopedTopicExt(outputTopic, std::nullopt, UseLocalTopics);

        constexpr char outPqSource[] = "outSourceName";
        CreatePqSource(outPqSource);

        constexpr char inputPqSource[] = "inputSourceName";
        ExecQuery(fmt::format(
            R"sql(
                CREATE EXTERNAL DATA SOURCE `{pq_source}` WITH (
                    SOURCE_TYPE = "Ydb",
                    LOCATION = "{pq_location}",
                    DATABASE_NAME = "{pq_database_name}",
                    AUTH_METHOD = "NONE"
                );
            )sql", "pq_source"_a = inputPqSource, "pq_location"_a = GetInternalDriver()->GetConfig().GetEndpoint(),
            "pq_database_name"_a = GetInternalDriver()->GetConfig().GetDatabase()));

        constexpr char tableName[] = "tableName";
        ExecQuery(fmt::format(R"sql(
            CREATE TABLE `{t}` (
                id String NOT NULL,
                val Int64 NOT NULL,
                PRIMARY KEY (id)
            );
        )sql", "t"_a = tableName));

        constexpr char changefeedName[] = "changelog";
        ExecQuery(fmt::format(R"sql(
            ALTER TABLE `{t}` ADD CHANGEFEED `{c}` WITH (
                MODE = 'NEW_AND_OLD_IMAGES',
                FORMAT = 'JSON',
                RETENTION_PERIOD = Interval('PT1H')
            );
        )sql", "t"_a = tableName, "c"_a = changefeedName));

        constexpr char queryName[] = "streamingQuery";
        ExecQuery(fmt::format(R"sql(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                $messages = SELECT
                    Unwrap(Yson::ConvertTo(
                        Data, Struct<
                            newImage: Struct<val: Int64>,
                            oldImage: Yson?,
                            key: Tuple<String>
                        >
                    )) AS Parsed
                FROM {input_source}`{table}/{changefeed}`
                WITH (
                    FORMAT = json_as_string,
                    SCHEMA (
                        Data Json
                    )
                );

                INSERT INTO {output_source}`{output_name}`
                SELECT
                    ToBytes(Unwrap(Yson2::SerializeJson(Yson::From(AsStruct(
                        String::Base64Decode(Parsed.key.0) AS id,
                        Parsed.newImage.val AS val
                    )))))
                FROM $messages
                WHERE Parsed.oldImage IS NULL
            END DO;)sql", "table"_a = tableName, "changefeed"_a = changefeedName, "output_name"_a = outputTopic,
            "input_source"_a = UseLocalTopics ? TStringBuilder() : TStringBuilder() << inputPqSource << ".",
            "output_source"_a = UseLocalTopics ? TStringBuilder() : TStringBuilder() << outPqSource << ".", "query_name"_a = queryName));

        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));

        ExecQuery(fmt::format(R"sql(
            UPSERT INTO `{t}`(id, val) VALUES ("X", 42);
            UPSERT INTO `{t}`(id, val) VALUES ("X", 13);
        )sql", "t"_a = tableName));

        ReadTopicMessage(outputTopic, R"({"id":"X","val":42})", TInstant::Now() - TDuration::Seconds(100), UseLocalTopics);
    }

    Y_UNIT_TEST_F(ReadTopicSchemaWithYdbPrefixIsProhibited, TStreamingTestFixture) {
        const std::string sourceName = "schema_with_ydb_prefix_source";
        CreatePqSource(sourceName);

        const std::string topicName = "schema_with_ydb_prefix_topic";
        CreateScopedTopic(topicName);

        // Schema column name starting with __ydb_ should be rejected
        ExecQuery(fmt::format(R"(
            SELECT * FROM `{source}`.`{topic}` WITH (
                FORMAT = "json_each_row",
                SCHEMA (
                    __ydb_my_field String NOT NULL,
                    value String NOT NULL
                )
            )
            LIMIT 1;)", "source"_a = sourceName, "topic"_a = topicName), EStatus::GENERIC_ERROR,
            "names starting with '__ydb_' are reserved for system columns");
    }

    Y_UNIT_TEST_F(StreamingQueryInvalidationAfterCreation, TStreamingTestFixture) {
        ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");

        constexpr char inputTopicName[] = "streamingQueryInvalidationAfterCreationInputTopic1";
        constexpr char outputTopicName[] = "streamingQueryInvalidationAfterCreationOutputTopic";
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName);

        constexpr char pqSourceName[] = "sourceName";
        CreatePqSource(pqSourceName);

        constexpr char queryName[] = "streamingQuery";
        ExecQuery(fmt::format(
            R"sql(
                CREATE STREAMING QUERY `{query_name}` AS
                DO BEGIN
                    INSERT INTO `{pq_source}`.`{output_topic}`
                    SELECT * FROM `{pq_source}`.`{input_topic}`;
                END DO;
            )sql", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName,
            "output_topic"_a = outputTopicName));

        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));

        WriteTopicMessage(inputTopicName, "test_message");
        ReadTopicMessage(outputTopicName, "test_message");

        constexpr ui64 changesCount = 10;
        for (ui64 i = 0; i < changesCount; ++i) {
            ExecQuery(fmt::format(
                          R"sql(
                    ALTER STREAMING QUERY `{query_name}` SET (FORCE = TRUE) AS
                    DO BEGIN
                        PRAGMA ydb.OverridePlanner = "invalid";
                        INSERT INTO `{pq_source}`.`{output_topic}`
                        SELECT * FROM `{pq_source}`.`{input_topic}`;
                    END DO;
                )sql", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName,
                          "output_topic"_a = outputTopicName), EStatus::GENERIC_ERROR, "Invalid override planner settings");
        }

        {
            const auto& result = ExecQuery("SELECT Status, Issues FROM `.sys/streaming_queries`");
            UNIT_ASSERT_VALUES_EQUAL(result.size(), 1);

            CheckScriptResult(result[0], 2, 1, [&](TResultSetParser& resultSet) {
                UNIT_ASSERT_STRING_CONTAINS(
                    resultSet.ColumnParser("Issues").GetOptionalUtf8().value_or(""), "Invalid override planner settings");
                UNIT_ASSERT_VALUES_EQUAL(resultSet.ColumnParser("Status").GetOptionalUtf8().value_or(""), "FAILED");
            });
        }

        {
            const auto& result = ExecQuery("SELECT COUNT(*) AS count FROM `.metadata/script_executions`");
            UNIT_ASSERT_VALUES_EQUAL(result.size(), 1);

            CheckScriptResult(result[0], 1, 1, [&](TResultSetParser& resultSet) {
                UNIT_ASSERT_VALUES_EQUAL(resultSet.ColumnParser("count").GetUint64(), std::min(changesCount, static_cast<ui64>(4)));
            });
        }
    }

    Y_UNIT_TEST_TWIN_F(StreamingQueryPlanningFailure, DisableCheckpoints, TStreamingTestFixture) {
        auto& appConfig = SetupAppConfig();
        appConfig.MutableTableServiceConfig()->MutableResourceManager()->SetComputeActorsCount(500);
        appConfig.MutableQueryServiceConfig()->SetQueryArtifactsCompressionMethod("zstd_6");
        appConfig.MutableQueryServiceConfig()->SetQueryArtifactsCompressionMinSize(0);

        ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");

        constexpr ui32 partitionCount = 1000;
        const auto inputTopicName = MakeExternalName("createAndAlterStreamingQueryInputTopic");
        const auto outputTopicName = MakeExternalName("createAndAlterStreamingQueryOutputTopic");
        CreateScopedTopicExt(inputTopicName, NTopic::TCreateTopicSettings().PartitioningSettings(partitionCount, partitionCount));
        CreateScopedTopic(outputTopicName);

        constexpr char pqSourceName[] = "sourceName";
        CreatePqSource(pqSourceName);

        constexpr char queryName[] = "streamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                PRAGMA ydb.MaxTasksPerStage = "1000";
                PRAGMA ydb.DisableCheckpoints = "{disable_checkpoints}";
                PRAGMA ydb.OverridePlanner = @@ [
                    {{ "tx": 0, "stage": 0, "tasks": 1000 }}
                ] @@;

                INSERT INTO `{pq_source}`.`{output_topic}`
                SELECT Data FROM `{pq_source}`.`{input_topic}`
                GROUP BY Data, HOP(CurrentUtcTimestamp(TableRow()), "PT10S", "PT10S", "PT10S");
            END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName,
                      "output_topic"_a = outputTopicName, "disable_checkpoints"_a = DisableCheckpoints ? "TRUE" : "FALSE"),
            DisableCheckpoints ? EStatus::SUCCESS : EStatus::PRECONDITION_FAILED,
            DisableCheckpoints ? "" : "Not enough resources to execute query");

        if (!DisableCheckpoints) {
            const auto& result = ExecQuery("SELECT Status, RetryCount, SuspendedUntil FROM `.sys/streaming_queries`");
            UNIT_ASSERT_VALUES_EQUAL(result.size(), 1);
            CheckScriptResult(result[0], 3, 1, [&](TResultSetParser& resultSet) {
                UNIT_ASSERT_VALUES_EQUAL(*resultSet.ColumnParser("Status").GetOptionalUtf8(), "FAILED");
                UNIT_ASSERT_VALUES_EQUAL(*resultSet.ColumnParser("RetryCount").GetOptionalUint64(), 0);
                UNIT_ASSERT(!resultSet.ColumnParser("SuspendedUntil").GetOptionalTimestamp());
            });
            return;
        }

        WaitFor(TDuration::Seconds(60), "wait streaming query issues", [&](TString& error) {
            const auto& result = ExecQuery("SELECT Status, Issues FROM `.sys/streaming_queries`");
            UNIT_ASSERT_VALUES_EQUAL(result.size(), 1);

            bool hasIssues = false;
            CheckScriptResult(result[0], 2, 1, [&](TResultSetParser& resultSet) {
                const TString issuesJson = resultSet.ColumnParser("Issues").GetOptionalUtf8().value_or("");
                hasIssues = issuesJson.contains("Previous query retries") && issuesJson.contains("Not enough resources to execute query");
                error = TStringBuilder() << "issues: " << issuesJson;

                const auto status = *resultSet.ColumnParser("Status").GetOptionalUtf8();
                if (!IsIn({ "RUNNING", "SUSPENDED" }, status)) {
                    UNIT_FAIL("Unexpected query status: " << status);
                }
            });

            return hasIssues;
        });
    }

    Y_UNIT_TEST_TWIN_F(StreamingQueryRestartsWhenUpsertTableDeletedWhileRunning, RecreateTable, TStreamingTestFixture) {
        ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");

        constexpr char inputTopicName[] = "sqRestartsUpsertMissingTableRuntimeInputTopic";
        constexpr char pqSourceName[] = "sqRestartsUpsertMissingTableRuntimePqSource";
        constexpr char outputTableName[] = "sqRestartsUpsertMissingTableRuntime";
        constexpr char queryName[] = "sqRestartsUpsertMissingTableRuntimeQuery";

        CreateScopedTopic(inputTopicName);
        CreatePqSource(pqSourceName);

        const auto createTable = fmt::format(R"(
            CREATE TABLE `{output_table}` (
                Key String NOT NULL,
                Value String NOT NULL,
                PRIMARY KEY (Key)
            );)", "output_table"_a = outputTableName);
        ExecQuery(createTable);

        const TString outputTablePath = TStringBuilder() << "/Root/" << outputTableName;
        const auto tableDesc = GetLocalFlatMsgBusPQClient()->Ls(outputTablePath);
        const auto& tableSelf = tableDesc->Record.GetPathDescription().GetSelf();
        const TTableId savedTableId(tableSelf.GetSchemeshardId(), tableSelf.GetPathId(), tableSelf.GetVersion().GetTableSchemaVersion());

        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                UPSERT INTO `{output_table}`
                SELECT * FROM `{pq_source}`.`{input_topic}` WITH (
                    FORMAT = json_each_row,
                    SCHEMA (
                        Key String NOT NULL,
                        Value String NOT NULL
                    )
                )
            END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName,
            "output_table"_a = outputTableName));

        CheckScriptExecutionsCount(1, 1);
        Sleep(TDuration::Seconds(1));

        WriteTopicMessage(inputTopicName, R"({"Key": "key1", "Value": "value1"})");
        Sleep(TDuration::Seconds(1));   // wait for checkpoint commit
        CheckTable(*this, outputTableName, { { "key1", "value1" } });

        ExecQuery(fmt::format(R"(DROP TABLE `{output_table}`;)", "output_table"_a = outputTableName));
        if (RecreateTable) {
            ExecQuery(createTable);
            const auto recreatedTableDesc = GetLocalFlatMsgBusPQClient()->Ls(outputTablePath);
            UNIT_ASSERT_UNEQUAL(recreatedTableDesc->Record.GetPathDescription().GetSelf().GetPathId(), savedTableId.PathId.LocalPathId);
        }

        // Trigger another batch so the write actor tries to write to the now-deleted table.
        WriteTopicMessage(inputTopicName, R"({"Key": "key2", "Value": "value2"})");

        // Shard-write retries followed by table-resolution retries can exceed a minute.
        WaitFor(TDuration::Minutes(2), "Wait for execution restart after table drop", [&](TString& error) {
            const auto& result = ExecQuery(R"sql(SELECT lease_generation FROM `.metadata/script_executions`;)sql");
            UNIT_ASSERT_VALUES_EQUAL(result.size(), 1);

            i64 generation = 0;
            CheckScriptResult(result[0], 1, 1, [&](TResultSetParser& resultSet) {
                generation = resultSet.ColumnParser(0).GetOptionalInt64().value_or(0);
            });
            error = TStringBuilder() << "Lease generation: " << generation;
            return generation > 1;
        });

        const TString expectedIssue = TStringBuilder()
                                      << "Failed to resolve table `" << outputTablePath << "` by saved tableId " << savedTableId << ", status: ";
        constexpr char hint[] = "The table may have been dropped or recreated, or its schema may have changed.";
        WaitFor(TDuration::Minutes(2), "Wait for saved table resolution error", [&](TString& error) {
            error = GetStreamingQueryIssues(queryName);
            return error.Contains(expectedIssue + "PathErrorNotExist. " + hint) || error.Contains(expectedIssue + "PathErrorUnknown. " + hint);
        });
    }

    Y_UNIT_TEST_F(CheckpointSupportValidationForCallables, TStreamingTestFixture) {
        ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");

        constexpr char inputTopicName[] = "checkpointSupportValidationForCallablesInputTopic";
        constexpr char outputTopicName[] = "checkpointSupportValidationForCallablesOutputTopic";
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName);

        constexpr char pqSourceName[] = "sourceName";
        CreatePqSource(pqSourceName);

        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY streamingQueryFailed AS
            DO BEGIN
                INSERT INTO `{pq_source}`.`{output_topic}`
                SELECT * FROM `{pq_source}`.`{input_topic}` LIMIT 1
            END DO;)", "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName, "output_topic"_a = outputTopicName),
            EStatus::GENERIC_ERROR, "Checkpoints are not supported for LIMIT operator, query may produce unstable results");

        constexpr char queryNameLimit[] = "streamingQueryLimitRun";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}1` AS
            DO BEGIN
                PRAGMA ydb.OptValidateStreamingCheckpoints = "FALSE";
                INSERT INTO `{pq_source}`.`{output_topic}`
                SELECT Data || "1" FROM `{pq_source}`.`{input_topic}` LIMIT 1
            END DO;)", "query_name"_a = queryNameLimit, "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName,
            "output_topic"_a = outputTopicName));

        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}2` AS
            DO BEGIN
                PRAGMA ydb.DisableCheckpoints = "TRUE";
                INSERT INTO `{pq_source}`.`{output_topic}`
                SELECT Data || "2" FROM `{pq_source}`.`{input_topic}` LIMIT 1
            END DO;)", "query_name"_a = queryNameLimit, "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName,
            "output_topic"_a = outputTopicName));

        CheckScriptExecutionsCount(3, 2);
        Sleep(TDuration::Seconds(1));

        WriteTopicMessage(inputTopicName, "test_message");
        ReadTopicMessages(outputTopicName, { "test_message1", "test_message2" });

        Sleep(TDuration::Seconds(1));
        CheckScriptExecutionsCount(3, 0);

        constexpr char queryNameTakeWhile[] = "streamingQueryTakeWhile";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                INSERT INTO `{pq_source}`.`{output_topic}`
                SELECT
                    String::JoinFromList(
                        ListTakeWhile(String::SplitToList(Data, ","), ($x) -> (LEN($x) <= 3)),
                        ","
                    )
                FROM `{pq_source}`.`{input_topic}`
            END DO;)", "query_name"_a = queryNameTakeWhile, "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName,
            "output_topic"_a = outputTopicName));

        CheckScriptExecutionsCount(4, 1);
        const auto disposition = TInstant::Now();
        Sleep(TDuration::Seconds(1));

        WriteTopicMessage(inputTopicName, "t,es,t_m,essa,gexxx");
        ReadTopicMessage(outputTopicName, "t,es,t_m", disposition);

        ValidateStreamingQueryAst(queryNameTakeWhile, [](const TString& ast) {
            UNIT_ASSERT_STRING_CONTAINS(ast, "TakeWhile");
        });
    }

    TTestInfo SetupCheckpointIntervalTest(TStreamingTestFixture & self, const TString& queryName) {
        TTestInfo info = { .InputTopicName = TStringBuilder() << queryName << "Input" << self.Name_,
            .OutputTopicName = TStringBuilder() << queryName << "Output" << self.Name_,
            .PqSourceName = "pqSourceName",
            .QueryName = queryName };
        info.QueryText = fmt::format(R"(
                INSERT INTO `{pq_source}`.`{output_topic}`
                SELECT * FROM `{pq_source}`.`{input_topic}`
            )", "pq_source"_a = info.PqSourceName, "input_topic"_a = info.InputTopicName, "output_topic"_a = info.OutputTopicName);

        self.CreateTopic(info.InputTopicName);
        self.CreateTopic(info.OutputTopicName);

        return info;
    }

    Y_UNIT_TEST_F(CheckpointIntervalSettingValidation, TStreamingTestFixture) {
        CheckpointPeriod = TDuration::Days(1);

        constexpr char queryName[] = "streamingQuery";
        const auto info = SetupCheckpointIntervalTest(*this, queryName);
        Y_DEFER {
            DropTopic(info.InputTopicName);
            DropTopic(info.OutputTopicName);
        };
        CreatePqSource(info.PqSourceName);

        const auto createQuery = [&](const std::string& checkpointInterval) {
            return fmt::format(R"(
                CREATE STREAMING QUERY `{query_name}` WITH (
                    RUN = FALSE,
                    CHECKPOINT_INTERVAL = "{checkpoint_interval}"
                ) AS DO BEGIN{query_text}END DO;)", "query_name"_a = info.QueryName, "checkpoint_interval"_a = checkpointInterval,
                "query_text"_a = info.QueryText);
        };

        const auto alterQuery = [&](const std::string& checkpointInterval) {
            return fmt::format(R"(
                ALTER STREAMING QUERY `{query_name}` SET (
                    CHECKPOINT_INTERVAL = "{checkpoint_interval}"
                );)", "query_name"_a = info.QueryName, "checkpoint_interval"_a = checkpointInterval);
        };

        // Init script execution tables

        ExecAndWaitScript("SELECT 42;");

        // Invalid intervals are rejected on create

        ExecQuery(createQuery("10s"), EStatus::BAD_REQUEST, "Invalid properties for creation new streaming query");
        ExecQuery(createQuery("10s"), EStatus::BAD_REQUEST, "CHECKPOINT_INTERVAL property is not a valid ISO 8601 duration: 10s");
        ExecQuery(createQuery(""), EStatus::BAD_REQUEST, "CHECKPOINT_INTERVAL property is not a valid ISO 8601 duration:");
        ExecQuery(createQuery("PT1S1M"), EStatus::BAD_REQUEST, "CHECKPOINT_INTERVAL property is not a valid ISO 8601 duration: PT1S1M");
        ExecQuery(createQuery("P100000D"), EStatus::BAD_REQUEST, "CHECKPOINT_INTERVAL property is not a valid ISO 8601 duration: P100000D");
        ExecQuery(createQuery("-PT1S"), EStatus::BAD_REQUEST, "CHECKPOINT_INTERVAL property is should be non-negative interval, but got: -PT1S");

        // Valid interval is saved as is (query is not created by failed operations above)

        ExecQuery(createQuery("PT0.5S"));
        CheckStreamingQueryProperty(queryName, "checkpoint_interval", "PT0.5S");
        CheckScriptExecutionsCount(1, 0);

        // Invalid intervals are rejected on alter, previous value is preserved

        ExecQuery(alterQuery("10s"), EStatus::BAD_REQUEST, "Invalid properties for alter streaming query");
        ExecQuery(alterQuery("10s"), EStatus::BAD_REQUEST, "CHECKPOINT_INTERVAL property is not a valid ISO 8601 duration: 10s");
        ExecQuery(alterQuery(""), EStatus::BAD_REQUEST, "CHECKPOINT_INTERVAL property is not a valid ISO 8601 duration:");
        ExecQuery(alterQuery("PT1S1M"), EStatus::BAD_REQUEST, "CHECKPOINT_INTERVAL property is not a valid ISO 8601 duration: PT1S1M");
        ExecQuery(alterQuery("P100000D"), EStatus::BAD_REQUEST, "CHECKPOINT_INTERVAL property is not a valid ISO 8601 duration: P100000D");
        ExecQuery(alterQuery("-PT1S"), EStatus::BAD_REQUEST, "CHECKPOINT_INTERVAL property is should be non-negative interval, but got: -PT1S");
        CheckStreamingQueryProperty(queryName, "checkpoint_interval", "PT0.5S");

        // Valid interval with all components is accepted on alter

        ExecQuery(alterQuery("P1DT2H3M4.5S"));
        CheckStreamingQueryProperty(queryName, "checkpoint_interval", "P1DT2H3M4.5S");

        // Interval is preserved by alter of another property

        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY `{query_name}` SET (
                RESOURCE_POOL = "default"
            );)", "query_name"_a = info.QueryName));
        CheckStreamingQueryProperty(queryName, "checkpoint_interval", "P1DT2H3M4.5S");

        // Interval is reset to default by create or replace without setting

        ExecQuery(fmt::format(R"(
            CREATE OR REPLACE STREAMING QUERY `{query_name}` WITH (
                RUN = FALSE
            ) AS DO BEGIN{query_text}END DO;)", "query_name"_a = info.QueryName, "query_text"_a = info.QueryText));
        CheckStreamingQueryProperty(queryName, "checkpoint_interval", "");

        CheckScriptExecutionsCount(1, 0);
    }

    Y_UNIT_TEST_F(CheckpointIntervalSettingCreation, TStreamingTestFixture) {
        CheckpointPeriod = TDuration::Days(1);

        const auto pqGateway = SetupMockPqGateway();
        ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");

        constexpr char defaultQueryName[] = "defaultIntervalStreamingQuery";
        constexpr char fastQueryName[] = "fastIntervalStreamingQuery";
        const auto defaultInfo = SetupCheckpointIntervalTest(*this, defaultQueryName);
        Y_DEFER {
            DropTopic(defaultInfo.InputTopicName);
            DropTopic(defaultInfo.OutputTopicName);
        };
        const auto fastInfo = SetupCheckpointIntervalTest(*this, fastQueryName);
        Y_DEFER {
            DropTopic(fastInfo.InputTopicName);
            DropTopic(fastInfo.OutputTopicName);
        };
        CreatePqSource(defaultInfo.PqSourceName);

        // Query without setting uses cluster wide checkpointing period

        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN{query_text}END DO;)", "query_name"_a = defaultInfo.QueryName, "query_text"_a = defaultInfo.QueryText));
        CheckStreamingQueryProperty(defaultQueryName, "checkpoint_interval", "");

        // Query with setting overrides cluster wide checkpointing period

        constexpr char checkpointInterval[] = "PT0.2S";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` WITH (
                CHECKPOINT_INTERVAL = "{checkpoint_interval}"
            ) AS DO BEGIN{query_text}END DO;)", "query_name"_a = fastInfo.QueryName, "checkpoint_interval"_a = checkpointInterval,
            "query_text"_a = fastInfo.QueryText));
        CheckStreamingQueryProperty(fastQueryName, "checkpoint_interval", checkpointInterval);

        CheckScriptExecutionsCount(2, 2);
        const auto defaultReadSession = pqGateway->WaitReadSession(defaultInfo.InputTopicName);
        const auto readSession = pqGateway->WaitReadSession(fastInfo.InputTopicName);

        const auto fastCheckpointId = GetStreamingQueryCheckpointId(fastQueryName);
        const auto defaultCheckpointId = GetStreamingQueryCheckpointId(defaultQueryName);
        UNIT_ASSERT_VALUES_UNEQUAL(fastCheckpointId, defaultCheckpointId);

        // Checkpoints are performed with interval from query setting

        WaitCheckpointUpdate(fastCheckpointId);
        WaitCheckpointUpdate(fastCheckpointId);

        // And query without setting still uses cluster wide period

        CheckNoCheckpointUpdate(defaultCheckpointId);

        // Query with checkpoint interval processes data as usual

        readSession->AddDataReceivedEvent(0, "test_message");
        pqGateway->WaitWriteSession(fastInfo.OutputTopicName)->ExpectMessage("test_message");

        // Setting is restored from operation meta after internal retry

        readSession->AddCloseSessionEvent(EStatus::UNAVAILABLE, { NIssue::TIssue("Test pq session failure") });
        pqGateway->WaitReadSession(fastInfo.InputTopicName);
        WaitStreamingQueryStatus(fastQueryName);

        defaultReadSession->AddCloseSessionEvent(EStatus::UNAVAILABLE, { NIssue::TIssue("Test pq session failure") });
        pqGateway->WaitReadSession(defaultInfo.InputTopicName);
        WaitStreamingQueryStatus(defaultQueryName);

        UNIT_ASSERT_VALUES_EQUAL(GetStreamingQueryCheckpointId(fastQueryName), fastCheckpointId);
        UNIT_ASSERT_VALUES_EQUAL(GetStreamingQueryCheckpointId(defaultQueryName), defaultCheckpointId);
        WaitCheckpointUpdate(fastCheckpointId);
        WaitCheckpointUpdate(fastCheckpointId);
        CheckNoCheckpointUpdate(defaultCheckpointId);
    }

    Y_UNIT_TEST_F(CheckpointIntervalSettingAlter, TStreamingTestFixture) {
        CheckpointPeriod = TDuration::Days(1);

        ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");

        constexpr char queryName[] = "streamingQuery";
        const auto info = SetupCheckpointIntervalTest(*this, queryName);
        Y_DEFER {
            DropTopic(info.InputTopicName);
            DropTopic(info.OutputTopicName);
        };
        CreatePqSource(info.PqSourceName);

        const auto alterQuery = [&](const std::string& checkpointInterval) {
            return fmt::format(R"(
                ALTER STREAMING QUERY `{query_name}` SET (
                    CHECKPOINT_INTERVAL = "{checkpoint_interval}"
                );)", "query_name"_a = info.QueryName, "checkpoint_interval"_a = checkpointInterval);
        };

        // Query is created without setting, so cluster wide checkpointing period is used

        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN{query_text}END DO;)", "query_name"_a = info.QueryName, "query_text"_a = info.QueryText));
        CheckScriptExecutionsCount(1, 1);
        CheckStreamingQueryProperty(queryName, "checkpoint_interval", "");
        WaitStreamingQueryStatus(queryName);

        const auto checkpointId = GetStreamingQueryCheckpointId(queryName);
        CheckNoCheckpointUpdate(checkpointId);

        // Alter sets up checkpoint interval and restarts query without checkpoint loss

        constexpr char checkpointInterval[] = "PT0.2S";
        ExecQuery(alterQuery(checkpointInterval));
        CheckStreamingQueryProperty(queryName, "checkpoint_interval", checkpointInterval);
        WaitStreamingQueryStatus(queryName);
        UNIT_ASSERT_VALUES_EQUAL(GetStreamingQueryCheckpointId(queryName), checkpointId);

        WaitCheckpointUpdate(checkpointId);
        WaitCheckpointUpdate(checkpointId);

        // Query is working after restart

        Sleep(TDuration::Seconds(1));
        WriteTopicMessage(info.InputTopicName, "test_message");
        ReadTopicMessage(info.OutputTopicName, "test_message");

        // Alter of another property preserves checkpoint interval

        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY `{query_name}` SET (
                RESOURCE_POOL = "default"
            );)", "query_name"_a = info.QueryName));
        CheckStreamingQueryProperty(queryName, "checkpoint_interval", "PT0.2S");
        WaitStreamingQueryStatus(queryName);

        WaitCheckpointUpdate(checkpointId);
        WaitCheckpointUpdate(checkpointId);

        // Alter changes checkpoint interval

        ExecQuery(alterQuery("P1D"));
        CheckStreamingQueryProperty(queryName, "checkpoint_interval", "P1D");
        WaitStreamingQueryStatus(queryName);
        UNIT_ASSERT_VALUES_EQUAL(GetStreamingQueryCheckpointId(queryName), checkpointId);

        CheckNoCheckpointUpdate(checkpointId);
    }

    Y_UNIT_TEST_F(ZeroCheckpointIntervalSetting, TStreamingTestFixture) {
        CheckpointPeriod = TDuration::Days(1);

        const auto pqGateway = SetupMockPqGateway();
        ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");

        constexpr char queryName[] = "fastIntervalStreamingQuery";
        const auto info = SetupCheckpointIntervalTest(*this, queryName);
        Y_DEFER {
            DropTopic(info.InputTopicName);
            DropTopic(info.OutputTopicName);
        };
        CreatePqSource(info.PqSourceName);

        // Query with zero checkpointing period

        constexpr char checkpointInterval[] = "PT0S";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` WITH (
                CHECKPOINT_INTERVAL = "{checkpoint_interval}"
            ) AS DO BEGIN{query_text}END DO;)", "query_name"_a = info.QueryName, "checkpoint_interval"_a = checkpointInterval,
            "query_text"_a = info.QueryText));
        CheckStreamingQueryProperty(queryName, "checkpoint_interval", checkpointInterval);

        CheckScriptExecutionsCount(1, 1);
        const auto readSession = pqGateway->WaitReadSession(info.InputTopicName);
        const auto checkpointId = GetStreamingQueryCheckpointId(queryName);

        WaitCheckpointUpdate(checkpointId);
        WaitCheckpointUpdate(checkpointId);

        // Query with zero checkpoint interval processes data as usual

        readSession->AddDataReceivedEvent(0, "test_message");
        pqGateway->WaitWriteSession(info.OutputTopicName)->ExpectMessage("test_message");
    }

    Y_UNIT_TEST_F(DeliveryGuarantyWriteSettingDisabled, TStreamingTestFixture) {
        SetupAppConfig().MutableFeatureFlags()->SetEnableExactlyOnceTopicsWriting(false);

        const auto inputTopicName = MakeExternalName("deliveryGuarantyWriteSettingDisabledInputTopic");
        const auto outputTopicName = MakeExternalName("deliveryGuarantyWriteSettingDisabledOutputTopic");
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName);

        constexpr char pqSourceName[] = "sourceName";
        CreatePqSource(pqSourceName);

        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY streamingQuery AS
            DO BEGIN
                INSERT INTO `{pq_source}`.`{output_topic}` WITH (
                    DELIVERY_GUARANTEE = "exactly_once"
                ) SELECT * FROM `{pq_source}`.`{input_topic}`
            END DO;)", "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName, "output_topic"_a = outputTopicName),
            EStatus::GENERIC_ERROR, "Exactly once delivery guarantee is disabled. Please contact your system administrator to enable it.");

        // Test settings validation
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY streamingQuery AS
            DO BEGIN
                INSERT INTO `{pq_source}`.`{output_topic}` WITH (
                    DLIVERY_GUARANTEE = "exactly_once"
                ) SELECT * FROM `{pq_source}`.`{input_topic}`
            END DO;)", "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName, "output_topic"_a = outputTopicName),
            EStatus::GENERIC_ERROR, "Unknown setting 'dliveryguarantee'");

        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY streamingQuery AS
            DO BEGIN
                INSERT INTO `{pq_source}`.`{output_topic}` WITH (
                    DELIVERY_GUARANTEE
                ) SELECT * FROM `{pq_source}`.`{input_topic}`
            END DO;)", "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName, "output_topic"_a = outputTopicName),
            EStatus::GENERIC_ERROR, "Expected `DELIVERY_GUARANTEE` = value");

        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY streamingQuery AS
            DO BEGIN
                INSERT INTO `{pq_source}`.`{output_topic}` WITH (
                    DELIVERY_GUARANTEE = "none"
                ) SELECT * FROM `{pq_source}`.`{input_topic}`
            END DO;)", "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName, "output_topic"_a = outputTopicName),
            EStatus::GENERIC_ERROR, "`DELIVERY_GUARANTEE` must be 'exactly_once' or 'at_least_once'");
    }

    Y_UNIT_TEST_F(DeliveryGuarantyWriteSettingEnabled, TStreamingWithSchemaSecretsTestFixture) {
        {
            auto& featureFlags = *SetupAppConfig().MutableFeatureFlags();
            featureFlags.SetEnableExactlyOnceTopicsWriting(true);
            featureFlags.SetEnableStreamingQueriesPqSinkDeduplication(true);
        }

        const auto inputTopicName = MakeExternalName("deliveryGuarantyWriteSettingDisabledInputTopic");
        const auto outputTopicName = MakeExternalName("deliveryGuarantyWriteSettingDisabledOutputTopic");
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName);

        constexpr char pqSourceName[] = "sourceName";
        constexpr char pqSourceNameNoAuth[] = "sourceNameNoAuth";
        CreatePqSourceBasicAuth(pqSourceName, /* useSchemaSecrets */ true);
        CreatePqSource(pqSourceNameNoAuth);

        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY deliveryGuarantyWriteSettingWithNoAuth AS
            DO BEGIN
                INSERT INTO `{pq_source}`.`{output_topic}` WITH (
                    DELIVERY_GUARANTEE = "exactly_once"
                ) SELECT * FROM `{pq_source}`.`{input_topic}`
            END DO;)", "pq_source"_a = pqSourceNameNoAuth, "input_topic"_a = inputTopicName, "output_topic"_a = outputTopicName),
            EStatus::GENERIC_ERROR, "Authorization is required for setting `DELIVERY_GUARANTEE` = 'exactly_once'");

        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY deliveryGuarantyWriteSettingWithDeduplication AS
            DO BEGIN
                PRAGMA pq.EnableDeduplication = "TRUE";
                INSERT INTO `{pq_source}`.`{output_topic}` WITH (
                    DELIVERY_GUARANTEE = "exactly_once"
                ) SELECT * FROM `{pq_source}`.`{input_topic}`
            END DO;)", "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName, "output_topic"_a = outputTopicName),
            EStatus::GENERIC_ERROR, "`DELIVERY_GUARANTEE` = 'exactly_once' is not supported with enabled deduplication");

        ExecQuery(fmt::format(R"(
            INSERT INTO `{pq_source}`.`{output_topic}` WITH (
                DELIVERY_GUARANTEE = "exactly_once"
            ) SELECT "test_message")", "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName, "output_topic"_a = outputTopicName),
            EStatus::SUCCESS,
            "`DELIVERY_GUARANTEE` = 'exactly_once' cannot be used in current query context, falling back to default 'at_least_once'");

        ReadTopicMessage(outputTopicName, "test_message");
    }

    Y_UNIT_TEST_F(BackPressureOnWritingIntoTopics, TStreamingTestFixture) {
        SetupAppConfig().MutableTableServiceConfig()->MutableResourceManager()->SetMaxTotalChannelBuffersSize(1_MB);

        const auto pqGateway = SetupMockPqGateway(TMockPqGatewaySettings{ .LockWritingByDefault = true });

        ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");

        constexpr char inputTopicName[] = "backPressureOnWritingIntoTopicsInputTopic";
        constexpr char outputTopicName[] = "backPressureOnWritingIntoTopicsOutputTopic";
        CreateScopedTopic(inputTopicName);
        CreateScopedTopic(outputTopicName);

        constexpr char pqSourceName[] = "sourceName";
        CreatePqSource(pqSourceName);

        const auto queryName = "streamingQuery";
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY `{query_name}` AS
            DO BEGIN
                INSERT INTO `{pq_source}`.`{output_topic}`
                SELECT * FROM `{pq_source}`.`{input_topic}`;
            END DO;)", "query_name"_a = queryName, "pq_source"_a = pqSourceName, "input_topic"_a = inputTopicName,
            "output_topic"_a = outputTopicName));

        CheckScriptExecutionsCount(1, 1);

        const auto& checkpointId = GetStreamingQueryCheckpointId(queryName);
        const auto readSession = pqGateway->WaitReadSession(inputTopicName);
        const auto writeSession = pqGateway->WaitWriteSession(outputTopicName);

        ui64 messageSentIdx = 0;
        const TString largeMessage(512_KB, 'x');

        for (ui64 i = 0; i < 10; ++i) {
            readSession->AddDataReceivedEvent(0, TStringBuilder() << largeMessage << messageSentIdx++);
        }

        CheckNoCheckpointUpdate(checkpointId);   // Checkpoint should wait for unwritten data
        writeSession->EnsureEmpty();   // No continuation token was provided
        UNIT_ASSERT_VALUES_EQUAL(readSession->GetInflightEventsCount(), 0);

        ui64 messageReceivedIdx = 0;
        writeSession->Unlock();
        WaitCheckpointUpdate(checkpointId);

        std::vector<TString> messages;
        messages.reserve(messageSentIdx);
        while (messageReceivedIdx < messageSentIdx) {
            messages.emplace_back(TStringBuilder() << largeMessage << messageReceivedIdx++);
        }
        writeSession->ExpectMessages(messages);

        WaitCheckpointUpdate(checkpointId);

        // Check that inflight acks accounted into memory
        writeSession->LockAcks();

        bool messageConsumed = true;
        constexpr ui64 messagesCount = 1000;
        for (ui64 i = 0; i < messagesCount; ++i) {
            readSession->AddDataReceivedEvent(0, TStringBuilder() << largeMessage << messageSentIdx++);

            if (messageConsumed) {
                try {
                    WaitFor(TDuration::Seconds(1), "read input message", [&] {
                        return readSession->GetInflightEventsCount() == 0;
                    }, TDuration::MicroSeconds(1), /* throwException */ true);
                } catch (const std::exception&) {
                    messageConsumed = false;
                }
            }
        }

        // Graph should be stopped by back pressure

        CheckNoCheckpointUpdate(checkpointId);   // Checkpoint should wait for acks
        UNIT_ASSERT(!messageConsumed);
        UNIT_ASSERT_GE(readSession->GetInflightEventsCount(), 1);   // Messages waiting by back pressure

        const auto& writtenData = writeSession->ExtractData();
        UNIT_ASSERT_GE(messagesCount, writtenData.size() + 1);
        for (const auto& message : writtenData) {
            UNIT_ASSERT_VALUES_EQUAL(message, TStringBuilder() << largeMessage << messageReceivedIdx++);
        }

        // Resume after stop by back pressure

        writeSession->UnlockAcks();
        WaitCheckpointUpdate(checkpointId);

        messages.clear();
        messages.reserve(messageSentIdx - messageReceivedIdx);
        while (messageReceivedIdx < messageSentIdx) {
            messages.emplace_back(TStringBuilder() << largeMessage << messageReceivedIdx++);
        }
        writeSession->ExpectMessages(messages);

        WaitCheckpointUpdate(checkpointId);
        UNIT_ASSERT_VALUES_EQUAL(readSession->GetInflightEventsCount(), 0);
    }
}

}   // namespace NKikimr::NKqp
