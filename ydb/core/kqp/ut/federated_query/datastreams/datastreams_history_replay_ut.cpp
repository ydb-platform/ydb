#include "common.h"

#include <fmt/format.h>
#include <library/cpp/json/json_reader.h>
#include <ydb/library/testlib/solomon_helpers/solomon_emulator_helpers.h>

namespace NKikimr::NKqp {

using namespace fmt::literals;

namespace {

class THistoryReplayFixture : public TStreamingTestFixture {
public:
    const TString InputTopic = MakeExternalName("historyInput");
    const TString OutputTopic = MakeExternalName("historyOutput");
    const NTestUtils::TSolomonLocation ReplayMetrics{MakeExternalName("history-replay"), "tests", "custom", false};

    void Init(bool enabled = true, bool readFrom = false, bool compressedGraph = false, bool sharedReading = false) {
        auto& config = SetupAppConfig();
        if (compressedGraph) {
            config.MutableQueryServiceConfig()->SetQueryArtifactsCompressionMinSize(0);
            config.MutableQueryServiceConfig()->SetQueryArtifactsCompressionMethod("zstd_6");
        }
        if (enabled) {
            config.MutableFeatureFlags()->SetEnableHoppingWindowStartCheck(true);
        }
        config.MutableFeatureFlags()->SetEnableStreamingQueryStateRecompute(enabled);
        config.MutableFeatureFlags()->SetEnableStreamingQueriesPqSinkDeduplication(true);
        config.MutableFeatureFlags()->SetEnableSharedReadingInStreamingQueries(sharedReading);
        config.MutableFeatureFlags()->SetEnableSharedReadingStructuredJsonParsing(sharedReading);
        if (readFrom) {
            config.MutableFeatureFlags()->SetEnableStreamingQueryReadFrom(true);
            config.MutableFeatureFlags()->SetEnableStreamingQueryDisposition(false);
        }
        config.MutableTableServiceConfig()->SetEnableWatermarks(true);
        config.MutableTableServiceConfig()->SetEnableWatermarksAdvanced(true);
        if (sharedReading) {
            config.MutableFeatureFlags()->SetEnableStreamingQueriesCounters(false);
        }
        if (sharedReading) {
            ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");
            ExecQuery(fmt::format(R"(
                CREATE EXTERNAL DATA SOURCE historySource WITH (
                    SOURCE_TYPE = "Ydb", LOCATION = "{}", DATABASE_NAME = "{}", AUTH_METHOD = "NONE",
                    SHARED_READING = "true", SHARED_READING_GROUP = "history-replay"
                );)", YDB_ENDPOINT, YDB_DATABASE));
        } else {
            CreatePqSource("historySource");
        }
        CreateSolomonSource("historySink");
        NTestUtils::CleanupSolomon(ReplayMetrics);
    }

    std::string Body(ui32 window, const TString& sensor) {
        return fmt::format(R"(
            DO BEGIN
                $input = SELECT CAST(ts AS Timestamp) AS event_time, k FROM historySource.`{input_topic}` WITH (
                    FORMAT = json_each_row,
                    SCHEMA (ts String NOT NULL, k String NOT NULL),
                    WATERMARK = CAST(ts AS Timestamp) - Interval('PT5S'), WATERMARK_IDLE_TIMEOUT = "PT1H"
                );
                INSERT INTO historySink.`{metrics_project}/tests/custom`
                SELECT HOP_END() AS ts, COUNT(*) AS value, "{}" AS sensor
                FROM $input WHERE k = "data"
                GROUP BY HoppingWindow(event_time, 'PT1S', 'PT{}S')
            END DO
        )", sensor, window, "input_topic"_a = InputTopic, "metrics_project"_a = ReplayMetrics.ProjectId);
    }

    void WaitCheckpoint() {
        const auto completed = GetCounters()->GetSubgroup("subsystem", "checkpoint_coordinator")
            ->GetCounter("CompletedCheckpoints", true);
        const auto initial = completed->Val();
        // One in-flight barrier may precede the last observed output. The next
        // two completed checkpoints guarantee that the input offset is durable.
        NTestUtils::WaitFor(TDuration::Seconds(15), "durable streaming checkpoint", [&](TString& error) {
            error = TStringBuilder() << "Completed " << completed->Val() << ", need " << initial + 2;
            return completed->Val() >= initial + 2;
        });
    }

    void WriteEvent(TInstant time, TStringBuf key = "data") {
        WriteTopicMessage(InputTopic, fmt::format(R"({{"ts":"{}","k":"{}"}})", time.ToString(), key));
    }

    void WaitMetric(const TString& sensor, ui64 timestamp, ui64 value) {
        const auto deadline = TInstant::Now() + TDuration::Seconds(40);
        TString metrics;
        do {
            metrics = NTestUtils::GetSolomonMetrics(ReplayMetrics);
            NJson::TJsonValue json;
            UNIT_ASSERT(NJson::ReadJsonTree(metrics, &json));
            for (const auto& metric : json.GetArraySafe()) {
                bool matches = false;
                for (const auto& label : metric["labels"].GetArraySafe()) {
                    matches |= label[0].GetStringSafe() == "sensor" && label[1].GetStringSafe() == sensor;
                }
                if (matches && metric["ts"].GetUIntegerRobust() == timestamp) {
                    UNIT_ASSERT_VALUES_EQUAL_C(metric["value"].GetDoubleRobust(), value, metrics);
                    return;
                }
            }
            Sleep(TDuration::MilliSeconds(100));
        } while (TInstant::Now() < deadline);
        UNIT_FAIL("Missing replay metric " << sensor << " at " << timestamp << ": " << metrics
            << "; query issues: " << GetStreamingQueryIssues("historyQuery"));
    }

    void AssertNoEarlierMetrics(const TString& sensor, ui64 firstOutputSecond) {
        NJson::TJsonValue json;
        const auto metrics = NTestUtils::GetSolomonMetrics(ReplayMetrics);
        UNIT_ASSERT(NJson::ReadJsonTree(metrics, &json));
        for (const auto& metric : json.GetArraySafe()) {
            for (const auto& label : metric["labels"].GetArraySafe()) {
                if (label[0].GetStringSafe() == "sensor" && label[1].GetStringSafe() == sensor) {
                    UNIT_ASSERT_C(metric["ts"].GetUIntegerRobust() >= firstOutputSecond, metrics);
                }
            }
        }
    }
};

} // namespace

Y_UNIT_TEST_SUITE(StreamingHistoryReplay) {
    Y_UNIT_TEST_QUAD_F(SharedHoppingRequiresProgramWatermarkGenerator, Force, ChangePolicy, THistoryReplayFixture) {
        Init(/* enabled */ true, /* readFrom */ false, /* compressedGraph */ false, /* sharedReading */ true);
        CreateScopedTopic(InputTopic);
        ExecQuery("CREATE STREAMING QUERY historyQuery AS " + Body(3, "shared-old"));
        const auto base = TInstant::Seconds(TInstant::Now().Seconds());
        for (ui32 second = 0; second < 10; ++second) {
            WriteEvent(base + TDuration::Seconds(second));
        }
        WriteEvent(base + TDuration::Seconds(16), "watermark");
        WaitMetric("shared-old", base.Seconds() + 6, 3);
        WaitCheckpoint();
        const auto counters = GetCounters()->GetSubgroup("subsystem", "row_dispatcher");
        UNIT_ASSERT_GT(counters->GetCounter("SessionDataRate", true)->Val(), 0);
        const std::string alter = "ALTER STREAMING QUERY historyQuery SET (";
        const auto change = ChangePolicy ? alter + "WATERMARK_LATE_EVENTS_POLICY = ADJUST" + (Force ? ", FORCE = TRUE)" : ")")
                                         : alter + "FORCE = " + (Force ? "TRUE" : "FALSE") + ") AS " + Body(/* window */ 2, "shared-new");
        ExecQuery(change, Force ? NYdb::EStatus::SUCCESS : NYdb::EStatus::BAD_REQUEST,
            Force ? "" : "requires a watermark generator before each hopping operator");

        if constexpr (Force) {
            WriteEvent(base + TDuration::Seconds(17));
            WriteEvent(base + TDuration::Seconds(18));
            WriteEvent(base + TDuration::Seconds(26), "watermark");
            WaitMetric(ChangePolicy ? "shared-old" : "shared-new", base.Seconds() + 19, /* value */ 2);
        }

        ExecQuery(fmt::format("CREATE STREAMING QUERY sharedExplicit WITH (OUTPUT_FROM = Timestamp(\"{}\")) AS {}",
            (base + TDuration::Seconds(6)).ToString(), Body(2, "shared-explicit")),
            NYdb::EStatus::BAD_REQUEST, "requires a watermark generator before each hopping operator");
    }

    Y_UNIT_TEST_F(SharedStatelessReaderContinuesWithoutForce, THistoryReplayFixture) {
        Init(/* enabled */ true, /* readFrom */ false, /* compressedGraph */ false, /* sharedReading */ true);
        CreateScopedTopic(InputTopic);
        const auto body = [this](TStringBuf sensor) {
            return fmt::format(R"(DO BEGIN
                INSERT INTO historySink.`{metrics_project}/tests/custom`
                SELECT CAST(ts AS Timestamp) AS ts, 1u AS value, "{}" AS sensor
                FROM historySource.`{input_topic}` WITH (
                    FORMAT = json_each_row, SCHEMA (ts String NOT NULL, k String NOT NULL)
                ) WHERE k = "data"
            END DO)", sensor, "input_topic"_a = InputTopic, "metrics_project"_a = ReplayMetrics.ProjectId);
        };
        // Keep the shared topic session alive while historyQuery is replaced.
        ExecQuery("CREATE STREAMING QUERY historyCompanion AS " + body("shared-companion"));
        ExecQuery("CREATE STREAMING QUERY historyQuery AS " + body("shared-old"));
        const auto base = TInstant::Seconds(TInstant::Now().Seconds());
        WriteEvent(base);
        WaitMetric("shared-companion", base.Seconds(), 1);
        WaitMetric("shared-old", base.Seconds(), 1);
        WaitCheckpoint();
        const auto counters = GetCounters()->GetSubgroup("subsystem", "row_dispatcher");
        UNIT_ASSERT_GT(counters->GetCounter("SessionDataRate", true)->Val(), 0);
        ExecQuery("ALTER STREAMING QUERY historyQuery SET (FORCE = FALSE) AS " + body("shared-new"));
        WriteEvent(base + TDuration::Seconds(1));
        WaitMetric("shared-new", base.Seconds() + 1, 1);
        AssertNoEarlierMetrics("shared-new", base.Seconds() + 1);
    }

    Y_UNIT_TEST_TWIN_F(ExplicitOutputFromOnCreateAlterAndReplace, CompressedGraph, THistoryReplayFixture) {
        Init(/* enabled */ true, /* readFrom */ false, CompressedGraph);
        CreateScopedTopic(InputTopic);
        const auto base = TInstant::Seconds(TInstant::Now().Seconds());
        for (ui32 second = 0; second < 10; ++second) {
            WriteEvent(base + TDuration::Seconds(second));
        }
        WriteEvent(base + TDuration::Seconds(16), "watermark");
        // No previous query or checkpoint exists. Round an unaligned output
        // timestamp up, and warm up the first complete window from history.
        ExecQuery(fmt::format("CREATE STREAMING QUERY historyQuery WITH (OUTPUT_FROM = Timestamp(\"{}\")) AS {}",
            (base + TDuration::MilliSeconds(5500)).ToString(), Body(3, "explicit")));
        WaitMetric("explicit", base.Seconds() + 6, 3);
        AssertNoEarlierMetrics("explicit", base.Seconds() + 6);
        WaitCheckpoint();
        ExecQuery(fmt::format("ALTER STREAMING QUERY historyQuery SET (OUTPUT_FROM = Timestamp(\"{}\")) AS {}",
            (base + TDuration::Seconds(8)).ToString(), Body(2, "explicit-alter")));
        WaitMetric("explicit-alter", base.Seconds() + 8, 2);
        AssertNoEarlierMetrics("explicit-alter", base.Seconds() + 8);
        WaitCheckpoint();
        ExecQuery(fmt::format("CREATE OR REPLACE STREAMING QUERY historyQuery WITH (OUTPUT_FROM = Timestamp(\"{}\")) AS {}",
            (base + TDuration::Seconds(7)).ToString(), Body(3, "explicit-replace")));
        WaitMetric("explicit-replace", base.Seconds() + 7, 3);
        AssertNoEarlierMetrics("explicit-replace", base.Seconds() + 7);
        WaitCheckpoint();
        ExecQuery("ALTER STREAMING QUERY historyQuery SET (RUN = FALSE)");
        WriteEvent(base + TDuration::Seconds(17));
        WriteEvent(base + TDuration::Seconds(18));
        WriteEvent(base + TDuration::Seconds(19));
        WriteEvent(base + TDuration::Seconds(26), "watermark");
        ExecQuery("ALTER STREAMING QUERY historyQuery SET (RUN = TRUE)");
        WaitMetric("explicit-replace", base.Seconds() + 20, 3);
    }

    Y_UNIT_TEST_QUAD_F(ExplicitOutputFromRepositions, Stopped, ChangeText, THistoryReplayFixture) {
        Init();
        CreateScopedTopic(InputTopic);
        const auto base = TInstant::Seconds(TInstant::Now().Seconds());
        ExecQuery(fmt::format("CREATE STREAMING QUERY historyQuery WITH (OUTPUT_FROM = Timestamp(\"{start}\")) AS {body}",
            "start"_a = (base + TDuration::Seconds(1000)).ToString(), "body"_a = Body(/* window */ 3, "reposition")));

        for (ui32 second = 0; second < 10; ++second) {
            WriteEvent(base + TDuration::Seconds(second));
        }

        WriteEvent(base + TDuration::Seconds(16), "watermark");
        WaitCheckpoint();
        const auto reposition =
            fmt::format("OUTPUT_FROM = Timestamp(\"{start}\") + Interval(\"PT1S\")", "start"_a = (base + TDuration::Seconds(5)).ToString());
        const auto change = " AS " + Body(/* window */ 2, "changed");

        if constexpr (Stopped) {
            ExecQuery("ALTER STREAMING QUERY historyQuery SET (RUN = FALSE)");

            if constexpr (ChangeText) {
                ExecQuery("ALTER STREAMING QUERY historyQuery" + change);
            }

            ExecQuery("ALTER STREAMING QUERY historyQuery SET (RUN = TRUE, " + reposition + ")");
        } else {
            ExecQuery("ALTER STREAMING QUERY historyQuery SET (" + reposition + ")" + (ChangeText ? change : ""));
        }

        const TString sensor = ChangeText ? "changed" : "reposition";
        WaitMetric(sensor, base.Seconds() + 6, ChangeText ? 2 : 3);
        AssertNoEarlierMetrics(sensor, base.Seconds() + 6);
    }

    Y_UNIT_TEST_TWIN_F(FailedStartKeepsReadFromUntilSuccessfulRetry, ExplicitForceFalse, THistoryReplayFixture) {
        Init(/* enabled */ true, /* readFrom */ true);
        CreateScopedTopic(InputTopic);
        CreateScopedTopic(OutputTopic);
        WriteTopicMessage(InputTopic, "backlog");
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY historyQuery WITH (RUN = FALSE, READ_FROM = EARLIEST) AS DO BEGIN
                INSERT INTO historySource.`{output_topic}` SELECT Data FROM historySource.`{input_topic}`
            END DO
        )", "input_topic"_a = InputTopic, "output_topic"_a = OutputTopic));
        ExecQuery(R"(ALTER STREAMING QUERY historyQuery SET (RUN = TRUE, RESOURCE_POOL = "unknown_pool"))", NYdb::EStatus::NOT_FOUND,
            R"(Resource pool "unknown_pool" does not exist)");
        ExecQuery(ExplicitForceFalse ? R"(ALTER STREAMING QUERY historyQuery SET (RESOURCE_POOL = "default", FORCE = FALSE))"
                                     : R"(ALTER STREAMING QUERY historyQuery SET (RESOURCE_POOL = "default"))");
        ReadTopicMessages(OutputTopic, { "backlog" });
        WaitCheckpoint();
        ExecQuery("ALTER STREAMING QUERY historyQuery SET (RUN = FALSE)");
        WriteTopicMessage(InputTopic, "live");
        ExecQuery("ALTER STREAMING QUERY historyQuery SET (RUN = TRUE)");
        ReadTopicMessages(OutputTopic, { "backlog", "live" });
    }

    Y_UNIT_TEST_F(StoppedReadFromAppliesOnce, THistoryReplayFixture) {
        Init(/* enabled */ true, /* readFrom */ true);
        CreateScopedTopic(InputTopic);
        CreateScopedTopic(OutputTopic);
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY historyQuery AS DO BEGIN
                INSERT INTO historySource.`{output_topic}` SELECT Data FROM historySource.`{input_topic}`
            END DO
        )", "input_topic"_a = InputTopic, "output_topic"_a = OutputTopic));
        ExecQuery(
            "ALTER STREAMING QUERY historyQuery SET (RUN = FALSE, READ_FROM = EARLIEST)", NYdb::EStatus::PRECONDITION_FAILED, "RUN = TRUE");
        WriteTopicMessage(InputTopic, "old");
        ReadTopicMessages(OutputTopic, { "old" });
        WaitCheckpoint();
        ExecQuery("ALTER STREAMING QUERY historyQuery SET (RUN = FALSE)");
        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY historyQuery AS DO BEGIN
                INSERT INTO historySource.`{output_topic}` SELECT "new:" || Data FROM historySource.`{input_topic}`
            END DO
        )", "input_topic"_a = InputTopic, "output_topic"_a = OutputTopic));
        ExecQuery("ALTER STREAMING QUERY historyQuery SET (RUN = TRUE, READ_FROM = EARLIEST)");
        ReadTopicMessages(OutputTopic, { "old", "new:old" });
        WaitCheckpoint();
        ExecQuery("ALTER STREAMING QUERY historyQuery SET (RUN = FALSE)");
        WriteTopicMessage(InputTopic, "live");
        ExecQuery("ALTER STREAMING QUERY historyQuery SET (RUN = TRUE)");
        ReadTopicMessages(OutputTopic, { "old", "new:old", "new:live" });
    }

    Y_UNIT_TEST_TWIN_F(StatelessOutputFromUsesRequestedReadPosition, ReadFrom, THistoryReplayFixture) {
        Init(/* enabled */ true, ReadFrom);
        CreateScopedTopic(InputTopic);
        CreateScopedTopic(OutputTopic);
        WriteTopicMessage(InputTopic, "before-output-from");
        Sleep(TDuration::Seconds(1));
        const auto outputFrom = TInstant::Now();
        Sleep(TDuration::Seconds(1));
        WriteTopicMessage(InputTopic, "retained");
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY historyQuery WITH (OUTPUT_FROM = Timestamp("{}"){}) AS DO BEGIN
                INSERT INTO historySource.`{output_topic}` SELECT Data FROM historySource.`{input_topic}`
            END DO
        )", outputFrom.ToString(), ReadFrom ? ", READ_FROM = EARLIEST" : "", "input_topic"_a = InputTopic, "output_topic"_a = OutputTopic));
        // Without watermarks, OUTPUT_FROM sets the input position unless an
        // explicit READ_FROM overrides it. Both paths must read retained data.
        auto expected = ReadFrom
            ? std::vector<std::string>{"before-output-from", "retained"}
            : std::vector<std::string>{"retained"};
        ReadTopicMessages(OutputTopic, expected);
        WriteTopicMessage(InputTopic, "live");
        expected.push_back("live");
        ReadTopicMessages(OutputTopic, expected);
    }

    Y_UNIT_TEST_TWIN_F(OutputFromRejectsDisabledCheckpoints, ReadFrom, THistoryReplayFixture) {
        Init(/* enabled */ true, ReadFrom);
        CreateScopedTopic(InputTopic);
        CreateScopedTopic(OutputTopic);
        const std::string body = fmt::format(R"( AS DO BEGIN
            PRAGMA ydb.DisableCheckpoints = "TRUE";
            INSERT INTO historySource.`{output_topic}` SELECT Data FROM historySource.`{input_topic}`
        END DO)", "input_topic"_a = InputTopic, "output_topic"_a = OutputTopic);
        const std::string outputFrom = "OUTPUT_FROM = Timestamp(\"2025-05-04T11:30:34Z\")"
            + std::string(ReadFrom ? ", READ_FROM = EARLIEST" : "");
        ExecQuery("CREATE STREAMING QUERY historyQuery WITH (RUN = FALSE)" + body);
        for (const auto prefix : {
            "CREATE STREAMING QUERY rejectedOutput WITH (",
            "ALTER STREAMING QUERY historyQuery SET (FORCE = TRUE, ",
            "CREATE OR REPLACE STREAMING QUERY historyQuery WITH (FORCE = TRUE, ",
        }) {
            ExecQuery(std::string(prefix) + "RUN = TRUE, " + outputFrom + ")" + body,
                NYdb::EStatus::GENERIC_ERROR, "Cannot use setting OUTPUT_FROM without checkpoints");
        }

        ExecQuery("CREATE STREAMING QUERY withoutCheckpoints" + body);
        WriteTopicMessage(InputTopic, "live");
        ReadTopicMessages(OutputTopic, {"live"});
        // Validate OUTPUT_FROM even when ALTER supplies no query text.
        ExecQuery("ALTER STREAMING QUERY withoutCheckpoints SET (FORCE = TRUE, " + outputFrom + ")",
            NYdb::EStatus::GENERIC_ERROR, "Cannot use setting OUTPUT_FROM without checkpoints");
    }

    Y_UNIT_TEST_F(OutputFromWithReadFromOnCreateAlterAndReplace, THistoryReplayFixture) {
        Init(/* enabled */ true, /* readFrom */ true);
        CreateScopedTopic(InputTopic);
        const auto base = TInstant::Seconds(TInstant::Now().Seconds());
        for (ui32 second = 3; second < 6; ++second) {
            WriteEvent(base + TDuration::Seconds(second));
        }
        Sleep(TDuration::Seconds(1));
        const auto readFrom = TInstant::Now();
        Sleep(TDuration::Seconds(1));
        for (ui32 second = 3; second < 6; ++second) {
            WriteEvent(base + TDuration::Seconds(second));
        }
        WriteEvent(base + TDuration::Seconds(16), "watermark");

        // Both batches have the same event times. Only READ_FROM can exclude the first one.
        ExecQuery(fmt::format(R"(
            $read = Timestamp("{}");
            $output = Timestamp("{}");
            CREATE STREAMING QUERY historyQuery WITH (
                READ_FROM = $read, OUTPUT_FROM = $output + Interval("PT1S")
            ) AS {})", readFrom.ToString(), (base + TDuration::Seconds(5)).ToString(), Body(3, "read-from-time")));
        WaitMetric("read-from-time", base.Seconds() + 6, 3);
        AssertNoEarlierMetrics("read-from-time", base.Seconds() + 6);
        WaitCheckpoint();

        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY historyQuery SET (
                READ_FROM = EARLIEST, OUTPUT_FROM = Timestamp("{}")
            ) AS {})", (base + TDuration::Seconds(6)).ToString(), Body(3, "read-from-earliest")));
        WaitMetric("read-from-earliest", base.Seconds() + 6, 6);
        AssertNoEarlierMetrics("read-from-earliest", base.Seconds() + 6);
        WaitCheckpoint();

        ExecQuery(fmt::format(R"(
            CREATE OR REPLACE STREAMING QUERY historyQuery WITH (
                READ_FROM = LATEST, OUTPUT_FROM = Timestamp("{}")
            ) AS {})", (base + TDuration::Seconds(6)).ToString(), Body(3, "read-from-latest")));
        Sleep(TDuration::Seconds(1));
        for (ui32 second = 17; second < 20; ++second) {
            WriteEvent(base + TDuration::Seconds(second));
        }
        WriteEvent(base + TDuration::Seconds(26), "watermark");
        WaitMetric("read-from-latest", base.Seconds() + 20, 3);
        AssertNoEarlierMetrics("read-from-latest", base.Seconds() + 18);
    }

    Y_UNIT_TEST_TWIN_F(ChangedWindowReplaysConsumedHistory, Force, THistoryReplayFixture) {
        Init();
        CreateScopedTopic(InputTopic);
        ExecQuery("CREATE STREAMING QUERY historyQuery AS " + Body(3, "old"));
        const auto base = TInstant::Seconds(TInstant::Now().Seconds());
        for (ui32 second = 0; second < 10; ++second) {
            WriteEvent(base + TDuration::Seconds(second));
        }
        WriteEvent(base + TDuration::Seconds(10), "watermark");
        WaitMetric("old", base.Seconds() + 5, 3);
        WaitCheckpoint();

        ExecQuery(std::string("ALTER STREAMING QUERY historyQuery SET (FORCE = ") + (Force ? "TRUE" : "FALSE") + ") AS " + Body(2, "new"));
        // This window consists entirely of records consumed by the old query.
        // Restoring its source offsets would never produce this metric.
        WaitMetric("new", base.Seconds() + 3, 2);
        WriteEvent(base + TDuration::Seconds(16), "watermark");
        WaitMetric("new", base.Seconds() + 10, 2);
        WaitCheckpoint();
        ExecQuery("ALTER STREAMING QUERY historyQuery SET (RUN = FALSE)");
        WriteEvent(base + TDuration::Seconds(16));
        WriteEvent(base + TDuration::Seconds(17));
        WriteEvent(base + TDuration::Seconds(24), "watermark");
        ExecQuery("ALTER STREAMING QUERY historyQuery SET (RUN = TRUE)");
        WaitMetric("new", base.Seconds() + 18, 2);
        WaitCheckpoint();
        ExecQuery("CREATE OR REPLACE STREAMING QUERY historyQuery AS " + Body(2, "replaced"));
        WaitMetric("replaced", base.Seconds() + 18, 2);
    }

    Y_UNIT_TEST_TWIN_F(StatelessOutputReplaysEarlyArrivingEvents, KeepWatermarks, THistoryReplayFixture) {
        Init();
        CreateScopedTopic(InputTopic);
        ExecQuery("CREATE STREAMING QUERY historyQuery AS " + Body(3, "early-old"));
        // These records are accepted by the watermark generator but their write
        // times precede the event-time frontier saved in the old checkpoint.
        const auto base = TInstant::Seconds(TInstant::Now().Seconds()) + TDuration::Minutes(2);
        for (ui32 second = 0; second < 10; ++second) {
            WriteEvent(base + TDuration::Seconds(second));
        }
        WriteEvent(base + TDuration::Seconds(10), "watermark");
        WaitMetric("early-old", base.Seconds() + 5, 3);
        WaitCheckpoint();

        ExecQuery(fmt::format(R"(ALTER STREAMING QUERY historyQuery SET (FORCE = FALSE) AS DO BEGIN
            INSERT INTO historySink.`{metrics_project}/tests/custom`
            SELECT CAST(ts AS Timestamp) AS ts, 1u AS value, "early-new" AS sensor
            FROM historySource.`{input_topic}` WITH (
                FORMAT = json_each_row, SCHEMA (ts String NOT NULL, k String NOT NULL){}
            ) WHERE k = "data"
        END DO)", KeepWatermarks
            ? ", WATERMARK = CAST(ts AS Timestamp) - Interval('PT5S'), WATERMARK_IDLE_TIMEOUT = \"PT1H\""
            : "", "input_topic"_a = InputTopic, "metrics_project"_a = ReplayMetrics.ProjectId));
        WaitMetric("early-new", base.Seconds() + 6, 1);
    }

    Y_UNIT_TEST_QUAD_F(DeduplicatingPqSinkRequiresForce, CompressedGraph, Stopped, THistoryReplayFixture) {
        Init(/* enabled */ true, /* readFrom */ false, CompressedGraph);
        CreateScopedTopic(InputTopic);
        CreateScopedTopic(OutputTopic);
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY historyQuery AS DO BEGIN
                PRAGMA pq.EnableDeduplication = "TRUE";
                INSERT INTO historySource.`{output_topic}` SELECT Data FROM historySource.`{input_topic}`
            END DO
        )", "input_topic"_a = InputTopic, "output_topic"_a = OutputTopic));
        WriteTopicMessage(InputTopic, "old");
        ReadTopicMessages(OutputTopic, {"old"});
        WaitCheckpoint();
        const std::string body = fmt::format(R"( AS DO BEGIN
            PRAGMA pq.EnableDeduplication = "FALSE";
            INSERT INTO historySource.`{output_topic}` SELECT "new:" || Data FROM historySource.`{input_topic}`
        END DO)", "input_topic"_a = InputTopic, "output_topic"_a = OutputTopic);
<<<<<<< HEAD
        ExecQuery("ALTER STREAMING QUERY historyQuery SET (FORCE = FALSE)" + body,
            NYdb::EStatus::BAD_REQUEST, "PQ sinks with deduplication");
=======

        if constexpr (Stopped) {
            ExecQuery("ALTER STREAMING QUERY historyQuery SET (RUN = FALSE, FORCE = TRUE)" + body);
            ExecQuery("ALTER STREAMING QUERY historyQuery SET (CHECKPOINT_INTERVAL = 'PT1S')");
            ExecQuery(
                "ALTER STREAMING QUERY historyQuery SET (RUN = TRUE, FORCE = FALSE)", NYdb::EStatus::BAD_REQUEST, "PQ sinks with deduplication");
            ExecQuery("ALTER STREAMING QUERY historyQuery SET (RUN = TRUE)", NYdb::EStatus::BAD_REQUEST, "PQ sinks with deduplication");
        } else {
            ExecQuery(
                "ALTER STREAMING QUERY historyQuery SET (FORCE = FALSE)" + body, NYdb::EStatus::BAD_REQUEST, "PQ sinks with deduplication");
        }

>>>>>>> 0981ab264cb (YQ-5980 fixed stopped streaming queries settings change (#64814))
        ExecQuery("ALTER STREAMING QUERY historyQuery SET (FORCE = TRUE)" + body);
        WriteTopicMessage(InputTopic, "live");
        ReadTopicMessages(OutputTopic, {"old", "new:live"});
    }

    Y_UNIT_TEST_TWIN_F(ChangedConsumerAheadOfCheckpointIsRewound, SharedReading, THistoryReplayFixture) {
        Init(/* enabled */ true, /* readFrom */ false, /* compressedGraph */ false, SharedReading);
        CreateScopedTopic(InputTopic);
        CreateScopedTopic(OutputTopic);
        AlterTopic(InputTopic, NYdb::NTopic::TAlterTopicSettings().BeginAddConsumer("replacement_consumer").EndAddConsumer());
        const auto body = [this](TStringBuf prefix, TStringBuf consumer) {
            return fmt::format(R"( AS DO BEGIN
                PRAGMA pq.Consumer = "{1}";
                PRAGMA pq.EnableDeduplication = "FALSE";
                INSERT INTO historySource.`{output_topic}` SELECT "{0}" || payload FROM historySource.`{input_topic}`
                    WITH (FORMAT = json_each_row, SCHEMA (payload String NOT NULL))
            END DO)", prefix, consumer, "input_topic"_a = InputTopic, "output_topic"_a = OutputTopic);
        };
        const auto waitConsumer = [&](bool running, const TString& consumer = "test_consumer") {
            NTestUtils::WaitFor(TDuration::Seconds(30), "consumer session", [&](TString& error) {
                const auto result = GetTopicClient()->DescribeConsumer(InputTopic, consumer,
                    NYdb::NTopic::TDescribeConsumerSettings().IncludeStats(true)).GetValue(TEST_OPERATION_TIMEOUT);
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
                const auto& stats = result.GetConsumerDescription().GetPartitions().front().GetPartitionConsumerStats();
                UNIT_ASSERT(stats);
                error = TString(stats->GetReadSessionId());
                return error.empty() != running;
            });
        };
        ExecQuery("CREATE STREAMING QUERY historyQuery" + body("", "test_consumer"));
        waitConsumer(true);
        WriteTopicMessage(InputTopic, R"({"payload":"old"})");
        ReadTopicMessages(OutputTopic, {"old"});
        WaitCheckpoint();
        ExecQuery("ALTER STREAMING QUERY historyQuery SET (RUN = FALSE)");
        waitConsumer(false);
        WriteTopicMessage(InputTopic, R"({"payload":"queued"})");
        const auto committed = GetTopicClient()->CommitOffset(InputTopic, 0, "replacement_consumer", 2).GetValue(TEST_OPERATION_TIMEOUT);
        UNIT_ASSERT_C(committed.IsSuccess(), committed.GetIssues().ToString());
        ExecQuery("ALTER STREAMING QUERY historyQuery SET (RUN = TRUE, FORCE = FALSE)" + body("new:", "replacement_consumer"));
        waitConsumer(true, "replacement_consumer");
        ReadTopicMessages(OutputTopic, {"old", "new:queued"});
    }

    Y_UNIT_TEST_TWIN_F(StatelessQueryContinuesWithoutForce, NewDeduplication, THistoryReplayFixture) {
        Init();
        CreateScopedTopic(InputTopic);
        CreateScopedTopic(OutputTopic);
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY historyQuery AS DO BEGIN
                PRAGMA pq.EnableDeduplication = "FALSE";
                INSERT INTO historySource.`{output_topic}` SELECT Data FROM historySource.`{input_topic}`
            END DO
        )", "input_topic"_a = InputTopic, "output_topic"_a = OutputTopic));
        WriteTopicMessage(InputTopic, "old");
        ReadTopicMessages(OutputTopic, {"old"});
        WaitCheckpoint();
        ExecQuery(fmt::format(R"(
            ALTER STREAMING QUERY historyQuery SET (FORCE = FALSE) AS DO BEGIN
                PRAGMA pq.EnableDeduplication = "{}";
                INSERT INTO historySource.`{output_topic}` SELECT "new:" || Data FROM historySource.`{input_topic}`
            END DO
        )", NewDeduplication ? "TRUE" : "FALSE", "input_topic"_a = InputTopic, "output_topic"_a = OutputTopic));
        WriteTopicMessage(InputTopic, "live");
        ReadTopicMessages(OutputTopic, {"old", "new:live"});
    }

    Y_UNIT_TEST_F(DisabledFlagPreservesExistingTextChangeRules, THistoryReplayFixture) {
        Init(false);
        CreateScopedTopic(InputTopic);
        CreateScopedTopic(OutputTopic);
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY historyQuery AS DO BEGIN
                INSERT INTO historySource.`{output_topic}` SELECT Data FROM historySource.`{input_topic}`
            END DO
        )", "input_topic"_a = InputTopic, "output_topic"_a = OutputTopic));
        WriteTopicMessage(InputTopic, "old");
        ReadTopicMessages(OutputTopic, {"old"});
        WaitCheckpoint();
        const std::string body = fmt::format(R"( AS DO BEGIN
            INSERT INTO historySource.`{output_topic}` SELECT "new:" || Data FROM historySource.`{input_topic}`
        END DO)", "input_topic"_a = InputTopic, "output_topic"_a = OutputTopic);
<<<<<<< HEAD
        ExecQuery("ALTER STREAMING QUERY historyQuery SET (FORCE = FALSE)" + body,
            NYdb::EStatus::PRECONDITION_FAILED, "Changing the query text will result in the loss of the checkpoint.");
        ExecQuery("ALTER STREAMING QUERY historyQuery SET (FORCE = TRUE)" + body);
=======
        ExecQuery("ALTER STREAMING QUERY historyQuery SET (FORCE = FALSE)" + body, NYdb::EStatus::PRECONDITION_FAILED,
            "Changing the query text will result in the loss of the checkpoint.");
        ExecQuery("ALTER STREAMING QUERY historyQuery SET (RUN = FALSE, FORCE = TRUE)" + body);
        ExecQuery("ALTER STREAMING QUERY historyQuery SET (RUN = TRUE, FORCE = FALSE)", NYdb::EStatus::PRECONDITION_FAILED,
            "state recomputation is disabled");
        ExecQuery("ALTER STREAMING QUERY historyQuery SET (RUN = TRUE)");
>>>>>>> 0981ab264cb (YQ-5980 fixed stopped streaming queries settings change (#64814))
        WriteTopicMessage(InputTopic, "live");
        ReadTopicMessages(OutputTopic, {"old", "new:live"});
    }

    Y_UNIT_TEST_TWIN_F(ReadFromBypassesHistoryReplay, Replace, THistoryReplayFixture) {
        Init(/* enabled */ true, /* readFrom */ true);
        CreateScopedTopic(InputTopic);
        CreateScopedTopic(OutputTopic);
        ExecQuery(fmt::format(R"(
            CREATE STREAMING QUERY historyQuery AS DO BEGIN
                PRAGMA pq.EnableDeduplication = "TRUE";
                INSERT INTO historySource.`{output_topic}` SELECT Data FROM historySource.`{input_topic}`
            END DO
        )", "input_topic"_a = InputTopic, "output_topic"_a = OutputTopic));
        WriteTopicMessage(InputTopic, "old");
        ReadTopicMessages(OutputTopic, {"old"});
        WaitCheckpoint();
        // This sink cannot replay history. Explicit READ_FROM must still work without FORCE.
        ExecQuery(std::string(Replace
            ? "CREATE OR REPLACE STREAMING QUERY historyQuery WITH (READ_FROM = LATEST)"
            : "ALTER STREAMING QUERY historyQuery SET (READ_FROM = LATEST)") + fmt::format(R"( AS DO BEGIN
                PRAGMA pq.EnableDeduplication = "TRUE";
                INSERT INTO historySource.`{output_topic}` SELECT "new:" || Data FROM historySource.`{input_topic}`
            END DO)", "input_topic"_a = InputTopic, "output_topic"_a = OutputTopic));
        WaitCheckpoint();
        WriteTopicMessage(InputTopic, "live");
        ReadTopicMessages(OutputTopic, {"old", "new:live"});
    }

    Y_UNIT_TEST_TWIN_F(NestedWindowsReplayCompleteAggregates, ExplicitOutputFrom, THistoryReplayFixture) {
        Init();
        CreateScopedTopic(InputTopic);
        const auto body = [this](ui32 innerWindow, TStringBuf sensor) {
            return fmt::format(R"( DO BEGIN
                $input = SELECT CAST(ts AS Timestamp) AS event_time, k FROM historySource.`{input_topic}` WITH (
                    FORMAT = json_each_row, SCHEMA(ts String NOT NULL, k String NOT NULL),
                    WATERMARK = CAST(ts AS Timestamp) - Interval('PT5S'), WATERMARK_IDLE_TIMEOUT = "PT1H"
                );
                $inner = SELECT HOP_END() AS event_time, COUNT(*) AS n FROM $input WHERE k = "data"
                    GROUP BY HoppingWindow(event_time, 'PT1S', 'PT{}S');
                INSERT INTO historySink.`{metrics_project}/tests/custom`
                    SELECT HOP_END() AS ts, SUM(n) AS value, "{}" AS sensor FROM $inner
                    GROUP BY HoppingWindow(event_time, 'PT2S', 'PT4S')
                END DO)", innerWindow, sensor, "input_topic"_a = InputTopic, "metrics_project"_a = ReplayMetrics.ProjectId);
        };
        ExecQuery("CREATE STREAMING QUERY historyQuery AS " + body(3, "old-nested"));
        const auto base = TInstant::Seconds(TInstant::Now().Seconds() / 2 * 2);
        for (ui32 second = 0; second < 20; ++second) {
            WriteEvent(base + TDuration::Seconds(second));
        }
        WriteEvent(base + TDuration::Seconds(20), "watermark");
        WaitMetric("old-nested", base.Seconds() + 14, 12);
        WaitCheckpoint();
        if constexpr (ExplicitOutputFrom) {
            ExecQuery(fmt::format("ALTER STREAMING QUERY historyQuery SET (OUTPUT_FROM = Timestamp(\"{}\")) AS {}",
                (base + TDuration::Seconds(12)).ToString(), body(2, "new-nested")));
        } else {
            ExecQuery("ALTER STREAMING QUERY historyQuery SET (FORCE = FALSE) AS " + body(2, "new-nested"));
        }
        WaitMetric("new-nested", base.Seconds() + 12, 8);
        if constexpr (ExplicitOutputFrom) {
            AssertNoEarlierMetrics("new-nested", base.Seconds() + 12);
        }
    }
}

} // namespace NKikimr::NKqp
