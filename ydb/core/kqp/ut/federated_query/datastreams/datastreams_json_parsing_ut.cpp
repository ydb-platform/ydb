#include "common.h"

#include <fmt/format.h>

namespace NKikimr::NKqp {

using namespace fmt::literals;

namespace {

class TJsonParsingFixture: public TStreamingTestFixture {
public:
    void Init(bool structuredParsing = true) {
        auto& flags = *SetupAppConfig().MutableFeatureFlags();
        flags.SetEnableSharedReadingInStreamingQueries(true);
        flags.SetEnableSharedReadingStructuredJsonParsing(structuredParsing);

        CreateTopic(Topic, std::nullopt, /* local */ true);
        ExecQuery("GRANT ALL ON `/Root` TO `" BUILTIN_ACL_ROOT "`");
        ExecQuery(fmt::format(R"(
            CREATE EXTERNAL DATA SOURCE jsonSource WITH (
                SOURCE_TYPE = "Ydb",
                LOCATION = "{endpoint}",
                DATABASE_NAME = "{database}",
                AUTH_METHOD = "NONE",
                SHARED_READING = "true"
            );
        )", "endpoint"_a = GetKikimrRunner()->GetEndpoint(), "database"_a = TEST_DATABASE));
    }

    NYdb::NQuery::TAsyncExecuteQueryResult StartReading(
        ui64 rows, bool skipJsonErrors = false, const char* schema = "value String NOT NULL", const char* projection = "value") {
        return GetQueryClient()->ExecuteQuery(fmt::format(R"(
            SELECT {projection} FROM jsonSource.`{topic}` WITH (
                STREAMING = "TRUE",
                FORMAT = "json_each_row",
                `skip.json.errors` = "{skip_errors}",
                SCHEMA = ({schema})
            ) LIMIT {rows};
        )", "topic"_a = Topic, "skip_errors"_a = skipJsonErrors ? "true" : "false", "rows"_a = rows, "schema"_a = schema,
                                                  "projection"_a = projection), NYdb::NQuery::TTxControl::NoTx(),
            NYdb::NQuery::TExecuteQuerySettings()
                .ClientTimeout(TDuration::Seconds(30))
                .RetrySettings(NYdb::NRetry::TRetryOperationSettings().MaxRetries(0)));
    }

    NYdb::NQuery::TExecuteQueryResult ReadStructured(const std::string& message, bool skipJsonErrors = false) {
        auto asyncResult = StartReading(1, skipJsonErrors, "payload Struct<id: String> NOT NULL", "payload.id AS value");
        Sleep(TDuration::Seconds(1));
        WriteTopicMessages(Topic, { message }, 0, /* local */ true);
        return asyncResult.ExtractValueSync();
    }

    void CheckStructuredError(const std::string& message, const std::string& issue, bool skipJsonErrors = false) {
        const auto result = ReadStructured(message, skipJsonErrors);
        UNIT_ASSERT(!result.IsSuccess());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), issue);
    }

    void CheckMessages(
        std::vector<std::string> messages, std::vector<std::string> expected, bool skipJsonErrors = false, bool structuredParsing = true) {
        // Read through a separate topic message so LIMIT cannot hide extra rows from the last tested message.
        messages.emplace_back(R"({"value":"__end_of_test__"})");
        expected.emplace_back("__end_of_test__");
        Init(structuredParsing);
        auto asyncResult = StartReading(expected.size(), skipJsonErrors);
        Sleep(TDuration::Seconds(1));
        WriteTopicMessages(Topic, messages, 0, /* local */ true);
        const auto result = asyncResult.ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSets().size(), 1);
        std::vector<std::string> actual;
        CheckScriptResult(result.GetResultSet(0), 1, expected.size(), [&](NYdb::TResultSetParser& row) {
            actual.emplace_back(row.ColumnParser("value").GetString());
        });
        UNIT_ASSERT_VALUES_EQUAL(actual, expected);
    }

    static constexpr char Topic[] = "jsonParsing";
};

}   // namespace

Y_UNIT_TEST_SUITE(KqpFederatedQueryDatastreamsJsonParsing) {
    Y_UNIT_TEST_F(StructuredParsingDisabled, TJsonParsingFixture) {
        Init(false);
        CheckStructuredError(R"({"payload":{"id":"valid"}})", "Structured Json Parsing is disabled");
    }

    Y_UNIT_TEST_F(StructuredParsingDisabledWithSkipErrors, TJsonParsingFixture) {
        Init(false);
        CheckStructuredError(R"({"payload":{"id":"valid"}})", "Structured Json Parsing is disabled", /* skipJsonErrors */ true);
    }

    Y_UNIT_TEST_F(ScalarWithStructuredParsingDisabled, TJsonParsingFixture) {
        CheckMessages({ R"({"value":"scalar"})" }, { "scalar" }, /* skipJsonErrors */ false, /* structuredParsing */ false);
    }

    Y_UNIT_TEST_F(StructuredParsingEnabled, TJsonParsingFixture) {
        Init();
        const auto result = ReadStructured(R"({"payload":{"id":"valid"}})");
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        CheckScriptResult(result.GetResultSet(0), 1, 1, [](NYdb::TResultSetParser& row) {
            UNIT_ASSERT_VALUES_EQUAL(row.ColumnParser("value").GetString(), "valid");
        });
    }

    Y_UNIT_TEST_F(StructuredValueTypeMismatch, TJsonParsingFixture) {
        Init();
        CheckStructuredError(R"({"payload":{"id":42}})", "got parsing error for column 'payload'");
    }

    Y_UNIT_TEST_F(StructuredValueTruncated, TJsonParsingFixture) {
        Init();
        CheckStructuredError(R"({"payload":{"id":"unfinished")", "Failed to parse json message for offset 0");
    }

    Y_UNIT_TEST_F(NewlineSeparatedObjectsInEachMessage, TJsonParsingFixture) {
        CheckMessages({
                          "{\"value\":\"first\"}\n{\"value\":\"second\"}", "{\"value\":\"third\"}\n{\"value\":\"fourth\"}",
                      },
            { "first", "second", "third", "fourth" });
    }

    Y_UNIT_TEST_F(ArrayOfObjectsInEachMessage, TJsonParsingFixture) {
        CheckMessages({
                          R"([{"value":"first"},{"value":"second"}])", R"([{"value":"third"},{"value":"fourth"}])",
                      },
            { "first", "second", "third", "fourth" });
    }

    Y_UNIT_TEST_F(JsonCannotCrossTopicMessageBoundary, TJsonParsingFixture) {
        Init();
        auto asyncResult = StartReading(1);
        Sleep(TDuration::Seconds(1));
        // Concatenation is valid JSON, but each topic message is malformed.
        WriteTopicMessages(Topic, { R"({"value":)", R"("split"})" }, 0, /* local */ true);
        const auto result = asyncResult.ExtractValueSync();
        UNIT_ASSERT(!result.IsSuccess());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Failed to parse json message");
    }

    Y_UNIT_TEST_F(SkipMalformedMessageBetweenValidMessages, TJsonParsingFixture) {
        CheckMessages({
                          "{\"value\":\"first\"}\n{\"value\":\"second\"}", R"([{"value":"third"},{"value":"fourth"}])", "{",
                          R"([{"value":"fifth"},{"value":"sixth"}])",
                      },
            { "first", "second", "third", "fourth", "fifth", "sixth" }, /* skipJsonErrors */ true);
    }

    Y_UNIT_TEST_F(TrailingEmptyAndMalformedMessages, TJsonParsingFixture) {
        CheckMessages({ R"([{"value":"first"},{"value":"second"}])", "[]", " \n", "{" }, { "first", "second" }, /* skipJsonErrors */ true);
    }
}

}   // namespace NKikimr::NKqp
