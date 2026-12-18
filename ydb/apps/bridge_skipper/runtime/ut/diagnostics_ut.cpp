#include <ydb/apps/bridge_skipper/runtime/diagnostics.h>
#include <ydb/apps/bridge_skipper/runtime/ydb_clients.h>
#include <library/cpp/logger/record.h>
#include <library/cpp/json/json_writer.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/string/cast.h>

#include <iterator>

namespace NBridgeSkipper {
namespace {

class TRecordingBackend final : public TLogBackend {
public:
    TString Text;
    ELogPriority Priority = TLOG_INFO;
    TLogRecord::TMetaFlags MetaFlags;
    unsigned Reopens = 0;

    void WriteData(const TLogRecord& record) override {
        Text = TString(record.Data, record.Len);
        Priority = record.Priority;
        MetaFlags = record.MetaFlags;
    }

    void ReopenLog() override {
        ++Reopens;
    }
};

} // namespace

Y_UNIT_TEST_SUITE(TDiagnostics) {
    Y_UNIT_TEST(CaptureBackendRedactsInFlightCredentialsInBothStoreAndOutput) {
        TString loaded = "startup-secret";
        auto tokens = std::make_shared<TTokenSource>(TString("unused"), loaded,
            [&](const auto&) { return TMaybe<TString>(loaded); });
        const TRedactor redactor(tokens);
        const auto pending = redactor.ForRequest();
        loaded = "in-flight-secret";
        tokens->Reload();
        UNIT_ASSERT_VALUES_EQUAL(tokens->GetAuthInfo(), "in-flight-secret");
        loaded = "current-secret";
        tokens->Reload();
        auto store = std::make_shared<TDiagnosticStore>("capture", "debug");
        auto* output = new TRecordingBackend;
        const auto backend = CreateCaptureBackend(store, tokens, TAutoPtr<TLogBackend>(output));
        const TString record = R"({"priority":"WARNING","microseconds":1234567,"message":"in-flight-secret current-secret"})" "\n";
        const TString expected = R"({"priority":"WARNING","microseconds":1234567,"message":"[REDACTED] [REDACTED]"})" "\n";
        const TLogRecord::TMetaFlags flags{{"category", "credentials"}};
        // Raw bytes bypass the RPC decoder, exercising the shared-source view.
        backend->WriteData(TLogRecord(TLOG_WARNING, record.data(), record.size(), flags));
        const auto logs = store->ReadLogs();
        UNIT_ASSERT_VALUES_EQUAL(logs["rows"].GetArray().size(), 1);
        const auto& row = logs["rows"][0];
        UNIT_ASSERT_VALUES_EQUAL(row["message"].GetString(), expected);
        UNIT_ASSERT_VALUES_EQUAL(row["level"].GetString(), "warn");
        UNIT_ASSERT_VALUES_EQUAL(row["at"].GetString(), TInstant::MicroSeconds(1234567).ToString());
        UNIT_ASSERT_VALUES_EQUAL(output->Text, expected);
        UNIT_ASSERT_VALUES_EQUAL(output->Priority, TLOG_WARNING);
        UNIT_ASSERT(output->MetaFlags == flags);

        // Redact the complete record before truncating the retained diagnostic.
        const TString longRecord = TString(4090, 'x') + "in-flight-secret " + TString(40, 'y');
        const TString longExpected = TString(4090, 'x') + "[REDACTED] " + TString(40, 'y');
        backend->WriteData(TLogRecord(TLOG_INFO, longRecord.data(), longRecord.size()));
        UNIT_ASSERT_VALUES_EQUAL(output->Text, longExpected);
        UNIT_ASSERT_VALUES_EQUAL(store->ReadLogs()["rows"][1]["message"].GetString(), longExpected.substr(0, 4096));
        backend->ReopenLog();
        UNIT_ASSERT_VALUES_EQUAL(output->Reopens, 1);
    }

    Y_UNIT_TEST(CaptureBackendRetainsWholeUtf8CharactersWithinByteLimit) {
        auto store = std::make_shared<TDiagnosticStore>("capture");
        auto* output = new TRecordingBackend;
        const auto tokens = std::make_shared<TTokenSource>(Nothing(), TString());
        const auto backend = CreateCaptureBackend(store, tokens, TAutoPtr<TLogBackend>(output));
        constexpr size_t Limit = 4096;
        const TStringBuf jsonPrefix = R"({"message":")";
        const TStringBuf rune = "😀";

        const TString splitPrefix = TString(jsonPrefix) + TString(Limit - jsonPrefix.size() - 1, 'x');
        const TString splitRecord = splitPrefix + rune + R"("})";
        backend->WriteData(TLogRecord(TLOG_INFO, splitRecord.data(), splitRecord.size()));
        UNIT_ASSERT_VALUES_EQUAL(output->Text, splitRecord);
        UNIT_ASSERT_VALUES_EQUAL(store->ReadLogs()["rows"][0]["message"].GetString(), splitPrefix);

        const TString fittingPrefix = TString(jsonPrefix) + TString(Limit - jsonPrefix.size() - rune.size(), 'x') + rune;
        const TString fittingRecord = fittingPrefix + R"("})";
        backend->WriteData(TLogRecord(TLOG_INFO, fittingRecord.data(), fittingRecord.size()));
        UNIT_ASSERT_VALUES_EQUAL(output->Text, fittingRecord);
        UNIT_ASSERT_VALUES_EQUAL(store->ReadLogs()["rows"][1]["message"].GetString(), fittingPrefix);
    }

    Y_UNIT_TEST(MutationErrorSummaryIncludesStatusAndIssue) {
        TDiagnosticStore store("boot");
        store.Log("error", R"({"event":"mutation_outcome","message":"Mutation completed","status":"INTERNAL_ERROR","issues":"No quorum"})", TInstant::Seconds(1));
        const auto logs = store.ReadLogs({}, "error");
        UNIT_ASSERT_VALUES_EQUAL(logs["rows"][0]["summary"].GetString(), "mutation_outcome · Mutation completed · INTERNAL_ERROR: No quorum");
    }

    Y_UNIT_TEST(RetentionAndCursorsReportEvictionAndBootGaps) {
        TDiagnosticStore store("boot");
        for (ui64 n = 1; n <= 1005; ++n) {
            NJson::TJsonValue detail(NJson::JSON_MAP);
            detail["generation"] = ::ToString(n);
            store.History("view", std::move(detail), TInstant::Seconds(n));
        }
        auto history = store.ReadHistory("boot:1");
        UNIT_ASSERT(history["coverage_gap"].GetBoolean());
        UNIT_ASSERT_VALUES_EQUAL(history["rows"].GetArray().size(), 1000);
        UNIT_ASSERT_VALUES_EQUAL(history["rows"][0]["cursor"].GetString(), "boot:6");
        UNIT_ASSERT_VALUES_EQUAL(history["retained_count"].GetUInteger(), 1000);
        UNIT_ASSERT_VALUES_EQUAL(history["dropped_count"].GetUInteger(), 5);
        UNIT_ASSERT_VALUES_EQUAL(history["oldest_at"].GetString(), TInstant::Seconds(6).ToString());
        history = store.ReadHistory("boot:1004");
        UNIT_ASSERT(!history["coverage_gap"].GetBoolean());
        UNIT_ASSERT_VALUES_EQUAL(history["rows"].GetArray().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(history["next_cursor"].GetString(), "boot:1005");
        UNIT_ASSERT_VALUES_EQUAL(history["dropped_count"].GetUInteger(), 5);
        UNIT_ASSERT(!history["tail_clipped"].GetBoolean());
        UNIT_ASSERT(store.ReadHistory()["coverage_gap"].GetBoolean());
        UNIT_ASSERT(store.ReadHistory("old-boot:1005")["coverage_gap"].GetBoolean());
        for (ui64 n = 0; n < 5005; ++n) {
            store.Log("info", "retained message", TInstant::Seconds(n + 1));
        }
        const auto logs = store.ReadLogs("boot:1");
        UNIT_ASSERT_VALUES_EQUAL(logs["rows"].GetArray().size(), 5000);
        UNIT_ASSERT_VALUES_EQUAL(logs["retained_count"].GetUInteger(), 5000);
        UNIT_ASSERT_VALUES_EQUAL(logs["dropped_count"].GetUInteger(), 5);
        UNIT_ASSERT_VALUES_EQUAL(logs["oldest_at"].GetString(), TInstant::Seconds(6).ToString());
        UNIT_ASSERT(logs["coverage_gap"].GetBoolean());
        UNIT_ASSERT(store.ReadLogs()["coverage_gap"].GetBoolean());
        UNIT_ASSERT(!store.ReadLogs("boot:5004")["coverage_gap"].GetBoolean());
        UNIT_ASSERT(!logs["debug_available"].GetBoolean());
    }

    Y_UNIT_TEST(FiltersKeepSeverityThresholdAndCaseInsensitiveSearchAndPile) {
        TDiagnosticStore store("boot", "debug");
        store.Log("debug", "PileA lost quorum", TInstant::Seconds(1));
        store.Log("warn", "PileA lost quorum", TInstant::Seconds(2));
        store.Log("error", "PileB lost quorum", TInstant::Seconds(3));
        store.Log("info", "PileA preparing", TInstant::Seconds(4));
        const auto filtered = store.ReadLogs({}, "info", "LOST", "pilea");
        UNIT_ASSERT_VALUES_EQUAL(filtered["rows"].GetArray().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(filtered["rows"][0]["level"].GetString(), "warn");
        UNIT_ASSERT_VALUES_EQUAL(filtered["next_cursor"].GetString(), "boot:4");
        UNIT_ASSERT(filtered["debug_available"].GetBoolean());
    }

    Y_UNIT_TEST(FiltersLogsByUnicodeSearchWithoutCase) {
        TDiagnosticStore store("boot");
        store.Log("info", "ОШИБКА запуска", TInstant::Seconds(1));
        store.Log("info", "сервис запущен", TInstant::Seconds(2));
        const auto logs = store.ReadLogs({}, {}, "ошибка");
        UNIT_ASSERT_VALUES_EQUAL(logs["rows"].GetArray().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(logs["rows"][0]["message"].GetString(), "ОШИБКА запуска");
    }

    Y_UNIT_TEST(FiltersLogsByUnicodePileWithoutCase) {
        TDiagnosticStore store("boot");
        store.Log("info", "узел СЕВЕР готов", TInstant::Seconds(1));
        store.Log("info", "узел ЮГ готов", TInstant::Seconds(2));
        const auto logs = store.ReadLogs({}, {}, {}, "север");
        UNIT_ASSERT_VALUES_EQUAL(logs["rows"].GetArray().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(logs["rows"][0]["message"].GetString(), "узел СЕВЕР готов");
    }

    Y_UNIT_TEST(FiltersLogsWithIncompleteUtf8) {
        TDiagnosticStore store("boot");
        store.Log("info", "PILEA: \xD0", TInstant::Seconds(1));
        store.Log("info", "PILEB: \xD0", TInstant::Seconds(2));
        const auto logs = store.ReadLogs({}, {}, {}, "pilea");
        UNIT_ASSERT_VALUES_EQUAL(logs["rows"].GetArray().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(logs["rows"][0]["message"].GetString(), "PILEA: \xD0");
    }

    Y_UNIT_TEST(MalformedUtf8UsesByteMatchingForBothOperands) {
        TDiagnosticStore store("boot");
        store.Log("info", "ОШИБКА \xD0", TInstant::Seconds(1));
        store.Log("info", "ОШИБКА \xED\xA0\x80", TInstant::Seconds(2));
        store.Log("info", "ОШИБКА", TInstant::Seconds(3));

        for (const TStringBuf malformed : {"ОШИБКА \xD0", "ОШИБКА \xED\xA0\x80"}) {
            UNIT_ASSERT_VALUES_EQUAL(store.ReadLogs({}, {}, malformed)["rows"].GetArray().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(store.ReadLogs({}, {}, {}, malformed)["rows"].GetArray().size(), 1);
        }
        UNIT_ASSERT_VALUES_EQUAL(store.ReadLogs({}, {}, "ОШИБКА")["rows"].GetArray().size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(store.ReadLogs({}, {}, {}, "ОШИБКА")["rows"].GetArray().size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(store.ReadLogs({}, {}, "ошибка")["rows"].GetArray().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(store.ReadLogs({}, {}, {}, "ошибка")["rows"].GetArray().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(store.ReadLogs({}, {}, "BOOT:2")["rows"].GetArray().size(), 1);

        TDiagnosticStore valid("boot");
        valid.Log("info", "ОШИБКА Я", TInstant::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(valid.ReadLogs({}, {}, "ОШИБКА \xD0")["rows"].GetArray().size(), 1);
        UNIT_ASSERT(valid.ReadLogs({}, {}, "ошибка \xD0")["rows"].GetArray().empty());
    }

    Y_UNIT_TEST(TailReadsPreserveMatchingOrderCursorsAndWholeStreamMetadata) {
        TDiagnosticStore store("boot", "debug");
        for (ui64 n = 1; n <= 6; ++n) {
            store.Log(n % 2 ? "debug" : "warn", n % 2 ? "pileB record" : "pileA record", TInstant::Seconds(n));
            store.History("view", NJson::TJsonValue(NJson::JSON_MAP), TInstant::Seconds(n));
        }
        auto logs = store.ReadLogs({}, "info", "RECORD", "pilea", 2);
        UNIT_ASSERT_VALUES_EQUAL(logs["rows"].GetArray().size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(logs["rows"][0]["cursor"].GetString(), "boot:4");
        UNIT_ASSERT_VALUES_EQUAL(logs["rows"][1]["cursor"].GetString(), "boot:6");
        UNIT_ASSERT_VALUES_EQUAL(logs["retained_count"].GetUInteger(), 6);
        UNIT_ASSERT_VALUES_EQUAL(logs["total_count"].GetUInteger(), 6);
        UNIT_ASSERT_VALUES_EQUAL(logs["oldest_at"].GetString(), TInstant::Seconds(1).ToString());
        UNIT_ASSERT_VALUES_EQUAL(logs["next_cursor"].GetString(), "boot:6");
        UNIT_ASSERT(!logs["coverage_gap"].GetBoolean());
        UNIT_ASSERT(logs["tail_clipped"].GetBoolean());
        logs = store.ReadLogs("boot:2", "info", {}, "pilea", 1);
        UNIT_ASSERT_VALUES_EQUAL(logs["rows"][0]["cursor"].GetString(), "boot:6");
        UNIT_ASSERT(!logs["coverage_gap"].GetBoolean());
        UNIT_ASSERT(logs["tail_clipped"].GetBoolean());
        logs = store.ReadLogs("boot:4", "info", {}, "pilea", 1);
        UNIT_ASSERT_VALUES_EQUAL(logs["rows"].GetArray().size(), 1);
        UNIT_ASSERT(!logs["coverage_gap"].GetBoolean());
        UNIT_ASSERT(!logs["tail_clipped"].GetBoolean());
        logs = store.ReadLogs("boot:6", "info", {}, "pilea", 1);
        UNIT_ASSERT(logs["rows"].GetArray().empty());
        UNIT_ASSERT(!logs["coverage_gap"].GetBoolean());
        UNIT_ASSERT_VALUES_EQUAL(store.ReadLogs({}, "info", {}, "pilea")["rows"].GetArray().size(), 3);
        UNIT_ASSERT(store.ReadLogs({}, {}, "absent", {}, 2)["rows"].GetArray().empty());

        auto history = store.ReadHistory("boot:2", 2);
        UNIT_ASSERT_VALUES_EQUAL(history["rows"].GetArray().size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(history["rows"][0]["cursor"].GetString(), "boot:5");
        UNIT_ASSERT_VALUES_EQUAL(history["rows"][1]["cursor"].GetString(), "boot:6");
        UNIT_ASSERT(!history["coverage_gap"].GetBoolean());
        UNIT_ASSERT(history["tail_clipped"].GetBoolean());
        UNIT_ASSERT_VALUES_EQUAL(history["retained_count"].GetUInteger(), 6);
        UNIT_ASSERT_VALUES_EQUAL(history["next_cursor"].GetString(), "boot:6");
        UNIT_ASSERT(!store.ReadHistory("boot:4", 2)["coverage_gap"].GetBoolean());
        UNIT_ASSERT(store.ReadHistory("old:6", 2)["coverage_gap"].GetBoolean());
        UNIT_ASSERT(store.ReadHistory({}, 0)["rows"].GetArray().empty());
        UNIT_ASSERT_VALUES_EQUAL(store.ReadHistory()["rows"].GetArray().size(), 6);
    }

    Y_UNIT_TEST(FreshStreamsDistinguishTailClippingFromCoverageLoss) {
        TDiagnosticStore store("fresh");
        UNIT_ASSERT(!store.ReadHistory()["coverage_gap"].GetBoolean());
        UNIT_ASSERT(!store.ReadLogs()["coverage_gap"].GetBoolean());
        for (ui64 n = 1; n <= 4; ++n) {
            store.History("view", NJson::TJsonValue(NJson::JSON_MAP), TInstant::Seconds(n));
            store.Log("info", "Fresh retained record", TInstant::Seconds(n));
        }
        for (const auto& excerpt : {store.ReadHistory({}, 2), store.ReadLogs({}, {}, {}, {}, 2)}) {
            UNIT_ASSERT_VALUES_EQUAL(excerpt["rows"].GetArray().size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(excerpt["retained_count"].GetUInteger(), 4);
            UNIT_ASSERT_VALUES_EQUAL(excerpt["dropped_count"].GetUInteger(), 0);
            UNIT_ASSERT(!excerpt["coverage_gap"].GetBoolean());
            UNIT_ASSERT(excerpt["tail_clipped"].GetBoolean());
        }
        for (const auto& complete : {store.ReadHistory(), store.ReadLogs()}) {
            UNIT_ASSERT_VALUES_EQUAL(complete["rows"].GetArray().size(), 4);
            UNIT_ASSERT(!complete["coverage_gap"].GetBoolean());
            UNIT_ASSERT(!complete["tail_clipped"].GetBoolean());
        }
        for (const TString cursor : {"fresh:999", "previous-boot:4"}) {
            UNIT_ASSERT(store.ReadHistory(cursor)["coverage_gap"].GetBoolean());
            UNIT_ASSERT(store.ReadLogs(cursor)["coverage_gap"].GetBoolean());
        }
    }

    Y_UNIT_TEST(HistoryPublishesCanonicalSummariesAndOriginLabels) {
        TDiagnosticStore store("history");
        const std::pair<TString, TString> origins[] = {
            {"baseline", "Baseline"}, {"inferred", "Inferred"}, {"external", "External/unknown"},
            {"manual", "Manual"}, {"auto", "Auto"}, {"operator", "Operator"},
            {"skipper", "Skipper"}, {"unrecognized", "External/unknown"}
        };
        for (const auto& [origin, label] : origins) {
            NJson::TJsonValue detail(NJson::JSON_MAP);
            detail["origin"] = origin;
            detail["message"] = "Observed pile state transition";
            store.History("view", std::move(detail), TInstant::Seconds(1));
        }
        const auto history = store.ReadHistory();
        for (size_t index = 0; index < std::size(origins); ++index) {
            const auto& row = history["rows"][index];
            UNIT_ASSERT_VALUES_EQUAL(row["origin"].GetString(), origins[index].first);
            UNIT_ASSERT_VALUES_EQUAL(row["origin_label"].GetString(), origins[index].second);
            UNIT_ASSERT_VALUES_EQUAL(row["summary"].GetString(), "Observed pile state transition");
        }
    }

    Y_UNIT_TEST(LogSummaryIsSharedForPlainAndStructuredRecords) {
        TDiagnosticStore store("boot");
        store.Log("info", "Plain log message", TInstant::Seconds(1));
        store.Log("info", R"({"component":"SKIPPER","event":"ready","message":""})", TInstant::Seconds(2));
        store.Log("info", R"({"component":"SKIPPER","event":"ready","message":"Controller ready"})", TInstant::Seconds(3));
        store.Log("info", "123", TInstant::Seconds(4));
        store.Log("info", "[]", TInstant::Seconds(5));
        const auto logs = store.ReadLogs();
        UNIT_ASSERT_VALUES_EQUAL(logs["rows"][0]["summary"].GetString(), "Plain log message");
        UNIT_ASSERT_VALUES_EQUAL(logs["rows"][1]["summary"].GetString(), "SKIPPER · ready");
        UNIT_ASSERT_VALUES_EQUAL(logs["rows"][2]["summary"].GetString(), "SKIPPER · ready · Controller ready");
        UNIT_ASSERT_VALUES_EQUAL(logs["rows"][3]["summary"].GetString(), "123");
        UNIT_ASSERT_VALUES_EQUAL(logs["rows"][4]["summary"].GetString(), "[]");
        UNIT_ASSERT_VALUES_EQUAL(store.ReadLogs({}, {}, "SKIPPER · ready")["rows"].GetArray().size(), 2);
    }

    Y_UNIT_TEST(DatabaseImpactSurvivesCompletionAndEvictionOfAnotherAttempt) {
        TDiagnosticStore store("boot");
        NJson::TJsonValue details(NJson::JSON_MAP);
        NJson::TJsonValue impact(NJson::JSON_MAP);
        impact["warnings"].AppendValue("/Root/shared");
        impact["coverage_issue"] = "first diagnostic";
        store.Operation("first", details, true, &impact);
        store.Operation("first", details, false);
        store.Operation("first", details, false);
        store.Operation("retry", details, true, &impact);
        impact["coverage_issue"] = "second diagnostic";
        store.Operation("different", details, true, &impact);
        for (ui64 n = 0; n < 1000; ++n) {
            store.Operation(::ToString(n), details, false);
        }
        UNIT_ASSERT(!store.ReadOperation("first"));
        store.Operation("retry", details, false);
        UNIT_ASSERT(!store.ReadOperation("retry", false)->Has("database_impact"));
        UNIT_ASSERT_VALUES_EQUAL((*store.ReadOperation("retry"))["database_impact"]["coverage_issue"].GetString(), "first diagnostic");
        UNIT_ASSERT_VALUES_EQUAL((*store.ReadOperation("different"))["database_impact"]["coverage_issue"].GetString(), "second diagnostic");
    }

    Y_UNIT_TEST(RetainedDatabaseReportsShareAByteBudget) {
        NJson::TJsonValue impact(NJson::JSON_MAP);
        impact["warnings"].AppendValue("/Root/a");
        const auto limit = NJson::WriteJson(impact, false, true).size();
        TDiagnosticStore store("boot", "info", limit);
        NJson::TJsonValue summary(NJson::JSON_MAP);
        summary["affected_databases"] = 1;
        store.Operation("first", summary, false, &impact);
        store.Operation("same", summary, false, &impact);
        UNIT_ASSERT(store.ReadOperation("same")->Has("database_impact"));
        impact["warnings"][0] = "/Root/b";
        store.Operation("other", summary, true, &impact);
        store.Operation("other", summary, false);
        const auto other = store.ReadOperation("other");
        UNIT_ASSERT_VALUES_EQUAL((*other)["affected_databases"].GetUInteger(), 1);
        UNIT_ASSERT((*other)["database_impact_omitted"].GetBoolean());
        UNIT_ASSERT(!other->Has("database_impact"));
        for (ui64 n = 0; n < 1000; ++n) {
            store.Operation(::ToString(n), summary, false);
        }
        auto oversized = impact;
        oversized["warnings"].AppendValue("/Root/c");
        store.Operation("oversized", summary, true, &oversized);
        UNIT_ASSERT((*store.ReadOperation("oversized"))["database_impact_omitted"].GetBoolean());
        store.Operation("fits-again", summary, true, &impact);
        UNIT_ASSERT(store.ReadOperation("fits-again")->Has("database_impact"));
    }

    Y_UNIT_TEST(CompletedCapacityNeverEvictsAnInFlightOperation) {
        TDiagnosticStore store("boot");
        store.Operation("inflight", NJson::TJsonValue(NJson::JSON_MAP), true);
        for (ui64 n = 0; n < 1002; ++n) {
            store.Operation("done-" + ::ToString(n), NJson::TJsonValue(NJson::JSON_MAP), false);
        }
        UNIT_ASSERT(store.ReadOperation("inflight"));
        UNIT_ASSERT(!store.ReadOperation("done-0"));
        UNIT_ASSERT(!store.ReadOperation("done-1"));
        UNIT_ASSERT(store.ReadOperation("done-2"));
        UNIT_ASSERT(store.ReadOperation("done-1001"));
    }
}

} // namespace NBridgeSkipper
