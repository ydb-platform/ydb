#include "../cpp/optimizer_trace_output.h"

#include <library/cpp/testing/unittest/registar.h>
#include <util/folder/tempdir.h>
#include <util/stream/file.h>

#include <stdexcept>

#ifdef _unix_
#include <sys/wait.h>
#include <unistd.h>
#endif

namespace optimizer_trace {
namespace {

void Check(Result result) {
    UNIT_ASSERT_C(result, result.error);
}

void Submit(TraceOutput& output, const std::string& title) {
    UNIT_ASSERT_C(output.isOpen(), output.error());
    Check(output.begin({.title = title}));
    Check(output.submit("Input", Tile::text("SQL", "SELECT 1")));
}

Y_UNIT_TEST_SUITE(RboTraceOutput) {
    Y_UNIT_TEST(DirectoryCapturesHaveIndependentArchives) {
        TTempDir directory;
        const TraceOutputOptions options{.output = std::string(directory.Path().GetPath())};
        std::string previous;
        for (const auto* title : {"First", "Second"}) {
            TraceOutput output(options);
            Submit(output, title);
            Check(output.finish());
            UNIT_ASSERT(!output.isOpen());
            UNIT_ASSERT(!output.finish());
            UNIT_ASSERT(!output.submit("late", Tile::text("late", "late")));
            UNIT_ASSERT_UNEQUAL(previous, output.output());
            previous = output.output();
            const auto html = TFileInput(TString(previous)).ReadAll();
            UNIT_ASSERT(html.Contains("href=\"data:image/svg+xml;base64,"));
            UNIT_ASSERT(html.Contains("<template class=\"rbo-query\">"));
            UNIT_ASSERT(html.Contains(title));
            UNIT_ASSERT(html.Contains("\"type\":\"complete\""));
        }
    }

    Y_UNIT_TEST(PreviewReceivesWholeRecordsAndNeverBreaksFileCapture) {
        TTempDir directory;
        for (const auto* failure : {"none", "limit", "exception"}) {
            size_t records = 0, checkpoints = 0;
            bool began = false, complete = false;
            TraceOutputOptions options{.output = std::string(directory.Path().GetPath())};
            options.observer = [&](TraceEvent event, std::string_view bytes) {
                switch (event) {
                    case TraceEvent::Begin: began = true; break;
                    case TraceEvent::Record:
                        if (TStringBuf(failure) == "limit") return false;
                        if (TStringBuf(failure) == "exception") throw std::runtime_error("observer");
                        if (bytes.starts_with("<script") && bytes.ends_with("</script>\n")) ++records;
                        break;
                    case TraceEvent::Checkpoint: ++checkpoints; break;
                    case TraceEvent::Complete: complete = true; break;
                }
                return true;
            };
            TraceOutput output(options);
            Submit(output, failure);
            Check(output.finish());
            UNIT_ASSERT(began);
            const bool observed = TStringBuf(failure) == "none";
            UNIT_ASSERT_VALUES_EQUAL(complete, observed);
            UNIT_ASSERT_VALUES_EQUAL(checkpoints, observed ? 1 : 0);
            UNIT_ASSERT_VALUES_EQUAL(records, observed ? 5 : 0);
            const auto html = TFileInput(TString(output.output())).ReadAll();
            UNIT_ASSERT(html.Contains("\"type\":\"complete\""));
            UNIT_ASSERT(html.Contains(failure));
        }
    }

    Y_UNIT_TEST(ContinueLargeCaptureWithoutDroppingTheBoundaryTile) {
        TTempDir directory;
        const TString path = (directory.Path() / "large.html").GetPath();
        const TraceOutputOptions options{.output = std::string(path)};
        constexpr size_t chunk = 1024 * 1024;
        constexpr size_t count = kMaxDocumentRawPayloadBytes / chunk;
        {
            TraceOutput output(options);
            Check(output.begin({.title = "Wide", .fieldDefinitions = {{"Stage", "Stage number"}}}));
            // JSON overhead puts only the last tile over budget. Stage and
            // group names stay the same across the boundary.
            for (size_t i = 0; i < count; ++i) {
                Check(output.submit("Rewrite", Tile::text("Step", std::string(chunk, 'x'))));
            }
            Check(output.submit("Physical", Tile::tree("Final query", {.op = "KqpPhysicalQuery", .label = "Query"})));
            Check(output.finish());
        }
        {
            TraceOutput output(options);
            Submit(output, "Next query");
            Check(output.finish());
        }
        const auto html = TFileInput(path).ReadAll();
        const auto second = html.find("\"name\":\"Wide · Part 2\"");
        const auto third = html.find("\"name\":\"Next query\"");
        UNIT_ASSERT(second != TString::npos && third != TString::npos && second < third);
        const auto tail = html.substr(second, third - second);
        UNIT_ASSERT(tail.Contains("Stage number"));
        UNIT_ASSERT(tail.Contains("\"name\":\"Rewrite\""));
        UNIT_ASSERT(tail.Contains("\"name\":\"Step\""));
        UNIT_ASSERT(tail.Contains("\"id\":\"tile-4\",\"title\":\"Step\""));
        UNIT_ASSERT(tail.Contains("\"title\":\"Final query\""));
        UNIT_ASSERT(tail.Contains("\"type\":\"complete\""));
        UNIT_ASSERT(html.substr(0, second).Contains("\"type\":\"complete\""));
        UNIT_ASSERT(html.substr(third).Contains("\"type\":\"complete\""));
        size_t steps = 0;
        for (auto pos = html.find("\"title\":\"Step\""); pos != TString::npos;
             pos = html.find("\"title\":\"Step\"", pos + 1)) {
            ++steps;
        }
        UNIT_ASSERT_VALUES_EQUAL(steps, count);
    }

    Y_UNIT_TEST(ConcurrentCapturesNeverBlockTheCompiler) {
        TTempDir directory;
        const auto path = (directory.Path() / "queries.html").GetPath();
        const TraceOutputOptions options{.output = std::string(path)};
        TraceOutput first(options);
        Submit(first, "First");
        TraceOutput other(options);
        Submit(other, "Concurrent");
        Check(other.finish());
        Check(first.finish());
        UNIT_ASSERT_UNEQUAL(first.output(), other.output());
        UNIT_ASSERT(TFileInput(TString(other.output())).ReadAll().Contains("\"name\":\"Concurrent\""));
        TraceOutput next(options);
        Submit(next, "Next");
        Check(next.finish());
        UNIT_ASSERT_VALUES_EQUAL(first.output(), next.output());
        const auto html = TFileInput(path).ReadAll();
        UNIT_ASSERT(html.Contains("\"name\":\"First\""));
        UNIT_ASSERT(html.Contains("\"name\":\"Next\""));
    }

#ifdef _unix_
    Y_UNIT_TEST(RecoverAfterProcessExitWithoutDestructors) {
        TTempDir directory;
        const auto path = (directory.Path() / "crash.html").GetPath();
        const TraceOutputOptions options{.output = std::string(path)};
        const auto child = fork();
        UNIT_ASSERT(child >= 0);
        if (!child) {
            TraceOutput interrupted(options);
            if (!interrupted.begin({.title = "Before exit"})) _exit(1);
            for (size_t i = 0; i < 10; ++i) {
                if (!interrupted.submit("Rewrite", Tile::text("Step " + std::to_string(i), "SELECT 1"))) _exit(2);
            }
            _exit(0);
        }
        int status = 0;
        UNIT_ASSERT_VALUES_EQUAL(waitpid(child, &status, 0), child);
        UNIT_ASSERT(WIFEXITED(status) && WEXITSTATUS(status) == 0);
        const auto live = TFileInput(path).ReadAll();
        UNIT_ASSERT(live.Contains("\"title\":\"Step 9\""));
        UNIT_ASSERT(!live.Contains("\"type\":\"complete\""));
        TraceOutput next(options);
        Submit(next, "Next");
        Check(next.finish());
        const auto recovered = TFileInput(path).ReadAll();
        UNIT_ASSERT(recovered.StartsWith(live));
        UNIT_ASSERT(recovered.Contains("\"name\":\"Next\""));
    }
#endif

    Y_UNIT_TEST(CompletedAndAbandonedCapturesShareAnArchive) {
        TTempDir directory;
        const TString path = (directory.Path() / "queries.html").GetPath();
        const TraceOutputOptions options{.output = std::string(path)};
        {
            TraceOutput output(options);
            Submit(output, "Abandoned");
        }
        {
            TraceOutput output(options);
            Submit(output, "Completed");
            Check(output.finish());
            UNIT_ASSERT_VALUES_EQUAL(output.output(), std::string(path));
        }

        const auto html = TFileInput(path).ReadAll();
        const auto first = html.find("<template class=\"rbo-query\">");
        UNIT_ASSERT(first != TString::npos);
        const auto second = html.find("<template class=\"rbo-query\">", first + 1);
        UNIT_ASSERT(second != TString::npos);
        UNIT_ASSERT(html.substr(first, second - first).Contains("\"name\":\"Abandoned\""));
        UNIT_ASSERT(!html.substr(first, second - first).Contains("\"type\":\"complete\""));
        UNIT_ASSERT(html.substr(second).Contains("\"name\":\"Completed\""));
        UNIT_ASSERT(html.substr(second).Contains("\"type\":\"complete\""));
    }

    Y_UNIT_TEST(RecoverInterruptedRecordBeforeAppending) {
        TTempDir directory;
        const TString path = (directory.Path() / "queries.html").GetPath();
        const TraceOutputOptions options{.output = std::string(path)};
        {
            TraceOutput output(options);
            Submit(output, "First");
            Check(output.finish());
        }
        {
            TraceOutput output(options);
            Submit(output, "Interrupted");
        }
        auto bytes = TFileInput(path).ReadAll();
        const auto end = bytes.rfind("</template>");
        UNIT_ASSERT(end != TString::npos);
        bytes.resize(end);
        bytes += "<script type=\"application/json\" class=\"ot-l\">\n{";
        bytes.append(140000, 'x');
        TFileOutput(path).Write(bytes);
        {
            TraceOutput output(options);
            Submit(output, "Recovered");
            Check(output.finish());
            UNIT_ASSERT_VALUES_EQUAL(output.output(), std::string(path));
        }
        const auto after = TFileInput(path).ReadAll();
        UNIT_ASSERT(after.Contains("\"name\":\"First\""));
        UNIT_ASSERT(after.Contains("\"name\":\"Interrupted\""));
        UNIT_ASSERT(after.Contains("\"name\":\"Recovered\""));
        UNIT_ASSERT(!after.Contains("xxxxxxxxxxxxxxxx"));
        const auto at = after.find("\"name\":\"Interrupted\"");
        UNIT_ASSERT(!after.substr(at, after.find("</template>", at) - at).Contains("\"type\":\"complete\""));
    }

    Y_UNIT_TEST(TornCompletionRollsBackToLastTile) {
        TTempDir directory;
        const TString path = (directory.Path() / "queries.html").GetPath();
        const TraceOutputOptions options{.output = std::string(path)};
        {
            TraceOutput output(options);
            Submit(output, "Before crash");
            Check(output.finish());
        }
        auto bytes = TFileInput(path).ReadAll();
        const auto trailer = bytes.rfind("</template>");
        UNIT_ASSERT(trailer != TString::npos);
        bytes.resize(trailer + 2);
        TFileOutput(path).Write(bytes);
        {
            TraceOutput output(options);
            Submit(output, "After crash");
            Check(output.finish());
        }
        const auto after = TFileInput(path).ReadAll();
        const auto first = after.find("\"name\":\"Before crash\"");
        UNIT_ASSERT(first != TString::npos);
        const auto partial = after.substr(first, after.find("</template>", first) - first);
        UNIT_ASSERT(partial.Contains("\"type\":\"tile\""));
        UNIT_ASSERT(!partial.Contains("\"type\":\"complete\""));
        UNIT_ASSERT(after.Contains("\"name\":\"After crash\""));
    }

    Y_UNIT_TEST(LegacyArchiveUsesOneCompatibleSibling) {
        TTempDir directory;
        const TString path = (directory.Path() / "old.html").GetPath();
        const TString legacy = "<!doctype html>\n<!-- ydb-rbo-archive-v6 -->\n"
            "<template class=\"rbo-query\">\n</template>\n<!-- ydb-rbo-archive-end-v6 -->\n</body></html>\n";
        TFileOutput(path).Write(legacy);
        std::string sibling;
        for (const auto* title : {"One", "Two"}) {
            TraceOutput output({.output = std::string(path)});
            Submit(output, title);
            Check(output.finish());
            if (sibling.empty()) sibling = output.output();
            UNIT_ASSERT_VALUES_EQUAL(output.output(), sibling);
        }
        UNIT_ASSERT_UNEQUAL(sibling, std::string(path));
        UNIT_ASSERT(sibling.ends_with(".fallback.v7.html"));
        UNIT_ASSERT_VALUES_EQUAL(TFileInput(path).ReadAll(), legacy);
        const auto html = TFileInput(TString(sibling)).ReadAll();
        UNIT_ASSERT(html.Contains("\"name\":\"One\""));
        UNIT_ASSERT(html.Contains("\"name\":\"Two\""));
    }

    Y_UNIT_TEST(BusyLegacySiblingFallsBackWithoutLosingAQuery) {
        TTempDir directory;
        const TString path = (directory.Path() / "old.html").GetPath();
        TFileOutput(path).Write("Earlier viewer output");
        const TraceOutputOptions options{.output = std::string(path)};
        TraceOutput first(options);
        Submit(first, "First");
        TraceOutput second(options);
        Submit(second, "Second");
        Check(second.finish());
        Check(first.finish());
        UNIT_ASSERT_UNEQUAL(first.output(), second.output());
        UNIT_ASSERT(TFileInput(TString(first.output())).ReadAll().Contains("\"name\":\"First\""));
        UNIT_ASSERT(TFileInput(TString(second.output())).ReadAll().Contains("\"name\":\"Second\""));
        UNIT_ASSERT_VALUES_EQUAL(TFileInput(path).ReadAll(), "Earlier viewer output");
    }

    Y_UNIT_TEST(PreserveAnIncompatibleDestination) {
        TTempDir directory;
        const TString path = (directory.Path() / "old.html").GetPath();
        TFileOutput(path).Write("Earlier viewer output");
        TraceOutput output({.output = std::string(path)});
        Submit(output, "New query");
        Check(output.finish());
        UNIT_ASSERT_UNEQUAL(output.output(), std::string(path));
        UNIT_ASSERT_VALUES_EQUAL(TFileInput(path).ReadAll(), "Earlier viewer output");
    }
}
} // namespace
} // namespace optimizer_trace
