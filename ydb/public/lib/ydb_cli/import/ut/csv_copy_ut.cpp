#include <ydb/public/lib/ydb_cli/common/csv_parser.h>
#include <ydb/public/lib/ydb_cli/import/csv_job.h>

#include <library/cpp/string_utils/csv/csv.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/stream/str.h>

namespace NYdb::NConsoleClient {
namespace {

struct TJobCounter {
    void AcquireJob() { ++Active; }
    void ReleaseJob() { --Active; }
    int Active = 0;
};

class TRejectingPool final : public TFakeThreadPool {
public:
    bool Add(IObjectInQueue*) override {
        return false;
    }
};

Y_UNIT_TEST_SUITE(CsvImport) {
    Y_UNIT_TEST(QueuedJobOwnsOriginalBatch) {
        TFakeThreadPool pool;
        TJobCounter jobs;
        std::atomic<bool> failed = false;
        THolder<TStatus> error;
        std::vector<TString> lines = {"1,first", "2,second"};
        const auto* original = lines.data();
        int activeDuringJob = 0;
        bool ownsOriginalBatch = false;
        auto worker = [&, batch = std::move(lines)] {
            activeDuringJob = jobs.Active;
            ownsOriginalBatch = batch.data() == original;
            jobs.ReleaseJob();
        };

        NPrivate::SubmitCsvJob(pool, jobs, std::move(worker), failed, error);

        UNIT_ASSERT_VALUES_EQUAL(activeDuringJob, 1);
        UNIT_ASSERT(ownsOriginalBatch);
        UNIT_ASSERT_VALUES_EQUAL(jobs.Active, 0);
        UNIT_ASSERT(!failed && !error);
    }

    Y_UNIT_TEST(RejectedJobReleasesSlotAndKeepsFirstError) {
        TRejectingPool pool;
        TJobCounter jobs;
        std::atomic<bool> failed = false;
        THolder<TStatus> error;
        const auto reject = [&] {
            NPrivate::SubmitCsvJob(pool, jobs, [] { UNIT_FAIL("Rejected job ran"); }, failed, error);
            UNIT_ASSERT_VALUES_EQUAL(jobs.Active, 0);
        };

        reject();
        UNIT_ASSERT(failed && error);
        UNIT_ASSERT_VALUES_EQUAL(error->GetStatus(), EStatus::INTERNAL_ERROR);
        UNIT_ASSERT_STRING_CONTAINS(error->GetIssues().ToString(), "Couldn't add worker func");

        error = MakeHolder<TStatus>(EStatus::BAD_REQUEST, NIssue::TIssues{});
        reject();
        UNIT_ASSERT_VALUES_EQUAL(error->GetStatus(), EStatus::BAD_REQUEST);
    }

    Y_UNIT_TEST(QuotedMultilineRecordAndNextRecord) {
        const TString csv = "1,\"first\nsecond \"\"quoted\"\"\nthird\"\n2,last";
        TStringInput input(csv);
        NCsvFormat::TLinesSplitter splitter(input);

        const auto first = splitter.ConsumeLine();
        const auto second = splitter.ConsumeLine();
        UNIT_ASSERT_VALUES_EQUAL(first, "1,\"first\nsecond \"\"quoted\"\"\nthird\"");
        UNIT_ASSERT_VALUES_EQUAL(second, "2,last");
        UNIT_ASSERT(splitter.ConsumeLine().empty());
    }

    Y_UNIT_TEST(NullMarkerAndErrorLocationInBatch) {
        const auto text = TTypeBuilder().Primitive(EPrimitiveType::Utf8).Build();
        const std::map<std::string, TType> types = {
            {"id", TTypeBuilder().Primitive(EPrimitiveType::Uint64).Build()},
            {"label", TTypeBuilder().Optional(text).Build()},
        };
        TCsvParser parser(TString("id,label"), ',', "NULL", &types);
        parser.BuildLineType();
        const std::vector<TString> lines = {"1,NULL", "2,", "3,text"};
        google::protobuf::Arena arena;
        const auto rows = parser.BuildListOnArena(lines, "batch.csv", &arena, 41);
        UNIT_ASSERT(rows.GetProto().items(0).items(1).has_null_flag_value());
        UNIT_ASSERT(rows.GetProto().items(1).items(1).has_text_value());
        UNIT_ASSERT(rows.GetProto().items(1).items(1).text_value().empty());
        UNIT_ASSERT_VALUES_EQUAL(rows.GetProto().items(2).items(1).text_value(), "text");
        const auto heapRows = parser.BuildList(lines, "batch.csv", 41);
        UNIT_ASSERT_VALUES_EQUAL(rows.GetProto().SerializeAsString(), heapRows.GetProto().SerializeAsString());

        const std::vector<TString> bad = {"1,NULL", "2,", "bad,text"};
        const auto expected = "in line 43 in column `id` in file `batch.csv`";
        UNIT_ASSERT_EXCEPTION_CONTAINS(parser.BuildListOnArena(bad, "batch.csv", &arena, 41), TCsvParseException, expected);
        UNIT_ASSERT_EXCEPTION_CONTAINS(parser.BuildList(bad, "batch.csv", 41), TCsvParseException, expected);
    }
}

} // namespace
} // namespace NYdb::NConsoleClient
