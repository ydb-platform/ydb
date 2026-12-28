#include <ydb/public/lib/ydb_cli/import/csv_batch.h>

#include <library/cpp/string_utils/csv/csv.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/stream/str.h>

namespace NYdb::NConsoleClient::NPrivate {

Y_UNIT_TEST_SUITE(CsvBatch) {
    Y_UNIT_TEST(ArrowHeaderIsRepeatedOncePerNonemptyBatch) {
        const TString header = "id,text";
        TCsvBatch batch;
        UNIT_ASSERT(batch.Empty());
        batch.AppendArrowRecord("1,first", &header, 16);
        batch.AppendArrowRecord("2,second", &header, 16);
        UNIT_ASSERT(!batch.Empty());
        UNIT_ASSERT(batch.Rows.empty());

        auto submitted = std::move(batch);
        batch = {};
        UNIT_ASSERT(batch.Empty());
        batch.AppendArrowRecord("3,last", &header, 16);
        UNIT_ASSERT_VALUES_EQUAL(submitted.ArrowInput, "id,text\n1,first\n2,second\n");
        UNIT_ASSERT_VALUES_EQUAL(batch.ArrowInput, "id,text\n3,last\n");
    }

    Y_UNIT_TEST(ArrowKeepsCapacityWhenLastRecordCrossesBatchThreshold) {
        constexpr size_t batchBytes = 64 * 1024;
        const TString header = "text";
        const TString record(999, 'x');
        TCsvBatch batch;
        batch.AppendArrowRecord("a", &header, batchBytes);
        const size_t initialCapacity = batch.ArrowInput.capacity();
        for (size_t i = 0; i < 66; ++i) {
            batch.AppendArrowRecord(record, &header, batchBytes);
        }

        UNIT_ASSERT_VALUES_EQUAL(batch.ArrowInput.size(), header.size() + 1 + 2 + 66 * (record.size() + 1));
        UNIT_ASSERT_VALUES_EQUAL(batch.ArrowInput.capacity(), initialCapacity);
    }

    Y_UNIT_TEST(ArrowPreservesMultilineRecordsAndTerminatesLastRecord) {
        const TString csv = "1,\"first\nsecond \"\"quoted\"\"\"\n2,last";
        TStringInput input(csv);
        NCsvFormat::TLinesSplitter splitter(input);

        TCsvBatch batch;
        while (TString record = splitter.ConsumeLine()) {
            batch.AppendArrowRecord(record, nullptr, 4);
        }
        UNIT_ASSERT_VALUES_EQUAL(batch.ArrowInput, csv + "\n");
    }

    Y_UNIT_TEST(ArrowPreservesEmptyFieldsAndEmptyRecordAfterDelimiterRemoval) {
        TCsvBatch batch;
        batch.AppendArrowRecord("1\t", nullptr, 16);
        batch.AppendArrowRecord("", nullptr, 16);
        UNIT_ASSERT_VALUES_EQUAL(batch.ArrowInput, "1\t\n\n");
    }

    Y_UNIT_TEST(YdbValueKeepsIndividualRecords) {
        TCsvBatch batch;
        batch.Rows.emplace_back("1,first");
        UNIT_ASSERT(!batch.Empty());
        UNIT_ASSERT(batch.ArrowInput.empty());
    }
}

} // namespace NYdb::NConsoleClient::NPrivate
