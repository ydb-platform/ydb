#include "data_generator.h"

#include <contrib/libs/apache/arrow/cpp/src/arrow/array/builder_primitive.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/io/memory.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/ipc/dictionary.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/ipc/reader.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/table.h>
#include <contrib/libs/apache/arrow/cpp/src/parquet/arrow/writer.h>

#include <library/cpp/testing/unittest/registar.h>
#include <ydb/library/testlib/helpers.h>
#include <util/folder/tempdir.h>
#include <util/stream/file.h>

#ifdef _linux_
#include <fcntl.h>
#include <sys/stat.h>
#endif

using namespace NYdbWorkload;
using TPortion = IBulkDataGenerator::TDataPortion;

namespace {

class TTestParams : public TWorkloadBaseParams {
public:
    THolder<IWorkloadQueryGenerator> CreateGenerator() const override {
        return {};
    }

    TString GetWorkloadName() const override {
        return "test";
    }
};

class TFileInitializer : public TWorkloadDataInitializerBase {
public:
    using ESizeUnit = TDataGenerator::EPortionSizeUnit;

    TFileInitializer(const TTestParams& params, const TFsPath& input, const TFsPath& checkpoint = {},
                     ESizeUnit sizeUnit = ESizeUnit::Byte)
        : TWorkloadDataInitializerBase("files", "Test file import", params)
        , Input(input)
        , SizeUnit(sizeUnit)
    {
        StatePath = checkpoint;
    }

private:
    TBulkDataGeneratorList DoGetBulkInitialData() override {
        return {std::make_shared<TDataGenerator>(*this, "test", 0, "test", Input, TVector<TString>{}, SizeUnit)};
    }

    const TFsPath Input;
    const ESizeUnit SizeUnit;
};

} // namespace

Y_UNIT_TEST_SUITE(BenchmarkFileImport) {
    Y_UNIT_TEST_TWIN(ResumesTextFile, Tsv) {
        TTempDir directory;
        const auto input = TFsPath(directory.Name()) / (Tsv ? "input.tsv" : "input.csv");
        const auto checkpoint = TFsPath(directory.Name()) / "state.json";
        {
            TFileOutput output(input.GetPath());
            output << "id\n1\n2\n";
        }
        const ui64 position = Tsv ? 1 : 2;
        TGeneratorStateProcessor(checkpoint, true).FinishPortion(input.RealPath(), 0, position);
        TTestParams params;
        TFileInitializer initializer(params, input, checkpoint,
            Tsv ? TFileInitializer::ESizeUnit::Line : TFileInitializer::ESizeUnit::Byte);
        const auto generators = initializer.GetBulkInitialData();
        auto& generator = *generators.at(0);

        const auto skipped = generator.GenerateDataPortion();
        UNIT_ASSERT_VALUES_EQUAL(skipped.size(), 1);
        UNIT_ASSERT(std::holds_alternative<TPortion::TSkip>(skipped.front()->MutableData()));
        UNIT_ASSERT_VALUES_EQUAL(skipped.front()->GetSize(), position);
        const auto remaining = generator.GenerateDataPortion();
        UNIT_ASSERT_VALUES_EQUAL(remaining.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(std::get<TPortion::TCsv>(remaining.front()->MutableData()).Data, "id\n2\n");
    }

    Y_UNIT_TEST(SavesAndResumesLineCheckpointAcrossBatches) {
        TTempDir directory;
        const auto input = TFsPath(directory.Name()) / "input.csv";
        const auto checkpoint = TFsPath(directory.Name()) / "state.json";
        {
            TFileOutput output(input.GetPath());
            output << "id\n111\n2222\n33333\n";
        }
        TTestParams params;
        params.BulkSize = 1;
        {
            TFileInitializer initializer(params, input, checkpoint, TFileInitializer::ESizeUnit::Line);
            const auto generators = initializer.GetBulkInitialData();
            auto& generator = *generators.at(0);
            for (const auto& expected : {"id\n111\n", "id\n2222\n"}) {
                const auto portion = generator.GenerateDataPortion();
                UNIT_ASSERT_VALUES_EQUAL(portion.size(), 1);
                UNIT_ASSERT_VALUES_EQUAL(std::get<TPortion::TCsv>(portion.front()->MutableData()).Data, expected);
                portion.front()->SetSendResult(NYdb::TStatus(NYdb::EStatus::SUCCESS, NYdb::NIssue::TIssues()));
            }
        }

        TFileInitializer resumed(params, input, checkpoint, TFileInitializer::ESizeUnit::Line);
        const auto generators = resumed.GetBulkInitialData();
        auto& generator = *generators.at(0);
        const auto skipped = generator.GenerateDataPortion();
        UNIT_ASSERT_VALUES_EQUAL(skipped.size(), 1);
        UNIT_ASSERT(std::holds_alternative<TPortion::TSkip>(skipped.front()->MutableData()));
        UNIT_ASSERT_VALUES_EQUAL(skipped.front()->GetSize(), 2);
        const auto remaining = generator.GenerateDataPortion();
        UNIT_ASSERT_VALUES_EQUAL(remaining.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(std::get<TPortion::TCsv>(remaining.front()->MutableData()).Data, "id\n33333\n");
        UNIT_ASSERT(generator.GenerateDataPortion().empty());
    }

#ifndef _win32_
    Y_UNIT_TEST(ResumesParquetFile) {
        TTempDir directory;
        const auto input = TFsPath(directory.Name()) / "input.parquet";
        const auto checkpoint = TFsPath(directory.Name()) / "state.json";
        arrow::UInt64Builder builder;
        UNIT_ASSERT(builder.Append(11).ok());
        UNIT_ASSERT(builder.Append(22).ok());
        const auto array = builder.Finish().ValueOrDie();
        const auto table = arrow::Table::Make(arrow::schema({arrow::field("id", arrow::uint64())}), {array});
        const auto sink = arrow::io::BufferOutputStream::Create().ValueOrDie();
        UNIT_ASSERT(parquet::arrow::WriteTable(*table, arrow::default_memory_pool(), sink, 1).ok());
        const auto bytes = sink->Finish().ValueOrDie();
        {
            TFileOutput output(input.GetPath());
            output.Write(bytes->data(), bytes->size());
        }
        TGeneratorStateProcessor(checkpoint, true).FinishPortion(input.RealPath(), 0, 1);
        TTestParams params;
        TFileInitializer initializer(params, input, checkpoint);
        const auto generators = initializer.GetBulkInitialData();
        auto& generator = *generators.at(0);

        const auto skipped = generator.GenerateDataPortion();
        UNIT_ASSERT_VALUES_EQUAL(skipped.size(), 1);
        UNIT_ASSERT(std::holds_alternative<TPortion::TSkip>(skipped.front()->MutableData()));
        const auto remaining = generator.GenerateDataPortion();
        UNIT_ASSERT_VALUES_EQUAL(remaining.size(), 1);
        const auto& data = std::get<TPortion::TArrow>(remaining.front()->MutableData());
        arrow::ipc::DictionaryMemo memo;
        arrow::io::BufferReader schemaBuffer(arrow::util::string_view(data.Schema.data(), data.Schema.size()));
        const auto schema = arrow::ipc::ReadSchema(&schemaBuffer, &memo).ValueOrDie();
        arrow::io::BufferReader batchBuffer(arrow::util::string_view(data.Data.data(), data.Data.size()));
        const auto batch = arrow::ipc::ReadRecordBatch(schema, &memo, {}, &batchBuffer).ValueOrDie();
        UNIT_ASSERT_VALUES_EQUAL(batch->num_rows(), 1);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<const arrow::UInt64Array&>(*batch->column(0)).Value(0), 22);
    }
#endif

    Y_UNIT_TEST(RejectsUnsupportedDirectoryEntries) {
        TTempDir directory;
        const TFsPath root(directory.Name());
        TTestParams params;
        TFileInitializer initializer(params, root);
        const auto input = root / "input.csv";
        {
            TFileOutput output(input.GetPath());
            output << "id\n1\n";
        }
        const auto unsupported = root / "README";
        {
            TFileOutput output(unsupported.GetPath());
            output << "metadata\n";
        }
        UNIT_ASSERT_EXCEPTION_CONTAINS(initializer.GetBulkInitialData(), yexception, "Unsupported import file:");
        unsupported.DeleteIfExists();

        (root / "nested").MkDir();
        UNIT_ASSERT_EXCEPTION_CONTAINS(initializer.GetBulkInitialData(), yexception, "Expected an import file:");
    }

#ifdef _linux_
    Y_UNIT_TEST_TWIN(ReadsCsvFifo, Directory) {
        TTempDir directory;
        const TFsPath root(directory.Name());
        const auto pipe = root / "input.csv";
        UNIT_ASSERT_VALUES_EQUAL(mkfifo(pipe.GetPath().c_str(), 0600), 0);
        // Keep a writer open while the reader starts, without a producer thread that can block.
        const int fd = open(pipe.GetPath().c_str(), O_RDWR | O_NONBLOCK);
        UNIT_ASSERT(fd >= 0);
        TFile writer(fd);
        const TString row = "1234567890123456789012345678901234567890";
        const TString payload = TStringBuilder() << "id\n" << row << "\n";
        writer.Write(payload.data(), payload.size());

        TTestParams params;
        params.BulkSize = 1;
        TFileInitializer initializer(params, Directory ? root : pipe);
        const auto generators = initializer.GetBulkInitialData();
        const auto portions = generators.at(0)->GenerateDataPortion();
        writer.Close();
        UNIT_ASSERT_VALUES_EQUAL(portions.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(std::get<TPortion::TCsv>(portions.front()->MutableData()).Data,
            TStringBuilder() << "id\n" << row << "\n");
        UNIT_ASSERT(generators.at(0)->GenerateDataPortion().empty());
    }
#endif
}
