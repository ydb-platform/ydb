#include <ydb/core/tx/columnshard/portion_dump/decode.h>
#include <ydb/core/tx/columnshard/portion_dump/format.h>
#include <ydb/core/tx/columnshard/test_helper/helper.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/array/array_primitive.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/array/builder_binary.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/array/builder_primitive.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/io/file.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/ipc/reader.h>
#include <library/cpp/testing/unittest/registar.h>
#include <util/stream/file.h>

namespace NKikimr::NOlap::NPortionDump {

namespace {

TIndexInfo MakeIndex() {
    THashMap<ui32, NTable::TColumn> columns;
    columns.emplace(1, NTable::TColumn("pk", 1, NScheme::TTypeInfo(NScheme::NTypeIds::Uint64), ""));
    columns.emplace(2, NTable::TColumn("payload", 2, NScheme::TTypeInfo(NScheme::NTypeIds::Utf8), ""));
    columns.emplace(3, NTable::TColumn("extra", 3, NScheme::TTypeInfo(NScheme::NTypeIds::Uint32), ""));
    columns[1].KeyOrder = 0;
    return TIndexInfo::BuildDefault(1, TTestStoragesManager::GetInstance(), columns, { 1 });
}

TString SerializeColumn(const TIndexInfo& index, const ui32 columnId, const std::shared_ptr<arrow::Array>& values) {
    const auto& loader = index.GetColumnLoaderVerified(columnId);
    auto schema = std::make_shared<arrow::Schema>(arrow::FieldVector{ std::make_shared<arrow::Field>("val", loader->GetField()->type()) });
    auto batch = arrow::RecordBatch::Make(schema, values->length(), { values });
    return loader->GetSerializer().GetObjectPtr()->SerializePayload(batch);
}

std::shared_ptr<arrow::Array> Uint64Values(const std::vector<ui64>& values) {
    arrow::UInt64Builder builder;
    UNIT_ASSERT(builder.AppendValues(values).ok());
    return builder.Finish().ValueOrDie();
}

std::shared_ptr<arrow::Array> StringValues(const std::vector<std::string>& values) {
    arrow::StringBuilder builder;
    for (const std::string& value : values) {
        UNIT_ASSERT(builder.Append(value).ok());
    }
    return builder.Finish().ValueOrDie();
}

TDumpRange MakeRange(const ui32 blobIdx, const TString& data) {
    TDumpRange range;
    range.BlobIdx = blobIdx;
    range.Offset = 0;
    range.Size = data.size();
    range.Data = data;
    return range;
}

TColumnRecord MakeRecord(const ui32 columnId, const ui16 chunkIdx, const ui16 blobIdx, const ui32 size, const ui32 rows) {
    return TColumnRecord(
        TChunkAddress(columnId, chunkIdx), TBlobRangeLink16(blobIdx, 0, size), TChunkMeta::TTestInstanceBuilder::Build(rows, size));
}

TDumpPortion MakePortion(
    const TIndexInfo& index, const ui64 portionId, const ui32 rows, const std::vector<ui64>& pk, const std::vector<std::string>& payload) {
    const TString pkBytes = SerializeColumn(index, 1, Uint64Values(pk));
    const TString payloadBytes = SerializeColumn(index, 2, StringValues(payload));
    TDumpPortion portion;
    portion.SchemaJson = BuildSchemaJson(index);
    portion.Proto.SetPathId(42);
    portion.Proto.SetPortionId(portionId);
    portion.Proto.SetSchemaVersion(index.GetVersion() ? index.GetVersion() : 1);
    portion.Proto.MutableMeta()->SetRecordsCount(rows);
    portion.Proto.MutableMeta()->SetCompactionLevel(portionId == 7 ? 0 : 2);
    portion.Proto.MutableMeta()->SetIsCompacted(true);
    auto* blob0 = portion.Proto.AddBlobIds();
    blob0->SetDsGroup(1);
    blob0->SetBlobId(TLogoBlobID(100500, 42, portionId, 3, pkBytes.size(), 1).AsBinaryString());
    auto* blob1 = portion.Proto.AddBlobIds();
    blob1->SetDsGroup(1);
    blob1->SetBlobId(TLogoBlobID(100500, 42, portionId, 3, payloadBytes.size(), 2).AsBinaryString());
    *portion.Proto.AddRecords() = MakeRecord(1, 0, 0, pkBytes.size(), rows).SerializeToProto();
    *portion.Proto.AddRecords() = MakeRecord(2, 0, 1, payloadBytes.size(), rows).SerializeToProto();
    portion.Ranges.push_back(MakeRange(0, pkBytes));
    portion.Ranges.push_back(MakeRange(1, payloadBytes));
    return portion;
}

const TDecodedPortion& FindPortion(const std::vector<TDecodedPortion>& portions, const ui64 portionId) {
    for (const TDecodedPortion& portion : portions) {
        if (portion.PortionId == portionId) {
            return portion;
        }
    }
    UNIT_FAIL("portion not found");
    return portions.front();
}

}   // namespace

Y_UNIT_TEST_SUITE(TPortionDump) {
    Y_UNIT_TEST(RoundTripColumnsAndArrowFile) {
        const TIndexInfo index = MakeIndex();
        const TDumpPortion first = MakePortion(index, 7, 4, { 10, 11, 12, 13 }, { "ab", "cd", "ef", "gh" });
        const TDumpPortion second = MakePortion(index, 9, 1, { 100 }, { "z" });
        const TString bytes = SerializeDump({ first, second });

        auto parsed = ParseDump(bytes);
        UNIT_ASSERT_C(parsed, parsed.GetErrorMessage());
        UNIT_ASSERT_VALUES_EQUAL(parsed->size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(parsed->at(0).Proto.GetPortionId(), 7);
        UNIT_ASSERT_VALUES_EQUAL(parsed->at(0).Ranges.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(parsed->at(0).Ranges[0].Data, first.Ranges[0].Data);

        auto decoded = DecodePortions(bytes);
        UNIT_ASSERT_C(decoded, decoded.GetErrorMessage());
        const TDecodedPortion& portion = FindPortion(*decoded, 7);
        UNIT_ASSERT_C(portion.Errors.empty(), RenderSummary(*decoded, 0));
        UNIT_ASSERT(portion.Batch);
        UNIT_ASSERT_VALUES_EQUAL(portion.RecordsCount, 4);
        UNIT_ASSERT_VALUES_EQUAL(portion.PathId, 42);
        UNIT_ASSERT_VALUES_EQUAL(portion.RawBytes, first.Ranges[0].Data.size() + first.Ranges[1].Data.size());

        auto pk = std::static_pointer_cast<arrow::UInt64Array>(portion.Batch->GetColumnByName("pk"));
        UNIT_ASSERT(pk);
        UNIT_ASSERT_VALUES_EQUAL(pk->length(), 4);
        UNIT_ASSERT_VALUES_EQUAL(pk->Value(0), 10);
        UNIT_ASSERT_VALUES_EQUAL(pk->Value(3), 13);

        auto payload = std::static_pointer_cast<arrow::StringArray>(portion.Batch->GetColumnByName("payload"));
        UNIT_ASSERT(payload);
        UNIT_ASSERT_VALUES_EQUAL(std::string(payload->GetString(1)), "cd");
        UNIT_ASSERT_VALUES_EQUAL(std::string(payload->GetString(3)), "gh");

        auto extra = portion.Batch->GetColumnByName("extra");
        UNIT_ASSERT(extra);
        UNIT_ASSERT_VALUES_EQUAL(extra->length(), 4);
        UNIT_ASSERT(extra->IsNull(0));

        const TDecodedPortion& other = FindPortion(*decoded, 9);
        UNIT_ASSERT(other.Errors.empty());
        auto otherPk = std::static_pointer_cast<arrow::UInt64Array>(other.Batch->GetColumnByName("pk"));
        UNIT_ASSERT_VALUES_EQUAL(otherPk->Value(0), 100);
        UNIT_ASSERT_VALUES_EQUAL(other.CompactionLevel, 2);

        const TString summary = RenderSummary(*decoded, 2);
        UNIT_ASSERT_C(summary.Contains("portionId=7"), summary);
        UNIT_ASSERT_C(summary.Contains("ab"), summary);
        UNIT_ASSERT_C(summary.Contains("more"), summary);
        UNIT_ASSERT_C(summary.Contains("default-filled"), summary);

        const TString json = RenderJson(*decoded, 0);
        UNIT_ASSERT_C(json.Contains("\"portionId\""), json);
        UNIT_ASSERT_C(json.Contains("\"gh\""), json);

        auto files = WriteArrowFiles(*decoded, "portion_dump_ut_out");
        UNIT_ASSERT_C(files, files.GetErrorMessage());
        UNIT_ASSERT_VALUES_EQUAL(files->size(), 2);

        auto input = arrow::io::ReadableFile::Open(std::string(files->front()));
        UNIT_ASSERT(input.ok());
        auto reader = arrow::ipc::RecordBatchStreamReader::Open(input.ValueOrDie());
        UNIT_ASSERT(reader.ok());
        std::shared_ptr<arrow::RecordBatch> batch;
        UNIT_ASSERT(reader.ValueOrDie()->ReadNext(&batch).ok());
        UNIT_ASSERT(batch);
        auto readPk = std::static_pointer_cast<arrow::UInt64Array>(batch->GetColumnByName("pk"));
        UNIT_ASSERT_VALUES_EQUAL(readPk->Value(0), 10);

        auto csv = WriteCsvFiles({ portion }, "portion_dump_ut_out");
        UNIT_ASSERT_C(csv, csv.GetErrorMessage());
        const TString csvText = TFileInput(csv->front()).ReadAll();
        UNIT_ASSERT_C(csvText.Contains("pk,payload,extra"), csvText);
        UNIT_ASSERT_C(csvText.Contains("10,ab"), csvText);

        TString broken = bytes;
        broken.resize(20);
        auto bad = ParseDump(broken);
        UNIT_ASSERT(!bad);
    }

    Y_UNIT_TEST(TwoChunksOfOneColumn) {
        const TIndexInfo index = MakeIndex();
        const TString head = SerializeColumn(index, 2, StringValues({ "one", "two" }));
        const TString tail = SerializeColumn(index, 2, StringValues({ "three" }));
        const TString pk = SerializeColumn(index, 1, Uint64Values({ 1, 2, 3 }));

        TDumpPortion portion;
        portion.SchemaJson = BuildSchemaJson(index);
        portion.Proto.SetPathId(1);
        portion.Proto.SetPortionId(3);
        portion.Proto.SetSchemaVersion(1);
        portion.Proto.MutableMeta()->SetRecordsCount(3);
        portion.Proto.MutableMeta()->SetIsInserted(true);
        for (ui32 i = 0; i < 3; ++i) {
            portion.Proto.AddBlobIds()->SetDsGroup(1);
        }
        portion.Proto.MutableBlobIds(0)->SetBlobId(TLogoBlobID(1, 1, 1, 2, pk.size(), 1).AsBinaryString());
        portion.Proto.MutableBlobIds(1)->SetBlobId(TLogoBlobID(1, 1, 1, 2, head.size(), 2).AsBinaryString());
        portion.Proto.MutableBlobIds(2)->SetBlobId(TLogoBlobID(1, 1, 1, 2, tail.size(), 3).AsBinaryString());
        *portion.Proto.AddRecords() = MakeRecord(1, 0, 0, pk.size(), 3).SerializeToProto();
        *portion.Proto.AddRecords() = MakeRecord(2, 0, 1, head.size(), 2).SerializeToProto();
        *portion.Proto.AddRecords() = MakeRecord(2, 1, 2, tail.size(), 1).SerializeToProto();
        portion.Ranges.push_back(MakeRange(0, pk));
        portion.Ranges.push_back(MakeRange(1, head));
        portion.Ranges.push_back(MakeRange(2, tail));

        auto decoded = DecodePortions(SerializeDump({ portion }));
        UNIT_ASSERT_C(decoded, decoded.GetErrorMessage());
        UNIT_ASSERT_C(decoded->front().Errors.empty(), RenderSummary(*decoded, 0));
        auto payload = std::static_pointer_cast<arrow::StringArray>(decoded->front().Batch->GetColumnByName("payload"));
        UNIT_ASSERT_VALUES_EQUAL(payload->length(), 3);
        UNIT_ASSERT_VALUES_EQUAL(std::string(payload->GetString(0)), "one");
        UNIT_ASSERT_VALUES_EQUAL(std::string(payload->GetString(1)), "two");
        UNIT_ASSERT_VALUES_EQUAL(std::string(payload->GetString(2)), "three");
    }
}

}   // namespace NKikimr::NOlap::NPortionDump
