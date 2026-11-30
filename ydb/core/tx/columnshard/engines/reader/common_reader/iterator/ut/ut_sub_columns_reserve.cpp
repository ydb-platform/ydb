#include <ydb/core/formats/arrow/accessor/plain/accessor.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/accessor.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/json_value_path.h>
#include <ydb/core/formats/arrow/serializer/abstract.h>
#include <ydb/core/tx/columnshard/blobs_action/abstract/read.h>
#include <ydb/core/tx/columnshard/engines/reader/common_reader/iterator/sub_columns_fetching.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/type.h>
#include <library/cpp/testing/unittest/registar.h>
#include <yql/essentials/types/binary_json/write.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD_SCAN

namespace {

class TRecordingRead: public NKikimr::NOlap::IBlobsReadingAction {
protected:
    void DoStartReading(THashSet<NKikimr::NOlap::TBlobRange>&&) override {
    }

    THashMap<NKikimr::NOlap::TBlobRange, std::vector<NKikimr::NOlap::TBlobRange>> GroupBlobsForOptimization(
        std::vector<NKikimr::NOlap::TBlobRange>&& ranges) const override {
        THashMap<NKikimr::NOlap::TBlobRange, std::vector<NKikimr::NOlap::TBlobRange>> result;
        for (auto&& range : ranges) {
            result.emplace(range, std::vector<NKikimr::NOlap::TBlobRange>{ range });
        }
        return result;
    }

public:
    TRecordingRead()
        : IBlobsReadingAction("ut")
    {
    }
};

}   // namespace

Y_UNIT_TEST_SUITE(SubColumnsHeaderReserve) {
    using namespace NKikimr;
    using namespace NKikimr::NOlap;
    using namespace NKikimr::NOlap::NReader::NCommon;
    using namespace NKikimr::NArrow;
    using namespace NKikimr::NArrow::NAccessor;

    Y_UNIT_TEST(HeaderTailAndSliceReserve) {
        UNIT_ASSERT_VALUES_EQUAL(NormalizeSubColumnsHeaderPrefetchBytes(0), 4096u);
        UNIT_ASSERT_VALUES_EQUAL(NormalizeSubColumnsHeaderPrefetchBytes(32768), 32768u);
        // Header longer than the reserved prefetch must not grow the already granted ticket.
        UNIT_ASSERT_VALUES_EQUAL(ShrinkReserveVolume(4096, 4096, 19066), 4096u);
        // A prefetch that covers the header shrinks to the header. Other columns in the same ticket stay.
        UNIT_ASSERT_VALUES_EQUAL(ShrinkReserveVolume(32768, 32768, 19000), 19000u);
        UNIT_ASSERT_VALUES_EQUAL(ShrinkReserveVolume(32768 + 500, 32768, 19000), 19000u + 500);

        TStringBuilder json;
        json << "{\"big\":\"" << TString(65536, 'Q') << "\"";
        for (ui32 i = 0; i < 800; ++i) {
            json << ",\"key" << i << "abcdefghijklmnopqrstuvwxyz\":\"v\"";
        }
        json << "}";
        const TString rawJson = TString(json);
        auto serialized = NBinaryJson::SerializeToBinaryJson(rawJson);
        auto* binaryJson = std::get_if<NBinaryJson::TBinaryJson>(&serialized);
        UNIT_ASSERT(binaryJson);

        NAccessor::TTrivialArray::TPlainBuilder<arrow::BinaryType> builder;
        builder.AddRecord(0, std::string_view(binaryJson->data(), binaryJson->size()));
        auto sourceArray = builder.Finish(1);
        const auto settings = NSubColumns::TSettings(4, 1, 0, 0, NSubColumns::TDataAdapterContainer::GetDefault());
        auto subColumns = NAccessor::TSubColumnsArray::Make(sourceArray, settings, sourceArray->GetDataType()).DetachResult();
        auto serializer = NSerialization::TSerializerContainer::GetDefaultSerializer();
        NAccessor::TChunkConstructionData chunkInfo(1, nullptr, arrow::binary(), serializer);
        const TString blob = subColumns->SerializeToString(chunkInfo);
        const ui32 headerSize = NSubColumns::TConstructor::GetFullHeaderSize(blob).DetachResult();
        const ui32 prefetch = SubColumnsHeaderPrefetchBytes();
        UNIT_ASSERT_C(headerSize > prefetch, headerSize);
        UNIT_ASSERT_C(headerSize < blob.size(), headerSize << " " << blob.size());

        ui64 fullBlobBytes = 0;
        ui64 fullRawBytes = 0;
        ui64 headerReserve = 0;
        AccountColumnChunkReserve(true, blob.size(), rawJson.size(), prefetch, fullBlobBytes, fullRawBytes, headerReserve);
        UNIT_ASSERT_VALUES_EQUAL(fullBlobBytes, 0u);
        UNIT_ASSERT_VALUES_EQUAL(fullRawBytes, 0u);
        UNIT_ASSERT_VALUES_EQUAL(headerReserve, prefetch);
        UNIT_ASSERT(headerReserve != blob.size());
        UNIT_ASSERT(headerReserve != rawJson.size());
        NSSA::TFetchingCalculationPolicy policy;
        const ui64 wholeChunkReserve = policy.GetReserveMemorySize(blob.size(), rawJson.size(), std::nullopt, 1);
        UNIT_ASSERT(headerReserve < wholeChunkReserve);

        const auto openHeader = [&]() {
            const TBlobRange full(TUnifiedBlobId(1, 1, 1, 1, 1, 1, blob.size()), 0, blob.size());
            TColumnChunkRestoreInfo chunk(full, chunkInfo, settings);
            auto reading = std::make_shared<TRecordingRead>();
            chunk.InitReading(reading, {}, {}, false);
            UNIT_ASSERT(chunk.GetHeaderRange());
            UNIT_ASSERT_VALUES_EQUAL(chunk.GetHeaderRange()->GetOffset(), 0u);
            UNIT_ASSERT_VALUES_EQUAL(chunk.GetHeaderRange()->GetSize(), prefetch);
            UNIT_ASSERT(chunk.GetHeaderRange()->GetSize() != blob.size());
            auto tail = chunk.AcceptHeaderRead(TString(blob.data(), prefetch)).DetachResult();
            UNIT_ASSERT(tail);
            UNIT_ASSERT_VALUES_EQUAL(tail->GetOffset(), prefetch);
            UNIT_ASSERT_VALUES_EQUAL(tail->GetSize(), headerSize - prefetch);
            UNIT_ASSERT(tail->GetOffset() + tail->GetSize() < blob.size());
            UNIT_ASSERT(tail->GetSize() != blob.size() - prefetch);
            auto done = chunk.AcceptHeaderRead(TString(blob.data(), headerSize)).DetachResult();
            UNIT_ASSERT(!done);
            UNIT_ASSERT(chunk.HasPartialArray());
            return chunk;
        };

        {
            auto chunk = openHeader();
            const auto& header = chunk.GetPartialArray()->GetHeader();
            UNIT_ASSERT(header.GetColumnStats().GetColumnsCount() > 0);
            const ui32 columnIndex = 0;
            const TString name = header.GetColumnStats().GetColumnNameString(columnIndex);
            auto parsed = NSubColumns::ParseJsonPath(NSubColumns::ToJsonPath(name));
            UNIT_ASSERT_C(parsed.IsSuccess(), parsed.GetErrorMessage());
            auto reading = std::make_shared<TRecordingRead>();
            chunk.InitReading(reading, { name }, { parsed.DetachResult() }, false);
            const auto ranges = chunk.ListDeferredDataRanges();
            UNIT_ASSERT_VALUES_EQUAL(ranges.size(), 1u);
            const auto columnRange = header.GetColumnReadRange(columnIndex);
            UNIT_ASSERT_VALUES_EQUAL(ranges[0].GetOffset(), columnRange.GetOffset());
            UNIT_ASSERT_VALUES_EQUAL(ranges[0].GetSize(), columnRange.GetSize());
            UNIT_ASSERT(ranges[0].GetSize() < blob.size());
            UNIT_ASSERT(ranges[0].GetSize() != rawJson.size());
            UNIT_ASSERT(ranges[0].GetSize() < wholeChunkReserve);
        }
        {
            auto chunk = openHeader();
            const auto& header = chunk.GetPartialArray()->GetHeader();
            UNIT_ASSERT(header.GetOtherStats().GetColumnsCount() > 0);
            const TString name = header.GetOtherStats().GetColumnNameString(0);
            auto parsed = NSubColumns::ParseJsonPath(NSubColumns::ToJsonPath(name));
            UNIT_ASSERT_C(parsed.IsSuccess(), parsed.GetErrorMessage());
            auto reading = std::make_shared<TRecordingRead>();
            chunk.InitReading(reading, { name }, { parsed.DetachResult() }, false);
            const auto ranges = chunk.ListDeferredDataRanges();
            UNIT_ASSERT_VALUES_EQUAL(ranges.size(), 1u);
            const auto othersRange = header.GetOthersReadRange();
            UNIT_ASSERT_VALUES_EQUAL(ranges[0].GetOffset(), othersRange.GetOffset());
            UNIT_ASSERT_VALUES_EQUAL(ranges[0].GetSize(), othersRange.GetSize());
            UNIT_ASSERT(ranges[0].GetSize() < blob.size());
            UNIT_ASSERT(ranges[0].GetSize() != blob.size());
            UNIT_ASSERT(ranges[0].GetSize() != rawJson.size());
            UNIT_ASSERT(ranges[0].GetSize() < wholeChunkReserve);
        }
    }
}
