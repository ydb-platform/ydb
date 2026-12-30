#include <ydb/core/formats/arrow/accessor/plain/constructor.h>
#include <ydb/core/formats/arrow/serializer/abstract.h>
#include <ydb/core/tx/columnshard/blobs_action/counters/storage.h>
#include <ydb/core/tx/columnshard/blobs_reader/task.h>
#include <ydb/core/tx/columnshard/engines/reader/common_reader/iterator/sub_columns_fetching.h>

#include <library/cpp/testing/unittest/registar.h>
#include <yql/essentials/types/binary_json/write.h>

namespace NKikimr::NOlap::NReader::NCommon {
namespace {

namespace NSubColumns = NArrow::NAccessor::NSubColumns;

class TTestReadingAction: public IBlobsReadingAction {
    THashSet<TBlobRange> Ranges;

    void DoStartReading(THashSet<TBlobRange>&& ranges) override {
        Ranges = std::move(ranges);
    }

    THashMap<TBlobRange, std::vector<TBlobRange>> GroupBlobsForOptimization(std::vector<TBlobRange>&& ranges) const override {
        THashMap<TBlobRange, std::vector<TBlobRange>> result;
        for (const auto& range : ranges) {
            result.emplace(range, std::vector<TBlobRange>{ range });
        }
        return result;
    }

public:
    TTestReadingAction()
        : IBlobsReadingAction("test")
    {
        auto counters = std::make_shared<NBlobOperations::TStorageCounters>("sub_columns_headers");
        SetCounters(counters->GetConsumerCounter(NBlobOperations::EConsumer::SCAN)->GetReadCounters());
    }

    const THashSet<TBlobRange>& InspectRanges() {
        if (Ranges.empty() && GetExpectedBlobsCount()) {
            Start({});
        }
        return Ranges;
    }
};

struct TFixture {
    struct TPayload {
        ui32 Offset;
        ui32 Size;
    };

    TString Blob;
    NKikimrArrowAccessorProto::TSubColumnsAccessorData Metadata;
    NArrow::NAccessor::TSubColumnsAccessorData::TPathNames Names;

    NArrow::NAccessor::TChunkConstructionData Context(std::shared_ptr<NArrow::NAccessor::IAdditionalAccessorData> metadata = nullptr) const {
        return NArrow::NAccessor::TChunkConstructionData(
            3, nullptr, arrow::binary(), NArrow::NSerialization::TSerializerContainer::GetDefaultSerializer(), std::nullopt, metadata);
    }

    TPayload AddKey(const TString& name, const std::vector<TString>& values) {
        NArrow::NAccessor::TTrivialArray::TPlainBuilder<arrow::BinaryType> builder;
        ui32 rawBytes = 0;
        for (ui32 row = 0; row < values.size(); ++row) {
            auto encoded = NBinaryJson::SerializeToBinaryJson(values[row]);
            const auto* value = std::get_if<NBinaryJson::TBinaryJson>(&encoded);
            UNIT_ASSERT(value);
            builder.AddRecord(row, std::string_view(value->data(), value->size()));
            rawBytes += value->size();
        }
        NKikimrArrowAccessorProto::TSubColumnPayloadHeader header;
        header.SetValueType(0);
        header.SetRecordsCount(values.size());
        header.SetRawBytes(rawBytes);
        header.MutablePlain();
        const auto body = NArrow::NAccessor::NPlain::TConstructor().SerializeToBlobAndMeta(builder.Finish(3), Context());
        const TString proto = header.SerializeAsString();
        TPayload payload{ static_cast<ui32>(Blob.size()), static_cast<ui32>(4 + proto.size() + body.Blob.size()) };
        for (ui32 i = 0; i < 4; ++i) {
            Blob.append(1, static_cast<char>(proto.size() >> (i * 8)));
        }
        Blob += proto;
        Blob += body.Blob;
        auto* key = Metadata.AddKeySubColumns();
        key->SetGlobalPathId(Names.KeyPaths.size() + 1);
        key->SetSize(payload.Size);
        Names.KeyPaths.emplace_back(name);
        return payload;
    }

    TBlobRange FullRange() const {
        const TLogoBlobID id(72075186224040201, 1, 1, 0, 1000 + Blob.size(), 0);
        return TBlobRange(TUnifiedBlobId(Max<ui32>(), id), 1000, Blob.size());
    }

    TColumnChunkRestoreInfo Restore() {
        Metadata.SetDictionaryId(7);
        auto metadata = std::make_shared<NArrow::NAccessor::TSubColumnsAccessorData>(Metadata);
        metadata->FillPathNames(Names);
        return TColumnChunkRestoreInfo(FullRange(), Context(metadata), NSubColumns::TSettings());
    }

    void ReadBody(TColumnChunkRestoreInfo& restore, const std::shared_ptr<TTestReadingAction>& action, const TPayload& payload,
        const std::shared_ptr<NArrow::TColumnFilter>& filter = nullptr) const {
        UNIT_ASSERT_VALUES_EQUAL(action->GetExpectedBlobsCount(), 1);
        const auto range = FullRange().BuildSubset(payload.Offset, payload.Size);
        UNIT_ASSERT(action->InspectRanges().contains(range));
        UNIT_ASSERT_VALUES_EQUAL(restore.GetChunks().size(), 1);
        for (auto& [_, chunk] : restore.MutableChunks()) {
            UNIT_ASSERT_VALUES_EQUAL(*chunk.GetBlobRangeOptional(), range);
            chunk.SetBlobData(Blob.substr(payload.Offset, payload.Size));
        }
        const NColumnShard::TSubColumnCounters counters{ NColumnShard::TCommonCountersOwner("sub_columns_fetching") };
        const auto status = restore.RestoreBodies(filter, counters, true);
        UNIT_ASSERT_C(status.IsSuccess(), status.GetErrorMessage());
        UNIT_ASSERT(restore.GetChunks().empty());
    }
};

NSubColumns::TParsedJsonPath Parse(TStringBuf path) {
    auto parsed = NSubColumns::ParseJsonPathAsSubcolumn(path);
    UNIT_ASSERT_C(parsed.IsSuccess(), parsed.GetErrorMessage());
    return parsed.DetachResult();
}

void CheckValues(
    const std::shared_ptr<NArrow::NAccessor::TSubColumnsPartialArray>& partial, const TString& path, const std::vector<TString>& expected) {
    auto accessor = partial->GetPathAccessor(Parse(path), partial->GetRecordsCount());
    UNIT_ASSERT_C(accessor.IsSuccess(), accessor.GetErrorMessage());
    std::vector<TString> values;
    accessor.GetResult()->VisitValues([&](const std::optional<TStringBuf>& value) {
        UNIT_ASSERT(value);
        values.emplace_back(*value);
    });
    UNIT_ASSERT_VALUES_EQUAL(values, expected);
}

void CheckNullValues(const std::shared_ptr<NArrow::NAccessor::TSubColumnsPartialArray>& partial, const TString& path) {
    auto accessor = partial->GetPathAccessor(Parse(path), partial->GetRecordsCount());
    UNIT_ASSERT_C(accessor.IsSuccess(), accessor.GetErrorMessage());
    ui32 count = 0;
    accessor.GetResult()->VisitValues([&](const std::optional<TStringBuf>& value) {
        UNIT_ASSERT(!value);
        ++count;
    });
    UNIT_ASSERT_VALUES_EQUAL(count, partial->GetRecordsCount());
}

}   // namespace

Y_UNIT_TEST_SUITE(TSubColumnsV2Fetching) {
    Y_UNIT_TEST(SelectiveReadAndFilteredContinuation) {
        TFixture fixture;
        const auto secondPayload = fixture.AddKey(R"("a")", { "4", "5", "6" });
        const auto unused = fixture.AddKey(R"("unused")", { "7", "8", "9" });
        const auto firstPayload = fixture.AddKey(R"("z")", { "1", "2", "3" });
        fixture.Blob.replace(unused.Offset, 4, TString(4, '\xff'));
        auto first = fixture.Restore();
        UNIT_ASSERT(first.InitMetadataReader().IsSuccess());
        auto action = std::make_shared<TTestReadingAction>();
        first.InitReading(action, { R"("z")" }, { Parse("$.z") }, false);
        UNIT_ASSERT(!first.HasPendingHeaders());
        UNIT_ASSERT_VALUES_EQUAL(first.GetPartialArray()->GetHeader().GetColumnStats().GetColumnsCount(), 3);
        fixture.ReadBody(first, action, firstPayload);
        const auto original = first.GetPartialArray();
        UNIT_ASSERT(!original->HasSubColumnData(R"("a")"));
        UNIT_ASSERT(!original->HasSubColumnData(R"("unused")"));
        CheckValues(original, "$.z", { "1", "2", "3" });

        auto filter = NArrow::TColumnFilter::BuildAllowFilter();
        filter.Add(false, 1);
        filter.Add(true, 1);
        auto selected = filter.Apply(original->ISlice(1, 2));
        UNIT_ASSERT_VALUES_EQUAL(selected->GetRecordsCount(), 1);
        auto next = fixture.Restore();
        next.InitPartialReader(selected);
        UNIT_ASSERT(next.InitMetadataReader().IsSuccess());
        auto bodyFilter = std::make_shared<NArrow::TColumnFilter>(NArrow::TColumnFilter::BuildAllowFilter());
        bodyFilter->Add(false, 2);
        bodyFilter->Add(true, 1);
        action = std::make_shared<TTestReadingAction>();
        next.InitReading(action, { R"("a")" }, { Parse("$.a") }, false);
        fixture.ReadBody(next, action, secondPayload, bodyFilter);
        const auto result = next.GetPartialArray();
        UNIT_ASSERT_VALUES_EQUAL(result->GetHeader().GetColumnStats().GetColumnNameString(0), R"("a")");
        UNIT_ASSERT_VALUES_EQUAL(result->GetHeader().GetColumnStats().GetColumnNameString(2), R"("z")");
        CheckValues(result, "$.a", { "6" });
        CheckValues(result, "$.z", { "3" });
        UNIT_ASSERT(!original->HasSubColumnData(R"("a")"));
        UNIT_ASSERT_VALUES_EQUAL(next.GetRecordsCount(), 3);
    }

    Y_UNIT_TEST(PendingSpecificPathAfterLoadedAncestor) {
        TFixture fixture;
        const auto ancestor = fixture.AddKey(R"("a")", { R"({"b":1})", R"({"b":2})", R"({"b":3})" });
        const auto specific = fixture.AddKey(R"("a"."b")", { "4", "5", "6" });
        auto restore = fixture.Restore();
        UNIT_ASSERT(restore.InitMetadataReader().IsSuccess());
        auto action = std::make_shared<TTestReadingAction>();
        restore.InitReading(action, { R"("a")" }, { Parse("$.a") }, false);
        fixture.ReadBody(restore, action, ancestor);
        UNIT_ASSERT(!restore.GetPartialArray()->HasSubColumnData(R"("a"."b")"));
        action = std::make_shared<TTestReadingAction>();
        restore.InitReading(action, { R"("a"."b")" }, { Parse("$.a.b") }, false);
        fixture.ReadBody(restore, action, specific);
        CheckValues(restore.GetPartialArray(), "$.a.b", { "4", "5", "6" });
    }

    Y_UNIT_TEST(FilteredSpecificPathDoesNotFetchAncestor) {
        TFixture fixture;
        fixture.AddKey(R"("a")", { R"({"b":1})", R"({"b":2})", R"({"b":3})" });
        const auto specific = fixture.AddKey(R"("a"."b")", { "4" });
        auto restore = fixture.Restore();
        UNIT_ASSERT(restore.InitMetadataReader().IsSuccess());
        auto action = std::make_shared<TTestReadingAction>();
        restore.InitReading(action, { R"("a"."b")" }, { Parse("$.a.b") }, false);
        fixture.ReadBody(restore, action, specific);
        auto filter = NArrow::TColumnFilter::BuildAllowFilter();
        filter.Add(false, 2);
        filter.Add(true, 1);
        auto next = fixture.Restore();
        next.InitPartialReader(filter.Apply(restore.GetPartialArray()));
        UNIT_ASSERT(next.InitMetadataReader().IsSuccess());
        UNIT_ASSERT(next.GetPartialArray()->HasSubColumnData(R"("a"."b")"));
        action = std::make_shared<TTestReadingAction>();
        next.InitReading(action, { R"("a"."b")" }, { Parse("$.a.b") }, false);
        UNIT_ASSERT_VALUES_EQUAL(action->GetExpectedBlobsCount(), 0);
        CheckNullValues(next.GetPartialArray(), "$.a.b");
    }

    Y_UNIT_TEST(FilteredOthersUsesRemappedKeys) {
        NSubColumns::TOthersData::TBuilderWithStats others;
        auto statsBuilder = NSubColumns::TDictStats::MakeBuilder();
        for (ui32 i = 0; i < 2; ++i) {
            auto encoded = NBinaryJson::SerializeToBinaryJson(i ? "7" : "1");
            const auto* value = std::get_if<NBinaryJson::TBinaryJson>(&encoded);
            UNIT_ASSERT(value);
            others.Add(i * 2, i, std::string_view(value->data(), value->size()));
            statsBuilder.Add(TString(i ? R"("z")" : R"("a")"), 1, value->size(), NArrow::NAccessor::IChunkedArray::EType::Array,
                NSubColumns::EValueType::BinaryJson);
        }
        const auto stats = statsBuilder.Finish();
        auto partial = std::make_shared<NArrow::NAccessor::TSubColumnsPartialArray>(
            NSubColumns::TSubColumnsHeader(NSubColumns::TDictStats::BuildEmpty(), NSubColumns::TDictStats(stats),
                NKikimrArrowAccessorProto::TSubColumnsAccessor(), 0), NArrow::NAccessor::TPartialColumnsData(),
            others.Finish(NSubColumns::TOthersData::TFinishContext(stats)), arrow::binary(), 3, NSubColumns::TSettings());
        auto filter = NArrow::TColumnFilter::BuildAllowFilter();
        filter.Add(false, 2);
        filter.Add(true, 1);
        const auto selected = std::static_pointer_cast<NArrow::NAccessor::TSubColumnsPartialArray>(filter.Apply(partial));
        CheckValues(selected, "$.z", { "7" });
        CheckNullValues(selected, "$.a");
    }
}

}   // namespace NKikimr::NOlap::NReader::NCommon
