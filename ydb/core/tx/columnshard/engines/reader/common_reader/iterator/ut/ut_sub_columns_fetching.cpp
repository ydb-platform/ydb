#include <ydb/core/formats/arrow/serializer/abstract.h>
#include <ydb/core/tx/columnshard/blobs_action/counters/storage.h>
#include <ydb/core/tx/columnshard/blobs_reader/task.h>
#include <ydb/core/tx/columnshard/engines/reader/common_reader/iterator/sub_columns_fetching.h>

#include <library/cpp/testing/unittest/registar.h>
#include <yql/essentials/types/binary_json/write.h>

namespace NKikimr::NOlap::NReader::NCommon {
namespace {

namespace NSubColumns = NArrow::NAccessor::NSubColumns;
using TReadBlobs = NBlobOperations::NRead::TCompositeReadBlobs;

class TTestReadingAction: public IBlobsReadingAction {
private:
    bool Inspected = false;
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
        if (!Inspected && GetExpectedBlobsCount()) {
            Start({});
            Inspected = true;
        }
        return Ranges;
    }
};

struct TFixture {
    struct TPayload {
        ui32 Offset;
        ui32 HeaderSize;
        ui32 BodySize;
    };

    TString Blob;
    NKikimrArrowAccessorProto::TSubColumnsAccessorData Metadata;
    NArrow::NAccessor::TSubColumnsAccessorData::TPathNames Names;

    template <class TProto>
    TPayload Append(const TProto& header, ui32 bodySize) {
        const TString proto = header.SerializeAsString();
        TPayload result{ static_cast<ui32>(Blob.size()), static_cast<ui32>(proto.size()), bodySize };
        for (ui32 i = 0; i < 4; ++i) {
            Blob.append(1, static_cast<char>(proto.size() >> (i * 8)));
        }
        Blob += proto;
        Blob += TString(bodySize, 'x');
        return result;
    }

    TPayload AddKey(const TString& name, ui32 count, bool dictionary = false) {
        NKikimrArrowAccessorProto::TSubColumnPayloadHeader header;
        header.SetValueType(0);
        header.SetRecordsCount(count);
        header.SetRawBytes(count);
        if (dictionary) {
            header.MutableDictionary()->SetDictionaryBlobSize(11);
            header.MutableDictionary()->SetPositionsBlobSize(26);
        } else {
            header.MutablePlain();
        }
        const auto payload = Append(header, 37);
        auto* key = Metadata.AddKeySubColumns();
        key->SetGlobalPathId(Names.KeyPaths.size() + 1);
        key->SetSize(4 + payload.HeaderSize + payload.BodySize);
        Names.KeyPaths.emplace_back(std::make_shared<const TString>(name));
        return payload;
    }

    TPayload AddOthers(const TString& name) {
        NKikimrArrowAccessorProto::TOthersPayloadHeader header;
        header.SetRecordsCount(1);
        header.SetRecordIndicesSize(11);
        header.SetKeysSize(13);
        header.SetValuesSize(17);
        header.AddPathStats()->SetRecordsCount(1);
        Metadata.AddOtherSubColumns()->SetGlobalPathId(100);
        Names.OtherPaths.emplace_back(std::make_shared<const TString>(name));
        return Append(header, 41);
    }

    TBlobRange FullRange() const {
        const TLogoBlobID id(72075186224040201, 1, 1, 0, 1000 + Blob.size(), 0);
        return TBlobRange(TUnifiedBlobId(Max<ui32>(), id), 1000, Blob.size());
    }

    TColumnChunkRestoreInfo Restore() {
        Metadata.SetDictionaryId(7);
        auto metadata = std::make_shared<NArrow::NAccessor::TSubColumnsAccessorData>(Metadata)->WithPathNames(Names);
        NArrow::NAccessor::TChunkConstructionData context(
            3, nullptr, arrow::binary(), NArrow::NSerialization::TSerializerContainer::GetDefaultSerializer(), std::nullopt, metadata);
        return TColumnChunkRestoreInfo(FullRange(), context, NSubColumns::TSettings());
    }

    TBlobRange Range(ui32 offset, ui32 size) const {
        return FullRange().BuildSubset(offset, size);
    }

    TReadBlobs Reply(const std::shared_ptr<TTestReadingAction>& action) const {
        TReadBlobs result;
        for (const auto& range : action->InspectRanges()) {
            UNIT_ASSERT(range.Offset >= FullRange().Offset);
            UNIT_ASSERT(static_cast<ui64>(range.Offset) + range.Size <= static_cast<ui64>(FullRange().Offset) + Blob.size());
            result.Add("test", range, Blob.substr(range.Offset - FullRange().Offset, range.Size));
        }
        return result;
    }

    void CheckRange(const std::shared_ptr<TTestReadingAction>& action, ui32 offset, ui32 size) const {
        UNIT_ASSERT_VALUES_EQUAL(action->GetExpectedBlobsCount(), 1);
        UNIT_ASSERT(action->InspectRanges().contains(Range(offset, size)));
    }

    void ReadHeader(TColumnChunkRestoreInfo& restore, const std::shared_ptr<TTestReadingAction>& prefixRead, const TPayload& payload) const {
        CheckRange(prefixRead, payload.Offset, 4);
        auto prefix = Reply(prefixRead);
        auto protoRead = std::make_shared<TTestReadingAction>();
        auto result = restore.ReadPayloadHeaders(protoRead, "test", prefix);
        UNIT_ASSERT_C(result.IsSuccess(), result.GetErrorMessage());
        UNIT_ASSERT_VALUES_EQUAL(result.GetResult(), 4);
        UNIT_ASSERT(restore.HasPendingHeaders());
        CheckRange(protoRead, payload.Offset + 4, payload.HeaderSize);
        auto proto = Reply(protoRead);
        auto bodyRead = std::make_shared<TTestReadingAction>();
        result = restore.ReadPayloadHeaders(bodyRead, "test", proto);
        UNIT_ASSERT_C(result.IsSuccess(), result.GetErrorMessage());
        UNIT_ASSERT_VALUES_EQUAL(result.GetResult(), payload.HeaderSize);
        UNIT_ASSERT(!restore.HasPendingHeaders());
        UNIT_ASSERT_VALUES_EQUAL(bodyRead->GetExpectedBlobsCount(), 0);
        UNIT_ASSERT(restore.GetChunks().empty());
        UNIT_ASSERT(!restore.GetOthersReadData());
    }
};

NSubColumns::TParsedJsonPath Parse(TStringBuf path) {
    auto parsed = NSubColumns::ParseJsonPath(path);
    UNIT_ASSERT_C(parsed.IsSuccess(), parsed.GetErrorMessage());
    return parsed.DetachResult();
}

}   // namespace

Y_UNIT_TEST_SUITE(TSubColumnsV2Fetching) {
    Y_UNIT_TEST(ReadsOnlySelectedHeadersBeforeDictionaryBody) {
        TFixture fixture;
        fixture.AddKey(R"("unused")", 3);
        const auto selected = fixture.AddKey(R"("x")", 3, true);
        fixture.AddOthers(R"("a")");
        auto restore = fixture.Restore();
        UNIT_ASSERT(restore.InitMetadataReader().IsSuccess());
        UNIT_ASSERT(restore.GetPartialArray()->IsSubColumnsV2());
        auto noPaths = std::make_shared<TTestReadingAction>();
        restore.InitHeaderReading(noPaths, {});
        UNIT_ASSERT_VALUES_EQUAL(noPaths->GetExpectedBlobsCount(), 0);
        const auto path = Parse("$.x");
        auto action = std::make_shared<TTestReadingAction>();
        restore.InitHeaderReading(action, { path, path });
        UNIT_ASSERT(restore.HasPendingHeaders());
        fixture.ReadHeader(restore, action, selected);
        UNIT_ASSERT(!restore.GetPartialArray()->GetColumnPayloadHeader(0));
        UNIT_ASSERT(!restore.GetPartialArray()->GetOthersPayloadHeader());
        UNIT_ASSERT(restore.CanRestoreDictionaryOnly(R"("x")", path));
        auto body = std::make_shared<TTestReadingAction>();
        restore.InitReading(body, { R"("x")" }, { path }, true);
        fixture.CheckRange(body, selected.Offset + 4 + selected.HeaderSize, 11);
        UNIT_ASSERT_VALUES_EQUAL(restore.GetChunks().size(), 1);
        UNIT_ASSERT(restore.GetChunks().at(1).GetDictionaryOnly());
    }

    Y_UNIT_TEST(EmptyKeyReplansAncestorInOthers) {
        TFixture fixture;
        const auto empty = fixture.AddKey(R"("a"."b")", 0);
        const auto others = fixture.AddOthers(R"("a")");
        auto restore = fixture.Restore();
        UNIT_ASSERT(restore.InitMetadataReader().IsSuccess());
        const auto path = Parse("$.a.b");
        auto selected = std::make_shared<TTestReadingAction>();
        restore.InitHeaderReading(selected, { path });
        fixture.ReadHeader(restore, selected, empty);
        auto ancestor = std::make_shared<TTestReadingAction>();
        restore.InitHeaderReading(ancestor, { path });
        fixture.ReadHeader(restore, ancestor, others);
        UNIT_ASSERT(!restore.CanRestoreDictionaryOnly(R"("a"."b")", path));
        auto body = std::make_shared<TTestReadingAction>();
        restore.InitReading(body, { R"("a"."b")" }, { path }, false);
        fixture.CheckRange(body, others.Offset + 4 + others.HeaderSize, others.BodySize);
        UNIT_ASSERT(restore.GetChunks().empty());
        UNIT_ASSERT(restore.GetOthersReadData());
    }

    Y_UNIT_TEST(InvalidHeaderResponsesDoNotScheduleOutOfBoundsReads) {
        for (const ui32 failure : { 0, 1, 2 }) {
            TFixture fixture;
            const auto payload = fixture.AddKey(R"("x")", 3);
            auto restore = fixture.Restore();
            UNIT_ASSERT(restore.InitMetadataReader().IsSuccess());
            auto action = std::make_shared<TTestReadingAction>();
            restore.InitHeaderReading(action, { Parse("$.x") });
            fixture.CheckRange(action, payload.Offset, 4);
            TReadBlobs response;
            if (failure == 2) {
                auto prefix = fixture.Reply(action);
                auto proto = std::make_shared<TTestReadingAction>();
                UNIT_ASSERT(restore.ReadPayloadHeaders(proto, "test", prefix).IsSuccess());
                fixture.CheckRange(proto, payload.Offset + 4, payload.HeaderSize);
                response.Add("test", fixture.Range(payload.Offset + 4, payload.HeaderSize), fixture.Blob.substr(4, payload.HeaderSize - 1));
            } else {
                response.Add("test", fixture.Range(payload.Offset, 4), failure == 0 ? TString("\xff\xff\xff\xff", 4) : TString(3, 'x'));
            }
            auto next = std::make_shared<TTestReadingAction>();
            UNIT_ASSERT(restore.ReadPayloadHeaders(next, "test", response).IsFail());
            UNIT_ASSERT_VALUES_EQUAL(next->GetExpectedBlobsCount(), 0);
            UNIT_ASSERT(restore.GetChunks().empty());
        }
    }

    Y_UNIT_TEST(PlanningFilterReplansWithoutChangingOriginalRows) {
        TFixture fixture;
        const auto ancestor = fixture.AddKey(R"("a")", 3);
        const auto descendant = fixture.AddKey(R"("a"."b")", 1);
        auto restore = fixture.Restore();
        UNIT_ASSERT(restore.InitMetadataReader().IsSuccess());
        const auto partial = restore.GetPartialArray();
        UNIT_ASSERT(partial->InitColumnHeader(1, TStringBuf(fixture.Blob.data() + descendant.Offset, 4 + descendant.HeaderSize)).IsSuccess());
        auto json = NBinaryJson::SerializeToBinaryJson("1");
        const auto* value = std::get_if<NBinaryJson::TBinaryJson>(&json);
        UNIT_ASSERT(value);
        NArrow::NAccessor::TTrivialArray::TPlainBuilder<arrow::BinaryType> builder;
        builder.AddRecord(0, std::string_view(value->data(), value->size()));
        const auto original = builder.Finish(3);
        partial->AddColumn(1, original);
        const auto path = Parse("$.a.b");

        restore.SetPlanningFilter(std::make_shared<NArrow::TColumnFilter>(NArrow::TColumnFilter::BuildDenyFilter()));
        auto denied = std::make_shared<TTestReadingAction>();
        restore.InitHeaderReading(denied, { path });
        UNIT_ASSERT_VALUES_EQUAL(denied->GetExpectedBlobsCount(), 0);

        auto filter = std::make_shared<NArrow::TColumnFilter>(NArrow::TColumnFilter::BuildAllowFilter());
        filter->Add(false, 1);
        filter->Add(true, 2);
        restore.SetPlanningFilter(filter);
        auto action = std::make_shared<TTestReadingAction>();
        restore.InitHeaderReading(action, { path });
        fixture.CheckRange(action, ancestor.Offset, 4);
        UNIT_ASSERT(restore.GetPartialArray() == partial);
        UNIT_ASSERT_VALUES_EQUAL(partial->GetRecordsCount(), 3);
        const auto accessor = partial->GetPathAccessor(path, 3);
        UNIT_ASSERT_C(accessor.IsSuccess(), accessor.GetErrorMessage());
        UNIT_ASSERT(accessor.GetResult()->GetChunkedArrayAccessor() == original);
        UNIT_ASSERT_VALUES_EQUAL(original->GetRecordsCount(), 3);
        UNIT_ASSERT_VALUES_EQUAL(original->GetNullsCount(), 2);
        UNIT_ASSERT(partial->HasSubColumnData(R"("a"."b")"));
    }
}

}   // namespace NKikimr::NOlap::NReader::NCommon
