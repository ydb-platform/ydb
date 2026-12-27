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

class TCountingFilterArray: public NArrow::NAccessor::TTrivialArray {
private:
    std::shared_ptr<NArrow::NAccessor::IChunkedArray> DoApplyFilter(const NArrow::TColumnFilter& filter) const override {
        ++FilterCalls;
        return filter.Apply(std::make_shared<NArrow::NAccessor::TTrivialArray>(GetArray()));
    }

public:
    using TTrivialArray::TTrivialArray;
    mutable ui32 FilterCalls = 0;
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
    const ui32 Cookie;

    explicit TFixture(ui32 cookie = 0)
        : Cookie(cookie)
    {
    }

    template <class TProto>
    TPayload Append(const TProto& header, const TString& body) {
        const TString proto = header.SerializeAsString();
        TPayload result{ static_cast<ui32>(Blob.size()), static_cast<ui32>(proto.size()), static_cast<ui32>(body.size()) };
        for (ui32 i = 0; i < 4; ++i) {
            Blob.append(1, static_cast<char>(proto.size() >> (i * 8)));
        }
        Blob += proto;
        Blob += body;
        return result;
    }

    TPayload AddKey(const TString& name, const NKikimrArrowAccessorProto::TSubColumnPayloadHeader& header, const TString& body) {
        const auto payload = Append(header, body);
        auto* key = Metadata.AddKeySubColumns();
        key->SetGlobalPathId(Names.KeyPaths.size() + 1);
        key->SetSize(4 + payload.HeaderSize + payload.BodySize);
        Names.KeyPaths.emplace_back(std::make_shared<const TString>(name));
        return payload;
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
        return AddKey(name, header, TString(37, 'x'));
    }

    TPayload AddPlainJsonKey(const TString& name, const std::vector<std::pair<ui32, TString>>& values) {
        NArrow::NAccessor::TTrivialArray::TPlainBuilder<arrow::BinaryType> builder;
        ui32 rawBytes = 0;
        for (const auto& [row, json] : values) {
            auto encoded = NBinaryJson::SerializeToBinaryJson(json);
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
        return AddKey(name, header, body.Blob);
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
        return Append(header, TString(41, 'x'));
    }

    TBlobRange FullRange() const {
        const TLogoBlobID id(72075186224040201, 1, 1, 0, 1000 + Blob.size(), Cookie);
        return TBlobRange(TUnifiedBlobId(Max<ui32>(), id), 1000, Blob.size());
    }

    NArrow::NAccessor::TChunkConstructionData Context(std::shared_ptr<NArrow::NAccessor::IAdditionalAccessorData> metadata = nullptr) const {
        return NArrow::NAccessor::TChunkConstructionData(
            3, nullptr, arrow::binary(), NArrow::NSerialization::TSerializerContainer::GetDefaultSerializer(), std::nullopt, metadata);
    }

    TColumnChunkRestoreInfo Restore() {
        Metadata.SetDictionaryId(7);
        auto metadata = std::make_shared<NArrow::NAccessor::TSubColumnsAccessorData>(Metadata)->WithPathNames(Names);
        return TColumnChunkRestoreInfo(FullRange(), Context(metadata), NSubColumns::TSettings());
    }

    TColumnChunkRestoreInfo RestoreV1(bool dictionary) {
        Blob = TString(137, 'x');
        auto stats = NSubColumns::TDictStats::MakeBuilder();
        stats.Add(TString(R"("x")"), 3, 3,
            dictionary ? NArrow::NAccessor::IChunkedArray::EType::Dictionary : NArrow::NAccessor::IChunkedArray::EType::Array,
            NSubColumns::EValueType::BinaryJson);
        NKikimrArrowAccessorProto::TSubColumnsAccessor proto;
        auto* key = proto.AddKeyColumns();
        key->SetSize(37);
        if (dictionary) {
            auto* metadata = key->MutableAdditionalAccessorData()->MutableDictionaryAccessorData();
            metadata->SetDictionaryBlobSize(11);
            metadata->SetPositionsBlobSize(26);
        }
        NSubColumns::TSubColumnsHeader header(stats.Finish(), NSubColumns::TDictStats::BuildEmpty(), std::move(proto), 100);
        TColumnChunkRestoreInfo result(FullRange(), Context(), NSubColumns::TSettings());
        result.InitPartialReader(
            std::make_shared<NArrow::NAccessor::TSubColumnsPartialArray>(std::move(header), 3, arrow::binary(), NSubColumns::TSettings()));
        return result;
    }

    TBlobRange Range(ui32 offset, ui32 size) const {
        return FullRange().BuildSubset(offset, size);
    }

    TReadBlobs Reply(const std::shared_ptr<TTestReadingAction>& action) const {
        TReadBlobs result;
        for (const auto& range : action->InspectRanges()) {
            if (range.GetBlobId() != FullRange().GetBlobId()) {
                continue;
            }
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

    void ReadHeaders(TColumnChunkRestoreInfo& restore, const std::shared_ptr<TTestReadingAction>& prefixRead,
        const std::initializer_list<TPayload>& payloads) const {
        UNIT_ASSERT_VALUES_EQUAL(prefixRead->GetExpectedBlobsCount(), payloads.size());
        for (const auto& payload : payloads) {
            UNIT_ASSERT(prefixRead->InspectRanges().contains(Range(payload.Offset, 4)));
        }
        auto prefix = Reply(prefixRead);
        auto protoRead = std::make_shared<TTestReadingAction>();
        auto result = restore.ReadPayloadHeaders(protoRead, "test", prefix);
        UNIT_ASSERT_C(result.IsSuccess(), result.GetErrorMessage());
        UNIT_ASSERT_VALUES_EQUAL(result.GetResult(), payloads.size() * 4);
        UNIT_ASSERT(prefix.IsEmpty());
        UNIT_ASSERT(restore.HasPendingHeaders());
        UNIT_ASSERT_VALUES_EQUAL(protoRead->GetExpectedBlobsCount(), payloads.size());
        ui32 protoBytes = 0;
        for (const auto& payload : payloads) {
            UNIT_ASSERT(protoRead->InspectRanges().contains(Range(payload.Offset + 4, payload.HeaderSize)));
            protoBytes += payload.HeaderSize;
        }
        auto proto = Reply(protoRead);
        auto bodyRead = std::make_shared<TTestReadingAction>();
        result = restore.ReadPayloadHeaders(bodyRead, "test", proto);
        UNIT_ASSERT_C(result.IsSuccess(), result.GetErrorMessage());
        UNIT_ASSERT_VALUES_EQUAL(result.GetResult(), protoBytes);
        UNIT_ASSERT(proto.IsEmpty());
        UNIT_ASSERT(!restore.HasPendingHeaders());
        UNIT_ASSERT(restore.HasPartialArray());
        UNIT_ASSERT_VALUES_EQUAL(bodyRead->GetExpectedBlobsCount(), 0);
        UNIT_ASSERT(restore.GetChunks().empty());
        UNIT_ASSERT(!restore.GetOthersReadData());
    }

    void ReadBody(TColumnChunkRestoreInfo& restore, const std::shared_ptr<TTestReadingAction>& action) const {
        auto blobs = Reply(action);
        for (auto& [_, chunk] : restore.MutableChunks()) {
            chunk.SetBlobData(blobs.ExtractVerified("test", *chunk.GetBlobRangeOptional()));
        }
        const NColumnShard::TSubColumnCounters counters{ NColumnShard::TCommonCountersOwner("sub_columns_fetching") };
        const auto status = restore.RestoreBodies(restore.GetBodyFilter(), counters, true);
        UNIT_ASSERT_C(status.IsSuccess(), status.GetErrorMessage());
        UNIT_ASSERT(blobs.IsEmpty());
        UNIT_ASSERT(restore.GetChunks().empty());
        UNIT_ASSERT(!restore.GetReadingInitialized());
    }
};

NSubColumns::TParsedJsonPath Parse(TStringBuf path) {
    auto parsed = NSubColumns::ParseJsonPath(path);
    UNIT_ASSERT_C(parsed.IsSuccess(), parsed.GetErrorMessage());
    return parsed.DetachResult();
}

void CheckRanges(const std::shared_ptr<TTestReadingAction>& action, const std::initializer_list<TBlobRange>& ranges) {
    UNIT_ASSERT_VALUES_EQUAL(action->GetExpectedBlobsCount(), ranges.size());
    for (const auto& range : ranges) {
        UNIT_ASSERT(action->InspectRanges().contains(range));
    }
}

}   // namespace

Y_UNIT_TEST_SUITE(TSubColumnsV2Fetching) {
    Y_UNIT_TEST(ReadsSelectedPayloadWithoutOtherHeaders) {
        TFixture fixture;
        const auto selected = fixture.AddPlainJsonKey(R"("x")", { { 0, "1" }, { 1, "2" }, { 2, "3" } });
        const auto unused = fixture.AddKey(R"("unused")", 3);
        const auto others = fixture.AddOthers(R"("a")");
        fixture.Blob.replace(unused.Offset, 4, TString(4, '\xff'));
        fixture.Blob.replace(others.Offset, 4, TString(4, '\xff'));
        std::vector<TColumnChunkRestoreInfo> chunks{ fixture.Restore() };
        auto& restore = chunks[0];
        UNIT_ASSERT(restore.InitMetadataReader().IsSuccess());
        UNIT_ASSERT(restore.HasPartialArray());
        TSubColumnsReadPlanner planner(false);
        auto action = std::make_shared<TTestReadingAction>();
        planner.InitNextReading(chunks, action, { R"("x")" }, { Parse("$.x") });
        fixture.CheckRange(action, selected.Offset, 4 + selected.HeaderSize + selected.BodySize);
        UNIT_ASSERT(!restore.HasPendingHeaders());
        UNIT_ASSERT(!restore.GetPartialArray()->GetHeader().IsColumnHeaderLoaded(0));
        fixture.ReadBody(restore, action);
        const auto& header = restore.GetPartialArray()->GetHeader();
        UNIT_ASSERT(header.IsColumnHeaderLoaded(0));
        UNIT_ASSERT(!header.IsColumnHeaderLoaded(1));
        UNIT_ASSERT(!header.IsOthersHeaderLoaded());
        const auto result = restore.GetPartialArray()->GetPathAccessor(Parse("$.x"), 3);
        UNIT_ASSERT_C(result.IsSuccess(), result.GetErrorMessage());
        std::vector<TString> values;
        result.GetResult()->VisitValues([&](const std::optional<TStringBuf>& value) {
            UNIT_ASSERT(value);
            values.emplace_back(*value);
        });
        UNIT_ASSERT_VALUES_EQUAL(values, (std::vector<TString>{ "1", "2", "3" }));
        auto complete = std::make_shared<TTestReadingAction>();
        planner.InitNextReading(chunks, complete, { R"("x")" }, { Parse("$.x") });
        UNIT_ASSERT_VALUES_EQUAL(complete->GetExpectedBlobsCount(), 0);
    }

    Y_UNIT_TEST(ReadsOnlySelectedHeaderBeforeDictionaryBody) {
        TFixture fixture;
        const auto selected = fixture.AddKey(R"("x")", 3, true);
        fixture.AddKey(R"("unused")", 3);
        fixture.AddOthers(R"("a")");
        std::vector<TColumnChunkRestoreInfo> chunks{ fixture.Restore() };
        auto& restore = chunks[0];
        UNIT_ASSERT(restore.InitMetadataReader().IsSuccess());
        TSubColumnsReadPlanner planner(true);
        const std::vector<TString> names{ R"("x")" };
        const std::vector paths{ Parse("$.x") };
        auto action = std::make_shared<TTestReadingAction>();
        planner.InitNextReading(chunks, action, names, paths);
        fixture.ReadHeaders(restore, action, { selected });
        const auto& header = restore.GetPartialArray()->GetHeader();
        UNIT_ASSERT(!header.IsColumnHeaderLoaded(1));
        UNIT_ASSERT(!header.IsOthersHeaderLoaded());
        UNIT_ASSERT(restore.CanRestoreDictionaryOnly(names[0], paths[0]).value_or(false));
        auto body = std::make_shared<TTestReadingAction>();
        planner.InitNextReading(chunks, body, names, paths);
        fixture.CheckRange(body, selected.Offset + 4 + selected.HeaderSize, 11);
        UNIT_ASSERT_VALUES_EQUAL(restore.GetChunks().size(), 1);
        UNIT_ASSERT(restore.GetChunks().at(0).GetDictionaryOnly());
        UNIT_ASSERT(!restore.GetOthersReadData());
    }

    Y_UNIT_TEST(MetadataOnlyReadsAllHeadersWithoutBodies) {
        TFixture fixture;
        const auto first = fixture.AddKey(R"("x")", 3, true);
        const auto second = fixture.AddKey(R"("unused")", 3);
        const auto others = fixture.AddOthers(R"("a")");
        std::vector<TColumnChunkRestoreInfo> chunks{ fixture.Restore() };
        auto& restore = chunks[0];
        UNIT_ASSERT(restore.InitMetadataReader().IsSuccess());
        TSubColumnsReadPlanner planner(false);
        auto action = std::make_shared<TTestReadingAction>();
        planner.InitNextReading(chunks, action, {}, {});
        fixture.ReadHeaders(restore, action, { first, second, others });
        const auto& header = restore.GetPartialArray()->GetHeader();
        UNIT_ASSERT(header.IsColumnHeaderLoaded(0));
        UNIT_ASSERT(header.IsColumnHeaderLoaded(1));
        UNIT_ASSERT(header.IsOthersHeaderLoaded());
        auto complete = std::make_shared<TTestReadingAction>();
        planner.InitNextReading(chunks, complete, {}, {});
        UNIT_ASSERT_VALUES_EQUAL(complete->GetExpectedBlobsCount(), 0);
        UNIT_ASSERT(restore.GetChunks().empty());
        UNIT_ASSERT(!restore.GetOthersReadData());
    }

    Y_UNIT_TEST(EmptyDictionaryCandidateUsesAncestorInOthers) {
        TFixture fixture;
        const auto empty = fixture.AddKey(R"("a"."b")", 0);
        const auto others = fixture.AddOthers(R"("a")");
        std::vector<TColumnChunkRestoreInfo> chunks{ fixture.Restore() };
        auto& restore = chunks[0];
        UNIT_ASSERT(restore.InitMetadataReader().IsSuccess());
        TSubColumnsReadPlanner planner(true);
        const std::vector<TString> names{ R"("a"."b")" };
        const std::vector paths{ Parse("$.a.b") };
        auto headers = std::make_shared<TTestReadingAction>();
        planner.InitNextReading(chunks, headers, names, paths);
        fixture.ReadHeaders(restore, headers, { empty });
        UNIT_ASSERT(restore.GetPartialArray()->GetHeader().IsColumnEmpty(0));
        UNIT_ASSERT(!restore.CanRestoreDictionaryOnly(names[0], paths[0]).value_or(false));
        auto body = std::make_shared<TTestReadingAction>();
        planner.InitNextReading(chunks, body, names, paths);
        UNIT_ASSERT(!planner.IsDictionaryOnly());
        fixture.CheckRange(body, others.Offset, 4 + others.HeaderSize + others.BodySize);
        UNIT_ASSERT(restore.GetChunks().empty());
        UNIT_ASSERT(restore.GetOthersReadData());
        UNIT_ASSERT(!restore.GetPartialArray()->GetHeader().IsOthersHeaderLoaded());
    }

    Y_UNIT_TEST(EmptyDictionaryCandidateProbesOnlyNextAncestor) {
        TFixture fixture;
        const auto ancestor = fixture.AddKey(R"("a")", 3, true);
        const auto empty = fixture.AddKey(R"("a"."b")", 0);
        fixture.AddKey(R"("unused")", 3);
        std::vector<TColumnChunkRestoreInfo> chunks{ fixture.Restore() };
        auto& restore = chunks[0];
        UNIT_ASSERT(restore.InitMetadataReader().IsSuccess());
        TSubColumnsReadPlanner planner(true);
        const std::vector<TString> names{ R"("a"."b")" };
        const std::vector paths{ Parse("$.a.b") };
        auto first = std::make_shared<TTestReadingAction>();
        planner.InitNextReading(chunks, first, names, paths);
        fixture.ReadHeaders(restore, first, { empty });
        auto next = std::make_shared<TTestReadingAction>();
        planner.InitNextReading(chunks, next, names, paths);
        fixture.ReadHeaders(restore, next, { ancestor });
        UNIT_ASSERT(!restore.GetPartialArray()->GetHeader().IsColumnHeaderLoaded(2));
        auto body = std::make_shared<TTestReadingAction>();
        planner.InitNextReading(chunks, body, names, paths);
        UNIT_ASSERT(planner.IsDictionaryOnly());
        fixture.CheckRange(body, ancestor.Offset + 4 + ancestor.HeaderSize, 11);
        UNIT_ASSERT_VALUES_EQUAL(restore.GetChunks().size(), 1);
        UNIT_ASSERT(restore.GetChunks().at(0).GetDictionaryOnly());
    }

    Y_UNIT_TEST(EmptyRowPayloadReplansAncestor) {
        TFixture fixture;
        const auto empty = fixture.AddPlainJsonKey(R"("a"."b")", {});
        const auto ancestor = fixture.AddPlainJsonKey(R"("a")", { { 0, R"({"b":10})" }, { 1, R"({"b":20})" }, { 2, R"({"b":30})" } });
        std::vector<TColumnChunkRestoreInfo> chunks{ fixture.Restore() };
        auto& restore = chunks[0];
        UNIT_ASSERT(restore.InitMetadataReader().IsSuccess());
        TSubColumnsReadPlanner planner(false);
        const std::vector<TString> names{ R"("a"."b")" };
        const std::vector paths{ Parse("$.a.b") };
        auto first = std::make_shared<TTestReadingAction>();
        planner.InitNextReading(chunks, first, names, paths);
        fixture.CheckRange(first, empty.Offset, 4 + empty.HeaderSize + empty.BodySize);
        fixture.ReadBody(restore, first);
        auto second = std::make_shared<TTestReadingAction>();
        planner.InitNextReading(chunks, second, names, paths);
        fixture.CheckRange(second, ancestor.Offset, 4 + ancestor.HeaderSize + ancestor.BodySize);
        fixture.ReadBody(restore, second);
        auto complete = std::make_shared<TTestReadingAction>();
        planner.InitNextReading(chunks, complete, names, paths);
        UNIT_ASSERT_VALUES_EQUAL(complete->GetExpectedBlobsCount(), 0);
        const auto result = restore.GetPartialArray()->GetPathAccessor(paths[0], 3);
        UNIT_ASSERT_C(result.IsSuccess(), result.GetErrorMessage());
        std::vector<TString> values;
        result.GetResult()->VisitValues([&](const std::optional<TStringBuf>& value) {
            UNIT_ASSERT(value);
            values.emplace_back(*value);
        });
        UNIT_ASSERT_VALUES_EQUAL(values, (std::vector<TString>{ "10", "20", "30" }));
    }
    Y_UNIT_TEST(InvalidHeaderResponsesDoNotScheduleOutOfBoundsReads) {
        for (const ui32 failure : { 0, 1, 2 }) {
            TFixture fixture;
            const auto payload = fixture.AddKey(R"("x")", 3);
            auto restore = fixture.Restore();
            UNIT_ASSERT(restore.InitMetadataReader().IsSuccess());
            auto action = std::make_shared<TTestReadingAction>();
            restore.InitHeaderReading(action, {}, {}, false);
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

    Y_UNIT_TEST(InvalidMetadataHeaderConsumesEveryResponse) {
        for (const ui32 badIndex : { 0, 1 }) {
            for (const ui32 failure : { 0, 1, 2, 3 }) {
                TFixture fixture;
                const std::vector payloads{ fixture.AddKey(R"("x")", 3), fixture.AddKey(R"("y")", 3) };
                auto restore = fixture.Restore();
                UNIT_ASSERT(restore.InitMetadataReader().IsSuccess());
                auto action = std::make_shared<TTestReadingAction>();
                restore.InitHeaderReading(action, {}, {}, false);
                CheckRanges(action, { fixture.Range(payloads[0].Offset, 4), fixture.Range(payloads[1].Offset, 4) });
                const bool protoStage = failure >= 2;
                if (protoStage) {
                    auto prefixes = fixture.Reply(action);
                    action = std::make_shared<TTestReadingAction>();
                    UNIT_ASSERT(restore.ReadPayloadHeaders(action, "test", prefixes).IsSuccess());
                    UNIT_ASSERT(prefixes.IsEmpty());
                    CheckRanges(action, { fixture.Range(payloads[0].Offset + 4, payloads[0].HeaderSize),
                                            fixture.Range(payloads[1].Offset + 4, payloads[1].HeaderSize) });
                }
                auto response = fixture.Reply(action);
                const auto& badPayload = payloads[badIndex];
                const auto badRange = fixture.Range(badPayload.Offset + (protoStage ? 4 : 0), protoStage ? badPayload.HeaderSize : 4);
                auto damaged = response.ExtractVerified("test", badRange);
                if (failure % 2) {
                    damaged.resize(damaged.size() - 1);
                } else {
                    damaged = TString(damaged.size(), '\xff');
                }
                response.Add("test", badRange, std::move(damaged));
                auto next = std::make_shared<TTestReadingAction>();
                UNIT_ASSERT(restore.ReadPayloadHeaders(next, "test", response).IsFail());
                UNIT_ASSERT(response.IsEmpty());
                UNIT_ASSERT(restore.GetChunks().empty());
                UNIT_ASSERT(!restore.GetOthersReadData());
            }
        }
    }

    Y_UNIT_TEST(RejectsMalformedSelectedPayload) {
        for (const ui32 failure : { 0, 1, 2 }) {
            TFixture source;
            const auto payload = source.AddPlainJsonKey(R"("x")", { { 0, "1" } });
            NKikimrArrowAccessorProto::TSubColumnPayloadHeader header;
            UNIT_ASSERT(header.ParseFromString(source.Blob.substr(payload.Offset + 4, payload.HeaderSize)));
            if (failure == 0) {
                header.SetRecordsCount(3);
            }
            TFixture fixture;
            fixture.AddKey(R"("x")", header, source.Blob.substr(payload.Offset + 4 + payload.HeaderSize, payload.BodySize));
            auto restore = fixture.Restore();
            UNIT_ASSERT(restore.InitMetadataReader().IsSuccess());
            auto action = std::make_shared<TTestReadingAction>();
            restore.InitReading(action, { R"("x")" }, { Parse("$.x") }, false);
            auto blobs = fixture.Reply(action);
            auto& chunk = restore.MutableChunks().at(0);
            auto body = blobs.ExtractVerified("test", *chunk.GetBlobRangeOptional());
            if (failure == 1) {
                body.resize(body.size() - 1);
            } else if (failure == 2) {
                body.replace(0, 4, TString(4, '\xff'));
            }
            chunk.SetBlobData(body);
            const NColumnShard::TSubColumnCounters counters{ NColumnShard::TCommonCountersOwner("sub_columns_fetching") };
            UNIT_ASSERT(restore.RestoreBodies(nullptr, counters, true).IsFail());
            UNIT_ASSERT(!restore.GetPartialArray()->HasSubColumnData(R"("x")"));
        }
    }

    Y_UNIT_TEST(PlanningFilterReplansWithoutChangingOriginalRows) {
        TFixture fixture;
        const auto ancestor = fixture.AddPlainJsonKey(R"("a")", { { 0, R"({"b":10})" }, { 1, R"({"b":20})" }, { 2, R"({"b":30})" } });
        fixture.AddKey(R"("a"."b")", 1);
        std::vector<TColumnChunkRestoreInfo> chunks{ fixture.Restore() };
        auto& restore = chunks[0];
        UNIT_ASSERT(restore.InitMetadataReader().IsSuccess());
        const auto partial = restore.GetPartialArray();
        auto json = NBinaryJson::SerializeToBinaryJson("1");
        const auto* value = std::get_if<NBinaryJson::TBinaryJson>(&json);
        UNIT_ASSERT(value);
        NArrow::NAccessor::TTrivialArray::TPlainBuilder<arrow::BinaryType> builder;
        builder.AddRecord(0, std::string_view(value->data(), value->size()));
        const auto original =
            std::make_shared<TCountingFilterArray>(std::static_pointer_cast<NArrow::NAccessor::TTrivialArray>(builder.Finish(3))->GetArray());
        partial->AddColumn(1, original);
        const auto path = Parse("$.a.b");
        const std::vector<TString> names{ R"("a"."b")" };

        restore.SetPlanningFilter(std::make_shared<NArrow::TColumnFilter>(NArrow::TColumnFilter::BuildDenyFilter()));
        auto denied = std::make_shared<TTestReadingAction>();
        restore.InitReading(denied, names, { path }, false);
        UNIT_ASSERT_VALUES_EQUAL(denied->GetExpectedBlobsCount(), 0);
        UNIT_ASSERT_VALUES_EQUAL(original->FilterCalls, 0);

        auto filter = std::make_shared<NArrow::TColumnFilter>(NArrow::TColumnFilter::BuildAllowFilter());
        filter->Add(false, 1);
        filter->Add(true, 2);
        restore.SetPlanningFilter(filter);
        auto body = std::make_shared<TTestReadingAction>();
        restore.InitReading(body, names, { path }, false);
        fixture.CheckRange(body, ancestor.Offset, 4 + ancestor.HeaderSize + ancestor.BodySize);
        UNIT_ASSERT(original->FilterCalls);
        UNIT_ASSERT(restore.GetPartialArray() == partial);
        UNIT_ASSERT_VALUES_EQUAL(partial->GetRecordsCount(), 3);
        const auto accessor = partial->GetPathAccessor(path, 3);
        UNIT_ASSERT_C(accessor.IsSuccess(), accessor.GetErrorMessage());
        UNIT_ASSERT(accessor.GetResult()->GetChunkedArrayAccessor() == original);
        UNIT_ASSERT_VALUES_EQUAL(original->GetRecordsCount(), 3);
        UNIT_ASSERT_VALUES_EQUAL(original->GetNullsCount(), 2);
        fixture.ReadBody(restore, body);
        TSubColumnsReadPlanner planner(false);
        auto complete = std::make_shared<TTestReadingAction>();
        planner.InitNextReading(chunks, complete, names, { path });
        UNIT_ASSERT_VALUES_EQUAL(complete->GetExpectedBlobsCount(), 0);
        UNIT_ASSERT_VALUES_EQUAL(partial->GetRecordsCount(), 3);

        const auto filtered = std::static_pointer_cast<NArrow::NAccessor::TSubColumnsPartialArray>(filter->Apply(partial));
        UNIT_ASSERT_VALUES_EQUAL(filtered->GetRecordsCount(), 2);
        const auto result = filtered->GetPathAccessor(path, 2);
        UNIT_ASSERT_C(result.IsSuccess(), result.GetErrorMessage());
        std::vector<TString> values;
        result.GetResult()->VisitValues([&](const std::optional<TStringBuf>& value) {
            UNIT_ASSERT(value);
            values.emplace_back(*value);
        });
        UNIT_ASSERT_VALUES_EQUAL(values, (std::vector<TString>{ "20", "30" }));
    }

    Y_UNIT_TEST(PlannerWaitsForSelectedHeadersBeforeChoosingRowMode) {
        for (const bool firstDictionary : { false, true }) {
            TFixture first(1);
            TFixture second(2);
            const auto dictionary = first.AddKey(R"("a"."b")", 3, firstDictionary);
            const auto empty = second.AddKey(R"("a"."b")", 0);
            const auto others = second.AddOthers(R"("a")");
            std::vector<TColumnChunkRestoreInfo> chunks{ first.Restore(), second.Restore() };
            for (auto& chunk : chunks) {
                UNIT_ASSERT(chunk.InitMetadataReader().IsSuccess());
            }
            TSubColumnsReadPlanner planner(true);
            const std::vector<TString> names{ R"("a"."b")" };
            const std::vector paths{ Parse("$.a.b") };
            auto prefixes = std::make_shared<TTestReadingAction>();
            planner.InitNextReading(chunks, prefixes, names, paths);
            CheckRanges(prefixes, { first.Range(dictionary.Offset, 4), second.Range(empty.Offset, 4) });
            auto protos = std::make_shared<TTestReadingAction>();
            auto firstPrefix = first.Reply(prefixes);
            auto secondPrefix = second.Reply(prefixes);
            UNIT_ASSERT(chunks[0].ReadPayloadHeaders(protos, "test", firstPrefix).IsSuccess());
            UNIT_ASSERT(chunks[1].ReadPayloadHeaders(protos, "test", secondPrefix).IsSuccess());
            auto firstProto = first.Reply(protos);
            auto next = std::make_shared<TTestReadingAction>();
            UNIT_ASSERT(chunks[0].ReadPayloadHeaders(next, "test", firstProto).IsSuccess());
            planner.InitNextReading(chunks, next, names, paths);
            UNIT_ASSERT_VALUES_EQUAL(next->GetExpectedBlobsCount(), 0);
            UNIT_ASSERT(chunks[0].GetChunks().empty());
            auto secondProto = second.Reply(protos);
            UNIT_ASSERT(chunks[1].ReadPayloadHeaders(next, "test", secondProto).IsSuccess());
            planner.InitNextReading(chunks, next, names, paths);
            UNIT_ASSERT(!planner.IsDictionaryOnly());
            CheckRanges(next, { first.Range(dictionary.Offset, 4 + dictionary.HeaderSize + dictionary.BodySize),
                                  second.Range(others.Offset, 4 + others.HeaderSize + others.BodySize) });
            UNIT_ASSERT(!chunks[0].GetChunks().at(0).GetDictionaryOnly());
            UNIT_ASSERT(chunks[1].GetOthersReadData());
            auto repeated = std::make_shared<TTestReadingAction>();
            planner.InitNextReading(chunks, repeated, names, paths);
            UNIT_ASSERT_VALUES_EQUAL(repeated->GetExpectedBlobsCount(), 0);
        }
    }

    Y_UNIT_TEST(PlannerUsesOneModeForV1AndV2Chunks) {
        for (const bool v1Dictionary : { true, false }) {
            TFixture v2(11);
            TFixture v1(12);
            const auto payload = v2.AddKey(R"("x")", 3, true);
            std::vector<TColumnChunkRestoreInfo> chunks{ v2.Restore(), v1.RestoreV1(v1Dictionary) };
            UNIT_ASSERT(chunks[0].InitMetadataReader().IsSuccess());
            TSubColumnsReadPlanner planner(true);
            const std::vector<TString> names{ R"("x")" };
            const std::vector paths{ Parse("$.x") };
            auto action = std::make_shared<TTestReadingAction>();
            planner.InitNextReading(chunks, action, names, paths);
            if (v1Dictionary) {
                v2.ReadHeaders(chunks[0], action, { payload });
                UNIT_ASSERT(chunks[1].GetChunks().empty());
                action = std::make_shared<TTestReadingAction>();
                planner.InitNextReading(chunks, action, names, paths);
                CheckRanges(action, { v2.Range(payload.Offset + 4 + payload.HeaderSize, 11), v1.Range(100, 11) });
            } else {
                CheckRanges(action, { v2.Range(payload.Offset, 4 + payload.HeaderSize + payload.BodySize), v1.Range(100, payload.BodySize) });
                UNIT_ASSERT(!chunks[0].GetPartialArray()->GetHeader().IsColumnHeaderLoaded(0));
            }
            UNIT_ASSERT_VALUES_EQUAL(planner.IsDictionaryOnly(), v1Dictionary);
            for (const auto& chunk : chunks) {
                UNIT_ASSERT_VALUES_EQUAL(chunk.GetChunks().at(0).GetDictionaryOnly(), v1Dictionary);
            }
        }
    }

    Y_UNIT_TEST(RowModeReadsV2PayloadAlongsideV1Header) {
        TFixture v2(41);
        TFixture v1(42);
        const auto payload = v2.AddPlainJsonKey(R"("x")", { { 0, "1" }, { 1, "2" }, { 2, "3" } });
        NKikimrArrowAccessorProto::TSubColumnPayloadHeader payloadHeader;
        UNIT_ASSERT(payloadHeader.ParseFromString(v2.Blob.substr(payload.Offset + 4, payload.HeaderSize)));
        auto stats = NSubColumns::TDictStats::MakeBuilder();
        stats.Add(TString(R"("x")"), 3, payloadHeader.GetRawBytes(), NArrow::NAccessor::IChunkedArray::EType::Array,
            NSubColumns::EValueType::BinaryJson);
        NSubColumns::TSettings settings;
        settings.SetFormatVersion(1);
        auto serialized = NSubColumns::BuildSubColumnsBlob(stats.Finish(), NSubColumns::TDictStats::BuildEmpty(), 0, settings,
            { { v2.Blob.substr(payload.Offset + 4 + payload.HeaderSize, payload.BodySize),
                std::make_shared<NArrow::NAccessor::TEmptyAdditionalData>() } },
            {});
        UNIT_ASSERT_C(serialized.IsSuccess(), serialized.GetErrorMessage());
        v1.Blob = serialized.DetachResult().Blob;
        std::vector<TColumnChunkRestoreInfo> chunks{ v2.Restore(), TColumnChunkRestoreInfo(v1.FullRange(), v1.Context(), settings) };
        UNIT_ASSERT(chunks[0].InitMetadataReader().IsSuccess());
        TSubColumnsReadPlanner planner(false);
        const std::vector<TString> names{ R"("x")" };
        const std::vector paths{ Parse("$.x") };
        auto action = std::make_shared<TTestReadingAction>();
        planner.InitNextReading(chunks, action, names, paths);
        UNIT_ASSERT(!chunks[0].HasPendingHeaders());
        UNIT_ASSERT(chunks[1].GetHeaderRange());
        CheckRanges(action, { v2.Range(payload.Offset, 4 + payload.HeaderSize + payload.BodySize), *chunks[1].GetHeaderRange() });

        auto blobs = v2.Reply(action);
        blobs.Merge(v1.Reply(action));
        auto& v2Column = chunks[0].MutableChunks().at(0);
        v2Column.SetBlobData(blobs.ExtractVerified("test", *v2Column.GetBlobRangeOptional()));
        auto status = chunks[1].InitPartialReader(blobs.ExtractVerified("test", *chunks[1].GetHeaderRange()));
        UNIT_ASSERT_C(status.IsSuccess(), status.GetErrorMessage());
        UNIT_ASSERT(blobs.IsEmpty());
        const NColumnShard::TSubColumnCounters counters{ NColumnShard::TCommonCountersOwner("sub_columns_fetching") };
        status = chunks[0].RestoreBodies(chunks[0].GetBodyFilter(), counters, true);
        UNIT_ASSERT_C(status.IsSuccess(), status.GetErrorMessage());

        auto bodyRead = std::make_shared<TTestReadingAction>();
        planner.InitNextReading(chunks, bodyRead, names, paths);
        const auto v1Body = chunks[1].GetPartialArray()->GetColumnReadRange(0);
        v1.CheckRange(bodyRead, v1Body.GetOffset(), v1Body.GetSize());
        v1.ReadBody(chunks[1], bodyRead);
        for (const auto& chunk : chunks) {
            auto accessor = chunk.GetPartialArray()->GetPathAccessor(paths[0], 3);
            UNIT_ASSERT_C(accessor.IsSuccess(), accessor.GetErrorMessage());
            std::vector<TString> values;
            accessor.GetResult()->VisitValues([&](const std::optional<TStringBuf>& value) {
                UNIT_ASSERT(value);
                values.emplace_back(*value);
            });
            UNIT_ASSERT_VALUES_EQUAL(values, (std::vector<TString>{ "1", "2", "3" }));
        }
        auto complete = std::make_shared<TTestReadingAction>();
        planner.InitNextReading(chunks, complete, names, paths);
        UNIT_ASSERT_VALUES_EQUAL(complete->GetExpectedBlobsCount(), 0);
    }

    Y_UNIT_TEST(PlannerCompletesMissingAndSkippedChunksWithoutRequests) {
        TFixture fixture(21);
        fixture.AddKey(R"("other")", 3);
        std::vector<TColumnChunkRestoreInfo> chunks{ fixture.Restore(),
            TColumnChunkRestoreInfo::BuildEmpty(fixture.Context(), NSubColumns::TSettings()) };
        UNIT_ASSERT(chunks[0].InitMetadataReader().IsSuccess());
        TSubColumnsReadPlanner planner(true);
        for (ui32 i = 0; i < 2; ++i) {
            auto action = std::make_shared<TTestReadingAction>();
            planner.InitNextReading(chunks, action, { R"("missing")" }, { Parse("$.missing") });
            UNIT_ASSERT_VALUES_EQUAL(action->GetExpectedBlobsCount(), 0);
            UNIT_ASSERT(!planner.IsDictionaryOnly());
            UNIT_ASSERT(chunks[0].GetReadingInitialized());
            for (const auto& chunk : chunks) {
                UNIT_ASSERT(!chunk.HasPendingHeaders());
                UNIT_ASSERT(chunk.GetChunks().empty());
            }
        }
    }
    Y_UNIT_TEST(FilteredContinuationReadsAncestorBodyUsingOriginalRows) {
        TFixture fixture(31);
        const auto ancestor = fixture.AddPlainJsonKey(R"("a")", { { 0, R"({"b":10})" }, { 1, R"({"b":20})" }, { 2, R"({"b":30})" } });
        const auto descendant = fixture.AddPlainJsonKey(R"("a"."b")", { { 0, "1" } });
        const std::vector<TString> names{ R"("a"."b")" };
        const std::vector paths{ Parse("$.a.b") };
        auto initial = fixture.Restore();
        UNIT_ASSERT(initial.InitMetadataReader().IsSuccess());
        auto firstBody = std::make_shared<TTestReadingAction>();
        initial.InitReading(firstBody, names, paths, false);
        fixture.CheckRange(firstBody, descendant.Offset, 4 + descendant.HeaderSize + descendant.BodySize);
        fixture.ReadBody(initial, firstBody);

        auto filter = std::make_shared<NArrow::TColumnFilter>(NArrow::TColumnFilter::BuildAllowFilter());
        filter->Add(false, 1);
        filter->Add(true, 2);
        auto filtered = filter->Apply(initial.GetPartialArray());
        std::vector<TColumnChunkRestoreInfo> chunks{ fixture.Restore() };
        chunks[0].InitPartialReader(filtered);
        chunks[0].SetBodyFilter(filter);
        TSubColumnsReadPlanner planner(true);
        planner.DisableDictionaryOnly();
        auto nextBody = std::make_shared<TTestReadingAction>();
        planner.InitNextReading(chunks, nextBody, names, paths);
        fixture.CheckRange(nextBody, ancestor.Offset, 4 + ancestor.HeaderSize + ancestor.BodySize);
        fixture.ReadBody(chunks[0], nextBody);
        UNIT_ASSERT_VALUES_EQUAL(chunks[0].GetRecordsCount(), 3);
        UNIT_ASSERT_VALUES_EQUAL(chunks[0].GetPartialArray()->GetRecordsCount(), 2);
        auto accessor = chunks[0].GetPartialArray()->GetPathAccessor(paths[0], 2);
        UNIT_ASSERT_C(accessor.IsSuccess(), accessor.GetErrorMessage());
        std::vector<TString> values;
        accessor.GetResult()->VisitValues([&](const std::optional<TStringBuf>& value) {
            UNIT_ASSERT(value);
            values.emplace_back(*value);
        });
        UNIT_ASSERT_VALUES_EQUAL(values, (std::vector<TString>{ "20", "30" }));
        auto complete = std::make_shared<TTestReadingAction>();
        planner.InitNextReading(chunks, complete, names, paths);
        UNIT_ASSERT_VALUES_EQUAL(complete->GetExpectedBlobsCount(), 0);
        UNIT_ASSERT(!planner.IsDictionaryOnly());
    }
}

}   // namespace NKikimr::NOlap::NReader::NCommon
