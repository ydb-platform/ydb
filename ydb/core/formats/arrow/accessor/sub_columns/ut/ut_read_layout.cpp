#include <ydb/core/formats/arrow/accessor/sub_columns/header.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/read_layout.h>

#include <library/cpp/testing/unittest/registar.h>

#include <limits>

namespace NKikimr::NArrow::NAccessor::NSubColumns {
namespace {

using NV2::TReadLayout;
using TMetadata = NKikimrArrowAccessorProto::TSubColumnsAccessorData;
using TPathNames = TSubColumnsAccessorData::TPathNames;

template <class TProto>
TString HeaderPrefix(const TProto& header) {
    const TString proto = header.SerializeAsString();
    TString result(4, '\0');
    for (ui32 i = 0; i < 4; ++i) {
        result[i] = static_cast<char>(proto.size() >> (8 * i));
    }
    result += proto;
    return result;
}

struct TLayoutFixture {
    TMetadata Metadata;
    TPathNames Names;
    std::vector<std::optional<NV2::TSubColumnPayloadHeader>> Headers;
    std::vector<TString> Prefixes;
    TString OthersPrefix;
    std::optional<NV2::TOthersPayloadHeader> OthersHeader;
    ui64 PayloadSize = 0;

    TLayoutFixture() {
        Metadata.SetDictionaryId(7);
    }

    void AddKey(const TString& name, const ui32 size) {
        auto* key = Metadata.AddKeySubColumns();
        key->SetGlobalPathId(Names.KeyPaths.size() + Names.OtherPaths.size() + 1);
        key->SetSize(size);
        PayloadSize += size;
        Names.KeyPaths.emplace_back(std::make_shared<const TString>(name));
    }

    void AddOther(const TString& name) {
        Metadata.AddOtherSubColumns()->SetGlobalPathId(Names.KeyPaths.size() + Names.OtherPaths.size() + 1);
        Names.OtherPaths.emplace_back(std::make_shared<const TString>(name));
    }

    void AddKeyPayload(const TString& name, const ui32 count = 1, const EValueType type = EValueType::BinaryJson, const bool dictionary = false,
        const ui32 denseVersion = 0) {
        NKikimrArrowAccessorProto::TSubColumnPayloadHeader proto;
        proto.SetValueType(static_cast<ui32>(type));
        proto.SetRecordsCount(count);
        proto.SetRawBytes(count * 7);
        proto.SetDenseEncodingVersion(denseVersion);
        if (dictionary) {
            proto.MutableDictionary()->SetDictionaryBlobSize(5);
            proto.MutableDictionary()->SetPositionsBlobSize(7);
        } else {
            proto.MutablePlain();
        }
        const auto prefix = HeaderPrefix(proto);
        const ui32 size = prefix.size() + 12;
        AddKey(name, size);
        auto header = NV2::TSubColumnPayloadHeader::ReadHeader(prefix, size, 3);
        UNIT_ASSERT_C(header.IsSuccess(), header.GetErrorMessage());
        Headers.emplace_back(header.DetachResult());
        Prefixes.emplace_back(prefix);
    }

    void AddOthersPayload(const std::initializer_list<ui32>& counts) {
        NKikimrArrowAccessorProto::TOthersPayloadHeader proto;
        ui32 recordsCount = 0;
        for (const ui32 count : counts) {
            auto* stats = proto.AddPathStats();
            stats->SetRecordsCount(count);
            stats->SetRawBytes(count * 3);
            recordsCount += count;
        }
        proto.SetRecordsCount(recordsCount);
        proto.SetRecordIndicesSize(11);
        proto.SetKeysSize(13);
        proto.SetValuesSize(17);
        const auto prefix = HeaderPrefix(proto);
        const ui32 size = prefix.size() + 41;
        auto header = NV2::TOthersPayloadHeader::ReadHeader(prefix, size, 3, Names.OtherPaths.size());
        UNIT_ASSERT_C(header.IsSuccess(), header.GetErrorMessage());
        OthersHeader = header.DetachResult();
        OthersPrefix = prefix;
        PayloadSize += size;
    }

    TSubColumnsHeader BuildHeader() const {
        return TSubColumnsHeader::BuildFromV2(Build(PayloadSize));
    }

    std::shared_ptr<TSubColumnsAccessorData> Resolve() const {
        return std::make_shared<TSubColumnsAccessorData>(Metadata, Names);
    }

    TReadLayout Build(const ui64 payloadSize) const {
        auto result = TReadLayout::Build(Resolve(), payloadSize);
        UNIT_ASSERT_C(result.IsSuccess(), result.GetErrorMessage());
        return result.DetachResult();
    }
};
}

Y_UNIT_TEST_SUITE(TSubColumnsV2ReadLayout) {
    Y_UNIT_TEST(RangesKeepMetadataOrder) {
        TLayoutFixture fixture;
        fixture.AddKey(R"("z")", 13);
        fixture.AddKey(R"("a")", 17);
        fixture.AddKey(R"("a"."b"."c")", 19);
        fixture.AddOther(R"("q")");
        fixture.AddOther(R"("a"."b")");
        const auto layout = fixture.Build(58);
        for (ui32 i = 0, offset = 0; i < 3; ++i) {
            const auto& range = layout.GetColumnReadRange(i);
            UNIT_ASSERT_VALUES_EQUAL(range.Offset, offset);
            UNIT_ASSERT_VALUES_EQUAL(range.Size, fixture.Metadata.GetKeySubColumns(i).GetSize());
            UNIT_ASSERT(layout.GetPathNames().KeyPaths[i] == fixture.Names.KeyPaths[i]);
            offset += range.Size;
        }
        UNIT_ASSERT(layout.GetOthersReadRange());
        UNIT_ASSERT_VALUES_EQUAL(layout.GetOthersReadRange()->Offset, 49);
        UNIT_ASSERT_VALUES_EQUAL(layout.GetOthersReadRange()->Size, 9);
        UNIT_ASSERT(layout.GetPathNames().OtherPaths[1] == fixture.Names.OtherPaths[1]);
    }

    Y_UNIT_TEST(MetadataCatalogDoesNotRequirePayloadHeaders) {
        TLayoutFixture fixture;
        fixture.AddKeyPayload(R"("z")", 2, EValueType::String, true, 1);
        fixture.AddKeyPayload(R"("a")", 3, EValueType::Double);
        fixture.AddKeyPayload(R"("a"."b"."c")", 0, EValueType::String);
        fixture.AddOther(R"("q")");
        fixture.AddOther(R"("a"."b")");
        fixture.AddOther(R"("unused")");
        fixture.AddOthersPayload({ 1, 2, 0 });
        const auto layout = fixture.Build(fixture.PayloadSize);
        auto header = fixture.BuildHeader();
        UNIT_ASSERT(header.IsSubColumnsV2());
        UNIT_ASSERT_VALUES_EQUAL(header.GetColumnsCount(), 3);
        UNIT_ASSERT_VALUES_EQUAL(header.GetColumnName(0), R"("z")");
        UNIT_ASSERT_VALUES_EQUAL(header.GetColumnName(1), R"("a")");
        UNIT_ASSERT_VALUES_EQUAL(*header.FindColumnIndex(R"("a")"), 1);
        UNIT_ASSERT_VALUES_EQUAL(*header.FindOtherIndex(R"("a"."b")"), 1);
        UNIT_ASSERT(!header.FindColumnIndex(R"("q")"));
        UNIT_ASSERT(!header.FindOtherIndex(R"("a")"));
        for (ui32 index = 0; index < 3; ++index) {
            UNIT_ASSERT(!header.IsColumnHeaderLoaded(index));
            UNIT_ASSERT(!header.IsColumnEmpty(index));
            UNIT_ASSERT(!header.GetColumnRawBytes(index));
            UNIT_ASSERT_VALUES_EQUAL(header.GetColumnReadRange(index).GetOffset(), layout.GetColumnReadRange(index).Offset);
            UNIT_ASSERT_VALUES_EQUAL(header.GetColumnReadRange(index).GetSize(), layout.GetColumnReadRange(index).Size);
        }
        UNIT_ASSERT(header.HasOthers());
        UNIT_ASSERT(!header.IsOthersHeaderLoaded());
        UNIT_ASSERT(header.FindOtherIndex(R"("unused")"));
        UNIT_ASSERT_VALUES_EQUAL(header.GetOthersReadRange().GetOffset(), layout.GetOthersReadRange()->Offset);
        UNIT_ASSERT_VALUES_EQUAL(header.GetOthersReadRange().GetSize(), layout.GetOthersReadRange()->Size);

        UNIT_ASSERT(header.InitColumnHeader(1, fixture.Prefixes[1], 3).IsSuccess());
        UNIT_ASSERT(header.IsColumnHeaderLoaded(1));
        UNIT_ASSERT(!header.IsColumnHeaderLoaded(0));
        UNIT_ASSERT_VALUES_EQUAL(header.GetColumnRecordsCount(1), 3);
        UNIT_ASSERT_VALUES_EQUAL(*header.GetColumnRawBytes(1), 21);
        UNIT_ASSERT(header.GetField(1)->type()->Equals(arrow::float64()));
        UNIT_ASSERT_VALUES_EQUAL(
            header.GetColumnBodyReadRange(1).GetOffset(), layout.GetColumnReadRange(1).Offset + fixture.Headers[1]->GetBodyRange().Offset);
        UNIT_ASSERT_VALUES_EQUAL(header.GetColumnBodyReadRange(1).GetSize(), 12);
        UNIT_ASSERT(header.InitColumnHeader(2, fixture.Prefixes[2], 3).IsSuccess());
        UNIT_ASSERT(header.IsColumnEmpty(2));
        UNIT_ASSERT_VALUES_EQUAL(*header.FindColumnIndex(R"("a"."b"."c")"), 2);
        UNIT_ASSERT(header.InitOthersHeader(fixture.OthersPrefix, 3).IsSuccess());
        UNIT_ASSERT(header.IsOthersHeaderLoaded());
        UNIT_ASSERT(!header.FindOtherIndex(R"("unused")"));
        UNIT_ASSERT_VALUES_EQUAL(*header.FindOtherIndex(R"("q")"), 0);
        UNIT_ASSERT_VALUES_EQUAL(header.GetHeaderSize() + header.GetColumnsSize() + header.GetOthersSize(), fixture.PayloadSize);
    }

    Y_UNIT_TEST(DictionaryDescriptorIsIndependentAndHeaderCopiesDoNotShareMutableState) {
        TLayoutFixture fixture;
        fixture.AddKeyPayload(R"("z")", 2, EValueType::String, true, 1);
        fixture.AddKeyPayload(R"("a")", 3, EValueType::Double);
        auto header = fixture.BuildHeader();
        auto copy = header;
        UNIT_ASSERT(header.InitColumnHeader(0, fixture.Prefixes[0], 3).IsSuccess());
        UNIT_ASSERT(!copy.IsColumnHeaderLoaded(0));
        UNIT_ASSERT(!header.IsColumnHeaderLoaded(1));
        UNIT_ASSERT(header.GetAccessorConstructor(0, TSettings().GetEncodingParams()).IsEqualTo(fixture.Headers[0]->BuildAccessorConstructor()));
        const auto additional = header.GetColumnAdditionalData(0);
        const auto* dictionary = dynamic_cast<const TDictionaryAccessorData*>(additional.get());
        UNIT_ASSERT(dictionary);
        UNIT_ASSERT_VALUES_EQUAL(dictionary->DictionaryBlobSize, 5);
        UNIT_ASSERT_VALUES_EQUAL(dictionary->PositionsBlobSize, 7);
        UNIT_ASSERT(header.GetField(0)->type()->Equals(arrow::utf8()));
        UNIT_ASSERT_VALUES_EQUAL(header.GetColumnRecordsCount(0), 2);
        const ui32 headerSize = header.GetHeaderSize();
        UNIT_ASSERT(header.InitColumnHeader(0, fixture.Prefixes[0], 3).IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(header.GetHeaderSize(), headerSize);
        UNIT_ASSERT_VALUES_EQUAL(header.GetHeaderSize() + header.GetColumnsSize(), fixture.PayloadSize);
        UNIT_ASSERT(!header.HasOthers());
        UNIT_ASSERT(header.IsOthersHeaderLoaded());
    }

    Y_UNIT_TEST(RejectsInvalidSelectedHeadersWithoutChangingCatalog) {
        TLayoutFixture fixture;
        fixture.AddKeyPayload(R"("a")", 3);
        fixture.AddOther(R"("b")");
        fixture.AddOthersPayload({ 1 });
        auto header = fixture.BuildHeader();
        UNIT_ASSERT(header.InitColumnHeader(1, fixture.Prefixes[0], 3).IsFail());
        UNIT_ASSERT(header.InitColumnHeader(0, TStringBuf(fixture.Prefixes[0].data(), 3), 3).IsFail());
        UNIT_ASSERT(header.InitColumnHeader(0, fixture.Prefixes[0], 2).IsFail());
        UNIT_ASSERT(!header.IsColumnHeaderLoaded(0));
        UNIT_ASSERT_VALUES_EQUAL(header.GetHeaderSize(), 0);
        UNIT_ASSERT(header.InitOthersHeader(TStringBuf(fixture.OthersPrefix.data(), 3), 3).IsFail());
        UNIT_ASSERT(!header.IsOthersHeaderLoaded());
        UNIT_ASSERT_VALUES_EQUAL(*header.FindColumnIndex(R"("a")"), 0);
        UNIT_ASSERT_VALUES_EQUAL(*header.FindOtherIndex(R"("b")"), 0);
    }

    Y_UNIT_TEST(QuotedNamesRemainDistinctWithoutHeaderReads) {
        TLayoutFixture fixture;
        fixture.AddKeyPayload(R"("a.b")");
        fixture.AddKeyPayload(R"("a"."b")");
        fixture.AddKeyPayload(R"("a\"\\b")");
        fixture.AddKeyPayload(R"("")");
        fixture.AddKeyPayload(R"("items")");
        const auto header = fixture.BuildHeader();
        for (ui32 i = 0; i < fixture.Names.KeyPaths.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(*header.FindColumnIndex(*fixture.Names.KeyPaths[i]), i);
            UNIT_ASSERT(!header.IsColumnHeaderLoaded(i));
        }
        UNIT_ASSERT(!header.FindColumnIndex(R"("missing")"));
    }

    Y_UNIT_TEST(CopyAndMoveKeepOriginalMetadataAndInternedNamesAlive) {
        std::optional<TReadLayout> layout;
        std::weak_ptr<const TSubColumnsAccessorData> metadataLifetime;
        std::weak_ptr<const TString> nameLifetime;
        const TPathNames* names = nullptr;
        const TString* value = nullptr;
        const char* bytes = nullptr;
        {
            TLayoutFixture fixture;
            fixture.AddKey(R"("kept")", 8);
            auto metadata = fixture.Resolve();
            metadataLifetime = metadata;
            nameLifetime = fixture.Names.KeyPaths[0];
            names = &*metadata->GetPathNames();
            value = fixture.Names.KeyPaths[0].get();
            bytes = value->data();
            auto result = TReadLayout::Build(metadata, 8);
            UNIT_ASSERT(result.IsSuccess());
            auto original = result.DetachResult();
            auto copy = original;
            layout.emplace(std::move(copy));
        }
        UNIT_ASSERT(!metadataLifetime.expired());
        UNIT_ASSERT(!nameLifetime.expired());
        UNIT_ASSERT(&layout->GetPathNames() == names);
        UNIT_ASSERT(layout->GetPathNames().KeyPaths[0].get() == value);
        UNIT_ASSERT(layout->GetPathNames().KeyPaths[0]->data() == bytes);
        UNIT_ASSERT_VALUES_EQUAL(*layout->GetPathNames().KeyPaths[0], R"("kept")");
        UNIT_ASSERT_VALUES_EQUAL(*layout->FindColumnIndex(R"("kept")"), 0);
        layout.reset();
        UNIT_ASSERT(metadataLifetime.expired());
        UNIT_ASSERT(nameLifetime.expired());
    }

    Y_UNIT_TEST(RejectsInvalidMetadataAndPayloadBounds) {
        TLayoutFixture fixture;
        fixture.AddKey(R"("a")", 8);
        fixture.AddKey(R"("b")", 9);
        fixture.AddOther(R"("c")");
        const auto fails = [&](const TMetadata& metadata, const TPathNames& names, const ui64 size = 22) {
            UNIT_ASSERT(TReadLayout::Build(std::make_shared<TSubColumnsAccessorData>(metadata, names), size).IsFail());
        };
        UNIT_ASSERT(TReadLayout::Build(nullptr, 0).IsFail());
        UNIT_ASSERT(TReadLayout::Build(std::make_shared<TSubColumnsAccessorData>(fixture.Metadata), 22).IsFail());
        auto metadata = fixture.Metadata;
        metadata.SetFormatVersion(2);
        fails(metadata, fixture.Names);
        metadata = fixture.Metadata;
        metadata.SetDictionaryId(0);
        fails(metadata, fixture.Names);
        metadata = fixture.Metadata;
        metadata.MutableKeySubColumns(0)->SetGlobalPathId(0);
        fails(metadata, fixture.Names);
        metadata = fixture.Metadata;
        metadata.MutableOtherSubColumns(0)->SetGlobalPathId(0);
        fails(metadata, fixture.Names);
        metadata = fixture.Metadata;
        metadata.MutableKeySubColumns(1)->SetGlobalPathId(metadata.GetKeySubColumns(0).GetGlobalPathId());
        fails(metadata, fixture.Names);
        metadata = fixture.Metadata;
        metadata.MutableOtherSubColumns(0)->SetGlobalPathId(metadata.GetKeySubColumns(0).GetGlobalPathId());
        fails(metadata, fixture.Names);
        auto names = fixture.Names;
        names.KeyPaths[1] = std::make_shared<const TString>(*names.KeyPaths[0]);
        fails(fixture.Metadata, names);
        names = fixture.Names;
        names.OtherPaths[0] = std::make_shared<const TString>(*names.KeyPaths[0]);
        fails(fixture.Metadata, names);
        for (const ui32 size : { 0, 4, 23 }) {
            metadata = fixture.Metadata;
            metadata.MutableKeySubColumns(0)->SetSize(size);
            fails(metadata, fixture.Names);
        }
        fails(fixture.Metadata, fixture.Names, 17);
        fails(fixture.Metadata, fixture.Names, 21);
        metadata = fixture.Metadata;
        metadata.ClearOtherSubColumns();
        names = fixture.Names;
        names.OtherPaths.clear();
        UNIT_ASSERT(TReadLayout::Build(std::make_shared<TSubColumnsAccessorData>(metadata, names), 17).IsSuccess());
        fails(metadata, names, 18);
        const ui64 maxSize = std::numeric_limits<ui32>::max();
        fails(metadata, names, maxSize + 1);
        metadata.MutableKeySubColumns(0)->SetSize(maxSize);
        fails(metadata, names, maxSize);

        TLayoutFixture empty;
        empty.Metadata.SetDictionaryId(0);
        const auto emptyLayout = empty.Build(0);
        UNIT_ASSERT(emptyLayout.GetPathNames().KeyPaths.empty());
        UNIT_ASSERT(emptyLayout.GetPathNames().OtherPaths.empty());
        UNIT_ASSERT(!emptyLayout.GetOthersReadRange());
        fails(empty.Metadata, empty.Names, 1);
    }
}

}
