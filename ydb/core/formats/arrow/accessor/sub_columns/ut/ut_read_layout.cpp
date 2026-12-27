#include <ydb/core/formats/arrow/accessor/sub_columns/layout.h>

#include <library/cpp/testing/unittest/registar.h>

#include <limits>

namespace NKikimr::NArrow::NAccessor::NSubColumns {
namespace {

using NV2::TReadLayout;
using TMetadata = NKikimrArrowAccessorProto::TSubColumnsAccessorData;
using TPathNames = TSubColumnsAccessorData::TPathNames;

struct TLayoutFixture {
    TMetadata Metadata;
    TPathNames Names;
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

    Y_UNIT_TEST(QuotedNamesRemainDistinctWithoutHeaderReads) {
        TLayoutFixture fixture;
        fixture.AddKey(R"("a.b")", 11);
        fixture.AddKey(R"("a"."b")", 12);
        fixture.AddKey(R"("a\"\\b")", 13);
        fixture.AddKey(R"("")", 14);
        fixture.AddKey(R"("items")", 15);
        const auto layout = fixture.Build(fixture.PayloadSize);
        for (ui32 i = 0; i < fixture.Names.KeyPaths.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(*layout.FindColumnIndex(*fixture.Names.KeyPaths[i]), i);
        }
        UNIT_ASSERT(!layout.FindColumnIndex(R"("missing")"));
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
