#include <ydb/core/formats/arrow/accessor/sub_columns/read_layout.h>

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

    TLayoutFixture() {
        Metadata.SetDictionaryId(7);
    }

    void AddKey(const TString& name, const ui32 size) {
        auto* key = Metadata.AddKeySubColumns();
        key->SetGlobalPathId(Names.KeyPaths.size() + Names.OtherPaths.size() + 1);
        key->SetSize(size);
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

template <class TResolved>
void CheckMatch(const TResolved& result, const ui32 index, const bool isColumn, const TStringBuf remaining) {
    UNIT_ASSERT(result);
    UNIT_ASSERT_VALUES_EQUAL(result->Address.Index, index);
    UNIT_ASSERT_VALUES_EQUAL(result->Address.IsColumn, isColumn);
    UNIT_ASSERT_VALUES_EQUAL(result->RemainingPath, remaining);
}

void CheckPath(const TReadLayout& layout, const TStringBuf path, const ui32 index, const bool isColumn, const TStringBuf remaining) {
    auto result = layout.ResolvePath(path);
    UNIT_ASSERT_C(result.IsSuccess(), result.GetErrorMessage());
    CheckMatch(result.GetResult(), index, isColumn, remaining);
}

}

Y_UNIT_TEST_SUITE(TSubColumnsV2ReadLayout) {
    Y_UNIT_TEST(RangesKeepMetadataOrderAndResolutionUsesLongestAvailablePrefix) {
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
        CheckPath(layout, "$.z", 0, true, "");
        CheckPath(layout, "$.a.b.c.d", 2, true, "strict $.d");
        CheckPath(layout, "$.a.b.x", 1, false, "strict $.x");
        CheckPath(layout, "$.q", 0, false, "");

        auto parsed = ParseJsonPath("$.a.b.c.d");
        UNIT_ASSERT(parsed.IsSuccess());
        CheckMatch(layout.ResolvePath(parsed.GetResult(), [](const auto& address) {
            return !address.IsColumn || address.Index != 2;
        }), 1, false, "strict $.c.d");
        CheckMatch(layout.ResolvePath(parsed.GetResult(), [](const auto& address) {
            return address.IsColumn && address.Index == 1;
        }), 1, true, "strict $.b.c.d");
        UNIT_ASSERT(!layout.ResolvePath(parsed.GetResult(), [](const auto&) {
            return false;
        }));
        auto missing = layout.ResolvePath("$.missing");
        UNIT_ASSERT(missing.IsSuccess());
        UNIT_ASSERT(!missing.GetResult());
    }

    Y_UNIT_TEST(QuotedMembersRemainDistinctAndArraySuffixIsPreserved) {
        TLayoutFixture fixture;
        fixture.AddKey(R"("a.b")", 8);
        fixture.AddKey(R"("a"."b")", 8);
        fixture.AddKey(R"("a\"\\b")", 8);
        fixture.AddKey(R"("")", 8);
        fixture.AddKey(R"("items")", 8);
        const auto layout = fixture.Build(40);
        UNIT_ASSERT(!layout.GetOthersReadRange());
        CheckPath(layout, R"($."a.b".c)", 0, true, "strict $.c");
        CheckPath(layout, "$.a.b.c", 1, true, "strict $.c");
        CheckPath(layout, R"($."a\"\\b".c)", 2, true, "strict $.c");
        CheckPath(layout, R"($."".tail)", 3, true, "strict $.tail");
        CheckPath(layout, "$.items[0,2].name", 4, true, "strict $[0,2].name");
        auto arrayFirst = layout.ResolvePath("$[0].items");
        UNIT_ASSERT(arrayFirst.IsSuccess());
        UNIT_ASSERT(!arrayFirst.GetResult());
        UNIT_ASSERT(layout.ResolvePath("$.items.").IsFail());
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
        CheckPath(*layout, "$.kept.child", 0, true, "strict $.child");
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
