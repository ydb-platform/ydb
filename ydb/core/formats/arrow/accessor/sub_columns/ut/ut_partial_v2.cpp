#include <ydb/core/formats/arrow/accessor/plain/accessor.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/partial.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/read_layout.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/ut_common/ut_helpers.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/array/builder_binary.h>
#include <library/cpp/testing/unittest/registar.h>
#include <yql/essentials/types/binary_json/write.h>

namespace NKikimr::NArrow::NAccessor::NSubColumns {
namespace {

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

struct TPartialFixture {
    NKikimrArrowAccessorProto::TSubColumnsAccessorData Metadata;
    TSubColumnsAccessorData::TPathNames Names;
    std::vector<TString> KeyHeaders;
    TString OthersHeader;
    ui64 PayloadSize = 0;
    ui32 Rows = 3;

    TPartialFixture() {
        Metadata.SetDictionaryId(7);
    }

    void AddKey(const TString& name, const EValueType type, const ui32 count) {
        NKikimrArrowAccessorProto::TSubColumnPayloadHeader header;
        header.SetValueType(static_cast<ui32>(type));
        header.SetRecordsCount(count);
        header.MutablePlain();
        KeyHeaders.emplace_back(HeaderPrefix(header));
        auto* key = Metadata.AddKeySubColumns();
        key->SetGlobalPathId(Names.KeyPaths.size() + Names.OtherPaths.size() + 1);
        key->SetSize(KeyHeaders.back().size() + 1);
        Names.KeyPaths.emplace_back(std::make_shared<const TString>(name));
        PayloadSize += key->GetSize();
    }

    void AddOthers(const std::initializer_list<std::pair<TString, ui32>>& paths) {
        NKikimrArrowAccessorProto::TOthersPayloadHeader header;
        ui32 records = 0;
        for (const auto& [name, count] : paths) {
            Metadata.AddOtherSubColumns()->SetGlobalPathId(Names.KeyPaths.size() + Names.OtherPaths.size() + 1);
            Names.OtherPaths.emplace_back(std::make_shared<const TString>(name));
            header.AddPathStats()->SetRecordsCount(count);
            records += count;
        }
        header.SetRecordsCount(records);
        header.SetRecordIndicesSize(1);
        header.SetKeysSize(1);
        header.SetValuesSize(1);
        OthersHeader = HeaderPrefix(header);
        PayloadSize += OthersHeader.size() + 3;
    }

    std::shared_ptr<TSubColumnsPartialArray> Build() const {
        auto layout = NV2::TReadLayout::Build(std::make_shared<TSubColumnsAccessorData>(Metadata, Names), PayloadSize);
        UNIT_ASSERT_C(layout.IsSuccess(), layout.GetErrorMessage());
        return std::make_shared<TSubColumnsPartialArray>(
            std::make_shared<const NV2::TReadLayout>(layout.DetachResult()), Rows, arrow::binary(), TSettings());
    }
};

std::shared_ptr<IChunkedArray> Strings(const std::initializer_list<std::optional<TString>>& values) {
    arrow::StringBuilder builder;
    for (const auto& value : values) {
        if (value) {
            UNIT_ASSERT(builder.Append(value->data(), value->size()).ok());
        } else {
            UNIT_ASSERT(builder.AppendNull().ok());
        }
    }
    std::shared_ptr<arrow::Array> array;
    UNIT_ASSERT(builder.Finish(&array).ok());
    return std::make_shared<TTrivialArray>(array);
}

std::shared_ptr<TJsonPathAccessor> GetPath(const TSubColumnsPartialArray& partial, const TStringBuf path) {
    auto parsed = ParseJsonPath(path);
    UNIT_ASSERT_C(parsed.IsSuccess(), parsed.GetErrorMessage());
    auto accessor = partial.GetPathAccessor(parsed.GetResult(), partial.GetRecordsCount());
    UNIT_ASSERT_C(accessor.IsSuccess(), accessor.GetErrorMessage());
    return accessor.DetachResult();
}

void CheckValues(const TSubColumnsPartialArray& partial, const TStringBuf path, const std::initializer_list<std::optional<TString>>& expected) {
    auto it = expected.begin();
    GetPath(partial, path)->VisitValues([&](const std::optional<TStringBuf>& value) {
        UNIT_ASSERT(it != expected.end());
        UNIT_ASSERT_VALUES_EQUAL(value.has_value(), it->has_value());
        if (value) {
            UNIT_ASSERT_VALUES_EQUAL(*value, **it);
        }
        ++it;
    });
    UNIT_ASSERT(it == expected.end());
}

TOthersData BuildOthers() {
    const auto encode = [](const TStringBuf json) {
        auto value = NBinaryJson::SerializeToBinaryJson(json);
        UNIT_ASSERT(std::holds_alternative<NBinaryJson::TBinaryJson>(value));
        return std::get<NBinaryJson::TBinaryJson>(std::move(value));
    };
    const auto a = encode(R"("A")");
    const auto z1 = encode(R"("Z1")");
    const auto z2 = encode(R"("Z2")");
    auto stats = TDictStats::MakeBuilder();
    stats.Add(TString(R"("a")"), 1, a.size(), IChunkedArray::EType::Array, EValueType::BinaryJson);
    stats.Add(TString(R"("z")"), 2, z1.size() + z2.size(), IChunkedArray::EType::Array, EValueType::BinaryJson);
    auto builder = TOthersData::MakeMergedBuilder();
    builder->Add(0, 0, std::string_view(a.data(), a.size()));
    builder->Add(1, 1, std::string_view(z1.data(), z1.size()));
    builder->Add(2, 1, std::string_view(z2.data(), z2.size()));
    return builder->Finish(TOthersData::TFinishContext(stats.Finish()));
}

TColumnFilter DropFirstRow() {
    auto filter = TColumnFilter::BuildAllowFilter();
    filter.Add(false, 1);
    filter.Add(true, 2);
    return filter;
}

std::shared_ptr<TSubColumnsPartialArray> AsPartial(std::shared_ptr<IChunkedArray> array) {
    auto partial = std::dynamic_pointer_cast<TSubColumnsPartialArray>(array);
    UNIT_ASSERT(partial);
    return partial;
}

}

Y_UNIT_TEST_SUITE(TSubColumnsV2PartialArray) {
    Y_UNIT_TEST(HeadersKeepPayloadUnloadedAndExposeActualValueType) {
        TPartialFixture fixture;
        fixture.AddKey(R"("s")", EValueType::String, 2);
        fixture.AddKey(R"("s"."child")", EValueType::String, 0);
        auto partial = fixture.Build();
        UNIT_ASSERT(partial->IsSubColumnsV2());
        UNIT_ASSERT(!partial->GetColumnPayloadHeader(0));
        UNIT_ASSERT(!partial->GetOthersPayloadHeader());
        UNIT_ASSERT(partial->NeedFetch(R"("s")"));
        UNIT_ASSERT(!partial->HasSubColumnData(R"("s")"));
        UNIT_ASSERT(partial->GetPathAccessor(ParseJsonPath("$.s").DetachResult(), fixture.Rows).IsFail());
        CheckValues(*partial, "$.missing", { std::nullopt, std::nullopt, std::nullopt });

        UNIT_ASSERT(partial->InitColumnHeader(0, TStringBuf(fixture.KeyHeaders[0].data(), 3)).IsFail());
        UNIT_ASSERT(!partial->GetColumnPayloadHeader(0));
        UNIT_ASSERT(partial->InitColumnHeader(0, fixture.KeyHeaders[0]).IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(partial->GetColumnPayloadHeader(0)->GetProto().GetValueType(), static_cast<ui32>(EValueType::String));
        UNIT_ASSERT(partial->NeedFetch(R"("s")"));
        UNIT_ASSERT(partial->GetPathAccessor(ParseJsonPath("$.s").DetachResult(), fixture.Rows).IsFail());
        const auto values = Strings({ "alpha", std::nullopt, "" });
        partial->AddColumn(0, values);
        UNIT_ASSERT(!partial->NeedFetch(R"("s")"));
        UNIT_ASSERT(partial->HasSubColumnData(R"("s")"));
        UNIT_ASSERT(GetPath(*partial, "$.s")->GetValueType() == EValueType::String);
        UNIT_ASSERT(GetPath(*partial, "$.s")->GetNativeStringArray() == values);
        CheckValues(*partial, "$.s", { "alpha", std::nullopt, "" });

        UNIT_ASSERT(partial->NeedFetch(R"("s"."child")"));
        UNIT_ASSERT(partial->InitColumnHeader(1, fixture.KeyHeaders[1]).IsSuccess());
        const auto match = partial->ResolveV2Path(ParseJsonPath("$.s.child").DetachResult());
        UNIT_ASSERT(match && match->Address.IsColumn);
        UNIT_ASSERT_VALUES_EQUAL(match->Address.Index, 0);
        UNIT_ASSERT(!partial->NeedFetch(R"("s"."child")"));
        CheckValues(*partial, "$.s.child", { std::nullopt, std::nullopt, std::nullopt });
    }

    Y_UNIT_TEST(LoadedAncestorIsUsableWhileMoreSpecificPathIsPending) {
        TPartialFixture fixture;
        fixture.Rows = 1;
        fixture.AddKey(R"("a")", EValueType::BinaryJson, 1);
        fixture.AddKey(R"("a"."b")", EValueType::String, 1);
        auto partial = fixture.Build();
        UNIT_ASSERT(partial->InitColumnHeader(0, fixture.KeyHeaders[0]).IsSuccess());
        partial->AddColumn(0, NTesting::CreateTrivialArrayAccessor(R"({"b":{"c":"value"}})"));
        UNIT_ASSERT(partial->NeedFetch(R"("a"."b"."c")"));
        CheckValues(*partial, "$.a.b.c", { "value" });
        UNIT_ASSERT(partial->InitColumnHeader(1, fixture.KeyHeaders[1]).IsSuccess());
        CheckValues(*partial, "$.a.b.c", { "value" });
        partial->AddColumn(1, Strings({ "leaf" }));
        UNIT_ASSERT(!partial->NeedFetch(R"("a"."b"."c")"));
        CheckValues(*partial, "$.a.b", { "leaf" });
        CheckValues(*partial, "$.a.b.c", { std::nullopt });
        UNIT_ASSERT(!GetPath(*partial, "$.a.b.c")->GetNativeStringArray());
    }

    Y_UNIT_TEST(OthersUseNormalizedNamesAfterFilterAndSlice) {
        TPartialFixture fixture;
        fixture.AddOthers({ { R"("z")", 2 }, { R"("a")", 1 } });
        auto partial = fixture.Build();
        UNIT_ASSERT(partial->NeedFetch(R"("z")"));
        UNIT_ASSERT(partial->InitOthersHeader(fixture.OthersHeader).IsSuccess());
        UNIT_ASSERT(partial->NeedFetch(R"("z")"));
        partial->AddOthers(BuildOthers());
        UNIT_ASSERT(partial->HasOthers());
        CheckValues(*partial, "$.a", { "A", std::nullopt, std::nullopt });
        CheckValues(*partial, "$.z", { std::nullopt, "Z1", "Z2" });

        const auto filtered = AsPartial(DropFirstRow().Apply(partial));
        UNIT_ASSERT(filtered->IsSubColumnsV2());
        UNIT_ASSERT(&filtered->GetReadLayout() == &partial->GetReadLayout());
        UNIT_ASSERT_VALUES_EQUAL(filtered->GetOthersPayloadHeader()->GetProto().GetRecordsCount(), 3);
        UNIT_ASSERT_VALUES_EQUAL(filtered->GetOthersPayloadHeader()->GetProto().GetPathStats(0).GetRecordsCount(), 2);
        UNIT_ASSERT(!filtered->NeedFetch(R"("a")"));
        UNIT_ASSERT(!filtered->ResolveV2Path(ParseJsonPath("$.a").DetachResult()));
        CheckValues(*filtered, "$.a", { std::nullopt, std::nullopt });
        CheckValues(*filtered, "$.z", { "Z1", "Z2" });
        const auto sliced = AsPartial(partial->ISlice(0, 1));
        UNIT_ASSERT(!sliced->NeedFetch(R"("z")"));
        UNIT_ASSERT(!sliced->ResolveV2Path(ParseJsonPath("$.z").DetachResult()));
        CheckValues(*sliced, "$.a", { "A" });
        CheckValues(*sliced, "$.z", { std::nullopt });
    }

    Y_UNIT_TEST(LateHeadersUseOriginalRowsAfterFiltering) {
        TPartialFixture fixture;
        fixture.AddKey(R"("first")", EValueType::String, 1);
        fixture.AddKey(R"("late")", EValueType::String, 3);
        auto partial = fixture.Build();
        UNIT_ASSERT(partial->InitColumnHeader(0, fixture.KeyHeaders[0]).IsSuccess());
        partial->AddColumn(0, Strings({ "discarded", std::nullopt, std::nullopt }));
        auto filtered = AsPartial(DropFirstRow().Apply(partial));
        UNIT_ASSERT_VALUES_EQUAL(filtered->GetRecordsCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(filtered->GetColumnPayloadHeader(0)->GetProto().GetRecordsCount(), 1);
        UNIT_ASSERT(!filtered->ResolveV2Path(ParseJsonPath("$.first").DetachResult()));
        UNIT_ASSERT(!filtered->NeedFetch(R"("first")"));
        CheckValues(*filtered, "$.first", { std::nullopt, std::nullopt });
        UNIT_ASSERT(filtered->InitColumnHeader(1, fixture.KeyHeaders[1]).IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(filtered->GetColumnPayloadHeader(1)->GetProto().GetRecordsCount(), 3);
        UNIT_ASSERT(!partial->GetColumnPayloadHeader(1));
        filtered->AddColumn(1, Strings({ "b", "c" }));
        CheckValues(*filtered, "$.late", { "b", "c" });
        const auto sliced = AsPartial(filtered->ISlice(1, 1));
        UNIT_ASSERT_VALUES_EQUAL(sliced->GetColumnPayloadHeader(0)->GetProto().GetRecordsCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sliced->GetColumnPayloadHeader(1)->GetProto().GetRecordsCount(), 3);
        CheckValues(*sliced, "$.first", { std::nullopt });
        CheckValues(*sliced, "$.late", { "c" });
    }

    Y_UNIT_TEST(LegacyOthersUseFilteredLocalKeys) {
        auto others = BuildOthers();
        TSubColumnsHeader header(TDictStats::BuildEmpty(), TDictStats(others.GetStats()), {}, 0);
        auto partial = std::make_shared<TSubColumnsPartialArray>(
            header, TPartialColumnsData(), std::optional<TOthersData>(std::move(others)), arrow::binary(), 3, TSettings());
        const auto filtered = AsPartial(DropFirstRow().Apply(partial));
        UNIT_ASSERT(!filtered->IsSubColumnsV2());
        CheckValues(*filtered, "$.a", { std::nullopt, std::nullopt });
        CheckValues(*filtered, "$.z", { "Z1", "Z2" });
    }

    Y_UNIT_TEST(LegacyDroppedOthersPathFetchesUnloadedAncestor) {
        const auto source = NTesting::BuildArrayWithStoredPaths({}, R"("a"."b")", R"("discarded")");
        TSubColumnsHeader header(
            NTesting::BuildStats({ { R"("a")", EValueType::BinaryJson } }), TDictStats(source->GetOthersData().GetStats()), {}, 0);
        auto partial = std::make_shared<TSubColumnsPartialArray>(
            header, TPartialColumnsData(), std::optional<TOthersData>(source->GetOthersData()), arrow::binary(), 2, TSettings());
        UNIT_ASSERT(partial->HasSubColumnData(R"("a"."b")"));
        const auto sliced = AsPartial(partial->ISlice(1, 1));
        UNIT_ASSERT(!sliced->HasSubColumnData(R"("a"."b")"));
        auto resolved = sliced->ResolveLegacyPath(ParseJsonPath("$.a.b").DetachResult());
        UNIT_ASSERT(resolved.IsSuccess());
        UNIT_ASSERT(resolved.GetResult() && resolved.GetResult()->IsColumn);
        UNIT_ASSERT_VALUES_EQUAL(resolved.GetResult()->Path.ColumnIndex, 0);
        UNIT_ASSERT_VALUES_EQUAL(resolved.GetResult()->Path.RemainingPath, "strict $.b");
        sliced->AddColumn(0, NTesting::CreateTrivialArrayAccessor(R"({"b":"value"})"));
        UNIT_ASSERT(sliced->HasSubColumnData(R"("a"."b")"));
        CheckValues(*sliced, "$.a.b", { "value" });
    }
}

}
