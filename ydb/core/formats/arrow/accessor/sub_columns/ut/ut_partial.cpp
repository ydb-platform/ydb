#include <ydb/core/formats/arrow/accessor/plain/accessor.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/partial.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/ut_common/ut_helpers.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/array/builder_binary.h>
#include <library/cpp/testing/unittest/registar.h>
#include <yql/essentials/types/binary_json/write.h>

namespace NKikimr::NArrow::NAccessor::NSubColumns {
namespace {

std::shared_ptr<TSubColumnsPartialArray> BuildPartial(
    const std::initializer_list<std::pair<TStringBuf, EValueType>>& columns, const ui32 rows = 3) {
    TSubColumnsHeader header(NTesting::BuildStats(columns), TDictStats::BuildEmpty(), {}, 0);
    return std::make_shared<TSubColumnsPartialArray>(std::move(header), rows, arrow::binary(), TSettings());
}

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

Y_UNIT_TEST_SUITE(TSubColumnsPartialPaths) {
    Y_UNIT_TEST(KnownPathsRemainUnloadedUntilTheirBodiesArrive) {
        auto partial = BuildPartial({ { R"("s")", EValueType::String } });
        UNIT_ASSERT(partial->NeedFetch(R"("s")"));
        UNIT_ASSERT(!partial->HasSubColumnData(R"("s")"));
        UNIT_ASSERT(partial->GetPathAccessor(ParseJsonPath("$.s").DetachResult(), 3).IsFail());
        CheckValues(*partial, "$.missing", { std::nullopt, std::nullopt, std::nullopt });
        const auto values = Strings({ "alpha", std::nullopt, "" });
        partial->AddColumn(0, values);
        UNIT_ASSERT(!partial->NeedFetch(R"("s")"));
        UNIT_ASSERT(partial->HasSubColumnData(R"("s")"));
        UNIT_ASSERT(GetPath(*partial, "$.s")->GetValueType() == EValueType::String);
        UNIT_ASSERT(GetPath(*partial, "$.s")->GetNativeStringArray() == values);
        CheckValues(*partial, "$.s", { "alpha", std::nullopt, "" });
        CheckValues(*partial, "$.s.child", { std::nullopt, std::nullopt, std::nullopt });
    }

    Y_UNIT_TEST(LoadedAncestorIsUsableWhileMoreSpecificPathIsPending) {
        auto partial = BuildPartial({ { R"("a")", EValueType::BinaryJson }, { R"("a"."b")", EValueType::String } }, 1);
        partial->AddColumn(0, NTesting::CreateTrivialArrayAccessor(R"({"b":{"c":"value"}})"));
        UNIT_ASSERT(partial->NeedFetch(R"("a"."b"."c")"));
        CheckValues(*partial, "$.a.b.c", { "value" });
        partial->AddColumn(1, Strings({ "leaf" }));
        UNIT_ASSERT(!partial->NeedFetch(R"("a"."b"."c")"));
        CheckValues(*partial, "$.a.b", { "leaf" });
        CheckValues(*partial, "$.a.b.c", { std::nullopt });
        UNIT_ASSERT(!GetPath(*partial, "$.a.b.c")->GetNativeStringArray());
    }

    Y_UNIT_TEST(OthersUseFilteredLocalKeys) {
        auto others = BuildOthers();
        TSubColumnsHeader header(TDictStats::BuildEmpty(), TDictStats(others.GetStats()), {}, 0);
        auto partial = std::make_shared<TSubColumnsPartialArray>(
            header, TPartialColumnsData(), std::optional<TOthersData>(std::move(others)), arrow::binary(), 3, TSettings());
        CheckValues(*partial, "$.a", { "A", std::nullopt, std::nullopt });
        CheckValues(*partial, "$.z", { std::nullopt, "Z1", "Z2" });
        const auto filtered = AsPartial(DropFirstRow().Apply(partial));
        UNIT_ASSERT(!filtered->NeedFetch(R"("a")"));
        CheckValues(*filtered, "$.a", { std::nullopt, std::nullopt });
        CheckValues(*filtered, "$.z", { "Z1", "Z2" });
        const auto sliced = AsPartial(partial->ISlice(0, 1));
        UNIT_ASSERT(!sliced->NeedFetch(R"("z")"));
        CheckValues(*sliced, "$.a", { "A" });
        CheckValues(*sliced, "$.z", { std::nullopt });
    }

    Y_UNIT_TEST(FilteredEmptyColumnResolvesUnloadedAncestor) {
        auto partial = BuildPartial({ { R"("a")", EValueType::BinaryJson }, { R"("a"."b")", EValueType::String } });
        partial->AddColumn(1, Strings({ "discarded", std::nullopt, std::nullopt }));
        const auto filtered = AsPartial(DropFirstRow().Apply(partial));
        UNIT_ASSERT(filtered->NeedFetch(R"("a"."b")"));
        auto path = filtered->ResolvePath(ParseJsonPath("$.a.b").DetachResult());
        UNIT_ASSERT(path.IsSuccess() && path.GetResult() && path.GetResult()->IsColumn);
        UNIT_ASSERT_VALUES_EQUAL(path.GetResult()->Path.ColumnIndex, 0);
        UNIT_ASSERT_VALUES_EQUAL(path.GetResult()->Path.RemainingPath, "strict $.b");
        auto builder = TTrivialArray::TPlainBuilder<arrow::BinaryType>();
        auto value = NBinaryJson::SerializeToBinaryJson(R"({"b":"value"})");
        const auto& binary = std::get<NBinaryJson::TBinaryJson>(value);
        builder.AddRecord(1, std::string_view(binary.data(), binary.size()));
        filtered->AddColumn(0, builder.Finish(2));
        CheckValues(*filtered, "$.a.b", { std::nullopt, "value" });
        CheckValues(*AsPartial(filtered->ISlice(1, 1)), "$.a.b", { "value" });
        CheckValues(*partial, "$.a.b", { "discarded", std::nullopt, std::nullopt });
    }

    Y_UNIT_TEST(DroppedOthersPathFetchesUnloadedAncestor) {
        const auto source = NTesting::BuildArrayWithStoredPaths({}, R"("a"."b")", R"("discarded")");
        TSubColumnsHeader header(
            NTesting::BuildStats({ { R"("a")", EValueType::BinaryJson } }), TDictStats(source->GetOthersData().GetStats()), {}, 0);
        auto partial = std::make_shared<TSubColumnsPartialArray>(
            header, TPartialColumnsData(), std::optional<TOthersData>(source->GetOthersData()), arrow::binary(), 2, TSettings());
        UNIT_ASSERT(partial->HasSubColumnData(R"("a"."b")"));
        const auto sliced = AsPartial(partial->ISlice(1, 1));
        UNIT_ASSERT(!sliced->HasSubColumnData(R"("a"."b")"));
        auto resolved = sliced->ResolvePath(ParseJsonPath("$.a.b").DetachResult());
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
