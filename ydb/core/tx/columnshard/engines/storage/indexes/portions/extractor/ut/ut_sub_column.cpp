#include <ydb/core/formats/arrow/accessor/sub_columns/ut_common/ut_helpers.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/portions/extractor/default.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/portions/extractor/sub_column.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NOlap::NIndexes {

Y_UNIT_TEST_SUITE(TSubColumnDataExtractorTests) {
    Y_UNIT_TEST(UsesExactStoredPath) {
        TSubColumnDataExtractor extractor;
        NJson::TJsonValue config(NJson::JSON_MAP);
        config.InsertValue("sub_column_name", R"("a"."b")");
        UNIT_ASSERT(extractor.DeserializeFromJson(config).IsSuccess());

        TString result;
        extractor.VisitAll(NArrow::NAccessor::NSubColumns::NTesting::BuildArrayWithStoredPaths(
                               { { R"("a")", R"("columns")" }, { R"("a"."b"."c")", R"("descendant")" } }, R"("a"."b")", R"("others")"),
            {}, [&result](const NArrow::NAccessor::TJsonValueView& value, ui64) {
                result = value.ToJsonValue().GetString();
            });
        UNIT_ASSERT_VALUES_EQUAL(result, "others");
    }

    // The index has to cover values that a scan extracts from a stored prefix of the indexed path.
    Y_UNIT_TEST(UsesValueNestedInStoredPrefix) {
        TSubColumnDataExtractor extractor;
        NJson::TJsonValue config(NJson::JSON_MAP);
        config.InsertValue("sub_column_name", R"("a"."b")");
        UNIT_ASSERT(extractor.DeserializeFromJson(config).IsSuccess());

        const auto array =
            NArrow::NAccessor::NSubColumns::NTesting::BuildArrayWithStoredPaths({ { R"("a")", R"({"b":"nested"})" } }, R"("c")", R"("others")");
        std::vector<TString> result;
        extractor.VisitAll(array, {}, [&result](const NArrow::NAccessor::TJsonValueView& value, ui64) {
            result.emplace_back(*value.GetScalarOptional());
        });
        UNIT_ASSERT_VALUES_EQUAL(result.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(result.front(), "nested");
        UNIT_ASSERT_VALUES_EQUAL(extractor.GetIndexHitsCount(array).size(), 1);
    }

    Y_UNIT_TEST(SkipsAbsentPath) {
        TSubColumnDataExtractor extractor;
        NJson::TJsonValue config(NJson::JSON_MAP);
        config.InsertValue("sub_column_name", R"("x"."y")");
        UNIT_ASSERT(extractor.DeserializeFromJson(config).IsSuccess());

        const auto array =
            NArrow::NAccessor::NSubColumns::NTesting::BuildArrayWithStoredPaths({ { R"("a")", R"("columns")" } }, R"("c")", R"("others")");
        extractor.VisitAll(array, {}, [](const NArrow::NAccessor::TJsonValueView&, ui64) {
            UNIT_FAIL("there is no such path");
        });
        UNIT_ASSERT(extractor.GetIndexHitsCount(array).empty());
    }
}

Y_UNIT_TEST_SUITE(TDefaultDataExtractorTests) {
    Y_UNIT_TEST(UsesCanonicalSubColumnNameForCategory) {
        const auto name = NArrow::NAccessor::NSubColumns::TCanonicalSubColumnName::Parse(R"($."service.component")");
        const NRequest::TOriginalDataAddress address(1, name);
        TDefaultDataExtractor extractor;
        ui64 hash = 0;

        UNIT_ASSERT(extractor.CheckForIndex(address, &hash));
        const TString expectedName = R"("service.component")";
        UNIT_ASSERT_VALUES_EQUAL(expectedName, name.GetValue());
        UNIT_ASSERT_VALUES_EQUAL(NRequest::TOriginalDataAddress::CalcSubColumnHash(expectedName), hash);
    }

    Y_UNIT_TEST(CoversValuesNestedInStoredObjects) {
        const auto array = NArrow::NAccessor::NSubColumns::NTesting::BuildArrayWithStoredPaths(
            { { R"("a")", R"({"b":"text","c":{"d":12345678912,"e":[1]},"f":true,"g":null})" } }, R"("o")", R"({"p":"others"})");
        TDefaultDataExtractor extractor;
        const auto hitsCount = extractor.GetIndexHitsCount(array);
        THashMap<ui64, TString> values;
        extractor.VisitAll(array, {}, [&](const NArrow::NAccessor::TJsonValueView& value, const ui64 hashBase) {
            if (const auto scalar = value.GetScalarOptional()) {
                UNIT_ASSERT(values.emplace(hashBase, *scalar).second);
                UNIT_ASSERT(hitsCount.contains(hashBase));
            }
        });

        const std::vector<std::pair<TString, TString>> expected = { { R"("a"."b")", "text" }, { R"("a"."c"."d")", "12345678912" },
            { R"("a"."f")", "true" }, { R"("o"."p")", "others" } };
        UNIT_ASSERT_VALUES_EQUAL(values.size(), expected.size());
        for (const auto& [path, value] : expected) {
            UNIT_ASSERT_VALUES_EQUAL_C(values[NRequest::TOriginalDataAddress::CalcSubColumnHash(path)], value, path);
        }
    }

    Y_UNIT_TEST(IsNotUsedForArrayElements) {
        TDefaultDataExtractor extractor;
        const auto isIndexed = [&](const TStringBuf path) {
            return extractor.CheckForIndex(
                NRequest::TOriginalDataAddress(1, NArrow::NAccessor::NSubColumns::TCanonicalSubColumnName::Parse(path)), nullptr);
        };
        UNIT_ASSERT(isIndexed("$.a.b"));
        UNIT_ASSERT(isIndexed(R"($."a[0]".b)"));
        UNIT_ASSERT(!isIndexed("$.a[0]"));
        UNIT_ASSERT(!isIndexed("$.a[0].b"));
    }
}

}   // namespace NKikimr::NOlap::NIndexes
