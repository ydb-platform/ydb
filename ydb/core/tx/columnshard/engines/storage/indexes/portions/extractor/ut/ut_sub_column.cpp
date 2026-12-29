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

    // Subscripts are arbitrary expressions, some of them crash without a value builder.
    Y_UNIT_TEST(DoesNotEvaluateArraySubscripts) {
        for (const TString name : { R"("a"["0".double()])", R"("a"[0])" }) {
            TSubColumnDataExtractor extractor;
            NJson::TJsonValue config(NJson::JSON_MAP);
            config.InsertValue("sub_column_name", name);
            UNIT_ASSERT(extractor.DeserializeFromJson(config).IsSuccess());

            const auto array =
                NArrow::NAccessor::NSubColumns::NTesting::BuildArrayWithStoredPaths({ { R"("a")", R"(["x"])" } }, R"("c")", R"("others")");
            extractor.VisitAll(array, {}, [](const NArrow::NAccessor::TJsonValueView&, ui64) {
                UNIT_FAIL("array elements are not indexed");
            });
            UNIT_ASSERT(extractor.GetIndexHitsCount(array).empty());

            const auto path = NArrow::NAccessor::NSubColumns::TCanonicalSubColumnName::Parse("$." + name);
            UNIT_ASSERT_VALUES_EQUAL(path.GetValue(), name);
            UNIT_ASSERT(!extractor.CheckForIndex(NRequest::TOriginalDataAddress(1, path), nullptr));
        }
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
