#include <yql/essentials/parser/pg_catalog/catalog.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NYql::NPg {

Y_UNIT_TEST_SUITE(TPgCategoryProviderTest) {
    Y_UNIT_TEST(ScalarCategories) {
        const auto provider = MakePgCategoryProvider();
        UNIT_ASSERT_VALUES_EQUAL(provider("bool"), 'B');
        UNIT_ASSERT_VALUES_EQUAL(provider("int4"), 'N');
        UNIT_ASSERT_VALUES_EQUAL(provider("text"), 'S');
    }

    Y_UNIT_TEST(ArrayElementCategories) {
        const auto provider = MakePgCategoryProvider();
        UNIT_ASSERT_VALUES_EQUAL(provider("_bool"), 'B');
        UNIT_ASSERT_VALUES_EQUAL(provider("_int4"), 'N');
        UNIT_ASSERT_VALUES_EQUAL(provider("_text"), 'S');
    }

    Y_UNIT_TEST(UnknownTypeFails) {
        const auto provider = MakePgCategoryProvider();
        UNIT_ASSERT_EXCEPTION_CONTAINS(provider(""), yexception, "No such type:");
        UNIT_ASSERT_EXCEPTION_CONTAINS(provider("nonexistent_pg_type"), yexception, "No such type:");
    }
}

} // namespace NYql::NPg
