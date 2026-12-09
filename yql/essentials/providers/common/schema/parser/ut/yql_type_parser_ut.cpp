#include <yql/essentials/providers/common/schema/parser/yql_type_parser.h>

#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/yson/node/node_builder.h>

namespace NYql::NCommon {
namespace {

struct TTestType {
    TStringBuf Name;
    const TTestType* Item = nullptr;

    const TTestType* GetItemType() const {
        return Item;
    }
};

class TTestTypeSaver: public TYqlTypeYsonSaverImpl<TTestTypeSaver> {
public:
    using TYqlTypeYsonSaverImpl::TYqlTypeYsonSaverImpl;

    void Save(const TTestType* type) {
        if (type->Item) {
            SaveListType(*type);
        } else {
            SavePgType(type->Name);
        }
    }
};

NYT::TNode SaveType(const TTestType& type, bool extendedForm, TPgCategoryProvider provider) {
    NYT::TNode result;
    NYT::TNodeBuilder writer(&result);
    TTestTypeSaver saver(writer, extendedForm, std::move(provider));
    saver.Save(&type);
    return result;
}

} // namespace

Y_UNIT_TEST_SUITE(TPgCategoryProviderTest) {
Y_UNIT_TEST(ExtendedFormUsesProvider) {
    size_t calls = 0;
    const auto result = SaveType({.Name = "custom"}, /*extendedForm=*/true, [&](TStringBuf name) {
        UNIT_ASSERT_VALUES_EQUAL(name, "custom");
        ++calls;
        return 'X';
    });
    UNIT_ASSERT_VALUES_EQUAL(calls, 1);
    UNIT_ASSERT_EQUAL(result, NYT::TNode().Add("PgType").Add("custom").Add("X"));
}

Y_UNIT_TEST(CompactFormDoesNotCallProvider) {
    size_t calls = 0;
    const auto result = SaveType({.Name = "custom"}, /*extendedForm=*/false, [&](TStringBuf) {
        ++calls;
        return 'X';
    });
    UNIT_ASSERT_VALUES_EQUAL(calls, 0);
    UNIT_ASSERT_EQUAL(result, NYT::TNode().Add("PgType").Add("custom"));
}

Y_UNIT_TEST(EmptyProviderOmitsCategory) {
    for (const bool extendedForm : {false, true}) {
        UNIT_ASSERT_EQUAL(SaveType({.Name = "custom"}, extendedForm, {}),
                          NYT::TNode().Add("PgType").Add("custom"));
    }
}

Y_UNIT_TEST(NestedTypesUseProvider) {
    const TTestType pgType{.Name = "custom"};
    const TTestType listType{.Name = {}, .Item = &pgType};
    size_t calls = 0;
    const auto result = SaveType({.Name = {}, .Item = &listType}, /*extendedForm=*/true, [&](TStringBuf name) {
        UNIT_ASSERT_VALUES_EQUAL(name, "custom");
        ++calls;
        return 'X';
    });
    UNIT_ASSERT_VALUES_EQUAL(calls, 1);
    UNIT_ASSERT_EQUAL(result, NYT::TNode().Add("ListType").Add(NYT::TNode().Add("ListType").Add(NYT::TNode().Add("PgType").Add("custom").Add("X"))));
}
} // Y_UNIT_TEST_SUITE(TPgCategoryProviderTest)

} // namespace NYql::NCommon
