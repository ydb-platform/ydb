#include <yql/essentials/providers/common/schema/skiff/yql_skiff_schema.h>
#include <yql/essentials/providers/common/codec/type_flags/yql_codec_type_flags.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/string/cast.h>

namespace NYql::NCommon {

Y_UNIT_TEST_SUITE(TSkiffSchemaTest) {
Y_UNIT_TEST(DecimalFlags) {
    const auto type = NYT::TNode().Add("DataType").Add("Decimal").Add("9").Add("2");
    UNIT_ASSERT_EQUAL(ParseSkiffTypeFromYson(type, NTCF_NONE), NYT::TNode()("wire_type", "string32"));
    UNIT_ASSERT_EQUAL(ParseSkiffTypeFromYson(type, NTCF_DECIMAL), NYT::TNode()("wire_type", "int32"));
}

Y_UNIT_TEST(PgTypeWithoutCatalog) {
    for (const auto& [name, wireType] : TVector<std::pair<TString, TString>>{
             {"bool", "boolean"}, {"int4", "int64"}, {"float8", "double"}, {"custom", "string32"}}) {
        const auto type = NYT::TNode().Add("PgType").Add(name);
        const auto expected = NYT::TNode()("wire_type", "variant8")("children", NYT::TNode()
                                                                                    .Add(NYT::TNode()("wire_type", "nothing"))
                                                                                    .Add(NYT::TNode()("wire_type", wireType)));
        UNIT_ASSERT_EQUAL(ParseSkiffTypeFromYson(type, NTCF_NONE), expected);
        UNIT_ASSERT_EQUAL(ParseSkiffTypeFromYson(type, NTCF_ALL), expected);
    }
}

Y_UNIT_TEST(NativeFlagsSerialization) {
    UNIT_ASSERT_VALUES_EQUAL(ToString(NTCF_NONE), "none");
    UNIT_ASSERT_VALUES_EQUAL(ToString(NTCF_DECIMAL), "decimal");
    UNIT_ASSERT_EQUAL(FromString<ENativeTypeCompatFlags>("all"), NTCF_ALL);
    UNIT_ASSERT_EQUAL(FromString<ENativeTypeCompatFlags>("production"), NTCF_PRODUCTION);
}
} // Y_UNIT_TEST_SUITE(TSkiffSchemaTest)

} // namespace NYql::NCommon
