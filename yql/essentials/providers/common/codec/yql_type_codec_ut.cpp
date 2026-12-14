#include "yql_codec.h"

#include <yql/essentials/providers/common/schema/mkql/yql_mkql_schema.h>

#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/yson/node/node_io.h>

#include <util/stream/str.h>

namespace NYql::NCommon {
namespace {

void CheckTypeRoundTrip(TStringBuf schema) {
    NKikimr::NMiniKQL::TScopedAlloc allocator(__LOCATION__);
    NKikimr::NMiniKQL::TTypeEnvironment environment(allocator);
    TCodecContext context(environment);
    TStringStream errors;
    const auto node = NYT::NodeFromYsonString(schema);
    auto* fromString = ParseTypeFromYson(schema, context.Builder, errors);
    UNIT_ASSERT_C(fromString, schema << ": " << errors.Str());
    UNIT_ASSERT(TypeToYsonNode(fromString) == node);
    auto* fromNode = ParseTypeFromYson(node, context.Builder, errors);
    UNIT_ASSERT_C(fromNode, schema << ": " << errors.Str());
    UNIT_ASSERT(TypeToYsonNode(fromNode) == node);
}

} // namespace

Y_UNIT_TEST_SUITE(TTypeCodec) {
Y_UNIT_TEST(PrimitiveTypesWithoutRegistry) {
    for (const TStringBuf schema : {"[VoidType]", "[NullType]", "[EmptyListType]", "[EmptyDictType]",
                                    "[DataType;String]", R"([DataType;Decimal;"35";"0"])", "[PgType;text]"}) {
        CheckTypeRoundTrip(schema);
    }
}

Y_UNIT_TEST(NestedTypesWithoutRegistry) {
    for (const TStringBuf schema : {"[StructType;[]]", "[TupleType;[]]", "[OptionalType;[NullType]]",
                                    "[ListType;[DataType;String]]", "[DictType;[DataType;String];[VoidType]]",
                                    "[StructType;[[a;[NullType]];[b;[OptionalType;[ListType;[PgType;text]]]]]]",
                                    "[VariantType;[TupleType;[[VoidType];[DataType;Uint64]]]]"}) {
        CheckTypeRoundTrip(schema);
    }
}
} // Y_UNIT_TEST_SUITE(TTypeCodec)

} // namespace NYql::NCommon
