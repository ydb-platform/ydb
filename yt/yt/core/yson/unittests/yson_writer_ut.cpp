#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/yson/parser.h>
#include <yt/yt/core/yson/stream.h>

#include <yt/yt/core/ytree/ephemeral_node_factory.h>
#include <yt/yt/core/ytree/tree_builder.h>

#include <util/stream/mem.h>

namespace NYT::NYson {
namespace {

////////////////////////////////////////////////////////////////////////////////

TEST(TYsonTreeBuilderTest, MaxListSize)
{
    std::string input =
        "\"a1\" = {\n"
        "    \"key\" = 42;\n"
        "};\n";

    auto builder = NYTree::CreateBuilderFromFactory(NYTree::GetEphemeralNodeFactory(), /*treeSizeLimit*/ 0);
    builder->BeginTree();
    TMemoryInput stream(input);
    EXPECT_THROW(ParseYson(TYsonInput(&stream), builder.get()), std::exception);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NYson
