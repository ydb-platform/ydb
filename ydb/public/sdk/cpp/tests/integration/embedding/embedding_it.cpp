#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/value/embedding.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/params/params.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/query/client.h>

#include <library/cpp/testing/gtest/gtest.h>

#include <array>
#include <cstdint>
#include <cstdlib>
#include <format>
#include <string>
#include <string_view>
#include <vector>

namespace NYdb {
namespace {

void CheckEmbedding(NQuery::TQueryClient& client, const std::string& type,
    const TValue& values, const TValue& embedding, std::string_view format = "Float") {
    SCOPED_TRACE(std::format("{} as {}Vector", type, format));

    const auto query = std::format(R"(
        DECLARE $values AS List<{0}>;
        DECLARE $embedding AS Bytes;
        SELECT $embedding = Untag(Knn::ToBinaryString{1}(
            ListMap($values, ($value) -> (CAST($value AS Float)))
        ), "{1}Vector");
    )", type, format);
    const auto params = TParamsBuilder()
        .AddParam("$values", values)
        .AddParam("$embedding", embedding)
        .Build();

    auto result = client.ExecuteQuery(query, NQuery::TTxControl::NoTx(), params).ExtractValueSync();
    ASSERT_TRUE(result.IsSuccess()) << result.GetIssues().ToString();
    auto parser = result.GetResultSetParser(0);
    ASSERT_TRUE(parser.TryNextRow());
    EXPECT_TRUE(parser.ColumnParser(0).GetBool());
}

} // namespace

TEST(Embedding, MatchesKnnSerialization) {
    TDriver driver(TDriverConfig()
        .SetEndpoint(std::getenv("YDB_ENDPOINT"))
        .SetDatabase(std::getenv("YDB_DATABASE")));
    NQuery::TQueryClient client(driver);

    CheckEmbedding(client, "Float",
        TValueBuilder().EmptyList(TTypeBuilder().Primitive(EPrimitiveType::Float).Build()).Build(),
        NValueHelpers::Embedding(std::vector<float>{}));
    CheckEmbedding(client, "Int64",
        TValueBuilder().BeginList().AddListItem().Int64(-2).AddListItem().Int64(16777217).EndList().Build(),
        NValueHelpers::Embedding(std::array<std::int64_t, 2>{-2, 16777217}));
    CheckEmbedding(client, "Uint16",
        TValueBuilder().BeginList().AddListItem().Uint16(2).EndList().Build(),
        NValueHelpers::Embedding(std::array<std::uint16_t, 1>{2}));
    CheckEmbedding(client, "Float",
        TValueBuilder().BeginList().AddListItem().Float(-2.5f).AddListItem().Float(1.25f).EndList().Build(),
        NValueHelpers::Embedding(std::vector<float>{-2.5f, 1.25f}));
    CheckEmbedding(client, "Double",
        TValueBuilder().BeginList().AddListItem().Double(-2.5).AddListItem().Double(1.00000001).EndList().Build(),
        NValueHelpers::Embedding(std::vector<double>{-2.5, 1.00000001}));
}

TEST(Embedding, MatchesKnnFloat8Serialization) {
    const char* version = std::getenv("YDB_VERSION");
    if (version && std::string_view(version) < "26.4") {
        GTEST_SKIP() << "YDB " << version << " does not support FP8 KNN functions";
    }

    TDriver driver(TDriverConfig()
        .SetEndpoint(std::getenv("YDB_ENDPOINT"))
        .SetDatabase(std::getenv("YDB_DATABASE")));
    NQuery::TQueryClient client(driver);

    const std::array fp8Values = {1.0625f, 1.12501f, -2.0f, 0x1p-9f, 0x1p-16f, 100000.0f};
    TValueBuilder listBuilder;
    listBuilder.BeginList();
    for (const float value : fp8Values) {
        listBuilder.AddListItem().Float(value);
    }
    const auto list = listBuilder.EndList().Build();
    CheckEmbedding(client, "Float", list, NValueHelpers::EmbeddingFloat8E4M3(fp8Values), "Float8E4M3");
    CheckEmbedding(client, "Float", list, NValueHelpers::EmbeddingFloat8E5M2(fp8Values), "Float8E5M2");
}

} // namespace NYdb
