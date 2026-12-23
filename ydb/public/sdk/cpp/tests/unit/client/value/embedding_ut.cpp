#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/value/embedding.h>

#include <library/cpp/testing/gtest/gtest.h>

#include <util/generic/vector.h>

#include <array>
#include <bit>
#include <cstdint>
#include <limits>
#include <string>
#include <vector>

namespace NYdb {

TEST(Embedding, Float32) {
    const TVector<float> values = {1.0f, -2.0f, 0.5f};
    const auto value = NValueHelpers::Embedding(values);
    TValueParser parser(value);

    EXPECT_EQ(parser.GetPrimitiveType(), EPrimitiveType::Bytes);
    EXPECT_EQ(parser.GetBytes(), std::string("\x00\x00\x80\x3f\x00\x00\x00\xc0\x00\x00\x00\x3f\x01", 13));
}

TEST(Embedding, IntegersAreConvertedToFloat32) {
    const std::array<std::int64_t, 2> values = {-2, 16777217};
    const auto value = NValueHelpers::Embedding(values);
    TValueParser parser(value);

    EXPECT_EQ(parser.GetBytes(), std::string("\x00\x00\x00\xc0\x00\x00\x80\x4b\x01", 9));
}

TEST(Embedding, UnsignedIntegersAreConvertedToFloat32) {
    const std::array<std::uint16_t, 1> values = {2};
    const auto value = NValueHelpers::Embedding(values);
    TValueParser parser(value);

    EXPECT_EQ(parser.GetBytes(), std::string("\x00\x00\x00\x40\x01", 5));
}

TEST(Embedding, Float64IsConvertedToFloat32) {
    const std::vector<double> values = {1.00000001};
    const auto value = NValueHelpers::Embedding(values);
    TValueParser parser(value);

    EXPECT_EQ(parser.GetBytes(), std::string("\x00\x00\x80\x3f\x01", 5));
}

TEST(Embedding, EmptyHasFormatByte) {
    const auto value = NValueHelpers::Embedding(std::vector<float>{});
    TValueParser parser(value);

    EXPECT_EQ(parser.GetPrimitiveType(), EPrimitiveType::Bytes);
    EXPECT_EQ(parser.GetBytes(), std::string("\x01", 1));
}

TEST(Embedding, Float8E4M3) {
    const std::array values = {
        1.0625f, 1.06251f, 1.1875f, -2.0f, -0.0f, 0x1p-9f,
        100000.0f, -std::numeric_limits<float>::infinity(), std::bit_cast<float>(std::uint32_t{0xffc00000}),
    };
    const auto value = NValueHelpers::EmbeddingFloat8E4M3(values);
    TValueParser parser(value);

    EXPECT_EQ(parser.GetPrimitiveType(), EPrimitiveType::Bytes);
    EXPECT_EQ(parser.GetBytes(), std::string("\x38\x39\x3a\xc0\x80\x01\x7e\xfe\xff\x06", 10));
}

TEST(Embedding, Float8E5M2) {
    const std::vector<double> values = {
        1.125, 1.12501, 1.375, -2.0, -0.0, 0x1p-16,
        -100000.0, std::numeric_limits<double>::infinity(), std::bit_cast<double>(std::uint64_t{0x7ff8000000000000}),
    };
    const auto value = NValueHelpers::EmbeddingFloat8E5M2(values);
    TValueParser parser(value);

    EXPECT_EQ(parser.GetPrimitiveType(), EPrimitiveType::Bytes);
    EXPECT_EQ(parser.GetBytes(), std::string("\x3c\x3d\x3e\xc0\x80\x01\xfb\x7b\x7e\x07", 10));
}

TEST(Embedding, Float8EmptyHasFormatByte) {
    const std::array<float, 0> values = {};
    const auto e4m3 = NValueHelpers::EmbeddingFloat8E4M3(values);
    const auto e5m2 = NValueHelpers::EmbeddingFloat8E5M2(values);

    EXPECT_EQ(TValueParser(e4m3).GetBytes(), std::string("\x06", 1));
    EXPECT_EQ(TValueParser(e5m2).GetBytes(), std::string("\x07", 1));
}

} // namespace NYdb
