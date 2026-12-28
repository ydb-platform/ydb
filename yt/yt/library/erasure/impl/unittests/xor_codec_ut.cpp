#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/library/erasure/impl/codec.h>

#include <library/cpp/yt/string/enum.h>

#include <util/generic/size_literals.h>

#include <algorithm>
#include <array>
#include <string>
#include <tuple>

namespace NYT::NErasure {
namespace {

////////////////////////////////////////////////////////////////////////////////

class TXorCodecTest
    : public ::testing::TestWithParam<std::tuple<ECodec, int, int>>
{ };

TEST_P(TXorCodecTest, RepairAllErasurePatterns)
{
    const auto& [codecId, dataPartCount, parityPartCount] = GetParam();
    const auto* codec = GetCodecOrThrow(codecId);
    EXPECT_EQ(codec->GetId(), codecId);
    EXPECT_EQ(GetEffectiveCodecId(codecId), codecId);

    const auto& supportedIds = GetSupportedCodecIds();
    EXPECT_NE(std::find(supportedIds.begin(), supportedIds.end(), codecId), supportedIds.end());

    const auto& params = codec->GetParams();
    EXPECT_EQ(params.DataPartCount, dataPartCount);
    EXPECT_EQ(params.ParityPartCount, parityPartCount);
    EXPECT_EQ(params.TotalPartCount, dataPartCount + parityPartCount);
    EXPECT_EQ(params.GuaranteedRepairablePartCount, parityPartCount);
    EXPECT_EQ(params.WordSize, 1);
    EXPECT_TRUE(params.Bytewise);

    constexpr int LargeBlockSize = 64_KB;
    for (int size : {0, 1, 7, 8, 9, 31, 32, 33, 63, 64, 65, 257, LargeBlockSize + 1}) {
        SCOPED_TRACE(size);

        std::vector<TSharedRef> data;
        for (int part = 0; part < dataPartCount; ++part) {
            auto buffer = TSharedMutableRef::Allocate(size + 1);
            for (int byte = 0; byte < size; ++byte) {
                buffer.Begin()[byte + 1] = static_cast<char>((part + 1) * 29 + byte * 13 + (byte >> 3));
            }
            data.push_back(buffer.Slice(1, size + 1));
        }

        auto parity = codec->Encode(data);
        ASSERT_EQ(std::ssize(parity), parityPartCount);
        auto parts = data;
        parts.insert(parts.end(), parity.begin(), parity.end());

        for (ui32 mask = 0; mask < (1U << params.TotalPartCount); ++mask) {
            SCOPED_TRACE(mask);

            TPartIndexList erasedIndices;
            TPartIndexSet erasedSet;
            for (int part = 0; part < params.TotalPartCount; ++part) {
                if (mask & (1U << part)) {
                    erasedIndices.push_back(part);
                    erasedSet.set(part);
                }
            }

            bool repairable = std::ssize(erasedIndices) <= parityPartCount;
            EXPECT_EQ(codec->CanRepair(erasedIndices), repairable);
            EXPECT_EQ(codec->CanRepair(erasedSet), repairable);
            auto repairIndices = codec->GetRepairIndices(erasedIndices);
            ASSERT_EQ(repairIndices.has_value(), repairable);
            if (!repairable) {
                continue;
            }

            std::vector<TSharedRef> repairParts;
            for (int index : *repairIndices) {
                EXPECT_FALSE(erasedSet.test(index));
                repairParts.push_back(parts[index]);
            }

            std::reverse(erasedIndices.begin(), erasedIndices.end());
            auto repaired = codec->Decode(repairParts, erasedIndices);
            ASSERT_EQ(std::ssize(repaired), std::ssize(erasedIndices));
            for (int index = 0; index < std::ssize(erasedIndices); ++index) {
                EXPECT_EQ(repaired[index].ToStringBuf(), parts[erasedIndices[index]].ToStringBuf());
            }
        }
    }
}

TEST_P(TXorCodecTest, RejectInvalidErasureIndices)
{
    const auto& [codecId, dataPartCount, parityPartCount] = GetParam();
    const auto* codec = GetCodecOrThrow(codecId);
    const std::array invalidPatterns = {
        TPartIndexList{-1},
        TPartIndexList{dataPartCount + parityPartCount},
        TPartIndexList{0, 0},
    };
    for (const auto& invalidIndices : invalidPatterns) {
        EXPECT_FALSE(codec->CanRepair(invalidIndices));
        EXPECT_FALSE(codec->GetRepairIndices(invalidIndices));
        EXPECT_THROW(codec->Decode({}, invalidIndices), std::exception);
    }

    TPartIndexSet invalidIndices;
    invalidIndices.set(dataPartCount + parityPartCount);
    EXPECT_FALSE(codec->CanRepair(invalidIndices));
}

INSTANTIATE_TEST_SUITE_P(
    TXorCodecTest,
    TXorCodecTest,
    ::testing::Values(
        std::tuple(ECodec::Xor_2_1, /*dataPartCount*/ 2, /*parityPartCount*/ 1),
        std::tuple(ECodec::EvenOdd_4_2, /*dataPartCount*/ 4, /*parityPartCount*/ 2)));

////////////////////////////////////////////////////////////////////////////////

TEST(TXorParityTest, StableParity)
{
    auto* codec = GetCodecOrThrow(ECodec::Xor_2_1);
    auto parity = codec->Encode({
        TSharedRef::FromString(std::string("abc")),
        TSharedRef::FromString(std::string("ABC")),
    });
    ASSERT_EQ(std::ssize(parity), 1);
    EXPECT_EQ(parity[0].ToStringBuf(), "   ");
    EXPECT_EQ(ParseEnum<ECodec>("xor_2_1"), ECodec::Xor_2_1);
}

////////////////////////////////////////////////////////////////////////////////

TEST(TEvenOddCodecTest, BytewiseDiagonalParity)
{
    auto* codec = GetCodecOrThrow(ECodec::EvenOdd_4_2);
    std::vector<TSharedRef> data;
    for (int part = 0; part < 4; ++part) {
        auto block = TSharedMutableRef::Allocate(256);
        for (int offset = 0; offset < 256; ++offset) {
            block.Begin()[offset] = static_cast<char>((offset * (2 * part + 1)) ^ (0x53 * part));
        }
        data.push_back(block);
    }

    auto parity = codec->Encode(data);
    ASSERT_EQ(std::ssize(parity), 2);
    for (int offset = 0; offset < 256; ++offset) {
        ui8 horizontal = 0;
        ui8 diagonal = 0;
        for (int column = 0; column < 4; ++column) {
            horizontal ^= static_cast<ui8>(data[column][offset]);
        }
        for (int nibble = 0; nibble < 2; ++nibble) {
            std::array<int, 5> sums{};
            for (int column = 0; column < 4; ++column) {
                for (int row = 0; row < 4; ++row) {
                    sums[(row + column) % 5] ^= (static_cast<ui8>(data[column][offset]) >> (4 * nibble + row)) & 1;
                }
            }
            for (int row = 0; row < 4; ++row) {
                diagonal |= (sums[row] ^ sums[4]) << (4 * nibble + row);
            }
        }

        EXPECT_EQ(static_cast<ui8>(parity[0][offset]), horizontal);
        EXPECT_EQ(static_cast<ui8>(parity[1][offset]), diagonal);

        std::vector<TSharedRef> slice;
        for (const auto& block : data) {
            slice.push_back(block.Slice(offset, offset + 1));
        }
        auto encodedSlice = codec->Encode(slice);
        EXPECT_EQ(encodedSlice[0][0], parity[0][offset]);
        EXPECT_EQ(encodedSlice[1][0], parity[1][offset]);
    }

    EXPECT_EQ(ParseEnum<ECodec>("even_odd_4_2"), ECodec::EvenOdd_4_2);
}

TEST(TEvenOddCodecTest, StableParity)
{
    auto* codec = GetCodecOrThrow(ECodec::EvenOdd_4_2);
    auto parity = codec->Encode({
        TSharedRef::FromString(std::string("abcdefghijk")),
        TSharedRef::FromString(std::string("ABCDEFGHIJK")),
        TSharedRef::FromString(std::string("0123456789!")),
        TSharedRef::FromString(std::string("zyxwvutsrqp")),
    });
    const std::array<ui8, 11> expected = {0x4e, 0x48, 0x4f, 0x46, 0x4e, 0x48, 0x4f, 0x43, 0x4a, 0x4c, 0x06};
    ASSERT_EQ(std::ssize(parity), 2);
    for (int index = 0; index < std::ssize(expected); ++index) {
        EXPECT_EQ(static_cast<ui8>(parity[1][index]), expected[index]);
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NErasure
