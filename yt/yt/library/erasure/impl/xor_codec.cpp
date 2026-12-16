#include "xor_codec.h"

#include "codec.h"

#include <yt/yt/core/misc/error.h>

#include <util/generic/size_literals.h>

#include <util/system/cpu_id.h>

#if defined(__x86_64__)
#include <immintrin.h>
#endif

#include <algorithm>
#include <array>
#include <bit>
#include <cstring>

namespace NYT::NErasure::NDetail {
namespace {

////////////////////////////////////////////////////////////////////////////////

class TXorArrayCodec
    : public ICodec
{
public:
    TXorArrayCodec(ECodec id, int dataPartCount, int parityPartCount)
        : Id_(id)
        , Params_({
            .DataPartCount = dataPartCount,
            .ParityPartCount = parityPartCount,
            .TotalPartCount = dataPartCount + parityPartCount,
            .GuaranteedRepairablePartCount = parityPartCount,
            .WordSize = 1,
            .Bytewise = true,
        })
        , RepairPlans_(1 << Params_.TotalPartCount)
    {
        std::array<ui32, 48> generator{};
        for (int column = 0; column < Params_.DataPartCount; ++column) {
            for (int bit = 0; bit < 8; ++bit) {
                int dataBit = column * 8 + bit;
                generator[dataBit] = ui32{1} << dataBit;
                std::array<ui64, 4> words{};
                words[column] = ui64{1} << bit;
                for (int parity = 0; parity < Params_.ParityPartCount; ++parity) {
                    auto encoded = EncodeWord(words, parity);
                    for (int outputBit = 0; outputBit < 8; ++outputBit) {
                        if (encoded & (ui64{1} << outputBit)) {
                            generator[(Params_.DataPartCount + parity) * 8 + outputBit] |= ui32{1} << dataBit;
                        }
                    }
                }
            }
        }

        for (ui32 mask = 1; mask < RepairPlans_.size(); ++mask) {
            if (std::popcount(mask) <= Params_.ParityPartCount) {
                RepairPlans_[mask] = BuildRepairPlan(generator, mask);
            }
        }
        RepairPlans_[0].emplace();
    }

    ECodec GetId() const override
    {
        return Id_;
    }

    const TCodecParams& GetParams() const override
    {
        return Params_;
    }

    std::vector<TSharedRef> Encode(const std::vector<TSharedRef>& blocks) const override
    {
        YT_VERIFY(std::ssize(blocks) == Params_.DataPartCount);
        auto size = std::ssize(blocks.front());
        for (const auto& block : blocks) {
            YT_VERIFY(std::ssize(block) == size);
        }

        std::vector<TSharedMutableRef> parity;
        for (int part = 0; part < Params_.ParityPartCount; ++part) {
            parity.push_back(TSharedMutableRef::Allocate(size, {.InitializeStorage = false}));
        }

        constexpr ssize_t WordSize = sizeof(ui64);
        ssize_t offset = 0;
#if defined(__x86_64__)
        if (NX86::CachedHaveAVX2()) {
            offset = Params_.DataPartCount == 2
                ? EncodeAvx2<false>(blocks, parity, size)
                : EncodeAvx2<true>(blocks, parity, size);
        }
#endif
        for (; size - offset >= WordSize; offset += WordSize) {
            std::array<ui64, 4> words{};
            for (int part = 0; part < Params_.DataPartCount; ++part) {
                std::memcpy(&words[part], blocks[part].Begin() + offset, sizeof(ui64));
            }
            for (int part = 0; part < Params_.ParityPartCount; ++part) {
                auto word = EncodeWord(words, part);
                std::memcpy(parity[part].Begin() + offset, &word, sizeof(ui64));
            }
        }
        for (; offset < size; ++offset) {
            std::array<ui64, 4> words{};
            for (int part = 0; part < Params_.DataPartCount; ++part) {
                words[part] = static_cast<ui8>(blocks[part][offset]);
            }
            for (int part = 0; part < Params_.ParityPartCount; ++part) {
                parity[part].Begin()[offset] = static_cast<char>(EncodeWord(words, part));
            }
        }
        return std::vector<TSharedRef>(parity.begin(), parity.end());
    }

    bool CanRepair(const TPartIndexList& erasedIndices) const override
    {
        return FindRepairPlan(erasedIndices) != nullptr;
    }

    bool CanRepair(const TPartIndexSet& erasedIndices) const override
    {
        auto mask = erasedIndices.to_ulong();
        return mask < RepairPlans_.size() && RepairPlans_[mask].has_value();
    }

    std::optional<TPartIndexList> GetRepairIndices(const TPartIndexList& erasedIndices) const override
    {
        if (const auto* plan = FindRepairPlan(erasedIndices)) {
            return plan->Indices;
        }
        return std::nullopt;
    }

    std::vector<TSharedRef> Decode(
        const std::vector<TSharedRef>& blocks,
        const TPartIndexList& erasedIndices) const override
    {
        const auto* plan = FindRepairPlan(erasedIndices);
        if (!plan) {
            THROW_ERROR_EXCEPTION("Cannot repair %Qlv erasure pattern %v", Id_, erasedIndices);
        }
        if (erasedIndices.empty()) {
            return {};
        }
        YT_VERIFY(blocks.size() == plan->Indices.size());
        auto size = std::ssize(blocks.front());
        for (const auto& block : blocks) {
            YT_VERIFY(std::ssize(block) == size);
        }

        std::vector<TSharedMutableRef> result;
        for (int index = 0; index < std::ssize(erasedIndices); ++index) {
            result.push_back(TSharedMutableRef::Allocate(size, {.InitializeStorage = false}));
        }

        ssize_t begin = 0;
#if defined(__x86_64__)
        if (Params_.DataPartCount == 4 &&
            std::ssize(erasedIndices) == 2 &&
            NX86::CachedHaveAVX2())
        {
            begin = DecodePairAvx2(
                blocks,
                result,
                plan->Tables[erasedIndices[0]],
                plan->Tables[erasedIndices[1]],
                size);
        }
#endif

        // Keep the surviving data in cache while reconstructing both missing parts.
        constexpr ssize_t BatchSize = 32_KBs;
        for (; begin < size; begin += BatchSize) {
            auto end = begin + std::min(BatchSize, size - begin);
            for (int index = 0; index < std::ssize(erasedIndices); ++index) {
                const auto& output = result[index];
                const auto& tables = plan->Tables[erasedIndices[index]];
                ssize_t offset = begin;
#if defined(__x86_64__)
                if (NX86::CachedHaveAVX2()) {
                    offset = Params_.DataPartCount == 2
                        ? DecodeAvx2<2>(blocks, output, tables, offset, end)
                        : DecodeAvx2<4>(blocks, output, tables, offset, end);
                }
#endif
                for (; offset < end; ++offset) {
                    ui8 value = 0;
                    for (int input = 0; input < Params_.DataPartCount; ++input) {
                        value ^= tables[input].Values[static_cast<ui8>(blocks[input][offset])];
                    }
                    output.Begin()[offset] = static_cast<char>(value);
                }
            }
        }
        return std::vector<TSharedRef>(result.begin(), result.end());
    }

private:
    struct TByteTransform
    {
        std::array<ui8, 256> Values{};
        std::array<ui8, 16> Low{};
        std::array<ui8, 16> High{};
        bool Identity = false;
    };

    struct TRepairPlan
    {
        TPartIndexList Indices;
        std::vector<std::array<TByteTransform, 4>> Tables;
    };

    const ECodec Id_;
    const TCodecParams Params_;
    std::vector<std::optional<TRepairPlan>> RepairPlans_;

#if defined(__x86_64__)
    __attribute__((target("avx2")))
    static __m256i MultiplyXAvx2(__m256i word)
    {
        auto shifted = _mm256_and_si256(_mm256_slli_epi64(word, 1), _mm256_set1_epi8(static_cast<char>(0xee)));
        auto carry = _mm256_and_si256(_mm256_srli_epi64(word, 3), _mm256_set1_epi8(0x11));
        return _mm256_xor_si256(shifted, _mm256_mullo_epi16(carry, _mm256_set1_epi16(15)));
    }

    template <bool EvenOdd>
    __attribute__((target("avx2")))
    static ssize_t EncodeAvx2(
        const std::vector<TSharedRef>& blocks,
        const std::vector<TSharedMutableRef>& parity,
        ssize_t size)
    {
        std::array<const char*, EvenOdd ? 4 : 2> inputs;
        for (int input = 0; input < std::ssize(inputs); ++input) {
            inputs[input] = blocks[input].Begin();
        }
        auto* horizontalOutput = parity[0].Begin();
        auto* diagonalOutput = EvenOdd ? parity[1].Begin() : nullptr;

        ssize_t offset = 0;
        for (; size - offset >= 32; offset += 32) {
            auto a = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(inputs[0] + offset));
            auto b = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(inputs[1] + offset));
            auto horizontal = _mm256_xor_si256(a, b);
            if constexpr (EvenOdd) {
                auto c = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(inputs[2] + offset));
                auto d = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(inputs[3] + offset));
                horizontal = _mm256_xor_si256(horizontal, _mm256_xor_si256(c, d));
                auto diagonal = MultiplyXAvx2(d);
                diagonal = MultiplyXAvx2(_mm256_xor_si256(c, diagonal));
                diagonal = MultiplyXAvx2(_mm256_xor_si256(b, diagonal));
                diagonal = _mm256_xor_si256(a, diagonal);
                _mm256_storeu_si256(reinterpret_cast<__m256i*>(diagonalOutput + offset), diagonal);
            }
            _mm256_storeu_si256(reinterpret_cast<__m256i*>(horizontalOutput + offset), horizontal);
        }
        return offset;
    }

    __attribute__((target("avx2")))
    static ssize_t DecodePairAvx2(
        const std::vector<TSharedRef>& blocks,
        const std::vector<TSharedMutableRef>& outputs,
        const std::array<TByteTransform, 4>& firstTables,
        const std::array<TByteTransform, 4>& secondTables,
        ssize_t size)
    {
        std::array<const char*, 4> inputs;
        std::array<__m256i, 4> tables;
        for (int input = 0; input < 4; ++input) {
            inputs[input] = blocks[input].Begin();

            // One shuffle computes both output nibbles.
            std::array<ui8, 16> packed;
            for (int value = 0; value < 16; ++value) {
                packed[value] = firstTables[input].Low[value] | (secondTables[input].Low[value] << 4);
            }
            tables[input] = _mm256_broadcastsi128_si256(_mm_loadu_si128(reinterpret_cast<const __m128i*>(packed.data())));
        }
        auto* first = outputs[0].Begin();
        auto* second = outputs[1].Begin();
        auto mask = _mm256_set1_epi8(0x0f);
        ssize_t offset = 0;
        for (; size - offset >= 32; offset += 32) {
            auto low = _mm256_setzero_si256();
            auto high = _mm256_setzero_si256();
            for (int input = 0; input < 4; ++input) {
                auto word = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(inputs[input] + offset));
                low = _mm256_xor_si256(low, _mm256_shuffle_epi8(tables[input], _mm256_and_si256(word, mask)));
                high = _mm256_xor_si256(high, _mm256_shuffle_epi8(tables[input], _mm256_and_si256(_mm256_srli_epi16(word, 4), mask)));
            }
            auto firstValue = _mm256_or_si256(_mm256_and_si256(low, mask), _mm256_slli_epi16(_mm256_and_si256(high, mask), 4));
            auto secondValue = _mm256_or_si256(_mm256_and_si256(_mm256_srli_epi16(low, 4), mask), _mm256_andnot_si256(mask, high));
            _mm256_storeu_si256(reinterpret_cast<__m256i*>(first + offset), firstValue);
            _mm256_storeu_si256(reinterpret_cast<__m256i*>(second + offset), secondValue);
        }
        return offset;
    }

    template <int InputCount>
    __attribute__((target("avx2")))
    static ssize_t DecodeAvx2(
        const std::vector<TSharedRef>& blocks,
        const TSharedMutableRef& output,
        const std::array<TByteTransform, 4>& tables,
        ssize_t offset,
        ssize_t size)
    {
        std::array<const char*, InputCount> inputs;
        auto* destination = output.Begin();
        bool identity = true;
        std::array<__m256i, InputCount> low;
        std::array<__m256i, InputCount> high;
        for (int input = 0; input < InputCount; ++input) {
            inputs[input] = blocks[input].Begin();
            identity &= tables[input].Identity;
            low[input] = _mm256_broadcastsi128_si256(_mm_loadu_si128(reinterpret_cast<const __m128i*>(tables[input].Low.data())));
            high[input] = _mm256_broadcastsi128_si256(_mm_loadu_si128(reinterpret_cast<const __m128i*>(tables[input].High.data())));
        }
        if (identity) {
            for (; size - offset >= 32; offset += 32) {
                auto value = _mm256_setzero_si256();
                for (int input = 0; input < InputCount; ++input) {
                    value = _mm256_xor_si256(value, _mm256_loadu_si256(reinterpret_cast<const __m256i*>(inputs[input] + offset)));
                }
                _mm256_storeu_si256(reinterpret_cast<__m256i*>(destination + offset), value);
            }
        } else {
            auto mask = _mm256_set1_epi8(0x0f);
            for (; size - offset >= 32; offset += 32) {
                auto value = _mm256_setzero_si256();
                for (int input = 0; input < InputCount; ++input) {
                    auto word = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(inputs[input] + offset));
                    auto transformed = _mm256_xor_si256(
                        _mm256_shuffle_epi8(low[input], _mm256_and_si256(word, mask)),
                        _mm256_shuffle_epi8(high[input], _mm256_and_si256(_mm256_srli_epi16(word, 4), mask)));
                    value = _mm256_xor_si256(value, transformed);
                }
                _mm256_storeu_si256(reinterpret_cast<__m256i*>(destination + offset), value);
            }
        }
        return offset;
    }
#endif

    static ui64 MultiplyX(ui64 word)
    {
        // Each nibble is a four-row EVENODD array; x^4 = 1 + x + x^2 + x^3.
        return ((word << 1) & 0xeeeeeeeeeeeeeeeeULL) ^
            (((word >> 3) & 0x1111111111111111ULL) * 0xf);
    }

    ui64 EncodeWord(const std::array<ui64, 4>& words, int parity) const
    {
        if (parity == 0) {
            ui64 result = 0;
            for (int part = 0; part < Params_.DataPartCount; ++part) {
                result ^= words[part];
            }
            return result;
        }
        return words[0] ^ MultiplyX(words[1] ^ MultiplyX(words[2] ^ MultiplyX(words[3])));
    }

    const TRepairPlan* FindRepairPlan(const TPartIndexList& indices) const
    {
        ui32 mask = 0;
        for (int index : indices) {
            if (index < 0 || index >= Params_.TotalPartCount || (mask & (ui32{1} << index))) {
                return nullptr;
            }
            mask |= ui32{1} << index;
        }
        return RepairPlans_[mask] ? &*RepairPlans_[mask] : nullptr;
    }

    TRepairPlan BuildRepairPlan(const std::array<ui32, 48>& generator, ui32 mask) const
    {
        TRepairPlan plan;
        for (int part = 0; part < Params_.TotalPartCount && std::ssize(plan.Indices) < Params_.DataPartCount; ++part) {
            if (!(mask & (ui32{1} << part))) {
                plan.Indices.push_back(part);
            }
        }

        int bitCount = Params_.DataPartCount * 8;
        std::array<ui32, 32> left{};
        std::array<ui32, 32> right{};
        for (int bit = 0; bit < bitCount; ++bit) {
            left[bit] = generator[plan.Indices[bit / 8] * 8 + bit % 8];
            right[bit] = ui32{1} << bit;
        }
        for (int column = 0; column < bitCount; ++column) {
            int pivot = column;
            while (pivot < bitCount && !(left[pivot] & (ui32{1} << column))) {
                ++pivot;
            }
            YT_VERIFY(pivot < bitCount);
            std::swap(left[pivot], left[column]);
            std::swap(right[pivot], right[column]);
            for (int row = 0; row < bitCount; ++row) {
                if (row != column && (left[row] & (ui32{1} << column))) {
                    left[row] ^= left[column];
                    right[row] ^= right[column];
                }
            }
        }

        plan.Tables.resize(Params_.TotalPartCount);
        for (int part = 0; part < Params_.TotalPartCount; ++part) {
            if (!(mask & (ui32{1} << part))) {
                continue;
            }
            std::array<ui32, 8> recovery{};
            for (int bit = 0; bit < 8; ++bit) {
                auto row = generator[part * 8 + bit];
                for (int inputBit = 0; inputBit < bitCount; ++inputBit) {
                    if (row & (ui32{1} << inputBit)) {
                        recovery[bit] ^= right[inputBit];
                    }
                }
            }
            for (int input = 0; input < Params_.DataPartCount; ++input) {
                for (int value = 0; value < 256; ++value) {
                    ui8 output = 0;
                    for (int bit = 0; bit < 8; ++bit) {
                        output |= (std::popcount((recovery[bit] >> (input * 8)) & value) & 1) << bit;
                    }
                    plan.Tables[part][input].Values[value] = output;
                }
                auto& table = plan.Tables[part][input];
                table.Identity = true;
                for (int value = 0; value < 256; ++value) {
                    table.Identity &= table.Values[value] == value;
                }
                for (int value = 0; value < 16; ++value) {
                    table.Low[value] = table.Values[value];
                    table.High[value] = table.Values[value << 4];
                    YT_VERIFY(table.Low[value] < 16 && table.High[value] == table.Low[value] << 4);
                }
            }
        }
        return plan;
    }
};

////////////////////////////////////////////////////////////////////////////////

} // namespace

ICodec* FindXorCodec(ECodec codecId)
{
    switch (codecId) {
        case ECodec::Xor_2_1: {
            static TXorArrayCodec Codec(codecId, /*dataPartCount*/ 2, /*parityPartCount*/ 1);
            return &Codec;
        }
        case ECodec::EvenOdd_4_2: {
            static TXorArrayCodec Codec(codecId, /*dataPartCount*/ 4, /*parityPartCount*/ 2);
            return &Codec;
        }
        default:
            return nullptr;
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NErasure::NDetail
