#include "kernels.h"

#include <util/system/cpu_id.h>

#include <bit>

#if defined(_x86_64_) && defined(__clang__)
#include <immintrin.h>
#include <utility>

#pragma clang attribute push(__attribute__((target("avx2"))), apply_to=function)
#include "simd.h"

namespace NKikimr::NErasure {
namespace {

// Four EVENODD rows per register, with a zero imaginary row. The last
// register contains one row for p=5, or three for p=11; loads and stores
// touch only the actual 4/10 stored rows, with no padding requirement.
template <size_t Prime>
struct TColumn {
    static constexpr size_t Registers = (Prime + 3) / 4;
    std::array<__m256i, Registers> Values;

    static Y_FORCE_INLINE TColumn Zero() {
        TColumn result;
        NSimd::ForEach<Registers>([&](auto i) {
            result.Values[i] = _mm256_setzero_si256();
        });
        return result;
    }

    static Y_FORCE_INLINE TColumn Load(const char* p) {
        auto result = Zero();
        NSimd::ForEach<(Prime - 1) / 4>([&](auto i) {
            result.Values[i] = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(p + i * 32));
        });
        if constexpr (Prime == 11) {
            result.Values[2] = _mm256_zextsi128_si256(_mm_loadu_si128(reinterpret_cast<const __m128i*>(p + 64)));
        }
        return result;
    }

    Y_FORCE_INLINE void Store(char* p) const {
        NSimd::ForEach<(Prime - 1) / 4>([&](auto i) {
            _mm256_storeu_si256(reinterpret_cast<__m256i*>(p + i * 32), Values[i]);
        });
        if constexpr (Prime == 11) {
            _mm_storeu_si128(reinterpret_cast<__m128i*>(p + 64), _mm256_castsi256_si128(Values[2]));
        }
    }

    Y_FORCE_INLINE TColumn operator^(const TColumn& b) const {
        TColumn result;
        NSimd::ForEach<Registers>([&](auto i) {
            result.Values[i] = _mm256_xor_si256(Values[i], b.Values[i]);
        });
        return result;
    }

    Y_FORCE_INLINE TColumn& operator^=(const TColumn& b) {
        return *this = *this ^ b;
    }

    // AVX2 cannot permute across several registers in one instruction. Since
    // the row mapping is static, permute each contributing register and blend
    // its selected lanes. Unused registers and blends disappear at compile time.
    template <auto Index, size_t Destination>
    Y_FORCE_INLINE __m256i PermuteRegister() const {
        auto result = _mm256_setzero_si256();
        NSimd::ForEach<Registers>([&](auto source) {
            constexpr int mask = [] {
                int result = 0;
                for (size_t lane = 0; lane < 4; ++lane) {
                    const size_t row = Destination * 4 + lane;
                    if (row < Prime && Index(row) >= 0 && size_t(Index(row)) / 4 == decltype(source)::value) {
                        result |= 3 << (2 * lane);
                    }
                }
                return result;
            }();
            if constexpr (mask) {
                constexpr int permutation = [] {
                    int result = 0;
                    for (size_t lane = 0; lane < 4; ++lane) {
                        const size_t row = Destination * 4 + lane;
                        if (row < Prime && Index(row) >= 0) {
                            result |= (Index(row) % 4) << (2 * lane);
                        }
                    }
                    return result;
                }();
                result = _mm256_blend_epi32(result,
                    _mm256_permute4x64_epi64(Values[source], permutation), mask);
            }
        });
        return result;
    }

    template <auto Index>
    Y_FORCE_INLINE TColumn Permute() const {
        TColumn result;
        NSimd::ForEach<Registers>([&](auto i) {
            result.Values[i] = PermuteRegister<Index, i>();
        });
        return result;
    }

    template <size_t Shift>
    Y_FORCE_INLINE TColumn Rotate() const {
        return Permute<[](size_t row) { return int((row + Prime - Shift) % Prime); }>();
    }

    template <size_t Shift>
    Y_FORCE_INLINE TColumn ShiftRight() const {
        return Permute<[](size_t row) { return row >= Shift ? int(row - Shift) : -1; }>();
    }

    template <size_t Row>
    Y_FORCE_INLINE TColumn Broadcast() const {
        return Permute<[](size_t) { return int(Row); }>();
    }

    Y_FORCE_INLINE TColumn Sum() const {
        auto value = _mm256_setzero_si256();
        NSimd::ForEach<Registers>([&](auto i) {
            value = _mm256_xor_si256(value, Values[i]);
        });
        value = _mm256_xor_si256(value, _mm256_permute4x64_epi64(value, 0x4e));
        value = _mm256_xor_si256(value, _mm256_permute4x64_epi64(value, 0xb1));
        TColumn result;
        NSimd::ForEach<Registers>([&](auto i) {
            result.Values[i] = value;
        });
        return result;
    }
};

template <size_t DataParts>
using TCodec = NSimd::TCodec<DataParts, TColumn<DataParts == 4 ? 5 : 11>>;

template <bool Horizontal>
void Encode42(TInput input, TOutput output, size_t blocks) {
    for (size_t offset = 0; offset < blocks * 32; offset += 32) {
        const auto a = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(input[0] + offset));
        const auto b = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(input[1] + offset));
        const auto c = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(input[2] + offset));
        const auto d = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(input[3] + offset));
        const auto correction = _mm256_permute4x64_epi64(b, 0xff)
            ^ _mm256_permute4x64_epi64(c, 0xaa) ^ _mm256_permute4x64_epi64(d, 0x55);
        const auto zero = _mm256_setzero_si256();
        const auto diagonal = a ^ correction
            ^ _mm256_blend_epi32(_mm256_permute4x64_epi64(b, 0x90), zero, 0x03)
            ^ _mm256_blend_epi32(_mm256_permute4x64_epi64(c, 0x43), zero, 0x0c)
            ^ _mm256_blend_epi32(_mm256_permute4x64_epi64(d, 0x0e), zero, 0x30);
        if constexpr (Horizontal) {
            _mm256_storeu_si256(reinterpret_cast<__m256i*>(output[4] + offset), a ^ b ^ c ^ d);
        }
        _mm256_storeu_si256(reinterpret_cast<__m256i*>(output[5] + offset), diagonal);
    }
}

// Recover one data column from P0, or P0 from all data. There are no diagonal
// permutations, so process the whole span without the EVENODD row boundaries.
template <size_t DataParts, size_t Missing>
void XorColumns(TInput input, TOutput output, size_t blocks) {
    const size_t bytes = blocks * (DataParts == 4 ? 32 : 80);
    const auto sum = [&]<size_t... I>(size_t offset, std::index_sequence<I...>) {
        return (_mm256_setzero_si256() ^ ... ^ _mm256_loadu_si256(
            reinterpret_cast<const __m256i*>(input[I < Missing ? I : I + 1] + offset)));
    };
    size_t offset = 0;
    for (; offset + 32 <= bytes; offset += 32) {
        _mm256_storeu_si256(reinterpret_cast<__m256i*>(output[Missing] + offset),
            sum(offset, std::make_index_sequence<DataParts>{}));
    }
    if (offset < bytes) {
        // An odd number of 80-byte columns leaves exactly two uint64 rows.
        const auto tail = [&]<size_t... I>(std::index_sequence<I...>) {
            return (_mm_setzero_si128() ^ ... ^ _mm_loadu_si128(
                reinterpret_cast<const __m128i*>(input[I < Missing ? I : I + 1] + offset)));
        };
        _mm_storeu_si128(reinterpret_cast<__m128i*>(output[Missing] + offset),
            tail(std::make_index_sequence<DataParts>{}));
    }
}

template <size_t DataParts>
constexpr auto XorKernels = []<size_t... I>(std::index_sequence<I...>) {
    return std::array<TKernel, DataParts + 1>{&XorColumns<DataParts, I>...};
}(std::make_index_sequence<DataParts + 1>{});

} // namespace
} // namespace NKikimr::NErasure
#pragma clang attribute pop
#endif

namespace NKikimr::NErasure {

TKernel GetAvx2Kernel(ui32 dataParts, ui32 missing, ui32 outputs) {
    if ((dataParts != 4 && dataParts != 8)
            || missing >= (1u << (dataParts + 2)) || std::popcount(missing) > 2) {
        return nullptr;
    }
#if defined(_x86_64_) && defined(__clang__)
    if (NX86::CachedHaveAVX2()) {
        if (dataParts == 4 && !(missing & 15) && (outputs & 32)) {
            return outputs & 16 ? Encode42<true> : Encode42<false>;
        }
        const ui32 horizontalMask = (1u << (dataParts + 1)) - 1;
        const ui32 lost = missing & horizontalMask;
        if (lost && std::has_single_bit(lost) && outputs == lost) {
            const ui32 part = std::countr_zero(lost);
            if (dataParts == 4) {
                return XorKernels<4>[part];
            }
            if (dataParts == 8) {
                return XorKernels<8>[part];
            }
        }
        return dataParts == 4 ? TCodec<4>::Kernels[missing] : TCodec<8>::Kernels[missing];
    }
#else
    Y_UNUSED(dataParts);
    Y_UNUSED(missing);
    Y_UNUSED(outputs);
#endif
    return nullptr;
}

} // namespace NKikimr::NErasure
