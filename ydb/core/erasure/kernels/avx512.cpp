#include "kernels.h"

#include <util/system/cpu_id.h>

#if defined(_x86_64_) && defined(__clang__)
#include <immintrin.h>
#include <utility>

#pragma clang attribute push(__attribute__((target("avx512f"))), apply_to=function)
#include "simd.h"

namespace NKikimr::NErasure {
namespace {

// One lane per EVENODD row, including the imaginary zero row. A block-8-2
// column needs two registers; block-4-2 fits in one. Loads/stores touch only
// the stored rows, including at the end of an unaligned rope span.
template <size_t Prime>
struct TColumn {
    __m512i Low;
    __m512i High;

    static Y_FORCE_INLINE TColumn Zero() {
        return {_mm512_setzero_si512(), _mm512_setzero_si512()};
    }

    static Y_FORCE_INLINE TColumn Load(const char* p) {
        if constexpr (Prime == 5) {
            return {_mm512_maskz_loadu_epi64(15, p), _mm512_setzero_si512()};
        } else {
            return {_mm512_loadu_si512(p), _mm512_maskz_loadu_epi64(3, p + 64)};
        }
    }

    Y_FORCE_INLINE void Store(char* p) const {
        if constexpr (Prime == 5) {
            _mm512_mask_storeu_epi64(p, 15, Low);
        } else {
            _mm512_storeu_si512(p, Low);
            _mm512_mask_storeu_epi64(p + 64, 3, High);
        }
    }

    Y_FORCE_INLINE TColumn operator^(const TColumn& b) const {
        return {_mm512_xor_si512(Low, b.Low), _mm512_xor_si512(High, b.High)};
    }

    Y_FORCE_INLINE TColumn& operator^=(const TColumn& b) {
        return *this = *this ^ b;
    }

    // Index maps destination rows to source rows; -1 supplies a zero lane.
    template <auto Index, size_t Base>
    Y_FORCE_INLINE __m512i PermuteHalf() const {
        static constexpr auto indices = [] {
            std::array<ui64, 8> result{};
            for (size_t i = 0; i < 8; ++i) {
                if (Base + i < Prime) {
                    result[i] = Index(Base + i);
                }
            }
            return result;
        }();
        static constexpr __mmask8 mask = [] {
            ui32 result = 0;
            for (size_t i = 0; i < 8; ++i) {
                if (Base + i < Prime && Index(Base + i) >= 0) {
                    result |= 1u << i;
                }
            }
            return result;
        }();
        const auto idx = _mm512_loadu_si512(indices.data());
        if constexpr (Prime == 5) {
            return _mm512_maskz_permutexvar_epi64(mask, idx, Low);
        } else {
            return _mm512_maskz_permutex2var_epi64(mask, Low, idx, High);
        }
    }

    template <auto Index>
    Y_FORCE_INLINE TColumn Permute() const {
        if constexpr (Prime == 5) {
            return {PermuteHalf<Index, 0>(), _mm512_setzero_si512()};
        } else {
            return {PermuteHalf<Index, 0>(), PermuteHalf<Index, 8>()};
        }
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

    // All stored rows contribute to the omitted diagonal syndrome.
    Y_FORCE_INLINE TColumn Sum() const {
        auto value = _mm512_xor_si512(Low, High);
        value = _mm512_xor_si512(value, _mm512_shuffle_i64x2(value, value, 0x4e));
        value = _mm512_xor_si512(value, _mm512_shuffle_i64x2(value, value, 0xb1));
        value = _mm512_xor_si512(value, _mm512_shuffle_epi32(value, 0x4e));
        return {value, value};
    }
};

template <size_t DataParts>
using TCodec = NSimd::TCodec<DataParts, TColumn<DataParts == 4 ? 5 : 11>>;

} // namespace
} // namespace NKikimr::NErasure
#pragma clang attribute pop
#endif

namespace NKikimr::NErasure {

TKernel GetAvx512Kernel(ui32 dataParts, ui32 missing) {
#if defined(_x86_64_) && defined(__clang__)
    if (NX86::CachedHaveAVX512F()) {
        if (dataParts == 4 && missing < TCodec<4>::Kernels.size()) {
            return TCodec<4>::Kernels[missing];
        }
        if (dataParts == 8 && missing < TCodec<8>::Kernels.size()) {
            return TCodec<8>::Kernels[missing];
        }
    }
#else
    Y_UNUSED(dataParts);
    Y_UNUSED(missing);
#endif
    return nullptr;
}

} // namespace NKikimr::NErasure
