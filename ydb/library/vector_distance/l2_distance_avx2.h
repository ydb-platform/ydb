#pragma once

#include <util/system/types.h>

#if defined(__x86_64__) && (defined(__clang__) || defined(__GNUC__))

#include <immintrin.h>

namespace NVectorDistance::NAvx2 {

    __attribute__((target("avx2")))
    inline ui32 ByteL2SqrDistance(const ui8* lhs, const ui8* rhs, size_t qty) {
        __m256i sums[4] = {_mm256_setzero_si256(), _mm256_setzero_si256(),
            _mm256_setzero_si256(), _mm256_setzero_si256()};
        size_t offset = 0;
        for (; qty - offset >= 64; offset += 64) {
            for (size_t lane = 0; lane < 4; ++lane) {
                const auto a = _mm256_cvtepu8_epi16(_mm_loadu_si128(
                    reinterpret_cast<const __m128i*>(lhs + offset + lane * 16)));
                const auto b = _mm256_cvtepu8_epi16(_mm_loadu_si128(
                    reinterpret_cast<const __m128i*>(rhs + offset + lane * 16)));
                const auto delta = _mm256_sub_epi16(a, b);
                sums[lane] = _mm256_add_epi32(sums[lane], _mm256_madd_epi16(delta, delta));
            }
        }
        for (; qty - offset >= 16; offset += 16) {
            const auto a = _mm256_cvtepu8_epi16(_mm_loadu_si128(reinterpret_cast<const __m128i*>(lhs + offset)));
            const auto b = _mm256_cvtepu8_epi16(_mm_loadu_si128(reinterpret_cast<const __m128i*>(rhs + offset)));
            const auto delta = _mm256_sub_epi16(a, b);
            sums[0] = _mm256_add_epi32(sums[0], _mm256_madd_epi16(delta, delta));
        }
        const auto sum = _mm256_add_epi32(_mm256_add_epi32(sums[0], sums[1]), _mm256_add_epi32(sums[2], sums[3]));
        alignas(32) ui32 lanes[8];
        _mm256_store_si256(reinterpret_cast<__m256i*>(lanes), sum);
        ui32 result = 0;
        for (const auto lane : lanes) {
            result += lane;
        }
        for (; offset < qty; ++offset) {
            const int delta = int(lhs[offset]) - int(rhs[offset]);
            result += delta * delta;
        }
        return result;
    }

    // Keep the rest of the library portable. Four independent accumulators
    // avoid serializing every cache line on one FMA dependency chain.
    __attribute__((target("avx2,fma")))
    inline float FloatL2SqrDistance(const float* lhs, const float* rhs, size_t qty) {
        __m256 sums[4] = {_mm256_setzero_ps(), _mm256_setzero_ps(),
            _mm256_setzero_ps(), _mm256_setzero_ps()};
        size_t offset = 0;
        for (; qty - offset >= 32; offset += 32) {
            for (size_t lane = 0; lane < 4; ++lane) {
                const auto delta = _mm256_sub_ps(_mm256_loadu_ps(lhs + offset + lane * 8),
                    _mm256_loadu_ps(rhs + offset + lane * 8));
                sums[lane] = _mm256_fmadd_ps(delta, delta, sums[lane]);
            }
        }
        for (; qty - offset >= 8; offset += 8) {
            const auto delta = _mm256_sub_ps(_mm256_loadu_ps(lhs + offset), _mm256_loadu_ps(rhs + offset));
            sums[0] = _mm256_fmadd_ps(delta, delta, sums[0]);
        }
        const auto sum = _mm256_add_ps(_mm256_add_ps(sums[0], sums[1]), _mm256_add_ps(sums[2], sums[3]));
        alignas(32) float lanes[8];
        _mm256_store_ps(lanes, sum);
        float result = lanes[0] + lanes[1] + lanes[2] + lanes[3]
            + lanes[4] + lanes[5] + lanes[6] + lanes[7];
        for (; offset < qty; ++offset) {
            const float delta = lhs[offset] - rhs[offset];
            result += delta * delta;
        }
        return result;
    }

} // namespace NVectorDistance::NAvx2

#endif
