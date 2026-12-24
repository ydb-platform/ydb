#include "l2_distance.h"
#include "l2_distance_avx2.h"

#include <library/cpp/l2_distance/l2_distance.h>
#include <util/system/cpu_id.h>

namespace NVectorDistance {

float L2SqrDistance(const float* lhs, const float* rhs, size_t length) {
#if defined(__x86_64__) && (defined(__clang__) || defined(__GNUC__))
    static const bool haveAvx2Fma = NX86::HaveAVX2() && NX86::HaveFMA();
    if (haveAvx2Fma && length >= 32) {
        return NAvx2::FloatL2SqrDistance(lhs, rhs, length);
    }
#endif
    return ::L2SqrDistance(lhs, rhs, length);
}

ui32 L2SqrDistance(const ui8* lhs, const ui8* rhs, size_t length) {
#if defined(__x86_64__) && (defined(__clang__) || defined(__GNUC__))
    static const bool haveAvx2 = NX86::HaveAVX2();
    if (haveAvx2 && length >= 64) {
        return NAvx2::ByteL2SqrDistance(lhs, rhs, length);
    }
#endif
    return ::L2SqrDistance(lhs, rhs, length);
}

} // namespace NVectorDistance
