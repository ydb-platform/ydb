#pragma once

#include <utility>

namespace NYql::NGenericPushDown {

// The same permutation converts YQL UUID bytes to RFC 4122 and back.
inline void SwapUuidByteOrder(char* bytes) {
    std::swap(bytes[0], bytes[3]);
    std::swap(bytes[1], bytes[2]);
    std::swap(bytes[4], bytes[5]);
    std::swap(bytes[6], bytes[7]);
}

}   // namespace NYql::NGenericPushDown
