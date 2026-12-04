#pragma once
#include <unordered_set>
#include <unordered_map>
#include <util/generic/hash.h>
#include <util/generic/hash_multi_map.h>
#include <util/generic/hash_set.h>
#include <util/system/types.h>

namespace NYql {

// Fibonacci hashing spreads changes in low bits into high bits.
// Multiplication by an odd constant is reversible modulo 2^64.
// https://probablydance.com/2018/06/16/fibonacci-hashing-the-optimization-that-the-world-forgot-or-a-better-alternative-to-integer-modulo/
constexpr ui64 FibbonacciHash(ui64 value) {
    return value * 11400714819323198485ULL;
}

// Addition, XOR-shifts and multiplication by odd constants are invertible
// modulo 2^64, so this transformation is reversible.
// Needed to achieve unbiased distribution for bit-sensitive application like HLL,
// as opposed to raw collision minimization.
// https://github.com/lemire/testingRNG/blob/master/source/splitmix64.h#L45
constexpr ui64 SplitMix(ui64 value) {
    constexpr ui64 GoldenGamma = 0x9e3779b97f4a7c15ULL;
    constexpr ui64 C1 = 0xbf58476d1ce4e5b9ULL;
    constexpr ui64 C2 = 0x94d049bb133111ebULL;
    value += GoldenGamma;
    value = (value ^ (value >> 30)) * C1;
    value = (value ^ (value >> 27)) * C2;
    return value ^ (value >> 31);
}

#ifndef NDEBUG
size_t VaryingHash(size_t src);
#else
inline size_t VaryingHash(size_t src) {
    return src;
}
#endif

template <typename T, typename THasher = ::THash<T>>
struct TVaryingHash {
    THasher Underlying;

    TVaryingHash() = default;
    TVaryingHash(const TVaryingHash&) = default;

    // It is used in UnorderedMap specializations,
    // but user wants to provide just a THasher.
    // NOLINTNEXTLINE(google-explicit-constructor)
    TVaryingHash(const THasher& underlying)
        : Underlying(underlying)
    {
    }

    TVaryingHash& operator=(const TVaryingHash& other) = default;

    size_t operator()(const T& elem) const {
        return VaryingHash(Underlying(elem));
    }
};

template <class TKey,
          class TValue,
          class THasher = std::hash<TKey>,
          class TEqual = std::equal_to<TKey>,
          class TAlloc = std::allocator<std::pair<const TKey, TValue>>>
using TVaryingUnorderedMap = std::unordered_map<TKey, TValue, TVaryingHash<TKey, THasher>, TEqual, TAlloc>;

template <class TKey,
          class TValue,
          class THasher = std::hash<TKey>,
          class TEqual = std::equal_to<TKey>,
          class TAlloc = std::allocator<std::pair<const TKey, TValue>>>
using TVaryingUnorderedMultiMap = std::unordered_multimap<TKey, TValue, TVaryingHash<TKey, THasher>, TEqual, TAlloc>;

template <class TKey,
          class THasher = std::hash<TKey>,
          class TEqual = std::equal_to<TKey>,
          class TAlloc = std::allocator<TKey>>
using TVaryingUnorderedSet = std::unordered_set<TKey, TVaryingHash<TKey, THasher>, TEqual, TAlloc>;

template <class TKey,
          class THasher = std::hash<TKey>,
          class TEqual = std::equal_to<TKey>,
          class TAlloc = std::allocator<TKey>>
using TVaryingUnorderedMultiSet = std::unordered_multiset<TKey, TVaryingHash<TKey, THasher>, TEqual, TAlloc>;

template <class TKey,
          class TValue,
          class THasher = THash<TKey>,
          class TEqual = TEqualTo<TKey>,
          class TAlloc = std::allocator<std::pair<const TKey, TValue>>>
using TVaryingHashMap = THashMap<TKey, TValue, TVaryingHash<TKey, THasher>, TEqual, TAlloc>;

template <class TKey,
          class TValue,
          class THasher = THash<TKey>,
          class TEqual = TEqualTo<TKey>,
          class TAlloc = std::allocator<std::pair<const TKey, TValue>>>
using TVaryingHashMultiMap = THashMultiMap<TKey, TValue, TVaryingHash<TKey, THasher>, TEqual, TAlloc>;

template <class TKey,
          class THasher = THash<TKey>,
          class TEqual = TEqualTo<TKey>,
          class TAlloc = std::allocator<TKey>>
using TVaryingHashSet = THashSet<TKey, TVaryingHash<TKey, THasher>, TEqual, TAlloc>;

template <class TKey,
          class THasher = THash<TKey>,
          class TEqual = TEqualTo<TKey>,
          class TAlloc = std::allocator<TKey>>
using TVaryingHashMultiSet = THashMultiSet<TKey, TVaryingHash<TKey, THasher>, TEqual, TAlloc>;

} // namespace NYql
