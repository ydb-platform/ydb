#pragma once

#include "value.h"

#include <bit>
#include <concepts>
#include <cstdint>
#include <limits>
#include <ranges>
#include <string>

namespace NYdb::inline Dev {
namespace NValueHelpers {

namespace NPrivate {

template <typename T>
concept TEmbeddingNumber = (std::integral<T> && sizeof(T) > 1) || std::same_as<T, float> || std::same_as<T, double>;

template <typename TRange>
concept TEmbeddingRange = std::ranges::sized_range<const TRange&> && TEmbeddingNumber<std::ranges::range_value_t<TRange>>;

std::uint8_t EncodeFloat8E4M3(float value) noexcept;
std::uint8_t EncodeFloat8E5M2(float value) noexcept;

template <auto Encode, char Format, TEmbeddingRange TRange>
TValue EmbeddingFloat8(const TRange& values) {
    std::string bytes;
    bytes.reserve(std::ranges::size(values) + 1);
    for (auto value : values) {
        bytes.push_back(static_cast<char>(Encode(static_cast<float>(value))));
    }
    bytes.push_back(Format);

    return TValueBuilder().Bytes(bytes).Build();
}

} // namespace NPrivate

//! Builds a Bytes value in YDB FloatVector format. Elements are converted to Float32.
//! An empty range produces a single format byte. Declare the query parameter as Bytes.
template <NPrivate::TEmbeddingRange TRange>
TValue Embedding(const TRange& values) {
    static_assert(sizeof(float) == sizeof(std::uint32_t));
    static_assert(std::numeric_limits<float>::is_iec559);

    std::string bytes;
    bytes.reserve(std::ranges::size(values) * sizeof(float) + 1);
    for (auto value : values) {
        const std::uint32_t bits = std::bit_cast<std::uint32_t>(static_cast<float>(value));
        for (unsigned shift = 0; shift < 32; shift += 8) {
            bytes.push_back(static_cast<char>(bits >> shift));
        }
    }
    bytes.push_back('\x01');

    return TValueBuilder().Bytes(bytes).Build();
}

//! Builds a Bytes value in YDB Float8E4M3Vector (E4M3FN) format.
//! Converts through Float32, rounds to nearest with ties to even, and saturates overflow and infinities.
//! An empty range produces a single format byte. Declare the query parameter as Bytes.
template <NPrivate::TEmbeddingRange TRange>
TValue EmbeddingFloat8E4M3(const TRange& values) {
    return NPrivate::EmbeddingFloat8<NPrivate::EncodeFloat8E4M3, '\x06'>(values);
}

//! Builds a Bytes value in YDB Float8E5M2Vector format.
//! Converts through Float32, rounds to nearest with ties to even, and saturates overflow and infinities.
//! An empty range produces a single format byte. Declare the query parameter as Bytes.
template <NPrivate::TEmbeddingRange TRange>
TValue EmbeddingFloat8E5M2(const TRange& values) {
    return NPrivate::EmbeddingFloat8<NPrivate::EncodeFloat8E5M2, '\x07'>(values);
}

} // namespace NValueHelpers
} // namespace NYdb::inline Dev
