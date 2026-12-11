#pragma once

namespace NYql::NAbi {

// Min and Max are inclusive bounds of a contiguous enum.
template <typename TEnum>
constexpr bool IsValidEnum(TEnum value) {
    return value >= TEnum::Min && value <= TEnum::Max;
}

} // namespace NYql::NAbi
