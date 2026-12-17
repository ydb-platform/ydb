#pragma once

#include <algorithm>

namespace NKikimr::NTable {

// Default false positive probability for bloom filters when not explicitly specified
inline constexpr double DefaultBloomFilterFpp = 0.0001;

inline double GetBloomFilterFpp(const auto& settings) {
    return settings.HasFalsePositiveProbability() ? settings.GetFalsePositiveProbability() : DefaultBloomFilterFpp;
}

inline bool IsBloomFilterKeyPrefix(const auto& columns, const auto& key) {
    return !columns.empty() && columns.size() <= key.size()
        && std::equal(columns.begin(), columns.end(), key.begin());
}

inline bool IsValidBloomFilterFpp(double probability) {
    return probability > 0.0 && probability < 1.0;
}

} // namespace NKikimr::NTable
