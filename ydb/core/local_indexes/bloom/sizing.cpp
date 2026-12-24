#include "sizing.h"

#include <algorithm>
#include <cmath>

namespace NKikimr::NLocalIndex::NBloom {

std::optional<double> EstimateDistinctCount(const ui64 setBitsCount, const ui64 bitsCount, const ui32 hashesCount) {
    const double m = static_cast<double>(bitsCount);
    const double k = static_cast<double>(hashesCount);
    const double ratio = static_cast<double>(setBitsCount) / m;
    if (ratio >= 1.0) {
        return std::nullopt;
    }
    return -(m / k) * std::log(1.0 - ratio);
}

ui64 CalculateBitCountForFalsePositiveProbability(
    const double estimatedDistinctCount, const ui32 hashesCount, const double falsePositiveProbability) {
    const double k = static_cast<double>(hashesCount);
    const double uniqueCount = std::max(10.0, estimatedDistinctCount);
    return static_cast<ui64>(std::ceil((-k * uniqueCount) / std::log(1.0 - std::pow(falsePositiveProbability, 1.0 / k))));
}

}   // namespace NKikimr::NLocalIndex::NBloom
