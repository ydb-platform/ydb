#pragma once

#include <cmath>

namespace NKikimr::NLocalIndex::NBloom {

// The probability must be in (0, 1); minProbability adds an inclusive lower bound.
[[nodiscard]] inline bool IsValidFalsePositiveProbability(const double probability, const double minProbability = 0.0) {
    return std::isfinite(probability) && probability > 0.0 && probability < 1.0 && probability >= minProbability;
}

}   // namespace NKikimr::NLocalIndex::NBloom
