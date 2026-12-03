#pragma once

#include <util/system/types.h>

#include <optional>

namespace NKikimr::NLocalIndex::NBloom {

// https://en.wikipedia.org/wiki/Bloom_filter#Approximating_the_number_of_items_in_a_Bloom_filter
// nullopt if impossible to compute
std::optional<double> EstimateDistinctCount(ui64 setBitsCount, ui64 bitsCount, ui32 hashesCount);

// Solves the false-positive probability formula for the bit count:
// https://en.wikipedia.org/wiki/Bloom_filter#Probability_of_false_positives
ui64 CalculateBitCountForFalsePositiveProbability(double estimatedDistinctCount, ui32 hashesCount, double falsePositiveProbability);

}   // namespace NKikimr::NLocalIndex::NBloom
