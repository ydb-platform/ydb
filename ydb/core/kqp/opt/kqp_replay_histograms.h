#pragma once

#include <yql/essentials/core/histogram/eq_width_histogram.h>

#include <memory>
#include <unordered_map>

namespace NKikimr::NKqp {

// Keep the source histogram only for replay capture. Key by estimator so that
// a rejected or superseded statistics response cannot supply the wrong data.
using TReplayHistograms = std::unordered_map<std::shared_ptr<TEqWidthHistogramEstimator>, std::shared_ptr<TEqWidthHistogram>>;

inline std::shared_ptr<TEqWidthHistogramEstimator> MakeHistogramEstimator(
    const std::shared_ptr<TEqWidthHistogram>& histogram, TReplayHistograms* capture)
{
    auto estimator = std::make_shared<TEqWidthHistogramEstimator>(histogram);
    if (capture) {
        capture->emplace(estimator, histogram);
    }
    return estimator;
}

} // namespace NKikimr::NKqp
