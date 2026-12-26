#pragma once

#include <util/generic/string.h>
#include <util/system/types.h>
#include <vector>

namespace NKikimr::NMiniKQL {

inline constexpr ui32 DqNativeAggregationVersion = 1;

struct TDqNativeAggregationDescriptor {
    TString Aggregation;
    TString Finalizer;
    std::vector<ui32> Inputs;
    std::vector<ui32> Outputs;
    std::vector<ui32> States;
};

struct TDqNativeAggregationParams {
    ui32 Version = 0;
    std::vector<TDqNativeAggregationDescriptor> Descriptors;
};

}
