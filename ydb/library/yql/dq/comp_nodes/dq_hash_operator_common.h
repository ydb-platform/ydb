#pragma once

#include <yql/essentials/minikql/computation/mkql_computation_node.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>

#include <yql/essentials/minikql/comp_nodes/mkql_rh_hash.h>

#include <yql/essentials/minikql/mkql_node_builder.h>
#include <yql/essentials/minikql/mkql_node.h>
#include <yql/essentials/minikql/mkql_node_cast.h>
#include <yql/essentials/minikql/defs.h>

#include <util/generic/string.h>

#include <optional>

namespace NKikimr {
namespace NMiniKQL {
namespace NDqHashOperatorCommon {

extern TStatKey DqHashCombine_FlushesCount;
extern TStatKey DqHashCombine_MaxRowsCount;

using TDependsOn = std::function<void(IComputationNode*)>;
using TOwn = std::function<void(IComputationExternalNode*)>;

enum class EFastFinalizeSource : ui8 {
    Key,
    State,
};

struct TFastFinalizeDescriptor {
    EFastFinalizeSource Source;
    ui32 SourceIndex;
};

enum class ENativeAggregation { Sum, CountRows, CountPresent, Min, Max, Some, Avg, AvgMerge };
enum class ENativeFinalizer { Identity, Just, Unwrap, Avg, AvgJust, AvgUnwrap };

inline bool IsNativeAvg(ENativeAggregation aggregation) {
    return aggregation == ENativeAggregation::Avg || aggregation == ENativeAggregation::AvgMerge;
}

struct TNativeAggregationPlan {
    ENativeAggregation Aggregation;
    ENativeFinalizer Finalizer;
    NUdf::EDataSlot InputSlot = NUdf::EDataSlot::Uint64;
    bool Optional = false;
    bool InputFirst = false;
    ui8 ResultPrecision = 0;
    ui32 Input = 0;
    ui32 State = 0;
    std::optional<ui32> Output;
    TString UnwrapError;
};

struct TCombinerNodes {
    TComputationExternalNodePtrVector ItemNodes, KeyNodes, StateNodes, FinishKeyNodes, FinishStateNodes;
    TComputationNodePtrVector KeyResultNodes, InitResultNodes, UpdateResultNodes, FinishResultNodes;

    struct TSetState {
        ui32 Index;
        TType* ItemType;
    };
    std::vector<TSetState> SetStates;

    std::vector<TNativeAggregationPlan> NativeAggregations;
    std::vector<bool> NativeInputs;
    std::vector<bool> ResidualFinishStates;
    std::vector<TFastFinalizeDescriptor> FastFinalize;
    TString FastFinalizeError;

    std::vector<bool> NativeStringKeys;
    std::vector<ui32> NativeStringKeySources;
    std::vector<std::optional<ui32>> DirectFinishKeys;

    std::vector<ui32> GetNativeAvgStates() const {
        std::vector<ui32> result;
        for (const auto& plan : NativeAggregations) {
            if (IsNativeAvg(plan.Aggregation)) {
                result.push_back(plan.State);
            }
        }
        return result;
    }

    std::vector<bool> PasstroughtItems;

    void BuildMaps() {
        PasstroughtItems.resize(ItemNodes.size());
        auto anyResults = KeyResultNodes;
        anyResults.insert(anyResults.cend(), InitResultNodes.cbegin(), InitResultNodes.cend());
        anyResults.insert(anyResults.cend(), UpdateResultNodes.cbegin(), UpdateResultNodes.cend());
        const auto itemsOnResults = GetPasstroughtMap(ItemNodes, anyResults);
        std::transform(itemsOnResults.cbegin(), itemsOnResults.cend(), PasstroughtItems.begin(), [](const TPasstroughtMap::value_type& v) { return v.has_value(); });
    }

    void RegisterDependencies(const TDependsOn& dependsOn, const TOwn& own) const {
        std::for_each(ItemNodes.cbegin(), ItemNodes.cend(), own);
        std::for_each(KeyNodes.cbegin(), KeyNodes.cend(), own);
        std::for_each(StateNodes.cbegin(), StateNodes.cend(), own);
        std::for_each(FinishKeyNodes.cbegin(), FinishKeyNodes.cend(), own);
        std::for_each(FinishStateNodes.cbegin(), FinishStateNodes.cend(), own);

        std::for_each(KeyResultNodes.cbegin(), KeyResultNodes.cend(), dependsOn);
        std::for_each(InitResultNodes.cbegin(), InitResultNodes.cend(), dependsOn);
        std::for_each(UpdateResultNodes.cbegin(), UpdateResultNodes.cend(), dependsOn);
        std::for_each(FinishResultNodes.cbegin(), FinishResultNodes.cend(), dependsOn);
    }
};

}
}
}
