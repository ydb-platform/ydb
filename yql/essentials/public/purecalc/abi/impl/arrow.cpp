#include "result.h"
#include <yql/essentials/public/purecalc/abi/serialization/arrow.h>
#include <yql/essentials/minikql/computation/mkql_computation_node.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>
#include <yql/essentials/minikql/arrow/arrow_util.h>

namespace NPureCalcAbi = NYql::NPureCalc::NAbi;

extern "C" TYqlPureCalcResult* YqlPureCalcImportArrowV1(NPureCalcAbi::TWorkerV1* worker, TYqlPureCalcArrowDatumV1* datum,
                                                        NKikimr::NUdf::TUnboxedValue* output) noexcept {
    return NPureCalcAbi::Execute([&](auto&) {
        auto& graph = *static_cast<NKikimr::NMiniKQL::IComputationGraph*>(worker->Graph);
        *output = graph.GetHolderFactory().CreateArrowBlock(NPureCalcAbi::ImportArrowDatum(*datum), NYql::DefaultDatumValidationMode);
        return TString();
    });
}

extern "C" TYqlPureCalcResult* YqlPureCalcExportArrowV1(const NKikimr::NUdf::TUnboxedValuePod* value, bool untrack) noexcept {
    return NPureCalcAbi::Execute([&](auto& result) {
        auto datum = NKikimr::NMiniKQL::TArrowBlock::From(*value).GetDatum();
        if (untrack) {
            NKikimr::NMiniKQL::UntrackDatum(datum);
        }
        result.Handle = MakeHolder<NPureCalcAbi::TArrowDatum>(datum).Release();
        result.DestroyHandle = [](void* handle) noexcept { delete static_cast<NPureCalcAbi::TArrowDatum*>(handle); };
        return TString();
    });
}

extern "C" TYqlPureCalcArrowDatumV1* YqlPureCalcArrowDatumV1(TYqlPureCalcResult* result) noexcept {
    return static_cast<NPureCalcAbi::TArrowDatum*>(result->Handle)->Get();
}
