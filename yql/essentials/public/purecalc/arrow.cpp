#include <yql/essentials/public/purecalc/interface/arrow.h>
#include <yql/essentials/public/purecalc/abi/serialization/arrow.h>
#include <yql/essentials/public/purecalc/abi/serialization/result.h>

namespace NYql::NPureCalc {

NKikimr::NUdf::TUnboxedValue MakeArrowBlock(TWorker& worker, arrow::Datum datum) {
    NAbi::TArrowDatum input(datum);
    NKikimr::NUdf::TUnboxedValue output;
    const NAbi::TResult result(YqlPureCalcImportArrowV1(&worker, input.Get(), &output));
    return output;
}

arrow::Datum ExportArrowBlock(NKikimr::NUdf::TUnboxedValuePod value, bool untrack) {
    auto* handle = YqlPureCalcExportArrowV1(&value, untrack);
    const NAbi::TResult result(handle);
    return NAbi::ImportArrowDatum(*YqlPureCalcArrowDatumV1(handle));
}

} // namespace NYql::NPureCalc
