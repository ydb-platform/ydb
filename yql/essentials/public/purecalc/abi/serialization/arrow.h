#pragma once

#include <yql/essentials/public/purecalc/abi/interface/purecalc.h>
#include <arrow/datum.h>
#include <arrow/c/abi.h>
#include <util/generic/vector.h>
#include <util/generic/noncopyable.h>

namespace NYql::NPureCalc::NAbi {

class TArrowDatum: private TNonCopyable {
public:
    explicit TArrowDatum(const arrow::Datum& datum);
    ~TArrowDatum();
    TYqlPureCalcArrowDatumV1* Get();

private:
    void Export(const arrow::Datum& datum);
    void Release() noexcept;
    ArrowSchema Schema_{};
    TVector<ArrowArray> Chunks_;
    TYqlPureCalcArrowDatumV1 Abi_{};
};

arrow::Datum ImportArrowDatum(TYqlPureCalcArrowDatumV1& datum);

} // namespace NYql::NPureCalc::NAbi
