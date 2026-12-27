#pragma once

#include "serialization.h"
#include <yql/essentials/public/purecalc/abi/interface/purecalc.h>

namespace NYql::NPureCalc::NAbi {

TExceptionClassifierV1 GetHostExceptionClassifier();

class TResult {
public:
    explicit TResult(TYqlPureCalcResult* result);
    TStringBuf Data() const;
    void* GetHandle() const;
    TWorker* TakeWorker();
    void* TakeHandle();

private:
    struct TFreeResult {
        static void Destroy(TYqlPureCalcResult* result) noexcept {
            YqlPureCalcFreeResultV1(result);
        }
    };
    THolder<TYqlPureCalcResult, TFreeResult> Result_;
};

} // namespace NYql::NPureCalc::NAbi
