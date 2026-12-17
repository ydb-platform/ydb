#pragma once

#include <yql/essentials/public/abi_impl/result.h>
#include <yql/essentials/public/purecalc/abi/interface/purecalc.h>
#include <yql/essentials/public/purecalc/abi/serialization/serialization.h>
#include <yql/essentials/public/purecalc/common/exception.h>

struct TYqlPureCalcResult: NYql::NAbi::TResult {
    void* Handle = nullptr;
    void (*DestroyHandle)(void*) noexcept = nullptr;
    bool CompileError = false;
    int32_t SystemStatus = 0;
    NYql::NPureCalc::NAbi::EExceptionKindV1 ExceptionKind = NYql::NPureCalc::NAbi::EExceptionKindV1::Generic;

    ~TYqlPureCalcResult() {
        if (Handle) {
            DestroyHandle(Handle);
        }
    }
};

namespace NYql::NPureCalc::NAbi {

void ClassifyHostException(TYqlPureCalcResult& result, TExceptionClassifierV1 classifier);

template <typename TFunction>
TYqlPureCalcResult* Execute(TFunction&& function, TExceptionClassifierV1 hostClassifier = {}) noexcept {
    return NYql::NAbi::Execute<TYqlPureCalcResult>([&](TYqlPureCalcResult& result) {
        try {
            return function(result);
        } catch (const TCompileError& error) {
            NProto::TCompileError message;
            message.SetYql(error.GetYql());
            message.SetIssues(error.GetIssues());
            result.Output = SerializeMessage(message);
            result.CompileError = true;
            throw;
        } catch (...) {
            result.ExceptionKind = ClassifyCurrentException(&result.SystemStatus);
            if (result.ExceptionKind == EExceptionKindV1::Generic && hostClassifier.Classify) {
                ClassifyHostException(result, hostClassifier);
            }
            if (result.ExceptionKind == EExceptionKindV1::Memory) {
                ythrow TMemoryException() << DescribeCurrentException();
            }
            throw;
        }
    });
}

} // namespace NYql::NPureCalc::NAbi
