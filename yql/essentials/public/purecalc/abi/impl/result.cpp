#include "result.h"

namespace NYql::NPureCalc::NAbi {
namespace {

void* CopyExceptionDiagnostic(const char* data, uint64_t size) noexcept {
    return NYql::NAbi::Execute<NYql::NAbi::TResult>([&](auto&) { return TString(data, size); });
}

struct TExceptionDiagnosticDeleter {
    static void Destroy(NYql::NAbi::TResult* result) noexcept {
        NYql::NAbi::Free(result);
    }
};

} // namespace

void ClassifyHostException(TYqlPureCalcResult& result, TExceptionClassifierV1 classifier) {
    TExceptionDetailsV1 details;
    result.ExceptionKind = classifier.Classify(classifier.Context, &details, CopyExceptionDiagnostic);
    result.SystemStatus = details.SystemStatus;
    if (const THolder<NYql::NAbi::TResult, TExceptionDiagnosticDeleter> diagnostic(static_cast<NYql::NAbi::TResult*>(details.Diagnostic)); diagnostic) {
        if (diagnostic->Exception) {
            result.ExceptionKind = EExceptionKindV1::Memory;
            result.Error = "Could not allocate error diagnostic";
        } else {
            result.Error = diagnostic->Output.empty() ? TString("Failed to produce ABI result") : std::move(diagnostic->Output);
        }
        throw;
    }
}

} // namespace NYql::NPureCalc::NAbi

extern "C" void YqlPureCalcFreeResultV1(TYqlPureCalcResult* result) noexcept {
    NYql::NAbi::Free(result);
}

extern "C" const char* YqlPureCalcResultV1(const TYqlPureCalcResult* result, size_t* size) noexcept {
    return NYql::NAbi::GetOutput(*result, size);
}

extern "C" const char* YqlPureCalcErrorV1(const TYqlPureCalcResult* result, size_t* size) noexcept {
    if (result == NYql::NAbi::AllocationFailure<TYqlPureCalcResult>()) {
        constexpr TStringBuf message = "Memory allocation failed while producing purecalc ABI result";
        *size = message.size();
        return message.data();
    }
    return NYql::NAbi::GetError(*result, size);
}

extern "C" bool YqlPureCalcIsCompileErrorV1(const TYqlPureCalcResult* result) noexcept {
    return result->CompileError;
}

extern "C" NYql::NPureCalc::NAbi::EExceptionKindV1 YqlPureCalcExceptionKindV1(const TYqlPureCalcResult* result) noexcept {
    if (result == NYql::NAbi::AllocationFailure<TYqlPureCalcResult>()) {
        return NYql::NPureCalc::NAbi::EExceptionKindV1::Memory;
    }
    return result->ExceptionKind;
}

extern "C" void* YqlPureCalcTakeHandleV1(TYqlPureCalcResult* result) noexcept {
    return std::exchange(result->Handle, nullptr);
}

extern "C" void* YqlPureCalcGetHandleV1(const TYqlPureCalcResult* result) noexcept {
    return result->Handle;
}

extern "C" int32_t YqlPureCalcSystemStatusV1(const TYqlPureCalcResult* result) noexcept {
    return result->SystemStatus;
}
