#include "result.h"

namespace NYql::NPureCalc::NAbi {

TExceptionClassifierV1 GetHostExceptionClassifier() {
    return {.Classify = [](const void*, TExceptionDetailsV1* details, TExceptionMessageConsumerV1) noexcept {
        *details = {};
        try {
            throw;
        } catch (const TMemoryException&) {
            return EExceptionKindV1::Memory;
        } catch (const std::bad_alloc&) {
            return EExceptionKindV1::Memory;
        } catch (const NKikimr::NMiniKQL::TTerminateException&) {
            return EExceptionKindV1::Terminate;
        } catch (const TSystemError& error) {
            details->SystemStatus = error.Status();
            return EExceptionKindV1::System;
        } catch (...) {
            return EExceptionKindV1::Generic;
        }
    }};
}

TResult::TResult(TYqlPureCalcResult* result)
    : Result_(result)
{
    size_t size = 0;
    const char* data = YqlPureCalcErrorV1(result, &size);
    if (size) {
        const auto kind = YqlPureCalcExceptionKindV1(result);
        if (kind == EExceptionKindV1::Memory) {
            ythrow TMemoryException() << TStringBuf(data, size);
        }
        if (kind == EExceptionKindV1::Terminate) {
            ythrow NKikimr::NMiniKQL::TTerminateException() << TStringBuf(data, size);
        }
        if (kind == EExceptionKindV1::System) {
            ythrow TSystemError(YqlPureCalcSystemStatusV1(result)) << TStringBuf(data, size);
        }
        if (YqlPureCalcIsCompileErrorV1(result)) {
            const auto payload = Data();
            const auto error = ParseMessage<NProto::TCompileError>(payload.data(), payload.size());
            ythrow TCompileError(error.GetYql(), error.GetIssues()) << TStringBuf(data, size);
        }
        ythrow yexception() << TStringBuf(data, size);
    }
}

TStringBuf TResult::Data() const {
    size_t size = 0;
    const char* data = YqlPureCalcResultV1(Result_.Get(), &size);
    return TStringBuf(data, size);
}

void* TResult::GetHandle() const {
    void* handle = YqlPureCalcGetHandleV1(Result_.Get());
    Y_ENSURE(handle, "Purecalc ABI returned no handle");
    return handle;
}

void* TResult::TakeHandle() {
    void* handle = YqlPureCalcTakeHandleV1(Result_.Get());
    Y_ENSURE(handle, "Purecalc ABI returned no handle");
    return handle;
}

TWorker* TResult::TakeWorker() {
    const auto* worker = static_cast<const TWorkerV1*>(GetHandle());
    Y_ENSURE(worker->Version == 1 && worker->Size >= sizeof(TWorkerV1), "Unsupported purecalc worker ABI");
    return static_cast<TWorker*>(TakeHandle());
}

} // namespace NYql::NPureCalc::NAbi
