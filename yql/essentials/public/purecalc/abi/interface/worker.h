#pragma once

#include "exception.h"

#include <yql/essentials/public/mkql_alloc/allocator_api.h>
#include <yql/essentials/public/mkql_alloc/memory_usage_api.h>
#include <yql/essentials/public/udf/udf_value.h>
#include <yql/essentials/public/udf/udf_type_inspection.h>
#include <yql/essentials/public/udf/udf_value_builder.h>

#include <cstddef>
#include <cstdint>

namespace NYql::NPureCalc::NAbi {

struct TBytes {
    const char* Data;
    size_t Size;
};

enum class EWorkerSchema: uint32_t {
    Input = 0,
    Output = 1,
    OutputByIndex = 2,
    OutputByName = 3,
    FullOutput = 4,
};

struct TConsumerV1 {
    void* Context;
    void (*Destroy)(void*) noexcept;
    void (*OnObject)(void*, const NKikimr::NUdf::TUnboxedValue*);
    void (*OnFinish)(void*);
};

struct TAllocatorScopeV1 {
    void* Context = nullptr;
    void (*Acquire)(void*) noexcept = nullptr;
    void (*Release)(void*) noexcept = nullptr;
};

// Borrowed fields remain valid until Destroy or Release. MiniKQL pointers are
// opaque: dereferencing them is supported only with the source-build library.
struct TWorkerV1 {
    uint32_t Version = 1;
    uint32_t Size = sizeof(TWorkerV1);
    void* Context = nullptr;
    NKikimr::NMiniKQL::TAllocatorApiV1 Allocator;
    TAllocatorScopeV1 AllocatorScope;
    NKikimr::NMiniKQL::TMemoryUsageApiV1* MemoryUsage = nullptr;
    const NKikimr::NUdf::IValueBuilder* ValueBuilder = nullptr;
    NKikimr::NUdf::ITypeInfoHelper* TypeInfoHelper = nullptr;
    uint32_t InputsCount = 0;
    uint64_t NativeYtTypeFlags = 0;
    TBytes LLVMSettings{};
    // Actual TScopedAlloc pointer. Its C++ layout is not ABI-stable; only source-build
    // consumers may cast and dereference it. Other consumers use AllocatorScope.
    void* ScopedAlloc = nullptr;
    void* Graph = nullptr;
    const void* FunctionRegistry = nullptr;
    void* TypeEnvironment = nullptr;
    const void* RuntimeSettings = nullptr;
    uint64_t (*CurrentTimeMicroseconds)(void*) = nullptr;
    const NKikimr::NUdf::TType* const* InputTypes = nullptr;
    const NKikimr::NUdf::TType* const* OriginalInputTypes = nullptr;
    const NKikimr::NUdf::TType* const* RawInputTypes = nullptr;
    const NKikimr::NUdf::TType* OutputType = nullptr;
    const NKikimr::NUdf::TType* RawOutputType = nullptr;
    void (*Destroy)(void*) noexcept = nullptr;
    void (*Release)(void*) noexcept = nullptr;
    void (*Invalidate)(void*) = nullptr;
    void (*CheckState)(void*, bool) = nullptr;
    void* (*BindTerminator)(void*) noexcept = nullptr;
    void (*RestoreTerminator)(void*) noexcept = nullptr;
    void* (*ExceptionMessage)(void* (*)(const char*, uint64_t)) noexcept = nullptr;
    EExceptionKindV1 (*ClassifyException)(int32_t* systemStatus) noexcept = nullptr;
    TExceptionClassifierV1 ExceptionRefiner;
    void (*MakeForwardList)(void*, NKikimr::NUdf::TUnboxedValue*) = nullptr;
    const NKikimr::NUdf::TType* (*MakeSequenceType)(void*, const NKikimr::NUdf::TType*, bool) = nullptr;
    void (*SetInput)(void*, NKikimr::NUdf::TUnboxedValue*, uint32_t) = nullptr;
    NKikimr::NUdf::TUnboxedValue* (*GetOutput)(void*) = nullptr;
    NKikimr::NUdf::TUnboxedValue* (*GetOutputIterator)(void*) = nullptr;
    void (*ResetOutputIterator)(void*) = nullptr;
    void (*SetConsumer)(void*, TConsumerV1) = nullptr;
    void (*Push)(void*, NKikimr::NUdf::TUnboxedValue*) = nullptr;
    void (*OnFinish)(void*) = nullptr;
    void (*Schema)(void*, EWorkerSchema, uint32_t, TBytes, void*, void (*)(void*, TBytes)) = nullptr;
};

} // namespace NYql::NPureCalc::NAbi
