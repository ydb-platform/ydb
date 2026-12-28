#pragma once

#include <cstdint>

namespace NYql::NPureCalc::NAbi {

enum class EExceptionKindV1: uint32_t {
    Generic = 0,
    Memory = 1,
    Terminate = 2,
    System = 3,
};

using TExceptionMessageConsumerV1 = void* (*)(const char*, uint64_t) noexcept;

struct TExceptionDetailsV1 {
    int32_t SystemStatus = 0;
    // Opaque handle returned by the receiving side's message consumer.
    void* Diagnostic = nullptr;
};

// Called only from a catch handler sharing the implementation's exception runtime.
struct TExceptionClassifierV1 {
    const void* Context = nullptr;
    // The consumer copies borrowed text synchronously; its result belongs to the receiver.
    EExceptionKindV1 (*Classify)(const void*, TExceptionDetailsV1*, TExceptionMessageConsumerV1) noexcept = nullptr;
};

} // namespace NYql::NPureCalc::NAbi
