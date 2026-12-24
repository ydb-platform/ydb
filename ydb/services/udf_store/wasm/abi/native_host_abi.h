#pragma once

#include <cstdint>

namespace WAVM::Runtime {
struct ContextRuntimeData;
}   // namespace WAVM::Runtime

// Native exports use the WAVM intrinsic calling convention: an implicit
// ContextRuntimeData* followed by the numeric arguments from host_exports.
// A library needing guest memory can export YdbWasmBindMemoryV1. The accessor
// returns nullptr outside an invocation or for an invalid range. Never retain
// the returned pointer beyond this synchronous call.
using TYdbWasmMemoryV1 = void* (*)(uint64_t offset, uint64_t size);
using TYdbWasmBindMemoryV1 = void (*)(TYdbWasmMemoryV1);
