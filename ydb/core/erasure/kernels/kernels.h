#pragma once

#include "../erasure.h"

#include <array>

namespace NKikimr::NErasure {

// Buffer capacities for the supported kernels, not a particular block layout.
constexpr size_t MaxParts = 10;
constexpr size_t MaxColumnBytes = 80;
using TInput = std::array<const char*, MaxParts>;
using TOutput = std::array<char*, MaxParts>;
using TKernel = void (*)(TInput, TOutput, size_t blocks);

// All kernels consume complete columns; inputs may be unaligned. A zero missing
// mask selects encoding; otherwise one or two bits identify absent parts.
// Only requested outputs have non-null pointers. Input/output buffers must not
// overlap. Unsupported geometries, CPUs or operations return nullptr.
// Separate getters let tests exercise each implementation independently.
TKernel GetAvx2Kernel(ui32 dataParts, ui32 missing, ui32 outputs);
TKernel GetAvx512Kernel(ui32 dataParts, ui32 missing);
TKernel GetScalarKernel(ui32 dataParts, ui32 missing);

// Select only the requested SIMD backend, returning nullptr for Scalar or an
// unsupported CPU/operation. The original block-4-2 path uses this getter to
// retain its expanded scalar implementation as the fallback.
TKernel GetSimdKernel(EErasureBackend backend, ui32 dataParts, ui32 missing, ui32 outputs);

// Resolve exactly the requested backend, falling back directly to Scalar if
// the CPU or operation is unsupported. No input-size or cross-ISA selection.
// Scalar uses the templated EVENODD kernel for both block-4-2 and block-8-2.
TKernel GetKernel(EErasureBackend backend, ui32 dataParts, ui32 missing, ui32 outputs);

void Process(std::span<const TRope> parts, ui32 inputMask, TOutput output,
    size_t offset, size_t size, size_t columnBytes, TKernel kernel);

} // namespace NKikimr::NErasure
