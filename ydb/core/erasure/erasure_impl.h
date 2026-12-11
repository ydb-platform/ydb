#pragma once

#include "erasure.h"

namespace NKikimr {

// Generic adapters are also used by the benchmark to compare the same API
// contract with and without a specialized implementation.
bool ErasureSplitFallback(TErasureType::ECrcMode crcMode, TErasureType erasure,
    const TRope& whole, std::span<TRope> parts);
void ErasureRestoreFallback(TErasureType::ECrcMode crcMode, TErasureType erasure, ui32 fullSize,
    TRope* whole, std::span<TRope> parts, ui32 restoreMask, ui32 offset = 0, bool isFragment = false);

// Common buffer handling for block codes without CRC. Geometry comes from
// erasure; unsupported kernels use the existing scalar adapters above.
// The original block-4-2 path is kept separately in split/restore.cpp.
bool ErasureSplitBlock(TErasureType erasure, const TRope& whole, std::span<TRope> parts,
    TErasureSplitContext* context, IRcBufAllocator* allocator, EErasureBackend backend);
void ErasureRestoreBlock(TErasureType erasure, ui32 fullSize, TRope* whole, std::span<TRope> parts,
    ui32 restoreMask, ui32 offset, bool isFragment, EErasureBackend backend);

} // namespace NKikimr
