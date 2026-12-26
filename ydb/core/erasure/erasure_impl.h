#pragma once

#include "erasure.h"

namespace NKikimr {

// The original generic implementation (the Fallback backend). The public
// ErasureSplit and ErasureRestore and the common block path switch to it when
// no specialized kernel exists for the scheme, the loss mask or the CRC mode.
bool ErasureSplitFallback(TErasureType::ECrcMode crcMode, TErasureType erasure,
    const TRope& whole, std::span<TRope> parts);
void ErasureRestoreFallback(TErasureType::ECrcMode crcMode, TErasureType erasure, ui32 fullSize,
    TRope* whole, std::span<TRope> parts, ui32 restoreMask, ui32 offset = 0, bool isFragment = false);

// Resolves Default and unsupported combinations to the implementation that will
// actually run: Fallback, Block42Optimized, Scalar or Avx2.
EErasureBackend ResolveErasureBackend(TErasureType::ECrcMode crcMode, TErasureType erasure,
    EErasureBackend backend);

// Common buffer handling for block codes without CRC. Geometry comes from
// erasure; unsupported kernels use the existing scalar adapters above.
// The backend must already be resolved. The original block-4-2 path is kept
// separately in split/restore.cpp.
bool ErasureSplitBlock(TErasureType erasure, const TRope& whole, std::span<TRope> parts,
    TErasureSplitContext* context, IRcBufAllocator* allocator, EErasureBackend backend);
void ErasureRestoreBlock(TErasureType erasure, ui32 fullSize, TRope* whole, std::span<TRope> parts,
    ui32 restoreMask, ui32 offset, bool isFragment, EErasureBackend backend);

} // namespace NKikimr
