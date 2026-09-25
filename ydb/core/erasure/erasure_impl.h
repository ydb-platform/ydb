#pragma once

#include "erasure.h"

namespace NKikimr {

// Generic adapters are also used by the benchmark to compare the same API
// contract with and without a specialized implementation.
bool ErasureSplitFallback(TErasureType::ECrcMode crcMode, TErasureType erasure,
    const TRope& whole, std::span<TRope> parts);
void ErasureRestoreFallback(TErasureType::ECrcMode crcMode, TErasureType erasure, ui32 fullSize,
    TRope* whole, std::span<TRope> parts, ui32 restoreMask, ui32 offset = 0, bool isFragment = false);

bool ErasureSplitBlock82(const TRope& whole, std::span<TRope> parts,
    TErasureSplitContext* context, IRcBufAllocator* allocator);
void ErasureRestoreBlock82(ui32 fullSize, TRope* whole, std::span<TRope> parts,
    ui32 restoreMask, ui32 offset, bool isFragment);

} // namespace NKikimr
